package api

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/rikyrism/hookmq/internal/egress"
	"github.com/rikyrism/hookmq/internal/signing"
	"github.com/rikyrism/hookmq/internal/store"
)

const MaxPayloadBytes = 256 << 10

type Server struct {
	store         *store.Store
	apiKey        string
	allowInsecure bool
	log           *slog.Logger
}

func NewServer(s *store.Store, apiKey string, allowInsecure bool, log *slog.Logger) http.Handler {
	srv := &Server{store: s, apiKey: apiKey, allowInsecure: allowInsecure, log: log}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /readyz", srv.ready)
	mux.Handle("POST /v1/endpoints", srv.auth(srv.createEndpoint))
	mux.Handle("GET /v1/endpoints/{id}", srv.auth(srv.getEndpoint))
	mux.Handle("PATCH /v1/endpoints/{id}", srv.auth(srv.patchEndpoint))
	mux.Handle("POST /v1/events", srv.auth(srv.createEvent))
	mux.Handle("GET /v1/deliveries/{id}", srv.auth(srv.getDelivery))
	mux.Handle("POST /v1/deliveries/{id}/replay", srv.auth(srv.replay))
	return mux
}

func (s *Server) auth(next http.HandlerFunc) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !ok || subtle.ConstantTimeCompare([]byte(token), []byte(s.apiKey)) != 1 {
			writeErr(w, http.StatusUnauthorized, "unauthorized")
			return
		}
		next(w, r)
	})
}

func (s *Server) ready(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := s.store.Ping(ctx); err != nil {
		writeErr(w, http.StatusServiceUnavailable, "database unavailable")
		return
	}
	w.WriteHeader(http.StatusOK)
}

type endpointReq struct {
	URL        string   `json:"url"`
	EventTypes []string `json:"event_types"`
}

type endpointResp struct {
	store.Endpoint
	Secret string `json:"secret,omitempty"`
}

func (s *Server) createEndpoint(w http.ResponseWriter, r *http.Request) {
	var req endpointReq
	if err := json.NewDecoder(io.LimitReader(r.Body, 64<<10)).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid json")
		return
	}
	if err := egress.ValidateURL(req.URL, s.allowInsecure); err != nil {
		writeErr(w, http.StatusUnprocessableEntity, err.Error())
		return
	}
	if len(req.EventTypes) == 0 {
		writeErr(w, http.StatusUnprocessableEntity, "event_types is required")
		return
	}
	secret, err := signing.NewSecret()
	if err != nil {
		s.internal(w, err)
		return
	}
	ep, err := s.store.CreateEndpoint(r.Context(), req.URL, req.EventTypes, secret)
	if err != nil {
		s.internal(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, endpointResp{Endpoint: ep, Secret: secret})
}

func (s *Server) getEndpoint(w http.ResponseWriter, r *http.Request) {
	ep, err := s.store.GetEndpoint(r.Context(), r.PathValue("id"))
	if errors.Is(err, store.ErrNotFound) {
		writeErr(w, http.StatusNotFound, "not found")
		return
	}
	if err != nil {
		s.internal(w, err)
		return
	}
	writeJSON(w, http.StatusOK, ep)
}

func (s *Server) patchEndpoint(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Status string `json:"status"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 4<<10)).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid json")
		return
	}
	if req.Status != store.EndpointEnabled && req.Status != store.EndpointDisabled {
		writeErr(w, http.StatusUnprocessableEntity, "status must be enabled or disabled")
		return
	}
	err := s.store.SetEndpointStatus(r.Context(), r.PathValue("id"), req.Status)
	if errors.Is(err, store.ErrNotFound) {
		writeErr(w, http.StatusNotFound, "not found")
		return
	}
	if err != nil {
		s.internal(w, err)
		return
	}
	s.getEndpoint(w, r)
}

type eventReq struct {
	EventType string          `json:"event_type"`
	Payload   json.RawMessage `json:"payload"`
}

type eventResp struct {
	MessageID  string           `json:"message_id"`
	Deliveries []store.Delivery `json:"deliveries"`
}

func (s *Server) createEvent(w http.ResponseWriter, r *http.Request) {
	key := r.Header.Get("Idempotency-Key")
	if key == "" || len(key) > 255 {
		writeErr(w, http.StatusBadRequest, "Idempotency-Key header is required (max 255 chars)")
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, MaxPayloadBytes+1024))
	var maxErr *http.MaxBytesError
	if errors.As(err, &maxErr) {
		writeErr(w, http.StatusRequestEntityTooLarge, "payload too large")
		return
	}
	if err != nil {
		writeErr(w, http.StatusBadRequest, "cannot read body")
		return
	}
	var req eventReq
	if err := json.Unmarshal(body, &req); err != nil || req.EventType == "" || len(req.Payload) == 0 {
		writeErr(w, http.StatusBadRequest, "body must be {\"event_type\": string, \"payload\": json}")
		return
	}
	if len(req.Payload) > MaxPayloadBytes {
		writeErr(w, http.StatusRequestEntityTooLarge, "payload too large")
		return
	}
	m, dels, created, err := s.store.CreateEvent(r.Context(), req.EventType, req.Payload, key)
	if err != nil {
		s.internal(w, err)
		return
	}
	status := http.StatusOK
	if created {
		status = http.StatusCreated
	}
	writeJSON(w, status, eventResp{MessageID: m.ID, Deliveries: dels})
}

func (s *Server) getDelivery(w http.ResponseWriter, r *http.Request) {
	d, attempts, err := s.store.GetDelivery(r.Context(), r.PathValue("id"))
	if errors.Is(err, store.ErrNotFound) {
		writeErr(w, http.StatusNotFound, "not found")
		return
	}
	if err != nil {
		s.internal(w, err)
		return
	}
	if attempts == nil {
		attempts = []store.Attempt{}
	}
	writeJSON(w, http.StatusOK, struct {
		store.Delivery
		AttemptLog []store.Attempt `json:"attempt_log"`
	}{d, attempts})
}

func (s *Server) replay(w http.ResponseWriter, r *http.Request) {
	err := s.store.ReplayDelivery(r.Context(), r.PathValue("id"))
	switch {
	case errors.Is(err, store.ErrNotFound):
		writeErr(w, http.StatusNotFound, "not found")
	case errors.Is(err, store.ErrNotReplayable):
		writeErr(w, http.StatusConflict, err.Error())
	case err != nil:
		s.internal(w, err)
	default:
		w.WriteHeader(http.StatusAccepted)
	}
}

func (s *Server) internal(w http.ResponseWriter, err error) {
	s.log.Error("request failed", "err", err)
	writeErr(w, http.StatusInternalServerError, "internal error")
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
