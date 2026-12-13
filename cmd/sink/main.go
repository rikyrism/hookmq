package main

import (
	"encoding/json"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/rikyrism/hookmq/internal/signing"
)

type stats struct {
	mu           sync.Mutex
	seen         map[string]int
	Received     int `json:"received"`
	Unique       int `json:"unique"`
	Duplicates   int `json:"duplicates"`
	BadSignature int `json:"bad_signature"`
	Failed       int `json:"failed"`
}

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	failRate, _ := strconv.ParseFloat(os.Getenv("SINK_FAIL_RATE"), 64)
	slowMS, _ := strconv.Atoi(os.Getenv("SINK_SLOW_MS"))
	var secretMu sync.RWMutex
	secret := os.Getenv("SINK_SECRET")
	addr := os.Getenv("SINK_ADDR")
	if addr == "" {
		addr = ":8081"
	}

	st := &stats{seen: map[string]int{}}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /hook", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		id := r.Header.Get("webhook-id")
		if slowMS > 0 {
			time.Sleep(time.Duration(slowMS) * time.Millisecond)
		}
		st.mu.Lock()
		defer st.mu.Unlock()
		if rand.Float64() < failRate {
			st.Failed++
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		secretMu.RLock()
		sec := secret
		secretMu.RUnlock()
		if sec != "" {
			if err := signing.Verify(sec, id, r.Header.Get("webhook-timestamp"), r.Header.Get("webhook-signature"), body, 5*time.Minute, time.Now()); err != nil {
				st.BadSignature++
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
		}
		st.Received++
		st.seen[id]++
		if st.seen[id] == 1 {
			st.Unique++
		} else {
			st.Duplicates++
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /stats", func(w http.ResponseWriter, _ *http.Request) {
		st.mu.Lock()
		defer st.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(st)
	})
	mux.HandleFunc("POST /reset", func(w http.ResponseWriter, _ *http.Request) {
		st.mu.Lock()
		defer st.mu.Unlock()
		st.seen = map[string]int{}
		st.Received, st.Unique, st.Duplicates, st.BadSignature, st.Failed = 0, 0, 0, 0, 0
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("PUT /secret", func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(io.LimitReader(r.Body, 1<<10))
		secretMu.Lock()
		secret = string(b)
		secretMu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	})
	log.Info("sink listening", "addr", addr, "fail_rate", failRate)
	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	if err := srv.ListenAndServe(); err != nil {
		log.Error("sink", "err", err)
		os.Exit(1)
	}
}
