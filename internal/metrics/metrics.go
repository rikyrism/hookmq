package metrics

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var (
	DeliveryAttempts = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "webhook_delivery_attempts_total",
		Help: "Delivery attempts by result.",
	}, []string{"result"})
	DeliveryDuration = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "webhook_delivery_duration_seconds",
		Help:    "HTTP delivery duration.",
		Buckets: []float64{.05, .1, .25, .5, 1, 2.5, 5, 10, 15, 30},
	})
	OutboxPending = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "webhook_outbox_pending",
		Help: "Outbox rows waiting to be published.",
	})
	OutboxLag = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "webhook_outbox_lag_seconds",
		Help: "Age of the oldest unpublished outbox row.",
	})
	OutboxPublished = promauto.NewCounter(prometheus.CounterOpts{
		Name: "webhook_outbox_published_total",
		Help: "Outbox rows published and confirmed.",
	})
	PublishFailures = promauto.NewCounter(prometheus.CounterOpts{
		Name: "webhook_publish_confirm_failures_total",
		Help: "Publishes that were not confirmed by the broker.",
	})
)

func Serve(ctx context.Context, addr string, log *slog.Logger) {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.Handler())
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		<-ctx.Done()
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(sctx)
	}()
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Error("metrics server", "err", err)
	}
}
