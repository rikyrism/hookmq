package main

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/rikyrism/hookmq/internal/api"
	"github.com/rikyrism/hookmq/internal/app"
	"github.com/rikyrism/hookmq/internal/config"
	"github.com/rikyrism/hookmq/internal/metrics"
)

func main() {
	log := app.Logger()
	cfg, err := config.Load()
	if err != nil {
		app.Fatal(log, "config", err)
	}
	if cfg.APIKey == "" {
		app.Fatal(log, "config", errors.New("API_KEY is required"))
	}
	ctx, stop := app.Context()
	defer stop()

	s, closeDB, err := app.Store(ctx, cfg, true)
	if err != nil {
		app.Fatal(log, "database", err)
	}
	defer closeDB()

	go metrics.Serve(ctx, cfg.MetricsAddr, log)
	srv := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           api.NewServer(s, cfg.APIKey, cfg.AllowInsecureEndpoints, log),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
	}
	go func() {
		<-ctx.Done()
		sctx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
		defer cancel()
		_ = srv.Shutdown(sctx)
	}()
	log.Info("api listening", "addr", cfg.HTTPAddr)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		app.Fatal(log, "http", err)
	}
}
