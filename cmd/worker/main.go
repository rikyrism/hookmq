package main

import (
	"context"
	"time"

	"github.com/rikyrism/hookmq/internal/app"
	"github.com/rikyrism/hookmq/internal/broker"
	"github.com/rikyrism/hookmq/internal/config"
	"github.com/rikyrism/hookmq/internal/egress"
	"github.com/rikyrism/hookmq/internal/metrics"
	"github.com/rikyrism/hookmq/internal/worker"
)

func main() {
	log := app.Logger()
	cfg, err := config.Load()
	if err != nil {
		app.Fatal(log, "config", err)
	}
	ctx, stop := app.Context()
	defer stop()

	s, closeDB, err := app.Store(context.WithoutCancel(ctx), cfg, false)
	if err != nil {
		app.Fatal(log, "database", err)
	}
	defer closeDB()
	pub := broker.NewPublisher(cfg.AMQPURL, cfg.DeclareTopology, log)
	defer func() { _ = pub.Close() }()

	go metrics.Serve(ctx, cfg.MetricsAddr, log)
	w := &worker.Worker{
		Store:     s,
		Publisher: pub,
		Client:    egress.NewClient(cfg.DeliveryTimeout, cfg.EgressAllowCIDRs),
		Schedule:  cfg.RetrySchedule,
		Log:       log,
	}
	consumer := broker.NewConsumer(cfg.AMQPURL, cfg.WorkerPrefetch, cfg.DeclareTopology, log)

	done := make(chan error, 1)
	go func() { done <- consumer.Run(ctx, w.Handle) }()
	<-ctx.Done()
	log.Info("shutting down, draining in-flight deliveries")
	select {
	case err := <-done:
		if err != nil {
			log.Error("consumer", "err", err)
		}
	case <-time.After(cfg.ShutdownTimeout):
		log.Warn("shutdown timeout reached, unacked messages will be redelivered")
	}
}
