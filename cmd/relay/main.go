package main

import (
	"time"

	"github.com/rikyrism/hookmq/internal/app"
	"github.com/rikyrism/hookmq/internal/broker"
	"github.com/rikyrism/hookmq/internal/config"
	"github.com/rikyrism/hookmq/internal/metrics"
	"github.com/rikyrism/hookmq/internal/relay"
)

func main() {
	log := app.Logger()
	cfg, err := config.Load()
	if err != nil {
		app.Fatal(log, "config", err)
	}
	ctx, stop := app.Context()
	defer stop()

	s, closeDB, err := app.Store(ctx, cfg, false)
	if err != nil {
		app.Fatal(log, "database", err)
	}
	defer closeDB()
	pub := broker.NewPublisher(cfg.AMQPURL, cfg.DeclareTopology, log)
	defer func() { _ = pub.Close() }()

	go metrics.Serve(ctx, cfg.MetricsAddr, log)
	log.Info("relay started")
	r := &relay.Relay{Store: s, Publisher: pub, Batch: 100, Interval: 250 * time.Millisecond, Log: log}
	if err := r.Run(ctx); err != nil {
		app.Fatal(log, "relay", err)
	}
}
