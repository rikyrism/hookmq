package relay

import (
	"context"
	"log/slog"
	"time"

	"github.com/rikyrism/hookmq/internal/broker"
	"github.com/rikyrism/hookmq/internal/job"
	"github.com/rikyrism/hookmq/internal/metrics"
	"github.com/rikyrism/hookmq/internal/store"
)

type Relay struct {
	Store     *store.Store
	Publisher *broker.Publisher
	Batch     int
	Interval  time.Duration
	Log       *slog.Logger
}

func (r *Relay) Run(ctx context.Context) error {
	go r.stats(ctx)
	backoff := r.Interval
	for {
		n, err := r.Store.ClaimOutbox(ctx, r.Batch, r.publish)
		wait := r.Interval
		switch {
		case ctx.Err() != nil:
			return nil
		case err != nil:
			r.Log.Warn("relay batch failed", "err", err, "retry_in", backoff)
			wait = backoff
			backoff = min(backoff*2, 5*time.Second)
		case n == r.Batch:
			backoff = r.Interval
			continue
		default:
			backoff = r.Interval
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(wait):
		}
	}
}

func (r *Relay) publish(rows []store.OutboxRow) ([]int64, error) {
	msgs := make([]broker.Message, len(rows))
	for i, row := range rows {
		msgs[i] = broker.Message{Job: job.Job{DeliveryID: row.DeliveryID, Attempt: row.Attempt}}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	errs := r.Publisher.PublishBatch(ctx, msgs)
	done := make([]int64, 0, len(rows))
	var firstErr error
	for i, err := range errs {
		if err != nil {
			metrics.PublishFailures.Inc()
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		done = append(done, rows[i].ID)
	}
	metrics.OutboxPublished.Add(float64(len(done)))
	return done, firstErr
}

func (r *Relay) stats(ctx context.Context) {
	t := time.NewTicker(5 * time.Second)
	defer t.Stop()
	for {
		if n, lag, err := r.Store.OutboxStats(ctx); err == nil {
			metrics.OutboxPending.Set(float64(n))
			metrics.OutboxLag.Set(lag.Seconds())
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}
