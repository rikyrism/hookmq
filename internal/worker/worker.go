package worker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/rikyrism/hookmq/internal/broker"
	"github.com/rikyrism/hookmq/internal/job"
	"github.com/rikyrism/hookmq/internal/metrics"
	"github.com/rikyrism/hookmq/internal/signing"
	"github.com/rikyrism/hookmq/internal/store"
)

type Worker struct {
	Store     *store.Store
	Publisher *broker.Publisher
	Client    *http.Client
	Schedule  []time.Duration
	Log       *slog.Logger

	AfterSend func(job.Job) error

	rndMu sync.Mutex
	rnd   *rand.Rand
}

func (w *Worker) Handle(ctx context.Context, d broker.Delivery) error {
	j := d.Job
	del, ep, msg, err := w.Store.LoadDelivery(ctx, j.DeliveryID)
	if errors.Is(err, store.ErrNotFound) {
		w.Log.Error("unknown delivery, dead-lettering", "delivery_id", j.DeliveryID)
		return d.Reject()
	}
	if err != nil {
		return errors.Join(err, d.Requeue())
	}
	if del.Status != store.StatusPending {
		return d.Ack()
	}
	if ep.Status != store.EndpointEnabled {
		metrics.DeliveryAttempts.WithLabelValues("cancelled").Inc()
		if err := w.Store.MarkDelivery(ctx, del.ID, store.StatusCancelled, del.Attempts, del.LastStatusCode, del.LastError); err != nil {
			return errors.Join(err, d.Requeue())
		}
		return d.Ack()
	}
	if del.Attempts >= j.Attempt {
		return w.scheduleRetry(ctx, d, del.Attempts, 0)
	}

	code, retryAfter, dur, sendErr := w.send(ctx, ep, msg)
	if w.AfterSend != nil {
		if err := w.AfterSend(j); err != nil {
			return err
		}
	}
	outcome := Classify(code, sendErr)
	metrics.DeliveryDuration.Observe(dur.Seconds())

	a := store.Attempt{DeliveryID: del.ID, Attempt: j.Attempt, DurationMS: int(dur.Milliseconds())}
	if code != 0 {
		a.StatusCode = &code
	}
	if sendErr != nil {
		s := sendErr.Error()
		a.Error = &s
	}
	if err := w.Store.RecordAttempt(ctx, a); err != nil {
		return errors.Join(err, d.Requeue())
	}

	switch outcome {
	case Success:
		metrics.DeliveryAttempts.WithLabelValues("success").Inc()
		if err := w.Store.MarkDelivery(ctx, del.ID, store.StatusDelivered, j.Attempt, a.StatusCode, nil); err != nil {
			return errors.Join(err, d.Requeue())
		}
		return d.Ack()
	case Gone:
		metrics.DeliveryAttempts.WithLabelValues("gone").Inc()
		if err := w.Store.SetEndpointStatus(ctx, ep.ID, store.EndpointDisabled); err != nil {
			return errors.Join(err, d.Requeue())
		}
		if err := w.Store.MarkDelivery(ctx, del.ID, store.StatusFailed, j.Attempt, a.StatusCode, a.Error); err != nil {
			return errors.Join(err, d.Requeue())
		}
		w.Log.Warn("endpoint returned 410, disabled", "endpoint_id", ep.ID)
		return d.Ack()
	}

	if err := w.Store.MarkDelivery(ctx, del.ID, store.StatusPending, j.Attempt, a.StatusCode, a.Error); err != nil {
		return errors.Join(err, d.Requeue())
	}
	return w.scheduleRetry(ctx, d, j.Attempt, retryAfter)
}

func (w *Worker) scheduleRetry(ctx context.Context, d broker.Delivery, attempt int, retryAfter time.Duration) error {
	w.rndMu.Lock()
	if w.rnd == nil {
		w.rnd = rand.New(rand.NewPCG(uint64(time.Now().UnixNano()), 0))
	}
	delay, ok := NextDelay(w.Schedule, attempt, retryAfter, w.rnd)
	w.rndMu.Unlock()

	if !ok {
		metrics.DeliveryAttempts.WithLabelValues("failed").Inc()
		del, _, _, err := w.Store.LoadDelivery(ctx, d.Job.DeliveryID)
		if err == nil {
			err = w.Store.MarkDelivery(ctx, del.ID, store.StatusFailed, del.Attempts, del.LastStatusCode, del.LastError)
		}
		if err != nil {
			return errors.Join(err, d.Requeue())
		}
		w.Log.Warn("retries exhausted, dead-lettering", "delivery_id", d.Job.DeliveryID, "attempts", attempt)
		return d.Reject()
	}

	metrics.DeliveryAttempts.WithLabelValues("retry").Inc()
	next := job.Job{DeliveryID: d.Job.DeliveryID, Attempt: attempt + 1}
	if err := w.Publisher.Publish(ctx, next, broker.PublishOptions{DeliverAt: time.Now().Add(delay)}); err != nil {
		return errors.Join(fmt.Errorf("publish retry: %w", err), d.Requeue())
	}
	return d.Ack()
}

func (w *Worker) send(ctx context.Context, ep store.Endpoint, msg store.Message) (int, time.Duration, time.Duration, error) {
	now := time.Now()
	sig, err := signing.Sign(ep.Secret, msg.ID, now, msg.Payload)
	if err != nil {
		return 0, 0, 0, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, ep.URL, bytes.NewReader(msg.Payload))
	if err != nil {
		return 0, 0, 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "hookmq/1")
	req.Header.Set("webhook-id", msg.ID)
	req.Header.Set("webhook-timestamp", strconv.FormatInt(now.Unix(), 10))
	req.Header.Set("webhook-signature", sig)

	res, err := w.Client.Do(req)
	dur := time.Since(now)
	if err != nil {
		return 0, 0, dur, err
	}
	defer func() { _ = res.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, 4<<10))
	return res.StatusCode, ParseRetryAfter(res.Header.Get("Retry-After"), time.Now()), dur, nil
}
