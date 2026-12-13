//go:build integration

package broker_test

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/rikyrism/hookmq/internal/broker"
	"github.com/rikyrism/hookmq/internal/job"
	"github.com/rikyrism/hookmq/internal/testenv"
)

var log = slog.New(slog.DiscardHandler)

func setup(t *testing.T) (*testenv.Rabbit, *amqp.Channel) {
	r := testenv.StartRabbit(t)
	conn, err := amqp.Dial(r.AMQPURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	ch, _ := conn.Channel()
	if err := broker.DeclareTopology(ch); err != nil {
		t.Fatal(err)
	}
	r.ApplyPolicies(t)
	return r, ch
}

func consume(t *testing.T, r *testenv.Rabbit, ctx context.Context, h broker.Handler) {
	c := broker.NewConsumer(r.AMQPURL, 10, true, log)
	go func() { _ = c.Run(ctx, h) }()
}

func TestPublishConsumeRoundTrip(t *testing.T) {
	r, _ := setup(t)
	p := broker.NewPublisher(r.AMQPURL, true, log)
	defer func() { _ = p.Close() }()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	got := make(chan broker.Delivery, 1)
	consume(t, r, ctx, func(_ context.Context, d broker.Delivery) error { got <- d; return d.Ack() })

	if err := p.Publish(ctx, job.Job{DeliveryID: "dlv_1", Attempt: 2}, broker.PublishOptions{}); err != nil {
		t.Fatal(err)
	}
	select {
	case d := <-got:
		if d.Job.DeliveryID != "dlv_1" || d.Job.Attempt != 2 {
			t.Fatalf("%+v", d.Job)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no delivery")
	}
}

func TestPublishDelayed(t *testing.T) {
	r, _ := setup(t)
	p := broker.NewPublisher(r.AMQPURL, true, log)
	defer func() { _ = p.Close() }()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var at atomic.Int64
	consume(t, r, ctx, func(_ context.Context, d broker.Delivery) error { at.Store(time.Now().UnixMilli()); return d.Ack() })
	start := time.Now()
	if err := p.Publish(ctx, job.Job{DeliveryID: "dlv_1", Attempt: 1}, broker.PublishOptions{DeliverAt: start.Add(2 * time.Second)}); err != nil {
		t.Fatal(err)
	}
	testenv.WaitFor(t, 6*time.Second, func() bool { return at.Load() != 0 })
	if d := time.UnixMilli(at.Load()).Sub(start); d < 1800*time.Millisecond {
		t.Fatalf("delivered after %s", d)
	}
}

func TestPublishUnroutable(t *testing.T) {
	r, ch := setup(t)
	if err := ch.QueueUnbind(broker.Queue, broker.RoutingKey, broker.Exchange, nil); err != nil {
		t.Fatal(err)
	}
	p := broker.NewPublisher(r.AMQPURL, false, log)
	defer func() { _ = p.Close() }()
	err := p.Publish(context.Background(), job.Job{DeliveryID: "dlv_1", Attempt: 1}, broker.PublishOptions{})
	if !errors.Is(err, broker.ErrNotConfirmed) {
		t.Fatalf("expected ErrNotConfirmed, got %v", err)
	}
}

func TestReconnect(t *testing.T) {
	r, _ := setup(t)
	p := broker.NewPublisher(r.AMQPURL, true, log)
	defer func() { _ = p.Close() }()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var n atomic.Int32
	consume(t, r, ctx, func(_ context.Context, d broker.Delivery) error { n.Add(1); return d.Ack() })
	_ = p.Publish(ctx, job.Job{DeliveryID: "dlv_1", Attempt: 1}, broker.PublishOptions{})
	testenv.WaitFor(t, 5*time.Second, func() bool { return n.Load() == 1 })

	r.CloseConnections(t)
	testenv.WaitFor(t, 15*time.Second, func() bool {
		return p.Publish(ctx, job.Job{DeliveryID: "dlv_2", Attempt: 1}, broker.PublishOptions{}) == nil
	})
	testenv.WaitFor(t, 15*time.Second, func() bool { return n.Load() >= 2 })
}

func TestRejectDeadLetters(t *testing.T) {
	r, ch := setup(t)
	p := broker.NewPublisher(r.AMQPURL, true, log)
	defer func() { _ = p.Close() }()
	ctx, cancel := context.WithCancel(context.Background())
	consume(t, r, ctx, func(_ context.Context, d broker.Delivery) error { return d.Reject() })
	_ = p.Publish(ctx, job.Job{DeliveryID: "dlv_1", Attempt: 1}, broker.PublishOptions{})
	testenv.WaitFor(t, 10*time.Second, func() bool {
		q, _ := ch.QueueDeclarePassive(broker.DeadQueue, true, false, false, false, amqp.Table{"x-queue-type": "quorum"})
		return q.Messages == 1
	})
	cancel()
}

func TestRequeueHitsDeliveryLimit(t *testing.T) {
	r, ch := setup(t)
	p := broker.NewPublisher(r.AMQPURL, true, log)
	defer func() { _ = p.Close() }()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var n atomic.Int32
	consume(t, r, ctx, func(_ context.Context, d broker.Delivery) error { n.Add(1); return d.Requeue() })
	_ = p.Publish(ctx, job.Job{DeliveryID: "dlv_1", Attempt: 1}, broker.PublishOptions{})
	testenv.WaitFor(t, 30*time.Second, func() bool {
		q, _ := ch.QueueDeclarePassive(broker.DeadQueue, true, false, false, false, amqp.Table{"x-queue-type": "quorum"})
		return q.Messages == 1
	})
	t.Logf("deliveries before dead-letter: %d", n.Load())
	if got := n.Load(); got < 20 || got > 21 {
		t.Fatalf("delivered %d times", got)
	}
}
