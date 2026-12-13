package broker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/rikyrism/hookmq/internal/job"
)

var ErrNotConfirmed = errors.New("publish not confirmed by broker")

type PublishOptions struct {
	DeliverAt time.Time
}

type Message struct {
	Job  job.Job
	Opts PublishOptions
}

type Publisher struct {
	url     string
	declare bool
	log     *slog.Logger

	mu      sync.Mutex
	conn    *amqp.Connection
	ch      *amqp.Channel
	returns chan amqp.Return
}

func NewPublisher(url string, declare bool, log *slog.Logger) *Publisher {
	return &Publisher{url: url, declare: declare, log: log}
}

func (p *Publisher) Publish(ctx context.Context, j job.Job, opts PublishOptions) error {
	return p.PublishBatch(ctx, []Message{{Job: j, Opts: opts}})[0]
}

func (p *Publisher) PublishBatch(ctx context.Context, msgs []Message) []error {
	errs := make([]error, len(msgs))
	p.mu.Lock()
	defer p.mu.Unlock()

	ch, err := p.channel()
	if err != nil {
		for i := range errs {
			errs[i] = err
		}
		return errs
	}

	confirms := make([]*amqp.DeferredConfirmation, len(msgs))
	for i, m := range msgs {
		body, err := m.Job.Encode()
		if err != nil {
			errs[i] = err
			continue
		}
		pub := amqp.Publishing{
			ContentType:  "application/json",
			DeliveryMode: amqp.Persistent,
			MessageId:    m.Job.MessageID(),
			Timestamp:    time.Now(),
			Body:         body,
		}
		if !m.Opts.DeliverAt.IsZero() {
			pub.Headers = amqp.Table{HeaderDeliveryTime: m.Opts.DeliverAt.UnixMilli()}
		}
		confirms[i], errs[i] = ch.PublishWithDeferredConfirmWithContext(ctx, Exchange, RoutingKey, true, false, pub)
	}

	failed := false
	for i, dc := range confirms {
		if dc == nil {
			failed = failed || errs[i] != nil
			continue
		}
		ok, err := dc.WaitContext(ctx)
		switch {
		case err != nil:
			errs[i] = fmt.Errorf("%w: %v", ErrNotConfirmed, err)
			failed = true
		case !ok:
			errs[i] = ErrNotConfirmed
		}
	}

	returned := map[string]bool{}
	for drained := false; !drained; {
		select {
		case r, ok := <-p.returns:
			if !ok {
				drained = true
				break
			}
			returned[r.MessageId] = true
		default:
			drained = true
		}
	}
	for i, m := range msgs {
		if errs[i] == nil && returned[m.Job.MessageID()] {
			errs[i] = fmt.Errorf("%w: unroutable", ErrNotConfirmed)
		}
	}
	if failed {
		p.reset()
	}
	return errs
}

func (p *Publisher) channel() (*amqp.Channel, error) {
	if p.ch != nil && !p.ch.IsClosed() && p.conn != nil && !p.conn.IsClosed() {
		return p.ch, nil
	}
	p.reset()
	conn, err := amqp.DialConfig(p.url, amqp.Config{Heartbeat: 10 * time.Second, Dial: amqp.DefaultDial(5 * time.Second), Properties: amqp.Table{"connection_name": "hookmq-publisher"}})
	if err != nil {
		return nil, err
	}
	ch, err := conn.Channel()
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	if err := ch.Confirm(false); err != nil {
		_ = conn.Close()
		return nil, err
	}
	if p.declare {
		if err := DeclareTopology(ch); err != nil {
			_ = conn.Close()
			return nil, err
		}
	}
	p.returns = ch.NotifyReturn(make(chan amqp.Return, 1024))
	p.conn, p.ch = conn, ch
	p.log.Info("publisher connected")
	return ch, nil
}

func (p *Publisher) reset() {
	if p.conn != nil {
		_ = p.conn.Close()
	}
	p.conn, p.ch = nil, nil
}

func (p *Publisher) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.reset()
	return nil
}
