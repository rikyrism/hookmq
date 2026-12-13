package broker

import (
	"context"
	"log/slog"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/rikyrism/hookmq/internal/job"
)

type Delivery struct {
	Job         job.Job
	Redelivered bool
	raw         amqp.Delivery
}

func (d Delivery) Ack() error     { return d.raw.Ack(false) }
func (d Delivery) Reject() error  { return d.raw.Reject(false) }
func (d Delivery) Requeue() error { return d.raw.Reject(true) }

type Handler func(context.Context, Delivery) error

type Consumer struct {
	url      string
	queue    string
	prefetch int
	declare  bool
	log      *slog.Logger
}

func NewConsumer(url string, prefetch int, declare bool, log *slog.Logger) *Consumer {
	return &Consumer{url: url, queue: Queue, prefetch: prefetch, declare: declare, log: log}
}

func (c *Consumer) WithQueue(q string) *Consumer {
	c.queue = q
	return c
}

func (c *Consumer) Run(ctx context.Context, handle Handler) error {
	backoff := 500 * time.Millisecond
	for {
		err := c.session(ctx, handle)
		if ctx.Err() != nil {
			return nil
		}
		c.log.Warn("consumer disconnected, reconnecting", "err", err, "in", backoff)
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, 30*time.Second)
	}
}

func (c *Consumer) session(ctx context.Context, handle Handler) error {
	conn, err := amqp.DialConfig(c.url, amqp.Config{Heartbeat: 10 * time.Second, Dial: amqp.DefaultDial(5 * time.Second), Properties: amqp.Table{"connection_name": "hookmq-consumer"}})
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	if err := ch.Qos(c.prefetch, 0, false); err != nil {
		return err
	}
	if c.declare {
		if err := DeclareTopology(ch); err != nil {
			return err
		}
	}
	deliveries, err := ch.ConsumeWithContext(context.WithoutCancel(ctx), c.queue, "", false, false, false, false, nil)
	if err != nil {
		return err
	}
	c.log.Info("consumer started", "queue", c.queue, "prefetch", c.prefetch)

	var wg sync.WaitGroup
	defer wg.Wait()
	hctx := context.WithoutCancel(ctx)
	closed := conn.NotifyClose(make(chan *amqp.Error, 1))
	for {
		select {
		case <-ctx.Done():
			_ = ch.Cancel("", false)
			wg.Wait()
			return nil
		case err := <-closed:
			return err
		case d, ok := <-deliveries:
			if !ok {
				return amqp.ErrClosed
			}
			j, err := job.Decode(d.Body)
			if err != nil {
				c.log.Error("dropping malformed message", "err", err, "message_id", d.MessageId)
				_ = d.Reject(false)
				continue
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := handle(hctx, Delivery{Job: j, Redelivered: d.Redelivered, raw: d}); err != nil {
					c.log.Error("handler failed", "err", err, "delivery_id", j.DeliveryID)
				}
			}()
		}
	}
}
