//go:build integration

package spike

import (
	"context"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/rikyrism/hookmq/internal/testenv"
)

func setup(t *testing.T, r *testenv.Rabbit) (*amqp.Connection, *amqp.Channel) {
	conn, err := amqp.Dial(r.AMQPURL)
	if err != nil {
		t.Fatal(err)
	}
	ch, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ch.QueueDeclare("spike.q", true, false, false, false, amqp.Table{"x-queue-type": "quorum"}); err != nil {
		t.Fatal(err)
	}
	if err := ch.Confirm(false); err != nil {
		t.Fatal(err)
	}
	return conn, ch
}

func publish(t *testing.T, ch *amqp.Channel, at time.Time) {
	dc, err := ch.PublishWithDeferredConfirmWithContext(context.Background(), "", "spike.q", false, false, amqp.Publishing{
		Body:         []byte("x"),
		DeliveryMode: amqp.Persistent,
		Headers:      amqp.Table{"x-opt-delivery-time": at.UnixMilli()},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !dc.Wait() {
		t.Fatal("not confirmed")
	}
}

func waitMsg(ch *amqp.Channel, within time.Duration) bool {
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		_, ok, _ := ch.Get("spike.q", true)
		if ok {
			return true
		}
		time.Sleep(100 * time.Millisecond)
	}
	return false
}

func TestDelayedDelivery_HeaderLong(t *testing.T) {
	r := testenv.StartRabbit(t)
	_, ch := setup(t, r)
	publish(t, ch, time.Now().Add(3*time.Second))
	if waitMsg(ch, 2*time.Second) {
		t.Fatal("delivered too early")
	}
	if !waitMsg(ch, 4*time.Second) {
		t.Fatal("not delivered")
	}
}

func TestDelayedDelivery_FarFuture(t *testing.T) {
	r := testenv.StartRabbit(t)
	_, ch := setup(t, r)
	publish(t, ch, time.Now().Add(24*time.Hour))
	if waitMsg(ch, 2*time.Second) {
		t.Fatal("delivered too early")
	}
	q, err := ch.QueueDeclarePassive("spike.q", true, false, false, false, amqp.Table{"x-queue-type": "quorum"})
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("passive declare messages=%d", q.Messages)
	n, err := ch.QueuePurge("spike.q", false)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("purged=%d", n)
	if n != 1 {
		t.Fatalf("expected the delayed message to be held, purged %d", n)
	}
}

func TestDelayedDelivery_SurvivesRestart(t *testing.T) {
	r := testenv.StartRabbit(t)
	conn, ch := setup(t, r)
	publish(t, ch, time.Now().Add(5*time.Second))
	_ = conn.Close()
	ctx := context.Background()
	timeout := 30 * time.Second
	if err := r.Container.Stop(ctx, &timeout); err != nil {
		t.Fatal(err)
	}
	if err := r.Container.Start(ctx); err != nil {
		t.Fatal(err)
	}
	url, err := r.Container.AmqpURL(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var c2 *amqp.Connection
	for i := 0; i < 60; i++ {
		if c2, err = amqp.Dial(url); err == nil {
			break
		}
		time.Sleep(time.Second)
	}
	if err != nil {
		t.Fatal(err)
	}
	ch2, _ := c2.Channel()
	if !waitMsg(ch2, 30*time.Second) {
		t.Fatal("lost after restart")
	}
}
