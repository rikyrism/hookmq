//go:build integration

package relay_test

import (
	"context"
	"fmt"
	"log/slog"
	"os/exec"
	"sync"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/rikyrism/hookmq/internal/broker"
	"github.com/rikyrism/hookmq/internal/relay"
	"github.com/rikyrism/hookmq/internal/store"
	"github.com/rikyrism/hookmq/internal/testenv"
)

var log = slog.New(slog.DiscardHandler)

func queued(t *testing.T, url string) int {
	conn, err := amqp.Dial(url)
	if err != nil {
		return -1
	}
	defer func() { _ = conn.Close() }()
	ch, _ := conn.Channel()
	q, err := ch.QueueDeclarePassive(broker.Queue, true, false, false, false, amqp.Table{"x-queue-type": "quorum"})
	if err != nil {
		return -1
	}
	return q.Messages
}

func seed(t *testing.T, s *store.Store, prefix string, n int) {
	ctx := context.Background()
	for i := range n {
		if _, _, _, err := s.CreateEvent(ctx, "e", []byte(`{}`), fmt.Sprintf("%s-%d", prefix, i)); err != nil {
			t.Fatal(err)
		}
	}
}

func TestRelay(t *testing.T) {
	r := testenv.StartRabbit(t)
	s := store.New(testenv.StartPostgres(t))
	_, _ = s.CreateEndpoint(context.Background(), "https://x.example", []string{"e"}, "whsec_AAAA")

	start := func(n int) (context.CancelFunc, *sync.WaitGroup) {
		ctx, cancel := context.WithCancel(context.Background())
		var wg sync.WaitGroup
		for range n {
			wg.Add(1)
			pub := broker.NewPublisher(r.AMQPURL, true, log)
			go func() {
				defer wg.Done()
				defer func() { _ = pub.Close() }()
				_ = (&relay.Relay{Store: s, Publisher: pub, Batch: 20, Interval: 50 * time.Millisecond, Log: log}).Run(ctx)
			}()
		}
		return cancel, &wg
	}

	t.Run("two relays publish each row once", func(t *testing.T) {
		seed(t, s, "a", 250)
		cancel, wg := start(2)
		testenv.WaitFor(t, 30*time.Second, func() bool { n, _, _ := s.OutboxStats(context.Background()); return n == 0 })
		cancel()
		wg.Wait()
		time.Sleep(time.Second)
		if got := queued(t, r.AMQPURL); got != 250 {
			t.Fatalf("queued %d", got)
		}
	})

	t.Run("broker outage keeps rows pending", func(t *testing.T) {
		id := r.Container.GetContainerID()
		cancel, wg := start(1)
		defer func() { cancel(); wg.Wait() }()
		if out, err := exec.Command("docker", "pause", id).CombinedOutput(); err != nil {
			t.Fatalf("pause: %v %s", err, out)
		}
		seed(t, s, "b", 10)
		time.Sleep(3 * time.Second)
		if n, _, _ := s.OutboxStats(context.Background()); n != 10 {
			_ = exec.Command("docker", "unpause", id).Run()
			t.Fatalf("pending during outage %d", n)
		}
		if out, err := exec.Command("docker", "unpause", id).CombinedOutput(); err != nil {
			t.Fatalf("unpause: %v %s", err, out)
		}
		testenv.WaitFor(t, 60*time.Second, func() bool { n, _, _ := s.OutboxStats(context.Background()); return n == 0 })
		testenv.WaitFor(t, 10*time.Second, func() bool { return queued(t, r.AMQPURL) == 260 })
	})
}
