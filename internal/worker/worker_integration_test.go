//go:build integration

package worker_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"sync"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/rikyrism/hookmq/internal/broker"
	"github.com/rikyrism/hookmq/internal/egress"
	"github.com/rikyrism/hookmq/internal/job"
	"github.com/rikyrism/hookmq/internal/relay"
	"github.com/rikyrism/hookmq/internal/signing"
	"github.com/rikyrism/hookmq/internal/store"
	"github.com/rikyrism/hookmq/internal/testenv"
	"github.com/rikyrism/hookmq/internal/worker"
)

var log = slog.New(slog.DiscardHandler)

type receiver struct {
	mu      sync.Mutex
	codes   []int
	calls   int
	ids     []string
	secret  string
	badSigs int
	srv     *httptest.Server
}

func newReceiver(t *testing.T, codes ...int) *receiver {
	r := &receiver{codes: codes}
	r.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		body, _ := io.ReadAll(req.Body)
		r.mu.Lock()
		defer r.mu.Unlock()
		if r.secret != "" {
			if err := signing.Verify(r.secret, req.Header.Get("webhook-id"), req.Header.Get("webhook-timestamp"),
				req.Header.Get("webhook-signature"), body, time.Minute, time.Now()); err != nil {
				r.badSigs++
			}
		}
		code := 200
		if r.calls < len(r.codes) {
			code = r.codes[r.calls]
		} else if len(r.codes) > 0 {
			code = r.codes[len(r.codes)-1]
		}
		r.calls++
		r.ids = append(r.ids, req.Header.Get("webhook-id"))
		w.WriteHeader(code)
	}))
	t.Cleanup(r.srv.Close)
	return r
}

func (r *receiver) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls
}

type env struct {
	rabbit *testenv.Rabbit
	store  *store.Store
	ch     *amqp.Channel
}

func newEnv(t *testing.T) *env {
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
	return &env{rabbit: r, store: store.New(testenv.StartPostgres(t)), ch: ch}
}

func (e *env) run(t *testing.T, client *http.Client, afterSend func(job.Job) error) {
	ctx, cancel := context.WithCancel(context.Background())
	pub := broker.NewPublisher(e.rabbit.AMQPURL, true, log)
	w := &worker.Worker{Store: e.store, Publisher: pub, Client: client, Schedule: []time.Duration{time.Second, time.Second}, Log: log, AfterSend: afterSend}
	rl := &relay.Relay{Store: e.store, Publisher: pub, Batch: 50, Interval: 50 * time.Millisecond, Log: log}
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); _ = rl.Run(ctx) }()
	go func() { defer wg.Done(); _ = broker.NewConsumer(e.rabbit.AMQPURL, 10, true, log).Run(ctx, w.Handle) }()
	t.Cleanup(func() { cancel(); wg.Wait(); _ = pub.Close(); _, _ = e.ch.QueuePurge(broker.DeadQueue, false) })
}

func allowLocal() *http.Client {
	return egress.NewClient(5*time.Second, []netip.Prefix{netip.MustParsePrefix("127.0.0.0/8")})
}

func (e *env) event(t *testing.T, rcv *receiver, key string) (store.Endpoint, string) {
	ctx := context.Background()
	secret, _ := signing.NewSecret()
	ep, err := e.store.CreateEndpoint(ctx, rcv.srv.URL, []string{"evt." + key}, secret)
	if err != nil {
		t.Fatal(err)
	}
	rcv.mu.Lock()
	rcv.secret = secret
	rcv.mu.Unlock()
	_, dels, _, err := e.store.CreateEvent(ctx, "evt."+key, []byte(`{"key":"`+key+`"}`), key)
	if err != nil || len(dels) != 1 {
		t.Fatalf("event: %v %d", err, len(dels))
	}
	return ep, dels[0].ID
}

func (e *env) waitStatus(t *testing.T, id, status string, within time.Duration) store.Delivery {
	var d store.Delivery
	testenv.WaitFor(t, within, func() bool {
		d, _, _ = e.store.GetDelivery(context.Background(), id)
		return d.Status == status
	})
	return d
}

func (e *env) deadCount() int {
	q, err := e.ch.QueueDeclarePassive(broker.DeadQueue, true, false, false, false, amqp.Table{"x-queue-type": "quorum"})
	if err != nil {
		return -1
	}
	return q.Messages
}

func TestWorker(t *testing.T) {
	e := newEnv(t)

	t.Run("success", func(t *testing.T) {
		e.run(t, allowLocal(), nil)
		rcv := newReceiver(t, 204)
		_, id := e.event(t, rcv, "success")
		d := e.waitStatus(t, id, store.StatusDelivered, 10*time.Second)
		if d.Attempts != 1 || rcv.count() != 1 || rcv.badSigs != 0 || !strings.HasPrefix(rcv.ids[0], "msg_") {
			t.Fatalf("%+v calls=%d bad=%d", d, rcv.count(), rcv.badSigs)
		}
	})

	t.Run("retry then success", func(t *testing.T) {
		e.run(t, allowLocal(), nil)
		rcv := newReceiver(t, 500, 500, 200)
		_, id := e.event(t, rcv, "retry")
		d := e.waitStatus(t, id, store.StatusDelivered, 15*time.Second)
		_, attempts, _ := e.store.GetDelivery(context.Background(), id)
		if d.Attempts != 3 || len(attempts) != 3 || rcv.ids[0] != rcv.ids[2] {
			t.Fatalf("%+v attempts=%d ids=%v", d, len(attempts), rcv.ids)
		}
	})

	t.Run("exhausted goes to dead queue", func(t *testing.T) {
		e.run(t, allowLocal(), nil)
		rcv := newReceiver(t, 500)
		_, id := e.event(t, rcv, "exhausted")
		d := e.waitStatus(t, id, store.StatusFailed, 15*time.Second)
		testenv.WaitFor(t, 5*time.Second, func() bool { return e.deadCount() == 1 })
		if d.Attempts != 3 || rcv.count() != 3 {
			t.Fatalf("%+v calls=%d", d, rcv.count())
		}
	})

	t.Run("410 disables endpoint", func(t *testing.T) {
		e.run(t, allowLocal(), nil)
		rcv := newReceiver(t, 410)
		ep, id := e.event(t, rcv, "gone")
		e.waitStatus(t, id, store.StatusFailed, 10*time.Second)
		got, _ := e.store.GetEndpoint(context.Background(), ep.ID)
		if got.Status != store.EndpointDisabled || e.deadCount() != 0 {
			t.Fatalf("endpoint %s dead %d", got.Status, e.deadCount())
		}
	})

	t.Run("endpoint disabled during retry delay", func(t *testing.T) {
		e.run(t, allowLocal(), nil)
		rcv := newReceiver(t, 500)
		ep, id := e.event(t, rcv, "cancel")
		testenv.WaitFor(t, 10*time.Second, func() bool { return rcv.count() == 1 })
		_ = e.store.SetEndpointStatus(context.Background(), ep.ID, store.EndpointDisabled)
		e.waitStatus(t, id, store.StatusCancelled, 10*time.Second)
		time.Sleep(time.Second)
		if rcv.count() != 1 {
			t.Fatalf("calls after disable: %d", rcv.count())
		}
	})

	t.Run("crash after 2xx redelivers same webhook-id", func(t *testing.T) {
		var once sync.Once
		crashed := make(chan struct{})
		e.run(t, allowLocal(), func(job.Job) error {
			var err error
			once.Do(func() { err = errors.New("simulated crash"); close(crashed) })
			return err
		})
		rcv := newReceiver(t, 200)
		_, id := e.event(t, rcv, "crash")
		<-crashed
		e.rabbit.CloseConnections(t)
		e.waitStatus(t, id, store.StatusDelivered, 20*time.Second)
		if rcv.count() != 2 || rcv.ids[0] != rcv.ids[1] {
			t.Fatalf("calls=%d ids=%v", rcv.count(), rcv.ids)
		}
	})

	t.Run("ssrf blocked", func(t *testing.T) {
		e.run(t, egress.NewClient(5*time.Second, nil), nil)
		rcv := newReceiver(t, 200)
		_, id := e.event(t, rcv, "ssrf")
		testenv.WaitFor(t, 10*time.Second, func() bool {
			_, attempts, _ := e.store.GetDelivery(context.Background(), id)
			return len(attempts) > 0 && attempts[0].Error != nil && strings.Contains(*attempts[0].Error, "forbidden address")
		})
		if rcv.count() != 0 {
			t.Fatalf("receiver was called %d times", rcv.count())
		}
	})
}
