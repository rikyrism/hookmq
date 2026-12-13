//go:build integration

package store_test

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/rikyrism/hookmq/internal/store"
	"github.com/rikyrism/hookmq/internal/testenv"
)

func newStore(t *testing.T) *store.Store {
	return store.New(testenv.StartPostgres(t))
}

func TestCreateEventFanout(t *testing.T) {
	ctx := context.Background()
	s := newStore(t)
	a, _ := s.CreateEndpoint(ctx, "https://a.example/hook", []string{"order.paid"}, "whsec_AAAA")
	b, _ := s.CreateEndpoint(ctx, "https://b.example/hook", []string{"order.paid", "order.refunded"}, "whsec_AAAA")
	c, _ := s.CreateEndpoint(ctx, "https://c.example/hook", []string{"order.paid"}, "whsec_AAAA")
	_, _ = s.CreateEndpoint(ctx, "https://d.example/hook", []string{"other"}, "whsec_AAAA")
	if err := s.SetEndpointStatus(ctx, c.ID, store.EndpointDisabled); err != nil {
		t.Fatal(err)
	}

	m, dels, created, err := s.CreateEvent(ctx, "order.paid", []byte(`{"id":1}`), "k1")
	if err != nil || !created {
		t.Fatalf("created=%v err=%v", created, err)
	}
	if len(dels) != 2 || dels[0].EndpointID == c.ID || dels[1].EndpointID == c.ID {
		t.Fatalf("deliveries %+v", dels)
	}
	got := map[string]bool{dels[0].EndpointID: true, dels[1].EndpointID: true}
	if !got[a.ID] || !got[b.ID] {
		t.Fatalf("wrong endpoints %+v", dels)
	}

	m2, dels2, created2, err := s.CreateEvent(ctx, "order.paid", []byte(`{"id":1}`), "k1")
	if err != nil || created2 || m2.ID != m.ID || len(dels2) != 2 {
		t.Fatalf("idempotent replay: %v %v %v", created2, m2.ID, err)
	}
	if n, _, _ := s.OutboxStats(ctx); n != 2 {
		t.Fatalf("outbox pending %d", n)
	}
}

func TestCreateEventConcurrentSameKey(t *testing.T) {
	ctx := context.Background()
	s := newStore(t)
	_, _ = s.CreateEndpoint(ctx, "https://a.example/hook", []string{"e"}, "whsec_AAAA")
	var wg sync.WaitGroup
	ids := make([]string, 20)
	createdCount := 0
	var mu sync.Mutex
	for i := range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			m, _, created, err := s.CreateEvent(ctx, "e", []byte(`{}`), "same")
			if err != nil {
				t.Error(err)
				return
			}
			mu.Lock()
			ids[i] = m.ID
			if created {
				createdCount++
			}
			mu.Unlock()
		}()
	}
	wg.Wait()
	if createdCount != 1 {
		t.Fatalf("created %d times", createdCount)
	}
	for _, id := range ids {
		if id != ids[0] {
			t.Fatalf("ids differ: %v", ids)
		}
	}
	if n, _, _ := s.OutboxStats(ctx); n != 1 {
		t.Fatalf("outbox pending %d", n)
	}
}

func TestClaimOutboxSkipLocked(t *testing.T) {
	ctx := context.Background()
	s := newStore(t)
	_, _ = s.CreateEndpoint(ctx, "https://a.example/hook", []string{"e"}, "whsec_AAAA")
	for i := range 50 {
		_, _, _, _ = s.CreateEvent(ctx, "e", []byte(`{}`), "k"+string(rune('A'+i)))
	}
	seen := map[int64]int{}
	var mu sync.Mutex
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				n, err := s.ClaimOutbox(ctx, 7, func(rows []store.OutboxRow) ([]int64, error) {
					ids := make([]int64, len(rows))
					mu.Lock()
					for i, r := range rows {
						seen[r.ID]++
						ids[i] = r.ID
					}
					mu.Unlock()
					return ids, nil
				})
				if err != nil {
					t.Error(err)
					return
				}
				if n == 0 {
					return
				}
			}
		}()
	}
	wg.Wait()
	if len(seen) != 50 {
		t.Fatalf("claimed %d rows", len(seen))
	}
	for id, c := range seen {
		if c != 1 {
			t.Fatalf("row %d claimed %d times", id, c)
		}
	}
}

func TestClaimOutboxPartialFailureKeepsRows(t *testing.T) {
	ctx := context.Background()
	s := newStore(t)
	_, _ = s.CreateEndpoint(ctx, "https://a.example/hook", []string{"e"}, "whsec_AAAA")
	_, _, _, _ = s.CreateEvent(ctx, "e", []byte(`{}`), "k1")
	_, _, _, _ = s.CreateEvent(ctx, "e", []byte(`{}`), "k2")
	_, err := s.ClaimOutbox(ctx, 10, func(rows []store.OutboxRow) ([]int64, error) {
		return []int64{rows[0].ID}, errors.New("broker down")
	})
	if err == nil {
		t.Fatal("expected error")
	}
	if n, _, _ := s.OutboxStats(ctx); n != 1 {
		t.Fatalf("pending %d", n)
	}
}

func TestDeliveryLifecycleAndReplay(t *testing.T) {
	ctx := context.Background()
	s := newStore(t)
	ep, _ := s.CreateEndpoint(ctx, "https://a.example/hook", []string{"e"}, "whsec_AAAA")
	_, dels, _, _ := s.CreateEvent(ctx, "e", []byte(`{"x":1}`), "k1")
	id := dels[0].ID

	d, e, m, err := s.LoadDelivery(ctx, id)
	if err != nil || e.ID != ep.ID || string(m.Payload) != `{"x":1}` || d.Status != store.StatusPending {
		t.Fatalf("load: %+v %+v %s %v", d, e, m.Payload, err)
	}
	if err := s.ReplayDelivery(ctx, id); !errors.Is(err, store.ErrNotReplayable) {
		t.Fatalf("replay pending: %v", err)
	}
	code := 500
	_ = s.RecordAttempt(ctx, store.Attempt{DeliveryID: id, Attempt: 1, StatusCode: &code, DurationMS: 12})
	_ = s.MarkDelivery(ctx, id, store.StatusFailed, 1, &code, nil)
	got, attempts, err := s.GetDelivery(ctx, id)
	if err != nil || got.Status != store.StatusFailed || len(attempts) != 1 || *attempts[0].StatusCode != 500 {
		t.Fatalf("get: %+v %+v %v", got, attempts, err)
	}
	if err := s.ReplayDelivery(ctx, id); err != nil {
		t.Fatal(err)
	}
	got, _, _ = s.GetDelivery(ctx, id)
	if got.Status != store.StatusPending || got.Attempts != 0 {
		t.Fatalf("after replay %+v", got)
	}
	if n, _, _ := s.OutboxStats(ctx); n != 2 {
		t.Fatalf("pending %d", n)
	}
	if _, _, _, err := s.LoadDelivery(ctx, "dlv_missing"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("missing: %v", err)
	}
}
