//go:build integration

package api_test

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/rikyrism/hookmq/internal/api"
	"github.com/rikyrism/hookmq/internal/store"
	"github.com/rikyrism/hookmq/internal/testenv"
)

const key = "test-key"

type client struct {
	t   *testing.T
	url string
	s   *store.Store
}

func newClient(t *testing.T) *client {
	s := store.New(testenv.StartPostgres(t))
	srv := httptest.NewServer(api.NewServer(s, key, false, slog.New(slog.DiscardHandler)))
	t.Cleanup(srv.Close)
	return &client{t: t, url: srv.URL, s: s}
}

func (c *client) do(method, path, body string, hdr map[string]string) (int, string) {
	req, _ := http.NewRequest(method, c.url+path, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+key)
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		c.t.Fatal(err)
	}
	defer func() { _ = res.Body.Close() }()
	b, _ := io.ReadAll(res.Body)
	return res.StatusCode, string(b)
}

func TestAuth(t *testing.T) {
	c := newClient(t)
	req, _ := http.NewRequest("POST", c.url+"/v1/events", nil)
	res, _ := http.DefaultClient.Do(req)
	if res.StatusCode != 401 {
		t.Fatalf("no token: %d", res.StatusCode)
	}
	req.Header.Set("Authorization", "Bearer wrong")
	res, _ = http.DefaultClient.Do(req)
	if res.StatusCode != 401 {
		t.Fatalf("wrong token: %d", res.StatusCode)
	}
}

func TestEndpoints(t *testing.T) {
	c := newClient(t)
	if code, _ := c.do("POST", "/v1/endpoints", `{"url":"http://x.example","event_types":["a"]}`, nil); code != 422 {
		t.Fatalf("http url: %d", code)
	}
	code, body := c.do("POST", "/v1/endpoints", `{"url":"https://x.example/h","event_types":["a"]}`, nil)
	if code != 201 || !strings.Contains(body, `"secret":"whsec_`) {
		t.Fatalf("create: %d %s", code, body)
	}
	var ep struct{ ID string }
	_ = json.Unmarshal([]byte(body), &ep)
	code, body = c.do("GET", "/v1/endpoints/"+ep.ID, "", nil)
	if code != 200 || strings.Contains(body, "whsec_") {
		t.Fatalf("get leaks secret: %d %s", code, body)
	}
	code, body = c.do("PATCH", "/v1/endpoints/"+ep.ID, `{"status":"disabled"}`, nil)
	if code != 200 || !strings.Contains(body, `"status":"disabled"`) {
		t.Fatalf("patch: %d %s", code, body)
	}
}

func TestEvents(t *testing.T) {
	c := newClient(t)
	c.do("POST", "/v1/endpoints", `{"url":"https://x.example/h","event_types":["order.paid"]}`, nil)
	ev := `{"event_type":"order.paid","payload":{"id":1}}`
	if code, _ := c.do("POST", "/v1/events", ev, nil); code != 400 {
		t.Fatalf("missing key: %d", code)
	}
	if code, _ := c.do("POST", "/v1/events", `nope`, map[string]string{"Idempotency-Key": "x"}); code != 400 {
		t.Fatalf("bad json: %d", code)
	}
	big := `{"event_type":"e","payload":"` + strings.Repeat("a", api.MaxPayloadBytes+10) + `"}`
	if code, _ := c.do("POST", "/v1/events", big, map[string]string{"Idempotency-Key": "big"}); code != 413 {
		t.Fatalf("too large: %d", code)
	}

	var wg sync.WaitGroup
	var mu sync.Mutex
	codes := map[int]int{}
	bodies := map[string]bool{}
	for range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			code, body := c.do("POST", "/v1/events", ev, map[string]string{"Idempotency-Key": "k1"})
			mu.Lock()
			codes[code]++
			bodies[body] = true
			mu.Unlock()
		}()
	}
	wg.Wait()
	if codes[201] != 1 || codes[200] != 19 || len(bodies) != 1 {
		t.Fatalf("codes %v bodies %d", codes, len(bodies))
	}
}

func TestDeliveryAndReplay(t *testing.T) {
	c := newClient(t)
	c.do("POST", "/v1/endpoints", `{"url":"https://x.example/h","event_types":["e"]}`, nil)
	_, body := c.do("POST", "/v1/events", `{"event_type":"e","payload":{}}`, map[string]string{"Idempotency-Key": "k"})
	var resp struct {
		Deliveries []struct{ ID string }
	}
	_ = json.Unmarshal([]byte(body), &resp)
	id := resp.Deliveries[0].ID

	code, body := c.do("GET", "/v1/deliveries/"+id, "", nil)
	if code != 200 || !bytes.Contains([]byte(body), []byte(`"attempt_log":[]`)) {
		t.Fatalf("get: %d %s", code, body)
	}
	if code, _ := c.do("POST", "/v1/deliveries/"+id+"/replay", "", nil); code != 409 {
		t.Fatalf("replay pending: %d", code)
	}
	_ = c.s.MarkDelivery(t.Context(), id, store.StatusFailed, 9, nil, nil)
	if code, _ := c.do("POST", "/v1/deliveries/"+id+"/replay", "", nil); code != 202 {
		t.Fatalf("replay failed: %d", code)
	}
	if code, _ := c.do("GET", "/v1/deliveries/dlv_nope", "", nil); code != 404 {
		t.Fatalf("missing: %d", code)
	}
}
