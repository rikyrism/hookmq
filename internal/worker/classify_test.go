package worker

import (
	"errors"
	"math/rand/v2"
	"net/http"
	"testing"
	"time"
)

func TestClassify(t *testing.T) {
	cases := []struct {
		code int
		err  error
		want Outcome
	}{
		{200, nil, Success}, {204, nil, Success}, {410, nil, Gone},
		{301, nil, Retry}, {400, nil, Retry}, {408, nil, Retry}, {429, nil, Retry},
		{500, nil, Retry}, {503, nil, Retry}, {0, errors.New("timeout"), Retry},
	}
	for _, c := range cases {
		if got := Classify(c.code, c.err); got != c.want {
			t.Errorf("%d %v: got %v want %v", c.code, c.err, got, c.want)
		}
	}
}

func TestNextDelay(t *testing.T) {
	rnd := rand.New(rand.NewPCG(1, 2))
	s := []time.Duration{time.Second, 2 * time.Second, 4 * time.Second}
	for range 100 {
		d, ok := NextDelay(s, 1, 0, rnd)
		if !ok || d < 900*time.Millisecond || d > 1100*time.Millisecond {
			t.Fatalf("attempt 1: %s", d)
		}
		d, ok = NextDelay(s, 3, 0, rnd)
		if !ok || d < 3600*time.Millisecond || d > 4400*time.Millisecond {
			t.Fatalf("attempt 3: %s", d)
		}
	}
	if _, ok := NextDelay(s, 4, 0, rnd); ok {
		t.Fatal("attempt 4 should exhaust")
	}
	if d, _ := NextDelay(s, 1, 10*time.Second, rnd); d != 10*time.Second {
		t.Fatalf("retry-after: %s", d)
	}
	if d, _ := NextDelay(s, 1, 100*time.Hour, rnd); d != 24*time.Hour {
		t.Fatalf("retry-after cap: %s", d)
	}
}

func TestParseRetryAfter(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	if d := ParseRetryAfter("30", now); d != 30*time.Second {
		t.Fatal(d)
	}
	if d := ParseRetryAfter(now.Add(time.Minute).Format(http.TimeFormat), now); d != time.Minute {
		t.Fatal(d)
	}
	if d := ParseRetryAfter("junk", now); d != 0 {
		t.Fatal(d)
	}
}
