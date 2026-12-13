package worker

import (
	"math/rand/v2"
	"net/http"
	"strconv"
	"time"
)

type Outcome int

const (
	Success Outcome = iota
	Retry
	Gone
)

func (o Outcome) String() string {
	switch o {
	case Success:
		return "success"
	case Gone:
		return "gone"
	default:
		return "retry"
	}
}

func Classify(statusCode int, err error) Outcome {
	switch {
	case err != nil:
		return Retry
	case statusCode >= 200 && statusCode < 300:
		return Success
	case statusCode == http.StatusGone:
		return Gone
	default:
		return Retry
	}
}

const maxRetryAfter = 24 * time.Hour

func NextDelay(schedule []time.Duration, attempt int, retryAfter time.Duration, rnd *rand.Rand) (time.Duration, bool) {
	if attempt < 1 || attempt > len(schedule) {
		return 0, false
	}
	base := schedule[attempt-1]
	jitter := 1 + (rnd.Float64()*0.2 - 0.1)
	d := time.Duration(float64(base) * jitter)
	return max(d, min(retryAfter, maxRetryAfter)), true
}

func ParseRetryAfter(v string, now time.Time) time.Duration {
	if v == "" {
		return 0
	}
	if s, err := strconv.Atoi(v); err == nil && s > 0 {
		return time.Duration(s) * time.Second
	}
	if t, err := http.ParseTime(v); err == nil && t.After(now) {
		return t.Sub(now)
	}
	return 0
}
