package signing

import (
	"strconv"
	"strings"
	"testing"
	"time"
)

// Vector from github.com/standard-webhooks/standard-webhooks/libraries/go/webhook_test.go
func TestSignReferenceVector(t *testing.T) {
	got, err := Sign("whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw", "msg_p5jXN8AQM9LWM0D4loKWxJek",
		time.Unix(1614265330, 0), []byte(`{"test": 2432232314}`))
	if err != nil {
		t.Fatal(err)
	}
	if want := "v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ1OE="; got != want {
		t.Fatalf("got %s want %s", got, want)
	}
}

func TestVerify(t *testing.T) {
	secret, err := NewSecret()
	if err != nil || !strings.HasPrefix(secret, "whsec_") {
		t.Fatalf("secret %q %v", secret, err)
	}
	now := time.Now()
	ts := strconv.FormatInt(now.Unix(), 10)
	body := []byte(`{"a":1}`)
	sig, _ := Sign(secret, "msg_1", now, body)

	if err := Verify(secret, "msg_1", ts, sig, body, 5*time.Minute, now); err != nil {
		t.Fatalf("valid: %v", err)
	}
	if err := Verify(secret, "msg_1", ts, sig, []byte(`{"a":2}`), 5*time.Minute, now); err != ErrInvalidSignature {
		t.Errorf("tampered body: %v", err)
	}
	if err := Verify(secret, "msg_1", ts, sig, body, 5*time.Minute, now.Add(6*time.Minute)); err != ErrTimestamp {
		t.Errorf("old timestamp: %v", err)
	}
	other, _ := NewSecret()
	if err := Verify(other, "msg_1", ts, sig, body, 5*time.Minute, now); err != ErrInvalidSignature {
		t.Errorf("wrong secret: %v", err)
	}
	if err := Verify(secret, "msg_1", ts, "v1,AAAA "+sig, body, 5*time.Minute, now); err != nil {
		t.Errorf("multiple signatures: %v", err)
	}
}
