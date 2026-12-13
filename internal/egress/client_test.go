package egress

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"testing"
	"time"
)

func TestValidateURL(t *testing.T) {
	cases := map[string]bool{
		"https://example.com/hook": true,
		"http://example.com/hook":  false,
		"ftp://example.com":        false,
		"https://u:p@example.com":  false,
		"https://":                 false,
	}
	for u, ok := range cases {
		if err := ValidateURL(u, false); (err == nil) != ok {
			t.Errorf("%s: err=%v", u, err)
		}
	}
	if err := ValidateURL("http://example.com", true); err != nil {
		t.Errorf("insecure allowed: %v", err)
	}
}

func TestCheckAddr(t *testing.T) {
	for _, a := range []string{"127.0.0.1:80", "10.0.0.1:80", "169.254.169.254:80", "[::1]:80", "100.64.0.1:80", "[fd00::1]:80", "[::ffff:127.0.0.1]:80"} {
		if err := checkAddr(a, nil); !errors.Is(err, ErrForbiddenAddress) {
			t.Errorf("%s: %v", a, err)
		}
	}
	if err := checkAddr("93.184.216.34:443", nil); err != nil {
		t.Errorf("public: %v", err)
	}
	if err := checkAddr("127.0.0.1:80", []netip.Prefix{netip.MustParsePrefix("127.0.0.0/8")}); err != nil {
		t.Errorf("allowed cidr: %v", err)
	}
}

func TestClientBlocksLoopback(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	defer srv.Close()
	_, err := NewClient(time.Second, nil).Get(srv.URL)
	if !errors.Is(err, ErrForbiddenAddress) {
		t.Fatalf("expected forbidden, got %v", err)
	}
}

func TestClientNoRedirect(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "https://example.com", http.StatusFound)
	}))
	defer srv.Close()
	c := NewClient(time.Second, []netip.Prefix{netip.MustParsePrefix("127.0.0.0/8")})
	res, err := c.Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	if res.StatusCode != http.StatusFound {
		t.Fatalf("status %d", res.StatusCode)
	}
}
