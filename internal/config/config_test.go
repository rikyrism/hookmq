package config

import (
	"reflect"
	"testing"
	"time"
)

func TestParseSchedule(t *testing.T) {
	got, err := ParseSchedule("5s,5m,30m")
	if err != nil {
		t.Fatal(err)
	}
	want := []time.Duration{5 * time.Second, 5 * time.Minute, 30 * time.Minute}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v want %v", got, want)
	}
	for _, bad := range []string{"", "5s,-1m", "5s,,1m", "abc"} {
		if _, err := ParseSchedule(bad); err == nil {
			t.Errorf("expected error for %q", bad)
		}
	}
}

func TestLoadDefaults(t *testing.T) {
	c, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if len(c.RetrySchedule) != 8 || c.RetrySchedule[0] != 5*time.Second || c.RetrySchedule[7] != 10*time.Hour {
		t.Errorf("schedule %v", c.RetrySchedule)
	}
	if c.WorkerPrefetch != 20 || c.DeliveryTimeout != 15*time.Second || c.ShutdownTimeout != 30*time.Second {
		t.Errorf("defaults %+v", c)
	}
	if !c.DeclareTopology || len(c.EgressAllowCIDRs) != 0 {
		t.Errorf("defaults %+v", c)
	}
}

func TestLoadBadCIDR(t *testing.T) {
	t.Setenv("EGRESS_ALLOW_CIDRS", "10.0.0.0/8,bad")
	if _, err := Load(); err == nil {
		t.Fatal("expected error")
	}
}

func TestLoadCIDRs(t *testing.T) {
	t.Setenv("EGRESS_ALLOW_CIDRS", "10.0.0.0/8, 127.0.0.0/8")
	c, err := Load()
	if err != nil || len(c.EgressAllowCIDRs) != 2 {
		t.Fatalf("%v %v", c.EgressAllowCIDRs, err)
	}
}
