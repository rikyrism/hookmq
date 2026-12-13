package config

import (
	"errors"
	"fmt"
	"net/netip"
	"os"
	"strconv"
	"strings"
	"time"
)

const DefaultSchedule = "5s,5m,30m,2h,5h,10h,10h,10h"

type Config struct {
	DatabaseURL            string
	AMQPURL                string
	APIKey                 string
	HTTPAddr               string
	MetricsAddr            string
	RetrySchedule          []time.Duration
	WorkerPrefetch         int
	ShutdownTimeout        time.Duration
	DeliveryTimeout        time.Duration
	AllowInsecureEndpoints bool
	EgressAllowCIDRs       []netip.Prefix
	DeclareTopology        bool
}

func Load() (Config, error) {
	c := Config{
		DatabaseURL: os.Getenv("DATABASE_URL"),
		AMQPURL:     os.Getenv("AMQP_URL"),
		APIKey:      os.Getenv("API_KEY"),
		HTTPAddr:    env("HTTP_ADDR", ":8080"),
		MetricsAddr: env("METRICS_ADDR", ":9090"),
	}
	var err error
	if c.RetrySchedule, err = ParseSchedule(env("RETRY_SCHEDULE", DefaultSchedule)); err != nil {
		return c, fmt.Errorf("RETRY_SCHEDULE: %w", err)
	}
	if c.WorkerPrefetch, err = strconv.Atoi(env("WORKER_PREFETCH", "20")); err != nil || c.WorkerPrefetch < 1 {
		return c, errors.New("WORKER_PREFETCH: must be a positive integer")
	}
	if c.ShutdownTimeout, err = time.ParseDuration(env("SHUTDOWN_TIMEOUT", "30s")); err != nil {
		return c, fmt.Errorf("SHUTDOWN_TIMEOUT: %w", err)
	}
	if c.DeliveryTimeout, err = time.ParseDuration(env("DELIVERY_TIMEOUT", "15s")); err != nil {
		return c, fmt.Errorf("DELIVERY_TIMEOUT: %w", err)
	}
	if c.AllowInsecureEndpoints, err = strconv.ParseBool(env("ALLOW_INSECURE_ENDPOINTS", "false")); err != nil {
		return c, fmt.Errorf("ALLOW_INSECURE_ENDPOINTS: %w", err)
	}
	if c.DeclareTopology, err = strconv.ParseBool(env("DECLARE_TOPOLOGY", "true")); err != nil {
		return c, fmt.Errorf("DECLARE_TOPOLOGY: %w", err)
	}
	if v := os.Getenv("EGRESS_ALLOW_CIDRS"); v != "" {
		for _, s := range strings.Split(v, ",") {
			p, err := netip.ParsePrefix(strings.TrimSpace(s))
			if err != nil {
				return c, fmt.Errorf("EGRESS_ALLOW_CIDRS: %w", err)
			}
			c.EgressAllowCIDRs = append(c.EgressAllowCIDRs, p)
		}
	}
	return c, nil
}

func ParseSchedule(s string) ([]time.Duration, error) {
	if strings.TrimSpace(s) == "" {
		return nil, errors.New("empty schedule")
	}
	var out []time.Duration
	for _, part := range strings.Split(s, ",") {
		d, err := time.ParseDuration(strings.TrimSpace(part))
		if err != nil {
			return nil, err
		}
		if d <= 0 {
			return nil, fmt.Errorf("non-positive delay %q", part)
		}
		out = append(out, d)
	}
	return out, nil
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
