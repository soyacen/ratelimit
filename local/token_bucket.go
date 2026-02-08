// Package local implements instance-local token bucket rate limiting.
package local

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"sync"
	"time"

	"github.com/soyacen/ratelimit/config"
	"github.com/soyacen/ratelimit/internal/admission"
	"github.com/soyacen/ratelimit/internal/tokenbucket"
	"github.com/soyacen/ratelimit/metrics"
)

// Rate defines the token bucket refill rate and maximum burst.
type Rate = tokenbucket.Rate

// Rules contains global and endpoint-specific rate limits for one instance.
type Rules struct {
	Version   uint64
	Global    *Rate
	Endpoints map[string]Rate
}

// Config holds the initial rules and optional telemetry.
type Config struct {
	Rules   Rules
	Metrics *metrics.Recorder
}

// Limiter groups the global and per-endpoint buckets in one instance.
type Limiter struct {
	mu        sync.Mutex
	rules     Rules
	global    *tokenbucket.Bucket
	endpoints map[string]*tokenbucket.Bucket
	metrics   *metrics.Recorder
}

// New constructs a local limiter from a validated snapshot.
func New(cfg Config) (*Limiter, error) {
	l := &Limiter{metrics: cfg.Metrics}
	if err := l.Update(cfg.Rules); err != nil {
		return nil, err
	}
	return l, nil
}

// Update installs a complete snapshot while retaining unchanged bucket state.
func (l *Limiter) Update(next Rules) error {
	if len(next.Endpoints) == 0 {
		next.Endpoints = nil
	} else {
		next.Endpoints = maps.Clone(next.Endpoints)
	}
	if next.Global != nil {
		rate := *next.Global
		if err := rate.Validate(); err != nil {
			return fmt.Errorf("global: %w", err)
		}
		next.Global = &rate
	}
	for endpoint, rate := range next.Endpoints {
		if endpoint == "" {
			return errors.New("endpoint name must not be empty")
		}
		if err := rate.Validate(); err != nil {
			return fmt.Errorf("endpoint %q: %w", endpoint, err)
		}
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	if err := config.CheckVersion(l.rules.Version, next.Version); err != nil {
		return err
	}
	if next.Version == l.rules.Version {
		if reflect.DeepEqual(l.rules, next) {
			return nil
		}
		return errors.New("different rules require a new configuration version")
	}

	now := time.Now()
	if next.Global == nil {
		l.global = nil
	} else {
		l.global = updateBucket(l.global, *next.Global, now)
	}
	endpoints := make(map[string]*tokenbucket.Bucket, len(next.Endpoints))
	for endpoint, rate := range next.Endpoints {
		endpoints[endpoint] = updateBucket(l.endpoints[endpoint], rate, now)
	}
	l.rules, l.endpoints = next, endpoints
	return nil
}

func updateBucket(bucket *tokenbucket.Bucket, rate tokenbucket.Rate, now time.Time) *tokenbucket.Bucket {
	if bucket == nil {
		return tokenbucket.New(rate, now)
	}
	bucket.SetRate(rate, now)
	return bucket
}

// Allow charges the global and endpoint buckets together if both have tokens.
func (l *Limiter) Allow(ctx context.Context, req admission.Request) (context.Context, admission.Done, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if reason := l.take(req.Endpoint); reason != "" {
		l.metrics.Decision(ctx, "local", reason)
		return nil, nil, admission.Limited(reason)
	}
	return ctx, admission.Track(ctx, l.metrics, "local", "allowed", nil), nil
}

func (l *Limiter) take(endpoint string) string {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	route := l.endpoints[endpoint]
	if l.global != nil && !l.global.Available(now) {
		return "global"
	}
	if route != nil && !route.Available(now) {
		return "endpoint"
	}
	if l.global != nil {
		l.global.Take()
	}
	if route != nil {
		route.Take()
	}
	return ""
}
