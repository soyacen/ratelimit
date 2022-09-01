// Package local implements instance-local token bucket rate limiting.
package local

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/soyacen/ratelimit/internal/admission"
	"github.com/soyacen/ratelimit/internal/tokenbucket"
)

// Rate defines the token bucket refill rate and maximum burst.
type Rate = tokenbucket.Rate

// Rules contains global and endpoint-specific rate limits for one instance.
type Rules struct {
	Global    *Rate
	Endpoints map[string]Rate
}

// Config holds the initial rules and optional telemetry.
type Config struct {
	Rules Rules
}

// Limiter groups the global and per-endpoint buckets in one instance.
type Limiter struct {
	mu        sync.Mutex
	global    *tokenbucket.Bucket
	endpoints map[string]*tokenbucket.Bucket
}

// New constructs a local limiter from a validated snapshot.
func New(cfg Config) (*Limiter, error) {
	l := &Limiter{}
	if err := l.configure(cfg.Rules); err != nil {
		return nil, err
	}
	return l, nil
}

func (l *Limiter) configure(next Rules) error {
	if len(next.Endpoints) == 0 {
		next.Endpoints = nil
	} else {
		endpoints := make(map[string]Rate, len(next.Endpoints))
		for endpoint, rate := range next.Endpoints {
			endpoints[endpoint] = rate
		}
		next.Endpoints = endpoints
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

	now := time.Now()
	if next.Global == nil {
		l.global = nil
	} else {
		l.global = tokenbucket.New(*next.Global, now)
	}
	endpoints := make(map[string]*tokenbucket.Bucket, len(next.Endpoints))
	for endpoint, rate := range next.Endpoints {
		endpoints[endpoint] = tokenbucket.New(rate, now)
	}
	l.endpoints = endpoints
	return nil
}

// Allow charges the global and endpoint buckets together if both have tokens.
func (l *Limiter) Allow(ctx context.Context, req admission.Request) (context.Context, admission.Done, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if reason := l.take(req.Endpoint); reason != "" {
		return nil, nil, admission.Limited(reason)
	}
	return ctx, nil, nil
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
