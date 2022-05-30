// Package local implements instance-local token bucket rate limiting.
package local

import (
	"context"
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
	Global *Rate
}

// Config holds the initial rules and optional telemetry.
type Config struct {
	Rules Rules
}

// Limiter groups the global and per-endpoint buckets in one instance.
type Limiter struct {
	mu     sync.Mutex
	global *tokenbucket.Bucket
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
	if next.Global != nil {
		rate := *next.Global
		if err := rate.Validate(); err != nil {
			return fmt.Errorf("global: %w", err)
		}
		next.Global = &rate
	}

	now := time.Now()
	if next.Global == nil {
		l.global = nil
	} else {
		l.global = tokenbucket.New(*next.Global, now)
	}
	return nil
}

// Allow charges the instance-wide token bucket.
func (l *Limiter) Allow(ctx context.Context, _ admission.Request) (context.Context, admission.Done, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if reason := l.take(); reason != "" {
		return nil, nil, admission.Limited(reason)
	}
	return ctx, nil, nil
}

func (l *Limiter) take() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	if l.global != nil && !l.global.Available(now) {
		return "global"
	}
	if l.global != nil {
		l.global.Take()
	}
	return ""
}
