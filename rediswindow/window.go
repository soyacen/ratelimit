// Package rediswindow implements Redis-backed rolling limits per endpoint and business value.
package rediswindow

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/soyacen/ratelimit/internal/admission"
	"github.com/soyacen/ratelimit/metrics"
)

//go:embed lua/allow.lua
var allowSource string

var allowScript = redis.NewScript(allowSource)

const limiterName = "redis_window"

// WindowLimit caps admissions during a rolling window of whole milliseconds.
type WindowLimit struct {
	Window   time.Duration
	Requests int
}

// Config defines the Redis client and immutable endpoint policies. Replicas
// sharing a Namespace must use identical policies.
type Config struct {
	Client         redis.UniversalClient // Must respect context deadlines.
	Namespace      string
	CommandTimeout time.Duration // Defaults to 100 milliseconds.
	Endpoints      map[string][]WindowLimit
	Metrics        *metrics.Recorder
}

type endpointPolicy struct {
	keyPrefix string
	args      []any // Longest window followed by (window, request limit) pairs.
}

// Limiter shares admission counts across replicas through Redis.
type Limiter struct {
	client    redis.UniversalClient
	timeout   time.Duration
	endpoints map[string]endpointPolicy
	metrics   *metrics.Recorder
}

// New validates and copies the endpoint policies without contacting Redis.
func New(cfg Config) (*Limiter, error) {
	if cfg.Client == nil || cfg.Namespace == "" {
		return nil, errors.New("Redis Client and Namespace are required")
	}
	switch client := cfg.Client.(type) {
	case *redis.Client:
		if client == nil || !client.Options().ContextTimeoutEnabled {
			return nil, errors.New("Redis client requires ContextTimeoutEnabled")
		}
	case *redis.ClusterClient:
		if client == nil || !client.Options().ContextTimeoutEnabled {
			return nil, errors.New("Redis cluster client requires ContextTimeoutEnabled")
		}
	case *redis.Ring:
		if client == nil || !client.Options().ContextTimeoutEnabled {
			return nil, errors.New("Redis ring client requires ContextTimeoutEnabled")
		}
	}
	if cfg.CommandTimeout < 0 {
		return nil, errors.New("Redis command timeout must be nonnegative")
	}
	if cfg.CommandTimeout == 0 {
		cfg.CommandTimeout = 100 * time.Millisecond
	}

	prefix := fmt.Sprintf("ratelimit:window:%x:", sha256.Sum256([]byte(cfg.Namespace)))
	endpoints := make(map[string]endpointPolicy, len(cfg.Endpoints))
	for endpoint, limits := range cfg.Endpoints {
		if endpoint == "" {
			return nil, errors.New("endpoint name must not be empty")
		}
		if len(limits) == 0 {
			return nil, fmt.Errorf("endpoint %q requires at least one window limit", endpoint)
		}
		args := make([]any, 1, 1+2*len(limits))
		var longest time.Duration
		for _, limit := range limits {
			if limit.Window <= 0 || limit.Window%time.Millisecond != 0 {
				return nil, fmt.Errorf("endpoint %q: Window must be positive and in whole milliseconds", endpoint)
			}
			// Redis Lua uses doubles. Keep request counts exactly representable.
			if limit.Requests <= 0 || int64(limit.Requests) > 1<<53-1 {
				return nil, fmt.Errorf("endpoint %q: Requests must be between 1 and 2^53-1", endpoint)
			}
			longest = max(longest, limit.Window)
			args = append(args, limit.Window.Milliseconds(), limit.Requests)
		}
		args[0] = longest.Milliseconds()
		endpoints[endpoint] = endpointPolicy{
			keyPrefix: fmt.Sprintf("%s%x:", prefix, sha256.Sum256([]byte(endpoint))),
			args:      args,
		}
	}
	return &Limiter{client: cfg.Client, timeout: cfg.CommandTimeout, endpoints: endpoints, metrics: cfg.Metrics}, nil
}

// Allow counts the request once if every window for the endpoint and business
// value has capacity. Completion records metrics and leaves the count intact.
func (l *Limiter) Allow(ctx context.Context, req admission.Request) (context.Context, admission.Done, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	policy, configured := l.endpoints[req.Endpoint]
	if !configured || req.BusinessKey == "" {
		return ctx, admission.Track(ctx, l.metrics, limiterName, "allowed", nil), nil
	}

	digest := sha256.Sum256([]byte(req.BusinessKey))
	key := policy.keyPrefix + hex.EncodeToString(digest[:])
	var requestID [16]byte
	rand.Read(requestID[:])
	args := make([]any, 1+len(policy.args))
	args[0] = hex.EncodeToString(requestID[:])
	copy(args[1:], policy.args)

	op, cancel := context.WithTimeout(ctx, l.timeout)
	defer cancel()
	code, err := allowScript.Run(op, l.client, []string{key}, args...).Int()
	if err != nil {
		if ctx.Err() != nil {
			return nil, nil, ctx.Err()
		}
		l.metrics.Decision(ctx, limiterName, "unavailable")
		return nil, nil, fmt.Errorf("%w: Redis window admission: %w", admission.ErrUnavailable, err)
	}
	switch code {
	case 0:
		l.metrics.Decision(ctx, limiterName, "window")
		return nil, nil, admission.Limited("rolling window")
	case 1:
		return ctx, admission.Track(ctx, l.metrics, limiterName, "allowed", nil), nil
	default:
		l.metrics.Decision(ctx, limiterName, "unavailable")
		return nil, nil, fmt.Errorf("%w: unexpected Redis window result %d", admission.ErrUnavailable, code)
	}
}
