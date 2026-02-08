// Package distributed provides Redis-backed, cross-instance concurrency limits.
package distributed

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/soyacen/ratelimit/config"
	"github.com/soyacen/ratelimit/internal/admission"
	"github.com/soyacen/ratelimit/metrics"
)

//go:embed lua/update.lua
var updateSource string

//go:embed lua/acquire.lua
var acquireSource string

//go:embed lua/renew.lua
var renewSource string

//go:embed lua/release.lua
var releaseSource string

var (
	updateScript  = redis.NewScript(updateSource)
	acquireScript = redis.NewScript(acquireSource)
	renewScript   = redis.NewScript(renewSource)
	releaseScript = redis.NewScript(releaseSource)
)

// ErrLeaseLost is the cancellation cause when a handler no longer has a confirmed lease.
var ErrLeaseLost = errors.New("Redis concurrency lease lost")

// Limit is a cluster concurrency ceiling. A positive Fallback enables
// degradation to that process-local concurrency ceiling during an outage.
type Limit struct {
	Concurrent int
	Fallback   int
}

// Rules is a complete versioned snapshot. A nil Global disables the global cap.
type Rules struct {
	Version   uint64
	Global    *Limit
	Endpoints map[string]Limit
}

// Config selects the Redis service namespace, lease timings and telemetry.
// All replicas of a service must use the same namespace.
type Config struct {
	Client         redis.UniversalClient // Must respect context deadlines.
	Namespace      string
	LeaseTTL       time.Duration
	CommandTimeout time.Duration
	FallbackMaxAge time.Duration
	Metrics        *metrics.Recorder
}

type snapshot struct {
	rules Rules
	at    time.Time
}

// Limiter reserves each request in Redis for its complete handler lifetime.
type Limiter struct {
	client  redis.UniversalClient
	prefix  string
	ttl     time.Duration
	timeout time.Duration
	maxAge  time.Duration
	metrics *metrics.Recorder
	seen    atomic.Uint64
	cache   atomic.Pointer[snapshot]
	loading atomic.Bool

	mu        sync.Mutex
	inFlight  int
	endpoints map[string]int
}

type lease struct {
	id       string
	global   string
	endpoint string
	permit   string
	mask     int64
	start    time.Time
}

// New creates a Redis limiter without writing rules. Publish an initial
// snapshot with Update before serving traffic for a new namespace.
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
	if cfg.LeaseTTL == 0 {
		cfg.LeaseTTL = 30 * time.Second
	}
	if cfg.CommandTimeout == 0 {
		cfg.CommandTimeout = 100 * time.Millisecond
	}
	if cfg.FallbackMaxAge == 0 {
		cfg.FallbackMaxAge = 30 * time.Second
	}
	if cfg.LeaseTTL%time.Millisecond != 0 || cfg.CommandTimeout < time.Millisecond ||
		cfg.LeaseTTL/3 <= cfg.CommandTimeout {
		return nil, errors.New("lease TTL must be in whole milliseconds and longer than three command timeouts")
	}
	if cfg.FallbackMaxAge < 0 {
		return nil, errors.New("fallback snapshot maximum age must be positive")
	}
	// Every key for a service shares the same Redis Cluster hash slot.
	return &Limiter{
		client: cfg.Client, prefix: fmt.Sprintf("ratelimit:{%x}:", sha256.Sum256([]byte(cfg.Namespace))),
		ttl: cfg.LeaseTTL, timeout: cfg.CommandTimeout, maxAge: cfg.FallbackMaxAge,
		metrics: cfg.Metrics, endpoints: make(map[string]int),
	}, nil
}

func endpointField(endpoint string) string {
	return fmt.Sprintf("endpoint:%x", sha256.Sum256([]byte(endpoint)))
}

func validateLimit(limit Limit) error {
	// Lua numbers are doubles. Allow only exactly representable counts.
	if limit.Concurrent < 1 || int64(limit.Concurrent) > 1<<53-1 || limit.Fallback < 0 {
		return errors.New("Concurrent must be between 1 and 2^53-1 and Fallback must be nonnegative")
	}
	return nil
}

// Update publishes a full snapshot. Stale writes and conflicting revisions
// are refused. A rollback publishes the previous settings at a new version.
func (l *Limiter) Update(ctx context.Context, next Rules) error {
	if err := config.CheckVersion(l.seen.Load(), next.Version); err != nil {
		return err
	}
	next.Endpoints = maps.Clone(next.Endpoints)
	if len(next.Endpoints) == 0 {
		next.Endpoints = nil
	}
	fields := make([]any, 0, 2+2*len(next.Endpoints))
	if next.Global != nil {
		global := *next.Global
		if err := validateLimit(global); err != nil {
			return fmt.Errorf("global: %w", err)
		}
		next.Global = &global
		fields = append(fields, "global", global.Concurrent)
	}
	for endpoint, policy := range next.Endpoints {
		if endpoint == "" {
			return errors.New("endpoint name must not be empty")
		}
		if err := validateLimit(policy); err != nil {
			return fmt.Errorf("endpoint %q: %w", endpoint, err)
		}
		fields = append(fields, endpointField(endpoint), policy.Concurrent)
	}
	data, err := json.Marshal(next)
	if err != nil {
		return err
	}
	op, cancel := l.commandContext(ctx)
	defer cancel()
	args := append([]any{strconv.FormatUint(next.Version, 10), data}, fields...)
	code, err := updateScript.Run(op, l.client, []string{l.prefix + "rules", l.prefix + "pending"}, args...).Int()
	if err != nil {
		return fmt.Errorf("publish Redis limiter configuration: %w", err)
	}
	switch code {
	case 1:
		l.saveSnapshot(next)
		return nil
	case -1:
		return config.ErrStaleVersion
	case -2:
		return errors.New("different Redis rules require a new configuration version")
	default:
		return fmt.Errorf("invalid Redis publish result %d", code)
	}
}

// Refresh loads the current rules for local fallback. Healthy admissions always
// evaluate the rules directly in Redis.
func (l *Limiter) Refresh(ctx context.Context) error {
	op, cancel := l.commandContext(ctx)
	defer cancel()
	data, err := l.client.HGet(op, l.prefix+"rules", "snapshot").Bytes()
	if err != nil {
		return fmt.Errorf("read Redis limiter configuration: %w", err)
	}
	var current Rules
	if err := json.Unmarshal(data, &current); err != nil {
		return err
	}
	if err := config.CheckVersion(l.seen.Load(), current.Version); err != nil {
		return err
	}
	l.saveSnapshot(current)
	return nil
}

func (l *Limiter) observe(version uint64) {
	for last := l.seen.Load(); version > last; last = l.seen.Load() {
		if l.seen.CompareAndSwap(last, version) {
			return
		}
	}
}

func (l *Limiter) saveSnapshot(rules Rules) {
	l.observe(rules.Version)
	next := &snapshot{rules: rules, at: time.Now()}
	for current := l.cache.Load(); rules.Version >= l.seen.Load(); current = l.cache.Load() {
		if current != nil && (current.rules.Version > rules.Version || current.at.After(next.at)) {
			return
		}
		if l.cache.CompareAndSwap(current, next) {
			return
		}
	}
}

func (l *Limiter) refreshIfNeeded(ctx context.Context, version uint64) {
	l.observe(version)
	s := l.cache.Load()
	if s != nil && s.rules.Version >= version && time.Since(s.at) < l.maxAge/2 {
		return
	}
	if l.loading.CompareAndSwap(false, true) {
		defer l.loading.Store(false)
		_ = l.Refresh(ctx)
	}
}

func (l *Limiter) commandContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, l.timeout)
}

// Allow atomically reserves the matching Redis limits and starts lease renewal.
func (l *Limiter) Allow(ctx context.Context, req admission.Request) (context.Context, admission.Done, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	endpoint := req.Endpoint
	grant, version, err := l.acquire(ctx, endpoint)
	if err != nil {
		l.release(ctx, grant)
		if ctx.Err() == nil && isOutage(err) {
			enabled, available := l.reserveFallback(endpoint)
			if enabled && available {
				return ctx, admission.Track(ctx, l.metrics, "redis", "degraded", func(admission.Result) {
					l.track(endpoint, -1)
				}), nil
			}
			if enabled {
				l.metrics.Decision(ctx, "redis", "fallback_concurrency")
				return nil, nil, admission.Limited("Redis fallback concurrency")
			}
		}
		if ctx.Err() != nil {
			return nil, nil, ctx.Err()
		}
		l.metrics.Decision(ctx, "redis", "unavailable")
		return nil, nil, fmt.Errorf("%w: %w", admission.ErrUnavailable, err)
	}
	if grant.mask >= -1 {
		l.refreshIfNeeded(ctx, version)
	}
	if grant.mask == -2 {
		l.metrics.Decision(ctx, "redis", "unavailable")
		return nil, nil, fmt.Errorf("%w: Redis configuration is missing or stale", admission.ErrUnavailable)
	}
	if grant.mask == -1 {
		l.metrics.Decision(ctx, "redis", "concurrency")
		return nil, nil, admission.Limited("Redis concurrency")
	}
	if ctx.Err() != nil || (grant.mask > 0 && !time.Now().Before(l.leaseDeadline(grant.start))) {
		if grant.mask > 0 {
			l.release(ctx, grant)
		}
		if ctx.Err() != nil {
			return nil, nil, ctx.Err()
		}
		return nil, nil, fmt.Errorf("%w: %w", admission.ErrUnavailable, ErrLeaseLost)
	}
	return l.start(ctx, endpoint, grant)
}

func (l *Limiter) acquire(ctx context.Context, endpoint string) (lease, uint64, error) {
	field := endpointField(endpoint)
	id := rand.Text()
	grant := lease{
		id: id, global: l.prefix + "active:global", endpoint: l.prefix + "active:" + field,
		permit: l.prefix + "permit:" + id, start: time.Now(),
	}
	op, cancel := l.commandContext(ctx)
	defer cancel()
	values, err := acquireScript.Run(op, l.client,
		[]string{l.prefix + "rules", grant.global, grant.endpoint, grant.permit},
		id, l.ttl.Milliseconds(), strconv.FormatUint(l.seen.Load(), 10), field).Slice()
	if err != nil {
		return grant, 0, err
	}
	if len(values) != 2 {
		return grant, 0, errors.New("invalid Redis admission response")
	}
	var ok bool
	grant.mask, ok = values[0].(int64)
	if !ok || grant.mask < -2 || grant.mask > 3 {
		return grant, 0, errors.New("invalid Redis admission decision")
	}
	version, ok := values[1].(string)
	if !ok {
		return grant, 0, errors.New("invalid Redis configuration version")
	}
	if grant.mask == -2 {
		return grant, 0, nil
	}
	number, err := strconv.ParseUint(version, 10, 64)
	if err != nil || number == 0 {
		return grant, 0, errors.New("invalid Redis configuration version")
	}
	return grant, number, nil
}

func (l *Limiter) track(endpoint string, delta int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.inFlight += delta
	l.endpoints[endpoint] += delta
	if l.endpoints[endpoint] == 0 {
		delete(l.endpoints, endpoint)
	}
}

func (l *Limiter) reserveFallback(endpoint string) (enabled, available bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	snapshot := l.cache.Load()
	if snapshot == nil || snapshot.rules.Version != l.seen.Load() || time.Since(snapshot.at) >= l.maxAge {
		return false, false
	}
	global := snapshot.rules.Global
	route, hasRoute := snapshot.rules.Endpoints[endpoint]
	if (global == nil && !hasRoute) || (global != nil && global.Fallback == 0) || (hasRoute && route.Fallback == 0) {
		return false, false
	}
	if (global != nil && l.inFlight >= global.Fallback) || (hasRoute && l.endpoints[endpoint] >= route.Fallback) {
		return true, false
	}
	l.inFlight++
	l.endpoints[endpoint]++
	return true, true
}

func isOutage(err error) bool {
	var network net.Error
	if errors.As(err, &network) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, redis.ErrClosed) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	for _, reason := range []string{"LOADING", "CLUSTERDOWN", "MASTERDOWN", "READONLY", "TRYAGAIN"} {
		if redis.HasErrorPrefix(err, reason) {
			return true
		}
	}
	return false
}
