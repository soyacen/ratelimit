package distributed_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/soyacen/ratelimit"
	"github.com/soyacen/ratelimit/config"
	"github.com/soyacen/ratelimit/distributed"
)

func newLimiter(t *testing.T, addr string) *distributed.Limiter {
	t.Helper()
	client := redis.NewClient(&redis.Options{
		Addr: addr, ContextTimeoutEnabled: true, DialTimeout: 150 * time.Millisecond,
		MaxRetries: -1, Protocol: 2, DisableIdentity: true,
	})
	t.Cleanup(func() { _ = client.Close() })
	l, err := ratelimit.NewRedis(ratelimit.RedisConfig{
		Client: client, Namespace: t.Name(), LeaseTTL: 750 * time.Millisecond,
		CommandTimeout: 150 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func admit(t *testing.T, l *distributed.Limiter, endpoint string) (context.Context, ratelimit.Done) {
	t.Helper()
	ctx, done, err := l.Allow(context.Background(), ratelimit.Request{Endpoint: endpoint})
	if err != nil {
		t.Fatalf("admit %q: %v", endpoint, err)
	}
	t.Cleanup(func() { done(ratelimit.Success) })
	return ctx, done
}

func expectDenied(t *testing.T, l *distributed.Limiter, endpoint string, want error) {
	t.Helper()
	_, done, err := l.Allow(context.Background(), ratelimit.Request{Endpoint: endpoint})
	if done != nil {
		done(ratelimit.Success)
	}
	if !errors.Is(err, want) {
		t.Fatalf("admit %q: got %v, want %v", endpoint, err, want)
	}
}

func TestRedisConcurrentInstancesShareOneCeiling(t *testing.T) {
	server := miniredis.RunT(t)
	limiters := []*distributed.Limiter{newLimiter(t, server.Addr()), newLimiter(t, server.Addr())}
	ctx := context.Background()
	if err := limiters[0].Update(ctx, ratelimit.RedisRules{
		Version: 1, Global: &ratelimit.RedisLimit{Concurrent: 3},
	}); err != nil {
		t.Fatal(err)
	}
	start := make(chan struct{})
	release := make(chan struct{})
	var attempted, finished sync.WaitGroup
	var admitted atomic.Int64
	for i := range 24 {
		attempted.Add(1)
		finished.Add(1)
		go func() {
			defer finished.Done()
			<-start
			_, done, err := limiters[i%2].Allow(ctx, ratelimit.Request{Endpoint: "/test"})
			if err == nil {
				admitted.Add(1)
			} else if !errors.Is(err, ratelimit.ErrLimited) {
				t.Errorf("unexpected admission result: %v", err)
			}
			attempted.Done()
			if done != nil {
				<-release
				done(ratelimit.Success)
			}
		}()
	}
	close(start)
	attempted.Wait()
	close(release)
	finished.Wait()
	if got := admitted.Load(); got != 3 {
		t.Fatalf("admitted %d, want 3", got)
	}
}

func TestRedisNewRouteRuleAppliesWithoutLocalRefresh(t *testing.T) {
	server := miniredis.RunT(t)
	a := newLimiter(t, server.Addr())
	b := newLimiter(t, server.Addr())
	ctx := context.Background()
	if err := a.Update(ctx, ratelimit.RedisRules{Version: 1}); err != nil {
		t.Fatal(err)
	}
	_, before := admit(t, b, "/added")
	before(ratelimit.Success)
	if err := a.Update(ctx, ratelimit.RedisRules{
		Version: 2, Endpoints: map[string]ratelimit.RedisLimit{"/added": {Concurrent: 1}},
	}); err != nil {
		t.Fatal(err)
	}
	admit(t, a, "/added")
	expectDenied(t, b, "/added", ratelimit.ErrLimited)
}

func TestRedisAuthoritativeLimitsAndAtomicScopes(t *testing.T) {
	server := miniredis.RunT(t)
	a := newLimiter(t, server.Addr())
	b := newLimiter(t, server.Addr())
	expectDenied(t, b, "/orders", ratelimit.ErrUnavailable)
	rules := ratelimit.RedisRules{
		Version: 1, Global: &ratelimit.RedisLimit{Concurrent: 2},
		Endpoints: map[string]ratelimit.RedisLimit{"/orders": {Concurrent: 1}},
	}
	if err := a.Update(context.Background(), rules); err != nil {
		t.Fatal(err)
	}
	_, first := admit(t, a, "/orders")
	expectDenied(t, b, "/orders", ratelimit.ErrLimited)
	_, second := admit(t, b, "/other")
	expectDenied(t, a, "/other", ratelimit.ErrLimited)

	rules.Version, rules.Global = 2, &ratelimit.RedisLimit{Concurrent: 1}
	if err := a.Update(context.Background(), rules); err != nil {
		t.Fatal(err)
	}
	first(ratelimit.Success)
	expectDenied(t, b, "/other", ratelimit.ErrLimited)
	second(ratelimit.Success)
	_, complete := admit(t, b, "/other")
	complete(ratelimit.Success)
	rules.Version = 1
	stale := newLimiter(t, server.Addr())
	if err := stale.Update(context.Background(), rules); !errors.Is(err, config.ErrStaleVersion) {
		t.Fatalf("Redis did not fence a stale writer: %v", err)
	}
}

func TestRedisRuleUpdateIsIdempotentAndRejectsConflict(t *testing.T) {
	server := miniredis.RunT(t)
	a := newLimiter(t, server.Addr())
	b := newLimiter(t, server.Addr())
	rules := ratelimit.RedisRules{Version: 1, Global: &ratelimit.RedisLimit{Concurrent: 1}}
	if err := a.Update(t.Context(), rules); err != nil {
		t.Fatal(err)
	}
	if err := b.Update(t.Context(), rules); err != nil {
		t.Fatalf("retry of identical rules: %v", err)
	}
	for _, invalid := range []ratelimit.RedisRules{
		{Version: 1, Global: &ratelimit.RedisLimit{Concurrent: 2}},
		{Version: 2, Global: &ratelimit.RedisLimit{Concurrent: 0}},
		{Version: 2, Endpoints: map[string]ratelimit.RedisLimit{"": {Concurrent: 1}}},
		{Version: 2, Endpoints: map[string]ratelimit.RedisLimit{"/orders": {Concurrent: 1, Fallback: -1}}},
	} {
		if err := b.Update(t.Context(), invalid); err == nil {
			t.Fatalf("accepted conflicting or invalid rules: %+v", invalid)
		}
	}
	admit(t, b, "/orders")
	expectDenied(t, a, "/other", ratelimit.ErrLimited)
}

func TestRedisRenewsAndCancelsOnLostLease(t *testing.T) {
	server := miniredis.RunT(t)
	a := newLimiter(t, server.Addr())
	b := newLimiter(t, server.Addr())
	if err := a.Update(context.Background(), ratelimit.RedisRules{
		Version: 1, Global: &ratelimit.RedisLimit{Concurrent: 1},
	}); err != nil {
		t.Fatal(err)
	}
	ctx, done := admit(t, a, "/slow")
	timer := time.NewTimer(950 * time.Millisecond)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		t.Fatalf("slow request lost its lease: %v", context.Cause(ctx))
	case <-timer.C:
	}
	expectDenied(t, b, "/other", ratelimit.ErrLimited)
	for _, key := range server.Keys() {
		if strings.Contains(key, ":permit:") {
			server.Del(key)
		}
	}
	select {
	case <-ctx.Done():
		if !errors.Is(context.Cause(ctx), ratelimit.ErrLeaseLost) {
			t.Fatalf("unexpected cancellation cause: %v", context.Cause(ctx))
		}
	case <-time.After(time.Second):
		t.Fatal("lease loss did not cancel the handler")
	}
	done(ratelimit.Canceled)
	_, complete := admit(t, b, "/other")
	complete(ratelimit.Success)
}

func TestRedisCanceledHandlerKeepsSlotUntilCompletion(t *testing.T) {
	server := miniredis.RunT(t)
	a := newLimiter(t, server.Addr())
	b := newLimiter(t, server.Addr())
	if err := a.Update(t.Context(), ratelimit.RedisRules{
		Version: 1, Global: &ratelimit.RedisLimit{Concurrent: 1},
	}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	handler, done, err := a.Allow(ctx, ratelimit.Request{Endpoint: "/work"})
	if err != nil {
		t.Fatal(err)
	}
	defer done(ratelimit.Canceled)
	cancel()
	if !errors.Is(handler.Err(), context.Canceled) {
		t.Fatalf("handler context error = %v", handler.Err())
	}
	expectDenied(t, b, "/other", ratelimit.ErrLimited)
	done(ratelimit.Canceled)
	admit(t, b, "/other")

	if _, _, err := a.Allow(ctx, ratelimit.Request{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled request returned %v", err)
	}
}

func TestRedisFallbackRequiresEveryMatchingRuleToOptIn(t *testing.T) {
	server := miniredis.RunT(t)
	l := newLimiter(t, server.Addr())
	if err := l.Update(context.Background(), ratelimit.RedisRules{
		Version: 1, Global: &ratelimit.RedisLimit{Concurrent: 2, Fallback: 1},
		Endpoints: map[string]ratelimit.RedisLimit{"/strict": {Concurrent: 2}},
	}); err != nil {
		t.Fatal(err)
	}
	server.Close()
	expectDenied(t, l, "/strict", ratelimit.ErrUnavailable)
	_, done := admit(t, l, "/fallback")
	expectDenied(t, l, "/fallback", ratelimit.ErrLimited)
	done(ratelimit.Success)
	admit(t, l, "/fallback")
}

func TestRedisObservedRevisionInvalidatesOlderFallbackSnapshot(t *testing.T) {
	server := miniredis.RunT(t)
	a := newLimiter(t, server.Addr())
	b := newLimiter(t, server.Addr())
	rules := ratelimit.RedisRules{Version: 1, Global: &ratelimit.RedisLimit{Concurrent: 1, Fallback: 1}}
	if err := a.Update(t.Context(), rules); err != nil {
		t.Fatal(err)
	}
	if err := b.Refresh(t.Context()); err != nil {
		t.Fatal(err)
	}
	rules.Version, rules.Global.Fallback = 2, 0
	if err := a.Update(t.Context(), rules); err != nil {
		t.Fatal(err)
	}

	// Keep the authoritative version readable by the admission script, but
	// prevent the replica from refreshing the serialized fallback snapshot.
	for _, key := range server.Keys() {
		if strings.HasSuffix(key, ":rules") {
			server.HSet(key, "snapshot", "not JSON")
		}
	}
	if err := b.Refresh(t.Context()); err == nil {
		t.Fatal("invalid serialized snapshot was accepted")
	}
	_, done := admit(t, b, "/work")
	done(ratelimit.Success)
	server.Close()
	expectDenied(t, b, "/work", ratelimit.ErrUnavailable)
}
