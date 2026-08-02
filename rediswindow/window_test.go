package rediswindow

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/soyacen/ratelimit/internal/admission"
)

func windowClient(t *testing.T, addr string) *redis.Client {
	t.Helper()
	client := redis.NewClient(&redis.Options{
		Addr: addr, ContextTimeoutEnabled: true, MaxRetries: -1,
	})
	t.Cleanup(func() { _ = client.Close() })
	return client
}

func newWindowLimiter(t *testing.T, addr, namespace string, endpoints map[string][]WindowLimit) *Limiter {
	t.Helper()
	l, err := New(Config{Client: windowClient(t, addr), Namespace: namespace, Endpoints: endpoints})
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func checkAdmission(t *testing.T, l *Limiter, req admission.Request, want error) {
	t.Helper()
	_, done, err := l.Allow(t.Context(), req)
	if done != nil {
		done(admission.Success)
	}
	if !errors.Is(err, want) {
		t.Fatalf("Allow(%+v) = %v, want %v", req, err, want)
	}
}

func TestRedisWindowValidatesRules(t *testing.T) {
	client := windowClient(t, "")
	noTimeout := redis.NewClient(&redis.Options{})
	t.Cleanup(func() { _ = noTimeout.Close() })
	for _, tt := range []struct {
		name   string
		change func(*Config)
	}{
		{"no client", func(cfg *Config) { cfg.Client = nil }},
		{"nil client pointer", func(cfg *Config) { cfg.Client = (*redis.Client)(nil) }},
		{"client deadlines disabled", func(cfg *Config) { cfg.Client = noTimeout }},
		{"no namespace", func(cfg *Config) { cfg.Namespace = "" }},
		{"negative timeout", func(cfg *Config) { cfg.CommandTimeout = -time.Millisecond }},
		{"empty endpoint", func(cfg *Config) { cfg.Endpoints[""] = cfg.Endpoints["/orders"] }},
		{"empty policy", func(cfg *Config) { cfg.Endpoints["/orders"] = nil }},
		{"nonpositive window", func(cfg *Config) { cfg.Endpoints["/orders"][0].Window = 0 }},
		{"fractional milliseconds", func(cfg *Config) { cfg.Endpoints["/orders"][0].Window = time.Microsecond }},
		{"nonpositive request count", func(cfg *Config) { cfg.Endpoints["/orders"][0].Requests = 0 }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cfg := Config{Client: client, Namespace: t.Name(), Endpoints: map[string][]WindowLimit{
				"/orders": {{Window: time.Minute, Requests: 1}},
			}}
			tt.change(&cfg)
			if l, err := New(cfg); l != nil || err == nil {
				t.Fatalf("New returned %v, %v for invalid config", l, err)
			}
		})
	}
}

func TestRedisWindowAppliesAllRollingLimits(t *testing.T) {
	server := miniredis.RunT(t)
	l := newWindowLimiter(t, server.Addr(), "orders", map[string][]WindowLimit{
		"/orders": {
			{Window: time.Minute, Requests: 1},
			{Window: 24 * time.Hour, Requests: 10},
			{Window: time.Hour, Requests: 5},
		},
	})
	start := time.Date(2026, 12, 1, 12, 0, 30, 0, time.UTC)
	req := admission.Request{Endpoint: "/orders", BusinessKey: "user-42"}
	at := func(elapsed time.Duration, want error) {
		t.Helper()
		server.SetTime(start.Add(elapsed))
		checkAdmission(t, l, req, want)
	}

	at(0, nil)
	at(30*time.Second, admission.ErrLimited) // The calendar minute changed.
	at(time.Minute-time.Millisecond, admission.ErrLimited)
	for i := 1; i <= 4; i++ {
		at(time.Duration(i)*time.Minute, nil)
	}
	at(5*time.Minute, admission.ErrLimited) // Minute capacity has returned.
	at(time.Hour-time.Millisecond, admission.ErrLimited)
	for i := 0; i <= 4; i++ {
		at(time.Hour+time.Duration(i)*time.Minute, nil)
	}
	at(2*time.Hour+4*time.Minute, admission.ErrLimited) // Hour capacity has returned.
	at(24*time.Hour-time.Millisecond, admission.ErrLimited)
	at(24*time.Hour, nil)
	keys := server.Keys()
	if len(keys) != 1 {
		t.Fatalf("created %d Redis keys, want 1", len(keys))
	}
	if count, err := l.client.ZCard(t.Context(), keys[0]).Result(); count != 10 || err != nil {
		t.Fatalf("retained %d admissions with error %v, want 10", count, err)
	}
}

func TestRedisWindowIsolatesEndpointsBusinessValuesAndNamespaces(t *testing.T) {
	server := miniredis.RunT(t)
	policy := []WindowLimit{{Window: time.Hour, Requests: 1}}
	endpoints := map[string][]WindowLimit{"/orders": policy, "/reports": policy}
	l := newWindowLimiter(t, server.Addr(), "orders", endpoints)
	other := newWindowLimiter(t, server.Addr(), "other", endpoints)
	policy[0].Requests = 10
	delete(endpoints, "/orders")

	req := admission.Request{Endpoint: "/orders", BusinessKey: "alice@example.test"}
	checkAdmission(t, l, req, nil)
	checkAdmission(t, l, req, admission.ErrLimited)
	checkAdmission(t, other, req, nil)
	checkAdmission(t, l, admission.Request{Endpoint: "/orders", BusinessKey: "bob"}, nil)
	checkAdmission(t, l, admission.Request{Endpoint: "/reports", BusinessKey: req.BusinessKey}, nil)
	if keys := server.Keys(); len(keys) != 4 {
		t.Fatalf("created %d Redis keys, want 4", len(keys))
	}
}

func TestRedisWindowSharesAtomicQuotaAcrossInstances(t *testing.T) {
	server := miniredis.RunT(t)
	server.SetTime(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC))
	endpoints := map[string][]WindowLimit{"/orders": {{Window: time.Minute, Requests: 5}}}
	replicas := []*Limiter{
		newWindowLimiter(t, server.Addr(), "orders", endpoints),
		newWindowLimiter(t, server.Addr(), "orders", endpoints),
	}
	for _, replica := range replicas {
		if err := replica.client.Ping(t.Context()).Err(); err != nil {
			t.Fatal(err)
		}
	}

	const calls = 24
	results := make(chan error, calls)
	start := make(chan struct{})
	var pending sync.WaitGroup
	req := admission.Request{Endpoint: "/orders", BusinessKey: "same-user"}
	for i := range calls {
		pending.Go(func() {
			<-start
			_, _, err := replicas[i%len(replicas)].Allow(t.Context(), req)
			results <- err
		})
	}
	close(start)
	pending.Wait()
	close(results)
	var allowed int
	for err := range results {
		switch {
		case err == nil:
			allowed++
		case !errors.Is(err, admission.ErrLimited):
			t.Errorf("Allow returned %v", err)
		}
	}
	if allowed != 5 {
		t.Fatalf("got %d admissions across replicas, want 5", allowed)
	}
}

func TestRedisWindowRetriesAndExpiry(t *testing.T) {
	server := miniredis.RunT(t)
	start := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	server.SetTime(start)
	client := windowClient(t, server.Addr())
	key := "test-window"
	run := func(id string, expected int) {
		t.Helper()
		code, err := allowScript.Run(t.Context(), client, []string{key}, id, 60_000, 60_000, 1).Int()
		if err != nil || code != expected {
			t.Fatalf("script returned %d, %v, want %d", code, err, expected)
		}
	}
	run("request-1", 1)
	server.FastForward(59 * time.Second)
	server.SetTime(start.Add(59 * time.Second))
	run("request-2", 0)
	run("request-1", 1)
	if count, err := client.ZCard(t.Context(), key).Result(); count != 1 || err != nil {
		t.Fatalf("retained %d admissions with error %v, want 1", count, err)
	}
	if ttl := server.TTL(key); ttl != time.Second {
		t.Fatalf("retry or rejection changed TTL to %s, want 1s", ttl)
	}
	server.FastForward(time.Second)
	server.SetTime(start.Add(time.Minute))
	if server.Exists(key) {
		t.Fatal("admission history survived its idle expiry")
	}
	run("request-3", 1)
}

func TestRedisWindowSkipsRedisWithoutMatchingIdentity(t *testing.T) {
	server := miniredis.RunT(t)
	l := newWindowLimiter(t, server.Addr(), "orders", map[string][]WindowLimit{
		"/orders": {{Window: time.Minute, Requests: 1}},
	})
	server.Close()
	checkAdmission(t, l, admission.Request{Endpoint: "/orders"}, nil)
	checkAdmission(t, l, admission.Request{Endpoint: "/unconfigured", BusinessKey: "alice"}, nil)
	req := admission.Request{Endpoint: "/orders", BusinessKey: "alice"}
	checkAdmission(t, l, req, admission.ErrUnavailable)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, _, err := l.Allow(ctx, req); !errors.Is(err, context.Canceled) {
		t.Fatalf("Allow with canceled context returned %v", err)
	}
}
