package distributed

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/soyacen/ratelimit/internal/admission"
)

// scriptHook emulates command replies and failures at the Redis protocol
// boundary while keeping the limiter's retry and cancellation logic real.
type scriptHook struct {
	process redis.ProcessHook
}

func (scriptHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h scriptHook) ProcessHook(_ redis.ProcessHook) redis.ProcessHook { return h.process }

func (scriptHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func hookedLimiter(t *testing.T, process redis.ProcessHook) *Limiter {
	t.Helper()
	client := redis.NewClient(&redis.Options{ContextTimeoutEnabled: true})
	client.AddHook(scriptHook{process: process})
	t.Cleanup(func() { _ = client.Close() })
	l, err := New(Config{
		Client: client, Namespace: t.Name(),
		LeaseTTL: 450 * time.Millisecond, CommandTimeout: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	l.saveSnapshot(Rules{Version: 1, Global: &Limit{Concurrent: 1, Fallback: 1}})
	return l
}

type serverError string

func (e serverError) Error() string { return string(e) }
func (serverError) RedisError()     {}

func TestCanceledRedisAdmissionCleansUpLateGrant(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	released := false
	l := hookedLimiter(t, func(ctx context.Context, cmd redis.Cmder) error {
		switch cmd.Args()[1] {
		case acquireScript.Hash():
			cancel()
			cmd.(*redis.Cmd).SetVal([]any{int64(1), "1"})
		case releaseScript.Hash():
			if err := ctx.Err(); err != nil {
				return fmt.Errorf("cleanup inherited cancellation: %w", err)
			}
			released = true
		default:
			return fmt.Errorf("unexpected command: %s", cmd.Name())
		}
		return nil
	})
	_, done, err := l.Allow(ctx, admission.Request{})
	if !errors.Is(err, context.Canceled) || done != nil || !released {
		t.Fatalf("late grant: error = %v, completion = %v, cleanup = %v", err, done != nil, released)
	}
}

func TestRedisConstructorRejectsInvalidLeaseConfiguration(t *testing.T) {
	client := redis.NewClient(&redis.Options{ContextTimeoutEnabled: true})
	unbounded := redis.NewClient(&redis.Options{})
	cluster := redis.NewClusterClient(&redis.ClusterOptions{})
	ring := redis.NewRing(&redis.RingOptions{})
	for _, c := range []redis.UniversalClient{client, unbounded, cluster, ring} {
		t.Cleanup(func() { _ = c.Close() })
	}
	for _, tt := range []struct {
		name   string
		config Config
	}{
		{"missing client", Config{Namespace: "orders"}},
		{"missing namespace", Config{Client: client}},
		{"standalone ignores deadlines", Config{Client: unbounded, Namespace: "orders"}},
		{"cluster ignores deadlines", Config{Client: cluster, Namespace: "orders"}},
		{"ring ignores deadlines", Config{Client: ring, Namespace: "orders"}},
		{"lease too short", Config{Client: client, Namespace: "orders", LeaseTTL: 250 * time.Millisecond}},
		{"fractional milliseconds", Config{Client: client, Namespace: "orders", LeaseTTL: time.Second + time.Nanosecond}},
		{"negative timeout", Config{Client: client, Namespace: "orders", CommandTimeout: -time.Millisecond}},
		{"negative fallback age", Config{Client: client, Namespace: "orders", FallbackMaxAge: -time.Second}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			l, err := New(tt.config)
			if err == nil || l != nil {
				t.Fatalf("constructor returned %v, %v for invalid config", l, err)
			}
		})
	}
	if _, err := New(Config{Client: client, Namespace: "orders"}); err != nil {
		t.Fatalf("default timing configuration was rejected: %v", err)
	}
}

func TestRedisRenewalRetriesTransientErrors(t *testing.T) {
	for _, tt := range []struct {
		name    string
		recover bool
	}{
		{"recover before deadline", true},
		{"cancel at deadline", false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var attempts atomic.Int32
			retried := make(chan struct{})
			l := hookedLimiter(t, func(_ context.Context, cmd redis.Cmder) error {
				switch cmd.Args()[1] {
				case acquireScript.Hash():
					cmd.(*redis.Cmd).SetVal([]any{int64(1), "1"})
				case renewScript.Hash():
					count := attempts.Add(1)
					if count == 2 {
						close(retried)
					}
					if count == 1 || !tt.recover {
						return io.ErrUnexpectedEOF
					}
					cmd.(*redis.Cmd).SetVal(int64(1))
				case releaseScript.Hash():
				default:
					return fmt.Errorf("unexpected command: %s", cmd.Name())
				}
				return nil
			})
			handler, done, err := l.Allow(t.Context(), admission.Request{})
			if err != nil {
				t.Fatal(err)
			}
			defer done(admission.Canceled)
			select {
			case <-retried:
			case <-time.After(3 * time.Second):
				t.Fatal("renewal did not retry")
			}
			if tt.recover {
				if err := handler.Err(); err != nil {
					t.Fatalf("handler canceled after a transient failure: %v", err)
				}
				return
			}
			select {
			case <-handler.Done():
				if cause := context.Cause(handler); !errors.Is(cause, ErrLeaseLost) {
					t.Fatalf("handler canceled with cause %v", cause)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("handler was not canceled after the lease deadline")
			}
		})
	}
}

func TestRedisBackendErrorOnlyUsesFreshFallback(t *testing.T) {
	for _, tt := range []struct {
		name    string
		failure error
		expired bool
		want    error
	}{
		{"protocol error", serverError("CROSSSLOT keys do not hash to the same slot"), false, admission.ErrUnavailable},
		{"cluster temporarily down", serverError("CLUSTERDOWN The cluster is down"), false, nil},
		{"expired fallback configuration", io.EOF, true, admission.ErrUnavailable},
	} {
		t.Run(tt.name, func(t *testing.T) {
			l := hookedLimiter(t, func(_ context.Context, cmd redis.Cmder) error {
				if cmd.Args()[1] == releaseScript.Hash() {
					return nil
				}
				return tt.failure
			})
			if tt.expired {
				l.cache.Store(&snapshot{
					rules: Rules{Version: 1, Global: &Limit{Concurrent: 1, Fallback: 1}},
					at:    time.Now().Add(-l.maxAge),
				})
			}
			_, done, err := l.Allow(t.Context(), admission.Request{})
			if done != nil {
				done(admission.Success)
			}
			if !errors.Is(err, tt.want) {
				t.Fatalf("admission error = %v, want %v", err, tt.want)
			}
		})
	}
}

func TestMalformedRedisAdmissionCannotUseFallback(t *testing.T) {
	for _, tt := range []struct {
		name  string
		reply []any
	}{
		{"truncated", []any{int64(1)}},
		{"invalid decision", []any{int64(5), "1"}},
		{"invalid version type", []any{int64(1), int64(1)}},
		{"invalid version value", []any{int64(1), "unknown"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var released int
			l := hookedLimiter(t, func(_ context.Context, cmd redis.Cmder) error {
				switch cmd.Args()[1] {
				case acquireScript.Hash():
					cmd.(*redis.Cmd).SetVal(tt.reply)
				case releaseScript.Hash():
					released++
				default:
					return fmt.Errorf("unexpected command: %s", cmd.Name())
				}
				return nil
			})
			_, done, err := l.Allow(t.Context(), admission.Request{})
			if !errors.Is(err, admission.ErrUnavailable) || done != nil {
				t.Fatalf("malformed admission returned completion %v and error %v", done != nil, err)
			}
			if released != 1 {
				t.Fatalf("attempted %d cleanups for an uncertain grant, want 1", released)
			}
		})
	}
}
