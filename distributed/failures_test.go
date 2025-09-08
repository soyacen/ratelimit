package distributed

import (
	"context"
	"errors"
	"fmt"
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
	return l
}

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
