package ratelimit_test

import (
	"context"
	"errors"
	"testing"

	"github.com/soyacen/ratelimit"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestLocalUpdateKeepsBalanceAndRejectsStaleRules(t *testing.T) {
	rules := ratelimit.LocalRules{Version: 1, Global: &ratelimit.Rate{QPS: 0.001, Burst: 1}}
	l, err := ratelimit.NewLocal(ratelimit.LocalConfig{Rules: rules})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := l.Allow(context.Background(), ratelimit.Request{}); err != nil {
		t.Fatal(err)
	}
	if err := l.Update(ratelimit.LocalRules{Version: 2, Global: &ratelimit.Rate{QPS: 0.002, Burst: 3}}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := l.Allow(context.Background(), ratelimit.Request{}); !errors.Is(err, ratelimit.ErrLimited) {
		t.Fatalf("update refilled an empty bucket: %v", err)
	}
	if err := l.Update(rules); err == nil {
		t.Fatal("stale rules were accepted")
	}
}

func TestBBRSlotIsSharedAndReleasedOnPanic(t *testing.T) {
	settings := ratelimit.DefaultBBRSettings()
	settings.WarmupInFlight, settings.HardInFlight = 1, 1
	l, err := ratelimit.NewBBR(ratelimit.BBRConfig{
		Settings: settings, CPUUsage: func() (float64, bool) { return 0, false },
	})
	if err != nil {
		t.Fatal(err)
	}
	intercept := ratelimit.NewGrpc(l)
	call := func(method string, handler grpc.UnaryHandler) error {
		_, err := intercept(context.Background(), nil, &grpc.UnaryServerInfo{FullMethod: method}, handler)
		return err
	}
	normal := func(context.Context, any) (any, error) { return struct{}{}, nil }
	func() {
		defer func() {
			if recover() != "handler panicked" {
				t.Error("middleware should propagate the handler's panic")
			}
		}()
		_ = call("/test.Service/One", func(context.Context, any) (any, error) {
			if err := call("/test.Service/Two", normal); status.Code(err) != codes.ResourceExhausted {
				t.Errorf("expected shared concurrency cap, got %v", err)
			}
			panic("handler panicked")
		})
	}()
	if err := call("/test.Service/Two", normal); err != nil {
		t.Fatalf("slot leaked on panic: %v", err)
	}
}
