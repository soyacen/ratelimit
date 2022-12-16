package ratelimit_test

import (
	"context"
	"errors"
	"testing"

	"github.com/soyacen/ratelimit"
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
