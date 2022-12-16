package local_test

import (
	"context"
	"errors"
	"testing"

	"github.com/soyacen/ratelimit/config"
	"github.com/soyacen/ratelimit/internal/admission"
	"github.com/soyacen/ratelimit/local"
)

func TestLocalRejectsInvalidInitialRules(t *testing.T) {
	for _, tt := range []struct {
		name  string
		rules local.Rules
	}{
		{"zero version", local.Rules{}},
		{"invalid global rate", local.Rules{Version: 1, Global: &local.Rate{Burst: 1}}},
		{"empty endpoint", local.Rules{Version: 1, Endpoints: map[string]local.Rate{"": {QPS: 1, Burst: 1}}}},
		{"invalid endpoint rate", local.Rules{Version: 1, Endpoints: map[string]local.Rate{"/test": {QPS: 1}}}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			l, err := local.New(local.Config{Rules: tt.rules})
			if err == nil || l != nil {
				t.Fatalf("constructor returned %v, %v for invalid rules", l, err)
			}
		})
	}
}

func TestLocalSnapshotChangesPreserveExistingBuckets(t *testing.T) {
	rate := local.Rate{QPS: 0.0001, Burst: 1}
	rules := local.Rules{Version: 2, Global: &rate, Endpoints: map[string]local.Rate{"/orders": rate}}
	l, err := local.New(local.Config{Rules: rules})
	if err != nil {
		t.Fatal(err)
	}
	if err := l.Update(rules); err != nil {
		t.Fatalf("retry of the same snapshot: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, _, err := l.Allow(ctx, admission.Request{Endpoint: "/orders"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled request returned %v", err)
	}
	admit := func(endpoint string, want error) {
		t.Helper()
		_, _, err := l.Allow(context.Background(), admission.Request{Endpoint: endpoint})
		if !errors.Is(err, want) {
			t.Fatalf("admission for %s returned %v, want %v", endpoint, err, want)
		}
	}

	rate.Burst = 99
	delete(rules.Endpoints, "/orders")
	if err := l.Update(rules); err == nil {
		t.Fatal("a different ruleset was accepted with the active version")
	}
	admit("/orders", nil)
	admit("/reports", admission.ErrLimited)

	snapshot := local.Rules{Version: 3, Endpoints: map[string]local.Rate{
		"/orders":  {QPS: 0.0001, Burst: 2},
		"/reports": {QPS: 0.0001, Burst: 1},
	}}
	if err := l.Update(snapshot); err != nil {
		t.Fatal(err)
	}
	admit("/orders", admission.ErrLimited)
	admit("/unconfigured", nil)
	admit("/reports", nil)
	admit("/reports", admission.ErrLimited)

	snapshot.Version = 2
	if err := l.Update(snapshot); !errors.Is(err, config.ErrStaleVersion) {
		t.Fatalf("stale update returned %v", err)
	}
	if err := l.Update(local.Rules{Version: 4}); err != nil {
		t.Fatal(err)
	}
	admit("/orders", nil)
}
