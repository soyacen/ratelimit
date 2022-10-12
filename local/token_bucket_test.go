package local_test

import (
	"context"
	"errors"
	"github.com/soyacen/ratelimit/config"
	"github.com/soyacen/ratelimit/internal/admission"
	"github.com/soyacen/ratelimit/local"
	"testing"
)

func TestLocalAdmission(t *testing.T) {
	rate := local.Rate{QPS: 0.0001, Burst: 1}
	rules := local.Rules{Global: &rate}
	rules.Endpoints = map[string]local.Rate{"/one": rate}
	rules.Version = 2
	l, err := local.New(local.Config{Rules: rules})
	if err != nil {
		t.Fatal(err)
	}
	allow := func(endpoint string, want error) {
		t.Helper()
		_, _, err := l.Allow(context.Background(), admission.Request{Endpoint: endpoint})
		if !errors.Is(err, want) {
			t.Fatalf("allow %q: %v, want %v", endpoint, err, want)
		}
	}
	allow("/one", nil)
	allow("/two", admission.ErrLimited)
	rules.Version = 1
	if err := l.Update(rules); !errors.Is(err, config.ErrStaleVersion) {
		t.Fatalf("stale update: %v", err)
	}
}
