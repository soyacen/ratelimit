package local_test

import (
	"context"
	"errors"
	"github.com/soyacen/ratelimit/internal/admission"
	"github.com/soyacen/ratelimit/local"
	"testing"
)

func TestLocalAdmission(t *testing.T) {
	rate := local.Rate{QPS: 0.0001, Burst: 1}
	rules := local.Rules{Global: &rate}
	rules.Endpoints = map[string]local.Rate{"/one": rate}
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
	allow("/one", admission.ErrLimited)
	allow("", nil)
	allow("", admission.ErrLimited)
}
