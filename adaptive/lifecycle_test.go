package adaptive

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/soyacen/ratelimit/internal/admission"
)

func TestBBRConstrainsOverloadAndKeepsLimitDuringRecovery(t *testing.T) {
	cpu := 0.95
	l, err := NewBBR(BBRConfig{CPUUsage: func() (float64, bool) { return cpu, true }})
	if err != nil {
		t.Fatal(err)
	}

	// Place a completed bucket well within the window. Its estimated
	// capacity is one request, below the startup and hard limits.
	l.origin = time.Now().Add(-l.settings.Window / 2)
	period := l.settings.Window / time.Duration(l.settings.Buckets)
	l.buckets[1] = bbrBucket{start: 1, count: 2, total: period.Seconds()}

	allow := func(want error) admission.Done {
		t.Helper()
		_, done, err := l.Allow(context.Background(), admission.Request{})
		if !errors.Is(err, want) {
			t.Fatalf("admission = %v, want %v", err, want)
		}
		return done
	}
	first := allow(nil)
	allow(admission.ErrLimited)

	cpu = 0.1
	allow(admission.ErrLimited)
	l.recoverTill = time.Now().Add(-time.Second)
	second := allow(nil)
	first(admission.Success)
	second(admission.Success)
	if l.inFlight != 0 {
		t.Fatalf("in flight after completion = %d", l.inFlight)
	}
}
