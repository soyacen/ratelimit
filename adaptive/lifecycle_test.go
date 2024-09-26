package adaptive

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/soyacen/ratelimit/config"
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

func TestBBRUpdatePreservesActiveSlots(t *testing.T) {
	s := DefaultBBRSettings()
	s.WarmupInFlight, s.HardInFlight = 2, 2
	l, err := NewBBR(BBRConfig{Settings: s, CPUUsage: func() (float64, bool) { return 0, false }})
	if err != nil {
		t.Fatal(err)
	}
	if err := l.Update(s); err != nil {
		t.Fatalf("identical update: %v", err)
	}
	bad := s
	bad.Buckets = 0
	if _, err := NewBBR(BBRConfig{Settings: bad}); err == nil {
		t.Fatal("constructor accepted an invalid bucket count")
	}

	_, first, err := l.Allow(context.Background(), admission.Request{})
	if err != nil {
		t.Fatal(err)
	}
	next := s
	next.WarmupInFlight, next.HardInFlight = 1, 1
	if err := l.Update(next); err == nil {
		t.Fatal("changed settings were accepted with the active version")
	}
	next.Version++
	next.Buckets /= 2
	if err := l.Update(next); err != nil {
		t.Fatal(err)
	}
	if err := l.Update(s); !errors.Is(err, config.ErrStaleVersion) {
		t.Fatalf("stale update returned %v", err)
	}
	if _, _, err := l.Allow(context.Background(), admission.Request{}); !errors.Is(err, admission.ErrLimited) {
		t.Fatalf("an in-flight slot was discarded during update: %v", err)
	}

	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, _, err := l.Allow(canceled, admission.Request{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled admission: %v", err)
	}
	first(admission.Success)
	first(admission.Success)
	_, nextDone, err := l.Allow(context.Background(), admission.Request{})
	if err != nil {
		t.Fatalf("slot not available after request completion: %v", err)
	}
	if _, _, err := l.Allow(context.Background(), admission.Request{}); !errors.Is(err, admission.ErrLimited) {
		t.Fatalf("duplicate completion freed a slot: %v", err)
	}
	nextDone(admission.Success)
}

func TestAIMDUpdatesTuningAndSamplesCompletedRequests(t *testing.T) {
	l, err := NewAIMD(AIMDConfig{CPUUsage: func() (float64, bool) { return 0.9, true }})
	if err != nil {
		t.Fatal(err)
	}
	s := DefaultAIMDSettings()
	if err := l.Update(s); err != nil {
		t.Fatalf("identical update: %v", err)
	}
	l.next = time.Now().Add(-time.Second)
	_, done, err := l.Allow(context.Background(), admission.Request{})
	if err != nil {
		t.Fatal(err)
	}
	done(admission.Canceled)
	if l.qps != s.InitialQPS*s.DecreaseFactor || l.completed != 0 {
		t.Fatalf("QPS = %g, completed = %d; want decrease and no sample from cancellation", l.qps, l.completed)
	}

	next := s
	next.MinQPS, next.InitialQPS, next.MaxQPS = 100, 200, 600
	if err := l.Update(next); err == nil {
		t.Fatal("changed bounds were accepted with the active version")
	}
	next.Version++
	if err := l.Update(next); err != nil {
		t.Fatal(err)
	}
	if l.qps != next.MaxQPS {
		t.Fatalf("updated QPS = %g, want clamp to %g", l.qps, next.MaxQPS)
	}
	if err := l.Update(s); !errors.Is(err, config.ErrStaleVersion) {
		t.Fatalf("stale update returned %v", err)
	}

	next.MinSamples, next.ErrorThreshold = 0, 0.5
	if _, err := NewAIMD(AIMDConfig{Settings: next}); err == nil {
		t.Fatal("constructor accepted feedback with a zero sample threshold")
	}
	next.Burst = 0
	if err := l.Update(next); err == nil {
		t.Fatal("accepted a zero burst")
	}
}

func TestDefaultCPUReadsSuccessiveProcessSamples(t *testing.T) {
	deadline := time.After(4 * time.Second)
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	var first time.Time
	for {
		usage, available := defaultCPU()
		if available {
			if !(usage >= 0 && usage <= 1) {
				t.Fatalf("CPU sample %v was not normalized", usage)
			}
			current := cpu.Load().at
			if first.IsZero() {
				first = current
			} else if current.After(first) {
				return
			}
		}
		select {
		case <-deadline:
			t.Fatal("process sampler did not produce two successive samples")
		case <-ticker.C:
		}
	}
}
