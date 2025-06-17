package adaptive

import (
	"testing"
	"time"

	"github.com/soyacen/ratelimit/internal/admission"
)

func TestAIMDOverloadRecoveryAndBounds(t *testing.T) {
	l, err := NewAIMD(AIMDConfig{Settings: AIMDSettings{
		Version: 1, InitialQPS: 100, MinQPS: 30, MaxQPS: 120, Increase: 15, Burst: 1,
		DecreaseFactor: 0.5, Interval: time.Second, CPUThreshold: 0.8,
		LatencyThreshold: time.Second, ErrorThreshold: 0.5, MinSamples: 2,
	}})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	step := func(cpu float64, available bool, want float64) {
		t.Helper()
		now = now.Add(time.Second)
		l.adjust(now, cpu, available)
		if l.qps != want {
			t.Fatalf("got %g QPS, want %g", l.qps, want)
		}
	}
	step(0.9, true, 50)
	step(0.9, true, 30)
	step(0, false, 30)
	step(0.1, true, 45)
	l.observe(time.Now(), admission.Failure)
	l.observe(time.Now(), admission.Failure)
	step(0, false, 30)
	for _, want := range []float64{45, 60, 75, 90, 105, 120, 120} {
		step(0.1, true, want)
	}
}

func TestBBRRollingCapacity(t *testing.T) {
	l, err := NewBBR(BBRConfig{Settings: BBRSettings{
		Version: 1, Window: time.Second, Buckets: 10, WarmupInFlight: 5,
		HardInFlight: 20, CPUThreshold: 0.8, Recovery: time.Second,
	}})
	if err != nil {
		t.Fatal(err)
	}
	l.buckets[0] = bbrBucket{start: 0, count: 10, total: 0.5}
	l.buckets[1] = bbrBucket{start: 1, count: 4, total: 0.08}
	if capacity := l.capacity(l.origin.Add(210 * time.Millisecond)); capacity != 2 {
		t.Fatalf("got capacity %d, want 2", capacity)
	}
	if capacity := l.capacity(l.origin.Add(2 * time.Second)); capacity != 0 {
		t.Fatalf("expired samples contributed capacity %d", capacity)
	}
}
