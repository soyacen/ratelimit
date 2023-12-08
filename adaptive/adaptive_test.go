package adaptive

import (
	"testing"
	"time"
)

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
