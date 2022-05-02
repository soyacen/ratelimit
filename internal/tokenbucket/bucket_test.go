package tokenbucket

import (
	"testing"
	"time"
)

func TestBucketRefillsUpToBurst(t *testing.T) {
	now := time.Unix(0, 0)
	bucket := New(Rate{QPS: 2, Burst: 1}, now)
	if !bucket.Available(now) {
		t.Fatal("new bucket is empty")
	}
	bucket.Take()
	if bucket.Available(now.Add(250 * time.Millisecond)) {
		t.Fatal("refill ran early")
	}
	if !bucket.Available(now.Add(time.Second)) {
		t.Fatal("bucket did not refill")
	}
	bucket.Take()
	if bucket.Available(now.Add(time.Second)) {
		t.Fatal("refill exceeded burst")
	}
}
