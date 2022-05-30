package tokenbucket

import (
	"math"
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

func TestRateValidation(t *testing.T) {
	for _, rate := range []Rate{
		{QPS: math.NaN(), Burst: 1},
		{QPS: math.Inf(1), Burst: 1},
		{QPS: -1, Burst: 1},
		{QPS: 1},
	} {
		if err := rate.Validate(); err == nil {
			t.Errorf("invalid rate %+v was accepted", rate)
		}
	}
	if err := (Rate{QPS: 0.5, Burst: 1}).Validate(); err != nil {
		t.Fatalf("fractional rate was rejected: %v", err)
	}
}
