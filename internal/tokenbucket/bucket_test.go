package tokenbucket

import (
	"math"
	"testing"
	"time"
)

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

func TestBucketAccruesBeforeRateChangeAndClampsToNewBurst(t *testing.T) {
	start := time.Unix(0, 0)
	bucket := New(Rate{QPS: 2, Burst: 2}, start)
	bucket.Take()
	bucket.Take()

	bucket.SetRate(Rate{QPS: 4, Burst: 2}, start.Add(250*time.Millisecond))
	if bucket.Available(start.Add(374 * time.Millisecond)) {
		t.Fatal("bucket refilled too early after the rate change")
	}
	if !bucket.Available(start.Add(375 * time.Millisecond)) {
		t.Fatal("partial balance from the previous rate was lost")
	}
	bucket.Take()

	bucket.SetRate(Rate{QPS: 4, Burst: 1}, start.Add(time.Second))
	if !bucket.Available(start.Add(time.Second)) {
		t.Fatal("bucket should retain one token after lowering Burst to one")
	}
	bucket.Take()
	if bucket.Available(start.Add(time.Second)) {
		t.Fatal("bucket retained more than the updated burst")
	}
	if bucket.Available(start.Add(500 * time.Millisecond)) {
		t.Fatal("a backward timestamp must not refill the bucket")
	}
	if !bucket.Available(start.Add(1250 * time.Millisecond)) {
		t.Fatal("a backward timestamp must not change the refill baseline")
	}
}
