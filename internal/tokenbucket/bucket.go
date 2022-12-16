package tokenbucket

import (
	"errors"
	"math"
	"time"
)

// Rate defines the refill rate and the maximum burst.
type Rate struct {
	QPS   float64
	Burst int
}

func (r Rate) Validate() error {
	if math.IsNaN(r.QPS) || math.IsInf(r.QPS, 0) || r.QPS <= 0 || r.Burst <= 0 || int64(r.Burst) > 1<<53-1 {
		return errors.New("QPS must be finite and positive and Burst must be between 1 and 2^53-1")
	}
	return nil
}

// Bucket is owned by a limiter and protected by that limiter's lock.
// When both global and endpoint limits apply, the local limiter checks both
// buckets with [Bucket.Available] under one lock and calls [Bucket.Take] on
// both only if each has a token. Sequential Allow calls on two
// golang.org/x/time/rate limiters would charge the first bucket even if the
// second rejects the request.
type Bucket struct {
	rate   Rate
	tokens float64
	last   time.Time
}

func New(rate Rate, now time.Time) *Bucket {
	return &Bucket{rate: rate, tokens: float64(rate.Burst), last: now}
}

func (b *Bucket) Available(now time.Time) bool {
	b.refill(now)
	return b.tokens >= 1
}

func (b *Bucket) Take() {
	b.tokens--
}

// SetRate accrues tokens under the old rate and preserves the current balance.
func (b *Bucket) SetRate(rate Rate, now time.Time) {
	b.refill(now)
	b.rate = rate
	b.tokens = math.Min(b.tokens, float64(rate.Burst))
}

func (b *Bucket) refill(now time.Time) {
	if elapsed := now.Sub(b.last); elapsed > 0 {
		b.tokens = math.Min(float64(b.rate.Burst), b.tokens+elapsed.Seconds()*b.rate.QPS)
		b.last = now
	}
}
