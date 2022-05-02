package tokenbucket

import (
	"math"
	"time"
)

// Rate defines the refill rate and the maximum burst.
type Rate struct {
	QPS   float64
	Burst int
}

// Bucket is owned by a limiter and protected by that limiter's lock.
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

func (b *Bucket) refill(now time.Time) {
	if elapsed := now.Sub(b.last); elapsed > 0 {
		b.tokens = math.Min(float64(b.rate.Burst), b.tokens+elapsed.Seconds()*b.rate.QPS)
		b.last = now
	}
}
