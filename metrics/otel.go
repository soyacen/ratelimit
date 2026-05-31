// Package metrics records rate limiter activity through OpenTelemetry.
package metrics

import (
	"context"
	"errors"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// Recorder contains instruments used across the limiter implementations.
// A nil recorder disables instrumentation.
type Recorder struct {
	requests metric.Int64Counter
	duration metric.Float64Histogram
	inFlight metric.Int64UpDownCounter
}

// New creates instruments from the application's OpenTelemetry meter.
func New(meter metric.Meter) (*Recorder, error) {
	if meter == nil {
		return nil, errors.New("OpenTelemetry meter is required")
	}
	requests, err := meter.Int64Counter("ratelimit.requests")
	if err != nil {
		return nil, err
	}
	duration, err := meter.Float64Histogram("ratelimit.request.duration", metric.WithUnit("s"))
	if err != nil {
		return nil, err
	}
	inFlight, err := meter.Int64UpDownCounter("ratelimit.inflight")
	if err != nil {
		return nil, err
	}
	return &Recorder{requests, duration, inFlight}, nil
}

// Decision records an admission outcome without request-specific attributes.
func (r *Recorder) Decision(ctx context.Context, limiter, decision string) {
	if r != nil {
		r.requests.Add(ctx, 1, metric.WithAttributes(
			attribute.String("ratelimit.limiter", limiter), attribute.String("ratelimit.decision", decision)))
	}
}

// InFlight records an admission or completion.
func (r *Recorder) InFlight(ctx context.Context, limiter string, delta int64) {
	if r != nil {
		r.inFlight.Add(ctx, delta, metric.WithAttributes(attribute.String("ratelimit.limiter", limiter)))
	}
}

// Duration records handler execution time.
func (r *Recorder) Duration(ctx context.Context, limiter, outcome string, duration time.Duration) {
	if r != nil {
		r.duration.Record(ctx, duration.Seconds(), metric.WithAttributes(
			attribute.String("ratelimit.limiter", limiter), attribute.String("ratelimit.outcome", outcome)))
	}
}
