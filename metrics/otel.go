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
	requests      metric.Int64Counter
	duration      metric.Float64Histogram
	inFlight      metric.Int64UpDownCounter
	capacity      metric.Float64Gauge
	leases        metric.Int64Counter
	bbrRejections metric.Int64Counter
}

var bbrMetricOptions = map[string]map[string]metric.MeasurementOption{
	"ratelimit.decision": bbrOptions("ratelimit.decision", "allowed", "concurrency"),
	"ratelimit.outcome":  bbrOptions("ratelimit.outcome", "success", "failure", "canceled", "panic"),
	"ratelimit.unit":     bbrOptions("ratelimit.unit", "requests"),
}

var bbrLimiterOption = metric.WithAttributes(attribute.String("ratelimit.limiter", "bbr"))

var bbrReasonOptions = map[string]metric.MeasurementOption{
	"hard_max":        metric.WithAttributes(attribute.String("ratelimit.reason", "hard_max")),
	"cpu_unavailable": metric.WithAttributes(attribute.String("ratelimit.reason", "cpu_unavailable")),
	"warmup":          metric.WithAttributes(attribute.String("ratelimit.reason", "warmup")),
	"adaptive":        metric.WithAttributes(attribute.String("ratelimit.reason", "adaptive")),
}

func bbrOptions(key string, values ...string) map[string]metric.MeasurementOption {
	options := make(map[string]metric.MeasurementOption, len(values))
	for _, value := range values {
		options[value] = metric.WithAttributes(attribute.String("ratelimit.limiter", "bbr"), attribute.String(key, value))
	}
	return options
}

func limiterAttributes(limiter, key, value string) metric.MeasurementOption {
	if limiter == "bbr" {
		if option := bbrMetricOptions[key][value]; option != nil {
			return option
		}
	}
	return metric.WithAttributes(attribute.String("ratelimit.limiter", limiter), attribute.String(key, value))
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
	capacity, err := meter.Float64Gauge("ratelimit.adaptive.limit")
	if err != nil {
		return nil, err
	}
	leases, err := meter.Int64Counter("ratelimit.redis.lease.events")
	if err != nil {
		return nil, err
	}
	bbrRejections, err := meter.Int64Counter("ratelimit.bbr.rejections")
	if err != nil {
		return nil, err
	}
	return &Recorder{
		requests: requests, duration: duration, inFlight: inFlight,
		capacity: capacity, leases: leases, bbrRejections: bbrRejections,
	}, nil
}

// Decision records an admission outcome without request-specific attributes.
func (r *Recorder) Decision(ctx context.Context, limiter, decision string) {
	if r != nil {
		r.requests.Add(ctx, 1, limiterAttributes(limiter, "ratelimit.decision", decision))
	}
}

// InFlight records an admission or completion.
func (r *Recorder) InFlight(ctx context.Context, limiter string, delta int64) {
	if r != nil {
		option := bbrLimiterOption
		if limiter != "bbr" {
			option = metric.WithAttributes(attribute.String("ratelimit.limiter", limiter))
		}
		r.inFlight.Add(ctx, delta, option)
	}
}

// Duration records handler execution time.
func (r *Recorder) Duration(ctx context.Context, limiter, outcome string, duration time.Duration) {
	if r != nil {
		r.duration.Record(ctx, duration.Seconds(), limiterAttributes(limiter, "ratelimit.outcome", outcome))
	}
}

// Capacity records the effective adaptive limit in requests or requests per second.
func (r *Recorder) Capacity(ctx context.Context, limiter, unit string, value float64) {
	if r != nil {
		r.capacity.Record(ctx, value, limiterAttributes(limiter, "ratelimit.unit", unit))
	}
}

// Lease records a Redis renewal or release event.
func (r *Recorder) Lease(ctx context.Context, event string) {
	if r != nil {
		r.leases.Add(ctx, 1, metric.WithAttributes(attribute.String("ratelimit.event", event)))
	}
}

// BBRRejected records a rejection with its BBR reason.
func (r *Recorder) BBRRejected(ctx context.Context, reason string) {
	if r != nil {
		option := bbrReasonOptions[reason]
		if option == nil {
			option = metric.WithAttributes(attribute.String("ratelimit.reason", reason))
		}
		r.bbrRejections.Add(ctx, 1, option)
	}
}
