package metrics_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/soyacen/ratelimit/metrics"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func TestRecorderExportsDecisionCapacityAndLifecycle(t *testing.T) {
	ctx := t.Context()
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() {
		if err := provider.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	recorder, err := metrics.New(provider.Meter("ratelimit.test"))
	if err != nil {
		t.Fatal(err)
	}

	recorder.Decision(ctx, "redis", "degraded")
	recorder.InFlight(ctx, "redis", 1)
	recorder.InFlight(ctx, "redis", 1)
	recorder.InFlight(ctx, "redis", -1)
	recorder.Duration(ctx, "redis", "success", 250*time.Millisecond)
	recorder.Capacity(ctx, "aimd", "requests/s", 600)
	recorder.Lease(ctx, "renewed")

	var resource metricdata.ResourceMetrics
	if err := reader.Collect(ctx, &resource); err != nil {
		t.Fatal(err)
	}
	instruments := make(map[string]metricdata.Metrics)
	for _, scope := range resource.ScopeMetrics {
		for _, instrument := range scope.Metrics {
			instruments[instrument.Name] = instrument
		}
	}

	checkPoint := func(attrs attribute.Set, want ...attribute.KeyValue) {
		t.Helper()
		if attrs.Len() != len(want) {
			t.Errorf("point attributes = %v, want %v", attrs, want)
		}
		for _, attr := range want {
			if value, ok := attrs.Value(attr.Key); !ok || value != attr.Value {
				t.Errorf("point attribute %s = %v, want %v", attr.Key, value, attr.Value)
			}
		}
	}
	checkSum := func(name string, want int64, attrs ...attribute.KeyValue) {
		t.Helper()
		sum, ok := instruments[name].Data.(metricdata.Sum[int64])
		if !ok || len(sum.DataPoints) != 1 {
			t.Fatalf("%s: expected a sum with one point, got %v", name, instruments[name].Data)
		}
		point := sum.DataPoints[0]
		if point.Value != want {
			t.Errorf("%s value = %d, want %d", name, point.Value, want)
		}
		checkPoint(point.Attributes, attrs...)
	}
	redis := attribute.String("ratelimit.limiter", "redis")
	checkSum("ratelimit.requests", 1, redis, attribute.String("ratelimit.decision", "degraded"))
	checkSum("ratelimit.inflight", 1, redis)
	checkSum("ratelimit.redis.lease.events", 1, attribute.String("ratelimit.event", "renewed"))

	duration := instruments["ratelimit.request.duration"]
	histogram, ok := duration.Data.(metricdata.Histogram[float64])
	if !ok || len(histogram.DataPoints) != 1 {
		t.Fatalf("expected a latency histogram with one point, got %v", duration.Data)
	}
	latency := histogram.DataPoints[0]
	if duration.Unit != "s" || latency.Count != 1 || latency.Sum != 0.25 {
		t.Errorf("duration: unit = %q, count = %d, sum = %g", duration.Unit, latency.Count, latency.Sum)
	}
	checkPoint(latency.Attributes, redis, attribute.String("ratelimit.outcome", "success"))

	capacity := instruments["ratelimit.adaptive.limit"]
	gauge, ok := capacity.Data.(metricdata.Gauge[float64])
	if !ok || len(gauge.DataPoints) != 1 {
		t.Fatalf("expected an adaptive capacity gauge with one point, got %v", capacity.Data)
	}
	if got := gauge.DataPoints[0].Value; got != 600 {
		t.Errorf("capacity = %g, want 600", got)
	}
	checkPoint(gauge.DataPoints[0].Attributes,
		attribute.String("ratelimit.limiter", "aimd"), attribute.String("ratelimit.unit", "requests/s"))
}

type badGaugeMeter struct {
	noop.Meter
	err error
}

func (m badGaugeMeter) Float64Gauge(string, ...metric.Float64GaugeOption) (metric.Float64Gauge, error) {
	return nil, m.err
}

func TestRecorderReportsInstrumentErrors(t *testing.T) {
	if recorder, err := metrics.New(nil); err == nil || recorder != nil {
		t.Fatalf("nil meter returned %v, %v", recorder, err)
	}
	failure := errors.New("gauge registration failed")
	recorder, err := metrics.New(badGaugeMeter{err: failure})
	if recorder != nil || !errors.Is(err, failure) {
		t.Fatalf("failed meter returned %v, %v", recorder, err)
	}
}
