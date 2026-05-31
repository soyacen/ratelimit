package metrics_test

import (
	"context"
	"testing"
	"time"

	"github.com/soyacen/ratelimit/metrics"
	"go.opentelemetry.io/otel/attribute"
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

}
