package adaptive

import (
	"errors"
	"testing"
	"time"

	"github.com/soyacen/ratelimit/internal/admission"
	"github.com/soyacen/ratelimit/metrics"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func TestBBRRejectionReasonsAndMetrics(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = provider.Shutdown(t.Context()) })
	recorder, err := metrics.New(provider.Meter("bbr-test"))
	if err != nil {
		t.Fatal(err)
	}

	for _, tt := range []struct {
		reason          BBRRejectionReason
		cpu             float64
		cpuAvailable    bool
		windowReady     bool
		hardLimitEquals bool
	}{
		{reason: BBRHardMax, hardLimitEquals: true},
		{reason: BBRCPUUnavailable, windowReady: true},
		{reason: BBRWarmup, cpuAvailable: true},
		{reason: BBRAdaptive, cpu: 0.9, cpuAvailable: true, windowReady: true},
	} {
		t.Run(string(tt.reason), func(t *testing.T) {
			settings := DefaultBBRSettings()
			settings.WarmupInFlight, settings.HardInFlight = 1, 2
			if tt.hardLimitEquals {
				settings.HardInFlight = 1
			}
			limiter, err := NewBBR(BBRConfig{
				Settings: settings, Metrics: recorder,
				CPUUsage: func() (float64, bool) { return tt.cpu, tt.cpuAvailable },
			})
			if err != nil {
				t.Fatal(err)
			}
			if tt.windowReady {
				limiter.origin = time.Now().Add(-settings.Window / 2)
				period := settings.Window / time.Duration(settings.Buckets)
				limiter.buckets[1] = bbrBucket{start: 1, count: 1, total: period.Seconds()}
			}
			_, done, err := limiter.Allow(t.Context(), admission.Request{})
			if err != nil {
				t.Fatal(err)
			}
			defer done(admission.Success)
			_, _, err = limiter.Allow(t.Context(), admission.Request{})
			var rejected *BBRRejectionError
			if !errors.Is(err, admission.ErrLimited) || !errors.As(err, &rejected) || rejected.Reason != tt.reason ||
				err.Error() != "rate limit exceeded: BBR concurrency" {
				t.Fatalf("rejection = %#v (%v), want %s", rejected, err, tt.reason)
			}
		})
	}

	var snapshot metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &snapshot); err != nil {
		t.Fatal(err)
	}
	reasons := make(map[string]int64)
	var existing int64
	for _, scope := range snapshot.ScopeMetrics {
		for _, current := range scope.Metrics {
			switch current.Name {
			case "ratelimit.bbr.rejections":
				for _, point := range current.Data.(metricdata.Sum[int64]).DataPoints {
					reason, _ := point.Attributes.Value(attribute.Key("ratelimit.reason"))
					reasons[reason.AsString()] = point.Value
				}
			case "ratelimit.requests":
				for _, point := range current.Data.(metricdata.Sum[int64]).DataPoints {
					decision, _ := point.Attributes.Value(attribute.Key("ratelimit.decision"))
					limiter, _ := point.Attributes.Value(attribute.Key("ratelimit.limiter"))
					if decision.AsString() == "concurrency" && limiter.AsString() == "bbr" {
						existing += point.Value
					}
				}
			}
		}
	}
	if len(reasons) != 4 || existing != 4 {
		t.Fatalf("metric reasons = %v, existing concurrency count = %d", reasons, existing)
	}
	for _, reason := range []BBRRejectionReason{BBRHardMax, BBRCPUUnavailable, BBRWarmup, BBRAdaptive} {
		if reasons[string(reason)] != 1 {
			t.Errorf("rejection count for %s = %d, want 1", reason, reasons[string(reason)])
		}
	}
}
