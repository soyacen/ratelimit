package adaptive

import (
	"context"
	"errors"
	"math"
	"sync"
	"time"

	"github.com/soyacen/ratelimit/config"
	"github.com/soyacen/ratelimit/internal/admission"
	"github.com/soyacen/ratelimit/metrics"
)

// The rolling throughput/latency estimate and CPU recovery gate follow the
// MuonFlow BBR design, which references Sponge and Kratos Aegis (MIT).

// BBRSettings defines a versioned, instance-wide concurrency policy.
type BBRSettings struct {
	Version        uint64
	Window         time.Duration
	Buckets        int
	CPUThreshold   float64
	Recovery       time.Duration
	WarmupInFlight int64
	HardInFlight   int64
}

// DefaultBBRSettings returns a starting policy for BBR.
func DefaultBBRSettings() BBRSettings {
	return BBRSettings{
		Version: 1, Window: 10 * time.Second, Buckets: 100, CPUThreshold: 0.8,
		Recovery: time.Second, WarmupInFlight: 100, HardInFlight: 10000,
	}
}

// BBRConfig selects the CPU signal and optional telemetry.
type BBRConfig struct {
	Settings BBRSettings
	CPUUsage CPUUsage
	Metrics  *metrics.Recorder
}

type bbrBucket struct {
	start int64
	count int64
	total float64
}

// BBR adapts a shared concurrency limit from CPU, throughput and latency.
type BBR struct {
	mu          sync.Mutex
	settings    BBRSettings
	buckets     []bbrBucket
	sample      CPUUsage
	metrics     *metrics.Recorder
	origin      time.Time
	inFlight    int64
	recoverTill time.Time
	cached      bool
	cacheTick   int64
	estimated   int64
}

// NewBBR constructs a process-local adaptive concurrency limiter.
func NewBBR(cfg BBRConfig) (*BBR, error) {
	if cfg.Settings == (BBRSettings{}) {
		cfg.Settings = DefaultBBRSettings()
	}
	if cfg.CPUUsage == nil {
		cfg.CPUUsage = defaultCPU
	}
	l := &BBR{sample: cfg.CPUUsage, metrics: cfg.Metrics}
	if err := l.Update(cfg.Settings); err != nil {
		return nil, err
	}
	return l, nil
}

// Update atomically applies new tuning while preserving in-flight requests.
func (l *BBR) Update(next BBRSettings) error {
	if next.Buckets < 2 || next.Buckets > 1000 || next.Window/time.Duration(next.Buckets) < time.Millisecond ||
		!(next.CPUThreshold > 0 && next.CPUThreshold <= 1) || next.Recovery <= 0 ||
		next.WarmupInFlight < 1 || next.WarmupInFlight > next.HardInFlight {
		return errors.New("invalid BBR settings")
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := config.CheckVersion(l.settings.Version, next.Version); err != nil {
		return err
	}
	if next.Version == l.settings.Version && l.settings != next {
		return errors.New("different BBR settings require a new configuration version")
	}
	if l.settings.Window != next.Window || l.settings.Buckets != next.Buckets {
		l.buckets = make([]bbrBucket, next.Buckets)
		l.origin = time.Now()
	}
	if l.settings != next {
		l.cached = false
	}
	l.settings = next
	return nil
}

// Allow reserves an instance-wide slot regardless of endpoint.
func (l *BBR) Allow(ctx context.Context, _ admission.Request) (context.Context, admission.Done, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	cpu, available := cpuReading(l.sample)
	now, limit, ok := l.reserve(cpu, available)
	l.metrics.Capacity(ctx, "bbr", "requests", float64(limit))
	if !ok {
		l.metrics.Decision(ctx, "bbr", "concurrency")
		return nil, nil, admission.Limited("BBR concurrency")
	}
	return ctx, admission.Track(ctx, l.metrics, "bbr", "allowed", func(admission.Result) {
		l.complete(now)
	}), nil
}

func (l *BBR) reserve(cpu float64, available bool) (time.Time, int64, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	estimate := l.capacity(now)
	limit := l.settings.HardInFlight
	overloaded := available && cpu >= l.settings.CPUThreshold
	switch {
	case !available || estimate == 0:
		limit = l.settings.WarmupInFlight
	case overloaded || now.Before(l.recoverTill):
		limit = min(limit, estimate)
	}
	if l.inFlight >= limit {
		if overloaded {
			l.recoverTill = now.Add(l.settings.Recovery)
		}
		return now, limit, false
	}
	l.inFlight++
	return now, limit, true
}

func (l *BBR) complete(started time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	tick := int64(now.Sub(l.origin) / (l.settings.Window / time.Duration(l.settings.Buckets)))
	bucket := &l.buckets[tick%int64(len(l.buckets))]
	if bucket.start != tick {
		*bucket = bbrBucket{start: tick}
	}
	bucket.count++
	bucket.total += max(time.Millisecond, now.Sub(started)).Seconds()
	l.inFlight--
}

func (l *BBR) capacity(now time.Time) int64 {
	period := l.settings.Window / time.Duration(l.settings.Buckets)
	tick := int64(now.Sub(l.origin) / period)
	if l.cached && l.cacheTick == tick {
		return l.estimated
	}
	var peak int64
	minLatency := math.Inf(1)
	for _, bucket := range l.buckets {
		age := tick - bucket.start
		if bucket.count > 0 && age > 0 && age < int64(len(l.buckets)) {
			peak = max(peak, bucket.count)
			minLatency = min(minLatency, bucket.total/float64(bucket.count))
		}
	}
	l.estimated = 0
	if peak > 0 {
		estimate := math.Ceil(float64(peak) * minLatency / period.Seconds())
		if estimate >= float64(l.settings.HardInFlight) {
			l.estimated = l.settings.HardInFlight
		} else {
			l.estimated = max(1, int64(estimate))
		}
	}
	l.cached, l.cacheTick = true, tick
	return l.estimated
}
