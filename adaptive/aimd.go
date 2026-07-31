package adaptive

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/soyacen/ratelimit/config"
	"github.com/soyacen/ratelimit/internal/admission"
	"github.com/soyacen/ratelimit/internal/tokenbucket"
	"github.com/soyacen/ratelimit/metrics"
)

// AIMDSettings defines a versioned policy for the shared instance token bucket.
// LatencyThreshold and ErrorThreshold are optional additional overload signals.
type AIMDSettings struct {
	Version          uint64
	InitialQPS       float64
	MinQPS           float64
	MaxQPS           float64
	Burst            int
	Increase         float64
	DecreaseFactor   float64
	Interval         time.Duration
	CPUThreshold     float64
	LatencyThreshold time.Duration
	ErrorThreshold   float64
	MinSamples       int
}

// DefaultAIMDSettings returns a starting policy for AIMD.
func DefaultAIMDSettings() AIMDSettings {
	return AIMDSettings{
		Version: 1, InitialQPS: 1000, MinQPS: 100, MaxQPS: 5000, Burst: 200,
		Increase: 100, DecreaseFactor: 0.8, Interval: 5 * time.Second, CPUThreshold: 0.8,
		MinSamples: 20,
	}
}

// AIMDConfig selects the CPU signal and optional telemetry.
type AIMDConfig struct {
	Settings AIMDSettings
	// CPUUsage defaults to current cgroup usage on Linux and system-wide usage elsewhere.
	CPUUsage CPUUsage
	Metrics  *metrics.Recorder
}

// AIMD owns a shared instance-local token bucket and adjusts its refill rate.
type AIMD struct {
	mu        sync.Mutex
	settings  AIMDSettings
	bucket    *tokenbucket.Bucket
	sample    CPUUsage
	metrics   *metrics.Recorder
	next      time.Time
	qps       float64
	completed int
	failed    int
	elapsed   float64
}

// NewAIMD constructs an independently usable adaptive rate limiter.
func NewAIMD(cfg AIMDConfig) (*AIMD, error) {
	if cfg.Settings == (AIMDSettings{}) {
		cfg.Settings = DefaultAIMDSettings()
	}
	if cfg.CPUUsage == nil {
		cfg.CPUUsage = defaultCPUSampler()
	}
	l := &AIMD{sample: cfg.CPUUsage, metrics: cfg.Metrics}
	if err := l.Update(cfg.Settings); err != nil {
		return nil, err
	}
	return l, nil
}

// Update replaces an AIMD policy and clamps the current rate to its new bounds.
func (l *AIMD) Update(next AIMDSettings) error {
	for _, rate := range []float64{next.MinQPS, next.InitialQPS, next.MaxQPS, next.Increase} {
		if err := (tokenbucket.Rate{QPS: rate, Burst: next.Burst}).Validate(); err != nil {
			return err
		}
	}
	if next.MinQPS > next.InitialQPS || next.InitialQPS > next.MaxQPS ||
		!(next.DecreaseFactor > 0 && next.DecreaseFactor < 1) ||
		!(next.CPUThreshold > 0 && next.CPUThreshold <= 1) || next.Interval <= 0 ||
		next.LatencyThreshold < 0 || !(next.ErrorThreshold >= 0 && next.ErrorThreshold <= 1) ||
		((next.LatencyThreshold > 0 || next.ErrorThreshold > 0) && next.MinSamples < 1) {
		return errors.New("invalid AIMD settings")
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := config.CheckVersion(l.settings.Version, next.Version); err != nil {
		return err
	}
	if next.Version == l.settings.Version {
		if next != l.settings {
			return errors.New("different AIMD settings require a new configuration version")
		}
		return nil
	}
	now := time.Now()
	if l.bucket == nil {
		l.qps = next.InitialQPS
		l.bucket = tokenbucket.New(tokenbucket.Rate{QPS: l.qps, Burst: next.Burst}, now)
	} else {
		l.qps = min(next.MaxQPS, max(next.MinQPS, l.qps))
		l.bucket.SetRate(tokenbucket.Rate{QPS: l.qps, Burst: next.Burst}, now)
	}
	l.settings, l.next = next, now.Add(next.Interval)
	l.completed, l.failed, l.elapsed = 0, 0, 0
	return nil
}

// Allow spends one token from the shared instance bucket.
func (l *AIMD) Allow(ctx context.Context, _ admission.Request) (context.Context, admission.Done, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	cpu, available := cpuReading(l.sample)
	now, qps, ok := l.take(cpu, available)
	l.metrics.Capacity(ctx, "aimd", "requests/s", qps)
	if !ok {
		l.metrics.Decision(ctx, "aimd", "rate")
		return nil, nil, admission.Limited("AIMD rate")
	}
	return ctx, admission.Track(ctx, l.metrics, "aimd", "allowed", func(result admission.Result) {
		l.observe(now, result)
	}), nil
}

func (l *AIMD) take(cpu float64, available bool) (time.Time, float64, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	if !now.Before(l.next) {
		l.adjust(now, cpu, available)
	}
	if !l.bucket.Available(now) {
		return now, l.qps, false
	}
	l.bucket.Take()
	return now, l.qps, true
}

func (l *AIMD) adjust(now time.Time, cpu float64, available bool) {
	s := l.settings
	overloaded := available && cpu >= s.CPUThreshold
	feedback := l.completed > 0 && l.completed >= s.MinSamples && (s.LatencyThreshold > 0 || s.ErrorThreshold > 0)
	if feedback {
		overloaded = overloaded ||
			(s.LatencyThreshold > 0 && l.elapsed/float64(l.completed) >= s.LatencyThreshold.Seconds()) ||
			(s.ErrorThreshold > 0 && float64(l.failed)/float64(l.completed) >= s.ErrorThreshold)
	}
	switch {
	case overloaded:
		l.qps = max(s.MinQPS, l.qps*s.DecreaseFactor)
	case available || feedback:
		l.qps = min(s.MaxQPS, l.qps+s.Increase)
	}
	l.bucket.SetRate(tokenbucket.Rate{QPS: l.qps, Burst: s.Burst}, now)
	l.next = now.Add(s.Interval)
	l.completed, l.failed, l.elapsed = 0, 0, 0
}

func (l *AIMD) observe(started time.Time, result admission.Result) {
	if result == admission.Canceled {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.completed++
	if result == admission.Failure || result == admission.Panic {
		l.failed++
	}
	l.elapsed += time.Since(started).Seconds()
}
