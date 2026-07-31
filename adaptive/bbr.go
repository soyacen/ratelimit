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
	// CPUUsage defaults to current cgroup usage on Linux and system-wide usage elsewhere.
	CPUUsage CPUUsage
	Metrics  *metrics.Recorder
}

// BBRRejectionReason identifies the limit that rejected a request.
type BBRRejectionReason string

const (
	BBRHardMax        BBRRejectionReason = "hard_max"
	BBRCPUUnavailable BBRRejectionReason = "cpu_unavailable"
	BBRWarmup         BBRRejectionReason = "warmup"
	BBRAdaptive       BBRRejectionReason = "adaptive"
)

// BBRRejectionError describes a BBR rejection and unwraps to ErrLimited.
type BBRRejectionError struct {
	Reason BBRRejectionReason
}

func (e *BBRRejectionError) Error() string { return admission.ErrLimited.Error() + ": BBR concurrency" }
func (e *BBRRejectionError) Unwrap() error { return admission.ErrLimited }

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
	bucketWidth time.Duration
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
		cfg.CPUUsage = defaultCPUSampler()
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
		l.bucketWidth = next.Window / time.Duration(next.Buckets)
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
	now, limit, reason := l.reserve(cpu, available)
	l.metrics.Capacity(ctx, "bbr", "requests", float64(limit))
	if reason != "" {
		l.metrics.Decision(ctx, "bbr", "concurrency")
		l.metrics.BBRRejected(ctx, string(reason))
		return nil, nil, &BBRRejectionError{Reason: reason}
	}
	return ctx, admission.Track(ctx, l.metrics, "bbr", "allowed", func(admission.Result) {
		l.complete(now)
	}), nil
}

func (l *BBR) reserve(cpu float64, available bool) (time.Time, int64, BBRRejectionReason) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	var estimate int64
	if available {
		estimate = l.capacity(now)
	}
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
		switch {
		case l.inFlight >= l.settings.HardInFlight:
			return now, limit, BBRHardMax
		case !available:
			return now, limit, BBRCPUUnavailable
		case estimate == 0:
			return now, limit, BBRWarmup
		default:
			return now, limit, BBRAdaptive
		}
	}
	l.inFlight++
	return now, limit, ""
}

func (l *BBR) complete(started time.Time) {
	finished := time.Now()
	latency := max(time.Millisecond, finished.Sub(started)).Seconds()
	l.mu.Lock()
	defer l.mu.Unlock()
	tick := int64(max(0, finished.Sub(l.origin)) / l.bucketWidth)
	bucket := &l.buckets[tick%int64(len(l.buckets))]
	// An older completion can acquire the lock after this slot has been
	// reused by a later bucket. In that case its sample has already expired.
	if bucket.start <= tick {
		if bucket.start != tick {
			*bucket = bbrBucket{start: tick}
		}
		bucket.count++
		bucket.total += latency
	}
	l.inFlight--
}

func (l *BBR) capacity(now time.Time) int64 {
	period := l.bucketWidth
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
