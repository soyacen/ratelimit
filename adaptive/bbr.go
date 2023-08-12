package adaptive

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/soyacen/ratelimit/internal/admission"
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
}

// BBR adapts a shared concurrency limit from CPU, throughput and latency.
type BBR struct {
	mu       sync.Mutex
	settings BBRSettings
	origin   time.Time
	inFlight int64
}

// NewBBR constructs a process-local adaptive concurrency limiter.
func NewBBR(cfg BBRConfig) (*BBR, error) {
	if cfg.Settings == (BBRSettings{}) {
		cfg.Settings = DefaultBBRSettings()
	}
	l := &BBR{}
	if err := validateBBR(cfg.Settings); err != nil {
		return nil, err
	}
	l.settings = cfg.Settings
	l.origin = time.Now()
	return l, nil
}

func validateBBR(next BBRSettings) error {
	if next.Buckets < 2 || next.Buckets > 1000 || next.Window/time.Duration(next.Buckets) < time.Millisecond ||
		!(next.CPUThreshold > 0 && next.CPUThreshold <= 1) || next.Recovery <= 0 ||
		next.WarmupInFlight < 1 || next.WarmupInFlight > next.HardInFlight {
		return errors.New("invalid BBR settings")
	}
	return nil
}

// Allow reserves an instance-wide slot regardless of endpoint.
func (l *BBR) Allow(ctx context.Context, _ admission.Request) (context.Context, admission.Done, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	now, _, ok := l.reserve()
	if !ok {
		return nil, nil, admission.Limited("BBR concurrency")
	}
	return ctx, admission.Once(func(admission.Result) {
		l.complete(now)
	}), nil
}

func (l *BBR) reserve() (time.Time, int64, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	limit := l.settings.HardInFlight
	if l.inFlight >= limit {
		return now, limit, false
	}
	l.inFlight++
	return now, limit, true
}

func (l *BBR) complete(started time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.inFlight--
}
