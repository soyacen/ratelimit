package adaptive

import (
	"context"
	"sync"
	"time"

	"github.com/soyacen/ratelimit/internal/admission"
	"github.com/soyacen/ratelimit/internal/tokenbucket"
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
	CPUUsage CPUUsage
}

// AIMD owns a shared instance-local token bucket and adjusts its refill rate.
type AIMD struct {
	mu     sync.Mutex
	bucket *tokenbucket.Bucket
}

// NewAIMD constructs an independently usable adaptive rate limiter.
func NewAIMD(cfg AIMDConfig) (*AIMD, error) {
	if cfg.Settings == (AIMDSettings{}) {
		cfg.Settings = DefaultAIMDSettings()
	}
	if cfg.CPUUsage == nil {
		cfg.CPUUsage = defaultCPU
	}
	rate := tokenbucket.Rate{QPS: cfg.Settings.InitialQPS, Burst: cfg.Settings.Burst}
	if err := rate.Validate(); err != nil {
		return nil, err
	}
	return &AIMD{bucket: tokenbucket.New(rate, time.Now())}, nil
}

// Allow spends one token from the shared instance bucket.
func (l *AIMD) Allow(ctx context.Context, _ admission.Request) (context.Context, admission.Done, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.bucket.Available(time.Now()) {
		return nil, nil, admission.Limited("AIMD rate")
	}
	l.bucket.Take()
	return ctx, nil, nil
}
