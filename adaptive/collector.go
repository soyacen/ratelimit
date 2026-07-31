// Package adaptive implements process-wide adaptive concurrency and rate limits.
package adaptive

import (
	"math"
	"time"
)

// CPUUsage returns a normalized utilization in [0,1] and whether the sample is valid.
// Supply a non-blocking sampler to use a different CPU accounting source.
type CPUUsage func() (usage float64, available bool)

type cpuSample struct {
	usage float64
	at    time.Time
}

const (
	cpuSampleInterval = 500 * time.Millisecond
	cpuSampleMaxAge   = 2 * time.Second
)

func (s *cpuSample) value(now time.Time) (float64, bool) {
	if s == nil || now.Sub(s.at) > cpuSampleMaxAge {
		return 0, false
	}
	return s.usage, true
}

func smoothCPUUsage(previous *cpuSample, now time.Time, usage float64) float64 {
	if previous == nil || now.Sub(previous.at) > 2*cpuSampleInterval || usage == 1 {
		return usage
	}
	delta := usage - previous.usage
	if math.Abs(delta) <= 0.001 {
		return usage
	}
	if delta > 0 {
		return previous.usage + 0.5*delta
	}
	return previous.usage + 0.05*delta
}

func cpuReading(collect CPUUsage) (float64, bool) {
	usage, valid := collect()
	// This also rejects NaN.
	return usage, valid && usage >= 0 && usage <= 1
}
