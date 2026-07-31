//go:build !linux || android

package adaptive

import (
	"sync"
	"sync/atomic"
	"time"
)

var (
	startSystemCPU  sync.Once
	systemCPUSample atomic.Pointer[cpuSample]
)

func defaultCPUSampler() CPUUsage {
	return systemCPU
}

func systemCPU() (float64, bool) {
	startSystemCPU.Do(func() { go collectSystemCPU() })
	return systemCPUSample.Load().value(time.Now())
}

func collectSystemCPU() {
	for {
		percentages, err := readSystemCPUPercentages()
		usage, valid := averageCPUUsage(percentages)
		if err != nil || !valid {
			// Reading the initial counters can fail before the sampling interval.
			time.Sleep(cpuSampleInterval)
			continue
		}
		now := time.Now()
		usage = smoothCPUUsage(systemCPUSample.Load(), now, usage)
		systemCPUSample.Store(&cpuSample{usage: usage, at: now})
	}
}

// averageCPUUsage handles both a system aggregate and per-CPU percentages.
func averageCPUUsage(percentages []float64) (float64, bool) {
	if len(percentages) == 0 {
		return 0, false
	}
	var total float64
	for _, percent := range percentages {
		if !(percent >= 0 && percent <= 100) {
			return 0, false
		}
		total += percent
	}
	return total / (100 * float64(len(percentages))), true
}
