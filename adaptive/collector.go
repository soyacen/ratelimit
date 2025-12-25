// Package adaptive implements process-wide adaptive concurrency and rate limits.
package adaptive

import (
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/shirou/gopsutil/v4/process"
)

// CPUUsage returns a normalized utilization in [0,1] and whether the sample is valid.
// Supply a non-blocking sampler to use a different CPU accounting source.
type CPUUsage func() (usage float64, available bool)

type cpuSample struct {
	usage float64
	at    time.Time
}

var (
	startCPU sync.Once
	cpu      atomic.Pointer[cpuSample]
)

func defaultCPU() (float64, bool) {
	startCPU.Do(func() { go collectCPU() })
	sample := cpu.Load()
	if sample == nil || time.Since(sample.at) > 2*time.Second {
		return 0, false
	}
	return sample.usage, true
}

func collectCPU() {
	quota := currentCPUQuota()
	current := &process.Process{Pid: int32(os.Getpid())}
	// The first Percent(0) call establishes the baseline for interval samples.
	_, err := current.Percent(0)
	haveBaseline := err == nil
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	var previousCapacity float64
	for range ticker.C {
		percent, err := current.Percent(0)
		if err != nil || !haveBaseline {
			haveBaseline = err == nil
			continue
		}
		capacity := quota.cores()
		if capacity == 0 {
			capacity = float64(runtime.GOMAXPROCS(0))
		}
		usage := normalizeCPU(percent, capacity)
		now := time.Now()
		if previous := cpu.Load(); previous != nil && capacity == previousCapacity && now.Sub(previous.at) <= time.Second {
			usage = previous.usage*0.95 + usage*0.05
		}
		previousCapacity = capacity
		cpu.Store(&cpuSample{usage: usage, at: now})
	}
}

func normalizeCPU(percent, capacity float64) float64 {
	// gopsutil reports 100 percent per fully utilized CPU.
	return min(1, percent/(100*capacity))
}

func cpuReading(collect CPUUsage) (float64, bool) {
	usage, valid := collect()
	// This also rejects NaN.
	return usage, valid && usage >= 0 && usage <= 1
}
