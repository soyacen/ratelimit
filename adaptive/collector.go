// Package adaptive implements process-wide adaptive concurrency and rate limits.
package adaptive

// CPUUsage returns a normalized utilization in [0,1] and whether the sample is valid.
// Supply a non-blocking sampler to use a different CPU accounting source.
type CPUUsage func() (usage float64, available bool)

func defaultCPU() (float64, bool) { return 0, false }

func cpuReading(collect CPUUsage) (float64, bool) { return collect() }
