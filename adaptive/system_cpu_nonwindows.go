//go:build !windows && (!linux || android)

package adaptive

import "github.com/shirou/gopsutil/v4/cpu"

func readSystemCPUPercentages() ([]float64, error) {
	return cpu.Percent(cpuSampleInterval, false)
}
