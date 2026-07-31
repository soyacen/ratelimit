package adaptive

import "github.com/shirou/gopsutil/v4/cpu"

func readSystemCPUPercentages() ([]float64, error) {
	// The Windows aggregate is limited to one processor group on large hosts.
	return cpu.Percent(cpuSampleInterval, true)
}
