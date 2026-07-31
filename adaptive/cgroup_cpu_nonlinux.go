//go:build !linux || android

package adaptive

// CgroupCPUUsage reports unavailable on platforms without Linux cgroup sampling.
func CgroupCPUUsage() (float64, bool) {
	return 0, false
}
