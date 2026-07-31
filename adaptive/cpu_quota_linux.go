//go:build !android

package adaptive

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/prometheus/procfs"
)

// capacityCores combines the accounting hierarchy's quota with CPU placement limits.
func (r cgroupCPUReader) capacityCores(paths cpuCgroupPaths, onlineCores func() float64) float64 {
	var cpuset float64
	var effectiveSet bool
	for _, mount := range r.mounts {
		if !mount.cpuset {
			continue
		}
		group := paths.cpuset
		if mount.unified {
			group = paths.unified
		}
		cores, effective := mount.cpuSetCores(group)
		cpuset = smallerCPULimit(cpuset, cores)
		effectiveSet = effectiveSet || effective
	}
	if !effectiveSet {
		cpuset = smallerCPULimit(cpuset, onlineCores())
	}
	// An explicit v1 cpuacct hierarchy takes precedence on hybrid hosts.
	if paths.usage != "" {
		paths.unified = ""
	}
	return smallerCPULimit(r.quotaCores(paths), cpuset)
}

// quotaCores returns the smallest visible CPU quota in cores, or zero if unlimited or unavailable.
func (r cgroupCPUReader) quotaCores(paths cpuCgroupPaths) float64 {
	var limit float64
	for _, mount := range r.mounts {
		if !mount.quota {
			continue
		}
		group := paths.quota
		if mount.unified {
			group = paths.unified
		}
		limit = smallerCPULimit(limit, mount.quotaCores(group))
	}
	return limit
}

func (m cpuCgroupMount) quotaCores(group string) float64 {
	dir, ok := m.directory(group)
	if !ok {
		return 0
	}
	var limit float64
	for ; ; dir = filepath.Dir(dir) {
		// Ancestors can constrain a group that has no limit of its own.
		limit = smallerCPULimit(limit, readCPUQuota(dir, m.unified))
		if dir == m.path {
			return limit
		}
	}
}

// A zero limit represents an unavailable or unlimited constraint.
func smallerCPULimit(limit, candidate float64) float64 {
	if candidate > 0 && (limit == 0 || candidate < limit) {
		return candidate
	}
	return limit
}

func readCPUQuota(dir string, unified bool) float64 {
	var quota, period string
	if unified {
		data, err := os.ReadFile(filepath.Join(dir, "cpu.max"))
		fields := strings.Fields(string(data))
		if err != nil || len(fields) != 2 {
			return 0
		}
		quota, period = fields[0], fields[1]
	} else {
		quotaData, err := os.ReadFile(filepath.Join(dir, "cpu.cfs_quota_us"))
		quota = strings.TrimSpace(string(quotaData))
		if err != nil || quota == "-1" {
			return 0
		}
		periodData, err := os.ReadFile(filepath.Join(dir, "cpu.cfs_period_us"))
		if err != nil {
			return 0
		}
		period = strings.TrimSpace(string(periodData))
	}
	q, quotaErr := strconv.ParseUint(quota, 10, 64)
	p, periodErr := strconv.ParseUint(period, 10, 64)
	if quotaErr != nil || periodErr != nil || q == 0 || p == 0 {
		return 0
	}
	return float64(q) / float64(p)
}

func (m cpuCgroupMount) cpuSetCores(group string) (float64, bool) {
	dir, ok := m.directory(group)
	if !ok {
		return 0, false
	}
	effective := "cpuset.effective_cpus"
	if m.unified {
		effective = "cpuset.cpus.effective"
	}
	var configured float64
	for ; ; dir = filepath.Dir(dir) {
		if count := readCPUList(filepath.Join(dir, effective)); count > 0 {
			return count, true
		}
		if configured == 0 {
			configured = readCPUList(filepath.Join(dir, "cpuset.cpus"))
		}
		if dir == m.path {
			return configured, false
		}
	}
}

func onlineCPUCores() float64 {
	if count := readCPUList("/sys/devices/system/cpu/online"); count > 0 {
		return count
	}
	stat, err := procfs.NewStat()
	if err != nil {
		return 0
	}
	return float64(len(stat.CPU))
}

func readCPUList(file string) float64 {
	data, err := os.ReadFile(file)
	if err != nil {
		return 0
	}
	var count, next uint64
	for entry := range strings.SplitSeq(strings.TrimSpace(string(data)), ",") {
		first, last, isRange := strings.Cut(entry, "-")
		start, err := strconv.ParseUint(first, 10, 32)
		if err != nil || start < next {
			return 0
		}
		end := start
		if isRange {
			end, err = strconv.ParseUint(last, 10, 32)
			if err != nil || end < start {
				return 0
			}
		}
		count += end - start + 1
		next = end + 1
	}
	return float64(count)
}
