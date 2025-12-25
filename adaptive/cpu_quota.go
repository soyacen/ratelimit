package adaptive

import (
	"os"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"

	"github.com/prometheus/procfs"
)

type cpuQuota struct {
	proc   procfs.Proc
	mounts []cpuCgroupMount
}

type cpuCgroupMount struct {
	root    string
	path    string
	unified bool
}

var mountPathUnescape = strings.NewReplacer(`\040`, " ", `\011`, "\t", `\012`, "\n", `\134`, `\`)

func currentCPUQuota() cpuQuota {
	if runtime.GOOS != "linux" {
		return cpuQuota{}
	}
	self, err := procfs.Self()
	if err != nil {
		return cpuQuota{}
	}
	return newCPUQuota(self)
}

func newCPUQuota(proc procfs.Proc) cpuQuota {
	reader := cpuQuota{proc: proc}
	mounts, err := proc.MountInfo()
	if err != nil {
		return reader
	}
	for _, mount := range mounts {
		unified := mount.FSType == "cgroup2"
		_, hasCPU := mount.SuperOptions["cpu"]
		if !unified && !(mount.FSType == "cgroup" && hasCPU) {
			continue
		}
		root := mountPathUnescape.Replace(mount.Root)
		mountPoint := mountPathUnescape.Replace(mount.MountPoint)
		if path.IsAbs(root) && filepath.IsAbs(mountPoint) {
			reader.mounts = append(reader.mounts, cpuCgroupMount{root: root, path: filepath.Clean(mountPoint), unified: unified})
		}
	}
	return reader
}

// cores returns the smallest visible CPU quota in cores, or zero if unlimited or unavailable.
func (q cpuQuota) cores() float64 {
	if len(q.mounts) == 0 {
		return 0
	}
	groups, err := q.proc.Cgroups()
	if err != nil {
		return 0
	}
	var limit float64
	for _, group := range groups {
		unified := group.HierarchyID == 0
		if !unified && !slices.Contains(group.Controllers, "cpu") {
			continue
		}
		for _, mount := range q.mounts {
			if mount.unified == unified {
				if cores := mount.cores(group.Path); cores > 0 && (limit == 0 || cores < limit) {
					limit = cores
				}
			}
		}
	}
	return limit
}

func (m cpuCgroupMount) cores(group string) float64 {
	rel, ok := strings.CutPrefix(group, strings.TrimSuffix(m.root, "/")+"/")
	if group == m.root {
		rel, ok = ".", true
	}
	if !ok || !filepath.IsLocal(rel) {
		return 0
	}
	var limit float64
	for dir := filepath.Join(m.path, rel); ; dir = filepath.Dir(dir) {
		// Ancestors can constrain a group that has no limit of its own.
		if cores := readCPUQuota(dir, m.unified); cores > 0 && (limit == 0 || cores < limit) {
			limit = cores
		}
		if dir == m.path {
			return limit
		}
	}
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
