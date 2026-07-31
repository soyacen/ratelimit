//go:build !android

package adaptive

import (
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/procfs"
)

var (
	startCgroupCPU sync.Once
	cgroupCPU      cgroupCPUSampler
)

func defaultCPUSampler() CPUUsage {
	return CgroupCPUUsage
}

// CgroupCPUUsage returns normalized CPU usage for the current Linux cgroup.
// It reports unavailable until there is a fresh sample.
func CgroupCPUUsage() (float64, bool) {
	startCgroupCPU.Do(func() { go collectCgroupCPU() })
	return cgroupCPU.sample.Load().value(time.Now())
}

func collectCgroupCPU() {
	reader := currentCgroupCPUReader()
	ticker := time.NewTicker(cpuSampleInterval)
	defer ticker.Stop()
	for {
		reading := reader.read(onlineCPUCores)
		cgroupCPU.record(reading, time.Now())
		<-ticker.C
		if reading.source == "" {
			reader = currentCgroupCPUReader()
		}
	}
}

type cgroupCPUReading struct {
	groups cpuCgroupPaths
	source string
	usage  uint64
	unit   time.Duration
	cores  float64
}

type cgroupCPUSampler struct {
	previous   cgroupCPUReading
	previousAt time.Time
	sample     atomic.Pointer[cpuSample]
}

func (s *cgroupCPUSampler) record(reading cgroupCPUReading, now time.Time) {
	if reading.groups == (cpuCgroupPaths{}) {
		return
	}
	previous := s.previous
	if reading.groups != previous.groups || (reading.cores > 0 && reading.cores != previous.cores) {
		s.sample.Store(nil)
		s.previousAt = time.Time{}
	}
	if reading.source == "" || reading.cores == 0 {
		return
	}
	elapsed := now.Sub(s.previousAt)
	s.previous, s.previousAt = reading, now
	if elapsed <= 0 || elapsed > cpuSampleMaxAge || reading.source != previous.source || reading.usage < previous.usage {
		s.sample.Store(nil)
		return
	}
	cpuTime := float64(reading.usage-previous.usage) * float64(reading.unit)
	usage := min(1, cpuTime/float64(elapsed)/reading.cores)
	usage = smoothCPUUsage(s.sample.Load(), now, usage)
	s.sample.Store(&cpuSample{usage: usage, at: now})
}

type cgroupCPUReader struct {
	proc   procfs.Proc
	mounts []cpuCgroupMount
}

type cpuCgroupMount struct {
	root    string
	path    string
	unified bool
	quota   bool
	usage   bool
	cpuset  bool
}

var mountPathUnescape = strings.NewReplacer(`\040`, " ", `\011`, "\t", `\012`, "\n", `\134`, `\`)

func currentCgroupCPUReader() cgroupCPUReader {
	self, err := procfs.Self()
	if err != nil {
		return cgroupCPUReader{}
	}
	return newCgroupCPUReader(self)
}

func newCgroupCPUReader(proc procfs.Proc) cgroupCPUReader {
	reader := cgroupCPUReader{proc: proc}
	mounts, err := proc.MountInfo()
	if err != nil {
		return reader
	}
	for _, mount := range mounts {
		unified := mount.FSType == "cgroup2"
		_, hasCPU := mount.SuperOptions["cpu"]
		_, hasCPUAcct := mount.SuperOptions["cpuacct"]
		_, hasCPUSet := mount.SuperOptions["cpuset"]
		if !unified && !(mount.FSType == "cgroup" && (hasCPU || hasCPUAcct || hasCPUSet)) {
			continue
		}
		root := mountPathUnescape.Replace(mount.Root)
		mountPoint := mountPathUnescape.Replace(mount.MountPoint)
		if path.IsAbs(root) && filepath.IsAbs(mountPoint) {
			reader.mounts = append(reader.mounts, cpuCgroupMount{
				root: root, path: filepath.Clean(mountPoint), unified: unified,
				quota: unified || hasCPU, usage: unified || hasCPUAcct, cpuset: unified || hasCPUSet,
			})
		}
	}
	return reader
}

func (r cgroupCPUReader) read(onlineCores func() float64) cgroupCPUReading {
	if len(r.mounts) == 0 {
		return cgroupCPUReading{}
	}
	groups, err := r.proc.Cgroups()
	if err != nil {
		return cgroupCPUReading{}
	}
	paths := cgroupCPUPaths(groups)
	reading := cgroupCPUReading{groups: paths}
	// Separate v1 hierarchies can account for different sets of tasks, even
	// when both paths have the same name. Do not pair a quota with those counters.
	if !paths.sharedCPU && (paths.quota != "" || paths.usage != "" && paths.unified != "") {
		return reading
	}
	reading.cores = r.capacityCores(paths, onlineCores)
	// On a hybrid host, an explicit v1 cpuacct membership identifies the
	// accounting hierarchy. The v2 root may cover a different set of tasks.
	unifiedUsage := paths.usage == ""
	for _, mount := range r.mounts {
		if !mount.usage || mount.unified != unifiedUsage {
			continue
		}
		group := paths.usage
		if mount.unified {
			group = paths.unified
		}
		dir, ok := mount.directory(group)
		if !ok {
			continue
		}
		if source, usage, unit := readCgroupCPUUsage(dir, mount.unified); source != "" {
			reading.source, reading.usage, reading.unit = source, usage, unit
			break
		}
	}
	return reading
}

func readCgroupCPUUsage(dir string, unified bool) (string, uint64, time.Duration) {
	if !unified {
		source := filepath.Join(dir, "cpuacct.usage")
		data, err := os.ReadFile(source)
		if err == nil {
			if usage, err := strconv.ParseUint(strings.TrimSpace(string(data)), 10, 64); err == nil {
				return source, usage, time.Nanosecond
			}
		}
		return "", 0, 0
	}
	source := filepath.Join(dir, "cpu.stat")
	data, err := os.ReadFile(source)
	if err == nil {
		for line := range strings.SplitSeq(string(data), "\n") {
			fields := strings.Fields(line)
			if len(fields) == 2 && fields[0] == "usage_usec" {
				if usage, err := strconv.ParseUint(fields[1], 10, 64); err == nil {
					return source, usage, time.Microsecond
				}
				break
			}
		}
	}
	return "", 0, 0
}

type cpuCgroupPaths struct {
	unified   string
	quota     string
	usage     string
	cpuset    string
	sharedCPU bool
}

func cgroupCPUPaths(groups []procfs.Cgroup) cpuCgroupPaths {
	var paths cpuCgroupPaths
	for _, group := range groups {
		if group.HierarchyID == 0 {
			paths.unified = group.Path
			continue
		}
		hasCPU := slices.Contains(group.Controllers, "cpu")
		hasUsage := slices.Contains(group.Controllers, "cpuacct")
		if hasCPU {
			paths.quota = group.Path
		}
		if hasUsage {
			paths.usage = group.Path
			paths.sharedCPU = hasCPU
		}
		if slices.Contains(group.Controllers, "cpuset") {
			paths.cpuset = group.Path
		}
	}
	return paths
}

// directory resolves a cgroup path within this mount's visible root.
func (m cpuCgroupMount) directory(group string) (string, bool) {
	if group == "" {
		return "", false
	}
	rel, ok := strings.CutPrefix(group, strings.TrimSuffix(m.root, "/")+"/")
	if group == m.root {
		rel, ok = ".", true
	}
	if !ok || !filepath.IsLocal(rel) {
		return "", false
	}
	return filepath.Join(m.path, rel), true
}
