//go:build !android

package adaptive

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/procfs"
)

func TestCgroupCPUReading(t *testing.T) {
	for _, tt := range []struct {
		name, groups, mounts string
		files                map[string]string
		cores                float64
		usage                uint64
		unit                 time.Duration
	}{
		{
			name:   "v2 ancestor quota under a mounted subtree",
			groups: "0::/pool/app/workers\n",
			mounts: "30 25 0:26 /pool $ROOT/unified ro - cgroup2 cgroup rw\n",
			files: map[string]string{
				"unified/cpu.max":                           "200000 100000\n",
				"unified/app/cpu.max":                       "50000 100000\n",
				"unified/app/workers/cpu.max":               "max 100000\n",
				"unified/app/workers/cpu.stat":              "user_usec 15\nusage_usec 123\nsystem_usec 16\n",
				"unified/app/workers/cpuset.cpus.effective": "0-2,4\n",
			},
			cores: 0.5, usage: 123, unit: time.Microsecond,
		},
		{
			name:   "v2 effective cpuset takes precedence over configured cpuset",
			groups: "0::/\n",
			mounts: "30 25 0:26 / $ROOT/unified ro - cgroup2 cgroup rw\n",
			files: map[string]string{
				"unified/cpu.max":               "800000 100000\n",
				"unified/cpu.stat":              "usage_usec 0\n",
				"unified/cpuset.cpus":           "0-7\n",
				"unified/cpuset.cpus.effective": "0-2,6\n",
			},
			cores: 4, unit: time.Microsecond,
		},
		{
			name:   "v1 shared accounting and quota hierarchy on a hybrid host",
			groups: "0::/\n4:cpu,cpuacct:/pool/app\n6:cpuset:/work/worker\n",
			mounts: "30 25 0:26 / $ROOT/unified ro - cgroup2 cgroup rw\n" +
				"31 25 0:27 /pool $ROOT/cpu ro - cgroup cgroup rw,cpu,cpuacct\n" +
				"33 25 0:29 /work $ROOT/set ro - cgroup cgroup rw,cpuset\n",
			files: map[string]string{
				"unified/cpu.stat":          "usage_usec 999\n",
				"cpu/cpu.cfs_quota_us":      "400000\n",
				"cpu/cpu.cfs_period_us":     "100000\n",
				"cpu/app/cpu.cfs_quota_us":  "-1\n",
				"cpu/app/cpuacct.usage":     "1200000\n",
				"set/cpuset.effective_cpus": "2-3\n",
				"set/worker/cpuset.cpus":    "\n",
			},
			cores: 2, usage: 1200000, unit: time.Nanosecond,
		},
		{
			name:   "v1 separate accounting and quota hierarchies",
			groups: "4:cpu:/app\n5:cpuacct:/\n",
			mounts: "31 25 0:27 / $ROOT/cpu ro - cgroup cgroup rw,cpu\n" +
				"32 25 0:28 / $ROOT/acct ro - cgroup cgroup rw,cpuacct\n",
			files: map[string]string{
				"cpu/app/cpu.cfs_quota_us":  "100000\n",
				"cpu/app/cpu.cfs_period_us": "100000\n",
				"acct/cpuacct.usage":        "1200000\n",
			},
		},
		{
			name:   "v2 quota cannot exceed online CPUs without cpuset",
			groups: "0::/app\n",
			mounts: "30 25 0:26 / $ROOT/unified ro - cgroup2 cgroup rw\n",
			files: map[string]string{
				"unified/app/cpu.stat": "usage_usec 66\n",
				"unified/app/cpu.max":  "800000 100000\n",
			},
			cores: 6, usage: 66, unit: time.Microsecond,
		},
		{
			name:   "v2 child partition uses its own effective cpuset",
			groups: "0::/parent/child\n",
			mounts: "30 25 0:26 / $ROOT/unified ro - cgroup2 cgroup rw\n",
			files: map[string]string{
				"unified/parent/cpuset.cpus.effective":       "0\n",
				"unified/parent/child/cpuset.cpus.effective": "1-4\n",
				"unified/parent/child/cpu.stat":              "usage_usec 66\n",
			},
			cores: 4, usage: 66, unit: time.Microsecond,
		},
		{
			name:   "unlimited cgroup uses online CPUs",
			groups: "0::/app\n",
			mounts: "30 25 0:26 / $ROOT/unified ro - cgroup2 cgroup rw\n",
			files: map[string]string{
				"unified/app/cpu.stat": "usage_usec 66\n",
				"unified/app/cpu.max":  "max 100000\n",
			},
			cores: 6, usage: 66, unit: time.Microsecond,
		},
		{
			name:   "malformed counter is unavailable",
			groups: "0::/app\n",
			mounts: "30 25 0:26 / $ROOT/unified ro - cgroup2 cgroup rw\n",
			files:  map[string]string{"unified/app/cpu.stat": "usage_usec -10\n"},
			cores:  6,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			reader := cgroupCPUFixture(t, tt.groups, tt.mounts, tt.files)
			reading := reader.read(func() float64 { return 6 })
			if reading.cores != tt.cores || reading.usage != tt.usage || reading.unit != tt.unit ||
				(reading.source == "") != (tt.unit == 0) {
				t.Fatalf("reading = %+v, want %.2f cores and %d %v", reading, tt.cores, tt.usage, tt.unit)
			}
		})
	}
}

func TestCgroupCPUSamplerResetsAndExpires(t *testing.T) {
	reader := cgroupCPUFixture(t, "0::/api\n", "30 25 0:26 / $ROOT/unified ro - cgroup2 cgroup rw\n", map[string]string{
		"unified/api/cpu.max":   "50000 100000\n",
		"unified/api/cpu.stat":  "usage_usec 200000\n",
		"unified/other/cpu.max": "200000 100000\n",
	})
	root := filepath.Dir(reader.mounts[0].path)
	write := func(name, value string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(root, name), []byte(value), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	var sampler cgroupCPUSampler
	now := time.Now()
	record := func() {
		now = now.Add(cpuSampleInterval)
		sampler.record(reader.read(func() float64 { return 6 }), now)
	}
	check := func(want float64, valid bool) {
		t.Helper()
		if usage, available := sampler.sample.Load().value(now); usage != want || available != valid {
			t.Fatalf("usage = %v, %t, want %v, %t", usage, available, want, valid)
		}
	}
	record()
	check(0, false)
	write("unified/api/cpu.stat", "usage_usec 400000\n")
	record()
	check(0.8, true)

	write("unified/api/cpu.max", "100000 100000\n")
	record()
	check(0, false)
	write("unified/api/cpu.stat", "usage_usec 600000\n")
	record()
	check(0.4, true)

	write("unified/api/cpu.stat", "usage_usec 100\n")
	record()
	check(0, false)
	write("unified/api/cpu.stat", "usage_usec 1000100\n")
	record()
	check(1, true)

	write("proc/1/cgroup", "0::/other\n")
	record()
	check(0, false)
	write("unified/other/cpu.stat", "usage_usec 2000000\n")
	record()
	check(0, false)
	write("unified/other/cpu.stat", "usage_usec 2500000\n")
	record()
	check(0.5, true)

	now = now.Add(cpuSampleMaxAge)
	check(0.5, true)
	now = now.Add(time.Nanosecond)
	check(0, false)
	record()
	check(0, false)
}

func TestAdaptiveDefaultCPUSampler(t *testing.T) {
	checkAdaptiveDefaultCPUSampler(t, CgroupCPUUsage)
}

func cgroupCPUFixture(t *testing.T, groups, mounts string, files map[string]string) cgroupCPUReader {
	t.Helper()
	root := t.TempDir()
	files["proc/1/cgroup"] = groups
	files["proc/1/mountinfo"] = strings.ReplaceAll(mounts, "$ROOT", strings.ReplaceAll(root, " ", `\040`))
	for name, content := range files {
		path := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	proc, err := procfs.NewFS(filepath.Join(root, "proc"))
	if err != nil {
		t.Fatal(err)
	}
	self, err := proc.Proc(1)
	if err != nil {
		t.Fatal(err)
	}
	return newCgroupCPUReader(self)
}
