package adaptive

import (
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/prometheus/procfs"
)

func TestCPUQuota(t *testing.T) {
	for _, tc := range []struct {
		name   string
		groups string
		mounts string
		files  map[string]string
		want   float64
	}{
		{
			name:   "cgroup v2 namespace root",
			groups: "0::/\n",
			mounts: "30 25 0:26 / $ROOT/unified ro - cgroup2 cgroup rw\n",
			files:  map[string]string{"unified/cpu.max": "50000 100000\n"},
			want:   0.5,
		},
		{
			name:   "cgroup v2 parent limit and mounted subtree",
			groups: "0::/workloads/pod/app\n",
			mounts: "30 25 0:26 /workloads $ROOT/unified\\040mount ro - cgroup2 cgroup rw\n" +
				"31 25 0:26 /work $ROOT/other ro - cgroup2 cgroup rw\n",
			files: map[string]string{
				"unified mount/pod/app/cpu.max": "100000 100000\n",
				"unified mount/pod/cpu.max":     "75000 100000\n",
				"unified mount/cpu.max":         "max 100000\n",
				"other/cpu.max":                 "10000 100000\n",
			},
			want: 0.75,
		},
		{
			name:   "cgroup v1 CPU controller on hybrid host",
			groups: "0::/pod/app\n4:cpu,cpuacct:/pod/app\n",
			mounts: "30 25 0:26 / $ROOT/unified ro - cgroup2 cgroup rw\n" +
				"31 25 0:27 /pod $ROOT/cpu ro - cgroup cgroup rw,cpu,cpuacct\n",
			files: map[string]string{
				"cpu/app/cpu.cfs_quota_us": "-1\n",
				"cpu/cpu.cfs_quota_us":     "75000\n",
				"cpu/cpu.cfs_period_us":    "50000\n",
			},
			want: 1.5,
		},
		{
			name:   "unlimited and invalid quotas",
			groups: "0::/app\n",
			mounts: "30 25 0:26 / $ROOT/unified ro - cgroup2 cgroup rw\n",
			files: map[string]string{
				"unified/app/cpu.max": "50000 0\n",
				"unified/cpu.max":     "max 100000\n",
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			quota := cpuQuotaFixture(t, tc.groups, tc.mounts, tc.files)
			if got := quota.cores(); got != tc.want {
				t.Fatalf("CPU quota = %g cores, want %g", got, tc.want)
			}
		})
	}
}

func TestCPUQuotaNormalizesFractionalAndUpdatedLimits(t *testing.T) {
	quota := cpuQuotaFixture(t, "0::/\n", "30 25 0:26 / $ROOT/unified ro - cgroup2 cgroup rw\n",
		map[string]string{"unified/cpu.max": "50000 100000\n"})
	if got := normalizeCPU(40, quota.cores()); math.Abs(got-0.8) > 1e-12 {
		t.Fatalf("400m of a 500m CPU quota = %g, want 0.8", got)
	}
	if err := os.WriteFile(filepath.Join(quota.mounts[0].path, "cpu.max"), []byte("100000 100000\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := normalizeCPU(40, quota.cores()); math.Abs(got-0.4) > 1e-12 {
		t.Fatalf("400m of an updated 1 CPU quota = %g, want 0.4", got)
	}
	if got := normalizeCPU(110, quota.cores()); got != 1 {
		t.Fatalf("CPU utilization above quota = %g, want 1", got)
	}
}

func cpuQuotaFixture(t *testing.T, groups, mounts string, files map[string]string) cpuQuota {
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
	return newCPUQuota(self)
}
