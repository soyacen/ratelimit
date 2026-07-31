//go:build !android

package adaptive

import "testing"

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
			quota := cgroupCPUFixture(t, tc.groups, tc.mounts, tc.files)
			groups, err := quota.proc.Cgroups()
			if err != nil {
				t.Fatal(err)
			}
			if got := quota.quotaCores(cgroupCPUPaths(groups)); got != tc.want {
				t.Fatalf("CPU quota = %g cores, want %g", got, tc.want)
			}
		})
	}
}
