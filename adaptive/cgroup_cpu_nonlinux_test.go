//go:build !linux || android

package adaptive

import "testing"

func TestCgroupCPUUsageIsUnavailableOutsideLinux(t *testing.T) {
	if usage, available := CgroupCPUUsage(); usage != 0 || available {
		t.Fatalf("non-Linux usage = %v, %t", usage, available)
	}
}
