//go:build !linux || android

package adaptive

import (
	"math"
	"runtime"
	"testing"
	"time"
)

func TestAdaptiveDefaultCPUSampler(t *testing.T) {
	checkAdaptiveDefaultCPUSampler(t, systemCPU)
}

func TestAverageCPUUsage(t *testing.T) {
	for _, tt := range []struct {
		name        string
		percentages []float64
		usage       float64
		valid       bool
	}{
		{name: "aggregate", percentages: []float64{62.5}, usage: 0.625, valid: true},
		{name: "per CPU", percentages: []float64{0, 25, 100, 75}, usage: 0.5, valid: true},
		{name: "empty"},
		{name: "invalid", percentages: []float64{25, math.NaN()}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if usage, valid := averageCPUUsage(tt.percentages); usage != tt.usage || valid != tt.valid {
				t.Fatalf("usage = %g, %t, want %g, %t", usage, valid, tt.usage, tt.valid)
			}
		})
	}
}

func TestSystemCPUReadsSuccessiveSamples(t *testing.T) {
	if runtime.GOOS != "darwin" && runtime.GOOS != "windows" {
		t.Skip("requires a macOS or Windows host")
	}
	deadline := time.After(4 * time.Second)
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	var first time.Time
	for {
		usage, available := systemCPU()
		if available {
			if !(usage >= 0 && usage <= 1) {
				t.Fatalf("CPU sample %v was not normalized", usage)
			}
			current := systemCPUSample.Load()
			if first.IsZero() {
				first = current.at
			} else if current.at.After(first) {
				if _, valid := current.value(current.at.Add(cpuSampleMaxAge + time.Nanosecond)); valid {
					t.Fatal("expired system CPU sample was reported as valid")
				}
				return
			}
		}
		select {
		case <-deadline:
			t.Fatal("system sampler did not produce two successive samples")
		case <-ticker.C:
		}
	}
}
