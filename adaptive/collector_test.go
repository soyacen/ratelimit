package adaptive

import (
	"reflect"
	"testing"
	"time"
)

func checkAdaptiveDefaultCPUSampler(t *testing.T, want CPUUsage) {
	t.Helper()
	bbr, err := NewBBR(BBRConfig{})
	if err != nil {
		t.Fatal(err)
	}
	aimd, err := NewAIMD(AIMDConfig{})
	if err != nil {
		t.Fatal(err)
	}
	for name, sampler := range map[string]CPUUsage{"BBR": bbr.sample, "AIMD": aimd.sample} {
		if reflect.ValueOf(sampler).Pointer() != reflect.ValueOf(want).Pointer() {
			t.Errorf("%s uses an unexpected default CPU sampler", name)
		}
	}
}

func TestCPUSmoothingRespondsToSustainedLoad(t *testing.T) {
	sample := cpuSample{at: time.Now()}
	for range 4 {
		now := sample.at.Add(cpuSampleInterval)
		sample = cpuSample{at: now, usage: smoothCPUUsage(&sample, now, 0.9)}
	}
	if sample.usage < DefaultBBRSettings().CPUThreshold {
		t.Fatalf("usage after 2 seconds at 90%% = %f", sample.usage)
	}
	now := sample.at.Add(cpuSampleInterval)
	if usage := smoothCPUUsage(&sample, now, 1); usage != 1 {
		t.Fatalf("sustained saturation reported %f, want 1", usage)
	}
	if usage := smoothCPUUsage(&sample, now, 0); usage >= sample.usage || usage == 0 {
		t.Fatalf("falling utilization was not smoothed: %f to %f", sample.usage, usage)
	}
}
