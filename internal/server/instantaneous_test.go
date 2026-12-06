// @tag server
// @tag info
package server

import "testing"

// TestInstantaneousMetricWindow pins the ring/mean arithmetic of
// getInstantaneousMetric (server.c:892-913): the first observation is only a
// baseline, 16 samples fill the ring, and a 17th overwrites the oldest slot.
func TestInstantaneousMetricWindow(t *testing.T) {
	var m instantaneousMetric
	m.track(0, 1000, 1) // baseline only
	if got := m.get(); got != 0 {
		t.Fatalf("mean after baseline = %d, want 0", got)
	}

	value, base := int64(0), int64(1000)
	for i := 0; i < statsMetricSamples; i++ {
		value += 16
		base++
		m.track(value, base, 1)
	}
	if got := m.get(); got != 16 {
		t.Fatalf("mean after 16 samples = %d, want 16", got)
	}

	// The 17th sample is 32 and replaces the oldest 16: (15*16 + 32) / 16.
	value += 32
	base++
	m.track(value, base, 1)
	if got := m.get(); got != 17 {
		t.Fatalf("mean after ring wrap = %d, want 17", got)
	}
}

// A non-positive base delta contributes a zero sample, matching
// trackInstantaneousMetric's `base > 0 ? ... : 0` (server.c:894-897).
func TestInstantaneousMetricZeroBaseDelta(t *testing.T) {
	var m instantaneousMetric
	m.track(10, 100, 1_000_000) // baseline
	m.track(20, 100, 1_000_000) // no elapsed base: zero sample
	if got := m.get(); got != 0 {
		t.Fatalf("mean with a zero base delta = %d, want 0", got)
	}
}

// TestStatsSamplerRates checks the five metrics against a hand-derived sample
// pair (N=3 derivation in spec/history/verification.md Pass 17).
func TestStatsSamplerRates(t *testing.T) {
	var s statsSampler
	s.sample(statsSample{elCycles: 10, elDuration: 100}, 1000)
	s.sample(statsSample{
		command:    100,
		netInput:   2048,
		netOutput:  4096,
		elCycles:   20,
		elDuration: 300,
	}, 2000)

	command, netInput, netOutput, elCycles, elDuration := s.snapshot()
	if command != 6250 { // (100 * 1e6 / 1000) / 16
		t.Fatalf("command mean = %d, want 6250", command)
	}
	if netInput != 128000 { // (2048 * 1e6 / 1000) / 16
		t.Fatalf("net input mean = %d, want 128000", netInput)
	}
	if netOutput != 256000 { // (4096 * 1e6 / 1000) / 16
		t.Fatalf("net output mean = %d, want 256000", netOutput)
	}
	if elCycles != 625 { // (10 * 1e6 / 1000) / 16
		t.Fatalf("event-loop cycle mean = %d, want 625", elCycles)
	}
	if elDuration != 1 { // ((300-100) / (20-10)) / 16
		t.Fatalf("event-loop duration mean = %d, want 1", elDuration)
	}
}

// TestInfoStatsUsesInstantaneousSampler ties the sampler to the INFO rendering:
// the KiB/s columns divide by 1024 and the mean is the ring mean.
func TestInfoStatsUsesInstantaneousSampler(t *testing.T) {
	srv, _ := newRealHubServer(t)
	srv.stats.sample(statsSample{elCycles: 10, elDuration: 100}, 1000)
	srv.stats.sample(statsSample{
		command:    100,
		netInput:   2048,
		netOutput:  4096,
		elCycles:   20,
		elDuration: 300,
	}, 2000)

	section := srv.infoSection("stats")
	want := map[string]string{
		"instantaneous_ops_per_sec":              "6250",
		"instantaneous_input_kbps":               "125.00",
		"instantaneous_output_kbps":              "250.00",
		"instantaneous_eventloop_cycles_per_sec": "625",
		"instantaneous_eventloop_duration_usec":  "1",
	}
	for field, wantValue := range want {
		got, ok := infoField(section, field)
		if !ok {
			t.Fatalf("stats section missing %s", field)
		}
		if got != wantValue {
			t.Fatalf("%s = %q, want %q", field, got, wantValue)
		}
	}
}

// Counters alone do not move the instantaneous fields: before the first cron
// samples they are the zero-initialised ring mean, not a lifetime average.
func TestInfoStatsInstantaneousStartsAtZero(t *testing.T) {
	srv, _ := newRealHubServer(t)
	srv.totalCommandsProcessed.Store(1000)
	srv.totalNetInputBytes.Store(1 << 20)
	srv.totalNetOutputBytes.Store(1 << 20)

	section := srv.infoSection("stats")
	want := map[string]string{
		"instantaneous_ops_per_sec":              "0",
		"instantaneous_input_kbps":               "0.00",
		"instantaneous_output_kbps":              "0.00",
		"instantaneous_eventloop_cycles_per_sec": "0",
		"instantaneous_eventloop_duration_usec":  "0",
	}
	for field, wantValue := range want {
		got, ok := infoField(section, field)
		if !ok {
			t.Fatalf("stats section missing %s", field)
		}
		if got != wantValue {
			t.Fatalf("%s = %q, want %q (lifetime average leaked?)", field, got, wantValue)
		}
	}
}
