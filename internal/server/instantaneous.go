// @tag server
// @tag info
package server

import (
	"sync"
	"time"
)

// Redis instantaneous metrics (server.h:178-187; server.c:892-913): every
// metric keeps the last 16 per-interval samples in a ring and INFO reports
// their integer mean. The cron samples every 100 ms; a sample is
// (value delta * factor) / base delta, where the base is monotonic
// microseconds for the per-second metrics and the event-loop cycle count for
// the per-cycle duration metric.
const (
	statsMetricSamples  = 16
	statsMetricInterval = 100 * time.Millisecond
	statsMetricFactor   = 1_000_000 // per-second metrics: delta * 1e6 / microseconds
)

// instantaneousMetric is one Redis inst_metric (server.h:2249-2254).
type instantaneousMetric struct {
	samples   [statsMetricSamples]int64
	idx       int
	lastBase  int64
	lastValue int64
}

// track records one observation. The first call only establishes the baseline,
// and a non-positive base delta records a zero sample, exactly like
// trackInstantaneousMetric (server.c:892-903).
func (m *instantaneousMetric) track(value, base, factor int64) {
	if m.lastBase > 0 {
		deltaBase := base - m.lastBase
		deltaValue := value - m.lastValue
		sample := int64(0)
		if deltaBase > 0 {
			sample = deltaValue * factor / deltaBase
		}
		m.samples[m.idx] = sample
		m.idx = (m.idx + 1) % statsMetricSamples
	}
	m.lastBase = base
	m.lastValue = value
}

// get returns the integer mean of all 16 slots, including not-yet-filled zero
// slots, like getInstantaneousMetric (server.c:906-913).
func (m *instantaneousMetric) get() int64 {
	var sum int64
	for _, sample := range m.samples {
		sum += sample
	}
	return sum / statsMetricSamples
}

// statsSampler holds the five instantaneous metrics pekoe reports. The two
// replication metrics are always zero (no replication) and are emitted as the
// LIT value 0.00, so they are not sampled.
type statsSampler struct {
	mu         sync.Mutex
	command    instantaneousMetric
	netInput   instantaneousMetric
	netOutput  instantaneousMetric
	elCycles   instantaneousMetric
	elDuration instantaneousMetric
}

// statsSample is one cron observation of the five underlying counters.
type statsSample struct {
	command    int64
	netInput   int64
	netOutput  int64
	elCycles   int64
	elDuration int64
}

// sample records one observation. nowUs is monotonic microseconds.
func (s *statsSampler) sample(values statsSample, nowUs int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.command.track(values.command, nowUs, statsMetricFactor)
	s.netInput.track(values.netInput, nowUs, statsMetricFactor)
	s.netOutput.track(values.netOutput, nowUs, statsMetricFactor)
	s.elCycles.track(values.elCycles, nowUs, statsMetricFactor)
	// C tracks the mean event-loop duration per cycle: duration delta / cycle
	// delta (server.c:1612-1613), so the cycle count is this metric's base.
	s.elDuration.track(values.elDuration, values.elCycles, 1)
}

// snapshot returns the five means INFO renders.
func (s *statsSampler) snapshot() (command, netInput, netOutput, elCycles, elDuration int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.command.get(), s.netInput.get(), s.netOutput.get(), s.elCycles.get(), s.elDuration.get()
}

// sampleInstantaneous records one observation from the server counters. It runs
// from the 100 ms metrics ticker started by Run, mirroring the serverCron
// `run_with_period(100)` block (server.c:1592-1613).
func (s *Server) sampleInstantaneous() {
	s.stats.sample(statsSample{
		command:    s.totalCommandsProcessed.Load(),
		netInput:   s.totalNetInputBytes.Load(),
		netOutput:  s.totalNetOutputBytes.Load(),
		elCycles:   s.eventloopCycles.Load(),
		elDuration: s.eventloopDurationSum.Load(),
	}, time.Since(s.startTime).Microseconds())
}
