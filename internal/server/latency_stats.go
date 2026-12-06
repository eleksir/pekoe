// @tag server
// @tag info
package server

import (
	"math"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Redis clamps every command duration to this nanosecond range before adding it
// to the per-command histogram (LATENCY_HISTOGRAM_MIN/MAX_VALUE, server.h:854-855).
const (
	latencyMinNanos = int64(1)
	latencyMaxNanos = int64(1_000_000_000)
)

// latencyPercentiles is the default INFO # Latencystats percentile set
// (latency-tracking-info-percentiles, server.c:2480-2484).
var latencyPercentiles = []struct {
	label string
	p     float64
}{
	{"p50", 50},
	{"p99", 99},
	{"p99.9", 99.9},
}

// latencyStats keeps one nanosecond histogram per executed command fullname, plus
// the counters INFO # Commandstats reports. The histogram is exact (a
// value-to-count map) rather than Redis' HdrHistogram quantisation; the wire
// format and the reported percentiles are the same.
type latencyStats struct {
	mu       sync.Mutex
	hist     map[string]map[int64]uint64
	calls    map[string]int64
	usec     map[string]int64
	rejected map[string]int64
	failed   map[string]int64
}

// ensureLocked creates the maps on first use so the zero value is usable.
// The caller must hold l.mu.
func (l *latencyStats) ensureLocked() {
	if l.hist == nil {
		l.hist = make(map[string]map[int64]uint64)
		l.calls = make(map[string]int64)
		l.usec = make(map[string]int64)
		l.rejected = make(map[string]int64)
		l.failed = make(map[string]int64)
	}
}

// recordRejected counts a command rejected at dispatch (arity or the RESP2
// pub/sub gate), which C tracks as rejected_calls (server.c:4292).
func (l *latencyStats) recordRejected(fullname string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.ensureLocked()
	l.rejected[fullname]++
}

// recordFailed counts an executed command that replied with an error, which C
// tracks as failed_calls (server.c:4080).
func (l *latencyStats) recordFailed(fullname string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.ensureLocked()
	l.failed[fullname]++
}

// record adds one command execution duration to the command's histogram.
func (l *latencyStats) record(fullname string, d time.Duration) {
	ns := d.Nanoseconds()
	if ns < latencyMinNanos {
		ns = latencyMinNanos
	}
	if ns > latencyMaxNanos {
		ns = latencyMaxNanos
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	l.ensureLocked()
	h := l.hist[fullname]
	if h == nil {
		h = make(map[int64]uint64)
		l.hist[fullname] = h
	}
	h[ns]++
	l.calls[fullname]++
	l.usec[fullname] += d.Microseconds()
}

// percentile returns the nearest-rank percentile of h, in nanoseconds. Ties are
// resolved by the cumulative count, matching hdr_value_at_percentile's rank.
func percentile(h map[int64]uint64, total uint64, p float64) int64 {
	rank := uint64(math.Ceil(p / 100 * float64(total)))
	if rank < 1 {
		rank = 1
	}
	values := make([]int64, 0, len(h))
	for v := range h {
		values = append(values, v)
	}
	sort.Slice(values, func(i, j int) bool { return values[i] < values[j] })

	var cumulative uint64
	for _, v := range values {
		cumulative += h[v]
		if cumulative >= rank {
			return v
		}
	}
	return values[len(values)-1]
}

// commandStatsSection renders INFO # Commandstats. Commands are emitted in
// lexicographic order (Redis dict order is unspecified) once they were called at
// least once or rejected/failed (info.md:383-396).
func (s *Server) commandStatsSection() string {
	s.latency.mu.Lock()
	names := make([]string, 0, len(s.latency.calls)+len(s.latency.rejected)+len(s.latency.failed))
	seen := make(map[string]struct{}, cap(names))
	calls := make(map[string]int64, len(s.latency.calls))
	usec := make(map[string]int64, len(s.latency.usec))
	rejected := make(map[string]int64, len(s.latency.rejected))
	failed := make(map[string]int64, len(s.latency.failed))
	for name, n := range s.latency.calls {
		names = append(names, name)
		seen[name] = struct{}{}
		calls[name] = n
		usec[name] = s.latency.usec[name]
	}
	for name, n := range s.latency.rejected {
		if _, ok := seen[name]; !ok {
			names = append(names, name)
			seen[name] = struct{}{}
		}
		rejected[name] = n
	}
	for name, n := range s.latency.failed {
		if _, ok := seen[name]; !ok {
			names = append(names, name)
			seen[name] = struct{}{}
		}
		failed[name] = n
	}
	s.latency.mu.Unlock()

	sort.Strings(names)

	var b strings.Builder
	b.WriteString("# Commandstats\r\n")
	for _, name := range names {
		n := calls[name]
		perCall := 0.0
		if n > 0 {
			perCall = float64(usec[name]) / float64(n)
		}
		b.WriteString("cmdstat_")
		b.WriteString(sanitizeInfoToken(name))
		b.WriteString(":calls=")
		b.WriteString(strconv.FormatInt(n, 10))
		b.WriteString(",usec=")
		b.WriteString(strconv.FormatInt(usec[name], 10))
		b.WriteString(",usec_per_call=")
		b.WriteString(strconv.FormatFloat(perCall, 'f', 2, 64))
		b.WriteString(",rejected_calls=")
		b.WriteString(strconv.FormatInt(rejected[name], 10))
		b.WriteString(",failed_calls=")
		b.WriteString(strconv.FormatInt(failed[name], 10))
		b.WriteString("\r\n")
	}
	b.WriteString("\r\n")
	return b.String()
}

// latencyStatsSection renders INFO # Latencystats. Commands are emitted in
// lexicographic order; Redis uses command-table iteration order, which is
// explicitly unspecified (server.c:6247-6268). Only commands that ran at least
// once have a histogram and therefore a line.
func (s *Server) latencyStatsSection() string {
	s.latency.mu.Lock()
	names := make([]string, 0, len(s.latency.hist))
	snapshot := make(map[string]map[int64]uint64, len(s.latency.hist))
	for name, h := range s.latency.hist {
		names = append(names, name)
		cp := make(map[int64]uint64, len(h))
		for v, n := range h {
			cp[v] = n
		}
		snapshot[name] = cp
	}
	s.latency.mu.Unlock()

	sort.Strings(names)

	var b strings.Builder
	b.WriteString("# Latencystats\r\n")
	for _, name := range names {
		h := snapshot[name]
		var total uint64
		for _, n := range h {
			total += n
		}
		b.WriteString("latency_percentiles_usec_")
		b.WriteString(sanitizeInfoToken(name))
		b.WriteString(":")
		for i, pct := range latencyPercentiles {
			if i > 0 {
				b.WriteString(",")
			}
			b.WriteString(pct.label)
			b.WriteString("=")
			b.WriteString(strconv.FormatFloat(float64(percentile(h, total, pct.p))/1000.0, 'f', 3, 64))
		}
		b.WriteString("\r\n")
	}
	b.WriteString("\r\n")
	return b.String()
}
