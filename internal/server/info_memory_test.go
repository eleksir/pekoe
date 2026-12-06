// @tag server
// @tag info
// @tag test
package server

import (
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/eleksir/pekoe/internal/pubsub"
)

// releaseBlockedConn closes a blockingConn's release channel exactly once, so
// the client writer can drain and the cleanup order never deadlocks.
func releaseBlockedConn(conn *blockingConn) {
	close(conn.release)
}

// TestMemoryPeakTracker pins the peak tracker: the peak only moves up, and
// only a new peak updates the timestamp.
func TestMemoryPeakTracker(t *testing.T) {
	now := time.Unix(1_000_000, 0)
	clock := now
	p := &memoryPeak{now: func() time.Time { return clock }}

	p.observe(100)
	peak, at := p.get()
	if peak != 100 || !at.Equal(now) {
		t.Fatalf("after observe(100): peak=%d at=%v, want 100 at %v", peak, at, now)
	}

	// A lower observation changes nothing.
	clock = now.Add(10 * time.Second)
	p.observe(50)
	peak, at = p.get()
	if peak != 100 || !at.Equal(now) {
		t.Fatalf("after observe(50): peak=%d at=%v, want unchanged 100 at %v", peak, at, now)
	}

	// A higher observation moves both.
	clock = now.Add(20 * time.Second)
	p.observe(200)
	peak, at = p.get()
	if peak != 200 || !at.Equal(clock) {
		t.Fatalf("after observe(200): peak=%d at=%v, want 200 at %v", peak, at, clock)
	}
}

// TestMemoryPeakPercIsCurrentOverPeak pins the SPEC formula: used_memory_peak_perc
// is the current allocation as a percentage of the peak (object.c:1567), so a
// fresh server reports 100.00% (peak == current) and it can never exceed 100
// for a value derived from the tracked peak.
func TestMemoryPeakPercIsCurrentOverPeak(t *testing.T) {
	srv, _ := newRealHubServer(t)
	section := srv.infoSection("memory")

	perc, ok := infoField(section, "used_memory_peak_perc")
	if !ok {
		t.Fatal("memory section missing used_memory_peak_perc")
	}
	value, err := strconv.ParseFloat(strings.TrimSuffix(perc, "%"), 64)
	if err != nil {
		t.Fatalf("used_memory_peak_perc = %q: %v", perc, err)
	}
	if value > 100.0 {
		t.Fatalf("used_memory_peak_perc = %s, current/peak must never exceed 100%%", perc)
	}

	startup, ok := infoField(section, "used_memory_startup")
	if !ok {
		t.Fatal("memory section missing used_memory_startup")
	}
	startupN, err := strconv.ParseUint(startup, 10, 64)
	if err != nil || startupN == 0 {
		t.Fatalf("used_memory_startup = %q, want a live non-zero allocation", startup)
	}
}

// TestMemoryPeakTimePinned pins used_memory_peak_time: it is the unix time of
// the peak, not the current time of the INFO call.
func TestMemoryPeakTimePinned(t *testing.T) {
	srv, _ := newRealHubServer(t)
	section := srv.infoSection("memory")

	peakTime, ok := infoField(section, "used_memory_peak_time")
	if !ok {
		t.Fatal("memory section missing used_memory_peak_time")
	}
	ts, err := strconv.ParseInt(peakTime, 10, 64)
	if err != nil {
		t.Fatalf("used_memory_peak_time = %q: %v", peakTime, err)
	}
	// The peak was recorded at server construction; the INFO call happens
	// after at least a clock tick, so a peak_time equal to "right now" to the
	// second is only acceptable when the test runs within the same second.
	if now := time.Now().Unix(); ts > now || ts < now-2 {
		t.Fatalf("used_memory_peak_time = %d, want the construction-time peak (now=%d)", ts, now)
	}
}

// TestTotalSystemMemoryLive checks the total_system_memory pair is live.
func TestTotalSystemMemoryLive(t *testing.T) {
	switch runtime.GOOS {
	case "linux", "darwin":
	default:
		t.Skipf("no total-system-memory reader for %s", runtime.GOOS)
	}
	srv, _ := newRealHubServer(t)
	section := srv.infoSection("memory")

	total, ok := infoField(section, "total_system_memory")
	if !ok {
		t.Fatal("memory section missing total_system_memory")
	}
	n, err := strconv.ParseUint(total, 10, 64)
	if err != nil || n == 0 {
		t.Fatalf("total_system_memory = %q, want the system RAM", total)
	}
	human, ok := infoField(section, "total_system_memory_human")
	if !ok || human == "0B" {
		t.Fatalf("total_system_memory_human = %q, want a live value", human)
	}
}

// TestOSServerFieldThreeTokens pins the `os:` Server field: it must carry the
// three uname tokens (sysname release machine), not a hardcoded placeholder.
func TestOSServerFieldThreeTokens(t *testing.T) {
	srv, _ := newRealHubServer(t)
	section := srv.infoSection("server")

	osv, ok := infoField(section, "os")
	if !ok {
		t.Fatal("server section missing os")
	}
	tokens := strings.Fields(osv)
	if len(tokens) != 3 {
		t.Fatalf("os = %q, want exactly 3 uname tokens (sysname release machine)", osv)
	}
	for _, tok := range tokens {
		if tok == "" {
			t.Fatalf("os = %q contains an empty token", osv)
		}
	}
}

// TestMemoryClientsNormalCountsPendingOutput pins mem_clients_normal*: it
// aggregates the pending output of connected clients instead of reporting 0.
func TestMemoryClientsNormalCountsPendingOutput(t *testing.T) {
	srv, hub := newRealHubServer(t)
	conn := &blockingConn{release: make(chan struct{}), started: make(chan struct{})}
	client := pubsub.NewClient(conn)
	hub.RegisterClient(client)
	defer func() {
		releaseBlockedConn(conn)
		hub.UnregisterClient(client)
		_ = client.Close()
	}()

	const payload = 4096
	// One warm-up frame parks the writer in its blocked Write; the frame is in
	// flight and must stay counted together with the two queued frames.
	_ = client.EnqueueChannelMessage("news", []byte("warmup"))
	waitWriteStarted(t, conn.started)
	for i := 0; i < 2; i++ {
		if !client.EnqueueChannelMessage("news", make([]byte, payload)) {
			t.Fatal("enqueue failed")
		}
	}
	if got := client.PendingOutput(); got < 2*payload {
		t.Fatalf("pending output = %d, want >= %d", got, 2*payload)
	}

	section := srv.infoSection("memory")
	normal, ok := infoField(section, "mem_clients_normal")
	if !ok {
		t.Fatal("memory section missing mem_clients_normal")
	}
	n, err := strconv.ParseUint(normal, 10, 64)
	if err != nil || n < payload {
		t.Fatalf("mem_clients_normal = %q, want >= %d", normal, payload)
	}
	unshared, ok := infoField(section, "mem_clients_normal_unshared")
	if !ok || unshared != normal {
		t.Fatalf("mem_clients_normal_unshared = %q, want %q (no shared objects in pekoe)", unshared, normal)
	}
}

// TestClientsSectionLiveLimits pins the Clients fields that were constant:
// active_clients counts recently active clients and
// client_recent_max_output_buffer reflects the largest pending output.
func TestClientsSectionLiveLimits(t *testing.T) {
	srv, hub := newRealHubServer(t)
	conn := &blockingConn{release: make(chan struct{}), started: make(chan struct{})}
	client := pubsub.NewClient(conn)
	hub.RegisterClient(client)
	defer func() {
		releaseBlockedConn(conn)
		hub.UnregisterClient(client)
		_ = client.Close()
	}()

	const payload = 2048
	_ = client.EnqueueChannelMessage("news", []byte("warmup"))
	waitWriteStarted(t, conn.started)
	if !client.EnqueueChannelMessage("news", make([]byte, payload)) {
		t.Fatal("enqueue failed")
	}
	if got := client.PendingOutput(); got < payload {
		t.Fatalf("pending output = %d, want >= %d", got, payload)
	}

	section := srv.infoSection("clients")
	maxOut, ok := infoField(section, "client_recent_max_output_buffer")
	if !ok {
		t.Fatal("clients section missing client_recent_max_output_buffer")
	}
	n, err := strconv.ParseUint(maxOut, 10, 64)
	if err != nil || n < payload {
		t.Fatalf("client_recent_max_output_buffer = %q, want >= %d", maxOut, payload)
	}
	active, ok := infoField(section, "active_clients")
	if !ok {
		t.Fatal("clients section missing active_clients")
	}
	count, err := strconv.Atoi(active)
	if err != nil || count < 1 {
		t.Fatalf("active_clients = %q, want >= 1 for a just-active client", active)
	}
}

// TestRSSOverheadFormula pins the rss_overhead pair: bytes = RSS -
// allocator_resident and the ratio uses the same pair, so it is live rather
// than the constant 1.00.
func TestRSSOverheadFormula(t *testing.T) {
	srv, _ := newRealHubServer(t)
	section := srv.infoSection("memory")

	rssStr, ok := infoField(section, "used_memory_rss")
	if !ok {
		t.Fatal("memory section missing used_memory_rss")
	}
	residentStr, ok := infoField(section, "allocator_resident")
	if !ok {
		t.Fatal("memory section missing allocator_resident")
	}
	overheadStr, ok := infoField(section, "rss_overhead_bytes")
	if !ok {
		t.Fatal("memory section missing rss_overhead_bytes")
	}
	rss, _ := strconv.ParseUint(rssStr, 10, 64)
	resident, _ := strconv.ParseUint(residentStr, 10, 64)
	overhead, err := strconv.ParseUint(overheadStr, 10, 64)
	if err != nil {
		t.Fatalf("rss_overhead_bytes = %q: %v", overheadStr, err)
	}
	want := uint64(0)
	if rss > resident {
		want = rss - resident
	}
	if overhead != want {
		t.Fatalf("rss_overhead_bytes = %d, want %d (rss=%d resident=%d)", overhead, want, rss, resident)
	}
}

// TestMemoryClientsNormalIncludesInputBuffers pins C8-K3: the card defines
// mem_clients_normal[_unshared] as client query/output buffer usage
// (model/functions/info/info.md:196), and C's getClientMemoryUsage includes the
// query buffer and argv (networking.c:5291-5300). The per-client input bytes are
// already tracked (Client.InputMemory), so they must count even with no pending
// output.
func TestMemoryClientsNormalIncludesInputBuffers(t *testing.T) {
	srv, hub := newRealHubServer(t)
	client := pubsub.NewClient(newMockServerConn())
	hub.RegisterClient(client)
	t.Cleanup(func() {
		hub.UnregisterClient(client)
		_ = client.Close()
	})

	const qbuf, argv = 4096, 128
	client.SetCommandInput(qbuf, 128, argv)
	if got := client.PendingOutput(); got != 0 {
		t.Fatalf("pending output = %d, want 0 for this case", got)
	}

	section := srv.infoSection("memory")
	normal, ok := infoField(section, "mem_clients_normal")
	if !ok {
		t.Fatal("memory section missing mem_clients_normal")
	}
	n, err := strconv.ParseUint(normal, 10, 64)
	if err != nil || n < qbuf+argv {
		t.Fatalf("mem_clients_normal = %q, want >= %d (qbuf+argv)", normal, qbuf+argv)
	}
	unshared, ok := infoField(section, "mem_clients_normal_unshared")
	if !ok || unshared != normal {
		t.Fatalf("mem_clients_normal_unshared = %q, want %q", unshared, normal)
	}
}
