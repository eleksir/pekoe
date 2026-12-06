// @tag server
// @tag info
// @tag test
package server

import (
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/eleksir/pekoe/internal/pubsub"
)

// waitWriteStarted blocks until the client writer has entered Write. A nil
// channel (fake without a start signal) would block, so callers pass the
// start channel of a blocking fixture.
func waitWriteStarted(t *testing.T, started <-chan struct{}) {
	t.Helper()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("writer never entered Write")
	}
}

// TestClientInfoEventsIncludesInFlightFrame pins C1: events must report `rw`
// while a frame has left the queue but is still being written, because C's
// clientHasPendingReplies counts the in-flight reply block
// (networking.c:1586,4168-4173). The blocking fixture parks the writer inside
// Write, so the state is deterministic.
func TestClientInfoEventsIncludesInFlightFrame(t *testing.T) {
	conn := &blockingConn{release: make(chan struct{}), started: make(chan struct{})}
	client := pubsub.NewClient(conn)
	defer func() {
		close(conn.release) // unblock the writer before Close waits for it
		_ = client.Close()
	}()

	if !client.EnqueueChannelMessage("news", []byte("payload")) {
		t.Fatal("enqueue failed")
	}
	waitWriteStarted(t, conn.started)

	// Property: a mid-write frame is pending output — non-zero bytes remain
	// unsent, so HasPendingOutput and PendingOutput must both say so.
	if !client.HasPendingOutput() || client.PendingOutput() == 0 {
		t.Fatalf("mid-write frame not counted: hasPending=%v pending=%d",
			client.HasPendingOutput(), client.PendingOutput())
	}

	line := client.InfoString()
	if !strings.Contains(line, " events=rw ") {
		t.Fatalf("events while a frame is mid-write = %q, want rw in %q", fieldValue(line, "events"), line)
	}
}

// TestInfoOutputMemoryIncludesInFlightFrame pins C3: the memory accounting that
// backs mem_clients_normal and client_recent_max_output_buffer must include the
// in-flight reply block, as C does (networking.c:5276-5292, server.c:1042).
func TestInfoOutputMemoryIncludesInFlightFrame(t *testing.T) {
	srv, hub := newRealHubServer(t)
	conn := &blockingConn{release: make(chan struct{}), started: make(chan struct{})}
	client := pubsub.NewClient(conn)
	hub.RegisterClient(client)
	defer func() {
		close(conn.release)
		hub.UnregisterClient(client)
		_ = client.Close()
	}()

	const payload = 4096
	if !client.EnqueueChannelMessage("news", make([]byte, payload)) {
		t.Fatal("enqueue failed")
	}
	waitWriteStarted(t, conn.started)

	clients := srv.infoSection("clients")
	maxOut, ok := infoField(clients, "client_recent_max_output_buffer")
	if !ok {
		t.Fatal("clients section missing client_recent_max_output_buffer")
	}
	if n, err := strconv.ParseUint(maxOut, 10, 64); err != nil || n < payload {
		t.Fatalf("client_recent_max_output_buffer = %q, want >= %d while a frame is mid-write", maxOut, payload)
	}

	memory := srv.infoSection("memory")
	normal, ok := infoField(memory, "mem_clients_normal")
	if !ok {
		t.Fatal("memory section missing mem_clients_normal")
	}
	if n, err := strconv.ParseUint(normal, 10, 64); err != nil || n < payload {
		t.Fatalf("mem_clients_normal = %q, want >= %d while a frame is mid-write", normal, payload)
	}
}

// fieldValue returns the space-delimited value following " key=" in an INFO
// style line, or "<missing>".
func fieldValue(line, key string) string {
	at := strings.Index(line, " "+key+"=")
	if at < 0 {
		return "<missing>"
	}
	rest := line[at+len(key)+2:]
	if end := strings.IndexByte(rest, ' '); end >= 0 {
		return rest[:end]
	}
	return rest
}

// TestClientInfoOllIncludesInFlightFrame pins F1: `oll` is the reply-list length,
// so the frame the writer has dequeued and is still sending counts as one list
// entry. C keeps the node in c->reply until it is fully written
// (networking.c:4211), and pekoe has no static reply buffer (obl=0), so the line
// must never report `oll=0` with `omem>0` while a frame is in flight.
func TestClientInfoOllIncludesInFlightFrame(t *testing.T) {
	conn := &blockingConn{release: make(chan struct{}), started: make(chan struct{})}
	client := pubsub.NewClient(conn)
	released := false
	t.Cleanup(func() {
		if !released {
			close(conn.release)
		}
		_ = client.Close()
	})

	if !client.EnqueueChannelMessage("news", []byte("payload")) {
		t.Fatal("enqueue failed")
	}
	waitWriteStarted(t, conn.started)

	line := client.InfoString()
	omem := fieldValue(line, "omem")
	if omem == "0" {
		t.Fatal("precondition failed: omem=0 mid-write")
	}
	oll := fieldValue(line, "oll")
	if n, err := strconv.Atoi(oll); err != nil || n < 1 {
		t.Fatalf("oll=%q mid-write while omem=%s, want >= 1 (in-flight frame is a reply-list entry)", oll, omem)
	}

	// After the frame is written the reply list is empty again.
	close(conn.release)
	released = true
	client.WaitOutput()
	if oll := fieldValue(client.InfoString(), "oll"); oll != "0" {
		t.Fatalf("oll=%q after the queue drained, want 0", oll)
	}
}
