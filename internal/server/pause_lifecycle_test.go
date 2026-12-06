// @tag server
// @tag test
package server

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/eleksir/pekoe/internal/config"
	"github.com/eleksir/pekoe/internal/pubsub"
)

// startPauseServer starts a live accept loop on a loopback listener so a
// connection can be parked by CLIENT PAUSE and its lifecycle observed.
func startPauseServer(t *testing.T) (*Server, *pubsub.Hub, string) {
	return startPauseServerWith(t, nil)
}

// startPauseServerWith is startPauseServer with a hook to adjust the config
// before the server and its accept loop start (so tests never mutate cfg while
// a connection goroutine reads it).
func startPauseServerWith(t *testing.T, tweak func(*config.Config)) (*Server, *pubsub.Hub, string) {
	t.Helper()
	cfg := &config.Config{Bind: "127.0.0.1", Port: 6379}
	cfg.SetDefaults()
	if tweak != nil {
		tweak(cfg)
	}
	hub := pubsub.NewHub()
	srv := New(cfg, hub)

	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	bl := &boundListener{ln: ln, bind: "127.0.0.1", maxClients: cfg.MaxClients}
	acceptDone := make(chan struct{})
	srv.wg.Add(1)
	go func() {
		defer close(acceptDone)
		srv.acceptLoop(bl)
	}()
	t.Cleanup(func() {
		srv.cancel()
		_ = ln.Close()
		<-acceptDone
	})
	return srv, hub, ln.Addr().String()
}

// readWithin collects whatever the connection delivers within d; a timeout is
// the frame delimiter for short replies. After the first chunk arrives the wait
// for trailing bytes shrinks, so a single-frame reply does not burn the whole
// budget.
func readWithin(t *testing.T, conn net.Conn, d time.Duration) string {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(d))
	var out []byte
	buf := make([]byte, 4096)
	for {
		n, err := conn.Read(buf)
		out = append(out, buf[:n]...)
		if err != nil {
			return string(out)
		}
		_ = conn.SetReadDeadline(time.Now().Add(30 * time.Millisecond))
	}
}

// sendCommand writes one RESP array of bulk strings.
func sendCommand(conn net.Conn, args ...string) {
	_, _ = fmt.Fprintf(conn, "*%d\r\n", len(args))
	for _, a := range args {
		_, _ = fmt.Fprintf(conn, "$%d\r\n%s\r\n", len(a), a)
	}
}

// waitFor polls cond until it holds or the deadline passes.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

// waitForBlockedID waits until exactly one client is CLIENT_BLOCKED (parked by
// the pause) and returns its id. Waiting for the blocked state, not merely for
// the registration count, keeps the test independent of when the victim's
// command is parsed.
func waitForBlockedID(t *testing.T, hub *pubsub.Hub) uint64 {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		var id uint64
		blocked := 0
		for _, c := range hub.GetAllClients() {
			if c.Blocked() {
				blocked++
				id = c.ID()
			}
		}
		if blocked == 1 {
			return id
		}
		if time.Now().After(deadline) {
			t.Fatalf("blocked clients = %d, want 1", blocked)
		}
		time.Sleep(time.Millisecond)
	}
}

// TestPausedClientDisconnectIsReaped pins G1: a peer that disconnects while its
// command is postponed by CLIENT PAUSE is detected through the non-consuming
// socket peek and unregistered without waiting for the pause to end. C keeps a
// blocked client's read handler active and frees it on EOF
// (blocked.c:157-180,209-215).
func TestPausedClientDisconnectIsReaped(t *testing.T) {
	_, hub, addr := startPauseServer(t)

	pauser := dialLoopback(t, addr)
	defer func() { _ = pauser.Close() }()
	sendCommand(pauser, "CLIENT", "PAUSE", "3000", "WRITE")
	if got := readWithin(t, pauser, time.Second); got != "+OK\r\n" {
		t.Fatalf("pause reply = %q", got)
	}

	victim := dialLoopback(t, addr)
	sendCommand(victim, "PUBLISH", "ch", "m") // postponed by the WRITE pause
	waitForBlockedID(t, hub)
	_ = victim.Close()

	waitFor(t, "the disconnected paused client to be unregistered", func() bool {
		return hub.ClientCount() == 1
	})
}

// TestClientKillReapsPausedClient pins the second G1 trigger: CLIENT KILL of a
// parked client must free its connection goroutine and its maxclients slot, not
// just the hub registry entry.
func TestClientKillReapsPausedClient(t *testing.T) {
	srv, hub, addr := startPauseServer(t)

	pauser := dialLoopback(t, addr)
	defer func() { _ = pauser.Close() }()
	sendCommand(pauser, "CLIENT", "PAUSE", "3000", "WRITE")
	if got := readWithin(t, pauser, time.Second); got != "+OK\r\n" {
		t.Fatalf("pause reply = %q", got)
	}

	victim := dialLoopback(t, addr)
	sendCommand(victim, "PUBLISH", "ch", "m")
	id := waitForBlockedID(t, hub)

	killer := dialLoopback(t, addr)
	defer func() { _ = killer.Close() }()
	sendCommand(killer, "CLIENT", "KILL", "ID", fmt.Sprint(id))
	if got := readWithin(t, killer, time.Second); got != ":1\r\n" {
		t.Fatalf("kill reply = %q", got)
	}
	waitFor(t, "the killed parked goroutine to exit", func() bool { return srv.active.Load() == 2 })
}

// TestShutdownDropsPostponedCommand pins the third G1 symptom: a shutdown while
// a command is parked must drop that command, not execute it after the
// cancellation (C closes the connection instead of reprocessing it).
func TestShutdownDropsPostponedCommand(t *testing.T) {
	srv, hub, addr := startPauseServer(t)

	sub := dialLoopback(t, addr)
	defer func() { _ = sub.Close() }()
	sendCommand(sub, "SUBSCRIBE", "ch")
	if got := readWithin(t, sub, time.Second); got == "" {
		t.Fatal("no subscribe ack")
	}

	pauser := dialLoopback(t, addr)
	defer func() { _ = pauser.Close() }()
	sendCommand(pauser, "CLIENT", "PAUSE", "3000", "WRITE")
	if got := readWithin(t, pauser, time.Second); got != "+OK\r\n" {
		t.Fatalf("pause reply = %q", got)
	}

	publisher := dialLoopback(t, addr)
	defer func() { _ = publisher.Close() }()
	sendCommand(publisher, "PUBLISH", "ch", "m")
	waitForBlockedID(t, hub)

	srv.cancel()
	if got := readWithin(t, sub, 400*time.Millisecond); got != "" {
		t.Fatalf("postponed PUBLISH was executed during shutdown: %q", got)
	}
	waitFor(t, "the parked publisher to be dropped", func() bool {
		return hub.ClientCount() == 2
	})
}

// TestWriteErrorCloseReapsPausedClient pins C11-2: when the client's output
// writer hits a write error it closes the socket, and a command goroutine
// parked by CLIENT PAUSE must observe that close instead of waiting for the
// pause deadline (C frees a blocked client when its connection goes away).
func TestWriteErrorCloseReapsPausedClient(t *testing.T) {
	srv, hub := newRealHubServer(t)
	serverEnd, clientEnd := net.Pipe()
	client := pubsub.NewClient(serverEnd)
	hub.RegisterClient(client)
	defer func() { _ = client.Close() }()

	// Queue output the writer cannot deliver, then destroy the peer. The
	// writer is (or becomes) parked in Write, which fails and takes
	// writeLoop's error branch.
	if !client.EnqueueFrame(make([]byte, 64*1024)) {
		t.Fatal("enqueue failed")
	}
	_ = clientEnd.Close()

	wrote := make(chan struct{})
	go func() {
		client.WaitOutput()
		close(wrote)
	}()
	select {
	case <-wrote:
	case <-time.After(5 * time.Second):
		t.Fatal("writer did not finish after the peer closed")
	}

	// The write-error close must raise the going-away signal.
	select {
	case <-client.Closed():
	case <-time.After(time.Second):
		t.Fatal("write-error close did not raise Client.Closed()")
	}

	// A command parked by a long pause must return instead of waiting it out.
	srv.pauseClients(30*time.Second, true)
	result := make(chan bool, 1)
	go func() { result <- srv.waitWhilePaused(context.Background(), client, "ping") }()
	select {
	case ok := <-result:
		if ok {
			t.Fatal("waitWhilePaused returned true for a dead client")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("paused goroutine did not observe the write-error close")
	}
}

// TestPauseInputLimitCountsDisconnection pins the parked-input cap: a paused
// client that pipelines more than max_message_bytes is closed and counted like
// a query-buffer-limit disconnection (INFO
// client_query_buffer_limit_disconnections).
func TestPauseInputLimitCountsDisconnection(t *testing.T) {
	srv, hub, addr := startPauseServerWith(t, func(c *config.Config) { c.MaxMsgBytes = 64 * 1024 })

	pauser := dialLoopback(t, addr)
	defer func() { _ = pauser.Close() }()
	sendCommand(pauser, "CLIENT", "PAUSE", "30000", "WRITE")
	if got := readWithin(t, pauser, time.Second); got != "+OK\r\n" {
		t.Fatalf("pause reply = %q", got)
	}

	victim := dialLoopback(t, addr)
	defer func() { _ = victim.Close() }()
	sendCommand(victim, "PUBLISH", "ch", "m")
	waitForBlockedID(t, hub)

	// Pipeline far more than the parked-input cap; the server closes the
	// connection once the buffer is full.
	go func() { _, _ = victim.Write(bytes.Repeat([]byte("*1\r\n$4\r\nPING\r\n"), 6000)) }()

	waitFor(t, "the capped parked client to be reaped", func() bool {
		return hub.ClientCount() == 1
	})
	if got := srv.queryBufferLimitDisconnect.Load(); got != 1 {
		t.Fatalf("queryBufferLimitDisconnect = %d, want 1", got)
	}
}

func TestPausedClientWithUnreadInputIsReaped(t *testing.T) {
	_, hub, addr := startPauseServer(t)

	pauser := dialLoopback(t, addr)
	defer func() { _ = pauser.Close() }()
	sendCommand(pauser, "CLIENT", "PAUSE", "30000", "WRITE")
	if got := readWithin(t, pauser, time.Second); got != "+OK\r\n" {
		t.Fatalf("pause reply = %q", got)
	}

	victim := dialLoopback(t, addr)
	sendCommand(victim, "PUBLISH", "ch", "m") // postponed by the WRITE pause
	waitForBlockedID(t, hub)

	// Bytes that arrive after the client is parked stay in the kernel because
	// the command goroutine is not reading. They must not hide the peer's EOF.
	if _, err := victim.Write([]byte("*1\r\n$4\r\nPING\r\n")); err != nil {
		t.Fatalf("write extra input: %v", err)
	}
	time.Sleep(50 * time.Millisecond)
	_ = victim.Close()

	waitFor(t, "the parked client with unread input to be reaped", func() bool {
		return hub.ClientCount() == 1
	})
}
