// @tag server
// @tag client
// @tag test
package server

import (
	"bytes"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/eleksir/pekoe/internal/pubsub"
)

// registerClients creates and registers n mock clients, returning their IDs in
// registration order.
func registerClients(t *testing.T, hub interface {
	RegisterClient(*pubsub.Client)
}, n int) []uint64 {
	t.Helper()
	ids := make([]uint64, 0, n)
	for i := 0; i < n; i++ {
		client := pubsub.NewClient(newMockServerConn())
		hub.RegisterClient(client)
		ids = append(ids, client.ID())
		defer func() { _ = client.Close() }()
	}
	return ids
}

// idSequence extracts the id= values from a CLIENT LIST bulk body in line
// order. body is the raw RESP2 reply ($len\r\n<data>\r\n).
func idSequence(t *testing.T, reply string) []uint64 {
	t.Helper()
	start := strings.Index(reply, "\r\n")
	if start < 0 {
		t.Fatalf("malformed LIST reply: %q", reply)
	}
	body := strings.TrimSuffix(reply[start+2:], "\r\n")
	var ids []uint64
	for _, line := range strings.Split(body, "\n") {
		if line == "" {
			continue
		}
		const prefix = "id="
		at := strings.Index(line, prefix)
		if at < 0 {
			t.Fatalf("malformed LIST line: %q", line)
		}
		start := at + len(prefix)
		end := strings.IndexByte(line[start:], ' ')
		if end < 0 {
			t.Fatalf("malformed LIST line: %q", line)
		}
		id, err := strconv.ParseUint(line[start:start+end], 10, 64)
		if err != nil {
			t.Fatalf("malformed id in %q: %v", line, err)
		}
		ids = append(ids, id)
	}
	return ids
}

// TestClientListRegistrationOrder pins the plain-form order: lines follow the
// order the connections were added (server.clients order,
// networking.c:4235-4260), which is also the TYPE-filtered order.
func TestClientListRegistrationOrder(t *testing.T) {
	srv, hub := newRealHubServer(t)
	ids := registerClients(t, hub, 8)
	issuer := pubsub.NewClient(newMockServerConn())
	hub.RegisterClient(issuer)
	defer func() { _ = issuer.Close() }()

	// The issuer was registered last, so its line comes last.
	want := append(append([]uint64(nil), ids...), issuer.ID())

	out := runClientCmd(t, srv, issuer, "client", "list")
	got := idSequence(t, out)
	if len(got) != len(want) {
		t.Fatalf("LIST returned %d lines, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("LIST line %d has id %d, want %d (registration order):\n%s", i, got[i], want[i], out)
		}
	}

	// TYPE filtering preserves the registration order.
	out = runClientCmd(t, srv, issuer, "client", "list", "type", "normal")
	got = idSequence(t, out)
	if len(got) != len(want) {
		t.Fatalf("TYPE normal returned %d lines, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("TYPE normal line %d has id %d, want %d", i, got[i], want[i])
		}
	}
}

// TestClientListEventsField pins the events rule (networking.c:4168-4173):
// `r` while only the read side is active, `rw` once frames are pending for
// the write side, and the field is never missing for a live connection.
func TestClientListEventsField(t *testing.T) {
	srv, hub := newRealHubServer(t)
	conn := &blockingConn{release: make(chan struct{})}
	target := pubsub.NewClient(conn)
	hub.RegisterClient(target)
	defer func() {
		close(conn.release)
		hub.UnregisterClient(target)
		_ = target.Close()
	}()
	issuer := pubsub.NewClient(newMockServerConn())
	hub.RegisterClient(issuer)
	defer func() { _ = issuer.Close() }()

	assertTargetEvents := func(t *testing.T, want string) {
		t.Helper()
		out := runClientCmd(t, srv, issuer, "client", "list")
		wantField := " events=" + want + " "
		for _, line := range strings.Split(strings.TrimSuffix(out, "\n"), "\n") {
			if strings.HasPrefix(line, "id="+strconv.FormatUint(target.ID(), 10)+" ") {
				if !strings.Contains(line, wantField) {
					t.Fatalf("target events = %q, want %q in %q", line, wantField, line)
				}
				return
			}
		}
		t.Fatalf("target client line missing from LIST: %q", out)
	}

	// No pending output: only the read side is registered.
	assertTargetEvents(t, "r")

	// Queued frames activate the write side.
	_ = target.EnqueueChannelMessage("news", make([]byte, 4096))
	deadline := time.Now().Add(time.Second)
	for target.PendingOutput() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	assertTargetEvents(t, "rw")
}

// TestClientInfoSocketFD pins the fd field for a real socket: the descriptor
// of the underlying connection, not the constant -1 (networking.c:4193).
func TestClientInfoSocketFD(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Skipf("loopback listen unavailable: %v", err)
	}
	defer func() { _ = ln.Close() }()

	dialed := make(chan net.Conn, 1)
	go func() {
		c, err := net.Dial("tcp", ln.Addr().String())
		if err == nil {
			dialed <- c
		}
	}()
	conn, err := ln.Accept()
	if err != nil {
		t.Fatalf("accept: %v", err)
	}
	dialSide := <-dialed
	defer func() { _ = dialSide.Close() }()

	// Expected descriptor: the kernel fd of the accepted connection, read
	// through SyscallConn without duplicating it.
	var want = -1
	if raw, err := conn.(*net.TCPConn).SyscallConn(); err == nil {
		_ = raw.Control(func(fd uintptr) { want = int(fd) })
	}
	if want < 0 {
		t.Fatal("could not read the accepted socket fd")
	}

	client := pubsub.NewClient(conn)
	defer func() { _ = client.Close() }()

	info := client.InfoString()
	if !bytes.Contains([]byte(info), []byte("fd="+strconv.Itoa(want)+" ")) {
		t.Fatalf("CLIENT INFO fd = %q, want the real descriptor %d", info, want)
	}
}
