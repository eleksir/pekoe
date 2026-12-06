// @tag server
// @tag test
package server

import (
	"io"
	"net"
	"testing"
	"time"

	"github.com/eleksir/pekoe/internal/pubsub"
)

// admissionFrame is the preformatted rejection C writes when maxclients is
// reached (networking.c:1695).
const admissionFrame = "-ERR max number of clients reached\r\n"

// dialLoopback opens a client connection to addr and fails the test on error.
func dialLoopback(t *testing.T, addr string) net.Conn {
	t.Helper()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	return conn
}

// waitForClients waits until the hub reports want registered clients.
func waitForClients(t *testing.T, hub *pubsub.Hub, want int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for hub.ClientCount() != want && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := hub.ClientCount(); got != want {
		t.Fatalf("registered clients = %d, want %d", got, want)
	}
}

// TestAcceptLoopAdmissionFrame pins the maximum-clients rejection: a connection
// accepted while the live count is at or above the effective maxclients receives
// the best-effort admission error and is closed before it becomes a client, and
// the rejection is counted for INFO rejected_connections
// (V-pekoe/connection/admission; networking.c:1687-1706; C8-K4: the effective
// value, not the configured one, gates admission).
func TestAcceptLoopAdmissionFrame(t *testing.T) {
	srv, hub := newRealHubServer(t)
	srv.cfg.MaxClients = 10000
	srv.maxClients = 1

	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	bl := &boundListener{ln: ln, bind: "127.0.0.1", maxClients: 10000}
	acceptDone := make(chan struct{})
	srv.wg.Add(1)
	go func() {
		defer close(acceptDone)
		srv.acceptLoop(bl)
	}()
	defer func() {
		_ = ln.Close()
		<-acceptDone
	}()

	// First connection: admitted and registered.
	first := dialLoopback(t, ln.Addr().String())
	defer func() { _ = first.Close() }()
	waitForClients(t, hub, 1)

	// Second connection: rejected with the canonical frame, then closed.
	second := dialLoopback(t, ln.Addr().String())
	defer func() { _ = second.Close() }()
	_ = second.SetReadDeadline(time.Now().Add(2 * time.Second))
	out, readErr := io.ReadAll(second)
	if readErr != nil {
		t.Fatalf("read rejection: %v", readErr)
	}
	if string(out) != admissionFrame {
		t.Fatalf("rejection frame = %q, want %q", out, admissionFrame)
	}
	if got := srv.rejectedConnections.Load(); got != 1 {
		t.Fatalf("rejected_connections = %d, want 1", got)
	}
	if got := hub.ClientCount(); got != 1 {
		t.Fatalf("rejected connection was registered: clients = %d", got)
	}
}
