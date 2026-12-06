// @tag server
// @tag test
package server

import (
	"io"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/eleksir/pekoe/internal/config"
	"github.com/eleksir/pekoe/internal/pubsub"
)

// startMultiport binds and serves the configured listeners and returns the
// server plus the hub. Listeners use port 0 in these tests; the bound ports are
// read from Server.listeners[i].ln.Addr(). The cleanup stops the accept loops.
func startMultiport(t *testing.T, cfg *config.Config) (*Server, *pubsub.Hub) {
	t.Helper()
	hub := pubsub.NewHub()
	srv := New(cfg, hub)
	if err := srv.bindListeners(); err != nil {
		t.Fatalf("bind listeners: %v", err)
	}
	srv.startAcceptLoops()
	t.Cleanup(func() {
		srv.cancel()
		srv.closeListeners()
		srv.wg.Wait()
	})
	return srv, hub
}

// listenerAddr returns the bound address of listener i.
func listenerAddr(t *testing.T, srv *Server, i int) string {
	t.Helper()
	if i >= len(srv.listeners) {
		t.Fatalf("listener %d missing (have %d)", i, len(srv.listeners))
	}
	return srv.listeners[i].ln.Addr().String()
}

// requireIPv6 skips the test when the host has no IPv6 loopback.
func requireIPv6(t *testing.T) {
	t.Helper()
	ln, err := net.Listen("tcp6", "[::1]:0")
	if err != nil {
		t.Skipf("IPv6 loopback unavailable: %v", err)
	}
	_ = ln.Close()
}

// freeIPv4Port returns an unused loopback TCP port. The probe is closed before
// returning, so the caller rebinds it immediately (a tiny race, retried by the
// caller on bind failure).
func freeIPv4Port(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("probe listen: %v", err)
	}
	defer func() { _ = ln.Close() }()
	return ln.Addr().(*net.TCPAddr).Port
}

// TestMultiportIPv4Only pins that a tcp4 listener is IPv4-only: IPv4 connects
// and IPv6 on the same port is refused (no dual-stack).
func TestMultiportIPv4Only(t *testing.T) {
	cfg := &config.Config{MaxMsgBytes: 1 << 20, MaxClients: 100, Listeners: []config.Listener{
		{Bind: "127.0.0.1", Port: 0, MaxClients: 10},
	}}
	srv, hub := startMultiport(t, cfg)
	addr := listenerAddr(t, srv, 0)
	_, portStr, _ := net.SplitHostPort(addr)

	c4 := dialLoopback(t, addr)
	defer func() { _ = c4.Close() }()
	waitForClients(t, hub, 1)

	if conn, err := net.DialTimeout("tcp6", net.JoinHostPort("::1", portStr), 200*time.Millisecond); err == nil {
		_ = conn.Close()
		t.Fatalf("tcp4 listener also accepted IPv6 on port %s", portStr)
	}
}

// TestMultiportIPv6Only pins that a tcp6 listener is IPv6-only: IPv6 connects
// and IPv4 on the same port is refused.
func TestMultiportIPv6Only(t *testing.T) {
	requireIPv6(t)
	cfg := &config.Config{MaxMsgBytes: 1 << 20, MaxClients: 100, Listeners: []config.Listener{
		{Bind: "::1", Port: 0, MaxClients: 10},
	}}
	srv, hub := startMultiport(t, cfg)
	addr := listenerAddr(t, srv, 0)

	c6 := dialLoopback(t, addr)
	defer func() { _ = c6.Close() }()
	waitForClients(t, hub, 1)

	_, portStr, _ := net.SplitHostPort(addr)
	if conn, err := net.DialTimeout("tcp4", net.JoinHostPort("127.0.0.1", portStr), 200*time.Millisecond); err == nil {
		_ = conn.Close()
		t.Fatalf("tcp6 listener also accepted IPv4 on port %s", portStr)
	}
}

// TestMultiportSamePortBothFamilies pins that an IPv4 and an IPv6 listener can
// share one port because neither binds dual-stack.
func TestMultiportSamePortBothFamilies(t *testing.T) {
	requireIPv6(t)
	hub := pubsub.NewHub()
	var srv *Server
	var port int
	for attempt := 0; attempt < 5; attempt++ {
		port = freeIPv4Port(t)
		cfg := &config.Config{MaxMsgBytes: 1 << 20, MaxClients: 100, Listeners: []config.Listener{
			{Bind: "127.0.0.1", Port: port, MaxClients: 10},
			{Bind: "::1", Port: port, MaxClients: 10},
		}}
		srv = New(cfg, hub)
		if err := srv.bindListeners(); err == nil {
			break
		}
		srv = nil
	}
	if srv == nil {
		t.Fatal("could not bind tcp4+tcp6 on one port after retries")
	}
	srv.startAcceptLoops()
	t.Cleanup(func() { srv.cancel(); srv.closeListeners(); srv.wg.Wait() })

	c4 := dialLoopback(t, "127.0.0.1:"+strconv.Itoa(port))
	defer func() { _ = c4.Close() }()
	c6 := dialLoopback(t, "[::1]:"+strconv.Itoa(port))
	defer func() { _ = c6.Close() }()
	waitForClients(t, hub, 2)
}

// TestMultiportPerListenerAdmission pins the per-listener cap: listener A (cap
// 1) rejects a second connection while the global cap (the sum 3) is far from
// full, and listener B (cap 2) is unaffected.
func TestMultiportPerListenerAdmission(t *testing.T) {
	cfg := &config.Config{MaxMsgBytes: 1 << 20, MaxClients: 100, Listeners: []config.Listener{
		{Bind: "127.0.0.1", Port: 0, MaxClients: 1},
		{Bind: "127.0.0.1", Port: 0, MaxClients: 2},
	}}
	srv, hub := startMultiport(t, cfg)
	a := listenerAddr(t, srv, 0)
	b := listenerAddr(t, srv, 1)

	// Listener A admits one client.
	a1 := dialLoopback(t, a)
	defer func() { _ = a1.Close() }()
	waitForClients(t, hub, 1)

	// A second connection on A is rejected although the global sum is not full.
	a2 := dialLoopback(t, a)
	defer func() { _ = a2.Close() }()
	_ = a2.SetReadDeadline(time.Now().Add(2 * time.Second))
	out, _ := io.ReadAll(a2)
	if string(out) != admissionFrame {
		t.Fatalf("listener A second connection = %q, want admission frame %q", out, admissionFrame)
	}
	if got := hub.ClientCount(); got != 1 {
		t.Fatalf("rejected connection was registered: clients = %d", got)
	}

	// Listener B still admits its two clients.
	b1 := dialLoopback(t, b)
	defer func() { _ = b1.Close() }()
	waitForClients(t, hub, 2)
	b2 := dialLoopback(t, b)
	defer func() { _ = b2.Close() }()
	waitForClients(t, hub, 3)
}

// TestMultiportGlobalMaxClientsIsSum pins that the global cap reported by INFO
// is the (fd-limited) sum of the per-listener caps.
func TestMultiportGlobalMaxClientsIsSum(t *testing.T) {
	cfg := &config.Config{MaxMsgBytes: 1 << 20, MaxClients: 100, Listeners: []config.Listener{
		{Bind: "127.0.0.1", Port: 6379, MaxClients: 5000},
		{Bind: "::1", Port: 6379, MaxClients: 3000},
	}}
	if got := cfg.GlobalMaxClients(); got != 8000 {
		t.Fatalf("GlobalMaxClients = %d, want 8000", got)
	}
	srv := New(cfg, pubsub.NewHub())
	want := effectiveMaxClients(8000)
	if srv.maxClients != want {
		t.Fatalf("srv.maxClients = %d, want effective %d", srv.maxClients, want)
	}
	if section := srv.infoSection("clients"); !strings.Contains(section, "maxclients:"+strconv.Itoa(want)+"\r\n") {
		t.Fatalf("clients section missing maxclients:%d:\n%s", want, section)
	}
}

// TestMultiportInfoListenerLines pins one listener<j> line per listener.
func TestMultiportInfoListenerLines(t *testing.T) {
	cfg := &config.Config{MaxMsgBytes: 1 << 20, MaxClients: 100, Listeners: []config.Listener{
		{Bind: "127.0.0.1", Port: 6379, MaxClients: 10},
		{Bind: "::1", Port: 6380, MaxClients: 10},
	}}
	srv := New(cfg, pubsub.NewHub())
	section := srv.infoSection("server")
	for _, want := range []string{
		"listener0:name=tcp,bind=127.0.0.1,port=6379\r\n",
		"listener1:name=tcp,bind=::1,port=6380\r\n",
		"tcp_port:6379\r\n",
	} {
		if !strings.Contains(section, want) {
			t.Fatalf("server section missing %q:\n%s", want, section)
		}
	}
}

// TestMultiportBindFailureAbortsStartup pins that one failing bind aborts
// startup and closes the listeners already opened (no partial bind).
func TestMultiportBindFailureAbortsStartup(t *testing.T) {
	busy, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("hold port: %v", err)
	}
	defer func() { _ = busy.Close() }()
	busyPort := busy.Addr().(*net.TCPAddr).Port

	cfg := &config.Config{MaxMsgBytes: 1 << 20, MaxClients: 100, Listeners: []config.Listener{
		{Bind: "127.0.0.1", Port: 0, MaxClients: 10},
		{Bind: "127.0.0.1", Port: busyPort, MaxClients: 10},
	}}
	srv := New(cfg, pubsub.NewHub())
	err = srv.bindListeners()
	if err == nil {
		srv.closeListeners()
		t.Fatal("bindListeners succeeded despite a busy port")
	}
	if len(srv.listeners) != 0 {
		t.Fatalf("partial startup left %d listeners open", len(srv.listeners))
	}
}

// TestMultiportShutdownClosesAll pins that closing the server closes every
// listener.
func TestMultiportShutdownClosesAll(t *testing.T) {
	cfg := &config.Config{MaxMsgBytes: 1 << 20, MaxClients: 100, Listeners: []config.Listener{
		{Bind: "127.0.0.1", Port: 0, MaxClients: 10},
		{Bind: "127.0.0.1", Port: 0, MaxClients: 10},
	}}
	srv, _ := startMultiport(t, cfg)
	addrs := []string{listenerAddr(t, srv, 0), listenerAddr(t, srv, 1)}

	srv.closeListeners()
	for _, a := range addrs {
		if conn, err := net.DialTimeout("tcp4", a, 200*time.Millisecond); err == nil {
			_ = conn.Close()
			t.Fatalf("listener %s still accepting after shutdown", a)
		}
	}
}
