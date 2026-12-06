// @tag server
// @tag connection
// @tag test
package server

import (
	"strings"
	"testing"
)

// TestPingWireForms pins every PING payload form on a live connection:
// +PONG, the message bulk, the handler arity error, and the RESP2 subscribed
// array form (server.c:5290-5296).
func TestPingWireForms(t *testing.T) {
	srv, _ := newRealHubServer(t)
	srv.cfg.MaxMsgBytes = 1024
	conn, done := startHandleConn(t, srv)
	defer func() { _ = conn.Close() }()

	cases := []struct {
		args []string
		want string
	}{
		{[]string{"ping"}, "+PONG\r\n"},
		{[]string{"ping", "hello"}, "$5\r\nhello\r\n"},
		{[]string{"ping", "a", "b"}, "-ERR wrong number of arguments for 'ping' command\r\n"},
	}
	for _, tc := range cases {
		out, _ := sendFrame(t, conn, tc.args...)
		if out != tc.want {
			t.Fatalf("PING %v = %q, want %q", tc.args, out, tc.want)
		}
	}

	// RESP2 subscribers get the ["pong", message] array form.
	if out, _ := sendFrame(t, conn, "subscribe", "news"); !strings.HasPrefix(out, "*3\r\n$9\r\nsubscribe\r\n") {
		t.Fatalf("SUBSCRIBE ack = %q", out)
	}
	if out, _ := sendFrame(t, conn, "ping"); out != "*2\r\n$4\r\npong\r\n$0\r\n\r\n" {
		t.Fatalf("subscribed PING = %q", out)
	}
	if out, _ := sendFrame(t, conn, "ping", "hi"); out != "*2\r\n$4\r\npong\r\n$2\r\nhi\r\n" {
		t.Fatalf("subscribed PING hi = %q", out)
	}

	_ = conn.Close()
	<-done
}

// TestPingResp3WireForms pins the RESP3 PING forms: no subscribed array form,
// the status/bulk replies stay the same.
func TestPingResp3WireForms(t *testing.T) {
	srv, _ := newRealHubServer(t)
	srv.cfg.MaxMsgBytes = 1024
	conn, done := startHandleConn(t, srv)
	defer func() { _ = conn.Close() }()

	if out, _ := sendFrame(t, conn, "hello", "3"); !strings.HasPrefix(out, "%7\r\n") {
		t.Fatalf("HELLO 3 = %q, want a RESP3 map", out)
	}
	if out, _ := sendFrame(t, conn, "ping"); out != "+PONG\r\n" {
		t.Fatalf("RESP3 PING = %q", out)
	}
	if out, _ := sendFrame(t, conn, "ping", "hello"); out != "$5\r\nhello\r\n" {
		t.Fatalf("RESP3 PING hello = %q", out)
	}
	if out, _ := sendFrame(t, conn, "subscribe", "news"); !strings.HasPrefix(out, ">3\r\n$9\r\nsubscribe\r\n") {
		t.Fatalf("RESP3 SUBSCRIBE ack = %q", out)
	}
	if out, _ := sendFrame(t, conn, "ping"); out != "+PONG\r\n" {
		t.Fatalf("RESP3 subscribed PING = %q", out)
	}

	_ = conn.Close()
	<-done
}

// TestQuitExtraArgsCloses pins QUIT's ignored extra arguments and the +OK +
// close path, in and out of pub/sub mode (server.c:4377).
func TestQuitExtraArgsCloses(t *testing.T) {
	srv, _ := newRealHubServer(t)
	srv.cfg.MaxMsgBytes = 1024
	conn, _ := startHandleConn(t, srv)
	defer func() { _ = conn.Close() }()

	out, closed := sendFrame(t, conn, "quit", "extra")
	if out != "+OK\r\n" || !closed {
		t.Fatalf("QUIT extra = %q, closed=%v; want +OK and close", out, closed)
	}
}

func TestSubscribedQuitExtraArgsCloses(t *testing.T) {
	srv, _ := newRealHubServer(t)
	srv.cfg.MaxMsgBytes = 1024
	conn, _ := startHandleConn(t, srv)
	defer func() { _ = conn.Close() }()

	if out, _ := sendFrame(t, conn, "subscribe", "news"); !strings.HasPrefix(out, "*3\r\n$9\r\nsubscribe\r\n") {
		t.Fatalf("SUBSCRIBE ack = %q", out)
	}
	out, closed := sendFrame(t, conn, "quit", "extra")
	if out != "+OK\r\n" || !closed {
		t.Fatalf("subscribed QUIT extra = %q, closed=%v; want +OK and close", out, closed)
	}
}
