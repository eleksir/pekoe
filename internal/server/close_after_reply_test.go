// @tag server
// @tag test
package server

import (
	"strconv"
	"strings"
	"testing"
	"time"
)

// TestReadTimeoutClosesSilently pins E6: a read timeout is not a framing
// violation. C closes an idle client from its cron path without a reply, so the
// idle client must see no frame at all (README:150 documents read_timeout).
func TestReadTimeoutClosesSilently(t *testing.T) {
	srv, _ := newRealHubServer(t)
	srv.cfg.MaxMsgBytes = 1024
	srv.cfg.ReadTimeout = 1
	conn, done := startHandleConn(t, srv)
	defer func() { _ = conn.Close() }()

	_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	buf := make([]byte, 512)
	n, err := conn.Read(buf)
	if n != 0 {
		t.Fatalf("idle timeout produced a reply frame: %q", string(buf[:n]))
	}
	if err == nil {
		t.Fatal("connection still open after the read timeout")
	}
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("handleConn did not return after the read timeout")
	}
}

// TestResetFromPeerIsNotAProtocolError pins the same rule for a non-timeout
// transport error: closing the peer end must not make the server write a
// protocol-error frame (there is nobody to read it, but the counter and the log
// must not attribute it either).
func TestResetFromPeerIsNotAProtocolError(t *testing.T) {
	srv, _ := newRealHubServer(t)
	srv.cfg.MaxMsgBytes = 1024
	conn, done := startHandleConn(t, srv)
	_ = conn.Close()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("handleConn did not return after the peer closed")
	}
	if got := srv.totalErrorReplies.Load(); got != 0 {
		t.Fatalf("peer disconnect counted %d error replies", got)
	}
}

// sendFrame writes one encoded command and returns how the socket answered
// within the deadline: the bytes read, and whether the connection is closed.
func sendFrame(t *testing.T, conn interface {
	Write([]byte) (int, error)
	SetReadDeadline(time.Time) error
	Read([]byte) (int, error)
}, argv ...string) (string, bool) {
	t.Helper()
	if _, err := conn.Write([]byte(rankArgv(argv...))); err != nil {
		t.Fatalf("write %v: %v", argv, err)
	}
	var b strings.Builder
	buf := make([]byte, 4096)
	for {
		_ = conn.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
		n, err := conn.Read(buf)
		if n > 0 {
			b.Write(buf[:n])
		}
		if err != nil {
			if ne, ok := err.(interface{ Timeout() bool }); ok && ne.Timeout() {
				return b.String(), false
			}
			return b.String(), true
		}
	}
}

// TestSilencedQuitKeepsConnectionOpen pins E1: CLOSE_AFTER_REPLY is acted on only
// through the write path, so a silenced QUIT that queued nothing leaves the
// connection open and simply stops processing commands
// (V-pekoe/connection/quit).
func TestSilencedQuitKeepsConnectionOpen(t *testing.T) {
	srv, _ := newRealHubServer(t)
	srv.cfg.MaxMsgBytes = 1024
	conn, _ := startHandleConn(t, srv)
	defer func() { _ = conn.Close() }()

	// One batch: OFF then QUIT, so the order is deterministic.
	batch := rankArgv("client", "reply", "off") + rankArgv("quit")
	if _, err := conn.Write([]byte(batch)); err != nil {
		t.Fatalf("write batch: %v", err)
	}
	out, closed := sendFrame(t, conn)
	if out != "" {
		t.Fatalf("silenced QUIT wrote %q", out)
	}
	if closed {
		t.Fatal("connection closed after a silenced QUIT; C schedules no write, so it stays open")
	}
	// Further commands are not processed.
	out, closed = sendFrame(t, conn, "ping")
	if out != "" || closed {
		t.Fatalf("post-QUIT command answered %q (closed=%v)", out, closed)
	}
}

// TestSilencedSelfKillKeepsConnectionOpen pins the same rule for a self
// CLIENT KILL (V-pekoe/client/client-kill): the reply is suppressed and nothing
// is queued, so the write-path close never runs.
func TestSilencedSelfKillKeepsConnectionOpen(t *testing.T) {
	srv, _ := newRealHubServer(t)
	srv.cfg.MaxMsgBytes = 1024
	conn, _ := startHandleConn(t, srv)
	defer func() { _ = conn.Close() }()

	idOut, closed := sendFrame(t, conn, "client", "id")
	if closed || !strings.HasPrefix(idOut, ":") {
		t.Fatalf("CLIENT ID reply %q (closed=%v)", idOut, closed)
	}
	id := strings.TrimSuffix(strings.TrimPrefix(idOut, ":"), "\r\n")
	if _, err := strconv.Atoi(id); err != nil {
		t.Fatalf("CLIENT ID reply %q", idOut)
	}
	if out, _ := sendFrame(t, conn, "client", "reply", "off"); out != "" {
		t.Fatalf("CLIENT REPLY OFF wrote %q", out)
	}
	if out, closed := sendFrame(t, conn, "client", "kill", "id", id, "skipme", "no"); out != "" || closed {
		t.Fatalf("silenced self-kill wrote %q (closed=%v)", out, closed)
	}
}

// TestDeliveredSelfKillStillCloses keeps the other half of the rule: when the
// reply is delivered the connection closes after it.
func TestDeliveredSelfKillStillCloses(t *testing.T) {
	srv, _ := newRealHubServer(t)
	srv.cfg.MaxMsgBytes = 1024
	conn, done := startHandleConn(t, srv)
	defer func() { _ = conn.Close() }()

	idOut, _ := sendFrame(t, conn, "client", "id")
	id := strings.TrimSuffix(strings.TrimPrefix(idOut, ":"), "\r\n")
	out, closed := sendFrame(t, conn, "client", "kill", "id", id, "skipme", "no")
	if out != ":1\r\n" {
		t.Fatalf("self-kill reply = %q, want :1", out)
	}
	if !closed {
		t.Fatal("connection stayed open after a delivered self-kill reply")
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("handleConn did not return")
	}
}
