package server

import (
	"strings"
	"sync"
	"testing"

	"github.com/eleksir/pekoe/internal/pubsub"
)

// gatedConn keeps the client writer parked inside Write until released, so
// HasPendingOutput stays true deterministically while HELLO runs. Write also
// unblocks when the conn is closed, like a real socket would.
type gatedConn struct {
	*mockServerConn
	gate      chan struct{}
	closed    chan struct{}
	closeOnce sync.Once
}

func newGatedConn() *gatedConn {
	return &gatedConn{mockServerConn: newMockServerConn(), gate: make(chan struct{}), closed: make(chan struct{})}
}

func (g *gatedConn) Write(b []byte) (int, error) {
	select {
	case <-g.gate:
	case <-g.closed:
		return 0, errGatedClosed
	}
	return g.mockServerConn.Write(b)
}

func (g *gatedConn) Close() error {
	g.closeOnce.Do(func() { close(g.closed) })
	return nil
}

var errGatedClosed = errClosedGate{}

type errClosedGate struct{}

func (errClosedGate) Error() string { return "gated conn closed" }

// Regression test for B9: addAuthErrReply (acl.c:1494-1495) writes no
// WRONGPASS frame while the client still has pending replies — in a
// pipelined batch the earlier command's reply is queued but not yet sent,
// and the frame is dropped, not deferred (hello.md:66-70).
func TestHelloAuthWrongpassSuppressedWithPendingReply(t *testing.T) {
	srv, _ := newRealHubServer(t)
	conn := newGatedConn()
	client := pubsub.NewClient(conn)
	defer func() { _ = client.Close() }()

	// Prime a pending reply the writer cannot send yet.
	if !client.EnqueueFrame([]byte("$-1\r\n")) {
		t.Fatalf("priming enqueue failed")
	}

	if out := runClientCmd(t, srv, client, "hello", "3", "auth", "baduser", "pw"); out != "" {
		t.Fatalf("HELLO AUTH with pending replies produced %q, want no frame", out)
	}

	// Release the writer: the primed frame must be there, still no WRONGPASS.
	close(conn.gate)
	client.WaitOutput()
	if body := conn.writer.String(); strings.Contains(body, "WRONGPASS") {
		t.Fatalf("WRONGPASS reached the wire despite pending replies: %q", body)
	}
	if !strings.Contains(conn.writer.String(), "$-1\r\n") {
		t.Fatalf("primed reply lost: %q", conn.writer.String())
	}
}

// Without pending replies the error is written, as in C.
func TestHelloAuthWrongpassEmittedWithoutPendingReply(t *testing.T) {
	srv, _ := newRealHubServer(t)
	client := pubsub.NewClient(newMockServerConn())
	defer func() { _ = client.Close() }()

	want := "-WRONGPASS invalid username-password pair or user is disabled.\r\n"
	if out := runClientCmd(t, srv, client, "hello", "3", "auth", "baduser", "pw"); out != want {
		t.Fatalf("HELLO AUTH baduser = %q, want %q", out, want)
	}
}
