// @tag server
// @tag output-buffer
package server

import (
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/eleksir/pekoe/internal/pubsub"
)

// blockingServerConn is a net.Conn whose Write blocks until Close is called. It
// keeps the client writer goroutine busy so the server-side limit sweep can see
// a non-empty outbound queue. started is closed on entry to the first Write so
// tests can wait for the writer to leave the queue.
type blockingServerConn struct {
	closed     chan struct{}
	started    chan struct{}
	startOnce  sync.Once
	closeOnce  sync.Once
	closedFlag atomic.Bool
}

func newBlockingServerConn() *blockingServerConn {
	return &blockingServerConn{closed: make(chan struct{}), started: make(chan struct{})}
}

func (b *blockingServerConn) Read([]byte) (int, error) {
	<-b.closed
	return 0, io.EOF
}

func (b *blockingServerConn) Write([]byte) (int, error) {
	b.startOnce.Do(func() { close(b.started) })
	<-b.closed
	return 0, io.ErrClosedPipe
}

func (b *blockingServerConn) Close() error {
	b.closeOnce.Do(func() {
		b.closedFlag.Store(true)
		close(b.closed)
	})
	return nil
}

func (b *blockingServerConn) LocalAddr() net.Addr              { return &net.TCPAddr{} }
func (b *blockingServerConn) RemoteAddr() net.Addr             { return &net.TCPAddr{} }
func (b *blockingServerConn) SetDeadline(time.Time) error      { return nil }
func (b *blockingServerConn) SetReadDeadline(time.Time) error  { return nil }
func (b *blockingServerConn) SetWriteDeadline(time.Time) error { return nil }

// TestEnforceOutputBufferLimitsClosesSlowPubsubClient verifies the server sweep
// closes an over-limit pub/sub client, counts it once and exposes the count in
// INFO stats.
func TestEnforceOutputBufferLimitsClosesSlowPubsubClient(t *testing.T) {
	srv, hub := newClientTestServer(t)
	conn := newBlockingServerConn()
	client := pubsub.NewClient(conn)
	t.Cleanup(func() { _ = client.CloseNow() })
	hub.RegisterClient(client)

	client.AddSubscription("news")
	// One frame (10 B) is below this soft limit; the second pushes the pending
	// total to 20 B, so the sweep is what closes the client.
	client.SetOutputBufferLimits(1000, 15, 0)
	client.SetOutputLimitCallback(func() { srv.outbufLimitDisconnect.Add(1) })

	if ok := client.EnqueueFrame([]byte("0123456789")); !ok {
		t.Fatal("first enqueue should succeed")
	}
	waitWriteStarted(t, conn.started)
	if ok := client.EnqueueFrame([]byte("0123456789")); !ok {
		t.Fatal("second enqueue should succeed")
	}

	srv.enforceOutputBufferLimits()
	if got := srv.outbufLimitDisconnect.Load(); got != 1 {
		t.Fatalf("disconnect counter = %d, want 1", got)
	}
	if !conn.closedFlag.Load() {
		t.Fatal("connection was not closed")
	}

	// A second sweep must not count the same client again.
	srv.enforceOutputBufferLimits()
	if got := srv.outbufLimitDisconnect.Load(); got != 1 {
		t.Fatalf("disconnect counter after second sweep = %d, want 1", got)
	}

	info := srv.buildInfo([][]byte{[]byte("stats")})
	if !strings.Contains(info, "client_output_buffer_limit_disconnections:1\r\n") {
		t.Fatalf("INFO stats missing counter:\n%s", info)
	}
}
