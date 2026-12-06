// @tag pubsub
// @tag output-buffer
package pubsub

import (
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// blockingConn is a net.Conn whose Write blocks until Close is called. It keeps
// the client writer goroutine busy so the outbound queue accumulates and the
// output-buffer limits can be exercised deterministically. started is closed on
// entry to the first Write so tests can wait for the writer to leave the queue.
type blockingConn struct {
	closed     chan struct{}
	started    chan struct{}
	startOnce  sync.Once
	closeOnce  sync.Once
	closedFlag atomic.Bool
}

func newBlockingConn() *blockingConn {
	return &blockingConn{closed: make(chan struct{}), started: make(chan struct{})}
}

func (b *blockingConn) Read([]byte) (int, error) {
	<-b.closed
	return 0, io.EOF
}

func (b *blockingConn) Write([]byte) (int, error) {
	b.startOnce.Do(func() { close(b.started) })
	<-b.closed
	return 0, io.ErrClosedPipe
}

func (b *blockingConn) Close() error {
	b.closeOnce.Do(func() {
		b.closedFlag.Store(true)
		close(b.closed)
	})
	return nil
}

func (b *blockingConn) LocalAddr() net.Addr              { return &net.TCPAddr{} }
func (b *blockingConn) RemoteAddr() net.Addr             { return &net.TCPAddr{} }
func (b *blockingConn) SetDeadline(time.Time) error      { return nil }
func (b *blockingConn) SetReadDeadline(time.Time) error  { return nil }
func (b *blockingConn) SetWriteDeadline(time.Time) error { return nil }

// waitWriteStarted blocks until the client writer enters Write, which is the
// deterministic "frame is in flight" signal now that PendingOutput counts the
// in-flight frame too.
func waitWriteStarted(t *testing.T, started <-chan struct{}) {
	t.Helper()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("writer never entered Write")
	}
}

// TestEnqueueFrameHardLimitClosesPubsubClient verifies that crossing the hard
// limit closes the connection, drops the queue and fires the callback once.
func TestEnqueueFrameHardLimitClosesPubsubClient(t *testing.T) {
	conn := newBlockingConn()
	client := NewClient(conn)
	t.Cleanup(func() { _ = client.CloseNow() })

	client.AddSubscription("news")
	client.SetOutputBufferLimits(10, 8, time.Second)

	var calls atomic.Int32
	client.SetOutputLimitCallback(func() { calls.Add(1) })

	if ok := client.EnqueueFrame([]byte("0123456789ABCDEF")); ok {
		t.Fatal("enqueue should fail after hard limit")
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("callback calls = %d, want 1", got)
	}
	if !conn.closedFlag.Load() {
		t.Fatal("connection was not closed")
	}
	if got := client.PendingOutput(); got != 0 {
		t.Fatalf("pending output = %d, want 0", got)
	}
	if ok := client.EnqueueFrame([]byte("x")); ok {
		t.Fatal("enqueue after limit close should fail")
	}
}

// TestCheckOutputBufferLimitSoftGrace verifies that the soft limit only closes
// the client after the grace window has elapsed.
func TestCheckOutputBufferLimitSoftGrace(t *testing.T) {
	conn := newBlockingConn()
	client := NewClient(conn)
	t.Cleanup(func() { _ = client.CloseNow() })

	client.AddSubscription("news")
	client.SetOutputBufferLimits(1000, 10, time.Second)

	// The first frame is taken by the writer and blocks in Write; it still counts
	// as pending output, and the second frame joins it in the queue.
	if ok := client.EnqueueFrame([]byte("0123456789")); !ok {
		t.Fatal("first enqueue should succeed")
	}
	waitWriteStarted(t, conn.started)
	if ok := client.EnqueueFrame([]byte("0123456789")); !ok {
		t.Fatal("second enqueue should succeed")
	}

	if client.CheckOutputBufferLimit(time.Now()) {
		t.Fatal("soft limit closed before the grace window elapsed")
	}
	if !client.CheckOutputBufferLimit(time.Now().Add(2 * time.Second)) {
		t.Fatal("soft limit not detected after the grace window")
	}
}

// TestEnqueueFrameNormalClientNotLimited verifies that the pub/sub output-buffer
// limits do not apply to clients without subscriptions.
func TestEnqueueFrameNormalClientNotLimited(t *testing.T) {
	conn := newBlockingConn()
	client := NewClient(conn)
	t.Cleanup(func() { _ = client.CloseNow() })

	client.SetOutputBufferLimits(10, 8, time.Second)

	if ok := client.EnqueueFrame([]byte("0123456789ABCDEF")); !ok {
		t.Fatal("normal client should not be limited")
	}
	if conn.closedFlag.Load() {
		t.Fatal("normal client connection was closed")
	}
}

// TestSoftTimerSurvivesDrain pins E8: the soft-limit timer is cleared only by a
// check that runs with a non-empty buffer below the soft limit. C skips the whole
// check while the reply list is empty (networking.c:5445-5446), so a drained
// buffer keeps obuf_soft_limit_reached_time armed and the next over-soft append
// is rejected once the window has elapsed (networking.c:5409-5425).
func TestSoftTimerSurvivesDrain(t *testing.T) {
	hub := NewHub()
	c := NewClient(fuzzDiscardConn{})
	defer func() { _ = c.Close() }()
	hub.Subscribe(c, "ch")
	defer hub.Unsubscribe(c, "ch")
	c.SetOutputBufferLimits(1<<20, 1000, 20*time.Millisecond)

	if !c.EnqueueFrame(make([]byte, 2000)) {
		t.Fatal("first over-soft frame was rejected")
	}
	c.WaitOutput()
	// Fully drained, and more than the soft window has elapsed.
	time.Sleep(40 * time.Millisecond)
	if c.CheckOutputBufferLimit(time.Now()) {
		t.Fatal("drained client was closed")
	}
	if c.EnqueueFrame(make([]byte, 2000)) {
		t.Fatal("soft timer restarted after a full drain; C keeps it armed")
	}
}
