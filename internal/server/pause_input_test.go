// @tag server
// @tag test
package server

import (
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"
)

// newLoopbackPair returns the server side of a fresh loopback TCP connection,
// with the listening socket and both ends closed when the test ends.
func newLoopbackPair(t *testing.T) (serverConn, peer net.Conn) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })

	peer, err = net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = peer.Close() })

	serverConn, err = ln.Accept()
	if err != nil {
		t.Fatalf("accept: %v", err)
	}
	t.Cleanup(func() { _ = serverConn.Close() })
	return serverConn, peer
}

// drainUntil polls DrainWhilePaused until want bytes are buffered.
func drainUntil(t *testing.T, r *ConnReader, want int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for r.Buffered() < want {
		if time.Now().After(deadline) {
			t.Fatalf("drained bytes = %d, want %d", r.Buffered(), want)
		}
		if alive, _ := r.DrainWhilePaused(); !alive {
			t.Fatal("peer reported dead while it is still connected")
		}
	}
}

// readPings reads n commands and asserts each is a one-element PING.
func readPings(t *testing.T, r *ConnReader, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		cmd, err := r.ReadCommand()
		if err != nil {
			t.Fatalf("read command %d: %v", i, err)
		}
		if len(cmd.Args) != 1 || string(cmd.Args[0]) != "PING" {
			t.Fatalf("command %d = %v, want [PING]", i, cmd.Args)
		}
	}
}

// TestPauseInputDrainPreservesOrder pins that bytes drained while a command is
// parked are parsed in arrival order after the pause: they are buffered like
// Redis' blocked-client query buffer (networking.c:3894-4003), not discarded
// and not reordered behind later socket bytes.
func TestPauseInputDrainPreservesOrder(t *testing.T) {
	serverConn, peer := newLoopbackPair(t)
	reader := NewConnReader(serverConn, 1<<20)

	// Both commands are sent while the "pause" holds; the drain buffers them.
	frames := "*1\r\n$4\r\nPING\r\n*1\r\n$4\r\nPING\r\n"
	if _, err := peer.Write([]byte(frames)); err != nil {
		t.Fatalf("write: %v", err)
	}

	drainUntil(t, reader, len(frames))
	readPings(t, reader, 2)
}

// TestPauseInputDrainCountsBytes pins that pause-drained input is counted in
// the connection's network and read-event totals (INFO / CLIENT INFO).
func TestPauseInputDrainCountsBytes(t *testing.T) {
	serverConn, peer := newLoopbackPair(t)
	var readBytes, writeBytes, readEvents, writeEvents atomic.Int64
	cc := newCountingConn(serverConn, &readBytes, &writeBytes, &readEvents, &writeEvents, 0)
	reader := NewConnReader(cc, 1<<20)

	frames := "*1\r\n$4\r\nPING\r\n"
	if _, err := peer.Write([]byte(frames)); err != nil {
		t.Fatalf("write: %v", err)
	}
	drainUntil(t, reader, len(frames))

	if got, want := cc.NetIn(), int64(len(frames)); got != want {
		t.Errorf("NetIn = %d, want %d", got, want)
	}
	if got := cc.ReadEvents(); got < 1 {
		t.Errorf("ReadEvents = %d, want >= 1", got)
	}
	if got := readBytes.Load(); got != int64(len(frames)) {
		t.Errorf("server read bytes = %d, want %d", got, len(frames))
	}
}

// TestPauseDrainDetectsPeerClose pins the drain's liveness directly: an open
// peer (idle or with unread data) is alive, and a closed peer is dead.
func TestPauseDrainDetectsPeerClose(t *testing.T) {
	serverConn, peer := newLoopbackPair(t)
	reader := NewConnReader(serverConn, 1<<20)

	if alive, _ := reader.DrainWhilePaused(); !alive {
		t.Fatal("open idle peer reported dead")
	}
	if _, err := peer.Write([]byte("x")); err != nil {
		t.Fatalf("write: %v", err)
	}
	if alive, got := reader.DrainWhilePaused(); !alive || !got {
		t.Fatalf("peer with data: alive=%v gotInput=%v, want true/true", alive, got)
	}

	_ = peer.Close()
	deadline := time.Now().Add(2 * time.Second)
	for {
		if alive, _ := reader.DrainWhilePaused(); !alive {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("closed peer still reported alive")
		}
		time.Sleep(time.Millisecond)
	}
}

// noDeadlineConn is a connection whose read-deadline setter always fails.
type noDeadlineConn struct{ net.Conn }

func (noDeadlineConn) SetReadDeadline(time.Time) error { return errors.New("no read deadline") }

// TestPauseDrainFailsClosedWithoutDeadline pins the fail-closed contract: the
// drain never falls back to an unbounded Read, so a connection that cannot take
// a read deadline is treated as dead (the server never creates such a
// connection).
func TestPauseDrainFailsClosedWithoutDeadline(t *testing.T) {
	serverConn, _ := newLoopbackPair(t)
	reader := NewConnReader(noDeadlineConn{serverConn}, 1<<20)
	if alive, _ := reader.DrainWhilePaused(); alive {
		t.Fatal("drain must fail closed when the read deadline cannot be set")
	}
}

// TestQbufFreeClampsAtZero pins the CLIENT INFO qbuf-free arithmetic when the
// pause stash holds more than one read buffer of pipelined input.
func TestQbufFreeClampsAtZero(t *testing.T) {
	cases := []struct{ buffered, want int }{
		{0, connReadBufferSize},
		{100, connReadBufferSize - 100},
		{connReadBufferSize, 0},
		{connReadBufferSize + 4096, 0},
	}
	for _, tc := range cases {
		if got := qbufFree(tc.buffered); got != tc.want {
			t.Errorf("qbufFree(%d) = %d, want %d", tc.buffered, got, tc.want)
		}
	}
}
