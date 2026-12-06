// @tag info
// @tag stats
package server

import (
	"bufio"
	"net"
	"strings"
	"testing"
)

// startHandleConn runs handleConn on a pipe and returns the client end plus a
// channel closed when handleConn returns. The caller must close the client end.
func startHandleConn(t *testing.T, srv *Server) (net.Conn, <-chan struct{}) {
	t.Helper()
	serverConn, clientConn := net.Pipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		srv.handleConn(nil, serverConn)
	}()
	return clientConn, done
}

// TestHandleConnPipelineBursts checks that three commands written in one packet
// are counted as one burst of length three, one socket read and (pekoe's
// declared DS model, R212) one write event per reply frame.
func TestHandleConnPipelineBursts(t *testing.T) {
	srv, _ := newRealHubServer(t)
	srv.cfg.MaxMsgBytes = 1024
	clientConn, done := startHandleConn(t, srv)
	defer func() { _ = clientConn.Close() }()

	// Three PINGs in a single write, so the reader buffers all of them at once.
	payload := strings.Repeat("*1\r\n$4\r\nPING\r\n", 3)
	go func() { _, _ = clientConn.Write([]byte(payload)) }()

	reader := bufio.NewReader(clientConn)
	for i := 0; i < 3; i++ {
		line, err := reader.ReadString('\n')
		if err != nil {
			t.Fatalf("read reply %d: %v", i, err)
		}
		if !strings.HasPrefix(line, "+PONG") {
			t.Fatalf("reply %d = %q, want +PONG", i, line)
		}
	}

	_ = clientConn.Close()
	<-done

	if got := srv.pipelineLengthCnt.Load(); got != 1 {
		t.Fatalf("pipelineLengthCnt = %d, want 1", got)
	}
	if got := srv.pipelineLengthSum.Load(); got != 3 {
		t.Fatalf("pipelineLengthSum = %d, want 3", got)
	}
	if got := srv.eventloopCycles.Load(); got != 1 {
		t.Fatalf("eventloopCycles = %d, want 1", got)
	}
	if got := srv.totalClientProcessingEvents.Load(); got != 3 {
		t.Fatalf("totalClientProcessingEvents = %d, want 3", got)
	}
	// One socket read delivered the whole batch. C's readQueryFromClient and
	// pekoe's socket read agree here.
	if got := srv.totalReadsProcessed.Load(); got != 1 {
		t.Errorf("total_reads_processed = %d, want 1 for one socket read", got)
	}
	// R212: pekoe counts one write event per socket write of the serialized
	// writer, so the three PONG frames are three write events (C's
	// writeToClient counter would report one flush).
	if got := srv.totalWritesProcessed.Load(); got != 3 {
		t.Errorf("total_writes_processed = %d, want 3 (one per frame)", got)
	}
}

// TestHandleConnSingleCommandBurst checks that one command per packet counts as
// one burst of length one.
func TestHandleConnSingleCommandBurst(t *testing.T) {
	srv, _ := newRealHubServer(t)
	srv.cfg.MaxMsgBytes = 1024
	clientConn, done := startHandleConn(t, srv)
	defer func() { _ = clientConn.Close() }()

	reader := bufio.NewReader(clientConn)
	for i := 0; i < 2; i++ {
		go func() { _, _ = clientConn.Write([]byte("*1\r\n$4\r\nPING\r\n")) }()
		line, err := reader.ReadString('\n')
		if err != nil {
			t.Fatalf("read reply %d: %v", i, err)
		}
		if !strings.HasPrefix(line, "+PONG") {
			t.Fatalf("reply %d = %q, want +PONG", i, line)
		}
	}

	_ = clientConn.Close()
	<-done

	if got := srv.pipelineLengthCnt.Load(); got != 2 {
		t.Fatalf("pipelineLengthCnt = %d, want 2", got)
	}
	if got := srv.pipelineLengthSum.Load(); got != 2 {
		t.Fatalf("pipelineLengthSum = %d, want 2", got)
	}
}

// TestHandleConnQueryBufferLimit checks that an argument larger than the
// configured maximum counts as a query-buffer-limit disconnection.
func TestHandleConnQueryBufferLimit(t *testing.T) {
	srv, _ := newRealHubServer(t)
	srv.cfg.MaxMsgBytes = 8
	clientConn, done := startHandleConn(t, srv)
	defer func() { _ = clientConn.Close() }()

	// PING with a 32-byte argument, longer than the 8-byte limit.
	payload := "*2\r\n$4\r\nPING\r\n$32\r\n01234567890123456789012345678901\r\n"
	go func() { _, _ = clientConn.Write([]byte(payload)) }()

	reader := bufio.NewReader(clientConn)
	line, err := reader.ReadString('\n')
	if err != nil {
		t.Fatalf("read error reply: %v", err)
	}
	if !strings.HasPrefix(line, "-ERR Protocol error") {
		t.Fatalf("error reply = %q, want protocol error", line)
	}

	_ = clientConn.Close()
	<-done

	if got := srv.queryBufferLimitDisconnect.Load(); got != 1 {
		t.Fatalf("queryBufferLimitDisconnect = %d, want 1", got)
	}
}

// TestCommandCountersCountExecutedOnly pins the C counter model: stat_numcommands
// and client->commands_processed increment inside call() for commands that
// execute (server.c:4222-4229); a dispatch rejection does not count.
func TestCommandCountersCountExecutedOnly(t *testing.T) {
	srv, hub := newRealHubServer(t)
	srv.cfg.MaxMsgBytes = 1 << 20
	conn, done := startHandleConn(t, srv)
	defer func() { _ = conn.Close() }()

	if out, _ := sendFrame(t, conn, "ping"); out != "+PONG\r\n" {
		t.Fatalf("PING reply = %q", out)
	}
	// SUBSCRIBE with no channel is rejected at dispatch (arity), before the
	// handler runs; unlike a handler-level error such as `PING a b`, it is not
	// an executed command.
	if out, _ := sendFrame(t, conn, "subscribe"); !strings.HasPrefix(out, "-ERR wrong number of arguments for 'subscribe'") {
		t.Fatalf("arity reply = %q, want the canonical arity error", out)
	}

	clients := hub.GetAllClients()
	if len(clients) != 1 {
		t.Fatalf("registered clients = %d, want 1", len(clients))
	}
	line := clients[0].InfoString()
	if got := clientInfoField(t, line, "tot-cmds"); got != "1" {
		t.Errorf("tot-cmds = %q, want 1 (only the executed PING)", got)
	}
	if got := srv.totalCommandsProcessed.Load(); got != 1 {
		t.Errorf("total_commands_processed = %d, want 1 (rejected command must not count)", got)
	}
	if got := srv.totalReadsProcessed.Load(); got < 2 {
		t.Errorf("total_reads_processed = %d, want >= 2 (one per round trip)", got)
	}

	_ = conn.Close()
	<-done
}
