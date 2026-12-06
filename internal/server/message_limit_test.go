package server

import (
	"bufio"
	"strings"
	"testing"
	"time"
)

// TestMessageLimitRejectsDeclaredBulkBeforePayload pins P-c12-2 at the server
// boundary: an over-limit bulk header is answered without waiting for its
// payload, so a lowered max_message_bytes bounds memory instead of only
// rejecting after the whole payload has been read.
func TestMessageLimitRejectsDeclaredBulkBeforePayload(t *testing.T) {
	srv, _ := newRealHubServer(t)
	srv.cfg.MaxMsgBytes = 16
	conn, done := startHandleConn(t, srv)
	defer func() { _ = conn.Close() }()

	// No payload follows the header: only an immediate rejection can reply.
	if _, err := conn.Write([]byte("*1\r\n$100\r\n")); err != nil {
		t.Fatal(err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(time.Second))
	line, err := bufio.NewReader(conn).ReadString('\n')
	if err != nil {
		t.Fatalf("no error frame before the payload arrived: %v", err)
	}
	if !strings.HasPrefix(line, "-ERR Protocol error: invalid bulk length") {
		t.Fatalf("frame = %q, want the canonical invalid-bulk-length error", line)
	}
	_ = conn.Close()
	<-done
	if got := srv.queryBufferLimitDisconnect.Load(); got != 1 {
		t.Fatalf("queryBufferLimitDisconnect = %d, want 1", got)
	}
}
