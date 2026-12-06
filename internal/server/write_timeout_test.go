// @tag server
// @tag connection
package server

import (
	"bufio"
	"strings"
	"testing"
	"time"
)

// TestWriteTimeoutIsPerWrite pins D7: write_timeout bounds one write, not the
// connection lifetime. An idle connection that becomes active after the timeout
// must still receive its reply (the read deadline is already refreshed per
// command; the write deadline must be too).
func TestWriteTimeoutIsPerWrite(t *testing.T) {
	srv, _ := newRealHubServer(t)
	srv.cfg.MaxMsgBytes = 1024
	srv.cfg.WriteTimeout = 1 // one second

	clientConn, done := startHandleConn(t, srv)
	defer func() { _ = clientConn.Close() }()

	// Stay idle past the configured timeout before the first write.
	time.Sleep(1100 * time.Millisecond)

	go func() { _, _ = clientConn.Write([]byte("*1\r\n$4\r\nPING\r\n")) }()
	reader := bufio.NewReader(clientConn)
	line, err := reader.ReadString('\n')
	if err != nil {
		t.Fatalf("read reply: %v", err)
	}
	if !strings.HasPrefix(line, "+PONG") {
		t.Fatalf("reply = %q, want +PONG", line)
	}

	_ = clientConn.Close()
	<-done
}
