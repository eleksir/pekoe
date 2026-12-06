// @tag server
// @tag connection
package server

import (
	"io"
	"testing"
	"time"
)

// TestProtocolErrorHonoursReplySilencing pins D6: a framing violation is an
// ordinary (non-push) frame and must pass through the same write-time filter as
// every other reply. Under CLIENT REPLY OFF/SKIP nothing is written and the
// connection still closes; with replies on, the canonical error is emitted.
func TestProtocolErrorHonoursReplySilencing(t *testing.T) {
	const (
		replyOn   = ""
		replyOff  = "*3\r\n$6\r\nCLIENT\r\n$5\r\nREPLY\r\n$3\r\nOFF\r\n"
		replySkip = "*3\r\n$6\r\nCLIENT\r\n$5\r\nREPLY\r\n$4\r\nSKIP\r\n"
		badFrame  = "*1\r\n$+1\r\n"
	)
	cases := []struct {
		name      string
		arm       string
		wantError bool
	}{
		{"replies on", replyOn, true},
		{"reply off", replyOff, false},
		{"reply skip", replySkip, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv, _ := newRealHubServer(t)
			srv.cfg.MaxMsgBytes = 1024

			conn, done := startHandleConn(t, srv)
			defer func() { _ = conn.Close() }()

			// One write so the server buffers both frames before dispatch.
			if _, err := conn.Write([]byte(tc.arm + badFrame)); err != nil {
				t.Fatalf("write: %v", err)
			}
			_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
			buf, _ := io.ReadAll(conn)
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				t.Fatal("handleConn did not return")
			}

			gotError := len(buf) > 0
			if gotError != tc.wantError {
				t.Fatalf("protocol error frame present = %v, want %v (bytes %q)", gotError, tc.wantError, buf)
			}
			if tc.wantError {
				if want := "-ERR Protocol error: invalid bulk length\r\n"; string(buf) != want {
					t.Fatalf("frame = %q, want %q", buf, want)
				}
			}
		})
	}
}
