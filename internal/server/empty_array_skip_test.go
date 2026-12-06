// @tag server
// @tag protocol
// @tag client-reply
package server

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/eleksir/pekoe/internal/pubsub"
)

// TestConnReaderCountsSkippedEmptyArrays: the reader reports how many empty
// or non-positive array counts it skipped while parsing, so the connection
// loop can run the end-of-command reset for each of them.
func TestConnReaderCountsSkippedEmptyArrays(t *testing.T) {
	conn := newMockServerConn()
	conn.reader = bytes.NewBufferString("*0\r\n*-1\r\n*1\r\n$4\r\nPING\r\n")
	r := NewConnReader(conn, 1024)

	cmd, err := r.ReadCommand()
	if err != nil {
		t.Fatal(err)
	}
	if len(cmd.Args) != 1 || string(cmd.Args[0]) != "PING" {
		t.Fatalf("empty arrays were not skipped: %v", cmd.Args)
	}
	if got := r.TakeSkippedEmptyArrays(); got != 2 {
		t.Fatalf("skipped arrays = %d, want 2", got)
	}
	if got := r.TakeSkippedEmptyArrays(); got != 0 {
		t.Fatalf("counter not reset: %d", got)
	}
}

// V-pekoe/client/client-reply: [CLIENT REPLY SKIP, *0, PING] -> "+PONG".
// The empty *0 runs the end-of-command reset, which consumes the one-shot
// SKIP, so the PING reply is delivered (IMP-EMPTY-SKIP,
// networking.c:3070-3071,3836-3839).
func TestHandleConnEmptyArrayConsumesSkip(t *testing.T) {
	srv, _ := newRealHubServer(t)
	srv.cfg.MaxMsgBytes = 1024
	clientConn, done := startHandleConn(t, srv)
	defer func() { _ = clientConn.Close() }()

	payload := "*3\r\n$6\r\nCLIENT\r\n$5\r\nREPLY\r\n$4\r\nSKIP\r\n" +
		"*0\r\n" +
		"*1\r\n$4\r\nPING\r\n"
	go func() { _, _ = clientConn.Write([]byte(payload)) }()

	// Watchdog: a bounded wait instead of blocking forever if the bug
	// reproduces (the reply would be silenced and nothing would arrive).
	lineCh := make(chan string, 1)
	errCh := make(chan error, 1)
	go func() {
		reader := bufio.NewReader(clientConn)
		line, err := reader.ReadString('\n')
		lineCh <- line
		errCh <- err
	}()

	select {
	case line := <-lineCh:
		if err := <-errCh; err != nil {
			t.Fatalf("read reply: %v", err)
		}
		if line != "+PONG\r\n" {
			t.Fatalf("reply after SKIP + *0 = %q, want +PONG", line)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout: PING reply was silenced, the empty array did not consume the one-shot SKIP")
	}

	// End the connection; handleConn must have consumed the SKIP and stay
	// healthy until the client disconnects.
	_ = clientConn.Close()
	<-done
}

// The guard fires on the command name regardless of extra arguments and is
// case-insensitive: no reply is written and the connection loop is asked to stop
// (V-pekoe/connection/routing; server.c:4501-4506, networking.c:5066).
func TestProcessCommandSecurityGuardClosesWithoutReply(t *testing.T) {
	cases := []struct {
		name string
		args []string
	}{
		{"post lowercase", []string{"post"}},
		{"HOST: uppercase", []string{"HOST:"}},
		{"post with args", []string{"post", "x", "y"}},
		{"Host: mixed case", []string{"Host:"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv, _ := newClientTestServer(t)
			client := pubsub.NewClient(newMockServerConn())
			conn := newMockServerConn()
			w := NewConnWriter(conn)
			cmd := &Command{Args: make([][]byte, len(tc.args))}
			for i, a := range tc.args {
				cmd.Args[i] = []byte(a)
			}
			if err := srv.processCommand(client, cmd, w); !errors.Is(err, ErrCloseConnection) {
				t.Fatalf("processCommand = %v, want ErrCloseConnection", err)
			}
			_ = w.Flush()
			if out := conn.writer.String(); out != "" {
				t.Fatalf("security-guard command emitted a reply: %q", out)
			}
			if !client.CloseAfterReply() {
				t.Fatal("connection was not flagged close-after-reply")
			}
		})
	}
}

// The guard is a connection-level close: handleConn returns after the
// silenced command, so the client sees no bytes and then EOF.
func TestHandleConnSecurityGuardClosesWithoutReply(t *testing.T) {
	srv, _ := newRealHubServer(t)
	srv.cfg.MaxMsgBytes = 1024
	clientConn, done := startHandleConn(t, srv)
	defer func() { _ = clientConn.Close() }()

	go func() { _, _ = clientConn.Write([]byte("*1\r\n$4\r\npost\r\n")) }()

	// handleConn's deferred close ends the server side of the pipe; collect
	// everything written before EOF.
	outCh := make(chan string, 1)
	go func() {
		b, _ := io.ReadAll(clientConn)
		outCh <- string(b)
	}()

	select {
	case got := <-outCh:
		if got != "" {
			t.Fatalf("connection emitted bytes before closing: %q", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout: connection was not closed by the security guard")
	}
	<-done
}
