// @tag server
// @tag protocol
package server

import (
	"bufio"
	"bytes"
	"strings"
	"testing"
)

func TestConnReaderSkipsEmptyArray(t *testing.T) {
	conn := newMockServerConn()
	conn.reader = bytes.NewBufferString("*0\r\n*-1\r\n*-2\r\n*1\r\n$4\r\nPING\r\n")
	r := NewConnReader(conn, 1024)
	cmd, err := r.ReadCommand()
	if err != nil {
		t.Fatal(err)
	}
	if len(cmd.Args) != 1 || string(cmd.Args[0]) != "PING" {
		t.Fatalf("empty array was not skipped: %v", cmd.Args)
	}
}

func TestConnReaderProtocolErrors(t *testing.T) {
	cases := []struct {
		input string
		want  string
	}{
		{"*x\r\n", "invalid multibulk length"},
		{"*1\r\n:5\r\n", "expected '$', got ':'"},
		{"*1\r\n$-1\r\n", "invalid bulk length"},
		{"*2\r\n$-1\r\n", "invalid bulk length"},
		{"*2\r\n$-1\r\n+PING\r\n", "invalid bulk length"},
		{"$x\r\n", "invalid bulk length"},
		{"*1\r\n$x\r\n", "invalid bulk length"},
	}
	for _, tc := range cases {
		conn := newMockServerConn()
		conn.reader = bytes.NewBufferString(tc.input)
		r := NewConnReader(conn, 1024)
		_, err := r.ReadCommand()
		if err == nil {
			t.Fatalf("%q: expected error", tc.input)
		}
		if !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("%q: error = %q, want %q", tc.input, err.Error(), tc.want)
		}
	}
}

// Protocol errors are ordinary Redis errors: addReplyError prepends "-ERR "
// because the text does not start with '-'. The wire line is therefore
// "-ERR Protocol error: <desc>" (networking.c:657-663, 3608-3651).
func TestHandleConnProtocolErrorWire(t *testing.T) {
	cases := []struct {
		input string
		want  string
	}{
		{"*x\r\n", "-ERR Protocol error: invalid multibulk length\r\n"},
		{"*1\r\n:5\r\n", "-ERR Protocol error: expected '$', got ':'\r\n"},
		{"*2\r\n$-1\r\n", "-ERR Protocol error: invalid bulk length\r\n"},
	}
	for _, tc := range cases {
		t.Run(tc.input, func(t *testing.T) {
			srv, _ := newRealHubServer(t)
			srv.cfg.MaxMsgBytes = 1024
			conn, done := startHandleConn(t, srv)
			defer func() { _ = conn.Close() }()
			go func() { _, _ = conn.Write([]byte(tc.input)) }()

			line, err := bufio.NewReader(conn).ReadString('\n')
			if err != nil {
				t.Fatalf("read protocol error: %v", err)
			}
			if line != tc.want {
				t.Fatalf("wire error = %q, want %q", line, tc.want)
			}
			_ = conn.Close()
			<-done
		})
	}
}
