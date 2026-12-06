// @tag server
// @tag fuzz
package server

import (
	"bytes"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/eleksir/pekoe/internal/protocol"
)

// FuzzReadCommand feeds arbitrary byte streams to ConnReader.ReadCommand and
// asserts it never panics, only surfaces documented errors, never yields an
// empty command, and enforces the configured per-argument maximum.
func FuzzReadCommand(f *testing.F) {
	const maxBytes = 1024
	seeds := [][]byte{
		{},
		[]byte("*0\r\n"),
		[]byte("*0\r\n*0\r\n*1\r\n$4\r\nping\r\n"),
		[]byte("*1\r\n$4\r\nping\r\n"),
		[]byte("*2\r\n$4\r\nping\r\n$2\r\nhi\r\n"),
		[]byte("*1\r\n+OK\r\n"),
		[]byte("*1\r\n:42\r\n"),
		[]byte("*1\r\n$-1\r\n"),
		[]byte("*2\r\n$-1\r\n"),
		[]byte("*2\r\n$-1\r\n+PING\r\n"),
		[]byte("$-1\r\n"),
		[]byte("*1\r\n"), // truncated
		[]byte("*1\r\n$5\r\nabc"),
		[]byte("*2\r\n$1\r\na\r\n$1\r\nb\r\n*1\r\n$1\r\nc\r\n"),
		[]byte("*1\r\n*1\r\n*1\r\n$1\r\nx\r\n"),
		[]byte("$2048\r\n" + strings.Repeat("x", 2048) + "\r\n"),
		[]byte("$2048\r\n"),
		[]byte("+OK\r\n"),
		[]byte("-ERR x\r\n"),
		[]byte("~1\r\n$1\r\na\r\n"),
		[]byte("garbage\r\n"),
	}
	for _, s := range seeds {
		f.Add(s)
	}

	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 8192 {
			return
		}
		conn := newMockServerConn()
		conn.reader = bytes.NewBuffer(append([]byte(nil), data...))
		r := NewConnReader(conn, maxBytes)

		for i := 0; ; i++ {
			if i > len(data)+8 {
				t.Fatalf("ReadCommand made no progress on a %d-byte stream", len(data))
			}
			cmd, err := r.ReadCommand()
			if err != nil {
				assertAllowedReadError(t, err)
				return
			}
			if cmd == nil {
				t.Fatalf("ReadCommand returned a nil command without an error")
			}
			if len(cmd.Args) == 0 {
				t.Fatalf("ReadCommand returned an empty command")
			}
			for _, arg := range cmd.Args {
				if len(arg) > maxBytes {
					t.Fatalf("argument of %d bytes exceeds maxBytes=%d", len(arg), maxBytes)
				}
			}
		}
	})
}

func assertAllowedReadError(t *testing.T, err error) {
	t.Helper()
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return
	}
	var protoErr protocol.ProtocolError
	if errors.As(err, &protoErr) {
		return
	}
	var limitErr errQueryBufferLimit
	if errors.As(err, &limitErr) {
		return
	}
	t.Fatalf("ReadCommand returned unexpected error class %T: %v", err, err)
}
