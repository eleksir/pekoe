// @tag server
// @tag fuzz
package server

import (
	"bytes"
	"fmt"
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/eleksir/pekoe/internal/protocol"
)

// This file holds the independent RESP frame oracle used by the fuzz targets.
// It implements the wire grammar directly (RESP2 and RESP3) instead of calling
// the production parser, so a reply that corrupts framing is caught even when
// the production parser shares the same assumption.

// FuzzReplyFrames drives every ConnWriter frame builder with arbitrary payloads
// and asserts the concatenated output is a valid frame sequence. User bytes are
// embedded in bulks, errors and verbatim payloads, including CR, LF and NUL, so
// an unsanitised error or a length/terminator bug breaks framing.
func FuzzReplyFrames(f *testing.F) {
	f.Add([]byte(""))
	f.Add([]byte("a"))
	f.Add([]byte("a\x00b"))
	f.Add([]byte("\r\n"))
	f.Add([]byte("-ERR x\r\n-ERR y\r\n"))
	f.Add([]byte("$5\r\nhello\r\n"))
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 4096 {
			return
		}
		vals := make([]protocol.Value, 0, 8)
		for _, part := range bytes.SplitN(data, []byte{0}, 8) {
			vals = append(vals, protocol.NewBulk(part))
		}
		pairs := []protocol.Value{protocol.NewBulkString("k"), protocol.NewBulk(data)}

		for _, resp := range []int{2, 3} {
			conn := &bufConn{}
			w := NewConnWriter(conn)
			w.SetResp(resp)

			w.WriteStatus("OK")
			w.WriteError("ERR " + string(data))
			w.WriteInt(int64(len(data)))
			w.WriteBulk(data)
			w.WriteArray(vals)
			w.WriteMap(pairs)
			w.WriteSet(vals)
			w.WritePush(vals)
			w.WriteNull()
			w.WriteVerbatim(data, "txt")

			if err := w.Flush(); err != nil {
				t.Fatalf("resp%d flush: %v", resp, err)
			}
			if err := validateReplyFrames(conn.buf.Bytes()); err != nil {
				t.Fatalf("resp%d produced invalid frames: %v\noutput=%q", resp, err, conn.buf.Bytes())
			}
			// One frame per writer call. An unsanitised CR/LF in the error text
			// keeps every split-off line syntactically valid, so the frame grammar
			// alone cannot detect it; the count can.
			frames, err := replyFrameLines(conn.buf.Bytes())
			if err != nil {
				t.Fatalf("resp%d frame split: %v", resp, err)
			}
			if len(frames) != 10 {
				t.Fatalf("resp%d produced %d top-level frames, want 10 (10 writer calls): %q", resp, len(frames), conn.buf.Bytes())
			}
		}
	})
}

// bufConn is a write-only net.Conn used by the frame oracle; it is never read.
type bufConn struct{ buf bytes.Buffer }

func (c *bufConn) Read([]byte) (int, error)         { return 0, fmt.Errorf("bufConn is write-only") }
func (c *bufConn) Write(p []byte) (int, error)      { return c.buf.Write(p) }
func (c *bufConn) Close() error                     { return nil }
func (c *bufConn) LocalAddr() net.Addr              { return addrString("local") }
func (c *bufConn) RemoteAddr() net.Addr             { return addrString("remote") }
func (c *bufConn) SetDeadline(time.Time) error      { return nil }
func (c *bufConn) SetReadDeadline(time.Time) error  { return nil }
func (c *bufConn) SetWriteDeadline(time.Time) error { return nil }

type addrString string

func (a addrString) Network() string { return "tcp" }
func (a addrString) String() string  { return string(a) }

// validateReplyFrames returns an error if data is not a complete sequence of
// well-formed RESP frames.
func validateReplyFrames(data []byte) error {
	off := 0
	for off < len(data) {
		n, err := firstReplyFrameLen(data[off:])
		if err != nil {
			return fmt.Errorf("frame at byte %d: %w", off, err)
		}
		if n <= 0 {
			return fmt.Errorf("frame at byte %d made no progress", off)
		}
		off += n
	}
	return nil
}

// replyFrameLines returns the raw bytes of each top-level frame.
func replyFrameLines(data []byte) ([][]byte, error) {
	var frames [][]byte
	off := 0
	for off < len(data) {
		n, err := firstReplyFrameLen(data[off:])
		if err != nil {
			return nil, err
		}
		frames = append(frames, data[off:off+n])
		off += n
	}
	return frames, nil
}

// firstReplyFrameLen returns the byte length of the first RESP frame.
//
//nolint:cyclop // exhaustive wire-grammar dispatch
func firstReplyFrameLen(data []byte) (int, error) {
	nl := bytes.IndexByte(data, '\n')
	if nl < 0 {
		return 0, fmt.Errorf("no LF")
	}
	if nl == 0 || data[nl-1] != '\r' {
		return 0, fmt.Errorf("line not CRLF terminated")
	}
	line := data[:nl-1]
	if len(line) == 0 {
		return 0, fmt.Errorf("empty type line")
	}
	head := nl + 1
	body := data[head:]

	switch line[0] {
	case '+', '-', ':', ',', '#', '(', '_':
		// A line-type frame's text must not contain CR: a raw CR at the end is
		// the CRLF terminator (already stripped), anything else would split the
		// line for a strict reader.
		if bytes.IndexByte(line[1:], '\r') >= 0 {
			return 0, fmt.Errorf("bare CR in a line frame: %q", line)
		}
		return head, nil
	case '$', '=':
		size, err := strconv.Atoi(string(line[1:]))
		if err != nil {
			return 0, fmt.Errorf("bad bulk length %q", line)
		}
		if size == -1 {
			if line[0] == '$' {
				return head, nil
			}
			return 0, fmt.Errorf("verbatim cannot be null")
		}
		if size < 0 {
			return 0, fmt.Errorf("negative bulk length")
		}
		if len(body) < size+2 {
			return 0, fmt.Errorf("bulk body truncated")
		}
		if body[size] != '\r' || body[size+1] != '\n' {
			return 0, fmt.Errorf("bulk body not CRLF terminated")
		}
		return head + size + 2, nil
	case '*', '~', '>', '%':
		count, err := strconv.Atoi(string(line[1:]))
		if err != nil {
			return 0, fmt.Errorf("bad aggregate length %q", line)
		}
		if count == -1 && line[0] == '*' {
			return head, nil
		}
		if count < 0 {
			return 0, fmt.Errorf("negative aggregate length")
		}
		elems := count
		if line[0] == '%' {
			elems = 2 * count
		}
		off := head
		for i := 0; i < elems; i++ {
			n, err := firstReplyFrameLen(data[off:])
			if err != nil {
				return 0, fmt.Errorf("element %d: %w", i, err)
			}
			off += n
		}
		return off, nil
	default:
		return 0, fmt.Errorf("unknown frame type %q", line[0])
	}
}

// frameLine returns the first line of a raw frame without its CRLF.
func frameLine(frame []byte) []byte {
	nl := bytes.IndexByte(frame, '\n')
	if nl < 0 {
		return frame
	}
	line := frame[:nl]
	if len(line) > 0 && line[len(line)-1] == '\r' {
		line = line[:len(line)-1]
	}
	return line
}
