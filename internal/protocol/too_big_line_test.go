// @tag protocol
// @tag test
package protocol

import (
	"bufio"
	"errors"
	"io"
	"strings"
	"testing"
	"time"
)

// parseOneStatic parses one value from a static stream.
func parseOneStatic(t *testing.T, raw string) (Value, error) {
	t.Helper()
	return Parse(bufio.NewReader(strings.NewReader(raw)))
}

// TestTooBigMbulkCountString pins the canonical count-line limit: more than
// PROTO_INLINE_MAX_SIZE (64 KiB, server.h:192) pending without any \r yields
// "too big mbulk count string" (networking.c:3291-3295).
func TestTooBigMbulkCountString(t *testing.T) {
	raw := "*" + strings.Repeat("1", 65537)
	_, err := parseOneStatic(t, raw)
	if err == nil {
		t.Fatal("oversized count line was accepted")
	}
	var protoErr ProtocolError
	if !errors.As(err, &protoErr) || protoErr.Reason != "too big mbulk count string" {
		t.Fatalf("error = %v, want protocol error \"too big mbulk count string\"", err)
	}
}

// TestTooBigBulkCountString pins the bulk-length variant of the same rule
// (networking.c:3367-3375).
func TestTooBigBulkCountString(t *testing.T) {
	raw := "*1\r\n$" + strings.Repeat("1", 65537)
	_, err := parseOneStatic(t, raw)
	if err == nil {
		t.Fatal("oversized bulk-length line was accepted")
	}
	var protoErr ProtocolError
	if !errors.As(err, &protoErr) || protoErr.Reason != "too big bulk count string" {
		t.Fatalf("error = %v, want protocol error \"too big bulk count string\"", err)
	}
}

// TestTooBigBoundary pins the strict comparison: pending bytes equal to the
// limit are fine (C: `> PROTO_INLINE_MAX_SIZE`), so a 65535-digit count plus
// its '*' stays under the limit and the parser proceeds to wait for elements.
func TestTooBigBoundary(t *testing.T) {
	raw := "*" + strings.Repeat("1", 65535) + "\r\n"
	_, err := parseOneStatic(t, raw)
	if err == nil {
		t.Fatal("expected the parser to wait for the array elements (short input)")
	}
	if strings.Contains(err.Error(), "too big") {
		t.Fatalf("pending == limit must not trip the too-big rule: %v", err)
	}
}

// TestTooBigElementLineUsesBulkText pins D5: after the array count C is already
// in the bulk-length branch, so an over-long element line without any \r reports
// "too big bulk count string" regardless of its first byte
// (networking.c:3367-3384). pekoe must not pick the multibulk text from the
// element's type byte here.
func TestTooBigElementLineUsesBulkText(t *testing.T) {
	for _, first := range []string{"X", "*", "$"} {
		t.Run(first, func(t *testing.T) {
			raw := "*1\r\n" + first + strings.Repeat("x", 70000)
			_, err := parseOneStatic(t, raw)
			var protoErr ProtocolError
			if !errors.As(err, &protoErr) || protoErr.Reason != "too big bulk count string" {
				t.Fatalf("error = %v, want protocol error \"too big bulk count string\"", err)
			}
		})
	}
}

// parseOpen waits for Parse on a pipe whose writer stays open, so a short read
// blocks instead of returning io.EOF. It fails if the parser does not answer.
func parseOpen(t *testing.T, payload string) error {
	t.Helper()
	pr, pw := io.Pipe()
	t.Cleanup(func() { _ = pw.Close(); _ = pr.Close() })
	go func() { _, _ = pw.Write([]byte(payload)) }()
	done := make(chan error, 1)
	go func() { _, err := Parse(bufio.NewReader(pr)); done <- err }()
	select {
	case err := <-done:
		return err
	case <-time.After(2 * time.Second):
		_ = pr.Close()
		t.Fatal("parser blocked on an over-long line; C rejects once more than PROTO_INLINE_MAX_SIZE is pending")
		return nil
	}
}

// TestTooBigCountRejectsWhileConnectionOpen pins E10: the limit must be enforced
// at 64 KiB + 1 pending bytes even when the client keeps the socket open. C
// checks the pending size after every input read whose newline search failed
// (networking.c:3288-3295), so detection cannot wait for a buffer boundary or
// for EOF.
func TestTooBigCountRejectsWhileConnectionOpen(t *testing.T) {
	err := parseOpen(t, "*"+strings.Repeat("1", 65537))
	var protoErr ProtocolError
	if !errors.As(err, &protoErr) || protoErr.Reason != "too big mbulk count string" {
		t.Fatalf("error = %v, want protocol error \"too big mbulk count string\"", err)
	}
}

// TestTooBigBulkCountRejectsWhileConnectionOpen is the bulk-length variant of
// E10 (networking.c:3367-3375).
func TestTooBigBulkCountRejectsWhileConnectionOpen(t *testing.T) {
	err := parseOpen(t, "*1\r\n$"+strings.Repeat("1", 65537))
	var protoErr ProtocolError
	if !errors.As(err, &protoErr) || protoErr.Reason != "too big bulk count string" {
		t.Fatalf("error = %v, want protocol error \"too big bulk count string\"", err)
	}
}

// Regression test for C12-2: the too-big text applies only when no \r is
// pending. An overlong count/length line whose \r is already buffered is parsed
// and rejected by the length parser instead (networking.c:3288-3295,3367-3375).
func TestOverlongLineWithBufferedCRReachesLengthParser(t *testing.T) {
	cases := []struct {
		name string
		raw  string
		want string
	}{
		{"mbulk", "*" + strings.Repeat("1", 65537) + "\r\n", "invalid multibulk length"},
		{"bulk", "*1\r\n$" + strings.Repeat("1", 65537) + "\r\n", "invalid bulk length"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := parseOneStatic(t, tc.raw)
			var protoErr ProtocolError
			if !errors.As(err, &protoErr) || protoErr.Reason != tc.want {
				t.Fatalf("error = %v, want protocol error %q", err, tc.want)
			}
		})
	}
}
