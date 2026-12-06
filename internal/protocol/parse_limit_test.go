// @tag protocol
// @tag test
package protocol

import (
	"bufio"
	"strings"
	"testing"
)

// TestParseWithLimitRejectsDeclaredBulkBeforePayload pins P-c12-2: a configured
// limit below a declared bulk length rejects the frame before its payload is
// read, so lowering max_message_bytes also bounds parser memory.
func TestParseWithLimitRejectsDeclaredBulkBeforePayload(t *testing.T) {
	// Only the header is available. With a limit below the declared length the
	// parser must answer immediately instead of waiting for 100 bytes.
	_, err := ParseWithLimit(bufio.NewReader(strings.NewReader("$100\r\n")), 16)
	perr, ok := err.(ProtocolError)
	if !ok || perr.Reason != "invalid bulk length" || !perr.Limit {
		t.Fatalf("over-limit bulk header err = %v, want ProtocolError invalid bulk length with Limit", err)
	}

	// At the hard protocol cap a rejection is an ordinary protocol error, not a
	// configured query-buffer-limit disconnection.
	_, err = ParseWithLimit(bufio.NewReader(strings.NewReader("$536870913\r\n")), MaxBulkLen)
	perr, ok = err.(ProtocolError)
	if !ok || perr.Reason != "invalid bulk length" || perr.Limit {
		t.Fatalf("hard-cap bulk header err = %v, want ProtocolError invalid bulk length without Limit", err)
	}

	// A payload within the limit still parses.
	body := strings.Repeat("x", 16)
	v, err := ParseWithLimit(bufio.NewReader(strings.NewReader("$16\r\n"+body+"\r\n")), 16)
	if err != nil {
		t.Fatalf("limit-sized bulk err = %v", err)
	}
	if v.Kind() != KindBulk || len(v.Bytes()) != 16 {
		t.Fatalf("parsed = %#v, want a 16-byte Bulk", v)
	}
}
