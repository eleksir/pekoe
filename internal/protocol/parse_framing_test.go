// @tag protocol
// @tag test
package protocol

import (
	"bufio"
	"strings"
	"testing"
)

// parseOne is a test helper: Parse over a static byte stream.
func parseOne(t *testing.T, raw string) (Value, error) {
	t.Helper()
	return Parse(bufio.NewReader(strings.NewReader(raw)))
}

// TestBulkTerminatorSkippedUnchecked pins the framing rule: the two bytes
// after a bulk payload are skipped without validating that they are CRLF
// (networking.c:3468). `$3\r\nabcXY` yields the payload "abc" and keeps the
// stream usable; a non-CRLF terminator is not a protocol error.
func TestBulkTerminatorSkippedUnchecked(t *testing.T) {
	val, err := parseOne(t, "*1\r\n$3\r\nabcXY")
	if err != nil {
		t.Fatalf("bulk with non-CRLF terminator errored: %v", err)
	}
	if val.Kind() != KindArray || len(val.Values()) != 1 {
		t.Fatalf("parsed value = %#v, want a 1-element array", val)
	}
	bulk := val.Values()[0]
	if bulk.Kind() != KindBulk || string(bulk.Bytes()) != "abc" {
		t.Fatalf("bulk payload = %#v, want Bulk(\"abc\") — the two terminator bytes must not leak into the payload", bulk)
	}
}

// TestBulkTerminatorStillWaitedFor pins the counterpart: fewer than two bytes
// after the payload is a short read, not an acceptance — the parser waits for
// bulklen+2 bytes exactly like the C read loop.
func TestBulkTerminatorStillWaitedFor(t *testing.T) {
	if _, err := parseOne(t, "$3\r\nabcX"); err == nil {
		t.Fatal("truncated terminator was accepted")
	}
}

// TestElementTypeErrorEchoesByte pins the canonical element-type error text:
// an element of a command array that is not a bulk string yields
// "expected '$', got '<c>'" with the actual RESP type byte (networking.c
// 3381-3384; SPEC R25/A25). The RESP3 aggregates and scalars are echoed too.
func TestElementTypeErrorEchoesByte(t *testing.T) {
	for _, head := range []string{"~", "%", ">", "_", "#", ",", "(", "="} {
		raw := "*1\r\n" + head + "1\r\nx\r\n"
		_, err := parseOne(t, raw)
		if err == nil {
			t.Fatalf("%q: expected an error", raw)
		}
		want := "expected '$', got '" + head + "'"
		if err.Error() != want {
			t.Fatalf("%q: error = %q, want %q", raw, err.Error(), want)
		}
	}
}
