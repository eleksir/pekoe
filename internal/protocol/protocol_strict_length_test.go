package protocol

import (
	"bufio"
	"bytes"
	"testing"
)

// Redis parses RESP length fields with string2ll (util.c:487-551), which
// rejects '+', leading zeroes and "-0". A count that is not a canonical
// integer is a framing error, not a permissive number.
func TestParseRejectsNonCanonicalLengths(t *testing.T) {
	cases := []struct {
		input  string
		reason string
	}{
		{"$+2\r\nhi\r\n", "invalid bulk length"},
		{"$02\r\nhi\r\n", "invalid bulk length"},
		{"$-0\r\n", "invalid bulk length"},
		{"$00\r\n", "invalid bulk length"},
		{"*+1\r\n$1\r\na\r\n", "invalid multibulk length"},
		{"*01\r\n$1\r\na\r\n", "invalid multibulk length"},
		{"*-0\r\n", "invalid multibulk length"},
		{"*00\r\n", "invalid multibulk length"},
	}
	for _, tc := range cases {
		t.Run(tc.input, func(t *testing.T) {
			_, err := Parse(bufio.NewReader(bytes.NewReader([]byte(tc.input))))
			perr, ok := err.(ProtocolError)
			if !ok {
				t.Fatalf("Parse(%q) error = %v (%T), want ProtocolError", tc.input, err, err)
			}
			if perr.Reason != tc.reason {
				t.Fatalf("Parse(%q) reason = %q, want %q", tc.input, perr.Reason, tc.reason)
			}
		})
	}
}

func TestParseCanonicalLengths(t *testing.T) {
	cases := []struct {
		input string
		check func(Value) bool
	}{
		{"$2\r\nhi\r\n", func(v Value) bool { return v.Kind() == KindBulk && string(v.Bytes()) == "hi" }},
		{"$0\r\n\r\n", func(v Value) bool { return v.Kind() == KindBulk && len(v.Bytes()) == 0 }},
		// A top-level `$-1` is not a command array: it reports `expected '*'`
		// instead of returning a null value (G3).
		{"*0\r\n", func(v Value) bool { return v.Kind() == KindArray && len(v.Values()) == 0 }},
		{"*-1\r\n", func(v Value) bool { return v.Kind() == KindArray && len(v.Values()) == 0 }},
		{"*-2\r\n", func(v Value) bool { return v.Kind() == KindArray && len(v.Values()) == 0 }},
	}
	for _, tc := range cases {
		t.Run(tc.input, func(t *testing.T) {
			v, err := Parse(bufio.NewReader(bytes.NewReader([]byte(tc.input))))
			if err != nil {
				t.Fatalf("Parse(%q) error: %v", tc.input, err)
			}
			if !tc.check(v) {
				t.Fatalf("Parse(%q) = %#v", tc.input, v)
			}
		})
	}
}
