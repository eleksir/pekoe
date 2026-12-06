// @tag server
// @tag test
package server

import (
	"testing"
)

// TestTopLevelNonArrayFramesUseSubstitute pins G3: a non-array top-level frame
// reports the shared `expected '*'` protocol description. A null bulk (`$-1`)
// is such a frame; a bulk length below -1 still fails the bulk-length rule
// (spec.project.md § Protocol parse edge cases; V-pekoe/protocol/framing).
// The RESP3 type bytes and inline-style text are top-level non-array frames too:
// the element-type description belongs to parseBulkElement, not to Parse.
func TestTopLevelNonArrayFramesUseSubstitute(t *testing.T) {
	cases := []struct{ name, raw, want string }{
		{"null bulk", "$-1\r\n", "expected '*'"},
		{"bulk", "$3\r\nfoo\r\n", "expected '*'"},
		{"simple string", "+OK\r\n", "expected '*'"},
		{"integer", ":12\r\n", "expected '*'"},
		{"error", "-ERR x\r\n", "expected '*'"},
		{"empty line", "\r\n", "expected '*'"},
		{"negative bulk length", "$-2\r\n", "invalid bulk length"},
		{"leading zero bulk length", "$-0\r\n", "invalid bulk length"},
		{"resp3 map", "%0\r\n", "expected '*'"},
		{"resp3 set", "~0\r\n", "expected '*'"},
		{"resp3 push", ">0\r\n", "expected '*'"},
		{"resp3 null", "_\r\n", "expected '*'"},
		{"resp3 double", ",1.0\r\n", "expected '*'"},
		{"resp3 boolean", "#t\r\n", "expected '*'"},
		{"resp3 big number", "(1\r\n", "expected '*'"},
		{"resp3 verbatim", "=4\r\ntxt:x\r\n", "expected '*'"},
		{"inline style", "GET / HTTP/1.1\r\n", "expected '*'"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			conn := newMockServerConn()
			_, _ = conn.reader.WriteString(tc.raw)
			r := NewConnReader(conn, 1<<20)
			_, err := r.ReadCommand()
			if err == nil {
				t.Fatalf("%q parsed as a command", tc.raw)
			}
			if err.Error() != tc.want {
				t.Fatalf("%q description = %q, want %q", tc.raw, err.Error(), tc.want)
			}
		})
	}
}
