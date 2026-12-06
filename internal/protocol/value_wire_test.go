package protocol

import "testing"

// TestValueWireBytes pins the exact wire bytes every Value kind produces. The
// tagged-union refactor (ADR-006) must not change a single byte, so this test is
// the golden oracle: the expected strings are the pre-refactor RESP output for
// one example of each kind and a mixed aggregate.
func TestValueWireBytes(t *testing.T) {
	corpus := []Value{
		NewBulkString("a"), // KindBulk
		NewInt(1),          // KindInt
		NewStatus("OK"),    // KindStatus
		NewError("E"),      // KindError
		NewNull(),          // KindNull
		NewArray([]Value{NewBulkString("x"), NewInt(2)}),          // KindArray
		NewSet([]Value{NewBulkString("s1"), NewBulkString("s2")}), // KindSet
	}

	// RESP2: a Set is encoded as an array and a Null is the null bulk ($-1).
	const wantRESP2 = "*7\r\n" +
		"$1\r\na\r\n" +
		":1\r\n" +
		"+OK\r\n" +
		"-E\r\n" +
		"$-1\r\n" +
		"*2\r\n$1\r\nx\r\n:2\r\n" +
		"*2\r\n$2\r\ns1\r\n$2\r\ns2\r\n"

	// RESP3: a Null is `_` and a Set is a RESP3 set (~); an Array keeps its
	// RESP2 element encoding.
	const wantRESP3 = ">7\r\n" +
		"$1\r\na\r\n" +
		":1\r\n" +
		"+OK\r\n" +
		"-E\r\n" +
		"_\r\n" +
		"*2\r\n$1\r\nx\r\n:2\r\n" +
		"~2\r\n$2\r\ns1\r\n$2\r\ns2\r\n"

	if got := string(MakeMultiBulk(corpus)); got != wantRESP2 {
		t.Errorf("MakeMultiBulk wire bytes:\n got %q\nwant %q", got, wantRESP2)
	}
	if got := string(MakePush(corpus)); got != wantRESP3 {
		t.Errorf("MakePush wire bytes:\n got %q\nwant %q", got, wantRESP3)
	}
}

// TestToBytesWireBytes pins ToBytes (RESP2) per kind, including the documented
// normalizations: the null value is "$-1\r\n" and a Set is a RESP2 array.
func TestToBytesWireBytes(t *testing.T) {
	tests := []struct {
		name string
		in   Value
		want string
	}{
		{"null", NewNull(), "$-1\r\n"},
		{"bulk", NewBulkString("a"), "$1\r\na\r\n"},
		{"bulk-nil", NewBulk(nil), "$-1\r\n"},
		{"int", NewInt(-42), ":-42\r\n"},
		{"status", NewStatus("OK"), "+OK\r\n"},
		{"error", NewError("ERR boom"), "-ERR boom\r\n"},
		{"array", NewArray([]Value{NewBulkString("x"), NewInt(2)}), "*2\r\n$1\r\nx\r\n:2\r\n"},
		{"set-is-array", NewSet([]Value{NewBulkString("s1")}), "*1\r\n$2\r\ns1\r\n"},
		// CR and LF in an error message are mapped to spaces so they cannot
		// inject extra protocol lines.
		{"error-sanitized", NewError("E\r\nX"), "-E  X\r\n"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := string(ToBytes(tt.in)); got != tt.want {
				t.Errorf("ToBytes(%s) = %q, want %q", tt.name, got, tt.want)
			}
		})
	}
}
