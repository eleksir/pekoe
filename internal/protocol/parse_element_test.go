package protocol

import (
	"bufio"
	"bytes"
	"testing"
)

// Regression tests for B2: multibulk elements must be bulk strings only. C
// rejects any other element type byte immediately (networking.c:3381-3384),
// so nested '*' cannot drive parser recursion and a truncated element cannot
// stall the parse waiting for bytes that never come.
func TestParseElementRejectsNestedArray(t *testing.T) {
	r := bufio.NewReader(bytes.NewReader([]byte("*1\r\n*1\r\n$3\r\nfoo\r\n")))
	_, err := Parse(r)
	perr, ok := err.(ProtocolError)
	if !ok || perr.Reason != "expected '$', got '*'" {
		t.Fatalf("nested multibulk err = %v, want ProtocolError expected '$', got '*'", err)
	}
}

func TestParseElementRejectsTruncatedNestedArray(t *testing.T) {
	// Truncated after the nested header: must error immediately, not return
	// io.EOF (which the caller would treat as "wait for more data").
	r := bufio.NewReader(bytes.NewReader([]byte("*1\r\n*1\r\n")))
	_, err := Parse(r)
	perr, ok := err.(ProtocolError)
	if !ok || perr.Reason != "expected '$', got '*'" {
		t.Fatalf("truncated nested err = %v, want ProtocolError expected '$', got '*'", err)
	}
}

func TestParseElementRejectsNonBulkTypes(t *testing.T) {
	cases := map[string]string{
		"*1\r\n:5\r\n":  "expected '$', got ':'",
		"*1\r\n+OK\r\n": "expected '$', got '+'",
		"*1\r\n-x\r\n":  "expected '$', got '-'",
	}
	for in, want := range cases {
		_, err := Parse(bufio.NewReader(bytes.NewReader([]byte(in))))
		perr, ok := err.(ProtocolError)
		if !ok || perr.Reason != want {
			t.Errorf("Parse(%q) err = %v, want %q", in, err, want)
		}
	}
}

func TestParseElementEmptyLineReportsCR(t *testing.T) {
	// The byte under the type check is the '\r' itself.
	_, err := Parse(bufio.NewReader(bytes.NewReader([]byte("*1\r\n\r\n"))))
	perr, ok := err.(ProtocolError)
	if !ok || perr.Reason != "expected '$', got '\r'" {
		t.Fatalf("empty element err = %v, want expected '$', got '\\r'", err)
	}
}

func TestParseElementAcceptsBulk(t *testing.T) {
	v, err := Parse(bufio.NewReader(bytes.NewReader([]byte("*2\r\n$3\r\nfoo\r\n$3\r\nbar\r\n"))))
	if err != nil {
		t.Fatalf("bulk elements err = %v", err)
	}
	if v.Kind() != KindArray || len(v.Values()) != 2 {
		t.Fatalf("parsed = %#v, want [foo bar]", v)
	}
	arr := v.Values()
	if arr[0].Kind() != KindBulk || arr[1].Kind() != KindBulk ||
		string(arr[0].Bytes()) != "foo" || string(arr[1].Bytes()) != "bar" {
		t.Fatalf("parsed = %#v, want [foo bar]", v)
	}
}

// Regression tests for C8-K6: a null bulk element is a negative bulk length and
// C rejects it at the element (networking.c:3386-3394). It must not be deferred
// until the rest of the array has been parsed (which would let an incomplete
// tail wait, or replace the error with a later element-type error).
func TestParseElementRejectsNullBulkImmediately(t *testing.T) {
	cases := []string{
		"*2\r\n$-1\r\n",              // incomplete array: error, do not wait/EOF
		"*2\r\n$-1\r\n+PING\r\n",     // the null element wins over the later '+' element
		"*2\r\n$-1\r\n$3\r\nfoo\r\n", // a complete array still errors
	}
	for _, in := range cases {
		_, err := Parse(bufio.NewReader(bytes.NewReader([]byte(in))))
		perr, ok := err.(ProtocolError)
		if !ok || perr.Reason != "invalid bulk length" {
			t.Errorf("Parse(%q) err = %v, want ProtocolError invalid bulk length", in, err)
		}
	}
}

// A top-level null bulk is not a command array; it keeps the G3/R202 non-array
// substitute (`expected '*'`) and is not the element-level rejection.
func TestParseTopLevelNullBulkStaysSubstitute(t *testing.T) {
	_, err := Parse(bufio.NewReader(bytes.NewReader([]byte("$-1\r\n"))))
	perr, ok := err.(ProtocolError)
	if !ok || perr.Reason != "expected '*'" {
		t.Fatalf("top-level $-1 err = %v, want ProtocolError expected '*'", err)
	}
}

// Regression test for C12-1: a non-ASCII element type byte is rendered as the
// single raw byte, like C's %c (networking.c:3630-3634), not as a UTF-8 rune.
func TestParseElementHighBitByteIsRawByte(t *testing.T) {
	for _, b := range []byte{0x80, 0xff} {
		in := append([]byte("*1\r\n"), b, '\r', '\n')
		_, err := Parse(bufio.NewReader(bytes.NewReader(in)))
		perr, ok := err.(ProtocolError)
		want := "expected '$', got '" + string([]byte{b}) + "'"
		if !ok || perr.Reason != want {
			t.Errorf("byte %#x reason = %v, want %q", b, err, want)
		}
	}
}
