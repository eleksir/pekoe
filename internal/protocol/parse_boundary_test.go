// @tag protocol
// @tag benchmark
package protocol

import (
	"bufio"
	"strings"
	"testing"
	"testing/iotest"
)

// TestParseAcrossReadBoundaries feeds a command one byte per underlying read,
// so a line's CR and LF often arrive in separate buffer fills. readLine returns
// a view of the reader buffer only while the byte after the CR is already
// buffered; this pins that invariant against a refill before the caller uses
// the line.
func TestParseAcrossReadBoundaries(t *testing.T) {
	frame := "*3\r\n$7\r\nPUBLISH\r\n$7\r\nchannel\r\n$5\r\nhello\r\n"
	reader := bufio.NewReader(iotest.OneByteReader(strings.NewReader(frame)))

	v, err := Parse(reader)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if v.Kind() != KindArray || len(v.Values()) != 3 {
		t.Fatalf("Parse = %#v, want a 3-element Array", v)
	}
	arr := v.Values()

	want := []string{"PUBLISH", "channel", "hello"}
	for i, w := range want {
		if arr[i].Kind() != KindBulk || string(arr[i].Bytes()) != w {
			t.Fatalf("element %d = %#v, want %q", i, arr[i], w)
		}
	}
}
