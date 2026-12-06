// @tag protocol
// @tag benchmark
package protocol

import (
	"bufio"
	"bytes"
	"testing"
)

// BenchmarkParsePublishCommand measures the RESP read path for a typical
// PUBLISH command: one array count line plus three bulk elements. The reader
// and source are rewound between iterations so only parsing is measured.
func BenchmarkParsePublishCommand(b *testing.B) {
	frame := []byte("*3\r\n$7\r\nPUBLISH\r\n$7\r\nchannel\r\n$5\r\nhello\r\n")
	src := bytes.NewReader(frame)
	reader := bufio.NewReader(src)

	b.ReportAllocs()
	b.SetBytes(int64(len(frame)))
	for b.Loop() {
		src.Reset(frame)
		reader.Reset(src)
		if _, err := Parse(reader); err != nil {
			b.Fatalf("Parse: %v", err)
		}
	}
}

// BenchmarkMakeMultiBulkMessage measures encoding one RESP2 pub/sub "message"
// frame (`*3` followed by three bulks), the per-subscriber cost on the publish
// path.
func BenchmarkMakeMultiBulkMessage(b *testing.B) {
	msg := []byte("hello world")
	values := []Value{NewBulkString("message"), NewBulkString("news"), NewBulk(msg)}

	b.ReportAllocs()
	for b.Loop() {
		_ = MakeMultiBulk(values)
	}
}

// BenchmarkMakePushMessage measures the RESP3 push encoding of the same
// three-element pub/sub message.
func BenchmarkMakePushMessage(b *testing.B) {
	msg := []byte("hello world")
	values := []Value{NewBulkString("message"), NewBulkString("news"), NewBulk(msg)}

	b.ReportAllocs()
	for b.Loop() {
		_ = MakePush(values)
	}
}
