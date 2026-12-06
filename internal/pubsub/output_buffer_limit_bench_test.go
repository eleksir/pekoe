// @tag pubsub
// @tag output-buffer
package pubsub

import (
	"io"
	"net"
	"testing"
	"time"
)

// discardConn is a net.Conn whose Write discards bytes immediately, so the
// writer goroutine drains the outbound queue without blocking. It exists to
// give the enqueue benchmark a realistic, bounded workload.
type discardConn struct{}

func (discardConn) Read([]byte) (int, error)         { return 0, io.EOF }
func (discardConn) Write(p []byte) (int, error)      { return len(p), nil }
func (discardConn) Close() error                     { return nil }
func (discardConn) LocalAddr() net.Addr              { return nil }
func (discardConn) RemoteAddr() net.Addr             { return nil }
func (discardConn) SetDeadline(time.Time) error      { return nil }
func (discardConn) SetReadDeadline(time.Time) error  { return nil }
func (discardConn) SetWriteDeadline(time.Time) error { return nil }

// BenchmarkEnqueueFramePubsub measures the per-frame enqueue cost for a pub/sub
// client, including the output-buffer limit check added for PUB-025.
func BenchmarkEnqueueFramePubsub(b *testing.B) {
	c := NewClient(discardConn{})
	defer func() { _ = c.Close() }()
	c.AddSubscription("news")

	frame := []byte("$3\r\nfoo\r\n")

	// Bound the queue so the benchmark measures the enqueue path, not an
	// unbounded producer/consumer gap (which would trip the hard limit).
	const drainEvery = 1024

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if !c.EnqueueFrame(frame) {
			b.Fatal("enqueue failed")
		}
		if i%drainEvery == 0 {
			c.WaitOutput()
		}
	}
}
