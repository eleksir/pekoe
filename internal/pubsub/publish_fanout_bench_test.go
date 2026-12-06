// @tag pubsub
// @tag benchmark
package pubsub

import (
	"strconv"
	"testing"
)

// BenchmarkPublishOrderedFanout measures the full ordered publish path — hub
// lock, delivery snapshot, per-subscriber RESP encoding and enqueue — for a
// channel with a fixed number of direct subscribers.
func BenchmarkPublishOrderedFanout(b *testing.B) {
	for _, subscribers := range []int{1, 10, 100} {
		b.Run("subs="+strconv.Itoa(subscribers), func(b *testing.B) {
			hub := NewHub()
			clients := make([]*Client, 0, subscribers)
			for i := 0; i < subscribers; i++ {
				c := NewClient(discardConn{})
				b.Cleanup(func() { _ = c.Close() })
				hub.RegisterClient(c)
				hub.Subscribe(c, "news")
				clients = append(clients, c)
			}

			msg := []byte("hello world")
			b.ReportAllocs()
			// Drain periodically so the queues stay bounded; one drain per 256
			// publishes is negligible against the measured work.
			i := 0
			for b.Loop() {
				hub.PublishOrdered(nil, true, "news", msg)
				i++
				if i%256 == 0 {
					for _, c := range clients {
						c.WaitOutput()
					}
				}
			}
		})
	}
}

// BenchmarkPublishOrderedPatternFanout measures the ordered publish path for
// pattern subscribers that all match the published channel: one glob match
// per distinct pattern, then one "pmessage" frame per subscriber.
func BenchmarkPublishOrderedPatternFanout(b *testing.B) {
	for _, subscribers := range []int{1, 10, 100} {
		b.Run("subs="+strconv.Itoa(subscribers), func(b *testing.B) {
			hub := NewHub()
			clients := make([]*Client, 0, subscribers)
			for i := 0; i < subscribers; i++ {
				c := NewClient(discardConn{})
				b.Cleanup(func() { _ = c.Close() })
				hub.RegisterClient(c)
				if _, err := hub.PatternSubscribe(c, "news*"); err != nil {
					b.Fatalf("PatternSubscribe: %v", err)
				}
				clients = append(clients, c)
			}

			msg := []byte("hello world")
			b.ReportAllocs()
			i := 0
			for b.Loop() {
				hub.PublishOrdered(nil, true, "news", msg)
				i++
				if i%256 == 0 {
					for _, c := range clients {
						c.WaitOutput()
					}
				}
			}
		})
	}
}

// BenchmarkPublishOrderedPatternScan measures the glob cost of scanning many
// distinct patterns that do not match the published channel: no frame is
// encoded, so this isolates the per-pattern glob matcher.
func BenchmarkPublishOrderedPatternScan(b *testing.B) {
	for _, patterns := range []int{10, 100} {
		b.Run("patterns="+strconv.Itoa(patterns), func(b *testing.B) {
			hub := NewHub()
			clients := make([]*Client, 0, patterns)
			for i := 0; i < patterns; i++ {
				c := NewClient(discardConn{})
				b.Cleanup(func() { _ = c.Close() })
				hub.RegisterClient(c)
				if _, err := hub.PatternSubscribe(c, "unmatched*"+strconv.Itoa(i)); err != nil {
					b.Fatalf("PatternSubscribe: %v", err)
				}
				clients = append(clients, c)
			}

			msg := []byte("hello world")
			b.ReportAllocs()
			i := 0
			for b.Loop() {
				hub.PublishOrdered(nil, true, "news", msg)
				i++
				if i%256 == 0 {
					for _, c := range clients {
						c.WaitOutput()
					}
				}
			}
		})
	}
}
