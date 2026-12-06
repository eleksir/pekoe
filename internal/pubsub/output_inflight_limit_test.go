// @tag pubsub
// @tag output-buffer
package pubsub

import (
	"testing"
	"time"
)

// TestCheckOutputBufferLimitIncludesInFlightFrame pins C2: the soft/hard limit
// accounting must include the frame the writer is currently sending. C keeps the
// in-flight reply block in c->reply, so a stalled writer stays over the soft
// limit for the whole grace window (networking.c:5244-5270,5376-5379).
func TestCheckOutputBufferLimitIncludesInFlightFrame(t *testing.T) {
	conn := newBlockingConn()
	client := NewClient(conn)
	t.Cleanup(func() { _ = client.CloseNow() })

	client.AddSubscription("news")
	// The single 4 KiB frame is far over the soft limit but far under hard.
	client.SetOutputBufferLimits(1<<20, 1000, 10*time.Millisecond)

	if !client.EnqueueFrame(make([]byte, 4096)) {
		t.Fatal("enqueue failed")
	}
	select {
	case <-conn.started:
	case <-time.After(time.Second):
		t.Fatal("writer never entered Write")
	}

	// Property: the frame is dequeued and mid-write, so it must still count as
	// pending output.
	if got := client.PendingOutput(); got < 4096 {
		t.Fatalf("pending output = %d while the frame is mid-write, want >= 4096", got)
	}

	if client.CheckOutputBufferLimit(time.Now()) {
		t.Fatal("soft limit closed before the grace window elapsed")
	}
	if !client.CheckOutputBufferLimit(time.Now().Add(time.Second)) {
		t.Fatal("soft limit not reached while the 4 KiB frame is stuck mid-write")
	}
}
