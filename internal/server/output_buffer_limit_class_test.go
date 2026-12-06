// @tag server
// @tag output-buffer
package server

import (
	"testing"
	"time"

	"github.com/eleksir/pekoe/internal/pubsub"
)

// TestSoftTimerResetsWhileNotPubsub pins D2: Redis runs the output-buffer check
// for every client, so a client that leaves pubsub mode clears its soft-limit
// timer (the normal class limits are 0/0/0). Re-entering pubsub must start a
// fresh grace window rather than close immediately on the stale timer.
func TestSoftTimerResetsWhileNotPubsub(t *testing.T) {
	srv, hub := newClientTestServer(t)
	conn := newBlockingServerConn()
	client := pubsub.NewClient(conn)
	t.Cleanup(func() {
		hub.UnregisterClient(client)
		_ = client.CloseNow()
	})
	hub.RegisterClient(client)

	// A window that has already elapsed makes the stale-timer case
	// deterministic without sleeping.
	client.SetOutputBufferLimits(1<<20, 1000, -time.Nanosecond)

	client.AddSubscription("news")
	if ok := client.EnqueueFrame(make([]byte, 4096)); !ok {
		t.Fatal("first enqueue should succeed")
	}
	waitWriteStarted(t, conn.started)

	// Leave pubsub mode, then let the production sweep run. With the fix the
	// sweep clears the timer for the now-normal client.
	client.RemoveSubscription("news")
	srv.enforceOutputBufferLimits()

	// Re-enter pubsub mode: this must open a new grace window.
	client.AddSubscription("news")
	if ok := client.EnqueueFrame([]byte("x")); !ok {
		t.Fatal("stale soft-limit timer closed the client on re-entering pubsub")
	}
}
