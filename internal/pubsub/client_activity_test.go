// @tag pubsub
package pubsub

import (
	"testing"
	"time"
)

// TestWriteRefreshesLastActive covers CLIENT-008: a write that sends pending
// output refreshes the activity timestamp used for CLIENT LIST/INFO `idle`.
func TestWriteRefreshesLastActive(t *testing.T) {
	client := NewClient(&mockConn{})
	defer func() { _ = client.Close() }()

	// Ensure a measurable gap between creation and the write.
	time.Sleep(2 * time.Millisecond)
	before := client.LastActive()

	if !client.EnqueueFrame([]byte("+PONG\r\n")) {
		t.Fatal("EnqueueFrame failed")
	}
	client.WaitOutput()

	if after := client.LastActive(); !after.After(before) {
		t.Fatalf("last active not refreshed by write: before=%v after=%v", before, after)
	}
}
