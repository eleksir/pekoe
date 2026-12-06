package pubsub

import (
	"testing"
	"time"
)

// Regression test for B1: Close() must return even when the writer is parked
// inside conn.Write on a stalled reader. The old Close waited for writerDone
// BEFORE closing the socket, so the two waited on each other forever, and
// CloseNow could not rescue because it blocks in closeOnce.Do behind Close's
// stuck body.
func TestClientCloseReturnsBehindBlockedWrite(t *testing.T) {
	old := closeDrainGrace
	closeDrainGrace = 50 * time.Millisecond
	t.Cleanup(func() { closeDrainGrace = old })

	conn := newBlockingConn()
	c := NewClient(conn)
	if !c.EnqueueFrame([]byte("frame")) {
		t.Fatalf("enqueue failed")
	}
	waitWriteStarted(t, conn.started) // writer is parked inside conn.Write

	done := make(chan struct{})
	go func() { _ = c.Close(); close(done) }()

	// Close must not return instantly (a stuck writer can only be released
	// via the grace path), and must return once the grace expires.
	select {
	case <-done:
		t.Fatalf("Close returned before the grace could have expired; expected it to wait")
	case <-time.After(closeDrainGrace / 2):
		// Expected: still waiting out the drain window.
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Close still hung after the drain grace")
	}

	// The trailing unconditional close is idempotent; the writer must be gone.
	select {
	case <-c.writerDone:
	default:
		t.Fatal("writer goroutine still running after Close returned")
	}
}

// A healthy client must still drain: Close waits out the grace only when the
// writer is stuck, and returns as soon as the queue empties.
func TestClientCloseDrainsHealthyQueue(t *testing.T) {
	old := closeDrainGrace
	closeDrainGrace = 2 * time.Second
	t.Cleanup(func() { closeDrainGrace = old })

	c := NewClient(NewMockClient().conn)
	if !c.EnqueueFrame([]byte("+OK\r\n")) {
		t.Fatalf("enqueue failed")
	}

	done := make(chan struct{})
	go func() { _ = c.Close(); close(done) }()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Close did not return promptly for a healthy connection")
	}
}
