// @tag pubsub
// @tag test
package pubsub

import (
	"strings"
	"testing"
)

// TestOutputSnapshotSingleInstant pins G5: CLIENT INFO/LIST takes `omem` and
// `oll` from one locked snapshot, so a line built while a frame is in flight
// always reports oll>=1 when omem>0, and both clear together after the drain.
func TestOutputSnapshotSingleInstant(t *testing.T) {
	conn := newBlockingConn()
	c := NewClient(conn)
	if !c.EnqueueChannelMessageResp(2, "ch", []byte("msg")) {
		t.Fatal("enqueue failed")
	}
	<-conn.started // writer is inside Write: the frame is in flight

	bytes, frames := c.OutputSnapshot()
	if bytes == 0 || frames != 1 {
		t.Fatalf("mid-write snapshot = (%d,%d), want (>0,1)", bytes, frames)
	}
	line := c.InfoString()
	if !strings.Contains(line, " oll=1 ") {
		t.Fatalf("mid-write InfoString has no oll=1: %q", line)
	}
	if !strings.Contains(line, "events=rw") {
		t.Fatalf("mid-write InfoString has no events=rw: %q", line)
	}

	_ = conn.Close()
	c.WaitOutput()
	bytes, frames = c.OutputSnapshot()
	if bytes != 0 || frames != 0 {
		t.Fatalf("drained snapshot = (%d,%d), want (0,0)", bytes, frames)
	}
	_ = c.Close()
}
