package pubsub

import (
	"bytes"
	"testing"
)

// Regression tests for B5: one publish's frames for one subscriber must share
// a single RESP snapshot, so a concurrent HELLO cannot tear the encoding
// (first frame as a plain array, next as a push frame).

func TestPublishOrderedUsesPushFramesForRESP3(t *testing.T) {
	hub := NewHub()
	sub := NewMockClient()
	sub.SetResp(3)
	hub.RegisterClient(sub)
	defer func() {
		hub.UnregisterClient(sub)
		_ = sub.Close()
	}()

	if !hub.SubscribeOrdered(sub, "news") {
		t.Fatalf("subscribe failed")
	}
	if n := hub.PublishOrdered(nil, true, "news", []byte("m")); n != 1 {
		t.Fatalf("delivery count = %d, want 1", n)
	}
	sub.WaitOutput()

	data := sub.conn.(*mockConn).data
	if !bytes.Contains(data, []byte(">3\r\n")) {
		t.Fatalf("RESP3 subscriber got %q, want a >3 push frame", data)
	}
}

func TestEnqueueMessageRespEncodesPerGivenVersion(t *testing.T) {
	c := NewMockClient()
	c.SetResp(3)
	defer func() { _ = c.Close() }()

	// Explicit resp=2 on a RESP3 client must still encode the RESP2 shape —
	// this is the building block the per-publish snapshot relies on.
	if !c.EnqueueChannelMessageResp(2, "ch", []byte("m")) {
		t.Fatalf("enqueue failed")
	}
	if !c.EnqueueChannelMessageResp(3, "ch", []byte("m")) {
		t.Fatalf("enqueue failed")
	}
	c.WaitOutput()

	data := c.conn.(*mockConn).data
	if !bytes.Contains(data, []byte("*3\r\n")) {
		t.Fatalf("resp=2 frame = %q, want *3 array", data)
	}
	if !bytes.Contains(data, []byte(">3\r\n")) {
		t.Fatalf("resp=3 frame = %q, want >3 push", data)
	}
}
