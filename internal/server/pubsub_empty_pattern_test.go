// @tag server
// @tag pubsub
package server

import (
	"testing"

	"github.com/eleksir/pekoe/internal/config"
	"github.com/eleksir/pekoe/internal/pubsub"
)

// TestPublishEmptyPatternSendsPmessage pins the wire shape for the empty
// pattern: Redis treats "" as a real pattern, so a publish must emit a pmessage
// frame with an empty pattern, never a direct message frame.
func TestPublishEmptyPatternSendsPmessage(t *testing.T) {
	cfg := &config.Config{Bind: "127.0.0.1", Port: 6379}
	hub := pubsub.NewHub()
	srv := New(cfg, hub)

	// The subscriber is a RESP2 client in pub/sub mode; it cannot publish.
	subConn := newMockServerConn()
	sub := pubsub.NewClient(subConn)
	defer func() { _ = sub.Close() }()
	hub.RegisterClient(sub)
	subWriter := NewClientConnWriter(subConn, sub)
	if err := srv.processCommand(sub, &Command{Args: [][]byte{[]byte("psubscribe"), []byte("")}}, subWriter); err != nil {
		t.Fatalf("psubscribe: %v", err)
	}
	sub.WaitOutput()
	subConn.writer.Reset()

	pubConn := newMockServerConn()
	pub := pubsub.NewClient(pubConn)
	defer func() { _ = pub.Close() }()
	hub.RegisterClient(pub)
	pubWriter := NewClientConnWriter(pubConn, pub)
	if err := srv.processCommand(pub, &Command{Args: [][]byte{[]byte("publish"), []byte(""), []byte("hi")}}, pubWriter); err != nil {
		t.Fatalf("publish: %v", err)
	}
	pub.WaitOutput()
	sub.WaitOutput()

	if got, want := pubConn.writer.String(), ":1\r\n"; got != want {
		t.Fatalf("PUBLISH reply = %q, want %q", got, want)
	}
	want := "*4\r\n$8\r\npmessage\r\n$0\r\n\r\n$0\r\n\r\n$2\r\nhi\r\n"
	if got := subConn.writer.String(); got != want {
		t.Fatalf("PUBLISH with the empty pattern = %q, want %q", got, want)
	}
}
