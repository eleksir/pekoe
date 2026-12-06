package server

import (
	"strings"
	"testing"
	"time"

	"github.com/eleksir/pekoe/internal/protocol"
	"github.com/eleksir/pekoe/internal/pubsub"
)

// TestModeSwitchSerializesWithFanout pins the P-c12-1 fix: the RESP version
// switch and its reply enqueue happen under the hub write lock, the same lock
// the ordered fan-out paths hold. A concurrent publish therefore cannot encode
// a frame for the new mode before the HELLO/RESET reply that announces it.
func TestModeSwitchSerializesWithFanout(t *testing.T) {
	srv, hub := newRealHubServer(t)
	conn := newMockServerConn()
	client := pubsub.NewClient(conn)
	defer func() { _ = client.Close() }()

	w := NewClientConnWriter(conn, client)
	w.SetResp(3)
	w.WriteMap([]protocol.Value{protocol.NewBulkString("proto"), protocol.NewInt(3)})
	w.SetPendingResp(3)

	locked := make(chan struct{})
	release := make(chan struct{})
	go func() {
		hub.WithWriteLock(func() {
			close(locked)
			<-release
		})
	}()
	<-locked

	done := make(chan error, 1)
	go func() {
		_, err := srv.finishCommandReply(client, w)
		done <- err
	}()

	select {
	case err := <-done:
		close(release)
		t.Fatalf("mode switch flushed without the hub lock (err=%v); a concurrent publish could encode ahead of it", err)
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	client.WaitOutput()

	if got := client.Resp(); got != 3 {
		t.Fatalf("client resp = %d, want 3 after the switch", got)
	}
	if out := conn.writer.String(); !strings.Contains(out, "%1\r\n$5\r\nproto\r\n:3\r\n") {
		t.Fatalf("switch reply = %q, want the RESP3 map", out)
	}
}
