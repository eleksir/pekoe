// @tag server
// @tag pubsub
package server

import (
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/eleksir/pekoe/internal/config"
	"github.com/eleksir/pekoe/internal/pubsub"
)

func TestPublishSelfReplyBeforeMessage(t *testing.T) {
	cfg := &config.Config{Bind: "127.0.0.1", Port: 6379}
	hub := pubsub.NewHub()
	srv := New(cfg, hub)
	conn := newMockServerConn()
	client := pubsub.NewClient(conn)
	client.SetResp(3)
	hub.RegisterClient(client)
	if !hub.Subscribe(client, "news") {
		t.Fatal("subscribe failed")
	}

	w := NewClientConnWriter(conn, client)
	w.SetResp(3)
	if err := srv.processCommand(client, &Command{Args: [][]byte{[]byte("publish"), []byte("news"), []byte("hi")}}, w); err != nil {
		t.Fatal(err)
	}
	client.WaitOutput()
	out := conn.writer.String()
	if !strings.HasPrefix(out, ":1\r\n") {
		t.Fatalf("self-publish should enqueue the integer reply first: %q", out)
	}
	if !strings.Contains(out, ">3\r\n$7\r\nmessage\r\n$4\r\nnews\r\n$2\r\nhi\r\n") {
		t.Fatalf("self-publish message frame missing/after reply: %q", out)
	}
}

// blockingConn blocks Write until release is closed. started, when non-nil,
// is closed on entry to the first Write so tests can wait for the writer to
// leave the queue deterministically (no polling of PendingOutput).
type blockingConn struct {
	release   chan struct{}
	started   chan struct{}
	startOnce sync.Once
	mu        sync.Mutex
	written   []byte
}

func (b *blockingConn) Read([]byte) (int, error) { return 0, net.ErrClosed }
func (b *blockingConn) Write(p []byte) (int, error) {
	if b.started != nil {
		b.startOnce.Do(func() { close(b.started) })
	}
	<-b.release
	b.mu.Lock()
	b.written = append(b.written, p...)
	b.mu.Unlock()
	return len(p), nil
}
func (b *blockingConn) Close() error                     { return nil }
func (b *blockingConn) LocalAddr() net.Addr              { return &mockAddr{"127.0.0.1:6379"} }
func (b *blockingConn) RemoteAddr() net.Addr             { return &mockAddr{"127.0.0.1:1"} }
func (b *blockingConn) SetDeadline(time.Time) error      { return nil }
func (b *blockingConn) SetReadDeadline(time.Time) error  { return nil }
func (b *blockingConn) SetWriteDeadline(time.Time) error { return nil }

func TestPublishDoesNotBlockOnSlowSubscriber(t *testing.T) {
	hub := pubsub.NewHub()
	conn := &blockingConn{release: make(chan struct{})}
	client := pubsub.NewClient(conn)
	hub.RegisterClient(client)
	if !hub.Subscribe(client, "slow") {
		t.Fatal("subscribe failed")
	}

	done := make(chan int, 1)
	go func() { done <- hub.Publish("slow", []byte("msg")) }()
	select {
	case n := <-done:
		if n != 1 {
			t.Fatalf("Publish receivers = %d, want 1", n)
		}
	case <-time.After(100 * time.Millisecond):
		t.Fatal("Publish blocked on a slow subscriber")
	}
	close(conn.release)
	client.WaitOutput()
}
