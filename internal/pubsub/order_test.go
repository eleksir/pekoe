// @tag pubsub
// @tag ordering
// @tag test
package pubsub

import (
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// parseRESP2Frames splits a raw RESP2 byte stream into frames. Each frame is a
// slice of rendered elements: arrays become their elements, integers render as
// ":n", simple strings as "+s". It fails the test on truncated or malformed
// data instead of guessing.
//
// nolint: cyclop
func parseRESP2Frames(t *testing.T, data []byte) [][]string {
	t.Helper()
	var frames [][]string
	pos := 0
	nextLine := func() string {
		end := strings.Index(string(data[pos:]), "\r\n")
		if end < 0 {
			t.Fatalf("truncated RESP stream at %d: %q", pos, data[pos:])
		}
		line := string(data[pos : pos+end])
		pos += end + 2
		return line
	}
	for pos < len(data) {
		head := nextLine()
		switch head[0] {
		case '*':
			n, err := strconv.Atoi(head[1:])
			if err != nil {
				t.Fatalf("bad array header %q", head)
			}
			frame := make([]string, 0, n)
			for i := 0; i < n; i++ {
				bulk := nextLine()
				if bulk[0] != '$' {
					frame = append(frame, bulk)
					continue
				}
				len2, err := strconv.Atoi(bulk[1:])
				if err != nil {
					t.Fatalf("bad bulk header %q", bulk)
				}
				if pos+len2+2 > len(data) {
					t.Fatalf("truncated bulk payload")
				}
				frame = append(frame, string(data[pos:pos+len2]))
				pos += len2 + 2
			}
			frames = append(frames, frame)
		case ':':
			frames = append(frames, []string{head})
		case '+':
			frames = append(frames, []string{head})
		default:
			t.Fatalf("unexpected frame type %q", head)
		}
	}
	return frames
}

// TestSubscribeOrderedAcksFirst pins the atomic subscribe step: the ack frame
// is enqueued together with the registry mutation, so the subscriber's first
// frame is its ack, never a message for the new subscription.
func TestSubscribeOrderedAcksFirst(t *testing.T) {
	hub := NewHub()
	sub := NewMockClient()
	hub.RegisterClient(sub) // Ordered ops require a registered client (B6 guard)
	defer func() {
		hub.UnregisterClient(sub)
		_ = sub.Close()
	}()

	if hub.SubscribeOrdered(sub, "news") != true {
		t.Fatal("SubscribeOrdered reported no new subscription")
	}
	sub.WaitOutput()

	frames := parseRESP2Frames(t, sub.conn.(*mockConn).data)
	if len(frames) != 1 {
		t.Fatalf("got %d frames before any publish, want exactly the ack", len(frames))
	}
	f := frames[0]
	if len(f) != 3 || f[0] != "subscribe" || f[1] != "news" || f[2] != ":1" {
		t.Fatalf("first frame = %v, want [subscribe news :1]", f)
	}
}

// TestSubscribeOrderedAckPrecedesMessages is the stress form of the atomic
// subscribe step: a publisher floods the channel while the client subscribes;
// no message frame may precede the client's ack.
func TestSubscribeOrderedAckPrecedesMessages(t *testing.T) {
	hub := NewHub()
	flood := NewMockClient()
	hub.RegisterClient(flood)
	defer func() {
		hub.UnregisterClient(flood)
		_ = flood.Close()
	}()
	sub := NewMockClient()
	hub.RegisterClient(sub)
	defer func() {
		hub.UnregisterClient(sub)
		_ = sub.Close()
	}()

	if !hub.Subscribe(flood, "news") {
		t.Fatal("flood subscribe failed")
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			hub.PublishOrdered(flood, true, "news", []byte(fmt.Sprintf("m%d", i)))
		}
	}()

	hub.SubscribeOrdered(sub, "news")
	sub.WaitOutput()
	close(stop)
	wg.Wait()
	sub.WaitOutput()

	conn := sub.conn.(*mockConn)
	frames := parseRESP2Frames(t, conn.data)
	if len(frames) == 0 {
		t.Fatal("no frames received")
	}
	if frames[0][0] != "subscribe" {
		t.Fatalf("first frame = %v, want the subscribe ack", frames[0])
	}
}

// TestUnsubscribeOrderedAckLast pins the atomic unsubscribe step: after
// UnsubscribeOrdered returns, no message for that subscription is enqueued
// after the ack, even while publishes are in flight.
//
// nolint: cyclop
func TestUnsubscribeOrderedAckLast(t *testing.T) {
	hub := NewHub()
	flood := NewMockClient()
	hub.RegisterClient(flood)
	defer func() {
		hub.UnregisterClient(flood)
		_ = flood.Close()
	}()
	sub := NewMockClient()
	hub.RegisterClient(sub)
	defer func() {
		hub.UnregisterClient(sub)
		_ = sub.Close()
	}()

	if !hub.Subscribe(flood, "news") || !hub.Subscribe(sub, "news") {
		t.Fatal("subscribe failed")
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			hub.PublishOrdered(flood, true, "news", []byte(fmt.Sprintf("m%d", i)))
		}
	}()

	time.Sleep(2 * time.Millisecond) // let some messages reach the subscriber
	hub.UnsubscribeOrdered(sub, "news")
	sub.WaitOutput()
	close(stop)
	wg.Wait()
	sub.WaitOutput()

	conn := sub.conn.(*mockConn)
	frames := parseRESP2Frames(t, conn.data)
	if len(frames) == 0 {
		t.Fatal("no frames received")
	}
	last := frames[len(frames)-1]
	if last[0] != "unsubscribe" {
		t.Fatalf("last frame = %v, want the unsubscribe ack", last)
	}
	for _, f := range frames[:len(frames)-1] {
		if f[0] == "message" && f[1] == "news" {
			continue
		}
		t.Fatalf("unexpected frame between messages and the ack: %v", f)
	}
}

// TestPublishOrderedContiguousPerSubscriber pins per-publish contiguity: with
// concurrent publishers, one publish's message frame is immediately followed
// by its own pmessage frame for the same subscriber (direct before pattern).
func TestPublishOrderedContiguousPerSubscriber(t *testing.T) {
	hub := NewHub()
	sub := NewMockClient()
	defer func() { _ = sub.Close() }()

	if !hub.Subscribe(sub, "news") {
		t.Fatal("direct subscribe failed")
	}
	if _, err := hub.PatternSubscribe(sub, "n*"); err != nil {
		t.Fatal("pattern subscribe failed")
	}

	const publishers = 4
	const each = 50
	var wg sync.WaitGroup
	for p := 0; p < publishers; p++ {
		wg.Add(1)
		go func(p int) {
			defer wg.Done()
			pub := NewMockClient()
			defer func() { _ = pub.Close() }()
			for i := 0; i < each; i++ {
				hub.PublishOrdered(pub, true, "news", []byte(fmt.Sprintf("p%d-%d", p, i)))
			}
		}(p)
	}
	wg.Wait()
	sub.WaitOutput()

	frames := parseRESP2Frames(t, sub.conn.(*mockConn).data)
	want := publishers * each * 2 // message + pmessage per publish
	if len(frames) != want {
		t.Fatalf("got %d frames, want %d", len(frames), want)
	}
	for i := 0; i < len(frames); i += 2 {
		msg, pmsg := frames[i], frames[i+1]
		if msg[0] != "message" {
			t.Fatalf("frame %d = %v, want a message frame", i, msg)
		}
		if pmsg[0] != "pmessage" {
			t.Fatalf("frame %d = %v, want the pmessage of the same publish", i+1, pmsg)
		}
		if msg[2] != pmsg[3] {
			t.Fatalf("publish frames interleaved: message payload %q not followed by its own pmessage (%q)", msg[2], pmsg[3])
		}
	}
}

// TestPublishOrderedReplyBeforeOwnPush pins PUB-020 on the ordered path: the
// publisher's ":n" reply is enqueued before any of its own push frames.
func TestPublishOrderedReplyBeforeOwnPush(t *testing.T) {
	hub := NewHub()
	pub := NewMockClient()
	defer func() { _ = pub.Close() }()

	if !hub.Subscribe(pub, "news") {
		t.Fatal("subscribe failed")
	}
	if _, err := hub.PatternSubscribe(pub, "n*"); err != nil {
		t.Fatal("pattern subscribe failed")
	}

	n := hub.PublishOrdered(pub, false, "news", []byte("m"))
	if n != 2 {
		t.Fatalf("PublishOrdered count = %d, want 2 (direct + pattern)", n)
	}
	pub.WaitOutput()

	frames := parseRESP2Frames(t, pub.conn.(*mockConn).data)
	if len(frames) != 3 {
		t.Fatalf("got %d frames, want [reply, message, pmessage]", len(frames))
	}
	if frames[0][0] != ":2" {
		t.Fatalf("first frame = %v, want the :2 reply", frames[0])
	}
	if frames[1][0] != "message" || frames[2][0] != "pmessage" {
		t.Fatalf("own push frames = %v, %v", frames[1], frames[2])
	}
}

// TestPublishOrderedSuppressesReply pins the CLIENT REPLY OFF/SKIP behaviour:
// a suppressed publisher still fans out deliveries but gets no ":n" reply.
func TestPublishOrderedSuppressesReply(t *testing.T) {
	hub := NewHub()
	sub := NewMockClient()
	defer func() { _ = sub.Close() }()
	pub := NewMockClient()
	defer func() { _ = pub.Close() }()

	if !hub.Subscribe(sub, "news") {
		t.Fatal("subscribe failed")
	}

	n := hub.PublishOrdered(pub, true, "news", []byte("m"))
	if n != 1 {
		t.Fatalf("PublishOrdered count = %d, want 1", n)
	}
	pub.WaitOutput()
	sub.WaitOutput()

	if len(pub.conn.(*mockConn).data) != 0 {
		t.Fatalf("suppressed publisher received %q", pub.conn.(*mockConn).data)
	}
	if len(parseRESP2Frames(t, sub.conn.(*mockConn).data)) != 1 {
		t.Fatal("subscriber missed the delivery")
	}
}

// TestPublishOrderedKeepsFailedClient pins PUB-024 on the ordered path: an
// enqueue failure (closed connection) does not unsubscribe the client.
func TestPublishOrderedKeepsFailedClient(t *testing.T) {
	hub := NewHub()
	sub := NewMockClient()
	defer func() { _ = sub.Close() }()

	if !hub.Subscribe(sub, "news") {
		t.Fatal("subscribe failed")
	}
	_ = sub.CloseNow()

	hub.PublishOrdered(NewMockClient(), true, "news", []byte("m"))
	if hub.ChannelCount("news") != 1 {
		t.Fatalf("ChannelCount = %d, want 1: a write failure must not unsubscribe (PUB-024)", hub.ChannelCount("news"))
	}
}
