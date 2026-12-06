package pubsub

import (
	"strconv"
	"testing"
)

// Regression tests for B6: UnregisterClient must remove the client from every
// channel/pattern registry atomically with the unregistration, and the Ordered
// ops must refuse an unregistered client — otherwise a CLIENT KILL racing an
// in-flight SUBSCRIBE leaves a dead client registered in subs and the
// introspection counts overcount until the victim's own cleanup runs.
func TestUnregisterClientDropsAllSubscriptions(t *testing.T) {
	hub := NewHub()
	c := NewMockClient()
	hub.RegisterClient(c)

	if !hub.SubscribeOrdered(c, "news") || !hub.SubscribeOrdered(c, "sport") {
		t.Fatalf("subscribe failed")
	}
	if !hub.PatternSubscribeOrdered(c, "news.*") {
		t.Fatalf("psubscribe failed")
	}

	hub.UnregisterClient(c)

	if len(hub.subs) != 0 {
		t.Fatalf("subs after unregister = %v, want empty", hub.subs)
	}
	if len(hub.patterns) != 0 {
		t.Fatalf("patterns after unregister = %v, want empty", hub.patterns)
	}
	if chans := c.GetChannels(); len(chans) != 0 {
		t.Fatalf("client channels after unregister = %v, want empty", chans)
	}
	if pats := c.GetPatterns(); len(pats) != 0 {
		t.Fatalf("client patterns after unregister = %v, want empty", pats)
	}
}

func TestOrderedOpsRefuseUnregisteredClient(t *testing.T) {
	hub := NewHub()
	c := NewMockClient()
	defer func() { _ = c.Close() }() // never registered

	if hub.SubscribeOrdered(c, "news") {
		t.Fatal("SubscribeOrdered accepted an unregistered client")
	}
	if hub.UnsubscribeOrdered(c, "news") {
		t.Fatal("UnsubscribeOrdered accepted an unregistered client")
	}
	if hub.PatternSubscribeOrdered(c, "p") {
		t.Fatal("PatternSubscribeOrdered accepted an unregistered client")
	}
	if hub.PatternUnsubscribeOrdered(c, "p") {
		t.Fatal("PatternUnsubscribeOrdered accepted an unregistered client")
	}
	if len(c.conn.(*mockConn).data) != 0 {
		t.Fatalf("unregistered client received frames: %q", c.conn.(*mockConn).data)
	}
}

func TestSubscribeAfterUnregisterLeavesNoStaleEntry(t *testing.T) {
	hub := NewHub()
	c := NewMockClient()
	hub.RegisterClient(c)
	if !hub.SubscribeOrdered(c, "old") {
		t.Fatalf("initial subscribe failed")
	}

	hub.UnregisterClient(c)

	// The victim's SUBSCRIBE linearizes after its own KILL: refused, and the
	// publish count stays at zero instead of counting a dead client.
	if hub.SubscribeOrdered(c, "new") {
		t.Fatal("SubscribeOrdered re-subscribed an unregistered client")
	}
	if n := hub.PublishOrdered(nil, true, "new", []byte("m")); n != 0 {
		t.Fatalf("PublishOrdered after kill-counted subscribe = %d, want 0", n)
	}
	if len(hub.subs) != 0 {
		t.Fatalf("subs = %v, want empty", hub.subs)
	}
}

// TestUnregisterClientReleasesOrderTail pins the bounded-retention fix: the
// in-place removal must not leave the dead *Client reachable from the backing
// array's vacated tail slot.
func TestUnregisterClientReleasesOrderTail(t *testing.T) {
	hub := NewHub()
	a, b := NewMockClient(), NewMockClient()
	defer func() { _ = a.Close() }()
	defer func() { _ = b.Close() }()
	hub.RegisterClient(a)
	hub.RegisterClient(b)

	hub.UnregisterClient(a)

	if len(hub.clientOrder) != 1 || hub.clientOrder[0] != b {
		t.Fatalf("clientOrder = %v, want [b]", hub.clientOrder)
	}
	if cap(hub.clientOrder) > len(hub.clientOrder) {
		tail := hub.clientOrder[:cap(hub.clientOrder)][len(hub.clientOrder)]
		if tail != nil {
			t.Fatalf("tail slot retains a dead client: %p", tail)
		}
	}
}

// Regression test for C12-3: teardown walks the client's own subscriptions, so
// unrelated channels/patterns owned by other clients are untouched.
const teardownUnrelated = 500

func TestUnregisterClientOnlyTouchesOwnSubscriptions(t *testing.T) {
	hub, victim := teardownFixture(t)
	hub.UnregisterClient(victim)
	assertVictimSubscriptionsRemoved(t, hub, victim)
	assertUnrelatedSubscriptionsIntact(t, hub)
}

// teardownFixture registers a victim with two channels and one pattern beside
// another client that owns teardownUnrelated unrelated channels.
func teardownFixture(t *testing.T) (*Hub, *Client) {
	t.Helper()
	hub := NewHub()
	victim, other := NewMockClient(), NewMockClient()
	t.Cleanup(func() { _ = victim.Close() })
	t.Cleanup(func() { _ = other.Close() })
	hub.RegisterClient(victim)
	hub.RegisterClient(other)
	for i := 0; i < teardownUnrelated; i++ {
		hub.Subscribe(other, "other-"+strconv.Itoa(i))
	}
	if !hub.Subscribe(victim, "v1") || !hub.Subscribe(victim, "v2") {
		t.Fatalf("victim subscribe failed")
	}
	if ok, err := hub.PatternSubscribe(victim, "v*"); !ok || err != nil {
		t.Fatalf("victim psubscribe failed: %v", err)
	}
	return hub, victim
}

func assertVictimSubscriptionsRemoved(t *testing.T, hub *Hub, victim *Client) {
	t.Helper()
	if hub.ChannelCount("v1") != 0 || hub.ChannelCount("v2") != 0 || hub.PatternCount() != 0 {
		t.Fatalf("victim subscriptions survived teardown")
	}
	if len(victim.GetChannels()) != 0 || len(victim.GetPatterns()) != 0 {
		t.Fatalf("victim's own sets were not cleared")
	}
}

func assertUnrelatedSubscriptionsIntact(t *testing.T, hub *Hub) {
	t.Helper()
	if hub.ChannelCount("other-0") != 1 || hub.ChannelCount("other-"+strconv.Itoa(teardownUnrelated-1)) != 1 {
		t.Fatalf("unrelated channels were touched")
	}
	if got := len(hub.subs); got != teardownUnrelated {
		t.Fatalf("subs entries = %d, want %d", got, teardownUnrelated)
	}
}

// BenchmarkUnregisterClientUnrelatedChannels documents C12-3: teardown cost is
// independent of unrelated hub channels.
func BenchmarkUnregisterClientUnrelatedChannels(b *testing.B) {
	for _, n := range []int{0, 1000, 100000} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			hub := NewHub()
			target, other := NewMockClient(), NewMockClient()
			defer func() { _ = target.Close() }()
			defer func() { _ = other.Close() }()
			hub.RegisterClient(other)
			for i := 0; i < n; i++ {
				hub.Subscribe(other, "ch-"+strconv.Itoa(i))
			}
			hub.RegisterClient(target)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				hub.UnregisterClient(target)
				hub.RegisterClient(target)
			}
		})
	}
}
