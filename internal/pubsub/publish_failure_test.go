// @tag pubsub
// @tag test
package pubsub

import "testing"

// TestPublishHelpersDoNotUnsubscribeOnFailure pins PUB-024 for the silent
// legacy helpers too (A27): a delivery attempt to a connection that can no
// longer accept frames must not remove the subscription.
func TestPublishHelpersDoNotUnsubscribeOnFailure(t *testing.T) {
	hub := NewHub()
	sub := NewMockClient()
	defer func() { _ = sub.Close() }()

	if !hub.Subscribe(sub, "news") {
		t.Fatal("subscribe failed")
	}
	if _, err := hub.PatternSubscribe(sub, "n*"); err != nil {
		t.Fatal("pattern subscribe failed")
	}
	_ = sub.CloseNow()

	if n := hub.Publish("news", []byte("m")); n != 1 {
		t.Fatalf("Publish receivers = %d, want 1 (the attempt is still counted)", n)
	}
	if hub.ChannelCount("news") != 1 {
		t.Fatalf("ChannelCount = %d, want 1: a write failure must not unsubscribe", hub.ChannelCount("news"))
	}

	if n := hub.PublishToPattern("news", []byte("m")); n != 1 {
		t.Fatalf("PublishToPattern receivers = %d, want 1", n)
	}
	if hub.PatternCount() != 1 {
		t.Fatalf("PatternCount = %d, want 1: a write failure must not unsubscribe", hub.PatternCount())
	}
}
