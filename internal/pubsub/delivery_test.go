// @tag pubsub
// @tag test
package pubsub

import "testing"

// TestCollectDeliveriesEmptyPattern is the regression test for the empty
// pattern being a real pattern, not the direct-subscription sentinel.
func TestCollectDeliveriesEmptyPattern(t *testing.T) {
	hub := NewHub()
	client := NewMockClient()
	defer func() { _ = client.Close() }()

	if _, err := hub.PatternSubscribe(client, ""); err != nil {
		t.Fatalf("PatternSubscribe: %v", err)
	}

	deliveries := hub.CollectDeliveries("")
	if len(deliveries) != 1 {
		t.Fatalf("CollectDeliveries(\"\") returned %d deliveries, want 1", len(deliveries))
	}
	d := deliveries[0]
	if !d.ViaPattern {
		t.Fatalf("empty-pattern delivery is not marked as a pattern delivery: %+v", d)
	}
	if d.Pattern != "" || d.Client != client {
		t.Fatalf("unexpected empty-pattern delivery: %+v", d)
	}
}

// TestCollectDeliveriesMarksDirectSubscription pins the direct-delivery marker.
func TestCollectDeliveriesMarksDirectSubscription(t *testing.T) {
	hub := NewHub()
	client := NewMockClient()
	defer func() { _ = client.Close() }()

	if !hub.Subscribe(client, "") {
		t.Fatal("Subscribe failed")
	}

	deliveries := hub.CollectDeliveries("")
	if len(deliveries) != 1 {
		t.Fatalf("CollectDeliveries(\"\") returned %d deliveries, want 1", len(deliveries))
	}
	if deliveries[0].ViaPattern {
		t.Fatalf("direct delivery marked as a pattern delivery: %+v", deliveries[0])
	}
}
