// @tag pubsub
// @tag ordering
package pubsub

// Ordered pub/sub operations implement the target profile's per-connection
// ordering rule (T1 §Runtime; A4): the registry mutation and the enqueue of
// every frame the operation produces are ONE atomic step under the hub write
// lock, so:
//
//   - a message for a new subscription never precedes its ack (any publish
//     that saw the subscription linearized after the ack enqueue);
//   - no message for a removed subscription is enqueued after its ack (any
//     publish that still saw the subscription linearized before the removal);
//   - all frames one publish produces for one subscriber are contiguous and
//     in publish order, with that publish's direct message frames before its
//     pmessage frames;
//   - the publisher's ":n" reply enters its queue before its own push frames
//     (PUB-020), built from the same snapshot as the count.
//
// Lock order: hub.mu -> client.outMu -> client.mu. No path takes them in the
// opposite order.
//
// The silent operations (Subscribe/Unsubscribe/PatternSubscribe/
// PatternUnsubscribe/UnsubscribeAll) stay for RESET, connection cleanup and
// tests, where no ack is wanted. A delivery whose enqueue fails is dropped,
// not unsubscribed (PUB-024: a write failure does not remove the client).
//
// Every Ordered op first checks, under the same hub lock, that the client is
// still registered: a CLIENT KILL that lost the race must not have its victim
// re-subscribe itself after the unregister (B6).

// SubscribeOrdered adds a channel subscription and enqueues the ack as one
// atomic step. The ack is emitted unconditionally, duplicate re-subscribes
// included. It reports whether the subscription was new.
func (h *Hub) SubscribeOrdered(client *Client, channel string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.registeredLocked(client) {
		return false
	}

	newSub := h.subscribeLocked(client, channel)
	client.EnqueuePubsubAck("subscribe", channel, client.TotalSubscriptionCount())
	return newSub
}

// UnsubscribeOrdered removes a channel subscription and enqueues the ack as
// one atomic step. The ack is emitted unconditionally, unsubscribed or not.
func (h *Hub) UnsubscribeOrdered(client *Client, channel string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.registeredLocked(client) {
		return false
	}

	removed := h.unsubscribeLocked(client, channel)
	client.EnqueuePubsubAck("unsubscribe", channel, client.TotalSubscriptionCount())
	return removed
}

// PatternSubscribeOrdered adds a pattern subscription and enqueues the ack as
// one atomic step. The ack is emitted unconditionally.
func (h *Hub) PatternSubscribeOrdered(client *Client, pattern string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.registeredLocked(client) {
		return false
	}

	newSub := h.patternSubscribeLocked(client, pattern)
	client.EnqueuePubsubAck("psubscribe", pattern, client.TotalSubscriptionCount())
	return newSub
}

// PatternUnsubscribeOrdered removes a pattern subscription and enqueues the
// ack as one atomic step. The ack is emitted unconditionally.
func (h *Hub) PatternUnsubscribeOrdered(client *Client, pattern string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.registeredLocked(client) {
		return false
	}

	removed := h.patternUnsubscribeLocked(client, pattern)
	client.EnqueuePubsubAck("punsubscribe", pattern, client.TotalSubscriptionCount())
	return removed
}

// PublishOrdered fans out one PUBLISH atomically: under one lock it snapshots
// the deliveries, enqueues the publisher's ":n" reply (unless suppressed) and
// enqueues every delivery frame. The returned count is the number of delivery
// attempts (direct deliveries plus matching (pattern, client) pairs).
//
// Each subscriber's RESP version is snapshotted once per publish and reused
// for every frame that publish produces for it, so a concurrent HELLO cannot
// tear the encoding across one publish's frames (B5). Resp() takes c.mu,
// which is allowed under hub.mu (hub.mu -> c.mu).
func (h *Hub) PublishOrdered(publisher *Client, replySuppressed bool, channel string, message []byte) int {
	h.mu.Lock()
	defer h.mu.Unlock()

	// Fast path: with no pattern subscriptions the deliveries are exactly the
	// direct subscribers, so iterate the registry instead of snapshotting a
	// []Delivery, and skip the per-publish RESP snapshot (each client appears
	// once, so its version cannot tear across two frames).
	if len(h.patterns) == 0 {
		direct := h.subs[channel]
		if publisher != nil && !replySuppressed {
			publisher.EnqueueIntegerReply(int64(len(direct)))
		}
		for client := range direct {
			client.EnqueueChannelMessageResp(client.Resp(), channel, message)
		}
		return len(direct)
	}

	deliveries := h.collectDeliveriesLocked(channel)
	if publisher != nil && !replySuppressed {
		publisher.EnqueueIntegerReply(int64(len(deliveries)))
	}
	respSnap := make(map[*Client]int)
	for _, d := range deliveries {
		resp, seen := respSnap[d.Client]
		if !seen {
			resp = d.Client.Resp()
			respSnap[d.Client] = resp
		}
		if d.ViaPattern {
			d.Client.EnqueuePatternMessageResp(resp, d.Pattern, channel, message)
		} else {
			d.Client.EnqueueChannelMessageResp(resp, channel, message)
		}
	}
	return len(deliveries)
}

// registeredLocked reports whether the client is still in the registry. The
// caller must hold h.mu.
func (h *Hub) registeredLocked(client *Client) bool {
	_, ok := h.clients[client.ID()]
	return ok
}
