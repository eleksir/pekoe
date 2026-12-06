// @tag pubsub
// @tag core
package pubsub

import (
	"sync"

	"github.com/eleksir/pekoe/internal/glob"
)

// Delivery is one pub/sub delivery. ViaPattern is false for a direct channel
// subscription and true for a pattern match. The empty string is a valid
// pattern, so ViaPattern (not Pattern == "") distinguishes the two cases.
type Delivery struct {
	Client     *Client
	Pattern    string
	ViaPattern bool
}

// Hub maintains the mapping between channels and their subscribers.
type Hub struct {
	mu       sync.RWMutex
	subs     map[string]map[*Client]struct{}
	patterns map[string]*patternEntry

	// Client registry for CLIENT LIST/INFO/KILL commands. clientOrder keeps
	// the registration order so CLIENT LIST reports lines in the order the
	// connections were added, like server.clients order (A12).
	clients     map[uint64]*Client
	clientOrder []*Client
}

// patternEntry holds subscribers for a pattern. Patterns are matched with the
// Redis byte-oriented glob matcher, never compiled to regular expressions.
type patternEntry struct {
	clients map[*Client]struct{}
}

// NewHub creates a new pubsub hub instance ready for use.
func NewHub() *Hub {
	return &Hub{
		subs:     make(map[string]map[*Client]struct{}),
		patterns: make(map[string]*patternEntry),
		clients:  make(map[uint64]*Client),
	}
}

// RegisterClient adds a client to the registry, recording its registration
// order for CLIENT LIST (server.clients order; A12).
func (h *Hub) RegisterClient(client *Client) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.clients[client.ID()] = client
	h.clientOrder = append(h.clientOrder, client)
}

// UnregisterClient removes a client from the registry and from every
// channel/pattern subscription in one atomic step under the hub lock, so a
// concurrent CLIENT KILL can never leave the client registered in subs
// while its owner goroutine is still finishing (B6). It walks the client's own
// subscription sets, so teardown is O(client subscriptions), not O(all hub
// channels/patterns) (C12-3); removing each entry from the hub registries under
// the same lock keeps the cleanup atomic. The client's own sets are cleared too,
// so the owner's later UnsubscribeAll (connection teardown) becomes an idempotent
// no-op, and the KILL path needs no separate unsubscribe step (C8-K8).
// Lock order hub.mu -> client.mu.
func (h *Hub) UnregisterClient(client *Client) {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.clients, client.ID())
	for i, c := range h.clientOrder {
		if c == client {
			// Shift left and clear the vacated tail slot: the in-place removal must
			// not keep a dead *Client reachable from the backing array.
			copy(h.clientOrder[i:], h.clientOrder[i+1:])
			h.clientOrder[len(h.clientOrder)-1] = nil
			h.clientOrder = h.clientOrder[:len(h.clientOrder)-1]
			break
		}
	}
	h.dropClientSubscriptionsLocked(client)
}

// dropClientSubscriptionsLocked removes a client from the hub registries for
// the channels and patterns it owns, then clears its own sets. The caller must
// hold h.mu. Walking the client's sets (rather than the whole hub) keeps
// teardown proportional to this client's subscriptions (C12-3); the two sides
// are maintained together under h.mu, so the sets describe exactly the entries
// to delete.
func (h *Hub) dropClientSubscriptionsLocked(client *Client) {
	for _, channel := range client.GetChannels() {
		clients, ok := h.subs[channel]
		if !ok {
			continue
		}
		delete(clients, client)
		if len(clients) == 0 {
			delete(h.subs, channel)
		}
	}
	for _, pattern := range client.GetPatterns() {
		entry, ok := h.patterns[pattern]
		if !ok {
			continue
		}
		delete(entry.clients, client)
		if len(entry.clients) == 0 {
			delete(h.patterns, pattern)
		}
	}
	client.ClearSubscriptions()
}

// GetClient returns a client by ID, or nil if not found
func (h *Hub) GetClient(id uint64) *Client {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.clients[id]
}

// GetAllClients returns all registered clients in registration order — the
// order the connections were added, which CLIENT LIST reports as
// server.clients order (A12).
func (h *Hub) GetAllClients() []*Client {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return append([]*Client(nil), h.clientOrder...)
}

// WithWriteLock runs fn while holding the hub write lock. The ordered publish
// and ack paths already hold it, so a command that switches a client's RESP
// mode can enqueue its reply and install the new version atomically with them:
// no frame encoded for the new mode can precede the reply that announces the
// switch (P-c12-1).
func (h *Hub) WithWriteLock(fn func()) {
	h.mu.Lock()
	defer h.mu.Unlock()
	fn()
}

// ClientCount returns the number of connected clients
func (h *Hub) ClientCount() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.clients)
}

// Subscribe adds a client to a channel. Empty channel names are valid.
// Silent: use SubscribeOrdered when the ack must be atomic with the mutation.
func (h *Hub) Subscribe(client *Client, channel string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.subscribeLocked(client, channel)
}

// subscribeLocked adds the subscription under a held hub lock. The caller
// must hold h.mu.
func (h *Hub) subscribeLocked(client *Client, channel string) bool {
	clients, exists := h.subs[channel]
	if !exists {
		clients = make(map[*Client]struct{})
		h.subs[channel] = clients
	}

	if _, already := clients[client]; already {
		return false
	}

	clients[client] = struct{}{}
	client.AddSubscription(channel)
	return true
}

// Unsubscribe removes a client from a channel. Empty channel names are valid.
// Silent: use UnsubscribeOrdered when the ack must be atomic with the mutation.
func (h *Hub) Unsubscribe(client *Client, channel string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.unsubscribeLocked(client, channel)
}

// unsubscribeLocked removes the subscription under a held hub lock. The
// caller must hold h.mu.
func (h *Hub) unsubscribeLocked(client *Client, channel string) bool {
	clients, exists := h.subs[channel]
	if !exists {
		return false
	}

	if _, ok := clients[client]; !ok {
		return false
	}

	delete(clients, client)

	if len(clients) == 0 {
		delete(h.subs, channel)
	}

	client.RemoveSubscription(channel)
	return true
}

// UnsubscribeAll removes a client from all subscribed channels and patterns.
func (h *Hub) UnsubscribeAll(client *Client) {
	channels := client.GetChannels()
	for _, channel := range channels {
		h.Unsubscribe(client, channel)
	}

	patterns := client.GetPatterns()
	for _, pattern := range patterns {
		h.PatternUnsubscribe(client, pattern)
	}
}

// CollectDeliveries returns all deliveries for a publish: direct channel
// subscribers first, then each matching (pattern, client) pair. The caller can
// enqueue them after the publisher's own command reply.
func (h *Hub) CollectDeliveries(channel string) []Delivery {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.collectDeliveriesLocked(channel)
}

// collectDeliveriesLocked snapshots the deliveries for a channel under a held
// hub lock: direct channel subscribers first, then each matching
// (pattern, client) pair. The caller must hold at least h.mu.RLock.
func (h *Hub) collectDeliveriesLocked(channel string) []Delivery {
	// Size the snapshot for the direct subscribers; the pattern matches are
	// appended after them and may grow the slice.
	deliveries := make([]Delivery, 0, len(h.subs[channel]))
	for client := range h.subs[channel] {
		deliveries = append(deliveries, Delivery{Client: client})
	}
	for pattern, entry := range h.patterns {
		if !glob.Match(pattern, channel) {
			continue
		}
		for client := range entry.clients {
			deliveries = append(deliveries, Delivery{Client: client, Pattern: pattern, ViaPattern: true})
		}
	}
	return deliveries
}

// Publish sends direct channel messages. Silent legacy helper kept for
// callers/tests that do not need publisher-aware ordering. Per PUB-024 a
// delivery attempt to a connection that can no longer accept frames is
// counted and dropped — it never unsubscribes (A27).
func (h *Hub) Publish(channel string, message []byte) int {
	deliveries := h.CollectDeliveries(channel)
	count := 0
	for _, d := range deliveries {
		if d.ViaPattern {
			continue
		}
		count++
		d.Client.EnqueueChannelMessage(channel, message)
	}
	return count
}

// PublishToPattern sends pattern messages. Silent legacy helper kept for
// callers/tests that do not need publisher-aware ordering; see Publish for
// the PUB-024 failure rule (A27).
func (h *Hub) PublishToPattern(channel string, message []byte) int {
	deliveries := h.CollectDeliveries(channel)
	count := 0
	for _, d := range deliveries {
		if !d.ViaPattern {
			continue
		}
		count++
		d.Client.EnqueuePatternMessage(d.Pattern, channel, message)
	}
	return count
}

// PatternSubscribe adds a client to a pattern subscription. Patterns are opaque
// byte strings; no validation or compilation is performed.
// Silent: use PatternSubscribeOrdered when the ack must be atomic.
func (h *Hub) PatternSubscribe(client *Client, pattern string) (bool, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.patternSubscribeLocked(client, pattern), nil
}

// patternSubscribeLocked adds the pattern subscription under a held hub lock.
// The caller must hold h.mu.
func (h *Hub) patternSubscribeLocked(client *Client, pattern string) bool {
	entry, exists := h.patterns[pattern]
	if !exists {
		entry = &patternEntry{clients: make(map[*Client]struct{})}
		h.patterns[pattern] = entry
	}

	if _, already := entry.clients[client]; already {
		return false
	}

	entry.clients[client] = struct{}{}
	client.AddPatternSubscription(pattern)
	return true
}

// PatternUnsubscribe removes a client from a pattern subscription.
// Silent: use PatternUnsubscribeOrdered when the ack must be atomic.
func (h *Hub) PatternUnsubscribe(client *Client, pattern string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.patternUnsubscribeLocked(client, pattern)
}

// patternUnsubscribeLocked removes the pattern subscription under a held hub
// lock. The caller must hold h.mu.
func (h *Hub) patternUnsubscribeLocked(client *Client, pattern string) bool {
	entry, exists := h.patterns[pattern]
	if !exists {
		return false
	}

	if _, ok := entry.clients[client]; !ok {
		return false
	}

	delete(entry.clients, client)

	if len(entry.clients) == 0 {
		delete(h.patterns, pattern)
	}

	client.RemovePatternSubscription(pattern)
	return true
}

// PatternCount returns the number of distinct hub-wide pattern entries.
func (h *Hub) PatternCount() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.patterns)
}

// ChannelCount returns the number of subscribers to a specific channel.
func (h *Hub) ChannelCount(channel string) int {
	h.mu.RLock()
	defer h.mu.RUnlock()

	if clients, ok := h.subs[channel]; ok {
		return len(clients)
	}
	return 0
}

// TotalChannels returns the total number of active channels.
func (h *Hub) TotalChannels() int {
	h.mu.RLock()
	defer h.mu.RUnlock()

	return len(h.subs)
}

// AllChannels returns every active channel name, including the empty channel.
func (h *Hub) AllChannels() []string {
	h.mu.RLock()
	defer h.mu.RUnlock()
	channels := make([]string, 0, len(h.subs))
	for ch := range h.subs {
		channels = append(channels, ch)
	}
	return channels
}

// ChannelList returns a list of active channel names matching pattern.
func (h *Hub) ChannelList(pattern string) []string {
	h.mu.RLock()
	defer h.mu.RUnlock()

	channels := make([]string, 0, len(h.subs))
	for ch := range h.subs {
		if glob.Match(pattern, ch) {
			channels = append(channels, ch)
		}
	}
	return channels
}
