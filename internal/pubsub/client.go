// @tag pubsub
// @tag core
package pubsub

import (
	"crypto/sha256"
	"crypto/subtle"
	"net"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/eleksir/pekoe/internal/protocol"
)

// Redis pub/sub output-buffer limits (client-output-buffer-limit pubsub).
// A pub/sub client is disconnected when its pending output reaches the hard
// limit, or stays at or above the soft limit for longer than the soft window.
// Defaults from redis-8.10.1/src/config.c:172-176.
const (
	defaultPubsubHardLimitBytes  = 32 * 1024 * 1024
	defaultPubsubSoftLimitBytes  = 8 * 1024 * 1024
	defaultPubsubSoftLimitWindow = 60 * time.Second
)

// ReplyMode controls client reply behavior
type ReplyMode int

const (
	ReplyOn   ReplyMode = iota // Normal reply mode - send all responses
	ReplyOff                   // Reply off - suppress all responses
	ReplySkip                  // Reply skip - skip the next response only
)

// Global client ID counter - each client gets a unique ID
var clientIDCounter atomic.Uint64

// Client represents a subscriber connection to the pubsub system.
// It maintains the connection (net.Conn) and tracks which channels/patterns the client is subscribed to.
type Client struct {
	id              uint64 // Unique client ID
	conn            net.Conn
	fd              int       // descriptor of the underlying socket, -1 when unknown
	name            string    // Connection name set via CLIENT SETNAME
	replyMode       ReplyMode // Reply mode (ON/OFF/SKIP)
	replySkip       bool      // suppress the current command reply (one-shot)
	replySkipNext   bool      // arm SKIP for the next command
	closeAfterReply bool      // close once the current reply is flushed
	selectedDB      int       // Selected database index (via SELECT command)
	resp            int       // RESP protocol version (2 by default)

	// Per-listener authentication state. authConfigured is true when the
	// listener configured a password; authenticated is the live state: true at
	// accept for a nopass listener, false until a successful AUTH otherwise.
	authConfigured bool
	authUser       string
	authPassHash   [sha256.Size]byte
	authenticated  bool

	// CLIENT SETINFO metadata shown in CLIENT LIST/INFO.
	libName string
	libVer  string

	// CLIENT NO-EVICT / NO-TOUCH flags (informational in pekoe).
	noEvict bool
	noTouch bool

	// CLIENT TRACKING state. pekoe has no keyspace, so this state is only
	// reported by CLIENT TRACKINGINFO/GETREDIR and never emits invalidations.
	tracking         bool
	trackingBcast    bool
	trackingOptin    bool
	trackingOptout   bool
	trackingNoloop   bool
	trackingCaching  bool
	trackingRedirect int64
	trackingPrefixes []string

	lastCommand string    // Last command name (or client|sub) for CLIENT INFO/LIST.
	created     time.Time // When the client connected
	lastActive  time.Time // Last activity time
	blocked     bool      // CLIENT_BLOCKED: postponed by CLIENT PAUSE
	subscribed  map[string]struct{}
	patterns    map[string]struct{}
	mu          sync.RWMutex

	// Per-connection accounting for the CLIENT LIST/INFO line
	// (R-pekoe/client/client-info § Field values). The byte totals come from the
	// connection wrapper; these atomics cover the command-side counters and the
	// input side of the command currently being served.
	commands      atomic.Int64
	pipelineSum   atomic.Int64
	pipelineCnt   atomic.Int64
	queryBuffered atomic.Int64
	queryFree     atomic.Int64
	argvMem       atomic.Int64
	// pausedWaitNs accumulates time spent parked by CLIENT PAUSE since the last
	// completed read burst, so INFO eventloop_duration_sum can exclude it: a park
	// is not event-loop work for this client.
	pausedWaitNs atomic.Int64

	// Serialized outbound queue. All socket writes (command replies and pushes)
	// go through one writer goroutine, so they can never interleave.
	outMu      sync.Mutex
	outCond    *sync.Cond
	outQueue   [][]byte // queued frames live in outQueue[outHead:]
	outHead    int
	outBytes   int
	outClosed  bool
	outWriting bool
	writerDone chan struct{}
	closeOnce  sync.Once

	// closed is closed once when the client is going away (Close, CloseNow or
	// the output-buffer-limit close). A command goroutine parked by CLIENT
	// PAUSE selects on it so a killed connection is reaped immediately (G1).
	closed     chan struct{}
	closedOnce sync.Once

	// peerProbe is the pause-liveness check installed by the server: the
	// connection reader's input drain, which also buffers bytes that arrive while
	// the command is postponed. The pause wait polls it so a peer that disappears
	// while its command is postponed is reaped (G1).
	peerProbe func() bool

	// Redis pub/sub output-buffer limits. The writer drains the queue, so the
	// accounting lives under outMu; a pub/sub client over a limit is closed.
	hardLimitBytes  int
	softLimitBytes  int
	softLimitWindow time.Duration
	softLimitSince  time.Time
	limitClosed     bool
	onLimitClose    func()
}

// socketFD returns the descriptor of a real socket without duplicating it:
// the fd is read inside the connection's SyscallConn control callback. It
// returns -1 for connections that carry no descriptor (test fakes).
func socketFD(conn net.Conn) int {
	sc, ok := conn.(syscall.Conn)
	if !ok {
		return -1
	}
	raw, err := sc.SyscallConn()
	if err != nil {
		return -1
	}
	fd := -1
	_ = raw.Control(func(u uintptr) { fd = int(u) })
	return fd
}

// NewClient creates a new pubsub client wrapping a connection.
func NewClient(conn net.Conn) *Client {
	now := time.Now()
	c := &Client{
		id:         clientIDCounter.Add(1),
		conn:       conn,
		fd:         socketFD(conn),
		name:       "",
		replyMode:  ReplyOn,
		selectedDB: 0,
		resp:       2,
		// A listener with no password is nopass: the connection starts
		// authenticated, matching Redis' nopass default user.
		authenticated: true,
		created:       now,
		lastActive:    now,
		subscribed:    make(map[string]struct{}),
		patterns:      make(map[string]struct{}),
		closed:        make(chan struct{}),

		hardLimitBytes:  defaultPubsubHardLimitBytes,
		softLimitBytes:  defaultPubsubSoftLimitBytes,
		softLimitWindow: defaultPubsubSoftLimitWindow,
	}
	c.outCond = sync.NewCond(&c.outMu)
	c.writerDone = make(chan struct{})
	go c.writeLoop()
	return c
}

// ID returns the unique client ID
func (c *Client) ID() uint64 {
	return c.id
}

// SetName sets the connection name
func (c *Client) SetName(name string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.name = name
}

// GetName returns the connection name
func (c *Client) GetName() string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.name
}

// SetReplyMode sets the reply mode
func (c *Client) SetReplyMode(mode ReplyMode) {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch mode {
	case ReplyOn:
		c.replyMode = ReplyOn
		c.replySkip = false
		c.replySkipNext = false
	case ReplyOff:
		c.replyMode = ReplyOff
	case ReplySkip:
		if c.replyMode != ReplyOff {
			c.replySkipNext = true
		}
	}
}

// GetReplyMode returns the current reply mode
func (c *Client) GetReplyMode() ReplyMode {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.replyMode
}

// ReplySuppressed reports whether ordinary command replies are currently
// silenced by CLIENT REPLY OFF or a one-shot SKIP.
func (c *Client) ReplySuppressed() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.replyMode == ReplyOff || c.replySkip
}

// EndCommand advances the one-shot SKIP state at the end of a command.
func (c *Client) EndCommand() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.replySkip {
		c.replySkip = false
	}
	if c.replySkipNext {
		c.replySkip = true
		c.replySkipNext = false
	}
}

// SetResp sets the connection RESP protocol version.
func (c *Client) SetResp(version int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.resp = version
}

// ResetReplyState restores the reply flags cleared by RESET: REPLY_OFF and
// SKIP_NEXT are cleared, but the current one-shot reply_skip is preserved so a
// `CLIENT REPLY SKIP` still suppresses this command's `+RESET` reply
// (networking.c:2100-2102).
func (c *Client) ResetReplyState() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.replyMode = ReplyOn
	c.replySkipNext = false
}

// Resp returns the connection RESP protocol version.
func (c *Client) Resp() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.resp
}

// MarkCloseAfterReply schedules the connection to close after its reply.
func (c *Client) MarkCloseAfterReply() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closeAfterReply = true
}

// CloseAfterReply reports whether the connection must close after the reply.
func (c *Client) CloseAfterReply() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.closeAfterReply
}

// SetLibName sets only the client library name.
func (c *Client) SetLibName(name string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.libName = name
}

// SetLibVer sets only the client library version.
func (c *Client) SetLibVer(version string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.libVer = version
}

// SetNoEvict sets the CLIENT NO-EVICT flag.
func (c *Client) SetNoEvict(on bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.noEvict = on
}

// SetNoTouch sets the CLIENT NO-TOUCH flag.
func (c *Client) SetNoTouch(on bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.noTouch = on
}

// SetLastCommand records the last command for CLIENT INFO/LIST.
func (c *Client) SetLastCommand(name string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lastCommand = name
}

// TrackingState is a snapshot of CLIENT TRACKING options.
type TrackingState struct {
	Enabled  bool
	Bcast    bool
	Optin    bool
	Optout   bool
	Noloop   bool
	Caching  bool
	Redirect int64
	Prefixes []string
}

// Tracking returns a snapshot of the client tracking state.
func (c *Client) Tracking() TrackingState {
	c.mu.RLock()
	defer c.mu.RUnlock()
	prefixes := make([]string, len(c.trackingPrefixes))
	copy(prefixes, c.trackingPrefixes)
	return TrackingState{
		Enabled:  c.tracking,
		Bcast:    c.trackingBcast,
		Optin:    c.trackingOptin,
		Optout:   c.trackingOptout,
		Noloop:   c.trackingNoloop,
		Caching:  c.trackingCaching,
		Redirect: c.trackingRedirect,
		Prefixes: prefixes,
	}
}

// SetTracking replaces the client tracking state. The prefix set is kept in
// lexicographic byte order, like the rax Redis uses (tracking.c:137-160): both
// CLIENT TRACKINGINFO (networking.c:4913-4926) and the existing-prefix collision
// scan (tracking.c:94-133) iterate it in that order (C8-K1).
func (c *Client) SetTracking(state TrackingState) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.tracking = state.Enabled
	c.trackingBcast = state.Bcast
	c.trackingOptin = state.Optin
	c.trackingOptout = state.Optout
	c.trackingNoloop = state.Noloop
	c.trackingCaching = state.Caching
	c.trackingRedirect = state.Redirect
	prefixes := append([]string(nil), state.Prefixes...)
	sort.Strings(prefixes)
	c.trackingPrefixes = prefixes
}

// ClearTrackingCaching clears the one-shot CLIENT CACHING flag.
func (c *Client) ClearTrackingCaching() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.trackingCaching = false
}

// IsPubsub reports whether the client currently has any pub/sub subscriptions.
func (c *Client) IsPubsub() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.subscribed) > 0 || len(c.patterns) > 0
}

// SelectedDB returns the currently selected database index
func (c *Client) SelectedDB() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.selectedDB
}

// CreatedAt returns when the client connected
func (c *Client) CreatedAt() time.Time {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.created
}

// LastActive returns the last read or write activity time, the basis of the
// CLIENT LIST/INFO `idle` field.
func (c *Client) LastActive() time.Time {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.lastActive
}

// SetSelectedDB sets the selected database index
func (c *Client) SetSelectedDB(db int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.selectedDB = db
}

// UpdateActivity updates the last activity timestamp
func (c *Client) UpdateActivity() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lastActive = time.Now()
}

// SetBlocked marks the client as CLIENT_BLOCKED while CLIENT PAUSE postpones it.
func (c *Client) SetBlocked(blocked bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.blocked = blocked
}

// Blocked reports whether the client is currently CLIENT_BLOCKED.
func (c *Client) Blocked() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.blocked
}

// GetChannels returns a copy of the channels this client is subscribed to.
// Returns a slice to prevent external modification.
func (c *Client) GetChannels() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()

	channels := make([]string, 0, len(c.subscribed))
	for ch := range c.subscribed {
		channels = append(channels, ch)
	}
	return channels
}

// GetPatterns returns a copy of the patterns this client is subscribed to.
func (c *Client) GetPatterns() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()

	patterns := make([]string, 0, len(c.patterns))
	for p := range c.patterns {
		patterns = append(patterns, p)
	}
	return patterns
}

// SubsCount returns the number of channels this client is subscribed to.
func (c *Client) SubsCount() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.subscribed)
}

// PatternSubsCount returns the number of patterns this client is subscribed to.
func (c *Client) PatternSubsCount() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.patterns)
}

// TotalSubscriptionCount returns channels + patterns subscribed by this client,
// which is the count Redis puts in every pub/sub ack frame.
func (c *Client) TotalSubscriptionCount() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.subscribed) + len(c.patterns)
}

// AddSubscription tracks that this client has subscribed to a channel.
func (c *Client) AddSubscription(channel string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.subscribed[channel] = struct{}{}
	c.lastActive = time.Now()
}

// RemoveSubscription removes a channel from the client's subscriptions.
func (c *Client) RemoveSubscription(channel string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.subscribed, channel)
	c.lastActive = time.Now()
}

// AddPatternSubscription tracks that this client has subscribed to a pattern.
func (c *Client) AddPatternSubscription(pattern string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.patterns[pattern] = struct{}{}
	c.lastActive = time.Now()
}

// RemovePatternSubscription removes a pattern from the client's subscriptions.
func (c *Client) RemovePatternSubscription(pattern string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.patterns, pattern)
	c.lastActive = time.Now()
}

// ClearSubscriptions drops every channel and pattern subscription from the
// client's own sets. The hub-side registries are cleaned by the hub under its
// own lock (UnregisterClient, B6); this keeps the client's introspection
// state (CLIENT LIST sub=/psub=, INFO pubsub_clients) consistent with that.
func (c *Client) ClearSubscriptions() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.subscribed = make(map[string]struct{})
	c.patterns = make(map[string]struct{})
}

// EnqueueChannelMessage appends a pub/sub "message" frame for a direct
// channel subscription to the serialized output queue. The frame is encoded
// with the client's current RESP version.
func (c *Client) EnqueueChannelMessage(channel string, message []byte) bool {
	return c.EnqueueChannelMessageResp(c.Resp(), channel, message)
}

// EnqueueChannelMessageResp appends a "message" frame encoded for the given
// RESP version. The ordered publish path snapshots a subscriber's version
// once per publish so one fan-out cannot tear across frames (B5).
func (c *Client) EnqueueChannelMessageResp(resp int, channel string, message []byte) bool {
	return c.enqueuePubsubFrame(buildChannelMessageFrame(resp, channel, message))
}

// EnqueuePatternMessage appends a pub/sub "pmessage" frame. The pattern may be
// the empty string: Redis treats it as a valid pattern, so it cannot double as
// the "direct subscription" sentinel. The frame uses the client's current
// RESP version.
func (c *Client) EnqueuePatternMessage(pattern, channel string, message []byte) bool {
	return c.EnqueuePatternMessageResp(c.Resp(), pattern, channel, message)
}

// EnqueuePatternMessageResp appends a "pmessage" frame encoded for the given
// RESP version (B5, see EnqueueChannelMessageResp).
func (c *Client) EnqueuePatternMessageResp(resp int, pattern, channel string, message []byte) bool {
	return c.enqueuePubsubFrame(buildPatternMessageFrame(resp, pattern, channel, message))
}

// EnqueuePubsubAck appends a subscribe-family acknowledgement frame
// (action, target, total count) to the serialized output queue. Acks are
// pub/sub push frames: they bypass CLIENT REPLY OFF/SKIP on the wire.
func (c *Client) EnqueuePubsubAck(action, target string, count int) bool {
	return c.enqueuePubsubFrame(buildPubsubAckFrame(c.Resp(), action, target, count))
}

// EnqueueIntegerReply appends a plain ":n" reply frame to the serialized
// output queue. Used by the ordered publish path, where the reply must enter
// the queue in the same locked step as the delivery frames (PUB-020).
func (c *Client) EnqueueIntegerReply(n int64) bool {
	return c.EnqueueFrame(protocol.MakeInt(n))
}

// enqueuePubsubFrame appends a pre-encoded pub/sub frame and refreshes the
// client's activity time when the frame is accepted.
func (c *Client) enqueuePubsubFrame(frame []byte) bool {
	ok := c.EnqueueFrame(frame)
	if ok {
		c.UpdateActivity()
	}
	return ok
}

// EnqueueFrame appends a complete wire frame to the serialized output queue.
// It never blocks on the socket; a dedicated writer goroutine drains the queue.
// A pub/sub client that crosses its output-buffer limit is closed and the
// frame is dropped (Redis client-output-buffer-limit pubsub).
func (c *Client) EnqueueFrame(frame []byte) bool {
	c.outMu.Lock()
	if c.outClosed {
		c.outMu.Unlock()
		return false
	}
	// Reclaim the already-dequeued prefix before growing: after a burst the
	// queue keeps its capacity instead of reallocating on every drained append.
	if len(c.outQueue) == cap(c.outQueue) && c.outHead > 0 {
		c.compactQueueLocked()
	}
	c.outQueue = append(c.outQueue, frame)
	c.outBytes += len(frame)
	// The check applies the client's class itself: a normal client only clears
	// the soft timer (Redis checks every append and its normal limits are 0/0/0).
	if c.checkOutputBufferLimitLocked(time.Now()) {
		c.outMu.Unlock()
		c.CloseForOutputBufferLimit()
		return false
	}
	c.outCond.Signal()
	c.outMu.Unlock()
	return true
}

// compactQueueLocked reclaims the already-dequeued prefix of the outbound queue
// in place, keeping the backing array so the next append reuses it. The caller
// must hold c.outMu.
func (c *Client) compactQueueLocked() {
	n := copy(c.outQueue, c.outQueue[c.outHead:])
	for i := n; i < len(c.outQueue); i++ {
		c.outQueue[i] = nil
	}
	c.outQueue = c.outQueue[:n]
	c.outHead = 0
}

// SetOutputBufferLimits overrides the Redis pub/sub output-buffer limits.
// It is intended for tests; production uses the Redis defaults.
func (c *Client) SetOutputBufferLimits(hard, soft int, window time.Duration) {
	c.outMu.Lock()
	defer c.outMu.Unlock()
	c.hardLimitBytes = hard
	c.softLimitBytes = soft
	c.softLimitWindow = window
}

// PendingOutput returns the number of output bytes not yet written. A frame the
// writer has dequeued but is still sending counts: Redis keeps the in-flight
// reply block in c->reply until it is fully written, so the frame is still
// pending output for CLIENT INFO `events`, the output-buffer limits and INFO
// memory (C1-C3).
func (c *Client) PendingOutput() int {
	c.outMu.Lock()
	defer c.outMu.Unlock()
	return c.outBytes
}

// HasPendingOutput reports whether output exists that has not been written to
// the socket: frames still queued, or the frame currently being written. This
// is pekoe's clientHasPendingReplies (networking.c:1586) — e.g. HELLO AUTH
// suppresses its error while it holds (B9).
func (c *Client) HasPendingOutput() bool {
	c.outMu.Lock()
	defer c.outMu.Unlock()
	return c.outBytes > 0 || c.outWriting
}

// SetOutputLimitCallback registers a function invoked once when the client is
// closed for exceeding its output-buffer limit.
func (c *Client) SetOutputLimitCallback(fn func()) {
	c.outMu.Lock()
	defer c.outMu.Unlock()
	c.onLimitClose = fn
}

// CheckOutputBufferLimit reports whether the client's pending output has
// crossed the hard limit or stayed at/above the soft limit for longer than the
// soft window. It does not close the client.
func (c *Client) CheckOutputBufferLimit(now time.Time) bool {
	c.outMu.Lock()
	defer c.outMu.Unlock()
	return c.checkOutputBufferLimitLocked(now)
}

// checkOutputBufferLimitLocked applies the Redis hard/soft rules to the
// client's current class. The caller must hold c.outMu. Lock order is
// outMu -> c.mu, so no caller may hold c.mu here.
//
// A client without any subscription is the normal class, whose default limits
// are 0/0/0. C still runs the check on every append and from the per-client
// cron, so a normal client clears the soft timer
// (checkClientOutputBufferLimits, networking.c:5396-5425). Skipping the check
// wholesale while the client is not pubsub would let an expired timer survive
// and close the client the instant it rejoins pubsub.
func (c *Client) checkOutputBufferLimitLocked(now time.Time) bool {
	// C's close wrapper skips the whole check while the logical output buffer is
	// empty (networking.c:5445-5446), so a drained buffer does not reset the
	// soft-limit timer; only a check that runs with 0 < size < soft does.
	if c.outBytes == 0 {
		return false
	}
	if !c.IsPubsub() {
		c.softLimitSince = time.Time{}
		return false
	}
	if c.outBytes >= c.hardLimitBytes {
		return true
	}
	if c.outBytes >= c.softLimitBytes {
		if c.softLimitSince.IsZero() {
			c.softLimitSince = now
			return false
		}
		return now.Sub(c.softLimitSince) > c.softLimitWindow
	}
	c.softLimitSince = time.Time{}
	return false
}

// CloseForOutputBufferLimit drops the pending queue and closes the connection.
// It is safe to call more than once; the limit callback runs at most once.
func (c *Client) CloseForOutputBufferLimit() {
	c.outMu.Lock()
	if c.limitClosed {
		c.outMu.Unlock()
		return
	}
	c.limitClosed = true
	c.outClosed = true
	c.outQueue = nil
	c.outHead = 0
	c.outBytes = 0
	cb := c.onLimitClose
	c.outCond.Broadcast()
	c.outMu.Unlock()

	c.signalClosed()
	_ = c.conn.Close()
	if cb != nil {
		cb()
	}
}

// WaitOutput blocks until all queued frames have been written. Intended for
// tests and graceful shutdown checks.
func (c *Client) WaitOutput() {
	c.outMu.Lock()
	defer c.outMu.Unlock()
	for c.outHead < len(c.outQueue) || c.outWriting {
		c.outCond.Wait()
	}
}

func (c *Client) writeLoop() {
	defer close(c.writerDone)
	for {
		c.outMu.Lock()
		for c.outHead == len(c.outQueue) && !c.outClosed {
			c.outCond.Wait()
		}
		if c.outHead == len(c.outQueue) && c.outClosed {
			c.outMu.Unlock()
			return
		}
		frame := c.outQueue[c.outHead]
		c.outQueue[c.outHead] = nil
		c.outHead++
		if c.outHead == len(c.outQueue) {
			// Fully drained: retain a small capacity for reuse, but release a
			// large buffer left by a past burst so an idle client does not pin it.
			if cap(c.outQueue) > maxRetainedQueueFrames {
				c.outQueue = nil
			} else {
				c.outQueue = c.outQueue[:0]
			}
			c.outHead = 0
		}
		// The frame stays counted in outBytes until the write completes: Redis
		// keeps the in-flight reply block in c->reply, so it still counts as
		// pending output for CLIENT INFO `events`, the output-buffer limits and
		// INFO memory (networking.c:5244-5270,5276-5292). Clearing it on dequeue
		// would hide a frame parked in a blocked Write.
		c.outWriting = true
		c.outMu.Unlock()

		if _, err := c.conn.Write(frame); err != nil {
			// The writer is the path that discovers a vanished or stalled peer.
			// Raise the going-away signal before dropping the queue so a command
			// goroutine parked by CLIENT PAUSE returns instead of waiting for the
			// pause to expire (C11-2; C frees a blocked client when its
			// connection goes away). signalClosed is idempotent.
			c.signalClosed()
			_ = c.conn.Close()
			c.outMu.Lock()
			c.outWriting = false
			c.outClosed = true
			c.outQueue = nil
			c.outHead = 0
			c.outBytes = 0
			c.outCond.Broadcast()
			c.outMu.Unlock()
			return
		}
		// Redis refreshes lastinteraction whenever a write sends pending
		// output (networking.c:2904-2910), so `idle` measures both read and
		// write inactivity (CLIENT-008).
		c.UpdateActivity()
		c.outMu.Lock()
		c.outBytes -= len(frame)
		if c.outBytes < 0 {
			// CloseNow may have zeroed the accounting while this write was in
			// flight; never expose a negative pending size.
			c.outBytes = 0
		}
		// The soft-limit timer is NOT reset here: C clears it only inside
		// checkClientOutputBufferLimits, and that check is skipped while the
		// logical output buffer is empty, so a drained buffer keeps the timer
		// armed (networking.c:5409-5425,5445-5446).
		c.outWriting = false
		c.outCond.Broadcast()
		c.outMu.Unlock()
	}
}

// RemoteAddr returns the remote address of the client for logging.
func (c *Client) RemoteAddr() string {
	return c.conn.RemoteAddr().String()
}

// LocalAddr returns the local address of the client connection.
func (c *Client) LocalAddr() string {
	return c.conn.LocalAddr().String()
}

// truncateAtNUL models C's %s rendering of an sds: the text stops at the first
// NUL byte. A stored client name or SETINFO value keeps its full bytes (B7);
// only the rendered CLIENT LIST/INFO field is cut.
func truncateAtNUL(s string) string {
	if i := strings.IndexByte(s, 0); i >= 0 {
		return s[:i]
	}
	return s
}

// InfoString returns the CLIENT INFO line. Field set and order are those of
// catClientInfoString (networking.c:4189-4229); the values declared live in
// R-pekoe/client/client-info § Field values are derived from the connection and
// the command being served, and the few pekoe has no subsystem for are fixed at
// their documented constant (no static reply buffer, no shared objects).
func (c *Client) InfoString() string {
	c.mu.RLock()
	age := int(time.Since(c.created).Seconds())
	idle := int(time.Since(c.lastActive).Seconds())
	flags := c.flagsStringLocked()
	redir := int64(-1)
	if c.tracking {
		redir = c.trackingRedirect
	}
	cmd := c.lastCommand
	if cmd == "" {
		cmd = "NULL"
	}
	fd := c.fd
	name := truncateAtNUL(c.name)
	selectedDB := c.selectedDB
	subs := len(c.subscribed)
	psubs := len(c.patterns)
	resp := c.resp
	libName := truncateAtNUL(c.libName)
	libVer := truncateAtNUL(c.libVer)
	c.mu.RUnlock()

	// Output side (outMu) and the input side (atomics) are read outside c.mu.
	// Bytes and frames come from one snapshot so `omem`/`tot-mem`/`events` and
	// `oll` describe the same instant (G5).
	pending, pendingFrames := c.OutputSnapshot()
	qbuf := int(c.queryBuffered.Load())
	qbufFree := int(c.queryFree.Load())
	argvMem := int(c.argvMem.Load())
	netIn, netOut, readEvents := c.netTotals()

	// events (networking.c:4168-4173): the read side is always registered for a
	// live connection; the write side is active while frames are queued.
	events := "r"
	if pending > 0 {
		events += "w"
	}

	fields := []string{
		"id=" + strconv.FormatUint(c.id, 10),
		"addr=" + c.RemoteAddr(),
		"laddr=" + c.LocalAddr(),
		"fd=" + strconv.Itoa(fd),
		"name=" + name,
		"age=" + strconv.Itoa(age),
		"idle=" + strconv.Itoa(idle),
		"flags=" + flags,
		"db=" + strconv.Itoa(selectedDB),
		"sub=" + strconv.Itoa(subs),
		"psub=" + strconv.Itoa(psubs),
		"ssub=0",
		"multi=-1",
		"watch=0",
		"qbuf=" + strconv.Itoa(qbuf),
		"qbuf-free=" + strconv.Itoa(qbufFree),
		"argv-mem=" + strconv.Itoa(argvMem),
		"multi-mem=0",
		// pekoe has no static reply buffer: a reply is queued as a frame, so the
		// static side is always empty and every pending byte is list memory.
		"rbs=0",
		"rbp=0",
		"obl=0",
		"oll=" + strconv.Itoa(pendingFrames),
		"omem=" + strconv.Itoa(pending),
		"omem-shared=0",
		"omem-unshared=" + strconv.Itoa(pending),
		"tot-mem=" + strconv.Itoa(qbuf+argvMem+pending),
		"events=" + events,
		"cmd=" + cmd,
		"user=default",
		"redir=" + strconv.FormatInt(redir, 10),
		"resp=" + strconv.Itoa(resp),
		"lib-name=" + libName,
		"lib-ver=" + libVer,
		"io-thread=0",
		"tot-net-in=" + strconv.FormatInt(netIn, 10),
		"tot-net-out=" + strconv.FormatInt(netOut, 10),
		"tot-cmds=" + strconv.FormatInt(c.commands.Load(), 10),
		"read-events=" + strconv.FormatInt(readEvents, 10),
		"avg-pipeline-len-sum=" + strconv.FormatInt(c.pipelineSum.Load(), 10),
		"avg-pipeline-len-cnt=" + strconv.FormatInt(c.pipelineCnt.Load(), 10),
	}
	return strings.Join(fields, " ")
}

// netTotals returns the connection's cumulative byte and read-event totals when
// the wrapped connection reports them (the server's counting wrapper does).
func (c *Client) netTotals() (in, out, readEvents int64) {
	if nc, ok := c.conn.(interface {
		NetIn() int64
		NetOut() int64
		ReadEvents() int64
	}); ok {
		return nc.NetIn(), nc.NetOut(), nc.ReadEvents()
	}
	return 0, 0, 0
}

// NoteCommand records one executed command (CLIENT INFO tot-cmds).
func (c *Client) NoteCommand() {
	c.commands.Add(1)
}

// NoteBurst records one completed read burst and its command count, the basis of
// the CLIENT INFO avg-pipeline-len fields.
func (c *Client) NoteBurst(commands int) {
	if commands <= 0 {
		return
	}
	c.pipelineSum.Add(int64(commands))
	c.pipelineCnt.Add(1)
}

// AddPausedWait records time parked by CLIENT PAUSE. The server subtracts the
// accumulated value from the wall-clock burst duration before recording INFO
// eventloop_duration_sum, so a park does not look like event-loop work.
func (c *Client) AddPausedWait(d time.Duration) {
	if d > 0 {
		c.pausedWaitNs.Add(int64(d))
	}
}

// TakePausedWait returns the accumulated pause wait and resets the accumulator.
func (c *Client) TakePausedWait() time.Duration {
	return time.Duration(c.pausedWaitNs.Swap(0))
}

// SetCommandInput records the input side of the command about to be served:
// bytes buffered but not yet parsed (qbuf), the spare read-buffer capacity
// (qbuf-free) and the argument byte total (argv-mem).
func (c *Client) SetCommandInput(buffered, free, argvMem int) {
	c.queryBuffered.Store(int64(buffered))
	c.queryFree.Store(int64(free))
	c.argvMem.Store(int64(argvMem))
}

// InputMemory returns the bytes attributed to this client's input side: the
// unparsed query bytes plus the current command's argument bytes. It is the
// pekoe counterpart of the per-client input figure C samples into the
// recent-peak ring (server.c:1038-1051) and reports as
// client_recent_max_input_buffer (server.c:1189-1197).
func (c *Client) InputMemory() int {
	return int(c.queryBuffered.Load() + c.argvMem.Load())
}

// OutputSnapshot returns the unsent output bytes and the pending frame count
// from one locked section. CLIENT LIST/INFO builds `omem`/`oll` from this pair
// so a line can never report bytes from one instant with a frame count from
// another when a write completes in between (G5).
func (c *Client) OutputSnapshot() (bytes, frames int) {
	c.outMu.Lock()
	defer c.outMu.Unlock()
	bytes = c.outBytes
	frames = len(c.outQueue) - c.outHead
	if c.outWriting {
		frames++
	}
	return bytes, frames
}

// flagsStringLocked renders the CLIENT INFO/LIST flags field in the SPEC order
// (client-list.md:52-58, networking.c:4134-4166): P b t R B d c u A U r e T C I,
// restricted to pekoe's reachable subset (R is ABSENT: no invalidation path).
// The literal N stands in when no flag is set. The caller must hold c.mu.
func (c *Client) flagsStringLocked() string {
	var b strings.Builder
	if len(c.subscribed) > 0 || len(c.patterns) > 0 {
		b.WriteByte('P')
	}
	if c.blocked {
		b.WriteByte('b')
	}
	if c.tracking {
		b.WriteByte('t')
	}
	if c.trackingBcast {
		b.WriteByte('B')
	}
	// close-after-reply: a self CLIENT KILL or the cross-protocol guard close
	// scheduled after the current reply.
	if c.closeAfterReply {
		b.WriteByte('c')
	}
	if c.noEvict {
		b.WriteByte('e')
	}
	if c.noTouch {
		b.WriteByte('T')
	}
	if b.Len() == 0 {
		return "N"
	}
	return b.String()
}

// ListString returns CLIENT LIST formatted string
// Format: id= addr= ... (same as INFO but one line per client)
func (c *Client) ListString() string {
	return c.InfoString()
}

// closeDrainGrace bounds how long Close waits for the writer to drain queued
// frames before closing the socket anyway. A healthy connection drains in
// microseconds; a stalled reader parks the writer inside conn.Write where no
// broadcast reaches it, so the wait must be bounded or Close deadlocks (B1).
var closeDrainGrace = 2 * time.Second

// maxRetainedQueueFrames bounds the outbound queue capacity a fully drained
// client keeps for reuse; a larger array left by a burst is released so an idle
// client does not pin it.
const maxRetainedQueueFrames = 1024

// Closed returns the channel closed when the client is going away: Close,
// CloseNow, an output-buffer-limit close, or a write error that closes the
// connection.
func (c *Client) Closed() <-chan struct{} { return c.closed }

// signalClosed closes the Closed channel exactly once.
func (c *Client) signalClosed() {
	c.closedOnce.Do(func() { close(c.closed) })
}

// SetPeerProbe installs the pause-liveness check: the connection reader's input
// drain, so bytes that arrive while a command is parked are buffered instead of
// losing a peer EOF. It is set before the connection starts serving commands.
func (c *Client) SetPeerProbe(fn func() bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.peerProbe = fn
}

// PeerAlive runs the installed pause-liveness check. A client without a probe
// (tests, fake connections) is treated as alive.
func (c *Client) PeerAlive() bool {
	c.mu.RLock()
	fn := c.peerProbe
	c.mu.RUnlock()
	return fn == nil || fn()
}

// Close closes the client's connection. Pending queued frames are drained
// before the socket is closed, for at most closeDrainGrace: after that the
// socket is closed first so a writer blocked in conn.Write (stalled reader)
// errors out and exits, and Close cannot deadlock behind it (B1).
func (c *Client) Close() error {
	c.closeOnce.Do(func() {
		c.signalClosed()
		c.outMu.Lock()
		c.outClosed = true
		c.outCond.Broadcast()
		c.outMu.Unlock()

		timer := time.NewTimer(closeDrainGrace)
		defer timer.Stop()
		select {
		case <-c.writerDone:
		case <-timer.C:
			// Release the writer: only a socket close unblocks a Write that is
			// parked on a stalled reader. CloseNow is unusable here because it
			// blocks in closeOnce.Do behind this body.
			_ = c.conn.Close()
			<-c.writerDone
		}
	})
	return c.conn.Close()
}

// CloseNow drops queued frames and closes the socket immediately (CLIENT KILL).
func (c *Client) CloseNow() error {
	c.closeOnce.Do(func() {
		c.signalClosed()
		c.outMu.Lock()
		c.outClosed = true
		c.outQueue = nil
		c.outHead = 0
		c.outBytes = 0
		c.outCond.Broadcast()
		c.outMu.Unlock()
		_ = c.conn.Close()
		<-c.writerDone
	})
	return nil
}

// ConfigureAuth installs the listener's credential pair on the connection. An
// empty password means the listener is nopass: the connection starts
// authenticated. A non-empty password makes the connection unauthenticated
// until Authenticate succeeds. The password is hashed once with SHA-256; the
// plaintext is not retained.
func (c *Client) ConfigureAuth(user, password string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if password == "" {
		c.authConfigured = false
		c.authUser = ""
		c.authenticated = true
		return
	}
	c.authConfigured = true
	c.authUser = user
	c.authPassHash = sha256.Sum256([]byte(password))
	c.authenticated = false
}

// AuthConfigured reports whether the listener requires a password.
func (c *Client) AuthConfigured() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.authConfigured
}

// AuthUser returns the configured username. A nopass connection reports the
// Redis default username, which the 2-argument AUTH form targets.
func (c *Client) AuthUser() string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if !c.authConfigured {
		return "default"
	}
	return c.authUser
}

// AuthRequired reports whether the connection must authenticate before an
// ordinary command may execute (C authRequired: configured and not yet
// authenticated).
func (c *Client) AuthRequired() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.authConfigured && !c.authenticated
}

// Authenticated reports the live per-connection authentication state.
func (c *Client) Authenticated() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.authenticated
}

// Authenticate checks a username/password pair against the listener's
// credentials. A nopass listener accepts the Redis default username with any
// password. On success the connection is marked authenticated; on failure the
// state is unchanged (an already-authenticated connection stays authenticated).
// The password compare is constant-time against the stored SHA-256 digest.
func (c *Client) Authenticate(user, password string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.authConfigured {
		if user != "default" {
			return false
		}
		c.authenticated = true
		return true
	}
	if user != c.authUser {
		return false
	}
	sum := sha256.Sum256([]byte(password))
	if subtle.ConstantTimeCompare(sum[:], c.authPassHash[:]) != 1 {
		return false
	}
	c.authenticated = true
	return true
}

// ResetAuth restores the accept-time authentication state. RESET calls it, so
// a password-protected connection becomes unauthenticated again while a nopass
// connection stays authenticated.
func (c *Client) ResetAuth() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.authenticated = !c.authConfigured
}
