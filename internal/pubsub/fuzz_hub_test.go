// @tag pubsub
// @tag fuzz
package pubsub

import (
	"io"
	"net"
	"testing"
	"time"

	"github.com/eleksir/pekoe/internal/glob"
)

// fuzzDiscardConn is a net.Conn that discards writes, so a client's writer
// goroutine never blocks or retains unbounded output during a fuzz run.
type fuzzDiscardConn struct{}

func (fuzzDiscardConn) Read([]byte) (int, error)         { return 0, io.EOF }
func (fuzzDiscardConn) Write(p []byte) (int, error)      { return len(p), nil }
func (fuzzDiscardConn) Close() error                     { return nil }
func (fuzzDiscardConn) LocalAddr() net.Addr              { return fuzzAddr("local") }
func (fuzzDiscardConn) RemoteAddr() net.Addr             { return fuzzAddr("remote") }
func (fuzzDiscardConn) SetDeadline(time.Time) error      { return nil }
func (fuzzDiscardConn) SetReadDeadline(time.Time) error  { return nil }
func (fuzzDiscardConn) SetWriteDeadline(time.Time) error { return nil }

type fuzzAddr string

func (a fuzzAddr) Network() string { return "tcp" }
func (a fuzzAddr) String() string  { return string(a) }

const (
	opSubscribe byte = iota
	opUnsubscribe
	opPatternSubscribe
	opPatternUnsubscribe
	opCollectDeliveries
	opPublish
	opUnsubscribeAll
	opCount
)

// encodeHubOp encodes one operation as kind, client, length, target.
func encodeHubOp(kind, client byte, target string) []byte {
	if len(target) > 32 {
		target = target[:32]
	}
	out := []byte{kind, client, byte(len(target))} //nolint:gosec // target is capped at 32 bytes
	return append(out, target...)
}

// FuzzHubInvariants drives random pub/sub operation sequences against the real
// Hub and checks the SPEC's registry invariants after every operation:
//
//   - the server registry and each client's view agree in both directions;
//   - counts and channel/pattern listings match that expected state;
//   - CollectDeliveries returns exactly the direct plus glob-matching
//     (pattern, client) deliveries, each attributed correctly.
//
//nolint:cyclop // one switch arm per operation kind
func FuzzHubInvariants(f *testing.F) {
	seeds := [][]byte{
		{},
		encodeHubOp(opSubscribe, 0, "news"),
		encodeHubOp(opPatternSubscribe, 0, "n*"),
		append(encodeHubOp(opSubscribe, 0, "news"), encodeHubOp(opPublish, 0, "news")...),
		append(encodeHubOp(opPatternSubscribe, 1, "*"), encodeHubOp(opCollectDeliveries, 0, "news")...),
		append(encodeHubOp(opSubscribe, 0, ""), encodeHubOp(opCollectDeliveries, 0, "")...),
		append(encodeHubOp(opSubscribe, 0, "news"), encodeHubOp(opUnsubscribe, 0, "news")...),
		append(encodeHubOp(opPatternSubscribe, 0, "a"), encodeHubOp(opUnsubscribeAll, 0, "")...),
	}
	for _, s := range seeds {
		f.Add(s)
	}

	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 4096 {
			return
		}
		const clientCount = 4
		hub := NewHub()
		clients := make([]*Client, clientCount)
		for i := range clients {
			clients[i] = NewClient(fuzzDiscardConn{})
			hub.RegisterClient(clients[i])
			defer func(c *Client) { _ = c.Close() }(clients[i])
		}

		// The invariant sweep is quadratic in the operation count: after every op
		// it re-checks every existing channel against every client pattern, so a
		// 4 KiB input (~1300 operations) makes one input expensive and corpus
		// minimization take seconds. Depth comes from the operation mix, not from
		// thousands of repeats: cap the count per input.
		const maxOps = 64
		for ops := 0; len(data) >= 3 && ops < maxOps; ops++ {
			kind, clientIdx, n := data[0], int(data[1])%clientCount, int(data[2])
			data = data[3:]
			if n > len(data) {
				n = len(data)
			}
			target := string(data[:n])
			data = data[n:]
			client := clients[clientIdx]

			switch kind % opCount {
			case opSubscribe:
				hub.Subscribe(client, target)
			case opUnsubscribe:
				hub.Unsubscribe(client, target)
			case opPatternSubscribe:
				_, _ = hub.PatternSubscribe(client, target)
			case opPatternUnsubscribe:
				hub.PatternUnsubscribe(client, target)
			case opCollectDeliveries:
				_ = hub.CollectDeliveries(target)
			case opPublish:
				hub.Publish(target, []byte("m"))
			case opUnsubscribeAll:
				hub.UnsubscribeAll(client)
			}

			assertHubInvariants(t, hub, clients)
		}
	})
}

//nolint:cyclop // several independent registry assertions
func assertHubInvariants(t *testing.T, hub *Hub, clients []*Client) {
	t.Helper()

	// Expected state derived only from the clients' views.
	expChannels := make(map[string]map[*Client]struct{})
	expPatterns := make(map[string]map[*Client]struct{})
	for _, c := range clients {
		channels := c.GetChannels()
		patterns := c.GetPatterns()
		for _, ch := range channels {
			addClient(expChannels, ch, c)
		}
		for _, p := range patterns {
			addClient(expPatterns, p, c)
		}
		if got, want := c.IsPubsub(), len(channels)+len(patterns) > 0; got != want {
			t.Fatalf("client %d IsPubsub = %v, want %v", c.ID(), got, want)
		}
	}

	assertRegistryMatches(t, "channel", hub.subs, expChannels)
	assertRegistryMatches(t, "pattern", patternClients(hub), expPatterns)

	if got, want := hub.TotalChannels(), len(expChannels); got != want {
		t.Fatalf("TotalChannels = %d, want %d", got, want)
	}
	if got, want := hub.PatternCount(), len(expPatterns); got != want {
		t.Fatalf("PatternCount = %d, want %d", got, want)
	}

	// Every channel that exists must report exact counts and deliveries.
	for ch := range expChannels {
		if got, want := hub.ChannelCount(ch), len(expChannels[ch]); got != want {
			t.Fatalf("ChannelCount(%q) = %d, want %d", ch, got, want)
		}

		wantDeliveries := 0
		for _, c := range clients {
			if containsString(c.GetChannels(), ch) {
				wantDeliveries++
			}
			for _, p := range c.GetPatterns() {
				if glob.Match(p, ch) {
					wantDeliveries++
				}
			}
		}

		deliveries := hub.CollectDeliveries(ch)
		if len(deliveries) != wantDeliveries {
			t.Fatalf("CollectDeliveries(%q) returned %d deliveries, want %d", ch, len(deliveries), wantDeliveries)
		}
		for _, d := range deliveries {
			if !d.ViaPattern {
				if !containsString(d.Client.GetChannels(), ch) {
					t.Fatalf("direct delivery to a client not subscribed to %q", ch)
				}
				continue
			}
			if !containsString(d.Client.GetPatterns(), d.Pattern) {
				t.Fatalf("pattern delivery %q to a client without that pattern", d.Pattern)
			}
			if !glob.Match(d.Pattern, ch) {
				t.Fatalf("pattern delivery %q does not match channel %q", d.Pattern, ch)
			}
		}
	}

	assertStringSet(t, "AllChannels", hub.AllChannels(), keys(expChannels))
	assertStringSet(t, "ChannelList(\"*\")", hub.ChannelList("*"), globFiltered(expChannels, "*"))

	emptyChannels := make([]string, 0, 1)
	for ch := range expChannels {
		if ch == "" {
			emptyChannels = append(emptyChannels, ch)
		}
	}
	assertStringSet(t, "ChannelList(\"\")", hub.ChannelList(""), emptyChannels)
}

func addClient(m map[string]map[*Client]struct{}, key string, c *Client) {
	if m[key] == nil {
		m[key] = make(map[*Client]struct{})
	}
	m[key][c] = struct{}{}
}

// patternClients flattens the hub's pattern registry into the same shape as the
// expected map so one comparator covers both registries.
func patternClients(hub *Hub) map[string]map[*Client]struct{} {
	out := make(map[string]map[*Client]struct{}, len(hub.patterns))
	for p, entry := range hub.patterns {
		out[p] = entry.clients
	}
	return out
}

func assertRegistryMatches(t *testing.T, name string, got, want map[string]map[*Client]struct{}) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s registry has %d entries, want %d", name, len(got), len(want))
	}
	for key, wantClients := range want {
		gotClients, ok := got[key]
		if !ok {
			t.Fatalf("%s registry is missing %q", name, key)
		}
		if len(gotClients) != len(wantClients) {
			t.Fatalf("%s registry %q has %d clients, want %d", name, key, len(gotClients), len(wantClients))
		}
		for c := range wantClients {
			if _, ok := gotClients[c]; !ok {
				t.Fatalf("%s registry %q is missing client %d", name, key, c.ID())
			}
		}
	}
	for key := range got {
		if _, ok := want[key]; !ok {
			t.Fatalf("%s registry has an unexpected entry %q", name, key)
		}
	}
}

func containsString(list []string, want string) bool {
	for _, s := range list {
		if s == want {
			return true
		}
	}
	return false
}

func keys(m map[string]map[*Client]struct{}) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

func globFiltered(m map[string]map[*Client]struct{}, pattern string) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		if glob.Match(pattern, k) {
			out = append(out, k)
		}
	}
	return out
}

func assertStringSet(t *testing.T, name string, got, want []string) {
	t.Helper()
	set := make(map[string]struct{}, len(got))
	for _, s := range got {
		set[s] = struct{}{}
	}
	if len(set) != len(got) {
		t.Fatalf("%s returned duplicate entries: %v", name, got)
	}
	if len(set) != len(want) {
		t.Fatalf("%s = %v, want %v", name, got, want)
	}
	for _, s := range want {
		if _, ok := set[s]; !ok {
			t.Fatalf("%s = %v, missing %q", name, got, s)
		}
	}
}
