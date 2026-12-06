// @tag server
// @tag pubsub
package server

import (
	"strings"
	"testing"

	"github.com/eleksir/pekoe/internal/glob"
	"github.com/eleksir/pekoe/internal/pubsub"
)

// runClientCmdWire runs a command like runClientCmd and returns the wire
// output produced FOR THE CLIENT: subscribe-family acks and publish frames
// travel through the client's serialized queue into its own connection, so
// the caller passes the client's mock conn and the helper drains it.
func runClientCmdWire(t *testing.T, srv *Server, client *pubsub.Client, conn *mockServerConn, args ...string) string {
	t.Helper()
	before := conn.writer.Len()
	runClientCmd(t, srv, client, args...)
	client.WaitOutput()
	return conn.writer.String()[before:]
}

func TestSubscribeAcksAreUnconditionalAndTotal(t *testing.T) {
	srv, hub := newRealHubServer(t)
	conn := newMockServerConn()
	client := pubsub.NewClient(conn)
	hub.RegisterClient(client)

	out := runClientCmdWire(t, srv, client, conn, "subscribe", "news")
	if out != "*3\r\n$9\r\nsubscribe\r\n$4\r\nnews\r\n:1\r\n" {
		t.Fatalf("first SUBSCRIBE = %q", out)
	}
	// Duplicate subscribe is still acknowledged and count stays 1.
	out = runClientCmdWire(t, srv, client, conn, "subscribe", "news")
	if out != "*3\r\n$9\r\nsubscribe\r\n$4\r\nnews\r\n:1\r\n" {
		t.Fatalf("duplicate SUBSCRIBE = %q", out)
	}
	// Pattern ack count spans channels + patterns.
	out = runClientCmdWire(t, srv, client, conn, "psubscribe", "p.*")
	if out != "*3\r\n$10\r\npsubscribe\r\n$3\r\np.*\r\n:2\r\n" {
		t.Fatalf("PSUBSCRIBE count = %q", out)
	}
}

func TestSubscribeEmptyChannel(t *testing.T) {
	srv, hub := newRealHubServer(t)
	conn := newMockServerConn()
	client := pubsub.NewClient(conn)
	hub.RegisterClient(client)

	out := runClientCmdWire(t, srv, client, conn, "subscribe", "")
	if out != "*3\r\n$9\r\nsubscribe\r\n$0\r\n\r\n:1\r\n" {
		t.Fatalf("SUBSCRIBE empty channel = %q", out)
	}
	if hub.ChannelCount("") != 1 {
		t.Fatalf("empty channel should be registered, count=%d", hub.ChannelCount(""))
	}
}

func TestUnsubscribeAcksNamedAndMassMiss(t *testing.T) {
	srv, hub := newRealHubServer(t)
	conn := newMockServerConn()
	client := pubsub.NewClient(conn)
	hub.RegisterClient(client)

	// Named unsubscribe of a never-subscribed channel is still acknowledged.
	out := runClientCmdWire(t, srv, client, conn, "unsubscribe", "news")
	if out != "*3\r\n$11\r\nunsubscribe\r\n$4\r\nnews\r\n:0\r\n" {
		t.Fatalf("UNSUBSCRIBE unsubscribed = %q", out)
	}

	// Mass unsubscribe with no channels and one pattern: null target, pattern count.
	// The null ack involves no registry mutation, so it flows through the writer.
	if _, err := hub.PatternSubscribe(client, "p.*"); err != nil {
		t.Fatal(err)
	}
	out = runClientCmd(t, srv, client, "unsubscribe")
	if out != "*3\r\n$11\r\nunsubscribe\r\n$-1\r\n:1\r\n" {
		t.Fatalf("mass UNSUBSCRIBE miss = %q", out)
	}

	// Mass punsubscribe with no patterns and one channel: null target, channel count.
	client2 := pubsub.NewClient(newMockServerConn())
	hub.RegisterClient(client2)
	hub.Subscribe(client2, "news")
	out = runClientCmd(t, srv, client2, "punsubscribe")
	if out != "*3\r\n$12\r\npunsubscribe\r\n$-1\r\n:1\r\n" {
		t.Fatalf("mass PUNSUBSCRIBE miss = %q", out)
	}
}

func TestPubsubNumpatDistinctPatterns(t *testing.T) {
	srv, hub := newRealHubServer(t)
	a := pubsub.NewClient(newMockServerConn())
	b := pubsub.NewClient(newMockServerConn())
	hub.RegisterClient(a)
	hub.RegisterClient(b)
	if _, err := hub.PatternSubscribe(a, "p.*"); err != nil {
		t.Fatal(err)
	}
	if _, err := hub.PatternSubscribe(b, "p.*"); err != nil {
		t.Fatal(err)
	}

	if out := runClientCmd(t, srv, nil, "pubsub", "numpat"); out != ":1\r\n" {
		t.Fatalf("NUMPAT should count distinct patterns, got %q", out)
	}
	if out := runClientCmd(t, srv, nil, "pubsub", "numsub"); out != "*0\r\n" {
		t.Fatalf("bare NUMSUB = %q", out)
	}
}

func TestPubsubChannelsEmptyPattern(t *testing.T) {
	srv, hub := newRealHubServer(t)
	client := pubsub.NewClient(newMockServerConn())
	hub.RegisterClient(client)
	hub.Subscribe(client, "")
	hub.Subscribe(client, "news")

	out := runClientCmd(t, srv, nil, "pubsub", "channels", "")
	if out != "*1\r\n$0\r\n\r\n" {
		t.Fatalf("CHANNELS empty pattern = %q", out)
	}
	out = runClientCmd(t, srv, nil, "pubsub", "channels")
	if !strings.HasPrefix(out, "*2\r\n") {
		t.Fatalf("CHANNELS all should include both channels: %q", out)
	}
}

func TestPubsubHelpAndUnknown(t *testing.T) {
	srv, _ := newRealHubServer(t)

	out := runClientCmd(t, srv, nil, "pubsub", "help")
	if !strings.HasPrefix(out, "*14\r\n") {
		t.Fatalf("PUBSUB HELP should be a 14-element array: %q", out)
	}
	if !strings.Contains(out, "+PUBSUB <subcommand> [<arg> [value] [opt] ...]. Subcommands are:\r\n") {
		t.Fatalf("PUBSUB HELP header missing: %q", out)
	}
	out = runClientCmd(t, srv, nil, "pubsub", "BOGUS")
	if out != "-ERR unknown subcommand 'BOGUS'. Try PUBSUB HELP.\r\n" {
		t.Fatalf("PUBSUB unknown = %q", out)
	}
}

func TestGlobRedisSemantics(t *testing.T) {
	cases := []struct {
		pattern string
		s       string
		want    bool
	}{
		{"[abc]", "b", true},
		{"[abc]", "d", false},
		{"[^abc]", "d", true},
		{"[^abc]", "a", false},
		{"[a-z]", "m", true},
		{"[a-z]", "A", false},
		{"[z-a]", "m", true},
		{`\*`, "*", true},
		{`\*`, "x", false},
		{`a\?c`, "a?c", true},
		{`a\?c`, "abc", false},
		{"*", "", false},
	}
	for _, tc := range cases {
		if got := glob.Match(tc.pattern, tc.s); got != tc.want {
			t.Fatalf("glob.Match(%q,%q)=%v want %v", tc.pattern, tc.s, got, tc.want)
		}
	}
}
