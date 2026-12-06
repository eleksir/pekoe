// @tag server
// @tag client
package server

import (
	"strconv"
	"testing"

	"github.com/eleksir/pekoe/internal/pubsub"
)

// An empty ADDR/LADDR is a real filter value in Redis: getClientPeerId() and
// getClientSockname() never return "", so CLIENT KILL ADDR "" / LADDR "" must
// match nobody. The old-form address is a lookup, so an empty address must
// reply "No such client" rather than kill every connection.
func TestClientKillEmptyAddressMatchesNothing(t *testing.T) {
	srv, hub := newRealHubServer(t)

	current := pubsub.NewClient(newMockServerConn())
	current.SetName("current")
	hub.RegisterClient(current)
	t.Cleanup(func() { _ = current.Close() })

	target := pubsub.NewClient(newMockServerConn())
	target.SetName("target")
	hub.RegisterClient(target)
	t.Cleanup(func() { _ = target.Close() })

	cases := []struct {
		name string
		args []string
		want string
	}{
		{"new form ADDR", []string{"client", "kill", "ADDR", ""}, ":0\r\n"},
		{"new form LADDR", []string{"client", "kill", "LADDR", ""}, ":0\r\n"},
		{"old form", []string{"client", "kill", ""}, "-ERR No such client\r\n"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if out := runClientCmd(t, srv, current, tc.args...); out != tc.want {
				t.Fatalf("CLIENT KILL %s = %q, want %q", tc.name, out, tc.want)
			}
			if hub.GetClient(target.ID()) == nil {
				t.Fatal("empty address filter killed an unrelated client")
			}
			if hub.GetClient(current.ID()) == nil {
				t.Fatal("empty address filter killed the issuing client")
			}
		})
	}
}

// Regression tests for C8-K2 / SPEC-R204: C compares ADDR/LADDR filters with
// strcmp (networking.c:4604-4605), which stops at an embedded NUL, so the
// truncated prefix matches. The old-form address uses the same compare.
func TestClientKillAddressStopsAtNul(t *testing.T) {
	srv, hub := newRealHubServer(t)

	current := pubsub.NewClient(newMockServerConn())
	hub.RegisterClient(current)
	t.Cleanup(func() { _ = current.Close() })

	killOne := func(t *testing.T, args ...string) {
		t.Helper()
		target := pubsub.NewClient(newMockServerConn())
		hub.RegisterClient(target)
		t.Cleanup(func() { _ = target.Close() })
		if out := runClientCmd(t, srv, current, args...); out != ":1\r\n" {
			t.Fatalf("CLIENT KILL %v = %q, want :1", args, out)
		}
		if hub.GetClient(target.ID()) != nil {
			t.Fatalf("CLIENT KILL %v did not kill the matching target", args)
		}
	}

	t.Run("ADDR", func(t *testing.T) {
		killOne(t, "client", "kill", "ADDR", "127.0.0.1:12345\x00junk")
	})
	t.Run("LADDR", func(t *testing.T) {
		killOne(t, "client", "kill", "LADDR", "127.0.0.1:6379\x00junk")
	})
	t.Run("old form", func(t *testing.T) {
		target := pubsub.NewClient(newMockServerConn())
		hub.RegisterClient(target)
		t.Cleanup(func() { _ = target.Close() })
		if out := runClientCmd(t, srv, current, "client", "kill", "127.0.0.1:12345\x00junk"); out != "+OK\r\n" {
			t.Fatalf("old-form NUL address = %q, want +OK", out)
		}
		if hub.GetClient(target.ID()) != nil {
			t.Fatal("old-form NUL address did not kill the matching target")
		}
	})
	t.Run("non-matching prefix", func(t *testing.T) {
		target := pubsub.NewClient(newMockServerConn())
		hub.RegisterClient(target)
		t.Cleanup(func() { _ = target.Close() })
		if out := runClientCmd(t, srv, current, "client", "kill", "ADDR", "127.0.0.1:1\x00junk"); out != ":0\r\n" {
			t.Fatalf("non-matching NUL address = %q, want :0", out)
		}
		if hub.GetClient(target.ID()) == nil {
			t.Fatal("non-matching NUL address killed a client")
		}
	})
}

// TestClientKillUnregistersSubscribedVictim guards C8-K8: the victim cleanup is
// one atomic UnregisterClient (registry + every channel/pattern registry + the
// victim's own sets), with no separate UnsubscribeAll window that an in-flight
// SUBSCRIBE could re-enter.
func TestClientKillUnregistersSubscribedVictim(t *testing.T) {
	srv, hub := newRealHubServer(t)

	current := pubsub.NewClient(newMockServerConn())
	hub.RegisterClient(current)
	t.Cleanup(func() { _ = current.Close() })

	victim := pubsub.NewClient(newMockServerConn())
	hub.RegisterClient(victim)
	t.Cleanup(func() { _ = victim.Close() })
	if !hub.SubscribeOrdered(victim, "news") || !hub.PatternSubscribeOrdered(victim, "news.*") {
		t.Fatal("victim subscriptions failed")
	}

	out := runClientCmd(t, srv, current, "client", "kill", "ID", strconv.FormatUint(victim.ID(), 10))
	if out != ":1\r\n" {
		t.Fatalf("CLIENT KILL ID victim = %q, want :1", out)
	}
	if hub.GetClient(victim.ID()) != nil {
		t.Fatal("victim still registered after CLIENT KILL")
	}
	if got := hub.ChannelCount("news"); got != 0 {
		t.Fatalf("channel subscribers after KILL = %d, want 0", got)
	}
	if got := hub.PatternCount(); got != 0 {
		t.Fatalf("pattern entries after KILL = %d, want 0", got)
	}
	if got := victim.TotalSubscriptionCount(); got != 0 {
		t.Fatalf("victim subscription count after KILL = %d, want 0", got)
	}
	if n := hub.PublishOrdered(nil, true, "news", []byte("m")); n != 0 {
		t.Fatalf("publish after KILL counted %d delivery attempts, want 0", n)
	}
}
