// @tag server
// @tag client
// @tag test
package server

import (
	"strings"
	"testing"

	"github.com/eleksir/pekoe/internal/pubsub"
)

// TestClientInfoCloseAfterReplyFlag pins the `c` flag (A19): a connection
// scheduled to close after its reply (CLIENT KILL self, cross-protocol guard)
// surfaces `c` in CLIENT INFO/LIST instead of being unreachable.
func TestClientInfoCloseAfterReplyFlag(t *testing.T) {
	client := pubsub.NewClient(newMockServerConn())
	defer func() { _ = client.Close() }()

	if strings.Contains(client.InfoString(), " flags=c ") {
		t.Fatal("c flag set before any close-after-reply")
	}
	client.MarkCloseAfterReply()
	if !strings.Contains(client.InfoString(), " flags=c ") {
		t.Fatalf("c flag missing after MarkCloseAfterReply: %q", client.InfoString())
	}
}

// TestClientInfoFlagsOrder pins the SPEC flag order (client-list.md:52-58,
// networking.c:4134-4166): P b t R B d c u A U r e T C I — for pekoe's
// reachable subset: P, b, t, B, c, e, T (R is ABSENT).
func TestClientInfoFlagsOrder(t *testing.T) {
	client := pubsub.NewClient(newMockServerConn())
	defer func() { _ = client.Close() }()

	client.AddSubscription("news")           // P
	client.SetTracking(pubsub.TrackingState{ // t B
		Enabled: true,
		Bcast:   true,
	})
	client.MarkCloseAfterReply() // c
	client.SetNoEvict(true)      // e
	client.SetNoTouch(true)      // T

	const want = " flags=PtBceT "
	got := client.InfoString()
	if !strings.Contains(got, want) {
		t.Fatalf("flags = %q, want %q in the SPEC order", got, want)
	}
}
