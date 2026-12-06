// @tag server
// @tag pause
// @tag test
package server

import (
	"strings"
	"testing"

	"github.com/eleksir/pekoe/internal/pubsub"
)

// TestClientPauseHugeTimeoutAccepted pins the C bound (timeout.c:173-177): a
// pause is rejected only when the millisecond deadline would overflow, so a
// 1e15 ms pause is accepted with +OK and stays active.
func TestClientPauseHugeTimeoutAccepted(t *testing.T) {
	srv, _ := newClientTestServer(t)
	client := pubsub.NewClient(newMockServerConn())

	if out := runClientCmd(t, srv, client, "client", "pause", "1000000000000000"); out != "+OK\r\n" {
		t.Fatalf("PAUSE 1e15 ms = %q, want +OK", out)
	}
	if !srv.pauseActive("publish") {
		t.Fatal("huge pause should be active")
	}
	if !srv.pauseActive("ping") {
		t.Fatal("ALL escalation missing: a default PAUSE applies to every command")
	}
	srv.unpauseClients()
}

// The saturation rule (A14): a timeout larger than time.Duration's ~292-year
// range is still accepted (+OK); only the internal deadline is saturated,
// which is wire-equivalent to C's millisecond arithmetic.
func TestClientPauseDurationOverflowSaturated(t *testing.T) {
	srv, _ := newClientTestServer(t)
	client := pubsub.NewClient(newMockServerConn())

	// maxClientPauseMillis + 1: one millisecond past time.Duration's range.
	if out := runClientCmd(t, srv, client, "client", "pause", "9223372036855"); out != "+OK\r\n" {
		t.Fatalf("PAUSE just past the Duration range = %q, want +OK", out)
	}
	if !srv.pauseActive("publish") {
		t.Fatal("saturated pause should be active")
	}
	srv.unpauseClients()
}

// TestClientPauseEpochOverflowRejected pins the only rejection case: a timeout
// whose millisecond deadline overflows the C `now + tval` arithmetic.
func TestClientPauseEpochOverflowRejected(t *testing.T) {
	srv, _ := newClientTestServer(t)
	client := pubsub.NewClient(newMockServerConn())

	out := runClientCmd(t, srv, client, "client", "pause", "9223372036854775807")
	if !strings.Contains(out, "timeout is out of range") {
		t.Fatalf("PAUSE MaxInt64 ms = %q, want \"timeout is out of range\"", out)
	}
	if srv.pauseActive("publish") {
		t.Fatal("a rejected pause must not become active")
	}
}
