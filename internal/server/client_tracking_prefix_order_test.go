package server

import (
	"reflect"
	"strings"
	"testing"
)

// Regression tests for C8-K1: C stores tracking prefixes in a per-client rax
// and iterates it in lexicographic byte order, both for CLIENT TRACKINGINFO
// (networking.c:4913-4926) and for the existing-prefix collision scan
// (tracking.c:94-133). The contract pins that order (client-introspection.md
// :60-62; conformance/vectors.md:1163-1169).

func TestTrackingInfoPrefixesUseRaxOrder(t *testing.T) {
	srv, client := newTrackingClient(t)

	// Insert in reverse lexicographic order: [z, a] must be reported as [a, z].
	mustOK(t, srv, client, "client", "tracking", "on", "bcast", "prefix", "z")
	mustOK(t, srv, client, "client", "tracking", "on", "bcast", "prefix", "a")

	if got := client.Tracking().Prefixes; !reflect.DeepEqual(got, []string{"a", "z"}) {
		t.Fatalf("prefix state = %v, want rax order [a z]", got)
	}
	want := "*6\r\n$5\r\nflags\r\n*2\r\n$2\r\non\r\n$5\r\nbcast\r\n" +
		"$8\r\nredirect\r\n:0\r\n$8\r\nprefixes\r\n*2\r\n$1\r\na\r\n$1\r\nz\r\n"
	if out := runClientCmd(t, srv, client, "client", "trackinginfo"); out != want {
		t.Fatalf("TRACKINGINFO = %q, want %q", out, want)
	}
}

// TRACKING ON BCAST with no PREFIX adds "" without a collision check; the rax
// order puts "" first (conformance/vectors.md:1168-1169).
func TestTrackingInfoEmptyPrefixUsesRaxOrder(t *testing.T) {
	srv, client := newTrackingClient(t)

	mustOK(t, srv, client, "client", "tracking", "on", "bcast", "prefix", "a")
	mustOK(t, srv, client, "client", "tracking", "on", "bcast")

	if got := client.Tracking().Prefixes; !reflect.DeepEqual(got, []string{"", "a"}) {
		t.Fatalf("prefix state = %v, want rax order [\"\" a]", got)
	}
	out := runClientCmd(t, srv, client, "client", "trackinginfo")
	wantSuffix := "$8\r\nprefixes\r\n*2\r\n$0\r\n\r\n$1\r\na\r\n"
	if !strings.HasSuffix(out, wantSuffix) {
		t.Fatalf("TRACKINGINFO = %q, want suffix %q", out, wantSuffix)
	}
}

// With two non-overlapping existing prefixes that both collide with the new
// one, the rax-order first (lexicographic) existing prefix is named.
func TestTrackingPrefixCollisionNamesRaxFirstExisting(t *testing.T) {
	srv, client := newTrackingClient(t)

	mustOK(t, srv, client, "client", "tracking", "on", "bcast", "prefix", "abd")
	mustOK(t, srv, client, "client", "tracking", "on", "bcast", "prefix", "abc")

	out := runClientCmd(t, srv, client, "client", "tracking", "on", "bcast", "prefix", "ab")
	want := "-ERR Prefix 'ab' overlaps with an existing prefix 'abc'. Prefixes for a single client must not overlap.\r\n"
	if out != want {
		t.Fatalf("collision reply = %q, want %q", out, want)
	}
}
