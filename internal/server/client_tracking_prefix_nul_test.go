package server

import (
	"strings"
	"testing"
)

// Regression test for SPEC R207b: the two prefix-collision errors render the
// prefixes with C %s (tracking.c:106-110,123-127), which stops at the first
// NUL. The stored prefixes keep their bytes (CLIENT TRACKINGINFO is
// binary-safe), but the error text must not leak a raw NUL or the bytes after
// it.
func TestTrackingPrefixCollisionStopsAtNUL(t *testing.T) {
	t.Run("provided-vs-provided", func(t *testing.T) {
		srv, client := newTrackingClient(t)
		out := runClientCmd(t, srv, client,
			"client", "tracking", "on", "bcast",
			"prefix", "a\x00b", "prefix", "a\x00bc")
		want := "-ERR Prefix 'a' overlaps with another provided prefix 'a'. " +
			"Prefixes for a single client must not overlap.\r\n"
		if out != want {
			t.Fatalf("collision reply = %q, want %q", out, want)
		}
		if strings.ContainsRune(out, 0) {
			t.Fatalf("reply contains a raw NUL: %q", out)
		}
	})

	t.Run("provided-vs-existing", func(t *testing.T) {
		srv, client := newTrackingClient(t)
		mustOK(t, srv, client, "client", "tracking", "on", "bcast", "prefix", "a\x00b")
		out := runClientCmd(t, srv, client,
			"client", "tracking", "on", "bcast", "prefix", "a\x00bc")
		want := "-ERR Prefix 'a' overlaps with an existing prefix 'a'. " +
			"Prefixes for a single client must not overlap.\r\n"
		if out != want {
			t.Fatalf("collision reply = %q, want %q", out, want)
		}
		if strings.ContainsRune(out, 0) {
			t.Fatalf("reply contains a raw NUL: %q", out)
		}
	})
}
