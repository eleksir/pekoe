package server

import (
	"strings"
	"testing"

	"github.com/eleksir/pekoe/internal/pubsub"
)

// Regression tests for C7-N3: command, subcommand and option tokens are matched
// with C's byte-wise ASCII case folding (dictSdsCaseHash/dictSdsKeyCaseCompare,
// server.c:439,677-686) — "not by rewriting the argument to lowercase"
// (model/features/connection.md:66-67). Unicode look-alikes whose Unicode
// lowercase mapping is an ASCII letter must therefore stay unknown.
func TestCommandNamesFoldASCIIOnly(t *testing.T) {
	cases := []struct {
		name string
		args []string
		want string
	}{
		// U+0130 LATIN CAPITAL LETTER I WITH DOT ABOVE lowercases to 'i'.
		{"info", []string{"\u0130NFO", "server"}, "-ERR unknown command "},
		// U+212A KELVIN SIGN lowercases to 'k'.
		{"ping", []string{"PI\u212aNG"}, "-ERR unknown command "},
		// Subcommand token only: the container is ASCII, the subcommand is not.
		{"client subcommand", []string{"client", "\u0130D"}, "-ERR unknown subcommand "},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv, _ := newRealHubServer(t)
			client := pubsub.NewClient(newMockServerConn())
			defer func() { _ = client.Close() }()

			out := runClientCmd(t, srv, client, tc.args...)
			if !strings.HasPrefix(out, tc.want) {
				t.Fatalf("%v = %q, want prefix %q", tc.args, out, tc.want)
			}
		})
	}

	// Option tokens fold ASCII only too: a KELVIN SIGN is not an ASCII 'k'.
	t.Run("tracking option", func(t *testing.T) {
		srv, _ := newRealHubServer(t)
		client := pubsub.NewClient(newMockServerConn())
		defer func() { _ = client.Close() }()

		out := runClientCmd(t, srv, client, "client", "tracking", "on", "OPT\u0130N")
		if out != "-ERR syntax error\r\n" {
			t.Fatalf("TRACKING ON OPT<U+0130>N = %q, want syntax error", out)
		}
	})
}
