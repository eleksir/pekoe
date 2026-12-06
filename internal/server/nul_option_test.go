package server

import (
	"errors"
	"strings"
	"testing"

	"github.com/eleksir/pekoe/internal/pubsub"
)

// Regression tests for C7-N2: C matches option and INFO-section tokens with
// strcasecmp on the NUL-terminated sds, so an embedded NUL ends the token and
// "ON\x00x" is "on" (see client-list.md:78, hello.md:49, info.md:51 and
// spec.project.md § Truncation rules). Each row runs on a fresh client so the
// state changes of one row cannot mask another.
func TestNulTerminatedOptionTokens(t *testing.T) {
	cases := []struct {
		name string
		args []string
		want string
	}{
		{"client reply on", []string{"client", "reply", "ON\x00x"}, "+OK\r\n"},
		{"client no-evict on", []string{"client", "no-evict", "on\x00x"}, "+OK\r\n"},
		{"client no-touch off", []string{"client", "no-touch", "OFF\x00x"}, "+OK\r\n"},
		{"client pause all", []string{"client", "pause", "1", "all\x00x"}, "+OK\r\n"},
		{"client unblock reason", []string{"client", "unblock", "1", "timeout\x00x"}, ":0\r\n"},
		{"hello auth option", []string{"hello", "3", "auth\x00x", "default", "x"}, "%7\r\n"},
		{"hello setname option", []string{"hello", "3", "setname\x00x", "nm"}, "%7\r\n"},
		{"client kill type value", []string{"client", "kill", "TYPE", "normal\x00x"}, ":0\r\n"},
		{"client kill skipme value", []string{"client", "kill", "SKIPME", "yes\x00x"}, ":0\r\n"},
		{"client list type value", []string{"client", "list", "TYPE", "normal\x00x"}, "$0\r\n\r\n"},
		{"client setinfo attr", []string{"client", "setinfo", "lib-name\x00x", "v"}, "+OK\r\n"},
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

	t.Run("info section name", func(t *testing.T) {
		srv, _ := newRealHubServer(t)
		out := srv.buildInfo([][]byte{[]byte("server\x00x")})
		if !strings.HasPrefix(out, "# Server\r\n") {
			t.Fatalf("INFO server<NUL>x = %q, want the Server section", out)
		}
	})

	t.Run("tracking option", func(t *testing.T) {
		srv, _ := newRealHubServer(t)
		client := pubsub.NewClient(newMockServerConn())
		defer func() { _ = client.Close() }()
		if out := runClientCmd(t, srv, client, "client", "tracking", "on", "optin\x00x"); out != "+OK\r\n" {
			t.Fatalf("TRACKING ON optin<NUL>x = %q, want +OK", out)
		}
	})

	// The cross-protocol guard compares argv[0] with strcasecmp inside `if (!cmd)`
	// and returns before lastcmd is assigned (server.c:4501-4515).
	t.Run("cross-protocol guard", func(t *testing.T) {
		srv, hub := newRealHubServer(t)
		client := pubsub.NewClient(newMockServerConn())
		hub.RegisterClient(client)
		defer hub.UnregisterClient(client)

		runClientCmd(t, srv, client, "ping")
		w := NewConnWriter(newMockServerConn())
		cmd := &Command{Args: [][]byte{[]byte("POST\x00x")}}
		if err := srv.processCommand(client, cmd, w); !errors.Is(err, ErrCloseConnection) {
			t.Fatalf("POST<NUL>x guard error = %v, want ErrCloseConnection", err)
		}
		if got := cmdField(client.InfoString()); got != "cmd=ping" {
			t.Fatalf("guard changed lastcmd: %s, want cmd=ping unchanged", got)
		}
	})
}

// TestNulPreservedForStoredValues guards the other side of C7-N2: tokens C
// compares byte-exactly (the AUTH username, the CLIENT KILL USER value) and
// values it stores verbatim must keep their full bytes.
func TestNulPreservedForStoredValues(t *testing.T) {
	srv, _ := newRealHubServer(t)
	client := pubsub.NewClient(newMockServerConn())
	defer func() { _ = client.Close() }()

	// ACLGetUserByName takes an explicit length (acl.c:1456-1461), so a NUL
	// suffix is not the default user.
	out := runClientCmd(t, srv, client, "hello", "3", "auth", "default\x00x", "p")
	if !strings.HasPrefix(out, "-WRONGPASS ") {
		t.Fatalf("HELLO AUTH default<NUL>x = %q, want WRONGPASS", out)
	}
	out = runClientCmd(t, srv, client, "client", "kill", "USER", "default\x00x")
	if !strings.HasPrefix(out, "-ERR No such user ") {
		t.Fatalf("CLIENT KILL USER default<NUL>x = %q, want the no-such-user error", out)
	}
}
