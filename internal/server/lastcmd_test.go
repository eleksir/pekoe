// @tag server
// @tag test
package server

import (
	"errors"
	"strings"
	"testing"

	"github.com/eleksir/pekoe/internal/pubsub"
)

// cmdField extracts the `cmd=` field from a CLIENT INFO/LIST line.
func cmdField(line string) string {
	for _, f := range strings.Fields(line) {
		if strings.HasPrefix(f, "cmd=") {
			return f
		}
	}
	return "<none>"
}

// TestLastCommandNullForUnknown pins G2: the lookup result is assigned to
// `lastcmd` before existence/arity (server.c:4515-4524), so an unknown command
// and an unknown container subcommand render `cmd=NULL`, while a known command
// rejected for arity or a bare container keeps its fullname. The cross-protocol
// guard (post/host:) leaves `lastcmd` unchanged (routing.md:65-69).
func TestLastCommandNullForUnknown(t *testing.T) {
	srv, hub := newRealHubServer(t)
	client := pubsub.NewClient(newMockServerConn())
	hub.RegisterClient(client)
	defer hub.UnregisterClient(client)

	runClientCmd(t, srv, client, "ping")
	if got := cmdField(client.InfoString()); got != "cmd=ping" {
		t.Fatalf("after PING: %s, want cmd=ping", got)
	}

	runClientCmd(t, srv, client, "bogus")
	if got := cmdField(client.InfoString()); got != "cmd=NULL" {
		t.Fatalf("after unknown command: %s, want cmd=NULL", got)
	}

	runClientCmd(t, srv, client, "client", "bogus")
	if got := cmdField(client.InfoString()); got != "cmd=NULL" {
		t.Fatalf("after unknown subcommand: %s, want cmd=NULL", got)
	}

	runClientCmd(t, srv, client, "client", "id", "x")
	if got := cmdField(client.InfoString()); got != "cmd=client|id" {
		t.Fatalf("after arity-rejected known subcommand: %s, want cmd=client|id", got)
	}

	runClientCmd(t, srv, client, "client")
	if got := cmdField(client.InfoString()); got != "cmd=client" {
		t.Fatalf("after bare CLIENT: %s, want cmd=client", got)
	}

	// The cross-protocol guard closes the connection and leaves lastcmd
	// unchanged, so processCommand's ErrCloseConnection is expected here.
	w := NewConnWriter(newMockServerConn())
	w.SetResp(client.Resp())
	cmd := &Command{Args: [][]byte{[]byte("post")}}
	if err := srv.processCommand(client, cmd, w); !errors.Is(err, ErrCloseConnection) {
		t.Fatalf("post guard error = %v, want ErrCloseConnection", err)
	}
	if got := cmdField(client.InfoString()); got != "cmd=client" {
		t.Fatalf("security guard changed lastcmd: %s, want cmd=client unchanged", got)
	}
}
