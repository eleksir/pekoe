// @tag server
// @tag routing
package server

import (
	"strings"
	"testing"

	"github.com/eleksir/pekoe/internal/pubsub"
)

func TestRoutingCanonicalErrors(t *testing.T) {
	srv, _ := newRealHubServer(t)
	client := pubsub.NewClient(newMockServerConn())

	cases := []struct {
		args []string
		want string
	}{
		{[]string{"bogus"}, "-ERR unknown command 'bogus'\r\n"},
		{[]string{"BoGuS", "x", "y"}, "-ERR unknown command 'BoGuS', with args beginning with: 'x' 'y' \r\n"},
		{[]string{"client"}, "-ERR wrong number of arguments for 'client' command\r\n"},
		{[]string{"client", "BOGUS"}, "-ERR unknown subcommand 'BOGUS'. Try CLIENT HELP.\r\n"},
		{[]string{"client", "id", "x"}, "-ERR wrong number of arguments for 'client|id' command\r\n"},
		{[]string{"pubsub", "NUMPAT", "x"}, "-ERR wrong number of arguments for 'pubsub|numpat' command\r\n"},
		{[]string{"select"}, "-ERR wrong number of arguments for 'select' command\r\n"},
	}
	for _, tc := range cases {
		if got := runClientCmd(t, srv, client, tc.args...); got != tc.want {
			t.Fatalf("%v = %q, want %q", tc.args, got, tc.want)
		}
	}
}

func TestPubsubGatePrecedence(t *testing.T) {
	srv, hub := newRealHubServer(t)
	client := pubsub.NewClient(newMockServerConn())
	hub.RegisterClient(client)
	hub.Subscribe(client, "news")

	// Unknown command: existence error, not the gate.
	out := runClientCmd(t, srv, client, "bogus")
	if !strings.HasPrefix(out, "-ERR unknown command 'bogus'") {
		t.Fatalf("unknown in pubsub mode = %q", out)
	}

	// Wrong arity: arity error, not the gate.
	out = runClientCmd(t, srv, client, "select")
	if out != "-ERR wrong number of arguments for 'select' command\r\n" {
		t.Fatalf("wrong arity in pubsub mode = %q", out)
	}

	// Known, valid arity, non-whitelisted: the gate fires with the fullname.
	out = runClientCmd(t, srv, client, "info")
	if out != "-ERR Can't execute 'info': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context\r\n" {
		t.Fatalf("INFO gate = %q", out)
	}
	out = runClientCmd(t, srv, client, "client", "id")
	if !strings.HasPrefix(out, "-ERR Can't execute 'client|id': only ") {
		t.Fatalf("CLIENT gate fullname = %q", out)
	}

	// Whitelisted commands execute.
	if out := runClientCmd(t, srv, client, "ping"); !strings.HasPrefix(out, "*2\r\n") {
		t.Fatalf("PING in RESP2 pubsub = %q", out)
	}
	// RESP3 has no gate.
	client.SetResp(3)
	if out := runClientCmd(t, srv, client, "info"); !strings.HasPrefix(out, "=") {
		t.Fatalf("RESP3 INFO should be allowed and verbatim: %q", out)
	}
}
