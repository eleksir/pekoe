// @tag server
// @tag connection
package server

import (
	"errors"
	"strings"
	"testing"

	"github.com/eleksir/pekoe/internal/pubsub"
)

const (
	authWrongArgs = "-ERR wrong number of arguments for 'auth' command\r\n"
	authWrongPass = "-WRONGPASS invalid username-password pair or user is disabled.\r\n"
	authNoPass    = "-ERR AUTH <password> called without any password configured for the default user. Are you sure your configuration is correct?\r\n" //nolint:gosec // error text, not a credential
	gateNoAuth    = "-NOAUTH Authentication required.\r\n"
	helloNoAuth   = "-NOAUTH HELLO must be called with the client already authenticated, otherwise the HELLO <proto> AUTH <user> <pass> option can be used to authenticate the client and select the RESP protocol version at the same time\r\n"
)

// TestAuthNopassForms pins the AUTH forms on a listener with no credentials.
func TestAuthNopassForms(t *testing.T) {
	srv, _ := newClientTestServer(t)
	c := pubsub.NewClient(newMockServerConn())
	defer func() { _ = c.Close() }()

	cases := []struct {
		args []string
		want string
	}{
		{[]string{"auth"}, authWrongArgs},
		{[]string{"auth", "x"}, authNoPass},
		{[]string{"auth", "default", "x"}, "+OK\r\n"},
		{[]string{"auth", "other", "x"}, authWrongPass},
		{[]string{"auth", "a", "b", "c"}, "-ERR syntax error\r\n"},
	}
	for _, tc := range cases {
		if got := runClientCmd(t, srv, c, tc.args...); got != tc.want {
			t.Fatalf("AUTH%v = %q, want %q", tc.args, got, tc.want)
		}
	}
}

// TestAuthConfiguredForms pins the AUTH forms on a listener with credentials,
// including the C rule that the 2-argument form always targets "default".
func TestAuthConfiguredForms(t *testing.T) {
	srv, _ := newClientTestServer(t)

	alice := pubsub.NewClient(newMockServerConn())
	defer func() { _ = alice.Close() }()
	alice.ConfigureAuth("alice", "secret")

	if got := runClientCmd(t, srv, alice, "auth", "alice", "bad"); got != authWrongPass {
		t.Fatalf("AUTH alice bad = %q", got)
	}
	if alice.Authenticated() {
		t.Fatal("failed AUTH marked the client authenticated")
	}
	if got := runClientCmd(t, srv, alice, "auth", "alice", "secret"); got != "+OK\r\n" {
		t.Fatalf("AUTH alice secret = %q", got)
	}
	if !alice.Authenticated() {
		t.Fatal("successful AUTH did not mark the client authenticated")
	}
	// The 2-argument form targets "default", so it cannot authenticate "alice".
	if got := runClientCmd(t, srv, alice, "auth", "secret"); got != authWrongPass {
		t.Fatalf("2-argument AUTH against a non-default user = %q", got)
	}

	def := pubsub.NewClient(newMockServerConn())
	defer func() { _ = def.Close() }()
	def.ConfigureAuth("default", "secret")
	if got := runClientCmd(t, srv, def, "auth", "secret"); got != "+OK\r\n" {
		t.Fatalf("2-argument AUTH against the default user = %q", got)
	}
	// Case-sensitive username.
	def2 := pubsub.NewClient(newMockServerConn())
	defer func() { _ = def2.Close() }()
	def2.ConfigureAuth("default", "secret")
	if got := runClientCmd(t, srv, def2, "auth", "DEFAULT", "secret"); got != authWrongPass {
		t.Fatalf("AUTH DEFAULT = %q, want WRONGPASS", got)
	}
}

// TestNoAuthGate pins the dispatch gate: it runs after existence and arity,
// before the handler, and exempts the CMD_NO_AUTH set.
func TestNoAuthGate(t *testing.T) {
	srv, _ := newClientTestServer(t)
	c := pubsub.NewClient(newMockServerConn())
	defer func() { _ = c.Close() }()
	c.ConfigureAuth("default", "secret")

	cases := []struct {
		name string
		args []string
		want string
	}{
		{"ping gated", []string{"ping"}, gateNoAuth},
		{"client sub gated", []string{"client", "getname"}, gateNoAuth},
		{"subscribe gated", []string{"subscribe", "x"}, gateNoAuth},
		{"arity before gate", []string{"client"}, "-ERR wrong number of arguments for 'client' command\r\n"},
		{"existence before gate", []string{"bogus"}, "-ERR unknown command 'bogus'\r\n"},
		{"reset exempt", []string{"reset"}, "+RESET\r\n"},
		{"auth exempt", []string{"auth", "secret"}, "+OK\r\n"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := runClientCmd(t, srv, c, tc.args...); got != tc.want {
				t.Fatalf("%v = %q, want %q", tc.args, got, tc.want)
			}
		})
	}
}

// TestQuitExemptFromGate pins QUIT as CMD_NO_AUTH: an unauthenticated client
// gets +OK and the connection is told to close. QUIT returns ErrQuit, so it is
// exercised directly rather than through runClientCmd.
func TestQuitExemptFromGate(t *testing.T) {
	srv, _ := newClientTestServer(t)
	c := pubsub.NewClient(newMockServerConn())
	defer func() { _ = c.Close() }()
	c.ConfigureAuth("default", "secret")

	conn := newMockServerConn()
	w := NewConnWriter(conn)
	err := srv.processCommand(c, &Command{Args: [][]byte{[]byte("quit")}}, w)
	if !errors.Is(err, ErrQuit) {
		t.Fatalf("QUIT error = %v, want ErrQuit", err)
	}
	if err := w.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	if got := conn.writer.String(); got != "+OK\r\n" {
		t.Fatalf("QUIT reply = %q, want +OK", got)
	}
}

// TestHelloAuthAndNoAuth pins HELLO AUTH and the HELLO-specific NOAUTH error.
func TestHelloAuthAndNoAuth(t *testing.T) {
	srv, _ := newClientTestServer(t)
	c := pubsub.NewClient(newMockServerConn())
	defer func() { _ = c.Close() }()
	c.ConfigureAuth("default", "secret")

	if got := runClientCmd(t, srv, c, "hello"); got != helloNoAuth {
		t.Fatalf("HELLO without AUTH = %q, want helloNoauth", got)
	}
	if got := runClientCmd(t, srv, c, "hello", "3", "auth", "default", "bad"); got != authWrongPass {
		t.Fatalf("HELLO AUTH bad = %q", got)
	}
	got := runClientCmd(t, srv, c, "hello", "3", "auth", "default", "secret")
	if !strings.HasPrefix(got, "%7\r\n") {
		t.Fatalf("HELLO AUTH secret = %q, want a RESP3 map", got)
	}
	if !c.Authenticated() {
		t.Fatal("HELLO AUTH did not authenticate the client")
	}
}

// TestResetDeauthenticates pins RESET's authentication transition on a live
// client.
func TestResetDeauthenticates(t *testing.T) {
	srv, _ := newClientTestServer(t)
	c := pubsub.NewClient(newMockServerConn())
	defer func() { _ = c.Close() }()
	c.ConfigureAuth("default", "secret")

	if got := runClientCmd(t, srv, c, "auth", "secret"); got != "+OK\r\n" {
		t.Fatalf("AUTH = %q", got)
	}
	if got := runClientCmd(t, srv, c, "reset"); got != "+RESET\r\n" {
		t.Fatalf("RESET = %q", got)
	}
	if !c.AuthRequired() {
		t.Fatal("RESET left a password-protected client authenticated")
	}
}
