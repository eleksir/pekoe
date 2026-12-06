// @tag server
// @tag info
package server

import (
	"strings"
	"testing"

	"github.com/eleksir/pekoe/internal/pubsub"
)

// TestResetPreservesOneShotSkip covers A15 / connection reset: RESET clears
// REPLY_OFF and SKIP_NEXT but keeps the one-shot skip, so +RESET is suppressed.
func TestResetPreservesOneShotSkip(t *testing.T) {
	srv, _ := newRealHubServer(t)
	srv.cancel()
	client := pubsub.NewClient(newMockServerConn())
	defer func() { _ = client.Close() }()

	client.SetReplyMode(pubsub.ReplySkip)
	client.EndCommand() // promote SKIP_NEXT to the current one-shot skip

	conn := newMockServerConn()
	w := NewConnWriter(conn)
	if err := srv.processCommand(client, &Command{Args: [][]byte{[]byte("reset")}}, w); err != nil {
		t.Fatal(err)
	}
	if _, err := srv.finishCommandReply(client, w); err != nil {
		t.Fatal(err)
	}
	if got := conn.writer.String(); got != "" {
		t.Fatalf("RESET after SKIP emitted %q, want nothing", got)
	}

	// The next command replies normally.
	conn = newMockServerConn()
	w = NewConnWriter(conn)
	if err := srv.processCommand(client, &Command{Args: [][]byte{[]byte("ping")}}, w); err != nil {
		t.Fatal(err)
	}
	if _, err := srv.finishCommandReply(client, w); err != nil {
		t.Fatal(err)
	}
	if got := conn.writer.String(); got != "+PONG\r\n" {
		t.Fatalf("PING after RESET = %q, want +PONG", got)
	}
}

// TestClientKillPairErrors covers A16/R64: option pairs are parsed left to
// right, so a present non-integer ID reports the ID error, not syntax error.
func TestClientKillPairErrors(t *testing.T) {
	srv, _ := newRealHubServer(t)
	srv.cancel()
	client := pubsub.NewClient(newMockServerConn())
	defer func() { _ = client.Close() }()

	if out := runClientCmd(t, srv, client, "client", "kill", "ID", "ID", "5"); out != "-ERR client-id should be greater than 0\r\n" {
		t.Fatalf("CLIENT KILL ID ID 5 = %q", out)
	}
	if out := runClientCmd(t, srv, client, "client", "kill", "ID", "1", "BOGUS"); out != "-ERR syntax error\r\n" {
		t.Fatalf("CLIENT KILL trailing option = %q", out)
	}
}

// TestClientSubcommandSyntaxEchoesTypedName covers A17/R49: the handler-level
// syntax error echoes argv[1] as typed.
func TestClientSubcommandSyntaxEchoesTypedName(t *testing.T) {
	srv, _ := newRealHubServer(t)
	srv.cancel()
	client := pubsub.NewClient(newMockServerConn())
	defer func() { _ = client.Close() }()

	out := runClientCmd(t, srv, client, "client", "PAUSE", "1000", "all", "extra")
	if out != "-ERR unknown subcommand or wrong number of arguments for 'PAUSE'. Try CLIENT HELP.\r\n" {
		t.Fatalf("CLIENT PAUSE extra = %q", out)
	}
}

// TestSelectInt32Range covers A11: a canonical long long outside INT_MIN..INT_MAX
// uses the range error, not the DB-index error.
func TestSelectInt32Range(t *testing.T) {
	srv, _ := newRealHubServer(t)
	srv.cancel()
	client := pubsub.NewClient(newMockServerConn())
	defer func() { _ = client.Close() }()

	if out := runClientCmd(t, srv, client, "select", "2147483648"); out != "-ERR value is out of range, value must between -2147483648 and 2147483647\r\n" {
		t.Fatalf("SELECT 2147483648 = %q", out)
	}
}

// TestInfoModulesAlias covers A21: `INFO modules` selects # Modules.
func TestInfoModulesAlias(t *testing.T) {
	srv, _ := newRealHubServer(t)
	srv.cancel()

	out := srv.buildInfo([][]byte{[]byte("modules")})
	if !strings.HasPrefix(out, "# Modules\r\n") {
		t.Fatalf("INFO modules = %q", out)
	}
}

// TestHelloAuthUsernameIsCaseSensitive covers A20: only the byte-exact
// `default` ACL user is accepted.
func TestHelloAuthUsernameIsCaseSensitive(t *testing.T) {
	srv, _ := newRealHubServer(t)
	srv.cancel()
	client := pubsub.NewClient(newMockServerConn())
	defer func() { _ = client.Close() }()

	if out := runClientCmd(t, srv, client, "hello", "3", "auth", "DEFAULT", "x"); out != "-WRONGPASS invalid username-password pair or user is disabled.\r\n" {
		t.Fatalf("HELLO AUTH DEFAULT = %q", out)
	}
	if out := runClientCmd(t, srv, client, "hello", "3", "auth", "default", "x"); !strings.HasPrefix(out, "%7\r\n") {
		t.Fatalf("HELLO AUTH default = %q", out)
	}
}

// TestTrackingPrefixRetentionAndCollisionOrder covers A13/A30: repeated ON keeps
// prefixes, and per provided prefix existing is checked before later provided.
func TestTrackingPrefixRetentionAndCollisionOrder(t *testing.T) {
	srv, _ := newRealHubServer(t)
	srv.cancel()
	client := pubsub.NewClient(newMockServerConn())
	defer func() { _ = client.Close() }()

	if out := runClientCmd(t, srv, client, "client", "tracking", "on", "bcast", "prefix", "a"); out != "+OK\r\n" {
		t.Fatalf("TRACKING ON prefix a = %q", out)
	}
	if out := runClientCmd(t, srv, client, "client", "tracking", "on", "bcast", "prefix", "b"); out != "+OK\r\n" {
		t.Fatalf("TRACKING ON prefix b = %q", out)
	}
	prefixes := client.Tracking().Prefixes
	if len(prefixes) != 2 || prefixes[0] != "a" || prefixes[1] != "b" {
		t.Fatalf("retained prefixes = %v, want [a b]", prefixes)
	}

	// Existing prefix xy only, then provided ab/abc/xy: the ab-abc collision wins.
	if out := runClientCmd(t, srv, client, "client", "tracking", "off"); out != "+OK\r\n" {
		t.Fatalf("TRACKING OFF = %q", out)
	}
	if out := runClientCmd(t, srv, client, "client", "tracking", "on", "bcast", "prefix", "xy"); out != "+OK\r\n" {
		t.Fatalf("TRACKING ON prefix xy = %q", out)
	}
	out := runClientCmd(t, srv, client, "client", "tracking", "on", "bcast", "prefix", "ab", "prefix", "abc", "prefix", "xy")
	want := "-ERR Prefix 'ab' overlaps with another provided prefix 'abc'. Prefixes for a single client must not overlap.\r\n"
	if out != want {
		t.Fatalf("tracking collision order = %q, want %q", out, want)
	}
}

// TestInfoCommandstatsAndDebug covers A6: # Commandstats emits one line per
// executed command and # Debug emits the eight specified LIT fields.
func TestInfoCommandstatsAndDebug(t *testing.T) {
	srv, _ := newRealHubServer(t)
	srv.cancel()
	client := pubsub.NewClient(newMockServerConn())
	defer func() { _ = client.Close() }()

	runClientCmd(t, srv, client, "ping")

	stats := srv.infoSection("commandstats")
	if !strings.Contains(stats, "cmdstat_ping:calls=1,") || !strings.Contains(stats, "usec_per_call=") {
		t.Fatalf("commandstats = %q", stats)
	}
	debug := srv.infoSection("debug")
	for _, field := range []string{
		"eventloop_duration_aof_sum:0", "eventloop_duration_cron_sum:0",
		"eventloop_duration_max:0", "eventloop_cmd_per_cycle_max:0",
		"allocator_allocated_lua:0", "allocator_active_lua:0",
		"allocator_resident_lua:0", "allocator_frag_bytes_lua:0",
	} {
		if !strings.Contains(debug, field) {
			t.Fatalf("debug missing %q: %q", field, debug)
		}
	}
	if strings.Contains(debug, "crash-active") {
		t.Fatalf("debug still invents crash-active: %q", debug)
	}
}
