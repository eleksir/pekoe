// @tag server
// @tag client
package server

import (
	"strings"
	"testing"

	"github.com/eleksir/pekoe/internal/config"
	"github.com/eleksir/pekoe/internal/pubsub"
)

func newClientTestServer(t *testing.T) (*Server, *mockHub) {
	t.Helper()
	cfg := &config.Config{Bind: "127.0.0.1", Port: 6379}
	hub := newMockHub()
	return New(cfg, hub), hub
}

func runClientCmd(t *testing.T, srv *Server, client *pubsub.Client, args ...string) string {
	t.Helper()
	conn := newMockServerConn()
	w := NewConnWriter(conn)
	if client != nil {
		w.SetResp(client.Resp())
	}
	cmd := &Command{Args: make([][]byte, len(args))}
	for i, a := range args {
		cmd.Args[i] = []byte(a)
	}
	if err := srv.processCommand(client, cmd, w); err != nil {
		t.Fatalf("processCommand(%v) error: %v", args, err)
	}
	if err := w.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	if p := w.TakePendingResp(); p != 0 && client != nil {
		client.SetResp(p)
	}
	return conn.writer.String()
}

func TestClientSetNameRedisValidation(t *testing.T) {
	srv, _ := newClientTestServer(t)
	client := pubsub.NewClient(newMockServerConn())

	if out := runClientCmd(t, srv, client, "client", "setname", ""); out != "+OK\r\n" {
		t.Fatalf("SETNAME empty = %q, want +OK", out)
	}
	if client.GetName() != "" {
		t.Fatalf("empty SETNAME should clear name, got %q", client.GetName())
	}

	long := strings.Repeat("x", 300)
	if out := runClientCmd(t, srv, client, "client", "setname", long); out != "+OK\r\n" {
		t.Fatalf("SETNAME 300 bytes = %q, want +OK", out)
	}

	if out := runClientCmd(t, srv, client, "client", "setname", "a b"); out != "-ERR Client names cannot contain spaces, newlines or special characters.\r\n" {
		t.Fatalf("SETNAME space = %q", out)
	}
}

func TestClientSetInfoAndInfoLine(t *testing.T) {
	srv, hub := newClientTestServer(t)
	client := pubsub.NewClient(newMockServerConn())
	hub.RegisterClient(client)

	if out := runClientCmd(t, srv, client, "client", "setinfo", "LIB-NAME", "mylib"); out != "+OK\r\n" {
		t.Fatalf("SETINFO lib-name = %q", out)
	}
	if out := runClientCmd(t, srv, client, "client", "setinfo", "lib-ver", "1.2.3"); out != "+OK\r\n" {
		t.Fatalf("SETINFO lib-ver = %q", out)
	}
	out := runClientCmd(t, srv, client, "client", "info")
	if !strings.Contains(out, "lib-name=mylib") || !strings.Contains(out, "lib-ver=1.2.3") {
		t.Fatalf("CLIENT INFO missing lib metadata: %q", out)
	}
	if !strings.HasSuffix(out, "\r\n") {
		t.Fatalf("CLIENT INFO must end with newline: %q", out)
	}

	if out := runClientCmd(t, srv, client, "client", "setinfo", "BOGUS", "x"); out != "-ERR Unrecognized option 'BOGUS'\r\n" {
		t.Fatalf("SETINFO bogus = %q", out)
	}
	if out := runClientCmd(t, srv, client, "client", "setinfo", "LIB-NAME", "a b"); out != "-ERR LIB-NAME cannot contain spaces, newlines or special characters.\r\n" {
		t.Fatalf("SETINFO invalid value = %q", out)
	}
	if out := runClientCmd(t, srv, client, "client", "setinfo", "LIB-NAME"); out != "-ERR wrong number of arguments for 'client|setinfo' command\r\n" {
		t.Fatalf("SETINFO arity = %q", out)
	}
}

func TestClientHelp(t *testing.T) {
	srv, _ := newClientTestServer(t)
	client := pubsub.NewClient(newMockServerConn())
	if len(clientHelpLines) != 55 {
		t.Fatalf("CLIENT HELP lines = %d, want 55 (Redis networking.c:4388-4442)", len(clientHelpLines))
	}

	// Exact wire pin: the reply is the 58 simple strings of
	// V-pekoe/client/client-introspection (addReplyHelp array = header +
	// 55 help entries + HELP + description; networking.c:4386-4445).
	var want strings.Builder
	want.WriteString("*58\r\n")
	for _, line := range clientHelpExact {
		want.WriteString("+")
		want.WriteString(line)
		want.WriteString("\r\n")
	}
	out := runClientCmd(t, srv, client, "client", "help")
	if out != want.String() {
		t.Fatalf("CLIENT HELP exact-array mismatch\n got: %q\nwant: %q", out, want.String())
	}
}

// clientHelpExact is the expected CLIENT HELP array copied from the
// normative vector V-pekoe/client/client-introspection (hand-derived from
// networking.c:4387-4443). It is defined independently of clientHelpLines
// so the test cannot pass by construction.
var clientHelpExact = []string{
	"CLIENT <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
	"CACHING (YES|NO)",
	"    Enable/disable tracking of the keys for next command in OPTIN/OPTOUT modes.",
	"GETREDIR",
	"    Return the client ID we are redirecting to when tracking is enabled.",
	"GETNAME",
	"    Return the name of the current connection.",
	"ID",
	"    Return the ID of the current connection.",
	"INFO",
	"    Return information about the current client connection.",
	"KILL <ip:port>",
	"    Kill connection made from <ip:port>.",
	"KILL <option> <value> [<option> <value> [...]]",
	"    Kill connections. Options are:",
	"    * ADDR (<ip:port>|<unixsocket>:0)",
	"      Kill connections made from the specified address",
	"    * LADDR (<ip:port>|<unixsocket>:0)",
	"      Kill connections made to specified local address",
	"    * TYPE (NORMAL|MASTER|REPLICA|PUBSUB)",
	"      Kill connections by type.",
	"    * USER <username>",
	"      Kill connections authenticated by <username>.",
	"    * SKIPME (YES|NO)",
	"      Skip killing current connection (default: yes).",
	"    * ID <client-id>",
	"      Kill connections by client id.",
	"    * MAXAGE <maxage>",
	"      Kill connections older than the specified age.",
	"LIST [options ...]",
	"    Return information about client connections. Options:",
	"    * TYPE (NORMAL|MASTER|REPLICA|PUBSUB)",
	"      Return clients of specified type.",
	"UNPAUSE",
	"    Stop the current client pause, resuming traffic.",
	"PAUSE <timeout> [WRITE|ALL]",
	"    Suspend all, or just write, clients for <timeout> milliseconds.",
	"REPLY (ON|OFF|SKIP)",
	"    Control the replies sent to the current connection.",
	"SETNAME <name>",
	"    Assign the name <name> to the current connection.",
	"SETINFO <option> <value>",
	"    Set client meta attr. Options are:",
	"    * LIB-NAME: the client lib name.",
	"    * LIB-VER: the client lib version.",
	"UNBLOCK <clientid> [TIMEOUT|ERROR]",
	"    Unblock the specified blocked client.",
	"TRACKING (ON|OFF) [REDIRECT <id>] [BCAST] [PREFIX <prefix> [...]]",
	"         [OPTIN] [OPTOUT] [NOLOOP]",
	"    Control server assisted client side caching.",
	"TRACKINGINFO",
	"    Report tracking status for the current connection.",
	"NO-EVICT (ON|OFF)",
	"    Protect current client connection from eviction.",
	"NO-TOUCH (ON|OFF)",
	"    Will not touch LRU/LFU stats when this mode is on.",
	"HELP",
	"    Print this help.",
}

func TestClientTrackingInfoOff(t *testing.T) {
	srv, _ := newClientTestServer(t)
	client := pubsub.NewClient(newMockServerConn())

	out := runClientCmd(t, srv, client, "client", "trackinginfo")
	want := "*6\r\n$5\r\nflags\r\n*1\r\n$3\r\noff\r\n$8\r\nredirect\r\n:-1\r\n$8\r\nprefixes\r\n*0\r\n"
	if out != want {
		t.Fatalf("TRACKINGINFO off = %q, want %q", out, want)
	}
}

func TestClientTrackingOnAndGetredir(t *testing.T) {
	srv, _ := newClientTestServer(t)
	client := pubsub.NewClient(newMockServerConn())

	if out := runClientCmd(t, srv, client, "client", "tracking", "on"); out != "+OK\r\n" {
		t.Fatalf("TRACKING ON = %q", out)
	}
	if out := runClientCmd(t, srv, client, "client", "getredir"); out != ":0\r\n" {
		t.Fatalf("GETREDIR = %q, want :0 (tracking on, no redirect)", out)
	}
	out := runClientCmd(t, srv, client, "client", "trackinginfo")
	if !strings.Contains(out, "$2\r\non\r\n") {
		t.Fatalf("TRACKINGINFO should report on: %q", out)
	}
}

func TestClientTrackingBcastPrefixes(t *testing.T) {
	srv, _ := newClientTestServer(t)
	client := pubsub.NewClient(newMockServerConn())

	if out := runClientCmd(t, srv, client, "client", "tracking", "on", "bcast"); out != "+OK\r\n" {
		t.Fatalf("TRACKING ON BCAST = %q", out)
	}
	out := runClientCmd(t, srv, client, "client", "trackinginfo")
	if !strings.Contains(out, "$0\r\n\r\n") {
		t.Fatalf("BCAST without PREFIX should expose the empty prefix: %q", out)
	}

	client2 := pubsub.NewClient(newMockServerConn())
	if out := runClientCmd(t, srv, client2, "client", "tracking", "on", "bcast", "prefix", "news"); out != "+OK\r\n" {
		t.Fatalf("TRACKING ON BCAST PREFIX = %q", out)
	}
	if out := runClientCmd(t, srv, client2, "client", "tracking", "on", "bcast", "prefix", "news"); !strings.Contains(out, "overlaps with an existing prefix") {
		t.Fatalf("expected existing-prefix overlap error, got %q", out)
	}
}

func TestClientTrackingOptionErrors(t *testing.T) {
	srv, hub := newClientTestServer(t)
	client := pubsub.NewClient(newMockServerConn())
	hub.RegisterClient(client)

	cases := []struct {
		args []string
		want string
	}{
		{[]string{"client", "tracking", "on", "prefix", "p"}, "-ERR PREFIX option requires BCAST mode to be enabled\r\n"},
		{[]string{"client", "tracking", "on", "bcast", "optin"}, "-ERR OPTIN and OPTOUT are not compatible with BCAST\r\n"},
		{[]string{"client", "tracking", "on", "optin", "optout"}, "-ERR You can't specify both OPTIN mode and OPTOUT mode\r\n"},
		{[]string{"client", "tracking", "on", "redirect", "999999"}, "-ERR The client ID you want redirect to does not exist\r\n"},
		{[]string{"client", "tracking", "on", "redirect", "x"}, "-ERR value is not an integer or out of range\r\n"},
		{[]string{"client", "tracking", "bogus"}, "-ERR syntax error\r\n"},
	}
	for _, tc := range cases {
		if out := runClientCmd(t, srv, client, tc.args...); out != tc.want {
			t.Fatalf("%v = %q, want %q", tc.args, out, tc.want)
		}
	}

	if out := runClientCmd(t, srv, client, "client", "tracking", "on", "bcast", "prefix", "a", "prefix", "ab"); !strings.Contains(out, "overlaps with another provided prefix") {
		t.Fatalf("expected provided-prefix overlap error, got %q", out)
	}
}

func TestClientCachingLifecycle(t *testing.T) {
	srv, _ := newClientTestServer(t)
	client := pubsub.NewClient(newMockServerConn())

	if out := runClientCmd(t, srv, client, "client", "caching", "yes"); out != "-ERR CLIENT CACHING can be called only when the client is in tracking mode with OPTIN or OPTOUT mode enabled\r\n" {
		t.Fatalf("CACHING without tracking = %q", out)
	}
	if out := runClientCmd(t, srv, client, "client", "tracking", "on", "optin"); out != "+OK\r\n" {
		t.Fatalf("TRACKING ON OPTIN = %q", out)
	}
	if out := runClientCmd(t, srv, client, "client", "caching", "yes"); out != "+OK\r\n" {
		t.Fatalf("CACHING YES = %q", out)
	}
	out := runClientCmd(t, srv, client, "client", "trackinginfo")
	if !strings.Contains(out, "caching-yes") {
		t.Fatalf("TRACKINGINFO should show caching-yes: %q", out)
	}
	// The flag applies to the next non-CLIENT command only.
	_ = runClientCmd(t, srv, client, "ping")
	out = runClientCmd(t, srv, client, "client", "trackinginfo")
	if strings.Contains(out, "caching-yes") {
		t.Fatalf("caching flag should be cleared after next command: %q", out)
	}
	if out := runClientCmd(t, srv, client, "client", "caching", "no"); out != "-ERR CLIENT CACHING NO is only valid when tracking is enabled in OPTOUT mode.\r\n" {
		t.Fatalf("CACHING NO on OPTIN = %q", out)
	}
}

func TestClientPauseValidationAndState(t *testing.T) {
	srv, _ := newClientTestServer(t)
	client := pubsub.NewClient(newMockServerConn())

	if out := runClientCmd(t, srv, client, "client", "pause", "x"); out != "-ERR timeout is not an integer or out of range\r\n" {
		t.Fatalf("PAUSE non-integer = %q", out)
	}
	if out := runClientCmd(t, srv, client, "client", "pause", "-1"); out != "-ERR timeout is negative\r\n" {
		t.Fatalf("PAUSE negative = %q", out)
	}
	if out := runClientCmd(t, srv, client, "client", "pause", "9223372036854775807"); out != "-ERR timeout is out of range\r\n" {
		t.Fatalf("PAUSE huge = %q", out)
	}
	if out := runClientCmd(t, srv, client, "client", "pause", "100", "bogus"); out != "-ERR CLIENT PAUSE mode must be WRITE or ALL\r\n" {
		t.Fatalf("PAUSE bad mode = %q", out)
	}
	if out := runClientCmd(t, srv, client, "client", "pause", "100", "write"); out != "+OK\r\n" {
		t.Fatalf("PAUSE WRITE = %q", out)
	}
	if !srv.pauseActive("publish") {
		t.Fatal("PAUSE WRITE should delay PUBLISH")
	}
	if srv.pauseActive("ping") {
		t.Fatal("PAUSE WRITE should not delay PING")
	}
	if out := runClientCmd(t, srv, client, "client", "unpause"); out != "+OK\r\n" {
		t.Fatalf("UNPAUSE = %q", out)
	}
	if srv.pauseActive("publish") {
		t.Fatal("UNPAUSE should clear pause")
	}
}

func TestClientNoEvictNoTouchFlags(t *testing.T) {
	srv, hub := newClientTestServer(t)
	client := pubsub.NewClient(newMockServerConn())
	hub.RegisterClient(client)

	if out := runClientCmd(t, srv, client, "client", "no-evict", "on"); out != "+OK\r\n" {
		t.Fatalf("NO-EVICT ON = %q", out)
	}
	if out := runClientCmd(t, srv, client, "client", "no-touch", "on"); out != "+OK\r\n" {
		t.Fatalf("NO-TOUCH ON = %q", out)
	}
	out := runClientCmd(t, srv, client, "client", "info")
	if !strings.Contains(out, "flags=eT") {
		t.Fatalf("CLIENT INFO flags should be eT, got %q", out)
	}
	if out := runClientCmd(t, srv, client, "client", "no-evict", "bogus"); out != "-ERR syntax error\r\n" {
		t.Fatalf("NO-EVICT bad = %q", out)
	}
}

func TestClientUnblock(t *testing.T) {
	srv, _ := newClientTestServer(t)
	client := pubsub.NewClient(newMockServerConn())

	if out := runClientCmd(t, srv, client, "client", "unblock", "5"); out != ":0\r\n" {
		t.Fatalf("UNBLOCK = %q", out)
	}
	if out := runClientCmd(t, srv, client, "client", "unblock", "5", "error"); out != ":0\r\n" {
		t.Fatalf("UNBLOCK ERROR = %q", out)
	}
	if out := runClientCmd(t, srv, client, "client", "unblock", "5", "bogus"); out != "-ERR CLIENT UNBLOCK reason should be TIMEOUT or ERROR\r\n" {
		t.Fatalf("UNBLOCK bad reason = %q", out)
	}
	if out := runClientCmd(t, srv, client, "client", "unblock", "x"); out != "-ERR value is not an integer or out of range\r\n" {
		t.Fatalf("UNBLOCK bad id = %q", out)
	}
}

func TestPubsubShardIntrospection(t *testing.T) {
	srv, _ := newClientTestServer(t)
	conn := newMockServerConn()
	w := NewConnWriter(conn)

	if err := srv.processCommand(nil, &Command{Args: [][]byte{[]byte("pubsub"), []byte("shardchannels")}}, w); err != nil {
		t.Fatal(err)
	}
	if err := srv.processCommand(nil, &Command{Args: [][]byte{[]byte("pubsub"), []byte("shardnumsub"), []byte("s1"), []byte("s2")}}, w); err != nil {
		t.Fatal(err)
	}
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	want := "*0\r\n*4\r\n$2\r\ns1\r\n:0\r\n$2\r\ns2\r\n:0\r\n"
	if got := conn.writer.String(); got != want {
		t.Fatalf("PUBSUB SHARD* = %q, want %q", got, want)
	}
}

func TestClientListFilters(t *testing.T) {
	srv, hub := newClientTestServer(t)
	normal := pubsub.NewClient(newMockServerConn())
	pubsubClient := pubsub.NewClient(newMockServerConn())
	pubsubClient.AddSubscription("news")
	hub.RegisterClient(normal)
	hub.RegisterClient(pubsubClient)

	out := runClientCmd(t, srv, normal, "client", "list", "type", "pubsub")
	if !strings.Contains(out, "id="+itoa(pubsubClient.ID())) || strings.Contains(out, "id="+itoa(normal.ID())) {
		t.Fatalf("CLIENT LIST TYPE pubsub = %q", out)
	}

	out = runClientCmd(t, srv, normal, "client", "list", "id", itoa(pubsubClient.ID()), itoa(normal.ID()))
	if strings.Index(out, "id="+itoa(pubsubClient.ID())) > strings.Index(out, "id="+itoa(normal.ID())) {
		t.Fatalf("CLIENT LIST ID should preserve argument order: %q", out)
	}

	if out := runClientCmd(t, srv, normal, "client", "list", "id", "x"); out != "-ERR Invalid client ID\r\n" {
		t.Fatalf("CLIENT LIST ID invalid = %q", out)
	}
	if out := runClientCmd(t, srv, normal, "client", "list", "type", "bogus"); out != "-ERR Unknown client type 'bogus'\r\n" {
		t.Fatalf("CLIENT LIST TYPE invalid = %q", out)
	}
	if out := runClientCmd(t, srv, normal, "client", "list", "bogus"); out != "-ERR syntax error\r\n" {
		t.Fatalf("CLIENT LIST syntax = %q", out)
	}
}

func itoa(v uint64) string {
	if v == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	return string(buf[i:])
}
