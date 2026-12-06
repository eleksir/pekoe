// @tag server
// @tag resp3
package server

import (
	"strings"
	"testing"

	"github.com/eleksir/pekoe/internal/config"
	"github.com/eleksir/pekoe/internal/protocol"
	"github.com/eleksir/pekoe/internal/pubsub"
)

func newRealHubServer(t *testing.T) (*Server, *pubsub.Hub) {
	t.Helper()
	cfg := &config.Config{Bind: "127.0.0.1", Port: 6379}
	hub := pubsub.NewHub()
	return New(cfg, hub), hub
}

func TestHelloProtocolSwitch(t *testing.T) {
	srv, _ := newRealHubServer(t)
	client := pubsub.NewClient(newMockServerConn())

	out := runClientCmd(t, srv, client, "hello", "3")
	if !strings.HasPrefix(out, "%7\r\n") {
		t.Fatalf("HELLO 3 should be a 7-pair map: %q", out)
	}
	if !strings.Contains(out, "$5\r\nproto\r\n:3\r\n") {
		t.Fatalf("HELLO 3 should report proto 3: %q", out)
	}
	if client.Resp() != 3 {
		t.Fatalf("client resp = %d, want 3", client.Resp())
	}

	out = runClientCmd(t, srv, client, "hello", "2")
	if !strings.HasPrefix(out, "*14\r\n") {
		t.Fatalf("HELLO 2 should be a 14-element array: %q", out)
	}
	if client.Resp() != 2 {
		t.Fatalf("client resp = %d, want 2", client.Resp())
	}

	cases := []struct {
		args []string
		want string
	}{
		{[]string{"hello", "4"}, "-NOPROTO unsupported protocol version\r\n"},
		{[]string{"hello", "abc"}, "-ERR Protocol version is not an integer or out of range\r\n"},
		{[]string{"hello", "3", "BOGUS"}, "-ERR Syntax error in HELLO option 'BOGUS'\r\n"},
		{[]string{"hello", "3", "SETNAME", "bad name"}, "-ERR Client names cannot contain spaces, newlines or special characters.\r\n"},
		{[]string{"hello", "3", "AUTH", "other", "x"}, "-WRONGPASS invalid username-password pair or user is disabled.\r\n"},
	}
	for _, tc := range cases {
		if out := runClientCmd(t, srv, client, tc.args...); out != tc.want {
			t.Fatalf("HELLO %v = %q, want %q", tc.args[1:], out, tc.want)
		}
	}
	if !strings.HasPrefix(runClientCmd(t, srv, client, "hello", "3", "AUTH", "default", "x"), "%7\r\n") {
		t.Fatalf("HELLO AUTH default should succeed")
	}
}

func TestResp3Replies(t *testing.T) {
	srv, hub := newRealHubServer(t)
	client := pubsub.NewClient(newMockServerConn())
	hub.RegisterClient(client)

	runClientCmd(t, srv, client, "hello", "3")

	if out := runClientCmd(t, srv, client, "client", "getname"); out != "_\r\n" {
		t.Fatalf("RESP3 CLIENT GETNAME null = %q, want _", out)
	}
	info := runClientCmd(t, srv, client, "client", "info")
	if !strings.HasPrefix(info, "=") || !strings.Contains(info, " resp=3 ") && !strings.Contains(info, "resp=3") {
		t.Fatalf("RESP3 CLIENT INFO should be verbatim with resp=3: %q", info)
	}
	redisInfo := runClientCmd(t, srv, client, "info")
	if !strings.HasPrefix(redisInfo, "=") || !strings.Contains(redisInfo, "txt:# Server") {
		t.Fatalf("RESP3 INFO should be verbatim: %q", redisInfo)
	}
	ti := runClientCmd(t, srv, client, "client", "trackinginfo")
	if !strings.HasPrefix(ti, "%3\r\n") || !strings.Contains(ti, "~1\r\n$3\r\noff\r\n") {
		t.Fatalf("RESP3 TRACKINGINFO should be a map with a set: %q", ti)
	}
}

func TestResp3PubsubPush(t *testing.T) {
	srv, hub := newRealHubServer(t)
	conn := newMockServerConn()
	client := pubsub.NewClient(conn)
	hub.RegisterClient(client)

	runClientCmd(t, srv, client, "hello", "3")
	out := runClientCmdWire(t, srv, client, conn, "subscribe", "news")
	if !strings.HasPrefix(out, ">3\r\n") {
		t.Fatalf("RESP3 SUBSCRIBE ack should be a push frame: %q", out)
	}

	// Direct message delivery to a RESP3 subscriber is a push frame.
	_ = hub.Publish("news", []byte("hi"))
	// hub.Publish writes directly to the client's own connection.
	// Re-create the scenario with a client whose conn buffer we can inspect.
	conn2 := newMockServerConn()
	sub := pubsub.NewClient(conn2)
	sub.SetResp(3)
	hub.RegisterClient(sub)
	if !hub.Subscribe(sub, "news") {
		t.Fatal("subscribe failed")
	}
	if n := hub.Publish("news", []byte("hello")); n != 2 {
		t.Fatalf("publish receivers = %d, want 2", n)
	}
	sub.WaitOutput()
	if got := conn2.writer.String(); !strings.HasPrefix(got, ">3\r\n$7\r\nmessage\r\n") {
		t.Fatalf("RESP3 message frame = %q", got)
	}
}

func TestReset(t *testing.T) {
	srv, hub := newRealHubServer(t)
	client := pubsub.NewClient(newMockServerConn())
	hub.RegisterClient(client)
	hub.Subscribe(client, "news")
	if ok, _ := hub.PatternSubscribe(client, "p.*"); !ok {
		t.Fatal("psubscribe failed")
	}
	client.SetName("app")
	client.SetSelectedDB(3)
	client.SetNoEvict(true)
	client.SetNoTouch(true)
	client.SetTracking(pubsub.TrackingState{Enabled: true, Optin: true, Redirect: 0})
	runClientCmd(t, srv, client, "hello", "3")

	out := runClientCmd(t, srv, client, "reset")
	if out != "+RESET\r\n" {
		t.Fatalf("RESET = %q", out)
	}
	for _, tc := range []struct {
		name string
		got  any
		want any
	}{
		{"resp", client.Resp(), 2},
		{"name", client.GetName(), ""},
		{"db", client.SelectedDB(), 0},
		{"pubsub", client.IsPubsub(), false},
	} {
		if tc.got != tc.want {
			t.Fatalf("RESET left %s = %v, want %v", tc.name, tc.got, tc.want)
		}
	}
	st := client.Tracking()
	if st.Enabled || st.Optin {
		t.Fatalf("RESET did not clear tracking: %+v", st)
	}
	if hub.ChannelCount("news") != 0 || hub.PatternCount() != 0 {
		t.Fatalf("RESET did not remove subscriptions")
	}
}

func TestClientReplyEnforcement(t *testing.T) {
	srv, _ := newRealHubServer(t)
	client := pubsub.NewClient(newMockServerConn())

	// OFF suppresses an ordinary reply.
	client.SetReplyMode(pubsub.ReplyOff)
	conn := newMockServerConn()
	w := NewConnWriter(conn)
	w.WriteStatus("PONG")
	if _, err := srv.finishCommandReply(client, w); err != nil {
		t.Fatal(err)
	}
	if conn.writer.String() != "" {
		t.Fatalf("REPLY OFF should suppress reply, got %q", conn.writer.String())
	}

	// Push-only commands bypass OFF.
	conn = newMockServerConn()
	w = NewConnWriter(conn)
	w.WritePush([]protocol.Value{protocol.NewBulkString("subscribe"), protocol.NewBulkString("news"), protocol.NewInt(1)})
	if _, err := srv.finishCommandReply(client, w); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(conn.writer.String(), "*3\r\n") {
		t.Fatalf("REPLY OFF should not suppress subscribe acks: %q", conn.writer.String())
	}

	// SKIP suppresses exactly the next command reply.
	client.SetReplyMode(pubsub.ReplyOn)
	client.SetReplyMode(pubsub.ReplySkip)
	if _, err := srv.finishCommandReply(client, NewConnWriter(newMockServerConn())); err != nil {
		t.Fatal(err)
	}
	conn = newMockServerConn()
	w = NewConnWriter(conn)
	w.WriteStatus("PONG")
	if _, err := srv.finishCommandReply(client, w); err != nil {
		t.Fatal(err)
	}
	if conn.writer.String() != "" {
		t.Fatalf("SKIP should suppress the next reply, got %q", conn.writer.String())
	}
	conn = newMockServerConn()
	w = NewConnWriter(conn)
	w.WriteStatus("PONG")
	if _, err := srv.finishCommandReply(client, w); err != nil {
		t.Fatal(err)
	}
	if conn.writer.String() != "+PONG\r\n" {
		t.Fatalf("SKIP should suppress only one reply, got %q", conn.writer.String())
	}
}

func TestClientKillFull(t *testing.T) {
	srv, hub := newRealHubServer(t)
	curConn := newMockServerConn()
	curConn.remote = "127.0.0.1:1000"
	cur := pubsub.NewClient(curConn)
	hub.RegisterClient(cur)

	targetConn := newMockServerConn()
	targetConn.remote = "127.0.0.1:1001"
	target := pubsub.NewClient(targetConn)
	hub.RegisterClient(target)

	// Old form: kill by address, self allowed.
	if out := runClientCmd(t, srv, cur, "client", "kill", "127.0.0.1:1001"); out != "+OK\r\n" {
		t.Fatalf("CLIENT KILL old form = %q", out)
	}
	if hub.GetClient(target.ID()) != nil {
		t.Fatal("old-form kill did not remove the target")
	}
	if out := runClientCmd(t, srv, cur, "client", "kill", "127.0.0.1:9999"); out != "-ERR No such client\r\n" {
		t.Fatalf("CLIENT KILL old form miss = %q", out)
	}

	// New form: ID filter, SKIPME defaults to yes.
	target2Conn := newMockServerConn()
	target2Conn.remote = "127.0.0.1:1002"
	target2 := pubsub.NewClient(target2Conn)
	hub.RegisterClient(target2)
	if out := runClientCmd(t, srv, cur, "client", "kill", "ID", itoa(target2.ID())); out != ":1\r\n" {
		t.Fatalf("CLIENT KILL ID = %q", out)
	}
	if out := runClientCmd(t, srv, cur, "client", "kill", "ID", itoa(cur.ID())); out != ":0\r\n" {
		t.Fatalf("CLIENT KILL self default = %q", out)
	}
	if out := runClientCmd(t, srv, cur, "client", "kill", "ID", itoa(cur.ID()), "SKIPME", "no"); out != ":1\r\n" {
		t.Fatalf("CLIENT KILL self skipme=no = %q", out)
	}
	if !cur.CloseAfterReply() {
		t.Fatal("self-kill should set close-after-reply")
	}

	// Validation errors.
	cases := map[string]string{
		"ID 0":     "-ERR client-id should be greater than 0\r\n",
		"ID x":     "-ERR client-id should be greater than 0\r\n",
		"MAXAGE 0": "-ERR maxage should be greater than 0\r\n",
		"MAXAGE x": "-ERR maxage is not an integer or out of range\r\n",
		"TYPE x":   "-ERR Unknown client type 'x'\r\n",
		"USER x":   "-ERR No such user 'x'\r\n",
		"BOGUS x":  "-ERR syntax error\r\n",
	}
	for args, want := range cases {
		parts := append([]string{"client", "kill"}, strings.Split(args, " ")...)
		if out := runClientCmd(t, srv, cur, parts...); out != want {
			t.Fatalf("CLIENT KILL %s = %q, want %q", args, out, want)
		}
	}
}

func TestClientKillOldFormSelf(t *testing.T) {
	srv, hub := newRealHubServer(t)
	conn := newMockServerConn()
	conn.remote = "127.0.0.1:1000"
	client := pubsub.NewClient(conn)
	hub.RegisterClient(client)

	if out := runClientCmd(t, srv, client, "client", "kill", "127.0.0.1:1000"); out != "+OK\r\n" {
		t.Fatalf("old-form self kill = %q", out)
	}
	if !client.CloseAfterReply() {
		t.Fatal("old-form self kill should close after reply")
	}
}
