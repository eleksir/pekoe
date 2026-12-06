// @tag server
// @tag info
package server

import (
	"net"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/eleksir/pekoe/internal/pubsub"
)

// TestInfoErrorstatsAccumulatesReplies covers INFO-008: every error reply is
// counted under its first token, even when CLIENT REPLY silences the reply.
func TestInfoErrorstatsAccumulatesReplies(t *testing.T) {
	srv, _ := newRealHubServer(t)
	srv.cancel()

	// A real dispatch error goes through the ConnWriter observer.
	conn := newMockServerConn()
	w := NewConnWriter(conn)
	w.SetErrorObserver(srv.recordErrorReply)
	if err := srv.processCommand(nil, &Command{Args: [][]byte{[]byte("bogus")}}, w); err != nil {
		t.Fatal(err)
	}

	// CLIENT REPLY OFF must not stop the accounting.
	client := pubsub.NewClient(newMockServerConn())
	defer func() { _ = client.Close() }()
	client.SetReplyMode(pubsub.ReplyOff)
	w2 := NewConnWriter(newMockServerConn())
	w2.SetErrorObserver(srv.recordErrorReply)
	if err := srv.processCommand(client, &Command{Args: [][]byte{[]byte("bogus2")}}, w2); err != nil {
		t.Fatal(err)
	}

	srv.recordErrorReply("WRONGPASS invalid username-password pair")

	if got := srv.totalErrorReplies.Load(); got != 3 {
		t.Fatalf("total_error_replies = %d, want 3", got)
	}
	section := srv.errorStatsSection()
	if !strings.Contains(section, "errorstat_ERR:count=2\r\n") {
		t.Fatalf("errorstats missing ERR count: %q", section)
	}
	if !strings.Contains(section, "errorstat_WRONGPASS:"+"count=1\r\n") {
		t.Fatalf("errorstats missing WRONGPASS count: %q", section)
	}
	// Radix-tree order is lexicographic: ERR before WRONGPASS.
	if strings.Index(section, "errorstat_ERR:") > strings.Index(section, "errorstat_WRONGPASS:") {
		t.Fatalf("errorstats is not lexicographically ordered: %q", section)
	}
}

// TestInfoErrorstatsOverflowDisables checks the 128-prefix limit: the table is
// reset and a single ERRORSTATS_DISABLED marker is reported afterwards.
func TestInfoErrorstatsOverflowDisables(t *testing.T) {
	srv, _ := newRealHubServer(t)
	srv.cancel()

	for i := 0; i < maxErrorStats+1; i++ {
		srv.recordErrorReply("E" + strconv.Itoa(i) + " detail")
	}
	section := srv.errorStatsSection()
	if !strings.Contains(section, "errorstat_ERRORSTATS_DISABLED:count=1\r\n") {
		t.Fatalf("overflow missing disabled marker: %q", section)
	}
	if strings.Count(section, "errorstat_") != 1 {
		t.Fatalf("overflow should keep only the marker: %q", section)
	}

	// Accumulation stays disabled until a reset (not implemented in pekoe).
	srv.recordErrorReply("ERR after overflow")
	if strings.Contains(srv.errorStatsSection(), "errorstat_ERR:") {
		t.Fatal("errorstats re-enabled without a reset")
	}
}

// TestInfoLatencystatsTracksCommands covers INFO-009: each executed command
// (including a subcommand fullname) gets a percentile line in the target format.
func TestInfoLatencystatsTracksCommands(t *testing.T) {
	srv, _ := newRealHubServer(t)
	srv.cancel()

	client := pubsub.NewClient(newMockServerConn())
	defer func() { _ = client.Close() }()

	runClientCmd(t, srv, client, "ping")
	runClientCmd(t, srv, client, "client", "id")

	section := srv.latencyStatsSection()
	line := regexp.MustCompile(`(?m)^latency_percentiles_usec_ping:p50=[0-9]+\.[0-9]{3},p99=[0-9]+\.[0-9]{3},p99\.9=[0-9]+\.[0-9]{3}`)
	if !line.MatchString(section) {
		t.Fatalf("latencystats missing ping line: %q", section)
	}
	if !strings.Contains(section, "latency_percentiles_usec_client|id:") {
		t.Fatalf("latencystats missing subcommand line: %q", section)
	}
}

// TestInfoThreadsClientCount covers INFO-010: with no IO threads every socket
// client is assigned to the main loop (thread 0).
func TestInfoThreadsClientCount(t *testing.T) {
	srv, hub := newRealHubServer(t)
	srv.cancel()

	c1 := pubsub.NewClient(newMockServerConn())
	c2 := pubsub.NewClient(newMockServerConn())
	defer func() { _ = c1.Close() }()
	defer func() { _ = c2.Close() }()
	hub.RegisterClient(c1)
	hub.RegisterClient(c2)

	section := srv.infoSection("threads")
	if !strings.Contains(section, "io_thread_0:clients=2,") {
		t.Fatalf("threads clients = %q, want 2", section)
	}
}

// TestInfoBlockedClientsAndFlag covers the observable INFO-013 fields: a client
// marked CLIENT_BLOCKED is counted and carries the `b` flag in CLIENT LIST/INFO.
func TestInfoBlockedClientsAndFlag(t *testing.T) {
	srv, hub := newRealHubServer(t)
	srv.cancel()

	client := pubsub.NewClient(newMockServerConn())
	defer func() { _ = client.Close() }()
	hub.RegisterClient(client)
	client.AddSubscription("news")
	client.SetBlocked(true)

	if section := srv.infoSection("clients"); !strings.Contains(section, "blocked_clients:1\r\n") {
		t.Fatalf("blocked_clients not counted: %q", section)
	}
	if info := client.InfoString(); !strings.Contains(info, " flags=Pb ") {
		t.Fatalf("blocked flag missing or misordered: %q", info)
	}
}

// TestPauseChecksBeforePostponement covers CONN-007: an unknown, arity or
// gate error is emitted immediately while a pause is active, and the client is
// not marked blocked because only valid commands are postponed.
func TestPauseChecksBeforePostponement(t *testing.T) {
	srv, hub := newRealHubServer(t)
	srv.cancel()
	srv.pauseClients(time.Hour, true)
	defer srv.unpauseClients()

	subscribed := pubsub.NewClient(newMockServerConn())
	defer func() { _ = subscribed.Close() }()
	subscribed.AddSubscription("news")
	hub.RegisterClient(subscribed)

	tests := []struct {
		name   string
		client *pubsub.Client
		args   []string
		want   string
	}{
		{"unknown", nil, []string{"bogus"}, "unknown command"},
		{"arity", nil, []string{"select"}, "wrong number of arguments"},
		{"gate", subscribed, []string{"info"}, "only (P|S)SUBSCRIBE"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			conn := newMockServerConn()
			w := NewConnWriter(conn)
			cmd := &Command{Args: make([][]byte, len(tc.args))}
			for i, a := range tc.args {
				cmd.Args[i] = []byte(a)
			}

			start := time.Now()
			if err := srv.processCommand(tc.client, cmd, w); err != nil {
				t.Fatal(err)
			}
			if err := w.Flush(); err != nil {
				t.Fatal(err)
			}
			if elapsed := time.Since(start); elapsed > time.Second {
				t.Fatalf("%s was postponed for %v", tc.name, elapsed)
			}
			if !strings.Contains(conn.writer.String(), tc.want) {
				t.Fatalf("%s reply = %q, want %q", tc.name, conn.writer.String(), tc.want)
			}
			if tc.client != nil && tc.client.Blocked() {
				t.Fatalf("%s marked the client blocked", tc.name)
			}
		})
	}
}

// TestPauseMarksClientBlocked covers the transition that INFO-013 relies on: a
// valid command postponed by CLIENT PAUSE ALL is CLIENT_BLOCKED, counted in
// INFO, and unblocked when the pause ends.
func TestPauseMarksClientBlocked(t *testing.T) {
	srv, hub := newRealHubServer(t)
	defer srv.cancel()

	client := pubsub.NewClient(newMockServerConn())
	defer func() { _ = client.Close() }()
	hub.RegisterClient(client)

	srv.pauseClients(time.Hour, true)

	done := make(chan struct{})
	go func() {
		w := NewConnWriter(newMockServerConn())
		_ = srv.processCommand(client, &Command{Args: [][]byte{[]byte("ping")}}, w)
		close(done)
	}()

	deadline := time.Now().Add(2 * time.Second)
	for !client.Blocked() {
		if time.Now().After(deadline) {
			t.Fatal("client was never marked blocked")
		}
		time.Sleep(time.Millisecond)
	}

	if section := srv.infoSection("clients"); !strings.Contains(section, "blocked_clients:1\r\n") {
		t.Fatalf("blocked_clients not reported while postponed: %q", section)
	}
	if info := client.InfoString(); !strings.Contains(info, " flags=b ") {
		t.Fatalf("blocked flag missing while postponed: %q", info)
	}

	srv.unpauseClients()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("postponed command did not resume after UNPAUSE")
	}
	if client.Blocked() {
		t.Fatal("client remained blocked after UNPAUSE")
	}
}

// Regression test for C12-7: eventloop_duration_cmd_sum is execution time, not
// the time a command is parked by CLIENT PAUSE. C adds the sample inside call(),
// after the pause check (server.c:4102-4107).
func TestCmdDurationExcludesPauseWait(t *testing.T) {
	srv, _, addr := startPauseServer(t)
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()

	before := srv.eventloopDurationCmdSum.Load()
	beforeSum := srv.eventloopDurationSum.Load()
	const pauseMS = 300
	// Pipeline the pause and a command that will park for 300 ms.
	payload := "*3\r\n$6\r\nCLIENT\r\n$5\r\nPAUSE\r\n$3\r\n300\r\n" +
		"*1\r\n$4\r\nPING\r\n"
	if _, err := conn.Write([]byte(payload)); err != nil {
		t.Fatal(err)
	}
	// The PING executes when the pause ends; leave a margin past that.
	time.Sleep((pauseMS + 300) * time.Millisecond)

	delta := srv.eventloopDurationCmdSum.Load() - before
	// Before the fix this included the 300 ms park (~300 000 us); execution of
	// the two commands is microseconds.
	if delta >= pauseMS*1000/2 {
		t.Fatalf("eventloop_duration_cmd_sum included the pause wait: %d us for a %d ms pause", delta, pauseMS)
	}
	// The burst wall-clock sum must exclude the park too (residual of the C12-7
	// fix): both pipelined commands form one burst whose wall clock is the park.
	if deltaSum := srv.eventloopDurationSum.Load() - beforeSum; deltaSum >= pauseMS*1000/2 {
		t.Fatalf("eventloop_duration_sum included the pause wait: %d us for a %d ms pause", deltaSum, pauseMS)
	}
}
