// @tag server
// @tag test
package server

import (
	"strconv"
	"strings"
	"testing"

	"github.com/eleksir/pekoe/internal/pubsub"
)

// cmdStatLine returns the `# Commandstats` line for one command name.
func cmdStatLine(t *testing.T, body, name string) string {
	t.Helper()
	for _, line := range strings.Split(body, "\r\n") {
		if strings.HasPrefix(line, "cmdstat_"+name+":") {
			return line
		}
	}
	t.Fatalf("no cmdstat line for %q in:\n%s", name, body)
	return ""
}

// cmdStatField reads one `key=value` field from a cmdstat line.
func cmdStatField(t *testing.T, line, key string) string {
	t.Helper()
	_, fields, _ := strings.Cut(line, ":")
	for _, part := range strings.Split(fields, ",") {
		if strings.HasPrefix(part, key+"=") {
			return strings.TrimPrefix(part, key+"=")
		}
	}
	t.Fatalf("field %q missing from %q", key, line)
	return ""
}

// TestCommandStatsRejectedAndFailed pins E7: INFO # Commandstats carries one line
// per registered command that was called **or rejected**, with the real
// rejected/failed counters (info.md:383-396; rejected_calls in rejectCommandSds
// server.c:4292, failed_calls via incrCommandStatsOnError in call()
// server.c:4080).
//
//nolint:cyclop // one assertion per counter
func TestCommandStatsRejectedAndFailed(t *testing.T) {
	srv, _ := newRealHubServer(t)
	client := pubsub.NewClient(newMockServerConn())
	srv.hub.RegisterClient(client)
	defer srv.hub.UnregisterClient(client)

	// Dispatch rejection: SUBSCRIBE without a channel (arity -2).
	if out := runClientCmd(t, srv, client, "subscribe"); !strings.Contains(out, "wrong number of arguments for 'subscribe'") {
		t.Fatalf("subscribe arity reply = %q", out)
	}
	// Executed command that replied with an error (handler arity check).
	if out := runClientCmd(t, srv, client, "ping", "a", "b"); !strings.Contains(out, "wrong number of arguments for 'ping'") {
		t.Fatalf("ping reply = %q", out)
	}
	// Executed command that replied with an error (bad integer).
	if out := runClientCmd(t, srv, client, "select", "abc"); !strings.Contains(out, "not an integer") {
		t.Fatalf("select reply = %q", out)
	}

	body := srv.commandStatsSection()

	sub := cmdStatLine(t, body, "subscribe")
	if got := cmdStatField(t, sub, "calls"); got != "0" {
		t.Errorf("subscribe calls = %q, want 0", got)
	}
	if got := cmdStatField(t, sub, "rejected_calls"); got != "1" {
		t.Errorf("subscribe rejected_calls = %q, want 1", got)
	}
	if got := cmdStatField(t, sub, "failed_calls"); got != "0" {
		t.Errorf("subscribe failed_calls = %q, want 0", got)
	}

	ping := cmdStatLine(t, body, "ping")
	if got := cmdStatField(t, ping, "calls"); got != "1" {
		t.Errorf("ping calls = %q, want 1", got)
	}
	if got := cmdStatField(t, ping, "failed_calls"); got != "1" {
		t.Errorf("ping failed_calls = %q, want 1", got)
	}
	if got := cmdStatField(t, ping, "rejected_calls"); got != "0" {
		t.Errorf("ping rejected_calls = %q, want 0", got)
	}

	sel := cmdStatLine(t, body, "select")
	if got := cmdStatField(t, sel, "failed_calls"); got != "1" {
		t.Errorf("select failed_calls = %q, want 1", got)
	}
	// usec_per_call stays 0.00 for a rejected-only command.
	if got := cmdStatField(t, sub, "usec_per_call"); got != "0.00" {
		t.Errorf("subscribe usec_per_call = %q, want 0.00", got)
	}
	if _, err := strconv.ParseInt(cmdStatField(t, sub, "usec"), 10, 64); err != nil {
		t.Errorf("subscribe usec is not an integer: %v", err)
	}
}
