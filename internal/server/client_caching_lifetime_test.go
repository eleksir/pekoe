package server

import (
	"strings"
	"testing"

	"github.com/eleksir/pekoe/internal/pubsub"
)

// Regression tests for B8: the CLIENT CACHING one-shot is cleared at the end
// of any request whose resolved proc is not clientCommand — including
// CLIENT SETINFO (its own proc) and a bare CLIENT container / unknown
// subcommand (proc NULL) — while ordinary CLIENT subcommands preserve it
// (client-introspection.md:63-68).
func trackingInfoFlags(t *testing.T, srv *Server, client *pubsub.Client) string {
	t.Helper()
	out := runClientCmd(t, srv, client, "client", "trackinginfo")
	i := strings.Index(out, "flags")
	if i < 0 {
		t.Fatalf("TRACKINGINFO has no flags: %q", out)
	}
	return out[i:]
}

func TestCachingClearedBySetinfo(t *testing.T) {
	srv, _ := newRealHubServer(t)
	client := pubsub.NewClient(newMockServerConn())
	defer func() { _ = client.Close() }()

	if out := runClientCmd(t, srv, client, "client", "tracking", "on", "optin"); out != "+OK\r\n" {
		t.Fatalf("TRACKING ON OPTIN = %q", out)
	}
	if out := runClientCmd(t, srv, client, "client", "caching", "yes"); out != "+OK\r\n" {
		t.Fatalf("CACHING YES = %q", out)
	}
	if out := runClientCmd(t, srv, client, "client", "setinfo", "lib-name", "x"); out != "+OK\r\n" {
		t.Fatalf("SETINFO = %q", out)
	}
	if flags := trackingInfoFlags(t, srv, client); strings.Contains(flags, "caching-yes") {
		t.Fatalf("caching-yes survived CLIENT SETINFO: %s", flags)
	}
}

func TestCachingClearedByBareClientContainer(t *testing.T) {
	srv, _ := newRealHubServer(t)
	client := pubsub.NewClient(newMockServerConn())
	defer func() { _ = client.Close() }()

	if out := runClientCmd(t, srv, client, "client", "tracking", "on", "optin"); out != "+OK\r\n" {
		t.Fatalf("TRACKING ON OPTIN = %q", out)
	}
	if out := runClientCmd(t, srv, client, "client", "caching", "yes"); out != "+OK\r\n" {
		t.Fatalf("CACHING YES = %q", out)
	}
	runClientCmd(t, srv, client, "client") // bare container, proc NULL
	if flags := trackingInfoFlags(t, srv, client); strings.Contains(flags, "caching-yes") {
		t.Fatalf("caching-yes survived the bare CLIENT container: %s", flags)
	}
}

func TestCachingPreservedByOrdinaryClientSubcommand(t *testing.T) {
	srv, _ := newRealHubServer(t)
	client := pubsub.NewClient(newMockServerConn())
	defer func() { _ = client.Close() }()

	if out := runClientCmd(t, srv, client, "client", "tracking", "on", "optin"); out != "+OK\r\n" {
		t.Fatalf("TRACKING ON OPTIN = %q", out)
	}
	if out := runClientCmd(t, srv, client, "client", "caching", "yes"); out != "+OK\r\n" {
		t.Fatalf("CACHING YES = %q", out)
	}
	if out := runClientCmd(t, srv, client, "client", "getname"); out != "$-1\r\n" {
		t.Fatalf("GETNAME = %q, want $-1", out)
	}
	if flags := trackingInfoFlags(t, srv, client); !strings.Contains(flags, "caching-yes") {
		t.Fatalf("caching-yes lost across CLIENT GETNAME: %s", flags)
	}
}
