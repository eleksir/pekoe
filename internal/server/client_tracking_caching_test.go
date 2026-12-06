package server

import (
	"strings"
	"testing"

	"github.com/eleksir/pekoe/internal/pubsub"
)

// Regression tests for C7-N1: C's enableTracking clears BROKEN_REDIR, BCAST,
// OPTIN, OPTOUT and NOLOOP but not CLIENT_TRACKING_CACHING (tracking.c:166-195),
// so a repeated CLIENT TRACKING ON keeps an armed one-shot CACHING flag.
// The contract says so at client-stubs.md:125-127,225 and spec.project.md:327.

// newTrackingClient returns a server and an unregistered client for the
// tracking tests.
func newTrackingClient(t *testing.T) (*Server, *pubsub.Client) {
	t.Helper()
	srv, _ := newRealHubServer(t)
	client := pubsub.NewClient(newMockServerConn())
	t.Cleanup(func() { _ = client.Close() })
	return srv, client
}

// mustOK runs one command and fails unless the reply is exactly +OK.
func mustOK(t *testing.T, srv *Server, client *pubsub.Client, args ...string) {
	t.Helper()
	if out := runClientCmd(t, srv, client, args...); out != "+OK\r\n" {
		t.Fatalf("%v = %q, want +OK", args, out)
	}
}

func TestCachingPreservedByTrackingOn(t *testing.T) {
	srv, client := newTrackingClient(t)

	mustOK(t, srv, client, "client", "tracking", "on", "optin")
	mustOK(t, srv, client, "client", "caching", "yes")
	mustOK(t, srv, client, "client", "tracking", "on", "optin")
	if flags := trackingInfoFlags(t, srv, client); !strings.Contains(flags, "caching-yes") {
		t.Fatalf("caching-yes lost across TRACKING ON: %s", flags)
	}
}

func TestCachingNoPreservedByTrackingOn(t *testing.T) {
	srv, client := newTrackingClient(t)

	mustOK(t, srv, client, "client", "tracking", "on", "optout")
	mustOK(t, srv, client, "client", "caching", "no")
	mustOK(t, srv, client, "client", "tracking", "on", "optout")
	if flags := trackingInfoFlags(t, srv, client); !strings.Contains(flags, "caching-no") {
		t.Fatalf("caching-no lost across TRACKING ON: %s", flags)
	}
}

// TRACKING OFF still clears the flag (disableTracking, tracking.c:77-80).
func TestCachingClearedByTrackingOff(t *testing.T) {
	srv, client := newTrackingClient(t)

	mustOK(t, srv, client, "client", "tracking", "on", "optout")
	mustOK(t, srv, client, "client", "caching", "no")
	mustOK(t, srv, client, "client", "tracking", "off")
	mustOK(t, srv, client, "client", "tracking", "on", "optout")
	if flags := trackingInfoFlags(t, srv, client); strings.Contains(flags, "caching-no") {
		t.Fatalf("caching-no survived TRACKING OFF: %s", flags)
	}
}
