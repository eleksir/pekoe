package server

import (
	"testing"

	"github.com/eleksir/pekoe/internal/pubsub"
)

// Regression tests for B7: validation walks a C string, so an embedded NUL
// stops the scan and bytes after it are stored unvalidated (SPEC-pinned
// quirk, client-setname.md:36-41).
func TestClientSetnameEmbeddedNulStored(t *testing.T) {
	srv, _ := newRealHubServer(t)
	client := pubsub.NewClient(newMockServerConn())
	defer func() { _ = client.Close() }()

	// The prefix "ok" is valid, so the whole value is accepted and stored.
	if out := runClientCmd(t, srv, client, "client", "setname", "ok\x00evil space"); out != "+OK\r\n" {
		t.Fatalf("SETNAME with embedded NUL = %q, want +OK", out)
	}
	if out := runClientCmd(t, srv, client, "client", "getname"); out != "$13\r\nok\x00evil space\r\n" {
		t.Fatalf("GETNAME = %q, want the full stored value", out)
	}
}

func TestClientSetnameInvalidPrefixStillRejected(t *testing.T) {
	srv, _ := newRealHubServer(t)
	client := pubsub.NewClient(newMockServerConn())
	defer func() { _ = client.Close() }()

	want := "-ERR Client names cannot contain spaces, newlines or special characters.\r\n"
	if out := runClientCmd(t, srv, client, "client", "setname", "a b"); out != want {
		t.Fatalf("SETNAME 'a b' = %q", out)
	}
	// The invalid byte sits BEFORE the NUL: still rejected.
	if out := runClientCmd(t, srv, client, "client", "setname", "a b\x00ok"); out != want {
		t.Fatalf("SETNAME 'a b\\x00ok' = %q", out)
	}
}

func TestClientSetinfoEmbeddedNulStored(t *testing.T) {
	srv, _ := newRealHubServer(t)
	client := pubsub.NewClient(newMockServerConn())
	defer func() { _ = client.Close() }()

	if out := runClientCmd(t, srv, client, "client", "setinfo", "lib-name", "lib\x00bad value"); out != "+OK\r\n" {
		t.Fatalf("SETINFO with embedded NUL = %q, want +OK", out)
	}
}
