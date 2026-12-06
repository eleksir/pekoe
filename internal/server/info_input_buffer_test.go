package server

import (
	"strings"
	"testing"

	"github.com/eleksir/pekoe/internal/pubsub"
)

// Regression test for C7-N4: `client_recent_max_input_buffer` is DS ("max input
// buffer over clients", info.md:132); C samples querybuf + argv memory per
// client into the recent-peak ring (server.c:1038-1051,1189-1197). pekoe tracks
// the analogous qbuf/argv-mem per client, so the field must report their
// maximum instead of a constant 0.
func TestInfoClientsRecentMaxInputBuffer(t *testing.T) {
	srv, hub := newRealHubServer(t)

	// An empty hub reports 0 (covered exactly by TestInfoClientsSectionExact).
	if got := infoFieldValue(t, srv.infoSection("clients"), "client_recent_max_input_buffer"); got != "0" {
		t.Fatalf("empty hub client_recent_max_input_buffer = %q, want 0", got)
	}

	client := pubsub.NewClient(newMockServerConn())
	defer func() { _ = client.Close() }()
	hub.RegisterClient(client)
	client.SetCommandInput(4096, connReadBufferSize-4096, 128)

	got := infoFieldValue(t, srv.infoSection("clients"), "client_recent_max_input_buffer")
	if got != "4224" {
		t.Fatalf("client_recent_max_input_buffer = %q, want 4224 (qbuf 4096 + argv-mem 128)", got)
	}
}

// infoFieldValue returns one Clients-section field value, failing when absent.
func infoFieldValue(t *testing.T, section, field string) string {
	t.Helper()
	for _, line := range strings.Split(section, "\r\n") {
		if name, value, ok := strings.Cut(line, ":"); ok && name == field {
			return value
		}
	}
	t.Fatalf("section missing %s:\n%s", field, section)
	return ""
}
