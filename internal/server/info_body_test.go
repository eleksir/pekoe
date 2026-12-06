// @tag server
// @tag info
package server

import (
	"strings"
	"testing"
)

// C writes the blank line before every section except the first
// (server.c:6416), so the body ends with the last field line and never with an
// extra blank line. INFO server must not contain any blank line at all.
func TestInfoBodyHasNoTrailingBlankLine(t *testing.T) {
	srv, _ := newRealHubServer(t)

	def := srv.buildInfo(nil)
	if strings.HasSuffix(def, "\r\n\r\n") {
		t.Fatalf("default INFO ends with a blank line: %q", def[len(def)-16:])
	}
	if !strings.HasSuffix(def, "\r\n") {
		t.Fatalf("default INFO does not end with a field terminator")
	}
	if got := strings.Count(def, "\r\n\r\n"); got != 13 {
		t.Fatalf("default INFO separators = %d, want 13", got)
	}

	single := srv.buildInfo([][]byte{[]byte("server")})
	if strings.Contains(single, "\r\n\r\n") {
		t.Fatalf("INFO server contains a blank line: %q", single)
	}
	if !strings.HasSuffix(single, "\r\n") {
		t.Fatalf("INFO server does not end with a field terminator")
	}
}
