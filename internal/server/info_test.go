// @tag server
// @tag info
package server

import (
	"strings"
	"testing"

	"github.com/eleksir/pekoe/internal/pubsub"
)

func TestInfoSectionSelection(t *testing.T) {
	srv, _ := newRealHubServer(t)

	def := srv.buildInfo(nil)
	if got := strings.Count(def, "\r\n# "); got != 13 {
		// 14 headers: the first has no leading CRLF.
		t.Fatalf("default INFO sections = %d, want 14: %q", got+1, def)
	}
	if !strings.HasPrefix(def, "# Server\r\n") {
		t.Fatalf("default INFO should start with # Server: %q", def)
	}

	serverOnly := srv.buildInfo([][]byte{[]byte("server")})
	if strings.Count(serverOnly, "# ") != 1 || !strings.HasPrefix(serverOnly, "# Server\r\n") {
		t.Fatalf("INFO server = %q", serverOnly)
	}

	all := srv.buildInfo([][]byte{[]byte("all")})
	if !strings.Contains(all, "# Commandstats\r\n") || !strings.Contains(all, "# Latencystats\r\n") {
		t.Fatalf("INFO all should include Commandstats and Latencystats: %q", all)
	}
	if strings.Count(all, "\r\n# ") != 15 {
		t.Fatalf("INFO all should have 16 sections: %q", all)
	}

	if out := srv.buildInfo([][]byte{[]byte("doesnotexist")}); out != "" {
		t.Fatalf("unknown section should emit nothing: %q", out)
	}
}

func TestInfoUnknownSectionWire(t *testing.T) {
	srv, _ := newRealHubServer(t)
	client := pubsub.NewClient(newMockServerConn())
	if out := runClientCmd(t, srv, client, "info", "doesnotexist"); out != "$0\r\n\r\n" {
		t.Fatalf("INFO unknown wire = %q, want empty bulk", out)
	}
}
