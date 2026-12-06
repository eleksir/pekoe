// @tag server
// @tag fuzz
package server

import (
	"bytes"
	"strings"
	"testing"
)

// FuzzBuildInfo feeds arbitrary INFO section arguments to the section selector
// and asserts the result is either empty or a sequence of well-formed
// "# Section" / "field:value" lines.
func FuzzBuildInfo(f *testing.F) {
	seeds := [][]string{
		{},
		{"default"},
		{"all"},
		{"everything"},
		{"memory"},
		{"server", "clients"},
		{"stats"},
		{"bogus"},
		{"debug"},
		{"all", "debug"},
		{"MEMORY", "Stats"},
		{""},
		{"\r\n"},
		{"server", "", "memory"},
	}
	for _, s := range seeds {
		f.Add(encodeArgv(s...))
	}

	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 512 {
			return
		}
		parts := decodeArgv(data, 8, 64)
		out := newSafeServer(t).buildInfo(parts)
		if out == "" {
			return
		}
		if !strings.HasSuffix(out, "\r\n") {
			t.Fatalf("INFO output is not CRLF terminated: %q", out)
		}
		for _, line := range strings.Split(strings.TrimSuffix(out, "\r\n"), "\r\n") {
			if line == "" {
				continue // section separator
			}
			if !strings.HasPrefix(line, "# ") && !strings.Contains(line, ":") {
				t.Fatalf("INFO emitted a malformed line %q", line)
			}
		}
	})
}

// newSafeServer builds a server with a mock hub for introspection-free targets.
func newSafeServer(t *testing.T) *Server {
	t.Helper()
	srv, _ := newClientTestServer(t)
	return srv
}

// TestBuildInfoAllExcludesDebug pins the documented section-selection rules:
// all/everything include every section except debug, and an unknown-only
// request emits nothing.
func TestBuildInfoAllExcludesDebug(t *testing.T) {
	srv := newSafeServer(t)

	all := srv.buildInfo([][]byte{[]byte("all")})
	if strings.Contains(all, "# Debug") {
		t.Fatalf("INFO all must exclude the debug section")
	}
	for _, header := range []string{"# Server", "# Clients", "# Memory", "# Persistence", "# Stats", "# CPU"} {
		if !strings.Contains(all, header) {
			t.Fatalf("INFO all is missing %s", header)
		}
	}

	if got := srv.buildInfo([][]byte{[]byte("debug")}); !strings.Contains(got, "# Debug") {
		t.Fatalf("INFO debug must include the debug section, got %q", got)
	}
	if got := srv.buildInfo([][]byte{[]byte("bogus")}); got != "" {
		t.Fatalf("INFO bogus must emit nothing, got %q", got)
	}

	defaultHeaders := infoHeaders(srv.buildInfo(nil))
	explicit := infoHeaders(srv.buildInfo([][]byte{[]byte("default")}))
	if strings.Join(defaultHeaders, ",") != strings.Join(explicit, ",") {
		t.Fatalf("INFO with no args and INFO default selected different sections: %v vs %v", defaultHeaders, explicit)
	}
}

func infoHeaders(out string) []string {
	var headers []string
	for _, line := range strings.Split(out, "\r\n") {
		if strings.HasPrefix(line, "# ") {
			headers = append(headers, line)
		}
	}
	return headers
}

// infoSectionNames is the closed set infoSection renders (info_sections.go
// :91-215). Any other name must render nothing, so a name that silently starts
// emitting a section is caught.
var infoSectionNames = map[string]bool{
	"server": true, "clients": true, "memory": true, "persistence": true,
	"threads": true, "stats": true, "replication": true, "cpu": true,
	"hotkeys": true, "module_list": true, "commandstats": true,
	"errorstats": true, "latencystats": true, "cluster": true,
	"keyspace": true, "keysizes": true, "debug": true,
}

// FuzzInfoSectionName checks the per-section renderer: a known name emits one
// CRLF-terminated section starting with its header, and an unknown name emits
// nothing at all (the selector relies on that to ignore bad INFO arguments).
func FuzzInfoSectionName(f *testing.F) {
	for _, s := range []string{"server", "clients", "memory", "persistence", "stats", "cpu", "threads", "keyspace", "debug", "bogus", "\x00"} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		name := strings.ToLower(string(bytes.TrimSpace(data)))
		out := newSafeServer(t).infoSection(name)
		if !infoSectionNames[name] {
			if out != "" {
				t.Fatalf("unknown section %q rendered %q, want nothing", name, out)
			}
			return
		}
		if !strings.HasPrefix(out, "# ") {
			t.Fatalf("section %q does not start with a header: %q", name, out)
		}
		if !strings.HasSuffix(out, "\r\n") {
			t.Fatalf("section %q is not CRLF terminated: %q", name, out)
		}
	})
}
