// @tag server
// @tag fuzz
package server

import (
	"strconv"
	"strings"
	"testing"

	"github.com/eleksir/pekoe/internal/protocol"
	"github.com/eleksir/pekoe/internal/pubsub"
)

// assertSingleClientLine checks a CLIENT LIST payload is exactly the line for
// the given client id.
func assertSingleClientLine(t *testing.T, args [][]byte, payload, id string) {
	t.Helper()
	lines := strings.Split(strings.TrimSuffix(payload, "\n"), "\n")
	if len(lines) != 1 {
		t.Fatalf("buildClientList(%q) = %q, want exactly one client line", args, payload)
	}
	fields := strings.Fields(lines[0])
	if len(fields) == 0 || fields[0] != "id="+id {
		t.Fatalf("buildClientList(%q) = %q, want the line for id=%s", args, payload, id)
	}
}

// assertClientListFilter checks the accepted-filter results that the single
// registered client makes predictable (C appends one line per CLIENT LIST ID
// match and one line per client for a TYPE filter, networking.c:4459-4489).
func assertClientListFilter(t *testing.T, args [][]byte, payload, id string) {
	t.Helper()
	if len(args) == 0 {
		assertSingleClientLine(t, args, payload, id)
		return
	}
	if len(args) != 2 {
		return
	}
	switch strings.ToLower(string(args[0])) + " " + strings.ToLower(string(args[1])) {
	case "type normal", "id " + id:
		assertSingleClientLine(t, args, payload, id)
	case "type pubsub", "id 999999999":
		if payload != "" {
			t.Fatalf("buildClientList(%q) = %q, want no matching client", args, payload)
		}
	}
}

// assertClientListLines checks the payload is a sequence of canonical client
// lines with no embedded line break.
func assertClientListLines(t *testing.T, args [][]byte, payload string) {
	t.Helper()
	for _, line := range strings.Split(strings.TrimSuffix(payload, "\n"), "\n") {
		if line == "" {
			continue
		}
		if !strings.HasPrefix(line, "id=") {
			t.Fatalf("buildClientList(%q) emitted a malformed client line %q", args, line)
		}
		if strings.ContainsAny(line, "\r\n") {
			t.Fatalf("buildClientList(%q) emitted an embedded line break", args)
		}
	}
}

// documentedClientListError reports whether msg is one of the CLIENT LIST
// errors in the canonical catalog.
func documentedClientListError(msg string) bool {
	if msg == "ERR syntax error" || msg == "ERR Invalid client ID" {
		return true
	}
	return strings.HasPrefix(msg, "ERR Unknown client type '")
}

// FuzzBuildClientList feeds arbitrary CLIENT LIST filters and asserts the
// result is either canonical client lines or one of the documented errors.
// The one registered client is the only state an accepted filter can see, so
// the unfiltered/NORMAL/ID forms must return exactly its line and PUBSUB must
// return nothing.
func FuzzBuildClientList(f *testing.F) {
	seeds := [][]string{
		{},
		{"type", "pubsub"},
		{"type", "normal"},
		{"type", "master"},
		{"type", "slave"},
		{"type", "replica"},
		{"type", "bogus"},
		{"type", "pubsub", "extra"},
		{"id", "1"},
		{"id", "1", "2"},
		{"id", "notanumber"},
		{"id"},
		{"bogus"},
	}
	for _, s := range seeds {
		f.Add(encodeArgv(s...))
	}

	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 512 {
			return
		}
		srv, hub := newClientTestServer(t)
		client := pubsub.NewClient(newMockServerConn())
		defer func() { _ = client.Close() }()
		hub.RegisterClient(client)

		args := decodeArgv(data, 8, 64)
		payload, errMsg := srv.buildClientList(args)
		if errMsg != "" {
			if !documentedClientListError(errMsg) {
				t.Fatalf("buildClientList(%q) returned undocumented error %q", args, errMsg)
			}
			return
		}
		assertClientListFilter(t, args, payload, strconv.FormatUint(client.ID(), 10))
		assertClientListLines(t, args, payload)
	})
}

// FuzzApplyClientTracking drives the CLIENT TRACKING option matrix and asserts
// the accepted state keeps Redis' invariants even for arbitrary option order.
//
//nolint:cyclop // option-matrix assertions are intentionally linear
func FuzzApplyClientTracking(f *testing.F) {
	seeds := [][]string{
		{"on"}, {"off"}, {"on", "bcast"}, {"on", "optin"}, {"on", "optout"},
		{"on", "bcast", "optin"}, {"on", "optin", "optout"},
		{"on", "noloop"}, {"on", "redirect", "1"}, {"on", "prefix", "x"},
		{"on", "bcast", "prefix", "x"}, {"on", "bcast", "prefix", "x", "prefix", "x"},
		{"on", "bcast", "prefix", "z", "prefix", "a"},
		{"bogus"}, {"on", "redirect", "999999"}, {"on", "redirect", "notint"},
		{"on", "redirect", "1", "redirect", "2"}, {"on", "prefix"},
	}
	for _, s := range seeds {
		f.Add(encodeArgv(s...))
	}

	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 512 {
			return
		}
		parts := decodeArgv(data, 8, 64)
		if len(parts) == 0 {
			return
		}
		mode := string(parts[0])
		args := parts[1:]

		srv, hub := newClientTestServer(t)
		target := pubsub.NewClient(newMockServerConn())
		defer func() { _ = target.Close() }()
		hub.RegisterClient(target)
		client := pubsub.NewClient(newMockServerConn())
		defer func() { _ = client.Close() }()
		hub.RegisterClient(client)

		msg, ok := srv.applyClientTracking(client, mode, args)
		if !ok {
			// The text interpolates raw prefix bytes: C builds it raw in
			// tracking.c:106-127 and sanitises at serialisation
			// (addReplyErrorFormat, networking.c:831-835), and pekoe mirrors
			// that split in protocol.MakeError (ERR-001). Assert the emitted
			// frame, not the intermediate message.
			frame := strings.TrimSuffix(string(protocol.MakeError("ERR "+msg)), "\r\n")
			if strings.ContainsAny(frame, "\r\n") {
				t.Fatalf("tracking error frame %q contains a line break", frame)
			}
			if client.Tracking().Enabled {
				t.Fatalf("tracking was enabled despite error %q", msg)
			}
			return
		}

		st := client.Tracking()
		if st.Optin && st.Optout {
			t.Fatalf("accepted OPTIN+OPTOUT state: %+v", st)
		}
		if st.Bcast && (st.Optin || st.Optout) {
			t.Fatalf("accepted BCAST with OPTIN/OPTOUT: %+v", st)
		}
		if !st.Bcast && len(st.Prefixes) > 0 {
			t.Fatalf("accepted PREFIX without BCAST: %+v", st)
		}
		if st.Bcast && len(st.Prefixes) == 0 {
			t.Fatalf("BCAST must add the empty prefix: %+v", st)
		}
		for i := 0; i < len(st.Prefixes); i++ {
			for j := i + 1; j < len(st.Prefixes); j++ {
				if prefixesOverlap(st.Prefixes[i], st.Prefixes[j]) {
					t.Fatalf("accepted overlapping prefixes %q and %q", st.Prefixes[i], st.Prefixes[j])
				}
			}
		}
		// C iterates the prefix rax in lexicographic byte order, so the stored
		// set must be sorted and duplicate-free (C8-K1).
		for i := 1; i < len(st.Prefixes); i++ {
			if st.Prefixes[i-1] >= st.Prefixes[i] {
				t.Fatalf("prefixes not in strict rax order: %q", st.Prefixes)
			}
		}
		if st.Redirect > 0 && hub.GetClient(uint64(st.Redirect)) == nil {
			t.Fatalf("accepted redirect to a missing client id %d", st.Redirect)
		}
	})
}

// FuzzPrefixesOverlap cross-checks the prefix-collision predicate with a direct
// definition: two prefixes overlap iff one is a byte prefix of the other.
func FuzzPrefixesOverlap(f *testing.F) {
	f.Add(encodeArgv("a", "ab"))
	f.Add(encodeArgv("", "x"))
	f.Add(encodeArgv("abc", "abd"))
	f.Add(encodeArgv("x", "x"))
	f.Fuzz(func(t *testing.T, data []byte) {
		parts := decodeArgv(data, 2, 128)
		if len(parts) != 2 {
			return
		}
		a, b := string(parts[0]), string(parts[1])
		want := strings.HasPrefix(a, b) || strings.HasPrefix(b, a)
		if got := prefixesOverlap(a, b); got != want {
			t.Fatalf("prefixesOverlap(%q, %q) = %v, want %v", a, b, got, want)
		}
	})
}
