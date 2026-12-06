// @tag server
// @tag fuzz
package server

import (
	"bytes"
	"errors"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/eleksir/pekoe/internal/logger"
	"github.com/eleksir/pekoe/internal/pubsub"
)

// silenceFuzzLogs keeps command dispatch from writing thousands of log lines
// while a fuzz worker runs. It only redirects the process logger; no assertion
// depends on log output.
var silenceFuzzLogsOnce sync.Once

func silenceFuzzLogs() {
	silenceFuzzLogsOnce.Do(func() {
		_ = logger.SetOutput(os.DevNull)
	})
}

// encodeArgv encodes argv as <len byte><bytes>... so a fuzz seed can carry any
// byte, including NUL and CR/LF.
func encodeArgv(args ...string) []byte {
	var out []byte
	for _, a := range args {
		if len(a) > 255 {
			a = a[:255]
		}
		out = append(out, byte(len(a))) //nolint:gosec // a is capped at 255 bytes above
		out = append(out, a...)
	}
	return out
}

// decodeArgv is the inverse of encodeArgv with per-argument and count bounds.
func decodeArgv(data []byte, maxArgs, maxLen int) [][]byte {
	var out [][]byte
	for len(data) > 0 && len(out) < maxArgs {
		n := int(data[0])
		data = data[1:]
		if n > len(data) {
			n = len(data)
		}
		if n > maxLen {
			n = maxLen
		}
		arg := make([]byte, n)
		copy(arg, data[:n])
		data = data[n:]
		out = append(out, arg)
	}
	return out
}

// FuzzProcessCommand routes arbitrary commands through the real dispatcher and
// asserts: no panic, every reply is a valid frame sequence, unknown commands
// produce the canonical unknown-command error, and known commands never do.
//
//nolint:cyclop // one branch per dispatch outcome
func FuzzProcessCommand(f *testing.F) {
	seeds := [][]string{
		{},
		{"ping"},
		{"PING"},
		{"ping", "hello"},
		{"subscribe", "news"},
		{"unsubscribe"},
		{"psubscribe", "n*"},
		{"punsubscribe"},
		{"publish", "news", "payload\r\n"},
		{"pubsub", "channels"},
		{"pubsub", "numsub", "a", "b"},
		{"pubsub", "numpat"},
		{"pubsub", "help"},
		{"publish"},
		{"pubsub"},
		{"pubsub", "a\r\nb"},
		{"client", "id"},
		{"client", "setname", "n"},
		{"client", "setname", "a b"},
		{"client", "getname"},
		{"client", "list"},
		{"client", "list", "type", "pubsub"},
		{"client", "kill", "id", "1"},
		{"client", "reply", "off"},
		{"client", "pause", "1000"},
		{"client", "tracking", "on", "bcast"},
		{"client", "setinfo", "x\r\ny", "v"},
		{"client", "bogus\r\nx"},
		{"hello", "3"},
		{"hello", "2", "SETNAME", "n"},
		{"hello", "2", "BOGUS\r\nX"},
		{"reset"},
		{"select", "15"},
		{"select", "16"},
		{"info"},
		{"info", "memory", "stats"},
		{"quit"},
		{"bogus"},
		{"bogus", "a", "b"},
		{"post"},
		{"HOST:", "x"},
		{"", ""},
		{"SUBSCRIBE", "\x00\xff\r\n"},
	}
	for _, s := range seeds {
		f.Add(encodeArgv(s...))
	}

	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 2048 {
			return
		}
		argv := decodeArgv(data, 12, 256)
		if len(argv) == 0 {
			return
		}

		out, dispatchErr := fuzzRunCommand(t, argv)
		if err := validateReplyFrames(out); err != nil {
			t.Fatalf("invalid reply frames for %q: %v\noutput=%q", argv, err, out)
		}

		frames, err := replyFrameLines(out)
		if err != nil {
			t.Fatalf("frame split for %q: %v", argv, err)
		}
		// Dispatch resolves command names with asciiLower (ASCII-only, C
		// dictSdsCaseHash), not strings.ToLower (Unicode-aware), so the
		// oracle must use the same folding (C7-N3).
		name := asciiLower(string(argv[0]))
		_, known := commandTable[name]

		// The cross-protocol guard resolves nothing either, but it closes the
		// connection with no reply at all (server.c:4501-4506;
		// routing.md:65-69), so it is not an unknown-command error. The guard
		// matches argv[0] with C strcasecmp, which stops at an embedded NUL
		// (server.c:4503), so "HOST:\x00" is the same probe as "HOST:"; use
		// token() (NUL-truncated, ASCII-lowered) to mirror that.
		guardName := token(argv[0])
		if !known && (guardName == "post" || guardName == "host:") {
			if !errors.Is(dispatchErr, ErrCloseConnection) {
				t.Fatalf("guard %q dispatcher error = %v, want ErrCloseConnection", name, dispatchErr)
			}
			if len(out) != 0 {
				t.Fatalf("guard %q emitted a reply: %q", name, out)
			}
			return
		}
		if dispatchErr != nil && !errors.Is(dispatchErr, ErrQuit) {
			t.Fatalf("processCommand(%q): %v", argv, dispatchErr)
		}

		if !known {
			// Exactly one frame: a CR/LF regression in the interpolated name or
			// args would split the error into extra frames that still parse as
			// valid, so a framing check alone cannot see it.
			if len(frames) != 1 || frames[0][0] != '-' ||
				!bytes.HasPrefix(frameLine(frames[0]), []byte("-ERR unknown command ")) {
				t.Fatalf("unknown command %q must reply exactly one canonical unknown-command error, got %q", argv[0], out)
			}
			return
		}
		for _, frame := range frames {
			if frame[0] == '-' && bytes.HasPrefix(frameLine(frame), []byte("-ERR unknown command ")) {
				t.Fatalf("known command %q reported itself unknown: %q", argv[0], out)
			}
		}
	})
}

// invalidArityCases maps each command to an argument list that fails before any
// handler side effect, so the reply depends only on the dispatcher.
var invalidArityCases = map[string][]string{
	"subscribe":  {},
	"psubscribe": {},
	"publish":    {},
	"reset":      {"x"},
	"select":     {},
	"client":     {},
	"pubsub":     {},
	"ping":       {"a", "b"},
	"hello":      {"2", "BOGUS"},
}

// FuzzDispatchCaseInsensitive checks the SPEC invariant
// dispatch(cmd) == dispatch(upper(cmd)) == dispatch(lower(cmd)) on inputs that
// deterministically reach a router-level error.
func FuzzDispatchCaseInsensitive(f *testing.F) {
	for name := range invalidArityCases {
		f.Add([]byte(name))
		f.Add([]byte(strings.ToUpper(name)))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		name := strings.ToLower(string(data))
		args, ok := invalidArityCases[name]
		if !ok {
			return
		}

		want := fuzzRunArgv(t, append([]string{name}, args...))
		for _, variant := range []string{strings.ToUpper(name), alternatingCase(name)} {
			got := fuzzRunArgv(t, append([]string{variant}, args...))
			if !bytes.Equal(got, want) {
				t.Fatalf("dispatch(%q, %q) = %q, dispatch(%q, %q) = %q; command names must be case-insensitive",
					variant, args, got, name, args, want)
			}
		}
	})
}

func alternatingCase(s string) string {
	b := []byte(s)
	for i := range b {
		if i%2 == 0 {
			if b[i] >= 'a' && b[i] <= 'z' {
				b[i] -= 'a' - 'A'
			}
		}
	}
	return string(b)
}

func fuzzRunArgv(t *testing.T, args []string) []byte {
	t.Helper()
	argv := make([][]byte, len(args))
	for i, a := range args {
		argv[i] = []byte(a)
	}
	out, err := fuzzRunCommand(t, argv)
	if err != nil && !errors.Is(err, ErrQuit) {
		t.Fatalf("processCommand(%q): %v", args, err)
	}
	return out
}

// fuzzRunCommand executes one command against a fresh server and client and
// returns the flushed reply bytes together with the dispatcher error, so a
// target can assert on an expected ErrCloseConnection (the post/host: guard)
// instead of treating every non-nil error as a failure.
func fuzzRunCommand(t *testing.T, argv [][]byte) ([]byte, error) {
	t.Helper()
	silenceFuzzLogs()

	srv, _ := newClientTestServer(t)
	client := pubsub.NewClient(newMockServerConn())
	defer func() { _ = client.Close() }()

	conn := newMockServerConn()
	w := NewConnWriter(conn)
	dispatchErr := srv.processCommand(client, &Command{Args: argv}, w)
	if err := w.Flush(); err != nil {
		t.Fatalf("flush(%q): %v", argv, err)
	}
	return append([]byte(nil), conn.writer.Bytes()...), dispatchErr
}

// TestErrorRepliesSanitizeUserBytes is the ERR-001 regression test: user bytes
// echoed into an error message must not split the error frame.
func TestErrorRepliesSanitizeUserBytes(t *testing.T) {
	cases := [][]string{
		{"pubsub", "a\r\nb"},
		{"client", "bogus\r\nx"},
		{"client", "setinfo", "x\r\ny", "v"},
		{"client", "kill", "type", "x\r\ny"},
		{"client", "kill", "user", "x\r\ny"},
		{"client", "list", "type", "x\r\ny"},
		{"hello", "2", "BOGUS\r\nX"},
	}
	for _, args := range cases {
		out := fuzzRunArgv(t, args)
		if err := validateReplyFrames(out); err != nil {
			t.Fatalf("%q produced invalid frames: %v\noutput=%q", args, err, out)
		}
		frames, err := replyFrameLines(out)
		if err != nil {
			t.Fatalf("%q: %v", args, err)
		}
		if len(frames) != 1 || frames[0][0] != '-' {
			t.Fatalf("%q must produce exactly one error frame, got %q", args, out)
		}
		if bytes.ContainsAny(frameLine(frames[0]), "\r\n") {
			t.Fatalf("%q error line still contains a line break", args)
		}
	}
}
