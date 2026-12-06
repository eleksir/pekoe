// @tag server
// @tag test
package server

import (
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/eleksir/pekoe/internal/pubsub"
)

// TestUnknownCommandArgsBudget pins E2: C measures the 128-byte budget over the
// accumulated args suffix only, so each argument keeps being appended while the
// suffix is shorter than 128 bytes, cut to the remaining budget
// (server.c:4360-4365). 30 four-byte arguments therefore yield 19 groups.
func TestUnknownCommandArgsBudget(t *testing.T) {
	args := make([][]byte, 30)
	for i := range args {
		args[i] = []byte("abcd")
	}
	got := unknownCommandError("bogus", args)
	const prefix = "ERR unknown command 'bogus', with args beginning with: "
	suffix := strings.TrimPrefix(got, prefix)
	// 18 full groups (126 bytes) are appended, then a 19th cut to the 2 bytes
	// left in the budget: C appends while sdslen(args) < 128 with precision
	// 128 - sdslen(args), so the suffix ends 3 bytes over the budget.
	want := strings.Repeat("'abcd' ", 18) + "'ab' "
	if suffix != want {
		t.Fatalf("args suffix = %q, want %q", suffix, want)
	}
	if len(suffix) != 131 {
		t.Fatalf("args suffix length = %d, want 131", len(suffix))
	}
	if got := unknownCommandError("bogus", [][]byte{[]byte("x"), []byte("y")}); got !=
		"ERR unknown command 'bogus', with args beginning with: 'x' 'y' " {
		t.Fatalf("short suffix = %q", got)
	}
	long := strings.Repeat("z", 200)
	if got := unknownCommandError(long, nil); got != "ERR unknown command '"+long[:128]+"'" {
		t.Fatalf("long name = %q", got)
	}
}

// rankArgv encodes argv as a RESP command array.
func rankArgv(argv ...string) string {
	var b strings.Builder
	b.WriteString("*" + strconv.Itoa(len(argv)) + "\r\n")
	for _, a := range argv {
		b.WriteString("$" + strconv.Itoa(len(a)) + "\r\n" + a + "\r\n")
	}
	return b.String()
}

// runRawFrame sends one pre-encoded frame to a fresh live connection and returns
// the reply bytes that arrive within the deadline.
func runRawFrame(t *testing.T, frame string) string {
	t.Helper()
	srv, _ := newRealHubServer(t)
	srv.cfg.MaxMsgBytes = 1 << 20
	conn, _ := startHandleConn(t, srv)
	defer func() { _ = conn.Close() }()
	if _, err := conn.Write([]byte(frame)); err != nil {
		t.Fatalf("write %q: %v", frame, err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(700 * time.Millisecond))
	buf := make([]byte, 4096)
	n, _ := conn.Read(buf)
	return string(buf[:n])
}

// TestErrorTextStopsAtNUL pins E3: C renders interpolated tokens with
// %s/%.128s/%.*s, which stop at the first NUL byte, so a NUL inside a command
// name, argument or option truncates the rendered text
// (spec.project.md:256-258).
//
//nolint:cyclop // one assertion per interpolation site
func TestErrorTextStopsAtNUL(t *testing.T) {
	if got := unknownCommandError("bo\x00gus", nil); got != "ERR unknown command 'bo'" {
		t.Fatalf("name NUL: %q", got)
	}
	if got := unknownCommandError("bogus", [][]byte{[]byte("a\x00b")}); got !=
		"ERR unknown command 'bogus', with args beginning with: 'a' " {
		t.Fatalf("arg NUL: %q", got)
	}
	if got := truncate128("se\x00tname"); got != "se" {
		t.Fatalf("truncate128 NUL: %q", got)
	}
	if out := runRawFrame(t, rankArgv("bogus\x00cmd", "a\x00b")); out !=
		"-ERR unknown command 'bogus', with args beginning with: 'a' \r\n" {
		t.Fatalf("live unknown command NUL: %q", out)
	}
	if out := runRawFrame(t, rankArgv("hello", "3", "BOG\x00US")); !strings.Contains(out, "'BOG'") {
		t.Fatalf("live HELLO option NUL: %q", out)
	}
	if out := runRawFrame(t, rankArgv("client", "setinfo", "BOG\x00US", "v")); !strings.Contains(out, "Unrecognized option 'BOG'") {
		t.Fatalf("live SETINFO option NUL: %q", out)
	}

	c := pubsub.NewClient(newMockServerConn())
	c.SetName("ok\x00evil")
	c.SetLibName("ln\x00x")
	c.SetLibVer("lv\x00y")
	line := c.InfoString()
	if !strings.Contains(line, " name=ok ") {
		t.Fatalf("name field not NUL-truncated: %q", line)
	}
	if !strings.Contains(line, " lib-name=ln ") || !strings.Contains(line, " lib-ver=lv ") {
		t.Fatalf("lib fields not NUL-truncated: %q", line)
	}
	if strings.ContainsRune(line, 0) {
		t.Fatalf("line contains a raw NUL: %q", line)
	}
}

// TestProtocolErrorDescriptionIsCanonical pins E9: no parse path may render the
// generic sentinel text into cmd_error.protocol(desc); a non-array frame reports
// pekoe's documented non-array substitute.
func TestProtocolErrorDescriptionIsCanonical(t *testing.T) {
	for _, frame := range []string{":abc\r\n", "\r\n", ":9999999999999999999999\r\n"} {
		out := runRawFrame(t, frame)
		if strings.Contains(out, "Protocol error: protocol error") {
			t.Fatalf("frame %q leaked the sentinel text: %q", frame, out)
		}
		if !strings.Contains(out, "-ERR Protocol error: expected '*'") {
			t.Fatalf("frame %q: reply %q, want the canonical non-array description", frame, out)
		}
	}
}
