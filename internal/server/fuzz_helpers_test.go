// @tag server
// @tag fuzz
package server

import (
	"bytes"
	"regexp"
	"strconv"
	"strings"
	"testing"
)

// attrPattern is an independent oracle for the validated part of a CLIENT
// SETNAME/SETINFO value: Redis accepts every byte in [!..~] and nothing else
// (validateClientAttr, networking.c:4269-4274).
var attrPattern = regexp.MustCompile(`^[!-~]*$`)

// attrValid mirrors validateClientAttr's C-string walk: validation stops at the
// first NUL, so only the bytes before it are checked (networking.c:4269-4274;
// the truncation quirk is pinned by client-setname.md:36-41, B7).
func attrValid(data []byte) bool {
	if i := bytes.IndexByte(data, 0); i >= 0 {
		data = data[:i]
	}
	return attrPattern.Match(data)
}

// FuzzIsValidClientAttr cross-checks CLIENT SETNAME/SETINFO validation.
func FuzzIsValidClientAttr(f *testing.F) {
	for _, s := range []string{"", "name", "a b", "a\tb", "a\r\nb", "!", "~", "\x7f", "\x80", "\xff", "lib-1.2"} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		got := isValidClientAttr(string(data))
		want := attrValid(data)
		if got != want {
			t.Fatalf("isValidClientAttr(%q) = %v, want %v", data, got, want)
		}
	})
}

// humanBytesReference is the C formula (bytesToHuman, server.c:6047-6072):
// "%lluB" below 1 KiB, "%.2f<unit>" up to P, and the raw byte count again at
// or above 1 EiB (C's defensive else branch).
func humanBytesReference(n uint64) string {
	const ki = 1 << 10
	units := []struct {
		limit, div uint64
		suffix     string
	}{
		{ki * ki, ki, "K"},
		{ki * ki * ki, ki * ki, "M"},
		{ki * ki * ki * ki, ki * ki * ki, "G"},
		{ki * ki * ki * ki * ki, ki * ki * ki * ki, "T"},
		{ki * ki * ki * ki * ki * ki, ki * ki * ki * ki * ki, "P"},
	}
	if n < ki {
		return strconv.FormatUint(n, 10) + "B"
	}
	for _, u := range units {
		if n < u.limit {
			return strconv.FormatFloat(float64(n)/float64(u.div), 'f', 2, 64) + u.suffix
		}
	}
	return strconv.FormatUint(n, 10) + "B"
}

// FuzzHumanBytes checks the INFO *_human formatter against the C formula for
// every input, including the unit boundaries and the EiB fallback.
func FuzzHumanBytes(f *testing.F) {
	f.Add([]byte{0, 0, 0, 0, 0, 0, 0, 0})
	f.Add([]byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff})
	f.Add([]byte{0x00, 0x04, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00}) // 1024
	f.Add([]byte{0xff, 0x03, 0, 0, 0, 0, 0, 0})                   // 1023
	f.Add([]byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x0f}) // 1 TiB-1 style boundary
	f.Fuzz(func(t *testing.T, data []byte) {
		var n uint64
		for i := 0; i < len(data) && i < 8; i++ {
			n |= uint64(data[i]) << (8 * i)
		}

		if got, want := humanBytes(n), humanBytesReference(n); got != want {
			t.Fatalf("humanBytes(%d) = %q, want %q", n, got, want)
		}
	})
}

// FuzzTruncate128 checks the 128-byte truncation used for error interpolation
// (server.c:4351-4363).
func FuzzTruncate128(f *testing.F) {
	for _, s := range []string{"", "a", strings.Repeat("x", 127), strings.Repeat("y", 128), strings.Repeat("z", 129), strings.Repeat("q", 4096)} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		raw := string(data)
		// C interpolates an sds with %s, so the rendered token stops at the
		// first NUL (E3), then at the 128-byte budget (server.c:4351-4363).
		want := raw
		if i := strings.IndexByte(want, 0); i >= 0 {
			want = want[:i]
		}
		if len(want) > 128 {
			want = want[:128]
		}
		if got := truncate128(raw); got != want {
			t.Fatalf("truncate128(%q) = %q, want %q", raw, got, want)
		}
	})
}

// sanitizeErrorEcho mirrors the CR/LF-to-space mapping applied to error text.
func sanitizeErrorEcho(s string) string {
	b := []byte(s)
	for i := range b {
		if b[i] == '\r' || b[i] == '\n' {
			b[i] = ' '
		}
	}
	return string(b)
}

// FuzzUnknownCommandError asserts the canonical unknown-command error never
// carries a raw line break and always names the (truncated) command.
func FuzzUnknownCommandError(f *testing.F) {
	f.Add(encodeArgv("bogus"))
	f.Add(encodeArgv("bogus", "a", "b"))
	f.Add(encodeArgv("a\r\nb", "x\r\ny"))
	f.Add(encodeArgv(strings.Repeat("n", 300), strings.Repeat("a", 300)))
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 2048 {
			return
		}
		parts := decodeArgv(data, 8, 512)
		if len(parts) == 0 {
			return
		}
		name := string(parts[0])
		args := parts[1:]

		msg := unknownCommandError(name, args)
		if strings.ContainsAny(msg, "\r\n") {
			t.Fatalf("unknownCommandError emitted a line break: %q", msg)
		}
		if !strings.HasPrefix(msg, "ERR unknown command '") {
			t.Fatalf("unknownCommandError = %q, want the canonical prefix", msg)
		}
		if !strings.Contains(msg, sanitizeErrorEcho(truncate128(name))) {
			t.Fatalf("unknownCommandError %q does not name %q", msg, truncate128(name))
		}
		// Name (128) + fixed wording + quoted args (128) is the SPEC bound.
		if maxLen := 128 + len("ERR unknown command ''") + len(", with args beginning with: ") + 3*len(args) + 128; len(msg) > maxLen {
			t.Fatalf("unknownCommandError length %d exceeds the %d-byte bound: %q", len(msg), maxLen, msg)
		}
	})
}
