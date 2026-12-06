// @tag protocol
// @tag fuzz
package protocol

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"runtime"
	"strconv"
	"strings"
	"testing"
)

// FuzzParse feeds arbitrary bytes to the RESP parser. It asserts the parser
// never panics and only returns its documented error classes. The declared
// length fields are untrusted, so the target also relies on the parser growing
// buffers with data that actually arrives (see TestParseDoesNotPreallocate).
func FuzzParse(f *testing.F) {
	seeds := []string{
		"",
		"\r\n",
		"\n",
		"+OK\r\n",
		"+\r\n",
		"-ERR silent\r\n",
		"-WRONGPASS nope\r\n",
		":0\r\n",
		":-1\r\n",
		":9223372036854775808\r\n",
		":notanint\r\n",
		"$0\r\n\r\n",
		"$5\r\nhello\r\n",
		"$-1\r\n",
		"$3\r\nabcXY",
		"$536870912\r\n",
		"$notanint\r\n",
		"*0\r\n",
		"*-1\r\n",
		"*2\r\n$1\r\na\r\n$1\r\nb\r\n",
		"*1\r\n*1\r\n$1\r\nx\r\n",
		"*2\r\n$-1\r\n",
		"*2\r\n$-1\r\n+PING\r\n",
		"*2\r\n$-1\r\n$3\r\nfoo\r\n",
		"*1048576\r\n",
		"*notanint\r\n",
		"~1\r\n$1\r\na\r\n",
		"%1\r\n$1\r\na\r\n$1\r\nb\r\n",
		"_\r\n",
		"#t\r\n",
		",1.5\r\n",
		"=8\r\ntxt:abcd\r\n",
		"+too-long-" + strings.Repeat("x", 20000) + "\r\n",
	}
	for _, s := range seeds {
		f.Add([]byte(s))
	}

	f.Fuzz(func(t *testing.T, data []byte) {
		// Bound the work per input; the parser itself accepts up to 512 MiB
		// bulks and 1M-element arrays, which a fuzz worker must not attempt.
		if len(data) > 8192 {
			return
		}

		v, err := Parse(bufio.NewReaderSize(bytes.NewReader(data), 4096))
		if err != nil {
			assertKnownParseError(t, err)
			return
		}
		switch v.Kind() {
		case KindStatus, KindError, KindInt, KindBulk, KindArray:
		default:
			t.Fatalf("Parse returned undocumented value kind %d", v.Kind())
		}
	})
}

// assertKnownParseError accepts only the error classes Parse documents:
// framed protocol errors (including the canonical too-big line texts), and
// EOF/partial-read errors.
func assertKnownParseError(t *testing.T, err error) {
	t.Helper()
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return
	}
	var protoErr ProtocolError
	if errors.As(err, &protoErr) {
		return
	}
	t.Fatalf("Parse returned unexpected error class %T: %v", err, err)
}

// FuzzParseRoundTrip asserts that any successfully parsed value re-encodes to
// a frame that parses back to the same logical value. This is the SPEC's
// "RESP serialization is length-prefixed; payloads are binary-safe" invariant.
func FuzzParseRoundTrip(f *testing.F) {
	seeds := []string{
		"+OK\r\n",
		"-ERR silent\r\n",
		":42\r\n",
		":-9223372036854775808\r\n",
		"$0\r\n\r\n",
		"$5\r\nh\x00llo\r\n",
		"*0\r\n",
		"*3\r\n$1\r\na\r\n:7\r\n*1\r\n$-1\r\n",
		"*2\r\n+st\r\n-err\r\n",
	}
	for _, s := range seeds {
		f.Add([]byte(s))
	}

	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 8192 {
			return
		}
		v, err := Parse(bufio.NewReaderSize(bytes.NewReader(data), 4096))
		if err != nil {
			return
		}
		encoded := ToBytes(v)
		if len(encoded) == 0 {
			t.Fatalf("ToBytes(kind %d) returned no bytes", v.Kind())
		}
		back, err := Parse(bufio.NewReaderSize(bytes.NewReader(encoded), 1<<20))
		if err != nil {
			t.Fatalf("re-parse of ToBytes(kind %d) failed: %v (wire=%q)", v.Kind(), err, encoded)
		}
		// MakeError deliberately maps CR/LF to spaces (ERR-001), so an Error
		// message that arrived with a raw CR/LF is the one sanctioned lossy
		// transform. Everything else must round-trip byte for byte.
		if !valuesEqual(normalizeForRoundTrip(v), back) {
			t.Fatalf("round-trip mismatch: %#v != %#v (wire=%q)", v, back, encoded)
		}
	})
}

// valuesEqual compares two parsed RESP values by kind and payload.
func valuesEqual(a, b Value) bool {
	if a.kind != b.kind {
		return false
	}
	switch a.kind {
	case KindInt:
		return a.num == b.num
	case KindStatus, KindError:
		return a.text == b.text
	case KindBulk:
		return bytes.Equal(a.bulk, b.bulk)
	case KindArray, KindSet:
		if len(a.arr) != len(b.arr) {
			return false
		}
		for i := range a.arr {
			if !valuesEqual(a.arr[i], b.arr[i]) {
				return false
			}
		}
		return true
	default:
		return true // KindNull
	}
}

// normalizeForRoundTrip applies the only intentional ToBytes transformation:
// MakeError replaces CR/LF with spaces in error text.
func normalizeForRoundTrip(v Value) Value {
	switch v.kind {
	case KindError:
		return NewError(sanitizeLineBreaks(v.text))
	case KindArray, KindSet:
		out := make([]Value, len(v.arr))
		for i, e := range v.arr {
			out[i] = normalizeForRoundTrip(e)
		}
		if v.kind == KindSet {
			return NewSet(out)
		}
		return NewArray(out)
	default:
		return v
	}
}

// FuzzAggregateFrames exercises the RESP2/RESP3 frame builders with arbitrary
// values and asserts each call emits exactly one well-formed frame whose
// element count matches the declared aggregate size.
func FuzzAggregateFrames(f *testing.F) {
	f.Add([]byte(""))
	f.Add([]byte("a"))
	f.Add([]byte("a\x00b\x00c\x00d"))
	f.Add([]byte("\r\n\x00\x00$5\r\n"))
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 4096 {
			return
		}
		parts := bytes.Split(data, []byte{0})
		if len(parts) > 8 {
			parts = parts[:8]
		}
		values := make([]Value, 0, len(parts)+4)
		for _, p := range parts {
			values = append(values, NewBulk(p))
		}
		nested := append([]Value{}, values...)
		nested = append(nested,
			NewArray([]Value{NewBulk(data)}),
			NewSet([]Value{NewBulk(data)}),
			NewInt(1),
			NewNull(),
		)

		assertSingleFrame(t, "MakeMultiBulk", MakeMultiBulk(nested))
		assertSingleFrame(t, "MakeSet", MakeSet(nested))
		assertSingleFrame(t, "MakePush", MakePush(nested))

		// A map requires key/value pairs; feed an even number of values.
		pairs := nested[:len(nested)/2*2]
		frame := MakeMap(pairs)
		assertSingleFrame(t, "MakeMap", frame)
		n, err := firstFrameLen(frame)
		if err != nil {
			t.Fatalf("MakeMap frame invalid: %v", err)
		}
		if n != len(frame) {
			t.Fatalf("MakeMap produced trailing bytes")
		}
		if want := fmt.Sprintf("%%%d\r\n", len(pairs)/2); !bytes.HasPrefix(frame, []byte(want)) {
			t.Fatalf("MakeMap header = %q, want prefix %q", frame, want)
		}

		assertSingleFrame(t, "MakeBulk", MakeBulk(data))
		assertSingleFrame(t, "MakeInt", MakeInt(int64(len(data))))
		assertSingleFrame(t, "MakeStatus", MakeStatus("OK"))
	})
}

func assertSingleFrame(t *testing.T, name string, frame []byte) {
	t.Helper()
	n, err := firstFrameLen(frame)
	if err != nil {
		t.Fatalf("%s produced an invalid frame: %v (data=%q)", name, err, frame)
	}
	if n != len(frame) {
		t.Fatalf("%s produced %d trailing bytes (data=%q)", name, len(frame)-n, frame)
	}
}

// firstFrameLen returns the byte length of the first RESP frame in data. It is
// an independent test oracle: it implements the RESP2/RESP3 wire grammar
// directly instead of calling Parse (which only decodes RESP2 request frames).
//
//nolint:cyclop // exhaustive wire-grammar dispatch
func firstFrameLen(data []byte) (int, error) {
	nl := bytes.IndexByte(data, '\n')
	if nl < 0 {
		return 0, fmt.Errorf("no LF")
	}
	if nl == 0 || data[nl-1] != '\r' {
		return 0, fmt.Errorf("line not CRLF terminated")
	}
	line := data[:nl-1]
	if len(line) == 0 {
		return 0, fmt.Errorf("empty type line")
	}
	head := nl + 1
	body := data[head:]

	switch line[0] {
	case '+', '-', ':', ',', '#', '(', '_':
		// Line-type text must not contain CR; a trailing CR is the terminator
		// (already stripped), so any remaining CR would split the line for a
		// strict reader (SPEC: SimpleString text has no CR/LF).
		if bytes.IndexByte(line[1:], '\r') >= 0 {
			return 0, fmt.Errorf("bare CR in a line frame: %q", line)
		}
		return head, nil
	case '$', '=':
		size, err := strconv.Atoi(string(line[1:]))
		if err != nil {
			return 0, fmt.Errorf("bad bulk length %q", line)
		}
		if size == -1 {
			if line[0] == '$' {
				return head, nil
			}
			return 0, fmt.Errorf("verbatim cannot be null")
		}
		if size < 0 {
			return 0, fmt.Errorf("negative bulk length")
		}
		if len(body) < size+2 {
			return 0, fmt.Errorf("bulk body truncated")
		}
		if body[size] != '\r' || body[size+1] != '\n' {
			return 0, fmt.Errorf("bulk body not CRLF terminated")
		}
		return head + size + 2, nil
	case '*', '~', '>', '%':
		count, err := strconv.Atoi(string(line[1:]))
		if err != nil {
			return 0, fmt.Errorf("bad aggregate length %q", line)
		}
		if count == -1 && line[0] == '*' {
			return head, nil
		}
		if count < 0 {
			return 0, fmt.Errorf("negative aggregate length")
		}
		elems := count
		if line[0] == '%' {
			elems = 2 * count
		}
		off := head
		for i := 0; i < elems; i++ {
			n, err := firstFrameLen(data[off:])
			if err != nil {
				return 0, fmt.Errorf("element %d: %w", i, err)
			}
			off += n
		}
		return off, nil
	default:
		return 0, fmt.Errorf("unknown frame type %q", line[0])
	}
}

// TestParseDoesNotPreallocateDeclaredSize is the PROTO-005 regression test: a
// forged declared length must not reserve the declared payload before any bytes
// arrive.
func TestParseDoesNotPreallocateDeclaredSize(t *testing.T) {
	inputs := []string{
		"$536870912\r\n", // max bulk length, no payload
		"*1048576\r\n",   // max array length, no elements
	}
	for _, in := range inputs {
		var before, after runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&before)
		_, _ = Parse(bufio.NewReaderSize(bytes.NewReader([]byte(in)), 4096))
		runtime.ReadMemStats(&after)

		delta := after.TotalAlloc - before.TotalAlloc
		if delta > 256*1024 {
			t.Fatalf("Parse(%q) allocated %d bytes from a %d-byte input; declared length must not be preallocated",
				in, delta, len(in))
		}
	}
}

// TestMakeErrorSanitizesLineBreaks is the ERR-001 regression test. Error text
// can embed user bytes; Redis maps CR/LF to spaces so it cannot inject
// protocol lines (networking.c:831-835).
func TestMakeErrorSanitizesLineBreaks(t *testing.T) {
	got := string(MakeError("ERR bad 'a\r\nb'"))
	want := "-ERR bad 'a  b'\r\n"
	if got != want {
		t.Fatalf("MakeError = %q, want %q", got, want)
	}
	if strings.Count(got, "\r\n") != 1 {
		t.Fatalf("MakeError emitted extra protocol lines: %q", got)
	}
}
