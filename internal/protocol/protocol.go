// @tag protocol
// @tag core
package protocol

import (
	"bufio"
	"bytes"
	"io"
	"math"
	"strconv"
	"strings"
)

const (
	CRLF       = "\r\n"
	MaxBulkLen = 512 * 1024 * 1024 // 512 MB limit for bulk strings - prevents memory exhaustion

	// maxMultiBulkLen is Redis' only bound on a declared array element count:
	// a count greater than INT_MAX is rejected, anything smaller is accepted and
	// the parser waits for the elements (networking.c:3306). There is no
	// separate proto-max-multibulk-len setting (spec.project.md:340-344).
	maxMultiBulkLen = math.MaxInt32

	// maxBulkReadChunk bounds the first allocation and each growth step while
	// a bulk payload is read. The declared length is untrusted, so the buffer
	// must grow with bytes that actually arrive instead of reserving the whole
	// declared size up front (a forged length must not cause amplification).
	maxBulkReadChunk = 32 * 1024
	// maxArrayPrealloc bounds the initial element capacity for arrays for the
	// same reason: the count is untrusted until the elements actually parse.
	maxArrayPrealloc = 64
)

// ProtocolError is a canonical RESP framing error. The server emits
// `-ERR Protocol error: <Reason>` and closes the connection. Limit marks a
// declared bulk length above the caller's configured limit (rather than the
// hard protocol cap), so the server also counts a query-buffer-limit
// disconnection (P-c12-2).
type ProtocolError struct {
	Reason string
	Limit  bool
}

func (e ProtocolError) Error() string { return e.Reason }

// Parse reads and parses a single RESP value from the reader.
// Parse reads and parses a single RESP value from the reader with the hard
// protocol bound (MaxBulkLen).
// This is the main entry point for parsing incoming Redis commands.
// Uses bufio.Reader for efficient I/O with built-in buffering.
func Parse(reader *bufio.Reader) (Value, error) {
	return parseWithLimit(reader, MaxBulkLen, false)
}

// ParseWithLimit is Parse with a caller-supplied maximum bulk length (the
// configured max_message_bytes). A declared length above it is rejected before
// the payload is read, so a lowered limit also bounds parser memory; the hard
// MaxBulkLen protocol cap still applies (P-c12-2).
func ParseWithLimit(reader *bufio.Reader, maxBulk int) (Value, error) {
	if maxBulk <= 0 || maxBulk > MaxBulkLen {
		maxBulk = MaxBulkLen
	}
	// Only a limit below the hard protocol cap identifies a query-buffer-limit
	// disconnection; at MaxBulkLen a rejection is the ordinary protocol error.
	return parseWithLimit(reader, maxBulk, maxBulk < MaxBulkLen)
}

// parseWithLimit parses one frame, rejecting a bulk length above maxBulk before
// reading its payload. countOverLimit marks that rejection as the caller's
// configured limit.
func parseWithLimit(reader *bufio.Reader, maxBulk int, countOverLimit bool) (Value, error) {
	// Read first line to determine message type
	line, err := readLine(reader, false)
	if err != nil {
		return Value{}, err
	}
	if len(line) == 0 {
		// An empty line is not a command array; use the same canonical
		// description as every other non-array frame (pekoe does not accept
		// inline requests, PROTO-002).
		return Value{}, ProtocolError{Reason: "expected '*'"}
	}

	// Route based on first character - this is the RESP type indicator
	switch line[0] {
	case '+': // Simple string: +OK\r\n
		return NewStatus(string(line[1:])), nil
	case '-': // Error: -ERR message\r\n
		return NewError(string(line[1:])), nil
	case ':': // Integer: :12345\r\n
		return parseIntLine(line)
	case '$': // Bulk string: $6\r\nfoobar\r\n or $-1 for null
		return parseTopBulk(reader, line, maxBulk, countOverLimit)
	case '*': // Array: *2\r\n$3\r\nfoo\r\n$3\r\nbar\r\n
		return parseArray(reader, line, maxBulk, countOverLimit)
	default:
		// Parse is the top-level entry point only: array elements are parsed by
		// parseBulkElement, which owns the `expected '$', got '<c>'` description
		// (networking.c:3381-3384; SPEC R25). Any other first byte is a non-array
		// top-level frame; pekoe does not parse inline commands (PROTO-002), so it
		// reports the shared non-array substitute (spec.project.md § Protocol
		// parse edge cases, G3/R202).
		return Value{}, ProtocolError{Reason: "expected '*'"}
	}
}

// parseTopBulk parses a top-level bulk frame. A top-level null bulk ($-1) is
// not a command array; without this the null value would surface one layer up
// as `invalid multibulk length`, a description from the wrong error family
// (G3). Every non-array frame uses the shared `expected '*'` substitute
// (spec.project.md § Protocol parse edge cases).
func parseTopBulk(reader *bufio.Reader, line []byte, maxBulk int, countOverLimit bool) (Value, error) {
	v, err := parseBulk(reader, line, maxBulk, countOverLimit)
	if err != nil {
		return Value{}, err
	}
	if v.IsNull() {
		return Value{}, ProtocolError{Reason: "expected '*'"}
	}
	return v, nil
}

// parseIntLine parses a `:` integer line. A non-integer or out-of-range value
// is not a command array; like every other non-array frame it reports the shared
// `expected '*'` substitute (spec.project.md § Protocol parse edge cases).
func parseIntLine(line []byte) (Value, error) {
	n, err := strconv.ParseInt(string(line[1:]), 10, 64)
	if err != nil {
		return Value{}, ProtocolError{Reason: "expected '*'"}
	}
	return NewInt(n), nil
}

// protoInlineMaxSize is Redis' PROTO_INLINE_MAX_SIZE (server.h:192): when more
// than 64 KiB is pending without a \r inside a count/length line, the line is
// declared too big (networking.c:3291-3295, 3367-3375).
const protoInlineMaxSize = 64 * 1024

// readLine reads a single \r-terminated line, without its \r. The byte after
// the \r is discarded without validating that it is \n, matching
// `c->qb_pos = newline+2` (networking.c:3314, 3397). A line with more than
// protoInlineMaxSize pending bytes before any \r is rejected with the
// canonical too-big text (A10): an array count is a multibulk count string,
// while a bulk-length line (the top-level `$` or an array element) is a bulk
// count string. bulkLine scopes that choice: C's element parser is still in the
// bulk-length branch, so an over-long element line reports the bulk text
// whatever its first byte (networking.c:3367-3384).
//
// Lifetime: when the whole line is already buffered, the returned slice is a
// view of the reader's internal buffer. It is valid only until the next read
// from reader. Every caller parses the line before reading again, so the view
// is never retained across a fill.
// nolint: cyclop
func readLine(reader *bufio.Reader, bulkLine bool) ([]byte, error) {
	var line []byte
	// ReadSlice reports ErrBufferFull only when its own buffer filled without a
	// delimiter, so on its own it can enforce the limit only at a buffer
	// boundary (or at EOF). C compares the pending size after every input read
	// whose newline search failed (networking.c:3288-3295, 3367-3375), so once
	// the accumulated line is within one buffer of the limit the scan switches
	// to ReadByte and rejects at exactly PROTO_INLINE_MAX_SIZE + 1 bytes.
	nearLimit := protoInlineMaxSize - reader.Size()
	for {
		if nearLimit >= 0 && len(line) >= nearLimit {
			b, err := reader.ReadByte()
			if err != nil {
				if len(line) > protoInlineMaxSize {
					return nil, ProtocolError{Reason: tooBigLineText(line[0], bulkLine)}
				}
				return nil, err
			}
			if b == '\r' {
				// The byte after the \r is the \n: skip it unchecked.
				if _, err := reader.Discard(1); err != nil {
					return nil, err
				}
				return line, nil
			}
			line = append(line, b)
			if len(line) > protoInlineMaxSize {
				// The too-big text applies only while the pending input contains no
				// \r at all (networking.c:3288-3295,3367-3375). A \r may already be
				// buffered behind this byte; C's strchr scans the whole received
				// buffer, so an overlong line that does have a \r must instead reach
				// the length parser (C12-2).
				if bufferedCR(reader) {
					chunk, err := reader.ReadSlice('\r')
					if err != nil {
						return nil, err
					}
					line = append(line, chunk...)
					if _, err := reader.Discard(1); err != nil {
						return nil, err
					}
					return line[:len(line)-1], nil
				}
				return nil, ProtocolError{Reason: tooBigLineText(line[0], bulkLine)}
			}
			continue
		}

		chunk, err := reader.ReadSlice('\r')
		if err != nil && err != bufio.ErrBufferFull && err != io.EOF {
			return nil, err
		}
		// Fast path: the whole line is buffered and the byte after the \r is
		// buffered too, so Discard(1) cannot refill and invalidate the view. See
		// the lifetime note above.
		if err == nil && line == nil && reader.Buffered() >= 1 {
			if _, derr := reader.Discard(1); derr != nil {
				return nil, derr
			}
			return chunk[:len(chunk)-1], nil
		}
		line = append(line, chunk...)
		if (err == bufio.ErrBufferFull || err == io.EOF) && len(line) > protoInlineMaxSize {
			// No \r in pending: the count/length line is too big.
			return nil, ProtocolError{Reason: tooBigLineText(line[0], bulkLine)}
		}
		if err == bufio.ErrBufferFull {
			continue
		}
		if err == io.EOF {
			// Incomplete line: nothing follows the pending bytes.
			return nil, err
		}
		// The byte after the \r is the \n: skip it unchecked, like
		// `c->qb_pos = newline+2` (networking.c:3314, 3397).
		if _, err := reader.Discard(1); err != nil {
			return nil, err
		}
		return line[:len(line)-1], nil
	}
}

// bufferedCR reports whether the reader already holds a \r in its unread
// buffer. It is the too-big decision's view of the bytes received but not yet
// consumed (C's querybuf from qb_pos), so a buffered terminator suppresses the
// too-big text (C12-2).
func bufferedCR(reader *bufio.Reader) bool {
	n := reader.Buffered()
	if n == 0 {
		return false
	}
	buf, err := reader.Peek(n)
	return err == nil && bytes.IndexByte(buf, '\r') >= 0
}

// tooBigLineText picks the canonical too-big text by the line's RESP type
// byte and context. A bulk-length line (top-level `$` or any array element)
// is a bulk count string; a top-level array count is a multibulk count string.
// Non-count top-level lines cannot legitimately reach the limit (a non-$ type
// errors earlier in C), so the multibulk text is the generic fallback.
func tooBigLineText(typeByte byte, bulkLine bool) string {
	if bulkLine || typeByte == '$' {
		return "too big bulk count string"
	}
	return "too big mbulk count string"
}

// int64 bounds as untyped constants so the overflow checks below stay exact.
const (
	maxInt64 int64 = 1<<63 - 1
	minInt64 int64 = -1 << 63
)

// parseLengthField parses a RESP length with the same canonical rules as
// Redis string2ll (util.c:487-551): no '+', no leading zeroes, no "-0".
// It reads the bytes directly and accumulates the value in the same pass, so no
// string is allocated and the digits are not scanned twice.
func parseLengthField(s []byte) (int64, bool) {
	if len(s) == 1 && s[0] == '0' {
		return 0, true
	}
	neg := false
	if len(s) > 0 && s[0] == '-' {
		neg = true
		s = s[1:]
	}
	// The first digit must be 1-9: a leading zero (including "-0") is not
	// canonical, and '+' is not a digit.
	if len(s) == 0 || s[0] < '1' || s[0] > '9' {
		return 0, false
	}
	return parseCanonicalInt(s, neg)
}

// parseCanonicalInt accumulates a validated digit run into an int64, applying
// the sign while accumulating so no unsigned-to-signed conversion (gosec G115)
// or strconv parse is needed. The caller has checked the first digit is 1-9.
func parseCanonicalInt(s []byte, neg bool) (int64, bool) {
	if neg {
		var n int64
		for i := 0; i < len(s); i++ {
			c := s[i]
			if c < '0' || c > '9' {
				return 0, false
			}
			d := int64(c - '0')
			if n < (minInt64+d)/10 {
				return 0, false
			}
			n = n*10 - d
		}
		return n, true
	}
	var n int64
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		d := int64(c - '0')
		if n > (maxInt64-d)/10 {
			return 0, false
		}
		n = n*10 + d
	}
	return n, true
}

// parseBulk handles bulk string parsing ($<length>\r\n<data>\r\n).
// Bulk strings are used for binary-safe string arguments and responses.
func parseBulk(reader *bufio.Reader, line []byte, maxBulk int, countOverLimit bool) (Value, error) {
	// Parse the length field after the $ prefix
	n, ok := parseLengthField(line[1:])
	if !ok {
		return Value{}, ProtocolError{Reason: "invalid bulk length"}
	}

	// $-1 means null bulk string - legitimate empty value
	if n == -1 {
		return NewNull(), nil
	}

	// Reject an over-limit declared length before reading its payload, so a
	// lowered max_message_bytes bounds memory (P-c12-2). The hard MaxBulkLen
	// protocol cap remains the default.
	if n < 0 {
		return Value{}, ProtocolError{Reason: "invalid bulk length"}
	}
	if n > int64(maxBulk) {
		return Value{}, ProtocolError{Reason: "invalid bulk length", Limit: countOverLimit}
	}
	size := int(n)

	data, err := readBulkPayload(reader, size)
	if err != nil {
		return Value{}, err
	}
	return NewBulk(data), nil
}

// readBulkPayload reads exactly size payload bytes followed by the CRLF
// terminator. The payload buffer grows only as bytes arrive, so a client that
// declares a large bulk and sends nothing allocates at most one read chunk.
func readBulkPayload(reader *bufio.Reader, size int) ([]byte, error) {
	initial := min(size, maxBulkReadChunk)
	buf := make([]byte, 0, initial)

	for len(buf) < size {
		if len(buf) == cap(buf) {
			// Cap growth at the declared size so a legitimate payload ends
			// with an exactly sized buffer (no extra copy).
			next := min(cap(buf)*2, size)
			grown := make([]byte, len(buf), next)
			copy(grown, buf)
			buf = grown
		}

		want := min(cap(buf)-len(buf), size-len(buf))
		if _, err := io.ReadFull(reader, buf[len(buf):len(buf)+want]); err != nil {
			return nil, err
		}
		buf = buf[:len(buf)+want]
	}

	// The two bytes after the payload are skipped without validating that
	// they are CRLF (networking.c:3468): `$3\r\nabcXY` yields "abc" and the
	// stream continues after "XY". A non-CRLF terminator is not a protocol
	// error; fewer than two bytes is a short read and the caller waits.
	var tail [2]byte
	if _, err := io.ReadFull(reader, tail[:]); err != nil {
		return nil, err
	}
	return buf, nil
}

// parseArray handles array parsing (*<count>\r\n<elements>...).
// Arrays are the fundamental structure for Redis commands.
func parseArray(reader *bufio.Reader, line []byte, maxBulk int, countOverLimit bool) (Value, error) {
	n, ok := parseLengthField(line[1:])
	if !ok {
		return Value{}, ProtocolError{Reason: "invalid multibulk length"}
	}

	// Redis treats every non-positive count as an empty request and silently
	// skips it (`ll <= 0`, networking.c:3316; SPEC R46). Returning an empty
	// array lets ReadCommand skip it instead of closing the connection.
	if n <= 0 {
		return NewArray(nil), nil
	}

	// Limit the declared count to INT_MAX, exactly like C: a larger count cannot
	// be described by the wire type's int and is a framing error.
	if n > maxMultiBulkLen {
		return Value{}, ProtocolError{Reason: "invalid multibulk length"}
	}
	count := int(n)

	// Grow the result as elements actually parse: the declared count is
	// untrusted, so a forged count must not reserve the whole slice.
	result := make([]Value, 0, min(count, maxArrayPrealloc))
	for i := 0; i < count; i++ {
		val, err := parseBulkElement(reader, maxBulk, countOverLimit)
		if err != nil {
			return Value{}, err
		}
		result = append(result, val)
	}

	return NewArray(result), nil
}

// parseBulkElement parses one multibulk element. C only accepts bulk strings
// as elements: any other type byte — including a nested '*' — errors
// immediately (networking.c:3381-3384), so nesting cannot drive parser
// recursion and a truncated element cannot stall the parse (B2). An empty
// element line means the byte under the type check is the '\r' itself, which
// is what C reports.
//
// A null bulk ($-1) is a negative bulk length inside a command array, which C
// rejects at the element (networking.c:3386-3394); it is not deferred until the
// rest of the array parses (C8-K6). The top-level $-1 stays a non-array value
// and maps to the shared `expected '*'` substitute in Parse.
func parseBulkElement(reader *bufio.Reader, maxBulk int, countOverLimit bool) (Value, error) {
	line, err := readLine(reader, true)
	if err != nil {
		return Value{}, err
	}
	if len(line) == 0 {
		return Value{}, ProtocolError{Reason: "expected '$', got '\r'"}
	}
	if line[0] != '$' {
		// Build the rendering from one byte: Go's string(byte) would UTF-8-encode
		// a byte >= 0x80 (0xFF -> c3 bf), while C's %c emits the single raw byte
		// (networking.c:3630-3634; C12-1).
		return Value{}, ProtocolError{Reason: "expected '$', got '" + string([]byte{line[0]}) + "'"}
	}
	val, err := parseBulk(reader, line, maxBulk, countOverLimit)
	if err != nil {
		return Value{}, err
	}
	if val.IsNull() {
		// parseBulk returns the null value only for $-1 (the null bulk).
		return Value{}, ProtocolError{Reason: "invalid bulk length"}
	}
	return val, nil
}

// Response builders - these create RESP-encoded responses to send to clients

// MakeError creates an error response (-ERR message). CR and LF in msg are
// replaced with spaces: error text sometimes embeds user-supplied bytes, and a
// raw CR/LF would inject extra protocol lines (Redis addReplyErrorFormat,
// networking.c:831-835).
func MakeError(msg string) []byte {
	if strings.ContainsAny(msg, "\r\n") {
		msg = sanitizeLineBreaks(msg)
	}
	return []byte("-" + msg + CRLF)
}

// sanitizeLineBreaks maps every CR and LF byte to a space.
func sanitizeLineBreaks(s string) string {
	b := []byte(s)
	for i := range b {
		if b[i] == '\r' || b[i] == '\n' {
			b[i] = ' '
		}
	}
	return string(b)
}

// MakeStatus creates a simple status response (+OK).
func MakeStatus(status string) []byte {
	return []byte("+" + status + CRLF)
}

// MakeInt creates an integer response (:12345).
func MakeInt(n int64) []byte {
	return []byte(":" + strconv.FormatInt(n, 10) + CRLF)
}

// MakeBulk creates a bulk string response ($<len>\r\n<data>\r\n).
// Handles nil gracefully by returning null bulk string.
func MakeBulk(data []byte) []byte {
	if data == nil {
		return []byte("$-1" + CRLF)
	}
	// Build directly to avoid string conversion
	b := make([]byte, 0, len(data)+len("$1000000000\r\n\r\n"))
	b = append(b, '$')
	b = strconv.AppendInt(b, int64(len(data)), 10)
	b = append(b, CRLF...)
	b = append(b, data...)
	b = append(b, CRLF...)
	return b
}

// MakeMultiBulk creates a RESP array from Value slices - used for pub/sub messages.
func MakeMultiBulk(values []Value) []byte {
	return MakeAggregateHeader('*', len(values), values)
}

// MakeMap creates a RESP3 map. values must contain key/value pairs; the
// header length is the pair count. In RESP2 the caller encodes a map as a
// flat array instead.
func MakeMap(values []Value) []byte {
	return makeRESP3Aggregate('%', len(values)/2, values)
}

// MakeSet creates a RESP3 set aggregate.
func MakeSet(values []Value) []byte {
	return makeRESP3Aggregate('~', len(values), values)
}

// MakePush creates a RESP3 push aggregate.
func MakePush(values []Value) []byte {
	return makeRESP3Aggregate('>', len(values), values)
}

func makeRESP3Aggregate(prefix byte, count int, values []Value) []byte {
	b := make([]byte, 0, aggregateLenRESP3(count, values))
	return appendAggregateRESP3(b, prefix, count, values)
}

// MakeAggregateHeader builds <prefix><count>CRLF followed by the encoded
// elements. It is used by the array/map/set/push builders above.
func MakeAggregateHeader(prefix byte, count int, values []Value) []byte {
	b := make([]byte, 0, aggregateLen(count, values))
	return appendAggregate(b, prefix, count, values)
}

// appendAggregate appends <prefix><count>CRLF and the RESP2 encoding of every
// element. The caller's buffer is sized by aggregateLen, so an aggregate costs
// one allocation (its final slice) instead of one per element.
func appendAggregate(dst []byte, prefix byte, count int, values []Value) []byte {
	dst = AppendAggregateHeader(dst, prefix, count)
	for _, v := range values {
		dst = appendValue(dst, v)
	}
	return dst
}

// appendAggregateRESP3 is appendAggregate with RESP3 element encoding: a Set
// element becomes a RESP3 set and a Null element becomes the RESP3 null, while
// an Array element keeps its RESP2 element encoding (the MakeSet/MakeMultiBulk
// split the previous builders already used).
func appendAggregateRESP3(dst []byte, prefix byte, count int, values []Value) []byte {
	dst = AppendAggregateHeader(dst, prefix, count)
	for _, v := range values {
		dst = appendValueRESP3(dst, v)
	}
	return dst
}

// appendValue appends the RESP2 encoding of v. Kind selects the encoding; the
// zero Value (KindNull) is the null bulk.
func appendValue(dst []byte, v Value) []byte {
	switch v.kind {
	case KindBulk:
		return appendBulk(dst, v.bulk)
	case KindInt:
		return appendInt(dst, v.num)
	case KindStatus:
		return appendStatus(dst, v.text)
	case KindError:
		return appendError(dst, v.text)
	case KindArray:
		return appendAggregate(dst, '*', len(v.arr), v.arr)
	case KindSet:
		return appendAggregate(dst, '*', len(v.arr), v.arr)
	default:
		return append(dst, "$-1\r\n"...)
	}
}

// appendValueRESP3 appends the RESP3 encoding of v: a Set is a RESP3 set, an
// Array keeps its RESP2 element encoding, and null is the RESP3 null.
func appendValueRESP3(dst []byte, v Value) []byte {
	switch v.kind {
	case KindSet:
		return appendAggregateRESP3(dst, '~', len(v.arr), v.arr)
	case KindArray:
		return appendAggregate(dst, '*', len(v.arr), v.arr)
	case KindNull:
		return append(dst, "_\r\n"...)
	default:
		return appendValue(dst, v)
	}
}

// appendBulk appends a bulk string; a nil payload is the null bulk, matching
// MakeBulk.
func appendBulk(dst []byte, data []byte) []byte {
	if data == nil {
		return append(dst, "$-1\r\n"...)
	}
	dst = append(dst, '$')
	dst = strconv.AppendInt(dst, int64(len(data)), 10)
	dst = append(dst, CRLF...)
	dst = append(dst, data...)
	return append(dst, CRLF...)
}

// appendBulkString appends a bulk string from a string without an intermediate
// []byte conversion.
func appendBulkString(dst []byte, s string) []byte {
	dst = append(dst, '$')
	dst = strconv.AppendInt(dst, int64(len(s)), 10)
	dst = append(dst, CRLF...)
	dst = append(dst, s...)
	return append(dst, CRLF...)
}

// appendInt appends an integer reply.
func appendInt(dst []byte, n int64) []byte {
	dst = append(dst, ':')
	dst = strconv.AppendInt(dst, n, 10)
	return append(dst, CRLF...)
}

// appendError appends an error reply. CR and LF are mapped to spaces, exactly
// as MakeError does, but inline without an intermediate string.
func appendError(dst []byte, msg string) []byte {
	dst = append(dst, '-')
	for i := 0; i < len(msg); i++ {
		c := msg[i]
		if c == '\r' || c == '\n' {
			c = ' '
		}
		dst = append(dst, c)
	}
	return append(dst, CRLF...)
}

// appendStatus appends a simple status reply.
func appendStatus(dst []byte, s string) []byte {
	dst = append(dst, '+')
	dst = append(dst, s...)
	return append(dst, CRLF...)
}

// AppendAggregateHeader appends a RESP aggregate header (<prefix><count>CRLF)
// to dst. It lets a caller size one buffer and write a fixed-shape frame
// without an intermediate []Value.
func AppendAggregateHeader(dst []byte, prefix byte, count int) []byte {
	dst = append(dst, prefix)
	dst = strconv.AppendInt(dst, int64(count), 10)
	return append(dst, CRLF...)
}

// AppendBulkString appends a bulk string with a string payload to dst.
func AppendBulkString(dst []byte, s string) []byte { return appendBulkString(dst, s) }

// AppendBulk appends a bulk string with a binary payload to dst.
func AppendBulk(dst []byte, data []byte) []byte { return appendBulk(dst, data) }

// AppendInt appends an integer reply to dst.
func AppendInt(dst []byte, n int64) []byte { return appendInt(dst, n) }

// BulkLen returns the encoded length of a bulk string with n payload bytes.
func BulkLen(n int) int { return bulkLen(n) }

// IntLen returns the encoded length of an integer reply.
func IntLen(n int64) int { return intLen(n) }

// aggregateLen returns the exact byte length MakeAggregateHeader would build,
// so the builder allocates its slice once.
func aggregateLen(count int, values []Value) int {
	n := 1 + decimalDigits(int64(count)) + 2
	for _, v := range values {
		n += valueLen(v)
	}
	return n
}

// aggregateLenRESP3 is aggregateLen with RESP3 element lengths.
func aggregateLenRESP3(count int, values []Value) int {
	n := 1 + decimalDigits(int64(count)) + 2
	for _, v := range values {
		n += valueLenRESP3(v)
	}
	return n
}

// valueLen returns the exact RESP2 length of v; it mirrors appendValue.
func valueLen(v Value) int {
	switch v.kind {
	case KindBulk:
		return bulkLen(len(v.bulk))
	case KindInt:
		return intLen(v.num)
	case KindStatus, KindError:
		return 1 + len(v.text) + 2
	case KindArray, KindSet:
		return aggregateLen(len(v.arr), v.arr)
	default:
		return len("$-1\r\n")
	}
}

// valueLenRESP3 returns the exact RESP3 length of v; it mirrors appendValueRESP3.
func valueLenRESP3(v Value) int {
	switch v.kind {
	case KindSet:
		return aggregateLenRESP3(len(v.arr), v.arr)
	case KindArray:
		return aggregateLen(len(v.arr), v.arr)
	case KindNull:
		return len("_\r\n")
	default:
		return valueLen(v)
	}
}

// bulkLen returns the wire length of a bulk string with n payload bytes.
func bulkLen(n int) int {
	return 1 + decimalDigits(int64(n)) + 2 + n + 2
}

// intLen returns the wire length of an integer reply.
func intLen(n int64) int {
	return 1 + decimalDigits(n) + 2
}

// decimalDigits returns the number of characters strconv.AppendInt produces
// for n, including any minus sign, without allocating.
func decimalDigits(n int64) int {
	var buf [20]byte
	return len(strconv.AppendInt(buf[:0], n, 10))
}

// ToBytes converts a Value back to its RESP2 wire format. Aggregates are arrays
// (a Set is encoded as an array in RESP2) and the null value is "$-1\r\n".
func ToBytes(v Value) []byte {
	switch v.kind {
	case KindBulk:
		return MakeBulk(v.bulk)
	case KindInt:
		return MakeInt(v.num)
	case KindStatus:
		return MakeStatus(v.text)
	case KindError:
		return MakeError(v.text)
	case KindArray, KindSet:
		return MakeMultiBulk(v.arr)
	default:
		return MakeBulk(nil)
	}
}
