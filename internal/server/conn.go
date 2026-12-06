// @tag server
// @tag core
package server

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"time"

	"github.com/eleksir/pekoe/internal/protocol"
	"github.com/eleksir/pekoe/internal/pubsub"
)

// Command represents a parsed Redis command with arguments.
type Command struct {
	Args [][]byte
}

// connReadBufferSize is the per-connection bufio buffer. It is also the basis of
// the CLIENT INFO qbuf/qbuf-free pair (buffered bytes and spare capacity).
const connReadBufferSize = 16 * 1024

// ConnReader handles reading and parsing RESP commands from a connection.
// Uses bufio.Reader for efficient I/O with appropriate buffer size.
type ConnReader struct {
	reader   *bufio.Reader
	conn     net.Conn
	maxBytes int

	// skippedEmptyArrays counts arrays skipped inside ReadCommand since the
	// last returned command, so the caller can run the end-of-command reset
	// for each of them (IMP-EMPTY-SKIP).
	skippedEmptyArrays int

	// Pause-time input buffering. While a command is parked by CLIENT PAUSE the
	// connection keeps draining its socket, like Redis' blocked-client query
	// buffer (networking.c:3894-4003), so an EOF behind unread bytes is still
	// observed. stash holds the drained bytes; ReadCommand consumes them first.
	stash         []byte
	paused        bool
	pauseBuf      []byte // reusable read buffer for the drain
	inputLimitHit bool   // parked input reached its cap
}

// NewConnReader creates a new connection reader with the specified max message size.
func NewConnReader(conn net.Conn, maxBytes int) *ConnReader {
	return &ConnReader{
		reader:   bufio.NewReaderSize(conn, connReadBufferSize),
		conn:     conn,
		maxBytes: maxBytes,
	}
}

// errQueryBufferLimit marks a command argument that exceeded the configured
// maximum message size. It renders the same protocol error text as Redis so the
// client sees an unchanged message, but the server counts it separately for
// INFO client_query_buffer_limit_disconnections.
type errQueryBufferLimit struct{}

func (errQueryBufferLimit) Error() string { return "invalid bulk length" }

// ReadCommand reads and parses a complete Redis command from the connection.
// Returns a Command ready for processing, or an error if parsing fails.
// nolint: cyclop
func (r *ConnReader) ReadCommand() (*Command, error) {
	r.resumePausedInput()
	for {
		// The configured max_message_bytes is handed to the parser so an
		// over-limit declared bulk is rejected before its payload is read; the
		// parser's hard MaxBulkLen cap remains the upper bound (P-c12-2).
		val, err := protocol.ParseWithLimit(r.reader, r.maxBytes)
		if err != nil {
			return nil, err
		}

		// RESP arrays represent commands - the first element is the command name
		if val.Kind() != protocol.KindArray {
			return nil, protocol.ProtocolError{Reason: "expected '*'"}
		}
		array := val.Values()

		// Redis silently skips an empty array (no command, no reply). The
		// skip is reported to the caller because the end-of-command reset
		// still runs and consumes a pending one-shot CLIENT REPLY SKIP
		// (networking.c:3070-3071,3836-3839).
		if len(array) == 0 {
			r.skippedEmptyArrays++
			continue
		}

		// Convert array elements to byte slices for command processing.
		cmd := &Command{Args: make([][]byte, len(array))}
		for i, v := range array {
			if v.Kind() != protocol.KindBulk {
				return nil, protocol.ProtocolError{Reason: "expected '$', got '" + valueTypeChar(v) + "'"}
			}
			bytes := v.Bytes()

			// Enforce max message size to prevent memory exhaustion. Exceeding it
			// is the closest pekoe equivalent to Redis' client query-buffer limit.
			if len(bytes) > r.maxBytes {
				return nil, errQueryBufferLimit{}
			}

			cmd.Args[i] = bytes
		}

		return cmd, nil
	}
}

// Buffered reports how many bytes are already buffered from the socket, plus
// any pause-drained bytes waiting to be parsed. A non-zero value after a
// successful read means another command is at least partially present, so the
// client is pipelining.
func (r *ConnReader) Buffered() int { return len(r.stash) + r.reader.Buffered() }

// pauseReadPoll bounds one drain read: a read with this deadline either returns
// available bytes immediately or times out without blocking the parked command.
const pauseReadPoll = time.Millisecond

// pauseReadChunk is the drain read size. It is one read buffer, so a large
// pipeline drains in few socket reads (and few read events).
const pauseReadChunk = connReadBufferSize

// DrainWhilePaused keeps the socket readable while a command is parked by
// CLIENT PAUSE. New bytes are buffered (Redis keeps reading a blocked client
// into its query buffer, networking.c:3894-4003) and the method reports
// whether the peer is still connected and whether new input arrived, so an EOF
// hidden behind unread bytes is still observed and `idle` still tracks the
// interaction. On the first call it also moves the bufio buffer into the stash
// so the resumed parser sees the already-buffered bytes before the newly
// drained ones.
//
// The drain reads through the wrapped connection with a short read deadline
// (cleared afterwards so the next command read is unaffected). Every connection
// the server accepts supports read deadlines; a failing SetReadDeadline means
// the socket is unusable, and the drain fails closed rather than block the
// parked goroutine on an unbounded Read.
func (r *ConnReader) DrainWhilePaused() (alive, gotInput bool) {
	if !r.paused && !r.parkBufferedInput() {
		return false, false
	}
	limit := r.maxBytes
	if limit < connReadBufferSize {
		limit = connReadBufferSize
	}
	before := len(r.stash)
	alive = r.readAvailable(limit)
	return alive, len(r.stash) > before
}

// PauseInputLimitHit reports whether the parked input buffer reached its cap,
// so the caller can count the disconnection like the query-buffer limit.
func (r *ConnReader) PauseInputLimitHit() bool { return r.inputLimitHit }

// parkBufferedInput moves the bytes the bufio reader already holds into the
// stash, so the resumed parser still sees them first.
func (r *ConnReader) parkBufferedInput() bool {
	r.paused = true
	n := r.reader.Buffered()
	if n == 0 {
		return true
	}
	chunk := make([]byte, n)
	if _, err := io.ReadFull(r.reader, chunk); err != nil {
		return false
	}
	r.stash = append(r.stash, chunk...)
	return true
}

// readAvailable drains the socket into the stash with a short read deadline.
// It reports whether the peer is still connected; a timeout means "no data
// right now", while EOF or any other error means the connection is gone. A
// full budget returns false (the parked input is capped like the query buffer).
func (r *ConnReader) readAvailable(limit int) bool {
	if r.pauseBuf == nil {
		r.pauseBuf = make([]byte, pauseReadChunk)
	}
	for len(r.stash) < limit {
		want := min(len(r.pauseBuf), limit-len(r.stash))
		if err := r.conn.SetReadDeadline(time.Now().Add(pauseReadPoll)); err != nil {
			return false
		}
		n, err := r.conn.Read(r.pauseBuf[:want])
		_ = r.conn.SetReadDeadline(time.Time{})
		if n > 0 {
			r.stash = append(r.stash, r.pauseBuf[:n]...)
		}
		if err == nil {
			if n == 0 {
				return true
			}
			continue
		}
		if isTimeout(err) {
			return true
		}
		return false
	}
	r.inputLimitHit = true
	return false
}

// isTimeout reports whether err is a read-deadline expiry (no data available).
func isTimeout(err error) bool {
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}

// resumePausedInput swaps in a reader that serves the pause stash before the
// socket, so commands drained while parked are processed in order.
func (r *ConnReader) resumePausedInput() {
	if !r.paused {
		return
	}
	src := io.Reader(r.conn)
	if len(r.stash) > 0 {
		src = io.MultiReader(bytes.NewReader(r.stash), r.conn)
	}
	r.reader = bufio.NewReaderSize(src, connReadBufferSize)
	r.stash = nil
	r.paused = false
}

// TakeSkippedEmptyArrays returns how many empty/non-positive array counts
// (*0, *-N) were skipped while parsing since the last returned command, and
// resets the counter. The caller runs the end-of-command reset for each
// skipped array.
func (r *ConnReader) TakeSkippedEmptyArrays() int {
	n := r.skippedEmptyArrays
	r.skippedEmptyArrays = 0
	return n
}

// valueTypeChar returns the RESP type byte for a parsed non-bulk value.
func valueTypeChar(v protocol.Value) string {
	switch v.Kind() {
	case protocol.KindInt:
		return ":"
	case protocol.KindStatus:
		return "+"
	case protocol.KindError:
		return "-"
	case protocol.KindArray:
		return "*"
	default:
		return "?"
	}
}

// ConnWriter buffers one command's reply frames. In a live connection the
// buffer is enqueued as one frame batch into the client's serialized output
// queue, so command replies and pub/sub pushes never interleave.
type ConnWriter struct {
	conn   net.Conn
	client *pubsub.Client
	buf    bytes.Buffer
	resp   int

	// pendingResp is a protocol version to install atomically with the flush of
	// this reply (HELLO/RESET). 0 means no switch.
	pendingResp int

	// Frame kind accounting for CLIENT REPLY silencing. Redis exempts the
	// CLIENT_PUSHING frames of a command, not the whole command, so a
	// subscribe-family error must still be silenced while its acks are not.
	pushWritten  bool
	plainWritten bool

	// onError observes every error reply before it is buffered, so INFO can
	// accumulate # Errorstats counts even when CLIENT REPLY silences the reply.
	onError func(string)

	// errorFrames counts the error replies written for the current command, so
	// # Commandstats can attribute a failed_calls increment. It is reset when the
	// reply buffer is flushed or discarded.
	errorFrames int
}

// NewConnWriter creates a connection writer without an output queue. Flush
// writes directly to conn (used by tests and simple callers).
func NewConnWriter(conn net.Conn) *ConnWriter {
	return &ConnWriter{conn: conn, resp: 2}
}

// NewClientConnWriter creates a writer that enqueues flushed replies into the
// client's serialized output queue.
func NewClientConnWriter(conn net.Conn, client *pubsub.Client) *ConnWriter {
	return &ConnWriter{conn: conn, client: client, resp: 2}
}

// SetResp sets the RESP protocol version used for subsequent frames.
func (w *ConnWriter) SetResp(version int) {
	w.resp = version
}

// SetPendingResp asks the reply flush to install version on the client
// atomically with the enqueue (HELLO/RESET).
func (w *ConnWriter) SetPendingResp(version int) {
	w.pendingResp = version
}

// TakePendingResp returns and clears the pending protocol switch.
func (w *ConnWriter) TakePendingResp() int {
	v := w.pendingResp
	w.pendingResp = 0
	return v
}

// Discard drops buffered output without writing it (CLIENT REPLY OFF/SKIP).
func (w *ConnWriter) Discard() {
	w.buf.Reset()
	w.resetFrameKinds()
}

// PushOnly reports whether the buffered output consists only of pub/sub push
// frames. Redis exempts those frames from CLIENT REPLY OFF/SKIP; ordinary
// replies (including errors) stay silenced.
func (w *ConnWriter) PushOnly() bool {
	return w.pushWritten && !w.plainWritten
}

// HasBufferedOutput reports whether a Flush would emit a frame. CLOSE_AFTER_REPLY
// is acted on only when there is output to schedule (the C write path).
func (w *ConnWriter) HasBufferedOutput() bool {
	return w.buf.Len() > 0
}

func (w *ConnWriter) resetFrameKinds() {
	w.pushWritten = false
	w.plainWritten = false
	w.errorFrames = 0
}

// ErrorCount reports how many error replies were written for the command being
// processed (used for INFO # Commandstats failed_calls).
func (w *ConnWriter) ErrorCount() int {
	return w.errorFrames
}

// WriteStatus writes a simple status response (+OK).
func (w *ConnWriter) WriteStatus(status string) {
	w.plainWritten = true
	_, _ = w.buf.Write(protocol.MakeStatus(status))
}

// SetErrorObserver registers a callback invoked for every error reply.
func (w *ConnWriter) SetErrorObserver(fn func(string)) {
	w.onError = fn
}

// WriteError writes an error response (-ERR message).
func (w *ConnWriter) WriteError(err string) {
	if w.onError != nil {
		w.onError(err)
	}
	w.plainWritten = true
	w.errorFrames++
	_, _ = w.buf.Write(protocol.MakeError(err))
}

// WriteInt writes an integer response (:12345).
func (w *ConnWriter) WriteInt(n int64) {
	w.plainWritten = true
	_, _ = w.buf.Write(protocol.MakeInt(n))
}

// WriteBulk writes a bulk string response ($<len>\r\n<data>).
func (w *ConnWriter) WriteBulk(data []byte) {
	w.plainWritten = true
	_, _ = w.buf.Write(protocol.MakeBulk(data))
}

// WriteArray writes a RESP array response - used for pub/sub confirmations.
func (w *ConnWriter) WriteArray(values []protocol.Value) {
	w.plainWritten = true
	_, _ = w.buf.Write(protocol.MakeMultiBulk(values))
}

// WritePush writes a pub/sub push frame. In RESP2 push frames are ordinary
// arrays; in RESP3 they use the '>' aggregate type.
func (w *ConnWriter) WritePush(values []protocol.Value) {
	w.pushWritten = true
	if w.resp == 3 {
		_, _ = w.buf.Write(protocol.MakePush(values))
		return
	}
	_, _ = w.buf.Write(protocol.MakeMultiBulk(values))
}

// WriteMap writes a map. In RESP2 a map is a flat array of key/value pairs;
// in RESP3 it uses the '%' aggregate type.
func (w *ConnWriter) WriteMap(values []protocol.Value) {
	w.plainWritten = true
	if w.resp == 3 {
		_, _ = w.buf.Write(protocol.MakeMap(values))
		return
	}
	_, _ = w.buf.Write(protocol.MakeMultiBulk(values))
}

// WriteSet writes a set. In RESP2 a set is an array; in RESP3 it uses '~'.
func (w *ConnWriter) WriteSet(values []protocol.Value) {
	w.plainWritten = true
	if w.resp == 3 {
		_, _ = w.buf.Write(protocol.MakeSet(values))
		return
	}
	_, _ = w.buf.Write(protocol.MakeMultiBulk(values))
}

// WriteNull writes a null. RESP2 uses $-1, RESP3 uses _.
func (w *ConnWriter) WriteNull() {
	w.plainWritten = true
	if w.resp == 3 {
		_, _ = w.buf.Write([]byte("_\r\n"))
		return
	}
	_, _ = w.buf.Write([]byte("$-1\r\n"))
}

// WriteVerbatim writes a verbatim string. RESP2 degrades to a bulk string;
// RESP3 uses =<len>\r\n<ext3>:<data>\r\n.
func (w *ConnWriter) WriteVerbatim(data []byte, ext string) {
	w.plainWritten = true
	if w.resp != 3 {
		_, _ = w.buf.Write(protocol.MakeBulk(data))
		return
	}
	var e [3]byte
	for i := range e {
		e[i] = ' '
		if i < len(ext) {
			e[i] = ext[i]
		}
	}
	header := "=" + strconv.Itoa(len(data)+4) + protocol.CRLF
	_, _ = w.buf.Write([]byte(header))
	_, _ = w.buf.Write(e[:])
	_, _ = w.buf.Write([]byte(":"))
	_, _ = w.buf.Write(data)
	_, _ = w.buf.Write([]byte(protocol.CRLF))
}

// Flush emits all buffered data. For a live client it is appended to the
// serialized output queue; for a bare writer it is written directly to conn.
func (w *ConnWriter) Flush() error {
	if w.buf.Len() == 0 {
		return nil
	}
	data := append([]byte(nil), w.buf.Bytes()...)
	w.buf.Reset()
	w.resetFrameKinds()
	if w.client != nil {
		if !w.client.EnqueueFrame(data) {
			return fmt.Errorf("client output closed")
		}
		return nil
	}
	_, err := w.conn.Write(data)
	return err
}
