// @tag server
// @tag info
package server

import (
	"errors"
	"net"
	"sync/atomic"
	"syscall"
	"time"
)

// countingConn wraps a net.Conn and updates the server-wide byte and IO-event
// counters on every read and write. INFO reports total_net_input_bytes/… from
// the byte counters and total_reads_processed/total_writes_processed (and the
// io_thread_0 reads/writes line) from the event counters. Redis counts one read
// event per `readQueryFromClient` invocation and one write event per
// `writeToClient` invocation (networking.c:2847-2850,3914-3917); a successful
// socket read/write is the pekoe equivalent.
type countingConn struct {
	net.Conn
	readBytes   *atomic.Int64
	writeBytes  *atomic.Int64
	readEvents  *atomic.Int64
	writeEvents *atomic.Int64
	// writeTimeout bounds a single Write when non-zero. The deadline is set
	// immediately before each write; a deadline installed once at accept time
	// would cap the connection's whole lifetime instead of one write. A zero
	// timeout leaves writes unbounded.
	writeTimeout time.Duration
	// connIn/connOut are this connection's own byte totals, reported by CLIENT
	// LIST/INFO (`tot-net-in` / `tot-net-out`). connReadEvents/connWriteEvents
	// are the per-connection IO-event totals (`read-events`). They are separate
	// from the server-wide counters above and are updated from both the reader
	// and the writer goroutine, hence the atomics.
	connIn          atomic.Int64
	connOut         atomic.Int64
	connReadEvents  atomic.Int64
	connWriteEvents atomic.Int64
}

// SyscallConn forwards the raw-socket access the wrapped connection offers,
// so the wrapper still satisfies syscall.Conn and CLIENT INFO can report the
// real descriptor (A12).
func (c *countingConn) SyscallConn() (syscall.RawConn, error) {
	if sc, ok := c.Conn.(syscall.Conn); ok {
		return sc.SyscallConn()
	}
	return nil, errors.New("underlying connection has no raw socket")
}

// newCountingConn wraps conn so reads and writes update the given counters.
// writeTimeout is applied per write; 0 disables the write deadline.
func newCountingConn(conn net.Conn, readBytes, writeBytes, readEvents, writeEvents *atomic.Int64, writeTimeout time.Duration) *countingConn {
	return &countingConn{
		Conn:         conn,
		readBytes:    readBytes,
		writeBytes:   writeBytes,
		readEvents:   readEvents,
		writeEvents:  writeEvents,
		writeTimeout: writeTimeout,
	}
}

// Read counts bytes received from the peer and one read event per socket read
// that delivered data.
func (c *countingConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 {
		c.readBytes.Add(int64(n))
		c.connIn.Add(int64(n))
		c.readEvents.Add(1)
		c.connReadEvents.Add(1)
	}
	return n, err
}

// NetIn reports the cumulative bytes read from this connection.
func (c *countingConn) NetIn() int64 { return c.connIn.Load() }

// NetOut reports the cumulative bytes written to this connection.
func (c *countingConn) NetOut() int64 { return c.connOut.Load() }

// ReadEvents reports the number of socket read events for this connection.
func (c *countingConn) ReadEvents() int64 { return c.connReadEvents.Load() }

// Write refreshes the per-write deadline, counts the write event, and counts
// bytes sent to the peer. Refreshing the deadline here, at the single
// production write path, keeps write_timeout a bound on one write rather than a
// connection lifetime cap. A failing SetWriteDeadline is ignored: an unsupported
// deadline must not turn every write into an error.
func (c *countingConn) Write(p []byte) (int, error) {
	c.writeEvents.Add(1)
	c.connWriteEvents.Add(1)
	if c.writeTimeout > 0 {
		_ = c.SetWriteDeadline(time.Now().Add(c.writeTimeout))
	}
	n, err := c.Conn.Write(p)
	if n > 0 {
		c.writeBytes.Add(int64(n))
		c.connOut.Add(int64(n))
	}
	return n, err
}
