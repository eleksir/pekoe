// @tag server
// @tag core
package server

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/eleksir/pekoe/internal/config"
	"github.com/eleksir/pekoe/internal/logger"
	"github.com/eleksir/pekoe/internal/protocol"
	"github.com/eleksir/pekoe/internal/pubsub"
)

const MaxDatabases = 16 // Redis default maximum databases (0-15)

// outputBufferLimitCheckInterval is how often the server checks pub/sub
// clients against the output-buffer limits. Redis checks from its cron; pekoe
// uses a timer so the soft-limit grace window is enforced without new traffic.
const outputBufferLimitCheckInterval = time.Second

// admissionWriteTimeout bounds the best-effort maxclients rejection write so a
// peer that never reads cannot stall the accept loop. C writes on a non-blocking
// socket and loses the frame on EAGAIN (networking.c:1698-1702); a short deadline
// is the blocking-socket equivalent.
const admissionWriteTimeout = time.Second

// generateRunID generates a 40-character hexadecimal run ID like Redis.
// Redis uses SHA1 of random data for 160 bits of randomness; crypto/rand keeps
// the identifier unpredictable and Read is guaranteed to fill the buffer.
func generateRunID() string {
	b := make([]byte, 20)
	_, _ = rand.Read(b)
	return fmt.Sprintf("%x", b)
}

// Sentinel errors for connection handling
var (
	ErrQuit = errors.New("client quit")
	// ErrCloseConnection asks the connection loop to stop after the current
	// reply (or immediately, when there is none). The cross-protocol guard uses
	// it because C closes such a client with freeClientAsync rather than
	// CLIENT_CLOSE_AFTER_REPLY (networking.c:5066).
	ErrCloseConnection = errors.New("close connection")
)

// Build identity set at link time via -ldflags. GitSHA1/GitDirty feed the INFO
// redis_git_sha1/redis_git_dirty fields; the defaults are Redis' no-git shape
// (00000000 / 0). The Makefile derives them from git when available.
var (
	Version  = "unknown"
	GitSHA1  = "00000000"
	GitDirty = "0"
)

// Server is the main Pekoe server instance.
// It manages the TCP listener, connection lifecycle, and delegates to the pubsub hub.
type Server struct {
	cfg        *config.Config
	hub        pubsubHub
	listeners  []*boundListener
	wg         sync.WaitGroup
	ctx        context.Context
	cancel     context.CancelFunc
	active     atomic.Int64  // atomic counter for active connections
	maxClients int           // effective maxclients (configured lowered to the fd limit)
	startTime  time.Time     // server start time for uptime calculation
	runID      string        // random run ID
	pause      pauseState    // CLIENT PAUSE state
	errorStats errorStats    // INFO # Errorstats accumulator
	latency    latencyStats  // INFO # Latencystats histograms
	security   securityGuard // cross-protocol scripting guard (IMP-ROUTE-009)
	// outbufLimitDisconnect counts pub/sub clients closed for exceeding the
	// output-buffer limit (INFO client_output_buffer_limit_disconnections).
	outbufLimitDisconnect atomic.Int64

	// Live counters derived by the INFO command. They are updated from the
	// connection lifecycle and command dispatch so INFO reports real values
	// instead of compatibility constants.
	totalConnectionsReceived atomic.Int64
	totalCommandsProcessed   atomic.Int64
	totalNetInputBytes       atomic.Int64
	totalNetOutputBytes      atomic.Int64
	rejectedConnections      atomic.Int64
	totalReadsProcessed      atomic.Int64
	totalWritesProcessed     atomic.Int64
	totalErrorReplies        atomic.Int64
	unexpectedErrorReplies   atomic.Int64
	replyBufferShrinks       atomic.Int64
	replyBufferExpands       atomic.Int64
	eventloopCycles          atomic.Int64
	eventloopDurationSum     atomic.Int64
	eventloopDurationCmdSum  atomic.Int64

	// Event-loop accounting. pekoe has no central idle event loop: each
	// connection goroutine blocks on a read and processes what arrives. A
	// "cycle" is therefore one read burst that produced at least one command.
	// pipelineLengthSum/Cnt accumulate burst lengths so INFO can report the
	// average pipeline length.
	queryBufferLimitDisconnect  atomic.Int64
	totalClientProcessingEvents atomic.Int64
	pipelineLengthSum           atomic.Int64
	pipelineLengthCnt           atomic.Int64

	// Memory telemetry for INFO # Memory (A7): the allocation recorded at
	// startup and the running peak tracker sampled at INFO render time.
	usedMemoryStartup atomic.Uint64
	memPeak           memoryPeak

	// Instantaneous INFO metrics, sampled every 100 ms (server.c:1592-1613).
	stats statsSampler
}

// PubSubHub defines the interface our server expects from the pubsub implementation.
// This allows for cleaner dependency injection and testing.
type pubsubHub interface {
	Subscribe(client *pubsub.Client, channel string) bool
	Unsubscribe(client *pubsub.Client, channel string) bool
	SubscribeOrdered(client *pubsub.Client, channel string) bool
	UnsubscribeOrdered(client *pubsub.Client, channel string) bool
	PatternSubscribeOrdered(client *pubsub.Client, pattern string) bool
	PatternUnsubscribeOrdered(client *pubsub.Client, pattern string) bool
	PublishOrdered(publisher *pubsub.Client, replySuppressed bool, channel string, message []byte) int
	UnsubscribeAll(client *pubsub.Client)
	Publish(channel string, message []byte) int
	PublishToPattern(channel string, message []byte) int
	CollectDeliveries(channel string) []pubsub.Delivery
	ChannelCount(channel string) int
	ChannelList(pattern string) []string
	AllChannels() []string
	TotalChannels() int
	PatternSubscribe(client *pubsub.Client, pattern string) (bool, error)
	PatternUnsubscribe(client *pubsub.Client, pattern string) bool
	PatternCount() int
	RegisterClient(client *pubsub.Client)
	UnregisterClient(client *pubsub.Client)
	GetClient(id uint64) *pubsub.Client
	GetAllClients() []*pubsub.Client
	ClientCount() int
	// WithWriteLock runs fn under the hub write lock. A command that switches a
	// client's RESP mode uses it to enqueue the switch reply and install the new
	// version in one step with the ordered fan-out paths (P-c12-1).
	WithWriteLock(fn func())
}

// New creates a new Pekoe server with the given config and pubsub hub.
func New(cfg *config.Config, hub pubsubHub) *Server {
	ctx, cancel := context.WithCancel(context.Background())
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	s := &Server{
		cfg:        cfg,
		hub:        hub,
		ctx:        ctx,
		cancel:     cancel,
		maxClients: effectiveMaxClients(cfg.GlobalMaxClients()),
		startTime:  time.Now(),
		runID:      generateRunID(),
		pause:      pauseState{wake: make(chan struct{})},
		errorStats: newErrorStats(),
	}
	// Redis records the baseline allocation after init and seeds the peak
	// with it, so used_memory_startup is live and the peak never starts at 0.
	s.usedMemoryStartup.Store(mem.Alloc)
	s.memPeak.observe(mem.Alloc)
	return s
}

// Run starts the server and blocks until shutdown.
// Listens on the configured address, accepts connections, and handles them.
// Returns an error only if the initial listen fails.
func (s *Server) Run() error {
	// Bind every configured listener first: one failing bind aborts startup and
	// closes the ones already open, so the process never runs partially bound.
	if err := s.bindListeners(); err != nil {
		return err
	}
	logger.Info("event=startup listeners=%d max_clients=%d", len(s.listeners), s.maxClients)

	// Create PID file if configured
	if s.cfg.PidFile != "" {
		if err := s.createPidFile(); err != nil {
			logger.Error("event=pid_file_error path=%s error=%v", s.cfg.PidFile, err)
			// Don't fail startup, just log the error
		} else {
			logger.Info("event=pid_file_created path=%s pid=%d", s.cfg.PidFile, os.Getpid())
		}
	}

	s.startAcceptLoops()

	// Enforce pub/sub output-buffer limits asynchronously (PUB-025). The hard
	// limit is also checked on append; this timer covers the soft-limit grace
	// window and clients that stop receiving new frames.
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		ticker := time.NewTicker(outputBufferLimitCheckInterval)
		defer ticker.Stop()
		for {
			select {
			case <-s.ctx.Done():
				return
			case <-ticker.C:
				s.enforceOutputBufferLimits()
			}
		}
	}()

	// Sample the Redis instantaneous metrics every 100 ms, like the
	// serverCron `run_with_period(100)` block (server.c:1592-1613).
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		ticker := time.NewTicker(statsMetricInterval)
		defer ticker.Stop()
		for {
			select {
			case <-s.ctx.Done():
				return
			case <-ticker.C:
				s.sampleInstantaneous()
			}
		}
	}()

	// Wait for shutdown signal
	s.waitForSignal()
	return nil
}

// bindListeners binds every configured listener. A failing bind closes the ones
// already opened and is returned, so startup never runs partially bound.
func (s *Server) bindListeners() error {
	eff := s.cfg.EffectiveListeners()
	s.listeners = make([]*boundListener, 0, len(eff))
	for _, cl := range eff {
		tlsCfg, err := buildEncryption(cl.Encryption)
		if err != nil {
			s.closeListeners()
			return fmt.Errorf("listener %s encryption: %w", cl.Addr(), err)
		}
		ln, err := net.Listen(cl.Network(), cl.Addr())
		if err != nil {
			s.closeListeners()
			return fmt.Errorf("failed to listen on %s (%s): %w", cl.Addr(), cl.Network(), err)
		}
		s.listeners = append(s.listeners, &boundListener{
			ln:           ln,
			bind:         cl.Bind,
			port:         cl.Port,
			maxClients:   cl.MaxClients,
			tlsConfig:    tlsCfg,
			authUser:     cl.AuthUser(),
			authPassword: cl.Password,
		})
		logger.Info("event=listener_started network=%s addr=%s max_clients=%d auth=%t encryption=%t",
			cl.Network(), cl.Addr(), cl.MaxClients, cl.AuthEnabled(), cl.Encryption != nil)
	}
	return nil
}

// startAcceptLoops starts one accept goroutine per bound listener.
func (s *Server) startAcceptLoops() {
	for _, bl := range s.listeners {
		s.wg.Add(1)
		go s.acceptLoop(bl)
	}
}

// closeListeners closes every bound listener and clears the slice. It is used
// on a mid-startup bind failure and on shutdown; per-socket errors are logged.
func (s *Server) closeListeners() {
	for _, bl := range s.listeners {
		if err := bl.ln.Close(); err != nil {
			logger.Error("event=listener_close_error listener=%s:%d error=%v", bl.bind, bl.port, err)
		}
	}
	s.listeners = nil
}

// enforceOutputBufferLimits closes pub/sub clients whose pending output has
// crossed the client-output-buffer-limit pubsub thresholds. The check is
// periodic because the soft limit is measured over a grace window. Every client
// is passed to the check: the check itself applies the class, so a normal
// client only clears its soft timer instead of being skipped
// (checkClientOutputBufferLimits, networking.c:5396-5425).
func (s *Server) enforceOutputBufferLimits() {
	now := time.Now()
	for _, client := range s.hub.GetAllClients() {
		if client.CheckOutputBufferLimit(now) {
			client.CloseForOutputBufferLimit()
		}
	}
}

// createPidFile creates the PID file with the current process ID
func (s *Server) createPidFile() error {
	pid := strconv.Itoa(os.Getpid())
	// Remove existing pid file first to handle stale files from previous runs
	// This also fixes permission denied errors when file already exists
	if err := os.Remove(s.cfg.PidFile); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("failed to remove existing pid file: %w", err)
	}
	//nolint: gosec
	return os.WriteFile(s.cfg.PidFile, []byte(pid), 0o644)
}

// removePidFile removes the PID file on shutdown
func (s *Server) removePidFile() {
	if s.cfg.PidFile == "" {
		return
	}

	if err := os.Remove(s.cfg.PidFile); err != nil {
		if !errors.Is(err, fs.ErrNotExist) {
			logger.Error("event=pid_file_remove_error path=%s error=%v", s.cfg.PidFile, err)
		}
	} else {
		logger.Info("event=pid_file_removed path=%s", s.cfg.PidFile)
	}
}

// AcceptLoop runs in a goroutine and accepts incoming connections.
// Uses a loop with error handling to continuously accept connections until shutdown.
func (s *Server) acceptLoop(bl *boundListener) {
	defer s.wg.Done()

	var lastTemporaryWarn time.Time
	for {
		conn, err := bl.ln.Accept()
		if err != nil {
			// Check if we're shutting down (context cancelled) vs real error
			select {
			case <-s.ctx.Done():
				return
			default:
			}

			// Handle temporary errors gracefully - they're often transient.
			// The retry warning is rate-limited: a persistently exhausted fd
			// table would otherwise emit one WARN per 5 ms (log flood).
			//nolint: staticcheck
			if ne, ok := err.(net.Error); ok && ne.Temporary() {
				if now := time.Now(); now.Sub(lastTemporaryWarn) >= time.Second {
					logger.Warn("event=accept_temporary listener=%s:%d error=%v retry_ms=5", bl.bind, bl.port, err)
					lastTemporaryWarn = now
				}
				time.Sleep(5 * time.Millisecond)
				continue
			}
			logger.Error("event=accept_error listener=%s:%d error=%v", bl.bind, bl.port, err)
			return
		}

		// Enforce max clients limit - protects server from resource exhaustion.
		// Over the limit the connection is rejected before it becomes a client: C
		// writes the best-effort admission frame and closes (networking.c:1687-1706),
		// so the peer sees an error instead of a bare EOF. The frame goes to the raw
		// socket, never through a client writer, so CLIENT REPLY silencing cannot
		// apply to it.
		// Reject when the global (sum-derived) ceiling or this listener's own cap
		// is reached. C bounds a single server.maxclients; the per-listener cap is
		// the pekoe target-only narrowing.
		if !s.admit(bl, conn) {
			_ = conn.Close()
			continue
		}
		var ok bool
		conn, ok = s.upgradeEncrypted(bl, conn)
		if !ok {
			continue
		}

		s.totalConnectionsReceived.Add(1)
		// The wait-group count is taken here, before the goroutine starts: a
		// shutdown's Wait must never observe the counter at zero before a
		// just-spawned connection registers (Go WaitGroup misuse, G6).
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			s.handleConn(bl, conn)
		}()
	}
}

// admit applies the global and per-listener client caps. It returns false when
// the connection must be rejected; the caller closes it. An encrypted
// connection cannot receive a frame before the handshake, so only a plaintext
// rejection writes the best-effort maxclients error (networking.c:1682-1706).
func (s *Server) admit(bl *boundListener, conn net.Conn) bool {
	if s.active.Load() < int64(s.maxClients) && bl.active.Load() < int64(bl.maxClients) {
		return true
	}
	s.rejectedConnections.Add(1)
	reason := "listener_cap"
	switch {
	case s.active.Load() >= int64(s.maxClients) && bl.active.Load() >= int64(bl.maxClients):
		reason = "global_and_listener_cap"
	case s.active.Load() >= int64(s.maxClients):
		reason = "global_maxclients"
	}
	logger.Debug("event=max_clients_reached client=%s listener=%s:%d reason=%s global_active=%d global_max=%d listener_active=%d listener_max=%d encryption=%t",
		conn.RemoteAddr(), bl.bind, bl.port, reason,
		s.active.Load(), s.maxClients, bl.active.Load(), bl.maxClients, bl.tlsConfig != nil)
	if bl.tlsConfig == nil {
		_ = conn.SetWriteDeadline(time.Now().Add(admissionWriteTimeout))
		_, _ = conn.Write([]byte("-ERR max number of clients reached\r\n"))
	}
	return false
}

// upgradeEncrypted completes the TLS handshake for an encrypted listener. A
// failure closes the connection without a RESP frame and reports false.
func (s *Server) upgradeEncrypted(bl *boundListener, conn net.Conn) (net.Conn, bool) {
	if bl.tlsConfig == nil {
		return conn, true
	}
	tconn, err := performHandshake(conn, bl.tlsConfig)
	if err != nil {
		logger.Debug("event=encryption_handshake_failed client=%s listener=%s:%d error=%v", conn.RemoteAddr(), bl.bind, bl.port, err)
		_ = conn.Close()
		return nil, false
	}
	return tconn, true
}

// HandleConn manages the lifecycle of a single client connection.
// Parses commands, processes them, and sends responses.
// Uses per-connection goroutine to allow concurrent client handling.
// nolint: cyclop
func (s *Server) handleConn(bl *boundListener, conn net.Conn) {
	s.active.Add(1)
	defer s.active.Add(-1)
	if bl != nil {
		bl.active.Add(1)
		defer bl.active.Add(-1)
	}

	// Create and register client. The counting wrapper tracks bytes read and
	// written so INFO can report live network counters; it also refreshes the
	// per-write deadline from write_timeout.
	cc := newCountingConn(conn, &s.totalNetInputBytes, &s.totalNetOutputBytes, &s.totalReadsProcessed, &s.totalWritesProcessed, s.cfg.WriteTimeoutDuration())
	client := pubsub.NewClient(cc)
	if bl != nil {
		// The listener's credentials decide whether this connection starts
		// authenticated (nopass) or must run AUTH first.
		client.ConfigureAuth(bl.authUser, bl.authPassword)
	}
	reader := NewConnReader(cc, s.cfg.MaxMsgBytes)
	// While a command is parked by CLIENT PAUSE the reader keeps draining the
	// socket, like Redis' blocked-client query buffer, so a peer that closes
	// behind unread bytes is still reaped (G1). The drain reads with a short
	// deadline; the connections the server accepts always support read deadlines.
	client.SetPeerProbe(func() bool {
		alive, gotInput := reader.DrainWhilePaused()
		if gotInput {
			// Drained bytes are reads too: keep `idle` faithful.
			client.UpdateActivity()
		}
		return alive
	})
	remoteAddr := client.RemoteAddr()
	client.SetOutputLimitCallback(func() {
		s.outbufLimitDisconnect.Add(1)
		logger.Warn("client=%s event=output_buffer_limit client_id=%d", remoteAddr, client.ID())
	})
	s.hub.RegisterClient(client)
	defer func() {
		s.hub.UnregisterClient(client)
		s.hub.UnsubscribeAll(client)
		_ = client.Close()
	}()

	logger.Info("client=%s event=connected client_id=%d", client.RemoteAddr(), client.ID())

	// Set the read timeout if configured. The write timeout is applied per
	// write by countingConn, not as one absolute deadline here.
	if s.cfg.ReadTimeoutDuration() > 0 {
		_ = cc.SetReadDeadline(time.Now().Add(s.cfg.ReadTimeoutDuration()))
	}

	writer := NewClientConnWriter(cc, client)
	writer.SetErrorObserver(s.recordErrorReply)

	// Pipeline accounting: a burst is a run of commands read from one socket
	// read. It ends when the reader has no buffered bytes left. A burst still
	// open when the connection closes is recorded by the deferred call.
	burstLen := 0
	burstStart := time.Time{}
	recordBurst := func() {
		if burstLen == 0 {
			return
		}
		duration := time.Since(burstStart)
		if client != nil {
			// A CLIENT PAUSE park is not event-loop work for this client, so the
			// burst wall-clock duration excludes the time spent waiting (P-c12-1
			// residual; the command sum is execution-only since C12-7).
			duration -= client.TakePausedWait()
			if duration < 0 {
				duration = 0
			}
		}
		s.eventloopCycles.Add(1)
		s.eventloopDurationSum.Add(duration.Microseconds())
		s.pipelineLengthSum.Add(int64(burstLen))
		s.pipelineLengthCnt.Add(1)
		client.NoteBurst(burstLen)
		burstLen = 0
	}
	defer recordBurst()

	// endCommandInput clears the current command's argument snapshot once its
	// reply is done, while keeping qbuf at the bytes the reader still buffers.
	// C frees argv and resets all_argv_len_sum when the command completes
	// (networking.c:172,3027), so an idle client reports argv-mem=0 (C8-K7).
	endCommandInput := func() {
		buffered := reader.Buffered()
		client.SetCommandInput(buffered, qbufFree(buffered), 0)
	}

	// Main command loop - process commands until error or disconnect
	for {
		// Check for shutdown before each command
		select {
		case <-s.ctx.Done():
			return
		default:
		}

		// Reset read deadline before each command if using timeouts
		if s.cfg.ReadTimeoutDuration() > 0 {
			_ = conn.SetReadDeadline(time.Now().Add(s.cfg.ReadTimeoutDuration()))
		}

		cmd, err := reader.ReadCommand()
		if err != nil {
			if err == io.EOF {
				logger.Info("client=%s event=disconnected reason=eof client_id=%d", client.RemoteAddr(), client.ID())
				return // Client disconnected normally
			}
			var protoErr protocol.ProtocolError
			var qbufErr errQueryBufferLimit
			isFramingError := errors.As(err, &protoErr)
			if isFramingError && protoErr.Limit {
				// The declared bulk length exceeded the configured
				// max_message_bytes (not the hard protocol cap): count it like the
				// query-buffer limit it maps to (P-c12-2).
				s.queryBufferLimitDisconnect.Add(1)
			}
			if errors.As(err, &qbufErr) {
				s.queryBufferLimitDisconnect.Add(1)
				isFramingError = true
			}
			if !isFramingError {
				// A transport failure (idle read timeout, connection reset) is not
				// a framing violation: C closes an idle client from its cron path
				// without a reply, and a reset is a plain disconnect. Nothing is
				// written and no protocol-error text leaks the transport error.
				logger.Info("client=%s event=disconnected reason=transport error=%v", client.RemoteAddr(), err)
				return
			}
			logger.Error("client=%s error=protocol message=%s", client.RemoteAddr(), logValue(err.Error()))
			// Redis builds the error with addReplyError("Protocol error: ..."),
			// which prepends "-ERR " because the text does not start with '-',
			// and then applies the same write-time reply filter as every other
			// ordinary frame: under CLIENT REPLY OFF/SKIP nothing is written
			// (prepareClientToWrite, networking.c:312-324). WriteError still
			// records the error stats before the frame is discarded, as C's
			// afterErrorReply does. The connection closes either way.
			writer.WriteError("ERR Protocol error: " + err.Error())
			_, _ = s.finishCommandReply(client, writer)
			return
		}
		// Redis refreshes lastinteraction on every successful read, so
		// CLIENT LIST/INFO idle measures inactivity, not connection age.
		client.UpdateActivity()

		// A canonically encoded non-positive array count (*0, *-N) is not a
		// command: Redis skips it without a reply, but the end-of-command
		// reset still runs and consumes a pending one-shot CLIENT REPLY SKIP
		// (networking.c:3070-3071,3836-3839; IMP-EMPTY-SKIP).
		for n := reader.TakeSkippedEmptyArrays(); n > 0; n-- {
			client.EndCommand()
		}

		if burstLen == 0 {
			burstStart = time.Now()
		}
		burstLen++

		// Log incoming command at DEBUG level
		cmdName := ""
		if len(cmd.Args) > 0 {
			cmdName = strings.ToLower(string(cmd.Args[0]))
		}
		logger.Debug("client=%s command=%s args=%d", client.RemoteAddr(), logValue(cmdName), len(cmd.Args)-1)

		// Input-side accounting for CLIENT LIST/INFO: qbuf is what the reader
		// still buffers unparsed, qbuf-free its spare capacity, argv-mem the byte
		// total of this command's arguments (networking.c:4204-4206).
		buffered := reader.Buffered()
		argvMem := 0
		for _, arg := range cmd.Args {
			argvMem += len(arg)
		}
		client.SetCommandInput(buffered, qbufFree(buffered), argvMem)

		writer.SetResp(client.Resp())

		// Process command - handler returns error only on fatal issues. The
		// CLIENT PAUSE postponement runs inside processCommand, after the
		// existence/arity/gate checks (CONN-007).
		procErr := s.processCommand(client, cmd, writer)
		s.totalClientProcessingEvents.Add(1)
		if errors.Is(procErr, ErrQuit) || errors.Is(procErr, ErrCloseConnection) {
			queued, err := s.finishCommandReply(client, writer)
			if err != nil {
				logger.Error("client=%s error=flush message=%v", client.RemoteAddr(), err)
				return
			}
			endCommandInput()
			if errors.Is(procErr, ErrCloseConnection) && reader.PauseInputLimitHit() {
				// The parked input buffer reached its cap: count it like the
				// query-buffer limit (INFO client_query_buffer_limit_disconnections).
				s.queryBufferLimitDisconnect.Add(1)
			}
			if errors.Is(procErr, ErrQuit) {
				logger.Info("client=%s event=quit", client.RemoteAddr())
				// C acts on CLOSE_AFTER_REPLY only inside the write path, so a
				// silenced +OK with nothing queued schedules no close: the client
				// stays connected and simply stops being processed
				// (V-pekoe/connection/quit).
				if !queued && !client.HasPendingOutput() {
					s.discardUntilDisconnect(conn)
				}
			}
			return // Graceful client disconnect
		}
		if procErr != nil {
			logger.Error("client=%s error=processing message=%v", client.RemoteAddr(), procErr)
			return
		}

		queued, err := s.finishCommandReply(client, writer)
		if err != nil {
			logger.Error("client=%s error=flush message=%v", client.RemoteAddr(), err)
			return
		}
		endCommandInput()
		if reader.Buffered() == 0 {
			recordBurst()
		}
		if client.CloseAfterReply() {
			// The reply-path close is a write-path close: it runs only when there
			// is output to send. A silenced reply that queued nothing leaves the
			// connection open but unprocessed (V-pekoe/client/client-kill).
			if !queued && !client.HasPendingOutput() {
				s.discardUntilDisconnect(conn)
			}
			return
		}
	}
}

// qbufFree reports the spare capacity of the connection's read buffer. The
// pause stash can hold more than one buffer of pipelined input, so the value is
// clamped at zero (C's qbuf-free is an sds spare capacity and is never
// negative).
func qbufFree(buffered int) int {
	if buffered >= connReadBufferSize {
		return 0
	}
	return connReadBufferSize - buffered
}

// finishCommandReply applies CLIENT REPLY OFF/SKIP silencing and the one-shot
// SKIP transition, then flushes the buffered reply. Redis silences ordinary
// replies frame-by-frame but exempts pub/sub push frames, so a subscribe-family
// error is still silenced while its acks are delivered. The returned bool
// reports whether a frame was queued: C's CLOSE_AFTER_REPLY close happens inside
// the write path, so only a queued frame schedules it.
//
// A pending RESP mode switch (HELLO/RESET) is installed together with the reply
// enqueue under the hub write lock, which the ordered fan-out paths also hold:
// no frame encoded for the new mode can precede the reply that announces the
// switch (P-c12-1).
func (s *Server) finishCommandReply(client *pubsub.Client, writer *ConnWriter) (bool, error) {
	pending := writer.TakePendingResp()
	switch {
	case client.ReplySuppressed() && !writer.PushOnly():
		writer.Discard()
		s.installPendingResp(client, pending)
	case writer.HasBufferedOutput():
		err := s.flushReply(client, writer, pending)
		client.EndCommand()
		if err != nil {
			return false, err
		}
		return true, nil
	default:
		s.installPendingResp(client, pending)
	}
	client.EndCommand()
	return false, nil
}

// installPendingResp installs a pending RESP mode switch under the hub write
// lock, so it is ordered with the ordered fan-out paths (P-c12-1).
func (s *Server) installPendingResp(client *pubsub.Client, pending int) {
	if pending == 0 || client == nil {
		return
	}
	s.hub.WithWriteLock(func() { client.SetResp(pending) })
}

// flushReply enqueues the buffered reply. A pending mode switch is installed in
// the same hub-locked step as the enqueue, so no frame encoded for the new mode
// can precede the reply that announces the switch (P-c12-1).
func (s *Server) flushReply(client *pubsub.Client, writer *ConnWriter, pending int) error {
	if pending == 0 {
		return writer.Flush()
	}
	var err error
	s.hub.WithWriteLock(func() {
		err = writer.Flush()
		if err == nil && client != nil {
			client.SetResp(pending)
		}
	})
	return err
}

// discardUntilDisconnect keeps the socket open after a CLOSE_AFTER_REPLY whose
// reply was silenced and which queued no output: C only closes such a client
// from the write path, which is never scheduled, so the connection stays open
// while the server processes no further command
// (V-pekoe/connection/quit, V-pekoe/client/client-kill). Input is read and
// dropped so a peer disconnect is noticed and the goroutine ends.
func (s *Server) discardUntilDisconnect(conn net.Conn) {
	buf := make([]byte, 4096)
	for {
		select {
		case <-s.ctx.Done():
			return
		default:
		}
		if _, err := conn.Read(buf); err != nil {
			return
		}
	}
}

// preservesTrackingCaching reports whether the command keeps the CLIENT
// CACHING one-shot armed (client-introspection.md:63-68, B8): only a resolved
// CLIENT subcommand whose proc is clientCommand does — every other CLIENT
// subcommand name is preserved, SETINFO is not, and a bare container or an
// unknown subcommand (proc NULL in C) is not.
func preservesTrackingCaching(name string, args [][]byte) bool {
	if name != "client" || len(args) < 2 {
		return false
	}
	spec, known := commandTable[name]
	if !known || spec.subs == nil {
		return false
	}
	sub := asciiLower(string(args[1]))
	if _, ok := spec.subs[sub]; !ok {
		return false
	}
	return sub != "setinfo"
}

// processCommand resolves the command, checks existence/arity/gating and
// routes it to the handler.
// nolint: cyclop
func (s *Server) processCommand(client *pubsub.Client, cmd *Command, writer *ConnWriter) error {
	if cmd == nil || len(cmd.Args) == 0 {
		writer.WriteError("ERR empty command")
		return nil
	}

	rawName := string(cmd.Args[0])
	name := asciiLower(rawName)
	// CLIENT CACHING applies to the next command whose resolved proc is not
	// clientCommand (client-introspection.md:63-68, B8): any non-CLIENT
	// command clears it, an unknown name or bare container (proc NULL)
	// clears it, and CLIENT SETINFO clears it because its proc is
	// clientSetinfoCommand. All other CLIENT subcommands preserve it.
	if client != nil {
		defer func() {
			if !preservesTrackingCaching(name, cmd.Args) {
				client.ClearTrackingCaching()
			}
		}()
	}

	spec, known := commandTable[name]
	// C detects the cross-protocol probe with strcasecmp on argv[0] (NUL-stopped)
	// inside `if (!cmd)`, before lastcmd is assigned, so a probe name leaves
	// lastcmd unchanged (server.c:4501-4515; routing.md:65-69).
	crossProtocolProbe := false
	if !known {
		switch token(cmd.Args[0]) {
		case "post", "host:":
			crossProtocolProbe = true
		}
	}
	if client != nil {
		// Redis assigns c->cmd = c->lastcmd = lookupCommand(...) before the
		// existence/arity checks (server.c:4515-4524), so `cmd` shows the
		// resolved fullname, or NULL when the lookup failed (unknown command or
		// unknown container subcommand). The cross-protocol guard below is the
		// one path that leaves lastcmd unchanged (routing.md:65-69). An empty
		// value renders as `cmd=NULL` in CLIENT LIST/INFO (G2).
		switch {
		case !known:
			if !crossProtocolProbe {
				client.SetLastCommand("")
			}
		case spec.subs != nil && len(cmd.Args) >= 2:
			sub := asciiLower(string(cmd.Args[1]))
			if _, ok := spec.subs[sub]; ok {
				client.SetLastCommand(name + "|" + sub)
			} else {
				client.SetLastCommand("")
			}
		default:
			client.SetLastCommand(name)
		}
	}
	if !known {
		// Cross-protocol scripting guard: a command named POST or "Host:"
		// is an HTTP request line, not a Redis command. Redis resolves the
		// command first, so this fires where a registered-command miss of
		// these names lands: the connection is closed without a reply and
		// the warning is logged at most once per 60 s (server.c:4501-4506;
		// IMP-ROUTE-009). lastcmd stays unchanged.
		if crossProtocolProbe {
			peer := ""
			if client != nil {
				peer = client.RemoteAddr()
			}
			s.security.warn(peer)
			if client != nil {
				client.MarkCloseAfterReply()
			}
			return ErrCloseConnection
		}
		clientAddr := ""
		if client != nil {
			clientAddr = client.RemoteAddr()
		}
		logger.Debug("client=%s error=unknown_command command=%s", clientAddr, logValue(name))
		writer.WriteError(unknownCommandError(rawName, cmd.Args[1:]))
		return nil
	}

	fullname := name
	if spec.subs != nil {
		if len(cmd.Args) < 2 {
			s.latency.recordRejected(name)
			writer.WriteError("ERR wrong number of arguments for '" + name + "' command")
			return nil
		}
		rawSub := string(cmd.Args[1])
		sub := asciiLower(rawSub)
		arity, exists := spec.subs[sub]
		if !exists {
			// C resolves no command for an unknown subcommand, so it has no
			// cmdstat entry to attribute the rejection to.
			writer.WriteError("ERR unknown subcommand '" + truncate128(rawSub) + "'. Try " + strings.ToUpper(name) + " HELP.")
			return nil
		}
		fullname = name + "|" + sub
		if !arityOK(arity, len(cmd.Args)) {
			s.latency.recordRejected(fullname)
			writer.WriteError("ERR wrong number of arguments for '" + fullname + "' command")
			return nil
		}
	} else if !arityOK(spec.arity, len(cmd.Args)) {
		s.latency.recordRejected(fullname)
		writer.WriteError("ERR wrong number of arguments for '" + fullname + "' command")
		return nil
	}

	// Authentication precedes the RESP2 pub/sub gate and CLIENT PAUSE
	// postponement (server.c:4561-4568, 4737-4754, 4808-4816).
	if client != nil && client.AuthRequired() && !commandNoAuth(name) {
		s.latency.recordRejected(fullname)
		writer.WriteError("NOAUTH Authentication required.")
		return nil
	}

	// RESP2 pub/sub mode restricts the command set. RESP3 has no such gate.
	if client != nil && client.Resp() == 2 && client.IsPubsub() && !pubsubModeAllowed(name) {
		s.latency.recordRejected(fullname)
		writer.WriteError("ERR Can't execute '" + fullname + "': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context")
		return nil
	}

	// CLIENT PAUSE postponement follows existence/arity/gate, so a dispatch
	// error is delivered even while paused (CONN-007). PAUSE WRITE applies to
	// PUBLISH (the only may-replicate command); PAUSE ALL applies to every
	// command. A waiting client is CLIENT_BLOCKED until the pause ends. A false
	// result means shutdown or a vanished peer aborted the wait, so the
	// postponed command is dropped instead of executed (G1).
	if !s.waitWhilePaused(s.ctx, client, name) {
		return ErrCloseConnection
	}

	// C increments stat_numcommands and client->commands_processed inside
	// call(), i.e. for commands that actually execute (server.c:4222-4229);
	// rejected commands and a postponed command dropped at shutdown do not
	// count.
	s.totalCommandsProcessed.Add(1)
	if client != nil {
		client.NoteCommand()
	}

	cmdStart := time.Now()
	err := s.executeCommand(client, cmd.Args, writer, name, rawName)
	elapsed := time.Since(cmdStart)
	// INFO eventloop_duration_cmd_sum is command execution time, so it is
	// measured here, after waitWhilePaused: a CLIENT PAUSE park is not execution
	// (C adds the sample inside call(), server.c:4102-4107; C12-7).
	s.eventloopDurationCmdSum.Add(elapsed.Microseconds())
	s.latency.record(fullname, elapsed)
	if writer.ErrorCount() > 0 {
		s.latency.recordFailed(fullname)
	}
	return err
}

// commandHandlers routes a resolved (lowercase) command name to its handler.
// The args slice excludes the command name itself. A name absent from the table
// is rejected as an unknown command by executeCommand. The three adapters wrap
// handlers that do not take the full (client, args, writer) shape.
var commandHandlers = map[string]func(*Server, *pubsub.Client, [][]byte, *ConnWriter) error{
	"subscribe":    (*Server).handleSubscribe,
	"unsubscribe":  (*Server).handleUnsubscribe,
	"psubscribe":   (*Server).handlePsubscribe,
	"punsubscribe": (*Server).handlePunsubscribe,
	"publish":      (*Server).handlePublish,
	"ping":         (*Server).handlePing,
	"auth":         (*Server).handleAuth,
	"hello":        (*Server).handleHello,
	"reset":        (*Server).handleReset,
	"client":       (*Server).handleClient,
	"select":       (*Server).handleSelect,
	"pubsub": func(s *Server, _ *pubsub.Client, args [][]byte, w *ConnWriter) error {
		return s.handlePubsub(args, w)
	},
	"info": func(s *Server, _ *pubsub.Client, args [][]byte, w *ConnWriter) error {
		return s.handleInfo(args, w)
	},
	"quit": func(s *Server, client *pubsub.Client, _ [][]byte, w *ConnWriter) error {
		return s.handleQuit(client, w)
	},
}

// executeCommand routes a validated command to its handler. It is separate
// from processCommand so the pause postponement can sit between validation
// and execution, as in Redis' processCommand/call split.
func (s *Server) executeCommand(client *pubsub.Client, args [][]byte, writer *ConnWriter, name, rawName string) error {
	if handle, ok := commandHandlers[name]; ok {
		return handle(s, client, args[1:], writer)
	}
	writer.WriteError(unknownCommandError(rawName, args[1:]))
	return nil
}

// truncateAtNUL models C's %s on an sds: rendering stops at the first NUL byte.
// The stored value keeps the full bytes (B7), so this is applied only where the
// token is interpolated into a reply or log line.
func truncateAtNUL(s string) string {
	if i := strings.IndexByte(s, 0); i >= 0 {
		return s[:i]
	}
	return s
}

// truncate128 limits an interpolated command token to 128 bytes
// (server.c:4351), after the NUL-stopped rendering every C %s/%.128s does.
func truncate128(s string) string {
	s = truncateAtNUL(s)
	if len(s) > 128 {
		return s[:128]
	}
	return s
}

// logNewlineReplacer maps CR/LF to spaces for log output.
var logNewlineReplacer = strings.NewReplacer("\r", " ", "\n", " ")

// logValue renders a client-controlled token for a single log line: the same
// NUL stop and 128-byte cap as a reply token (truncate128), plus CR/LF mapped to
// spaces so a crafted command/channel/pattern cannot forge a log line (log
// injection). The wire reply keeps its own exact rendering.
func logValue(s string) string {
	return logNewlineReplacer.Replace(truncate128(s))
}

// unknownCommandError builds the canonical unknown-command error including the
// optional "with args beginning with" suffix (server.c:4356-4367). C measures
// the 128-byte budget over the accumulated args suffix alone and appends each
// argument as `'<part>' ` while that budget lasts, cutting the part to what is
// left (server.c:4360-4365). CR/LF are mapped to spaces afterwards, as
// commandCheckExistence does (server.c:4368-4370).
func unknownCommandError(name string, args [][]byte) string {
	msg := "ERR unknown command '" + truncate128(name) + "'"
	if len(args) > 0 {
		var b strings.Builder
		for _, arg := range args {
			if b.Len() >= 128 {
				break
			}
			item := truncateAtNUL(string(arg))
			if remaining := 128 - b.Len(); len(item) > remaining {
				item = item[:remaining]
			}
			b.WriteString("'")
			b.WriteString(item)
			b.WriteString("' ")
		}
		msg += ", with args beginning with: " + b.String()
	}
	return strings.NewReplacer("\r", " ", "\n", " ").Replace(msg)
}

// pubsubModeAllowed is the RESP2 pub/sub command whitelist.
func pubsubModeAllowed(name string) bool {
	switch name {
	case "subscribe", "unsubscribe", "psubscribe", "punsubscribe", "ping", "quit", "reset":
		return true
	default:
		return false
	}
}

// waitForSignal listens for signals and handles them appropriately.
// On Unix: handles SIGINT, SIGTERM (shutdown), SIGHUP (reserved), SIGUSR1 (log reopen)
// On Windows: handles SIGINT, SIGTERM (shutdown), SIGHUP (log reopen)
func (s *Server) waitForSignal() {
	sigCh := signalSetup()

	for {
		sig := <-sigCh

		if s.handleSignal(sig) {
			// Shutdown signal received - perform graceful shutdown
			s.cancel()

			// Close every listener - causes Accept() to return, stopping the
			// accept loops.
			s.closeListeners()

			// Wait for all active connections to finish with timeout
			shutdownTimeout := time.Duration(s.cfg.ShutdownTimeout) * time.Second
			if shutdownTimeout > 0 {
				// Create a channel to wait on wg.Wait() with timeout
				done := make(chan struct{})
				go func() {
					s.wg.Wait()
					close(done)
				}()

				select {
				case <-done:
					// All connections finished normally
				case <-time.After(shutdownTimeout):
					// Timeout reached - force cleanup
					logger.Warn("event=shutdown_timeout timeout=%ds active_connections=%d", s.cfg.ShutdownTimeout, s.active.Load())
				}
			} else {
				// No timeout - wait forever (original behavior)
				s.wg.Wait()
			}

			// Remove PID file
			s.removePidFile()

			logger.Info("event=shutdown_complete active_connections=%d", s.active.Load())
			return
		}
		// Not a shutdown signal - continue listening
	}
}
