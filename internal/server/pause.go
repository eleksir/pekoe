// @tag server
// @tag pause
package server

import (
	"context"
	"math"
	"sync"
	"time"

	"github.com/eleksir/pekoe/internal/pubsub"
)

// maxClientPauseMillis bounds CLIENT PAUSE so time.Duration cannot overflow.
const maxClientPauseMillis = int64(math.MaxInt64) / int64(time.Millisecond)

// pauseLivenessProbeInterval bounds how long a paused connection can go without
// checking that its peer is still there. C keeps a blocked client's readable
// handler active and frees it on EOF while it waits (blocked.c:157-180,
// 209-215); pekoe cannot read the command stream (the parked command owns the
// reader), so it polls the non-consuming socket peek at this interval instead
// (G1).
const pauseLivenessProbeInterval = 250 * time.Millisecond

// pauseState implements CLIENT PAUSE for the pub/sub-only server.
// Redis pauses command processing for all clients (ALL) or only commands that
// may replicate (WRITE). In pekoe the only may-replicate command is PUBLISH.
type pauseState struct {
	mu    sync.Mutex
	until time.Time
	all   bool
	wake  chan struct{} // closed on UNPAUSE to wake waiters
}

// pauseClients applies a client pause for d. d <= 0 with no active pause does
// nothing (Redis parses a zero timeout as an immediate no-op). An active pause
// keeps the later deadline and the more restrictive mode.
func (s *Server) pauseClients(d time.Duration, all bool) {
	s.pause.mu.Lock()
	defer s.pause.mu.Unlock()

	now := time.Now()
	if now.Before(s.pause.until) {
		if all {
			s.pause.all = true
		}
		if d > 0 {
			end := now.Add(d)
			if end.After(s.pause.until) {
				s.pause.until = end
			}
		}
		return
	}
	if d <= 0 {
		return
	}
	s.pause.all = all
	s.pause.until = now.Add(d)
}

// unpauseClients clears the pause and wakes all waiting connections.
func (s *Server) unpauseClients() {
	s.pause.mu.Lock()
	defer s.pause.mu.Unlock()
	s.pause.until = time.Time{}
	s.pause.all = false
	close(s.pause.wake)
	s.pause.wake = make(chan struct{})
}

// pauseAppliesLocked reports whether command cmd must wait for the current
// pause. The caller must hold s.pause.mu.
func (s *Server) pauseAppliesLocked(cmd string) bool {
	if !time.Now().Before(s.pause.until) {
		return false
	}
	return s.pause.all || cmd == "publish"
}

// pauseActive reports whether command cmd must wait for the current pause.
func (s *Server) pauseActive(cmd string) bool {
	s.pause.mu.Lock()
	defer s.pause.mu.Unlock()
	return s.pauseAppliesLocked(cmd)
}

// pauseWaitTarget samples one pause wait slice: how long to sleep, the UNPAUSE
// wake channel, and whether the pause still applies to cmd at all.
func (s *Server) pauseWaitTarget(cmd string) (slice time.Duration, wake <-chan struct{}, applies bool) {
	s.pause.mu.Lock()
	defer s.pause.mu.Unlock()
	if !s.pauseAppliesLocked(cmd) {
		return 0, nil, false
	}
	slice = time.Until(s.pause.until)
	if slice <= 0 {
		slice = time.Millisecond
	}
	if slice > pauseLivenessProbeInterval {
		slice = pauseLivenessProbeInterval
	}
	return slice, s.pause.wake, true
}

// waitOnePauseSlice sleeps at most slice and reports whether the wait may
// continue. It returns false when the postponed command must be dropped:
// shutdown (ctx cancelled) or the connection went away (closed).
func waitOnePauseSlice(ctx context.Context, closed <-chan struct{}, wake <-chan struct{}, slice time.Duration) bool {
	timer := time.NewTimer(slice)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-closed:
		return false
	case <-wake:
		return true
	case <-timer.C:
		return true
	}
}

// waitWhilePaused blocks the connection until the pause no longer applies to cmd.
// A client that actually waits is marked CLIENT_BLOCKED for the duration, which
// surfaces as `b` in CLIENT LIST/INFO and in INFO # Clients blocked_clients.
//
// It reports whether the command should still run. false means the wait was
// aborted by shutdown or by the connection going away, so the postponed command
// is dropped instead of executed (G1). The wait watches three signals: the pause
// deadline/UNPAUSE, ctx cancellation, and the client's close channel; every
// pauseLivenessProbeInterval it also peeks the socket so a peer that vanished
// while parked is reaped without waiting for the pause to end.
func (s *Server) waitWhilePaused(ctx context.Context, client *pubsub.Client, cmd string) bool {
	if !s.pauseActive(cmd) {
		return true
	}

	// Record the park so the burst-based event-loop duration can exclude it
	// (P-c12-1 residual); the command-duration sum is already measured after
	// this wait (C12-7).
	start := time.Now()
	defer func() {
		if client != nil {
			client.AddPausedWait(time.Since(start))
		}
	}()

	client.SetBlocked(true)
	defer client.SetBlocked(false)
	for {
		slice, wake, applies := s.pauseWaitTarget(cmd)
		if !applies {
			return true
		}
		if !waitOnePauseSlice(ctx, client.Closed(), wake, slice) {
			return false
		}
		if !client.PeerAlive() {
			return false
		}
	}
}
