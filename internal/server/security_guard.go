// @tag server
// @tag security
package server

import (
	"sync"
	"time"

	"github.com/eleksir/pekoe/internal/logger"
)

// securityAttackWarnWindow bounds how often the cross-protocol attack
// warning is logged: Redis logs at most once per 60 s so attack traffic
// cannot turn the warning into a log-flood DoS (networking.c:5056-5065).
const securityAttackWarnWindow = 60 * time.Second

// securityGuard rate-limits the cross-protocol scripting warning. A command
// named POST or "Host:" is an HTTP request line, not a Redis command: it is a
// sign of someone probing the server through a plain-text protocol. Redis
// terminates such connections without a reply and logs the event at most once
// per window (server.c:4501-4506, networking.c:5043-5067).
type securityGuard struct {
	mu       sync.Mutex
	loggedAt time.Time
	// now is the clock source; injectable so tests can move time forward
	// without sleeping.
	now func() time.Time
}

// warn logs the security warning if the previous one is older than the
// rate-limit window. peerAddr is the client "ip:port" when known; the message
// names the connection source like Redis does.
func (g *securityGuard) warn(peerAddr string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	// Lazy clock init happens under the lock: warn runs on live connection
	// goroutines, and an unlocked first write races a concurrent first call
	// (B4).
	if g.now == nil {
		g.now = time.Now
	}

	now := g.now()
	if !g.loggedAt.IsZero() && now.Sub(g.loggedAt) < securityAttackWarnWindow {
		return
	}
	g.loggedAt = now
	logger.Warn("client=%s event=security_attack message=%s",
		peerAddr, securityAttackMessage(peerAddr))
}

// securityAttackMessage renders the C security-warning sentence for the given
// peer (networking.c:5060-5062): with the source address when known, the
// addressless variant otherwise.
func securityAttackMessage(peerAddr string) string {
	const prefix = "Possible SECURITY ATTACK detected. It looks like somebody is sending " +
		"POST or Host: commands to Redis. This is likely due to an attacker attempting " +
		"to use Cross Protocol Scripting to compromise your Redis instance."
	if peerAddr == "" {
		return prefix + " Connection aborted."
	}
	return prefix + " Connection from " + peerAddr + " aborted."
}
