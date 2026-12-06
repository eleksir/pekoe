// @tag server
// @tag security
package server

import (
	"testing"
	"time"
)

// The rate limiter logs the first warning, then stays silent until the 60 s
// window has passed (networking.c:5056-5065). The clock is injected so the
// test moves time forward instead of sleeping.
func TestSecurityGuardRateLimit(t *testing.T) {
	base := time.Unix(1_000_000, 0)
	now := base
	g := &securityGuard{now: func() time.Time { return now }}

	// First warning logs and stamps the window.
	g.warn("127.0.0.1:12345")
	if g.loggedAt != base {
		t.Fatalf("loggedAt = %v, want %v after the first warning", g.loggedAt, base)
	}

	// Inside the window: silent, stamp unchanged.
	now = base.Add(30 * time.Second)
	g.warn("127.0.0.1:12345")
	if g.loggedAt != base {
		t.Fatalf("loggedAt moved to %v inside the rate-limit window", g.loggedAt)
	}

	// Past the window: logs again.
	now = base.Add(61 * time.Second)
	g.warn("127.0.0.1:12345")
	if g.loggedAt != now {
		t.Fatalf("loggedAt = %v, want %v after the window elapsed", g.loggedAt, now)
	}
}

// The warning message matches the C text, with the peer address when known
// and the addressless variant otherwise (networking.c:5060-5062).
func TestSecurityAttackMessage(t *testing.T) {
	const prefix = "Possible SECURITY ATTACK detected. It looks like somebody is sending " +
		"POST or Host: commands to Redis. This is likely due to an attacker attempting " +
		"to use Cross Protocol Scripting to compromise your Redis instance."

	if got := securityAttackMessage(""); got != prefix+" Connection aborted." {
		t.Fatalf("addressless message = %q", got)
	}
	if got := securityAttackMessage("10.0.0.1:5555"); got != prefix+" Connection from 10.0.0.1:5555 aborted." {
		t.Fatalf("message with peer = %q", got)
	}
}
