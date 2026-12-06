// @tag server
// @tag connection
package server

import (
	"github.com/eleksir/pekoe/internal/pubsub"
)

// handleAuth implements AUTH [username] password against the connection's
// per-listener credentials.
//
// Redis forms and precedence (acl.c:3308-3354):
//   - a bare AUTH is rejected by the dispatch arity check (arity -2);
//   - more than two arguments is a syntax error, not an arity error;
//   - the two-argument form always targets the username "default"; on a nopass
//     listener it reports the dedicated "no password configured" error;
//   - the three-argument form presents an explicit username;
//   - a wrong username or password is WRONGPASS, and the failure frame is
//     suppressed while replies are pending (addAuthErrReply early return).
func (s *Server) handleAuth(client *pubsub.Client, args [][]byte, writer *ConnWriter) error {
	if len(args) > 2 {
		writer.WriteError("ERR syntax error")
		return nil
	}

	// C: AUTH <password> on a nopass default user reports the dedicated
	// "no password configured" error (acl.c:3320-3328), not WRONGPASS.
	if len(args) == 1 && !client.AuthConfigured() {
		writer.WriteError("ERR AUTH <password> called without any password configured for the default user. Are you sure your configuration is correct?")
		return nil
	}

	var user, password string
	if len(args) == 1 {
		// The 2-argument form always targets the default username (acl.c:3330).
		user, password = "default", string(args[0])
	} else {
		user, password = string(args[0]), string(args[1])
	}

	if client.Authenticate(user, password) {
		writer.WriteStatus("OK")
		return nil
	}

	// addAuthErrReply writes nothing while the client still has pending replies
	// (acl.c:1494-1495): a pipelined failure is dropped, not deferred.
	if !client.HasPendingOutput() {
		writer.WriteError("WRONGPASS invalid username-password pair or user is disabled.")
	}
	return nil
}

// commandNoAuth reports whether a command may execute on an unauthenticated
// connection. It is the C CMD_NO_AUTH set for the in-scope commands
// (commands.def:12832-12838).
func commandNoAuth(name string) bool {
	switch name {
	case "auth", "hello", "quit", "reset":
		return true
	default:
		return false
	}
}
