// @tag server
// @tag core
package server

import (
	"crypto/tls"
	"net"
	"sync/atomic"
)

// boundListener is one live TCP listener plus its own admission state. Each
// configured listener accepts on its own socket and enforces both its own
// max_clients cap and the global (sum-derived) ceiling. tlsConfig is non-nil
// when the listener encrypts its transport; authUser/authPassword are the
// listener's credential pair (empty password = nopass).
type boundListener struct {
	ln           net.Listener
	bind         string
	port         int
	maxClients   int
	tlsConfig    *tls.Config
	authUser     string
	authPassword string
	active       atomic.Int64 // live connections accepted on this listener
}
