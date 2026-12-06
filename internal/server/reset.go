// @tag server
// @tag connection
package server

import (
	"github.com/eleksir/pekoe/internal/pubsub"
)

// handleReset implements RESET: restore a newly connected client state and
// reply +RESET. All subscriptions are removed without unsubscribe acks.
// Authentication returns to the listener default: a password-protected
// connection becomes unauthenticated again, a nopass one stays authenticated.
func (s *Server) handleReset(client *pubsub.Client, args [][]byte, writer *ConnWriter) error {
	if len(args) != 0 {
		writer.WriteError("ERR wrong number of arguments for 'reset' command")
		return nil
	}
	s.hub.UnsubscribeAll(client)
	client.SetName("")
	client.SetSelectedDB(0)
	client.ResetReplyState()
	client.SetNoEvict(false)
	client.SetNoTouch(false)
	client.SetTracking(pubsub.TrackingState{})
	client.ClearTrackingCaching()
	client.ResetAuth()
	// Switch to RESP2 atomically with the reply enqueue in finishCommandReply
	// (P-c12-1); the +RESET frame itself is mode-independent.
	writer.SetResp(2)
	writer.SetPendingResp(2)
	writer.WriteStatus("RESET")
	return nil
}
