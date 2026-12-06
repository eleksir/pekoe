// @tag info
package server

import (
	"strconv"
	"time"
)

// recentActiveWindow bounds the "recent" window for INFO active_clients
// (DS: Redis tracks currently-executing clients; pekoe approximates with
// recent activity).
const recentActiveWindow = 10 * time.Second

// infoClientsSection renders INFO # Clients. active_clients counts clients
// active in the recent window; the two client_recent_max_* fields are the
// largest per-client input and output figures. C samples the same pair into the
// recent-peak ring (server.c:1038-1051) and reports the ring maximum
// (server.c:1189-1197); pekoe aggregates the live per-client values at render
// time because it keeps no cron ring.
func (s *Server) infoClientsSection() string {
	pubsubClients, trackingClients, blockedClients := 0, 0, 0
	activeClients, maxInput, maxOutput := 0, 0, 0
	now := time.Now()
	for _, c := range s.hub.GetAllClients() {
		if c.IsPubsub() {
			pubsubClients++
		}
		if c.Tracking().Enabled {
			trackingClients++
		}
		if c.Blocked() {
			blockedClients++
		}
		if now.Sub(c.LastActive()) <= recentActiveWindow {
			activeClients++
		}
		if p := c.InputMemory(); p > maxInput {
			maxInput = p
		}
		if p := c.PendingOutput(); p > maxOutput {
			maxOutput = p
		}
	}
	return "# Clients\r\n" +
		"connected_clients:" + strconv.Itoa(s.hub.ClientCount()) + "\r\n" +
		"cluster_connections:0\r\n" +
		"maxclients:" + strconv.Itoa(s.maxClients) + "\r\n" +
		"client_recent_max_input_buffer:" + strconv.Itoa(maxInput) + "\r\n" +
		"client_recent_max_output_buffer:" + strconv.Itoa(maxOutput) + "\r\n" +
		"blocked_clients:" + strconv.Itoa(blockedClients) + "\r\n" +
		"tracking_clients:" + strconv.Itoa(trackingClients) + "\r\n" +
		"pubsub_clients:" + strconv.Itoa(pubsubClients) + "\r\n" +
		"watching_clients:0\r\n" +
		"clients_in_timeout_table:0\r\n" +
		"active_clients:" + strconv.Itoa(activeClients) + "\r\n" +
		"total_watched_keys:0\r\n" +
		"total_blocking_keys:0\r\n" +
		"total_blocking_keys_on_nokey:0\r\n" +
		"\r\n"
}
