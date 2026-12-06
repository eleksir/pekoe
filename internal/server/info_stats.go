// @tag info
package server

import (
	"strconv"
)

// infoStatsSection renders the INFO # Stats section. Fields marked DS in the
// SPEC derive from live server state; fields marked LIT are declared constants.
//
// The "instantaneous" values are means over the last 16 samples of the 100 ms
// metrics ticker, matching Redis' getInstantaneousMetric (server.c:892-913).
//
// The event-loop counters are burst-based: pekoe has no central idle event loop,
// so one cycle is one read burst that produced at least one command. Every such
// cycle processes clients, so eventloop_cycles and
// eventloop_cycles_with_clients_processing report the same value.
func (s *Server) infoStatsSection() string {
	commands := s.totalCommandsProcessed.Load()
	input := s.totalNetInputBytes.Load()
	output := s.totalNetOutputBytes.Load()
	cycles := s.eventloopCycles.Load()
	durationSum := s.eventloopDurationSum.Load()
	opsPerSec, netInputRate, netOutputRate, cyclesPerSec, durationUsec := s.stats.snapshot()
	inputKbps := float64(netInputRate) / 1024
	outputKbps := float64(netOutputRate) / 1024
	pipelineSum := s.pipelineLengthSum.Load()
	pipelineCnt := s.pipelineLengthCnt.Load()
	avgPipeline := 0.0
	if pipelineCnt > 0 {
		avgPipeline = float64(pipelineSum) / float64(pipelineCnt)
	}

	return "# Stats\r\n" +
		"total_connections_received:" + strconv.FormatInt(s.totalConnectionsReceived.Load(), 10) + "\r\n" +
		"total_commands_processed:" + strconv.FormatInt(commands, 10) + "\r\n" +
		"instantaneous_ops_per_sec:" + strconv.FormatInt(opsPerSec, 10) + "\r\n" +
		"total_net_input_bytes:" + strconv.FormatInt(input, 10) + "\r\n" +
		"total_net_output_bytes:" + strconv.FormatInt(output, 10) + "\r\n" +
		"total_net_repl_input_bytes:0\r\n" +
		"total_net_repl_output_bytes:0\r\n" +
		"instantaneous_input_kbps:" + strconv.FormatFloat(inputKbps, 'f', 2, 64) + "\r\n" +
		"instantaneous_output_kbps:" + strconv.FormatFloat(outputKbps, 'f', 2, 64) + "\r\n" +
		"instantaneous_input_repl_kbps:0.00\r\n" +
		"instantaneous_output_repl_kbps:0.00\r\n" +
		"rejected_connections:" + strconv.FormatInt(s.rejectedConnections.Load(), 10) + "\r\n" +
		"sync_full:0\r\n" +
		"sync_partial_ok:0\r\n" +
		"sync_partial_err:0\r\n" +
		"expired_subkeys:0\r\n" +
		"expired_subkeys_active:0\r\n" +
		"expired_keys:0\r\n" +
		"expired_keys_active:0\r\n" +
		"expired_stale_perc:0.00\r\n" +
		"expired_time_cap_reached_count:0\r\n" +
		"expire_cycle_cpu_milliseconds:0\r\n" +
		"evicted_keys:0\r\n" +
		"evicted_clients:0\r\n" +
		"evicted_scripts:0\r\n" +
		"total_eviction_exceeded_time:0\r\n" +
		"current_eviction_exceeded_time:0\r\n" +
		"keyspace_hits:0\r\n" +
		"keyspace_misses:0\r\n" +
		"pubsub_channels:" + strconv.Itoa(s.hub.TotalChannels()) + "\r\n" +
		"pubsub_patterns:" + strconv.Itoa(s.hub.PatternCount()) + "\r\n" +
		"pubsubshard_channels:0\r\n" +
		"latest_fork_usec:0\r\n" +
		"total_forks:0\r\n" +
		"migrate_cached_sockets:0\r\n" +
		"slave_expires_tracked_keys:0\r\n" +
		"active_defrag_hits:0\r\n" +
		"active_defrag_misses:0\r\n" +
		"active_defrag_key_hits:0\r\n" +
		"active_defrag_key_misses:0\r\n" +
		"total_active_defrag_time:0\r\n" +
		"current_active_defrag_time:0\r\n" +
		"tracking_total_keys:0\r\n" +
		"tracking_total_items:0\r\n" +
		"tracking_total_prefixes:" + strconv.Itoa(s.trackingPrefixCount()) + "\r\n" +
		"unexpected_error_replies:" + strconv.FormatInt(s.unexpectedErrorReplies.Load(), 10) + "\r\n" +
		"total_error_replies:" + strconv.FormatInt(s.totalErrorReplies.Load(), 10) + "\r\n" +
		"dump_payload_sanitizations:0\r\n" +
		"total_reads_processed:" + strconv.FormatInt(s.totalReadsProcessed.Load(), 10) + "\r\n" +
		"total_writes_processed:" + strconv.FormatInt(s.totalWritesProcessed.Load(), 10) + "\r\n" +
		"io_threaded_reads_processed:0\r\n" +
		"io_threaded_writes_processed:0\r\n" +
		"io_threaded_total_prefetch_batches:0\r\n" +
		"io_threaded_total_prefetch_entries:0\r\n" +
		"client_query_buffer_limit_disconnections:" + strconv.FormatInt(s.queryBufferLimitDisconnect.Load(), 10) + "\r\n" +
		"client_output_buffer_limit_disconnections:" + strconv.FormatInt(s.outbufLimitDisconnect.Load(), 10) + "\r\n" +
		"reply_buffer_shrinks:" + strconv.FormatInt(s.replyBufferShrinks.Load(), 10) + "\r\n" +
		"reply_buffer_expands:" + strconv.FormatInt(s.replyBufferExpands.Load(), 10) + "\r\n" +
		"eventloop_cycles:" + strconv.FormatInt(cycles, 10) + "\r\n" +
		"eventloop_duration_sum:" + strconv.FormatInt(durationSum, 10) + "\r\n" +
		"eventloop_duration_cmd_sum:" + strconv.FormatInt(s.eventloopDurationCmdSum.Load(), 10) + "\r\n" +
		"instantaneous_eventloop_cycles_per_sec:" + strconv.FormatInt(cyclesPerSec, 10) + "\r\n" +
		"instantaneous_eventloop_duration_usec:" + strconv.FormatInt(durationUsec, 10) + "\r\n" +
		"eventloop_cycles_with_clients_processing:" + strconv.FormatInt(cycles, 10) + "\r\n" +
		"total_client_processing_events:" + strconv.FormatInt(s.totalClientProcessingEvents.Load(), 10) + "\r\n" +
		"avg_pipeline_length_sum:" + strconv.FormatInt(pipelineSum, 10) + "\r\n" +
		"avg_pipeline_length_cnt:" + strconv.FormatInt(pipelineCnt, 10) + "\r\n" +
		"avg_pipeline_length:" + strconv.FormatFloat(avgPipeline, 'f', 2, 64) + "\r\n" +
		"slowlog_commands_count:0\r\n" +
		"slowlog_commands_time_ms_max:0.00\r\n" +
		"slowlog_commands_time_ms_sum:0.00\r\n" +
		"hash_templates:0\r\n" +
		"hash_template_keys:0\r\n" +
		"acl_access_denied_auth:0\r\n" +
		"acl_access_denied_cmd:0\r\n" +
		"acl_access_denied_key:0\r\n" +
		"acl_access_denied_channel:0\r\n" +
		"acl_access_denied_tls_cert:0\r\n\r\n"
}

// trackingPrefixCount returns the number of distinct tracking prefixes across
// all connected clients. The SPEC asks for distinct prefixes, so a prefix
// registered by two clients counts once.
func (s *Server) trackingPrefixCount() int {
	seen := make(map[string]struct{})
	for _, c := range s.hub.GetAllClients() {
		for _, p := range c.Tracking().Prefixes {
			seen[p] = struct{}{}
		}
	}
	return len(seen)
}
