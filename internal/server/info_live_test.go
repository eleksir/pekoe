// @tag server
// @tag info
package server

import (
	"strconv"
	"strings"
	"testing"
)

// infoField returns the value of a "field:value" line inside an INFO section.
func infoField(section, field string) (string, bool) {
	prefix := field + ":"
	for _, line := range strings.Split(section, "\r\n") {
		if strings.HasPrefix(line, prefix) {
			return strings.TrimPrefix(line, prefix), true
		}
	}
	return "", false
}

func TestHumanBytes(t *testing.T) {
	tests := []struct {
		name string
		n    uint64
		want string
	}{
		{"zero", 0, "0B"},
		{"one", 1, "1B"},
		{"just below 1K", 1023, "1023B"},
		{"1K", 1024, "1.00K"},
		{"1.5K", 1536, "1.50K"},
		{"1M", 1024 * 1024, "1.00M"},
		{"1G", 1024 * 1024 * 1024, "1.00G"},
		{"1T", 1024 * 1024 * 1024 * 1024, "1.00T"},
		{"1P", 1024 * 1024 * 1024 * 1024 * 1024, "1.00P"},
		{"beyond P falls back to bytes", 1024 * 1024 * 1024 * 1024 * 1024 * 1024, "1152921504606846976B"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := humanBytes(tt.n); got != tt.want {
				t.Fatalf("humanBytes(%d) = %q, want %q", tt.n, got, tt.want)
			}
		})
	}
}

// nolint: cyclop
func TestInfoMemoryLive(t *testing.T) {
	srv, _ := newRealHubServer(t)
	section := srv.infoSection("memory")
	if !strings.HasPrefix(section, "# Memory\r\n") {
		t.Fatalf("memory section header = %q", section)
	}
	used, ok := infoField(section, "used_memory")
	if !ok {
		t.Fatalf("memory section missing used_memory: %q", section)
	}
	usedN, err := strconv.ParseUint(used, 10, 64)
	if err != nil {
		t.Fatalf("used_memory = %q: %v", used, err)
	}
	if usedN == 0 {
		t.Fatalf("used_memory should be live and non-zero, got %q", used)
	}
	human, ok := infoField(section, "used_memory_human")
	if !ok || human == "" {
		t.Fatalf("used_memory_human = %q, ok=%v", human, ok)
	}
	if !strings.HasSuffix(human, "B") && !strings.HasSuffix(human, "K") &&
		!strings.HasSuffix(human, "M") && !strings.HasSuffix(human, "G") &&
		!strings.HasSuffix(human, "T") && !strings.HasSuffix(human, "P") {
		t.Fatalf("used_memory_human = %q, want Redis bytesToHuman suffix", human)
	}
	peak, ok := infoField(section, "used_memory_peak")
	if !ok {
		t.Fatalf("memory section missing used_memory_peak: %q", section)
	}
	peakN, err := strconv.ParseUint(peak, 10, 64)
	if err != nil {
		t.Fatalf("used_memory_peak = %q: %v", peak, err)
	}
	if peakN < usedN {
		t.Fatalf("used_memory_peak = %d < used_memory = %d", peakN, usedN)
	}
	frag, ok := infoField(section, "mem_fragmentation_ratio")
	if !ok {
		t.Fatalf("memory section missing mem_fragmentation_ratio: %q", section)
	}
	if _, err := strconv.ParseFloat(frag, 64); err != nil {
		t.Fatalf("mem_fragmentation_ratio = %q: %v", frag, err)
	}
	if !strings.Contains(section, "maxmemory_policy:noeviction") {
		t.Fatalf("memory section missing maxmemory_policy: %q", section)
	}
}

func TestInfoStatsLive(t *testing.T) {
	srv, _ := newRealHubServer(t)
	srv.totalConnectionsReceived.Store(7)
	srv.totalCommandsProcessed.Store(11)
	srv.totalNetInputBytes.Store(4096)
	srv.totalNetOutputBytes.Store(2048)
	srv.rejectedConnections.Store(2)
	srv.outbufLimitDisconnect.Store(3)

	section := srv.infoSection("stats")
	checks := map[string]string{
		"total_connections_received":                "7",
		"total_commands_processed":                  "11",
		"total_net_input_bytes":                     "4096",
		"total_net_output_bytes":                    "2048",
		"rejected_connections":                      "2",
		"client_output_buffer_limit_disconnections": "3",
	}
	for field, want := range checks {
		got, ok := infoField(section, field)
		if !ok {
			t.Fatalf("stats section missing %s: %q", field, section)
		}
		if got != want {
			t.Fatalf("%s = %q, want %q", field, got, want)
		}
	}
	for _, field := range []string{"instantaneous_ops_per_sec", "instantaneous_input_kbps", "instantaneous_output_kbps"} {
		got, ok := infoField(section, field)
		if !ok {
			t.Fatalf("stats section missing %s: %q", field, section)
		}
		if _, err := strconv.ParseFloat(got, 64); err != nil {
			t.Fatalf("%s = %q: %v", field, got, err)
		}
	}
}

func TestInfoCPULive(t *testing.T) {
	srv, _ := newRealHubServer(t)
	section := srv.infoSection("cpu")
	if !strings.HasPrefix(section, "# CPU\r\n") {
		t.Fatalf("cpu section header = %q", section)
	}
	for _, field := range []string{"used_cpu_sys", "used_cpu_user", "used_cpu_sys_children", "used_cpu_user_children"} {
		got, ok := infoField(section, field)
		if !ok {
			t.Fatalf("cpu section missing %s: %q", field, section)
		}
		if _, err := strconv.ParseFloat(got, 64); err != nil {
			t.Fatalf("%s = %q: %v", field, got, err)
		}
	}
}

// TestInfoPersistenceSection pins the SPEC field table and its order. Every
// field is a constant in this state, so the expected values are exact.
func TestInfoPersistenceSection(t *testing.T) {
	srv, _ := newRealHubServer(t)
	section := srv.infoSection("persistence")
	if !strings.HasPrefix(section, "# Persistence\r\n") {
		t.Fatalf("persistence section header = %q", section)
	}
	want := []string{
		"loading:0",
		"async_loading:0",
		"current_cow_peak:0",
		"current_cow_size:0",
		"current_cow_size_age:0",
		"current_fork_perc:0.00",
		"current_save_keys_processed:0",
		"current_save_keys_total:0",
		"rdb_changes_since_last_save:0",
		"rdb_bgsave_in_progress:0",
		"rdb_last_save_time:" + strconv.FormatInt(srv.startTime.Unix(), 10),
		"rdb_last_bgsave_status:ok",
		"rdb_last_bgsave_time_sec:-1",
		"rdb_current_bgsave_time_sec:-1",
		"rdb_saves:0",
		"rdb_saves_consecutive_failures:0",
		"rdb_last_cow_size:0",
		"rdb_last_load_keys_expired:0",
		"rdb_last_load_keys_loaded:0",
		"aof_enabled:0",
		"aof_rewrite_in_progress:0",
		"aof_rewrite_scheduled:0",
		"aof_last_rewrite_time_sec:-1",
		"aof_current_rewrite_time_sec:-1",
		"aof_last_bgrewrite_status:ok",
		"aof_rewrites:0",
		"aof_rewrites_consecutive_failures:0",
		"aof_last_write_status:ok",
		"aof_last_cow_size:0",
		"backup_in_progress:0",
		"module_fork_in_progress:0",
		"module_fork_last_cow_size:0",
	}
	lines := strings.Split(strings.TrimSuffix(section, "\r\n\r\n"), "\r\n")
	body := lines[1:]
	if len(body) != len(want) {
		t.Fatalf("persistence section has %d fields, want %d: %q", len(body), len(want), section)
	}
	for i, w := range want {
		if body[i] != w {
			t.Fatalf("persistence field %d = %q, want %q", i, body[i], w)
		}
	}
}

// TestInfoPersistenceOmitsConditionalGroups checks the two SPEC groups that are
// absent when persistence is idle and no load is running.
func TestInfoPersistenceOmitsConditionalGroups(t *testing.T) {
	srv, _ := newRealHubServer(t)
	section := srv.infoSection("persistence")
	for _, field := range []string{"aof_current_size", "aof_base_size", "loading_start_time"} {
		if _, ok := infoField(section, field); ok {
			t.Fatalf("persistence section must omit %s: %q", field, section)
		}
	}
}

// TestInfoStatsSection pins the SPEC field table and its order. Every field the
// SPEC lists for # Stats must be emitted exactly once, in SPEC order.
func TestInfoStatsSection(t *testing.T) {
	srv, _ := newRealHubServer(t)
	section := srv.infoSection("stats")
	if !strings.HasPrefix(section, "# Stats\r\n") {
		t.Fatalf("stats section header = %q", section)
	}
	want := []string{
		"total_connections_received", "total_commands_processed", "instantaneous_ops_per_sec",
		"total_net_input_bytes", "total_net_output_bytes", "total_net_repl_input_bytes",
		"total_net_repl_output_bytes", "instantaneous_input_kbps", "instantaneous_output_kbps",
		"instantaneous_input_repl_kbps", "instantaneous_output_repl_kbps", "rejected_connections",
		"sync_full", "sync_partial_ok", "sync_partial_err", "expired_subkeys",
		"expired_subkeys_active", "expired_keys", "expired_keys_active", "expired_stale_perc",
		"expired_time_cap_reached_count", "expire_cycle_cpu_milliseconds", "evicted_keys",
		"evicted_clients", "evicted_scripts", "total_eviction_exceeded_time",
		"current_eviction_exceeded_time", "keyspace_hits", "keyspace_misses",
		"pubsub_channels", "pubsub_patterns", "pubsubshard_channels", "latest_fork_usec",
		"total_forks", "migrate_cached_sockets", "slave_expires_tracked_keys",
		"active_defrag_hits", "active_defrag_misses", "active_defrag_key_hits",
		"active_defrag_key_misses", "total_active_defrag_time", "current_active_defrag_time",
		"tracking_total_keys", "tracking_total_items", "tracking_total_prefixes",
		"unexpected_error_replies", "total_error_replies", "dump_payload_sanitizations",
		"total_reads_processed", "total_writes_processed", "io_threaded_reads_processed",
		"io_threaded_writes_processed", "io_threaded_total_prefetch_batches",
		"io_threaded_total_prefetch_entries", "client_query_buffer_limit_disconnections",
		"client_output_buffer_limit_disconnections", "reply_buffer_shrinks",
		"reply_buffer_expands", "eventloop_cycles", "eventloop_duration_sum",
		"eventloop_duration_cmd_sum", "instantaneous_eventloop_cycles_per_sec",
		"instantaneous_eventloop_duration_usec", "eventloop_cycles_with_clients_processing",
		"total_client_processing_events", "avg_pipeline_length_sum", "avg_pipeline_length_cnt",
		"avg_pipeline_length", "slowlog_commands_count", "slowlog_commands_time_ms_max",
		"slowlog_commands_time_ms_sum", "hash_templates", "hash_template_keys",
		"acl_access_denied_auth", "acl_access_denied_cmd", "acl_access_denied_key",
		"acl_access_denied_channel", "acl_access_denied_tls_cert",
	}
	lines := strings.Split(strings.TrimSuffix(section, "\r\n\r\n"), "\r\n")
	body := lines[1:]
	if len(body) != len(want) {
		t.Fatalf("stats section has %d fields, want %d", len(body), len(want))
	}
	for i, w := range want {
		field, _, ok := strings.Cut(body[i], ":")
		if !ok {
			t.Fatalf("stats field %d is not a key:value pair: %q", i, body[i])
		}
		if field != w {
			t.Fatalf("stats field %d = %q, want %q", i, field, w)
		}
	}
}
