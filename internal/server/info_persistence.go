// @tag info
package server

import "strconv"

// infoPersistenceSection renders the INFO # Persistence section. Pekoe performs
// no RDB or AOF persistence and runs no forked children, so fields mirror what
// Redis reports when persistence is idle. Redis treats the DB as saved at
// startup (`server.lastsave = time(NULL)`) and leaves the last fork durations at
// -1 until a save/rewrite runs (server.c:3145,3147,2453).
//
// The SPEC lists two groups that are absent in this state and are therefore
// omitted: the aof_current_size/aof_base_size group only appears when
// aof_enabled is 1, and loading_start_time only while a load is in progress.
func (s *Server) infoPersistenceSection() string {
	return "# Persistence\r\n" +
		"loading:0\r\n" +
		"async_loading:0\r\n" +
		"current_cow_peak:0\r\n" +
		"current_cow_size:0\r\n" +
		"current_cow_size_age:0\r\n" +
		"current_fork_perc:0.00\r\n" +
		"current_save_keys_processed:0\r\n" +
		"current_save_keys_total:0\r\n" +
		"rdb_changes_since_last_save:0\r\n" +
		"rdb_bgsave_in_progress:0\r\n" +
		"rdb_last_save_time:" + strconv.FormatInt(s.startTime.Unix(), 10) + "\r\n" +
		"rdb_last_bgsave_status:ok\r\n" +
		"rdb_last_bgsave_time_sec:-1\r\n" +
		"rdb_current_bgsave_time_sec:-1\r\n" +
		"rdb_saves:0\r\n" +
		"rdb_saves_consecutive_failures:0\r\n" +
		"rdb_last_cow_size:0\r\n" +
		"rdb_last_load_keys_expired:0\r\n" +
		"rdb_last_load_keys_loaded:0\r\n" +
		"aof_enabled:0\r\n" +
		"aof_rewrite_in_progress:0\r\n" +
		"aof_rewrite_scheduled:0\r\n" +
		"aof_last_rewrite_time_sec:-1\r\n" +
		"aof_current_rewrite_time_sec:-1\r\n" +
		"aof_last_bgrewrite_status:ok\r\n" +
		"aof_rewrites:0\r\n" +
		"aof_rewrites_consecutive_failures:0\r\n" +
		"aof_last_write_status:ok\r\n" +
		"aof_last_cow_size:0\r\n" +
		"backup_in_progress:0\r\n" +
		"module_fork_in_progress:0\r\n" +
		"module_fork_last_cow_size:0\r\n\r\n"
}
