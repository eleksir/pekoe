// @tag server
// @tag info
package server

import (
	"hash/crc64"
	"os"
	"runtime"
	"strconv"
	"strings"
	"time"
)

// redisBuildID derives the INFO redis_build_id value: lowercase hex of the
// crc64 of the build version string (release.c:41-48 reports the same shape
// over the Redis build id). Version is set via -ldflags before init, so the
// checksum reflects the real build.
var redisBuildID = strconv.FormatUint(
	crc64.Checksum([]byte(Version), crc64.MakeTable(crc64.ECMA)), 16)

// infoDefaultSections is the default section list.
var infoDefaultSections = []string{
	"server", "clients", "memory", "persistence", "stats", "replication", "threads",
	"cpu", "hotkeys", "module_list", "errorstats", "cluster", "keyspace", "keysizes",
}

// infoEmissionOrder is the fixed code order from genRedisInfoString.
var infoEmissionOrder = []string{
	"server", "clients", "memory", "persistence", "threads", "stats", "replication",
	"cpu", "hotkeys", "module_list", "commandstats", "errorstats", "latencystats",
	"cluster", "keyspace", "keysizes", "debug",
}

// buildInfo implements INFO [section ...] section selection and emission order.
func (s *Server) buildInfo(args [][]byte) string {
	selected, all := selectInfoSections(args)

	var b strings.Builder
	first := true
	for _, name := range infoEmissionOrder {
		if !infoSectionSelected(name, selected, all) {
			continue
		}
		body := s.infoSection(name)
		if body == "" {
			continue
		}
		// C prepends the separating CRLF before every section after the
		// first (server.c:6416): one blank line between sections, none at
		// the end. Each section renders its own trailing CRLF after the
		// last field, so trim that one blank-line copy here.
		if !first {
			b.WriteString("\r\n")
		}
		b.WriteString(strings.TrimSuffix(body, "\r\n"))
		first = false
	}
	return b.String()
}

// selectInfoSections maps the requested INFO sections to a selected set. all
// reports ALL/EVERYTHING, which selects every section except debug.
func selectInfoSections(args [][]byte) (selected map[string]bool, all bool) {
	selected = make(map[string]bool)
	if len(args) == 0 {
		markSections(selected, infoDefaultSections)
	}
	for _, raw := range args {
		switch name := token(raw); name {
		case "default":
			markSections(selected, infoDefaultSections)
		case "all", "everything":
			all = true
		case "modules":
			// `modules` is an accepted alias for `module_list` (server.c:7007).
			selected["module_list"] = true
		default:
			selected[name] = true
		}
	}
	return selected, all
}

// infoSectionSelected reports whether name belongs in the reply. DEBUG is only
// emitted when it is named explicitly, never by ALL/EVERYTHING
// (server.c:6385-6420).
func infoSectionSelected(name string, selected map[string]bool, all bool) bool {
	if name == "debug" {
		return selected["debug"]
	}
	return all || selected[name]
}

// markSections adds every name to the selected set.
func markSections(selected map[string]bool, names []string) {
	for _, name := range names {
		selected[name] = true
	}
}

// infoSectionBuilders maps a section name to its live renderer: a section that
// reads server, client or memory state at render time.
var infoSectionBuilders = map[string]func(*Server) string{
	"server":       (*Server).infoServerSection,
	"clients":      (*Server).infoClientsSection,
	"memory":       (*Server).infoMemorySection,
	"persistence":  (*Server).infoPersistenceSection,
	"threads":      (*Server).infoThreadsSection,
	"stats":        (*Server).infoStatsSection,
	"replication":  (*Server).infoReplicationSection,
	"cpu":          (*Server).cpuSection,
	"commandstats": (*Server).commandStatsSection,
	"errorstats":   (*Server).errorStatsSection,
	"latencystats": (*Server).latencyStatsSection,
}

// infoStaticSections holds the sections whose body is a fixed string: pekoe has
// no subsystem behind them, so the fields are the documented constants.
var infoStaticSections = map[string]string{
	"hotkeys":     "# Hotkeys\r\n\r\n",
	"module_list": "# Modules\r\n\r\n",
	"cluster":     "# Cluster\r\ncluster_enabled:0\r\n\r\n",
	"keyspace":    "# Keyspace\r\n\r\n",
	"keysizes":    "# Keysizes\r\n\r\n",
	"debug": "# Debug\r\n" +
		"eventloop_duration_aof_sum:0\r\n" +
		"eventloop_duration_cron_sum:0\r\n" +
		"eventloop_duration_max:0\r\n" +
		"eventloop_cmd_per_cycle_max:0\r\n" +
		"allocator_allocated_lua:0\r\n" +
		"allocator_active_lua:0\r\n" +
		"allocator_resident_lua:0\r\n" +
		"allocator_frag_bytes_lua:0\r\n\r\n",
}

// infoSection renders one INFO section, or "" for an unknown name.
func (s *Server) infoSection(name string) string {
	if build, ok := infoSectionBuilders[name]; ok {
		return build(s)
	}
	return infoStaticSections[name]
}

// infoServerSection renders the INFO # Server section. One listener<j> line is
// emitted per configured listener (C emits one per listener, connection.c:191-208).
func (s *Server) infoServerSection() string {
	uptime := int(time.Since(s.startTime).Seconds())
	eff := s.cfg.EffectiveListeners()
	tcpPort := 0
	if len(eff) > 0 {
		tcpPort = eff[0].Port
	}
	var listeners strings.Builder
	for i, l := range eff {
		listeners.WriteString("listener" + strconv.Itoa(i) + ":name=tcp,bind=" + l.Bind + ",port=" + strconv.Itoa(l.Port) + "\r\n")
	}
	return "# Server\r\n" +
		"redis_version:" + redisCompatVersion + "\r\n" +
		"redis_git_sha1:" + GitSHA1 + "\r\n" +
		"redis_git_dirty:" + GitDirty + "\r\n" +
		"redis_build_id:" + redisBuildID + "\r\n" +
		"redis_mode:standalone\r\n" +
		"os:" + osName() + "\r\n" +
		"arch_bits:64\r\n" +
		"monotonic_clock:POSIX clock_gettime\r\n" +
		"multiplexing_api:" + multiplexingAPI() + "\r\n" +
		// Go's sync/atomic lowers to compiler builtins with the C11
		// sequentially-consistent model, so the atomicvar_api name matches
		// the C11-builtin build (atomicvar.h:124).
		"atomicvar_api:c11-builtin\r\n" +
		// ENV: the real compiler identity; for a Go build that is the
		// runtime version string, not a gcc release.
		"gcc_version:" + runtime.Version() + "\r\n" +
		"process_id:" + strconv.Itoa(os.Getpid()) + "\r\n" +
		"process_supervised:no\r\n" +
		"run_id:" + s.runID + "\r\n" +
		"tcp_port:" + strconv.Itoa(tcpPort) + "\r\n" +
		"server_time_usec:" + strconv.FormatInt(time.Now().UnixMicro(), 10) + "\r\n" +
		"uptime_in_seconds:" + strconv.Itoa(uptime) + "\r\n" +
		"uptime_in_days:" + strconv.Itoa(uptime/(3600*24)) + "\r\n" +
		"hz:10\r\n" +
		"configured_hz:10\r\n" +
		"lru_clock:0\r\n" +
		"executable:" + os.Args[0] + "\r\n" +
		"config_file:" + s.cfg.Path + "\r\n" +
		"io_threads_active:0\r\n" +
		listeners.String() +
		"\r\n"
}

// infoThreadsSection renders the INFO # Threads section. pekoe has no dedicated
// I/O threads: io_thread_0 aggregates the whole server.
func (s *Server) infoThreadsSection() string {
	return "# Threads\r\nio_thread_0:clients=" + strconv.Itoa(s.hub.ClientCount()) + ",reads=" +
		strconv.FormatInt(s.totalReadsProcessed.Load(), 10) + ",writes=" +
		strconv.FormatInt(s.totalWritesProcessed.Load(), 10) + "\r\n\r\n"
}

// infoReplicationSection renders the INFO # Replication section. pekoe has no
// replication: the master role is reported with no replicas.
func (s *Server) infoReplicationSection() string {
	return "# Replication\r\nrole:master\r\nconnected_slaves:0\r\n" +
		"master_failover_state:no-failover\r\n" +
		"master_replid:" + s.runID + "\r\n" +
		"master_replid2:0000000000000000000000000000000000000000\r\n" +
		"master_repl_offset:0\r\nsecond_repl_offset:-1\r\n" +
		"repl_backlog_active:0\r\nrepl_backlog_size:1048576\r\n" +
		"repl_backlog_first_byte_offset:0\r\nrepl_backlog_histlen:0\r\n\r\n"
}
