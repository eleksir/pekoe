// @tag server
// @tag info
// @tag test
package server

import (
	"os"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"testing"
)

// hexPattern matches a 40-char lowercase-hex run_id / 16-char build id.
var hexPattern = regexp.MustCompile("^[0-9a-f]+$")

// TestInfoServerSectionExact pins the # Server section field-for-field: names,
// order, and the exact literal values (T3). Live fields are checked against
// their independent sources instead of the emitter.
//
// nolint: cyclop
func TestInfoServerSectionExact(t *testing.T) {
	srv, _ := newRealHubServer(t)
	section := srv.infoSection("server")

	lines := strings.Split(strings.TrimSuffix(section, "\r\n\r\n"), "\r\n")
	if lines[0] != "# Server" {
		t.Fatalf("server header = %q", lines[0])
	}
	body := lines[1:]

	// Names and order, per info.md § Server.
	wantNames := []string{
		"redis_version", "redis_git_sha1", "redis_git_dirty", "redis_build_id",
		"redis_mode", "os", "arch_bits", "monotonic_clock", "multiplexing_api",
		"atomicvar_api", "gcc_version", "process_id", "process_supervised",
		"run_id", "tcp_port", "server_time_usec", "uptime_in_seconds",
		"uptime_in_days", "hz", "configured_hz", "lru_clock", "executable",
		"config_file", "io_threads_active", "listener0",
	}
	if len(body) != len(wantNames) {
		t.Fatalf("server section has %d fields, want %d:\n%s", len(body), len(wantNames), section)
	}
	for i, want := range wantNames {
		name, _, ok := strings.Cut(body[i], ":")
		if !ok || name != want {
			t.Fatalf("server field %d = %q, want %q:", i, body[i], want)
		}
	}

	// Literal fields and independently-derived live fields. Fields whose
	// emitter is their own reference (os, multiplexing_api, gcc_version,
	// build_id) are covered by the platform-specific shape assertions.
	checks := map[string]func(t *testing.T, v string){
		"redis_version": func(t *testing.T, v string) {
			t.Helper()
			if v != redisCompatVersion {
				t.Fatalf("redis_version = %q", v)
			}
		},
		"redis_git_sha1": func(t *testing.T, v string) {
			t.Helper()
			if v != "00000000" {
				t.Fatalf("redis_git_sha1 = %q (no git build info)", v)
			}
		},
		"redis_git_dirty": func(t *testing.T, v string) {
			t.Helper()
			if v != "0" {
				t.Fatalf("redis_git_dirty = %q", v)
			}
		},
		"redis_build_id": func(t *testing.T, v string) {
			t.Helper()
			if !hexPattern.MatchString(v) {
				t.Fatalf("redis_build_id = %q, want lowercase hex", v)
			}
		},
		"os": func(t *testing.T, v string) {
			t.Helper()
			if len(strings.Fields(v)) != 3 {
				t.Fatalf("os = %q, want 3 uname tokens", v)
			}
		},
		"arch_bits": func(t *testing.T, v string) {
			t.Helper()
			if v != "64" {
				t.Fatalf("arch_bits = %q", v)
			}
		},
		"monotonic_clock": func(t *testing.T, v string) {
			t.Helper()
			if v != "POSIX clock_gettime" {
				t.Fatalf("monotonic_clock = %q", v)
			}
		},
		"atomicvar_api": func(t *testing.T, v string) {
			t.Helper()
			if v != "c11-builtin" {
				t.Fatalf("atomicvar_api = %q", v)
			}
		},
		"gcc_version": func(t *testing.T, v string) {
			t.Helper()
			if v != runtime.Version() {
				t.Fatalf("gcc_version = %q, want %q", v, runtime.Version())
			}
		},
		"process_id": func(t *testing.T, v string) {
			t.Helper()
			if v != strconv.Itoa(os.Getpid()) {
				t.Fatalf("process_id = %q, want %d", v, os.Getpid())
			}
		},
		"run_id": func(t *testing.T, v string) {
			t.Helper()
			if !hexPattern.MatchString(v) || len(v) != 40 {
				t.Fatalf("run_id = %q, want 40 lowercase hex chars", v)
			}
		},
		"tcp_port": func(t *testing.T, v string) {
			t.Helper()
			if v != strconv.Itoa(srv.cfg.Port) {
				t.Fatalf("tcp_port = %q", v)
			}
		},
		"server_time_usec": func(t *testing.T, v string) {
			t.Helper()
			if v == "" {
				t.Fatal("server_time_usec empty")
			}
		},
		"uptime_in_seconds": func(t *testing.T, v string) {
			t.Helper()
			if v != "0" {
				t.Fatalf("uptime_in_seconds = %q for a fresh server", v)
			}
		},
		"executable": func(t *testing.T, v string) {
			t.Helper()
			if v != os.Args[0] {
				t.Fatalf("executable = %q, want os.Args[0]", v)
			}
		},
		"config_file": func(t *testing.T, v string) {
			t.Helper()
			if v != srv.cfg.Path {
				t.Fatalf("config_file = %q, want %q", v, srv.cfg.Path)
			}
		},
	}
	for _, line := range body {
		name, value, _ := strings.Cut(line, ":")
		if check := checks[name]; check != nil {
			check(t, value)
		}
	}
	for _, lit := range []string{"process_supervised:no", "hz:10", "configured_hz:10", "lru_clock:0", "io_threads_active:0"} {
		if !strings.Contains(section, lit+"\r\n") {
			t.Fatalf("server section missing %s:\n%s", lit, section)
		}
	}
}

// TestInfoClientsSectionExact pins the # Clients section exactly for an empty
// hub: every field name in SPEC order with its deterministic value (T3).
func TestInfoClientsSectionExact(t *testing.T) {
	srv, _ := newRealHubServer(t)
	section := srv.infoSection("clients")

	lines := strings.Split(strings.TrimSuffix(section, "\r\n\r\n"), "\r\n")
	if lines[0] != "# Clients" {
		t.Fatalf("clients header = %q", lines[0])
	}
	want := []string{
		"connected_clients:0",
		"cluster_connections:0",
		"maxclients:" + strconv.Itoa(srv.maxClients),
		"client_recent_max_input_buffer:0",
		"client_recent_max_output_buffer:0",
		"blocked_clients:0",
		"tracking_clients:0",
		"pubsub_clients:0",
		"watching_clients:0",
		"clients_in_timeout_table:0",
		"active_clients:0",
		"total_watched_keys:0",
		"total_blocking_keys:0",
		"total_blocking_keys_on_nokey:0",
	}
	body := lines[1:]
	if len(body) != len(want) {
		t.Fatalf("clients section has %d fields, want %d:\n%s", len(body), len(want), section)
	}
	for i := range want {
		if body[i] != want[i] {
			t.Fatalf("clients field %d = %q, want %q", i, body[i], want[i])
		}
	}
}
