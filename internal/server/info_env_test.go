// @tag server
// @tag info
// @tag test
package server

import (
	"runtime"
	"strconv"
	"strings"
	"testing"
)

// TestServerEnvBuildID pins redis_build_id: a lowercase-hex crc64 of the build
// version string, stable across INFO calls (release.c:41-48 shape).
func TestServerEnvBuildID(t *testing.T) {
	srv, _ := newRealHubServer(t)
	section := srv.infoSection("server")

	id, ok := infoField(section, "redis_build_id")
	if !ok {
		t.Fatal("server section missing redis_build_id")
	}
	if _, err := strconv.ParseUint(id, 16, 64); err != nil {
		t.Fatalf("redis_build_id = %q, want lowercase hex", id)
	}
	if strings.ToLower(id) != id {
		t.Fatalf("redis_build_id = %q, want lowercase", id)
	}
	again, _ := infoField(srv.infoSection("server"), "redis_build_id")
	if again != id {
		t.Fatalf("redis_build_id not stable: %q vs %q", id, again)
	}
}

// TestServerEnvCompiler pins gcc_version: it identifies the actual compiler,
// which for a Go build is the runtime version string.
func TestServerEnvCompiler(t *testing.T) {
	srv, _ := newRealHubServer(t)
	section := srv.infoSection("server")

	got, ok := infoField(section, "gcc_version")
	if !ok {
		t.Fatal("server section missing gcc_version")
	}
	if got != runtime.Version() {
		t.Fatalf("gcc_version = %q, want the real compiler identity %q", got, runtime.Version())
	}
}

// TestServerEnvMultiplexingAPI pins multiplexing_api to the netpoller backend
// name: epoll on Linux, kqueue on BSD/macOS, select elsewhere.
func TestServerEnvMultiplexingAPI(t *testing.T) {
	srv, _ := newRealHubServer(t)
	section := srv.infoSection("server")

	got, ok := infoField(section, "multiplexing_api")
	if !ok {
		t.Fatal("server section missing multiplexing_api")
	}
	want := map[string]string{
		"linux":  "epoll",
		"darwin": "kqueue",
	}[runtime.GOOS]
	if want == "" {
		want = "select"
	}
	if got != want {
		t.Fatalf("multiplexing_api = %q, want %q on %s", got, want, runtime.GOOS)
	}
}

// TestServerEnvAtomicvar pins atomicvar_api to the Go compiler-builtin
// atomics, reported with the C11-builtin name they mirror.
func TestServerEnvAtomicvar(t *testing.T) {
	srv, _ := newRealHubServer(t)
	section := srv.infoSection("server")

	got, ok := infoField(section, "atomicvar_api")
	if !ok {
		t.Fatal("server section missing atomicvar_api")
	}
	if got != "c11-builtin" {
		t.Fatalf("atomicvar_api = %q, want \"c11-builtin\"", got)
	}
}

// TestServerEnvConfigFile pins config_file: the resolved config path when one
// was loaded, empty otherwise.
func TestServerEnvConfigFile(t *testing.T) {
	srv, _ := newRealHubServer(t)
	section := srv.infoSection("server")

	got, ok := infoField(section, "config_file")
	if !ok {
		t.Fatal("server section missing config_file")
	}
	if got != "" {
		t.Fatalf("config_file = %q with no config loaded, want empty", got)
	}

	srv.cfg.Path = "/etc/pekoe/pekoe.json"
	got, _ = infoField(srv.infoSection("server"), "config_file")
	if got != "/etc/pekoe/pekoe.json" {
		t.Fatalf("config_file = %q, want the resolved config path", got)
	}
}

// TestCPUMainThreadLines pins the platform-conditional CPU lines: the two
// used_cpu_*_main_thread fields are present only where RUSAGE_THREAD exists
// (Linux); elsewhere the section has exactly the four base lines.
func TestCPUMainThreadLines(t *testing.T) {
	srv, _ := newRealHubServer(t)
	section := srv.infoSection("cpu")

	count := strings.Count(section, "used_cpu_sys_main_thread:") +
		strings.Count(section, "used_cpu_user_main_thread:")
	if runtime.GOOS == "linux" {
		if count != 2 {
			t.Fatalf("cpu section has %d main-thread lines on Linux, want 2:\n%s", count, section)
		}
		return
	}
	if count != 0 {
		t.Fatalf("cpu section has %d main-thread lines on %s, want none:\n%s", count, runtime.GOOS, section)
	}
}

// TestServerEnvGitIdentity pins redis_git_sha1/redis_git_dirty to the
// build-time variables: the INFO fields read them, and the defaults are the
// no-git shape (server.c:6426-6427; the Makefile injects the real values).
func TestServerEnvGitIdentity(t *testing.T) {
	srv, _ := newRealHubServer(t)
	oldSHA, oldDirty := GitSHA1, GitDirty
	defer func() { GitSHA1, GitDirty = oldSHA, oldDirty }()

	if GitSHA1 == "" || GitDirty == "" {
		t.Fatalf("build identity defaults are empty: sha=%q dirty=%q", GitSHA1, GitDirty)
	}
	section := srv.infoSection("server")
	if got, _ := infoField(section, "redis_git_sha1"); got != GitSHA1 {
		t.Fatalf("redis_git_sha1 = %q, want %q", got, GitSHA1)
	}
	if got, _ := infoField(section, "redis_git_dirty"); got != GitDirty {
		t.Fatalf("redis_git_dirty = %q, want %q", got, GitDirty)
	}

	GitSHA1, GitDirty = "0123abcd", "1"
	section = srv.infoSection("server")
	if got, _ := infoField(section, "redis_git_sha1"); got != "0123abcd" {
		t.Fatalf("redis_git_sha1 after injection = %q", got)
	}
	if got, _ := infoField(section, "redis_git_dirty"); got != "1" {
		t.Fatalf("redis_git_dirty after injection = %q", got)
	}
}
