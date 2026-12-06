// @tag server
// @tag info
//go:build !linux && !darwin

package server

// osName has no uname reader on this platform: emit the three-token shape so
// the field format stays stable (ENV: platform-dependent values).
func osName() string { return "unknown unknown unknown" }

// residentMemoryBytes has no kernel reader here; the caller falls back to
// runtime stats.
func residentMemoryBytes() uint64 { return 0 }

// totalSystemMemoryBytes has no reader here; the field stays 0 (ENV).
func totalSystemMemoryBytes() uint64 { return 0 }

// multiplexingAPI falls back to the ae select backend name on platforms the
// Go netpoller does not serve with epoll/kqueue.
func multiplexingAPI() string { return "select" }
