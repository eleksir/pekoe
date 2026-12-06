// @tag server
// @tag info
//go:build darwin

package server

import (
	"encoding/binary"
	"syscall"
)

// osName renders the INFO Server `os:` field as the three uname tokens Redis
// emits (sysname release machine, server.c:6430-6432), read from sysctl.
func osName() string {
	sysname, err := syscall.Sysctl("kern.ostype")
	if err != nil || sysname == "" {
		return "unknown unknown unknown"
	}
	release, err := syscall.Sysctl("kern.osrelease")
	if err != nil {
		release = "unknown"
	}
	machine, err := syscall.Sysctl("hw.machine")
	if err != nil {
		machine = "unknown"
	}
	return sysname + " " + release + " " + machine
}

// residentMemoryBytes has no pure-Go kernel reader on darwin. It returns 0 so
// the caller falls back to runtime stats (DS: the value stays live and
// plausible, as on the pre-A7 emitter).
func residentMemoryBytes() uint64 { return 0 }

// totalSystemMemoryBytes reads the system RAM via sysctl hw.memsize. Go's
// Sysctl trims trailing NUL bytes, and a little-endian 64-bit value usually
// has zero high bytes, so the returned bytes are right-padded to 8 before
// decoding.
func totalSystemMemoryBytes() uint64 {
	raw, err := syscall.Sysctl("hw.memsize")
	if err != nil || len(raw) == 0 || len(raw) > 8 {
		return 0
	}
	var buf [8]byte
	copy(buf[:], raw)
	return binary.LittleEndian.Uint64(buf[:])
}

// multiplexingAPI names the netpoller backend the Go runtime uses, mapping to
// the ae event-loop backend names (kqueue on BSD/macOS).
func multiplexingAPI() string { return "kqueue" }
