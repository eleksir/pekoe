// @tag server
// @tag info
//go:build linux

package server

import (
	"os"
	"strconv"
	"strings"
	"syscall"
)

// osName renders the INFO Server `os:` field as the three uname tokens Redis
// emits (sysname release machine, server.c:6430-6432).
func osName() string {
	var uts syscall.Utsname
	if err := syscall.Uname(&uts); err != nil {
		return "unknown unknown unknown"
	}
	return utsString(uts.Sysname) + " " + utsString(uts.Release) + " " + utsString(uts.Machine)
}

// utsString converts a fixed-width NUL-padded utsname field to a string.
// syscall.Utsname fields are [65]int8 on most Linux ports and [65]uint8 on
// arm/ppc64/ppc64le/riscv64/s390x, so the element type is generic (G4).
func utsString[T ~int8 | ~uint8](a [65]T) string {
	b := make([]byte, 0, 65)
	for _, c := range a {
		if c == 0 {
			break
		}
		b = append(b, byte(c))
	}
	return string(b)
}

// residentMemoryBytes reads the process resident set from the kernel
// (/proc/self/statm, second field = resident pages). Returns 0 when
// unavailable; the caller falls back to runtime stats.
func residentMemoryBytes() uint64 {
	data, err := os.ReadFile("/proc/self/statm")
	if err != nil {
		return 0
	}
	fields := strings.Fields(string(data))
	if len(fields) < 2 {
		return 0
	}
	pages, err := strconv.ParseUint(fields[1], 10, 64)
	if err != nil {
		return 0
	}
	return pages * uint64(os.Getpagesize())
}

// multiplexingAPI names the netpoller backend the Go runtime uses, mapping to
// the ae event-loop backend names (epoll on Linux).
func multiplexingAPI() string { return "epoll" }

// totalSystemMemoryBytes reads the system RAM from /proc/meminfo (MemTotal is
// reported in kB).
func totalSystemMemoryBytes() uint64 {
	data, err := os.ReadFile("/proc/meminfo")
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(data), "\n") {
		if !strings.HasPrefix(line, "MemTotal:") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			return 0
		}
		kb, err := strconv.ParseUint(fields[1], 10, 64)
		if err != nil {
			return 0
		}
		return kb * 1024
	}
	return 0
}
