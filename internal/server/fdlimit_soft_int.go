// @tag server
//go:build freebsd || dragonfly

package server

import "syscall"

// setSoftFDLimit raises the soft RLIMIT_NOFILE to want. On these platforms
// syscall.Rlimit uses signed 64-bit fields. lim is taken by value so a failed
// Setrlimit cannot leave the caller holding the attempted limit (C10-4).
func setSoftFDLimit(lim syscall.Rlimit, want uint64) error {
	lim.Cur = int64(want)
	return syscall.Setrlimit(syscall.RLIMIT_NOFILE, &lim)
}
