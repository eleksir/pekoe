// @tag server
// @tag info
//go:build linux

package server

import "syscall"

// threadCPUStats returns the CPU time consumed by the calling thread via
// getrusage(RUSAGE_THREAD), the pekoe equivalent of Redis' main-thread CPU
// accounting (server.c:6980-6988). It is only available where RUSAGE_THREAD
// exists, which is why the two used_cpu_*_main_thread INFO lines are
// platform-conditional (A23).
func threadCPUStats() (sys, user float64, ok bool) {
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_THREAD, &ru); err != nil {
		return 0, 0, false
	}
	return timevalSeconds(ru.Stime), timevalSeconds(ru.Utime), true
}
