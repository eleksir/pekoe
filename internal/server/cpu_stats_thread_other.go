// @tag server
// @tag info
//go:build !linux

package server

// threadCPUStats reports that per-thread CPU accounting is unavailable:
// RUSAGE_THREAD does not exist outside Linux, so the INFO cpu section omits
// the two used_cpu_*_main_thread lines, matching Redis on the same platforms.
func threadCPUStats() (sys, user float64, ok bool) {
	return 0, 0, false
}
