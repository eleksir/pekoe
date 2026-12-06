//go:build !windows

// @tag server
// @tag info
package server

import "syscall"

// processCPUStats returns process and child CPU time from getrusage.
// Values are in seconds as floats. INFO cpu fields use this so the
// server reports real consumed CPU time instead of a fixed zero.
func processCPUStats() (sys, user, sysChildren, userChildren float64) {
	var self, children syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &self); err == nil {
		sys = timevalSeconds(self.Stime)
		user = timevalSeconds(self.Utime)
	}
	if err := syscall.Getrusage(syscall.RUSAGE_CHILDREN, &children); err == nil {
		sysChildren = timevalSeconds(children.Stime)
		userChildren = timevalSeconds(children.Utime)
	}
	return
}

// timevalSeconds converts a syscall.Timeval to seconds as a float.
func timevalSeconds(tv syscall.Timeval) float64 {
	return float64(tv.Sec) + float64(tv.Usec)/1e6
}
