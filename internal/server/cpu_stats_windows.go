//go:build windows

// @tag server
// @tag info
package server

// processCPUStats returns zeros on Windows because getrusage is unavailable.
// The INFO cpu section still emits the four fields, matching Redis' shape.
func processCPUStats() (sys, user, sysChildren, userChildren float64) {
	return 0, 0, 0, 0
}
