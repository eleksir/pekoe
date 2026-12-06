// @tag server
// @tag info
package server

import "strconv"

// cpuSection renders the INFO # CPU section. The four base lines come from
// getrusage(RUSAGE_SELF/CHILDREN); the two used_cpu_*_main_thread lines exist
// only where RUSAGE_THREAD does (Linux, server.c:6980-6988), matching Redis'
// platform-conditional emission (A23).
func (s *Server) cpuSection() string {
	sys, user, sysChildren, userChildren := processCPUStats()
	section := "# CPU\r\n" +
		"used_cpu_sys:" + strconv.FormatFloat(sys, 'f', 6, 64) + "\r\n" +
		"used_cpu_user:" + strconv.FormatFloat(user, 'f', 6, 64) + "\r\n" +
		"used_cpu_sys_children:" + strconv.FormatFloat(sysChildren, 'f', 6, 64) + "\r\n" +
		"used_cpu_user_children:" + strconv.FormatFloat(userChildren, 'f', 6, 64) + "\r\n"
	if sysThread, userThread, ok := threadCPUStats(); ok {
		section += "used_cpu_sys_main_thread:" + strconv.FormatFloat(sysThread, 'f', 6, 64) + "\r\n" +
			"used_cpu_user_main_thread:" + strconv.FormatFloat(userThread, 'f', 6, 64) + "\r\n"
	}
	return section + "\r\n"
}
