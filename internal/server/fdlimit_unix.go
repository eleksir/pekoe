// @tag server
// @tag info
//go:build !windows

package server

import "syscall"

// effectiveMaxClients computes the effective maxclients, mirroring Redis'
// adjustOpenFilesLimit (server.c:2696-2743): try to raise the soft fd limit to
// the configured maxclients plus the reserved budget (never above the hard
// limit), then report the configured value or, when the OS limit cannot fit it,
// the limit minus the reserve. The value is computed once at server construction
// and used for both admission and INFO maxclients (C8-K4).
func effectiveMaxClients(configured int) int {
	if configured <= 0 {
		return configured
	}

	var lim syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &lim); err != nil {
		// C assumes 1024 when it cannot read the limit (server.c:2700-2703).
		return lowerToFDs(configured, defaultFDLimit)
	}

	current := uint64(lim.Cur)
	want := uint64(configured) + minReservedFDs
	if current < want {
		best := uint64(lim.Max)
		if best > want {
			best = want
		}
		if best > current {
			// A failed raise must not be reported as a higher cap: fall back to
			// the pre-raise limit, not the attempted value (C10-4).
			return lowerAfterRaise(configured, current, setSoftFDLimit(lim, best) == nil, best)
		}
	}
	return lowerToFDs(configured, current)
}

// lowerAfterRaise returns the effective maxclients after a soft-limit raise
// attempt: the achieved limit when the raise succeeded, otherwise the original
// current limit. C's adjustOpenFilesLimit keeps the old limit when setrlimit
// fails (server.c:2696-2743); reporting the attempted value would overstate
// INFO maxclients and admit past the descriptors the process actually has.
func lowerAfterRaise(configured int, current uint64, raised bool, achieved uint64) int {
	if raised {
		return lowerToFDs(configured, achieved)
	}
	return lowerToFDs(configured, current)
}
