// @tag server
// @tag info
package server

// minReservedFDs is Redis' CONFIG_MIN_RESERVED_FDS (server.h:145): descriptors
// kept free for listening sockets, persistence, logs and other operations.
const minReservedFDs = 32

// defaultFDLimit is the limit C assumes when getrlimit fails (server.c:2700-2703).
const defaultFDLimit = 1024

// lowerToFDs clamps the configured maxclients to the descriptors left after the
// reserved budget. C's adjustOpenFilesLimit keeps the configured value when the
// limit can accommodate configured+reserved and otherwise reports
// limit-reserved as the effective maxclients (server.c:2696-2743). A limit at
// or below the reserve yields the smallest usable cap instead of C's fatal exit.
func lowerToFDs(configured int, limit uint64) int {
	if configured <= 0 {
		return configured
	}
	if limit >= uint64(configured)+minReservedFDs {
		return configured
	}
	if limit <= minReservedFDs {
		return 1
	}
	// limit is checked above to be < configured+minReservedFDs and > the
	// reserve, so limit-reserve < configured and the int conversion is safe.
	return int(limit - minReservedFDs) //nolint:gosec // bounded by configured+minReservedFDs
}
