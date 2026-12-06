// @tag server
// @tag info
package server

import (
	"sort"
	"strconv"
	"strings"
	"sync"
)

// maxErrorStats is the Redis limit on distinct accumulated error prefixes
// (ERROR_STATS_NUMBER, server.c:4886).
const maxErrorStats = 128

// maxErrorPrefixLen bounds the prefix search to the first 32 bytes, as Redis
// does in afterErrorReply (networking.c:690).
const maxErrorPrefixLen = 32

// errorStats accumulates INFO # Errorstats counts. Redis keeps one counter per
// sanitised error prefix and disables accumulation when the table overflows.
type errorStats struct {
	mu      sync.Mutex
	counts  map[string]int64
	enabled bool
}

// newErrorStats returns an enabled accumulator.
func newErrorStats() errorStats {
	return errorStats{counts: make(map[string]int64), enabled: true}
}

// recordErrorReply counts one error reply. It is called from ConnWriter before
// the reply is buffered, so silenced errors still count, as in Redis.
func (s *Server) recordErrorReply(msg string) {
	s.totalErrorReplies.Add(1)

	prefix := errorReplyPrefix(msg)
	s.errorStats.mu.Lock()
	defer s.errorStats.mu.Unlock()
	if !s.errorStats.enabled {
		return
	}
	if _, ok := s.errorStats.counts[prefix]; !ok && len(s.errorStats.counts) >= maxErrorStats {
		// Redis resets the table and reports a single disabled marker until
		// CONFIG RESETSTAT (server.c:4893-4920).
		s.errorStats.counts = map[string]int64{"ERRORSTATS_DISABLED": 1}
		s.errorStats.enabled = false
		return
	}
	s.errorStats.counts[prefix]++
}

// errorReplyPrefix extracts the INFO key for an error reply. A reply passed to
// WriteError has no leading '-', so the first token is the error code. The text
// after a leading '-' is used when a caller supplies a full error object.
func errorReplyPrefix(msg string) string {
	msg = strings.TrimPrefix(msg, "-")
	if i := strings.IndexByte(msg, ' '); i >= 0 {
		msg = msg[:i]
	}
	if len(msg) > maxErrorPrefixLen {
		msg = msg[:maxErrorPrefixLen]
	}
	if msg == "" {
		return "ERR"
	}
	return msg
}

// sanitizeInfoToken replaces the four characters Redis forbids in INFO keys
// (#, :, CR, LF) with '_' (getSafeInfoString, server.c:6107-6124).
func sanitizeInfoToken(s string) string {
	return strings.NewReplacer("#", "_", ":", "_", "\r", "_", "\n", "_").Replace(s)
}

// errorStatsSection renders INFO # Errorstats in lexicographic key order.
func (s *Server) errorStatsSection() string {
	s.errorStats.mu.Lock()
	counts := make(map[string]int64, len(s.errorStats.counts))
	for k, v := range s.errorStats.counts {
		counts[k] = v
	}
	s.errorStats.mu.Unlock()

	keys := make([]string, 0, len(counts))
	for k := range counts {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	var b strings.Builder
	b.WriteString("# Errorstats\r\n")
	for _, k := range keys {
		b.WriteString("errorstat_")
		b.WriteString(sanitizeInfoToken(k))
		b.WriteString(":count=")
		b.WriteString(strconv.FormatInt(counts[k], 10))
		b.WriteString("\r\n")
	}
	b.WriteString("\r\n")
	return b.String()
}
