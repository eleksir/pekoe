// @tag server
// @tag info
//go:build windows

package server

// effectiveMaxClients has no portable fd-limit reader on Windows, so the
// configured value is the effective value (ENV; C's adjustOpenFilesLimit is a
// POSIX rlimit operation).
func effectiveMaxClients(configured int) int { return configured }
