// @tag info
package server

import "strconv"

// humanBytes formats a byte count the way Redis' server.c bytesToHuman does.
// It returns "123B" below 1 KiB and "1.05K"/"1.18M"/"1.09G"/"1.09T"/"1.00P"
// above. Values at or beyond 1 EiB fall back to the raw byte count, matching
// Redis' defensive else branch. INFO memory fields use this so the *_human
// fields match Redis' shape.
func humanBytes(n uint64) string {
	switch {
	case n < 1024:
		return strconv.FormatUint(n, 10) + "B"
	case n < 1024*1024:
		return strconv.FormatFloat(float64(n)/1024, 'f', 2, 64) + "K"
	case n < 1024*1024*1024:
		return strconv.FormatFloat(float64(n)/(1024*1024), 'f', 2, 64) + "M"
	case n < 1024*1024*1024*1024:
		return strconv.FormatFloat(float64(n)/(1024*1024*1024), 'f', 2, 64) + "G"
	case n < 1024*1024*1024*1024*1024:
		return strconv.FormatFloat(float64(n)/(1024*1024*1024*1024), 'f', 2, 64) + "T"
	case n < 1024*1024*1024*1024*1024*1024:
		return strconv.FormatFloat(float64(n)/(1024*1024*1024*1024*1024), 'f', 2, 64) + "P"
	default:
		return strconv.FormatUint(n, 10) + "B"
	}
}
