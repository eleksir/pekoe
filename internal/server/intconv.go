// @tag server
package server

import "math"

// saturatingInt64 converts an unsigned counter to int64, clamping at MaxInt64.
// The values it converts (client IDs, allocated byte counts) never approach the
// limit; clamping keeps the conversion total instead of wrapping negative.
func saturatingInt64(v uint64) int64 {
	return int64(min(v, uint64(math.MaxInt64)))
}
