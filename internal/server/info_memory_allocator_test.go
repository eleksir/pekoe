// @tag server
// @tag info
// @tag test
package server

import (
	"strconv"
	"testing"
)

// TestAllocatorRSSBytesUsesResidentBase pins C10-2: C defines
// allocator_rss_bytes as allocator_resident - allocator_active
// (object.c:1444-1445), the same resident base allocator_rss_ratio uses.
// residentMemoryBytesFn supplies a kernel RSS distinct from mem.Sys so the
// test exercises the Linux case on every platform (on darwin the real reader
// returns 0 and the caller substitutes mem.Sys, which would hide the mistake).
func TestAllocatorRSSBytesUsesResidentBase(t *testing.T) {
	srv, _ := newRealHubServer(t)

	old := residentMemoryBytesFn
	residentMemoryBytesFn = func() uint64 { return 1 << 40 } // 1 TiB, deliberately != mem.Sys
	defer func() { residentMemoryBytesFn = old }()

	section := srv.infoSection("memory")
	parse := func(name string) uint64 {
		t.Helper()
		v, err := strconv.ParseUint(infoFieldValue(t, section, name), 10, 64)
		if err != nil {
			t.Fatalf("%s is not an unsigned integer: %v", name, err)
		}
		return v
	}

	resident := parse("allocator_resident")
	active := parse("allocator_active")
	got := parse("allocator_rss_bytes")
	want := uint64(0)
	if resident > active {
		want = resident - active
	}
	if got != want {
		t.Fatalf("allocator_rss_bytes = %d, want allocator_resident-allocator_active = %d", got, want)
	}
}
