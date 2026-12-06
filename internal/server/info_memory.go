// @tag info
package server

import (
	"runtime"
	"strconv"
)

// residentMemoryBytesFn is the platform RSS reader. It is a variable so a test
// can supply a resident value distinct from mem.Sys: on darwin the real reader
// returns 0 and the caller substitutes mem.Sys, which hides a resident-base
// mistake in the derived allocator fields (C10-2).
var residentMemoryBytesFn = residentMemoryBytes

// infoMemorySection renders the INFO # Memory section. Go's runtime does not
// expose Redis' allocator counters directly, so the section maps MemStats onto
// the closest Redis concepts and keeps fields without a Go equivalent as
// declared constants (allocator_muzzy is jemalloc-specific).
//
// Live values (A7):
//   - used_memory_peak / _time come from the server's peak tracker, sampled at
//     render time and at server construction;
//   - used_memory_rss is the kernel resident set where a reader exists
//     (Linux), falling back to runtime-reserved memory otherwise;
//   - used_memory_startup is the allocation recorded at server construction;
//   - total_system_memory is the system RAM where a reader exists;
//   - mem_clients_normal aggregates the connected clients' query and pending
//     output buffer bytes (Client.InputMemory + Client.PendingOutput).
func (s *Server) infoMemorySection() string {
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	used := mem.Alloc
	s.memPeak.observe(used)
	peak, peakAt := s.memPeak.get()
	rss := residentMemoryBytesFn()
	if rss == 0 {
		// No kernel RSS reader on this platform: runtime-reserved memory is
		// the closest live stand-in for the resident set.
		rss = mem.Sys
	}
	startup := s.usedMemoryStartup.Load()
	totalSystem := totalSystemMemoryBytes()

	// pekoe holds no dataset (no keyspace), so every allocation is overhead
	// and the dataset share is zero.
	overhead := used
	dataset := uint64(0)

	allocActive := mem.HeapInuse
	allocFragBytes := satSub(allocActive, used)
	// C defines allocator_rss_bytes as allocator_resident - allocator_active
	// (object.c:1444-1445), the same resident base as allocator_rss_ratio and
	// the emitted allocator_resident field (mem.Sys). Using the kernel RSS here
	// would make the bytes field disagree with the ratio on Linux (C10-2).
	allocRSSBytes := satSub(mem.Sys, allocActive)
	fragBytes := satSub(rss, used)
	// rss_overhead is the resident set beyond what the allocator accounts for
	// (C: RSS - jemalloc resident); the allocator-resident stand-in is
	// runtime-reserved memory.
	rssOverhead := satSub(rss, mem.Sys)

	clientsNormal := s.clientBufferMemory()
	return "# Memory\r\n" +
		"used_memory:" + u64(used) + "\r\n" +
		"used_memory_human:" + humanBytes(used) + "\r\n" +
		"used_memory_rss:" + u64(rss) + "\r\n" +
		"used_memory_rss_human:" + humanBytes(rss) + "\r\n" +
		"used_memory_peak:" + u64(peak) + "\r\n" +
		"used_memory_peak_human:" + humanBytes(peak) + "\r\n" +
		"used_memory_peak_time:" + strconv.FormatInt(peakAt.Unix(), 10) + "\r\n" +
		// SPEC: current allocation as a percentage of the peak (object.c:1567).
		"used_memory_peak_perc:" + percent(used, peak) + "\r\n" +
		"used_memory_overhead:" + u64(overhead) + "\r\n" +
		"used_memory_startup:" + u64(startup) + "\r\n" +
		"used_memory_dataset:" + u64(dataset) + "\r\n" +
		"used_memory_dataset_perc:" + percent(dataset, used) + "\r\n" +
		"allocator_allocated:" + u64(used) + "\r\n" +
		"allocator_active:" + u64(allocActive) + "\r\n" +
		"allocator_resident:" + u64(mem.Sys) + "\r\n" +
		"allocator_muzzy:0\r\n" +
		"total_system_memory:" + u64(totalSystem) + "\r\n" +
		"total_system_memory_human:" + humanBytes(totalSystem) + "\r\n" +
		"used_memory_lua:0\r\n" +
		"used_memory_vm_eval:0\r\n" +
		"used_memory_lua_human:0B\r\n" +
		"used_memory_scripts_eval:0\r\n" +
		"number_of_cached_scripts:0\r\n" +
		"number_of_functions:0\r\n" +
		"number_of_libraries:0\r\n" +
		"used_memory_vm_functions:0\r\n" +
		"used_memory_vm_total:0\r\n" +
		"used_memory_vm_total_human:0B\r\n" +
		"used_memory_functions:0\r\n" +
		"used_memory_hash_templates:0\r\n" +
		"used_memory_scripts:0\r\n" +
		"used_memory_scripts_human:0B\r\n" +
		"maxmemory:0\r\n" +
		"maxmemory_human:0B\r\n" +
		"maxmemory_policy:noeviction\r\n" +
		"allocator_frag_ratio:" + ratio(allocActive, used) + "\r\n" +
		"allocator_frag_bytes:" + u64(allocFragBytes) + "\r\n" +
		"allocator_rss_ratio:" + ratio(mem.Sys, allocActive) + "\r\n" +
		"allocator_rss_bytes:" + u64(allocRSSBytes) + "\r\n" +
		"rss_overhead_ratio:" + ratio(rss, mem.Sys) + "\r\n" +
		"rss_overhead_bytes:" + u64(rssOverhead) + "\r\n" +
		"mem_fragmentation_ratio:" + ratio(rss, used) + "\r\n" +
		"mem_fragmentation_bytes:" + u64(fragBytes) + "\r\n" +
		"mem_not_counted_for_evict:0\r\n" +
		"mem_replication_backlog:0\r\n" +
		"mem_total_replication_buffers:0\r\n" +
		"mem_replica_full_sync_buffer:0\r\n" +
		"mem_clients_slaves:0\r\n" +
		"mem_clients_normal:" + u64(clientsNormal) + "\r\n" +
		// pekoe shares no client-buffer objects, so everything is unshared.
		"mem_clients_normal_shared:0\r\n" +
		"mem_clients_normal_unshared:" + u64(clientsNormal) + "\r\n" +
		"mem_cluster_slot_migration_output_buffer:0\r\n" +
		"mem_cluster_slot_migration_input_buffer:0\r\n" +
		"mem_cluster_slot_migration_input_buffer_peak:0\r\n" +
		"mem_cluster_links:0\r\n" +
		"mem_aof_buffer:0\r\n" +
		"mem_allocator:go\r\n" +
		"mem_overhead_db_hashtable_rehashing:0\r\n" +
		"active_defrag_running:0\r\n" +
		"lazyfree_pending_objects:0\r\n" +
		"lazyfreed_objects:0\r\n\r\n"
}

// clientBufferMemory sums the buffer bytes attributable to every connected
// client: the input side (unparsed query bytes plus the current command's
// argument bytes, Client.InputMemory) and the pending output. C's
// mh->clients_normal sums getClientMemoryUsage, which includes c->querybuf and
// all_argv_len_sum as well as the reply buffers (networking.c:5291-5300;
// object.c getMemoryOverheadData). The fixed 16 KiB read buffer itself is not
// tracked per client (DS).
func (s *Server) clientBufferMemory() uint64 {
	total := 0
	for _, c := range s.hub.GetAllClients() {
		total += c.InputMemory() + c.PendingOutput()
	}
	return uint64(total)
}

// satSub returns a-b clamped at zero.
func satSub(a, b uint64) uint64 {
	if a > b {
		return a - b
	}
	return 0
}

// ratio returns a/b formatted with two decimals, or "0.00" when b is zero.
func ratio(a, b uint64) string {
	if b == 0 {
		return "0.00"
	}
	return strconv.FormatFloat(float64(a)/float64(b), 'f', 2, 64)
}

// percent returns a/b*100 formatted with two decimals and a trailing %, or
// "0.00%" when b is zero.
func percent(a, b uint64) string {
	if b == 0 {
		return "0.00%"
	}
	return strconv.FormatFloat(float64(a)/float64(b)*100, 'f', 2, 64) + "%"
}

// u64 formats an unsigned byte count.
func u64(v uint64) string {
	return strconv.FormatUint(v, 10)
}
