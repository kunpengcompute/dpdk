/* SPDX-License-Identifier: BSD-3-Clause
 * Initialization-only reporting, included after rte_ub_ring_handle.
 */
void
rte_ub_ring_account_local_mmap(struct rte_ub_ring_handle *h, int64_t bytes)
{
	if (!h)
		return;
	if (bytes >= 0) {
		h->local_mmap_bytes += (uint64_t)bytes;
	} else {
		uint64_t released = (uint64_t)(-(bytes + 1)) + 1;
		if (released > h->local_mmap_bytes) {
			UB_RING_LOG(ERR, "[memory] unbalanced local mmap release");
			return;
		}
		h->local_mmap_bytes -= released;
	}
}

void
rte_ub_ring_dump_memory(struct rte_ub_ring_handle *h, uint64_t app_bytes)
{
	uint64_t used = 0, reserved = 0, peer_bytes = 0;
	unsigned int heaps = 0;
	unsigned int analysis = 0, summary = 0;
	struct rte_malloc_socket_stats stats;
	const double mib = 1024.0 * 1024.0;

	if (!h)
		return;
#ifdef UB_RING_ANALYSIS
	analysis = 1;
#endif
#ifdef UB_RING_SUMMARY_LOG
	summary = 1;
#endif
	/* Native NUMA heaps only. UB mappings are not EAL heap allocations.
	 * The heap counters cover the primary EAL instance, including memzones,
	 * mempools and their backend rings; do not add these objects again. */
	for (unsigned int socket = 0; socket < RTE_MAX_NUMA_NODES; socket++) {
		if (rte_malloc_get_socket_stats(socket, &stats) != 0)
			continue;
		used += stats.heap_allocsz_bytes;
		reserved += stats.heap_totalsz_bytes;
		heaps++;
	}
	UB_RING_LOG(INFO, "[memory] phase=ready role=%s endpoint=%s "
		"analysis=%u summary_log=%u",
		h->role == UB_RING_ROLE_USER ? "user" : "provider",
		h->peers[h->my_index].node_name, analysis, summary);
	for (uint32_t ep = 0; ep < h->nb_endpoints; ep++) {
		uint64_t bytes = h->peers[ep].total_size;
		uint64_t chunks = (uint64_t)h->peers[ep].chunk_count *
			h->peers[ep].chunk_stride;
		bool own = ep == h->my_index;

		if (!own)
			peer_bytes += bytes;
		UB_RING_LOG(INFO, "[memory] ub_ep=%u node=%s own=%u "
			"allocated_or_mapped_bytes=%" PRIu64 " mib=%.3f "
			"chunk_bytes=%" PRIu64 " control_and_padding_bytes=%" PRIu64,
			ep, h->peers[ep].node_name, (unsigned int)own, bytes,
			bytes / mib, chunks, bytes >= chunks ? bytes - chunks : 0);
	}
	uint64_t own = h->peers[h->my_index].total_size;
	UB_RING_LOG(INFO, "[memory] ub_owned_bytes=%" PRIu64 " mib=%.3f "
		"ub_peer_mapped_bytes=%" PRIu64 " peer_mib=%.3f",
		own, own / mib, peer_bytes, peer_bytes / mib);
	UB_RING_LOG(INFO, "[memory] local_dpdk_used_bytes=%" PRIu64
		" used_mib=%.3f local_dpdk_reserved_bytes=%" PRIu64
		" reserved_mib=%.3f native_heaps=%u",
		used, used / mib, reserved, reserved / mib, heaps);
	uint64_t accounted = used + app_bytes + h->local_mmap_bytes;
	UB_RING_LOG(INFO, "[memory] local_app_requested_bytes=%" PRIu64
		" local_mmap_bytes=%" PRIu64 " local_accounted_bytes=%" PRIu64
		" accounted_mib=%.3f scope=native-eal+tracked-app "
		"excludes=SDK-internals,libc-overhead,stacks,code,untracked-allocations",
		app_bytes, h->local_mmap_bytes, accounted, accounted / mib);
}
