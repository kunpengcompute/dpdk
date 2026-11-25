/* SPDX-License-Identifier: BSD-3-Clause */

#ifndef RTE_UB_MEMPOOL_H
#define RTE_UB_MEMPOOL_H

/**
 * @file
 *
 * ub_mempool: a process-local rte_mempool backed by a provider-owned
 * shared-memory chunk region.  The library owns the shared-memory
 * transport (creation, handshake, teardown); the application only sees
 * the mempool API.  Every endpoint is a provider; one endpoint is elected
 * master (the largest provider endpoint index) and owns the global
 * super-block free list.  A process allocates a whole super-block from
 * the master, tracks its chunks with a local bitmap, and returns the
 * block when all of its chunks are free again.
 *
 * Application contract (v1, deliberately small):
 *  - one ub_mempool per process;
 *  - the application calls rte_ub_mempool_create() once; the library
 *    creates the transport, completes the all-to-all handshake and keeps
 *    the handle private;
 *  - only the master process starts a thread that calls
 *    rte_ub_mempool_run(); a pool has at most one ALLOC outstanding, but
 *    FREE is always allowed;
 *  - on shutdown call rte_ub_mempool_stop() before joining packet and
 *    supply-control threads; subsequent get/service calls return
 *    -ESHUTDOWN; then call rte_ub_mempool_fini();
 *  - before rte_ub_mempool_fini(), the application must have joined all
 *    packet/control threads; no thread may be inside get/put or supply APIs.
 *    Fini polls an in-flight ALLOC for a bounded time; keep the master
 *    available while non-master endpoints finish;
 *  - rte_ub_mempool_fini() is the only destructor.  Do not call
 *    rte_mempool_free() directly.
 */

#include <stdint.h>

#include <rte_mempool.h>

#ifdef __cplusplus
extern "C" {
#endif

/* Maximum number of provider endpoints in one ub_mempool instance. */
#define UB_MEM_MAX_ENDPOINTS 256U

/* Super-block size in chunks.  It is a compile-time constant because the
 * local descriptor keeps a single 64-bit bitmap; runtime metadata carries
 * the same value so peers can reject a mismatch. */
#ifndef UB_SB_CHUNKS
#define UB_SB_CHUNKS 64
#endif
#if UB_SB_CHUNKS > 64
#error "UB_SB_CHUNKS must be <= 64"
#endif
#if UB_SB_CHUNKS < 2
#error "UB_SB_CHUNKS must be >= 2"
#endif
#if (UB_SB_CHUNKS & (UB_SB_CHUNKS - 1)) != 0
#error "UB_SB_CHUNKS must be a power of two"
#endif

#define UB_MEM_CACHE_SIZE   (UB_SB_CHUNKS - 1U)
#define UB_MEM_RETRY_MAX    1000U /* request-ring enqueue retries */
#define UB_MEM_RUN_BURST    64U   /* messages per request ring per run() */
#define UB_MEM_RING_MAX_BURST 256U

/* Keep cfg.cache_size == 0 as the legacy default. Explicitly disable the
 * DPDK per-lcore object caches with this sentinel instead. */
#define UB_MEM_CACHE_DISABLED UINT32_MAX
#define RTE_UB_MEMPOOL_SUPPLY_API 1

/* Control protocol opcodes (64B messages in transport request/response
 * rings). */
#define UB_MEM_OP_ALLOC      1U
#define UB_MEM_OP_ALLOC_RESP 2U
#define UB_MEM_OP_FREE       3U

#define UB_MEM_OK            0U
#define UB_MEM_ENOMEM        1U

struct rte_ub_mempool_cfg {
	const char *name;      /* NULL -> "ub_mp_<endpoint_index>" */
	int socket_id;         /* mempool/transport socket; -1 -> any */
	uint32_t numa_id;      /* transport NUMA id */
	uint32_t cache_size;   /* 0 -> default; UB_MEM_CACHE_DISABLED -> no cache */
	uint32_t retry_max;    /* 0 -> UB_MEM_RETRY_MAX (1000) */
	uint16_t priv_size;    /* per-mbuf private data, RTE_MBUF_PRIV_ALIGN */
	uint16_t data_room;    /* per-mbuf data room */

	/* Provider topology.  The library creates the shared-memory
	 * transport for this list; every endpoint is a provider. */
	const char **provider_nodes; /* provider hostnames */
	uint32_t nb_providers;       /* 1..UB_MEM_MAX_ENDPOINTS */
	const char *region;          /* transport region name */
	const char *shm_prefix;      /* shm name prefix */
	uint32_t nb_chunks;          /* chunks contributed by this provider,
				      * power of two, multiple of
				      * UB_SB_CHUNKS */
};

/**
 * Create the process-local UB mempool and its shared-memory transport.
 *
 * The library creates this endpoint's shared memory, lays out the control
 * rings, completes the all-to-all handshake, and keeps the transport
 * handle private.  All endpoints must be providers, every provider must
 * advertise the same per-mbuf geometry, and each provider's chunk_count
 * must be a multiple of UB_SB_CHUNKS.  The caller must not create or
 * destroy the transport separately.
 *
 * @return mempool pointer on success, NULL on error (rte_errno set).
 */
struct rte_mempool *
rte_ub_mempool_create(const struct rte_ub_mempool_cfg *cfg);

/** 1 if this process is the master, 0 otherwise. */
int rte_ub_mempool_is_master(struct rte_mempool *mp);

/**
 * Get this process's global provider endpoint index.
 *
 * @return the endpoint index, or UINT32_MAX with rte_errno set to EINVAL
 *         if @p mp is not a valid ub_mempool.
 */
uint32_t rte_ub_mempool_get_endpoint_index(struct rte_mempool *mp);

/**
 * Get the total number of provider endpoints in this pool.
 *
 * @return the endpoint count, or 0 with rte_errno set to EINVAL if
 *         @p mp is not a valid ub_mempool.
 */
uint32_t rte_ub_mempool_get_nb_endpoints(struct rte_mempool *mp);

/**
 * Check whether an object belongs to a provider on this physical node.
 *
 * The owning provider is derived from the object's address range, then
 * locality uses the same rule as ub_ring: a provider whose node_name
 * (hostname written by the transport) matches this endpoint's is local,
 * even when it is a different endpoint.  Objects on this node can be used
 * directly; objects from another node are mapped non-cacheable and callers
 * normally copy them out first.  The check uses only the cached provider
 * layout, so it does not read the object.
 *
 * @param mp  ub_mempool that owns the object.
 * @param obj object previously returned by rte_mempool_get() on @p mp.
 * @return 1 if @p obj is on this physical node, 0 otherwise (or if an
 *         argument is invalid, in which case rte_errno is EINVAL).
 */
int rte_ub_mempool_obj_is_local(struct rte_mempool *mp, const void *obj);

/**
 * Encode a UB chunk object as {owner, chunk}.
 *
 * The body pointer is pure address arithmetic: it does not read the chunk
 * header or the mbuf.  This is what a packed ring element stores, so the
 * receiver can classify the packet and find its node without touching
 * remote memory.
 *
 * @param mp     ub_mempool that owns the object.
 * @param obj    object pointer previously returned by the pool.
 * @param owner  output provider index.
 * @param chunk  output chunk index within that provider.
 * @return 0 on success, -1 if @p obj is not a chunk of @p mp (no errno is
 *         set; the caller may treat it as a non-UB object), -EINVAL with
 *         rte_errno=EINVAL if an argument is invalid.
 */
int rte_ub_mempool_obj_chunk(struct rte_mempool *mp, const void *obj,
			     uint8_t *owner, uint32_t *chunk);

/**
 * Resolve {owner, chunk} to the mbuf pointer in this process's mapping.
 *
 * @return the object pointer, or NULL with rte_errno=EINVAL if the
 *         provider/chunk is out of range.
 */
void *rte_ub_mempool_chunk_obj(struct rte_mempool *mp, uint8_t owner,
			       uint32_t chunk);

/**
 * Check whether a provider runs on this physical node.
 *
 * @return 1 if local, 0 if remote or invalid (rte_errno=EINVAL).
 */
int rte_ub_mempool_owner_is_local(struct rte_mempool *mp, uint8_t owner);

/** Local allocator counters, useful for debugging and telemetry. */
struct rte_ub_mempool_stats {
	uint32_t local_free;      /* free chunks available to this endpoint */
	uint32_t nb_active;       /* blocks currently owned locally */
	uint32_t nb_free_blocks;  /* blocks with some free chunks */
	uint32_t nb_empty_blocks; /* fully free blocks kept locally */
	uint32_t trim_high;       /* local free count that triggers trimming */
};

/**
 * Read the local allocator counters.
 *
 * @param mp     ub_mempool.
 * @param stats  output structure.
 * @return 0 on success, -EINVAL if @p mp or @p stats is invalid.
 */
int rte_ub_mempool_get_stats(struct rte_mempool *mp,
			     struct rte_ub_mempool_stats *stats);

/* Process-local supply policy, independent of the shared control protocol.
 * Configure before capture starts. low < high <= mp->size, in chunks.
 * high == 0 disables proactive supply. Existing get/put users stay supported.
 * One application control thread must call supply_run() regularly on each
 * enabled endpoint (also on non-masters); only the master still calls run(). */
struct rte_ub_mempool_supply_cfg {
	uint32_t low;
	uint32_t high;
};

struct rte_ub_mempool_supply_stats {
	uint32_t local_free, low, high, cache_size;
	uint32_t outstanding, refilling;
	uint64_t timer_hz, requests, responses, nomem, request_failures;
	uint64_t request_full, response_errors, wait_misses, cooldown_misses;
	uint64_t granted_chunks, rtt_count, rtt_cycles, rtt_max_cycles;
	uint64_t pending_cycles;
};

int rte_ub_mempool_supply_configure(struct rte_mempool *mp,
		const struct rte_ub_mempool_supply_cfg *cfg);

/* Non-blocking. 1 = refill/pending work, 0 = idle/backoff, negative = stopped/error.
 * Calling this does not allocate packet objects or use a per-lcore cache. */
int rte_ub_mempool_supply_run(struct rte_mempool *mp);

/* A bounded control-plane snapshot. No per-packet diagnostics atomics. */
int rte_ub_mempool_supply_get_stats(struct rte_mempool *mp,
		struct rte_ub_mempool_supply_stats *stats);

/* Process-local runtime policy. Existing supply/stats ABI and the 64B control
 * protocol are unchanged. One control thread owns set_active/reclaim_run.
 * Pausing proactive supply still drains an outstanding ALLOC and leaves
 * nonblocking, demand-driven gets available. No configure() call is needed. */
#define RTE_UB_MEMPOOL_RUNTIME_SUPPLY_API 1
#define RTE_UB_MEMPOOL_RECLAIM_MAX_BLOCKS 128U
int rte_ub_mempool_supply_set_active(struct rte_mempool *mp, int active);

struct rte_ub_mempool_reclaim_stats {
	uint32_t supply_active, local_free, active_blocks, empty_blocks;
	uint32_t returning_blocks, outstanding, sb_chunks, unreclaimable_blocks;
	uint64_t submitted_blocks, failed_blocks;
};

/* Return at most max_blocks whole empty blocks, preserving keep_chunks free
 * chunks where possible. Objects in lcore caches are still allocated here:
 * their owning threads must flush those caches at safe points. FREE has no
 * acknowledgement: a positive result counts submissions, not master commits.
 * Returns submitted blocks (0 also means another reclaimer is busy), or error.
 * Does not wait for packet owners; partially occupied blocks are never moved. */
int rte_ub_mempool_reclaim_run(struct rte_mempool *mp,
		uint32_t keep_chunks, uint32_t max_blocks);
int rte_ub_mempool_reclaim_get_stats(struct rte_mempool *mp,
		struct rte_ub_mempool_reclaim_stats *stats);

/* Optional, process-local master diagnostics. No shared protocol changes. */
#define RTE_UB_MEMPOOL_BORROW_OBSERVE_API 1
#define RTE_UB_MEMPOOL_BORROW_NAME_LEN 64U
#define RTE_UB_MEMPOOL_BORROW_BEGIN 1U
#define RTE_UB_MEMPOOL_BORROW_END 2U

struct rte_ub_mempool_borrow_stats {
	uint64_t session_id;
	uint64_t timer_hz;
	uint64_t observed_cycles;
	uint64_t held_chunks;
	uint64_t peak_chunks;
	uint64_t granted_chunks_total;
	uint64_t returned_chunks_total;
	uint64_t episodes_total;
	uint64_t episode_start_cycles;
	uint64_t last_change_cycles;
	uint64_t lost_events;
	uint32_t requester;
	uint32_t owner;
	uint32_t sb_chunks;
	uint32_t chunk_stride;
	char requester_name[RTE_UB_MEMPOOL_BORROW_NAME_LEN];
	char owner_name[RTE_UB_MEMPOOL_BORROW_NAME_LEN];
};

struct rte_ub_mempool_borrow_event {
	uint32_t type;
	uint32_t reserved;
	uint64_t sequence;
	uint64_t cycles;
	uint64_t duration_cycles;
	struct rte_ub_mempool_borrow_stats stats;
};

/**
 * Enable master-side capacity observations, disabled by default.
 * Call after create(), before any scheduler/allocator operation. Only the
 * master can enable this facility (-EPERM otherwise). event_capacity must
 * be a power of two in [2, 65536]. No allocator policy or wire format changes.
 * Returns 0, -EINVAL, -EBUSY, -ENOMEM or -EPERM. A failed enable leaves the
 * observer disabled. The application must stop its diagnostic reader before
 * fini(); no observer API can be used during/after fini(). END events produced
 * inside fini() consequently cannot be collected afterwards: report held
 * capacity as incomplete before fini(), rather than claiming it was returned.
 */
int rte_ub_mempool_borrow_observe_enable(struct rte_mempool *mp,
				      uint32_t event_capacity);

/**
 * Pop BEGIN/END events. One diagnostic reader only (SPSC). Returns count or
 * a negative error; 0 means empty. Queue-full events increment lost_events
 * in every pair snapshot; counters remain exact even when events are lost.
 * Events are emitted for different physical hostnames, at held 0->positive
 * and positive->0 transitions. They describe granted capacity, not packets.
 */
int rte_ub_mempool_borrow_observe_get_events(struct rte_mempool *mp,
		struct rte_ub_mempool_borrow_event *events, uint32_t max_events);

/**
 * Read a consistent requester/owner capacity snapshot; all endpoint pairs
 * (including local ones) are available. Names, session and geometry are fixed
 * at enable time. held_chunks includes cached/idle capacity. Multiply by
 * chunk_stride for physical chunk-region bytes, not packet payload bytes.
 * timer cycles and durations are meaningful only on the master's timer.
 * Returns 0, -EINVAL, -ENODATA (disabled), or -EAGAIN (concurrent publication).
 */
int rte_ub_mempool_borrow_observe_get_pair(struct rte_mempool *mp,
		uint32_t requester, uint32_t owner,
		struct rte_ub_mempool_borrow_stats *stats);


/**
 * Stop the data path without freeing the pool.
 *
 * Sets the stop flag consulted by ALLOC waits, FREE retries and run().
 * Blocked rte_mempool_get() calls return -ESHUTDOWN, and rte_ub_mempool_run()
 * returns -ESHUTDOWN.  The application should call this before joining its
 * worker threads, then call rte_ub_mempool_fini().
 *
 * Idempotent.  It only stores an atomic flag, so it is safe to call from a
 * signal handler as long as @p mp is still valid (the application must stop
 * signalling before rte_ub_mempool_fini() frees the pool).
 */
void rte_ub_mempool_stop(struct rte_mempool *mp);

/**
 * Master-side scheduler: one pass over every endpoint's request ring,
 * up to UB_MEM_RUN_BURST messages per ring.  Returns the number of
 * processed messages, or -ESHUTDOWN after stop.
 *
 * The application owns the thread; only the master calls this function,
 * and only one thread at a time.
 */
int rte_ub_mempool_run(struct rte_mempool *mp);

/**
 * Stop the master scheduler (if running), flush all per-lcore caches,
 * return fully-free super-blocks, free the mempool, and release the
 * shared-memory transport created by rte_ub_mempool_create().
 *
 * Call rte_ub_mempool_stop() first, then join all worker threads, then call
 * this function.  No thread may be inside rte_mempool_get/put when it runs
 * (see the file-level contract).  After it returns the application must
 * not touch the pool or the transport.
 *
 * @return 0 on success, negative on invalid state.
 */
int rte_ub_mempool_fini(struct rte_mempool *mp);

#ifdef __cplusplus
}
#endif

#endif /* RTE_UB_MEMPOOL_H */
