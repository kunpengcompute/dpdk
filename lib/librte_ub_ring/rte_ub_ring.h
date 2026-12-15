/* SPDX-License-Identifier: BSD-3-Clause */

#ifndef RTE_UB_RING_H
#define RTE_UB_RING_H

/**
 * @file
 *
 * ub_ring: Pure data buffer transport over ubsmem shared memory (Layer 2),
 * built on top of ub_dsm.
 *
 * Layering: ub_ring -> ub_dsm -> ubsmem.
 *
 * ub_dsm owns: shm allocation (with the mem-chunk data region on provider
 * shms), shm ring layout (rx / request / response), metadata, and the
 * two-phase all-to-all handshake (META_READY then DATA_RING_READY).
 *
 * ub_ring owns the data-plane business:
 *  - buffer alloc/free from per-provider data rings (free-lists of packed
 *    {node_index, offset} elements pointing into each provider's chunk
 *    region)
 *  - the exclusive/shared slice split (shared_ratio) and the sharing level
 *    (node vs super-node), published by ub_ring in a dsm-reserved provider
 *    private area (ub_dsm does not interpret these values)
 *  - send: user writes the target provider's rx ring (mapped as the
 *    user's local tx view); provider receives by reading its own rx ring
 *  - return: the provider returns a buffer by writing the USER's request
 *    ring; the user's single collect lcore reads its own request rings
 *    and routes the packed elements back into the per-provider data rings
 *
 * No packet-buffer semantics — those belong to the layer above.
 */

#include <stdint.h>
#include <stdbool.h>
#include <stddef.h>

#include <rte_ring.h>
#include <rte_ub_dsm.h>

#ifdef __cplusplus
extern "C" {
#endif

/* ---- constants ---- */

#define UB_RING_MAX_NODES    UB_DSM_MAX_ENDPOINTS
#define UB_RING_MAX_QUEUES   UB_DSM_MAX_QUEUES
/* ub_ring's return path targets a single user endpoint today. Keep the
 * limit explicit so a multi-user config fails at init instead of
 * silently leaving buffers in the first user's request rings. */
#define UB_RING_MAX_USERS    1U
#define UB_RING_MAGIC        0x5542524E4752494EULL  /* "UBRINGRN" */

/* ---- per-buffer ownership header (prefix of every chunk) ---- */

/* The chunk prefix is owned by ub_dsm (UB_DSM_CHUNK_HDR_SIZE); ub_ring
 * uses its first 8B as the ownership word. Keep the old name as an
 * alias so the buffer-pointer helpers stay readable. */
#define UB_RING_BUF_HDR_SIZE UB_DSM_CHUNK_HDR_SIZE

/* per-buffer ownership header, written once by user_init, read-only
 * after. Bitfield node_index:8 | offset:56 (node_index in low 8 bits);
 * .val publishes the whole header in one 8B store (pi | offset<<8).
 * Ring elements are packed {pi<<56 | offset} via ub_ring_elem_pack() */
struct ub_ring_buf_hdr {
	union {
		struct {
			uint64_t node_index : 8;  /* owning provider node index */
			uint64_t offset     : 56; /* element offset from chunk area (bytes) */
		};
		uint64_t val; /* node_index | offset<<8: single 8B store */
	};
};

/* The app-visible buffer pointer sits UB_RING_BUF_HDR_SIZE past the
 * element base; the ownership header is right in front of it. */
static inline struct ub_ring_buf_hdr *
ub_ring_buf_hdr(const void *buf)
{
	return (struct ub_ring_buf_hdr *)((uintptr_t)buf -
			UB_RING_BUF_HDR_SIZE);
}

/* element base area + offset -> app-visible buffer pointer */
static inline void *
ub_ring_buf_ptr(void *area, uint64_t off)
{
	return (char *)area + off + UB_RING_BUF_HDR_SIZE;
}

/* app-visible buffer pointer -> element-base offset */
static inline uint64_t
ub_ring_buf_off(void *area, const void *buf)
{
	return (uint64_t)((const char *)buf - (const char *)area -
			UB_RING_BUF_HDR_SIZE);
}

/* ---- ring element codec (8+56 bit packing) ---- */

static inline void *
ub_ring_elem_pack(uint8_t node_index, uint64_t offset)
{
	uint64_t v = ((uint64_t)node_index << 56) |
		     (offset & 0x00FFFFFFFFFFFFFFULL);
	return (void *)(uintptr_t)v;
}

static inline uint8_t
ub_ring_elem_get_node(void *elem)
{
	return (uint8_t)((uintptr_t)elem >> 56);
}

static inline uint64_t
ub_ring_elem_get_offset(void *elem)
{
	return (uint64_t)((uintptr_t)elem & 0x00FFFFFFFFFFFFFFULL);
}

/* ---- opaque handle ---- */

struct rte_ub_ring_handle;

/* ---- role enum ---- */

enum ub_ring_role {
	UB_RING_ROLE_PROVIDER = 0,
	UB_RING_ROLE_USER     = 1,
};

/* Instance-wide scope of the provider shared slices. Orthogonal to
 * data_shared_ratio: the ratio controls how much memory is shared, the
 * level controls who may borrow it. */
enum rte_ub_ring_share_level {
	RTE_UB_RING_SHARE_LEVEL_SUPER_NODE = 0,
	RTE_UB_RING_SHARE_LEVEL_NODE       = 1,
};

/* ================================================================
 *  Provider API
 * ================================================================ */

/**
 * ub_ring provider configuration.
 *
 * This is ub_ring's own type; it does not contain or reuse
 * rte_ub_dsm_provider_cfg. rte_ub_ring_provider_init() builds the dsm
 * input from these fields internally.
 */
struct rte_ub_ring_provider_cfg {
	/* common topology / ring geometry (same meaning as in ub_dsm) */
	const char **provider_nodes;
	uint32_t nb_providers;
	const char **user_nodes;
	uint32_t nb_users;
	const char *region;
	const char *shm_prefix;
	uint32_t rx_ring_count;
	uint32_t rx_ring_depth;
	uint32_t req_ring_esize;
	uint32_t req_ring_depth;
	uint32_t resp_ring_esize;
	uint32_t resp_ring_depth;
	/* provider-only shm / chunk fields */
	uint32_t socket_id;
	uint32_t numa_id;
	uint32_t chunk_elt_size;
	uint32_t nb_chunks;
	/* ub_ring sharing policy */
	/**
	 * Percentage of this provider's non-reserved chunks placed in the
	 * shared slice (0..100). 0 means every queue keeps its exclusive
	 * share and no shared ring is populated. Orthogonal to
	 * data_share_level.
	 */
	uint32_t data_shared_ratio;
	/**
	 * enum rte_ub_ring_share_level: scope of the shared slice.
	 * SUPER_NODE (0) keeps the historical behavior and lets a queue
	 * borrow any provider's shared slice; NODE (1) restricts a queue
	 * to its target provider's own shared slice. Orthogonal to
	 * data_shared_ratio. All providers in one instance must use the
	 * same value.
	 */
	uint32_t data_share_level;
};

/**
 * Provider initialization.
 *
 * Builds a rte_ub_dsm_provider_cfg from cfg and calls
 * rte_ub_dsm_provider_init(), publishes the ub_ring sharing policy in a
 * dsm-reserved private area, then completes the data-plane handshake
 * (phase 2: DATA_RING_READY) once its own rx rings are live and every
 * peer has set its own bit.
 *
 * The provider owns the chunk (buffer) region. chunk_elt_size is the
 * size of one application element; ub_ring treats it as opaque and the
 * layer above owns its meaning. ub_dsm adds its own chunk header and
 * 64B alignment internally and publishes the real stride in the shm
 * meta, so every user reads the same value. All providers in one
 * instance must advertise the same chunk_elt_size and stride.
 * nb_chunks is the buffer count; it must
 * be at least 2 and a power of two because it is also the local data
 * ring depth (element 0 is reserved as the NULL terminator).
 *
 * ub_ring currently supports exactly one user endpoint. Each provider
 * must be on a different physical host (duplicate provider hostnames
 * are rejected by ub_dsm); a host may still run both a provider and the
 * user process.
 *
 * @param cfg  ub_ring provider config: common topology/ring geometry
 *             (pn/un lists, region, shm_prefix, rx ring count+depth,
 *             request/response ring esize+depth), provider-only shm/chunk
 *             fields (socket, numa, chunk_elt_size, nb_chunks), and the
 *             ub_ring policy fields (data_shared_ratio, data_share_level).
 *             The ratio sets how much of the chunk area is in the shared
 *             slice; the level sets whether queues may borrow shared
 *             buffers from providers other than their target. The two are
 *             orthogonal. All providers in one instance must use the same
 *             data_share_level.
 * @return handle on success, NULL on error
 */
struct rte_ub_ring_handle *
rte_ub_ring_provider_init(const struct rte_ub_ring_provider_cfg *cfg);

/* ================================================================
 *  User API
 * ================================================================ */

/**
 * ub_ring user configuration.
 *
 * This is ub_ring's own type; it does not reuse rte_ub_dsm_user_cfg.
 * rte_ub_ring_user_init() builds the dsm input from these fields
 * internally.
 */
struct rte_ub_ring_user_cfg {
	/* common topology / ring geometry (same meaning as in ub_dsm) */
	const char **provider_nodes;
	uint32_t nb_providers;
	const char **user_nodes;
	uint32_t nb_users;
	const char *region;
	const char *shm_prefix;
	uint32_t rx_ring_count;
	uint32_t rx_ring_depth;
	uint32_t req_ring_esize;
	uint32_t req_ring_depth;
	uint32_t resp_ring_esize;
	uint32_t resp_ring_depth;
};

/**
 * User initialization.
 *
 * Builds a rte_ub_dsm_user_cfg from cfg and calls
 * rte_ub_dsm_user_init(). The user has no provider-only fields; the
 * common topology/ring geometry is read from the ub_ring user config.
 * It then:
 *  - for every provider endpoint, resolves its chunk region (base /
 *    elt_size / count are read from the provider shm meta — the user
 *    does NOT pass elt_size) and reads the ub_ring provider metadata
 *    from the dsm-reserved private area
 *  - creates the per-provider local data rings (exclusive slice) and
 *    shared rings (shared slice), populating every provider's chunks
 *  - maps every provider's rx rings as the local tx view
 *  - completes the phase-2 handshake
 *
 * All providers must advertise the same chunk_elt_size/chunk_stride;
 * initialization fails on a geometry mismatch, because a TX queue may
 * borrow any provider's shared slice.
 *
 * Exactly one user endpoint is supported. Its own rx_ring_count may be
 * 0 (demo2 configures 0); it reads each provider's queue count from its
 * meta. The provider's EXCLUSIVE slice is split into one contiguous data
 * ring per provider queue; the SHARED slice remains one ring per provider.
 *
 * The user also reads every provider's ub_ring metadata (private area)
 * and fails if the providers do not all advertise the same
 * data_share_level.
 * The level is orthogonal to data_shared_ratio: a nonzero ratio still
 * populates each provider's shared ring in NODE mode, but only queues
 * targeting that provider may allocate from it. SUPER_NODE additionally
 * allows borrowing any other provider's shared slice.
 *
 * @param cfg  ub_ring user config: common topology and ring geometry
 *             (pn/un lists, region, shm_prefix, rx ring count+depth,
 *             request/response ring esize+depth). The user has no
 *             provider-only or chunk fields.
 * @return handle on success, NULL on error
 */
struct rte_ub_ring_handle *
rte_ub_ring_user_init(const struct rte_ub_ring_user_cfg *cfg);

#define RTE_UB_RING_HAS_USER_LOCATION 1

/**
 * As above, with explicit socket and NUMA IDs for the user's local shm.
 * NULL selects automatic placement, as in rte_ub_ring_user_init().
 * An explicit allocation failure never falls back to automatic placement.
 * The caller retains ownership of location, used only during this call.
 */
struct rte_ub_ring_handle *
rte_ub_ring_user_init_ex(const struct rte_ub_ring_user_cfg *cfg,
		const struct rte_ub_user_location *location);

/* ================================================================
 *  Common API — all take handle from init
 * ================================================================ */

int rte_ub_ring_get_node_index(struct rte_ub_ring_handle *h, uint32_t *idx);
int rte_ub_ring_get_peer_index(struct rte_ub_ring_handle *h,
			       const char *hostname, uint32_t *idx);

/**
 * Return 1 when this handle is a provider endpoint, 0 when it is the user
 * endpoint, -EINVAL on bad arguments.
 */
int rte_ub_ring_is_provider(struct rte_ub_ring_handle *h);

/**
 * Get the number of endpoints in the process-endpoint mesh
 * (providers first, then users — see ub_dsm). Valid node indexes are
 * 0..nb_nodes-1. Useful for splitting the node set across workers.
 */
uint32_t rte_ub_ring_get_nb_nodes(struct rte_ub_ring_handle *h);

/**
 * Return 1 when endpoint idx runs on the same physical node as this
 * process, 0 when it is remote. The comparison is the endpoint's
 * node_name (the hostname written by ub_dsm), so it is stable for the
 * whole lifetime of the handle.
 *
 * @return 1 local, 0 remote, -EINVAL on bad arguments
 */
int rte_ub_ring_node_is_local(struct rte_ub_ring_handle *h, uint32_t idx);

/**
 * Get an endpoint's hostname by endpoint index.
 *
 * @return 0 on success, -EINVAL on error
 */
int rte_ub_ring_get_node_name(struct rte_ub_ring_handle *h,
			      uint32_t idx, char *buf, uint32_t len);

int rte_ub_ring_get_queue_mapping(struct rte_ub_ring_handle *h,
				  uint32_t provider_node_index,
				  uint32_t sub_queue,
				  uint32_t *tx_queue_id,
				  uint32_t *rx_queue_id);

/** O(1) reverse lookup: global queue_id → provider node_index */
uint32_t rte_ub_ring_queue_to_provider(struct rte_ub_ring_handle *h,
				       uint32_t queue_id);

uint32_t rte_ub_ring_get_total_queues(struct rte_ub_ring_handle *h);

/**
 * Get the total number of buffers across all providers (sum of each
 * provider's chunk count). Note that chunk 0 of each provider is
 * reserved, so the number of allocatable buffers is one less per
 * provider. Useful for sizing per-handle pools.
 */
uint32_t rte_ub_ring_get_total_bufs(struct rte_ub_ring_handle *h);

/**
 * Allocate a buffer for a queue using the full three-level policy
 * (user only):
 *
 *  1. the queue's exclusive share, through its per-{provider, queue}
 *     single-owner cache;
 *  2. the target provider's shared slice, through the rxq's 512-entry
 *     L2 cache;
 *  3. another provider's shared slice, through the rxq's 512-entry L3
 *     cache, but only when the instance sharing level is SUPER_NODE.
 *     NODE mode stops after level 2.
 *
 * L2/L3 refills are 512-wide. To avoid parking a finished burst's prefetch,
 * 256 consecutive level-1 hits return both caches, and 256 consecutive
 * level-1 or level-2 hits return L3.
 *
 * The shared ratio and level are orthogonal: ratio 0 leaves levels 2/3
 * empty, while NODE with a nonzero ratio still uses the target provider's
 * own shared slice.
 *
 * @param queue_id global queue id, as returned by
 *        rte_ub_ring_get_queue_mapping() or in 0..get_total_queues()-1.
 *        The queue's provider is the target; level 1 is sized by that
 *        provider's exclusive slice divided by its queue count.
 * @param provider_index
 *        On success, set to the provider endpoint index that owns the
 *        returned buffer. It may differ from the queue's target in
 *        SUPER_NODE mode. May be NULL if the caller does not need it.
 *
 * Level 1 has one sender per {provider, queue}: a bulk dequeue of 512
 * fills its cache, then most calls are an array pop. The same sender owns
 * the queue's L2/L3 caches. The queue data rings are MP/SC
 * (RING_F_SC_DEQ): collect/free paths may enqueue from multiple threads,
 * but only the queue's owning sender may dequeue. The caller must not call
 * this for the same queue from two threads concurrently.
 *
 * The PMD uses the reported owner to build the packed {pi, offset} ring
 * element without reading the buffer's ownership header. Allocation is
 * silent on failure.
 *
 * Returns the app-visible pointer (element base + 64B ownership header),
 * or NULL when all applicable levels are empty.
 */
void *rte_ub_ring_alloc_buf_ex(struct rte_ub_ring_handle *h,
			       uint32_t queue_id,
			       uint32_t *provider_index);

/**
 * Free a buffer back to its owning provider queue's local data ring
 * (exclusive) or the shared ring (user). Ownership is read from the
 * buffer's 64B header (O(1), no node scan).
 */
void rte_ub_ring_free_buf(struct rte_ub_ring_handle *h, void *buf);

/**
 * Return a FINAL packed {pi, offset} element to the appropriate free
 * list (user side). No 64B header read — the element already carries
 * the owning pi. Exclusive elements go to the owning queue's single-owner
 * allocation cache when called on that queue's sender lcore; otherwise
 * they go to the queue's data ring. Shared elements go to the shared ring.
 */
void rte_ub_ring_free_elem_cached(struct rte_ub_ring_handle *h,
				  void *elem);

/**
 * Return a used buffer. Role-aware routing:
 *  - provider handle: the buffer is packed {node_index, offset} (from
 *    the buffer's 64B header) and enqueued to the USER's request ring
 *    — the new return path (return ring is gone). The user's single
 *    collect lcore picks it up.
 *  - user handle: goes straight back to the owning provider queue's LOCAL
 *    data ring (exclusive) or the shared ring (MP, concurrent with
 *    collect).
 */
void rte_ub_ring_return_buf(struct rte_ub_ring_handle *h, void *buf);

/**
 * Return a batch of used buffers. Same role-aware routing as
 * rte_ub_ring_return_buf().
 *
 * Returns the number of buffers enqueued from the start of @p bufs. If
 * less than @p nb, the remaining tail was not accepted and the caller must
 * retry it later. There is no internal retry FIFO in ub_ring.
 *
 * Provider handles: the caller is the drain path; keep the unsent tail in
 * a caller-owned staging array and drain it before pulling new buffers.
 * User handles: per-queue data rings / shrd_e are sized to their share, so
 * a valid return normally enqueues the whole batch.
 */
uint16_t rte_ub_ring_return_burst(struct rte_ub_ring_handle *h, void **bufs,
				  uint16_t nb);

/**
 * Collect (single thread): SC-dequeue this endpoint's OWN request rings
 * (one slot per peer endpoint — the return path) and route the packed
 * {pi, offset} elements into pi's per-queue data ring / shared ring,
 * grouped by (owner, slice, queue) into one bulk MP enqueue per run. This
 * is the entire collect pipeline — the mid-ring two-stage design is gone.
 *
 * @return number of buffers collected (0 = idle)
 */
uint64_t rte_ub_ring_collect(struct rte_ub_ring_handle *h);

/**
 * Get the application element size a provider advertised (the value
 * passed to ub_dsm as chunk_elt_size). ub_ring treats it as an opaque
 * byte count; the layer above owns its meaning.
 */
uint32_t rte_ub_ring_get_data_elt_size(struct rte_ub_ring_handle *h,
				       uint32_t provider_node_index);

/**
 * Get the real internal chunk stride ub_dsm uses
 * (UB_DSM_CHUNK_HDR_SIZE + the 64B-aligned element area). This is the
 * value to use for pointer arithmetic.
 */
uint32_t rte_ub_ring_get_data_elt_stride(struct rte_ub_ring_handle *h,
					 uint32_t provider_node_index);

/**
 * Get a provider's chunk region base address (== its data buffer area).
 */
void *rte_ub_ring_get_data_buf_area(struct rte_ub_ring_handle *h,
				    uint32_t provider_node_index);

/**
 * Send burst of FINAL packed elements (non-MPMC path).
 * Pairs with rte_ub_ring_recv_burst().
 */
uint16_t rte_ub_ring_send_burst(struct rte_ub_ring_handle *h,
				uint32_t queue_id, void **elems, uint16_t nb);

/**
 * Receive multiple ring elements via an RX ring (provider side: reads
 * its own rx ring; user side with 0 rx rings returns 0).
 */
uint16_t rte_ub_ring_recv_burst(struct rte_ub_ring_handle *h,
				uint32_t queue_id, void **elems, uint16_t nb);

/* ================================================================
 *  MPMC support (user side — shadow rings for multi-threaded access)
 * ================================================================ */

/**
 * Enable MPMC shadow rings for this handle.
 *  - shadow_tx: MP/SC — n send-side lcores enqueue, flush lcore dequeues
 */
int rte_ub_ring_enable_mpmc(struct rte_ub_ring_handle *h);
bool rte_ub_ring_is_mpmc_enabled(struct rte_ub_ring_handle *h);

/**
 * MPMC send of FINAL packed elements: enqueue to shadow_tx[qid] as-is.
 */
uint16_t rte_ub_ring_mp_send_burst(struct rte_ub_ring_handle *h,
				   uint32_t qid, void **elems, uint16_t nb);

/**
 * Flush TX: move all from shadow_tx[qid] → the target provider's rx
 * ring (the local tx view). Single-threaded caller only.
 *
 * @return number of elements actually moved (0 = shadow empty / idle)
 */
uint64_t rte_ub_ring_flush_tx(struct rte_ub_ring_handle *h, uint32_t qid);

/**
 * Flush TX for all queues, retrying until every shadow_tx ring is
 * empty; gives up with a warning after ~1s without progress. Use at
 * teardown. Single-threaded caller only.
 */
void rte_ub_ring_flush_tx_all(struct rte_ub_ring_handle *h);

/** Initialization-only snapshot. app_bytes is the live requested size of
 * caller-tracked libc allocations (not DPDK objects). Reports UB ownership
 * separately from peer mappings, native EAL heap used/reserved and tracked
 * local allocations. Call after pools/PMD/worker preparation, before traffic.
 * Does not measure RSS or SDK-internal allocations. INFO log level required.
 */
void rte_ub_ring_dump_memory(struct rte_ub_ring_handle *h, uint64_t app_bytes);

/** Control-path only: register/release non-EAL anonymous mappings owned by
 * this handle. Exactly one registration and release per mapping; do not pass
 * UB mappings or EAL allocations. Not a concurrent fast-path accounting API.
 */
void rte_ub_ring_account_local_mmap(struct rte_ub_ring_handle *h, int64_t bytes);

/** Clean up the entire ub_ring subsystem (also tears down ub_dsm). */
void rte_ub_ring_fini(struct rte_ub_ring_handle *h);

#ifdef __cplusplus
}
#endif

#endif /* RTE_UB_RING_H */
