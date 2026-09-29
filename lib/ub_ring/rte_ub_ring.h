/* SPDX-License-Identifier: BSD-3-Clause */

#ifndef RTE_UB_RING_H
#define RTE_UB_RING_H

/**
 * @file
 *
 * ub_ring: Pure data buffer transport over ubsmem shared memory (Layer 2).
 *
 * Provides provider/user init, buffer alloc/free from data rings,
 * and void* send/recv with {node_index, offset} conversion.
 * No mbuf or mempool — that is Layer 3's responsibility.
 */

#include <stdint.h>
#include <stdbool.h>
#include <stddef.h>

#include <rte_ring.h>

#ifdef __cplusplus
extern "C" {
#endif

/* ---- constants ---- */

#define UB_RING_MAX_NODES    256
#define UB_RING_MAX_QUEUES   512
#define UB_RING_MAGIC        0x5542524E4752494EULL  /* "UBRINGRN" */
#define UB_RING_VERSION      0x00030000  /* bumped on meta layout change:
					   * mixed-version endpoints fail
					   * the wait_meta handshake instead
					   * of misreading queue_offsets */

/* ---- metadata structure (in shared memory) ---- */

#define UB_RING_STATE_META_READY       (1U << 0)
#define UB_RING_STATE_DATA_RING_READY  (1U << 1)

struct ub_ring_metadata {
	uint64_t magic;
	uint32_t version;
	uint32_t nb_nodes;
	uint32_t nb_queues;
	uint32_t node_index;
	uint32_t queue_depth;
	uint32_t state;                    /* bitmask: meta_ready | data_ring_ready */
	uint32_t data_elt_size;            /* size of each buffer element */
	uint32_t data_nb_bufs;             /* number of buffers */
	uint32_t data_shared_ratio;        /* shared slice % (0..100), written by
					    * provider_init, read by user_init */
	uint64_t data_ring_offset;         /* return ring offset from shm base */
	uint64_t total_size;
	uint64_t ring_area_offset;         /* tx/rx ring area offset from shm base */
	uint64_t ring_area_size;           /* tx/rx ring area total size */
	char     node_name[64];            /* this node's hostname (for validation) */
	uint64_t queue_offsets[];          /* [rx_offsets...][tx_offsets...] */
} __rte_aligned(64);

/* ---- per-buffer ownership header (128B prefix of every element) ---- */

#define UB_RING_BUF_HDR_SIZE 64

/* per-buffer ownership header, written once by user_init, read-only
 * after. Bitfield node_index:8 | offset:56 (node_index in low 8 bits);
 * .val publishes the whole header in one 8B store (pi | offset<<8).
 * Ring elements are packed {pi<<56 | offset} via ub_ring_elem_pack() */
struct ub_ring_buf_hdr {
	union {
		struct {
			uint64_t node_index : 8;  /* owning provider node index */
			uint64_t offset     : 56; /* element offset from data_buf_area (bytes) */
		};
		uint64_t val; /* node_index | offset<<8: single 8B store */
	};
};

/* The app-visible buffer pointer sits UB_RING_BUF_HDR_SIZE past the
 * element base; the ownership header is right in front of it. */
static inline struct ub_ring_buf_hdr *
ub_ring_buf_hdr(const void *buf)
{
	return (struct ub_ring_buf_hdr *)((const char *)buf -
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

/* ================================================================
 *  Provider API
 * ================================================================ */

/**
 * Provider initialization.
 *
 * Creates own ubsmem shm, initializes tx/rx rings, writes metadata,
 * registers in bootstrap. Waits for bootstrap READY before mapping
 * peer shms. Data ring area left uninitialized for user.
 *
 * @param provider_nodes  Provider node hostnames (self must be included)
 * @param nb_providers    Number of provider nodes
 * @param user_nodes      User node hostnames (NULL if nb_users==0)
 * @param nb_users        Number of user nodes
 *
 * NOTE: provider_nodes and user_nodes are merged into ONE sorted,
 * deduplicated node list — a host may appear in both lists (one node
 * can be provider AND user at once). Node indexes derive from the
 * sorted list; every endpoint must pass the same node NAME SET (order
 * does not matter) or the shm layouts will not match.
 * Exactly ONE user node is required: nb_users must be 1, and this
 * provider's own hostname must be in provider_nodes (validated at
 * init). The provider also validates each mapped peer's shm metadata
 * (nb_nodes/node_index/node_name) against its own merged list during
 * the handshake and fails fast on mismatch.
 * @param region          ubsmem region name
 * @param shm_prefix      shm name prefix ("{prefix}_{hostname}")
 * @param shm_size        Shared memory size in bytes
 * @param nb_queues       Number of queues per direction
 * @param queue_depth     Ring element count (must be power of 2)
 * @param socket_id       ubsmem socket id for this provider's own shm allocation
 * @param numa_id         ubsmem numa id for this provider's own shm allocation
 * @param shared_ratio    % of this provider's data buffers that other nodes
 *                        may borrow (0..100), written into the shm meta and
 *                        honored by user_init when it splits each provider's
 *                        buffers into an exclusive slice (data ring) and a
 *                        shared slice (shared ring, borrowed by other TX
 *                        paths)
 * @return handle on success, NULL on error
 */
struct rte_ub_ring_handle *
rte_ub_ring_provider_init(const char **provider_nodes, uint32_t nb_providers,
			  const char **user_nodes, uint32_t nb_users,
			  const char *region, const char *shm_prefix,
			  size_t shm_size, uint32_t nb_queues,
			  uint32_t queue_depth, uint32_t socket_id,
			  uint32_t numa_id, uint32_t shared_ratio);

/* ================================================================
 *  User API
 * ================================================================ */

/**
 * User initialization.
 *
 * Maps all provider shms via bootstrap, initializes data rings on each
 * provider shm, populates free buffers, collects tx/rx ring pointers.
 *
 * @param provider_nodes  Provider node hostnames
 * @param nb_providers    Number of provider nodes
 * @param user_nodes      User node hostnames (self must be included)
 * @param nb_users        Number of user nodes
 *
 * NOTE: provider_nodes and user_nodes are merged into ONE sorted,
 * deduplicated node list — a host may appear in both lists (one node
 * can be provider AND user at once). Node indexes derive from the
 * sorted list; every endpoint must pass the same node NAME SET (order
 * does not matter) or the shm layouts will not match.
 * Exactly ONE user node is required: nb_users must be 1, and it must be
 * THIS host's hostname — user_init validates that gethostname() matches
 * user_nodes[0] and fails with EINVAL otherwise (a provider-side process
 * calling user_init is a topology error). During the handshake it also
 * validates every mapped provider's shm metadata (nb_nodes/node_index/
 * node_name) against its own merged list and fails fast on mismatch,
 * and requires that all provider_nodes materialized (nb_prov == np).
 * On a dual-role node (its own name in provider_nodes) the user side
 * initializes its OWN provider shm's data ring like any other provider
 * — it is never skipped.
 * @param region          ubsmem region name
 * @param shm_prefix      shm name prefix
 * @param data_elt_size   Size of each data ring buffer element
 * @return handle on success, NULL on error
 */
struct rte_ub_ring_handle *
rte_ub_ring_user_init(const char **provider_nodes, uint32_t nb_providers,
		      const char **user_nodes, uint32_t nb_users,
		      const char *region, const char *shm_prefix,
		      uint32_t data_elt_size);

/* ================================================================
 *  Common API — all take handle from init
 * ================================================================ */

int rte_ub_ring_get_node_index(struct rte_ub_ring_handle *h, uint32_t *idx);
int rte_ub_ring_get_peer_index(struct rte_ub_ring_handle *h,
			       const char *hostname, uint32_t *idx);

/**
 * Get the number of nodes in the merged, deduplicated node list
 * (valid merged node indexes are 0..nb_nodes-1; see
 * rte_ub_ring_get_node_index()). Useful for splitting the node set
 * across multiple collect_fetch threads.
 */
uint32_t rte_ub_ring_get_nb_nodes(struct rte_ub_ring_handle *h);

/**
 * Get a node's hostname by node index (index in the merged,
 * deduplicated node list — see rte_ub_ring_get_node_index() /
 * rte_ub_ring_get_peer_index()). Unlike indexing the caller's own
 * provider array, this is safe once a node appears in BOTH lists or
 * the lists arrive in a different order on each end.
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
 * Get the total number of data-ring buffers across all providers
 * (sum of each provider's data ring depth). 0 if no providers ready.
 * Useful for sizing per-handle pools (e.g. a mempool that must hold
 * every in-flight buffer at once).
 */
uint32_t rte_ub_ring_get_total_bufs(struct rte_ub_ring_handle *h);

/**
 * Allocate a buffer from a provider's EXCLUSIVE slice (user only).
 * Returns the app-visible pointer: element base + 128B ownership
 * header (see ub_ring_buf_hdr()).
 *
 * Each provider's buffers are split into an exclusive slice (only
 * alloc_buf() may hand them out) and a shared slice (only
 * alloc_buf_shared() may hand them out). The split is fixed by the
 * provider's shared_ratio at init — user_init populates both slices
 * from the provider shm meta.
 */
void *rte_ub_ring_alloc_buf(struct rte_ub_ring_handle *h,
			    uint32_t provider_node_index);

/**
 * Allocate a buffer from a provider's SHARED slice (user only) — the
 * slice any TX path may borrow from, unlike alloc_buf() which only
 * returns the provider's own exclusive buffers. Same app-visible
 * pointer semantics as alloc_buf(). Returns NULL when the provider's
 * shared slice is empty (e.g. the provider set shared ratio 0).
 */
void *rte_ub_ring_alloc_buf_shared(struct rte_ub_ring_handle *h,
				   uint32_t provider_node_index);

/**
 * Free a buffer back to local data ring (user) or return ring (provider).
 * Ownership is read from the buffer's 128B header (O(1), no node scan).
 */
void rte_ub_ring_free_buf(struct rte_ub_ring_handle *h, void *buf);

/**
 * Return a FINAL packed {pi, offset} element to this lcore's alloc
 * cache (user side). No 128B header read — the element already
 * carries the owning pi. The cache never overflows by design (1024
 * slots > 512 refill + one burst's max failed returns), so nothing is
 * flushed to the data ring. Intended for failure paths: freshly
 * packed elements go straight back to the caller's per-lcore cache,
 * so the next alloc_buf on this lcore reuses them without a ring
 * round trip.
 */
void rte_ub_ring_free_elem_cached(struct rte_ub_ring_handle *h,
				  void *elem);

/**
 * Return a used buffer. Role-aware routing:
 *  - user handle: the buffer goes straight back to its owning provider's
 *    LOCAL data ring (MP, concurrent with collect) — the shared return
 *    ring is strictly provider→user and is never written from the user
 *    side, even on a dual-role node.
 *  - provider handle: packed {node_index, offset} (from the buffer's
 *    128B header) is enqueued to the CALLING provider's own return ring,
 *    independent of which provider owns the buffer. Return rings are
 *    SPSC: only the provider's drain lcore may call this (any other
 *    caller must be serialized with it, e.g. at teardown).
 */
void rte_ub_ring_return_buf(struct rte_ub_ring_handle *h, void *buf);

/**
 * Return a batch of used buffers. Same role-aware routing as
 * rte_ub_ring_return_buf(): on a user handle, runs of consecutive
 * same-owner buffers are bulk-inserted into that provider's local data
 * ring (one MP enqueue per run); on a provider handle, the batch is
 * packed into the calling provider's own return ring with one bulk SP
 * enqueue.
 */
void rte_ub_ring_return_burst(struct rte_ub_ring_handle *h, void **bufs,
			      uint16_t nb);

/**
 * Collect stage 1 (fetch): move buffers from ONE node's REMOTE return
 * ring into that node's local mid ring (each node has its own mid ring,
 * created by rte_ub_ring_enable_mpmc()). Run on its own lcore — this is
 * where all the non-cacheable remote reads happen; everything else here
 * is a local SP enqueue. One 512-batch per call (bounded).
 *
 * Multiple fetch threads may run concurrently as long as every node's
 * mid ring keeps EXACTLY ONE producer: the per-node mid ring is
 * SP_ENQ|SC_DEQ, so split the node set across the fetch threads with no
 * overlap (each node_index belongs to at most one fetch thread).
 *
 * @param h           handle from init
 * @param node_index  merged node index whose return ring to fetch
 * @return number of buffers fetched (0 = idle)
 */
uint64_t rte_ub_ring_collect_fetch(struct rte_ub_ring_handle *h,
				   uint32_t node_index);

/**
 * Collect stage 2 (dispatch): for every node's mid ring, SC-dequeue one
 * 512-batch and route the packed {pi, offset} elements into pi's local
 * data ring (AS-IS — all rings share one element format). Pure local
 * work; run on its own lcore. Single-threaded: it is the only consumer
 * of every mid ring.
 *
 * @return number of buffers dispatched (0 = idle)
 */
uint64_t rte_ub_ring_collect_dispatch(struct rte_ub_ring_handle *h);

/**
 * Serial combined fetch+dispatch (e.g. for teardown). Requires
 * rte_ub_ring_enable_mpmc() — the mid rings live with the shadow rings.
 * Fetches every node's return ring once, then runs one dispatch pass.
 *
 * @return total number of buffers collected
 */
uint64_t rte_ub_ring_collect(struct rte_ub_ring_handle *h);

/**
 * Get the data element size for a provider's data ring.
 */
uint32_t rte_ub_ring_get_data_elt_size(struct rte_ub_ring_handle *h,
				       uint32_t provider_node_index);

/**
 * Get a provider's data ring buffer area base address.
 */
void *rte_ub_ring_get_data_buf_area(struct rte_ub_ring_handle *h,
				    uint32_t provider_node_index);

/**
 * Send burst of FINAL packed elements (non-MPMC path).
 * Pairs with rte_ub_ring_recv_burst().
 * Elements must already be in the final packed {node_index, offset}
 * form (see ub_ring_elem_pack()) — they are enqueued as-is, no
 * re-encoding.
 *
 * @param elems  array of packed {node_index, offset} elements
 */
uint16_t rte_ub_ring_send_burst(struct rte_ub_ring_handle *h,
				uint32_t queue_id, void **elems, uint16_t nb);

/**
 * Receive multiple ring elements via an RX ring.
 *
 * Elements are returned in the raw packed {node_index, offset} form —
 * rings are pure 8B-value pipes and decoding is the caller's job.
 * Callers that want buffer pointers must decode with
 * ub_ring_elem_get_node()/ub_ring_elem_get_offset()/ub_ring_buf_ptr().
 *
 * @param h         handle from init
 * @param queue_id  global RX queue_id
 * @param elems     [out] array for received packed elements
 * @param nb        maximum number to receive
 * @return number of elements actually received
 */
uint16_t rte_ub_ring_recv_burst(struct rte_ub_ring_handle *h,
				uint32_t queue_id, void **elems, uint16_t nb);

/* ================================================================
 *  MPMC support (user side — shadow rings for multi-threaded access)
 * ================================================================ */

/**
 * Enable MPMC shadow rings for this handle.
 * Creates local shadow rings per queue:
 *  - shadow_tx: MP/SC — n send-side lcores enqueue, flush lcore dequeues
 *  - shadow_rx: SP/MC — flush lcore enqueues, rx-side lcores dequeue
 */
int rte_ub_ring_enable_mpmc(struct rte_ub_ring_handle *h);
bool rte_ub_ring_is_mpmc_enabled(struct rte_ub_ring_handle *h);

/**
 * MPMC send of FINAL packed elements: enqueue to shadow_tx[qid] as-is.
 * Pairs with rte_ub_ring_mc_recv_burst().
 * Elements must already be in the final packed {node_index, offset}
 * form (see ub_ring_elem_pack()) — no re-encoding on the hot path.
 */
uint16_t rte_ub_ring_mp_send_burst(struct rte_ub_ring_handle *h,
				   uint32_t qid, void **elems, uint16_t nb);

/**
 * MPMC recv (multi-consumer safe): dequeue from shadow_rx[qid].
 * Same raw packed {node_index, offset} element semantics as
 * rte_ub_ring_recv_burst() — decode with ub_ring_elem_* helpers.
 */
uint16_t rte_ub_ring_mc_recv_burst(struct rte_ub_ring_handle *h,
				   uint32_t qid, void **elems, uint16_t nb);

/**
 * Flush TX: move all from shadow_tx[qid] → real tx_ring[qid].
 * Single-threaded caller only.
 *
 * @return number of elements actually moved (0 = shadow empty / idle)
 */
uint64_t rte_ub_ring_flush_tx(struct rte_ub_ring_handle *h, uint32_t qid);

/**
 * Flush TX for all queues, retrying until every shadow_tx ring is
 * empty; gives up with a warning after ~1s without progress (peer
 * done consuming). Use at teardown (after the flush worker stopped).
 * Single-threaded caller only.
 */
void rte_ub_ring_flush_tx_all(struct rte_ub_ring_handle *h);

/**
 * Flush RX: move all from real rx_ring[qid] → shadow_rx[qid].
 * Single-threaded caller only.
 */
void rte_ub_ring_flush_rx(struct rte_ub_ring_handle *h, uint32_t qid);

/**
 * Clean up the entire ub_ring subsystem.
 */
void rte_ub_ring_fini(struct rte_ub_ring_handle *h);

#ifdef __cplusplus
}
#endif

#endif /* RTE_UB_RING_H */
