/* SPDX-License-Identifier: BSD-3-Clause */

#ifndef RTE_UB_DSM_H
#define RTE_UB_DSM_H

/**
 * @file
 *
 * ub_dsm: Shared-memory + topology + readiness layer between ub_ring and
 * ubsmem.
 *
 * Responsibilities:
 *  - create/allocate this endpoint's ubsmem shm (provider also owns the
 *    mem-chunk data region; user's shm has every region except chunks)
 *  - lay out all rings inside the shm (rx / request / response), writing
 *    per-region base/count/depth/element-size into the shm metadata
 *  - two-phase all-to-all handshake: phase 1 = every peer shm exists and
 *    is META_READY; phase 2 = every peer shm is DATA_RING_READY
 *  - expose the shm base + endpoint information; it does NOT hide the
 *    pointers — ub_ring reads the metadata / rings directly.
 *
 * Layering: ub_ring -> ub_dsm -> ubsmem.
 *
 * Endpoint model: communication endpoints are PROCESSES, not nodes.
 * A node running a provider process AND a user process contributes two
 * endpoints. Every endpoint gets a global endpoint_index (0..N-1,
 * providers first, then users) and writes it into its own metadata.
 *
 * Every shm holds a FULL mesh of N request rings + N response rings,
 * indexed by SENDER endpoint_index:
 *   - B's request_ring[i]  = the slot process i writes when sending a
 *                            request to B  (i -> B)
 *   - A's response_ring[j] = the slot process j writes when replying to
 *                            A (j -> A); A reads its own response_ring
 * Each slot has exactly one producer and one consumer (SP/SC).
 *
 * Note: ub_ring currently uses the request-ring slots as the
 * provider->user return channel and does not use the response rings.
 * The response-ring fields remain part of the shared layout so future
 * request/response users can attach to the same metadata version.
 */

#include <stdint.h>
#include <stdbool.h>
#include <stddef.h>

#include <rte_ring.h>

#ifdef __cplusplus
extern "C" {
#endif

/* ---- constants ---- */

#define UB_DSM_MAX_ENDPOINTS 256
#define UB_DSM_MAX_QUEUES    512
#define UB_DSM_MAGIC         0x554442534D444E47ULL  /* "UBSMDNG" */
#define UB_DSM_VERSION       0x00010004
#define UB_DSM_NAME_LEN      64
/* shm name = "<prefix>_e<endpoint_index>"; leave room for the
 * suffix and the terminating NUL. */
#define UB_DSM_SHM_NAME_LEN  128

/* Per-chunk layout owned by ub_dsm: every chunk starts with a private
 * header (ub_ring uses its first 8B for the {node_index, offset}
 * ownership word) and the application element area follows, aligned to
 * a DPDK cache line, including 128-byte aligned mbufs on generic Arm. */
#define UB_DSM_CHUNK_HDR_SIZE 64
#define UB_DSM_CHUNK_ALIGN    RTE_CACHE_LINE_SIZE

/* ring sync flags for the shm rings: every shm ring is SP/SC
 * (one producer endpoint + one consumer endpoint) */
#define UB_DSM_RING_FLAGS    (RING_F_SP_ENQ | RING_F_SC_DEQ)

/* ---- metadata structure (in shared memory) ---- */

#define UB_DSM_STATE_META_READY      (1U << 0)
#define UB_DSM_STATE_DATA_RING_READY (1U << 1)

struct ub_dsm_metadata {
	uint64_t magic;
	uint32_t version;
	/* topology */
	uint32_t nb_endpoints;        /* total process endpoints (P+U) */
	uint32_t nb_providers;
	uint32_t nb_users;
	uint32_t endpoint_index;      /* this endpoint's global index */
	uint32_t is_provider;         /* 1 = this shm belongs to a provider */
	/* per-region layout (fixed order: meta -> rx -> request -> response
	 * -> private -> chunks). rx/request/response ring sizes are computed
	 * from count*depth*memsize; the private area may exist on any shm,
	 * while the chunk region only exists on provider shms */
	uint32_t rx_ring_count;
	uint32_t rx_ring_depth;
	uint32_t rx_ring_esize;       /* element size, bytes (rx=8B) */
	uint32_t req_ring_count;      /* = nb_endpoints (full mesh) */
	uint32_t req_ring_depth;
	uint32_t req_ring_esize;      /* configurable; demo2 = 8B */
	uint32_t resp_ring_count;     /* = nb_endpoints */
	uint32_t resp_ring_depth;
	uint32_t resp_ring_esize;
	uint32_t chunk_count;         /* mem chunks (provider only) */
	uint32_t chunk_elt_size;      /* opaque application element size
				       * configured for one chunk; the layer
				       * above owns its meaning. */
	uint32_t chunk_stride;        /* real internal stride of one chunk:
				       * ALIGN(UB_DSM_CHUNK_HDR_SIZE +
				       * chunk_elt_size, UB_DSM_CHUNK_ALIGN). ub_ring
				       * walks the chunk area with this value. */
	uint32_t priv_size;           /* private-data bytes reserved for the
				       * layer above; valid on any endpoint */
	/* region base offsets from shm base */
	uint64_t rx_base;
	uint64_t req_base;
	uint64_t resp_base;
	uint64_t priv_base;
	uint64_t chunk_base;
	uint64_t total_size;
	uint32_t state;               /* META_READY | DATA_RING_READY */
	char     node_name[UB_DSM_NAME_LEN];
	/* Session generation: identifies one process run of this endpoint.
	 * A restarted process gets a new value. peer_generation[i] records
	 * the generation this endpoint accepted for peer i. A peer must see
	 * its own generation echoed back before the handshake completes, so
	 * a process that kept a stale shm from an earlier run cannot pair
	 * with a freshly restarted endpoint. */
	uint64_t generation;
	uint64_t peer_generation[UB_DSM_MAX_ENDPOINTS];
} __rte_aligned(64);

/* ---- opaque handle ---- */

struct rte_ub_dsm_handle;

/* ---- endpoint info (returned to ub_ring) ---- */

struct rte_ub_dsm_endpoint {
	uint32_t endpoint_index;      /* global index 0..N-1 */
	uint32_t is_provider;
	uint32_t nb_queues;           /* this peer's rx_ring_count (as seen
					 * by a user: how many tx queues this
					 * provider exposes) */
	uint32_t req_ring_esize;
	uint32_t resp_ring_esize;
	uint32_t chunk_elt_size;      /* application element size advertised
				       * in the metadata (opaque) */
	uint32_t chunk_stride;        /* real internal chunk stride */
	uint64_t priv_base;           /* private-data area offset in shm */
	uint32_t priv_size;           /* private-data area bytes */
	uint64_t total_size;
	char     node_name[UB_DSM_NAME_LEN];
	void    *shm_base;
};

/* ================================================================
 *  Configuration
 * ================================================================ */

/* common fields filled by BOTH provider and user */
struct rte_ub_dsm_common_cfg {
	const char **provider_nodes;  /* provider endpoint hostnames */
	uint32_t     nb_providers;
	const char **user_nodes;      /* user endpoint hostnames */
	uint32_t     nb_users;
	const char  *region;          /* ubsmem region name */
	const char  *shm_prefix;      /* shm name prefix "{prefix}_e{endpoint}" */
	uint32_t     rx_ring_count;   /* rx rings in this endpoint's shm */
	uint32_t     rx_ring_depth;   /* must be power of 2 */
	uint32_t     req_ring_esize;  /* request ring element size (demo2: 8) */
	uint32_t     req_ring_depth;  /* power of 2 */
	uint32_t     resp_ring_esize; /* response ring element size (demo2: 8) */
	uint32_t     resp_ring_depth; /* power of 2 */
	uint32_t     priv_size;       /* bytes reserved between the response
				       * rings and the chunk area for the layer
				       * above; 0 = none. Both provider and
				       * user shms can request it. */
};

/* provider-only config */
struct rte_ub_dsm_provider_cfg {
	struct rte_ub_dsm_common_cfg common;
	uint32_t socket_id;           /* ubsmem socket for this shm */
	uint32_t numa_id;             /* ubsmem numa for this shm */
	uint32_t chunk_elt_size;      /* opaque size of one application
				       * element. ub_dsm adds its own
				       * UB_DSM_CHUNK_HDR_SIZE and cache-line
				       * alignment internally to get the real
				       * chunk stride in the shm metadata. */
	uint32_t nb_chunks;           /* number of mem chunks; >= 2 and a
				       * power of two (chunk 0 is reserved) */
};

/** Placement of the user endpoint's own shared memory on this host.
 * Both IDs are required. Zero is a valid ID, UINT32_MAX is reserved.
 * This is a local allocation policy, not part of the shared wire layout.
 */
struct rte_ub_user_location {
	uint32_t socket_id;
	uint32_t numa_id;
};

/* user-only config */
struct rte_ub_dsm_user_cfg {
	struct rte_ub_dsm_common_cfg common;
	/* no extra fields: elt_size comes from provider metadata; user's
	 * own rx_ring_count is in common (demo2 sets it to 0) */
};

/* ================================================================
 *  API
 * ================================================================ */

/**
 * Provider init. Allocates this endpoint's shm (with mem chunks), lays
 * out all rings, publishes metadata, and waits for all peer shms to
 * become META_READY (phase 1). Phase 2 (DATA_RING_READY)
 * is driven by ub_ring through rte_ub_dsm_set_data_ready() /
 * rte_ub_dsm_wait_all_data_ready().
 *
 * Each hostname in provider_nodes/user_nodes identifies one process
 * endpoint. A hostname may appear in both lists (dual-role node), but
 * must not be duplicated inside one list: two provider processes on the
 * same physical host are not supported.
 *
 * @return dsm handle on success, NULL on error
 */
struct rte_ub_dsm_handle *
rte_ub_dsm_provider_init(const struct rte_ub_dsm_provider_cfg *cfg);

/**
 * User init. Allocates this endpoint's shm (NO mem chunks), lays out
 * all rings, publishes metadata, and waits for all peer shms to become
 * META_READY (phase 1). Phase 2 is driven by
 * ub_ring, as for the provider path.
 *
 * @return dsm handle on success, NULL on error
 */
struct rte_ub_dsm_handle *
rte_ub_dsm_user_init(const struct rte_ub_dsm_user_cfg *cfg);

/**
 * As above, with explicit socket and NUMA IDs for the user's local shm.
 * NULL selects automatic placement, as in rte_ub_dsm_user_init().
 * An explicit allocation failure never falls back to automatic placement.
 * The caller retains ownership of location, used only during this call.
 */
struct rte_ub_dsm_handle *
rte_ub_dsm_user_init_ex(const struct rte_ub_dsm_user_cfg *cfg,
		const struct rte_ub_user_location *location);

/** Get this endpoint's own global endpoint index. */
uint32_t rte_ub_dsm_get_endpoint_index(struct rte_ub_dsm_handle *h);

/** Get the total number of endpoints (P+U). */
uint32_t rte_ub_dsm_get_nb_endpoints(struct rte_ub_dsm_handle *h);

/** Get this endpoint's role: 1 = provider, 0 = user. */
int rte_ub_dsm_is_provider(struct rte_ub_dsm_handle *h);

/**
 * Get the metadata of this endpoint's own shm.
 * (ub_ring reads region bases / elt_size directly from here.)
 */
struct ub_dsm_metadata *rte_ub_dsm_meta(struct rte_ub_dsm_handle *h);

/**
 * Get the shm base of this endpoint's own shm.
 */
void *rte_ub_dsm_get_self_shm(struct rte_ub_dsm_handle *h);

/**
 * Mark this endpoint's data rings as ready (phase 2). ub_ring owns
 * data-ring population, so it calls this AFTER its own rings are
 * initialized; peers waiting in rte_ub_dsm_wait_all_data_ready() see
 * the bit once it is set. The dsm init functions only complete phase 1
 * (META_READY); they do NOT block on phase 2.
 */
void rte_ub_dsm_set_data_ready(struct rte_ub_dsm_handle *h);

/**
 * Wait until every peer endpoint has set DATA_RING_READY (phase 2).
 * Returns 0 when all peers are ready, -1 on timeout (1800s).
 */
int rte_ub_dsm_wait_all_data_ready(struct rte_ub_dsm_handle *h);

/**
 * Get a peer endpoint's info by endpoint index. Returns 0 on success,
 * -EINVAL if index out of range / peer not mapped yet.
 */
int rte_ub_dsm_get_endpoint(struct rte_ub_dsm_handle *h,
			    uint32_t endpoint_index,
			    struct rte_ub_dsm_endpoint *ep);

/**
 * Locate the request-ring slot in peer P's shm that THIS endpoint
 * writes when sending a request to P (slot = this endpoint's index).
 * Returns a pointer to the ring, or NULL on error.
 */
struct rte_ring *rte_ub_dsm_request_ring_to(struct rte_ub_dsm_handle *h,
					    uint32_t peer_endpoint);

/**
 * Locate the response-ring slot in THIS endpoint's shm that peer P
 * writes when replying to us (slot = P's index). Returns a pointer to
 * the ring, or NULL on error.
 */
struct rte_ring *rte_ub_dsm_response_ring_from(struct rte_ub_dsm_handle *h,
					       uint32_t peer_endpoint);

/**
 * Locate the request-ring slot in THIS endpoint's shm that peer P
 * writes when sending us a request (slot = P's index). Returns a
 * pointer to the ring, or NULL on error.
 */
struct rte_ring *rte_ub_dsm_request_ring_from(struct rte_ub_dsm_handle *h,
					      uint32_t peer_endpoint);

/**
 * Locate the response-ring slot in peer P's shm that THIS endpoint
 * writes when replying to P (slot = this endpoint's index).
 */
struct rte_ring *rte_ub_dsm_response_ring_to(struct rte_ub_dsm_handle *h,
					     uint32_t peer_endpoint);

/**
 * Get peer P's rx ring [sub_queue] (a user maps these as its local tx
 * view; a provider maps them as its receive side). Returns the ring
 * pointer or NULL.
 */
struct rte_ring *rte_ub_dsm_rx_ring(struct rte_ub_dsm_handle *h,
				    uint32_t peer_endpoint,
				    uint32_t sub_queue);

/**
 * Teardown: unmap all peers, deallocate own shm (provider), destroy
 * region, finalize ubsmem.
 */
void rte_ub_dsm_fini(struct rte_ub_dsm_handle *h);

#ifdef __cplusplus
}
#endif

#endif /* RTE_UB_DSM_H */
