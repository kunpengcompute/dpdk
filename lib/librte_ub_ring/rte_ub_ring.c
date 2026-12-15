/* SPDX-License-Identifier: BSD-3-Clause */

#include <stdlib.h>
#include <string.h>
#include <stdbool.h>
#include <unistd.h>
#include <errno.h>
#include <inttypes.h>
#include <sys/mman.h>

#include <rte_eal.h>
#include <rte_common.h>
#include <rte_log.h>
#include <rte_malloc.h>
#include <rte_errno.h>
#include <rte_cycles.h>
#include <rte_ring.h>

#include <rte_ub_ring.h>

RTE_LOG_REGISTER(ub_ring_logtype, lib.ub_ring, INFO);
#define RTE_LOGTYPE_UB_RING ub_ring_logtype
#define UB_RING_LOG(level, fmt, ...) \
	RTE_LOG(level, UB_RING, "%s(): " fmt "\n", __func__, ##__VA_ARGS__)

/* flow-trace helpers: per-site counters with at most one log line per
 * second, so the hot path never floods the console. Steady state should
 * show roughly equal +N/s on every site.
 * Only compiled in when -DUB_RING_FLOW_TRACE is set (debug builds —
 * see lib/librte_ub_ring/meson.build); expands to nothing otherwise. */
#ifdef UB_RING_FLOW_TRACE
#define UB_RING_FLOW_N(site, n) do { \
	static uint64_t cnt, prev, last; \
	uint64_t now = rte_rdtsc(); \
	cnt += (n); \
	if (now - last >= rte_get_tsc_hz()) { \
		UB_RING_LOG(INFO, "[flow] %s: total=%" PRIu64 \
			" (+%" PRIu64 " pkts/s)", site, cnt, cnt - prev); \
		prev = cnt; \
		last = now; \
	} \
} while (0)

#define UB_RING_FLOW_WARN(fmt, ...) do { \
	static uint64_t last; \
	uint64_t now = rte_rdtsc(); \
	if (now - last >= rte_get_tsc_hz()) { \
		last = now; \
		UB_RING_LOG(WARNING, "[flow] " fmt, ##__VA_ARGS__); \
	} \
} while (0)
#else
#define UB_RING_FLOW_N(site, n) do { } while (0)
#define UB_RING_FLOW_WARN(fmt, ...) do { } while (0)
#endif

/* loss counters: ALWAYS compiled (independent of UB_RING_FLOW_TRACE) so
 * every drop site on the buffer path shows up even in release builds.
 * Each site prints at most one ERR line per second with the delta. */
#define UB_RING_LOSS_ADD(site, n, why) do { \
	static uint64_t cnt, prev, last; \
	uint64_t now = rte_rdtsc(); \
	cnt += (n); \
	if (now - last >= rte_get_tsc_hz()) { \
		UB_RING_LOG(ERR, "[loss] %s: +%" PRIu64 \
			" pkts/s dropped (%s)", site, cnt - prev, why); \
		prev = cnt; \
		last = now; \
	} \
} while (0)

/*
 * Shared-slice allocation caches (user only), one per rxq. Level 2 (the
 * destination provider's shared slice) and level 3 (another provider's
 * shared slice) both use a 512-entry bulk-refill cache. A queue has exactly
 * one allocating sender, so the caches are single-owner and need no lock.
 * Refills and flushes are 512-wide, matching one collect batch, so a
 * steady-state sender does not probe the shared ring per packet.
 */
#define UB_RING_SHARED_CACHE_SIZE 512

/*
 * Retire the fallback caches from the hit counters. N1 consecutive level-1
 * hits return both L2 and L3; N2 consecutive level-1 + level-2 hits return
 * L3. The two runs use independent counters: a level-2 hit breaks the
 * level-1 run but continues the combined run; a level-3 hit breaks both.
 */
#define UB_RING_CACHE_L1_RUN  256
#define UB_RING_CACHE_L1L2_RUN 256

#ifdef UB_RING_ANALYSIS
/* Elephant-flow detector windows and thresholds. */
#define UB_RING_STATS_WINDOW_MS 100
#define UB_RING_ELEPHANT_CONFIRM_WINDOWS 3
#define UB_RING_ELEPHANT_END_WINDOWS 3
#define UB_RING_ELEPHANT_DRAIN_WINDOWS 3
#define UB_RING_ELEPHANT_RATE_PCT 150
#define UB_RING_ELEPHANT_END_PCT 120
#define UB_RING_ELEPHANT_L1_LOW_DIV 8
#define UB_RING_ELEPHANT_DRAIN_MARGIN_DIV 4

enum ub_ring_flow_state {
	UB_RING_FLOW_NORMAL,
	UB_RING_FLOW_SUSPECT,
	UB_RING_FLOW_ELEPHANT,
	UB_RING_FLOW_DRAINING,
};

struct rxq_flow_stats {
	/* Summary-only cumulative hits; elephant uses window counts. */
#ifdef UB_RING_SUMMARY_LOG
	uint64_t attempts;
	uint64_t l1_hits;
	uint64_t l2_hits;
	uint64_t l3_hits;
#endif
	uint64_t fails;
	/* current statistics window */
	uint32_t win_attempts;
	uint32_t win_l1_hits;
	uint32_t win_l2_hits;
	uint32_t win_l3_hits;
	uint32_t win_fails;
	uint64_t window_start_tsc;
	uint64_t next_window_tsc;
	/* baseline learned in NORMAL */
	uint64_t base_attempts_ps;
	uint64_t base_inflight;
	uint64_t base_total_inflight;
	/* elephant event state */
	uint64_t suspect_start_tsc;
	uint64_t elephant_start_tsc;
	uint64_t drop_start_tsc;
	uint64_t end_tsc;
	uint64_t elephant_start_fails;
	uint64_t peak_inflight;
	uint64_t peak_total_inflight;
	uint64_t peak_rate;
	uint32_t suspect_windows;
	uint32_t quiet_windows;
	uint32_t drain_windows;
	uint8_t state;
	bool drop_logged;

#ifdef UB_RING_SUMMARY_LOG
	/* one-second summary snapshots */
	uint64_t summary_tsc;
	uint64_t summary_attempts;
	uint64_t summary_l1_hits;
	uint64_t summary_l2_hits;
	uint64_t summary_l3_hits;
	uint64_t summary_fails;
#endif
};
#endif /* UB_RING_ANALYSIS */

struct __rte_cache_aligned shared_cache {
	uint32_t len;
	void *elems[UB_RING_SHARED_CACHE_SIZE];
};

/*
 * Per-rxq allocation state. L2 is the target provider's shared slice; L3
 * is any other provider's shared slice (SUPER_NODE only). The run counters
 * implement the cache-retirement policy in rte_ub_ring_alloc_buf_ex().
 * Analysis-only builds also keep the in-flight counters and flow stats.
 */
struct __rte_cache_aligned rxq_cache {
	uint32_t l1_run; /* strictly consecutive level-1 hits */
	/*
	 * Independent counter incremented by both level-1 and level-2 hits.
	 * It is not derived from l1_run, so clearing l1_run on a level-2
	 * hit does not reset the combined run.
	 */
	uint32_t l1l2_run;
#ifdef UB_RING_ANALYSIS
	uint32_t inflight_log_count;

#ifdef UB_RING_SUMMARY_LOG
	uint64_t inflight_log_tsc;
#endif
	struct rxq_flow_stats stats;
#endif
	struct shared_cache l2;
	struct shared_cache l3;
};

/* Per-{provider, queue} exclusive allocation cache. Each queue has exactly
 * one allocating sender, so this cache is single-owner and needs no lock.
 * It exists to amortize the data-ring dequeue: one SC bulk dequeue fills
 * 512 slots, then the fast path is an array pop. The cache is owned by the
 * first lcore that allocates from the queue; a different lcore (thread
 * migration / invalid topology) bypasses it and dequeues directly. */
#define UB_RING_DATA_CACHE_SIZE 1024
#define UB_RING_DATA_REFILL     512
struct data_cache {
	bool owner_set;
	uint32_t owner_lcore;
	uint32_t len;
	void *offs[UB_RING_DATA_CACHE_SIZE];
} __rte_cache_aligned;

/* ub_ring-owned provider metadata. ub_dsm reserves a private area in the
 * provider shm (before the chunk area); ub_ring stores its sharing policy
 * there. The user polls the ready flag (release/acquire) before reading
 * ratio/level, so no dsm metadata field is needed for ub_ring business
 * values. */
#define UB_RING_PROVIDER_META_MAGIC 0x5542524E47504D45ULL /* "UBRNGPME" */
#define UB_RING_PROVIDER_META_VERSION 1U
#define UB_RING_PROVIDER_META_TIMEOUT_MS 30000U
struct ub_ring_provider_meta {
	uint64_t magic;
	uint32_t version;
	uint32_t data_shared_ratio;
	uint32_t data_share_level;
	uint32_t ready;
	uint8_t reserved[UB_RING_BUF_HDR_SIZE - 24];
};
_Static_assert(sizeof(struct ub_ring_provider_meta) <= UB_RING_BUF_HDR_SIZE,
	       "ub_ring provider metadata must fit the dsm private area");
/* flush_tx per-pass batch (shadow_tx dequeue + rx_ring enqueue).
 * Also the depth of each per-queue tx_pending array (allocated in
 * enable_mpmc) — a full batch's unsent tail stays there. */
#define UB_RING_FLUSH_BURST      1024

/* Per-queue flush staging: a linear FIFO, not a ring. The flush thread
 * owns it and only pulls new shadow_tx work when len == 0, so the unsent
 * tail keeps its position and is retried from head next time. */
struct tx_pending {
	uint32_t head;
	uint32_t len;
	void *elems[UB_RING_FLUSH_BURST];
};

struct rte_ub_ring_handle {
	struct rte_ub_dsm_handle *dsm;
	enum ub_ring_role role;
	uint32_t my_index;      /* this endpoint's global endpoint index */
	uint32_t nb_endpoints;  /* total endpoints (providers + users) */

	/* per-endpoint cached info, read once from each peer's shm meta
	 * after the dsm phase-1 handshake — no shm reads on the hot path */
	struct {
		uint32_t         is_provider;
		uint32_t         nb_queues;      /* provider rx_ring count */
		void            *chunk_base;     /* provider chunk (buffer) region */
		uint32_t         chunk_elt_size; /* application element size
						  * advertised by the provider */
		uint32_t         chunk_stride;   /* real dsm chunk stride incl.
						  * header + 64B alignment */
		uint32_t         chunk_count;    /* number of chunks */
		void            *priv_base;      /* dsm-reserved private area */
		uint32_t         priv_size;      /* bytes in the private area */
		uint64_t         excl_bytes;     /* exclusive-slice byte boundary:
						   * offset > excl_bytes is shared,
						   * precomputed once by user_init */
		uint32_t         excl_chunks;    /* exclusive-slice buffer count;
						   * exclusive idx = 1..excl_chunks */
		uint32_t         q_base;         /* excl_chunks / nb_queues */
		uint32_t         q_rem;          /* excl_chunks % nb_queues */
		uint32_t         endpoint_index;
		uint64_t         total_size;
		char             node_name[UB_DSM_NAME_LEN];
	} peers[UB_RING_MAX_NODES];

	/* the single user endpoint this provider returns buffers to (the
	 * request-ring slot [our endpoint index] in that user's shm).
	 * Resolved at provider init after validating nb_users == 1. */
	uint32_t return_user_ep;

	/*
	 * Local data rings (user only), flat and indexed by global queue
	 * id: data_rings[qid] is the free-list of the target provider's
	 * queue q exclusive share. The return path recovers q from the
	 * packed element's offset and maps it back through
	 * provider_base_qid[].
	 */
	struct rte_ring **data_rings;
	/* shared-slice rings (user only): borrowable buffers of each
	 * provider, filled by user_init populate from the provider's
	 * shared ratio */
	struct rte_ring **shared_rings;

	/*
	 * Per-rxq L2/L3 allocation caches (user only), indexed by global
	 * queue id.
	 */
	struct rxq_cache *qcache;
	/*
	 * Per-queue exclusive allocation caches (user only), flat and
	 * indexed by global queue id.
	 */
	struct data_cache *data_caches;

	/* data-plane rx rings, indexed by global queue id:
	 *  - user: the provider's rx ring = this endpoint's local tx view
	 *    (written by send_burst / flush_tx)
	 *  - provider: this endpoint's own rx ring (read by recv_burst).
	 * The old tx_ring is gone — the data plane writes the provider's
	 * rx ring directly. */
	struct rte_ring **rx_rings;
	/* shadow rings (user, mpmc only) */
	struct rte_ring **shadow_tx;
	/* per-queue flush leftovers (user, mpmc only): one linear FIFO per
	 * queue — elements that could not enter the remote rx_ring stay in
	 * the array and are retried from head on the next flush round. */
	struct tx_pending *tx_pending;
	bool mpmc_enabled;
	uint32_t total_queues;
	/*
	 * Providers that actually participate, recorded at init so the L3
	 * refill walks a compact list instead of all endpoint slots.
	 */
	uint32_t nb_providers;
	uint32_t provider_idx[UB_RING_MAX_NODES];
	/* enum rte_ub_ring_share_level; UINT32_MAX until validated at init */
	uint32_t share_level;
	uint32_t queue_to_provider[UB_RING_MAX_QUEUES];
	uint32_t provider_base_qid[UB_RING_MAX_NODES];
	char region_name[UB_DSM_NAME_LEN], shm_prefix[UB_DSM_SHM_NAME_LEN];
	uint64_t local_mmap_bytes; /* PMD anonymous mappings, outside native EAL heaps */
};

#include "ub_ring_memory.h"

/* this endpoint's own shm rx ring [sq] (provider reads it; self is not
 * in the dsm peers[] array, so compute from own meta) */
static struct rte_ring *
self_rx_ring(struct rte_ub_ring_handle *h, uint32_t sq)
{
	struct ub_dsm_metadata *m = rte_ub_dsm_meta(h->dsm);
	if (!m || sq >= m->rx_ring_count)
		return NULL;
	return (struct rte_ring *)((char *)rte_ub_dsm_get_self_shm(h->dsm) +
		m->rx_base + (uint64_t)sq * rte_ring_get_memsize(m->rx_ring_depth));
}

/* buffer -> packed {pi, offset} element: both come from the 64B
 * ownership header written by user_init (O(1), no node scan) */
static void *
buf_elem(void *buf)
{
	struct ub_ring_buf_hdr *hd = ub_ring_buf_hdr(buf);
	return ub_ring_elem_pack((uint8_t)hd->node_index, hd->offset);
}

/* exclusive/shared slice boundary, compared on the element's OFFSET:
 * unpack the 56-bit offset (1 shift + 1 mask) and compare it directly
 * against the precomputed byte boundary excl_bytes = n_excl*stride. No
 * multiply on the hot path — the boundary is set once by user_init
 * from the provider's shared ratio; ratio 0 keeps everything
 * exclusive. */
static bool
elem_is_shared(struct rte_ub_ring_handle *h, void *elem)
{
	uint32_t pi = ub_ring_elem_get_node(elem);
	return ub_ring_elem_get_offset(elem) > h->peers[pi].excl_bytes;
}

/* The exclusive slice is split into one contiguous range per provider
 * queue at user_init. An element's queue is recovered from its offset, so
 * the collect/free paths do not need any per-buffer queue metadata.
 * Returns 0 for shared elements (callers check elem_is_shared() first). */
static uint32_t
elem_queue(struct rte_ub_ring_handle *h, void *elem)
{
	uint32_t pi = ub_ring_elem_get_node(elem);
	uint32_t nq, n_excl, base, rem, idx0, big;
	uint64_t off, stride;
	uint32_t idx;

	nq = h->peers[pi].nb_queues;
	if (nq <= 1)
		return 0;
	n_excl = h->peers[pi].excl_chunks;
	off = ub_ring_elem_get_offset(elem);
	if (n_excl == 0 || off > h->peers[pi].excl_bytes)
		return 0;
	stride = h->peers[pi].chunk_stride;
	idx = (uint32_t)(off / stride);
	if (idx == 0)
		return 0;

	/* Match the populate split exactly: the first q_rem queues have
	 * q_base + 1 buffers, the rest have q_base. */
	base = h->peers[pi].q_base;
	rem = h->peers[pi].q_rem;
	idx0 = idx - 1;
	if (base == 0)
		return RTE_MIN(idx0, nq - 1);
	big = rem * (base + 1);
	if (idx0 < big)
		return idx0 / (base + 1);
	return rem + (idx0 - big) / base;
}

static struct rte_ring *
data_ring(struct rte_ub_ring_handle *h, uint32_t pi, uint32_t q)
{
	if (!h->data_rings || pi >= UB_RING_MAX_NODES ||
	    q >= h->peers[pi].nb_queues)
		return NULL;
	return h->data_rings[h->provider_base_qid[pi] + q];
}

static struct data_cache *
data_cache(struct rte_ub_ring_handle *h, uint32_t pi, uint32_t q)
{
	if (!h->data_caches || pi >= UB_RING_MAX_NODES ||
	    q >= h->peers[pi].nb_queues)
		return NULL;
	return &h->data_caches[h->provider_base_qid[pi] + q];
}

/* Publish this provider's ub_ring policy in the dsm-reserved private area.
 * The ready flag is the release/acquire handshake with the user side. */
static void
provider_meta_write(void *priv, uint32_t ratio, uint32_t level)
{
	struct ub_ring_provider_meta *pm = priv;

	memset(pm, 0, sizeof(*pm));
	pm->magic = UB_RING_PROVIDER_META_MAGIC;
	pm->version = UB_RING_PROVIDER_META_VERSION;
	pm->data_shared_ratio = ratio;
	pm->data_share_level = level;
	__atomic_store_n(&pm->ready, 1U, __ATOMIC_RELEASE);
}

/* Read a provider's ub_ring policy from its private area. The provider
 * writes it after dsm phase 1 but before its DATA_RING_READY, so poll
 * briefly. */
static int
provider_meta_read(void *priv, uint32_t size, uint32_t *ratio, uint32_t *level)
{
	struct ub_ring_provider_meta *pm = priv;
	uint32_t ready = 0;

	if (!pm || size < sizeof(*pm))
		return -1;
	for (uint32_t t = 0; t < UB_RING_PROVIDER_META_TIMEOUT_MS; t++) {
		ready = __atomic_load_n(&pm->ready, __ATOMIC_ACQUIRE);
		if (ready)
			break;
		rte_delay_ms(1);
	}
	if (!ready || pm->magic != UB_RING_PROVIDER_META_MAGIC ||
	    pm->version != UB_RING_PROVIDER_META_VERSION ||
	    pm->data_shared_ratio > 100 ||
	    pm->data_share_level > RTE_UB_RING_SHARE_LEVEL_NODE)
		return -1;
	*ratio = pm->data_shared_ratio;
	*level = pm->data_share_level;
	return 0;
}

/* ---- Provider ---- */

struct rte_ub_ring_handle *
rte_ub_ring_provider_init(const struct rte_ub_ring_provider_cfg *cfg)
{
	if (!cfg || !cfg->provider_nodes || !cfg->user_nodes) {
		rte_errno = EINVAL;
		return NULL;
	}
	if (cfg->nb_users != UB_RING_MAX_USERS) {
		UB_RING_LOG(ERR, "ub_ring supports exactly %u user endpoint "
			"(got nb_users=%u)", UB_RING_MAX_USERS,
			cfg->nb_users);
		rte_errno = EINVAL;
		return NULL;
	}
	if (cfg->rx_ring_count == 0) {
		UB_RING_LOG(ERR, "provider rx_ring_count must be > 0");
		rte_errno = EINVAL;
		return NULL;
	}
	if (cfg->data_shared_ratio > 100) {
		UB_RING_LOG(ERR, "bad shared_ratio=%u (0..100)",
			cfg->data_shared_ratio);
		rte_errno = EINVAL;
		return NULL;
	}
	if (cfg->data_share_level > RTE_UB_RING_SHARE_LEVEL_NODE) {
		UB_RING_LOG(ERR, "bad data_share_level=%u (super-node=%u "
			"node=%u)", cfg->data_share_level,
			RTE_UB_RING_SHARE_LEVEL_SUPER_NODE,
			RTE_UB_RING_SHARE_LEVEL_NODE);
		rte_errno = EINVAL;
		return NULL;
	}
	if (cfg->chunk_elt_size == 0) {
		UB_RING_LOG(ERR, "chunk_elt_size must be > 0");
		rte_errno = EINVAL;
		return NULL;
	}
	/* nb_chunks is the local data-ring depth and element 0 is reserved,
	 * so the minimum is 2. The 2x shadow ring also has to fit the DPDK
	 * ring limit. */
	if (cfg->nb_chunks < 2 || !rte_is_power_of_2(cfg->nb_chunks) ||
	    cfg->nb_chunks > RTE_RING_SZ_MASK / 2) {
		UB_RING_LOG(ERR, "nb_chunks=%u must be a power of two in "
			"[2, %u]", cfg->nb_chunks, RTE_RING_SZ_MASK / 2);
		rte_errno = EINVAL;
		return NULL;
	}

	/* ub_ring owns its config type; build the dsm input here. */
	struct rte_ub_dsm_provider_cfg dsm_cfg;
	memset(&dsm_cfg, 0, sizeof(dsm_cfg));
	dsm_cfg.common.provider_nodes = cfg->provider_nodes;
	dsm_cfg.common.nb_providers = cfg->nb_providers;
	dsm_cfg.common.user_nodes = cfg->user_nodes;
	dsm_cfg.common.nb_users = cfg->nb_users;
	dsm_cfg.common.region = cfg->region;
	dsm_cfg.common.shm_prefix = cfg->shm_prefix;
	dsm_cfg.common.rx_ring_count = cfg->rx_ring_count;
	dsm_cfg.common.rx_ring_depth = cfg->rx_ring_depth;
	dsm_cfg.common.req_ring_esize = cfg->req_ring_esize;
	dsm_cfg.common.req_ring_depth = cfg->req_ring_depth;
	dsm_cfg.common.resp_ring_esize = cfg->resp_ring_esize;
	dsm_cfg.common.resp_ring_depth = cfg->resp_ring_depth;
	dsm_cfg.socket_id = cfg->socket_id;
	dsm_cfg.numa_id = cfg->numa_id;
	dsm_cfg.chunk_elt_size = cfg->chunk_elt_size;
	dsm_cfg.nb_chunks = cfg->nb_chunks;
	dsm_cfg.common.priv_size =
		(uint32_t)sizeof(struct ub_ring_provider_meta);

	/* cfg.chunk_elt_size is the opaque application element size.
	 * ub_dsm adds its own chunk header + alignment internally and
	 * publishes the real stride in its metadata; ub_ring only reads
	 * that stride back, so the two layers cannot disagree. */
	struct rte_ub_dsm_handle *dsm = rte_ub_dsm_provider_init(&dsm_cfg);
	if (!dsm)
		return NULL;

	struct rte_ub_ring_handle *h = rte_zmalloc(NULL, sizeof(*h), 0);
	if (!h) {
		rte_ub_dsm_fini(dsm);
		return NULL;
	}
	h->dsm = dsm;
	h->role = UB_RING_ROLE_PROVIDER;
	h->my_index = rte_ub_dsm_get_endpoint_index(dsm);
	h->nb_endpoints = rte_ub_dsm_get_nb_endpoints(dsm);
	h->share_level = cfg->data_share_level;
	snprintf(h->region_name, sizeof(h->region_name), "%s", cfg->region);
	snprintf(h->shm_prefix, sizeof(h->shm_prefix), "%s",
		 cfg->shm_prefix);

	/* cache every endpoint's chunk/queue info from its shm meta. Self
	 * is read from own meta (peers[] has no self slot). */
	struct ub_dsm_metadata *self_m = rte_ub_dsm_meta(dsm);
	void *self_shm = rte_ub_dsm_get_self_shm(dsm);
	h->peers[h->my_index].is_provider = 1;
	h->peers[h->my_index].nb_queues = self_m->rx_ring_count;
	h->peers[h->my_index].chunk_base = (char *)self_shm + self_m->chunk_base;
	h->peers[h->my_index].chunk_elt_size = self_m->chunk_elt_size;
	h->peers[h->my_index].chunk_stride = self_m->chunk_stride;
	h->peers[h->my_index].chunk_count = self_m->chunk_count;
	h->peers[h->my_index].priv_base =
		(char *)self_shm + self_m->priv_base;
	h->peers[h->my_index].priv_size = self_m->priv_size;
	h->peers[h->my_index].endpoint_index = self_m->endpoint_index;
	h->peers[h->my_index].total_size = self_m->total_size;
	snprintf(h->peers[h->my_index].node_name, UB_DSM_NAME_LEN, "%s",
		 self_m->node_name);
	if (self_m->priv_size < sizeof(struct ub_ring_provider_meta)) {
		UB_RING_LOG(ERR, "provider private area too small (%u < %zu)",
			self_m->priv_size, sizeof(struct ub_ring_provider_meta));
		rte_ub_dsm_fini(dsm);
		rte_free(h);
		rte_errno = EINVAL;
		return NULL;
	}

	for (uint32_t i = 0; i < h->nb_endpoints; i++) {
		if (i == h->my_index)
			continue;
		struct rte_ub_dsm_endpoint ep;
		if (rte_ub_dsm_get_endpoint(dsm, i, &ep) < 0)
			continue;
		struct ub_dsm_metadata *pm = ep.shm_base;
		h->peers[i].is_provider = ep.is_provider;
		h->peers[i].nb_queues = ep.nb_queues;
		h->peers[i].chunk_base = (char *)ep.shm_base + pm->chunk_base;
		h->peers[i].chunk_elt_size = ep.chunk_elt_size;
		h->peers[i].chunk_stride = ep.chunk_stride;
		h->peers[i].chunk_count = pm->chunk_count;
		h->peers[i].priv_base = (char *)ep.shm_base + ep.priv_base;
		h->peers[i].priv_size = ep.priv_size;
		h->peers[i].endpoint_index = ep.endpoint_index;
		h->peers[i].total_size = ep.total_size;
		snprintf(h->peers[i].node_name, UB_DSM_NAME_LEN, "%s", ep.node_name);
		UB_RING_LOG(INFO, "peer %u = %s (ep=%u %s q=%u chunks=%u)",
			i, ep.node_name, ep.endpoint_index,
			ep.is_provider ? "P" : "U", ep.nb_queues, pm->chunk_count);
	}

	/* exactly one user is enforced above; resolve its endpoint index.
	 * Every provider returns buffers to this user's request-ring slot. */
	h->return_user_ep = UB_RING_MAX_NODES;
	for (uint32_t i = 0; i < h->nb_endpoints; i++) {
		if (!h->peers[i].is_provider) {
			h->return_user_ep = i;
			break;
		}
	}
	if (h->return_user_ep >= h->nb_endpoints) {
		UB_RING_LOG(ERR, "no user endpoint found (pn/un mismatch?)");
		rte_ub_dsm_fini(dsm);
		rte_free(h);
		rte_errno = EINVAL;
		return NULL;
	}

	/* this provider's data-plane rx view = its own rx rings */
	uint32_t nq = h->peers[h->my_index].nb_queues;
	if (nq == 0 || nq > UB_RING_MAX_QUEUES) {
		UB_RING_LOG(ERR, "invalid provider queue count %u", nq);
		rte_ub_dsm_fini(dsm);
		rte_free(h);
		rte_errno = EINVAL;
		return NULL;
	}
	h->total_queues = nq;
	h->rx_rings = rte_malloc(NULL, nq * sizeof(void *), 0);
	if (!h->rx_rings) {
		rte_ub_dsm_fini(dsm);
		rte_free(h);
		rte_errno = ENOMEM;
		return NULL;
	}
	for (uint32_t q = 0; q < nq; q++) {
		h->rx_rings[q] = self_rx_ring(h, q);
		h->queue_to_provider[q] = h->my_index;
	}
	h->provider_base_qid[h->my_index] = 0;

	/* Publish the ub_ring sharing policy in the dsm-reserved private
	 * area. The user polls ready before reading ratio/level; doing this
	 * before the DATA_RING_READY bit avoids a separate dsm metadata
	 * field. */
	provider_meta_write(h->peers[h->my_index].priv_base,
			    cfg->data_shared_ratio, cfg->data_share_level);

	/* phase 2: data rings are populated by the user side; set our own
	 * bit and wait for every peer (all providers + users) */
	rte_ub_dsm_set_data_ready(dsm);
	if (rte_ub_dsm_wait_all_data_ready(dsm) < 0) {
		UB_RING_LOG(ERR, "phase2 timeout (peers never DATA_RING_READY)");
		rte_ub_dsm_fini(dsm);
		rte_free(h->rx_rings);
		rte_free(h);
		rte_errno = ETIMEDOUT;
		return NULL;
	}

	UB_RING_LOG(INFO, "provider done: ep=%u/%u q=%u chunks=%u "
		"elt=%u stride=%u ratio=%u%% share_level=%u",
		h->my_index, h->nb_endpoints, nq, cfg->nb_chunks,
		cfg->chunk_elt_size, self_m->chunk_stride,
		cfg->data_shared_ratio, h->share_level);
	return h;
}

/* ---- User ---- */

/* read one provider endpoint's chunk layout from its shm meta into the
 * cached peer entry. Returns 0 on success, -1 if the peer has no chunk
 * region (not a provider / not ready). */
static int
cache_provider_chunks(struct rte_ub_ring_handle *h, uint32_t ep_idx,
		      struct rte_ub_dsm_endpoint *ep, uint32_t *elt_out,
		      uint32_t *stride_out, uint32_t *count_out, void **base_out)
{
	struct ub_dsm_metadata *pm = ep->shm_base;
	uint32_t elt, stride;

	if (!pm || pm->chunk_count < 2)
		return -1;
	elt = pm->chunk_elt_size;
	stride = pm->chunk_stride;
	/* App-visible element size and real stride are separate values:
	 * the chunk prefix is UB_RING_BUF_HDR_SIZE bytes and the stride
	 * must leave room for the whole element after it. */
	if (elt == 0 || stride < (uint64_t)elt + UB_RING_BUF_HDR_SIZE ||
	    stride % UB_DSM_CHUNK_ALIGN != 0)
		return -1;
	if (pm->chunk_count > RTE_RING_SZ_MASK / 2 ||
	    !rte_is_power_of_2(pm->chunk_count))
		return -1;
	h->peers[ep_idx].chunk_base = (char *)ep->shm_base + pm->chunk_base;
	h->peers[ep_idx].chunk_elt_size = elt;
	h->peers[ep_idx].chunk_stride = stride;
	h->peers[ep_idx].chunk_count = pm->chunk_count;
	h->peers[ep_idx].priv_base = (char *)ep->shm_base + pm->priv_base;
	h->peers[ep_idx].priv_size = pm->priv_size;
	if (elt_out) *elt_out = elt;
	if (stride_out) *stride_out = stride;
	if (count_out) *count_out = pm->chunk_count;
	if (base_out) *base_out = h->peers[ep_idx].chunk_base;
	return 0;
}

struct rte_ub_ring_handle *
rte_ub_ring_user_init(const struct rte_ub_ring_user_cfg *cfg)
{
	return rte_ub_ring_user_init_ex(cfg, NULL);
}

struct rte_ub_ring_handle *
rte_ub_ring_user_init_ex(const struct rte_ub_ring_user_cfg *cfg,
		const struct rte_ub_user_location *location)
{
	if (!cfg || !cfg->provider_nodes || !cfg->user_nodes) {
		rte_errno = EINVAL;
		return NULL;
	}
	if (cfg->nb_users != UB_RING_MAX_USERS) {
		UB_RING_LOG(ERR, "ub_ring supports exactly %u user endpoint "
			"(got nb_users=%u)", UB_RING_MAX_USERS,
			cfg->nb_users);
		rte_errno = EINVAL;
		return NULL;
	}

	/* ub_ring owns its config type; build the dsm input here. */
	struct rte_ub_dsm_user_cfg dsm_cfg;
	memset(&dsm_cfg, 0, sizeof(dsm_cfg));
	dsm_cfg.common.provider_nodes = cfg->provider_nodes;
	dsm_cfg.common.nb_providers = cfg->nb_providers;
	dsm_cfg.common.user_nodes = cfg->user_nodes;
	dsm_cfg.common.nb_users = cfg->nb_users;
	dsm_cfg.common.region = cfg->region;
	dsm_cfg.common.shm_prefix = cfg->shm_prefix;
	dsm_cfg.common.rx_ring_count = cfg->rx_ring_count;
	dsm_cfg.common.rx_ring_depth = cfg->rx_ring_depth;
	dsm_cfg.common.req_ring_esize = cfg->req_ring_esize;
	dsm_cfg.common.req_ring_depth = cfg->req_ring_depth;
	dsm_cfg.common.resp_ring_esize = cfg->resp_ring_esize;
	dsm_cfg.common.resp_ring_depth = cfg->resp_ring_depth;

	struct rte_ub_dsm_handle *dsm = rte_ub_dsm_user_init_ex(&dsm_cfg, location);
	if (!dsm)
		return NULL;

	struct rte_ub_ring_handle *h = rte_zmalloc(NULL, sizeof(*h), 0);
	if (!h) {
		rte_ub_dsm_fini(dsm);
		return NULL;
	}
	h->dsm = dsm;
	h->role = UB_RING_ROLE_USER;
	h->my_index = rte_ub_dsm_get_endpoint_index(dsm);
	h->nb_endpoints = rte_ub_dsm_get_nb_endpoints(dsm);
	h->share_level = UINT32_MAX;
	snprintf(h->region_name, sizeof(h->region_name), "%s", cfg->region);
	snprintf(h->shm_prefix, sizeof(h->shm_prefix), "%s",
		 cfg->shm_prefix);

	/* cache every endpoint's info from its shm meta (self included) */
	struct ub_dsm_metadata *self_m = rte_ub_dsm_meta(dsm);
	h->peers[h->my_index].is_provider = self_m->is_provider;
	h->peers[h->my_index].nb_queues = self_m->rx_ring_count;
	h->peers[h->my_index].endpoint_index = self_m->endpoint_index;
	h->peers[h->my_index].total_size = self_m->total_size;
	snprintf(h->peers[h->my_index].node_name, UB_DSM_NAME_LEN, "%s",
		 self_m->node_name);
	for (uint32_t i = 0; i < h->nb_endpoints; i++) {
		if (i == h->my_index)
			continue;
		struct rte_ub_dsm_endpoint ep;
		if (rte_ub_dsm_get_endpoint(dsm, i, &ep) < 0)
			continue;
		h->peers[i].is_provider = ep.is_provider;
		h->peers[i].nb_queues = ep.nb_queues;
		h->peers[i].endpoint_index = ep.endpoint_index;
		h->peers[i].total_size = ep.total_size;
		snprintf(h->peers[i].node_name, UB_DSM_NAME_LEN, "%s", ep.node_name);
	}

	/* local data rings (one per provider queue) + shared rings (one per
	 * provider) */
	h->data_rings = rte_zmalloc(NULL,
		sizeof(h->data_rings[0]) * UB_RING_MAX_QUEUES, 0);
	h->shared_rings = rte_zmalloc(NULL,
		UB_RING_MAX_NODES * sizeof(*h->shared_rings), 0);
	if (!h->data_rings || !h->shared_rings) {
		UB_RING_LOG(ERR, "ring array alloc failed");
		goto fail;
	}

	/* for every PROVIDER endpoint: resolve its chunk region from the
	 * provider shm meta (element size / real stride / count live there —
	 * the user does NOT pass them), create one local data ring per
	 * provider queue and one shared ring, populate every chunk. */
	uint32_t nb_prov = 0;
	uint32_t gq = 0;
	uint32_t pi_arr[UB_RING_MAX_NODES], pq_arr[UB_RING_MAX_NODES];
	uint32_t first_elt = 0, first_stride = 0;
	for (uint32_t i = 0; i < h->nb_endpoints; i++) {
		if (i == h->my_index)
			continue;
		struct rte_ub_dsm_endpoint ep;
		if (rte_ub_dsm_get_endpoint(dsm, i, &ep) < 0)
			continue;
		if (!ep.is_provider)
			continue;
		uint32_t elt_sz, stride, mx, ratio, level;
		void *ba;
		if (cache_provider_chunks(h, i, &ep, &elt_sz, &stride, &mx,
					  &ba) < 0) {
			UB_RING_LOG(ERR, "provider %u: no chunk region "
				"(elt=%u stride=%u count=%u)", i,
				h->peers[i].chunk_elt_size,
				h->peers[i].chunk_stride,
				h->peers[i].chunk_count);
			goto fail;
		}
		/* ub_dsm knows nothing about the sharing policy: ub_ring
		 * publishes it in the reserved private area and the user
		 * polls the ready flag before reading. */
		if (provider_meta_read(h->peers[i].priv_base,
				       h->peers[i].priv_size,
				       &ratio, &level) < 0) {
			UB_RING_LOG(ERR, "provider %u: bad/missing ub_ring "
				"provider meta (private area)", i);
			rte_errno = EINVAL;
			goto fail;
		}
		if (h->share_level == UINT32_MAX) {
			h->share_level = level;
		} else if (level != h->share_level) {
			UB_RING_LOG(ERR, "provider %u share level %u != %u "
				"(all providers must agree)", i, level,
				h->share_level);
			rte_errno = EINVAL;
			goto fail;
		}
		/* All providers must expose the same chunk geometry: a TX
		 * queue may borrow any provider's shared slice, so the
		 * target's cached stride is valid for every allocation. */
		if (first_elt == 0) {
			first_elt = elt_sz;
			first_stride = stride;
		} else if (elt_sz != first_elt || stride != first_stride) {
			UB_RING_LOG(ERR, "provider %u chunk geometry mismatch: "
				"elt=%u stride=%u, expected elt=%u stride=%u",
				i, elt_sz, stride, first_elt, first_stride);
			goto fail;
		}
		uint32_t pi = ep.endpoint_index;
		if (pi >= UB_RING_MAX_NODES)
			goto fail;
		pi_arr[nb_prov] = pi;
		pq_arr[nb_prov] = h->peers[pi].nb_queues;
		nb_prov++;

		uint32_t nq = h->peers[pi].nb_queues;
		char sn2[64];
		snprintf(sn2, 64, "shrd_e%u", pi);
		h->shared_rings[pi] = rte_ring_create(sn2, mx, rte_socket_id(), 0);
		if (!h->shared_rings[pi]) {
			UB_RING_LOG(ERR, "shared ring fail");
			goto fail;
		}

		/* populate: pass 1 writes every ownership header with a single
		 * 8B store; pass 2 enqueues the packed {pi, off} elements in
		 * 1024-wide bursts — exclusive slice (idx in [1,n_excl]) split
		 * over the provider's queue rings, shared slice (idx in
		 * (n_excl,mx)) to the shared ring. Element 0 is reserved:
		 * packed 0 doubles as the NULL terminator. */
		for (uint32_t idx = 1; idx < mx; idx++) {
			struct ub_ring_buf_hdr *hd =
				(struct ub_ring_buf_hdr *)((char *)ba +
					(size_t)idx * stride);
			hd->val = (uint64_t)pi |
				(((uint64_t)idx * (uint64_t)stride) << 8);
		}
		/* Split by the provider's ub_ring shared ratio (from the
		 * private area): exclusive slice to per-queue data_rings,
		 * shared slice to shared_rings. A node-level provider still
		 * populates its shared slice; the level only restricts who may
		 * borrow it. */
		uint32_t n_excl = (uint32_t)(((uint64_t)(mx - 1) *
			(100 - ratio)) / 100);
		if (n_excl < 1)
			n_excl = 1;
		h->peers[pi].excl_bytes = (uint64_t)n_excl * stride;
		h->peers[pi].excl_chunks = n_excl;
		h->peers[pi].q_base = nq ? n_excl / nq : 0;
		h->peers[pi].q_rem = nq ? n_excl % nq : 0;

		/* Contiguous, as-even-as-possible queue split. The return
		 * path uses the same q_base/q_rem split from the offset, so
		 * no per-buffer queue metadata is needed. */
		uint32_t start = 1;
		for (uint32_t q = 0; q < nq; q++) {
			uint32_t cnt = h->peers[pi].q_base +
				(q < h->peers[pi].q_rem);
			uint32_t depth = rte_align32pow2(cnt + 1);
			char dn[64];

			if (depth < 2)
				depth = 2;
			if (gq >= UB_RING_MAX_QUEUES) {
				UB_RING_LOG(ERR, "total queues exceed %u",
					UB_RING_MAX_QUEUES);
				rte_errno = EINVAL;
				goto fail;
			}
			snprintf(dn, sizeof(dn), "data_e%u_q%u", pi, q);
			/* MP/SC: collect/free paths may enqueue from several
			 * threads, but each queue has exactly one allocating
			 * sender. */
			h->data_rings[gq] = rte_ring_create(dn, depth,
				rte_socket_id(), RING_F_SC_DEQ);
			if (!h->data_rings[gq]) {
				UB_RING_LOG(ERR, "data ring ep%u q%u fail",
					pi, q);
				goto fail;
			}
			for (uint32_t idx = start; idx < start + cnt;
			     idx += 1024) {
				void *e[1024];
				uint32_t n = RTE_MIN(1024u,
					start + cnt - idx);

				for (uint32_t k = 0; k < n; k++)
					e[k] = ub_ring_elem_pack((uint8_t)pi,
						((uint64_t)idx + k) *
						(uint64_t)stride);
				rte_ring_enqueue_burst(h->data_rings[gq],
					e, n, NULL);
			}
			start += cnt;
			gq++;
		}
		for (uint32_t idx = n_excl + 1; idx < mx; idx += 1024) {
			void *e[1024];
			uint32_t n = RTE_MIN(1024u, mx - idx);

			for (uint32_t k = 0; k < n; k++)
				e[k] = ub_ring_elem_pack((uint8_t)pi,
					((uint64_t)idx + k) * (uint64_t)stride);
			rte_ring_enqueue_burst(h->shared_rings[pi], e, n, NULL);
		}
		UB_RING_LOG(INFO, "data ep%u: %u bufs elt=%u stride=%u "
			"ratio=%u%% excl=%u queues=%u",
			pi, mx, elt_sz, stride, ratio, n_excl, nq);
	}
	if (nb_prov == 0) {
		UB_RING_LOG(ERR, "no provider endpoints found (pn/un mismatch?)");
		rte_errno = EINVAL;
		goto fail;
	}
	if (nb_prov != cfg->nb_providers) {
		UB_RING_LOG(ERR, "only %u/%u provider endpoints resolved",
			nb_prov, cfg->nb_providers);
		rte_errno = EINVAL;
		goto fail;
	}
	h->nb_providers = nb_prov;
	for (uint32_t i = 0; i < nb_prov; i++)
		h->provider_idx[i] = pi_arr[i];

	/* data-plane tx view: global queue id = provider order x subqueue.
	 * Each entry is the provider's rx ring (what this user writes). */
	uint32_t tq = 0;
	for (uint32_t p = 0; p < nb_prov; p++) {
		if (pq_arr[p] > UB_RING_MAX_QUEUES - tq) {
			UB_RING_LOG(ERR, "total queues exceed %u",
				UB_RING_MAX_QUEUES);
			rte_errno = EINVAL;
			goto fail;
		}
		tq += pq_arr[p];
	}
	if (tq == 0) {
		UB_RING_LOG(ERR, "providers expose no data-plane queues");
		rte_errno = EINVAL;
		goto fail;
	}
	if (gq != tq) {
		UB_RING_LOG(ERR, "queue count mismatch: built %u expected %u",
			gq, tq);
		rte_errno = EINVAL;
		goto fail;
	}
	h->total_queues = tq;
	h->data_caches = rte_zmalloc(NULL,
		sizeof(h->data_caches[0]) * tq, 0);
	if (!h->data_caches) {
		UB_RING_LOG(ERR, "data cache array alloc failed (tq=%u)", tq);
		goto fail;
	}
	h->rx_rings = rte_malloc(NULL, tq * sizeof(void *), 0);
	if (!h->rx_rings) {
		UB_RING_LOG(ERR, "ring array alloc failed (tq=%u)", tq);
		goto fail;
	}
	uint32_t idx = 0;
	for (uint32_t p = 0; p < nb_prov; p++) {
		uint32_t pi = pi_arr[p], nq = pq_arr[p];
		h->provider_base_qid[pi] = idx;
		for (uint32_t q = 0; q < nq; q++) {
			h->rx_rings[idx] = rte_ub_dsm_rx_ring(dsm, pi, q);
			h->queue_to_provider[idx] = pi;
			idx++;
		}
	}
	h->qcache = rte_zmalloc(NULL, sizeof(h->qcache[0]) * tq, 0);
	if (!h->qcache) {
		UB_RING_LOG(ERR, "rxq cache array alloc failed (tq=%u)", tq);
		goto fail;
	}

	/* phase 2: data rings populated — set our own bit and wait for every
	 * peer (all providers) to be ready too */
	rte_ub_dsm_set_data_ready(dsm);
	if (rte_ub_dsm_wait_all_data_ready(dsm) < 0) {
		UB_RING_LOG(ERR, "phase2 timeout (peers never DATA_RING_READY)");
		rte_errno = ETIMEDOUT;
		goto fail;
	}

	UB_RING_LOG(INFO, "user done: ep=%u/%u %u providers, %u queues, "
		"share_level=%u", h->my_index, h->nb_endpoints, nb_prov, tq,
		h->share_level);
	return h;

fail:
	rte_ub_ring_fini(h);
	return NULL;
}

/* ---- Alloc / Return / Collect ---- */

/* Level 1: one queue's exclusive share. Returns the app-visible pointer,
 * or NULL when the queue's data ring and its per-queue cache are empty. */
static void *
alloc_exclusive(struct rte_ub_ring_handle *h, uint32_t queue_id)
{
	uint32_t pi = h->queue_to_provider[queue_id];
	uint32_t lcore;
	struct data_cache *c = &h->data_caches[queue_id];
	struct rte_ring *r = h->data_rings[queue_id];
	void *e;

	if (!r)
		return NULL;

	/*
	 * Per-queue cache: one SC bulk dequeue fills 512 slots, then the
	 * hot path is an array pop. The cache is owned by this queue's
	 * single sender; do not share it with another lcore.
	 */
	lcore = rte_lcore_id();
	if (lcore < RTE_MAX_LCORE) {
		if (!c->owner_set) {
			c->owner_set = true;
			c->owner_lcore = lcore;
		}
		if (c->owner_lcore == lcore) {
			if (c->len == 0) {
				uint32_t n = rte_ring_sc_dequeue_burst(r,
					c->offs, UB_RING_DATA_REFILL, NULL);

				if (n == 0)
					return NULL;
				c->len = n;
				UB_RING_FLOW_N("alloc_buf", n);
			}
			e = c->offs[--c->len];
			return ub_ring_buf_ptr(h->peers[pi].chunk_base,
				ub_ring_elem_get_offset(e));
		}
	}

	/* Non-EAL thread or lcore mismatch: bypass the owner cache and
	 * take one element directly. */
	if (rte_ring_sc_dequeue(r, &e) != 0)
		return NULL;
	UB_RING_FLOW_N("alloc_buf", 1);
	return ub_ring_buf_ptr(h->peers[pi].chunk_base,
		ub_ring_elem_get_offset(e));
}

static void *alloc_shared_l2(struct rte_ub_ring_handle *h, uint32_t pi,
			     struct rxq_cache *qc);
static void *alloc_shared_l3(struct rte_ub_ring_handle *h, uint32_t target,
			     struct rxq_cache *qc, uint32_t *provider_index);

/*
 * Return a single-owner cache's elements to its shared ring. The cache owns
 * buffers that are no longer in the ring, so a full ring means the cache
 * accounting is off; keep the unsent tail and retry next time instead of
 * dropping it.
 */
static void
shared_cache_flush(struct rte_ub_ring_handle *h, uint32_t pi,
		   struct shared_cache *c)
{
	struct rte_ring *r;
	uint32_t s, remain;

	if (!c->len)
		return;
	r = h->shared_rings ? h->shared_rings[pi] : NULL;
	if (!r)
		return;
	s = rte_ring_mp_enqueue_burst(r, c->elems, c->len, NULL);
	if (s == c->len) {
		c->len = 0;
		return;
	}
	remain = c->len - s;
	memmove(c->elems, &c->elems[s], remain * sizeof(c->elems[0]));
	c->len = remain;
}

/*
 * L3 entries may belong to different providers; enqueue consecutive runs by
 * owner. Fills append providers in order and pops take from the tail, so the
 * remaining prefix stays grouped.
 */
static void
l3_cache_flush(struct rte_ub_ring_handle *h, struct shared_cache *c)
{
	uint32_t k = 0;

	if (!c->len || !h->shared_rings)
		return;
	while (k < c->len) {
		uint32_t pi = ub_ring_elem_get_node(c->elems[k]);
		uint32_t run = 1;
		uint32_t s, remain;
		struct rte_ring *r;

		while (k + run < c->len &&
		       ub_ring_elem_get_node(c->elems[k + run]) == pi)
			run++;
		r = h->shared_rings[pi];
		if (!r) {
			remain = c->len - k;
			memmove(c->elems, &c->elems[k],
				remain * sizeof(c->elems[0]));
			c->len = remain;
			return;
		}
		s = rte_ring_mp_enqueue_burst(r, &c->elems[k], run, NULL);
		if (s < run) {
			remain = c->len - k - s;
			memmove(c->elems, &c->elems[k + s],
				remain * sizeof(c->elems[0]));
			c->len = remain;
			return;
		}
		k += run;
	}
	c->len = 0;
}

#ifdef UB_RING_ANALYSIS
/* Check time after this many allocations per queue (~10 ms at 0.4 Mpps). */
#define UB_RING_INFLIGHT_LOG_CHECK 4096

static inline uint32_t
rxq_excl(struct rte_ub_ring_handle *h, uint32_t queue_id)
{
	uint32_t pi = h->queue_to_provider[queue_id];
	uint32_t local_q = queue_id - h->provider_base_qid[pi];

	return h->peers[pi].q_base +
		(local_q < h->peers[pi].q_rem);
}

/* All buffers owned by the user that are outside every free list/cache. */
static uint64_t
total_inflight(struct rte_ub_ring_handle *h)
{
	uint64_t total = 0, free = 0;
	uint32_t pi, q;

	for (pi = 0; pi < UB_RING_MAX_NODES; pi++) {
		if (!h->peers[pi].is_provider)
			continue;
		if (h->peers[pi].chunk_count)
			total += h->peers[pi].chunk_count - 1;
		if (h->shared_rings && h->shared_rings[pi])
			free += rte_ring_count(h->shared_rings[pi]);
	}
	for (q = 0; q < h->total_queues; q++) {
		if (h->data_rings && h->data_rings[q])
			free += rte_ring_count(h->data_rings[q]);
		if (h->data_caches)
			free += h->data_caches[q].len;
		if (h->qcache) {
			free += h->qcache[q].l2.len;
			free += h->qcache[q].l3.len;
		}
	}
	return total > free ? total - free : 0;
}

static inline uint64_t
rate_per_sec(uint64_t count, uint64_t elapsed_tsc, uint64_t hz)
{
	return elapsed_tsc ? count * hz / elapsed_tsc : 0;
}

static inline uint64_t
tsc_to_ms(uint64_t cycles, uint64_t hz)
{
	return hz ? cycles * 1000 / hz : 0;
}

#ifdef UB_RING_SUMMARY_LOG
/*
 * Once-per-second summary: exclusive in-flight buffers plus per-level hit
 * rates and no-buffer rate. The exclusive in-flight value is the L_q
 * sample used to size the exclusive slice without measuring T_q.
 */
static void
log_inflight(struct rte_ub_ring_handle *h, uint32_t queue_id,
	     struct rxq_cache *qc, uint64_t now)
{
	struct rxq_flow_stats *st = &qc->stats;
	uint64_t hz = rte_get_tsc_hz();
	uint64_t elapsed = st->summary_tsc ? now - st->summary_tsc : 0;
	uint64_t attempts = st->attempts - st->summary_attempts;
	uint64_t l1 = st->l1_hits - st->summary_l1_hits;
	uint64_t l2 = st->l2_hits - st->summary_l2_hits;
	uint64_t l3 = st->l3_hits - st->summary_l3_hits;
	uint64_t fails = st->fails - st->summary_fails;
	uint64_t total = total_inflight(h);
	uint32_t pi = h->queue_to_provider[queue_id];
	uint32_t excl = rxq_excl(h, queue_id);
	uint32_t ring = h->data_rings[queue_id] ?
		rte_ring_count(h->data_rings[queue_id]) : 0;
	uint32_t cache = h->data_caches[queue_id].len;
	uint32_t l1_free = ring + cache;
	uint32_t inflight = l1_free < excl ? excl - l1_free : 0;
	uint32_t shared = 0;

	if (h->shared_rings && h->shared_rings[pi])
		shared = rte_ring_count(h->shared_rings[pi]);

	UB_RING_LOG(INFO, "[inflight] q=%u pi=%u excl=%u ring=%u cache=%u "
		"inflight=%u l2=%u l3=%u shared=%u total=%"PRIu64,
		queue_id, pi, excl, ring, cache, inflight,
		qc->l2.len, qc->l3.len, shared, total);
	UB_RING_LOG(INFO, "[flow] q=%u attempts=%"PRIu64"/s l1=%"PRIu64
		"/s l2=%"PRIu64"/s l3=%"PRIu64"/s fail=%"PRIu64"/s",
		queue_id, rate_per_sec(attempts, elapsed, hz),
		rate_per_sec(l1, elapsed, hz), rate_per_sec(l2, elapsed, hz),
		rate_per_sec(l3, elapsed, hz),
		rate_per_sec(fails, elapsed, hz));

	st->summary_tsc = now;
	st->summary_attempts = st->attempts;
	st->summary_l1_hits = st->l1_hits;
	st->summary_l2_hits = st->l2_hits;
	st->summary_l3_hits = st->l3_hits;
	st->summary_fails = st->fails;
}

#endif /* UB_RING_SUMMARY_LOG */

static void
flow_stats_window(struct rte_ub_ring_handle *h, uint32_t queue_id,
		  struct rxq_cache *qc, uint64_t now)
{
	struct rxq_flow_stats *st = &qc->stats;
	uint64_t hz = rte_get_tsc_hz();
	uint64_t elapsed = now - st->window_start_tsc;
	uint64_t rate, total, drops, start_tsc;
	uint32_t pi = h->queue_to_provider[queue_id];
	uint32_t excl = rxq_excl(h, queue_id);
	uint32_t ring = h->data_rings[queue_id] ?
		rte_ring_count(h->data_rings[queue_id]) : 0;
	uint32_t cache = h->data_caches[queue_id].len;
	uint32_t l1_free = ring + cache;
	uint32_t inflight = l1_free < excl ? excl - l1_free : 0;
	bool rate_high, l1_low, l2_used, pressure, elephant_like;
	bool rate_normal, drained;
	uint64_t inflight_limit, total_limit;

	if (!elapsed)
		return;

	rate = rate_per_sec(st->win_attempts, elapsed, hz);
	total = total_inflight(h);
	drops = st->fails - st->elephant_start_fails;

	rate_high = st->base_attempts_ps &&
		rate * 100 > st->base_attempts_ps * UB_RING_ELEPHANT_RATE_PCT;
	l1_low = excl && l1_free < excl / UB_RING_ELEPHANT_L1_LOW_DIV;
	l2_used = st->win_l2_hits > 0;
	pressure = l1_low || l2_used ||
		(excl && inflight >= excl * 3 / 4);
	elephant_like = rate_high && pressure;

	if (st->state == UB_RING_FLOW_NORMAL ||
	    st->state == UB_RING_FLOW_SUSPECT) {
		if (elephant_like) {
			if (st->state == UB_RING_FLOW_NORMAL) {
				st->state = UB_RING_FLOW_SUSPECT;
				st->suspect_start_tsc = now;
				st->elephant_start_fails = st->fails;
				st->suspect_windows = 0;
				st->drop_logged = false;
			}
			st->suspect_windows++;
			if (st->suspect_windows >=
			    UB_RING_ELEPHANT_CONFIRM_WINDOWS) {
				st->state = UB_RING_FLOW_ELEPHANT;
				st->elephant_start_tsc = st->suspect_start_tsc;
				st->peak_inflight = inflight;
				st->peak_total_inflight = total;
				st->peak_rate = rate;
				st->quiet_windows = 0;
				st->drain_windows = 0;
				UB_RING_LOG(INFO, "[elephant] start q=%u pi=%u "
					"rate=%"PRIu64"/s base=%"PRIu64"/s "
					"inflight=%u/%u l1_free=%u l2=%u l3=%u "
					"total=%"PRIu64" drops=%"PRIu64,
					queue_id, pi, rate,
					st->base_attempts_ps, inflight, excl,
					l1_free, qc->l2.len, qc->l3.len, total,
					drops);
			}
		} else if (st->state == UB_RING_FLOW_SUSPECT) {
			st->state = UB_RING_FLOW_NORMAL;
			st->suspect_windows = 0;
			st->drop_logged = false;
		}
	}

	if ((st->state == UB_RING_FLOW_SUSPECT ||
	     st->state == UB_RING_FLOW_ELEPHANT) &&
	    st->win_fails && !st->drop_logged) {
		st->drop_start_tsc = now;
		st->drop_logged = true;
		start_tsc = st->suspect_start_tsc ?
			st->suspect_start_tsc : st->elephant_start_tsc;
		UB_RING_LOG(WARNING, "[elephant] no-buffer q=%u "
			"elapsed_ms=%"PRIu64" drops=%"PRIu64
			" inflight=%u/%u l2=%u l3=%u total=%"PRIu64,
			queue_id, tsc_to_ms(now - start_tsc, hz), drops,
			inflight, excl, qc->l2.len, qc->l3.len, total);
	}

	if (st->state == UB_RING_FLOW_ELEPHANT) {
		if (inflight > st->peak_inflight)
			st->peak_inflight = inflight;
		if (total > st->peak_total_inflight)
			st->peak_total_inflight = total;
		if (rate > st->peak_rate)
			st->peak_rate = rate;
		rate_normal = st->base_attempts_ps ?
			rate * 100 <= st->base_attempts_ps *
				UB_RING_ELEPHANT_END_PCT :
			rate * 2 <= st->peak_rate;
		if (rate_normal)
			st->quiet_windows++;
		else
			st->quiet_windows = 0;
		if (st->quiet_windows >= UB_RING_ELEPHANT_END_WINDOWS) {
			st->state = UB_RING_FLOW_DRAINING;
			st->end_tsc = now;
			UB_RING_LOG(INFO, "[elephant] end q=%u "
				"duration_ms=%"PRIu64" peak_inflight=%"PRIu64
				" peak_total=%"PRIu64" drops=%"PRIu64,
				queue_id,
				tsc_to_ms(now - st->elephant_start_tsc, hz),
				st->peak_inflight, st->peak_total_inflight,
				drops);
		}
	}

	if (st->state == UB_RING_FLOW_DRAINING) {
		inflight_limit = st->base_inflight +
			excl / UB_RING_ELEPHANT_DRAIN_MARGIN_DIV;
		total_limit = st->base_total_inflight ?
			st->base_total_inflight +
				st->base_total_inflight /
				UB_RING_ELEPHANT_DRAIN_MARGIN_DIV : total;
		drained = inflight <= inflight_limit &&
			total <= total_limit &&
			qc->l2.len == 0 && qc->l3.len == 0;
		if (drained)
			st->drain_windows++;
		else
			st->drain_windows = 0;
		if (st->drain_windows >= UB_RING_ELEPHANT_DRAIN_WINDOWS) {
			UB_RING_LOG(INFO, "[elephant] drained q=%u "
				"drain_ms=%"PRIu64" inflight=%u/%u l2=%u "
				"l3=%u total=%"PRIu64,
				queue_id, tsc_to_ms(now - st->end_tsc, hz),
				inflight, excl, qc->l2.len, qc->l3.len,
				total);
			st->state = UB_RING_FLOW_NORMAL;
			st->suspect_windows = 0;
			st->quiet_windows = 0;
			st->drain_windows = 0;
			st->drop_logged = false;
		}
	}

	if (st->state == UB_RING_FLOW_NORMAL && !rate_high &&
	    st->win_attempts) {
		if (!st->base_attempts_ps)
			st->base_attempts_ps = rate;
		else
			st->base_attempts_ps =
				(st->base_attempts_ps * 7 + rate) / 8;
		if (!st->base_inflight)
			st->base_inflight = inflight;
		else
			st->base_inflight =
				(st->base_inflight * 7 + inflight) / 8;
		if (!st->base_total_inflight)
			st->base_total_inflight = total;
		else
			st->base_total_inflight =
				(st->base_total_inflight * 7 + total) / 8;
	}

	st->win_attempts = 0;
	st->win_l1_hits = 0;
	st->win_l2_hits = 0;
	st->win_l3_hits = 0;
	st->win_fails = 0;
	st->window_start_tsc = now;
}

static inline void
flow_stats_tick(struct rte_ub_ring_handle *h, uint32_t queue_id,
		struct rxq_cache *qc)
{
	uint64_t now, hz, window;

	if (++qc->inflight_log_count < UB_RING_INFLIGHT_LOG_CHECK)
		return;
	qc->inflight_log_count = 0;
	now = rte_rdtsc();
	hz = rte_get_tsc_hz();
	window = hz * UB_RING_STATS_WINDOW_MS / 1000;
	if (!qc->stats.window_start_tsc) {
		qc->stats.window_start_tsc = now;
		qc->stats.next_window_tsc = now + window;

#ifdef UB_RING_SUMMARY_LOG
		qc->stats.summary_tsc = now;
		qc->inflight_log_tsc = now + hz;
#endif
		return;
	}
	if (now >= qc->stats.next_window_tsc) {
		flow_stats_window(h, queue_id, qc, now);
		qc->stats.next_window_tsc = now + window;
	}

#ifdef UB_RING_SUMMARY_LOG
	if (now >= qc->inflight_log_tsc) {
		log_inflight(h, queue_id, qc, now);
		qc->inflight_log_tsc = now + hz;
	}
#endif
}
#endif /* UB_RING_ANALYSIS */

#ifdef UB_RING_ANALYSIS
#define UB_RING_STATS_TICK(h, q, qc) flow_stats_tick(h, q, qc)
#ifdef UB_RING_SUMMARY_LOG
#define UB_RING_SUMMARY_INC(qc, field) ((qc)->stats.field++)
#else
#define UB_RING_SUMMARY_INC(qc, field) ((void)(qc))
#endif
#define UB_RING_STATS_ATTEMPT(qc) do { \
	UB_RING_SUMMARY_INC(qc, attempts); \
	(qc)->stats.win_attempts++; \
} while (0)
#define UB_RING_STATS_HIT(qc, lvl) do { \
	UB_RING_SUMMARY_INC(qc, lvl##_hits); \
	(qc)->stats.win_##lvl##_hits++; \
} while (0)
#define UB_RING_STATS_FAIL(qc) do { \
	(qc)->stats.fails++; \
	(qc)->stats.win_fails++; \
} while (0)
#else
#define UB_RING_STATS_TICK(h, q, qc) do { \
	(void)(h); (void)(q); (void)(qc); \
} while (0)
#define UB_RING_STATS_ATTEMPT(qc) ((void)(qc))
#define UB_RING_STATS_HIT(qc, lvl) ((void)(qc))
#define UB_RING_STATS_FAIL(qc) ((void)(qc))
#endif

void *
rte_ub_ring_alloc_buf_ex(struct rte_ub_ring_handle *h, uint32_t queue_id,
			 uint32_t *provider_index)
{
	uint32_t target;
	struct rxq_cache *qc;
	void *buf;

	if (!h || h->role != UB_RING_ROLE_USER ||
	    queue_id >= h->total_queues || !h->data_rings)
		return NULL;
	target = h->queue_to_provider[queue_id];
	qc = &h->qcache[queue_id];
	UB_RING_STATS_TICK(h, queue_id, qc);
	UB_RING_STATS_ATTEMPT(qc);

	/* Level 1: this queue's exclusive share. */
	buf = alloc_exclusive(h, queue_id);
	if (buf) {
		UB_RING_STATS_HIT(qc, l1);
		qc->l1_run++;
		qc->l1l2_run++;
		if (qc->l1_run >= UB_RING_CACHE_L1_RUN) {
			/*
			 * Strictly consecutive L1: both fallback caches
			 * are no longer needed.
			 */
			shared_cache_flush(h, target, &qc->l2);
			l3_cache_flush(h, &qc->l3);
			qc->l1_run = 0;
			qc->l1l2_run = 0;
		} else if (qc->l1l2_run >= UB_RING_CACHE_L1L2_RUN) {
			/*
			 * L1+L2 is carrying the queue; drop the foreign
			 * borrow cache. The L1 run may continue.
			 */
			l3_cache_flush(h, &qc->l3);
			qc->l1l2_run = 0;
		}
		if (provider_index)
			*provider_index = target;
		return buf;
	}
	qc->l1_run = 0;

	/* Level 2: the target provider's shared slice. */
	if (h->shared_rings && h->shared_rings[target]) {
		buf = alloc_shared_l2(h, target, qc);
		if (buf) {
			UB_RING_STATS_HIT(qc, l2);
			/* An L2 hit breaks the consecutive L1 run. */
			qc->l1_run = 0;
			qc->l1l2_run++;
			if (qc->l1l2_run >= UB_RING_CACHE_L1L2_RUN) {
				l3_cache_flush(h, &qc->l3);
				qc->l1l2_run = 0;
			}
			if (provider_index)
				*provider_index = target;
			return buf;
		}
	}

	/*
	 * Level 3: another provider's shared slice. NODE mode deliberately
	 * stops after level 2.
	 */
	if (h->share_level == RTE_UB_RING_SHARE_LEVEL_SUPER_NODE &&
	    h->shared_rings) {
		buf = alloc_shared_l3(h, target, qc, provider_index);
		if (buf) {
			UB_RING_STATS_HIT(qc, l3);
			qc->l1_run = 0;
			qc->l1l2_run = 0;
			return buf;
		}
	}
	UB_RING_STATS_FAIL(qc);
	qc->l1_run = 0;
	qc->l1l2_run = 0;
	return NULL;
}

/*
 * Level 2: the destination provider's shared slice, staged in the rxq's
 * L2 cache. Refill is one 512-wide MC dequeue; the hot path is an array
 * pop.
 */
static void *
alloc_shared_l2(struct rte_ub_ring_handle *h, uint32_t pi,
		struct rxq_cache *qc)
{
	if (!h->shared_rings || !h->shared_rings[pi])
		return NULL;
	if (qc->l2.len == 0) {
		uint32_t n = rte_ring_mc_dequeue_burst(h->shared_rings[pi],
			qc->l2.elems, UB_RING_SHARED_CACHE_SIZE, NULL);
		if (n == 0)
			return NULL;
		qc->l2.len = n;
		UB_RING_FLOW_N("alloc_buf_shared_cached", n);
	}
	void *e = qc->l2.elems[--qc->l2.len];

	return ub_ring_buf_ptr(h->peers[pi].chunk_base,
		ub_ring_elem_get_offset(e));
}

/*
 * Level 3: another provider's shared slice, staged in the rxq's L3 cache.
 * A refill walks the providers once and takes up to 512 elements total, so
 * a steady-state borrow does not scan/probe per packet.
 */
static void *
alloc_shared_l3(struct rte_ub_ring_handle *h, uint32_t target,
		struct rxq_cache *qc, uint32_t *provider_index)
{
	if (!h->shared_rings)
		return NULL;
	if (qc->l3.len == 0) {
		uint32_t total = 0;

		for (uint32_t k = 0; k < h->nb_providers &&
				     total < UB_RING_SHARED_CACHE_SIZE; k++) {
			uint32_t pi = h->provider_idx[k];

			if (pi == target || !h->shared_rings[pi])
				continue;
			total += rte_ring_mc_dequeue_burst(
				h->shared_rings[pi], &qc->l3.elems[total],
				UB_RING_SHARED_CACHE_SIZE - total, NULL);
		}
		if (total == 0)
			return NULL;
		qc->l3.len = total;
		UB_RING_FLOW_N("alloc_buf_shared", total);
	}
	void *e = qc->l3.elems[--qc->l3.len];
	uint32_t pi = ub_ring_elem_get_node(e);

	if (provider_index)
		*provider_index = pi;
	return ub_ring_buf_ptr(h->peers[pi].chunk_base,
		ub_ring_elem_get_offset(e));
}

/* ---- Return / Collect ---- */

void
rte_ub_ring_return_buf(struct rte_ub_ring_handle *h, void *buf)
{
	if (!h || !buf)
		return;
	struct ub_ring_buf_hdr *hd = ub_ring_buf_hdr(buf);
	uint32_t pi = hd->node_index;
	/* Role-aware routing:
	 *  - user handle: the buffer goes straight back to its owning
	 *    provider's queue data ring (exclusive) or shared ring.
	 *  - provider handle: the buffer is packed and returned via the
	 *    USER's request ring — the new return path (return ring is
	 *    gone). The user's single collect lcore picks it up. */
	if (h->role == UB_RING_ROLE_USER && h->data_rings) {
		void *e = buf_elem(buf);
		struct rte_ring *r;

		if (elem_is_shared(h, e))
			r = h->shared_rings[pi];
		else
			r = data_ring(h, pi, elem_queue(h, e));
		if (!r ||
		    rte_ring_mp_enqueue_bulk(r, &e, 1, NULL) != 1)
			UB_RING_LOSS_ADD("return_buf", 1, "own ring full");
		return;
	}
	/* provider path: enqueue to the USER's request ring slot [our
	 * endpoint index]. The request ring is the provider->user return
	 * channel. */
	struct rte_ring *rr = rte_ub_dsm_request_ring_to(h->dsm,
		h->return_user_ep);
	if (!rr) {
		UB_RING_LOG(ERR, "return_buf %p: no user request ring (leak!)",
			buf);
		return;
	}
	void *e = buf_elem(buf);
	if (rte_ring_sp_enqueue_bulk(rr, &e, 1, NULL) != 1)
		UB_RING_LOSS_ADD("return_buf", 1, "user request ring full");
}

uint16_t
rte_ub_ring_return_burst(struct rte_ub_ring_handle *h, void **bufs, uint16_t nb)
{
	struct rte_ring *rr;
	uint32_t k = 0;

	if (!h || !bufs || !nb)
		return 0;

	void *e[nb];
	for (uint16_t i = 0; i < nb; i++)
		e[i] = buf_elem(bufs[i]);

	if (h->role == UB_RING_ROLE_USER && h->data_rings) {
		while (k < nb) {
			uint32_t ni = ub_ring_elem_get_node(e[k]);
			bool sh = elem_is_shared(h, e[k]);
			uint32_t q = sh ? 0 : elem_queue(h, e[k]);
			uint32_t run = 1;
			struct rte_ring *r;

			while (k + run < nb) {
				bool nsh;

				if (ub_ring_elem_get_node(e[k + run]) != ni)
					break;
				nsh = elem_is_shared(h, e[k + run]);
				if (nsh != sh)
					break;
				if (!sh && elem_queue(h, e[k + run]) != q)
					break;
				run++;
			}
			r = sh ? (h->shared_rings ? h->shared_rings[ni] :
				  NULL) : data_ring(h, ni, q);
			if (!r)
				break;

			uint32_t s = rte_ring_mp_enqueue_bulk(r,
				&e[k], run, NULL);
			k += s;
			if (s < run)
				break;
		}
		UB_RING_FLOW_N("return_burst", k);
		return (uint16_t)k;
	}

	/* Provider path: one request ring, one bulk enqueue. The caller owns
	 * any unsent tail and must retry it. */
	rr = rte_ub_dsm_request_ring_to(h->dsm, h->return_user_ep);
	if (!rr)
		return 0;
	k = rte_ring_sp_enqueue_bulk(rr, e, nb, NULL);
	UB_RING_FLOW_N("return_burst", k);
	return (uint16_t)k;
}

void
rte_ub_ring_free_buf(struct rte_ub_ring_handle *h, void *buf)
{
	if (!h || !buf)
		return;
	/* single buffer only — chain segments are freed separately by the
	 * caller. Ownership comes from the 64B header (O(1), no node
	 * scan) */
	struct ub_ring_buf_hdr *hd = ub_ring_buf_hdr(buf);
	uint32_t ni = hd->node_index;
	void *e = ub_ring_elem_pack((uint8_t)ni, hd->offset);
	/* user: return to the owning provider's queue data ring (exclusive)
	 * or shared ring (MP, concurrent with collect); provider: return via
	 * the USER's request ring as a packed {pi, offset} element */
	if (h->role == UB_RING_ROLE_USER && h->data_rings) {
		struct rte_ring *r;

		if (elem_is_shared(h, e))
			r = h->shared_rings ? h->shared_rings[ni] : NULL;
		else
			r = data_ring(h, ni, elem_queue(h, e));
		if (!r || rte_ring_mp_enqueue_bulk(r, &e, 1, NULL) != 1)
			UB_RING_LOSS_ADD("free_buf", 1, "own ring full");
		return;
	}
	struct rte_ring *rr = rte_ub_dsm_request_ring_to(h->dsm,
		h->return_user_ep);
	if (rr) {
		void *pe = buf_elem(buf);
		if (rte_ring_sp_enqueue_bulk(rr, &pe, 1, NULL) != 1)
			UB_RING_LOSS_ADD("free_buf", 1,
				"user request ring full");
	} else {
		UB_RING_LOG(ERR, "free_buf %p: no user request ring (leak!)",
			buf);
	}
}

/* Return a FINAL packed {pi, offset} element to the right free list:
 * exclusive -> the owning queue's single-owner cache when called on that
 * queue's sender lcore, otherwise its data ring; shared -> the shared ring.
 * No 64B header read, the element already carries pi. */
void
rte_ub_ring_free_elem_cached(struct rte_ub_ring_handle *h, void *elem)
{
	if (!h || !elem)
		return;
	uint32_t pi = ub_ring_elem_get_node(elem);
	bool sh = elem_is_shared(h, elem);

	if (!h->data_rings) {
		/* no local data ring (e.g. provider role): fall back to the
		 * header-based free path */
		void *buf = ub_ring_buf_ptr(
			rte_ub_ring_get_data_buf_area(h, pi),
			ub_ring_elem_get_offset(elem));
		rte_ub_ring_free_buf(h, buf);
		return;
	}

	/* Shared elements go straight back to the shared ring. There is no
	 * per-lcore shared cache on the free path, so a borrowed buffer
	 * cannot be stranded on a lcore that no longer targets its owner. */
	if (sh) {
		struct rte_ring *r = h->shared_rings ? h->shared_rings[pi] : NULL;

		if (!r || rte_ring_mp_enqueue_bulk(r, &elem, 1, NULL) != 1)
			UB_RING_LOSS_ADD("free_elem_cached", 1,
				"shared ring full");
		return;
	}

	uint32_t q = elem_queue(h, elem);
	struct rte_ring *r = data_ring(h, pi, q);
	if (!r) {
		void *buf = ub_ring_buf_ptr(
			rte_ub_ring_get_data_buf_area(h, pi),
			ub_ring_elem_get_offset(elem));
		rte_ub_ring_free_buf(h, buf);
		return;
	}

	uint32_t lcore = rte_lcore_id();
	struct data_cache *c = data_cache(h, pi, q);
	if (c && lcore < RTE_MAX_LCORE && c->owner_set &&
	    c->owner_lcore == lcore &&
	    c->len < UB_RING_DATA_CACHE_SIZE) {
		c->offs[c->len++] = elem;
		return;
	}

	if (rte_ring_mp_enqueue_bulk(r, &elem, 1, NULL) != 1)
		UB_RING_LOSS_ADD("free_elem_cached", 1,
			"data queue ring full");
}

uint64_t
rte_ub_ring_collect(struct rte_ub_ring_handle *h)
{
	if (!h || !h->data_rings)
		return 0;
	/* Single-thread collect: SC-dequeue this endpoint's OWN request
	 * rings (one slot per peer endpoint — the return channel) and
	 * route each packed {pi, offset} element into pi's local ring by
	 * slice and exclusive queue: exclusive to data_rings[qid]
	 * (q recovered from offset), shared to the shared ring, AS-IS (all
	 * rings share one element format). This replaces the old
	 * fetch->mid->dispatch two-stage pipeline. */
	uint64_t total = 0;
	for (uint32_t peer = 0; peer < h->nb_endpoints; peer++) {
		if (peer == h->my_index)
			continue;
		/* the request-ring slot in OUR shm that peer writes when
		 * sending a request (returning a buffer) to us */
		struct rte_ring *rr = rte_ub_dsm_request_ring_from(h->dsm,
			peer);
		if (!rr)
			continue;
		void *elems[512];
		uint16_t n = (uint16_t)rte_ring_dequeue_burst(rr, elems,
			512, NULL);
		if (n == 0)
			continue;
		uint16_t k = 0;
		while (k < n) {
			uint32_t pi = ub_ring_elem_get_node(elems[k]);
			bool sh = elem_is_shared(h, elems[k]);
			uint32_t q = sh ? 0 : elem_queue(h, elems[k]);
			/* group consecutive same-(owner, slice, queue)
			 * elements into one bulk MP enqueue */
			uint16_t run = 1;
			while (k + run < n) {
				bool nsh;

				if (ub_ring_elem_get_node(elems[k + run]) != pi)
					break;
				nsh = elem_is_shared(h, elems[k + run]);
				if (nsh != sh)
					break;
				if (!sh && elem_queue(h,
					elems[k + run]) != q)
					break;
				run++;
			}
			struct rte_ring *r = sh ? (h->shared_rings ?
				h->shared_rings[pi] : NULL) :
				data_ring(h, pi, q);
			if (!r) {
				UB_RING_LOG(ERR,
					"collect: no ring for pi=%u q=%u "
					"(leak!)", pi, q);
				k += run;
				continue;
			}
			uint16_t s = rte_ring_mp_enqueue_bulk(r, &elems[k],
				run, NULL);
			if (s < run)
				UB_RING_LOSS_ADD("collect", run - s,
					"ring full (PERM LOSS)");
			k += run;
		}
		UB_RING_FLOW_N("collect", n);
		total += n;
	}
	return total;
}

uint32_t rte_ub_ring_get_data_elt_size(struct rte_ub_ring_handle *h, uint32_t pi)
{
	if (!h || pi >= UB_RING_MAX_NODES)
		return 0;
	return h->peers[pi].chunk_elt_size;
}

uint32_t rte_ub_ring_get_data_elt_stride(struct rte_ub_ring_handle *h, uint32_t pi)
{
	if (!h || pi >= UB_RING_MAX_NODES)
		return 0;
	return h->peers[pi].chunk_stride;
}

void *rte_ub_ring_get_data_buf_area(struct rte_ub_ring_handle *h, uint32_t pi)
{
	if (!h || pi >= UB_RING_MAX_NODES)
		return NULL;
	return h->peers[pi].chunk_base;
}

uint32_t rte_ub_ring_get_total_bufs(struct rte_ub_ring_handle *h)
{
	if (!h)
		return 0;
	uint32_t t = 0;
	for (uint32_t i = 0; i < UB_RING_MAX_NODES; i++)
		t += h->peers[i].chunk_count;
	return t;
}

/* ---- Send / Recv / Flush / Fini ---- */

uint16_t rte_ub_ring_send_burst(struct rte_ub_ring_handle *h, uint32_t q,
		void **e, uint16_t n)
{
	if (!h || q >= h->total_queues || !e || !n)
		return 0;
	/* elements are already in the FINAL packed {pi, offset} form
	 * (ub_ring_elem_pack) — enqueue as-is, no re-encoding. The target
	 * is the provider's rx ring (this user's local tx view). */
	uint16_t s = (uint16_t)rte_ring_enqueue_burst(h->rx_rings[q], e, n,
		NULL);
	if (s < n)
		UB_RING_LOSS_ADD("send_burst", n - s,
			"rx_ring full (backpressure)");
	return s;
}

uint16_t rte_ub_ring_recv_burst(struct rte_ub_ring_handle *h, uint32_t q,
		void **b, uint16_t n)
{
	if (!h || q >= h->total_queues || !b || !n)
		return 0;
	/* raw ring elements: packed {pi, offset}. Rings only ever carry 8B
	 * values — decoding is the caller's job. On a provider this is
	 * its own rx ring; on a user with 0 rx rings total_queues is 0. */
	uint16_t r = (uint16_t)rte_ring_dequeue_burst(h->rx_rings[q], b, n,
		NULL);
	if (r)
		UB_RING_FLOW_N("recv_burst", r);
	return r;
}

int rte_ub_ring_enable_mpmc(struct rte_ub_ring_handle *h)
{
	if (!h || h->mpmc_enabled)
		return -EINVAL;
	h->shadow_tx = rte_zmalloc(NULL, h->total_queues * sizeof(void *), 0);
	h->tx_pending = rte_zmalloc(NULL,
		h->total_queues * sizeof(struct tx_pending), 0);
	if (!h->shadow_tx || !h->tx_pending) {
		UB_RING_LOG(ERR, "enable_mpmc: shadow array alloc failed "
			"(rte_errno=%d %s)", rte_errno, rte_strerror(rte_errno));
		return -ENOMEM;
	}
	for (uint32_t q = 0; q < h->total_queues; q++) {
		/* shadow_tx depth = 2x the owning provider's chunk count, so
		 * the producers can run up to a full buffer pool ahead of the
		 * flusher. stx: MP/SC (multiple send-side lcores enqueue, flush
		 * lcore dequeues) */
		uint32_t stx_depth = 2u *
			h->peers[h->queue_to_provider[q]].chunk_count;
		if (stx_depth < 2 || stx_depth > RTE_RING_SZ_MASK ||
		    !rte_is_power_of_2(stx_depth)) {
			UB_RING_LOG(ERR, "enable_mpmc: invalid shadow_tx "
				"depth %u for queue %u", stx_depth, q);
			return -EINVAL;
		}
		char n[64];
		snprintf(n, 64, "stx%u", q);
		h->shadow_tx[q] = rte_ring_create(n, stx_depth, rte_socket_id(),
			RING_F_SC_DEQ);
		if (!h->shadow_tx[q]) {
			UB_RING_LOG(ERR, "enable_mpmc: stx%u create failed "
				"(rte_errno=%d %s)", q, rte_errno,
				rte_strerror(rte_errno));
			return -ENOMEM;
		}
		/* tx_pending[q] is zeroed here; the flush lcore owns it. */
	}
	h->mpmc_enabled = true;
	return 0;
}

bool rte_ub_ring_is_mpmc_enabled(struct rte_ub_ring_handle *h)
{
	return h && h->mpmc_enabled;
}

int rte_ub_ring_is_provider(struct rte_ub_ring_handle *h)
{
	if (!h)
		return -EINVAL;
	return h->role == UB_RING_ROLE_PROVIDER;
}

/* enqueue FINAL packed {pi, offset} elements to shadow_tx — already
 * in ring element form, nothing is re-encoded here */
uint16_t rte_ub_ring_mp_send_burst(struct rte_ub_ring_handle *h, uint32_t q,
		void **e, uint16_t n)
{
	if (!h || !h->mpmc_enabled || q >= h->total_queues || !e || !n)
		return 0;
	return (uint16_t)rte_ring_enqueue_burst(h->shadow_tx[q], e, n, NULL);
}

uint64_t rte_ub_ring_flush_tx(struct rte_ub_ring_handle *h, uint32_t q)
{
	if (!h || !h->mpmc_enabled || q >= h->total_queues ||
	    !h->tx_pending)
		return 0;

	struct tx_pending *p = &h->tx_pending[q];

	/* If the previous round left elements behind, retry them first.
	 * They stay at p->elems + p->head in FIFO order; no tail
	 * re-enqueue, no ring churn, and no fresh shadow work until this
	 * pending batch is fully pushed. */
	if (p->len) {
		uint32_t s = rte_ring_enqueue_burst(h->rx_rings[q],
			p->elems + p->head, p->len, NULL);

		p->head += s;
		p->len -= s;
		if (p->len == 0)
			p->head = 0;
		if (s)
			UB_RING_FLOW_N("flush_tx", s);
		return s;
	}

	/* Pending empty: pull one fresh batch and try to push it. */
	uint32_t n = rte_ring_dequeue_burst(h->shadow_tx[q],
		p->elems, UB_RING_FLUSH_BURST, NULL);
	if (n == 0)
		return 0;

	uint32_t s = rte_ring_enqueue_burst(h->rx_rings[q],
		p->elems, n, NULL);
	p->head = s;
	p->len = n - s;
	if (p->len == 0)
		p->head = 0;
	if (s)
		UB_RING_FLOW_N("flush_tx", s);
	return s;
}

void rte_ub_ring_flush_tx_all(struct rte_ub_ring_handle *h)
{
	if (!h || !h->mpmc_enabled)
		return;
	/* the peer keeps consuming until its workers finish, so the rx
	 * rings keep draining and this loop makes progress; give up after
	 * 1s without progress (peer may be done and rings full) */
	uint32_t prev = UINT32_MAX, stalled = 0;
	for (;;) {
		uint32_t pending = 0;
		for (uint32_t q = 0; q < h->total_queues; q++) {
			rte_ub_ring_flush_tx(h, q);
			pending += rte_ring_count(h->shadow_tx[q]) +
				h->tx_pending[q].len;
		}
		if (pending == 0)
			return;
		if (pending < prev) {
			prev = pending;
			stalled = 0;
		} else if (++stalled > 1000) {
			UB_RING_LOG(WARNING,
				"flush_tx_all: %u elems stuck (peer done?)",
				pending);
			return;
		}
		rte_delay_us(1000);
	}
}

int rte_ub_ring_get_queue_mapping(struct rte_ub_ring_handle *h, uint32_t pi,
		uint32_t sq, uint32_t *tx, uint32_t *rx)
{
	if (!h || !tx || !rx)
		return -EINVAL;
	if (pi >= UB_RING_MAX_NODES || !h->peers[pi].is_provider ||
	    sq >= h->peers[pi].nb_queues)
		return -EINVAL;
	uint32_t q = h->provider_base_qid[pi] + sq;
	if (q >= h->total_queues)
		return -EINVAL;
	*tx = q;
	*rx = q;
	return 0;
}

uint32_t rte_ub_ring_queue_to_provider(struct rte_ub_ring_handle *h, uint32_t q)
{
	return (!h || q >= h->total_queues) ? 0 : h->queue_to_provider[q];
}

uint32_t rte_ub_ring_get_total_queues(struct rte_ub_ring_handle *h)
{
	return h ? h->total_queues : 0;
}

int rte_ub_ring_get_node_index(struct rte_ub_ring_handle *h, uint32_t *i)
{
	if (!h || !i)
		return -EINVAL;
	*i = h->my_index;
	return 0;
}

uint32_t rte_ub_ring_get_nb_nodes(struct rte_ub_ring_handle *h)
{
	return h ? h->nb_endpoints : 0;
}

int rte_ub_ring_node_is_local(struct rte_ub_ring_handle *h, uint32_t idx)
{
	if (!h || idx >= h->nb_endpoints)
		return -EINVAL;
	/* node_name is the hostname written by ub_dsm on both sides, so
	 * comparing it with our own entry is the "same physical node"
	 * test. The result is stable for the handle lifetime, so callers
	 * may cache it instead of comparing on a hot path. */
	return strcmp(h->peers[idx].node_name,
		      h->peers[h->my_index].node_name) == 0;
}

int rte_ub_ring_get_peer_index(struct rte_ub_ring_handle *h, const char *hn,
		uint32_t *i)
{
	if (!h || !hn || !i)
		return -EINVAL;
	for (uint32_t j = 0; j < h->nb_endpoints; j++)
		if (!strcmp(h->peers[j].node_name, hn)) {
			*i = j;
			return 0;
		}
	return -ENOENT;
}

int rte_ub_ring_get_node_name(struct rte_ub_ring_handle *h, uint32_t idx,
		char *buf, uint32_t len)
{
	if (!h || !buf || !len || idx >= h->nb_endpoints)
		return -EINVAL;
	snprintf(buf, len, "%s", h->peers[idx].node_name);
	return 0;
}

void rte_ub_ring_fini(struct rte_ub_ring_handle *h)
{
	if (!h)
		return;
	/*
	 * Data plane must already be stopped. Return the L2/L3 prefetch
	 * before the shared rings disappear; otherwise those buffers stay
	 * parked in a queue cache that is about to be freed.
	 */
	if (h->qcache) {
		for (uint32_t qid = 0; qid < h->total_queues; qid++) {
			uint32_t pi = h->queue_to_provider[qid];

			shared_cache_flush(h, pi, &h->qcache[qid].l2);
			l3_cache_flush(h, &h->qcache[qid].l3);
		}
	}
	if (h->data_rings) {
		for (uint32_t i = 0; i < UB_RING_MAX_QUEUES; i++)
			if (h->data_rings[i])
				rte_ring_free(h->data_rings[i]);
		rte_free(h->data_rings);
	}
	if (h->shared_rings) {
		for (uint32_t i = 0; i < UB_RING_MAX_NODES; i++)
			if (h->shared_rings[i])
				rte_ring_free(h->shared_rings[i]);
		rte_free(h->shared_rings);
	}
	rte_free(h->data_caches);
	rte_free(h->qcache);
	if (h->shadow_tx) {
		for (uint32_t q = 0; q < h->total_queues; q++)
			rte_ring_free(h->shadow_tx[q]);
		rte_free(h->shadow_tx);
	}
	rte_free(h->tx_pending);
	rte_free(h->rx_rings);
	if (h->dsm)
		rte_ub_dsm_fini(h->dsm);
	rte_free(h);
}
