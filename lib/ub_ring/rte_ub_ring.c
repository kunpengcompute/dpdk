/* SPDX-License-Identifier: BSD-3-Clause */

#include <stdlib.h>
#include <string.h>
#include <stdbool.h>
#include <unistd.h>
#include <errno.h>
#include <inttypes.h>
#include <sys/mman.h>

#include <ubs_mem.h>

#include <rte_eal.h>
#include <rte_common.h>
#include <rte_log.h>
#include <rte_malloc.h>
#include <rte_errno.h>
#include <rte_cycles.h>
#include <rte_ring.h>

#include <rte_ub_ring.h>

RTE_LOG_REGISTER_DEFAULT(ub_ring_logtype, INFO);
#define RTE_LOGTYPE_UB_RING ub_ring_logtype
#define UB_RING_LOG(level, ...) \
	RTE_LOG_LINE_PREFIX(level, UB_RING, "%s(): ", __func__, __VA_ARGS__)

/* flow-trace helpers: per-site counters with at most one log line per
 * second, so the hot path never floods the console. Steady state should
 * show roughly equal +N/s on every site.
 * Only compiled in when -DUB_RING_FLOW_TRACE is set (debug builds —
 * see lib/ub_ring/meson.build); expands to nothing otherwise. */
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

/* Destination-provider shared-slice cache (user only). Shared buffers of
 * the DESTINATION provider use a small per-lcore cache with a bulk refill;
 * they are borrowable by many queues, so this cache cuts shared-ring
 * traffic without owning any queue's exclusive memory. Shared buffers
 * borrowed from OTHER providers stay uncached: they may be used by queues
 * that never target the owning provider, so a private cache could strand
 * them on the wrong lcore. */
#define UB_RING_SHARED_CACHE_SIZE 64
struct shared_cache {
	uint32_t len;
	void *offs[UB_RING_SHARED_CACHE_SIZE];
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

	/* local data rings (user only): data_rings[pi][q] is the
	 * free-list of provider pi's queue q exclusive share. Each queue
	 * owns a contiguous offset range; the return path recovers q from
	 * the packed element's offset. */
	struct rte_ring ***data_rings;
	/* shared-slice rings (user only): borrowable buffers of each
	 * provider, filled by user_init populate from the provider's
	 * shared ratio */
	struct rte_ring **shared_rings;

	/* per-lcore caches for the destination provider's SHARED slice
	 * (user only, one per provider) */
	struct shared_cache *shared_caches[UB_RING_MAX_NODES];
	/* per-{provider, queue} exclusive allocation caches (user only) */
	struct data_cache *data_caches[UB_RING_MAX_NODES];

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
	uint32_t queue_to_provider[UB_RING_MAX_QUEUES];
	uint32_t provider_base_qid[UB_RING_MAX_NODES];
	char region_name[UB_DSM_NAME_LEN], shm_prefix[UB_DSM_SHM_NAME_LEN];
};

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
	    !h->data_rings[pi] || q >= h->peers[pi].nb_queues)
		return NULL;
	return h->data_rings[pi][q];
}

static struct data_cache *
data_cache(struct rte_ub_ring_handle *h, uint32_t pi, uint32_t q)
{
	if (pi >= UB_RING_MAX_NODES || !h->data_caches[pi] ||
	    q >= h->peers[pi].nb_queues)
		return NULL;
	return &h->data_caches[pi][q];
}

/* ---- Provider ---- */

struct rte_ub_ring_handle *
rte_ub_ring_provider_init(const struct rte_ub_dsm_provider_cfg *cfg)
{
	if (!cfg || !cfg->common.provider_nodes ||
	    !cfg->common.user_nodes) {
		rte_errno = EINVAL;
		return NULL;
	}
	if (cfg->common.nb_users != UB_RING_MAX_USERS) {
		UB_RING_LOG(ERR, "ub_ring supports exactly %u user endpoint "
			"(got nb_users=%u)", UB_RING_MAX_USERS,
			cfg->common.nb_users);
		rte_errno = EINVAL;
		return NULL;
	}
	if (cfg->common.rx_ring_count == 0) {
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

	/* cfg.chunk_elt_size is the opaque application element size.
	 * ub_dsm adds its own chunk header + alignment internally and
	 * publishes the real stride in its metadata; ub_ring only reads
	 * that stride back, so the two layers cannot disagree. */
	struct rte_ub_dsm_handle *dsm = rte_ub_dsm_provider_init(cfg);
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
	snprintf(h->region_name, sizeof(h->region_name), "%s",
		 cfg->common.region);
	snprintf(h->shm_prefix, sizeof(h->shm_prefix), "%s",
		 cfg->common.shm_prefix);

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
	h->peers[h->my_index].endpoint_index = self_m->endpoint_index;
	h->peers[h->my_index].total_size = self_m->total_size;
	strncpy(h->peers[h->my_index].node_name, self_m->node_name,
		UB_DSM_NAME_LEN - 1);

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
		h->peers[i].endpoint_index = ep.endpoint_index;
		h->peers[i].total_size = ep.total_size;
		strncpy(h->peers[i].node_name, ep.node_name, UB_DSM_NAME_LEN - 1);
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
		"elt=%u stride=%u",
		h->my_index, h->nb_endpoints, nq, cfg->nb_chunks,
		cfg->chunk_elt_size, self_m->chunk_stride);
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
	if (pm->data_shared_ratio > 100)
		return -1;
	h->peers[ep_idx].chunk_base = (char *)ep->shm_base + pm->chunk_base;
	h->peers[ep_idx].chunk_elt_size = elt;
	h->peers[ep_idx].chunk_stride = stride;
	h->peers[ep_idx].chunk_count = pm->chunk_count;
	if (elt_out) *elt_out = elt;
	if (stride_out) *stride_out = stride;
	if (count_out) *count_out = pm->chunk_count;
	if (base_out) *base_out = h->peers[ep_idx].chunk_base;
	return 0;
}

struct rte_ub_ring_handle *
rte_ub_ring_user_init(const struct rte_ub_dsm_user_cfg *cfg)
{
	if (!cfg || !cfg->common.provider_nodes ||
	    !cfg->common.user_nodes) {
		rte_errno = EINVAL;
		return NULL;
	}
	if (cfg->common.nb_users != UB_RING_MAX_USERS) {
		UB_RING_LOG(ERR, "ub_ring supports exactly %u user endpoint "
			"(got nb_users=%u)", UB_RING_MAX_USERS,
			cfg->common.nb_users);
		rte_errno = EINVAL;
		return NULL;
	}

	struct rte_ub_dsm_handle *dsm = rte_ub_dsm_user_init(cfg);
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
	snprintf(h->region_name, sizeof(h->region_name), "%s",
		 cfg->common.region);
	snprintf(h->shm_prefix, sizeof(h->shm_prefix), "%s",
		 cfg->common.shm_prefix);

	/* cache every endpoint's info from its shm meta (self included) */
	struct ub_dsm_metadata *self_m = rte_ub_dsm_meta(dsm);
	h->peers[h->my_index].is_provider = self_m->is_provider;
	h->peers[h->my_index].nb_queues = self_m->rx_ring_count;
	h->peers[h->my_index].endpoint_index = self_m->endpoint_index;
	h->peers[h->my_index].total_size = self_m->total_size;
	strncpy(h->peers[h->my_index].node_name, self_m->node_name,
		UB_DSM_NAME_LEN - 1);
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
		strncpy(h->peers[i].node_name, ep.node_name, UB_DSM_NAME_LEN - 1);
	}

	/* local data rings (one per provider queue) + shared rings (one per
	 * provider) */
	h->data_rings = rte_zmalloc(NULL,
		UB_RING_MAX_NODES * sizeof(*h->data_rings), 0);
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
		uint32_t elt_sz, stride, mx;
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
		uint32_t nrings = nq ? nq : 1;
		/* One array per provider; keep a dummy slot when nq == 0 so
		 * shared-buffer routing still works for that provider. */
		h->data_rings[pi] = rte_zmalloc(NULL,
			nrings * sizeof(*h->data_rings[pi]), 0);
		if (!h->data_rings[pi]) {
			UB_RING_LOG(ERR, "local data ring array fail");
			goto fail;
		}
		h->data_caches[pi] = rte_zmalloc(NULL,
			nrings * sizeof(*h->data_caches[pi]), 0);
		if (!h->data_caches[pi]) {
			UB_RING_LOG(ERR, "data cache array fail");
			goto fail;
		}
		char sn2[64];
		snprintf(sn2, 64, "shrd_e%u", pi);
		h->shared_rings[pi] = rte_ring_create(sn2, mx, rte_socket_id(), 0);
		if (!h->shared_rings[pi]) {
			UB_RING_LOG(ERR, "shared ring fail");
			goto fail;
		}
		h->shared_caches[pi] = rte_zmalloc(NULL,
			RTE_MAX_LCORE * sizeof(struct shared_cache), 0);
		if (!h->shared_caches[pi]) {
			UB_RING_LOG(ERR, "shared cache fail");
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
		/* split by the provider's shared ratio (read from its meta,
		 * final — written before META_READY): exclusive slice to
		 * per-queue data_rings, shared slice to shared_rings. */
		uint32_t ratio = ep.shm_base ? ((struct ub_dsm_metadata *)
			ep.shm_base)->data_shared_ratio : 0;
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
			snprintf(dn, sizeof(dn), "data_e%u_q%u", pi, q);
			/* MP/SC: collect/free paths may enqueue from several
			 * threads, but each queue has exactly one allocating
			 * sender. */
			h->data_rings[pi][q] = rte_ring_create(dn, depth,
				rte_socket_id(), RING_F_SC_DEQ);
			if (!h->data_rings[pi][q]) {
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
				rte_ring_enqueue_burst(h->data_rings[pi][q],
					e, n, NULL);
			}
			start += cnt;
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
	if (nb_prov != cfg->common.nb_providers) {
		UB_RING_LOG(ERR, "only %u/%u provider endpoints resolved",
			nb_prov, cfg->common.nb_providers);
		rte_errno = EINVAL;
		goto fail;
	}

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
	h->total_queues = tq;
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

	/* phase 2: data rings populated — set our own bit and wait for every
	 * peer (all providers) to be ready too */
	rte_ub_dsm_set_data_ready(dsm);
	if (rte_ub_dsm_wait_all_data_ready(dsm) < 0) {
		UB_RING_LOG(ERR, "phase2 timeout (peers never DATA_RING_READY)");
		rte_errno = ETIMEDOUT;
		goto fail;
	}

	UB_RING_LOG(INFO, "user done: ep=%u/%u %u providers, %u queues",
		h->my_index, h->nb_endpoints, nb_prov, tq);
	return h;

fail:
	rte_ub_ring_fini(h);
	return NULL;
}

/* ---- Alloc / Return / Collect ---- */

void *
rte_ub_ring_alloc_buf(struct rte_ub_ring_handle *h, uint32_t queue_id)
{
	uint32_t pi, q, lcore;
	struct data_cache *c;
	struct rte_ring *r;
	void *e;

	if (!h || h->role != UB_RING_ROLE_USER ||
	    queue_id >= h->total_queues || !h->data_rings)
		return NULL;
	pi = h->queue_to_provider[queue_id];
	q = queue_id - h->provider_base_qid[pi];
	r = data_ring(h, pi, q);
	if (!r)
		return NULL;

	/* Per-{provider, queue} cache: one SC bulk dequeue fills 512
	 * slots, then the hot path is an array pop. The cache is owned by
	 * this queue's single sender; do not share it with another lcore. */
	lcore = rte_lcore_id();
	c = data_cache(h, pi, q);
	if (c && lcore < RTE_MAX_LCORE) {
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

void *
rte_ub_ring_alloc_buf_shared(struct rte_ub_ring_handle *h, uint32_t pi)
{
	if (!h || pi >= UB_RING_MAX_NODES || !h->shared_rings ||
	    !h->shared_rings[pi])
		return NULL;
	/* Uncached path: used for buffers borrowed from a provider OTHER
	 * than the current TX destination. Such buffers may be used by a
	 * queue that never targets this provider again, so they must not
	 * sit in a private lcore cache. The destination provider's shared
	 * slice goes through rte_ub_ring_alloc_buf_shared_cached() below. */
	void *e = NULL;

	if (rte_ring_mc_dequeue(h->shared_rings[pi], &e) != 0)
		return NULL;
	UB_RING_FLOW_N("alloc_buf_shared", 1);
	return ub_ring_buf_ptr(h->peers[pi].chunk_base,
		ub_ring_elem_get_offset(e));
}

/* Destination-provider variant: the buffer comes from the provider's
 * SHARED slice, staged in a dedicated per-lcore shared cache. It never
 * holds exclusive elements: those use the per-queue data cache. Refills
 * are deliberately small (64) so a TX lcore does not park a large batch of
 * borrowable buffers.
 *
 * The caller is expected to try the target queue's exclusive share via
 * rte_ub_ring_alloc_buf() first. */
void *
rte_ub_ring_alloc_buf_shared_cached(struct rte_ub_ring_handle *h, uint32_t pi)
{
	if (!h || pi >= UB_RING_MAX_NODES || !h->shared_rings ||
	    !h->shared_rings[pi] || !h->shared_caches[pi])
		return NULL;

	uint32_t lcore = rte_lcore_id();

	if (lcore >= RTE_MAX_LCORE) {
		/* no per-lcore cache slot (non-EAL thread): use the
		 * uncached path, which is safe from any thread */
		return rte_ub_ring_alloc_buf_shared(h, pi);
	}

	struct shared_cache *c = &h->shared_caches[pi][lcore];

	if (c->len == 0) {
		uint32_t n = rte_ring_mc_dequeue_burst(h->shared_rings[pi],
			c->offs, UB_RING_SHARED_CACHE_SIZE, NULL);
		if (n == 0)
			return NULL;
		c->len = n;
		UB_RING_FLOW_N("alloc_buf_shared_cached", n);
	}
	void *e = c->offs[--c->len];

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
	if (h->role == UB_RING_ROLE_USER && h->data_rings &&
	    h->data_rings[pi]) {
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
	if (h->role == UB_RING_ROLE_USER && h->data_rings &&
	    h->data_rings[ni]) {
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

	if (!h->data_rings || !h->data_rings[pi]) {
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
	 * slice and exclusive queue: exclusive to data_rings[pi][q]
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
	if (h->data_rings) {
		for (uint32_t i = 0; i < UB_RING_MAX_NODES; i++) {
			if (!h->data_rings[i])
				continue;
			for (uint32_t q = 0; q < h->peers[i].nb_queues; q++)
				if (h->data_rings[i][q])
					rte_ring_free(h->data_rings[i][q]);
			rte_free(h->data_rings[i]);
		}
		rte_free(h->data_rings);
	}
	if (h->shared_rings) {
		for (uint32_t i = 0; i < UB_RING_MAX_NODES; i++)
			if (h->shared_rings[i])
				rte_ring_free(h->shared_rings[i]);
		rte_free(h->shared_rings);
	}
	for (uint32_t i = 0; i < UB_RING_MAX_NODES; i++) {
		rte_free(h->shared_caches[i]);
		rte_free(h->data_caches[i]);
	}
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

