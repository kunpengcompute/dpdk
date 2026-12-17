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
#include <rte_ring.h>
#include <rte_random.h>

#include <rte_ub_dsm.h>

RTE_LOG_REGISTER(ub_dsm_logtype, lib.ub_dsm, INFO);
#define RTE_LOGTYPE_UB_DSM ub_dsm_logtype
#define UB_DSM_LOG(level, fmt, ...) \
	RTE_LOG(level, UB_DSM, "%s(): " fmt "\n", __func__, ##__VA_ARGS__)

#define UB_DSM_POLL_INTERVAL_S 1
/* total peer-init wait = UB_DSM_POLL_S seconds (one poll per second) */
#define UB_DSM_POLL_S   1800
/* a peer that is already META_READY should acknowledge our generation
 * almost immediately; this only covers the normal startup race */
#define UB_DSM_ACK_POLL_S 30

/* ubsmem shm allocation requires the size to be aligned to 4 MB (see
 * ubs_mem.h: "aligned to 4 MB"). The dsm shm carries meta + rings +
 * (provider) chunks; round the total up so the SDK accepts it. */
#define UB_DSM_SHM_ALIGN  (4U * 1024 * 1024)

static const char *ubs_strerror(int rc)
{
	switch (rc) {
	case UBSM_OK: return "OK";
	case UBSM_ERR_PARAM_INVALID: return "PARAM_INVALID";
	case UBSM_ERR_NOPERM: return "NOPERM";
	case UBSM_ERR_MEMORY: return "MEMORY";
	case UBSM_ERR_UNIMPL: return "UNIMPL";
	case UBSM_CHECK_RESOURCE_ERROR: return "CHECK_RESOURCE_ERROR";
	case UBSM_ERR_MEMLIB: return "MEMLIB";
	case UBSM_ERR_NO_NEEDED: return "NO_NEEDED";
	case UBSM_ERR_BUSY: return "BUSY";
	case UBSM_ERR_NOT_FOUND: return "NOT_FOUND";
	case UBSM_ERR_ALREADY_EXIST: return "ALREADY_EXIST";
	case UBSM_ERR_MALLOC_FAIL: return "MALLOC_FAIL";
	case UBSM_ERR_RECORD: return "RECORD";
	case UBSM_ERR_IN_USING: return "IN_USING";
	case UBSM_ERR_NOT_SUPPORTED: return "NOT_SUPPORTED";
	case UBSM_ERR_NET: return "NET";
	case UBSM_ERR_UBSE: return "UBSE";
	case UBSM_ERR_OBMM: return "OBMM";
	case UBSM_ERR_LOCK_NOT_SUPPORTED: return "LOCK_NOT_SUPPORTED";
	case UBSM_ERR_LOCK_ALREADY_LOCKED: return "LOCK_ALREADY_LOCKED";
	case UBSM_ERR_DLOCK: return "DLOCK";
	case UBSM_ERR_BUFF: return "BUFF";
	default: return "UNKNOWN";
	}
}

struct rte_ub_dsm_handle {
	uint32_t nb_endpoints;
	uint32_t endpoint_index;      /* this endpoint's global index */
	uint32_t is_provider;
	uint64_t generation;          /* unique for this process run */

	/* own shm */
	void     *self_shm;
	uint64_t  self_size;
	struct ub_dsm_metadata *meta;   /* == self_shm */

	/* peer shms, indexed by endpoint_index */
	struct rte_ub_dsm_endpoint peers[UB_DSM_MAX_ENDPOINTS];

	/* cached layout pointers into own shm (request/response rings live
	 * here — indexed by peer endpoint_index) */
	struct rte_ring *self_req_rings[UB_DSM_MAX_ENDPOINTS];
	struct rte_ring *self_resp_rings[UB_DSM_MAX_ENDPOINTS];
	/* cached pointers into PEER shms (their request rings indexed by
	 * our endpoint_index, their rx rings indexed by queue) */
	struct rte_ring *peer_req_rings[UB_DSM_MAX_ENDPOINTS];
	struct rte_ring *peer_resp_rings[UB_DSM_MAX_ENDPOINTS];

	char region_name[UB_DSM_NAME_LEN];
	char self_name[UB_DSM_SHM_NAME_LEN];
	char my_name[UB_DSM_NAME_LEN];
};

static int cmp_node(const void *a, const void *b)
{
	const char *sa = *(const char *const *)a, *sb = *(const char *const *)b;
	if (!sa) return sb ? -1 : 0;
	if (!sb) return 1;
	return strcmp(sa, sb);
}

/* Sort a hostname list in place (qsort the caller's own array of
 * pointers). Returns 0. */
static void sort_names(const char **v, uint32_t n)
{
	qsort(v, n, sizeof(char *), cmp_node);
}

/* Validate one hostname list. Duplicates are rejected: endpoint identity
 * is the hostname, so two providers (or two users) on the same physical
 * host would resolve to the same endpoint_index. A provider and a user
 * may still share a host because they live in different lists. */
static int
dsm_validate_names(const char **names, uint32_t n, const char *what)
{
	for (uint32_t i = 0; i < n; i++) {
		if (!names[i] || names[i][0] == '\0') {
			UB_DSM_LOG(ERR, "%s[%u] is empty", what, i);
			return -EINVAL;
		}
		if (strlen(names[i]) >= UB_DSM_NAME_LEN) {
			UB_DSM_LOG(ERR, "%s[%u] too long (max %u)",
				what, i, UB_DSM_NAME_LEN - 1);
			return -EINVAL;
		}
		for (uint32_t j = 0; j < i; j++) {
			if (!strcmp(names[i], names[j])) {
				UB_DSM_LOG(ERR, "duplicate %s '%s': one endpoint "
					"per physical host", what, names[i]);
				return -EINVAL;
			}
		}
	}
	return 0;
}

static int
dsm_validate_depth(uint32_t depth, const char *what)
{
	/* count-1 is the usable capacity, so depth 1 is useless */
	if (depth < 2 || depth > RTE_RING_SZ_MASK ||
	    !rte_is_power_of_2(depth)) {
		UB_DSM_LOG(ERR, "%s depth %u must be a power of two in [2, %u]",
			what, depth, RTE_RING_SZ_MASK);
		return -EINVAL;
	}
	return 0;
}

static int
dsm_validate_cfg(const struct rte_ub_dsm_common_cfg *c)
{
	if (!c)
		return -EINVAL;
	if (!c->provider_nodes || c->nb_providers == 0 ||
	    c->nb_providers > UB_DSM_MAX_ENDPOINTS)
		return -EINVAL;
	if (!c->user_nodes || c->nb_users == 0 ||
	    c->nb_users > UB_DSM_MAX_ENDPOINTS)
		return -EINVAL;
	/* endpoint arrays and endpoint_index are bounded by MAX_ENDPOINTS */
	if ((uint64_t)c->nb_providers + c->nb_users > UB_DSM_MAX_ENDPOINTS) {
		UB_DSM_LOG(ERR, "too many endpoints: %u providers + %u users "
			"(max %u)", c->nb_providers, c->nb_users,
			UB_DSM_MAX_ENDPOINTS);
		return -EINVAL;
	}
	if (dsm_validate_names(c->provider_nodes, c->nb_providers,
			       "provider_nodes") < 0 ||
	    dsm_validate_names(c->user_nodes, c->nb_users,
			       "user_nodes") < 0)
		return -EINVAL;
	if (!c->region || c->region[0] == '\0' ||
	    strlen(c->region) >= UB_DSM_NAME_LEN) {
		UB_DSM_LOG(ERR, "region name must be non-empty and shorter "
			"than %u", UB_DSM_NAME_LEN);
		return -EINVAL;
	}
	if (!c->shm_prefix || c->shm_prefix[0] == '\0' ||
	    strlen(c->shm_prefix) + sizeof("_e") + 10 >
		    UB_DSM_SHM_NAME_LEN) {
		UB_DSM_LOG(ERR, "shm_prefix must be non-empty and leave room "
			"for the endpoint suffix (max %zu)",
			UB_DSM_SHM_NAME_LEN - sizeof("_e") - 10);
		return -EINVAL;
	}
	/* rx count may be 0 on the user side (demo2 configures 0), but the
	 * depth must still be a valid ring depth if count > 0 */
	if (c->rx_ring_count > UB_DSM_MAX_QUEUES) {
		UB_DSM_LOG(ERR, "rx_ring_count %u exceeds %u",
			c->rx_ring_count, UB_DSM_MAX_QUEUES);
		return -EINVAL;
	}
	if (c->rx_ring_count &&
	    dsm_validate_depth(c->rx_ring_depth, "rx_ring") < 0)
		return -EINVAL;
	/* request/response ring depth must be valid. Element size is fixed
	 * at 8B on this branch (rte_ring element = void*); the
	 * configurable-esize feature is reserved for DPDK with
	 * rte_ring_init_elem, so reject any non-8 value now. */
	if (c->req_ring_esize != 8 ||
	    dsm_validate_depth(c->req_ring_depth, "req_ring") < 0)
		return -EINVAL;
	if (c->resp_ring_esize != 8 ||
	    dsm_validate_depth(c->resp_ring_depth, "resp_ring") < 0)
		return -EINVAL;
	return 0;
}

/* Build the global endpoint list: providers (sorted) then users (sorted).
 * Endpoint index is the position in this list, so every endpoint must
 * receive the same name set. */
static uint32_t
build_endpoints(const struct rte_ub_dsm_common_cfg *c,
		const char **sorted_pn, const char **sorted_un)
{
	for (uint32_t i = 0; i < c->nb_providers; i++)
		sorted_pn[i] = c->provider_nodes[i];
	for (uint32_t i = 0; i < c->nb_users; i++)
		sorted_un[i] = c->user_nodes[i];
	sort_names(sorted_pn, c->nb_providers);
	sort_names(sorted_un, c->nb_users);
	return c->nb_providers + c->nb_users;
}

/* Build the ubsmem region's HOST list: the deduplicated set of physical
 * hosts from provider_nodes ∪ user_nodes (a host running both a provider
 * and a user process appears exactly once — ubsmem regions list physical
 * nodes, not process endpoints). The list is sorted for determinism. */
static uint32_t
build_region_hosts(const struct rte_ub_dsm_common_cfg *c,
		   const char **sorted_pn, const char **sorted_un,
		   char (*hosts)[UB_DSM_NAME_LEN])
{
	/* merge pn + un into one array, then sort + dedup */
	const char **all = rte_malloc(NULL,
		(c->nb_providers + c->nb_users) * sizeof(char *), 0);
	if (!all)
		return 0;
	uint32_t k = 0;
	for (uint32_t i = 0; i < c->nb_providers; i++)
		all[k++] = sorted_pn[i];
	for (uint32_t i = 0; i < c->nb_users; i++)
		all[k++] = sorted_un[i];
	sort_names(all, k);
	uint32_t n = 0;
	for (uint32_t i = 0; i < k; i++) {
		if (n && !strcmp(hosts[n - 1], all[i]))
			continue; /* dedup (sorted) */
		if (n >= UB_DSM_MAX_ENDPOINTS ||
		    n >= RTE_DIM(((ubsmem_region_attributes_t *)0)->hosts)) {
			UB_DSM_LOG(ERR, "too many hosts for the ubs-mem region");
			rte_free(all);
			return 0;
		}
		snprintf(hosts[n++], UB_DSM_NAME_LEN, "%s", all[i]);
	}
	rte_free(all);
	return n;
}

/* ring memory size for a given depth. All shm rings carry 8B packed
 * elements (rte_ring element = void*). The configurable element-size
 * feature (dsm generic) is reserved for a DPDK with rte_ring_init_elem;
 * on this 20.11 branch every ring is 8B, so esize is fixed at 8 and
 * only the depth matters. */
static size_t
ring_sz(uint32_t esize, uint32_t depth)
{
	ssize_t sz;

	(void)esize;
	sz = rte_ring_get_memsize(depth);
	if (sz <= 0)
		return 0;
	return (size_t)sz;
}

/* Add count rings of the given geometry to *off. Returns 0 on success,
 * -1 on overflow or invalid geometry. */
static int
layout_add_rings(uint64_t *off, uint32_t count, uint32_t esize, uint32_t depth)
{
	size_t rsz;
	uint64_t bytes;

	if (count == 0)
		return 0;
	rsz = ring_sz(esize, depth);
	if (rsz == 0)
		return -1;
	if ((uint64_t)count > UINT64_MAX / (uint64_t)rsz)
		return -1;
	bytes = (uint64_t)count * (uint64_t)rsz;
	if (bytes > UINT64_MAX - *off)
		return -1;
	*off += bytes;
	return 0;
}

/* Real chunk stride for an application element size. The dsm owns the
 * per-chunk layout: a private header (UB_DSM_CHUNK_HDR_SIZE) followed by
 * the element area, rounded up so every chunk - and therefore every
 * element - starts on a 64B boundary. cfg.chunk_elt_size itself stays
 * the app-visible size; the layer above owns its meaning. */
static uint32_t
chunk_stride_of(uint32_t elt_size)
{
	uint64_t stride = RTE_ALIGN_CEIL((uint64_t)elt_size +
			UB_DSM_CHUNK_HDR_SIZE, UB_DSM_CHUNK_ALIGN);

	if (stride > UINT32_MAX)
		return 0;
	return (uint32_t)stride;
}

/* A fresh 64-bit session id for every process run. 0 is reserved for
 * "not acknowledged yet" in peer_generation[]. */
static uint64_t
new_generation(void)
{
	uint64_t g;

	do {
		g = rte_rand();
	} while (g == 0);
	return g;
}

/* Layout helper: given the shm base and the metadata, compute the byte
 * offset of each region. Fixed order: meta -> rx -> request -> response
 * -> private -> chunks. Returns the total bytes used (private area on any
 * shm, chunk area on provider), or 0 on overflow/invalid geometry. */
static uint64_t
layout_offsets(struct ub_dsm_metadata *m, uint64_t *rx_off, uint64_t *req_off,
	       uint64_t *resp_off, uint64_t *priv_off, uint64_t *chunk_off)
{
	uint64_t off = RTE_ALIGN_CEIL(sizeof(*m), RTE_CACHE_LINE_SIZE);
	uint64_t bytes;

	*rx_off = off;
	if (layout_add_rings(&off, m->rx_ring_count, m->rx_ring_esize,
			     m->rx_ring_depth) < 0)
		return 0;
	*req_off = off;
	if (layout_add_rings(&off, m->req_ring_count, m->req_ring_esize,
			     m->req_ring_depth) < 0)
		return 0;
	*resp_off = off;
	if (layout_add_rings(&off, m->resp_ring_count, m->resp_ring_esize,
			     m->resp_ring_depth) < 0)
		return 0;
	/* private area starts on a 64B boundary. */
	off = RTE_ALIGN_CEIL(off, 64);
	*priv_off = off;
	if (m->priv_size > UINT64_MAX - off)
		return 0;
	off += m->priv_size;
	/* Keep the 64-byte ownership header and the original layout on
	 * 64-byte machines. On generic Arm the mbuf *after* the header
	 * requires 128-byte alignment, also for every subsequent chunk. */
	off = RTE_ALIGN_CEIL(off, 128);
	if (m->chunk_count)
		off += UB_DSM_CHUNK_ALIGN - UB_DSM_CHUNK_HDR_SIZE;
	*chunk_off = off;
	if (m->chunk_count == 0)
		return off;
	if (m->chunk_stride == 0 ||
	    (uint64_t)m->chunk_count > UINT64_MAX / m->chunk_stride)
		return 0;
	bytes = (uint64_t)m->chunk_count * m->chunk_stride;
	if (bytes > UINT64_MAX - off)
		return 0;
	return off + bytes;
}

/* Initialize one shm ring in place at base+off. Element size is fixed
 * at 8B (rte_ring element = void*) on this branch — see ring_sz(). */
static int
init_shm_ring(void *base, uint64_t off, const char *name,
	      uint32_t esize, uint32_t depth)
{
	(void)esize;
	struct rte_ring *r = (struct rte_ring *)((char *)base + off);
	if (rte_ring_init(r, name, depth, UB_DSM_RING_FLAGS) < 0)
		return -1;
	return 0;
}

/* Write this endpoint's own metadata (topology + region layout). */
static void
dsm_write_meta(struct rte_ub_dsm_handle *h, const struct rte_ub_dsm_common_cfg *c,
	       uint32_t nb_prov, uint32_t nb_users, uint32_t my_index,
	       const char *my_host, uint32_t chunk_elt_size,
	       uint32_t chunk_stride, uint32_t nb_chunks,
	       uint64_t total_size)
{
	struct ub_dsm_metadata *m = h->meta;
	memset(m, 0, sizeof(*m));
	/* version first: magic is the visibility marker for a complete
	 * version field, so a peer never sees MAGIC with version 0 */
	__atomic_store_n(&m->version, UB_DSM_VERSION, __ATOMIC_RELAXED);
	__atomic_store_n(&m->magic, UB_DSM_MAGIC, __ATOMIC_RELEASE);
	m->nb_endpoints = nb_prov + nb_users;
	m->nb_providers = nb_prov;
	m->nb_users = nb_users;
	m->endpoint_index = my_index;
	m->is_provider = h->is_provider;
	m->rx_ring_count = c->rx_ring_count;
	m->rx_ring_depth = c->rx_ring_depth;
	m->rx_ring_esize = 8; /* rx rings always carry packed elements */
	m->req_ring_count = m->nb_endpoints; /* full mesh */
	m->req_ring_depth = c->req_ring_depth;
	m->req_ring_esize = c->req_ring_esize;
	m->resp_ring_count = m->nb_endpoints;
	m->resp_ring_depth = c->resp_ring_depth;
	m->resp_ring_esize = c->resp_ring_esize;
	m->chunk_count = h->is_provider ? nb_chunks : 0;
	m->chunk_elt_size = h->is_provider ? chunk_elt_size : 0;
	m->chunk_stride = h->is_provider ? chunk_stride : 0;
	m->priv_size = c->priv_size;
	{
		uint64_t rx_off, req_off, resp_off, priv_off, chunk_off;
		layout_offsets(m, &rx_off, &req_off, &resp_off, &priv_off,
			       &chunk_off);
		m->rx_base = rx_off;
		m->req_base = req_off;
		m->resp_base = resp_off;
		m->priv_base = priv_off;
		m->chunk_base = chunk_off;
	}
	m->total_size = total_size;
	m->state = 0;
	__atomic_store_n(&m->generation, h->generation, __ATOMIC_RELAXED);
	snprintf(m->node_name, sizeof(m->node_name), "%s", my_host);
}

/* Initialize all rings inside own shm (rx + request + response). */
static int
dsm_init_rings(struct rte_ub_dsm_handle *h)
{
	struct ub_dsm_metadata *m = h->meta;
	char nm[64];

	for (uint32_t q = 0; q < m->rx_ring_count; q++) {
		snprintf(nm, sizeof nm, "rx%u", q);
		if (init_shm_ring(h->self_shm, m->rx_base + q * ring_sz(m->rx_ring_esize, m->rx_ring_depth),
				  nm, m->rx_ring_esize, m->rx_ring_depth) < 0)
			return -1;
	}
	for (uint32_t i = 0; i < m->req_ring_count; i++) {
		snprintf(nm, sizeof nm, "req%u", i);
		if (init_shm_ring(h->self_shm, m->req_base + i * ring_sz(m->req_ring_esize, m->req_ring_depth),
				  nm, m->req_ring_esize, m->req_ring_depth) < 0)
			return -1;
		/* cache the ring pointers for the "from" direction */
		h->self_req_rings[i] = (struct rte_ring *)((char *)h->self_shm +
			m->req_base + i * ring_sz(m->req_ring_esize, m->req_ring_depth));
	}
	for (uint32_t i = 0; i < m->resp_ring_count; i++) {
		snprintf(nm, sizeof nm, "resp%u", i);
		if (init_shm_ring(h->self_shm, m->resp_base + i * ring_sz(m->resp_ring_esize, m->resp_ring_depth),
				  nm, m->resp_ring_esize, m->resp_ring_depth) < 0)
			return -1;
		h->self_resp_rings[i] = (struct rte_ring *)((char *)h->self_shm +
			m->resp_base + i * ring_sz(m->resp_ring_esize, m->resp_ring_depth));
	}
	return 0;
}

/* wait for a peer shm to exist + be META_READY (phase 1).
 * Returns 0 when ready, -2 if the shm uses an incompatible metadata
 * version (a different software generation), -1 on timeout. */
static int
wait_peer_meta(void *psh)
{
	struct ub_dsm_metadata *m = psh;

	for (int i = 0; i < UB_DSM_POLL_S; i++) {
		uint64_t magic = __atomic_load_n(&m->magic, __ATOMIC_ACQUIRE);
		uint32_t version = __atomic_load_n(&m->version,
						   __ATOMIC_ACQUIRE);
		uint32_t state = __atomic_load_n(&m->state, __ATOMIC_ACQUIRE);

		if (magic == UB_DSM_MAGIC && version != 0 &&
		    version != UB_DSM_VERSION) {
			UB_DSM_LOG(ERR, "peer shm version 0x%08x != local "
				"0x%08x (incompatible software generation)",
				(unsigned)version, (unsigned)UB_DSM_VERSION);
			return -2;
		}
		if (magic == UB_DSM_MAGIC && version == UB_DSM_VERSION &&
		    (state & UB_DSM_STATE_META_READY))
			return 0;
		sleep(UB_DSM_POLL_INTERVAL_S);
	}
	return -1;
}

/* Validate a mapped peer's metadata against the local topology. The shm
 * name identifies the endpoint, but the payload must agree with it;
 * otherwise a stale or mismatched shm could make both sides index
 * different ring slots. */
static int
dsm_check_peer_meta(const struct rte_ub_dsm_common_cfg *c, uint32_t index,
		    const struct ub_dsm_metadata *pm, uint64_t shm_size)
{
	uint32_t nb_ep = c->nb_providers + c->nb_users;
	uint32_t expected_stride;
	bool is_provider = index < c->nb_providers;
	struct ub_dsm_metadata tmp;
	uint64_t rx_off, req_off, resp_off, priv_off, chunk_off, used;

	if (pm->endpoint_index != index ||
	    pm->nb_endpoints != nb_ep ||
	    pm->nb_providers != c->nb_providers ||
	    pm->nb_users != c->nb_users ||
	    pm->is_provider != (is_provider ? 1U : 0U) ||
	    pm->req_ring_count != nb_ep ||
	    pm->resp_ring_count != nb_ep ||
	    pm->generation == 0 ||
	    pm->total_size < sizeof(*pm) || pm->total_size > shm_size ||
	    memchr(pm->node_name, '\0', sizeof(pm->node_name)) == NULL) {
		UB_DSM_LOG(ERR, "peer %u metadata does not match topology "
			"(ep=%u/%u P=%u U=%u is_p=%u req=%u resp=%u gen=%" PRIx64
			" size=%" PRIu64 "/%" PRIu64 ")", index,
			pm->endpoint_index, pm->nb_endpoints, pm->nb_providers,
			pm->nb_users, pm->is_provider, pm->req_ring_count,
			pm->resp_ring_count, pm->generation, pm->total_size,
			shm_size);
		return -1;
	}
	if (pm->rx_ring_count > UB_DSM_MAX_QUEUES ||
	    (pm->rx_ring_count &&
	     (pm->rx_ring_depth < 2 || pm->rx_ring_depth > RTE_RING_SZ_MASK ||
	      !rte_is_power_of_2(pm->rx_ring_depth))) ||
	    pm->req_ring_esize != 8 || pm->resp_ring_esize != 8 ||
	    pm->req_ring_depth < 2 || pm->req_ring_depth > RTE_RING_SZ_MASK ||
	    !rte_is_power_of_2(pm->req_ring_depth) ||
	    pm->resp_ring_depth < 2 || pm->resp_ring_depth > RTE_RING_SZ_MASK ||
	    !rte_is_power_of_2(pm->resp_ring_depth)) {
		UB_DSM_LOG(ERR, "peer %u has invalid ring geometry", index);
		return -1;
	}
	if (is_provider) {
		expected_stride = chunk_stride_of(pm->chunk_elt_size);
		if (pm->chunk_count < 2 || pm->chunk_elt_size == 0 ||
		    expected_stride == 0 ||
		    pm->chunk_stride != expected_stride ||
		    !rte_is_power_of_2(pm->chunk_count)) {
			UB_DSM_LOG(ERR, "peer %u has invalid chunk geometry "
				"(chunks=%u elt=%u stride=%u/%u)",
				index, pm->chunk_count, pm->chunk_elt_size,
				pm->chunk_stride, expected_stride);
			return -1;
		}
		if (pm->chunk_count > RTE_RING_SZ_MASK / 2) {
			UB_DSM_LOG(ERR, "peer %u chunk count %u is too large",
				index, pm->chunk_count);
			return -1;
		}
	} else if (pm->chunk_count != 0 || pm->chunk_elt_size != 0 ||
		   pm->chunk_stride != 0) {
		UB_DSM_LOG(ERR, "user peer %u advertises chunk geometry",
			index);
		return -1;
	}

	/* Recompute the layout from the metadata and compare the advertised
	 * offsets. This also catches an overflowed chunk count/stride and a
	 * stale region layout. total_size is 4MB-aligned, so the slack must
	 * be smaller than one alignment unit. */
	tmp = *pm;
	used = layout_offsets(&tmp, &rx_off, &req_off, &resp_off, &priv_off,
			      &chunk_off);
	if (used == 0 || pm->total_size < used ||
	    pm->total_size - used >= UB_DSM_SHM_ALIGN ||
	    pm->rx_base != rx_off || pm->req_base != req_off ||
	    pm->resp_base != resp_off || pm->priv_base != priv_off ||
	    pm->chunk_base != chunk_off) {
		UB_DSM_LOG(ERR, "peer %u has invalid region layout", index);
		return -1;
	}
	return 0;
}

/* wait for all peer shms to exist and be META_READY. Peers are looked
 * up by their per-endpoint shm name {prefix}_e{endpoint_index}. */
static int
wait_all_peers_meta(struct rte_ub_dsm_handle *h,
		    const struct rte_ub_dsm_common_cfg *c)
{
	char prefixed[UB_DSM_SHM_NAME_LEN];
	/* Slow only failed remote imports, not discovery of other endpoints. */
	unsigned int failures[UB_DSM_MAX_ENDPOINTS] = {0};
	int next_try[UB_DSM_MAX_ENDPOINTS] = {0};

	for (int t = 0; t < UB_DSM_POLL_S; t++) {
		uint32_t ready = 0;
		for (uint32_t i = 0; i < h->nb_endpoints; i++) {
			if (i == h->endpoint_index)
				continue;
			struct rte_ub_dsm_endpoint *ep = &h->peers[i];
			if (ep->shm_base) {
				ready++;
				continue;
			}
			if (t < next_try[i])
				continue;
			/* shm names are per-ENDPOINT: {prefix}_e{endpoint_index} */
			snprintf(prefixed, sizeof prefixed, "%s_e%u", c->shm_prefix, i);
			ubsmem_shmem_desc_t dl[UB_DSM_MAX_ENDPOINTS];
			uint32_t dc = RTE_DIM(dl);
			uint64_t ps = 0;
			if (ubsmem_shmem_list_lookup(c->shm_prefix, dl, &dc) != UBSM_OK)
				continue;
			for (uint32_t k = 0; k < dc; k++)
				if (!strcmp(dl[k].name, prefixed)) { ps = dl[k].size; break; }
			if (!ps)
				continue;
			void *psh = NULL;
			int rc = ubsmem_shmem_map(NULL, ps, PROT_READ | PROT_WRITE,
						  MAP_SHARED, prefixed, 0, &psh);
			if (rc != UBSM_OK) {
				unsigned int count = ++failures[i];

				/* One immediate retry, then one attempt every five polls. */
				next_try[i] = t + (count == 1 ? 1 : 5);
				if (count == 1 || count % 6 == 0)
					UB_DSM_LOG(WARNING, "map peer=%u shm=%s failed: "
						"%s(%d) attempts=%u, check remote UB socket/NUMA",
						i, prefixed, ubs_strerror(rc), rc, count);
				continue;
			}
			int wr = wait_peer_meta(psh);
			if (wr == -2) {
				/* incompatible metadata version: no amount of
				 * waiting can fix this */
				ubsmem_shmem_unmap(psh, ps);
				rte_errno = EPROTO;
				return -1;
			}
			if (wr < 0) {
				ubsmem_shmem_unmap(psh, ps);
				continue;
			}
			if (dsm_check_peer_meta(c, i, psh, ps) < 0) {
				ubsmem_shmem_unmap(psh, ps);
				rte_errno = EINVAL;
				return -1;
			}
			struct ub_dsm_metadata *pm = psh;
			/* Refuse a peer that still points at an older
			 * generation of THIS endpoint. This is what catches
			 * "provider A crashed, its shm is pinned by user B,
			 * A restarted and saw B's old shm still META_READY". */
			uint64_t ack = __atomic_load_n(
				&pm->peer_generation[h->endpoint_index],
				__ATOMIC_ACQUIRE);
			if (ack != 0 && ack != h->generation) {
				UB_DSM_LOG(ERR, "peer %u (%s) still expects "
					"generation %016" PRIx64 ", local is "
					"%016" PRIx64 " — stale handshake "
					"refused", i, pm->node_name, ack,
					h->generation);
				ubsmem_shmem_unmap(psh, ps);
				rte_errno = ESTALE;
				return -1;
			}
			/* publish the generation we just accepted from peer i */
			__atomic_store_n(&h->meta->peer_generation[i],
					 pm->generation, __ATOMIC_RELEASE);
			ep->shm_base = psh;
			ep->total_size = ps;
			ep->endpoint_index = pm->endpoint_index;
			ep->is_provider = pm->is_provider;
			ep->nb_queues = pm->rx_ring_count;
			ep->req_ring_esize = pm->req_ring_esize;
			ep->resp_ring_esize = pm->resp_ring_esize;
			ep->chunk_elt_size = pm->chunk_elt_size;
			ep->chunk_stride = pm->chunk_stride;
			ep->priv_base = pm->priv_base;
			ep->priv_size = pm->priv_size;
			snprintf(ep->node_name, sizeof(ep->node_name), "%s", pm->node_name);
			UB_DSM_LOG(INFO, "peer %u = %s (ep=%u %s)", i, prefixed,
				ep->endpoint_index, ep->is_provider ? "P" : "U");
			ready++;
		}
		if (ready == h->nb_endpoints - 1)
			return 0;
		sleep(UB_DSM_POLL_INTERVAL_S);
	}
	return -1;
}

/* Phase 1b: wait until every peer has acknowledged OUR generation.
 * peer_generation[our_index] lives in the peer's own shm, so it survives
 * a restart of this endpoint. A non-zero value that differs from our
 * generation proves the peer is still bound to an older incarnation of
 * this endpoint (its shm was kept alive by references); refuse the
 * handshake immediately instead of letting the two generations mix. */
static int
wait_all_peers_ack(struct rte_ub_dsm_handle *h)
{
	for (int t = 0; t <= UB_DSM_ACK_POLL_S; t++) {
		uint32_t acked = 0;

		for (uint32_t i = 0; i < h->nb_endpoints; i++) {
			if (i == h->endpoint_index)
				continue;
			struct ub_dsm_metadata *pm = h->peers[i].shm_base;
			uint64_t ack;

			if (!pm) {
				UB_DSM_LOG(ERR, "peer %u is not mapped", i);
				return -1;
			}
			ack = __atomic_load_n(
				&pm->peer_generation[h->endpoint_index],
				__ATOMIC_ACQUIRE);
			if (ack == h->generation) {
				acked++;
				continue;
			}
			if (ack != 0) {
				UB_DSM_LOG(ERR, "peer %u (%s) acked "
					"generation %016" PRIx64 ", local is "
					"%016" PRIx64 " — stale handshake "
					"refused", i, pm->node_name, ack,
					h->generation);
				return -1;
			}
			if (t == UB_DSM_ACK_POLL_S)
				UB_DSM_LOG(ERR, "pending ack peer=%u node=%s role=%s "
					"local_ep=%u expected=%016" PRIx64 " received=%016" PRIx64,
					i, h->peers[i].node_name,
					h->peers[i].is_provider ? "provider" : "user",
					h->endpoint_index, h->generation, ack);
		}
		if (acked == h->nb_endpoints - 1)
			return 0;
		if (t < UB_DSM_ACK_POLL_S)
			sleep(UB_DSM_POLL_INTERVAL_S);
	}
	UB_DSM_LOG(ERR, "generation ack timeout (%d s)", UB_DSM_ACK_POLL_S);
	rte_errno = ETIMEDOUT;
	return -1;
}

/* ---- phase 2 (DATA_RING_READY) is driven by ub_ring, not by dsm init.
 * dsm only provides the set + wait primitives: ub_ring sets its own bit
 * after populating data rings, and waits for every peer's bit. This is
 * the same two-phase shape as before, but the phase-2 trigger belongs
 * to ub_ring because it is the layer that owns data-ring population.
 * The dsm init functions therefore do NOT block on phase 2. ---- */

void
rte_ub_dsm_set_data_ready(struct rte_ub_dsm_handle *h)
{
	if (!h || !h->meta)
		return;
	__atomic_fetch_or(&h->meta->state, UB_DSM_STATE_DATA_RING_READY,
			  __ATOMIC_RELEASE);
}

/* wait for every peer's DATA_RING_READY (phase 2). All peers are already
 * mapped (phase 1 done), so this only polls each peer shm's state bit.
 * Returns 0 once all peers are ready, -1 on timeout. Self is excluded. */
static int
wait_all_peers_data_ready(struct rte_ub_dsm_handle *h)
{
	for (int t = 0; t < UB_DSM_POLL_S; t++) {
		uint32_t ready = 0;
		for (uint32_t i = 0; i < h->nb_endpoints; i++) {
			if (i == h->endpoint_index)
				continue;
			struct rte_ub_dsm_endpoint *ep = &h->peers[i];
			if (!ep->shm_base)
				continue;
			struct ub_dsm_metadata *pm = ep->shm_base;
			if (__atomic_load_n(&pm->state, __ATOMIC_ACQUIRE) &
			    UB_DSM_STATE_DATA_RING_READY)
				ready++;
		}
		if (ready == h->nb_endpoints - 1)
			return 0;
		sleep(UB_DSM_POLL_INTERVAL_S);
	}
	return -1;
}

/* wait for every peer's DATA_RING_READY (phase 2). Returns 0 once all
 * peers are ready, -1 on timeout. Self is excluded (we only wait for
 * peers). */
int
rte_ub_dsm_wait_all_data_ready(struct rte_ub_dsm_handle *h)
{
	if (!h)
		return -EINVAL;
	return wait_all_peers_data_ready(h);
}

/* After all peers are META_READY, cache the peer ring pointers we need:
 * their request rings at our endpoint_index (we write them), their
 * response rings at our endpoint_index (we write replies), and on a
 * provider, our OWN request ring slots are read by users. */
static void
dsm_cache_peer_rings(struct rte_ub_dsm_handle *h)
{
	for (uint32_t i = 0; i < h->nb_endpoints; i++) {
		struct rte_ub_dsm_endpoint *ep = &h->peers[i];
		if (!ep->shm_base)
			continue;
		struct ub_dsm_metadata *pm = ep->shm_base;
		if (h->endpoint_index >= pm->req_ring_count ||
		    h->endpoint_index >= pm->resp_ring_count) {
			UB_DSM_LOG(ERR, "peer %u has no ring slot for endpoint %u",
				i, h->endpoint_index);
			continue;
		}
		/* peer's request_ring[my_index] : we write requests to peer */
		ep->req_ring_esize = pm->req_ring_esize;
		h->peer_req_rings[i] = (struct rte_ring *)((char *)ep->shm_base +
			pm->req_base + h->endpoint_index * ring_sz(pm->req_ring_esize, pm->req_ring_depth));
		/* peer's response_ring[my_index] : we write replies to peer */
		ep->resp_ring_esize = pm->resp_ring_esize;
		h->peer_resp_rings[i] = (struct rte_ring *)((char *)ep->shm_base +
			pm->resp_base + h->endpoint_index * ring_sz(pm->resp_ring_esize, pm->resp_ring_depth));
	}
}

/* ---- Provider ---- */

struct rte_ub_dsm_handle *
rte_ub_dsm_provider_init(const struct rte_ub_dsm_provider_cfg *cfg)
{
	int rc;
	if (!cfg) {
		rte_errno = EINVAL;
		return NULL;
	}
	if (dsm_validate_cfg(&cfg->common) < 0) {
		UB_DSM_LOG(ERR, "bad provider cfg");
		rte_errno = EINVAL;
		return NULL;
	}
	if (cfg->chunk_elt_size == 0 || cfg->nb_chunks < 2) {
		UB_DSM_LOG(ERR, "provider requires element size > 0 and "
			"nb_chunks >= 2 (element 0 is reserved)");
		rte_errno = EINVAL;
		return NULL;
	}
	if (!rte_is_power_of_2(cfg->nb_chunks)) {
		UB_DSM_LOG(ERR, "nb_chunks %u must be a power of two",
			cfg->nb_chunks);
		rte_errno = EINVAL;
		return NULL;
	}
	if (cfg->nb_chunks > RTE_RING_SZ_MASK / 2) {
		UB_DSM_LOG(ERR, "nb_chunks %u is too large (max %u)",
			cfg->nb_chunks, RTE_RING_SZ_MASK / 2);
		rte_errno = EINVAL;
		return NULL;
	}
	uint32_t chunk_stride = chunk_stride_of(cfg->chunk_elt_size);
	if (chunk_stride == 0) {
		UB_DSM_LOG(ERR, "bad chunk element size %u", cfg->chunk_elt_size);
		rte_errno = EINVAL;
		return NULL;
	}

	struct rte_ub_dsm_handle *h = rte_zmalloc(NULL, sizeof(*h), 0);
	if (!h) return NULL;
	h->is_provider = 1;
	h->generation = new_generation();
	snprintf(h->region_name, sizeof(h->region_name), "%s",
		 cfg->common.region);
	if (gethostname(h->my_name, sizeof h->my_name)) goto fail;
	h->my_name[sizeof(h->my_name) - 1] = '\0';
	/* self must be in provider_nodes */
	int self_found = 0;
	for (uint32_t i = 0; i < cfg->common.nb_providers; i++)
		if (!strcmp(cfg->common.provider_nodes[i], h->my_name)) { self_found = 1; break; }
	if (!self_found) {
		UB_DSM_LOG(ERR, "this node '%s' not in provider_nodes", h->my_name);
		rte_errno = EINVAL;
		goto fail;
	}

	const char **sorted_pn = rte_malloc(NULL,
		cfg->common.nb_providers * sizeof(char *), 0);
	const char **sorted_un = rte_malloc(NULL,
		cfg->common.nb_users * sizeof(char *), 0);
	if (!sorted_pn || !sorted_un) { rte_free(sorted_pn); rte_free(sorted_un); goto fail; }
	h->nb_endpoints = build_endpoints(&cfg->common, sorted_pn, sorted_un);
	if (h->nb_endpoints == 0 || h->nb_endpoints > UB_DSM_MAX_ENDPOINTS) {
		rte_free(sorted_pn); rte_free(sorted_un); goto fail;
	}
	/* my endpoint index = position in the sorted provider list */
	h->endpoint_index = UINT32_MAX;
	for (uint32_t i = 0; i < cfg->common.nb_providers; i++)
		if (!strcmp(sorted_pn[i], h->my_name)) { h->endpoint_index = i; break; }
	if (h->endpoint_index >= h->nb_endpoints) {
		rte_free(sorted_pn); rte_free(sorted_un); goto fail;
	}

	/* compute total shm size = meta + rx + request + response +
	 * private + chunks */
	struct ub_dsm_metadata m0;
	memset(&m0, 0, sizeof m0);
	m0.rx_ring_count = cfg->common.rx_ring_count;
	m0.rx_ring_depth = cfg->common.rx_ring_depth;
	m0.rx_ring_esize = 8;
	m0.req_ring_count = h->nb_endpoints;
	m0.req_ring_depth = cfg->common.req_ring_depth;
	m0.req_ring_esize = cfg->common.req_ring_esize;
	m0.resp_ring_count = h->nb_endpoints;
	m0.resp_ring_depth = cfg->common.resp_ring_depth;
	m0.resp_ring_esize = cfg->common.resp_ring_esize;
	m0.chunk_count = cfg->nb_chunks;
	m0.chunk_elt_size = cfg->chunk_elt_size;
	m0.chunk_stride = chunk_stride;
	m0.priv_size = cfg->common.priv_size;
	uint64_t rx_off, req_off, resp_off, priv_off, chunk_off;
	uint64_t total = layout_offsets(&m0, &rx_off, &req_off, &resp_off,
					 &priv_off, &chunk_off);
	if (total == 0 || total > UINT64_MAX - (UB_DSM_SHM_ALIGN - 1)) {
		UB_DSM_LOG(ERR, "shm layout overflow (chunks=%u stride=%u)",
			cfg->nb_chunks, chunk_stride);
		rte_errno = EOVERFLOW;
		goto fail_free_names;
	}
	/* ubsmem requires 4MB-aligned shm size — round up so the SDK
	 * accepts the allocation (see UB_DSM_SHM_ALIGN) */
	total = RTE_ALIGN_CEIL(total, UB_DSM_SHM_ALIGN);

	UB_DSM_LOG(INFO, "provider %s ep=%u/%u rx=%u req=%u resp=%u chunks=%u "
		"elt=%u stride=%u priv=%u total=%" PRIu64,
		h->my_name, h->endpoint_index, h->nb_endpoints,
		cfg->common.rx_ring_count, h->nb_endpoints, h->nb_endpoints,
		cfg->nb_chunks, cfg->chunk_elt_size, chunk_stride,
		cfg->common.priv_size, total);

	ubsmem_options_t o;
	ubsmem_region_attributes_t a;
	char reg_hosts[UB_DSM_MAX_ENDPOINTS][UB_DSM_NAME_LEN];
	if ((rc = ubsmem_init_attributes(&o)) || (rc = ubsmem_initialize(&o))) {
		UB_DSM_LOG(ERR, "ubsmem: %s(%d)", ubs_strerror(rc), rc);
		goto fail_free_names;
	}
	uint32_t nb_reg_hosts = build_region_hosts(&cfg->common, sorted_pn, sorted_un,
						   reg_hosts);
	if (nb_reg_hosts == 0) {
		UB_DSM_LOG(ERR, "region host list empty");
		goto fail_ub;
	}
	memset(&a, 0, sizeof a);
	a.host_num = (int)nb_reg_hosts;
	for (uint32_t i = 0; i < nb_reg_hosts; i++) {
		snprintf(a.hosts[i].host_name, sizeof(a.hosts[i].host_name),
			 "%s", reg_hosts[i]);
		a.hosts[i].affinity = true;
	}
	rc = ubsmem_create_region(cfg->common.region, 0, &a);
	if (rc != UBSM_OK && rc != UBSM_ERR_ALREADY_EXIST) {
		UB_DSM_LOG(ERR, "region: %s(%d)", ubs_strerror(rc), rc);
		goto fail_ub;
	}

	char *nm = h->self_name;
	/* shm name is per-ENDPOINT (not per-host): a host running both a
	 * provider and a user process must not collide on "{prefix}_e{index}" */
	snprintf(nm, sizeof(h->self_name), "%s_e%u", cfg->common.shm_prefix,
		 h->endpoint_index);
	ubsmem_shmem_deallocate(nm);
	ubs_mem_provider_t src_loc;
	memset(&src_loc, 0, sizeof src_loc);
	snprintf(src_loc.host_name, sizeof(src_loc.host_name), "%s", h->my_name);
	src_loc.socket_id = cfg->socket_id;
	src_loc.numa_id = cfg->numa_id;
	src_loc.port_id = UINT32_MAX;
	rc = ubsmem_shmem_allocate_with_provider(&src_loc, nm, total, 0600,
		UBSM_FLAG_ONLY_IMPORT_NONCACHE | UBSM_FLAG_WR_DELAY_COMP |
		UBSM_FLAG_MMAP_HUGETLB_PMD);
	if (rc) { UB_DSM_LOG(ERR, "alloc %s: %s(%d)", nm, ubs_strerror(rc), rc); goto fail_reg; }
	rc = ubsmem_shmem_map(NULL, total, PROT_READ | PROT_WRITE, MAP_SHARED,
			      nm, 0, &h->self_shm);
	if (rc) {
		UB_DSM_LOG(ERR, "map %s: %s(%d)", nm, ubs_strerror(rc), rc);
		ubsmem_shmem_deallocate(nm);
		goto fail_reg;
	}
	h->self_size = total;
	memset(h->self_shm, 0, total);
	h->meta = h->self_shm;

	dsm_write_meta(h, &cfg->common, cfg->common.nb_providers, cfg->common.nb_users,
		       h->endpoint_index, h->my_name, cfg->chunk_elt_size,
		       chunk_stride, cfg->nb_chunks, total);
	if (dsm_init_rings(h) < 0) {
		UB_DSM_LOG(ERR, "ring init failed");
		goto fail_reg;
	}
	__atomic_fetch_or(&h->meta->state, UB_DSM_STATE_META_READY,
			  __ATOMIC_RELEASE);

	/* phase 1: wait for all peers to be META_READY */
	if (wait_all_peers_meta(h, &cfg->common) < 0) {
		UB_DSM_LOG(ERR, "phase1 timeout (peers never META_READY)");
		goto fail_reg;
	}
	/* phase 1b: every peer must echo back OUR generation, otherwise it
	 * still belongs to an older incarnation of this endpoint */
	if (wait_all_peers_ack(h) < 0) {
		UB_DSM_LOG(ERR, "phase1 generation handshake failed");
		goto fail_reg;
	}
	dsm_cache_peer_rings(h);

	/* phase 2 (DATA_RING_READY) is driven by ub_ring after it populates
	 * data rings — see rte_ub_dsm_wait_all_data_ready(). dsm init stops
	 * after phase 1. */
	rte_free(sorted_pn); rte_free(sorted_un);
	UB_DSM_LOG(INFO, "provider meta ready (generation=%016" PRIx64
		", phase2 by ub_ring)", h->generation);
	return h;

fail_reg:
	if (h->self_size) {
		int saved_errno = rte_errno;

		rte_free(sorted_pn);
		rte_free(sorted_un);
		rte_ub_dsm_fini(h);
		rte_errno = saved_errno;
		return NULL;
	}
	ubsmem_destroy_region(cfg->common.region);
fail_ub: ubsmem_finalize();
fail_free_names: rte_free(sorted_pn); rte_free(sorted_un);
fail: rte_free(h); return NULL;
}

/* ---- User ---- */

struct rte_ub_dsm_handle *
rte_ub_dsm_user_init(const struct rte_ub_dsm_user_cfg *cfg)
{
	return rte_ub_dsm_user_init_ex(cfg, NULL);
}

struct rte_ub_dsm_handle *
rte_ub_dsm_user_init_ex(const struct rte_ub_dsm_user_cfg *cfg,
		const struct rte_ub_user_location *location)
{
	int rc;

	if (location && (location->socket_id == UINT32_MAX ||
			 location->numa_id == UINT32_MAX)) {
		UB_DSM_LOG(ERR, "explicit user placement requires both socket and NUMA IDs");
		rte_errno = EINVAL;
		return NULL;
	}
	if (!cfg) {
		rte_errno = EINVAL;
		return NULL;
	}
	if (dsm_validate_cfg(&cfg->common) < 0) {
		UB_DSM_LOG(ERR, "bad user cfg");
		rte_errno = EINVAL;
		return NULL;
	}

	struct rte_ub_dsm_handle *h = rte_zmalloc(NULL, sizeof(*h), 0);
	if (!h) return NULL;
	h->is_provider = 0;
	h->generation = new_generation();
	snprintf(h->region_name, sizeof(h->region_name), "%s",
		 cfg->common.region);
	if (gethostname(h->my_name, sizeof h->my_name)) goto fail;
	h->my_name[sizeof(h->my_name) - 1] = '\0';
	/* self must be in user_nodes */
	int self_found = 0;
	for (uint32_t i = 0; i < cfg->common.nb_users; i++)
		if (!strcmp(cfg->common.user_nodes[i], h->my_name)) { self_found = 1; break; }
	if (!self_found) {
		UB_DSM_LOG(ERR, "this node '%s' not in user_nodes", h->my_name);
		rte_errno = EINVAL;
		goto fail;
	}

	const char **sorted_pn = rte_malloc(NULL,
		cfg->common.nb_providers * sizeof(char *), 0);
	const char **sorted_un = rte_malloc(NULL,
		cfg->common.nb_users * sizeof(char *), 0);
	if (!sorted_pn || !sorted_un) { rte_free(sorted_pn); rte_free(sorted_un); goto fail; }
	h->nb_endpoints = build_endpoints(&cfg->common, sorted_pn, sorted_un);
	if (h->nb_endpoints == 0 || h->nb_endpoints > UB_DSM_MAX_ENDPOINTS) {
		rte_free(sorted_pn); rte_free(sorted_un); goto fail;
	}
	/* my endpoint index = nb_providers + position in sorted user list */
	h->endpoint_index = cfg->common.nb_providers;
	for (uint32_t i = 0; i < cfg->common.nb_users; i++)
		if (!strcmp(sorted_un[i], h->my_name)) { h->endpoint_index = cfg->common.nb_providers + i; break; }
	if (h->endpoint_index >= h->nb_endpoints) {
		rte_free(sorted_pn); rte_free(sorted_un); goto fail;
	}

	/* user shm has NO chunks */
	struct ub_dsm_metadata m0;
	memset(&m0, 0, sizeof m0);
	m0.rx_ring_count = cfg->common.rx_ring_count;
	m0.rx_ring_depth = cfg->common.rx_ring_depth;
	m0.rx_ring_esize = 8;
	m0.req_ring_count = h->nb_endpoints;
	m0.req_ring_depth = cfg->common.req_ring_depth;
	m0.req_ring_esize = cfg->common.req_ring_esize;
	m0.resp_ring_count = h->nb_endpoints;
	m0.resp_ring_depth = cfg->common.resp_ring_depth;
	m0.resp_ring_esize = cfg->common.resp_ring_esize;
	m0.chunk_count = 0;
	m0.chunk_elt_size = 0;
	m0.chunk_stride = 0;
	m0.priv_size = cfg->common.priv_size;
	uint64_t rx_off, req_off, resp_off, priv_off, chunk_off;
	uint64_t total = layout_offsets(&m0, &rx_off, &req_off, &resp_off,
					 &priv_off, &chunk_off);
	if (total == 0 || total > UINT64_MAX - (UB_DSM_SHM_ALIGN - 1)) {
		UB_DSM_LOG(ERR, "shm layout overflow");
		rte_errno = EOVERFLOW;
		goto fail_free_names;
	}
	/* ubsmem requires 4MB-aligned shm size — round up so the SDK
	 * accepts the allocation (see UB_DSM_SHM_ALIGN) */
	total = RTE_ALIGN_CEIL(total, UB_DSM_SHM_ALIGN);

	UB_DSM_LOG(INFO, "user %s ep=%u/%u rx=%u total=%" PRIu64,
		h->my_name, h->endpoint_index, h->nb_endpoints,
		cfg->common.rx_ring_count, total);

	ubsmem_options_t o;
	ubsmem_region_attributes_t a;
	char reg_hosts[UB_DSM_MAX_ENDPOINTS][UB_DSM_NAME_LEN];
	if ((rc = ubsmem_init_attributes(&o)) || (rc = ubsmem_initialize(&o))) {
		UB_DSM_LOG(ERR, "ubsmem: %s(%d)", ubs_strerror(rc), rc);
		goto fail_free_names;
	}
	uint32_t nb_reg_hosts = build_region_hosts(&cfg->common, sorted_pn, sorted_un,
						   reg_hosts);
	if (nb_reg_hosts == 0) {
		UB_DSM_LOG(ERR, "region host list empty");
		goto fail_ub;
	}
	memset(&a, 0, sizeof a);
	a.host_num = (int)nb_reg_hosts;
	for (uint32_t i = 0; i < nb_reg_hosts; i++) {
		snprintf(a.hosts[i].host_name, sizeof(a.hosts[i].host_name),
			 "%s", reg_hosts[i]);
		a.hosts[i].affinity = true;
	}
	rc = ubsmem_create_region(cfg->common.region, 0, &a);
	if (rc != UBSM_OK && rc != UBSM_ERR_ALREADY_EXIST) {
		UB_DSM_LOG(ERR, "region: %s(%d)", ubs_strerror(rc), rc);
		goto fail_ub;
	}

	char *nm = h->self_name;
	/* shm name is per-ENDPOINT (not per-host): a host running both a
	 * provider and a user process must not collide on "{prefix}_e{index}" */
	snprintf(nm, sizeof(h->self_name), "%s_e%u", cfg->common.shm_prefix,
		 h->endpoint_index);
	ubsmem_shmem_deallocate(nm);
	/* Only the user control shm is affected. The UB port remains automatic. */
	ubs_mem_provider_t src_loc;
	memset(&src_loc, 0, sizeof src_loc);
	snprintf(src_loc.host_name, sizeof(src_loc.host_name), "%s", h->my_name);
	src_loc.socket_id = location ? location->socket_id : UINT32_MAX;
	src_loc.numa_id = location ? location->numa_id : UINT32_MAX;
	src_loc.port_id = UINT32_MAX;
	if (location)
		UB_DSM_LOG(INFO, "user ep=%u node=%s shm=%s placement=explicit socket=%u numa=%u",
			h->endpoint_index, h->my_name, nm, location->socket_id, location->numa_id);
	else
		UB_DSM_LOG(INFO, "user ep=%u node=%s shm=%s placement=auto",
			h->endpoint_index, h->my_name, nm);
	rc = ubsmem_shmem_allocate_with_provider(&src_loc, nm, total, 0600,
		UBSM_FLAG_ONLY_IMPORT_NONCACHE | UBSM_FLAG_WR_DELAY_COMP |
		UBSM_FLAG_MMAP_HUGETLB_PMD);
	if (rc) { UB_DSM_LOG(ERR, "alloc %s: %s(%d)", nm, ubs_strerror(rc), rc); goto fail_reg; }
	rc = ubsmem_shmem_map(NULL, total, PROT_READ | PROT_WRITE, MAP_SHARED,
			      nm, 0, &h->self_shm);
	if (rc) {
		UB_DSM_LOG(ERR, "map %s: %s(%d)", nm, ubs_strerror(rc), rc);
		ubsmem_shmem_deallocate(nm);
		goto fail_reg;
	}
	h->self_size = total;
	memset(h->self_shm, 0, total);
	h->meta = h->self_shm;

	dsm_write_meta(h, &cfg->common, cfg->common.nb_providers, cfg->common.nb_users,
		       h->endpoint_index, h->my_name, 0, 0, 0, total);
	if (dsm_init_rings(h) < 0) {
		UB_DSM_LOG(ERR, "ring init failed");
		goto fail_reg;
	}
	__atomic_fetch_or(&h->meta->state, UB_DSM_STATE_META_READY,
			  __ATOMIC_RELEASE);

	/* phase 1: wait for all peers to be META_READY */
	if (wait_all_peers_meta(h, &cfg->common) < 0) {
		UB_DSM_LOG(ERR, "phase1 timeout (peers never META_READY)");
		goto fail_reg;
	}
	/* phase 1b: every peer must echo back OUR generation, otherwise it
	 * still belongs to an older incarnation of this endpoint */
	if (wait_all_peers_ack(h) < 0) {
		UB_DSM_LOG(ERR, "phase1 generation handshake failed");
		goto fail_reg;
	}
	dsm_cache_peer_rings(h);

	/* phase 2 (DATA_RING_READY) is driven by ub_ring after it populates
	 * data rings — see rte_ub_dsm_wait_all_data_ready(). dsm init stops
	 * after phase 1. */
	rte_free(sorted_pn); rte_free(sorted_un);
	UB_DSM_LOG(INFO, "user meta ready (generation=%016" PRIx64
		", phase2 by ub_ring)", h->generation);
	return h;

fail_reg:
	if (h->self_size) {
		int saved_errno = rte_errno;

		rte_free(sorted_pn);
		rte_free(sorted_un);
		rte_ub_dsm_fini(h);
		rte_errno = saved_errno;
		return NULL;
	}
	ubsmem_destroy_region(cfg->common.region);
fail_ub: ubsmem_finalize();
fail_free_names: rte_free(sorted_pn); rte_free(sorted_un);
fail: rte_free(h); return NULL;
}

/* ---- Accessors ---- */

uint32_t rte_ub_dsm_get_endpoint_index(struct rte_ub_dsm_handle *h)
{ return h ? h->endpoint_index : UINT32_MAX; }

uint32_t rte_ub_dsm_get_nb_endpoints(struct rte_ub_dsm_handle *h)
{ return h ? h->nb_endpoints : 0; }

int rte_ub_dsm_is_provider(struct rte_ub_dsm_handle *h)
{ return h ? (int)h->is_provider : -1; }

struct ub_dsm_metadata *rte_ub_dsm_meta(struct rte_ub_dsm_handle *h)
{ return h ? h->meta : NULL; }

void *rte_ub_dsm_get_self_shm(struct rte_ub_dsm_handle *h)
{ return h ? h->self_shm : NULL; }

int rte_ub_dsm_get_endpoint(struct rte_ub_dsm_handle *h, uint32_t ep,
			    struct rte_ub_dsm_endpoint *out)
{
	if (!h || ep >= h->nb_endpoints || !out) return -EINVAL;
	struct rte_ub_dsm_endpoint *p = &h->peers[ep];
	if (!p->shm_base) return -EINVAL;
	*out = *p;
	return 0;
}

/* request ring in PEER's shm at our endpoint_index (we write it) */
struct rte_ring *
rte_ub_dsm_request_ring_to(struct rte_ub_dsm_handle *h, uint32_t peer)
{
	if (!h || peer >= h->nb_endpoints) return NULL;
	return h->peer_req_rings[peer];
}

/* response ring in PEER's shm at our endpoint_index (we write replies) */
struct rte_ring *
rte_ub_dsm_response_ring_to(struct rte_ub_dsm_handle *h, uint32_t peer)
{
	if (!h || peer >= h->nb_endpoints) return NULL;
	return h->peer_resp_rings[peer];
}

/* request ring in OUR shm at peer's endpoint_index (they write requests) */
struct rte_ring *
rte_ub_dsm_request_ring_from(struct rte_ub_dsm_handle *h, uint32_t peer)
{
	if (!h || peer >= h->nb_endpoints) return NULL;
	return h->self_req_rings[peer];
}

/* response ring in OUR shm at peer's endpoint_index (they write replies) */
struct rte_ring *
rte_ub_dsm_response_ring_from(struct rte_ub_dsm_handle *h, uint32_t peer)
{
	if (!h || peer >= h->nb_endpoints) return NULL;
	return h->self_resp_rings[peer];
}

struct rte_ring *
rte_ub_dsm_rx_ring(struct rte_ub_dsm_handle *h, uint32_t peer, uint32_t sq)
{
	if (!h || peer >= h->nb_endpoints) return NULL;
	struct rte_ub_dsm_endpoint *ep = &h->peers[peer];
	if (!ep->shm_base || sq >= ep->nb_queues) return NULL;
	struct ub_dsm_metadata *pm = ep->shm_base;
	return (struct rte_ring *)((char *)ep->shm_base +
		pm->rx_base + (uint64_t)sq * ring_sz(pm->rx_ring_esize, pm->rx_ring_depth));
}

void rte_ub_dsm_fini(struct rte_ub_dsm_handle *h)
{
	if (!h) return;
	for (uint32_t i = 0; i < h->nb_endpoints; i++) {
		if (i == h->endpoint_index)
			continue;
		if (h->peers[i].shm_base)
			ubsmem_shmem_unmap(h->peers[i].shm_base, h->peers[i].total_size);
	}
	if (h->self_shm)
		ubsmem_shmem_unmap(h->self_shm, h->self_size);
	/* Providers and users each own one independently named mapping. */
	if (h->self_size) {
		const char *nm = h->self_name;
		int rc = ubsmem_shmem_deallocate(nm);

		if (rc != UBSM_OK && rc != UBSM_ERR_NOT_FOUND)
			UB_DSM_LOG(WARNING, "release own shm=%s failed: %s(%d), "
				"check for other processes still mapping it",
				nm, ubs_strerror(rc), rc);
	}
	ubsmem_destroy_region(h->region_name);
	ubsmem_finalize();
	rte_free(h);
}
