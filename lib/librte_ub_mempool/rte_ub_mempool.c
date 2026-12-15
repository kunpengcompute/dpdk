/* SPDX-License-Identifier: BSD-3-Clause */

#include <errno.h>
#include <inttypes.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include <rte_atomic.h>
#include <rte_common.h>
#include <rte_cycles.h>
#include <rte_errno.h>
#include <rte_log.h>
#include <rte_malloc.h>
#include <rte_mbuf.h>
#include <rte_mempool.h>
#include <rte_pause.h>
#include <rte_ring.h>
#include <rte_ring_elem.h>
#include <rte_spinlock.h>

#include <rte_ub_dsm.h>
#include <rte_ub_mempool.h>

RTE_LOG_REGISTER(ub_mempool_logtype, lib.ub_mempool, INFO);
#define RTE_LOGTYPE_UB_MEMPOOL ub_mempool_logtype
#define UB_MP_LOG(level, fmt, ...) \
	RTE_LOG(level, UB_MEMPOOL, "%s(): " fmt "\n", __func__, ##__VA_ARGS__)

/* Internal control-ring sizing: the application never sees the transport
 * rings.  One ALLOC may be outstanding per pool; FREE is one-way. */
#define UB_MP_REQ_RING_DEPTH  256U
#define UB_MP_RESP_RING_DEPTH 8U

/* Objects freed per state_lock critical section in ub_mp_enqueue(). */
#define UB_MP_FREE_BURST      32U

/* Dequeue attempts to skip after the master reports ENOMEM before asking
 * it again.  The data path never sleeps; the application's retry loop is
 * the pacing mechanism. */
#define UB_MP_ALLOC_COOLDOWN  256U

/* Return empty blocks to the master only when the local free pool is
 * above this high watermark.  The free path itself never talks to the
 * master; the allocation path trims the excess in small batches. */
#define UB_MP_TRIM_HIGH_NUM   1U
#define UB_MP_TRIM_HIGH_DEN   2U
#define UB_MP_TRIM_BURST      32U

_Static_assert(UB_MEM_MAX_ENDPOINTS <= UB_DSM_MAX_ENDPOINTS,
	       "UB_MEM_MAX_ENDPOINTS exceeds the transport limit");

/* Same 8B ownership word layout as ub_ring_buf_hdr; kept local so
 * ub_mempool does not depend on lib/librte_ub_ring. */
struct ub_mp_buf_hdr {
	union {
		struct {
			uint64_t node_index : 8;
			uint64_t offset     : 56;
		};
		uint64_t val;
	};
};
_Static_assert(sizeof(struct ub_mp_buf_hdr) == 8, "ownership header is 8B");

struct ub_mp_ctrl_block {
	uint8_t owner;
	uint8_t rsv[3];
	uint32_t chunk_index;
};

struct ub_mp_ctrl_msg {
	uint8_t op;
	uint8_t status;
	uint16_t count;
	uint32_t seq;
	union {
		struct { struct ub_mp_ctrl_block blocks[4]; } alloc;
		struct { struct ub_mp_ctrl_block block; } free;
		uint8_t raw[56];
	} u;
};
_Static_assert(sizeof(struct ub_mp_ctrl_block) == 8, "block is 8B");
_Static_assert(sizeof(struct ub_mp_ctrl_msg) == 64, "control message is 64B");

struct ub_mp_ep {
	void    *shm_base;
	uint64_t chunk_base;
	uint32_t chunk_count;
	uint32_t chunk_stride;
	uint32_t block_base;
	uint32_t local;     /* provider runs on this physical node */
};

struct ub_mp_desc {
	uint64_t bitmap;      /* 1 = chunk handed out, 0 = free in this pool */
	uint32_t owner;
	uint32_t first_chunk;
	uint32_t active_pos;  /* index in active_ids */
	uint32_t free_pos;    /* index in free_ids when on_free */
	uint8_t  active;
	uint8_t  returning;
	uint8_t  on_free;
	uint8_t  pad;
};

struct ub_mp_block {
	uint8_t  allocated;
	uint8_t  pad[3];
	uint32_t first_chunk;
};

struct ub_mp_prov {
	uint32_t base;
	uint32_t count;
	uint32_t cursor;
	uint32_t free_count;
};

struct ub_mp_master {
	struct ub_mp_block *blocks;
	struct ub_mp_prov  *provs;
	uint32_t total_free;
};

struct ub_mp_init {
	struct rte_ub_mempool_cfg cfg;
	struct rte_ub_dsm_handle *h;
	char *name;
	uint32_t elt_size;
};

struct ub_mp_state {
	struct rte_mempool *mp;
	struct rte_ub_dsm_handle *h;
	struct ub_mp_init *init;
	uint32_t nb_providers;
	uint32_t my_index;
	uint32_t master_index;
	uint32_t sb;
	uint32_t total_blocks;
	int is_master;

	struct ub_mp_ep *eps;
	struct ub_mp_desc *descs;
	uint32_t *active_ids;
	uint32_t nb_active;
	uint32_t *free_ids;      /* active blocks with some free chunks */
	uint32_t nb_free_blocks;
	uint32_t *empty_ids;     /* active blocks with all chunks free */
	uint32_t nb_empty_blocks;
	uint32_t trim_high;      /* trim empty blocks above this free count */
	uint32_t local_free;

	rte_spinlock_t state_lock;
	rte_spinlock_t req_lock;
	rte_spinlock_t alloc_lock;
	rte_spinlock_t reclaim_lock; /* serialize FREE submission/commit, not gets */

	struct rte_ring *req_to_master;
	struct rte_ring *resp_from_master;

	struct ub_mp_master *master;

	uint32_t seq;
	uint32_t outstanding_seq;
	uint32_t alloc_outstanding;
	uint32_t alloc_cooldown;
	/* alloc_lock owns supply state and diagnostics. The successful get/put
	 * paths do not update these counters or take another lock. */
	uint32_t supply_low, supply_high, supply_refilling;
	uint32_t supply_active, returning_blocks;
	uint64_t reclaim_submitted, reclaim_failed;
	uint64_t alloc_started;
	struct rte_ub_mempool_supply_stats alloc_stats;
	volatile uint32_t stop;
	volatile uint32_t running;
	/* Optional local observer, configured before the scheduler starts. */
	struct ub_mp_observe *borrow_observe;
	uint32_t borrow_observe_started;
};

/* UB_BORROW_OBSERVE_BEGIN: local diagnostics; never stored in DSM. */
#define UB_MP_OBS_FIELDS(X) \
	X(session_id) X(timer_hz) X(observed_cycles) X(held_chunks) \
	X(peak_chunks) X(granted_chunks_total) X(returned_chunks_total) \
	X(episodes_total) X(episode_start_cycles) X(last_change_cycles) X(lost_events)

struct ub_mp_observe_pair {
	struct rte_ub_mempool_borrow_stats value; /* scheduler-owned */
	struct rte_ub_mempool_borrow_stats published;
	uint64_t serial;
	uint64_t published_serial;
	int remote;
};

struct ub_mp_observe {
	struct ub_mp_observe_pair *pairs;
	uint32_t *holders; /* endpoint + 1; 0 = tentative/uncommitted grant */
	struct rte_ub_mempool_borrow_event *events;
	uint32_t capacity;
	uint64_t head;
	uint64_t tail;
	uint64_t event_sequence;
	uint64_t lost_events;
};

static void
ub_mp_observe_destroy(struct ub_mp_observe *o)
{
	if (o == NULL)
		return;
	rte_free(o->events);
	rte_free(o->holders);
	rte_free(o->pairs);
	rte_free(o);
}

static void
ub_mp_observe_publish(struct ub_mp_observe_pair *p)
{
	/* All numeric accesses on the published copy are atomic, including the
	 * reader's retry path. This is a C data-race-free sequence snapshot. */
	__atomic_store_n(&p->published_serial, ++p->serial, __ATOMIC_SEQ_CST);
#define UB_MP_OBS_STORE(f) \
	__atomic_store_n(&p->published.f, p->value.f, __ATOMIC_RELAXED);
	UB_MP_OBS_FIELDS(UB_MP_OBS_STORE)
#undef UB_MP_OBS_STORE
	__atomic_store_n(&p->published_serial, ++p->serial, __ATOMIC_RELEASE);
}

static void
ub_mp_observe_event(struct ub_mp_observe *o, struct ub_mp_observe_pair *p,
		    uint32_t type, uint64_t now)
{
	struct rte_ub_mempool_borrow_event *e;
	uint64_t head = __atomic_load_n(&o->head, __ATOMIC_RELAXED);
	uint64_t tail = __atomic_load_n(&o->tail, __ATOMIC_ACQUIRE);
	uint64_t sequence = ++o->event_sequence;

	if (head - tail >= o->capacity) {
		__atomic_fetch_add(&o->lost_events, 1, __ATOMIC_RELAXED);
		return;
	}
	e = &o->events[head & (o->capacity - 1U)];
	*e = (struct rte_ub_mempool_borrow_event){
		.type = type, .sequence = sequence, .cycles = now,
		.duration_cycles = type == RTE_UB_MEMPOOL_BORROW_END ?
			now - p->value.episode_start_cycles : 0,
		.stats = p->value,
	};
	e->stats.lost_events = __atomic_load_n(&o->lost_events, __ATOMIC_RELAXED);
	__atomic_store_n(&o->head, head + 1U, __ATOMIC_RELEASE);
}

static void
ub_mp_observe_grant(struct ub_mp_state *st, uint32_t requester,
		    const struct ub_mp_ctrl_block *block)
{
	struct ub_mp_observe *o = st->borrow_observe;
	struct ub_mp_observe_pair *p;
	uint32_t id;
	uint64_t now;
	int begin;

	if (o == NULL || requester >= st->nb_providers ||
	    block->owner >= st->nb_providers)
		return;
	id = st->eps[block->owner].block_base + block->chunk_index / st->sb;
	if (id >= st->total_blocks || o->holders[id] != 0)
		return;
	o->holders[id] = requester + 1U;
	p = &o->pairs[(size_t)requester * st->nb_providers + block->owner];
	now = rte_get_timer_cycles();
	begin = p->value.held_chunks == 0;
	p->value.held_chunks += st->sb;
	p->value.granted_chunks_total += st->sb;
	if (p->value.held_chunks > p->value.peak_chunks)
		p->value.peak_chunks = p->value.held_chunks;
	if (begin) {
		p->value.episodes_total++;
		p->value.episode_start_cycles = now;
	}
	p->value.last_change_cycles = p->value.observed_cycles = now;
	p->value.lost_events = __atomic_load_n(&o->lost_events, __ATOMIC_RELAXED);
	ub_mp_observe_publish(p);
	if (begin && p->remote)
		ub_mp_observe_event(o, p, RTE_UB_MEMPOOL_BORROW_BEGIN, now);
}

static void
ub_mp_observe_return(struct ub_mp_state *st, uint32_t owner, uint32_t id)
{
	struct ub_mp_observe *o = st->borrow_observe;
	struct ub_mp_observe_pair *p;
	uint32_t requester;
	uint64_t now;

	if (o == NULL || id >= st->total_blocks || o->holders[id] == 0)
		return; /* a rollback or an uncommitted response, not a lease */
	requester = o->holders[id] - 1U;
	o->holders[id] = 0;
	p = &o->pairs[(size_t)requester * st->nb_providers + owner];
	now = rte_get_timer_cycles();
	p->value.held_chunks -= st->sb;
	p->value.returned_chunks_total += st->sb;
	p->value.last_change_cycles = p->value.observed_cycles = now;
	p->value.lost_events = __atomic_load_n(&o->lost_events, __ATOMIC_RELAXED);
	ub_mp_observe_publish(p);
	if (p->value.held_chunks == 0 && p->remote)
		ub_mp_observe_event(o, p, RTE_UB_MEMPOOL_BORROW_END, now);
}

int
rte_ub_mempool_borrow_observe_enable(struct rte_mempool *mp,
				    uint32_t event_capacity)
{
	struct ub_mp_state *st;
	struct ub_mp_observe *o;
	struct ub_dsm_metadata *self;
	uint64_t now;

	if (mp == NULL || mp->pool_data == NULL || event_capacity < 2 ||
	    event_capacity > 65536U || (event_capacity & (event_capacity - 1U)))
		return -EINVAL;
	st = mp->pool_data;
	if (!st->is_master || st->master == NULL)
		return -EPERM;
	if (st->borrow_observe != NULL ||
	    __atomic_load_n(&st->borrow_observe_started, __ATOMIC_RELAXED))
		return -EBUSY;
	for (uint32_t i = 0; i < st->total_blocks; i++)
		if (st->master->blocks[i].allocated)
			return -EBUSY;
	self = rte_ub_dsm_meta(st->h);
	if (self == NULL)
		return -EINVAL;
	/* Everything is prepared before publishing the observer pointer. */
	o = rte_zmalloc_socket("ub_mp_observe", sizeof(*o), RTE_CACHE_LINE_SIZE,
		mp->socket_id);
	if (o == NULL)
		return -ENOMEM;
	o->capacity = event_capacity;
	o->pairs = rte_zmalloc_socket("ub_mp_observe_pairs",
		(size_t)st->nb_providers * st->nb_providers * sizeof(*o->pairs),
		RTE_CACHE_LINE_SIZE, mp->socket_id);
	o->holders = rte_zmalloc_socket("ub_mp_observe_holders",
		(size_t)st->total_blocks * sizeof(*o->holders),
		RTE_CACHE_LINE_SIZE, mp->socket_id);
	o->events = rte_zmalloc_socket("ub_mp_observe_events",
		(size_t)event_capacity * sizeof(*o->events),
		RTE_CACHE_LINE_SIZE, mp->socket_id);
	if (o->pairs == NULL || o->holders == NULL || o->events == NULL) {
		ub_mp_observe_destroy(o);
		return -ENOMEM;
	}
	now = rte_get_timer_cycles();
	for (uint32_t r = 0; r < st->nb_providers; r++) {
		const struct ub_dsm_metadata *rm = st->eps[r].shm_base;
		if (rm == NULL) {
			ub_mp_observe_destroy(o);
			return -EINVAL;
		}
		for (uint32_t w = 0; w < st->nb_providers; w++) {
			const struct ub_dsm_metadata *wm = st->eps[w].shm_base;
			struct ub_mp_observe_pair *p =
				&o->pairs[(size_t)r * st->nb_providers + w];
			if (wm == NULL) {
				ub_mp_observe_destroy(o);
				return -EINVAL;
			}
			p->value = (struct rte_ub_mempool_borrow_stats){
				.session_id = self->generation,
				.timer_hz = rte_get_timer_hz(), .observed_cycles = now,
				.requester = r, .owner = w, .sb_chunks = st->sb,
				.chunk_stride = st->eps[w].chunk_stride,
			};
			memcpy(p->value.requester_name, rm->node_name,
				sizeof(p->value.requester_name));
			memcpy(p->value.owner_name, wm->node_name,
				sizeof(p->value.owner_name));
			p->value.requester_name[sizeof(p->value.requester_name)-1] = '\0';
			p->value.owner_name[sizeof(p->value.owner_name)-1] = '\0';
			p->remote = strcmp(p->value.requester_name, p->value.owner_name) != 0;
			p->published = p->value;
		}
	}
	st->borrow_observe = o;
	return 0;
}

int
rte_ub_mempool_borrow_observe_get_events(struct rte_mempool *mp,
		struct rte_ub_mempool_borrow_event *events, uint32_t max_events)
{
	struct ub_mp_state *st;
	struct ub_mp_observe *o;
	uint64_t head, tail;
	uint32_t n;

	if (mp == NULL || mp->pool_data == NULL ||
	    (events == NULL && max_events != 0))
		return -EINVAL;
	st = mp->pool_data;
	o = st->borrow_observe;
	if (o == NULL)
		return -ENODATA;
	if (max_events == 0)
		return 0;
	tail = __atomic_load_n(&o->tail, __ATOMIC_RELAXED);
	head = __atomic_load_n(&o->head, __ATOMIC_ACQUIRE);
	n = head - tail < max_events ? (uint32_t)(head - tail) : max_events;
	for (uint32_t i = 0; i < n; i++)
		events[i] = o->events[(tail + i) & (o->capacity - 1U)];
	__atomic_store_n(&o->tail, tail + n, __ATOMIC_RELEASE);
	return (int)n;
}

int
rte_ub_mempool_borrow_observe_get_pair(struct rte_mempool *mp,
		uint32_t requester, uint32_t owner,
		struct rte_ub_mempool_borrow_stats *stats)
{
	struct ub_mp_state *st;
	struct ub_mp_observe *o;
	struct ub_mp_observe_pair *p;
	uint64_t before, after;

	if (mp == NULL || mp->pool_data == NULL || stats == NULL)
		return -EINVAL;
	st = mp->pool_data;
	o = st->borrow_observe;
	if (o == NULL)
		return -ENODATA;
	if (requester >= st->nb_providers || owner >= st->nb_providers)
		return -EINVAL;
	p = &o->pairs[(size_t)requester * st->nb_providers + owner];
	/* The geometry and names are immutable after enable(). */
	stats->requester = requester;
	stats->owner = owner;
	stats->sb_chunks = p->published.sb_chunks;
	stats->chunk_stride = p->published.chunk_stride;
	memcpy(stats->requester_name, p->published.requester_name,
		sizeof(stats->requester_name));
	memcpy(stats->owner_name, p->published.owner_name, sizeof(stats->owner_name));
	for (unsigned attempt = 0; attempt < 8; attempt++) {
		before = __atomic_load_n(&p->published_serial, __ATOMIC_ACQUIRE);
		if (before & 1U)
			continue;
#define UB_MP_OBS_LOAD(f) \
		stats->f = __atomic_load_n(&p->published.f, __ATOMIC_RELAXED);
		UB_MP_OBS_FIELDS(UB_MP_OBS_LOAD)
#undef UB_MP_OBS_LOAD
		__atomic_thread_fence(__ATOMIC_ACQUIRE);
		after = __atomic_load_n(&p->published_serial, __ATOMIC_RELAXED);
		if (before == after) {
			stats->lost_events = __atomic_load_n(&o->lost_events, __ATOMIC_RELAXED);
			return 0;
		}
	}
	return -EAGAIN;
}
/* UB_BORROW_OBSERVE_END */


static inline uint64_t
ub_mp_mask(const struct ub_mp_state *st)
{
	return st->sb == 64 ? UINT64_MAX : ((1ULL << st->sb) - 1);
}

static inline void *
ub_mp_chunk_ptr(const struct ub_mp_state *st, uint32_t owner, uint32_t chunk)
{
	const struct ub_mp_ep *ep = &st->eps[owner];

	return (char *)ep->shm_base + ep->chunk_base +
	       (uint64_t)chunk * ep->chunk_stride + UB_DSM_CHUNK_HDR_SIZE;
}

static inline uint32_t
ub_mp_chunk_stride(uint32_t elt_size)
{
	return RTE_ALIGN_CEIL(UB_DSM_CHUNK_HDR_SIZE + elt_size,
			      UB_DSM_CHUNK_ALIGN);
}

static void
ub_mp_active_add(struct ub_mp_state *st, uint32_t block_id)
{
	struct ub_mp_desc *d = &st->descs[block_id];

	d->active_pos = st->nb_active;
	st->active_ids[st->nb_active++] = block_id;
}

static void
ub_mp_active_remove(struct ub_mp_state *st, uint32_t block_id)
{
	struct ub_mp_desc *d = &st->descs[block_id];
	uint32_t pos = d->active_pos;
	uint32_t last;

	last = st->active_ids[--st->nb_active];
	st->active_ids[pos] = last;
	st->descs[last].active_pos = pos;
}

/* free_ids: active blocks with at least one allocated chunk and at least
 * one free chunk.  Fully free blocks live on empty_ids instead, so the two
 * lists stay disjoint.  Both lists are indexed by the descriptor's cached
 * position, keeping every add/remove O(1). */
static void
ub_mp_free_add(struct ub_mp_state *st, uint32_t block_id)
{
	struct ub_mp_desc *d = &st->descs[block_id];

	if (d->on_free)
		return;
	d->free_pos = st->nb_free_blocks;
	st->free_ids[st->nb_free_blocks++] = block_id;
	d->on_free = 1;
}

static void
ub_mp_free_remove(struct ub_mp_state *st, uint32_t block_id)
{
	struct ub_mp_desc *d = &st->descs[block_id];
	uint32_t pos, last;

	if (!d->on_free)
		return;
	pos = d->free_pos;
	last = st->free_ids[--st->nb_free_blocks];
	st->free_ids[pos] = last;
	st->descs[last].free_pos = pos;
	d->on_free = 0;
}

static void
ub_mp_empty_add(struct ub_mp_state *st, uint32_t block_id)
{
	st->empty_ids[st->nb_empty_blocks++] = block_id;
}

static int
ub_mp_send_req(struct ub_mp_state *st, const struct ub_mp_ctrl_msg *msg,
	       int check_stop)
{
	uint32_t retries = st->init->cfg.retry_max ?
		st->init->cfg.retry_max : UB_MEM_RETRY_MAX;
	uint32_t i;

	rte_spinlock_lock(&st->req_lock);
	for (i = 0; i < retries; i++) {
		if (check_stop &&
		    __atomic_load_n(&st->stop, __ATOMIC_RELAXED)) {
			rte_spinlock_unlock(&st->req_lock);
			return -ESHUTDOWN;
		}
		if (rte_ring_enqueue_burst_elem(st->req_to_master, msg,
						sizeof(*msg), 1, NULL) == 1) {
			rte_spinlock_unlock(&st->req_lock);
			return 0;
		}
		rte_pause();
	}
	rte_spinlock_unlock(&st->req_lock);
	UB_MP_LOG(ERR, "request ring full after %u retries", retries);
	return -EAGAIN;
}

static unsigned
ub_mp_fill_local(struct ub_mp_state *st, void **obj_table, unsigned n)
{
	uint64_t mask = ub_mp_mask(st);
	unsigned got = 0;

	while (got < n) {
		struct ub_mp_desc *d;
		uint64_t free_bits;
		uint32_t block_id;

		if (st->nb_free_blocks != 0) {
			block_id = st->free_ids[st->nb_free_blocks - 1];
			d = &st->descs[block_id];
			free_bits = mask & ~d->bitmap;
			if (unlikely(!d->on_free || !d->active ||
				     d->returning || free_bits == 0)) {
				if (d->on_free)
					ub_mp_free_remove(st, block_id);
				else
					st->nb_free_blocks--;
				continue;
			}
			while (free_bits && got < n) {
				unsigned b =
					(unsigned)__builtin_ctzll(free_bits);

				d->bitmap |= 1ULL << b;
				obj_table[got++] = ub_mp_chunk_ptr(st,
						d->owner, d->first_chunk + b);
				free_bits &= free_bits - 1;
			}
			if (d->bitmap == mask)
				ub_mp_free_remove(st, block_id);
			continue;
		}

		if (st->nb_empty_blocks != 0) {
			block_id = st->empty_ids[--st->nb_empty_blocks];
			d = &st->descs[block_id];
			free_bits = mask & ~d->bitmap;
			if (unlikely(!d->active || d->returning ||
				     free_bits == 0))
				continue;
			while (free_bits && got < n) {
				unsigned b =
					(unsigned)__builtin_ctzll(free_bits);

				d->bitmap |= 1ULL << b;
				obj_table[got++] = ub_mp_chunk_ptr(st,
						d->owner, d->first_chunk + b);
				free_bits &= free_bits - 1;
			}
			if (d->bitmap != mask)
				ub_mp_free_add(st, block_id);
			continue;
		}
		break;
	}
	if (got < n)
		UB_MP_LOG(ERR, "local bitmap/free count mismatch: got %u of %u",
			  got, n);
	st->local_free -= got;
	return got;
}

static int
ub_mp_insert_block(struct ub_mp_state *st, uint8_t owner, uint32_t first_chunk)
{
	uint32_t local, block_id;
	struct ub_mp_desc *d;

	if (owner >= st->nb_providers ||
	    first_chunk % st->sb != 0)
		return -EINVAL;
	local = first_chunk / st->sb;
	if (local >= st->eps[owner].chunk_count / st->sb)
		return -EINVAL;
	block_id = st->eps[owner].block_base + local;
	d = &st->descs[block_id];
	if (d->active && !d->returning) {
		UB_MP_LOG(ERR, "duplicate block owner=%u first_chunk=%u",
			  owner, first_chunk);
		return -EIO;
	}
	/* A returning block was already handed to the master.  If it comes
	 * back in an ALLOC response, the master processed our FREE and
	 * reallocated it before the local commit ran; take it back instead
	 * of failing the get. */
	d->bitmap = 0;
	d->owner = owner;
	d->first_chunk = first_chunk;
	d->active = 1;
	d->returning = 0;
	d->on_free = 0;
	ub_mp_active_add(st, block_id);
	ub_mp_empty_add(st, block_id);
	st->local_free += st->sb;
	return 0;
}

static void ub_mp_trim(struct ub_mp_state *st);

/* Poll the response ring for the single outstanding ALLOC.
 * Called with alloc_lock held.  Returns:
 *   0  no matching response yet
 *   1  successful response, blocks inserted
 *   2  master returned ENOMEM
 *  -1  malformed response
 */
static int
ub_mp_poll_resp(struct ub_mp_state *st)
{
	struct ub_mp_ctrl_msg resp;

	while (rte_ring_dequeue_burst_elem(st->resp_from_master, &resp,
					   sizeof(resp), 1, NULL) == 1) {
		if (!st->alloc_outstanding ||
		    resp.op != UB_MEM_OP_ALLOC_RESP ||
		    resp.seq != st->outstanding_seq) {
			st->alloc_stats.response_errors++;
			UB_MP_LOG(WARNING, "drop stale response op=%u seq=%u "
				  "(outstanding seq=%u)", resp.op, resp.seq,
				  st->alloc_outstanding ?
				  st->outstanding_seq : 0);
			continue;
		}
		st->alloc_outstanding = 0;
		uint64_t rtt = rte_get_timer_cycles() - st->alloc_started;
		st->alloc_stats.rtt_count++;
		st->alloc_stats.rtt_cycles += rtt;
		if (rtt > st->alloc_stats.rtt_max_cycles)
			st->alloc_stats.rtt_max_cycles = rtt;
		if (resp.status != UB_MEM_OK) {
			if (resp.status != UB_MEM_ENOMEM || resp.count != 0) {
				st->alloc_stats.response_errors++;
				UB_MP_LOG(ERR, "bad ENOMEM response count %u",
					  resp.count);
				return -1;
			}
			st->alloc_stats.nomem++;
			return 2;
		}
		if (resp.count == 0 || resp.count > 4) {
			st->alloc_stats.response_errors++;
			UB_MP_LOG(ERR, "bad ALLOC response count %u",
				  resp.count);
			return -1;
		}
		rte_spinlock_lock(&st->state_lock);
		for (uint32_t i = 0; i < resp.count; i++) {
			int rc = ub_mp_insert_block(st,
					resp.u.alloc.blocks[i].owner,
					resp.u.alloc.blocks[i].chunk_index);

			if (rc != 0) {
				st->alloc_stats.response_errors++;
				rte_spinlock_unlock(&st->state_lock);
				return -1;
			}
		}
		rte_spinlock_unlock(&st->state_lock);
		st->alloc_stats.responses++;
		st->alloc_stats.granted_chunks += (uint64_t)resp.count * st->sb;
		return 1;
	}
	return 0;
}

/* alloc_lock held, state_lock released. Keep the existing 64B wire message
 * and the single outstanding request contract; refill requests use up to all
 * four block slots instead of asking only for the packet currently missing. */
static int
ub_mp_request_alloc(struct ub_mp_state *st, uint32_t need)
{
	struct ub_mp_ctrl_msg req;
	uint32_t blocks = need / st->sb + (need % st->sb != 0);
	int rc;

	memset(&req, 0, sizeof(req));
	req.op = UB_MEM_OP_ALLOC;
	req.count = blocks > 4 ? 4 : blocks;
	req.seq = ++st->seq;
	rc = ub_mp_send_req(st, &req, 1);
	if (rc != 0) {
		st->alloc_stats.request_failures++;
		if (rc == -EAGAIN)
			st->alloc_stats.request_full++;
		return rc;
	}
	st->alloc_started = rte_get_timer_cycles();
	st->alloc_stats.requests++;
	st->outstanding_seq = req.seq;
	st->alloc_outstanding = 1;
	return 0;
}

static int
ub_mp_dequeue(struct rte_mempool *mp, void **obj_table, unsigned n)
{
	struct ub_mp_state *st = mp->pool_data;
	uint32_t need;
	unsigned got;
	bool trim;
	int pr;

	if (st == NULL || n == 0)
		return -EINVAL;
	if (__atomic_load_n(&st->stop, __ATOMIC_RELAXED))
		return -ESHUTDOWN;

	/* Fast path: enough local chunks. */
	rte_spinlock_lock(&st->state_lock);
	if (st->local_free >= n) {
		got = ub_mp_fill_local(st, obj_table, n);
		trim = st->local_free > st->trim_high &&
		       st->nb_empty_blocks != 0;
		rte_spinlock_unlock(&st->state_lock);
		if (trim)
			ub_mp_trim(st);
		return got == n ? 0 : -EIO;
	}
	rte_spinlock_unlock(&st->state_lock);

	/* Non-blocking control path: poll an outstanding ALLOC, maybe send
	 * one new request, then return -ENOENT immediately.  The
	 * application retries; RX frees or a late response will satisfy
	 * the next attempt.  Never wait for the master or for RX. */
	rte_spinlock_lock(&st->alloc_lock);
	if (st->alloc_outstanding) {
		pr = ub_mp_poll_resp(st);
		if (pr < 0) {
			rte_spinlock_unlock(&st->alloc_lock);
			return -EIO;
		}
		if (pr == 2)
			st->alloc_cooldown = UB_MP_ALLOC_COOLDOWN;
	}

	rte_spinlock_lock(&st->state_lock);
	if (st->local_free >= n) {
		got = ub_mp_fill_local(st, obj_table, n);
		trim = st->local_free > st->trim_high &&
		       st->nb_empty_blocks != 0;
		rte_spinlock_unlock(&st->state_lock);
		rte_spinlock_unlock(&st->alloc_lock);
		if (trim)
			ub_mp_trim(st);
		return got == n ? 0 : -EIO;
	}
	if (st->alloc_outstanding) {
		st->alloc_stats.wait_misses++;
		rte_spinlock_unlock(&st->state_lock);
		rte_spinlock_unlock(&st->alloc_lock);
		return -ENOENT;
	}
	if (st->alloc_cooldown != 0) {
		st->alloc_cooldown--;
		st->alloc_stats.cooldown_misses++;
		rte_spinlock_unlock(&st->state_lock);
		rte_spinlock_unlock(&st->alloc_lock);
		return -ENOENT;
	}
	need = n - st->local_free;
	if (st->supply_active && st->supply_high > st->local_free &&
	    st->supply_high - st->local_free > need)
		need = st->supply_high - st->local_free;
	rte_spinlock_unlock(&st->state_lock);
	int rc = ub_mp_request_alloc(st, need);
	rte_spinlock_unlock(&st->alloc_lock);
	return rc != 0 ? rc : -ENOENT;
}

int
rte_ub_mempool_supply_configure(struct rte_mempool *mp,
		const struct rte_ub_mempool_supply_cfg *cfg)
{
	struct ub_mp_state *st;
	if (mp == NULL || mp->pool_data == NULL || cfg == NULL ||
	    (cfg->high != 0 && (cfg->low >= cfg->high || cfg->high > mp->size)) ||
	    (cfg->high == 0 && cfg->low != 0))
		return -EINVAL;
	st = mp->pool_data;
	rte_spinlock_lock(&st->alloc_lock);
	if (st->alloc_outstanding) {
		rte_spinlock_unlock(&st->alloc_lock);
		return -EBUSY;
	}
	st->supply_low = cfg->low;
	st->supply_high = cfg->high;
	st->supply_refilling = cfg->high != 0;
	st->supply_active = cfg->high != 0;
	rte_spinlock_lock(&st->state_lock);
	if (st->trim_high < cfg->high)
		st->trim_high = cfg->high;
	rte_spinlock_unlock(&st->state_lock);
	rte_spinlock_unlock(&st->alloc_lock);
	return 0;
}

int
rte_ub_mempool_supply_run(struct rte_mempool *mp)
{
	struct ub_mp_state *st;
	uint32_t free_chunks, need;
	int rc;
	if (mp == NULL || mp->pool_data == NULL)
		return -EINVAL;
	st = mp->pool_data;
	if (__atomic_load_n(&st->stop, __ATOMIC_RELAXED))
		return -ESHUTDOWN;
	rte_spinlock_lock(&st->alloc_lock);
	if (st->alloc_outstanding) {
		rc = ub_mp_poll_resp(st);
		if (rc < 0) {
			rte_spinlock_unlock(&st->alloc_lock);
			return -EIO;
		}
		if (rc == 2)
			st->alloc_cooldown = UB_MP_ALLOC_COOLDOWN;
	}
	if (st->alloc_outstanding) {
		rte_spinlock_unlock(&st->alloc_lock);
		return 1;
	}
	rte_spinlock_lock(&st->state_lock);
	free_chunks = st->local_free;
	rte_spinlock_unlock(&st->state_lock);
	if (!st->supply_active || st->supply_high == 0) {
		rte_spinlock_unlock(&st->alloc_lock);
		return 0;
	}
	if (free_chunks <= st->supply_low)
		st->supply_refilling = 1;
	if (free_chunks >= st->supply_high)
		st->supply_refilling = 0;
	if (!st->supply_refilling) {
		rte_spinlock_unlock(&st->alloc_lock);
		return 0;
	}
	if (st->alloc_cooldown != 0) {
		st->alloc_cooldown--;
		rte_spinlock_unlock(&st->alloc_lock);
		return 1;
	}
	need = st->supply_high - free_chunks;
	rc = ub_mp_request_alloc(st, need);
	rte_spinlock_unlock(&st->alloc_lock);
	/* Congestion is measured, not a reason to stop capture. A subsequent
	 * service call retries; packet gets remain strictly non-blocking. */
	return rc == -ESHUTDOWN ? rc : rc != 0 ? 0 : 1;
}

/* One internal snapshot path for the existing public getters. The caller
 * requests only the required sections; ordinary allocator stats still need
 * only state_lock. No shared layout or exported API is added. */
static int
ub_mp_read_stats(struct rte_mempool *mp, struct rte_ub_mempool_stats *base,
		 struct rte_ub_mempool_supply_stats *supply,
		 struct rte_ub_mempool_reclaim_stats *reclaim)
{
	if (mp == NULL || mp->pool_data == NULL)
		return -EINVAL;
	struct ub_mp_state *st = mp->pool_data;
	bool control = supply != NULL || reclaim != NULL;
	if (control)
		rte_spinlock_lock(&st->alloc_lock);
	rte_spinlock_lock(&st->state_lock);
	if (base != NULL) {
		*base = (struct rte_ub_mempool_stats){
			.local_free = st->local_free, .nb_active = st->nb_active,
			.nb_free_blocks = st->nb_free_blocks,
			.nb_empty_blocks = st->nb_empty_blocks, .trim_high = st->trim_high,
		};
	}
	if (supply != NULL) {
		*supply = st->alloc_stats;
		supply->low = st->supply_low;
		supply->high = st->supply_high;
		supply->cache_size = mp->cache_size;
		supply->outstanding = st->alloc_outstanding;
		supply->refilling = st->supply_refilling;
		supply->timer_hz = rte_get_timer_hz();
		supply->pending_cycles = st->alloc_outstanding ?
			rte_get_timer_cycles() - st->alloc_started : 0;
		supply->local_free = st->local_free;
	}
	if (reclaim != NULL) {
		*reclaim = (struct rte_ub_mempool_reclaim_stats){
			.supply_active = st->supply_active, .local_free = st->local_free,
			.active_blocks = st->nb_active, .empty_blocks = st->nb_empty_blocks,
			.returning_blocks = st->returning_blocks,
			.outstanding = st->alloc_outstanding, .sb_chunks = st->sb,
			.unreclaimable_blocks = st->nb_active - st->nb_empty_blocks,
			.submitted_blocks = st->reclaim_submitted,
			.failed_blocks = st->reclaim_failed,
		};
	}
	rte_spinlock_unlock(&st->state_lock);
	if (control)
		rte_spinlock_unlock(&st->alloc_lock);
	return 0;
}

int
rte_ub_mempool_supply_get_stats(struct rte_mempool *mp,
		struct rte_ub_mempool_supply_stats *stats)
{
	return stats == NULL ? -EINVAL : ub_mp_read_stats(mp, NULL, stats, NULL);
}

int
rte_ub_mempool_supply_set_active(struct rte_mempool *mp, int active)
{
	struct ub_mp_state *st;
	if (mp == NULL || mp->pool_data == NULL || (active != 0 && active != 1))
		return -EINVAL;
	st = mp->pool_data;
	if (__atomic_load_n(&st->stop, __ATOMIC_RELAXED))
		return -ESHUTDOWN;
	rte_spinlock_lock(&st->alloc_lock);
	if (active && st->supply_high == 0) {
		rte_spinlock_unlock(&st->alloc_lock);
		return -EINVAL;
	}
	if (st->supply_active != (uint32_t)active) {
		st->supply_active = active;
		st->supply_refilling = active;
	}
	/* In particular, do not clear outstanding_seq or discard its response. */
	rte_spinlock_unlock(&st->alloc_lock);
	return 0;
}

struct ub_mp_free_prep {
	uint8_t owner;
	uint32_t block_id;
	uint32_t chunk;
	uint64_t bit;
};

struct ub_mp_free_block {
	uint8_t owner;
	uint32_t block_id;
	uint32_t first_chunk;
};

/* Return the provider index whose chunk area contains obj, or -1.  The
 * provider ranges are immutable after init and disjoint, so this is plain
 * pointer arithmetic: the free path does not need to read the (possibly
 * remote, non-cacheable) ownership header. */
static int
ub_mp_obj_owner(const struct ub_mp_state *st, const void *obj)
{
	uintptr_t p = (uintptr_t)obj - UB_DSM_CHUNK_HDR_SIZE;

	for (uint32_t i = 0; i < st->nb_providers; i++) {
		const struct ub_mp_ep *ep = &st->eps[i];
		uintptr_t start = (uintptr_t)ep->shm_base + ep->chunk_base;
		uint64_t span = (uint64_t)ep->chunk_count * ep->chunk_stride;

		if (p >= start && (uint64_t)(p - start) < span)
			return (int)i;
	}
	return -1;
}

/* Derive one object's block geometry from the provider ranges.  This runs
 * before state_lock and performs no remote memory access. */
static int
ub_mp_free_prepare(struct ub_mp_state *st, void *obj,
		   struct ub_mp_free_prep *prep)
{
	uintptr_t start;
	uint64_t off;
	uint32_t stride, chunk;
	int owner;

	owner = ub_mp_obj_owner(st, obj);
	if (owner < 0) {
		UB_MP_LOG(ERR, "free with unknown object %p", obj);
		return -EINVAL;
	}
	start = (uintptr_t)st->eps[owner].shm_base +
		st->eps[owner].chunk_base;
	off = (uintptr_t)obj - UB_DSM_CHUNK_HDR_SIZE - start;
	stride = st->eps[owner].chunk_stride;
	if (stride == 0 || off % stride != 0) {
		UB_MP_LOG(ERR, "free with bad offset %" PRIu64, off);
		return -EINVAL;
	}
	chunk = (uint32_t)(off / stride);
	if (chunk >= st->eps[owner].chunk_count) {
		UB_MP_LOG(ERR, "free chunk %u out of range (owner %d)", chunk,
			  owner);
		return -EINVAL;
	}
	prep->owner = (uint8_t)owner;
	prep->block_id = st->eps[owner].block_base + chunk / st->sb;
	prep->chunk = chunk;
	prep->bit = 1ULL << (chunk % st->sb);
	return 0;
}

/* Free one prepared chunk.  state_lock must be held.  The free path never
 * communicates with the master: a fully free block joins empty_ids and is
 * trimmed later from the allocation path.  Returns 0 on success, -1 on an
 * invalid/double free. */
static int
ub_mp_free_locked(struct ub_mp_state *st,
		  const struct ub_mp_free_prep *prep)
{
	struct ub_mp_desc *d = &st->descs[prep->block_id];
	bool was_full;

	if (!d->active || d->returning || (d->bitmap & prep->bit) == 0)
		return -1;
	was_full = d->bitmap == ub_mp_mask(st);
	d->bitmap &= ~prep->bit;
	st->local_free++;

	if (d->bitmap != 0) {
		if (was_full)
			ub_mp_free_add(st, prep->block_id);
		return 0;
	}

	/* The block is fully free.  Keep it local; ub_mp_trim() decides
	 * later, from the allocation path, when the local free pool is
	 * large enough to return whole blocks to the master. */
	ub_mp_free_remove(st, prep->block_id);
	ub_mp_empty_add(st, prep->block_id);
	return 0;
}

static int
ub_mp_send_free(struct ub_mp_state *st, uint8_t owner, uint32_t first_chunk)
{
	struct ub_mp_ctrl_msg msg;

	memset(&msg, 0, sizeof(msg));
	msg.op = UB_MEM_OP_FREE;
	msg.count = 1;
	msg.u.free.block.owner = owner;
	msg.u.free.block.chunk_index = first_chunk;
	return ub_mp_send_req(st, &msg, 1);
}

/* Return whole empty blocks while preserving keep free chunks. Called by
 * legacy allocation-side trimming and the explicit control-plane reclaimer;
 * the packet free path never sends control messages. */
static int
ub_mp_reclaim(struct ub_mp_state *st, uint32_t keep, uint32_t limit)
{
	struct ub_mp_free_block blocks[RTE_UB_MEMPOOL_RECLAIM_MAX_BLOCKS];
	bool sent[RTE_UB_MEMPOOL_RECLAIM_MAX_BLOCKS];
	unsigned n = 0, submitted = 0;

	/* An ALLOC response can reinsert a block after the master handled FREE.
	 * One reclaimer prevents a second FREE of that new generation racing
	 * the first reclaimer's local commit (returning alone is not an ABA guard). */
	if (!rte_spinlock_trylock(&st->reclaim_lock))
		return 0;

	rte_spinlock_lock(&st->state_lock);
	while ((uint64_t)st->local_free >= (uint64_t)keep + st->sb &&
	       st->nb_empty_blocks != 0 && n < limit) {
		uint32_t block_id = st->empty_ids[--st->nb_empty_blocks];
		struct ub_mp_desc *d = &st->descs[block_id];

		if (unlikely(!d->active || d->returning || d->bitmap != 0))
			continue;
		d->returning = 1;
		ub_mp_active_remove(st, block_id);
		st->local_free -= st->sb;
		st->returning_blocks++;
		blocks[n].owner = d->owner;
		blocks[n].block_id = block_id;
		blocks[n].first_chunk = d->first_chunk;
		n++;
	}
	rte_spinlock_unlock(&st->state_lock);

	for (unsigned i = 0; i < n; i++)
		sent[i] = (ub_mp_send_free(st, blocks[i].owner,
					   blocks[i].first_chunk) == 0);

	rte_spinlock_lock(&st->state_lock);
	for (unsigned i = 0; i < n; i++) {
		struct ub_mp_desc *d = &st->descs[blocks[i].block_id];
		st->returning_blocks--;
		if (sent[i]) {
			st->reclaim_submitted++;
			submitted++;
		} else {
			st->reclaim_failed++;
		}

		/* A concurrent ALLOC response may have reinserted the
		 * block after the master processed our FREE. */
		if (!d->returning)
			continue;
		if (sent[i]) {
			d->active = 0;
			d->returning = 0;
		} else {
			d->returning = 0;
			ub_mp_active_add(st, blocks[i].block_id);
			ub_mp_empty_add(st, blocks[i].block_id);
			st->local_free += st->sb;
		}
	}
	rte_spinlock_unlock(&st->state_lock);
	rte_spinlock_unlock(&st->reclaim_lock);
	return (int)submitted;
}

static void
ub_mp_trim(struct ub_mp_state *st)
{
	(void)ub_mp_reclaim(st, st->trim_high, UB_MP_TRIM_BURST);
}

int
rte_ub_mempool_reclaim_run(struct rte_mempool *mp,
		uint32_t keep_chunks, uint32_t max_blocks)
{
	if (mp == NULL || mp->pool_data == NULL || max_blocks == 0 ||
	    max_blocks > RTE_UB_MEMPOOL_RECLAIM_MAX_BLOCKS)
		return -EINVAL;
	struct ub_mp_state *st = mp->pool_data;
	if (__atomic_load_n(&st->stop, __ATOMIC_RELAXED))
		return -ESHUTDOWN;
	return ub_mp_reclaim(st, keep_chunks, max_blocks);
}

int
rte_ub_mempool_reclaim_get_stats(struct rte_mempool *mp,
		struct rte_ub_mempool_reclaim_stats *stats)
{
	return stats == NULL ? -EINVAL : ub_mp_read_stats(mp, NULL, NULL, stats);
}

static int
ub_mp_enqueue(struct rte_mempool *mp, void *const *obj_table, unsigned n)
{
	struct ub_mp_state *st = mp->pool_data;
	struct ub_mp_free_prep prep[UB_MP_FREE_BURST];
	unsigned i = 0;

	if (st == NULL)
		return -EINVAL;

	while (i < n) {
		unsigned cnt = n - i;
		unsigned nprep = 0, nbad = 0;
		uint8_t bad_owner = 0;
		uint32_t bad_chunk = 0;

		if (cnt > UB_MP_FREE_BURST)
			cnt = UB_MP_FREE_BURST;

		for (unsigned j = 0; j < cnt; j++)
			if (ub_mp_free_prepare(st, obj_table[i + j],
					       &prep[nprep]) == 0)
				nprep++;

		/* One lock for the whole burst's bitmap/list updates.
		 * No control message is generated here. */
		rte_spinlock_lock(&st->state_lock);
		for (unsigned j = 0; j < nprep; j++) {
			if (ub_mp_free_locked(st, &prep[j]) < 0) {
				if (nbad++ == 0) {
					bad_owner = prep[j].owner;
					bad_chunk = prep[j].chunk;
				}
			}
		}
		rte_spinlock_unlock(&st->state_lock);

		if (nbad != 0)
			UB_MP_LOG(WARNING, "%u invalid/double free object(s), "
				  "first owner=%u chunk=%u", nbad, bad_owner,
				  bad_chunk);
		i += cnt;
	}
	return 0;
}

static unsigned
ub_mp_get_count(const struct rte_mempool *mp)
{
	struct ub_mp_state *st = mp->pool_data;
	unsigned n;

	if (st == NULL)
		return 0;
	rte_spinlock_lock(&st->state_lock);
	n = st->local_free;
	rte_spinlock_unlock(&st->state_lock);
	return n;
}

static int
ub_mp_cache_eps(struct ub_mp_state *st, uint32_t elt_size)
{
	struct ub_dsm_metadata *self = rte_ub_dsm_meta(st->h);
	uint32_t nb_providers, sb, block_base = 0;
	uint64_t total_chunks = 0;

	if (self == NULL || !self->is_provider || self->nb_users != 0 ||
	    self->nb_endpoints != self->nb_providers ||
	    self->nb_providers == 0)
		return -EINVAL;
	nb_providers = self->nb_providers;
	sb = UB_SB_CHUNKS;
	if (sb < 2 || sb > 64 || !rte_is_power_of_2(sb)) {
		UB_MP_LOG(ERR, "invalid compiled UB_SB_CHUNKS %u", sb);
		return -EINVAL;
	}

	st->nb_providers = nb_providers;
	st->my_index = self->endpoint_index;
	st->master_index = nb_providers - 1;
	st->sb = sb;
	st->is_master = st->my_index == st->master_index;

	st->eps = rte_zmalloc_socket("ub_mp_eps",
		(size_t)nb_providers * sizeof(*st->eps), RTE_CACHE_LINE_SIZE,
		st->mp->socket_id);
	if (st->eps == NULL)
		return -ENOMEM;

	for (uint32_t i = 0; i < nb_providers; i++) {
		struct ub_dsm_metadata *pm;
		void *shm;

		if (i == st->my_index) {
			pm = self;
			shm = rte_ub_dsm_get_self_shm(st->h);
		} else {
			struct rte_ub_dsm_endpoint ep;

			if (rte_ub_dsm_get_endpoint(st->h, i, &ep) < 0) {
				UB_MP_LOG(ERR, "no endpoint %u", i);
				return -EINVAL;
			}
			shm = ep.shm_base;
			pm = shm;
		}
		if (pm == NULL || !pm->is_provider || pm->chunk_count == 0 ||
		    pm->chunk_elt_size != elt_size ||
		    pm->chunk_stride != ub_mp_chunk_stride(elt_size) ||
		    pm->chunk_count % sb != 0 || pm->chunk_count < sb) {
			UB_MP_LOG(ERR, "endpoint %u bad chunk geometry "
				  "(chunks=%u elt=%u/%u stride=%u/%u sb=%u)",
				  i, pm ? pm->chunk_count : 0,
				  pm ? pm->chunk_elt_size : 0, elt_size,
				  pm ? pm->chunk_stride : 0,
				  ub_mp_chunk_stride(elt_size), sb);
			return -EINVAL;
		}
		st->eps[i].shm_base = shm;
		st->eps[i].chunk_base = pm->chunk_base;
		st->eps[i].chunk_count = pm->chunk_count;
		st->eps[i].chunk_stride = pm->chunk_stride;
		st->eps[i].block_base = block_base;
		/* Same "same physical node" test as ub_ring: the hostname
		 * written into the metadata by ub_dsm.  Cache it so the data
		 * path never compares strings. */
		st->eps[i].local =
			strcmp(pm->node_name, self->node_name) == 0;
		block_base += pm->chunk_count / sb;
		total_chunks += pm->chunk_count;
	}
	if (total_chunks == 0 || total_chunks > UINT32_MAX) {
		UB_MP_LOG(ERR, "total chunks %" PRIu64 " out of range",
			  total_chunks);
		return -EINVAL;
	}
	st->total_blocks = block_base;
	if (block_base == 0 || block_base != total_chunks / sb) {
		UB_MP_LOG(ERR, "block count mismatch %u/%" PRIu64,
			  block_base, total_chunks / sb);
		return -EINVAL;
	}
	st->trim_high = (uint32_t)(total_chunks * UB_MP_TRIM_HIGH_NUM /
				   UB_MP_TRIM_HIGH_DEN);
	if (st->trim_high == 0)
		st->trim_high = sb;

	st->descs = rte_zmalloc_socket("ub_mp_descs",
		(size_t)block_base * sizeof(*st->descs), RTE_CACHE_LINE_SIZE,
		st->mp->socket_id);
	st->active_ids = rte_malloc_socket("ub_mp_active",
		(size_t)block_base * sizeof(*st->active_ids), RTE_CACHE_LINE_SIZE,
		st->mp->socket_id);
	st->free_ids = rte_malloc_socket("ub_mp_free_ids",
		(size_t)block_base * sizeof(*st->free_ids), RTE_CACHE_LINE_SIZE,
		st->mp->socket_id);
	st->empty_ids = rte_malloc_socket("ub_mp_empty_ids",
		(size_t)block_base * sizeof(*st->empty_ids), RTE_CACHE_LINE_SIZE,
		st->mp->socket_id);
	if (st->descs == NULL || st->active_ids == NULL ||
	    st->free_ids == NULL || st->empty_ids == NULL)
		return -ENOMEM;

	st->req_to_master = st->is_master ?
		rte_ub_dsm_request_ring_from(st->h, st->my_index) :
		rte_ub_dsm_request_ring_to(st->h, st->master_index);
	st->resp_from_master =
		rte_ub_dsm_response_ring_from(st->h, st->master_index);
	if (st->req_to_master == NULL || st->resp_from_master == NULL) {
		UB_MP_LOG(ERR, "master control rings not available");
		return -EINVAL;
	}
	return 0;
}

static void
ub_mp_write_headers(struct ub_mp_state *st)
{
	for (uint32_t p = 0; p < st->nb_providers; p++) {
		const struct ub_mp_ep *ep = &st->eps[p];

		for (uint32_t i = 0; i < ep->chunk_count; i++) {
			struct ub_mp_buf_hdr *hdr = (struct ub_mp_buf_hdr *)
				((char *)ep->shm_base + ep->chunk_base +
				 (uint64_t)i * ep->chunk_stride);
			uint64_t off = (uint64_t)i * ep->chunk_stride;

			hdr->node_index = p;
			hdr->offset = off;
		}
	}
	/* Publish the ownership words before the free list can hand out
	 * any block; the control-ring response is the cross-node signal. */
	rte_io_wmb();
}

static int
ub_mp_master_init(struct ub_mp_state *st)
{
	struct ub_mp_master *m;
	uint32_t base = 0;

	m = rte_zmalloc_socket("ub_mp_master", sizeof(*m),
		RTE_CACHE_LINE_SIZE, st->mp->socket_id);
	if (m == NULL)
		return -ENOMEM;
	m->blocks = rte_zmalloc_socket("ub_mp_blocks",
		(size_t)st->total_blocks * sizeof(*m->blocks),
		RTE_CACHE_LINE_SIZE, st->mp->socket_id);
	m->provs = rte_zmalloc_socket("ub_mp_provs",
		(size_t)st->nb_providers * sizeof(*m->provs),
		RTE_CACHE_LINE_SIZE, st->mp->socket_id);
	if (m->blocks == NULL || m->provs == NULL) {
		rte_free(m->blocks);
		rte_free(m->provs);
		rte_free(m);
		return -ENOMEM;
	}
	for (uint32_t p = 0; p < st->nb_providers; p++) {
		uint32_t count = st->eps[p].chunk_count / st->sb;

		m->provs[p].base = base;
		m->provs[p].count = count;
		m->provs[p].cursor = 0;
		m->provs[p].free_count = count;
		for (uint32_t j = 0; j < count; j++) {
			m->blocks[base + j].allocated = 0;
			m->blocks[base + j].first_chunk = j * st->sb;
		}
		base += count;
		m->total_free += count;
	}
	st->master = m;
	return 0;
}

static int
ub_mp_ops_alloc(struct rte_mempool *mp)
{
	struct ub_mp_init *init = mp->pool_config;
	struct ub_mp_state *st;
	int rc;

	if (init == NULL)
		return -EINVAL;
	st = rte_zmalloc_socket("ub_mp_state", sizeof(*st),
		RTE_CACHE_LINE_SIZE, mp->socket_id);
	if (st == NULL)
		return -ENOMEM;
	st->mp = mp;
	st->h = init->h;
	st->init = init;
	rte_spinlock_init(&st->state_lock);
	rte_spinlock_init(&st->req_lock);
	rte_spinlock_init(&st->alloc_lock);
	rte_spinlock_init(&st->reclaim_lock);

	rc = ub_mp_cache_eps(st, init->elt_size);
	if (rc != 0)
		goto fail;
	if (st->is_master) {
		ub_mp_write_headers(st);
		rc = ub_mp_master_init(st);
		if (rc != 0)
			goto fail;
	}
	mp->pool_data = st;
	mp->pool_config = NULL;
	return 0;
fail:
	rte_free(st->active_ids);
	rte_free(st->free_ids);
	rte_free(st->empty_ids);
	rte_free(st->descs);
	rte_free(st->eps);
	rte_free(st);
	return rc;
}

static void
ub_mp_ops_free(struct rte_mempool *mp)
{
	struct ub_mp_state *st = mp->pool_data;

	if (st == NULL)
		return;
	ub_mp_observe_destroy(st->borrow_observe);
	if (st->master != NULL) {
		rte_free(st->master->blocks);
		rte_free(st->master->provs);
		rte_free(st->master);
	}
	rte_free(st->active_ids);
	rte_free(st->free_ids);
	rte_free(st->empty_ids);
	rte_free(st->descs);
	rte_free(st->eps);
	if (st->init != NULL) {
		free(st->init->name);
		rte_free(st->init);
	}
	rte_free(st);
	mp->pool_data = NULL;
}

static int
ub_mp_master_free(struct ub_mp_state *st, uint8_t owner, uint32_t chunk_index)
{
	struct ub_mp_master *m = st->master;
	struct ub_mp_block *b;
	uint32_t idx;

	if (m == NULL || owner >= st->nb_providers ||
	    chunk_index % st->sb != 0)
		return -EINVAL;
	idx = chunk_index / st->sb;
	if (idx >= m->provs[owner].count)
		return -EINVAL;
	b = &m->blocks[m->provs[owner].base + idx];
	if (!b->allocated) {
		UB_MP_LOG(WARNING, "duplicate FREE owner=%u chunk=%u",
			  owner, chunk_index);
		return -EINVAL;
	}
	b->allocated = 0;
	ub_mp_observe_return(st, owner, m->provs[owner].base + idx);
	m->provs[owner].free_count++;
	m->total_free++;
	return 0;
}

static int
ub_mp_prov_take(struct ub_mp_state *st, uint32_t p,
		struct ub_mp_ctrl_block *out)
{
	struct ub_mp_master *m = st->master;
	struct ub_mp_prov *pr = &m->provs[p];

	for (uint32_t n = 0; n < pr->count; n++) {
		uint32_t idx = pr->cursor;
		struct ub_mp_block *b;

		pr->cursor++;
		if (pr->cursor == pr->count)
			pr->cursor = 0;
		b = &m->blocks[pr->base + idx];
		if (b->allocated)
			continue;
		b->allocated = 1;
		pr->free_count--;
		m->total_free--;
		out->owner = (uint8_t)p;
		out->chunk_index = b->first_chunk;
		return 0;
	}
	return -ENOSPC;
}

static int
ub_mp_master_alloc(struct ub_mp_state *st, uint32_t requester, uint32_t k,
		   struct ub_mp_ctrl_msg *resp)
{
	struct ub_mp_master *m = st->master;
	uint32_t need = k, got = 0;

	if (m->total_free < k)
		return -ENOENT;

	/* own provider first, fill up to k */
	if (requester < st->nb_providers && m->provs[requester].free_count) {
		uint32_t take = m->provs[requester].free_count;

		if (take > need)
			take = need;
		for (uint32_t i = 0; i < take; i++) {
			if (ub_mp_prov_take(st, requester,
					    &resp->u.alloc.blocks[got]) != 0)
				goto rollback;
			got++;
			need--;
		}
	}
	while (need > 0) {
		int best = -1;
		uint32_t best_free = 0;

		for (uint32_t p = 0; p < st->nb_providers; p++) {
			uint32_t f = m->provs[p].free_count;

			if (f == 0)
				continue;
			if (best < 0 || f > best_free ||
			    (f == best_free && p < (uint32_t)best)) {
				best = (int)p;
				best_free = f;
			}
		}
		if (best < 0)
			goto rollback;
		if (ub_mp_prov_take(st, (uint32_t)best,
				    &resp->u.alloc.blocks[got]) != 0)
			goto rollback;
		got++;
		need--;
	}
	return 0;

rollback:
	for (uint32_t i = 0; i < got; i++)
		ub_mp_master_free(st, resp->u.alloc.blocks[i].owner,
				  resp->u.alloc.blocks[i].chunk_index);
	return -ENOSPC;
}

static int
ub_mp_send_resp(struct ub_mp_state *st, uint32_t peer,
		const struct ub_mp_ctrl_msg *resp)
{
	struct rte_ring *ring = peer == st->my_index ?
		rte_ub_dsm_response_ring_from(st->h, peer) :
		rte_ub_dsm_response_ring_to(st->h, peer);

	if (ring == NULL)
		return -EINVAL;
	for (;;) {
		if (rte_ring_enqueue_burst_elem(ring, resp, sizeof(*resp), 1,
						NULL) == 1)
			return 0;
		if (__atomic_load_n(&st->stop, __ATOMIC_RELAXED))
			return -ESHUTDOWN;
		rte_pause();
	}
}

static int
ub_mp_run_msg(struct ub_mp_state *st, uint32_t from,
	      const struct ub_mp_ctrl_msg *msg)
{
	if (msg->op == UB_MEM_OP_ALLOC) {
		struct ub_mp_ctrl_msg resp;
		uint32_t k = msg->count;
		int rc;

		if (k == 0 || k > 4) {
			UB_MP_LOG(ERR, "bad ALLOC count %u from %u", k, from);
			return 0;
		}
		memset(&resp, 0, sizeof(resp));
		resp.op = UB_MEM_OP_ALLOC_RESP;
		resp.seq = msg->seq;
		rc = ub_mp_master_alloc(st, from, k, &resp);
		if (rc != 0) {
			resp.status = UB_MEM_ENOMEM;
			resp.count = 0;
		} else {
			resp.status = UB_MEM_OK;
			resp.count = (uint16_t)k;
		}
		rc = ub_mp_send_resp(st, from, &resp);
		if (rc != 0) {
			if (resp.status == UB_MEM_OK) {
				for (uint32_t i = 0; i < resp.count; i++)
					ub_mp_master_free(st,
						resp.u.alloc.blocks[i].owner,
						resp.u.alloc.blocks[i].chunk_index);
			}
			return rc;
		}
		/* A grant becomes observable only after its response is delivered. */
		if (st->borrow_observe != NULL && resp.status == UB_MEM_OK)
			for (uint32_t i = 0; i < resp.count; i++)
				ub_mp_observe_grant(st, from, &resp.u.alloc.blocks[i]);
		return 0;
	}
	if (msg->op == UB_MEM_OP_FREE) {
		if (msg->count != 1 ||
		    ub_mp_master_free(st, msg->u.free.block.owner,
				      msg->u.free.block.chunk_index) != 0)
			UB_MP_LOG(WARNING, "bad FREE from %u", from);
		return 0;
	}
	UB_MP_LOG(WARNING, "unknown control op %u from %u", msg->op, from);
	return 0;
}

int
rte_ub_mempool_run(struct rte_mempool *mp)
{
	struct ub_mp_state *st;
	uint32_t total = 0;

	if (mp == NULL || mp->pool_data == NULL) {
		rte_errno = EINVAL;
		return -EINVAL;
	}
	st = mp->pool_data;
	if (!st->is_master) {
		rte_errno = EPERM;
		return -EPERM;
	}
	if (!__atomic_load_n(&st->borrow_observe_started, __ATOMIC_RELAXED))
		__atomic_store_n(&st->borrow_observe_started, 1, __ATOMIC_RELAXED);
	__atomic_store_n(&st->running, 1, __ATOMIC_RELEASE);

	for (uint32_t i = 0; i < st->nb_providers; i++) {
		struct ub_mp_ctrl_msg msgs[UB_MEM_RUN_BURST];
		struct rte_ring *req;
		unsigned n;

		if (__atomic_load_n(&st->stop, __ATOMIC_RELAXED))
			goto shutdown;
		req = rte_ub_dsm_request_ring_from(st->h, i);
		if (req == NULL)
			continue;
		n = rte_ring_dequeue_burst_elem(req, msgs, sizeof(msgs[0]),
						UB_MEM_RUN_BURST, NULL);
		for (unsigned j = 0; j < n; j++) {
			if (ub_mp_run_msg(st, i, &msgs[j]) != 0)
				goto shutdown;
			total++;
		}
	}
	__atomic_store_n(&st->running, 0, __ATOMIC_RELEASE);
	return (int)total;

shutdown:
	__atomic_store_n(&st->running, 0, __ATOMIC_RELEASE);
	return -ESHUTDOWN;
}

void
rte_ub_mempool_stop(struct rte_mempool *mp)
{
	struct ub_mp_state *st;

	if (mp == NULL)
		return;
	st = mp->pool_data;
	if (st == NULL)
		return;
	__atomic_store_n(&st->stop, 1, __ATOMIC_RELEASE);
}

int
rte_ub_mempool_is_master(struct rte_mempool *mp)
{
	struct ub_mp_state *st;

	if (mp == NULL || mp->pool_data == NULL)
		return 0;
	st = mp->pool_data;
	return st->is_master ? 1 : 0;
}

uint32_t
rte_ub_mempool_get_endpoint_index(struct rte_mempool *mp)
{
	struct ub_mp_state *st;

	if (mp == NULL || mp->pool_data == NULL) {
		rte_errno = EINVAL;
		return UINT32_MAX;
	}
	st = mp->pool_data;
	return st->my_index;
}

uint32_t
rte_ub_mempool_get_nb_endpoints(struct rte_mempool *mp)
{
	struct ub_mp_state *st;

	if (mp == NULL || mp->pool_data == NULL) {
		rte_errno = EINVAL;
		return 0;
	}
	st = mp->pool_data;
	return st->nb_providers;
}

int
rte_ub_mempool_obj_is_local(struct rte_mempool *mp, const void *obj)
{
	struct ub_mp_state *st;
	int owner;

	if (mp == NULL || mp->pool_data == NULL || obj == NULL) {
		rte_errno = EINVAL;
		return 0;
	}
	st = mp->pool_data;
	owner = ub_mp_obj_owner(st, obj);
	return owner >= 0 ? st->eps[owner].local : 0;
}

int
rte_ub_mempool_obj_chunk(struct rte_mempool *mp, const void *obj,
			 uint8_t *owner, uint32_t *chunk)
{
	struct ub_mp_state *st;
	uintptr_t start;
	uint64_t off;
	uint32_t stride;
	int o;

	if (mp == NULL || mp->pool_data == NULL || obj == NULL ||
	    owner == NULL || chunk == NULL) {
		rte_errno = EINVAL;
		return -EINVAL;
	}
	st = mp->pool_data;
	o = ub_mp_obj_owner(st, obj);
	if (o < 0)
		return -1;
	start = (uintptr_t)st->eps[o].shm_base + st->eps[o].chunk_base;
	off = (uintptr_t)obj - UB_DSM_CHUNK_HDR_SIZE - start;
	stride = st->eps[o].chunk_stride;
	if (stride == 0 || off % stride != 0)
		return -1;
	*owner = (uint8_t)o;
	*chunk = (uint32_t)(off / stride);
	return 0;
}

void *
rte_ub_mempool_chunk_obj(struct rte_mempool *mp, uint8_t owner, uint32_t chunk)
{
	struct ub_mp_state *st;

	if (mp == NULL || mp->pool_data == NULL) {
		rte_errno = EINVAL;
		return NULL;
	}
	st = mp->pool_data;
	if (owner >= st->nb_providers ||
	    chunk >= st->eps[owner].chunk_count) {
		rte_errno = EINVAL;
		return NULL;
	}
	return ub_mp_chunk_ptr(st, owner, chunk);
}

int
rte_ub_mempool_owner_is_local(struct rte_mempool *mp, uint8_t owner)
{
	struct ub_mp_state *st;

	if (mp == NULL || mp->pool_data == NULL) {
		rte_errno = EINVAL;
		return 0;
	}
	st = mp->pool_data;
	if (owner >= st->nb_providers) {
		rte_errno = EINVAL;
		return 0;
	}
	return st->eps[owner].local != 0;
}

int
rte_ub_mempool_get_stats(struct rte_mempool *mp,
			 struct rte_ub_mempool_stats *stats)
{
	int rc = stats == NULL ? -EINVAL : ub_mp_read_stats(mp, stats, NULL, NULL);
	if (rc)
		rte_errno = EINVAL;
	return rc;
}

static uint32_t
ub_mp_elt_size(const struct rte_ub_mempool_cfg *cfg)
{
	uint32_t elt;

	if (cfg == NULL || cfg->data_room == 0 ||
	    (cfg->priv_size % RTE_MBUF_PRIV_ALIGN) != 0)
		return 0;
	elt = (uint32_t)sizeof(struct rte_mbuf) + cfg->priv_size +
	      cfg->data_room;
	if (elt < cfg->data_room) /* overflow */
		return 0;
	return elt;
}

static int
ub_mp_validate_topology(struct rte_ub_dsm_handle *h, uint32_t elt_size,
			uint32_t *out_chunks)
{
	struct ub_dsm_metadata *self = rte_ub_dsm_meta(h);
	uint64_t chunks = 0;

	if (self == NULL || !self->is_provider || self->nb_users != 0 ||
	    self->nb_endpoints != self->nb_providers ||
	    self->nb_providers == 0)
		return -EINVAL;
	for (uint32_t i = 0; i < self->nb_providers; i++) {
		struct ub_dsm_metadata *pm;
		struct rte_ub_dsm_endpoint ep;

		if (i == self->endpoint_index) {
			pm = self;
		} else {
			if (rte_ub_dsm_get_endpoint(h, i, &ep) < 0)
				return -EINVAL;
			pm = ep.shm_base;
		}
		if (pm == NULL || !pm->is_provider ||
		    pm->chunk_elt_size != elt_size ||
		    pm->chunk_count % UB_SB_CHUNKS != 0 ||
		    pm->chunk_count < UB_SB_CHUNKS)
			return -EINVAL;
		chunks += pm->chunk_count;
		if (chunks > UINT32_MAX)
			return -EINVAL;
	}
	*out_chunks = (uint32_t)chunks;
	return chunks == 0 ? -EINVAL : 0;
}

static uint32_t
ub_mp_effective_cache(uint32_t requested)
{
	return requested == UB_MEM_CACHE_DISABLED ? 0 :
		(requested != 0 ? requested : UB_MEM_CACHE_SIZE);
}

static struct rte_mempool *
ub_mp_create(struct rte_ub_dsm_handle *h,
	     const struct rte_ub_mempool_cfg *cfg, uint32_t elt_size)
{
	struct rte_mempool *mp;
	struct ub_mp_init *init;
	struct rte_pktmbuf_pool_private mbp;
	char name[RTE_MEMPOOL_NAMESIZE];
	uint32_t n;
	uint32_t cache_size;
	int rc;

	if (h == NULL || cfg == NULL) {
		rte_errno = EINVAL;
		return NULL;
	}
	rc = ub_mp_validate_topology(h, elt_size, &n);
	if (rc != 0) {
		UB_MP_LOG(ERR, "topology/geometry validation failed");
		rte_errno = EINVAL;
		return NULL;
	}
	cache_size = ub_mp_effective_cache(cfg->cache_size);
	if (cache_size > RTE_MEMPOOL_CACHE_MAX_SIZE ||
	    (cache_size * 3) / 2 > n) {
		UB_MP_LOG(ERR, "cache_size %u invalid for n=%u",
			  cache_size, n);
		rte_errno = EINVAL;
		return NULL;
	}
	if (cfg->name != NULL)
		snprintf(name, sizeof(name), "%s", cfg->name);
	else
		snprintf(name, sizeof(name), "ub_mp_%u",
			 rte_ub_dsm_meta(h)->endpoint_index);

	init = rte_zmalloc("ub_mp_init", sizeof(*init), 0);
	if (init == NULL) {
		rte_errno = ENOMEM;
		return NULL;
	}
	init->cfg = *cfg;
	/* The transport copies its topology strings during provider init;
	 * do not keep application pointers alive in the pool state. */
	init->cfg.provider_nodes = NULL;
	init->cfg.region = NULL;
	init->cfg.shm_prefix = NULL;
	init->h = h;
	init->elt_size = elt_size;
	init->name = strdup(name);
	if (init->name == NULL) {
		rte_free(init);
		rte_errno = ENOMEM;
		return NULL;
	}
	init->cfg.name = init->name;

	mp = rte_mempool_create_empty(name, n, elt_size, cache_size,
		sizeof(struct rte_pktmbuf_pool_private), cfg->socket_id, 0);
	if (mp == NULL) {
		free(init->name);
		rte_free(init);
		return NULL;
	}
	rc = rte_mempool_set_ops_byname(mp, "ub_mempool", init);
	if (rc != 0) {
		rte_mempool_free(mp);
		free(init->name);
		rte_free(init);
		rte_errno = -rc;
		return NULL;
	}
	memset(&mbp, 0, sizeof(mbp));
	mbp.mbuf_priv_size = cfg->priv_size;
	mbp.mbuf_data_room_size = cfg->data_room;
	rte_pktmbuf_pool_init(mp, &mbp);

	rc = ub_mp_ops_alloc(mp);
	if (rc != 0) {
		mp->pool_config = NULL;
		rte_mempool_free(mp);
		free(init->name);
		rte_free(init);
		rte_errno = -rc;
		return NULL;
	}
	mp->flags |= MEMPOOL_F_POOL_CREATED;
	return mp;
}

struct rte_mempool *
rte_ub_mempool_create(const struct rte_ub_mempool_cfg *cfg)
{
	struct rte_ub_dsm_provider_cfg pc;
	struct rte_ub_dsm_handle *h;
	struct rte_mempool *mp;
	uint32_t elt_size;

	if (cfg == NULL || cfg->provider_nodes == NULL ||
	    cfg->nb_providers == 0 ||
	    cfg->nb_providers > UB_MEM_MAX_ENDPOINTS ||
	    cfg->region == NULL || cfg->shm_prefix == NULL ||
	    cfg->nb_chunks < UB_SB_CHUNKS ||
	    (cfg->nb_chunks % UB_SB_CHUNKS) != 0 ||
	    !rte_is_power_of_2(cfg->nb_chunks)) {
		rte_errno = EINVAL;
		return NULL;
	}
	elt_size = ub_mp_elt_size(cfg);
	if (elt_size == 0) {
		rte_errno = EINVAL;
		return NULL;
	}

	memset(&pc, 0, sizeof(pc));
	pc.common.provider_nodes = cfg->provider_nodes;
	pc.common.nb_providers = cfg->nb_providers;
	pc.common.user_nodes = NULL;
	pc.common.nb_users = 0;
	pc.common.region = cfg->region;
	pc.common.shm_prefix = cfg->shm_prefix;
	pc.common.rx_ring_count = 0;
	pc.common.req_ring_esize = sizeof(struct ub_mp_ctrl_msg);
	pc.common.req_ring_depth = UB_MP_REQ_RING_DEPTH;
	pc.common.resp_ring_esize = sizeof(struct ub_mp_ctrl_msg);
	pc.common.resp_ring_depth = UB_MP_RESP_RING_DEPTH;
	pc.common.priv_size = 0;
	pc.socket_id = (uint32_t)cfg->socket_id;
	pc.numa_id = cfg->numa_id;
	pc.chunk_elt_size = elt_size;
	pc.nb_chunks = cfg->nb_chunks;

	h = rte_ub_dsm_provider_init(&pc);
	if (h == NULL)
		return NULL;
	rte_ub_dsm_set_data_ready(h);
	if (rte_ub_dsm_wait_all_data_ready(h) != 0) {
		UB_MP_LOG(ERR, "shared-memory handshake timed out");
		rte_ub_dsm_fini(h);
		rte_errno = ETIMEDOUT;
		return NULL;
	}
	mp = ub_mp_create(h, cfg, elt_size);
	if (mp == NULL)
		rte_ub_dsm_fini(h);
	return mp;
}

static void
ub_mp_fini_drain(struct ub_mp_state *st)
{
	struct ub_mp_ctrl_msg msgs[UB_MEM_RUN_BURST];

	for (uint32_t i = 0; i < st->nb_providers; i++) {
		struct rte_ring *req = rte_ub_dsm_request_ring_from(st->h, i);
		unsigned n;

		if (req == NULL)
			continue;
		while ((n = rte_ring_dequeue_burst_elem(req, msgs,
				sizeof(msgs[0]), UB_MEM_RUN_BURST, NULL)) > 0) {
			for (unsigned j = 0; j < n; j++) {
				if (msgs[j].op == UB_MEM_OP_FREE) {
					ub_mp_master_free(st,
						msgs[j].u.free.block.owner,
						msgs[j].u.free.block.chunk_index);
				} else {
					UB_MP_LOG(WARNING, "drop op %u from %u "
						  "at fini", msgs[j].op, i);
				}
			}
		}
	}
}

int
rte_ub_mempool_fini(struct rte_mempool *mp)
{
	struct rte_ub_dsm_handle *h;
	struct ub_mp_state *st;
	uint32_t leaked = 0;

	if (mp == NULL || mp->pool_data == NULL) {
		rte_errno = EINVAL;
		return -EINVAL;
	}
	st = mp->pool_data;
	h = st->h;

	/* Flush all per-lcore caches while the master can still process
	 * the FREE messages this may generate. */
	for (unsigned l = 0; l < RTE_MAX_LCORE; l++) {
		struct rte_mempool_cache *cache =
			rte_mempool_default_cache(mp, l);

		if (cache != NULL)
			rte_mempool_cache_flush(cache, mp);
	}

	/* A TX may have returned -ENOENT with an ALLOC response still
	 * outstanding.  Drain it now (while the master can still answer)
	 * so granted blocks are not lost and are returned by the loop
	 * below. */
	for (unsigned i = 0; i < 100 && st->alloc_outstanding; i++) {
		rte_spinlock_lock(&st->alloc_lock);
		if (ub_mp_poll_resp(st) != 0) {
			rte_spinlock_unlock(&st->alloc_lock);
			break;
		}
		rte_spinlock_unlock(&st->alloc_lock);
		rte_delay_us_sleep(1000);
	}
	if (st->alloc_outstanding)
		UB_MP_LOG(WARNING, "outstanding ALLOC at fini (seq=%u)",
			  st->outstanding_seq);

	if (st->is_master) {
		__atomic_store_n(&st->stop, 1, __ATOMIC_RELEASE);
		while (__atomic_load_n(&st->running, __ATOMIC_ACQUIRE))
			rte_pause();
		/* The master's own cache flush (and any slave FREE that
		 * arrived late) is processed here after run() has stopped. */
		ub_mp_fini_drain(st);
	}

	for (uint32_t i = 0; i < st->nb_active; i++) {
		struct ub_mp_desc *d = &st->descs[st->active_ids[i]];
		struct ub_mp_ctrl_msg msg;

		if (d->bitmap != 0) {
			leaked++;
			continue;
		}
		if (st->is_master) {
			ub_mp_master_free(st, d->owner, d->first_chunk);
		} else {
			memset(&msg, 0, sizeof(msg));
			msg.op = UB_MEM_OP_FREE;
			msg.count = 1;
			msg.u.free.block.owner = d->owner;
			msg.u.free.block.chunk_index = d->first_chunk;
			if (ub_mp_send_req(st, &msg, 0) != 0)
				leaked++;
		}
		d->active = 0;
		d->returning = 0;
	}
	if (!st->is_master)
		__atomic_store_n(&st->stop, 1, __ATOMIC_RELEASE);
	if (leaked != 0)
		UB_MP_LOG(WARNING, "%u super-block(s) still have allocated "
			  "chunks at fini; application leaked mbufs", leaked);

	rte_mempool_free(mp);
	rte_ub_dsm_fini(h);
	return 0;
}

static struct rte_mempool_ops ub_mempool_ops = {
	.name = "ub_mempool",
	.alloc = ub_mp_ops_alloc,
	.free = ub_mp_ops_free,
	.enqueue = ub_mp_enqueue,
	.dequeue = ub_mp_dequeue,
	.get_count = ub_mp_get_count,
};
MEMPOOL_REGISTER_OPS(ub_mempool_ops);
