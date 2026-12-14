/* SPDX-License-Identifier: BSD-3-Clause */

#include <errno.h>
#include <inttypes.h>
#include <stdint.h>
#include <string.h>

#include <rte_common.h>
#include <rte_cycles.h>
#include <rte_errno.h>
#include <rte_log.h>
#include <rte_malloc.h>
#include <rte_mbuf.h>
#include <rte_mempool.h>
#include <rte_ring.h>
#include <rte_ring_elem.h>
#include <rte_stdatomic.h>

#include <rte_ub_mempool.h>
#include <rte_ub_mempool_ring.h>

RTE_LOG_REGISTER_DEFAULT(ub_mempool_ring_logtype, INFO);
#define RTE_LOGTYPE_UB_MEMPOOL_RING ub_mempool_ring_logtype
#define UB_MPR_LOG(level, ...) \
	RTE_LOG_LINE_PREFIX(level, UB_MEMPOOL_RING, "%s(): ", __func__, \
			    __VA_ARGS__)

/* Keep in sync with rte_ub_mempool.h: the ring does not include the
 * mempool's private header, so repeat the small burst bound here. */
#define UB_MPR_MAX_BURST 256U

/* Aggressive RX fast path: copy this many payload bytes at the standard
 * headroom offset before reading data_len, so the header stores have time
 * to settle and the first payload read overlaps them. */
#define UB_MPR_SPEC_COPY 128U

/* 8B ring element:
 *
 *   bit 0 = 1: raw mbuf pointer.  The pointer is at least 8B aligned, so
 *              bit 0 is free for the tag; clear it to recover the pointer.
 *   bit 0 = 0: packed UB chunk.  bits 1..55 hold the chunk index and
 *              bits 56..63 hold the provider/owner index.
 *
 * The UB form is location-independent: the receiver resolves {owner, chunk}
 * through its own mapping and immediately knows whether the provider is
 * local, without reading m->pool or walking provider ranges.
 */
#define UB_MPR_ELEM_RAW       1ULL
#define UB_MPR_ELEM_CHUNK_BITS 55U
#define UB_MPR_ELEM_CHUNK_MASK ((1ULL << UB_MPR_ELEM_CHUNK_BITS) - 1ULL)

static inline uint64_t
ub_mpr_pack_raw(const struct rte_mbuf *m)
{
	return (uint64_t)(uintptr_t)m | UB_MPR_ELEM_RAW;
}

static inline uint64_t
ub_mpr_pack_ub(uint8_t owner, uint32_t chunk)
{
	return ((uint64_t)owner << 56) | ((uint64_t)chunk << 1);
}

static inline int
ub_mpr_elem_is_raw(uint64_t elem)
{
	return (elem & UB_MPR_ELEM_RAW) != 0;
}

static inline struct rte_mbuf *
ub_mpr_unpack_raw(uint64_t elem)
{
	return (struct rte_mbuf *)(uintptr_t)(elem & ~UB_MPR_ELEM_RAW);
}

static inline uint8_t
ub_mpr_elem_owner(uint64_t elem)
{
	return (uint8_t)(elem >> 56);
}

static inline uint32_t
ub_mpr_elem_chunk(uint64_t elem)
{
	return (uint32_t)((elem >> 1) & UB_MPR_ELEM_CHUNK_MASK);
}

struct rte_ub_mempool_ring {
	struct rte_ring *ring;
	struct rte_mempool *mp;
	struct rte_mempool *raw_mp;
	uint32_t depth;
	int use_headroom;
	/* send_burst_auto() hysteresis: current mode plus the two
	 * occupancy thresholds (percent of depth). */
	int copy_mode;
	uint32_t copy_enter_pct;
	uint32_t copy_exit_pct;
	/* SPSC owners: producer writes send_log_at, consumer writes recv_log_at. */
	uint64_t send_log_at;
	uint64_t recv_log_at;
};

struct rte_ub_mempool_ring *
rte_ub_mempool_ring_create(struct rte_mempool *mp,
			   struct rte_mempool *raw_mp,
			   const struct rte_ub_mempool_ring_cfg *cfg)
{
	struct rte_ub_mempool_ring *q;
	struct rte_ring *ring;
	uint32_t enter_pct, exit_pct;

	if (mp == NULL || raw_mp == mp || cfg == NULL || cfg->name == NULL ||
	    cfg->name[0] == '\0' || cfg->depth < 2 ||
	    cfg->depth > RTE_RING_SZ_MASK ||
	    !rte_is_power_of_2(cfg->depth)) {
		rte_errno = EINVAL;
		return NULL;
	}
	enter_pct = cfg->copy_enter_pct != 0 ? cfg->copy_enter_pct :
		RTE_UB_MEMPOOL_RING_COPY_ENTER_PCT;
	exit_pct = cfg->copy_exit_pct != 0 ? cfg->copy_exit_pct :
		RTE_UB_MEMPOOL_RING_COPY_EXIT_PCT;
	if (enter_pct > 100 || exit_pct >= enter_pct) {
		UB_MPR_LOG(ERR, "invalid copy hysteresis enter=%u%% exit=%u%%",
			   enter_pct, exit_pct);
		rte_errno = EINVAL;
		return NULL;
	}
	ring = rte_ring_create_elem(cfg->name, sizeof(uint64_t), cfg->depth,
				    cfg->socket_id,
				    RING_F_SP_ENQ | RING_F_SC_DEQ);
	if (ring == NULL)
		return NULL;
	q = rte_zmalloc_socket("ub_mempool_ring", sizeof(*q),
			       RTE_CACHE_LINE_SIZE, cfg->socket_id);
	if (q == NULL) {
		rte_ring_free(ring);
		rte_errno = ENOMEM;
		return NULL;
	}
	q->ring = ring;
	q->mp = mp;
	q->raw_mp = raw_mp;
	q->depth = cfg->depth;
	q->use_headroom = cfg->use_headroom != 0;
	q->copy_mode = 0;
	q->copy_enter_pct = enter_pct;
	q->copy_exit_pct = exit_pct;
	return q;
}

void
rte_ub_mempool_ring_destroy(struct rte_ub_mempool_ring *q)
{
	if (q == NULL)
		return;
	rte_ring_free(q->ring);
	rte_free(q);
}

static void
ub_mpr_free_chain(struct rte_mbuf *m)
{
	if (m != NULL)
		rte_pktmbuf_free(m);
}

/* Same 64B-chunk copy idea as ub_ring's enc_copy64().  AArch64 uses the
 * paired NEON loads/stores; other architectures fall back to memcpy. */
#if defined(__aarch64__)
static inline void
enc_copy64(void *dst, const void *src, uint32_t nb)
{
	uint64_t *d = dst;
	const uint64_t *s = src;
	uint32_t n = nb >> 3;

	while (n >= 8) {
		asm volatile(
			"ldp q0, q1, [%0], #32\n"
			"ldp q2, q3, [%0], #32\n"
			"stp q0, q1, [%1], #32\n"
			"stp q2, q3, [%1], #32\n"
			: "+r"(s), "+r"(d)
			:
			: "q0", "q1", "q2", "q3", "memory");
		n -= 8;
	}
}
#else
static inline void
enc_copy64(void *dst, const void *src, uint32_t nb)
{
	memcpy(dst, src, nb);
}
#endif

/* Fields ub_mpr_copy_one() temporarily rewrites on the source mbuf.
 * Saving just these avoids the 128-byte whole-struct copy. */
struct ub_mpr_src {
	char *buf_addr;
	rte_iova_t iova;
	struct rte_mempool *pool;
	struct rte_mbuf *next;
	struct rte_mbuf_ext_shared_info *shinfo;
	uint16_t buf_len;
	uint16_t refcnt;
};

static inline void
ub_mpr_src_save(struct rte_mbuf *s, struct ub_mpr_src *save)
{
	save->buf_addr = s->buf_addr;
	save->iova = rte_mbuf_iova_get(s);
	save->pool = s->pool;
	save->next = s->next;
	save->shinfo = s->shinfo;
	save->buf_len = s->buf_len;
	save->refcnt = rte_mbuf_refcnt_read(s);
}

static inline void
ub_mpr_src_restore(struct rte_mbuf *s, const struct ub_mpr_src *save)
{
	s->buf_addr = save->buf_addr;
	rte_mbuf_iova_set(s, save->iova);
	s->pool = save->pool;
	s->next = save->next;
	s->shinfo = save->shinfo;
	s->buf_len = save->buf_len;
	rte_mbuf_refcnt_set(s, save->refcnt);
}

/* Copy one direct mbuf into a fresh UB chunk, same layout idea as
 * ub_ring's enc(): the chunk is header + priv + data area and the copied
 * header keeps data_off, so the wire layout does not depend on the
 * headroom mode.  use_headroom only decides whether the gap is written:
 * one shot for header+priv+headroom+data, or two segments skipping it.
 *
 * Like enc(), patch the destination-only fields in the LOCAL source mbuf
 * before the bulk copy, so the copied header is already final and the
 * remote UB chunk needs no separate post-copy writes.  Only the fields
 * that actually change are rewritten: priv_size and the indirect/external
 * bits are validated above and already hold the destination values.  The
 * source mbuf is restored field by field right after the copy.
 *
 * Sources must be plain direct mbufs with the pool's private size. */
static struct rte_mbuf *
ub_mpr_copy_one(struct rte_mempool *mp, struct rte_mbuf *s,
		uint16_t priv, uint16_t room, int use_headroom,
		struct rte_mbuf *next,
		enum rte_ub_mempool_ring_conversion_failure *failure)
{
	struct ub_mpr_src save;
	struct rte_mbuf *d;
	uint32_t hdr = (uint32_t)sizeof(*d) + priv;

	if (s->ol_flags & (RTE_MBUF_F_INDIRECT | RTE_MBUF_F_EXTERNAL)) {
		if (failure != NULL)
			*failure = RTE_UB_MEMPOOL_RING_CONVERSION_INDIRECT_OR_EXTERNAL;
		return NULL;
	}
	if (s->priv_size != priv) {
		if (failure != NULL)
			*failure = RTE_UB_MEMPOOL_RING_CONVERSION_PRIV_SIZE;
		return NULL;
	}
	if (s->data_off > room || s->data_len > room - s->data_off) {
		if (failure != NULL)
			*failure = RTE_UB_MEMPOOL_RING_CONVERSION_DEST_BOUNDS;
		return NULL;
	}
	if (s->data_off > s->buf_len ||
	    s->data_len > s->buf_len - s->data_off) {
		if (failure != NULL)
			*failure = RTE_UB_MEMPOOL_RING_CONVERSION_SOURCE_BOUNDS;
		return NULL;
	}
	if (rte_mempool_get(mp, (void **)&d) < 0) {
		if (failure != NULL)
			*failure = RTE_UB_MEMPOOL_RING_CONVERSION_NO_BUFFER;
		return NULL;
	}

	ub_mpr_src_save(s, &save);
	s->buf_addr = (char *)d + hdr;
	rte_mbuf_iova_set(s, RTE_BAD_IOVA);
	s->pool = mp;
	s->buf_len = room;
	s->next = next;
	s->shinfo = NULL;
	rte_mbuf_refcnt_set(s, 1);

	if (use_headroom) {
		enc_copy64(d, s,
			   RTE_ALIGN_CEIL(hdr + s->data_off + s->data_len, 64));
	} else {
		enc_copy64(d, s, RTE_ALIGN_CEIL(hdr, 64));
		if (s->data_len != 0)
			enc_copy64((char *)d + hdr + s->data_off,
				   (char *)s + hdr + s->data_off,
				   RTE_ALIGN_CEIL(s->data_len, 64));
	}

	ub_mpr_src_restore(s, &save);
	return d;
}

/* Copy a direct mbuf chain into fresh UB chunks.  The child is copied
 * first so its UB pointer can be patched into the parent header before
 * the parent's bulk copy.  On failure the partial chain is freed. */
static struct rte_mbuf *
ub_mpr_copy_chain(struct rte_mempool *mp, struct rte_mbuf *src,
		  uint16_t priv, uint16_t room, int use_headroom,
		  enum rte_ub_mempool_ring_conversion_failure *failure)
{
	struct rte_mbuf *child = NULL, *d;

	if (src->next != NULL) {
		child = ub_mpr_copy_chain(mp, src->next, priv, room,
					  use_headroom, failure);
		if (child == NULL)
			return NULL;
	}
	d = ub_mpr_copy_one(mp, src, priv, room, use_headroom, child, failure);
	if (d == NULL)
		ub_mpr_free_chain(child);
	return d;
}

/* Keep the ring inline out of this hot path: GCC then cannot see the
 * caller's stack array and emits bogus -Wmaybe-uninitialized warnings
 * from the unrolled ring code.  One extra call per burst is noise
 * compared with the copy. */
static __rte_noinline uint16_t
ub_mpr_enqueue(struct rte_ring *ring, const uint64_t *elems, uint16_t n)
{
	return (uint16_t)rte_ring_enqueue_burst_elem(ring, elems,
						     sizeof(*elems), n, NULL);
}

/* Rate-limited: send_burst returns short when conversion stops at the
 * first failed mbuf or when the ring cannot take the converted prefix. */
static void
ub_mpr_log_short_send(struct rte_ub_mempool_ring *q,
		      uint16_t n, uint16_t m, uint16_t cvt_n)
{
	if (!rte_log_can_log(ub_mempool_ring_logtype, RTE_LOG_WARNING))
		return;
	uint64_t now = rte_rdtsc();
	if (q->send_log_at && now - q->send_log_at < rte_get_tsc_hz())
		return;
	q->send_log_at = now;
	if (cvt_n < n) {
		if (m < cvt_n)
			UB_MPR_LOG(WARNING, "conversion failed at index %u "
				   "and ring enqueue short: sent %u/%u",
				   cvt_n, m, n);
		else
			UB_MPR_LOG(WARNING, "conversion failed at index %u: "
				   "sent %u/%u", cvt_n, m, n);
	} else {
		UB_MPR_LOG(WARNING, "ring enqueue short: sent %u/%u", m, n);
	}
}

/* Packet lengths must be captured before enqueue transfers ownership: a
 * consumer may receive and free an accepted mbuf before enqueue returns. */
static void
ub_mpr_observe_accepted(struct rte_ub_mempool_ring *q,
		const uint64_t *elems, const uint32_t *lengths, uint16_t n,
		struct rte_ub_mempool_ring_observation *obs)
{
	for (uint16_t i = 0; i < n; i++) {
		if (ub_mpr_elem_is_raw(elems[i])) {
			obs->raw_pkts++;
			obs->raw_bytes += lengths[i];
		} else {
			uint8_t owner = ub_mpr_elem_owner(elems[i]);
			if (rte_ub_mempool_owner_is_local(q->mp, owner)) {
				obs->local_ub_pkts++;
				obs->local_ub_bytes += lengths[i];
			} else {
				obs->remote_ub_pkts++;
				obs->remote_ub_bytes += lengths[i];
				if (obs->first_remote_owner == UINT8_MAX)
					obs->first_remote_owner = owner;
			}
		}
	}
}

static uint16_t
ub_mpr_send_burst(struct rte_ub_mempool_ring *q,
		struct rte_mbuf **mbufs, uint16_t n, int copy,
		struct rte_ub_mempool_ring_observation *obs)
{
	struct rte_mbuf *out[UB_MPR_MAX_BURST];
	struct rte_mbuf *orig[UB_MPR_MAX_BURST];
	uint64_t elems[UB_MPR_MAX_BURST];
	uint32_t lengths[UB_MPR_MAX_BURST];
	uint16_t priv, room, m, cvt_n;
	uint8_t owner;
	uint32_t chunk;

	if (q == NULL || mbufs == NULL || n == 0) {
		if (obs != NULL && n != 0) {
			obs->input_dropped = n;
			obs->conversion_failure = RTE_UB_MEMPOOL_RING_CONVERSION_INVALID_INPUT;
		}
		return 0;
	}
	if (n > UB_MPR_MAX_BURST) {
		UB_MPR_LOG(WARNING, "burst %u > max %u, clamped", n,
			   UB_MPR_MAX_BURST);
		if (obs != NULL)
			obs->input_dropped = n - UB_MPR_MAX_BURST;
		n = UB_MPR_MAX_BURST;
	}
	if (obs != NULL)
		obs->considered = n;
	for (uint16_t i = 0; i < n; i++) {
		if (mbufs[i] == NULL) {
			UB_MPR_LOG(WARNING, "NULL mbuf at index %u", i);
			if (obs != NULL) {
				obs->input_dropped = obs->requested;
				obs->conversion_failure = RTE_UB_MEMPOOL_RING_CONVERSION_INVALID_INPUT;
			}
			return 0;
		}
	}
	if (!copy) {
		for (uint16_t i = 0; i < n; i++) {
			if (obs != NULL)
				lengths[i] = rte_pktmbuf_pkt_len(mbufs[i]);
			if (rte_ub_mempool_obj_chunk(q->mp, mbufs[i],
						     &owner, &chunk) == 0)
				elems[i] = ub_mpr_pack_ub(owner, chunk);
			else
				elems[i] = ub_mpr_pack_raw(mbufs[i]);
		}
		m = ub_mpr_enqueue(q->ring, elems, n);
		if (obs != NULL) {
			obs->accepted = m;
			obs->ring_dropped = n - m;
			ub_mpr_observe_accepted(q, elems, lengths, m, obs);
		}
		if (m != n)
			ub_mpr_log_short_send(q, n, m, n);
		return m;
	}
	priv = rte_pktmbuf_priv_size(q->mp);
	room = rte_pktmbuf_data_room_size(q->mp);

	/* Stop at the first conversion failure: the failed and all later
	 * inputs stay with the caller instead of being enqueued as raw. */
	cvt_n = 0;
	for (uint16_t i = 0; i < n; i++) {
		struct rte_mbuf *dst;

		if (obs != NULL)
			lengths[i] = rte_pktmbuf_pkt_len(mbufs[i]);
		dst = ub_mpr_copy_chain(q->mp, mbufs[i], priv, room,
				       q->use_headroom,
				       obs != NULL ? &obs->conversion_failure : NULL);
		if (dst == NULL)
			break;
		if (rte_ub_mempool_obj_chunk(q->mp, dst, &owner, &chunk) != 0) {
			rte_pktmbuf_free(dst);
			if (obs != NULL)
				obs->conversion_failure = RTE_UB_MEMPOOL_RING_CONVERSION_OBJECT_MAP;
			break;
		}
		orig[cvt_n] = mbufs[i];
		out[cvt_n] = dst;
		elems[cvt_n] = ub_mpr_pack_ub(owner, chunk);
		cvt_n++;
	}
	m = cvt_n != 0 ? ub_mpr_enqueue(q->ring, elems, cvt_n) : 0;
	if (obs != NULL) {
		obs->accepted = m;
		obs->converted = cvt_n;
		obs->conversion_dropped = n - cvt_n;
		obs->ring_dropped = cvt_n - m;
		ub_mpr_observe_accepted(q, elems, lengths, m, obs);
	}
	for (uint16_t i = 0; i < cvt_n; i++) {
		if (i < m)
			rte_pktmbuf_free(orig[i]);
		else
			rte_pktmbuf_free(out[i]);
	}
	if (m != n)
		ub_mpr_log_short_send(q, n, m, cvt_n);
	return m;
}

uint16_t
rte_ub_mempool_ring_send_burst(struct rte_ub_mempool_ring *q,
			       struct rte_mbuf **mbufs, uint16_t n, int copy)
{
	return ub_mpr_send_burst(q, mbufs, n, copy, NULL);
}

/* Occupancy hysteresis for send_burst_auto(): copy starts above the enter
 * threshold and stops below the exit threshold.  Compare scaled integers
 * so the send path has no division. */
static int
ub_mpr_auto_copy(struct rte_ub_mempool_ring *q, uint64_t used)
{
	uint64_t depth = q->depth;

	if (!q->copy_mode) {
		if (used * 100 > depth * q->copy_enter_pct) {
			q->copy_mode = 1;
			UB_MPR_LOG(DEBUG, "copy on: ring %" PRIu64 "/%" PRIu64,
				   used, depth);
		}
	} else if (used * 100 < depth * q->copy_exit_pct) {
		q->copy_mode = 0;
		UB_MPR_LOG(DEBUG, "copy off: ring %" PRIu64 "/%" PRIu64,
			   used, depth);
	}
	return q->copy_mode;
}

uint16_t
rte_ub_mempool_ring_send_burst_auto(struct rte_ub_mempool_ring *q,
				    struct rte_mbuf **mbufs, uint16_t n)
{
	if (q == NULL)
		return 0;
	return rte_ub_mempool_ring_send_burst(q, mbufs, n,
					       ub_mpr_auto_copy(q, rte_ring_count(q->ring)));
}

int
rte_ub_mempool_ring_get_occupancy(const struct rte_ub_mempool_ring *q,
		struct rte_ub_mempool_ring_occupancy *occupancy)
{
	if (q == NULL || occupancy == NULL)
		return -EINVAL;
	/* A third-party observer must not subtract an old producer from a
	 * newer consumer and mask that negative distance into a nearly full
	 * ring. Bracket the consumer with producer acquire loads; validate
	 * the unmasked uint32_t distance (including legitimate index wrap).
	 * Eight attempts bound control-plane work under continuous movement. */
	for (unsigned i = 0; i < 8; i++) {
		uint32_t p1 = rte_atomic_load_explicit(&q->ring->prod.tail,
				rte_memory_order_acquire);
		uint32_t c = rte_atomic_load_explicit(&q->ring->cons.tail,
				rte_memory_order_acquire);
		uint32_t p2 = rte_atomic_load_explicit(&q->ring->prod.tail,
				rte_memory_order_acquire);
		uint32_t used = p1 - c;
		if (p1 == p2 && used <= q->ring->capacity) {
			*occupancy = (struct rte_ub_mempool_ring_occupancy){
				.used = used, .depth = q->depth };
			return 0;
		}
	}
	return -EAGAIN;
}

uint16_t
rte_ub_mempool_ring_send_burst_pressure(struct rte_ub_mempool_ring *q,
		struct rte_mbuf **mbufs, uint16_t n, int copy,
		struct rte_ub_mempool_ring_occupancy *occupancy)
{
	struct rte_ub_mempool_ring_occupancy sample;
	if (q == NULL || copy < -1 || copy > 1) {
		rte_errno = EINVAL;
		return 0;
	}
	/* The single producer cannot advance its own tail during this call.
	 * Retain the one-sample hot path, independent of observer retries. */
	sample.used = rte_ring_count(q->ring);
	sample.depth = q->depth;
	if (occupancy != NULL)
		*occupancy = sample;
	if (copy == -1)
		copy = ub_mpr_auto_copy(q, sample.used);
	return ub_mpr_send_burst(q, mbufs, n, copy, NULL);
}

uint16_t
rte_ub_mempool_ring_send_burst_observed(struct rte_ub_mempool_ring *q,
		struct rte_mbuf **mbufs, uint16_t n, int copy,
		struct rte_ub_mempool_ring_observation *obs)
{
	uint16_t sent;
	uint32_t used = 0;
	int old_mode;

	if (obs != NULL) {
		memset(obs, 0, sizeof(*obs));
		obs->requested = n;
		obs->first_remote_owner = UINT8_MAX;
		if (q != NULL) {
			used = rte_ring_count(q->ring);
			obs->used_before = used;
			obs->depth = q->depth;
		}
	}
	if (copy < -1 || copy > 1) {
		if (obs != NULL) {
			obs->input_dropped = n;
			obs->conversion_failure = RTE_UB_MEMPOOL_RING_CONVERSION_INVALID_INPUT;
			obs->used_after = used;
		}
		rte_errno = EINVAL;
		return 0;
	}
	if (q != NULL && copy == -1) {
		old_mode = q->copy_mode;
		copy = ub_mpr_auto_copy(q, obs != NULL ? used :
					      rte_ring_count(q->ring));
		if (obs != NULL)
			obs->copy_changed = copy != old_mode;
	}
	if (obs != NULL)
		obs->copy_mode = copy > 0;
	sent = ub_mpr_send_burst(q, mbufs, n, copy, obs);
	if (obs != NULL && q != NULL)
		obs->used_after = rte_ring_count(q->ring);
	return sent;
}

/* Convert one UB mbuf into a raw mbuf from raw_mp.
 *
 * Copy the fixed header into the local raw mbuf first; priv_size,
 * data_off/data_len and the source payload pointer are then read from the
 * local copy, so the hot path does one 128B header load from UB memory
 * instead of several scalar loads.  Like ub_ring's dec_copy_one(), the
 * local payload always goes to RTE_PKTMBUF_HEADROOM; the wire data_off is
 * used only to locate the source.  The raw pool must therefore be sized
 * for the largest wire payload; there is no per-packet room check. */
static struct rte_mbuf *
ub_mpr_to_raw_one(struct rte_mempool *raw_mp, uint32_t src_room,
		  struct rte_mbuf *s, struct rte_mbuf **wire_next)
{
	struct rte_mbuf *d;
	uint16_t priv = rte_pktmbuf_priv_size(raw_mp);
	uint16_t room = rte_pktmbuf_data_room_size(raw_mp);
	uint16_t wire_priv, copy_priv;
	char *src_buf;
	uint32_t wire_off, data_len;
	uint32_t hdr = (uint32_t)sizeof(*d) + priv;
	uint32_t spec = 0;

	if (rte_mempool_get(raw_mp, (void **)&d) < 0)
		return NULL;

	RTE_BUILD_BUG_ON(sizeof(struct rte_mbuf) % 64 != 0);

	enc_copy64(d, s, (uint32_t)sizeof(*d));

	/* Aggressive fast path: while the header stores are still settling,
	 * copy the first 128B at the standard headroom offset.  The source
	 * bound is conservative for any wire priv_size: the local priv_size
	 * must leave HEADROOM + 128 bytes in the UB data room.  If the wire
	 * data_off/priv_size differ, the copy is discarded and the normal
	 * path re-copies the whole payload. */
	if ((uint32_t)priv + RTE_PKTMBUF_HEADROOM + UB_MPR_SPEC_COPY <=
	    src_room &&
	    RTE_PKTMBUF_HEADROOM + UB_MPR_SPEC_COPY <= room) {
		spec = UB_MPR_SPEC_COPY;
		enc_copy64((char *)d + hdr + RTE_PKTMBUF_HEADROOM,
			   (char *)s + hdr + RTE_PKTMBUF_HEADROOM, spec);
	}

	/* All geometry and the chain link below come from the local copy. */
	wire_priv = d->priv_size;
	src_buf = d->buf_addr;
	wire_off = d->data_off;
	*wire_next = d->next;

	copy_priv = wire_priv < priv ? wire_priv : priv;
	if (copy_priv != 0)
		enc_copy64((char *)d + sizeof(*d), (char *)s + sizeof(*s),
			   RTE_ALIGN_CEIL(copy_priv, 64));
	if (copy_priv < priv)
		memset((char *)d + sizeof(*d) + copy_priv, 0,
		       priv - copy_priv);

	/* Like ub_ring's dec_copy_one(), data_len is read only here, after
	 * the priv work, and is used only as the payload length.  There is no
	 * per-packet room check: the raw pool is expected to be large enough
	 * for the largest wire payload. */
	data_len = d->data_len;
	if (data_len != 0) {
		if (spec != 0 && wire_priv == priv &&
		    wire_off == RTE_PKTMBUF_HEADROOM) {
			if (data_len > spec)
				enc_copy64((char *)d + hdr + RTE_PKTMBUF_HEADROOM + spec,
					   (char *)s + hdr + RTE_PKTMBUF_HEADROOM + spec,
					   RTE_ALIGN_CEIL(data_len - spec, 64));
		} else {
			enc_copy64((char *)d + hdr + RTE_PKTMBUF_HEADROOM,
				   src_buf + wire_off,
				   RTE_ALIGN_CEIL(data_len, 64));
		}
	}

	d->buf_addr = (char *)d + hdr;
	rte_mbuf_iova_set(d, rte_mempool_virt2iova(d) + hdr);
	d->pool = raw_mp;
	d->priv_size = priv;
	d->buf_len = room;
	d->data_off = RTE_PKTMBUF_HEADROOM;
	d->next = NULL;
	d->shinfo = NULL;
	d->ol_flags &= ~(RTE_MBUF_F_INDIRECT | RTE_MBUF_F_EXTERNAL);
	rte_mbuf_refcnt_set(d, 1);
	return d;
}

/* Convert a UB mbuf chain into a raw chain.  On failure the partial raw
 * chain is freed and NULL is returned; the source chain stays intact. */
static struct rte_mbuf *
ub_mpr_to_raw(struct rte_mempool *raw_mp, uint32_t src_room,
	      struct rte_mbuf *src)
{
	struct rte_mbuf *head = NULL, *tail = NULL;
	struct rte_mbuf *s = src;

	while (s != NULL) {
		struct rte_mbuf *wire_next;
		struct rte_mbuf *d = ub_mpr_to_raw_one(raw_mp, src_room, s,
						      &wire_next);

		if (d == NULL)
			goto fail;
		if (tail != NULL)
			tail->next = d;
		else
			head = d;
		tail = d;
		s = wire_next;
	}
	return head;

fail:
	ub_mpr_free_chain(head);
	return NULL;
}

static void
ub_mpr_log_no_raw(struct rte_ub_mempool_ring *q)
{
	if (!rte_log_can_log(ub_mempool_ring_logtype, RTE_LOG_WARNING))
		return;
	uint64_t now = rte_rdtsc();
	if (!q->recv_log_at || now - q->recv_log_at >= rte_get_tsc_hz()) {
		q->recv_log_at = now;
		UB_MPR_LOG(WARNING,
			   "raw mempool empty, returning UB chain unchanged");
	}
}

/* Segments handled per packet by the mixed-chain path.  Longer chains
 * fall back to copying the whole chain into raw_mp. */
#define UB_MPR_MAX_CHAIN_SEGS 64U

/* Build one app-usable chain from a UB chain.  Segments owned by a provider
 * on this physical node are kept as-is; remote segments are copied into
 * raw_mp.  The returned chain can therefore mix UB and raw segments, and
 * m->pool routes the final free of each one.
 *
 * On success the consumed source segments are released: local ones are part
 * of the returned chain, remote ones have been replaced by raw copies.  On
 * failure nothing is consumed and NULL is returned, so the caller can hand
 * the original UB chain back unchanged. */
static struct rte_mbuf *
ub_mpr_mix_chain(struct rte_mempool *ub_mp, struct rte_mempool *raw_mp,
		 struct rte_mbuf *src, int head_local)
{
	struct rte_mbuf *out[UB_MPR_MAX_CHAIN_SEGS];
	struct rte_mbuf *segs[UB_MPR_MAX_CHAIN_SEGS];
	uint64_t remote = 0;
	uint32_t src_room = rte_pktmbuf_data_room_size(ub_mp);
	uint32_t n = 0;
	struct rte_mbuf *s = src;

	while (s != NULL) {
		struct rte_mbuf *next, *d;
		int local;

		if (n == UB_MPR_MAX_CHAIN_SEGS) {
			/* Too long for the mixed path: undo the temporary
			 * raw copies and copy the whole chain instead. */
			for (uint32_t i = 0; i < n; i++)
				if (remote & (1ULL << i))
					rte_pktmbuf_free_seg(out[i]);
			out[0] = ub_mpr_to_raw(raw_mp, src_room, src);
			if (out[0] != NULL)
				rte_pktmbuf_free(src);
			return out[0];
		}

		segs[n] = s;
		/* The ring element already told us the head's owner.  Only
		 * child segments need the range walk.  A non-UB child (raw
		 * mbuf from a copy=false chain) passes through unchanged. */
		if (n == 0) {
			local = head_local;
		} else {
			uint8_t owner;
			uint32_t chunk;

			if (rte_ub_mempool_obj_chunk(ub_mp, s, &owner,
						     &chunk) != 0) {
				out[n++] = s;
				s = s->next;
				continue;
			}
			local = rte_ub_mempool_owner_is_local(ub_mp, owner);
		}
		if (local) {
			out[n++] = s;
			s = s->next;
			continue;
		}

		d = ub_mpr_to_raw_one(raw_mp, src_room, s, &next);
		if (d == NULL) {
			for (uint32_t i = 0; i < n; i++)
				if (remote & (1ULL << i))
					rte_pktmbuf_free_seg(out[i]);
			return NULL;
		}
		out[n] = d;
		remote |= 1ULL << n;
		n++;
		s = next;
	}

	/* Link the output before releasing the remote sources: a local
	 * source's next now points at the mixed chain, so the source walk
	 * for freeing must use segs[] instead of following next. */
	for (uint32_t i = 0; i < n; i++)
		out[i]->next = i + 1 < n ? out[i + 1] : NULL;
	/* UB mbufs are direct and never cloned, so bypass
	 * rte_pktmbuf_free_seg(): that helper reads refcnt and pool from the
	 * (remote, non-cacheable) mbuf header.  rte_mempool_put() only stores
	 * the pointer in the local cache; the actual enqueue is batched. */
	for (uint32_t i = 0; i < n; i++)
		if (remote & (1ULL << i))
			rte_mempool_put(ub_mp, segs[i]);
	return n != 0 ? out[0] : NULL;
}

uint16_t
rte_ub_mempool_ring_recv_burst(struct rte_ub_mempool_ring *q,
			       struct rte_mbuf **mbufs, uint16_t max)
{
	uint64_t elems[UB_MPR_MAX_BURST];
	uint16_t n, out;

	if (q == NULL || mbufs == NULL || max == 0)
		return 0;
	if (max > UB_MPR_MAX_BURST)
		max = UB_MPR_MAX_BURST;
	n = (uint16_t)rte_ring_dequeue_burst_elem(q->ring, elems,
						  sizeof(elems[0]), max, NULL);
	if (n == 0) {
		/* The DPDK per-lcore cache can hide up to flushthresh-1
		 * freed UB objects.  If the ring is empty, the producer may
		 * be waiting for exactly those objects to refill its own
		 * cache; flush them now so a full refill batch becomes
		 * visible instead of deadlocking the two sides. */
		struct rte_mempool_cache *cache =
			rte_mempool_default_cache(q->mp, rte_lcore_id());

		if (cache != NULL && cache->len != 0)
			rte_mempool_cache_flush(cache, q->mp);
		return 0;
	}

	out = 0;
	for (uint16_t i = 0; i < n; i++) {
		struct rte_mbuf *m, *r;
		uint8_t owner;
		int local;

		if (ub_mpr_elem_is_raw(elems[i])) {
			mbufs[out++] = ub_mpr_unpack_raw(elems[i]);
			continue;
		}

		owner = ub_mpr_elem_owner(elems[i]);
		m = rte_ub_mempool_chunk_obj(q->mp, owner,
					     ub_mpr_elem_chunk(elems[i]));
		if (m == NULL) {
			UB_MPR_LOG(WARNING, "invalid ring element owner=%u "
				   "chunk=%u", owner,
				   ub_mpr_elem_chunk(elems[i]));
			continue;
		}
		if (q->raw_mp == NULL) {
			mbufs[out++] = m;
			continue;
		}

		local = rte_ub_mempool_owner_is_local(q->mp, owner);
		if (local && m->next == NULL) {
			mbufs[out++] = m;
			continue;
		}
		r = ub_mpr_mix_chain(q->mp, q->raw_mp, m, local);
		if (r == NULL) {
			ub_mpr_log_no_raw(q);
			r = m;
		}
		mbufs[out++] = r;
	}
	return out;
}
