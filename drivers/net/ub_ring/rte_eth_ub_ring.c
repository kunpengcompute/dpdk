/* SPDX-License-Identifier: BSD-3-Clause
 *
 * ub_ring ethdev PMD — follows rte_eth_from_rings() vdev pattern.
 */

#include <stdlib.h>
#include <string.h>
#include <inttypes.h>

#include <rte_eal.h>
#include <rte_eal_paging.h>
#include <rte_log.h>
#include <rte_malloc.h>
#include <rte_errno.h>
#include <rte_mbuf.h>
#include <rte_memcpy.h>
#include <rte_mempool.h>
#include <rte_ring.h>
#include <rte_kvargs.h>
#include <rte_cycles.h>
#include <rte_ethdev.h>
#include <rte_bus_vdev.h>
#include <rte_ethdev_driver.h>

#include <rte_ub_ring.h>
#include <rte_eth_ub_ring.h>

RTE_LOG_REGISTER(ub_ring_eth_logtype, pmd.net.ub_ring, INFO);
#define RTE_LOGTYPE_UB_RING_ETH ub_ring_eth_logtype
#define UB_RING_ETH_LOG(level, fmt, ...) \
	RTE_LOG(level, UB_RING_ETH, "%s(): " fmt "\n", __func__, ##__VA_ARGS__)

/* flow-trace helpers: at most one line per second.
 * Only compiled in when -DUB_RING_FLOW_TRACE is set (debug builds —
 * see drivers/net/ub_ring/meson.build); expands to nothing otherwise. */
#ifdef UB_RING_FLOW_TRACE
#define UB_RING_ETH_FLOW_N(site, n) do { \
	static uint64_t cnt, prev, last; \
	uint64_t now = rte_rdtsc(); \
	cnt += (n); \
	if (now - last >= rte_get_tsc_hz()) { \
		UB_RING_ETH_LOG(INFO, "[flow] %s: total=%" PRIu64 \
			" (+%" PRIu64 " pkts/s)", site, cnt, cnt - prev); \
		prev = cnt; \
		last = now; \
	} \
} while (0)

#define UB_RING_ETH_FLOW_WARN(fmt, ...) do { \
	static uint64_t last; \
	uint64_t now = rte_rdtsc(); \
	if (now - last >= rte_get_tsc_hz()) { \
		last = now; \
		UB_RING_ETH_LOG(WARNING, "[flow] " fmt, ##__VA_ARGS__); \
	} \
} while (0)
#else
#define UB_RING_ETH_FLOW_N(site, n) do { } while (0)
#define UB_RING_ETH_FLOW_WARN(fmt, ...) do { } while (0)
#endif

/* loss counters: ALWAYS compiled (independent of UB_RING_FLOW_TRACE) */
#define UB_RING_ETH_LOSS_ADD(site, n, why) do { \
	static uint64_t cnt, prev, last; \
	uint64_t now = rte_rdtsc(); \
	cnt += (n); \
	if (now - last >= rte_get_tsc_hz()) { \
		UB_RING_ETH_LOG(ERR, "[loss] %s: +%" PRIu64 \
			" pkts/s dropped (%s)", site, cnt - prev, why); \
		prev = cnt; \
		last = now; \
	} \
} while (0)

/* ---- temporary perf debug switch -------------------------------
 * UB_RING_ETH_NO_COPY: skip the enc() memcpy (mbuf + payload into
 * shm). The whole alloc → send → recv → return loop still runs, but
 * the peer decodes zeroed mbufs (pkt_len = 0). Define it to measure
 * the copy cost on the TX path; remove the define for normal runs.
 */
//#define UB_RING_ETH_NO_COPY

#define UB_RING_ETH_MAX_BURST 128
#define UB_RING_ETH_MAX_SEGS   8
/* Drain-side staging for a partially accepted return_burst(). */
#define UB_RING_ETH_RETURN_PENDING 1024

struct ub_ring_eth_return_pending {
	uint32_t head;
	uint32_t len;
	void *bufs[UB_RING_ETH_RETURN_PENDING];
};

struct ub_ring_eth_internals;
struct ub_ring_eth_queue {
	uint32_t queue_id, provider_index;
	/* cached at setup: wire_elt_size is this queue's target provider's
	 * real dsm chunk stride (header + 64B-aligned element area). All
	 * providers share the same chunk geometry, so a cross-provider
	 * borrow reuses this cached value. */
	uint32_t wire_elt_size;
	struct ub_ring_eth_internals *internals;
	/* the app mempool passed to rte_eth_dev_rx_queue_setup() — recorded
	 * so the RX path can copy a REMOTE provider's wire buffer into a
	 * local mbuf instead of handing the app a remote-shm-backed one */
	struct rte_mempool *rx_mp;
};
struct ub_ring_eth_internals {
	struct ub_ring_eth_queue rx_queues[RTE_MAX_QUEUES_PER_PORT];
	struct ub_ring_eth_queue tx_queues[RTE_MAX_QUEUES_PER_PORT];
	struct rte_ub_ring_handle *ub_ring_h;
	bool is_provider;
	struct rte_mempool *dummy_pool;
	/* Private to drn(): buffers return_burst() could not enqueue.
	 * rte_eth_ub_ring_drain() never touches this state. */
	struct ub_ring_eth_return_pending ret_pending;
	/* per-endpoint locality table: local_node[i] is true when endpoint i
	 * runs on THIS physical node (ub_ring compares the endpoint's
	 * node_name with our own). RX copy decisions key off the node that
	 * backs the wire buffer. Cached once at attach — no strcmp on the
	 * hot path. TX borrowing does not use this table: the ub_ring
	 * three-level allocator applies the sharing level. */
	bool local_node[UB_RING_MAX_NODES];
	struct rte_ether_addr address;
	/* PMD wire-format toggle (TX path): when false (default) the
	 * headroom gap (data_off) is NOT copied into shared memory, shrinking the
	 * remote write by data_off bytes per packet. When true, the legacy
	 * layout (header + headroom gap + payload) is kept. The copied
	 * header always describes its own layout, so the RX side needs no
	 * knowledge of this mode. Set via rte_eth_ub_ring_set_headroom()
	 * after attach; cached as a plain field so the TX hot path (see
	 * enc()) never takes a call. */
	bool use_headroom;
};

static inline void
enc_copy64(void *dst, const void *src, uint32_t nb)
{
#if defined(__aarch64__)
	while (nb >= 64) {
		asm volatile(
			"ldp q0, q1, [%0], #32\n"
			"ldp q2, q3, [%0], #32\n"
			"stp q0, q1, [%1], #32\n"
			"stp q2, q3, [%1], #32\n"
			: "+&r"(src), "+&r"(dst)
			:
			: "v0", "v1", "v2", "v3", "memory"
		);
		nb -= 64;
	}
	if (nb)
		rte_memcpy(dst, src, nb);
#else
	rte_memcpy(dst, src, nb);
#endif
}


/* Rate-limited: only called after all configured allocation levels failed. */
static void
enc_log_no_buf(uint32_t pi, uint32_t need)
{
	static uint64_t last;
	uint64_t now = rte_rdtsc();

	if (now - last >= rte_get_tsc_hz()) {
		last = now;
		UB_RING_ETH_LOG(ERR, "enc: no free buffer from configured "
			"allocation levels (target pi=%u need=%u)", pi, need);
	}
}

static void *enc(struct rte_mbuf *m, uint32_t pi_pref,
		 struct ub_ring_eth_queue *rq)
{
	/* PMD-level wire-format properties live in the internals (set via
	 * rte_eth_ub_ring_set_headroom() after attach) — read once here,
	 * no per-call args */
	struct ub_ring_eth_internals *in = rq->internals;
	struct rte_ub_ring_handle *h = in->ub_ring_h;
	uint32_t wire_elt_size = rq->wire_elt_size;
	bool use_headroom = in->use_headroom;

	if (wire_elt_size <= UB_RING_BUF_HDR_SIZE)
		return NULL;
	/* the chunk prefix is dsm-owned; the mbuf area after it is what
	 * enc() may write */
	uint32_t avail = wire_elt_size - UB_RING_BUF_HDR_SIZE;

	/* copy only header + priv + headroom + data (no tailroom), rounded
	 * UP to 64B: the shm buffers sit in a NONCACHE region, so a
	 * partial cacheline tail would trigger an extra remote transaction
	 * on the fabric. The capacity check below uses the same aligned
	 * size so the copy never crosses into the next element. The
	 * headroom gap always stays in the wire layout (the copied
	 * header's data_off describes it), but without headroom the gap is
	 * not written — the copy skips data_off bytes per packet. */
	uint32_t hdr = sizeof(struct rte_mbuf) + m->priv_size;
	uint32_t need = RTE_ALIGN_CEIL(hdr + m->data_off + m->data_len, 64);

	/*
	 * ub_ring owns the complete three-level allocation policy:
	 * exclusive -> target provider shared -> (SUPER_NODE only) foreign
	 * provider shared. alloc_buf_ex() returns the actual owner in pi,
	 * so a foreign borrow is packed and freed through its real owner.
	 */
	uint32_t pi = pi_pref;
	void *buf;

	if (avail < need || m->nb_segs > UB_RING_ETH_MAX_SEGS ||
	    (uint32_t)m->data_off + m->data_len > m->buf_len)
		return NULL;
	buf = rte_ub_ring_alloc_buf_ex(h, rq->queue_id, &pi);
	if (!buf) {
		enc_log_no_buf(pi_pref, need);
		return NULL;
	}

	/* encode chain first (recursive): the child comes back as its
	 * FINAL packed {pi, offset} element — exactly the bit pattern the
	 * shm header's next field must carry, so no re-pack here */
	void *child = NULL;
	if (m->next) {
		/* Keep the child on the queue's target provider: the parent
		 * may have borrowed pi's SHARED slice, and passing pi down
		 * would make the child try pi's EXCLUSIVE slice too. Mixed
		 * owners are fine; each element carries its own pi. */
		child = enc(m->next, rq->provider_index, rq);
		if (!child) { rte_ub_ring_free_buf(h, buf); return NULL; }
	}

	/*
	 * Optimisation: mutate the LOCAL mbuf's next/pool/buf_len,
	 * memcpy once, then restore. Avoids separate slow writes to
	 * shared memory.
	 */
	struct rte_mbuf *save_next = m->next;
	struct rte_mempool *save_pool = m->pool;
	uint16_t save_buf_len = m->buf_len;

	if (child) {
		/* pack the child pointer as {pi, element-base offset} so
		 * dec() can rebuild it. off > 0 always: element 0 is
		 * reserved, so a packed 0 would be ambiguous with the
		 * NULL terminator */
		m->next = (struct rte_mbuf *)child;
	} else {
		/* 0 = no next segment (element 0 reserved, so no clash) */
		m->next = NULL;
	}
	m->pool = NULL;
	m->buf_len = m->data_off + m->data_len; /* no tailroom in shm */

#ifdef UB_RING_ETH_NO_COPY
	/* DEBUG: copy removed to measure its cost — the shm buffer stays
	 * zeroed, so the peer sees pkt_len = 0 (0 Mbps). refcnt = 1 is
	 * written so rte_pktmbuf_prefree_seg() takes its return-m path
	 * (a zero refcnt decrements to 65535 and the mbuf is never put
	 * back); next stays 0, which now IS the NULL terminator */
	((struct rte_mbuf *)buf)->refcnt = 1;
#else
	if (use_headroom) {
		enc_copy64(buf, m, RTE_MIN(need, hdr + save_buf_len));
	} else {
		/* no-headroom wire format: header+priv and payload are copied
		 * as two 64B-aligned segments, skipping the data_off headroom
		 * gap — the remote write shrinks by data_off bytes per packet
		 * while the wire layout stays identical. The copied header's
		 * data_off is preserved, so dec() locates the payload exactly
		 * as before and needs no knowledge of this mode. The writer
		 * caps the padded write at both buffer boundaries. */
		enc_copy64(buf, m, hdr);
		uint32_t space = RTE_MIN(avail - hdr, (uint32_t)save_buf_len);
		enc_copy64((char *)buf + hdr + m->data_off,
			   (char *)m + hdr + m->data_off,
			   RTE_MIN(RTE_ALIGN_CEIL((uint32_t)m->data_len, 64),
				   space - m->data_off));
	}
#endif

	m->next = save_next;
	m->pool = save_pool;
	m->buf_len = save_buf_len;
	/* return the FINAL ring element {pi, offset} — the same 8B
	 * encoding every ring carries, so the send path enqueues it
	 * as-is with no second encoding */
	return ub_ring_elem_pack((uint8_t)pi,
		ub_ring_buf_off(rte_ub_ring_get_data_buf_area(h, pi), buf));
}

/* free an ENCODED buffer chain: head elem = packed {pi, off}; the
 * remaining links live in each shm segment's header next field
 * (packed {pi, off} or 0). Every segment goes back to its owner's
 * queue data ring (exclusive) or the shared ring; there is no exclusive
 * allocation cache. */
static void
free_enc_chain(struct rte_ub_ring_handle *h, void *elem)
{
	while (elem) {
		uint8_t ni = (uint8_t)((uintptr_t)elem >> 56);
		uint64_t off = (uintptr_t)elem & 0x00FFFFFFFFFFFFFFULL;
		void *buf = ub_ring_buf_ptr(
			rte_ub_ring_get_data_buf_area(h, ni), off);
		struct rte_mbuf *m = buf;
		uint64_t nv = (uint64_t)(uintptr_t)m->next;
		rte_ub_ring_free_elem_cached(h, elem);
		elem = nv ? ub_ring_elem_pack((uint8_t)(nv >> 56),
				nv & 0x00FFFFFFFFFFFFFFULL) : NULL;
	}
}

/* Restore the fields enc() replaced with wire-only values, so the app
 * can read one wire segment in place. Used when the segment is local,
 * there is no rx mempool, or a remote copy could not be allocated. */
static void
dec_restore_one(struct rte_mbuf *m, struct rte_mempool *dp)
{
	/* enc() only changed next/pool/buf_len in the wire header; of
	 * those, next is linked later by dec() and buf_len already equals
	 * data_off + data_len (the wire buffer has no tailroom). Only the
	 * local buffer pointer and pool need restoring here. */
	m->buf_addr = (char *)m + sizeof(struct rte_mbuf) + m->priv_size;
	m->pool = dp;
}

/* Copy one remote wire segment into a freshly allocated local mbuf.
 * Copy the fixed mbuf header FIRST, then read priv/data_off/data_len from
 * the local copy. This turns the old sequence of remote scalar loads +
 * remote header copy into one fixed header read plus one payload read.
 * The wire `next` value stays in lm->next for the one-pass chain walker;
 * the caller overwrites it when linking the output chain. */
static bool
dec_copy_one(struct rte_mbuf *wm, struct rte_mbuf *lm,
	     struct rte_mempool *rx_mp, uint32_t room)
{
	void *l_buf_addr = lm->buf_addr;
	rte_iova_t l_iova = lm->buf_iova;
	uint16_t l_priv = lm->priv_size;
	char *l_dst = (char *)l_buf_addr + RTE_PKTMBUF_HEADROOM;
	uint32_t priv, copy_priv, hdr;

	RTE_BUILD_BUG_ON(sizeof(struct rte_mbuf) % 64 != 0);

	/* 1. fixed struct header first: all geometry below is local */
	enc_copy64(lm, wm, (uint32_t)sizeof(struct rte_mbuf));
	/* A sender may have prepended data into its headroom. If a normal
	 * local mbuf cannot hold that payload, use the mapped segment. */
	if (unlikely((uint32_t)lm->data_len + RTE_PKTMBUF_HEADROOM > room)) {
		lm->buf_addr = l_buf_addr;
		lm->buf_iova = l_iova;
		lm->priv_size = l_priv;
		lm->buf_len = room;
		lm->pool = rx_mp;
		lm->ol_flags = 0;
		rte_mbuf_refcnt_set(lm, 1);
		rte_pktmbuf_reset(lm);
		rte_pktmbuf_free(lm);
		return false;
	}
	priv = lm->priv_size;
	hdr = (uint32_t)sizeof(struct rte_mbuf) + priv;

	/* 2. priv area (usually zero); never write past the local priv
	 * area if the wire and local pool geometry differ. */
	copy_priv = RTE_MIN(priv, (uint32_t)l_priv);
	if (copy_priv)
		enc_copy64((char *)lm + sizeof(struct rte_mbuf),
			   (const char *)wm + sizeof(struct rte_mbuf),
			   copy_priv);

	/* Round up only if both the transmitted layout and RX room allow it. */
	uint32_t len = RTE_ALIGN_CEIL((uint32_t)lm->data_len, 64);
	if (unlikely((hdr + lm->data_off) % 64 ||
		     len + RTE_PKTMBUF_HEADROOM > room))
		len = lm->data_len;
	enc_copy64(l_dst, (const char *)wm + hdr + lm->data_off, len);

	/* 4. patch the local-only fields the struct copy clobbered.
	 * lm->next is intentionally left as the wire packed value. */
	lm->buf_addr = l_buf_addr;
	lm->buf_iova = l_iova;
	lm->priv_size = l_priv;
	lm->data_off = RTE_PKTMBUF_HEADROOM;
	lm->buf_len = room;
	lm->pool = rx_mp;
	lm->refcnt = 1;
	return true;
}

/* Decode the wire chain into mbufs the app can read. One pass: for a
 * remote segment, copy the fixed header first and read the wire next from
 * the local copy; for a local/zero-copy segment, read next from the wire.
 * Only provider handles receive; user handles are TX-only. */
static struct rte_mbuf *
dec(struct ub_ring_eth_queue *rq, void *elem)
{
	struct ub_ring_eth_internals *in = rq->internals;
	struct rte_ub_ring_handle *h = in->ub_ring_h;
	struct rte_mempool *dp = in->dummy_pool;
	struct rte_mbuf *head = NULL, *prev = NULL;
	uint32_t n = 0, room = 0;

	if (rq->rx_mp)
		room = rte_pktmbuf_data_room_size(rq->rx_mp);

	while (elem && n < UB_RING_ETH_MAX_SEGS) {
		uint8_t ni = ub_ring_elem_get_node(elem);
		uint64_t off = ub_ring_elem_get_offset(elem);
		struct rte_mbuf *wm = ub_ring_buf_ptr(
			rte_ub_ring_get_data_buf_area(h, ni), off);
		struct rte_mbuf *out;
		uint64_t next_wire;

		if (rq->rx_mp && !in->local_node[ni]) {
			struct rte_mbuf *lm = rte_pktmbuf_alloc(rq->rx_mp);

			if (lm && dec_copy_one(wm, lm, rq->rx_mp, room)) {
				/* dec_copy_one leaves the wire next in
				 * lm->next; read it before linking. */
				next_wire = (uint64_t)(uintptr_t)lm->next;
				out = lm;
				/* Stage the remote wire segment in the
				 * LOCAL dummy pool. rte_mempool_put() only
				 * stores the pointer; it never writes to
				 * remote shm. drain_worker later calls
				 * rte_eth_ub_ring_drain(), so the ub_ring
				 * return path keeps its single-producer
				 * contract. */
				rte_mempool_put(dp, wm);
			} else {
				UB_RING_ETH_FLOW_WARN("dec: local copy unavailable, "
						     "zero-copy fallback");
				next_wire = (uint64_t)(uintptr_t)wm->next;
				dec_restore_one(wm, dp);
				out = wm;
			}
		} else {
			next_wire = (uint64_t)(uintptr_t)wm->next;
			dec_restore_one(wm, dp);
			out = wm;
		}

		out->next = NULL;
		if (prev)
			prev->next = out;
		else
			head = out;
		prev = out;
		n++;

		if (!next_wire)
			break;
		if (n == UB_RING_ETH_MAX_SEGS) {
			UB_RING_ETH_LOG(ERR,
				"decode chain too long (%u), tail dropped",
				UB_RING_ETH_MAX_SEGS);
			break;
		}
		{
			uint8_t cni = (uint8_t)(next_wire >> 56);
			uint64_t coff = next_wire & 0x00FFFFFFFFFFFFFFULL;

			if (cni == ni && coff == off) {
				UB_RING_ETH_LOG(ERR,
					"self-referencing next: buf=%p ni=%u off=0x%" PRIx64,
					(void *)wm, cni, coff);
				break;
			}
			elem = ub_ring_elem_pack(cni, coff);
		}
	}

	if (!head)
		return NULL;
	head->nb_segs = (uint16_t)n;
	if (!head->pkt_len)
		head->pkt_len = head->data_len;
	return head;
}

static uint32_t
drn(struct ub_ring_eth_internals *in)
{
	struct rte_mempool *d;
	struct rte_ub_ring_handle *h;
	struct ub_ring_eth_return_pending *rp;
	uint32_t got = 0;

	if (!in || !in->dummy_pool || !in->ub_ring_h)
		return 0;
	d = in->dummy_pool;
	h = in->ub_ring_h;
	rp = &in->ret_pending;

	/* First drain the previous partially accepted burst. If the user
	 * request ring is still full, stop here and leave the rest of the
	 * dummy pool untouched (backpressure). */
	if (rp->len) {
		uint16_t s = rte_ub_ring_return_burst(h,
			rp->bufs + rp->head, rp->len);

		rp->head += s;
		rp->len -= s;
		if (rp->len == 0)
			rp->head = 0;
		got += s;
		if (rp->len)
			return got;
	}

	/* fixed-size all-or-nothing batches, no dependence on the pool
	 * internals: freed mbufs sit in the workers' per-lcore caches
	 * until they overflow into the ring; bypass the cache here
	 * (get_bulk would strand up to cache_size objects in this
	 * lcore's cache). A partial tail below one batch stays in the
	 * ring and is picked up once the next flush tops it up — the
	 * drain lcore loops this anyway */
	for (;;) {
		/* Dequeue directly into the pending array. If return_burst()
		 * accepts only a prefix, the unsent tail is already in place;
		 * just advance head/len. */
		if (rte_mempool_ops_dequeue_bulk(d, rp->bufs, 512) < 0)
			break;

		uint16_t s = rte_ub_ring_return_burst(h, rp->bufs, 512);

		got += s;
		if (s < 512) {
			rp->head = s;
			rp->len = 512 - s;
			break;
		}
		rp->head = 0;
		rp->len = 0;
		UB_RING_ETH_FLOW_N("drn", 512);
	}
	return got;
}

/* placeholder objects for the dummy pool live in a small anonymous
 * mapping (ordinary RAM, not hugepages). The pool is a pure counter:
 * dec() builds mbufs on wire-buffer memory and pktmbuf_free() only
 * parks pointers into this pool's ring, so the object area must NOT
 * scale with cap — with elt_size=0 it would still cost cap x cacheline
 * bytes of hugepage memory (~32GiB at cap=512M) for placeholders that
 * get drained at startup anyway. */
#define MKP_ANON_SIZE (1 << 16) /* 64KiB -> ~1024 placeholder objects */
static void
mkp_anon_free(__rte_unused struct rte_mempool_memhdr *memhdr, void *opaque)
{
	rte_mem_unmap(opaque, MKP_ANON_SIZE);
}

static struct rte_mempool *mkp(struct rte_ub_ring_handle *h)
{ /* MPSC: put side is MP (each worker's cache overflow flushes into the
   * ring), get side is SC (only the dedicated drain lcore — so the
   * ring backend dequeue is lock-free). cache_size=256 batches the
   * workers' frees so the hot pktmbuf_free path never takes the ring's
   * MP enqueue lock.
   * depth = 2x the aggregate data-ring depth: more than every
   * in-flight buffer can be freed at once, with headroom for drain
   * lcore scheduling lag */
	uint32_t total = rte_ub_ring_get_total_bufs(h);
	uint64_t cap = 2ull * total;
	if (cap > UINT32_MAX) cap = UINT32_MAX;
	UB_RING_ETH_LOG(INFO, "mkp: total data bufs=%u, pool cap=%llu",
		total, (unsigned long long)cap);
	if (total == 0) {
		UB_RING_ETH_LOG(ERR, "mkp: no provider data rings ready — "
			"cannot size dummy pool (2x data ring); dec() would restore "
			"a NULL pool and pktmbuf_free would crash");
		return NULL;
	}
	/* create_empty: only the pool header + internal ring are allocated
	 * now (ring depth = cap — the true bound on parked mbufs). The
	 * cap-sized object area is deliberately NOT pre-populated here:
	 * with elt_size=0 it would still cost cap x cacheline bytes of
	 * hugepage memory (~32GiB at cap=512M) and every placeholder gets
	 * drained below anyway — the previous rte_mempool_create(cap,...)
	 * died exactly there (rte_errno=2, hugepages exhausted). */
	struct rte_mempool *mp = rte_mempool_create_empty("ub_eth_dummy",
		(unsigned)cap, 0, 256, 0, rte_socket_id(),
		MEMPOOL_F_SC_GET | MEMPOOL_F_NO_IOVA_CONTIG);
	if (!mp) {
		UB_RING_ETH_LOG(ERR, "mkp: rte_mempool_create_empty(cap=%llu) "
			"failed rte_errno=%d (%s)", (unsigned long long)cap,
			rte_errno, rte_strerror(rte_errno));
		return NULL;
	}
	/* create_empty() in 20.11 leaves the ops index at zero. With all
	 * PMDs loaded, the first registered backend can be a hardware pool.
	 * Workers return pointers concurrently and only drn() dequeues. */
	int ret = rte_mempool_set_ops_byname(mp, "ring_mp_sc", NULL);
	if (ret < 0) {
		UB_RING_ETH_LOG(ERR, "mkp: ring_mp_sc unavailable: %s",
				rte_strerror(-ret));
		rte_mempool_free(mp);
		return NULL;
	}
	void *pa = rte_mem_map(NULL, MKP_ANON_SIZE, RTE_PROT_READ | RTE_PROT_WRITE,
		RTE_MAP_SHARED | RTE_MAP_ANONYMOUS, -1, 0);
	if (!pa) {
		UB_RING_ETH_LOG(ERR, "mkp: rte_mem_map(placeholder %u) failed "
			"rte_errno=%d (%s)", MKP_ANON_SIZE, rte_errno,
			rte_strerror(rte_errno));
		rte_mempool_free(mp);
		return NULL;
	}
	/* NO_IOVA_CONTIG: the anonymous area stays a single chunk (single
	 * free_cb call); the placeholders are never DMA'd */
	int np = rte_mempool_populate_virt(mp, pa, MKP_ANON_SIZE,
		rte_mem_page_size(), mkp_anon_free, pa);
	if (np <= 0) {
		UB_RING_ETH_LOG(ERR, "mkp: rte_mempool_populate_virt failed "
			"np=%d rte_errno=%d (%s)", np, rte_errno,
			rte_strerror(rte_errno));
		rte_mem_unmap(pa, MKP_ANON_SIZE);
		rte_mempool_free(mp);
		return NULL;
	}
	{
		unsigned int avail = rte_mempool_avail_count(mp);
		if (avail != (unsigned int)np)
			UB_RING_ETH_LOG(ERR, "mkp: pool created but populated "
				"partially: avail=%u np=%d", avail, np);
		/* drain all placeholder objects so only freed mbufs are
		 * ever retrieved. Dequeue straight from the ring (get_bulk
		 * would refill this lcore's cache with placeholders):
		 * fixed-size batches, then one-by-one for the tail.
		 * mempool ops contract: 0 = got n objects, <0 = empty */
		void *o[64];
		uint32_t drained = 0;
		for (;;) {
			if (rte_mempool_ops_dequeue_bulk(mp, o, 64) < 0)
				break;
			drained += 64;
		}
		for (;;) {
			if (rte_mempool_ops_dequeue_bulk(mp, o, 1) < 0)
				break;
			drained++;
		}
		if (drained != (uint32_t)np)
			UB_RING_ETH_LOG(ERR, "mkp: drain incomplete: drained=%u "
				"np=%d", drained, np);
		UB_RING_ETH_LOG(INFO, "mkp: dummy pool ready (cap=%llu "
			"drained=%u avail=%u)", (unsigned long long)cap,
			drained, rte_mempool_avail_count(mp));
	}
	rte_ub_ring_account_local_mmap(h, MKP_ANON_SIZE);
	return mp; }

/* Control-path release also covers probe failures after dummy creation. */
static void
free_dummy_pool(struct ub_ring_eth_internals *in)
{
	if (!in->dummy_pool)
		return;
	rte_ub_ring_account_local_mmap(in->ub_ring_h, -(int64_t)MKP_ANON_SIZE);
	rte_mempool_free(in->dummy_pool);
	in->dummy_pool = NULL;
}

static uint16_t eth_rx(void *q, struct rte_mbuf **b, uint16_t nb) {
	struct ub_ring_eth_queue *rq=q; struct ub_ring_eth_internals *in=rq->internals;
	struct rte_ub_ring_handle *h=in->ub_ring_h;
	/* Only provider handles receive; user handles are TX-only. */
	if (!in->is_provider)
		return 0;
	/* Provider handles stage freed buffers in the dummy pool and return
	 * them via rte_eth_ub_ring_drain(). */
	void *raw[UB_RING_ETH_MAX_BURST];
	uint16_t n=rte_ub_ring_recv_burst(h,rq->queue_id,raw,RTE_MIN(nb,UB_RING_ETH_MAX_BURST));
	/* raw[] carries PACKED {pi, offset} elements — dec() decodes them.
	 * Remote shm is non-cacheable, so the batch is decoded directly;
	 * the win comes from the one-pass decoder and header-first copy. */
	uint16_t out = 0;

	for (uint16_t i = 0; i < n; i++) {
		/* dec() decides per segment: local/zero-copy segments are
		 * decoded in place, remote segments are copied into
		 * rq->rx_mp mbufs. */
		struct rte_mbuf *m = dec(rq, raw[i]);
		if (m)
			b[out++] = m;
	}
	return out; }

static uint16_t eth_tx(void *q, struct rte_mbuf **m, uint16_t nb) {
	struct ub_ring_eth_queue *rq=q; struct ub_ring_eth_internals *in=rq->internals;
	struct rte_ub_ring_handle *h=in->ub_ring_h;
	/* User handles are TX-only; provider handles are RX-only. */
	if (in->is_provider)
		return 0;
	/* enc() produces the FINAL packed {pi, offset} ring elements —
	 * the send path enqueues them as-is, no second encoding */
	void *elems[nb]; uint16_t c=0;
	for(uint16_t i=0;i<nb;i++){
		void *e=enc(m[i],rq->provider_index,rq);
		if(!e)break;
		elems[c++]=e;
	}
	if(!c)
		return 0;
	/*
	 * Ownership model:
	 *  - sent buffers: ownership transferred to peer; peer returns
	 *    them via pktmbuf_free → drain → return ring → collect.
	 *  - unsent buffers (s < c): ownership still local, return to
	 *    local data ring. fail-fast send makes s ∈ {0, c}.
	 */
	uint16_t s = rte_ub_ring_is_mpmc_enabled(h)
		? rte_ub_ring_mp_send_burst(h, rq->queue_id, elems, c)
		: rte_ub_ring_send_burst(h, rq->queue_id, elems, c);
	if (s < c)
		UB_RING_ETH_LOSS_ADD("eth_tx", c - s, "send backpressure (freed to data ring)");
	for (uint16_t i = s; i < c; i++)
		free_enc_chain(h, elems[i]);
	if (s)
		UB_RING_ETH_FLOW_N("eth_tx", s);
	return s; }

static int eth_cfg(struct rte_eth_dev*d __rte_unused){return 0;}
static int eth_start(struct rte_eth_dev*d){d->data->dev_link.link_status=ETH_LINK_UP;return 0;}
static int eth_stop(struct rte_eth_dev*d){d->data->dev_started=0;d->data->dev_link.link_status=ETH_LINK_DOWN;return 0;}
static int eth_close(struct rte_eth_dev*d){struct ub_ring_eth_internals*in=d->data->dev_private;eth_stop(d);if(in->dummy_pool)drn(in);free_dummy_pool(in);d->data->mac_addrs=NULL;rte_free(in);d->data->dev_private=NULL;return 0;}
static int eth_info(struct rte_eth_dev*d,struct rte_eth_dev_info*i){struct ub_ring_eth_internals*in=d->data->dev_private;uint32_t t=rte_ub_ring_get_total_queues(in->ub_ring_h);i->max_mac_addrs=1;i->max_rx_pktlen=(uint32_t)-1;i->max_rx_queues=in->is_provider?(uint16_t)t:0;i->max_tx_queues=in->is_provider?0:(uint16_t)t;i->min_rx_bufsize=0;i->rx_offload_capa=DEV_RX_OFFLOAD_SCATTER;i->tx_offload_capa=DEV_TX_OFFLOAD_MULTI_SEGS;return 0;}
static int eth_rxq(struct rte_eth_dev *d, uint16_t q, uint16_t nb __rte_unused,
		unsigned int s __rte_unused, const struct rte_eth_rxconf *c __rte_unused,
		struct rte_mempool *p)
{
	struct ub_ring_eth_internals *in = d->data->dev_private;
	struct ub_ring_eth_queue *rq = &in->rx_queues[q];
	uint32_t t = rte_ub_ring_get_total_queues(in->ub_ring_h);

	if (q >= t)
		return -EINVAL;
	if (!in->is_provider) {
		UB_RING_ETH_LOG(ERR, "rxq%u: user handle is TX-only", q);
		return -EINVAL;
	}
	rq->queue_id = q;
	rq->provider_index = rte_ub_ring_queue_to_provider(in->ub_ring_h, q);
	rq->rx_mp = p;
	rq->internals = in;
	if (p) {
		/* Static capacity guarantee for the remote-copy path in
		 * dec(). The provider advertises the app mbuf size it was
		 * configured with (sizeof(rte_mbuf) + priv + data room);
		 * ub_dsm's own header/alignment is not part of that value,
		 * so the test is the same one the app used to size its
		 * mempool:
		 *   provider mbuf_size <= local hdr + local data room
		 * The decoder also checks the actual payload length for
		 * packets that have consumed some of their headroom. */
		uint32_t wesz = rte_ub_ring_get_data_elt_stride(in->ub_ring_h,
				rq->provider_index);
		uint32_t msz = rte_ub_ring_get_data_elt_size(in->ub_ring_h,
				rq->provider_index);
		uint32_t hdr = (uint32_t)sizeof(struct rte_mbuf) +
			rte_pktmbuf_priv_size(p);
		uint32_t room = rte_pktmbuf_data_room_size(p);

		rq->wire_elt_size = wesz;
		if (wesz <= UB_RING_BUF_HDR_SIZE || msz == 0) {
			UB_RING_ETH_LOG(ERR, "rxq%u: provider %u has no valid "
				"chunk geometry (stride=%u mbuf=%u)", q,
				rq->provider_index, wesz, msz);
			return -EINVAL;
		}
		if (msz > hdr + room) {
			UB_RING_ETH_LOG(ERR, "rxq%u: provider mbuf size %u vs "
				"rx mbuf (hdr %u + room %u) — remote RX copy of "
				"the largest wire segment would overflow; enlarge "
				"the rx mempool or shrink chunk_elt_size",
				q, msz, hdr, room);
			return -EINVAL;
		}
	} else {
		rq->wire_elt_size = 0;
	}
	d->data->rx_queues[q] = rq;
	return 0;
}

static int eth_txq(struct rte_eth_dev *d, uint16_t q, uint16_t nb __rte_unused,
		unsigned int s __rte_unused, const struct rte_eth_txconf *c __rte_unused)
{
	struct ub_ring_eth_internals *in = d->data->dev_private;
	struct ub_ring_eth_queue *tq = &in->tx_queues[q];
	uint32_t t = rte_ub_ring_get_total_queues(in->ub_ring_h);

	if (q >= t)
		return -EINVAL;
	if (in->is_provider) {
		UB_RING_ETH_LOG(ERR, "txq%u: provider handle is RX-only", q);
		return -EINVAL;
	}
	tq->queue_id = q;
	tq->provider_index = rte_ub_ring_queue_to_provider(in->ub_ring_h, q);
	tq->wire_elt_size = rte_ub_ring_get_data_elt_stride(in->ub_ring_h,
			tq->provider_index);
	tq->internals = in;
	d->data->tx_queues[q] = tq;
	return 0;
}
static int eth_link(struct rte_eth_dev*d __rte_unused,int w __rte_unused){return 0;}
static int eth_stats(struct rte_eth_dev*d,struct rte_eth_stats*s){(void)d;memset(s,0,sizeof(*s));return 0;}
static int eth_sreset(struct rte_eth_dev*d){(void)d;return 0;}
static int eth_ok(struct rte_eth_dev*d __rte_unused){return 0;}
static int eth_ma(struct rte_eth_dev*d __rte_unused,struct rte_ether_addr*a __rte_unused,uint32_t i __rte_unused,uint32_t p __rte_unused){return 0;}
static void eth_mr(struct rte_eth_dev*d __rte_unused,uint32_t i __rte_unused){}
static int eth_ld(struct rte_eth_dev*d){d->data->dev_link.link_status=ETH_LINK_DOWN;return 0;}
static int eth_lu(struct rte_eth_dev*d){d->data->dev_link.link_status=ETH_LINK_UP;return 0;}

/* DPDK 20.11 calls these on reconfiguration, including for a disabled
 * direction. Queue storage is embedded in dev_private and freed at close. */
static void
eth_queue_release(void *q __rte_unused)
{
}

static const struct eth_dev_ops eth_ops={
	.rx_queue_release=eth_queue_release,.tx_queue_release=eth_queue_release,
	.dev_configure=eth_cfg,.dev_start=eth_start,.dev_stop=eth_stop,.dev_close=eth_close,
	.dev_infos_get=eth_info,.rx_queue_setup=eth_rxq,.tx_queue_setup=eth_txq,
	.link_update=eth_link,.stats_get=eth_stats,.stats_reset=eth_sreset,
	.mac_addr_add=eth_ma,.mac_addr_remove=eth_mr,
	.promiscuous_enable=eth_ok,.promiscuous_disable=eth_ok,
	.allmulticast_enable=eth_ok,.allmulticast_disable=eth_ok,
	.dev_set_link_up=eth_lu,.dev_set_link_down=eth_ld,
};

static int parse_addr(const char *k __rte_unused, const char *v, void *extra)
{ *(void **)extra = (void *)(uintptr_t)strtoull(v, NULL, 0); return 0; }

static int
vdev_probe(struct rte_vdev_device *vdev)
{
	struct rte_kvargs *kv = rte_kvargs_parse(rte_vdev_device_args(vdev), NULL);
	void *hp = NULL;
	if (kv) { rte_kvargs_process(kv, "addr", parse_addr, &hp); rte_kvargs_free(kv); }
	if (!hp) return -EINVAL;

	const char *dn = rte_vdev_device_name(vdev);

	struct rte_ub_ring_handle *h = hp;
	uint32_t nq = rte_ub_ring_get_total_queues(h);
	struct ub_ring_eth_internals *in = rte_zmalloc_socket(NULL, sizeof(*in), 0, rte_socket_id());
	if (!in) return -ENOMEM;
	in->ub_ring_h = h;
	in->is_provider = rte_ub_ring_is_provider(h) > 0;
	/* The provider keeps a dummy pool for zero-copy local buffers.
	 * The user side has no dummy pool; its RX path always copies into
	 * the application mempool. */
	in->dummy_pool = in->is_provider ? mkp(h) : NULL;
	/* cache which endpoints are backed by THIS node. dec() uses the
	 * table to decide between zero-copy and RX copy. TX borrowing does
	 * not need locality: all providers share one chunk geometry. One
	 * comparison per peer here, then the hot path only reads the
	 * table. */
	for (uint32_t i = 0; i < rte_ub_ring_get_nb_nodes(h); i++)
		in->local_node[i] = rte_ub_ring_node_is_local(h, i) > 0;
	in->use_headroom = false; /* Skip writing the headroom gap. */
	if (in->is_provider && !in->dummy_pool) {
		UB_RING_ETH_LOG(ERR, "vdev_probe: provider dummy pool creation "
			"failed (see mkp log above) — aborting probe; the data "
			"path cannot run with a NULL pool (dec() would restore a "
			"NULL m->pool and pktmbuf_free would crash)");
		rte_free(in);
		return -ENOMEM;
	}

	void **rxq = rte_calloc_socket(NULL, nq, sizeof(void *), 0, rte_socket_id());
	void **txq = rte_calloc_socket(NULL, nq, sizeof(void *), 0, rte_socket_id());
	if (!rxq || !txq) { rte_free(rxq); rte_free(txq); free_dummy_pool(in); rte_free(in); return -ENOMEM; }
	for (uint32_t i = 0; i < nq; i++) {
		uint32_t pi = rte_ub_ring_queue_to_provider(h, i);

		in->rx_queues[i].queue_id = i;
		in->rx_queues[i].provider_index = pi;
		in->rx_queues[i].wire_elt_size =
			rte_ub_ring_get_data_elt_stride(h, pi);
		in->rx_queues[i].internals = in;
		in->tx_queues[i].queue_id = i;
		in->tx_queues[i].provider_index = pi;
		in->tx_queues[i].wire_elt_size =
			rte_ub_ring_get_data_elt_stride(h, pi);
		in->tx_queues[i].internals = in;
	}
	struct rte_eth_dev *ed = rte_eth_dev_allocate(dn);
	if (!ed) { rte_free(rxq); rte_free(txq); free_dummy_pool(in); rte_free(in); return -ENODEV; }
	ed->data->rx_queues = rxq; ed->data->tx_queues = txq;
	ed->data->nb_rx_queues = (uint16_t)nq; ed->data->nb_tx_queues = (uint16_t)nq;
	ed->data->dev_private = in; ed->data->numa_node = rte_socket_id();
	ed->data->promiscuous = 1; ed->data->all_multicast = 1;
	ed->data->dev_flags |= RTE_ETH_DEV_AUTOFILL_QUEUE_XSTATS;
	for (uint32_t i = 0; i < nq; i++) {
		ed->data->rx_queues[i] = &in->rx_queues[i];
		ed->data->tx_queues[i] = &in->tx_queues[i];
	}
	in->address = (struct rte_ether_addr){ .addr_bytes = {0x02} };
	ed->data->mac_addrs = &in->address;
	ed->data->dev_link = (struct rte_eth_link){
		.link_speed = ETH_SPEED_NUM_10G, .link_duplex = ETH_LINK_FULL_DUPLEX,
		.link_status = ETH_LINK_DOWN, .link_autoneg = ETH_LINK_FIXED,
	};
	ed->device = &vdev->device;
	ed->dev_ops = &eth_ops;
	ed->rx_pkt_burst = eth_rx;
	ed->tx_pkt_burst = eth_tx;
	rte_eth_dev_probing_finish(ed);
	return 0;
}

static int vdev_remove(struct rte_vdev_device *vdev)
{
	const char *n = rte_vdev_device_name(vdev);
	struct rte_eth_dev *ed = rte_eth_dev_allocated(n);
	if (!ed) return 0;
	eth_close(ed);
	rte_eth_dev_release_port(ed);
	return 0;
}

static struct rte_vdev_driver vdrv = { .probe = vdev_probe, .remove = vdev_remove };
RTE_PMD_REGISTER_VDEV(net_ub_ring, vdrv);

int
rte_eth_ub_ring_attach(const char *name, struct rte_ub_ring_handle *h)
{
	char vname[64], args[32];
	int ret;

	ret = snprintf(vname, sizeof(vname), "net_ub_ring_%s", name);
	if (ret >= (int)sizeof(vname)) { rte_errno = ENAMETOOLONG; return -1; }

	snprintf(args, sizeof(args), "addr=%p", (void *)h);

	ret = rte_vdev_init(vname, args);
	if (ret) return -1;

	uint16_t pid;
	ret = rte_eth_dev_get_port_by_name(vname, &pid);
	return ret ? -1 : (int)pid;
}

unsigned int
rte_eth_ub_ring_drain(int port_id)
{
	if (port_id < 0 || port_id >= RTE_MAX_ETHPORTS)
		return 0;
	struct rte_eth_dev *d = &rte_eth_devices[port_id];
	if (!d->data || !d->data->dev_private)
		return 0;
	struct ub_ring_eth_internals *in = d->data->dev_private;
	return drn(in);
}

int
rte_eth_ub_ring_set_headroom(int port_id, bool use_headroom)
{
	if (port_id < 0 || port_id >= RTE_MAX_ETHPORTS)
		return -EINVAL;
	struct rte_eth_dev *d = &rte_eth_devices[port_id];
	if (!d->data || !d->data->dev_private)
		return -EINVAL;
	struct ub_ring_eth_internals *in = d->data->dev_private;
	in->use_headroom = use_headroom;
	return 0;
}
