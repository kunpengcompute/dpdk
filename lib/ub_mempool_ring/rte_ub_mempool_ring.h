/* SPDX-License-Identifier: BSD-3-Clause */

#ifndef RTE_UB_MEMPOOL_RING_H
#define RTE_UB_MEMPOOL_RING_H

/**
 * @file
 *
 * ub_mempool_ring: a process-local SPSC ring carrying 8B tagged elements.
 * An element is either a raw mbuf pointer (tag bit set) or a packed
 * {provider, chunk} pair for a UB mbuf (tag bit clear).  The packed form
 * lets the consumer identify raw vs UB and the owning node without reading
 * m->pool or walking provider address ranges.  The producer either forwards
 * raw mbufs as-is (copy=false) or copies their contents into ub_mempool
 * chunks (copy=true).  The consumer can either receive those mbufs directly
 * or, when a raw pool is passed to rte_ub_mempool_ring_create(), convert UB
 * segments whose chunks live on another physical node back into raw mbufs
 * from that pool.  UB segments owned by a provider on this node are kept
 * as-is, so a returned chain may mix UB and raw segments.  Either way
 * m->pool routes the final free.
 *
 * The application owns the producer and consumer threads.  One ring has
 * exactly one producer and one consumer.
 */

#include <stdint.h>

#include <rte_mbuf.h>
#include <rte_mempool.h>

#ifdef __cplusplus
extern "C" {
#endif

struct rte_ub_mempool_ring_cfg {
	const char *name;   /* required, unique in this process */
	uint32_t depth;     /* power of two, >= 2 */
	int socket_id;      /* -1 -> SOCKET_ID_ANY */
	/* Nonzero when the application writes into the mbuf headroom
	 * (e.g. rte_pktmbuf_prepend): the copy then writes header + priv +
	 * headroom + data in one shot.  Zero skips the headroom gap and
	 * copies header+priv and payload as two segments.  The wire layout
	 * is identical either way (data_off is preserved). */
	int use_headroom;
};

struct rte_ub_mempool_ring;

/**
 * Create a ring bound to a UB mempool and an optional RX raw mempool.
 *
 * @param mp       UB mempool that copy=true sends into and that identifies
 *                 UB mbufs on receive.
 * @param raw_mp   Optional raw mbuf pool.  When non-NULL,
 *                 rte_ub_mempool_ring_recv_burst() walks each dequeued UB
 *                 chain: segments whose chunks live on this physical node
 *                 are kept as-is, and segments from another node are copied
 *                 into raw mbufs allocated from this pool and released back
 *                 to the UB pool.  The returned chain may therefore mix UB
 *                 and raw segments, and m->pool routes the free of each
 *                 segment.  Mbufs that do not belong to mp are returned
 *                 unchanged.  If the raw pool is temporarily empty the
 *                 original UB chain is returned unchanged (with a
 *                 rate-limited warning), so no packet is dropped.  The pool
 *                 is owned by the application and must outlive the ring; it
 *                 must differ from mp.  NULL disables the conversion.
 * @param cfg      Ring name/depth/socket/headroom settings.
 *
 * @return The ring handle, or NULL with rte_errno set.
 */
struct rte_ub_mempool_ring *
rte_ub_mempool_ring_create(struct rte_mempool *mp,
			   struct rte_mempool *raw_mp,
			   const struct rte_ub_mempool_ring_cfg *cfg);

void rte_ub_mempool_ring_destroy(struct rte_ub_mempool_ring *q);

/**
 * Enqueue up to n mbufs.  Returns the number actually enqueued (m).
 *
 * copy=false: the m enqueued mbufs are transferred to the consumer; the
 *             remaining n-m stay with the caller.
 *
 * copy=true:  inputs are copied into ub_mempool chunks (even if already UB
 *             mbufs) until the first conversion failure, then conversion
 *             stops.  Only the successfully converted prefix is enqueued.
 *             For the m enqueued entries the original input is freed by the
 *             library; the n-m inputs from index m onward stay with the
 *             caller, and any prepared UB copies that were not enqueued are
 *             freed.  There is no raw fallback for a failed conversion.
 *
 * An incomplete send (m < n), whether caused by a conversion failure or a
 * full ring, is reported with a rate-limited warning.
 */
uint16_t rte_ub_mempool_ring_send_burst(struct rte_ub_mempool_ring *q,
					struct rte_mbuf **mbufs,
					uint16_t n, int copy);

/**
 * Dequeue up to max mbuf heads.  Ownership is transferred to the caller;
 * the application frees each head with rte_pktmbuf_free().
 *
 * If a raw mempool was passed to rte_ub_mempool_ring_create(), UB segments
 * whose chunks live on another physical node are converted to raw mbufs
 * before being returned; UB segments owned by a provider on this node are
 * kept as-is.  A returned chain may mix UB and raw segments.
 */
uint16_t rte_ub_mempool_ring_recv_burst(struct rte_ub_mempool_ring *q,
					struct rte_mbuf **mbufs,
					uint16_t max);

#ifdef __cplusplus
}
#endif

#endif /* RTE_UB_MEMPOOL_RING_H */
