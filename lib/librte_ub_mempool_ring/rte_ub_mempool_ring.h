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
 * chunks (copy=true); rte_ub_mempool_ring_send_burst_auto() picks between
 * the two from the ring occupancy.  The consumer can either receive those
 * mbufs directly or, when a raw pool is passed to
 * rte_ub_mempool_ring_create(), convert UB segments whose chunks live on
 * another physical node back into raw mbufs from that pool.  UB segments
 * owned by a provider on this node are kept as-is, so a returned chain may
 * mix UB and raw segments.  Either way m->pool routes the final free.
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

/* Default hysteresis for rte_ub_mempool_ring_send_burst_auto(). */
#define RTE_UB_MEMPOOL_RING_COPY_ENTER_PCT 20U
#define RTE_UB_MEMPOOL_RING_COPY_EXIT_PCT  15U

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
	/* Occupancy hysteresis for rte_ub_mempool_ring_send_burst_auto():
	 * copying starts when the ring occupancy rises above
	 * copy_enter_pct and stops when it falls below copy_exit_pct.
	 * Zero selects the default (20 / 15), so a zero-initialised cfg
	 * works unchanged.  copy_exit_pct must be smaller than
	 * copy_enter_pct. */
	uint32_t copy_enter_pct;
	uint32_t copy_exit_pct;
};

/* Optional per-burst observation; does not change send ownership rules. */
#define RTE_UB_MEMPOOL_RING_OBSERVE_API 1

enum rte_ub_mempool_ring_conversion_failure {
	RTE_UB_MEMPOOL_RING_CONVERSION_NONE = 0,
	RTE_UB_MEMPOOL_RING_CONVERSION_INDIRECT_OR_EXTERNAL,
	RTE_UB_MEMPOOL_RING_CONVERSION_PRIV_SIZE,
	RTE_UB_MEMPOOL_RING_CONVERSION_DEST_BOUNDS,
	RTE_UB_MEMPOOL_RING_CONVERSION_SOURCE_BOUNDS,
	RTE_UB_MEMPOOL_RING_CONVERSION_NO_BUFFER,
	RTE_UB_MEMPOOL_RING_CONVERSION_OBJECT_MAP,
	RTE_UB_MEMPOOL_RING_CONVERSION_INVALID_INPUT,
};

struct rte_ub_mempool_ring_observation {
	uint16_t requested;       /* original n */
	uint16_t considered;      /* n after the existing 256-head clamp */
	uint16_t accepted;
	uint16_t converted;       /* complete prepared chains, copy mode only */
	uint16_t conversion_dropped; /* considered - converted, copy mode only */
	uint16_t ring_dropped;    /* prepared/forwardable prefix - accepted */
	uint16_t input_dropped;   /* clamped or invalid input, not ring pressure */
	uint8_t copy_mode;
	uint8_t copy_changed;     /* auto hysteresis state changed in this call */
	uint8_t first_remote_owner; /* UINT8_MAX if none was accepted */
	enum rte_ub_mempool_ring_conversion_failure conversion_failure;
	uint32_t used_before;     /* concurrent-consumer occupancy snapshots */
	uint32_t used_after;
	uint32_t depth;           /* configured size, usable capacity depth-1 */
	/* Actual accepted packet heads, classified by their ring element.
	 * These packet-byte counters are not segment ownership counters: a
	 * multi-segment UB chain can contain several owners. In particular,
	 * remote_ub_bytes is the whole pkt_len of remote-headed packets. */
	uint32_t raw_pkts;
	uint32_t local_ub_pkts;
	uint32_t remote_ub_pkts;
	uint64_t raw_bytes;
	uint64_t local_ub_bytes;
	uint64_t remote_ub_bytes;
};

struct rte_ub_mempool_ring;

#define RTE_UB_MEMPOOL_RING_PRESSURE_API 2
struct rte_ub_mempool_ring_occupancy {
	uint32_t used;
	uint32_t depth; /* same configured depth used by copy hysteresis */
};
/* Concurrent-consumer snapshot, also usable by a control thread after sending
 * stops. No hysteresis or packet ownership is changed by this query.
 * API v2: bounded consistent tail sampling. Returns -EAGAIN if moving/stale
 * indices cannot be validated; output is unchanged on error. An unavailable
 * sample must not be interpreted as zero occupancy / safe to release. */
int rte_ub_mempool_ring_get_occupancy(const struct rte_ub_mempool_ring *q,
		struct rte_ub_mempool_ring_occupancy *occupancy);
/* Lightweight sending-owner snapshot, reusing the auto policy's pre-burst
 * sample. copy: -1 auto, 0 raw, 1 copy. Same ownership and drop-tail rules as
 * send_burst; no packet classification/observation overhead. */
uint16_t rte_ub_mempool_ring_send_burst_pressure(struct rte_ub_mempool_ring *q,
		struct rte_mbuf **mbufs, uint16_t n, int copy,
		struct rte_ub_mempool_ring_occupancy *occupancy);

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
 *                 unchanged.  If the raw pool is empty or too small, the
 *                 original UB chain is returned unchanged (with a
 *                 rate-limited warning), so no packet is dropped.  The pool
 *                 is owned by the application and must outlive the ring; it
 *                 must differ from mp.  NULL disables the conversion.
 * @param cfg      Ring name/depth/socket/headroom and copy-hysteresis
 *                 settings.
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
 * Enqueue up to n mbufs, choosing copy/no-copy from the ring occupancy.
 *
 * The occupancy is rte_ring_count() as a percentage of the ring depth and
 * is sampled once per call, before the burst is enqueued.  A hysteresis
 * keeps the mode stable near the thresholds: copying starts when the
 * occupancy rises above cfg->copy_enter_pct (default 20) and stops when it
 * falls below cfg->copy_exit_pct (default 15).  Between the two thresholds
 * the previous mode is kept.  A new ring starts in no-copy mode, matching
 * its empty state.
 *
 * The choice applies to the whole burst; the copy/no-copy ownership rules
 * are the same as rte_ub_mempool_ring_send_burst().  When the no-copy
 * branch is selected the caller must pass mbufs the consumer can resolve:
 * UB mbufs of the ring's mempool, or raw mbufs backed by memory both sides
 * map (same-node setups).  Otherwise the burst is enqueued as raw
 * pointers, which only works when that memory is shared.
 *
 * @return The number of mbufs actually enqueued, as send_burst().
 */
uint16_t rte_ub_mempool_ring_send_burst_auto(struct rte_ub_mempool_ring *q,
					     struct rte_mbuf **mbufs,
					     uint16_t n);

/**
 * Send with optional per-burst observation. copy=-1 selects auto, 0/1
 * selects fixed no-copy/copy. Other values are invalid. An observation is
 * reset each call. requested = accepted + conversion_dropped +
 * ring_dropped + input_dropped. The "dropped" fields describe the unsent
 * caller-owned tail; the library does not free that tail and the caller
 * may retry it. No failed conversion falls back to raw. Passing obs=NULL
 * performs no extra packet-length or owner-locality reads.
 */
uint16_t rte_ub_mempool_ring_send_burst_observed(
		struct rte_ub_mempool_ring *q, struct rte_mbuf **mbufs,
		uint16_t n, int copy,
		struct rte_ub_mempool_ring_observation *obs);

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
