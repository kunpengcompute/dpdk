/* SPDX-License-Identifier: BSD-3-Clause */

#ifndef RTE_UB_MEMPOOL_RING_H
#define RTE_UB_MEMPOOL_RING_H

/**
 * @file
 *
 * ub_mempool_ring: a process-local SPSC ring carrying mbuf pointers.
 * The producer either forwards raw mbufs as-is (copy=false) or copies
 * their contents into ub_mempool chunks (copy=true); the consumer frees
 * them with rte_pktmbuf_free() and m->pool routes raw/UB automatically.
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
};

struct rte_ub_mempool_ring;

struct rte_ub_mempool_ring *
rte_ub_mempool_ring_create(struct rte_mempool *mp,
			   const struct rte_ub_mempool_ring_cfg *cfg);

void rte_ub_mempool_ring_destroy(struct rte_ub_mempool_ring *q);

/**
 * Enqueue up to n mbufs.  Returns the number actually enqueued (m).
 *
 * copy=false: the m enqueued mbufs are transferred to the consumer; the
 *             remaining n-m stay with the caller.
 *
 * copy=true:  every input is copied into ub_mempool chunks (even if it is
 *             already a UB mbuf).  For the m enqueued entries the original
 *             input (raw or UB) is freed by the library; for the n-m
 *             entries the original stays with the caller and the prepared
 *             UB copies are freed.  A failed conversion falls back to the
 *             original input (raw stays raw, UB stays UB); it never rolls
 *             back the whole burst.
 */
uint16_t rte_ub_mempool_ring_send_burst(struct rte_ub_mempool_ring *q,
					struct rte_mbuf **mbufs,
					uint16_t n, int copy);

/**
 * Dequeue up to max mbuf heads.  Ownership is transferred to the caller;
 * the application frees each head with rte_pktmbuf_free().
 */
uint16_t rte_ub_mempool_ring_recv_burst(struct rte_ub_mempool_ring *q,
					struct rte_mbuf **mbufs,
					uint16_t max);

#ifdef __cplusplus
}
#endif

#endif /* RTE_UB_MEMPOOL_RING_H */
