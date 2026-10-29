/* SPDX-License-Identifier: BSD-3-Clause */

#ifndef RTE_UB_MEMPOOL_H
#define RTE_UB_MEMPOOL_H

/**
 * @file
 *
 * ub_mempool: a process-local rte_mempool backed by the provider chunk
 * region of ub_dsm.  Every endpoint in the ub_dsm instance is a provider;
 * one endpoint is elected master (the largest provider endpoint index) and
 * owns the global super-block free list.  A process allocates a whole
 * super-block from the master, tracks its chunks with a local bitmap, and
 * returns the block when all of its chunks are free again.
 *
 * Application contract (v1, deliberately small):
 *  - one ub_mempool per process;
 *  - the application creates the ub_dsm provider handle and completes
 *    phase 2 before calling rte_ub_mempool_create();
 *  - only the master process starts a thread that calls
 *    rte_ub_mempool_run(); a pool has at most one ALLOC outstanding, but
 *    FREE is always allowed;
 *  - on shutdown call rte_ub_mempool_stop() before joining worker threads,
 *    so a worker blocked waiting for a master ALLOC response returns
 *    -ESHUTDOWN; then call rte_ub_mempool_fini();
 *  - before rte_ub_mempool_fini(), the application must have joined all
 *    worker threads; no thread may be inside rte_mempool_get/put.  The
 *    library does not reconcile an in-flight ALLOC at fini;
 *  - rte_ub_mempool_fini() is the only destructor.  Do not call
 *    rte_mempool_free() directly.
 */

#include <stdint.h>

#include <rte_mempool.h>

#include <rte_ub_dsm.h>

#ifdef __cplusplus
extern "C" {
#endif

/* Super-block size in chunks.  It is a compile-time constant because the
 * local descriptor keeps a single 64-bit bitmap; runtime metadata carries
 * the same value so peers can reject a mismatch. */
#ifndef UB_SB_CHUNKS
#define UB_SB_CHUNKS 64
#endif
#if UB_SB_CHUNKS > 64
#error "UB_SB_CHUNKS must be <= 64"
#endif
#if UB_SB_CHUNKS < 2
#error "UB_SB_CHUNKS must be >= 2"
#endif
#if (UB_SB_CHUNKS & (UB_SB_CHUNKS - 1)) != 0
#error "UB_SB_CHUNKS must be a power of two"
#endif

#define UB_MEM_CACHE_SIZE   (UB_SB_CHUNKS - 1U)
#define UB_MEM_RETRY_MAX    1000U /* request-ring enqueue retries */
#define UB_MEM_RUN_BURST    64U   /* messages per request ring per run() */
#define UB_MEM_RING_MAX_BURST 256U

/* Control protocol opcodes (64B messages in ub_dsm request/response rings). */
#define UB_MEM_OP_ALLOC      1U
#define UB_MEM_OP_ALLOC_RESP 2U
#define UB_MEM_OP_FREE       3U

#define UB_MEM_OK            0U
#define UB_MEM_ENOMEM        1U

struct rte_ub_mempool_cfg {
	const char *name;      /* NULL -> "ub_mp_<endpoint_index>" */
	int socket_id;         /* -1 -> SOCKET_ID_ANY */
	uint32_t cache_size;   /* 0 -> UB_MEM_CACHE_SIZE (63) */
	uint32_t retry_max;    /* 0 -> UB_MEM_RETRY_MAX (1000) */
	uint16_t priv_size;    /* per-mbuf private data, RTE_MBUF_PRIV_ALIGN */
	uint16_t data_room;    /* per-mbuf data room */
};

/**
 * Compute the per-mbuf element size that must be passed to ub_dsm as
 * provider_cfg.chunk_elt_size BEFORE rte_ub_dsm_provider_init().
 *
 * Returns 0 on invalid input (priv_size not aligned, data_room 0, or
 * overflow).  The value is sizeof(struct rte_mbuf) + priv_size +
 * data_room, i.e. the same elt_size rte_pktmbuf_pool_create() would use.
 */
uint32_t rte_ub_mempool_elt_size(const struct rte_ub_mempool_cfg *cfg);

/**
 * Create the process-local UB mempool.
 *
 * The ub_dsm handle must already have completed phase 2.  All endpoints
 * must be providers, nb_users must be 0, every provider must advertise the
 * same chunk_elt_size, and each provider's chunk_count must be a multiple
 * of UB_SB_CHUNKS.  Super-block geometry is owned by this library; ub_dsm
 * only exposes raw chunk geometry.
 *
 * @return mempool pointer on success, NULL on error (rte_errno set).
 */
struct rte_mempool *
rte_ub_mempool_create(struct rte_ub_dsm_handle *h,
		      const struct rte_ub_mempool_cfg *cfg);

/** 1 if this process is the master, 0 otherwise. */
int rte_ub_mempool_is_master(struct rte_mempool *mp);

/**
 * Stop the data path without freeing the pool.
 *
 * Sets the stop flag consulted by ALLOC waits, FREE retries and run().
 * Blocked rte_mempool_get() calls return -ESHUTDOWN, and rte_ub_mempool_run()
 * returns -ESHUTDOWN.  The application should call this before joining its
 * worker threads, then call rte_ub_mempool_fini().
 *
 * Idempotent.  It only stores an atomic flag, so it is safe to call from a
 * signal handler as long as @p mp is still valid (the application must stop
 * signalling before rte_ub_mempool_fini() frees the pool).
 */
void rte_ub_mempool_stop(struct rte_mempool *mp);

/**
 * Master-side scheduler: one pass over every endpoint's request ring,
 * up to UB_MEM_RUN_BURST messages per ring.  Returns the number of
 * processed messages, or -ESHUTDOWN after stop.
 *
 * The application owns the thread; only the master calls this function,
 * and only one thread at a time.
 */
int rte_ub_mempool_run(struct rte_mempool *mp);

/**
 * Stop the master scheduler (if running), flush all per-lcore caches,
 * return fully-free super-blocks, and free the mempool.
 *
 * Call rte_ub_mempool_stop() first, then join all worker threads, then call
 * this function.  No thread may be inside rte_mempool_get/put when it runs
 * (see the file-level contract).
 *
 * @return 0 on success, negative on invalid state.
 */
int rte_ub_mempool_fini(struct rte_mempool *mp);

#ifdef __cplusplus
}
#endif

#endif /* RTE_UB_MEMPOOL_H */
