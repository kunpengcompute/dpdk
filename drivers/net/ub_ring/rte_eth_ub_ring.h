/* SPDX-License-Identifier: BSD-3-Clause */

#ifndef RTE_ETH_UB_RING_H
#define RTE_ETH_UB_RING_H

#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <rte_ethdev.h>

struct rte_ub_ring_handle;

#ifdef __cplusplus
extern "C" {
#endif

/**
 * Attach ub_ring handle to an ethdev port.
 *
 * Builds a devargs string and calls rte_dev_probe() internally.
 * The PMD vdev probe handles the rest. dev->device is properly set.
 *
 * Provider handles allocate a PMD-internal dummy pool and are RX-only.
 * User handles are TX-only: they do not allocate a dummy pool, do not
 * need an RX mempool, and reject RX queue setup.
 *
 * @param name  ethdev port name
 * @param h     ub_ring handle
 * @return port_id on success, -1 on error
 */
int rte_eth_ub_ring_attach(const char *name, struct rte_ub_ring_handle *h);

/**
 * Drain all freed mbufs from the port's dummy mempool back to their
 * owners (batched, one bulk enqueue per batch).
 *
 * On a provider handle the buffers are packed and written to the user's
 * request ring (the user's collect lcore routes them back to the owning
 * provider's local data ring). User handles are TX-only and have no
 * dummy pool, so this function is a no-op for a user handle.
 *
 * Provider RX workers free mbufs into their per-lcore caches; only the
 * overflow reaches the pool ring, which is what this function consumes.
 * Run it in a loop on a dedicated lcore so buffers keep flowing back
 * while the workers only receive.
 *
 * @param port_id  port returned by rte_eth_ub_ring_attach()
 * @return number of buffers returned (0 = nothing to drain / idle)
 */
unsigned int rte_eth_ub_ring_drain(int port_id);

/**
 * Set the wire-format headroom mode for this port (TX path).
 *
 * When false (default) the payload is packed right after the mbuf
 * header — the headroom gap (data_off) is NOT copied into the shared
 * buffer, shrinking the remote write by data_off bytes per packet.
 * When true, the legacy layout (header + headroom gap + payload) is
 * kept. The copied header always describes its own layout, so the RX
 * side needs no knowledge of this mode.
 * Call after rte_eth_ub_ring_attach(), before rte_eth_dev_start().
 *
 * @param port_id        port returned by rte_eth_ub_ring_attach()
 * @param use_headroom   true = keep copying the headroom gap
 * @return 0 on success, -EINVAL on bad port
 */
int rte_eth_ub_ring_set_headroom(int port_id, bool use_headroom);

#ifdef __cplusplus
}
#endif

#endif
