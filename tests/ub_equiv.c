/* SPDX-License-Identifier: BSD-3-Clause
 * Two providers, no users. Only the SDK and the hostnames are simulated.
 */
#include <assert.h>
#include <errno.h>
#include <stdio.h>
#include <string.h>
#include <unistd.h>

#include <rte_eal.h>
#include <rte_mbuf.h>
#include <rte_pause.h>
#include <rte_ub_mempool.h>
#include <rte_ub_mempool_ring.h>

#define PAYLOAD 159
#define ROOM (RTE_PKTMBUF_HEADROOM + PAYLOAD)
#define PRIV 8

static const char *host;
static struct rte_mempool *mp, *raw;

int gethostname(char *name, size_t len)
{
	return snprintf(name, len, "%s", host) >= (int)len ? -1 : 0;
}

static struct rte_mbuf *packet(uint8_t value)
{
	struct rte_mbuf *m = rte_pktmbuf_alloc(raw);
	assert(m);
	void *data = rte_pktmbuf_append(m, PAYLOAD);
	assert(data);
	memset(data, value, PAYLOAD);
	memset(rte_mbuf_to_priv(m), value + 1, PRIV);
	return m;
}

static void check_segment(struct rte_mbuf *m, struct rte_mempool *pool, uint8_t value)
{
	assert(m && m->pool == pool && m->data_len == PAYLOAD);
	assert((uintptr_t)m % _Alignof(struct rte_mbuf) == 0);
	assert(rte_mbuf_refcnt_read(m) == 1);
	for (unsigned i = 0; i < PAYLOAD; i++)
		assert(rte_pktmbuf_mtod(m, uint8_t *)[i] == value);
	for (unsigned i = 0; i < PRIV; i++)
		assert(((uint8_t *)rte_mbuf_to_priv(m))[i] == value + 1);
}

static void refill(unsigned total)
{
	struct rte_ub_mempool_supply_stats s;
	do {
		assert(rte_ub_mempool_supply_run(mp) >= 0);
		assert(!rte_ub_mempool_supply_get_stats(mp, &s));
		rte_pause();
	} while (s.outstanding || s.local_free < UB_SB_CHUNKS);
	assert(s.local_free == UB_SB_CHUNKS && s.granted_chunks == total);
	assert(!s.nomem && !s.request_failures && !s.response_errors);
	assert(!rte_ub_mempool_supply_set_active(mp, 0));
}

static void test_ring(struct rte_ub_mempool_ring *q)
{
	struct rte_ub_mempool_ring_occupancy occ;
	struct rte_ub_mempool_ring_observation obs;
	struct rte_mbuf *in[8], *out[8];

	for (unsigned i = 0; i < 8; i++)
		in[i] = packet(i);
	assert(rte_ub_mempool_ring_send_burst_auto(q, in, 2) == 2);
	assert(rte_ub_mempool_ring_send_burst_observed(q, in + 2, 6, -1, &obs) == 5);
	assert(obs.copy_changed && obs.copy_mode && obs.used_before == 2);
	assert(obs.used_after == 7 && obs.converted == 6 && obs.ring_dropped == 1);
	assert(obs.remote_ub_pkts == 5 && obs.remote_ub_bytes == 5 * PAYLOAD);
	assert(obs.first_remote_owner == 1);
	check_segment(in[7], raw, 7); /* Unsent tail is still caller-owned. */
	assert(!rte_ub_mempool_ring_get_occupancy(q, &occ));
	assert(occ.used == 7 && occ.depth == 8);
	assert(rte_ub_mempool_ring_recv_burst(q, out, 8) == 7);
	for (unsigned i = 0; i < 7; i++) {
		check_segment(out[i], raw, i);
		rte_pktmbuf_free(out[i]);
	}
	assert(rte_ub_mempool_ring_send_burst_pressure(q, in + 7, 1, -1, &occ) == 1);
	assert(!occ.used && occ.depth == 8);
	assert(rte_ub_mempool_ring_recv_burst(q, out, 1) == 1 && out[0] == in[7]);
	rte_pktmbuf_free(out[0]);
}

/* The remote segment fits in the UB pool but not in the smaller
 * receive pool. The original UB mbuf must remain valid and recyclable. */
static void test_small_room(void)
{
	const struct rte_ub_mempool_ring_cfg cfg = {
		.name = "small", .depth = 8, .socket_id = SOCKET_ID_ANY,
	};
	struct rte_mempool *small = rte_pktmbuf_pool_create("small", 31, 0,
			PRIV, ROOM - 1, SOCKET_ID_ANY);
	assert(small);
	struct rte_ub_mempool_ring *q = rte_ub_mempool_ring_create(mp, small, &cfg);
	struct rte_mbuf *m = packet(45);

	assert(q && rte_ub_mempool_ring_send_burst(q, &m, 1, 1) == 1);
	assert(rte_ub_mempool_ring_recv_burst(q, &m, 1) == 1);
	check_segment(m, mp, 45);
	assert(!rte_ub_mempool_obj_is_local(mp, m));
	rte_pktmbuf_free(m);
	assert(rte_mempool_avail_count(small) == small->size);
	rte_ub_mempool_ring_destroy(q);
	rte_mempool_free(small);
}

static void borrower(int headroom)
{
	const struct rte_ub_mempool_supply_cfg supply = { .low = 1, .high = UB_SB_CHUNKS };
	struct rte_ub_mempool_ring_cfg cfg = {
		.name = "queue", .depth = 8, .socket_id = SOCKET_ID_ANY,
		.use_headroom = headroom,
	};
	struct rte_ub_mempool_reclaim_stats reclaim;
	struct rte_ub_mempool_stats stats;
	struct rte_ub_mempool_ring_observation obs;
	struct rte_ub_mempool_ring *q;
	struct rte_mbuf *m;
	void *held[UB_SB_CHUNKS - 1];

	assert(rte_ub_mempool_run(mp) == -EPERM);
	assert(rte_ub_mempool_borrow_observe_enable(mp, 8) == -EPERM);
	raw = rte_pktmbuf_pool_create("raw", 127, 0, PRIV, ROOM, SOCKET_ID_ANY);
	assert(raw);
	q = rte_ub_mempool_ring_create(mp, raw, &cfg);
	assert(q);
	assert(!rte_ub_mempool_supply_configure(mp, &supply));
	refill(UB_SB_CHUNKS);
	assert(!rte_mempool_get_bulk(mp, held, RTE_DIM(held)));
	for (unsigned i = 0; i < RTE_DIM(held); i++) {
		uint8_t owner;
		uint32_t chunk;
		assert(!rte_ub_mempool_obj_chunk(mp, held[i], &owner, &chunk));
		assert(!owner && chunk == i && rte_ub_mempool_obj_is_local(mp, held[i]));
		assert(rte_ub_mempool_chunk_obj(mp, owner, chunk) == held[i]);
		assert((uintptr_t)held[i] % _Alignof(struct rte_mbuf) == 0);
	}
	/* Copy child first. The last local chunk becomes the tail and the
	 * head must be borrowed. First prove a failed conversion rolls back. */
	m = packet(93);
	assert(!rte_pktmbuf_chain(m, packet(94)));
	assert(!rte_ub_mempool_ring_send_burst_observed(q, &m, 1, 1, &obs));
	assert(obs.conversion_failure == RTE_UB_MEMPOOL_RING_CONVERSION_NO_BUFFER);
	assert(obs.conversion_dropped == 1);
	check_segment(m->next, raw, 94);
	assert(!rte_ub_mempool_supply_set_active(mp, 1));
	/* Consume the last local object while the remote grant is pending. */
	void *last;
	assert(!rte_mempool_get(mp, &last) && rte_ub_mempool_obj_is_local(mp, last));
	refill(2 * UB_SB_CHUNKS);
	test_ring(q);
	test_small_room();
	rte_mempool_put(mp, last);
	assert(rte_ub_mempool_ring_send_burst(q, &m, 1, 1) == 1);
	assert(rte_ub_mempool_ring_recv_burst(q, &m, 1) == 1);
	assert(m->nb_segs == 2 && m->pkt_len == 2 * PAYLOAD);
	check_segment(m, raw, 93);
	check_segment(m->next, mp, 94);
	rte_pktmbuf_free(m);
	assert(!rte_ub_mempool_get_stats(mp, &stats));
	assert(stats.nb_active == 2 && stats.nb_empty_blocks == 1);
	assert(rte_ub_mempool_reclaim_run(mp, 0, 2) == 1);
	rte_mempool_put_bulk(mp, held, RTE_DIM(held));
	assert(rte_ub_mempool_reclaim_run(mp, 0, 2) == 1);
	assert(!rte_ub_mempool_reclaim_get_stats(mp, &reclaim));
	assert(!reclaim.active_blocks && !reclaim.failed_blocks && reclaim.submitted_blocks == 2);
	assert(rte_mempool_avail_count(raw) == raw->size);
	rte_ub_mempool_ring_destroy(q);
	rte_mempool_free(raw);
}

static void scheduler(void)
{
	struct rte_ub_mempool_borrow_event events[4];
	struct rte_ub_mempool_borrow_stats pair;

	assert(!rte_ub_mempool_borrow_observe_enable(mp, 8));
	do {
		assert(rte_ub_mempool_run(mp) >= 0);
		assert(!rte_ub_mempool_borrow_observe_get_pair(mp, 0, 0, &pair));
		rte_pause();
	} while (!pair.returned_chunks_total);
	assert(!rte_ub_mempool_borrow_observe_get_pair(mp, 0, 1, &pair));
	assert(!pair.held_chunks && !pair.lost_events && pair.episodes_total == 1);
	assert(pair.granted_chunks_total == UB_SB_CHUNKS);
	assert(pair.returned_chunks_total == pair.granted_chunks_total);
	assert(rte_ub_mempool_borrow_observe_get_events(mp, events, 4) == 2);
	assert(events[0].type == RTE_UB_MEMPOOL_BORROW_BEGIN);
	assert(events[1].type == RTE_UB_MEMPOOL_BORROW_END);
	assert(events[0].sequence < events[1].sequence);
}

int main(int argc, char **argv)
{
	const char *nodes[] = {"p1", "p0"};
	const struct rte_ub_mempool_cfg cfg = {
		.provider_nodes = nodes, .nb_providers = RTE_DIM(nodes),
		.region = "ubtest", .shm_prefix = "testub", .socket_id = SOCKET_ID_ANY,
		.nb_chunks = UB_SB_CHUNKS, .cache_size = UB_MEM_CACHE_DISABLED,
		.data_room = ROOM, .priv_size = PRIV,
	};
	host = argv[1];
	int headroom = !strcmp(argv[2], "headroom");
	assert(rte_eal_init(argc - 2, argv + 2) >= 0);
	mp = rte_ub_mempool_create(&cfg);
	assert(mp && rte_ub_mempool_get_nb_endpoints(mp) == 2);
	assert(rte_ub_mempool_get_endpoint_index(mp) == (unsigned)(host[1] - '0'));
	if (rte_ub_mempool_is_master(mp))
		scheduler();
	else
		borrower(headroom);
	rte_ub_mempool_stop(mp);
	assert(rte_ub_mempool_supply_run(mp) == -ESHUTDOWN);
	assert(!rte_ub_mempool_fini(mp));
	assert(!rte_eal_cleanup());
	return 0;
}
