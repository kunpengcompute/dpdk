/* SPDX-License-Identifier: BSD-3-Clause
 * Three independent DPDK processes. Only the SDK and hostnames are simulated.
 */
#include <assert.h>
#include <stdio.h>
#include <string.h>
#include <unistd.h>

#include <rte_eal.h>
#include <rte_ethdev.h>
#include <rte_mbuf.h>
#include <rte_ub_ring.h>
#include <rte_eth_ub_ring.h>

static const char *host;
static const char *providers[] = {"p1", "p0"};
static const char *users[] = {"user"};

/* Exported by this test executable only, so DSM sees three distinct nodes. */
int gethostname(char *name, size_t len)
{
	return snprintf(name, len, "%s", host) >= (int)len ? -1 : 0;
}

#define COMMON \
	.provider_nodes = providers, .nb_providers = 2, \
	.user_nodes = users, .nb_users = 1, \
	.region = "ubtest", .shm_prefix = "testub", \
	.req_ring_esize = 8, .req_ring_depth = 4096, \
	.resp_ring_esize = 8, .resp_ring_depth = 32

static struct rte_ub_ring_handle *h;
static struct rte_mempool *mp;
static int port;
static bool super;
#define SEGMENTS (super ? 2560u : 1536u)
#define CHUNKS 2048u

static void setup_port(bool rx)
{
	struct rte_eth_conf conf = {0};

	port = rte_eth_ub_ring_attach(host, h);
	assert(port >= 0);
	assert(rte_eth_dev_configure(port, rx ? 1 : 0, rx ? 0 : 2, &conf) == 0);
	mp = rte_pktmbuf_pool_create("packets", 1023, 0, 0,
			RTE_MBUF_DEFAULT_BUF_SIZE, rte_socket_id());
	assert(mp);
	if (rx)
		assert(rte_eth_rx_queue_setup(port, 0, 128, rte_socket_id(), NULL, mp) == 0);
	assert(rte_eth_dev_start(port) == 0);
}

static void collect(unsigned int count)
{
	uint64_t n = 0;

	while (n < count)
		n += rte_ub_ring_collect(h);
	assert(n == count);
}

static void send_packets(void)
{
	struct rte_ub_ring_user_cfg cfg = {COMMON};
	void *held[2 * CHUNKS];
	const unsigned int capacity = CHUNKS - 1 + (super ? CHUNKS / 2 : 0);
	uint32_t pi;

	h = rte_ub_ring_user_init(&cfg);
	assert(h && rte_ub_ring_get_total_queues(h) == 2);
	assert(rte_ub_ring_queue_to_provider(h, 0) == 0);
	assert(rte_ub_ring_queue_to_provider(h, 1) == 1);
	if (super)
		assert(rte_ub_ring_enable_mpmc(h) == 0);
	setup_port(false);

	for (unsigned int i = 0; i < SEGMENTS / 2; i++) {
		struct rte_mbuf *m = rte_pktmbuf_alloc(mp);
		struct rte_mbuf *tail = rte_pktmbuf_alloc(mp);
		assert(m && tail);
		/* One borrowed segment uses headroom, so it cannot be copied
		 * to a standard RX mbuf with its full headroom intact. */
		if (i == CHUNKS / 2) {
			memset(rte_pktmbuf_append(m, 2048), (uint8_t)i, 2048);
			memset(rte_pktmbuf_prepend(m, 64), (uint8_t)i, 64);
		} else {
			memset(rte_pktmbuf_append(m, 137), (uint8_t)i, 137);
		}
		memset(rte_pktmbuf_append(tail, 73), (uint8_t)~i, 73);
		assert(rte_pktmbuf_chain(m, tail) == 0);
		assert(rte_eth_ub_ring_set_headroom(port, i % 2) == 0);
		assert(rte_eth_tx_burst(port, 0, &m, 1) == 1);
		assert(m->next == tail && m->pool == mp && tail->pool == mp);
		rte_pktmbuf_free(m);
	}
	if (super)
		rte_ub_ring_flush_tx_all(h);
	collect(SEGMENTS);

	/* All returned buffers must be allocatable again, including L3. */
	for (unsigned int i = 0; i < capacity; i++) {
		held[i] = rte_ub_ring_alloc_buf_ex(h, 0, &pi);
		assert(held[i] && pi == (i >= CHUNKS - 1));
		assert((uintptr_t)held[i] % _Alignof(struct rte_mbuf) == 0);
	}
	assert(!rte_ub_ring_alloc_buf_ex(h, 0, &pi));
	assert(rte_ub_ring_return_burst(h, held, capacity) == capacity);

	/* Exercise demo3's raw element path on the second provider. */
	void *b = rte_ub_ring_alloc_buf_ex(h, 1, &pi);
	assert(b && pi == 1);
	void *e = ub_ring_elem_pack(pi, ub_ring_buf_off(
			rte_ub_ring_get_data_buf_area(h, pi), b));
	assert(rte_ub_ring_send_burst(h, 1, &e, 1) == 1);
	collect(1);
	printf("%s: verified %u segments, reclaimed all buffers, capacity=%u\n",
			super ? "super" : "node", SEGMENTS, capacity);
}

static void receive_packets(void)
{
	struct rte_mempool *dummy = NULL;
	unsigned int copies = 0;

	setup_port(true);
	for (unsigned int i = 0; i < SEGMENTS / 2; i++) {
		struct rte_mbuf *m;
		while (!rte_eth_rx_burst(port, 0, &m, 1))
			rte_pause();
		unsigned int len = i == CHUNKS / 2 ? 2112 : 137;
		assert(m->nb_segs == 2 && m->pkt_len == len + 73 && m->next);
		assert(m->data_len == len && m->next->data_len == 73);
		if (i == CHUNKS / 2)
			assert(m->pool == dummy && m->next->pool == mp);
		assert(!m->next->next);
		for (struct rte_mbuf *p = m; p; p = p->next) {
			uint8_t expected = p == m ? (uint8_t)i : (uint8_t)~i;
			for (unsigned int j = 0; j < p->data_len; j++)
				assert(rte_pktmbuf_mtod(p, uint8_t *)[j] == expected);
			if (p->pool == mp)
				copies++;
			else
				dummy = p->pool;
		}
		rte_pktmbuf_free(m);
	}
	assert(dummy && !strcmp(rte_mempool_get_ops(dummy->ops_index)->name, "ring_mp_sc"));
	assert(copies == (super ? SEGMENTS - CHUNKS : 0));
	assert(rte_mempool_avail_count(mp) == mp->size);
	rte_mempool_cache_flush(NULL, dummy);
	assert(rte_eth_ub_ring_drain(port) == SEGMENTS);
	assert(rte_eth_ub_ring_drain(port) == 0);
	printf("p0: %u in-place, %u copied segments\n", SEGMENTS - copies, copies);
}

static void provider(void)
{
	struct rte_ub_ring_provider_cfg cfg = {
		COMMON, .rx_ring_count = 1, .rx_ring_depth = 2048,
		.chunk_elt_size = sizeof(struct rte_mbuf) + RTE_MBUF_DEFAULT_BUF_SIZE,
		.nb_chunks = CHUNKS, .data_shared_ratio = 50,
		.data_share_level = super ? RTE_UB_RING_SHARE_LEVEL_SUPER_NODE :
			RTE_UB_RING_SHARE_LEVEL_NODE,
	};
	h = rte_ub_ring_provider_init(&cfg);
	assert(h);
	if (!strcmp(host, "p0")) {
		receive_packets();
	} else {
		void *e;
		while (!rte_ub_ring_recv_burst(h, 0, &e, 1))
			rte_pause();
		assert(ub_ring_elem_get_node(e) == 1);
		void *b = ub_ring_buf_ptr(rte_ub_ring_get_data_buf_area(h, 1),
				ub_ring_elem_get_offset(e));
		assert(rte_ub_ring_return_burst(h, &b, 1) == 1);
	}
}

int main(int argc, char **argv)
{
	assert(argc > 3);
	alarm(35);
	host = argv[1];
	super = !strcmp(argv[2], "super");
	assert(rte_eal_init(argc - 2, argv + 2) >= 0);
	if (!strcmp(host, "user"))
		send_packets();
	else
		provider();
	if (mp) {
		assert(rte_eth_dev_stop(port) == 0);
		assert(rte_eth_dev_close(port) == 0);
		rte_mempool_free(mp);
	}
	rte_ub_ring_fini(h);
	assert(rte_eal_cleanup() == 0);
	return 0;
}
