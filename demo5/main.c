/* SPDX-License-Identifier: BSD-3-Clause
 *
 * ub_mempool demo: one process per provider node, all endpoints are
 * ub_mempool providers, one ub_mempool, N ub_mempool_rings.  TX threads
 * generate raw mbufs and send them (optionally copying into UB chunks);
 * RX threads receive, verify and free them.  A TX thread that owns
 * multiple queues broadcasts the same packet content to each of its
 * queues.
 *
 * Run (one process on each node, same --pn/--prefix/--region):
 *   ./ub_mempool_demo --no-huge -l 1-8 --pn=n1,n2 --queues=4 \
 *       --tx-threads=2 --rx-threads=2 --time=10
 *
 * Thread selection follows demo2's model: EAL -l selects usable lcores;
 * --tx-lcores/--rx-lcores then select who works.  If the lcore lists are
 * omitted, enabled non-main lcores are assigned in order (tx first, then
 * rx).  RX threads always run; only the TX set is prompted, and "none"
 * leaves all TX threads stopped.  The master always runs
 * rte_ub_mempool_run() on the main lcore.
 */
#include <errno.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include <rte_cycles.h>
#include <rte_eal.h>
#include <rte_errno.h>
#include <rte_launch.h>
#include <rte_lcore.h>
#include <rte_malloc.h>
#include <rte_mbuf.h>
#include <rte_mempool.h>
#include <rte_pause.h>
#include <rte_ring.h>

#include <rte_ub_mempool.h>
#include <rte_ub_mempool_ring.h>

#define BS 32
#define DEMO_MAX_QUEUES 64
#define DEMO_MAGIC 0x55424d50U /* "UBMP" */
#define DEMO_MAX_PAYLOAD 2048U

static volatile sig_atomic_t g_running = 1;
static struct rte_mempool *volatile g_mp;

static void on_sigint(int sig)
{
	struct rte_mempool *mp;

	(void)sig;
	g_running = 0;
	mp = g_mp;
	if (mp != NULL) {
		rte_ub_mempool_stop(mp);
		return;
	}
	/* No pool yet: we are still in mempool/transport init, which may
	 * wait for an absent peer.  Do not let Ctrl-C hang there. */
	_exit(130);
}

/* ---- app-option parsing before rte_eal_init (demo2 pattern) ---- */

static uint32_t app_opt_uint(int *argc, char **argv, const char *opt,
			     uint32_t def)
{
	for (int i = 1; i < *argc; i++) {
		size_t l = strlen(opt);

		if (strncmp(argv[i], opt, l) == 0 && argv[i][l] == '=') {
			char *end = NULL;
			unsigned long v = strtoul(argv[i] + l + 1, &end, 0);

			for (int j = i; j < *argc - 1; j++)
				argv[j] = argv[j + 1];
			(*argc)--;
			i--;
			if (end && *end == '\0')
				return (uint32_t)v;
			return def;
		}
	}
	return def;
}

static const char *app_opt_str(int *argc, char **argv, const char *opt,
			       const char *def)
{
	for (int i = 1; i < *argc; i++) {
		size_t l = strlen(opt);

		if (strncmp(argv[i], opt, l) == 0 && argv[i][l] == '=') {
			const char *v = argv[i] + l + 1;

			for (int j = i; j < *argc - 1; j++)
				argv[j] = argv[j + 1];
			(*argc)--;
			return v;
		}
	}
	return def;
}

/* bare "--flag" (no '=value') */
static int app_opt_flag(int *argc, char **argv, const char *opt)
{
	for (int i = 1; i < *argc; i++) {
		if (strcmp(argv[i], opt) != 0)
			continue;
		for (int j = i; j < *argc - 1; j++)
			argv[j] = argv[j + 1];
		(*argc)--;
		return 1;
	}
	return 0;
}

static int app_opt_strs(int *argc, char **argv, const char *opt,
			const char **out, int maxn, const char *def)
{
	int n = 0;

	for (int i = 1; i < *argc; i++) {
		size_t l = strlen(opt);

		if (strncmp(argv[i], opt, l) == 0 && argv[i][l] == '=') {
			char *copy = strdup(argv[i] + l + 1);
			char *save = copy;

			for (char *t = strtok_r(copy, ",", &save);
			     t && n < maxn; t = strtok_r(NULL, ",", &save))
				out[n++] = strdup(t);
			free(copy);
			for (int j = i; j < *argc - 1; j++)
				argv[j] = argv[j + 1];
			(*argc)--;
			i--;
		}
	}
	if (n == 0) {
		out[0] = def;
		return 1;
	}
	return n;
}

static int parse_lcore_list(const char *csv, unsigned *out, int maxn)
{
	char *copy = strdup(csv);
	char *save = copy;
	int n = 0;

	for (char *t = strtok_r(copy, ",", &save);
	     t && n < maxn; t = strtok_r(NULL, ",", &save)) {
		char *end = NULL;
		unsigned long v = strtoul(t, &end, 0);

		if (!end || *end != '\0') {
			n = -1;
			break;
		}
		out[n++] = (unsigned)v;
	}
	free(copy);
	return n;
}

static void usage(const char *prog)
{
	printf("Usage: %s --pn=host1[,host2...] [options]\n"
	       "  --queues=N              data rings (default 4)\n"
	       "  --tx-threads=N          TX threads (default 1 or tx-lcore count)\n"
	       "  --rx-threads=M          RX threads (default 1 or rx-lcore count)\n"
	       "  --tx-lcores=2,3         explicit TX lcores; implies --tx-threads\n"
	       "  --rx-lcores=4,5         explicit RX lcores; implies --rx-threads\n"
	       "  --raw[=1]               copy=false; bare --raw is accepted\n"
	       "  --time=S                0 = run until Ctrl-C\n"
	       "  --chunks=N              provider chunks (power of two, SB multiple)\n"
	       "  --data-room=N           per-mbuf data room (default 2048)\n"
	       "  --priv-size=N           per-mbuf private size (default 0)\n"
	       "  --payload=N             packet payload bytes (default 64)\n"
	       "  --ring-depth=N          data ring depth (default 1024)\n"
	       "  --cache-size=N          UB pool cache (default SB-1)\n"
	       "  --retry-max=N           request enqueue retries\n"
	       "  --drain-wait=S          master FREE drain wait (default 2)\n"
	       "  --region=R --prefix=P   ubsmem region / shm prefix\n"
	       "  --socket=N --numa=N     ubsmem placement\n",
	       prog);
}

/* ---- packet format ---- */

struct demo_pkt {
	uint64_t seq;
	uint32_t src;
	uint32_t magic;
};

static void
fill_payload(uint8_t *buf, uint32_t len, uint64_t seq, uint32_t src)
{
#ifndef NDEBUG
	struct demo_pkt p = { .seq = seq, .src = src, .magic = DEMO_MAGIC };
	const uint8_t *hp = (const uint8_t *)&p;
	uint32_t i;

	for (i = 0; i < len; i++)
		buf[i] = i < sizeof(p) ? hp[i] : (uint8_t)(seq + i);
#else
	/* Release throughput mode: the demo only sets data_len/pkt_len;
	 * the library copy path still copies whatever bytes are there. */
	(void)buf;
	(void)len;
	(void)seq;
	(void)src;
#endif
}

/* ---- workers ---- */

struct tx_arg {
	struct rte_mempool **raw_mps;
	struct rte_ub_mempool_ring **rings;
	uint32_t *qids;
	uint32_t nq;
	uint32_t tx_id;
	uint32_t payload;
	int copy;
	uint64_t seq;
};

struct rx_arg {
	struct rte_ub_mempool_ring **rings;
	uint32_t *qids;
	uint32_t nq;
	uint32_t rx_id;
	uint32_t payload;
};

struct run_stats {
	uint64_t hz;
	uint64_t last;
	uint64_t calls;
	uint64_t work;
	uint64_t idle;
	uint64_t reqs;
};

static void
run_stats_init(struct run_stats *s)
{
	s->hz = rte_get_tsc_hz();
	s->last = rte_rdtsc();
	s->calls = 0;
	s->work = 0;
	s->idle = 0;
	s->reqs = 0;
}

static void
run_stats_account(struct run_stats *s, int n)
{
	uint64_t now;
	double secs;

	s->calls++;
	if (n > 0) {
		s->work++;
		s->reqs += (uint64_t)n;
	} else {
		s->idle++;
	}
	now = rte_rdtsc();
	if (now - s->last < s->hz)
		return;
	secs = (double)(now - s->last) / (double)s->hz;
	printf("[run master] %.0f calls/s | work=%llu idle=%llu "
	       "reqs=%llu busy=%.1f%%\n",
	       (double)s->calls / secs,
	       (unsigned long long)s->work,
	       (unsigned long long)s->idle,
	       (unsigned long long)s->reqs,
	       s->calls ? 100.0 * (double)s->work / (double)s->calls : 0.0);
	s->last = now;
	s->calls = 0;
	s->work = 0;
	s->idle = 0;
	s->reqs = 0;
}

static void
select_all(uint8_t *active, uint32_t n)
{
	memset(active, 1, n);
}

/* Ask which TX threads to activate.  Mirrors demo2's sender prompt:
 * <Enter> or "all" selects all, "none" selects no TX thread, otherwise a
 * comma separated index list.  Returns the count, or -1 on EOF (stdin
 * closed). */
static int
prompt_select_tx(uint32_t n, uint8_t *active)
{
	char line[128];

	while (1) {
		char *p, *save = NULL;
		size_t len;
		uint32_t n_sel = 0;
		int bad = 0;

		printf("Select TX threads to run (comma list e.g. 0,2, "
		       "'all' or <Enter> = all TX, 'none' = no TX): ");
		fflush(stdout);
		if (!fgets(line, sizeof(line), stdin))
			return -1;
		p = line;
		while (*p == ' ' || *p == '\t')
			p++;
		len = strlen(p);
		while (len && (p[len - 1] == '\n' || p[len - 1] == '\r' ||
			       p[len - 1] == ' ' || p[len - 1] == '\t'))
			p[--len] = '\0';
		memset(active, 0, n);
		if (len == 0 || strcmp(p, "all") == 0) {
			select_all(active, n);
			return (int)n;
		}
		if (strcmp(p, "none") == 0)
			return 0;
		for (char *t = strtok_r(p, ",", &save); t;
		     t = strtok_r(NULL, ",", &save)) {
			char *end = NULL;
			unsigned long v = strtoul(t, &end, 0);
			uint32_t idx;

			if (*t == '\0' || *end != '\0' || v >= n) {
				bad = 1;
				continue;
			}
			idx = (uint32_t)v;
			if (!active[idx]) {
				active[idx] = 1;
				n_sel++;
			}
		}
		if (n_sel != 0)
			return (int)n_sel;
		if (bad)
			printf("(no valid TX thread index — try again)\n");
	}
}

static int
tx_worker(void *a)
{
	struct tx_arg *tx = a;
	uint64_t hz = rte_get_tsc_hz(), last = rte_rdtsc();
	uint64_t sent = 0, bytes = 0;
	uint64_t loops = 0, work = 0, idle = 0;

	while (g_running) {
		struct rte_mbuf *pkts[DEMO_MAX_QUEUES][BS];
		uint64_t sent_loop = 0;

		for (uint32_t q = 0; q < tx->nq; q++)
			for (uint32_t i = 0; i < BS; i++)
				pkts[q][i] = NULL;
		for (uint32_t i = 0; i < BS; i++) {
			uint64_t seq = tx->seq++;

			for (uint32_t q = 0; q < tx->nq; q++) {
				struct rte_mbuf *m =
					rte_pktmbuf_alloc(
						tx->raw_mps[tx->qids[q]]);

				if (m == NULL)
					goto send;
				if (rte_pktmbuf_append(m, tx->payload) == NULL) {
					rte_pktmbuf_free(m);
					goto send;
				}
				fill_payload(rte_pktmbuf_mtod(m, uint8_t *),
					     tx->payload, seq, tx->tx_id);
				pkts[q][i] = m;
			}
		}
send:
		for (uint32_t q = 0; q < tx->nq; q++) {
			uint16_t n = 0, m;

			while (n < BS && pkts[q][n] != NULL)
				n++;
			if (n == 0)
				continue;
			m = rte_ub_mempool_ring_send_burst(
				tx->rings[tx->qids[q]], pkts[q], n, tx->copy);
			for (uint16_t i = m; i < n; i++)
				rte_pktmbuf_free(pkts[q][i]);
			sent += m;
			sent_loop += m;
			bytes += (uint64_t)m * tx->payload;
		}

		loops++;
		if (sent_loop != 0)
			work++;
		else
			idle++;

		uint64_t now = rte_rdtsc();
		if (now - last >= hz) {
			double secs = (double)(now - last) / (double)hz;
			struct rte_mempool_cache *uc =
				rte_mempool_default_cache(g_mp, rte_lcore_id());

			printf("[tx%u] %.2f Gbps %.2f Mpps loops=%llu "
			       "work=%llu idle=%llu ub_cache=%u "
			       "(queues=%u copy=%d)\n",
			       tx->tx_id,
			       (double)bytes * 8.0 / secs / 1e9,
			       (double)sent / secs / 1e6,
			       (unsigned long long)loops,
			       (unsigned long long)work,
			       (unsigned long long)idle,
			       uc ? uc->len : 0,
			       tx->nq, tx->copy);
			last = now;
			sent = 0;
			bytes = 0;
			loops = 0;
			work = 0;
			idle = 0;
		}
	}
	return 0;
}

static int
rx_worker(void *a)
{
	struct rx_arg *rx = a;
	struct rte_mbuf *pkts[BS];
	uint64_t hz = rte_get_tsc_hz(), last = rte_rdtsc();
	uint64_t got = 0, bytes = 0, bad = 0;
	uint64_t loops = 0, work = 0, idle = 0;

	while (g_running) {
		uint64_t got_loop = 0;

		for (uint32_t q = 0; q < rx->nq; q++) {
			uint16_t n = rte_ub_mempool_ring_recv_burst(
				rx->rings[rx->qids[q]], pkts, BS);

			if (n == 0)
				continue;
			got += n;
			got_loop += n;
			for (uint16_t i = 0; i < n; i++)
				bytes += rte_pktmbuf_pkt_len(pkts[i]);
#ifndef NDEBUG
			for (uint16_t i = 0; i < n; i++) {
				struct rte_mbuf *m = pkts[i];
				const struct demo_pkt *p;
				const uint8_t *b;
				int ok = 1;

				if (m->pkt_len != rx->payload ||
				    m->pkt_len < sizeof(*p)) {
					bad++;
					continue;
				}
				p = rte_pktmbuf_mtod(m, const struct demo_pkt *);
				b = rte_pktmbuf_mtod(m, const uint8_t *);
				if (p->magic != DEMO_MAGIC)
					ok = 0;
				for (uint32_t k = sizeof(*p);
				     ok && k < rx->payload; k++)
					if (b[k] != (uint8_t)(p->seq + k))
						ok = 0;
				if (!ok)
					bad++;
			}
#endif
			/* Release builds skip validation and free the whole
			 * burst at once. */
			rte_pktmbuf_free_bulk(pkts, n);
		}

		loops++;
		if (got_loop != 0)
			work++;
		else
			idle++;

		uint64_t now = rte_rdtsc();
		if (now - last >= hz) {
			double secs = (double)(now - last) / (double)hz;
			struct rte_ub_mempool_stats us;
			struct rte_mempool_cache *uc =
				rte_mempool_default_cache(g_mp, rte_lcore_id());

			if (rte_ub_mempool_get_stats(g_mp, &us) != 0)
				memset(&us, 0, sizeof(us));
			printf("[rx%u] %.2f Gbps %.2f Mpps loops=%llu "
			       "work=%llu idle=%llu bad=%llu "
			       "ub_free=%u ub_active=%u ub_freeblk=%u "
			       "ub_empty=%u ub_cache=%u\n",
			       rx->rx_id,
			       (double)bytes * 8.0 / secs / 1e9,
			       (double)got / secs / 1e6,
			       (unsigned long long)loops,
			       (unsigned long long)work,
			       (unsigned long long)idle,
			       (unsigned long long)bad,
			       us.local_free, us.nb_active,
			       us.nb_free_blocks, us.nb_empty_blocks,
			       uc ? uc->len : 0);
			last = now;
			got = 0;
			bytes = 0;
			bad = 0;
			loops = 0;
			work = 0;
			idle = 0;
		}
	}
	return 0;
}

/* ---- main ---- */

int
main(int argc, char **argv)
{
	const char *pn[UB_MEM_MAX_ENDPOINTS];
	const char *tx_lcore_csv, *rx_lcore_csv;
	int nb_pn, tx_lc_n = 0, rx_lc_n = 0;
	unsigned tx_lc[RTE_MAX_LCORE], rx_lc[RTE_MAX_LCORE];
	uint32_t queues, tx_threads, rx_threads;
	uint32_t chunks, data_room, priv_size, payload, ring_depth;
	uint32_t cache_size, retry_max, drain_wait;
	uint32_t raw_count, raw_cache;
	uint32_t socket_id, numa_id;
	const char *region, *prefix;
	int copy;
	struct rte_mempool *mp = NULL;
	struct rte_mempool **raw_mps = NULL;
	struct rte_ub_mempool_ring **rings = NULL;
	struct tx_arg *tx_args = NULL;
	struct rx_arg *rx_args = NULL;
	unsigned main_lcore, lcore;
	uint64_t end_tsc = 0;
	uint8_t tx_active[DEMO_MAX_QUEUES] = {0};
	uint8_t rx_active[DEMO_MAX_QUEUES] = {0};
	uint8_t tx_started[DEMO_MAX_QUEUES] = {0};
	uint8_t rx_started[DEMO_MAX_QUEUES] = {0};
	int rc = 1;

	queues = app_opt_uint(&argc, argv, "--queues", 4);
	tx_threads = app_opt_uint(&argc, argv, "--tx-threads", 0);
	rx_threads = app_opt_uint(&argc, argv, "--rx-threads", 0);
	chunks = app_opt_uint(&argc, argv, "--chunks", 8192);
	data_room = app_opt_uint(&argc, argv, "--data-room", 2048);
	priv_size = app_opt_uint(&argc, argv, "--priv-size", 0);
	payload = app_opt_uint(&argc, argv, "--payload", 64);
	ring_depth = app_opt_uint(&argc, argv, "--ring-depth", 1024);
	cache_size = app_opt_uint(&argc, argv, "--cache-size", 0);
	retry_max = app_opt_uint(&argc, argv, "--retry-max", 0);
	drain_wait = app_opt_uint(&argc, argv, "--drain-wait", 2);
	socket_id = app_opt_uint(&argc, argv, "--socket", 0);
	numa_id = app_opt_uint(&argc, argv, "--numa", 0);
	uint32_t duration = app_opt_uint(&argc, argv, "--time", 0);
	int raw = (int)app_opt_uint(&argc, argv, "--raw", 0);

	if (app_opt_flag(&argc, argv, "--help") ||
	    app_opt_flag(&argc, argv, "-h")) {
		usage(argv[0]);
		return 0;
	}
	if (!raw)
		raw = app_opt_flag(&argc, argv, "--raw");
	copy = raw ? 0 : 1;

	nb_pn = app_opt_strs(&argc, argv, "--pn", pn, UB_MEM_MAX_ENDPOINTS,
			     NULL);
	if (nb_pn <= 0 || pn[0] == NULL) {
		fprintf(stderr, "need --pn=host1[,host2...]\n");
		usage(argv[0]);
		return 1;
	}
	tx_lcore_csv = app_opt_str(&argc, argv, "--tx-lcores", NULL);
	rx_lcore_csv = app_opt_str(&argc, argv, "--rx-lcores", NULL);
	region = app_opt_str(&argc, argv, "--region", "region1");
	prefix = app_opt_str(&argc, argv, "--prefix", "ubmp");

	/* lcore lists imply the thread count unless --tx/rx-threads was
	 * given explicitly.  This makes "--tx-lcores=2,3" usable alone. */
	if (tx_lcore_csv != NULL) {
		tx_lc_n = parse_lcore_list(tx_lcore_csv, tx_lc, RTE_MAX_LCORE);
		if (tx_lc_n <= 0) {
			fprintf(stderr, "bad --tx-lcores\n");
			return 1;
		}
		if (tx_threads == 0)
			tx_threads = (uint32_t)tx_lc_n;
		else if ((uint32_t)tx_lc_n != tx_threads) {
			fprintf(stderr, "--tx-lcores count != --tx-threads\n");
			return 1;
		}
	}
	if (rx_lcore_csv != NULL) {
		rx_lc_n = parse_lcore_list(rx_lcore_csv, rx_lc, RTE_MAX_LCORE);
		if (rx_lc_n <= 0) {
			fprintf(stderr, "bad --rx-lcores\n");
			return 1;
		}
		if (rx_threads == 0)
			rx_threads = (uint32_t)rx_lc_n;
		else if ((uint32_t)rx_lc_n != rx_threads) {
			fprintf(stderr, "--rx-lcores count != --rx-threads\n");
			return 1;
		}
	}
	if (tx_threads == 0)
		tx_threads = 1;
	if (rx_threads == 0)
		rx_threads = 1;

	if (queues == 0 || queues > DEMO_MAX_QUEUES ||
	    tx_threads == 0 || rx_threads == 0 ||
	    tx_threads > queues || rx_threads > queues ||
	    payload == 0 || payload < sizeof(struct demo_pkt) ||
	    payload > DEMO_MAX_PAYLOAD ||
	    data_room < RTE_PKTMBUF_HEADROOM + payload || data_room > UINT16_MAX ||
	    priv_size > UINT16_MAX ||
	    chunks < UB_SB_CHUNKS || chunks % UB_SB_CHUNKS != 0 ||
	    !rte_is_power_of_2(chunks) ||
	    !rte_is_power_of_2(ring_depth) || ring_depth < 2) {
		fprintf(stderr, "bad geometry/thread options\n");
		return 1;
	}
	if (nb_pn <= 0 || (uint32_t)nb_pn > UB_MEM_MAX_ENDPOINTS) {
		fprintf(stderr, "bad --pn list\n");
		return 1;
	}

	if (rte_eal_init(argc, argv) < 0) {
		fprintf(stderr, "rte_eal_init failed\n");
		return 1;
	}
	struct sigaction sa;

	memset(&sa, 0, sizeof(sa));
	sa.sa_handler = on_sigint;
	sigemptyset(&sa.sa_mask);
	sa.sa_flags = 0; /* no SA_RESTART: Ctrl-C must break the prompt */
	sigaction(SIGINT, &sa, NULL);
	sigaction(SIGTERM, &sa, NULL);
	main_lcore = rte_get_main_lcore();

	if (tx_lcore_csv == NULL || rx_lcore_csv == NULL) {
		unsigned avail[RTE_MAX_LCORE];
		int na = 0, next = 0;

		for (lcore = 0; lcore < RTE_MAX_LCORE; lcore++) {
			int used = 0;

			if (!rte_lcore_is_enabled(lcore) ||
			    lcore == main_lcore)
				continue;
			for (int j = 0; j < tx_lc_n; j++)
				if (tx_lc[j] == lcore)
					used = 1;
			for (int j = 0; j < rx_lc_n; j++)
				if (rx_lc[j] == lcore)
					used = 1;
			if (used)
				continue;
			avail[na++] = lcore;
		}
		if (tx_lcore_csv == NULL) {
			if (next + (int)tx_threads > na) {
				fprintf(stderr, "not enough tx lcores\n");
				goto out;
			}
			for (uint32_t i = 0; i < tx_threads; i++)
				tx_lc[i] = avail[next++];
			tx_lc_n = (int)tx_threads;
		}
		if (rx_lcore_csv == NULL) {
			if (next + (int)rx_threads > na) {
				fprintf(stderr, "not enough rx lcores\n");
				goto out;
			}
			for (uint32_t i = 0; i < rx_threads; i++)
				rx_lc[i] = avail[next++];
			rx_lc_n = (int)rx_threads;
		}
	}
	/* validate explicit lcores: enabled, not main/run, distinct */
	for (int i = 0; i < tx_lc_n; i++) {
		if (tx_lc[i] >= RTE_MAX_LCORE ||
		    !rte_lcore_is_enabled(tx_lc[i]) ||
		    tx_lc[i] == main_lcore) {
			fprintf(stderr, "bad tx lcore %u\n", tx_lc[i]);
			goto out;
		}
		for (int j = 0; j < i; j++)
			if (tx_lc[i] == tx_lc[j]) {
				fprintf(stderr, "duplicate tx lcore %u\n",
					tx_lc[i]);
				goto out;
			}
	}
	for (int i = 0; i < rx_lc_n; i++) {
		if (rx_lc[i] >= RTE_MAX_LCORE ||
		    !rte_lcore_is_enabled(rx_lc[i]) ||
		    rx_lc[i] == main_lcore) {
			fprintf(stderr, "bad rx lcore %u\n", rx_lc[i]);
			goto out;
		}
		for (int j = 0; j < i; j++)
			if (rx_lc[i] == rx_lc[j]) {
				fprintf(stderr, "duplicate rx lcore %u\n",
					rx_lc[i]);
				goto out;
			}
		for (int j = 0; j < tx_lc_n; j++)
			if (rx_lc[i] == tx_lc[j]) {
				fprintf(stderr, "lcore %u used by tx and rx\n",
					rx_lc[i]);
				goto out;
			}
	}

	struct rte_ub_mempool_cfg mp_cfg;
	memset(&mp_cfg, 0, sizeof(mp_cfg));
	mp_cfg.name = "ub_mp_demo";
	mp_cfg.socket_id = (int)socket_id;
	mp_cfg.numa_id = numa_id;
	mp_cfg.cache_size = cache_size;
	mp_cfg.retry_max = retry_max;
	mp_cfg.priv_size = (uint16_t)priv_size;
	mp_cfg.data_room = (uint16_t)data_room;
	mp_cfg.provider_nodes = pn;
	mp_cfg.nb_providers = (uint32_t)nb_pn;
	mp_cfg.region = region;
	mp_cfg.shm_prefix = prefix;
	mp_cfg.nb_chunks = chunks;

	printf("ub_mempool demo: %u queues, %u tx, %u rx, chunks=%u "
	       "data_room=%u priv=%u payload=%u copy=%d\n",
	       queues, tx_threads, rx_threads, chunks, data_room, priv_size,
	       payload, copy);

	mp = rte_ub_mempool_create(&mp_cfg);
	if (mp == NULL) {
		fprintf(stderr, "ub_mempool_create failed: %d (%s)\n",
			rte_errno, rte_strerror(rte_errno));
		goto out;
	}
	g_mp = mp;
	int is_master = rte_ub_mempool_is_master(mp);

	printf("endpoint %u/%u, %s\n",
	       rte_ub_mempool_get_endpoint_index(mp),
	       rte_ub_mempool_get_nb_endpoints(mp),
	       is_master ? "MASTER" : "slave");

	rings = calloc(queues, sizeof(*rings));
	raw_mps = calloc(queues, sizeof(*raw_mps));
	tx_args = calloc(tx_threads, sizeof(*tx_args));
	rx_args = calloc(rx_threads, sizeof(*rx_args));
	if (rings == NULL || raw_mps == NULL || tx_args == NULL ||
	    rx_args == NULL) {
		fprintf(stderr, "oom\n");
		goto out;
	}
	/* One cached raw pool per ring: TX allocates from it and the RX
	 * conversion puts the mbufs back there, so each SPSC pair keeps its
	 * own pool cache. */
	raw_count = chunks / queues;
	if (raw_count < 4 * BS)
		raw_count = 4 * BS;
	if (raw_count > 8192)
		raw_count = 8192;
	raw_cache = raw_count / 2;
	if (raw_cache > 256)
		raw_cache = 256;
	for (uint32_t q = 0; q < queues; q++) {
		char name[RTE_RING_NAMESIZE];
		char raw_name[RTE_MEMPOOL_NAMESIZE];
		struct rte_ub_mempool_ring_cfg rcfg;

		snprintf(raw_name, sizeof(raw_name), "ub_mp_raw_%u_%u",
			 rte_ub_mempool_get_endpoint_index(mp), q);
		raw_mps[q] = rte_pktmbuf_pool_create(raw_name, raw_count,
				raw_cache, (uint16_t)priv_size,
				(uint16_t)data_room, (int)socket_id);
		if (raw_mps[q] == NULL) {
			fprintf(stderr, "raw pool %u create failed\n", q);
			goto out;
		}

		snprintf(name, sizeof(name), "ubq_%u_%u",
			 rte_ub_mempool_get_endpoint_index(mp), q);
		memset(&rcfg, 0, sizeof(rcfg));
		rcfg.name = name;
		rcfg.depth = ring_depth;
		rcfg.socket_id = (int)socket_id;
		rcfg.use_headroom = 0; /* demo never writes into headroom */
		rings[q] = rte_ub_mempool_ring_create(mp, raw_mps[q],
						      &rcfg);
		if (rings[q] == NULL) {
			fprintf(stderr, "ring %u create failed\n", q);
			goto out;
		}
	}
	for (uint32_t t = 0; t < tx_threads; t++) {
		tx_args[t].raw_mps = raw_mps;
		tx_args[t].rings = rings;
		tx_args[t].qids = calloc(queues, sizeof(uint32_t));
		tx_args[t].tx_id = t;
		tx_args[t].payload = payload;
		tx_args[t].copy = copy;
		if (tx_args[t].qids == NULL)
			goto out;
		for (uint32_t q = 0; q < queues; q++)
			if (q % tx_threads == t)
				tx_args[t].qids[tx_args[t].nq++] = q;
	}
	for (uint32_t r = 0; r < rx_threads; r++) {
		rx_args[r].rings = rings;
		rx_args[r].qids = calloc(queues, sizeof(uint32_t));
		rx_args[r].rx_id = r;
		rx_args[r].payload = payload;
		if (rx_args[r].qids == NULL)
			goto out;
		for (uint32_t q = 0; q < queues; q++)
			if (q % rx_threads == r)
				rx_args[r].qids[rx_args[r].nq++] = q;
	}

	if (!g_running)
		goto out;

	printf("\nThread assignment:\n");
	for (uint32_t t = 0; t < tx_threads; t++) {
		printf("  tx%u [lcore %u]:", t, tx_lc[t]);
		for (uint32_t i = 0; i < tx_args[t].nq; i++)
			printf(" q%u", tx_args[t].qids[i]);
		printf("\n");
	}
	for (uint32_t r = 0; r < rx_threads; r++) {
		printf("  rx%u [lcore %u]:", r, rx_lc[r]);
		for (uint32_t i = 0; i < rx_args[r].nq; i++)
			printf(" q%u", rx_args[r].qids[i]);
		printf("\n");
	}
	if (is_master)
		printf("  master scheduler: main lcore %u\n", main_lcore);
	else
		printf("  master scheduler: not this node\n");

	int ntx = prompt_select_tx(tx_threads, tx_active);

	if (ntx < 0) {
		select_all(tx_active, tx_threads);
		ntx = (int)tx_threads;
		printf("(stdin unavailable — running all TX)\n");
	}
	if (!g_running)
		goto out;
	select_all(rx_active, rx_threads);
	int nrx = (int)rx_threads;
	printf("Running %d/%u TX, %d/%u RX\n", ntx, tx_threads,
	       nrx, rx_threads);
	if (!g_running)
		goto out;

	for (uint32_t t = 0; t < tx_threads; t++) {
		if (!tx_active[t])
			continue;
		if (rte_eal_remote_launch(tx_worker, &tx_args[t],
					  tx_lc[t]) != 0) {
			fprintf(stderr, "launch tx%u failed\n", t);
			goto out;
		}
		tx_started[t] = 1;
	}
	for (uint32_t r = 0; r < rx_threads; r++) {
		if (!rx_active[r])
			continue;
		if (rte_eal_remote_launch(rx_worker, &rx_args[r],
					  rx_lc[r]) != 0) {
			fprintf(stderr, "launch rx%u failed\n", r);
			goto out;
		}
		rx_started[r] = 1;
	}
	if (duration != 0)
		end_tsc = rte_rdtsc() + (uint64_t)duration * rte_get_tsc_hz();
	if (is_master) {
		struct run_stats stats;

		run_stats_init(&stats);
		while (g_running &&
		       (end_tsc == 0 || rte_rdtsc() < end_tsc)) {
			int n = rte_ub_mempool_run(mp);

			if (n < 0)
				break;
			run_stats_account(&stats, n);
			if (n == 0)
				rte_pause();
		}
	} else {
		while (g_running &&
		       (end_tsc == 0 || rte_rdtsc() < end_tsc))
			rte_delay_us_sleep(100000);
	}
	rc = 0;

out:
	g_running = 0;
	for (uint32_t t = 0; t < tx_threads; t++) {
		if (!tx_started[t])
			continue;
		rte_eal_wait_lcore(tx_lc[t]);
		tx_started[t] = 0;
	}
	for (uint32_t r = 0; r < rx_threads; r++) {
		if (!rx_started[r])
			continue;
		rte_eal_wait_lcore(rx_lc[r]);
		rx_started[r] = 0;
	}
	if (rings != NULL) {
		for (uint32_t q = 0; q < queues; q++)
			if (rings[q] != NULL) {
				/* TX and RX may stop in different bursts. The ring
				 * still owns every packet the workers left queued. */
				struct rte_mbuf *pending[BS];
				uint16_t n;

				while ((n = rte_ub_mempool_ring_recv_burst(
						rings[q], pending, BS)) != 0)
					rte_pktmbuf_free_bulk(pending, n);
				rte_ub_mempool_ring_destroy(rings[q]);
				rings[q] = NULL;
			}
	}
	if (mp != NULL) {
		/* Service the last ALLOC and FREE requests while peers exit.
		 * One final pass is needed even with --drain-wait=0. */
		if (rc == 0 && rte_ub_mempool_is_master(mp)) {
			uint64_t until = rte_get_timer_cycles() +
				(uint64_t)drain_wait * rte_get_timer_hz();
			do {
				if (rte_ub_mempool_run(mp) <= 0 && drain_wait)
					rte_delay_us_sleep(1000);
			} while (rte_get_timer_cycles() < until);
		}
		rte_ub_mempool_stop(mp);
		g_mp = NULL;
		rte_ub_mempool_fini(mp);
		mp = NULL;
	}
	if (raw_mps != NULL) {
		for (uint32_t q = 0; q < queues; q++) {
			if (raw_mps[q] != NULL) {
				rte_mempool_free(raw_mps[q]);
				raw_mps[q] = NULL;
			}
		}
		free(raw_mps);
		raw_mps = NULL;
	}
	if (tx_args != NULL) {
		for (uint32_t t = 0; t < tx_threads; t++)
			free(tx_args[t].qids);
	}
	if (rx_args != NULL) {
		for (uint32_t r = 0; r < rx_threads; r++)
			free(rx_args[r].qids);
	}
	free(rings);
	free(tx_args);
	free(rx_args);
	rte_eal_cleanup();
	return rc;
}
