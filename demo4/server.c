/* SPDX-License-Identifier: BSD-3-Clause
 * Server — N workers (one per queue) + 1 drain lcore, continuous RX
 * with per-second rate output on every worker.
 * Run: ./server --no-huge -l 1-6 --nq=4 [--region=r] [--prefix=p]
 *      [--socket=n] [--numa=n] [--pn=a,b] [--un=c] [--time=10]
 *      nq   = number of queues/workers (needs nq+1 lcores: workers+drain)
 *      region/prefix = ubsmem region name / shm name prefix (must match client)
 *      socket/numa = ubsmem socket/numa id for this node's shm allocation
 *      shared = %% of this provider's chunks in the shared slice
 *               (0..100, default 0 = all exclusive)
 *      share-level = node|super (default super): node restricts queues to
 *               their target provider's shared slice; super also allows
 *               borrowing other providers' shared slices. Orthogonal to
 *               --shared.
 *      pn/un = UB provider/user node names: --pn is a comma-separated
 *              list (one provider per physical host); --un must name
 *              exactly one user endpoint (must match the client)
 *      time = run duration in seconds (0 = run until Ctrl+C)
 */
#include <stdio.h>
#include "../examples/ub_demo_log.h"
#include <stdlib.h>
#include <string.h>
#include <signal.h>
#include <unistd.h>
#include <rte_eal.h>
#include <rte_launch.h>
#include <rte_cycles.h>
#include <rte_mbuf.h>
#include <rte_mempool.h>
#include <rte_ethdev.h>
#include <rte_ub_ring.h>
#include <rte_eth_ub_ring.h>

#define BS 32

static volatile sig_atomic_t g_running = 1;
/* Set once the RX workers are about to start. Before that, provider init
 * can block waiting for the user (30-minute timeout), so Ctrl-C exits
 * immediately instead of leaving the process unresponsive. */
static volatile sig_atomic_t g_started;
static uint32_t g_nq;

static void on_sigint(int sig)
{
	static const char msg[] = "\nCtrl-C received: stopping...\n";

	(void)sig;
	if (write(STDOUT_FILENO, msg, sizeof msg - 1) < 0)
		;	/* nothing sane to do in a signal handler */
	if (!g_started)
		_exit(EXIT_SUCCESS);
	if (!g_running)
		_exit(EXIT_SUCCESS);
	g_running = 0;
	alarm(5);	/* do not let a wedged peer/PMD hang shutdown */
}

static void on_sigalrm(int sig)
{
	(void)sig;
	_exit(EXIT_SUCCESS);
}

static void install_signal_handlers(void)
{
	struct sigaction sa;

	memset(&sa, 0, sizeof sa);
	sigemptyset(&sa.sa_mask);
	sa.sa_handler = on_sigint;
	sa.sa_flags = 0;
	sigaction(SIGINT, &sa, NULL);
	sigaction(SIGTERM, &sa, NULL);
	sa.sa_handler = on_sigalrm;
	sigaction(SIGALRM, &sa, NULL);
}

/* parse "--opt=N" BEFORE eal_init and strip it from argv, so EAL's
 * getopt never sees it (would fail with "unrecognized option") */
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
			if (end && *end == '\0')
				return (uint32_t)v;
		}
	}
	return def;
}

/* parse "--opt=STR" BEFORE eal_init and strip it from argv (see above) */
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
			return v;	/* points into argv (never freed) */
		}
	}
	return def;
}

/* parse "--opt=a,b,c" (comma-separated and/or repeated --opt=) BEFORE
 * eal_init; strips EVERY occurrence from argv so EAL never sees them.
 * Fills out[] with up to maxn names (strdup'd, never freed — demo).
 * Falls back to a single default. Returns the count. */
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
			i--;	/* another --opt may sit in this slot now */
		}
	}
	if (n == 0) {
		out[0] = def;
		return 1;
	}
	return n;
}

/* join names into a comma-separated string for the startup banner */
static void join_names(char *buf, size_t sz, const char **v, int n)
{
	buf[0] = '\0';
	for (int i = 0; i < n; i++) {
		if (i)
			strncat(buf, ",", sz - strlen(buf) - 1);
		strncat(buf, v[i], sz - strlen(buf) - 1);
	}
}

struct targ { int pid; uint32_t qid; };

/* drain the dummy pool back to the user's request ring on its own
 * lcore: workers free into per-lcore caches and only the overflow
 * reaches the ring, so this loop is what keeps buffers flowing back
 * to the client */
static int drain_worker(void *a)
{
	int pid = *(int *)a;
	uint64_t hz = rte_get_tsc_hz(), last = rte_rdtsc();
	uint64_t loops = 0, work = 0, returned = 0;
	while (g_running) {
		uint64_t r = rte_eth_ub_ring_drain(pid);
		loops++;
		work += r > 0;
		returned += r;

		uint64_t now = rte_rdtsc();
		if (now - last >= hz) {
			UB_DEMO_LOG("[poll drain] returned %llu/s to user's request ring "
				"(client collect pulls it) | loops=%llu work=%llu "
				"idle=%llu busy=%.1f%%\n",
				(unsigned long long)returned,
				(unsigned long long)loops,
				(unsigned long long)work,
				(unsigned long long)(loops - work),
				loops ? 100.0 * (double)work /
					(double)loops : 0);
			last = now;
			loops = 0;
			work = 0;
			returned = 0;
		}
	}
	return 0;
}

static int worker(void *a)
{
	struct targ *ta = a;
	struct rte_mbuf *pkts[BS];
	uint64_t hz = rte_get_tsc_hz(), last = rte_rdtsc();
	uint64_t window = 0, win_bytes = 0;
	uint64_t loops = 0, work = 0;

	/* receive forever, print the rate once per second
	 * (bandwidth uses the actual pkt_len of each packet) */
	while (g_running) {
		uint16_t n = rte_eth_rx_burst(ta->pid, ta->qid, pkts, BS);
		loops++;
		if (n == 0) {
			continue;
		}
		++work;
		for (uint16_t i = 0; i < n; i++) {
			win_bytes += pkts[i]->pkt_len;
			rte_pktmbuf_free(pkts[i]);
			// rte_mbuf_raw_free(pkts[i]);
		}
		window += n;

		uint64_t now = rte_rdtsc();
		if (now - last >= hz) {
			double secs = (double)(now - last) / hz;
			double mpps = window / secs / 1e6;
			UB_DEMO_LOG("[Srv q%u] %.2f Mpps (freed %llu/s to dummy_pool), "
				"%.2f Mbps | loops=%llu work=%llu busy=%.1f%%\n",
				ta->qid, mpps, (unsigned long long)window,
				win_bytes / secs * 8 / 1e6,
				(unsigned long long)loops,
				(unsigned long long)work,
				loops ? 100.0 * (double)work /
					(double)loops : 0);
			last = now;
			window = 0;
			win_bytes = 0;
			loops = 0;
			work = 0;
		}
	}
	return 0;
}

int main(int argc, char **argv)
{
	g_nq = app_opt_uint(&argc, argv, "--nq", 4);
	if (g_nq < 1 || g_nq > UB_RING_MAX_QUEUES) {
		fprintf(stderr, "bad --nq\n");
		return 1;
	}
	uint32_t duration = app_opt_uint(&argc, argv, "--time", 0);
	const char *pn[UB_RING_MAX_NODES], *un[UB_RING_MAX_NODES];
	int nb_pn = app_opt_strs(&argc, argv, "--pn", pn, UB_RING_MAX_NODES,
				      "master");
	int nb_un = app_opt_strs(&argc, argv, "--un", un, UB_RING_MAX_NODES,
				      "worker1");
	uint32_t socket_id = app_opt_uint(&argc, argv, "--socket", 0);
	uint32_t numa_id   = app_opt_uint(&argc, argv, "--numa", 0);
	uint32_t shared    = app_opt_uint(&argc, argv, "--shared", 0);
	if (shared > 100) {
		fprintf(stderr, "bad --shared (0..100)\n");
		return 1;
	}
	const char *share_level = app_opt_str(&argc, argv, "--share-level",
					      "super");
	uint32_t data_share_level;
	if (!strcmp(share_level, "super")) {
		data_share_level = RTE_UB_RING_SHARE_LEVEL_SUPER_NODE;
	} else if (!strcmp(share_level, "node")) {
		data_share_level = RTE_UB_RING_SHARE_LEVEL_NODE;
	} else {
		fprintf(stderr, "bad --share-level '%s' (node|super)\n",
			share_level);
		return 1;
	}
	const char *region[1], *prefix[1];
	app_opt_strs(&argc, argv, "--region", region, 1, "region1");
	app_opt_strs(&argc, argv, "--prefix", prefix, 1, "ubring");
	if (rte_eal_init(argc, argv) < 0)
		return 1;
	install_signal_handlers();

	unsigned int ml = rte_get_main_lcore();
	unsigned int lc[RTE_MAX_LCORE]; unsigned int nl = 0;
	for (unsigned int l = 0; l < RTE_MAX_LCORE; l++)
		if (rte_lcore_is_enabled(l) && l != ml) lc[nl++] = l;
	if (g_nq + 1 > nl) {
		fprintf(stderr, "need %u worker lcores (have %u)\n",
			g_nq + 1, nl);
		return 1;
	}

	char pns[512] = "", uns[512] = "";
	join_names(pns, sizeof pns, pn, nb_pn);
	join_names(uns, sizeof uns, un, nb_un);
	printf("\n===== Server (%u queues, %u workers + 1 drain, %s, "
		"region=%s prefix=%s socket=%u numa=%u shared=%u%% "
		"share-level=%s, pn=[%s] un=[%s]) =====\n\n",
		g_nq, g_nq, duration ? "timed" : "Ctrl+C to stop",
		region[0], prefix[0], socket_id, numa_id, shared,
		share_level, pns, uns);

	/* provider cfg: common geometry + provider-only shm/chunk fields.
	 * chunk_elt_size = the user rx mbuf size (sizeof(rte_mbuf) +
	 * priv + data room); ub_dsm adds its own chunk header and 64B
	 * alignment internally to get the real chunk stride. rx_ring_count
	 * = g_nq (this provider's receive queues, served by g_nq workers).
	 * request/response rings are full-mesh N slots in EVERY shm. */
	struct rte_ub_ring_provider_cfg pc;
	memset(&pc, 0, sizeof pc);
	pc.provider_nodes = pn;
	pc.nb_providers = (uint32_t)nb_pn;
	pc.user_nodes = un;
	pc.nb_users = (uint32_t)nb_un;
	pc.region = region[0];
	pc.shm_prefix = prefix[0];
	pc.rx_ring_count = g_nq;
	pc.rx_ring_depth = 16UL * 1024 * 1024;
	pc.req_ring_esize = 8;
	pc.req_ring_depth = 1024;
	pc.resp_ring_esize = 8;
	pc.resp_ring_depth = 1024;
	pc.socket_id = socket_id;
	pc.numa_id = numa_id;
	/* user rx mbuf size = sizeof(rte_mbuf) + priv + data room.
	 * demo2's client creates its tx pool with data_room =
	 * RTE_MBUF_DEFAULT_BUF_SIZE and priv_size = 0, so the mbuf size
	 * the provider must advertise is sizeof(struct rte_mbuf) +
	 * RTE_MBUF_DEFAULT_BUF_SIZE. ub_dsm adds its chunk header/alignment
	 * internally; this value is what the PMD compares against the
	 * rx mempool at rx_queue_setup(). */
	pc.chunk_elt_size = (uint32_t)sizeof(struct rte_mbuf) +
		RTE_MBUF_DEFAULT_BUF_SIZE;
	pc.nb_chunks = 16UL * 1024 * 1024;
	pc.data_shared_ratio = shared;
	pc.data_share_level = data_share_level;

	struct rte_ub_ring_handle *h = rte_ub_ring_provider_init(&pc);
	if (!h) {
		fprintf(stderr, "rte_ub_ring_provider_init FAILED: "
			"rte_errno=%d (%s) — is the user node up?\n",
			rte_errno, rte_strerror(rte_errno));
		rte_eal_cleanup();
		return 1;
	}
	int pid = rte_eth_ub_ring_attach("server_eth", h);
	if (pid < 0) {
		fprintf(stderr, "rte_eth_ub_ring_attach FAILED: "
			"rte_errno=%d (%s)\n", rte_errno,
			rte_strerror(rte_errno));
		rte_ub_ring_fini(h);
		rte_eal_cleanup();
		return 1;
	}
	struct rte_eth_conf c = { .rxmode = { .max_lro_pkt_size = RTE_ETHER_MAX_LEN } };
	/* provider side is RX-only: no TX queues. */
	if (rte_eth_dev_configure(pid, g_nq, 0, &c) < 0) {
		fprintf(stderr, "rte_eth_dev_configure FAILED: "
			"rte_errno=%d (%s)\n", rte_errno,
			rte_strerror(rte_errno));
		rte_eth_dev_close(pid);
		rte_ub_ring_fini(h);
		rte_eal_cleanup();
		return 1;
	}

	/* RX copy path for buffers owned by a remote provider. The pool
	 * geometry must match the provider's advertised chunk_elt_size:
	 * sizeof(rte_mbuf) + priv_size + data_room_size. */
	uint32_t nb_rx_mbufs = g_nq * 2048;
	if (nb_rx_mbufs < 4096)
		nb_rx_mbufs = 4096;
	struct rte_mempool *rx_mp = rte_pktmbuf_pool_create("demo2_rx",
		nb_rx_mbufs, 256, 0, RTE_MBUF_DEFAULT_BUF_SIZE, socket_id);
	if (!rx_mp) {
		fprintf(stderr, "rx mempool creation FAILED: rte_errno=%d (%s)\n",
			rte_errno, rte_strerror(rte_errno));
		rte_eth_dev_close(pid);
		rte_ub_ring_fini(h);
		rte_eal_cleanup();
		return 1;
	}
	for (uint32_t q = 0; q < g_nq; q++) {
		if (rte_eth_rx_queue_setup(pid, q, 1024, socket_id, NULL,
					   rx_mp) < 0) {
			fprintf(stderr, "rx_queue_setup(%u) FAILED: "
				"rte_errno=%d (%s)\n", q, rte_errno,
				rte_strerror(rte_errno));
			rte_eth_dev_close(pid);
			rte_mempool_free(rx_mp);
			rte_ub_ring_fini(h);
			rte_eal_cleanup();
			return 1;
		}
	}

	if (rte_eth_dev_start(pid) < 0) {
		fprintf(stderr, "rte_eth_dev_start FAILED: "
			"rte_errno=%d (%s)\n", rte_errno,
			rte_strerror(rte_errno));
		rte_eth_dev_close(pid);
		rte_mempool_free(rx_mp);
		rte_ub_ring_fini(h);
		rte_eal_cleanup();
		return 1;
	}

	/* From here on worker threads exist and g_running drives a normal
	 * shutdown; before this point Ctrl-C exits immediately. */
	rte_ub_ring_dump_memory(h, 0);

	g_started = 1;

	struct targ ta[UB_RING_MAX_QUEUES];
	int dpid = pid;
	rte_eal_remote_launch(drain_worker, &dpid, lc[0]);
	for (uint32_t q = 0; q < g_nq; q++) {
		ta[q] = (struct targ){ pid, q };
		rte_eal_remote_launch(worker, &ta[q], lc[1 + q]);
	}

	/* run until the timer expires or Ctrl+C sets g_running = 0 */
	if (duration > 0) {
		uint64_t end = rte_rdtsc() + (uint64_t)duration * rte_get_tsc_hz();
		while (g_running && rte_rdtsc() < end)
			rte_delay_us_sleep(200000);
		g_running = 0;
	}
	for (uint32_t q = 0; q < g_nq; q++)
		rte_eal_wait_lcore(lc[1 + q]);
	rte_eal_wait_lcore(lc[0]);

	rte_eth_dev_stop(pid);
	rte_eth_dev_close(pid);
	rte_mempool_free(rx_mp);
	rte_ub_ring_fini(h);
	rte_eal_cleanup();
	alarm(0);	/* shutdown completed: cancel the Ctrl-C watchdog */
	return 0;
}
