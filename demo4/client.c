/* SPDX-License-Identifier: BSD-3-Clause
 * Client — demo4: same N senders + f flush lcores + 1 collect lcore
 * pipeline as demo2, but the payload comes from a pcap capture instead of
 * a synthetic buffer.
 *
 * The capture is read once at startup (classic libpcap format, either
 * byte order, microsecond or nanosecond timestamps). Every sender thread
 * then builds its OWN private mbuf array out of it — one mbuf per captured
 * record, payload = the captured bytes — and transmits the array in file
 * order, wrapping back to packet 0 after the last one. All sender threads
 * therefore send exactly the same packet sequence, over and over.
 *
 * Private per-thread copies are required: the ub_ring PMD's enc()
 * temporarily rewrites mbuf->next/pool/buf_len while copying the packet
 * into shared memory, so two sender lcores must never share an mbuf.
 *
 * Run: ./client --no-huge -l 1-6 --ns=2 --pcap=traffic.pcap [--f=1]
 *      [--maxpkts=N] [--bw=1000] [--region=r] [--prefix=p] [--pn=a,b]
 *      [--un=c] [--time=10]
 *      pcap   = classic .pcap capture to replay (required)
 *      maxpkts= load at most N usable records (0 = all, default 0). Each
 *               sender keeps one mbuf per record for the whole run, so the
 *               memory cost is about maxpkts × senders × mbuf size
 *      bw     = target bandwidth in Mbps for EACH sender thread (0 = line
 *               rate, the default). Pacing is byte-based over the TSC, so a
 *               capture with variable packet sizes still produces the
 *               configured bit rate. With N running senders the aggregate
 *               offered load is N × bw.
 *      ns     = number of sender lcores (any value vs server queues:
 *               ns <= nq → contiguous queue blocks, RR within block;
 *               ns >  nq → sender s shares queue s % nq)
 *      f      = number of flush lcores (default 1; --f=2 or -f=2). The
 *               queues are split evenly across the flush threads; each queue has
 *               EXACTLY ONE flush thread (shadow_tx[q] stays SC_DEQ and
 *               the provider rx ring[q] stays SP_ENQ), so the per-queue
 *               SP/SC contract holds for any f.
 *               (needs ns+f+1 lcores: f×flush + 1 collect + senders)
 *      time   = run duration in seconds (0 = run until Ctrl+C)
 *      pn/un  = UB provider/user node names: --pn is a comma-separated
 *               list (one provider per physical host); --un must name
 *               exactly one user endpoint (must match the server)
 *      region/prefix = ubsmem region name / shm name prefix (must match server)
 *      On start, after printing every sender's queue assignment, the client
 *      asks on stdin which senders to run (comma list like 0,2,3 / "all" /
 *      <Enter> = all / "none" = none). Unselected senders are NOT launched.
 *      EOF (stdin redirected) falls back to running all senders.
 */
#include <stdio.h>
#include "../examples/ub_demo_log.h"
#include <stdlib.h>
#include <string.h>
#include <stdbool.h>
#include <errno.h>
#include <signal.h>
#include <unistd.h>
#include <rte_eal.h>
#include <rte_launch.h>
#include <rte_cycles.h>
#include <rte_pause.h>
#include <rte_spinlock.h>
#include <rte_errno.h>
#include <rte_mbuf.h>
#include <rte_mempool.h>
#include <rte_ethdev.h>
#include <rte_ub_ring.h>
#include <rte_eth_ub_ring.h>

#define BS 32
#define BW_MAX_MBPS 1000000U	/* sanity cap for --bw (1 Tbps) */
/* fixed-point fraction used by the --bw token bucket: 24 bits gives
 * sub-0.1% rate error even at 1 Mbps, and still fits in 64 bits up to
 * 1 Tbps (see pace_refill() overflow bound) */
#define PACE_FRAC_BITS 24
#define PACE_ONE ((uint64_t)1 << PACE_FRAC_BITS)

static volatile sig_atomic_t g_running = 1;
/* Set once the data path (worker threads) is about to start. Before that
 * point teardown is not possible: ub_ring/ub_dsm init can block waiting for
 * the peer (30-minute timeout), so Ctrl-C must exit immediately instead of
 * leaving the process unresponsive. */
static volatile sig_atomic_t g_started;
static struct rte_ub_ring_handle *g_h;
static uint32_t g_nb_q;

static void on_sigint(int sig)
{
	static const char msg[] = "\nCtrl-C received: stopping...\n";

	(void)sig;
	if (write(STDOUT_FILENO, msg, sizeof msg - 1) < 0)
		;	/* nothing sane to do in a signal handler */
	/* init/prompt phase: no cleanup path is available yet */
	if (!g_started)
		_exit(EXIT_SUCCESS);
	/* second Ctrl-C while shutting down: force quit */
	if (!g_running)
		_exit(EXIT_SUCCESS);
	g_running = 0;
	/* never let a wedged peer/PMD keep the process alive forever */
	alarm(5);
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
	/* no SA_RESTART: Ctrl-C must also break a blocking fgets() prompt */
	sa.sa_flags = 0;
	sigaction(SIGINT, &sa, NULL);
	sigaction(SIGTERM, &sa, NULL);
	sa.sa_handler = on_sigalrm;
	sigaction(SIGALRM, &sa, NULL);
}

/* parse "--opt=N" (and "-opt=N") BEFORE eal_init and strip it from argv,
 * so EAL's getopt never sees it — EAL rejects unknown single-dash
 * options ("invalid option -- 'f'") before it even reaches the app */
static uint32_t app_opt_uint(int *argc, char **argv, const char *opt,
			     uint32_t def)
{
	const char *name = opt + 2;	/* "--f" -> "f" */
	size_t nl = strlen(name);
	for (int i = 1; i < *argc; i++) {
		const char *p = argv[i];
		if (p[0] != '-' || p[1] == '\0')
			continue;
		const char *v = p + ((p[1] == '-') ? 2 : 1);
		if (strncmp(v, name, nl) != 0 || v[nl] != '=')
			continue;
		char *end = NULL;
		unsigned long val = strtoul(v + nl + 1, &end, 0);
		for (int j = i; j < *argc - 1; j++)
			argv[j] = argv[j + 1];
		(*argc)--;
		if (end && *end == '\0')
			return (uint32_t)val;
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

/* ---- minimal classic-pcap reader -------------------------------------
 * No libpcap dependency: only the classic file format is needed here.
 * The magic selects byte order and timestamp resolution; both are handled.
 * pcapng is rejected explicitly. Packets larger than what an mbuf can hold
 * are skipped (the provider chunk geometry has the same limit).
 */
#define PCAP_HDR_LEN	24
#define PCAP_REC_LEN	16
#define PCAP_MAX_RECORD	(16U * 1024U * 1024U)
#define PKT_MAX_LEN	(RTE_MBUF_DEFAULT_BUF_SIZE - RTE_PKTMBUF_HEADROOM)

struct pcap_pkt {
	uint8_t *data;
	uint32_t len;
};

struct pcap_store {
	struct pcap_pkt *pkt;
	uint32_t nb;
	uint32_t cap;
	uint32_t max_len;
};

static uint32_t pcap_rd32(const uint8_t *p, bool file_be)
{
	if (file_be)
		return ((uint32_t)p[0] << 24) | ((uint32_t)p[1] << 16) |
		       ((uint32_t)p[2] << 8) | (uint32_t)p[3];
	return (uint32_t)p[0] | ((uint32_t)p[1] << 8) |
	       ((uint32_t)p[2] << 16) | ((uint32_t)p[3] << 24);
}

static void pcap_free(struct pcap_store *st)
{
	for (uint32_t i = 0; i < st->nb; i++)
		free(st->pkt[i].data);
	free(st->pkt);
	memset(st, 0, sizeof(*st));
}

static int pcap_add(struct pcap_store *st, const uint8_t *data, uint32_t len)
{
	if (st->nb == st->cap) {
		uint32_t ncap = st->cap ? st->cap * 2 : 1024;
		struct pcap_pkt *np;

		if (ncap <= st->cap)
			return -1;
		np = realloc(st->pkt, (size_t)ncap * sizeof(*np));
		if (!np)
			return -1;
		st->pkt = np;
		st->cap = ncap;
	}
	uint8_t *copy = malloc(len);
	if (!copy)
		return -1;
	memcpy(copy, data, len);
	st->pkt[st->nb].data = copy;
	st->pkt[st->nb].len = len;
	st->nb++;
	if (len > st->max_len)
		st->max_len = len;
	return 0;
}

/* returns 0 on success, -1 on error (st is left empty on failure) */
static int pcap_load(const char *path, uint32_t max_pkts,
		     struct pcap_store *st)
{
	uint8_t gh[PCAP_HDR_LEN];
	uint8_t *buf = NULL;
	bool file_be, nsec;
	uint32_t skipped = 0;
	FILE *f;

	memset(st, 0, sizeof(*st));
	f = fopen(path, "rb");
	if (!f) {
		fprintf(stderr, "cannot open pcap '%s': %s\n", path,
			strerror(errno));
		return -1;
	}
	if (fread(gh, 1, sizeof gh, f) != sizeof gh) {
		fprintf(stderr, "pcap '%s': truncated global header\n", path);
		goto fail;
	}
	if (!memcmp(gh, "\xd4\xc3\xb2\xa1", 4)) {
		file_be = false;
		nsec = false;
	} else if (!memcmp(gh, "\xa1\xb2\xc3\xd4", 4)) {
		file_be = true;
		nsec = false;
	} else if (!memcmp(gh, "\x4d\x3c\xb2\xa1", 4)) {
		file_be = false;
		nsec = true;
	} else if (!memcmp(gh, "\xa1\xb2\x3c\x4d", 4)) {
		file_be = true;
		nsec = true;
	} else if (!memcmp(gh, "\x0a\x0d\x0d\x0a", 4)) {
		fprintf(stderr, "pcap '%s': pcapng is not supported, "
			"convert it to classic .pcap first\n", path);
		goto fail;
	} else {
		fprintf(stderr, "pcap '%s': unknown magic %02x %02x %02x %02x\n",
			path, gh[0], gh[1], gh[2], gh[3]);
		goto fail;
	}

	uint32_t snaplen = pcap_rd32(gh + 16, file_be);
	uint32_t linktype = pcap_rd32(gh + 20, file_be);
	printf("pcap: %s: %s-endian, %s timestamps, snaplen=%u, linktype=%u\n",
	       path, file_be ? "big" : "little", nsec ? "nanosecond" : "microsecond",
	       snaplen, linktype);
	if (linktype != 1)	/* DLT_EN10MB */
		printf("pcap: warning: linktype %u is not Ethernet; the bytes "
		       "are replayed unchanged\n", linktype);

	while (max_pkts == 0 || st->nb < max_pkts) {
		uint8_t rh[PCAP_REC_LEN];
		size_t got = fread(rh, 1, sizeof rh, f);

		if (got == 0)
			break;
		if (got != sizeof rh) {
			fprintf(stderr, "pcap '%s': truncated record header\n",
				path);
			goto fail;
		}
		uint32_t incl = pcap_rd32(rh + 8, file_be);

		if (incl > PCAP_MAX_RECORD) {
			fprintf(stderr, "pcap '%s': bogus record length %u\n",
				path, incl);
			goto fail;
		}
		if (incl == 0)
			continue;
		if (incl > PKT_MAX_LEN) {
			if (fseek(f, (long)incl, SEEK_CUR) != 0) {
				fprintf(stderr, "pcap '%s': seek failed\n",
					path);
				goto fail;
			}
			skipped++;
			continue;
		}
		buf = malloc(incl);
		if (!buf) {
			fprintf(stderr, "pcap '%s': out of memory for a %u B "
				"record\n", path, incl);
			goto fail;
		}
		if (fread(buf, 1, incl, f) != incl) {
			fprintf(stderr, "pcap '%s': truncated packet data\n",
				path);
			goto fail;
		}
		if (pcap_add(st, buf, incl) < 0) {
			fprintf(stderr, "pcap '%s': out of memory\n", path);
			goto fail;
		}
		free(buf);
		buf = NULL;
	}
	if (ferror(f)) {
		fprintf(stderr, "pcap '%s': read error: %s\n", path,
			strerror(errno));
		goto fail;
	}
	fclose(f);
	if (st->nb == 0) {
		fprintf(stderr, "pcap '%s': no usable packets "
			"(all records were oversize or empty)\n", path);
		pcap_free(st);
		return -1;
	}
	printf("pcap: loaded %u packets (max %u B, limit %u B), "
	       "skipped %u oversize\n", st->nb, st->max_len, PKT_MAX_LEN,
	       skipped);
	return 0;

fail:
	free(buf);
	fclose(f);
	pcap_free(st);
	return -1;
}

/* One private mbuf copy of the capture for one sender. The PMD's enc()
 * mutates mbuf->next/pool/buf_len while encoding, so sharing mbufs between
 * sender lcores is not safe; every sender copies the whole sequence. */
static struct rte_mbuf **build_mbufs(const struct pcap_store *ps,
				     struct rte_mempool *mp)
{
	struct rte_mbuf **v = calloc(ps->nb, sizeof(*v));

	if (!v) {
		fprintf(stderr, "calloc(%u mbufs) failed\n", ps->nb);
		return NULL;
	}
	for (uint32_t i = 0; i < ps->nb; i++) {
		struct rte_mbuf *m;
		char *d;

		if (!g_running)
			goto fail;
		m = rte_pktmbuf_alloc(mp);
		if (!m) {
			fprintf(stderr, "mempool exhausted at packet %u/%u "
				"(use a smaller --maxpkts)\n", i, ps->nb);
			goto fail;
		}
		d = rte_pktmbuf_append(m, (uint16_t)ps->pkt[i].len);
		if (!d) {
			fprintf(stderr, "mbuf append of %u B failed at "
				"packet %u\n", ps->pkt[i].len, i);
			rte_pktmbuf_free(m);
			goto fail;
		}
		memcpy(d, ps->pkt[i].data, ps->pkt[i].len);
		v[i] = m;
	}
	return v;

fail:
	for (uint32_t i = 0; i < ps->nb; i++)
		if (v[i])
			rte_pktmbuf_free(v[i]);
	free(v);
	return NULL;
}

/* Token bucket used for --bw. credit is in bytes with PACE_FRAC_BITS
 * fractional bits, rate_fp is (bytes per TSC) in the same fixed-point
 * format. The bucket is capped at a small burst so a stalled sender cannot
 * dump a huge backlog into the ring when it resumes. */
static uint64_t pace_refill(uint64_t credit, uint64_t *last, uint64_t rate_fp,
			    uint64_t hz, uint64_t cap)
{
	uint64_t now = rte_rdtsc();
	uint64_t delta = now - *last;

	*last = now;
	/* cap the catch-up interval, otherwise a long deschedule could
	 * overflow the multiply and would also defeat the burst cap */
	if (delta > hz)
		delta = hz;
	credit += delta * rate_fp;
	if (credit > cap)
		credit = cap;
	return credit;
}

/* provider node name serving global queue q ("?" if out of range).
 * pi is the index in the MERGED, deduplicated node list — never index
 * the raw --pn array with it (breaks as soon as a node appears in both
 * pn and un, or the lists arrive in a different order on each end) */
static const char *q_provider_name(uint32_t q)
{
	static __thread char nm[64];
	uint32_t pi = rte_ub_ring_queue_to_provider(g_h, q);
	if (rte_ub_ring_get_node_name(g_h, pi, nm, sizeof nm) == 0)
		return nm;
	return "?";
}

/* reverse-map global queue q to its index WITHIN the owning provider
 * (the order the provider exported its queues = its server worker id) */
static uint32_t q_local_index(uint32_t q)
{
	uint32_t pi = rte_ub_ring_queue_to_provider(g_h, q);
	for (uint32_t sq = 0; ; sq++) {
		uint32_t tx, rx;
		if (rte_ub_ring_get_queue_mapping(g_h, pi, sq, &tx, &rx) < 0)
			break;
		if (tx == q)
			return sq;
	}
	return (uint32_t)-1;
}

/* print this worker's TX assignment: every queue it sends into, each
 * with the queue's GLOBAL index, the owning provider node name, and
 * the queue's LOCAL index within that provider (= the server worker
 * thread serving it). all = 1 -> the worker touches every queue. */
static void log_assign(const char *role, uint32_t q0, uint32_t nq, int all)
{
	printf("[%s] lcore %u: sends into", role, rte_lcore_id());
	if (all) {
		for (uint32_t q = 0; q < g_nb_q; q++)
			printf(" queue %u (provider %s local %u)",
			       q, q_provider_name(q), q_local_index(q));
	} else {
		for (uint32_t i = 0; i < nq; i++) {
			uint32_t q = q0 + i;
			printf(" queue %u (provider %s local %u)",
			       q, q_provider_name(q), q_local_index(q));
		}
	}
	printf("\n");
}

/* flush thread assignment: owns queues [q0, q0+nq_own). Each queue is
 * owned by EXACTLY ONE flush thread — shadow_tx[q] stays SC_DEQ and the
 * provider rx ring stays SP_ENQ, so the per-queue SP/SC contract holds
 * regardless of how many flush threads run (sharing a queue between
 * flush threads would break it, hence nq_own is never split). */
struct farg { uint32_t q0, nq_own; };

static int flush_worker(void *arg)
{
	struct farg *fa = arg;
	/* TX flush only: this demo never receives (user rx_ring_count = 0), so
	 * there is no rx path to flush */
	log_assign("flush", fa->q0, fa->nq_own, 0);
	uint64_t hz = rte_get_tsc_hz(), last = rte_rdtsc();
	uint64_t loops = 0, work = 0;
	while (g_running) {
		uint64_t moved = 0;
		for (uint32_t i = 0; i < fa->nq_own; i++)
			moved += rte_ub_ring_flush_tx(g_h, fa->q0 + i);
		loops++;
		work += moved > 0;

		uint64_t now = rte_rdtsc();
		if (now - last >= hz) {
			UB_DEMO_LOG("[poll flush %u] loops=%llu work=%llu "
				"idle=%llu busy=%.1f%%\n",
				rte_lcore_id(),
				(unsigned long long)loops,
				(unsigned long long)work,
				(unsigned long long)(loops - work),
				loops ? 100.0 * (double)work /
					(double)loops : 0);
			last = now;
			loops = 0;
			work = 0;
		}
	}
	return 0;
}

/* collect: single thread SC-dequeues this user's OWN request rings (one
 * slot per peer endpoint — the return channel) and routes each packed
 * {pi, offset} element back into that provider's local data ring /
 * shared ring by slice. Replaces the old fetch->mid->dispatch two-stage
 * pipeline (contract point 6). */
static int collect_worker(void *arg)
{
	(void)arg;
	printf("[collect] lcore %u: reads own request rings -> provider "
		"data rings\n", rte_lcore_id());
	uint64_t hz = rte_get_tsc_hz(), last = rte_rdtsc();
	uint64_t loops = 0, work = 0, collected = 0;
	while (g_running) {
		loops++;
		uint64_t f = rte_ub_ring_collect(g_h);
		work += f > 0;
		collected += f;

		uint64_t now = rte_rdtsc();
		if (now - last >= hz) {
			UB_DEMO_LOG("[poll collect] collected %llu/s from own request "
				"rings -> provider data rings | loops=%llu work=%llu "
				"idle=%llu busy=%.1f%%\n",
				(unsigned long long)collected,
				(unsigned long long)loops,
				(unsigned long long)work,
				(unsigned long long)(loops - work),
				loops ? 100.0 * (double)work /
					(double)loops : 0);
			last = now;
			loops = 0;
			work = 0;
			collected = 0;
		}
	}
	return 0;
}

struct sarg { int pid; uint32_t q0, nq_own;
	rte_spinlock_t *tx_lock; /* Only for a queue shared by PCAP senders. */
	struct rte_mempool *mp; const struct pcap_store *pcap;
	uint64_t bw_bytes;	/* per-sender target, bytes/s; 0 = unlimited */
	struct rte_mbuf **packets; /* prepared before the ready memory snapshot */
};

static int sender(void *a)
{
	struct sarg *sa = a;
	uint32_t nb_pkts = sa->pcap->nb;
	uint32_t pos = 0;

	/* private mbuf copy of the capture, reused for the whole run */
	struct rte_mbuf **burst = sa->packets;
	log_assign("sender", sa->q0, sa->nq_own, 0);

	/* send the captured packets in file order, wrapping around, round-
	 * robin over this sender's queues; print the rate once per second */
	uint64_t hz = rte_get_tsc_hz(), last = rte_rdtsc(), window = 0;
	uint64_t window_bytes = 0;
	uint64_t loops = 0, work = 0, fails = 0;
	uint64_t drop_pkts = 0, drop_total = 0;
	/* --bw state: credit is bytes << PACE_FRAC_BITS; rate_fp is
	 * bytes/TSC in the same fixed-point format */
	uint64_t rate_fp = 0, credit = 0, credit_cap = 0;
	uint64_t last_pace = last;

	if (sa->bw_bytes) {
		rate_fp = (uint64_t)(((__uint128_t)sa->bw_bytes * PACE_ONE) /
				     hz);
		credit_cap = ((uint64_t)BS * PKT_MAX_LEN) * PACE_ONE;
		if (rate_fp == 0) {
			printf("[Cli lc%u] --bw too low for this TSC, "
				"sending at line rate\n", rte_lcore_id());
			sa->bw_bytes = 0;
		}
	}

	while (g_running) {
		for (uint32_t i = 0; i < sa->nq_own && g_running; i++) {
			uint32_t q = sa->q0 + i;
			uint16_t want = RTE_MIN((uint32_t)BS, nb_pkts - pos);
			uint16_t nsend = want;
			uint16_t s;
			uint64_t sent_bytes = 0;

			/* Refill the token bucket and wait for at least the next
			 * packet's worth of credit. Then hand the PMD only the
			 * packets this sender may send right now, so a burst can
			 * never overshoot the configured bit rate. */
			if (rate_fp) {
				for (;;) {
					credit = pace_refill(credit, &last_pace,
							     rate_fp, hz,
							     credit_cap);
					if (!g_running)
						break;
					if (credit >= ((uint64_t)sa->pcap->
						       pkt[pos].len *
						       PACE_ONE))
						break;
					rte_pause();
				}
				if (!g_running)
					break;

				uint64_t cost = 0;

				nsend = 0;
				while (nsend < want) {
					uint64_t pkt_cost =
						(uint64_t)sa->pcap->
							pkt[pos + nsend].len <<
							PACE_FRAC_BITS;

					if (cost + pkt_cost > credit)
						break;
					cost += pkt_cost;
					nsend++;
				}
			}

			/* The shadow ring is MP, but allocation uses a queue-local
			 * single-consumer ring and caches. Keep pacing outside. */
			if (sa->tx_lock)
				rte_spinlock_lock(sa->tx_lock);
			s = rte_eth_tx_burst(sa->pid, q, &burst[pos], nsend);
			if (sa->tx_lock)
				rte_spinlock_unlock(sa->tx_lock);
			if (s < nsend) {
				uint64_t d = nsend - s;

				drop_pkts += d;
				drop_total += d;
			}
			for (uint16_t j = 0; j < s; j++) {
				sent_bytes += sa->pcap->pkt[pos + j].len;
				window_bytes += sa->pcap->pkt[pos + j].len;
			}
			if (rate_fp) {
				uint64_t spent = sent_bytes << PACE_FRAC_BITS;

				credit = credit > spent ? credit - spent : 0;
			}
			pos += s;
			if (pos == nb_pkts)
				pos = 0;
			window += s;
			fails += s == 0;
			loops++;
			work += s > 0;

			uint64_t now = rte_rdtsc();
			if (now - last >= hz) {
				double secs = (double)(now - last) / hz;
				double mpps = window / secs / 1e6;
				UB_DEMO_LOG("[Cli lc%u] %.2f Mpps, %.2f Mbps | "
					"pcap_pos=%u/%u drop_pkts=%llu "
					"drop_total=%llu fail_bursts=%llu "
					"loops=%llu work=%llu busy=%.1f%%\n",
					rte_lcore_id(), mpps,
					window_bytes / secs * 8 / 1e6,
					pos, nb_pkts,
					(unsigned long long)drop_pkts,
					(unsigned long long)drop_total,
					(unsigned long long)fails,
					(unsigned long long)loops,
					(unsigned long long)work,
					loops ? 100.0 * (double)work /
						(double)loops : 0);
				last = now;
				window = 0;
				window_bytes = 0;
				loops = 0;
				work = 0;
				fails = 0;
				drop_pkts = 0;
			}
		}
	}

	for (uint32_t i = 0; i < nb_pkts; i++)
		rte_pktmbuf_free(burst[i]);
	free(burst);
	return 0;
}

/* print every sender's queue assignment, then ask on stdin which senders
 * to launch. Accepts a comma-separated list of sender indices (e.g.
 * "0,2,3"), "all" or <Enter> for every sender, "none" for zero. Invalid
 * indices are ignored (and re-prompted if nothing valid was left).
 * Fills run_s[] with the chosen sender indices; returns their count, or
 * -1 on EOF (stdin unavailable — the caller then runs all senders). */
static int prompt_select_senders(const struct sarg *sa, uint32_t ns,
				 const unsigned int *lc, uint32_t lc0,
				 uint32_t *run_s, uint32_t cap)
{
	uint32_t n_run = 0;
	printf("\nSender assignment (send into the queues shown):\n");
	for (uint32_t s = 0; s < ns; s++) {
		printf("  sender %u [lcore %u]:", s, lc[lc0 + s]);
		for (uint32_t i = 0; i < sa[s].nq_own; i++) {
			uint32_t q = sa[s].q0 + i;
			printf(" queue %u (provider %s local %u)",
			       q, q_provider_name(q), q_local_index(q));
		}
		printf("\n");
	}
	while (1) {
		printf("Select senders to run (comma list e.g. 0,2,3, "
			"'all' or <Enter> = all, 'none' = none): ");
		fflush(stdout);
		char line[128];
		if (!fgets(line, sizeof line, stdin))
			return -1;
		char *p = line;
		while (*p == ' ' || *p == '\t')
			p++;
		size_t l = strlen(p);
		while (l && (p[l - 1] == '\n' || p[l - 1] == '\r' ||
			     p[l - 1] == ' ' || p[l - 1] == '\t'))
			p[--l] = '\0';
		n_run = 0;
		if (l == 0 || strcmp(p, "all") == 0) {
			for (uint32_t s = 0; s < ns && n_run < cap; s++)
				run_s[n_run++] = s;
			break;
		}
		if (strcmp(p, "none") == 0)
			break;
		int bad = 0;
		char *save = NULL;
		for (char *t = strtok_r(p, ",", &save); t;
		     t = strtok_r(NULL, ",", &save)) {
			char *end = NULL;
			unsigned long v = strtoul(t, &end, 0);
			if (*t == '\0' || *end != '\0' || v >= ns) {
				bad = 1;
				continue;
			}
			uint32_t s = (uint32_t)v, k;
			for (k = 0; k < n_run; k++)
				if (run_s[k] == s)
					break;
			if (k == n_run && n_run < cap)
				run_s[n_run++] = s;
		}
		if (bad && n_run == 0)
			printf("(no valid sender index — try again)\n");
		else
			break;
	}
	return (int)n_run;
}

int main(int argc, char **argv)
{
	uint32_t ns = app_opt_uint(&argc, argv, "--ns", 2);
	if (ns < 1) { fprintf(stderr, "bad --ns\n"); return 1; }
	uint32_t nf = app_opt_uint(&argc, argv, "--f", 1);
	if (nf < 1) { fprintf(stderr, "bad --f\n"); return 1; }
	/* collect is a single thread now (contract point 6) — the old --nf
	 * fetch-thread count is gone; a single collect lcore reads the user's
	 * own request rings. */
	uint32_t max_pkts = app_opt_uint(&argc, argv, "--maxpkts", 0);
	uint32_t bw_mbps = app_opt_uint(&argc, argv, "--bw", 0);
	if (bw_mbps > BW_MAX_MBPS) {
		fprintf(stderr, "bad --bw (0..%u Mbps)\n", BW_MAX_MBPS);
		return 1;
	}
	const char *pcap_file = app_opt_str(&argc, argv, "--pcap", NULL);
	if (!pcap_file) {
		fprintf(stderr, "missing --pcap=FILE (classic .pcap capture "
			"to replay)\n");
		return 1;
	}
	uint32_t duration = app_opt_uint(&argc, argv, "--time", 0);
	const char *pn[UB_RING_MAX_NODES], *un[UB_RING_MAX_NODES];
	int nb_pn = app_opt_strs(&argc, argv, "--pn", pn, UB_RING_MAX_NODES,
				      "master");
	int nb_un = app_opt_strs(&argc, argv, "--un", un, UB_RING_MAX_NODES,
				      "worker1");
	const char *region[1], *prefix[1];
	app_opt_strs(&argc, argv, "--region", region, 1, "region1");
	app_opt_strs(&argc, argv, "--prefix", prefix, 1, "ubring");
	if (rte_eal_init(argc, argv) < 0)
		return 1;
	install_signal_handlers();

	struct pcap_store pcap;
	if (pcap_load(pcap_file, max_pkts, &pcap) < 0) {
		rte_eal_cleanup();
		return 1;
	}

	unsigned int ml = rte_get_main_lcore();
	unsigned int lc[RTE_MAX_LCORE]; unsigned int nl = 0;
	for (unsigned int l = 0; l < RTE_MAX_LCORE; l++)
		if (rte_lcore_is_enabled(l) && l != ml) lc[nl++] = l;
	/* worker lcores = f flush + 1 collect + senders */
	if (ns > nl || nf > nl || nl < ns + nf + 1) {
		fprintf(stderr,
			"need %u worker lcores (%u flush + 1 collect + %u senders)\n",
			ns + nf + 1, nf, ns);
		pcap_free(&pcap);
		rte_eal_cleanup();
		return 1;
	}

	/* common cfg: pn/un node lists, region, prefix, ring geometry.
	 * The user's own rx_ring_count = 0 (demo4 never receives — contract
	 * point 7); request/response rings are full-mesh N slots in EVERY
	 * shm, so their depths are still required here. */
	struct rte_ub_ring_user_cfg uc;
	memset(&uc, 0, sizeof uc);
	uc.provider_nodes = pn;
	uc.nb_providers = (uint32_t)nb_pn;
	uc.user_nodes = un;
	uc.nb_users = (uint32_t)nb_un;
	uc.region = region[0];
	uc.shm_prefix = prefix[0];
	uc.rx_ring_count = 0;   /* user side: demo4 configures 0 rx rings */
	uc.rx_ring_depth = 0;
	uc.req_ring_esize = 8;  /* bare packed {pi, offset} 8B elements */
	uc.req_ring_depth = 16UL * 1024 * 1024;
	uc.resp_ring_esize = 8;
	uc.resp_ring_depth = 1024;

	struct rte_ub_ring_handle *h = rte_ub_ring_user_init(&uc);
	if (!h) {
		fprintf(stderr, "rte_ub_ring_user_init FAILED: "
			"rte_errno=%d (%s) — are the provider nodes up?\n",
			rte_errno, rte_strerror(rte_errno));
		pcap_free(&pcap);
		rte_eal_cleanup();
		return 1;
	}
	int mrc = rte_ub_ring_enable_mpmc(h);
	if (mrc) {
		fprintf(stderr,
			"rte_ub_ring_enable_mpmc FAILED: rc=%d rte_errno=%d (%s)\n",
			mrc, rte_errno, rte_strerror(rte_errno));
		rte_ub_ring_fini(h);
		pcap_free(&pcap);
		rte_eal_cleanup();
		return 1;
	}
	printf("MPMC pipeline OK (shadow_tx rings created; collect is single-threaded)\n");
	int pid = rte_eth_ub_ring_attach("client_eth", h);
	if (pid < 0) {
		fprintf(stderr, "rte_eth_ub_ring_attach FAILED: "
			"rte_errno=%d (%s)\n", rte_errno,
			rte_strerror(rte_errno));
		rte_ub_ring_fini(h);
		pcap_free(&pcap);
		rte_eal_cleanup();
		return 1;
	}
	/* wire format: do NOT copy the mbuf headroom gap into the shared
	 * buffer (default) — the payload is packed right after the header,
	 * shrinking the remote write by data_off bytes per packet. Hardcoded
	 * for this demo; the PMD API is rte_eth_ub_ring_set_headroom().
	 * Must run after attach, before rte_eth_dev_start(). */
	if (rte_eth_ub_ring_set_headroom(pid, false)) {
		fprintf(stderr, "rte_eth_ub_ring_set_headroom FAILED\n");
		rte_eth_dev_close(pid);
		rte_ub_ring_fini(h);
		pcap_free(&pcap);
		rte_eal_cleanup();
		return 1;
	}

	struct rte_eth_conf c = { .rxmode = { .max_lro_pkt_size = RTE_ETHER_MAX_LEN } };
	uint32_t tq = rte_ub_ring_get_total_queues(h);
	/* user side is TX-only: no RX queues. */
	if (rte_eth_dev_configure(pid, 0, tq, &c) < 0) {
		fprintf(stderr, "rte_eth_dev_configure FAILED: "
			"rte_errno=%d (%s)\n", rte_errno,
			rte_strerror(rte_errno));
		rte_eth_dev_close(pid);
		rte_ub_ring_fini(h);
		pcap_free(&pcap);
		rte_eal_cleanup();
		return 1;
	}
	if (rte_eth_dev_start(pid) < 0) {
		fprintf(stderr, "rte_eth_dev_start FAILED: "
			"rte_errno=%d (%s)\n", rte_errno,
			rte_strerror(rte_errno));
		rte_eth_dev_close(pid);
		rte_ub_ring_fini(h);
		pcap_free(&pcap);
		rte_eal_cleanup();
		return 1;
	}

	char pns[512] = "", uns[512] = "";
	join_names(pns, sizeof pns, pn, nb_pn);
	join_names(uns, sizeof uns, un, nb_un);
	printf("\n===== Client demo4 (%u queues, %u sender lcores, %u flush lcores, "
		"1 collect lcore, pcap=%s [%u pkts], %s, pn=[%s] un=[%s]) =====\n\n",
		tq, ns, nf, pcap_file, pcap.nb,
		duration ? "timed" : "Ctrl+C to stop", pns, uns);
	if (bw_mbps)
		printf("Bandwidth: %u Mbps per sender (paced by --bw)\n",
		       bw_mbps);
	else
		printf("Bandwidth: line rate (no --bw)\n");

	g_h = h; g_nb_q = tq;

	/* build every sender's assignment first, print it, then let the
	 * operator choose which senders to launch — unselected senders'
	 * lcores simply never run */
	struct sarg sa[RTE_MAX_LCORE];
	memset(sa, 0, sizeof sa);
	if (ns <= tq) {
		/* contiguous even split: first `rem` senders take one
		 * extra queue, RR over the block */
		uint32_t base = tq / ns, rem = tq % ns;
		for (uint32_t s = 0; s < ns; s++) {
			sa[s].pid = pid;
			sa[s].q0 = s * base + RTE_MIN(s, rem);
			sa[s].nq_own = base + (s < rem);
		}
	} else {
		/* More senders than queues: serialize allocation per queue. */
		static rte_spinlock_t locks[UB_RING_MAX_QUEUES];
		for (uint32_t q = 0; q < tq; q++)
			rte_spinlock_init(&locks[q]);
		for (uint32_t s = 0; s < ns; s++) {
			sa[s].pid = pid;
			sa[s].q0 = s % tq;
			sa[s].tx_lock = &locks[sa[s].q0];
			sa[s].nq_own = 1;
		}
	}
	uint32_t run_s[RTE_MAX_LCORE];
	int n_run = prompt_select_senders(sa, ns, lc, nf + 1,
					  run_s, RTE_MAX_LCORE);
	if (n_run < 0) {
		/* no stdin (e.g. redirected): keep the old behaviour */
		n_run = (int)ns;
		for (uint32_t s = 0; s < ns; s++)
			run_s[s] = s;
		printf("(stdin unavailable — running all %u senders)\n", ns);
	}
	printf("Running %d of %u senders\n", n_run, ns);

	/* --bw is the per-sender target: every sender paces itself to that
	 * rate, so N running senders offer N × bw in aggregate. */
	uint64_t bw_bytes = (uint64_t)bw_mbps * 1000000ULL / 8;
	if (bw_mbps && n_run > 0)
		printf("Bandwidth target: %u Mbps per sender -> %d sender(s), "
		       "%llu Mbps aggregate\n", bw_mbps, n_run,
		       (unsigned long long)((uint64_t)bw_mbps * (uint64_t)n_run));

	/* Every running sender keeps its own mbuf copy of the whole capture
	 * for the entire run, so the pool is sized for n_run × packets.
	 * cache_size=0: each sender allocates its whole sequence once, and a
	 * per-lcore cache would refill cache_size+1 objects and strand them,
	 * starving the other senders. */
	struct rte_mempool *mp = NULL;
	if (n_run > 0) {
		uint64_t pool_n = (uint64_t)n_run * pcap.nb;

		if (pool_n > UINT32_MAX) {
			fprintf(stderr, "too many mbufs requested (%llu), "
				"lower --maxpkts\n",
				(unsigned long long)pool_n);
			pcap_free(&pcap);
			rte_eth_dev_stop(pid);
			rte_eth_dev_close(pid);
			rte_ub_ring_fini(h);
			rte_eal_cleanup();
			return 1;
		}
		mp = rte_pktmbuf_pool_create("tx", (uint32_t)pool_n, 0, 0,
					     RTE_MBUF_DEFAULT_BUF_SIZE,
					     rte_socket_id());
		if (!mp) {
			fprintf(stderr, "pool create fail (rte_errno=%d: %s)\n",
				rte_errno, rte_strerror(rte_errno));
			pcap_free(&pcap);
			rte_eth_dev_stop(pid);
			rte_eth_dev_close(pid);
			rte_ub_ring_fini(h);
			rte_eal_cleanup();
			return 1;
		}
		for (uint32_t s = 0; s < ns; s++) {
			sa[s].mp = mp;
			sa[s].pcap = &pcap;
			sa[s].bw_bytes = bw_bytes;
		}
		printf("Each running sender loads a private copy of all %u "
		       "packets; senders replay identical sequences\n", pcap.nb);
	}

	/* Include the live PCAP table/payload and private sender pointer arrays.
	 * The packet objects themselves are already in the EAL heap totals. */
	uint64_t app_bytes = (uint64_t)pcap.cap * sizeof(pcap.pkt[0]);
	for (uint32_t i = 0; i < pcap.nb; i++)
		app_bytes += pcap.pkt[i].len;
	for (int i = 0; i < n_run; i++) {
		uint32_t s = run_s[i];
		sa[s].packets = build_mbufs(&pcap, mp);
		if (!sa[s].packets) {
			for (int j = 0; j < i; j++)
				free(sa[run_s[j]].packets);
			rte_mempool_free(mp);
			pcap_free(&pcap);
			rte_eth_dev_stop(pid);
			rte_eth_dev_close(pid);
			rte_ub_ring_fini(h);
			rte_eal_cleanup();
			return 1;
		}
		app_bytes += (uint64_t)pcap.nb * sizeof(sa[s].packets[0]);
	}
	rte_ub_ring_dump_memory(h, app_bytes);

	/* From here on worker threads exist and g_running can drive a normal
	 * shutdown; before this point Ctrl-C exits immediately. */
	g_started = 1;

	/* flush threads: queues split evenly, each queue owned by exactly
	 * one flush thread (per-queue SP/SC preserved — see farg above).
	 * More flush threads than queues → the extra ones idle (nq_own=0);
	 * sharing a queue would break the shm tx ring's SP-enqueue rule */
	static struct farg fg[RTE_MAX_LCORE];
	uint32_t fbase = tq / nf, frem = tq % nf;
	for (uint32_t i = 0; i < nf; i++) {
		fg[i].q0 = (i < tq) ? i * fbase + RTE_MIN(i, frem) : 0;
		fg[i].nq_own = (i < tq) ? fbase + (i < frem) : 0;
		rte_eal_remote_launch(flush_worker, &fg[i], lc[i]);
	}
	/* single collect lcore: reads this user's OWN request rings and routes
	 * returned buffers back into the providers' local data rings (contract
	 * point 6 — the old fetch->mid->dispatch two-stage pipeline is gone) */
	rte_eal_remote_launch(collect_worker, NULL, lc[nf]);

	/* launch only the senders the operator selected */
	for (int i = 0; i < n_run; i++) {
		uint32_t s = run_s[i];
		rte_eal_remote_launch(sender, &sa[s], lc[nf + 1 + s]);
	}

	/* run until the timer expires or Ctrl+C sets g_running = 0 */
	if (duration > 0) {
		uint64_t end = rte_rdtsc() + (uint64_t)duration * rte_get_tsc_hz();
		while (g_running && rte_rdtsc() < end)
			rte_delay_us_sleep(200000);
		g_running = 0;
	}
	for (int i = 0; i < n_run; i++)
		rte_eal_wait_lcore(lc[nf + 1 + run_s[i]]);

	/* stop the flush/collect workers FIRST: shadow_tx is SC_DEQ and the
	 * shm rx rings are SP_ENQ — a concurrent final flush from main would
	 * corrupt the rings and lose packets */
	g_running = 0;
	for (uint32_t i = 0; i < nf + 1; i++)
		rte_eal_wait_lcore(lc[i]);

	/* final flush alone (bounded: gives up if the peer stopped), then a
	 * last collect to drain any buffers the peer returned meanwhile */
	rte_ub_ring_flush_tx_all(g_h);
	rte_ub_ring_collect(g_h);

	rte_eth_dev_stop(pid); rte_eth_dev_close(pid); rte_ub_ring_fini(h);
	if (mp)
		rte_mempool_free(mp);
	pcap_free(&pcap);
	rte_eal_cleanup();
	alarm(0);	/* shutdown completed: cancel the Ctrl-C watchdog */
	return 0;
}
