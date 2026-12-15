#!/usr/bin/env python3
"""Compile actual reporting/state-machine code with mocked EAL; Linux GCC required."""
import os
from pathlib import Path
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]

COMMON = r'''
#include <assert.h>
#include <inttypes.h>
#include <stdarg.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>
#define __rte_cache_aligned __attribute__((aligned(64)))
#define UB_RING_SHARED_CACHE_SIZE 512
#define UB_RING_MAX_NODES 4
#define UB_RING_ROLE_USER 1
#define RTE_MAX_NUMA_NODES 4
static char logs[65536];
static void __attribute__((format(printf,1,2))) log_message(const char *fmt, ...) {
    size_t n = strlen(logs);
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(logs+n, sizeof(logs)-n, fmt, ap);
    va_end(ap);
    strcat(logs, "\n");
}
#define UB_RING_LOG(level, ...) log_message(__VA_ARGS__)
'''

MOCKS = r'''
struct rte_ring { uint32_t count; };
struct rte_ub_ring_handle {
    uint32_t role, my_index, nb_endpoints, total_queues;
    uint32_t queue_to_provider[4], provider_base_qid[4];
    struct {
        char node_name[32];
        uint32_t chunk_count, chunk_stride, is_provider, q_base, q_rem;
        uint64_t total_size;
    } peers[4];
    struct rte_ring **data_rings, **shared_rings;
    struct { uint32_t len; } *data_caches;
    struct rxq_cache *qcache;
    uint64_t local_mmap_bytes;
};
struct rte_malloc_socket_stats { size_t heap_allocsz_bytes, heap_totalsz_bytes; };
static int rte_malloc_get_socket_stats(int socket, struct rte_malloc_socket_stats *s) {
    if (socket == 0) { s->heap_allocsz_bytes=1024; s->heap_totalsz_bytes=8192; return 0; }
    if (socket == 2) { s->heap_allocsz_bytes=512; s->heap_totalsz_bytes=2048; return 0; }
    return -1;
}
#ifdef UB_RING_ANALYSIS
static uint64_t ticks;
static uint32_t rte_ring_count(const struct rte_ring *r) { return r->count; }
static uint64_t rte_rdtsc(void) { return ticks; }
static uint64_t rte_get_tsc_hz(void) { return 1000; }
#endif
'''

TEST = r'''
static void has(const char *value) {
    if (!strstr(logs, value)) { fprintf(stderr, "missing %s\n%s", value, logs); assert(0); }
}
int main(void) {
    struct rte_ub_ring_handle h = {0};
    h.my_index=2; h.role=UB_RING_ROLE_USER; h.nb_endpoints=3;
    for (unsigned i=0; i<3; i++) {
        h.peers[i].total_size=4194304;
        snprintf(h.peers[i].node_name, 32, "endpoint%u", i);
    }
    h.peers[0].chunk_count=1024; h.peers[0].chunk_stride=128;
    rte_ub_ring_dump_memory(NULL, 0);
    rte_ub_ring_account_local_mmap(NULL, 64);
    rte_ub_ring_account_local_mmap(&h, 65536);
    rte_ub_ring_dump_memory(&h, 42);
    has("phase=ready role=user endpoint=endpoint2");
    has("ub_owned_bytes=4194304"); has("ub_peer_mapped_bytes=8388608");
    has("chunk_bytes=131072 control_and_padding_bytes=4063232");
    has("local_dpdk_used_bytes=1536"); has("local_dpdk_reserved_bytes=10240");
    has("native_heaps=2"); has("local_app_requested_bytes=42 local_mmap_bytes=65536");
    has("local_accounted_bytes=67114");
    rte_ub_ring_account_local_mmap(&h, -65536); assert(!h.local_mmap_bytes);
    rte_ub_ring_account_local_mmap(&h, -1); assert(!h.local_mmap_bytes);
    has("unbalanced local mmap release");
    /* Provider ownership is distinct even if two endpoints share a host. */
    h.role=0; h.my_index=0;
    rte_ub_ring_dump_memory(&h, 0); has("phase=ready role=provider endpoint=endpoint0");
    logs[0]=0;
    UB_DEMO_LOG("[poll test] periodic demo output\n");
#ifdef UB_RING_ANALYSIS
    memset(&h, 0, sizeof(h));
    struct rte_ring data={1}, shared={0};
    struct rte_ring *data_rings[]={&data}, *shared_rings[]={&shared,NULL,NULL,NULL};
    struct rxq_cache qc={0};
    typeof(*h.data_caches) cache={0};
    h.total_queues=1; h.data_rings=data_rings; h.shared_rings=shared_rings;
    h.data_caches=&cache; h.qcache=&qc;
    h.peers[0].is_provider=1; h.peers[0].chunk_count=101; h.peers[0].q_base=100;
    /* Exercise actual tick initialization and compile-time counter macros. */
    UB_RING_STATS_ATTEMPT(&qc); UB_RING_STATS_HIT(&qc,l1); UB_RING_STATS_FAIL(&qc);
    qc.inflight_log_count=4095; ticks=1; flow_stats_tick(&h,0,&qc);
    memset(&qc,0,sizeof(qc));
    qc.stats.window_start_tsc=1; qc.stats.base_attempts_ps=1000;
    uint64_t now=1;
    for (unsigned i=0;i<4;i++) {
        qc.stats.win_attempts=200;
        if (i==3) { qc.stats.win_fails=1; qc.stats.fails=1; }
        now+=100; flow_stats_window(&h,0,&qc,now);
    }
    has("[elephant] start"); has("[elephant] no-buffer");
    for (unsigned i=0;i<3;i++) {
        qc.stats.win_attempts=100; now+=100;
        flow_stats_window(&h,0,&qc,now);
    }
    has("[elephant] end");
    data.count=100;
    for (unsigned i=0;i<3;i++) {
        qc.stats.win_attempts=100; now+=100;
        flow_stats_window(&h,0,&qc,now);
    }
    has("[elephant] drained"); assert(qc.stats.state==UB_RING_FLOW_NORMAL);
#ifdef UB_RING_SUMMARY_LOG
    log_inflight(&h,0,&qc,now);
    has("[inflight]"); has("[flow]");
#endif
    /* Both builds must report byte-identical elephant events. */
    fputs(logs, stdout);
#else
    assert(!strstr(logs,"[elephant]"));
#endif
    puts("memory/analysis checks passed");
    return 0;
}
'''


def check_scripts():
    for name in ('build_release.sh', 'build_analysis.sh', 'build_debug.sh', 'ub_ring_options.sh'):
        subprocess.run(['bash', '-n', str(ROOT / 'scripts' / name)], check=True)
    helper = str(ROOT / 'scripts/ub_ring_options.sh')
    command = r'''
say() { :; }
die() { echo "$*" >&2; exit 1; }
source "$1"
printf '%s|%s|%s\n' "${UB_RING_MESON_OPTS[0]}" "${UB_RING_MESON_OPTS[1]}" "$UB_RING_CMAKE_SUMMARY"
'''
    for analysis, summary, expected in (
            ('0','0','false|false|OFF'), ('1','0','true|false|OFF'),
            ('1','1','true|true|ON'), ('0','1',None), ('invalid','0',None)):
        env = dict(os.environ, UB_RING_ANALYSIS=analysis, UB_RING_SUMMARY_LOG=summary)
        result = subprocess.run(['bash','-c',command,'test',helper], env=env,
                                capture_output=True, text=True)
        if expected is None:
            assert result.returncode != 0, result.stdout
        else:
            assert result.returncode == 0, result.stderr
            flags = result.stdout.replace('-Dub_ring_analysis=', '').replace('-Dub_ring_summary_log=', '')
            assert flags.strip() == expected, flags


def main():
    source = (ROOT / 'lib/librte_ub_ring/rte_ub_ring.c').read_text(encoding='utf8')
    start = source.index('#ifdef UB_RING_ANALYSIS\n/* Elephant-flow')
    end = source.index('#endif /* UB_RING_ANALYSIS */', start) + len('#endif /* UB_RING_ANALYSIS */')
    definitions = source[start:end]
    start = source.index('struct __rte_cache_aligned shared_cache')
    end = source.index('/* Per-{provider, queue} exclusive', start)
    caches = source[start:end]
    start = source.index('#ifdef UB_RING_ANALYSIS\n/* Check time')
    end = source.index('\nvoid *\nrte_ub_ring_alloc_buf_ex', start)
    functions = source[start:end]
    memory = (ROOT / 'lib/librte_ub_ring/ub_ring_memory.h').read_text(encoding='utf8')
    demo_log = (ROOT / 'examples/ub_demo_log.h').read_text(encoding='utf8')
    check_scripts()
    events = []
    with tempfile.TemporaryDirectory(prefix='ub-memory-analysis-') as directory:
        path = Path(directory)
        cfile = path / 'test.c'
        cfile.write_text('\n'.join((COMMON, definitions, caches, MOCKS, memory, functions, demo_log, TEST)))
        for name, flags in (
                ('release', []),
                ('analysis', ['-DUB_RING_ANALYSIS']),
                ('detail', ['-DUB_RING_ANALYSIS','-DUB_RING_SUMMARY_LOG','-DUB_DEMO_PERIODIC_LOGS=1'])):
            exe = path / name
            subprocess.run(['gcc','-std=gnu11','-O2','-Wall','-Wextra','-Werror','-Wformat=2',
                            *flags,str(cfile),'-o',str(exe)], check=True)
            output = subprocess.check_output([str(exe)], text=True)
            if name != 'release':
                events.append([line for line in output.splitlines() if '[elephant]' in line])
            if name != 'detail':
                binary = exe.read_bytes()
                assert b'[inflight]' not in binary and b'[flow]' not in binary
                assert '[poll test]' not in output
            else:
                assert '[poll test]' in output
            print(f'{name}: passed')
    assert events[0] == events[1] and len(events[0]) == 4, events
    print('All checks passed; elephant events identical with summaries on/off.')


if __name__ == '__main__':
    main()
