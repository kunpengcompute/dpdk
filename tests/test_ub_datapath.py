#!/usr/bin/env python3
# SPDX-License-Identifier: BSD-3-Clause
"""Build and run UB tests for both topologies on Linux with only the SDK headers."""
import argparse
import json
import os
from pathlib import Path
import shlex
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]
ABI = (ROOT / 'ABI_VERSION').read_text().strip()


def run(*args, cwd):
    subprocess.run(args, cwd=cwd, check=True)


def build(path, headers):
    sdk = path / 'sdk'
    (sdk / 'lib').mkdir(parents=True)
    (sdk / 'include').symlink_to(headers.resolve(), target_is_directory=True)
    run('gcc', '-fPIC', '-shared', '-Wall', '-Wextra', '-Werror', '-Isdk/include',
        '-Wl,-soname,libubsm_sdk.so', ROOT / 'tests/ubsmem_mock.c',
        '-o', sdk / 'lib/libubsm_sdk.so', cwd=path)
    # Keep both the SDK and the test PMDs private. Nothing is installed.
    out = path / 'build'
    run('meson', 'setup', out, ROOT, '--prefix=' + str(path / 'prefix'),
        '--buildtype=debug', '-Dmachine=default', '-Dtests=false',
        '-Dub_ring=enabled',
        '-Dubsmem_prefix=' + str(sdk), cwd=path)
    run('ninja', '-j', os.environ.get('JOBS', '6'),
        'lib/librte_ub_mempool_ring.so.' + ABI,
        'drivers/librte_net_ub_ring.so.' + ABI,
        'drivers/librte_mempool_ring.so.' + ABI, cwd=out)
    # Use the PMD's build-tree include paths, including generated rte_config.h.
    commands = json.loads((out / 'compile_commands.json').read_text())
    pmd = next(c for c in commands if c['file'].endswith('/rte_eth_ub_ring.c'))
    flags = [arg for arg in shlex.split(pmd['command'])
             if arg.startswith(('-I', '-march=', '-mcpu=', '-mssse3'))]
    for test in ('ub_datapath', 'ub_equiv'):
        run('gcc', '-O2', '-g', '-Wall', '-Wextra', '-Werror', '-DALLOW_EXPERIMENTAL_API', *flags,
            '-I' + str(ROOT / 'lib/librte_ub_mempool'),
            '-I' + str(ROOT / 'lib/librte_ub_mempool_ring'),
            '-include', 'rte_config.h', '-Wl,-E', ROOT / 'tests' / (test + '.c'),
            '-o', path / test, '-Ldrivers', '-Llib',
            '-Wl,--no-as-needed', '-lrte_mempool_ring', '-lrte_net_ub_ring',
            '-lrte_ub_mempool_ring', '-lrte_ub_mempool', '-lrte_ub_ring',
            '-lrte_ub_dsm', '-lrte_ethdev', '-lrte_mbuf', '-lrte_mempool',
            '-lrte_ring', '-lrte_eal', cwd=out)


def exercise(path, test, mode):
    nodes = ('p0', 'p1') if test == 'ub_equiv' else ('p0', 'p1', 'user')
    print(test, mode, flush=True)
    work = path / mode
    work.mkdir()
    env = dict(os.environ, LD_LIBRARY_PATH=':'.join(
        str(path / item) for item in ('sdk/lib', 'build/lib', 'build/drivers')))
    cores = sorted(os.sched_getaffinity(0))
    peers = []
    try:
        for i, name in enumerate(nodes):
            args = [path / test, name, mode, '--no-shconf', '--no-huge',
                    '--no-pci', '--no-telemetry', '-m', '128',
                    '--file-prefix=ubtest' + name + str(os.getpid()),
                    '--lcores=0@' + str(cores[i % len(cores)])]
            peers.append(subprocess.Popen(args, cwd=work, env=env))
        for peer in peers:
            if peer.wait(timeout=40):
                raise subprocess.CalledProcessError(peer.returncode, peer.args)
        assert not list(work.glob('testub_e*')), 'unreleased endpoint mapping'
    finally:
        for peer in peers:
            if peer.poll() is None:
                peer.kill()
            peer.wait()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('include', type=Path, help='directory containing ubs_mem.h and ubs_mem_def.h')
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix='dpdk-ub-', dir=Path.home()) as name:
        path = Path(name)
        build(path, args.include)
        for mode in ('node', 'super'):
            exercise(path, 'ub_datapath', mode)
        for mode in ('packed', 'headroom'):
            exercise(path, 'ub_equiv', mode)
    print('UB datapath checks passed')
