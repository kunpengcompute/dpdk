#!/usr/bin/env bash
# SPDX-License-Identifier: BSD-3-Clause
# Build DPDK 20.11, the UB transport and demo2 through demo5.
# See UB_PORT_20.11.md for prerequisites and runtime options.
set -euo pipefail

SRC_DIR="$(cd "$(dirname "$0")/.." && pwd)"
BUILD_TYPE=release
if [[ ${1:-} == --debug ]]; then BUILD_TYPE=debug; fi
PREFIX="${PREFIX:-$SRC_DIR/install}"
BUILD_DIR="${BUILD_DIR:-$SRC_DIR/build-$BUILD_TYPE}"
DEMO_BUILD_DIR="${DEMO_BUILD_DIR:-$SRC_DIR/demo2/build-$BUILD_TYPE}"
DEMO3_BUILD_DIR="${DEMO3_BUILD_DIR:-$SRC_DIR/demo3/build-$BUILD_TYPE}"
DEMO4_BUILD_DIR="${DEMO4_BUILD_DIR:-$SRC_DIR/demo4/build-$BUILD_TYPE}"
DEMO5_BUILD_DIR="${DEMO5_BUILD_DIR:-$SRC_DIR/demo5/build-$BUILD_TYPE}"
JOBS="${JOBS:-$(nproc)}"
export PKG_CONFIG_PATH="$PREFIX/lib/pkgconfig"

say() { printf '[build:%s] %s\n' "$BUILD_TYPE" "$*"; }
die() { say "$*" >&2; exit 1; }

for tool in meson ninja cmake gcc pkg-config python3; do
    command -v "$tool" >/dev/null || die "missing $tool (see scripts/install_deps.sh)"
done
python3 -c 'import elftools' || die "pyelftools required"
# A source archive unpacked on Windows can lose the Linux execute bits.
for helper in "$SRC_DIR"/buildtools/*.sh "$SRC_DIR"/buildtools/list-dir-globs.py; do
    [[ -x $helper ]] || chmod u+x "$helper"
done

opts=(--prefix="$PREFIX" --libdir=lib --buildtype="$BUILD_TYPE" -Dmachine=default
      -Dub_ring=enabled "-Dubsmem_prefix=${UBSMEM_PREFIX:-}")
if [[ -f $BUILD_DIR/meson-private/coredata.dat ]]; then
    opts+=(--reconfigure)
fi
say "Building DPDK 20.11 and UB in $BUILD_DIR"
meson setup "$BUILD_DIR" "$SRC_DIR" "${opts[@]}"
ninja -C "$BUILD_DIR" -j"$JOBS"
ninja -C "$BUILD_DIR" -j"$JOBS" install

version="$(pkg-config --modversion libdpdk)"
[[ $version == 20.11.* ]] || die "unexpected libdpdk version $version"
for lib in ub_dsm ub_mempool ub_mempool_ring ub_ring; do
    [[ -f $PREFIX/lib/librte_$lib.so.21 ]] || die "missing librte_$lib.so.21 in $PREFIX/lib"
done
compgen -G "$PREFIX/lib/dpdk/pmds-21.*/librte_net_ub_ring.so.21" >/dev/null ||
    die "UB PMD missing under $PREFIX/lib/dpdk"

build_demo() {
    local name="$1" dir="$2" lib="$3" app deps
    shift 3
    say "Building $name with DPDK $version"
    cmake -S "$SRC_DIR/$name" -B "$dir" -U '*DPDK*' \
        -DCMAKE_BUILD_TYPE="${BUILD_TYPE^}"
    cmake --build "$dir" -j"$JOBS"
    for app in "$@"; do
        deps="$(ldd "$dir/$app")"
        printf '%s\n' "$deps" | grep -E 'librte_(ub_|net_ub_|eal)|libubsm_sdk|not found' || true
        [[ $deps != *'not found'* && $deps == *"librte_$lib.so.21 => $PREFIX/lib/"* ]] ||
            die "check library resolution for $app"
    done
}
build_demo demo2 "$DEMO_BUILD_DIR" ub_ring client server
build_demo demo3 "$DEMO3_BUILD_DIR" ub_ring client server
build_demo demo4 "$DEMO4_BUILD_DIR" ub_ring client server
build_demo demo5 "$DEMO5_BUILD_DIR" ub_mempool_ring ub_mempool_demo
say "Built client/server pairs in $DEMO_BUILD_DIR, $DEMO3_BUILD_DIR, $DEMO4_BUILD_DIR"
say "Built $DEMO5_BUILD_DIR/ub_mempool_demo"
say "Build OK ($BUILD_TYPE). DPDK installed in $PREFIX"
