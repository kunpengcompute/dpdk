#!/usr/bin/env bash
# SPDX-License-Identifier: BSD-3-Clause
# Build DPDK 20.11, the UB transport and all three client/server pairs.
# See demo2/ub_ring_model.md for prerequisites and runtime options.
set -euo pipefail

SRC_DIR="$(cd "$(dirname "$0")/.." && pwd)"
BUILD_TYPE=release
if [[ ${1:-} == --debug ]]; then BUILD_TYPE=debug; fi
PREFIX="${PREFIX:-$SRC_DIR/install}"
BUILD_DIR="${BUILD_DIR:-$SRC_DIR/build-$BUILD_TYPE}"
DEMO_BUILD_DIR="${DEMO_BUILD_DIR:-$SRC_DIR/demo2/build-$BUILD_TYPE}"
DEMO3_BUILD_DIR="${DEMO3_BUILD_DIR:-$SRC_DIR/demo3/build-$BUILD_TYPE}"
DEMO4_BUILD_DIR="${DEMO4_BUILD_DIR:-$SRC_DIR/demo4/build-$BUILD_TYPE}"
JOBS="${JOBS:-$(nproc)}"
export PKG_CONFIG_PATH="$PREFIX/lib/pkgconfig"

say() { printf '[build:%s] %s\n' "$BUILD_TYPE" "$*"; }
die() { say "$*" >&2; exit 1; }
source "$SRC_DIR/scripts/ub_ring_options.sh"

for tool in meson ninja cmake gcc pkg-config python3; do
    command -v "$tool" >/dev/null || die "missing $tool (see scripts/install_deps.sh)"
done
python3 -c 'import elftools' || die "pyelftools required"
# A source archive unpacked on Windows can lose the Linux execute bits.
for helper in "$SRC_DIR"/buildtools/*.sh "$SRC_DIR"/buildtools/list-dir-globs.py; do
    [[ -x $helper ]] || chmod u+x "$helper"
done

opts=(--prefix="$PREFIX" --libdir=lib --buildtype="$BUILD_TYPE" -Dmachine=default
      -Dub_ring=enabled "-Dubsmem_prefix=${UBSMEM_PREFIX:-}" "${UB_RING_MESON_OPTS[@]}")
if [[ -f $BUILD_DIR/meson-private/coredata.dat ]]; then
    opts+=(--reconfigure)
fi
say "Building DPDK 20.11 and UB in $BUILD_DIR"
meson setup "$BUILD_DIR" "$SRC_DIR" "${opts[@]}"
ninja -C "$BUILD_DIR" -j"$JOBS"
ninja -C "$BUILD_DIR" -j"$JOBS" install

version="$(pkg-config --modversion libdpdk)"
[[ $version == 20.11.* ]] || die "unexpected libdpdk version $version"
[[ -f $PREFIX/lib/librte_ub_ring.so.21 && -f $PREFIX/lib/librte_ub_dsm.so.21 ]] ||
    die "UB libraries missing under $PREFIX/lib"
compgen -G "$PREFIX/lib/dpdk/pmds-21.*/librte_net_ub_ring.so.21" >/dev/null ||
    die "UB PMD missing under $PREFIX/lib/dpdk"

build_demo() {
    local name="$1" dir="$2" app deps
    say "Building $name with DPDK $version"
    cmake -S "$SRC_DIR/$name" -B "$dir" -U '*DPDK*' \
        -DCMAKE_BUILD_TYPE="${BUILD_TYPE^}" -DUB_RING_SUMMARY_LOG="$UB_RING_CMAKE_SUMMARY"
    cmake --build "$dir" -j"$JOBS"
    for app in "$dir/client" "$dir/server"; do
        deps="$(ldd "$app")"
        printf '%s\n' "$deps" | grep -E 'librte_(ub_|net_ub_|eal)|libubsm_sdk|not found' || true
        [[ $deps != *'not found'* && $deps == *"librte_ub_ring.so.21 => $PREFIX/lib/"* ]] ||
            die "check library resolution for $app"
    done
}
build_demo demo2 "$DEMO_BUILD_DIR"
build_demo demo3 "$DEMO3_BUILD_DIR"
build_demo demo4 "$DEMO4_BUILD_DIR"
say "Build OK ($BUILD_TYPE). DPDK installed in $PREFIX"
