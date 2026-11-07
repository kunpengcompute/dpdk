#!/usr/bin/env bash
# ============================================================================
#  Release-based ub_ring performance-analysis build.
#
#  This is the normal release build plus -Dub_ring_analysis=true, which
#  compiles in the per-queue in-flight counters and elephant-flow logs.
#  Normal release builds do not contain that logging.
#
#  Usage:  ./scripts/build_analysis.sh
#  Env overrides: BUILD_DIR, PREFIX, DEMO*_BUILD_DIR
# ============================================================================
set -euo pipefail

SRC_DIR="$(cd "$(dirname "$0")/.." && pwd)"

export UB_RING_ANALYSIS=1
export BUILD_DIR="${BUILD_DIR:-$SRC_DIR/build-analysis}"
export PREFIX="${PREFIX:-$SRC_DIR/install-analysis}"
export DEMO_BUILD_DIR="${DEMO_BUILD_DIR:-$SRC_DIR/demo2/build-analysis}"
export DEMO3_BUILD_DIR="${DEMO3_BUILD_DIR:-$SRC_DIR/demo3/build-analysis}"
export DEMO4_BUILD_DIR="${DEMO4_BUILD_DIR:-$SRC_DIR/demo4/build-analysis}"

exec "$SRC_DIR/scripts/build_release.sh"
