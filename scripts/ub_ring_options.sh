# SPDX-License-Identifier: BSD-3-Clause
# Sourced by the build scripts: always pass both options to clear Meson cache.
UB_RING_ANALYSIS="${UB_RING_ANALYSIS:-0}"
UB_RING_SUMMARY_LOG="${UB_RING_SUMMARY_LOG:-0}"
for value in "$UB_RING_ANALYSIS" "$UB_RING_SUMMARY_LOG"; do
    case "$value" in
        0|1) ;;
        *) die "UB_RING_ANALYSIS and UB_RING_SUMMARY_LOG must be 0 or 1" ;;
    esac
done
if [ "$UB_RING_SUMMARY_LOG" = 1 ] && [ "$UB_RING_ANALYSIS" != 1 ]; then
    die "UB_RING_SUMMARY_LOG=1 requires UB_RING_ANALYSIS=1 (or build_analysis.sh)"
fi
UB_RING_MESON_OPTS=(-Dub_ring_analysis=false -Dub_ring_summary_log=false)
UB_RING_CMAKE_SUMMARY=OFF
if [ "$UB_RING_ANALYSIS" = 1 ]; then
    UB_RING_MESON_OPTS[0]=-Dub_ring_analysis=true
fi
if [ "$UB_RING_SUMMARY_LOG" = 1 ]; then
    UB_RING_MESON_OPTS[1]=-Dub_ring_summary_log=true
    UB_RING_CMAKE_SUMMARY=ON
fi
say "    ub_ring analysis=$UB_RING_ANALYSIS summary_log=$UB_RING_SUMMARY_LOG"
