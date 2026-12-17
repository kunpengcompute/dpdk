#!/usr/bin/env bash
# SPDX-License-Identifier: BSD-3-Clause
# Debug DPDK and all three demos with -O0 -g. Install prefix matches release.
set -euo pipefail
exec bash "$(dirname "$0")/build_release.sh" --debug
