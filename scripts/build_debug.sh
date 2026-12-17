#!/usr/bin/env bash
# SPDX-License-Identifier: BSD-3-Clause
# Debug DPDK and demo2 through demo5 with -O0 -g. Install prefix matches release.
set -euo pipefail
exec bash "$(dirname "$0")/build_release.sh" --debug
