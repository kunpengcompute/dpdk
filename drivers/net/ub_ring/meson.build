# SPDX-License-Identifier: BSD-3-Clause

sources = files('rte_eth_ub_ring.c')
headers = files('rte_eth_ub_ring.h')
deps += 'ub_ring'

# data-path flow-trace logging: debug builds only
if get_option('buildtype').startswith('debug') and get_option('ub_ring_summary_log')
    cflags += '-DUB_RING_FLOW_TRACE'
endif
