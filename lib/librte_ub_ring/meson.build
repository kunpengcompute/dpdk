# SPDX-License-Identifier: BSD-3-Clause

if not is_variable('shared_rte_ub_dsm')
	build = false
	reason = 'requires ub_dsm'
	subdir_done()
endif

sources = files('rte_ub_ring.c')
headers = files('rte_ub_ring.h')
deps += ['ring', 'ub_dsm']

if get_option('ub_ring_analysis')
	cflags += '-DUB_RING_ANALYSIS'
endif
if get_option('ub_ring_summary_log')
	cflags += '-DUB_RING_SUMMARY_LOG'
	if get_option('buildtype').startswith('debug')
		cflags += '-DUB_RING_FLOW_TRACE'
	endif
endif
