# SPDX-License-Identifier: BSD-3-Clause

if not is_variable('shared_rte_ub_dsm')
	build = false
	reason = 'requires ub_dsm'
	subdir_done()
endif

sources = files('rte_ub_mempool.c')
headers = files('rte_ub_mempool.h')
deps += ['ring', 'mempool', 'mbuf', 'ub_dsm']
