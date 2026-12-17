# SPDX-License-Identifier: BSD-3-Clause

if not is_variable('shared_rte_ub_mempool')
	build = false
	reason = 'requires ub_mempool'
	subdir_done()
endif

sources = files('rte_ub_mempool_ring.c')
headers = files('rte_ub_mempool_ring.h')
deps += ['ring', 'mempool', 'mbuf', 'ub_mempool']
