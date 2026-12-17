# SPDX-License-Identifier: BSD-3-Clause

ub_opt = get_option('ub_ring')
if ub_opt.disabled() or not is_linux or cc.sizeof('void *') != 8
	build = false
	reason = 'UB disabled or platform unsupported'
	subdir_done()
endif

# Prefer the system SDK, with the original staging layout as fallback.
ub_prefix = get_option('ubsmem_prefix')
if ub_prefix != ''
	cflags += '-I' + join_paths(ub_prefix, 'include')
	ub_libdirs = [join_paths(ub_prefix, 'lib64'), join_paths(ub_prefix, 'lib')]
else
	if not cc.has_header('ubs_mem.h', prefix: '#include <stdbool.h>')
		cflags += '-I/usr/local/ubs_mem/include'
	endif
	ub_libdirs = ['/usr/lib64', '/usr/lib', '/usr/local/ubs_mem/lib']
endif
ubsmem_lib = cc.find_library('ubsm_sdk', dirs: ub_libdirs, required: false)
if not ubsmem_lib.found() or not cc.has_header('ubs_mem.h', prefix: '#include <stdbool.h>', args: cflags)
	reason = 'ubs_mem.h and libubsm_sdk required (set -Dubsmem_prefix=/path/to/sdk)'
	if ub_opt.enabled() or get_option('ub_ring_analysis') or ub_prefix != ''
		error(reason)
	endif
	build = false
	subdir_done()
endif

sources = files('rte_ub_dsm.c')
headers = files('rte_ub_dsm.h')
deps += 'ring'
ext_deps += ubsmem_lib
# pkg-config static links also need the non-system SDK search path.
if ub_prefix != ''
	foreach dir:ub_libdirs
		dpdk_extra_ldflags += '-L' + dir
	endforeach
elif not cc.find_library('ubsm_sdk', required: false).found()
	dpdk_extra_ldflags += '-L/usr/local/ubs_mem/lib'
endif
dpdk_extra_ldflags += '-lubsm_sdk'
