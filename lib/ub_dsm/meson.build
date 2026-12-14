# SPDX-License-Identifier: BSD-3-Clause

sources = files('rte_ub_dsm.c')
headers = files('rte_ub_dsm.h')
deps += 'ring'

# External ubsmem dependency (same layout as ub_ring).
ubsmem_inc_dir = '/usr/local/ubs_mem/include'
if cc.has_header('ubs_mem.h')
    ubsmem_inc_dir = ''   # found on the default include path
endif
if ubsmem_inc_dir != ''
    includes += include_directories(ubsmem_inc_dir)
endif

ubsmem_lib = cc.find_library('ubsm_sdk',
                             dirs: ['/usr/lib64', '/usr/lib',
                                    '/usr/local/ubs_mem/lib'],
                             required: false)
if not ubsmem_lib.found()
    error('libubsm_sdk.so not found: checked /usr/lib64, /usr/lib and ' +
          '/usr/local/ubs_mem/lib')
endif
ext_deps += ubsmem_lib
