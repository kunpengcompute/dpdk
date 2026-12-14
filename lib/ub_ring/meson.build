# SPDX-License-Identifier: BSD-3-Clause

sources = files('rte_ub_ring.c')
headers = files('rte_ub_ring.h')
deps += ['ring', 'ub_dsm']

# Debug flow traces are also subject to the periodic-summary switch.
if get_option('buildtype').startswith('debug') and get_option('ub_ring_summary_log')
    cflags += '-DUB_RING_FLOW_TRACE'
endif

# Elephant-flow / in-flight analysis logging: opt-in for release-based
# performance analysis builds.
if get_option('ub_ring_analysis')
    cflags += '-DUB_RING_ANALYSIS'
endif
if get_option('ub_ring_summary_log')
    if not get_option('ub_ring_analysis')
        error('ub_ring_summary_log requires ub_ring_analysis=true')
    endif
    cflags += '-DUB_RING_SUMMARY_LOG'
endif

# External ubsmem dependency.
# On the target machine ubs_mem.h ships in the default include path
# (/usr/include) and libubsm_sdk.so in the default lib path (/usr/lib64).
# The legacy /usr/local/ubs_mem staging layout is still probed as a
# fallback so both layouts build without further configuration.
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
