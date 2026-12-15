cmake_minimum_required(VERSION 3.16)
project(dpdk-ub-ring-demo4 C)

set(CMAKE_C_STANDARD 11)
set(CMAKE_C_EXTENSIONS ON)
option(UB_RING_SUMMARY_LOG "Enable demo periodic throughput/poll logs" OFF)
# rte_delay_us_sleep() is still marked experimental in DPDK 20.11.
add_compile_definitions(ALLOW_EXPERIMENTAL_API UB_DEMO_PERIODIC_LOGS=$<BOOL:${UB_RING_SUMMARY_LOG}>)
if(NOT CMAKE_BUILD_TYPE)
    set(CMAKE_BUILD_TYPE Release)
endif()
set(CMAKE_C_FLAGS_RELEASE "-O2 -g")

# ---- DPDK (custom prefix; export PKG_CONFIG_PATH=<prefix>/lib/pkgconfig) ----
find_package(PkgConfig REQUIRED)
pkg_check_modules(DPDK REQUIRED IMPORTED_TARGET libdpdk)
if(NOT DPDK_VERSION MATCHES "^20[.]11([.]|$)" OR NOT "rte_ub_ring" IN_LIST DPDK_LIBRARIES)
    message(FATAL_ERROR "Select the DPDK 20.11 UB installation via PKG_CONFIG_PATH")
endif()

# Resolve indirect PMD and SDK dependencies from the same private installation.
add_link_options("-Wl,--disable-new-dtags")
set(_ub_sdk_dirs "/usr/local/ubs_mem/lib")
if(DEFINED ENV{UBSMEM_PREFIX} AND NOT "$ENV{UBSMEM_PREFIX}" STREQUAL "")
    set(_ub_sdk_dirs "$ENV{UBSMEM_PREFIX}/lib64" "$ENV{UBSMEM_PREFIX}/lib")
endif()

# ---- ub_ring PMD is installed under <libdir>/dpdk/pmds-<ver>/; libdpdk.pc
# only exposes <libdir>, so add the pmds dir(s) explicitly.  Bake the custom
# prefix into the binaries' RPATH so they never pick up the system DPDK
# (23.11 in /usr/lib64). ----
set(_ub_lib_dirs ${DPDK_LIBRARY_DIRS})
foreach(_d IN LISTS DPDK_LIBRARY_DIRS)
    file(GLOB _ub_pmd_dirs "${_d}/dpdk/pmds-21.*")
    list(APPEND _ub_lib_dirs ${_ub_pmd_dirs})
endforeach()
list(REMOVE_DUPLICATES _ub_lib_dirs)
foreach(_d IN LISTS _ub_lib_dirs)
    link_directories(${_d})
endforeach()
set(CMAKE_BUILD_RPATH "${_ub_lib_dirs};${_ub_sdk_dirs}")

# ---- Server ----
add_executable(server server.c)
target_include_directories(server PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(server PRIVATE PkgConfig::DPDK rte_net_ub_ring pthread dl)

# ---- Client ----
add_executable(client client.c)
target_include_directories(client PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(client PRIVATE PkgConfig::DPDK rte_net_ub_ring pthread dl)
