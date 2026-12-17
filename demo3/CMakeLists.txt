cmake_minimum_required(VERSION 3.16)
project(dpdk-ub-ring-demo3 C)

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

# ---- demo3 不走 ethdev PMD：只链 DPDK 本体（含 lib/librte_ub_ring），
# 不链 rte_net_ub_ring，也不做任何 mbuf/mempool 操作。
# 但仍需要 RPATH 指向自定义 DPDK prefix，否则运行时会去 /usr/lib64
# 找系统 DPDK 23.11（无 rte_ub_ring 符号）。 ----
set(CMAKE_BUILD_RPATH "${DPDK_LIBRARY_DIRS};${_ub_sdk_dirs}")

# ---- Server ----
add_executable(server server.c)
target_include_directories(server PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(server PRIVATE PkgConfig::DPDK pthread dl)

# ---- Client ----
add_executable(client client.c)
target_include_directories(client PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(client PRIVATE PkgConfig::DPDK pthread dl)
