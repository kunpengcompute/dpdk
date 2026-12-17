cmake_minimum_required(VERSION 3.16)
project(dpdk-ub-mempool-demo C)

set(CMAKE_C_STANDARD 11)
set(CMAKE_C_EXTENSIONS ON)
# rte_delay_us_sleep() is still marked experimental in DPDK 20.11.
add_compile_definitions(ALLOW_EXPERIMENTAL_API)
if(NOT CMAKE_BUILD_TYPE)
    set(CMAKE_BUILD_TYPE Release)
endif()
set(CMAKE_C_FLAGS_RELEASE "-O2 -g -DNDEBUG")
set(CMAKE_C_FLAGS_DEBUG "-O0 -g")

# ---- DPDK (custom prefix; export PKG_CONFIG_PATH=<prefix>/lib/pkgconfig) ----
find_package(PkgConfig REQUIRED)
pkg_check_modules(DPDK REQUIRED IMPORTED_TARGET libdpdk)
if(NOT DPDK_VERSION MATCHES "^20[.]11([.]|$)" OR NOT "rte_ub_mempool_ring" IN_LIST DPDK_LIBRARIES)
    message(FATAL_ERROR "Select the DPDK 20.11 UB installation via PKG_CONFIG_PATH")
endif()

# Resolve indirect PMD and SDK dependencies from the same private installation.
add_link_options("-Wl,--disable-new-dtags")
set(_ub_sdk_dirs "/usr/local/ubs_mem/lib")
if(DEFINED ENV{UBSMEM_PREFIX} AND NOT "$ENV{UBSMEM_PREFIX}" STREQUAL "")
    set(_ub_sdk_dirs "$ENV{UBSMEM_PREFIX}/lib64" "$ENV{UBSMEM_PREFIX}/lib")
endif()

set(CMAKE_BUILD_RPATH "${DPDK_LIBRARY_DIRS};${_ub_sdk_dirs}")

add_executable(ub_mempool_demo main.c)
target_link_libraries(ub_mempool_demo PRIVATE PkgConfig::DPDK pthread dl)
