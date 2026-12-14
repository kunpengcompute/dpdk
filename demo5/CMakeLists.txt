cmake_minimum_required(VERSION 3.16)
project(dpdk-ub-mempool-demo C)

set(CMAKE_C_STANDARD 11)
set(CMAKE_C_EXTENSIONS ON)
if(NOT CMAKE_BUILD_TYPE)
    set(CMAKE_BUILD_TYPE Release)
endif()
set(CMAKE_C_FLAGS_RELEASE "-O2 -g -DNDEBUG")
set(CMAKE_C_FLAGS_DEBUG "-g -O0")

# Export PKG_CONFIG_PATH=<dpdk-prefix>/lib64/pkgconfig
find_package(PkgConfig REQUIRED)
pkg_check_modules(DPDK REQUIRED IMPORTED_TARGET libdpdk)

if(EXISTS "/usr/local/ubs_mem/lib")
    link_directories("/usr/local/ubs_mem/lib")
endif()

add_executable(ub_mempool_demo main.c)
target_link_libraries(ub_mempool_demo PRIVATE PkgConfig::DPDK
    pthread dl numa ubsm_sdk)
set_target_properties(ub_mempool_demo PROPERTIES
    BUILD_RPATH "/usr/local/ubs_mem/lib;${DPDK_LIBRARY_DIRS}")
