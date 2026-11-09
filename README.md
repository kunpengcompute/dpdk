# dpdk

dpdk SIG信息

DPDK_ub 编译与日志
=================

以下命令均在 Linux 服务器的项目根目录执行。依赖仍为 Meson >= 1.1、
Ninja、CMake >= 3.16、GCC、pkg-config、Python3/pyelftools、NUMA 开发库，
以及 ubsmem SDK（ubs_mem.h 和 libubsm_sdk.so）。离线工具安装方法见
scripts/fetch_deps.sh 和 scripts/install_deps.sh。

常用构建方式
------------

普通 Release（不编译 elephant 检测和周期摘要；仍打印初始化内存和错误）：

    bash scripts/build_release.sh

性能分析版（Release 优化，保留 elephant 事件，关闭 inflight/flow 周期摘要）：

    bash scripts/build_analysis.sh

详细诊断版（额外开启 inflight/flow 摘要和 demo 周期吞吐、轮询输出）：

    UB_RING_SUMMARY_LOG=1 bash scripts/build_analysis.sh

也可沿用原 Release 脚本，生成带 elephant 日志的版本：

    UB_RING_ANALYSIS=1 bash scripts/build_release.sh

在原目录生成详细诊断版：

    UB_RING_ANALYSIS=1 UB_RING_SUMMARY_LOG=1 bash scripts/build_release.sh

环境变量必须为 0 或 1。UB_RING_SUMMARY_LOG=1 要求 UB_RING_ANALYSIS=1；
build_analysis.sh 自动设置后者。这些是编译参数，程序运行时无须 export，
改变设置必须重新编译。与其他分支的 UB_RING_BORROW_STATS 无关。

Release 默认使用 build-release/、install/ 和 demo{2,3,4}/build-release/。
Analysis 默认使用 build-analysis/、install-analysis/ 和
demo{2,3,4}/build-analysis/。启动时务必使用对应目录里的 client/server。
脚本支持 PREFIX、BUILD_DIR、DEMO_BUILD_DIR（demo2）、DEMO3_BUILD_DIR、
DEMO4_BUILD_DIR 覆盖；不要把 PREFIX 指向包含其他软件的系统安装目录。
demo 二进制的 RPATH 指向本次安装目录。各节点应使用同一版本库和 PMD。

例如保留已有安装，使用独立前缀：

    PREFIX="$PWD/install-analysis" bash scripts/build_analysis.sh
    meson configure build-analysis | grep -E 'ub_ring_analysis|ub_ring_summary_log'

脚本每次显式传入两个布尔参数，包括 false；在详细版与性能版之间切换时，
不必手动删除构建目录，旧 Meson 配置不会悄悄保留已开启的日志。demo 构建
目录仍由脚本重建。PREFIX 相同时，后一次安装会替换该前缀里的库。

直接使用 Meson/CMake
--------------------

Meson 选项（默认均为 false）：

    -Dub_ring_analysis=true       编译 elephant 检测、计数和事件状态机
    -Dub_ring_summary_log=true    编译 inflight/flow 周期摘要，要求 analysis=true

例如性能分析版：

    meson setup build-analysis --prefix="$PWD/install-analysis" --libdir=lib \
        --buildtype=release -Dplatform=generic \
        -Dub_ring_analysis=true -Dub_ring_summary_log=false
    ninja -C build-analysis
    ninja -C build-analysis install
    export PKG_CONFIG_PATH="$PWD/install-analysis/lib/pkgconfig"
    cmake -S demo4 -B demo4/build-analysis -DCMAKE_BUILD_TYPE=Release \
        -DUB_RING_SUMMARY_LOG=OFF
    cmake --build demo4/build-analysis -j"$(nproc)"

已有 Meson 目录使用 meson configure 或 meson setup --reconfigure 修改选项。
手动构建 demo2/demo3 时同理。CMake 的 UB_RING_SUMMARY_LOG 控制 demo 自身
的 [Cli]/[Srv]/[poll] 周期日志；脚本会自动使它与 Meson 摘要开关一致。

Debug：bash scripts/build_debug.sh（-g -O0，默认没有周期日志）。需要完整
跟踪时执行：

    UB_RING_ANALYSIS=1 UB_RING_SUMMARY_LOG=1 bash scripts/build_debug.sh

Debug 的逐路径 [flow] 跟踪也受摘要开关控制。性能比较请使用 Release 或
Analysis；保留 elephant 的计数、状态机和周期扫描仍有开销，并非零开销。

日志内容
--------

程序启动参数可加 --log-level=lib.ub_ring:info，确保 INFO 日志可见。

* 所有构建：初始化完成时输出一次 [memory]；保留启动信息和错误/损失日志。
* Analysis：运行中输出 [elephant] start/no-buffer/end/drained。
* 详细诊断：再输出 [inflight]、[flow] 和 demo 的正常周期吞吐、轮询日志。

elephant 是按发送队列分配速率、内存压力和已学习基线判断的事件，不是
按五元组识别的网络流。drained 表示恢复到基线阈值，不是逐个借用 buffer
全部归还的证明。统计窗口由后续分配推进；完全停止该队列分配后，不能
指望继续定时产生 end/drained。初始化/异常日志不会因关闭摘要而消失。

初始化内存统计口径
------------------

demo2/demo3/demo4 在创建 ring、PMD、mempool 等资源后、启动流量前调用
rte_ub_ring_dump_memory()。demo4 先为实际选中的 sender 构建各自的 PCAP
mbuf 数组，再统一打印，避免漏掉线程启动时才分配的指针数组和未触及页面。
其他应用（例如 Suricata）应在自身资源准备完成后显式调用该 API；只调用
rte_ub_ring_*_init() 还不能代表整个应用已完成初始化。

输出包含字节数与 MiB（1 MiB = 1024*1024 字节）：

* ub_owned_bytes：本进程 endpoint 成功创建的 UB shm，包含元数据、ring、
  私有区、chunk 及对齐空间；user 自己的小 shm 也计入。
* ub_peer_mapped_bytes：其他 endpoint 已映射的 UB shm。仅为映射量，不是
  本进程新分配的内存。按 endpoint 打印明细；双角色同机也不能重复相加
  当作物理节点的新分配。全实例 UB 分配量应汇总各 endpoint 的 owned 值。
* chunk_bytes / control_and_padding_bytes：UB 数据区与其余控制、对齐空间。
* local_dpdk_used_bytes / local_dpdk_reserved_bytes：原生 NUMA EAL 堆的
  已分配量/总容量。前者包括 ring、mempool（及后台指针 ring）和分配器
  开销；对象空闲不等于内存已释放。后者包含空闲预留，不能把 -m 参数
  当作实际已分配量。使用共享 EAL 的次进程时，这是 EAL 实例级口径。
* local_app_requested_bytes：应用主动传给 API 的、仍持有的 libc 请求量。
  demo4 跟踪 PCAP 表的实际容量、PCAP payload 和已选 sender 的指针数组；
  mbuf 对象已包含在 EAL 堆中，不再重复累加。
* local_mmap_bytes：PMD dummy pool 的非 EAL 匿名占位区，当前每实例 64KiB。
  dummy pool 的后台大指针 ring 仍计入 EAL 堆，不能把 64KiB 当成整个池。
* local_accounted_bytes = native EAL used + tracked app requests + tracked mmap。

local_accounted 是受控分配口径，不是进程 RSS 或整机物理内存。它不覆盖
ubsmem SDK 内部、外部 EAL 堆、libc 分配器额外开销、栈、代码、参数字符串等
未跟踪分配。不要把 reserved、peer mapped、RSS 再加到这个数上。UB 内存
在启动时已分配；借用和归还只改变池内 buffer 状态，不会释放整个 shm。

验证
----

在具备 Python3/GCC 的 Linux 环境运行：

    python3 tests/test_memory_analysis.py
    git diff --check

测试使用真实内存汇总和 elephant 状态机代码，模拟 EAL/UB 数据；覆盖
三种编译组合、摘要裁剪、事件一致性、内存口径和脚本开关。完整 DPDK 编译、
真实 UB 内存读写和性能比较仍应在目标服务器上完成。
