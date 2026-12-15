# DPDK 20.11 对等 UB 内存池

本目录使用 DPDK 20.11.0。移植范围来自 `upstream_poc_equiv_mem` 的 `a549790cbf` 与原生标签 `v24.11.7` 的差异。原生 DPDK 的改动集中在 `lib/meson.build`、`drivers/net/meson.build` 和 `meson_options.txt`。新增库采用 20.11 的 `lib/librte_*` 目录和 `DPDK_21` 符号版本。

## 使用哪条路径

保留现有分流交换设备时使用 demo5 的对等方案。每个节点贡献一部分 UB 内存，先从本机分配，容量不足时按整块借用其他节点的内存。按主机名排序后，索引最大的 provider 负责调度。跨节点共享的是内存容量，数据队列的生产者和消费者在同一进程内。队列中的远端数据可以按段拷回本地 mbuf。

| 模块 | 导出接口数 | 功能 |
| --- | ---: | --- |
| `lib/librte_ub_dsm` | 16 | SDK 映射、端点握手、共享内存布局、8 字节队列元素及 64 字节控制消息 |
| `lib/librte_ub_mempool` | 21 | 对等内存池、按需申请、按水位预补充、暂停与恢复、空闲整块回收、借还事件与统计 |
| `lib/librte_ub_mempool_ring` | 8 | 单生产者单消费者队列、直传、强制拷贝、按占用率切换、混合多段报文和压力统计 |
| `lib/librte_ub_ring` | 29 | 原分支保留的 user/provider 报文分发、共享比例、节点或超节点共享、缓冲区归还 |
| `drivers/net/ub_ring` | 3 | 挂接虚拟以太网端口、回收和 headroom 配置 |

demo2、demo4 沿用 client 发送、server 接收的虚拟网口，demo4 支持 PCAP 回放。demo3 直接操作队列。demo5 在各节点运行同一个程序，只需要 provider 列表。两类拓扑使用不同的控制消息和 chunk 0 语义，分开运行时应使用独立的 `--region` 和 `--prefix`。

## 编译和安装

在 64 位 Linux 上准备 GCC、Meson、Ninja、CMake、pkg-config、Python 3、pyelftools 和 ub-service-core 的 ubs-mem SDK。开发文件需要 `ubs_mem.h`、`ubs_mem_def.h` 和 `libubsm_sdk.so`。脚本支持系统搜索路径及 `/usr/local/ubs_mem`，自定义目录通过 `UBSMEM_PREFIX` 指向包含 `include/` 和 `lib/` 或 `lib64/` 的目录。

```bash
bash scripts/build_release.sh
# 自定义 SDK 和安装目录时可使用
UBSMEM_PREFIX=/opt/ubs_mem PREFIX="$PWD/install-debug" bash scripts/build_debug.sh
```

默认安装到源码根目录下的 `install/`，库在 `install/lib/`，PMD 在 `install/lib/dpdk/pmds-21.*/`。程序保留在 `demo{2,3,4}/build-release/{client,server}` 和 `demo5/build-release/ub_mempool_demo`。Debug 程序在对应的 `build-debug/`。两个脚本默认共用安装目录，需要并存时分别设置 `PREFIX`。

直接运行 Meson 时，`-Dub_ring=auto` 在 SDK 缺失时跳过 UB 模块，`-Dub_ring=disabled` 关闭 UB，`-Dub_ring=enabled` 要求 SDK 可用。两个构建脚本都显式启用 UB。自定义 SDK 路径使用 `-Dubsmem_prefix=/opt/ubs_mem`。

## 两节点验证

在两台已启动 UB 服务的主机使用相同版本、缓存行配置和内存布局。将 `node0,node1` 替换成两台主机的实际 hostname，按本机 CPU 调整核号。示例中 node1 负责调度，先启动它，在 TX 选择提示输入 `none`。node0 在提示处选择 `all`。两个进程会在初始化阶段相互等待。

```bash
# node1
./demo5/build-release/ub_mempool_demo --no-huge -l 1-3 --pn=node0,node1 \
  --region=equiv1 --prefix=eq1 --queues=2 --chunks=1024 --cache-size=8 --time=40
# node0
./demo5/build-release/ub_mempool_demo --no-huge -l 1-3 --pn=node0,node1 \
  --region=equiv1 --prefix=eq1 --queues=2 --chunks=64 --cache-size=8 --time=20
```

默认每块 64 个 chunk。node0 只有一块，`ub_active` 超过 1 表示它占用了远端容量。使用 Debug 程序检查接收侧 `bad=0`，Release 会跳过逐包校验。加 `--raw` 可检查直传。主节点应保持调度到其他进程完成归还，退出时检查是否出现 `outstanding ALLOC` 或 `leaked mbufs`。多个进程使用不同的 EAL 文件前缀时，`--file-prefix` 与 UB 共享内存的 `--prefix` 相互独立。

## 无硬件回归

```bash
python3 tests/test_ub_datapath.py ../ub-service-core/ubs-mem/src/app_lib/include
```

测试使用 SDK 真实头文件和临时文件映射模拟 SDK，编译实际的 DPDK、UB 库和 PMD。它检查三进程分发及两进程对等借还，覆盖本地优先、控制请求、预补充、回收、事件计数、混合多段报文、接收池空间不足、队列满时的所有权以及两种 headroom 模式。模拟库只用于测试。真实设备的跨机可见性、非缓存映射和性能仍需在目标环境验证。

更多细节见 [对等内存池设计](ub_mempool_design.md)、[补充与回收接口](lib/librte_ub_mempool/README.md) 和 [分发队列模型](demo2/ub_ring_model.md)。
