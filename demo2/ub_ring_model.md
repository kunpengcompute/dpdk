# DPDK 20.11 的 UB 内存语义分发

本实现从 `upstream_poc_replace_mem` 的 `e50f3fb5a6`（DPDK 24.11.7）移植到
DPDK 20.11.0。库放在 `lib/librte_ub_dsm`、`lib/librte_ub_ring`，网卡驱动放在
`drivers/net/ub_ring`。三个库使用 20.11 的 `DPDK_21` 符号版本。
所有参与进程应使用同一套 20.11 构建产物。共享内存直接保存 `rte_ring`
和报文头，未验证与 24.11 进程混跑。

## 编译

在 64 位 Linux 的项目根目录运行。需要 GCC、Meson、Ninja、CMake 3.16 以上、
pkg-config、Python 3 和 pyelftools。离线部署可使用 `scripts/fetch_deps.sh`
及 `scripts/install_deps.sh` 准备 Meson、Ninja 和 pyelftools，下载脚本默认面向
AArch64 Linux。另需安装 ubs-mem SDK 的 `ubs_mem.h`、`ubs_mem_def.h`
和 `libubsm_sdk.so`。编译脚本检查 SDK，找不到时会报错。

```bash
# 系统已安装 SDK 时可省略。自定义目录需包含 include 和 lib 或 lib64
export UBSMEM_PREFIX=/opt/ubs_mem

# 三种构建方式任选其一
bash scripts/build_release.sh
UB_RING_SUMMARY_LOG=1 bash scripts/build_analysis.sh
UB_RING_ANALYSIS=1 UB_RING_SUMMARY_LOG=1 bash scripts/build_debug.sh
```

- release 和 debug 默认安装到 `install`，analysis 默认安装到 `install-analysis`。
  可用 `PREFIX` 改为独立的绝对路径。DPDK 20.11 会拒绝从任何上级目录可被
  所有人写入的路径加载 PMD，安装目录应避开 `/tmp` 和 `/var/tmp`。
- 每个 demo 的 `build-release`、`build-analysis` 或 `build-debug` 目录包含
  `client` 和 `server`。构建脚本会检查动态库解析结果。
- 直接使用 Meson 时，`-Dub_ring=auto` 默认按 SDK 可用性选择是否构建 UB。
  需要 UB 时指定 `-Dub_ring=enabled`，自定义 SDK 使用
  `-Dubsmem_prefix=/opt/ubs_mem`。只构建原生功能可指定 `-Dub_ring=disabled`。
- 三级缓冲区分配在普通 release 中也生效。`build_analysis.sh` 额外开启
  `-Dub_ring_analysis=true`，按队列观察分配速率和压力，记录
  `[elephant] start`、`no-buffer`、`end` 和 `drained` 事件。
  `UB_RING_SUMMARY_LOG=1` 还开启周期统计。该选项要求同时启用分析模式。

## 真机运行示例

在启用 UB 内存服务的两个节点上分别启动下列程序。把 `provider01` 和
`user01` 替换为对应节点的实际 hostname。各端保持 `--pn`、`--un`、
`--region`、`--prefix` 一致。不同实验使用独立的前缀，避免与已有端点冲突。
示例为 1 个 provider、1 个 user、2 个队列，使用 analysis 构建。

```bash
# provider01
demo2/build-analysis/server --no-huge -m 1024 -l 1-4 --nq=2 \
    --pn=provider01 --un=user01 --region=region1 --prefix=ubdemo20 \
    --shared=25 --share-level=super --time=40

# user01
demo2/build-analysis/client --no-huge -m 2048 -l 1-5 --ns=2 --f=1 \
    --pn=provider01 --un=user01 --region=region1 --prefix=ubdemo20 \
    --pktlen=500 --time=30 </dev/null
```

`-m` 以 MiB 设置本地 EAL 内存。20.11 的 `--no-huge` 默认只有 64 MiB，
不足以容纳 demo2 和 demo4 的默认大环。上述数值为起点，多 provider、多队列
或大 PCAP 需增配。UB 内存另行计算。demo2 和 demo4 默认每个 provider 有
16,777,216 个 chunk，在 64 / 128 字节缓存行配置下，仅数据区就需要
37 / 38 GiB，另外还要预留共享环和元数据。demo3 的数据区约为 4 GiB。

- demo2 发送合成报文。使用多个 provider 时，指定例如
  `--pn=provider01,provider02`，所有 provider 启动各自的 server。
  `--share-level=node` 只借用目标节点的共享区，`super` 允许跨节点借用。
- demo3 只传递 ring 元素。将两端目录换为 `demo3`，客户端省略 `--pktlen`。
- demo4 回放经典 PCAP。发送线程多于队列时，共用队列的线程通过队列锁串行分配和发送。
  将两端目录换为 `demo4`，客户端将 `--pktlen`
  换为 `--pcap=traffic.pcap --bw=1000`，带宽单位为每个 sender 的 Mbps。
- 多进程同机运行时还需使用不同的 EAL `--file-prefix`，并为各进程分配独立
  的逻辑核。UB 的 `--prefix` 在同一组内仍需一致。

## 无 UB 设备的回归测试

```bash
python3 tests/test_memory_analysis.py
python3 tests/test_ub_datapath.py ../ub-service-core/ubs-mem/src/app_lib/include
```

第一个测试检查内存统计、大象流状态和构建开关。第二个只需要 SDK 头文件和
Linux 编译工具，在用户目录下临时构建 DPDK、UB 库与 PMD。测试以文件映射
模拟 SDK，运行两个 provider 和一个 user，检查双阶段握手、node/super
分配边界、跨节点借用、两段报文、headroom、原地解码、远端复制、回收和退出清理。
测试库只在该测试内编译，不随产品安装。真实设备上的映射属性、跨机一致性与
吞吐量仍需使用 UB 环境验证。

## 通信模型

> 适用代码：`lib/librte_ub_dsm/`、`lib/librte_ub_ring/`、`drivers/net/ub_ring/`、`demo2/`
> 分层：`ub_ring` -> `ub_dsm` -> `ubsmem`

以下说明适用于 20.11 的移植版本，旧版的 `tx_ring/rx_ring` 双环、
`return ring`、`collect_fetch/collect_dispatch` 两阶段 collect、`shadow_rx`、
`--nf` 参数均已删除。

## 1. 拓扑与约束

- **endpoint = 进程**：每个 provider 进程和一个 user 进程各占一个全局
  `endpoint_index`；排序规则是 provider 按 hostname 排序在前，user 按
  hostname 排序在后。
- **ub_ring 当前只支持一个 user endpoint**。`rte_ub_ring_provider_init()` 和
  `rte_ub_ring_user_init()` 都要求 `nb_users == 1`，不满足直接返回
  `-EINVAL`。provider 的归还路径固定写入这个 user 的 request ring。
- **一个物理 host 上最多一个 provider 进程**。provider 列表内的 hostname
  不允许重复（`ub_dsm` 初始化时校验），否则两个 provider 会算出同一个
  `endpoint_index` 和同一个 shm 名。
- **允许一个 host 同时跑 provider 和 user**：两个进程分别在 provider 列表和
  user 列表中出现一次，端点索引不同，shm 名也不同。
- 一个 user 可以连接多个 provider；总队列数
  `tq = Σ provider.rx_ring_count`，最大 `UB_RING_MAX_QUEUES`（512）。
- demo2/demo3/demo4 的 server 支持 `--shared=0..100`（共享率）和
  `--share-level=node|super`（共享层级，默认 `super`）。两者正交，且
  `--share-level` 在所有 provider 上必须一致。
- 当前 demo2 模型是单向的：user 只发送，provider 只接收。user 侧不配置
  RX queue，也不创建 dummy/rx mempool。

## 2. 共享内存布局

每个 endpoint 都有自己的 ubsmem shm，名字为：

```text
<shm_prefix>_e<endpoint_index>
```

每个 shm 的固定布局：

```text
metadata
  -> rx rings        (provider: rx_ring_count 个；user: 0 个)
  -> request rings   (nb_endpoints 个槽位，按 sender endpoint 索引)
  -> response rings  (nb_endpoints 个槽位，当前 ub_ring 未使用)
  -> private area    (provider/user 都可配置；ub_ring 用 provider 侧放 meta)
  -> chunk area      (仅 provider；user 为 0)
```

- `ub_dsm_metadata` 是双方共享的布局契约，包含 topology、每个 ring 的
  count/depth/element-size、各 region 的 offset（含 `priv_base/priv_size`）、
  chunk 的 `chunk_elt_size` 与 `chunk_stride`、phase 状态和 hostname。
- `priv_size` 是 ub_dsm common cfg 的字段，provider 和 user 的 shm 都可以
  配置；dsm 在 response rings 和 chunk area 之间预留该区域并发布
  `priv_base/priv_size`。ub_ring 的 provider 用这块区域放 provider meta，
  user 当前请求 0。`ub_dsm` 不解释 private area 的内容。
- ub_ring 的业务参数 `data_shared_ratio` / `data_share_level` **不在**
  `ub_dsm_metadata` 里：provider 把 ub_ring provider meta 写在 private area，
  user 侧轮询 ready 后读取。
- shm 总大小按 4MB 向上对齐，满足 ubsmem 的分配要求。
- request/response ring 的槽位数等于 endpoint 总数；slot `i` 的语义是
  “endpoint `i` 作为发送方的槽位”。

## 3. chunk 与 buffer 格式

provider 的 chunk 区域按 `chunk_stride` 切分：

```text
chunk_elt_size : 应用可见的 buffer 大小（ub_ring 不解释其内容）
chunk_stride   : ALIGN(UB_DSM_CHUNK_HDR_SIZE + chunk_elt_size, RTE_CACHE_LINE_SIZE)
```

每个 chunk 的前 64B 是 dsm/ub_ring 共用的 ownership header，应用 buffer
从 `chunk_base + offset + 64` 开始：

```text
+----------------------+------------------------------+
| 64B ownership header | app-visible buffer            |
| node_index:8         | chunk_elt_size bytes          |
| offset:56            |                              |
+----------------------+------------------------------+
```

- `node_index` 是拥有该 chunk 的 provider endpoint index。
- `offset` 是 chunk 起始相对 chunk area 的字节偏移。
- ring 中传递的元素统一打包为 `node_index << 56 | offset`；0 保留为 NULL
  终止符，所以每个 provider 的 chunk 0 不使用。
- `chunk_elt_size` 不是 stride。PMD 做容量判断时必须使用
  `chunk_stride - 64`（`rte_ub_ring_get_data_elt_stride()` 返回 stride，
  `rte_ub_ring_get_data_elt_size()` 返回应用元素大小）。
- chunk 0 不参与分配（offset 0 是 NULL 终止符），它的 header 不再承载
  控制信息。
- ub_ring 的 provider meta 放在 dsm 预留的 **private area**：magic、
  version、`data_shared_ratio`、`data_share_level` 和 ready 标志。
  provider 在 DATA_RING_READY 之前写入，user 侧用 acquire 读 ready。
  `ub_dsm` 只负责预留和发布 `priv_base/priv_size`，不解释这些业务字段。

## 4. ring 清单

### 4.1 shm 内的环（ub_dsm 创建）

所有 shm ring 都是 `RING_F_SP_ENQ | RING_F_SC_DEQ`。

| ring | 位置 | 生产者 | 消费者 | 用途 |
|---|---|---|---|---|
| provider `rx[q]` | provider shm | user 的 flush 线程（每个 queue 唯一） | provider worker `q` | 用户发送数据到 provider |
| user `request[i]` | user shm | provider `i` 的 drain 线程（SP） | user 的唯一 collect 线程（SC） | provider 把 buffer 归还给 user |
| provider `request[i]` | provider shm | 当前未使用 | 当前未使用 | 预留 |
| `response[i]` | 每个 shm | 当前未使用 | 当前未使用 | 预留 |

> 旧版的 “return ring” 已经删除。provider 的归还动作现在写 user 的
> request ring，由 user 的 collect 线程统一回收。

### 4.2 user 本地环（ub_ring 创建）

| ring | 深度 | flags | 生产者 | 消费者 |
|---|---|---|---|---|
| `data_e<pi,q>` | `next_pow2(part_count + 1)` | MP/SC（`RING_F_SC_DEQ`） | collect、free_buf（MP；TX 失败优先回 cache） | 该 queue 的唯一 sender（SC，经 per-queue cache） |
| `shrd_e<pi>` | `chunk_count` | MP/MC（flags=0） | collect、free_buf（MP） | `alloc_buf_ex()` level 2/3（MC） |
| `stx<q>` | `2 * chunk_count` | MP/SC（`RING_F_SC_DEQ`） | 多个 sender（MP） | 每 queue 唯一 flush 线程（SC） |
| `pending<q>` | `UB_RING_FLUSH_BURST` | 单线程数组 | 唯一 flush 线程 | 同一 flush 线程 |

- `data_e<pi,q>` 是 provider `pi` 的第 `q` 个 queue 的 exclusive 份额。
  provider 的 exclusive slice 按它自己的 `nb_queues` 连续、尽量均匀地
  切分；每个 queue 只由目标该 queue 的 sender 分配。
- `shrd_e<pi>` 是 provider `pi` 的 shared slice 空闲表，仍然全局共享，
  不按 queue 拆分。`data_shared_ratio == 0` 时该 ring 为空；非 0 时无论
  `data_share_level` 是 node 还是 super，都会正常创建并填充。
- 每个 `{provider, queue}` 有一份 **single-owner alloc cache**：该 queue
  的唯一 sender 第一次 `alloc_buf_ex(q, &pi)` 时成为 owner，之后用
  `rte_ring_sc_dequeue_burst()` 一次 refill 512 个，热路径从数组取；
  cache 容量 1024，给 TX 失败回退留余量。ring 本身仍是 MP/SC：
  collect/free 等生产路径是 MP enqueue，consumer 只有 owner sender。
- 每个 rxq 有独立的 L2/L3 cache，容量和 refill 都是 512：
  - L2 缓存目标 provider 的 shared slice，`mc_dequeue_burst(512)` 一次填充；
  - L3 缓存 `super` 模式下其他 provider 的 shared slice，一次 refill 按
    provider 顺序最多取 512 个，热路径从数组 pop。
  两者都由该 queue 的唯一 sender 独占，不需要锁；非 owner lcore 走 uncached
  路径。`node` 模式不会填充 L3。
- 为防止突发结束后 fallback cache 长期占用 buffer，`alloc_buf_ex()` 内做
  连续命中计数：连续 256 次 L1 命中，归还该 rxq 的 L2+L3 cache；连续
  256 次 L1 或 L2 命中，归还该 rxq 的 L3 cache。L2 命中会打断 L1 连续
  计数，L3 命中会打断两个计数。这样 burst 退去、L1/L2 恢复后，之前预取
  的 shared buffer 会自动释放。
- 共享策略由 `data_shared_ratio` 和 `data_share_level` 两个**正交**参数
  控制：
  - `data_shared_ratio`：每个 provider 的 chunk 中有多少进入 shared
    slice；0 表示完全没有 shared buffer。
  - `data_share_level`：`super` 时目标 provider 的 shared 用完后，可以
    继续借其他 provider 的 shared；`node` 时只能用目标 provider 自己的
    shared，不再进入其他 provider 的 shared ring。
  - 两者互不推导：`node + ratio>0` 仍然保留本地 shared slice，只是不跨
    节点借用。
- 三级分配现在全部封装在 ub_ring 的 `rte_ub_ring_alloc_buf_ex()` 里：
  目标 queue 的 exclusive -> 目标 provider 的 shared（rxq L2 cache） ->
  `super` 模式下其他任意 provider 的 shared（rxq L3 cache）。`node`
  模式在目标 shared 失败后直接返回 NULL。
  `_ex()` 同时返回实际 owner `pi`，PMD 用它打包 `{pi,off}`，因此跨
  provider 借用也能正确归还。不会借用同一 provider 其他 queue 的
  exclusive 份额。所有 provider 的 chunk 几何必须一致，因此借用时不再
  逐个比较 stride。
- `data_share_level` 必须是实例级统一值：`user_init` 读取所有 provider
  在 private area 中发布的 level，不一致直接失败；`node`/`super` 的
  枚举值默认是 `super`（0），保持旧行为。
- `stx<q>` 与 `pending<q>` 都只由每 queue 唯一的 flush 线程访问；
  `pending` 是线性 FIFO，未发送的尾部留在数组里，下一轮从 `head`
  继续发送，不再重新入队。
- ub_ring 的 `return_burst()` 不做重试、不保存 pending：只尝试一次并
  返回实际接收的数量；未接收的尾部由调用方负责重试。
- user 侧归还不设 pending：collect 按 owner/slice/queue 直接回
  `data_e<pi,q>`/`shrd_e`；TX 失败在同 owner lcore 上优先回该 queue 的
  cache，cache 满才回 ring。正常归还一定有空位；如果 ring full，说明
  重复归还或 owner/slice 错误。

### 4.3 dummy mempool / 应用 RX mempool

server/provider 侧 PMD 仍保留一个 dummy pool，用于本地 wire buffer 的
零拷贝 RX：

1. 本地 buffer：`dec()` 原地恢复 `rte_mbuf`，`m->pool` 指向 dummy pool；
2. 远端 buffer：如果 app 给 rxq 配置了 mempool，`dec()` 复制到该
   mempool，然后把 wire buffer 放进 dummy pool；
3. 应用 `rte_pktmbuf_free()` 把本地对象放回 worker 的 per-lcore cache；
4. cache 溢出后进入 dummy pool 的 ring；
5. drain lcore 调用 `rte_eth_ub_ring_drain()`，把整批 buffer 通过
   `rte_ub_ring_return_burst()` 送到 user request ring；PMD 自己保存
   未接收尾部，下一次首先排空该 pending。

demo2 server 创建 `demo2_rx` mempool，并在 `rte_eth_rx_queue_setup()` 中
配置给每个 RX queue；因此远端 provider 的 buffer 会走应用 mempool 的拷贝
路径。

user 侧是纯发送端：不创建 dummy pool，也不需要 RX mempool。
PMD 对 user handle 的 `rte_eth_rx_queue_setup()` 直接返回 `-EINVAL`，
`eth_rx()` 也直接返回 0；user 不暴露 RX queue 能力。

## 5. 初始化与握手

1. **provider/user 各自创建 shm**
   - provider shm 含 chunk area；
   - user shm 只有 metadata + rings；
   - 两者都写入 `META_READY`。
2. **phase 1：META_READY + generation 握手**
   - 每个 endpoint 按 `{prefix}_e{i}` 查找并映射所有 peer shm；
   - 校验 `endpoint_index`、`nb_endpoints`、provider/user 数量、ring 几何、
     chunk 几何、`chunk_stride == ALIGN(64 + chunk_elt_size, RTE_CACHE_LINE_SIZE)`，并按
     metadata 重算 region offset；
   - metadata 里带一个每次进程启动都重新生成的 `generation`，以及
     `peer_generation[i]`（本端接受的 peer i 的 generation）；
   - phase 1b：每个 endpoint 必须看到所有 peer 回显自己的 generation。
     如果 peer 回显的是非零旧 generation，说明它仍绑定上一代 shm
     （例如 provider 异常退出后 shm 被 user 引用而无法释放，provider
     重启后重新握手），此时直接拒绝握手；
   - metadata 版本或拓扑不匹配直接失败，避免 stale shm 被误用。
3. **ub_ring 初始化本地资源**
   - provider：建立自己 `rx[q]` 的本地视图，并在 DATA_RING_READY 之前
     把 ub_ring provider meta（`data_shared_ratio`、`data_share_level`、
     ready）写入 dsm 预留的 private area；
   - user：为每个 provider 的**每个 queue** 创建 `data_e<pi,q>`，再创建
     一个 `shrd_e<pi>`；等待并读取每个 provider 的 private area meta，
     校验 level 一致，按 `data_shared_ratio` 拆分 exclusive/shared slice，
     再把 exclusive slice 按 `nb_queues` 连续切分成 queue 份额。
4. **phase 2：DATA_RING_READY**
   - 本地数据环填充完成后调用 `rte_ub_dsm_set_data_ready()`；
   - 等待所有 peer 的 `DATA_RING_READY` 置位后才返回。
5. 任何一步失败都走 `rte_ub_ring_fini()` -> `rte_ub_dsm_fini()`。

## 6. demo2 线程模型

client（user）需要 `ns + nf + 1` 个 worker lcore：

| lcore | 线程 | 工作 |
|---|---|---|
| `lc[0..nf-1]` | flush_worker × nf | 每个 flush 线程独占一组 queue：`stx[q]` SC 出队 -> `pending[q]` -> provider `rx[q]` SP 入队；remote ring 满时尾部留在 `pending[q]`，下一轮从 `head` 重试 |
| `lc[nf]` | collect_worker | 唯一 collect 线程：遍历本 user 的 request ring 槽位，SC 出队 `{pi,off}`，按 owner/slice/queue 分组后 MP 入 `data_e<pi,q>` 或 `shrd_e<pi>` |
| `lc[nf+1+s]` | sender s | 对该 sender 的每个目标 queue：`alloc_buf_ex(q, &pi)` 自动完成 exclusive -> 目标 shared -> (`super`) 其他 shared，并返回实际 owner -> PMD `enc()` 拷贝到 shm -> `mp_send_burst()` 入 `stx[q]` |

server（provider）需要 `nq + 1` 个 lcore：

| lcore | 线程 | 工作 |
|---|---|---|
| `lc[0]` | drain_worker | 循环 `rte_eth_ub_ring_drain()`：dummy pool ring -> `return_burst()` -> user request ring |
| `lc[1+w]` | worker w | `rte_eth_rx_burst(q=w)` -> PMD `dec()`：本地 buffer 原地解码进 dummy pool，远端 buffer 复制进应用 RX mempool -> 业务处理 -> `rte_pktmbuf_free()` |

队列分配：

- demo2 和 demo3 的 sender 必须满足 `ns <= tq`，连续分块，每 queue 恰好一个 sender。
  `data_e<pi,q>` 是 MP/SC（`RING_F_SC_DEQ`），多个 sender 共用 queue
  会违反单消费者契约，因此 demo2/demo3 直接拒绝 `ns > tq`。**每个 queue
  一个 sender 时，queue 的 exclusive 份额才等价于该 sender 的私有内存。**
- flush：`nf <= tq` 时连续分块，每 queue 只属于一个 flush 线程；多出的
  flush 线程空转。
- collect：固定一个线程，不再按节点拆分 fetch。

## 7. 一个 buffer 的完整往返

```text
sender
  -> alloc_buf_ex(q,&pi): exclusive -> target shared -> (super) foreign
     (data_e<pi,q> / shrd_e<pi> / shrd_e<other>)，返回实际 owner pi
  -> PMD enc() 写入 chunk                   (chunk_base + off + 64)
  -> mp_send_burst(stx[q])                  (MP/SC)
flush
  -> flush_tx: stx[q] -> pending[q]         (linear FIFO)
  -> pending[q] -> provider rx[q]           (SP/SC)
provider worker
  -> recv_burst(rx[q])                      (SC)
  -> dec() 本地: 原地恢复 (pool = dummy)
  -> dec() 远端: 复制到应用 rx mempool
  -> rte_pktmbuf_free()                     (本地 -> dummy ring；远端 -> rx mempool)
provider drain
  -> rte_eth_ub_ring_drain()                (SC dummy ring)
  -> return_burst()                         (SP, user request[i])
user collect
  -> request_ring_from(peer)                (SC)
  -> MP enqueue 到 data_e<pi,q> / shrd_e    (按 offset 反推 queue)
```

buffer 所有权：

| 阶段 | 位置 | 持有者 |
|---|---|---|
| 空闲 | `data_e<pi,q>`/`shrd_e`，exclusive 还可能在 per-queue cache | user |
| 发送中 | `stx` -> provider `rx` | user -> provider |
| 处理中 | provider worker 的 mbuf | provider |
| 归还中 | dummy pool -> user `request` | provider -> user |
| 回到空闲 | `data_e<pi,q>`/`shrd_e` | user |

## 8. 并发契约

| 资源 | flags | 入队方 | 出队方 |
|---|---|---|---|
| provider `rx[q]` | SP/SC | 该 queue 的唯一 flush 线程 | 该 queue 的唯一 provider worker |
| user `request[i]` | SP/SC | provider `i` 的唯一 drain 线程 | 唯一 collect 线程 |
| `data_e<pi,q>` | MP/SC | collect + free_buf + TX 失败 cache 溢出 | 该 queue 的唯一 alloc_buf（cache refill） |
| per-`{pi,q}` data cache | 单 owner 数组 | 该 queue 的 alloc_buf（refill） + 同 lcore TX 失败回退 | 同 queue 的 alloc_buf |
| `shrd_e<pi>` | MP/MC | collect + free_buf | `alloc_buf_ex()` level 2/3 |
| `stx[q]` | MP/SC | 多个 sender | 每 queue 唯一 flush 线程 |
| `pending[q]` | 单线程数组 | 唯一 flush 线程 | 同一 flush 线程 |
| PMD `ret_pending` | 单线程数组 | 唯一 drain 线程 | 同一 drain 线程 |
| provider dummy pool ring | MP put / SC get | 多个 RX worker 的 cache 溢出 | 唯一 drain 线程 |

关键约束：

1. 每个 provider `rx[q]` 只能有一个 flush 生产者；`nf` 个 flush 线程必须
   按 queue 独占划分。
2. user request ring 的 SP 生产者必须是该 provider 的唯一 drain 线程；
   `return_buf()` 在 provider 侧不能由多个线程并发调用。
3. `data_e<pi,q>`/`shrd_e` 的生产者可以有多个（collect、free_buf、TX
   失败 cache 溢出），所以使用 MP enqueue；`data_e<pi,q>` 的消费者必须
   是目标该 queue 的唯一 sender，`shrd_e` 可以被多个 sender MC dequeue。
4. collect 线程只能有一个；它同时是 request ring 的唯一消费者和各 data
   ring 的 MP 生产者。
5. 每个 queue 只有一个 sender，exclusive 内存按 queue 隔离。per-queue
   cache 只能由该 queue 的 owner sender 访问；其他 lcore 必须绕过 cache
   直接走 ring，多个 sender 共用 queue 会破坏 SC 契约（demo2/demo3
   拒绝 `ns > tq`）。

## 9. 边界与失败处理

初始化时已校验：

- `nb_providers + nb_users <= UB_DSM_MAX_ENDPOINTS`；
- provider/user 列表内 hostname 唯一、非空、长度合法；
- `region`、`shm_prefix` 长度能容纳 endpoint 后缀；
- `nb_users == 1`（ub_ring）；
- `nb_chunks >= 2`、2 的幂、且不超过 DPDK ring 上限的一半（`shadow_tx`
  深度是 2×chunk count）；
- `chunk_elt_size > 0`，`chunk_stride == ALIGN(64 + chunk_elt_size, RTE_CACHE_LINE_SIZE)`；
- 所有 provider 的 `chunk_elt_size` / `chunk_stride` 必须一致（`user_init`
  校验；跨 provider 借用依赖这一点）；
- `data_shared_ratio` 在 `[0,100]`（ub_ring 参数，不经过 ub_dsm）；
- `data_share_level` 是 `super` 或 `node`，且所有 provider 必须一致；
- 总队列数 `tq <= UB_RING_MAX_QUEUES`；
- request/response/rx ring 的 depth 是 `[2, RTE_RING_SZ_MASK]` 内的 2 的幂。

运行期注意：

- `flush_tx()` 的 `pending` 数组容量是 `UB_RING_FLUSH_BURST`；`len > 0`
  时不会去 `stx` 取新元素，未发送的尾部原地保留，顺序不变。
- provider 的 `return_burst()` 只尝试一次并返回实际接收数量；未接收的
  尾部由 PMD 的 `ret_pending` 保存，下一次先排空。pending 非空时 drain
  停止从 dummy pool 取新 buffer，避免丢 buffer。
- user 的 `return_burst()` 不设 pending；`data_e<pi,q>`/`shrd_e` 的容量
  保证正常归还不会满。
- provider 的 exclusive slice 按自己的 `nb_queues` 均分；不同 provider
  的 queue 份额可以不同（例如 8G/8q = 1G/q，8G/4q = 2G/q）。
- queue 的 exclusive 用尽后，ub_ring 的 `alloc_buf_ex()` 仍按 shared
  fallback 取 buffer，因此一个 sender 的**独占**上限是 queue 份额，但
  总使用量还可能包含 shared。
- user handle 是 TX-only：没有 dummy pool，也不需要 RX mempool；
  provider handle 是 RX-only。
- `rte_ub_ring_fini()` 不负责把在途 buffer 全部归还；应在停止 sender /
  flush / collect 之后调用。退出瞬间的残留只影响统计。
- `ub_dsm` 的 shm 名按 endpoint 区分；同一 host 上的 provider/user 不会
  互相覆盖。
