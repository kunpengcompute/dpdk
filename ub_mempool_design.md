# UB MemPool / UB MemPool Ring 设计共识

> 状态：设计共识（**latest wins**）。与早期回答冲突时，以本文“最终决定”为准；早期决定列入“已废弃/被取代”。
> 日期：2026-10-29
> 范围：基于现有 `ub_dsm` 的多节点 UB memchunk 分配，以及单进程内 mbuf 队列。
> 备注：当前 checkout 的 `ub_dsm` 已不携带 `data_shared_ratio`（共享率在 `ub_ring` 的 cfg 里）；新 mempool 全共享，不读 ratio。

---

## 1. 拓扑、角色、线程

- 多台服务器；**每台服务器一个进程**（不再有 provider + user 两个进程）。
- 每个进程是 `ub_dsm` 的 **provider-only endpoint**；去掉 user endpoint 数量要求（`nb_users = 0`）。进程既拥有 provider chunk 区，也调用 alloc/free。
- 所有 chunk 全共享；**不引入 shared / exclusive 概念**。共享率由 `ub_ring` 管理，新 mempool 忽略它。
- 新 mempool **独占** provider 的 `ub_dsm` chunk 区；旧 `ub_ring` 不在同一实例上跑。
- **master = 最大 provider endpoint index**（providers 按 hostname 排序，即 `nb_providers - 1`）。
- 选主在**新库**内完成：`mem_init` 读 `ub_dsm` meta 的 `nb_providers` / `endpoint_index` / `is_provider`，计算并缓存；`rte_ub_mempool_is_master(mp)` 查缓存。`ub_dsm` 不新增 master API。
- **所有线程由应用管理**：producer/consumer、master 的 `run` 线程；库不创建线程。应用创建线程并调用 `rte_ub_mempool_run(mp)`。
- `run` **无参数**；单次调用遍历所有 EP request ring 一次；返回处理请求数，异常返回负值；应用线程循环调用，空闲时自行 `rte_pause` / sleep。
- `rte_ub_mempool_stop(mp)` 置 stop flag，让阻塞在 ALLOC 等 response 的 worker 返回 `-ESHUTDOWN`；应用在 join worker **之前**调用它，然后再调 `rte_ub_mempool_fini(mp)`（fini 置 stop、等 `run` 退出、归还块并释放）。不单独提供 `mem_stop` 之外的生命周期接口。

---

## 2. 分层与 API

```text
应用
  ├─ ub mempool ring：8B data ring，send_burst / recv_burst
  └─ ub mempool：标准 rte_mempool + custom ops，get/put，is_master / run / fini
       └─ ub_dsm（库内部）：provider init / 握手 / phase 2 / 拓扑 / shm / 64B control rings
```

- `ub mempool` 对上暴露**标准 `struct rte_mempool *`**；应用用 `rte_mempool_get/put/avail_count`。
- `ub mempool` 把 `ub_dsm` 完全包在内部：应用不包含 `rte_ub_dsm.h`、不持有 DSM handle、不调用任何 `rte_ub_dsm_*`。`rte_ub_mempool_create(const struct rte_ub_mempool_cfg *cfg)` 内部完成 provider init、phase 2 和 pool 创建；`rte_ub_mempool_fini(mp)` 在释放 pool 后释放 DSM。
- `rte_ub_mempool_is_master(mp)`、`rte_ub_mempool_get_endpoint_index(mp)`、`rte_ub_mempool_get_nb_endpoints(mp)`、`rte_ub_mempool_obj_is_local(mp, obj)`、`rte_ub_mempool_obj_chunk(mp, obj, &owner, &chunk)`、`rte_ub_mempool_chunk_obj(mp, owner, chunk)`、`rte_ub_mempool_owner_is_local(mp, owner)`、`rte_ub_mempool_run(mp)`、`rte_ub_mempool_fini(mp)` 都拿 `mp`。
- `ub mempool ring`：`rte_ub_mempool_ring_create(ub_mp, raw_mp, cfg)` 内部 `rte_ring_create_elem` 创建 8B 元素 ring 并封装；`send_burst(q, mbufs, n, copy)`、`recv_burst(q, mbufs, max)`、`rte_ub_mempool_ring_destroy(q)`。应用管理 producer/consumer 线程；库拥有 ring/handle 生命周期，**不拥有线程**。
  ```c
  struct rte_ub_mempool_ring_cfg {
      const char *name;   /* required, unique */
      uint32_t depth;     /* power of 2, >= 2 */
      int socket_id;      /* -1 -> SOCKET_ID_ANY */
  };
  ```
- 应用流程：
  `rte_ub_mempool_create(cfg)` → 若 `is_master`，应用起线程跑 `run` → `rte_ub_mempool_ring_create` → send/recv → destroy → `rte_ub_mempool_fini`。应用不再单独做 DSM init/phase 2/fini。

---

## 3. Chunk / super-block / ownership

- `chunk 0` **可用**；`ub_ring` 的 “chunk 0 reserved / packed 0 == NULL” 约束不适用。
- 所有 chunk `0 .. chunk_count-1` 可用；super-block 从 chunk 0 开始；数量 `chunk_count / SB`；无 reserved chunk、无 63-chunk 尾、无 chunk 0 control header。
- SB（super-block 大小）：
  - **SB 是 `ub_mempool` 的概念，`ub_dsm` 不感知**；`ub_dsm` 只暴露 `chunk_count`/`chunk_stride`/`chunk_base`。
  - 编译期宏 `UB_SB_CHUNKS`，默认 64，可配；**编译期检查 `<= 64` 且 2 的幂**；bitmap 为单个 `uint64_t`。
  - 所有 provider 用同一个 `UB_SB_CHUNKS` 编译；`chunk_count % UB_SB_CHUNKS == 0`、`chunk_index % UB_SB_CHUNKS == 0` 由 `ub_mempool` 校验。v1 不做运行时 SB 发布/交换，避免把 SB 概念带进 `ub_dsm`。
- 每个 chunk 的 64B `ub_dsm` header 前 8B 存 `{owner:8, offset:56}`（复用 `ub_ring_buf_hdr` 布局）。**master 在 `mem_init` 时一次写所有 provider 的 header**；`.val == 0` 在 provider 0 / chunk 0 时合法，新 ops 必须按字段读，**不能当 NULL**。
- UB chunk payload 承载 mbuf 对象；mempool cfg 给出 per-mbuf `priv_size` 和 `data_room`；`rte_ub_mempool_create` 内部计算 `elt_size = sizeof(struct rte_mbuf) + priv_size + data_room`，并填进 DSM provider cfg 的 `chunk_elt_size`，`ub_dsm` 将 64 字节头和 `elt_size` 相加，再按 `RTE_CACHE_LINE_SIZE` 对齐得到 `chunk_stride`。应用不再接触 `ub_dsm_provider_cfg`。`ub_dsm` 的 `priv_size` 是“response ring 和 chunk 区之间的全局私有区”，和 per-mbuf priv 无关；`ub_mempool` 把它设为 0。
- 跨 provider 约束（`mem_init` 校验）：所有 provider 的 `chunk_elt_size` 必须等于库内部计算的 `elt_size`（per-mbuf `priv_size`/`data_room` 来自 mempool cfg，所有节点应使用相同值）；`chunk_count` 可以不同；每个 provider 要求 `chunk_count >= SB` 且 `chunk_count % SB == 0`，否则没有完整 super-block，`mem_init` 返回 `-EINVAL`。全 pool 统一 `elt_size`/`data_room`，`send_burst` 的 UB mbuf 容量可预测。
- `n` = 全局 chunk 数（所有 provider `chunk_count` 之和）；UB pool 的 `rte_mempool` 用这个 `n`。

---

## 4. UB mempool（每进程）

- `rte_ub_mempool_cfg`：
  ```c
  struct rte_ub_mempool_cfg {
      const char *name;      /* NULL -> "ub_mp_<endpoint_index>" */
      int socket_id;         /* mempool/transport socket; -1 -> any */
      uint32_t numa_id;      /* transport NUMA id */
      uint32_t cache_size;   /* 0 -> UB_MEM_CACHE_SIZE (63) */
      uint32_t retry_max;    /* 0 -> UB_MEM_RETRY_MAX (1000) */
      uint16_t priv_size;    /* per-mbuf private data, RTE_MBUF_PRIV_ALIGN */
      uint16_t data_room;    /* per-mbuf data room */

      const char **provider_nodes; /* provider hostnames */
      uint32_t nb_providers;       /* 1..UB_MEM_MAX_ENDPOINTS */
      const char *region;          /* transport region */
      const char *shm_prefix;      /* shm name prefix */
      uint32_t nb_chunks;          /* this provider's chunks, power of two,
                                    * multiple of UB_SB_CHUNKS */
  };
  ```
  库内部计算 `elt_size`；应用不再调用 `rte_ub_mempool_elt_size()`，也不填 DSM cfg。`socket_id` 同时用于 mempool 和 transport，`numa_id` 用于 transport。控制 ring 的 element size/depth（64B/256/8）是库内部常量。
- 配置所有权：`rte_ub_mempool_create` 堆拷贝 cfg（含 name），把拷贝传给 `set_ops_byname`；`ops->alloc` 把它存进 state（接管所有权）；`ops->free` 释放 name/cfg/state，且必须容忍 `pool_data == NULL`；alloc 失败时 `create` 释放拷贝、把 `mp->pool_config` 置 NULL、调 `rte_mempool_free(mp)`。堆拷贝里的 `provider_nodes`/`region`/`shm_prefix` 指针在 DSM init 完成后清空，避免长期持有应用字符串。
- 创建：
  `rte_mempool_create_empty(name, n, elt_size, cache_size, sizeof(struct rte_pktmbuf_pool_private), socket, 0)`；
  `rte_mempool_set_ops_byname(mp, "ub_mempool", cfg_copy)`；
  填 `struct rte_pktmbuf_pool_private { .mbuf_priv_size = priv_size, .mbuf_data_room_size = data_room }`，调 `rte_pktmbuf_pool_init(mp, &mbp_priv)`；
  手动 `rte_mempool_ops_alloc(mp)` + 置 `RTE_MEMPOOL_F_POOL_CREATED`；
  `ops->free` 释放。
- `private_data_size = sizeof(struct rte_pktmbuf_pool_private)`；`cache_size` 默认 **63（SB-1）**，可配；`rte_mempool_create_empty` 要求 `3*cache_size/2 <= n`（`cache_size=63` 时 `n >= 94`，小规模测试要放大 `n` 或调小 `cache_size`）；native per-lcore cache 保留（一进程内 lcore 独立）。
- `ops->alloc` 用 `rte_malloc` 分配本地 `ub_mempool_state`：
  active descriptors 数组 `n/SB`、每块 64-bit bitmap、`active_ids` / `free_ids` / `empty_ids`、free count、`ub_dsm` handle、master flag、控制 ring 指针、三把锁；
  `mp->pool_data = state`。
- descriptor 的 bitmap 在 **从 master 拿到 block 时初始化为 0（全部 free）**；`dequeue` 置 bit（chunk 交给调用者），`enqueue` 清 bit；全 0 表示整块空闲。`active_ids` 保存本进程当前管理的 block（`returning` 的 block 已摘除）；`free_ids` 保存有部分空闲 chunk 的 block；`empty_ids` 保存整块空闲、留在本地做 reserve 的 block。两个 free list 用 descriptor 里缓存的 `active_pos` / `free_pos` 做 O(1) 增删。
- 并发：三把锁——`state_lock`（短临界区，保护 active/free/empty list、descriptor、bitmap、free count）、`req_lock`（短临界区，保护 request ring 的 producer，ALLOC/FREE 入 ring 都走它）、`alloc_lock`（one-outstanding，保护 ALLOC 的 `seq` 和 response poll；等待 response 期间持有，但**不持** `req_lock`/`state_lock`）。`enqueue` 只碰 `state_lock` 和 `req_lock`，所以一个 lcore 等 ALLOC response 不会挡住其他 lcore 发 FREE；`enqueue` 按 `UB_MP_FREE_BURST`（32）批处理：锁外解析 chunk header，一次 `state_lock` 更新整批 bitmap/list，释放后发 FREE，再一次锁提交/回滚。所有 list 操作都是 O(1)，`state_lock` 临界区不再随 `nb_active` 增长。`run` 线程不能调用 `rte_mempool_get/put`，否则会在 `alloc_lock` 上自己等死。
- `get_count` **只返回本地**可分配 chunk 数（部分空闲 block + 本地空 block reserve）；不含 master free；`rte_mempool_avail_count` 保守。
- 每进程一个 UB pool；不做 primary/secondary 共享 `struct rte_mempool`（一节点一进程）。

---

## 5. ops dequeue / enqueue

### 5.1 dequeue

- `state_lock` 下先看本地：`local_free >= n` 时 `ub_mp_fill_local()` 直接从 `free_ids`（部分空闲 block）尾部取，取空了再取 `empty_ids`（本地空 block reserve）；每取一个 bit 是 O(1)，不再扫描 `active_ids`，所以耗时和 `nb_active` 无关。否则算 `need = n - local_free`、`blocks = ceil(need / SB)`，释放 `state_lock`。
- 本地不够：拿 `alloc_lock`（one-outstanding）。如果已有 outstanding，先**非阻塞** poll response；没有 outstanding 才按 `count = min(4, blocks)` 发一个 64B ALLOC，记录 `outstanding_seq`，然后**立即返回 `-ENOENT`**。
- 数据路径**不等待 master response，也不等待 RX free**：应用下一次 retry 会再次进入 `dequeue`；如果 response 已到就插入 block 并从本地 fill；如果 RX 已把 chunk free 回本地就直接 fill；两者都没有就继续返回 `-ENOENT`。
- response 成功 → 插入 block；response ENOMEM → 清 outstanding 并设置 `alloc_cooldown`（256 次 dequeue 尝试），避免应用快速重试时形成 master 请求风暴。
- outstanding 期间不会重复发 ALLOC；下一次 `dequeue` 先 poll，迟到的 response 会在之后的 retry 中处理，不会丢 block。
- `UB_MEM_RETRY_MAX` 默认 **1000**，每次 `rte_pause()`；`cfg->retry_max` 可覆盖。**它只限制“把请求送进 request ring”**：`req_lock` 下 ring 满时最多重试 `retry_max` 次，仍满返回 `-EAGAIN`。
- `fini` 时会 drain 遗留的 outstanding response，避免 master 已授予的 block 丢失。
- `run` 线程不能调用 `rte_mempool_get/put`（会在 `alloc_lock` 上自己等自己）。

### 5.2 enqueue（free）

- `enqueue` 按 `UB_MP_FREE_BURST`（32）分批；每批先在**锁外**读 `m - 64` header（`owner`, `offset`），算好 `block_id` / `bit`。
- 一次 `state_lock` 更新整批 bitmap/list：清 bit、free count++；block 从满变非满 → 加入 `free_ids`；block 从非满变全空 → 从 `free_ids` 摘除并加入 `empty_ids`。**free 路径不向 master 发任何控制消息**。
- block 归还由 TX 的分配路径驱动：`ub_mp_dequeue()` 在满足本次分配后，如果 `local_free > trim_high`（默认 `total_chunks/2`），调用 `ub_mp_trim()`：从 `empty_ids` 取最多 `UB_MP_TRIM_BURST`（32）个空 block，标记 `returning`、从 `active_ids` 摘除、`local_free -= SB`；释放 `state_lock` 后逐块发 `FREE_SUPERBLOCK`，再一次锁提交/回滚。失败时清 `returning`、放回 `active_ids` / `empty_ids`、`local_free += SB`。
- 如果 FREE 已发出、但本地还没提交，master 又把同一个 block 分配给本进程：`ub_mp_insert_block()` 允许 `returning` 的 block 重新插入；trim 提交时发现 `returning` 已被清就跳过。
- 这样 RX 只把 chunk 还到本地 ring/free list；只有 TX 发现本地空闲 buffer 超过高水位时才批量归还 master，减少同 master 的通信频率。
- `rte_ub_mempool_get_stats()` 暴露 `local_free` / `nb_active` / `nb_free_blocks` / `nb_empty_blocks` / `trim_high`，用于确认本地回收是否生效。

---

## 6. 控制协议（ub_dsm 64B）

- `ub_dsm` 原地扩展：
  - `req_ring_esize = resp_ring_esize = 64`；`dsm_validate_cfg` 放宽为 4 的倍数；
  - `ring_sz` 用 `rte_ring_get_memsize_elem(esize, depth)`；
  - `layout_offsets` 按 elem size 计算；
  - `init_shm_ring` 仍 in-place `rte_ring_init`；
  - `rx_ring_count = 0`；bump `UB_DSM_VERSION`；旧 ub_ring/8B 不在同一实例；
  - in-place ring 不调用 `rte_ring_free`。
- 64B 消息：

```c
struct ub_ctrl_block {
    uint8_t  owner;         /* provider endpoint index */
    uint8_t  rsv[3];
    uint32_t chunk_index;   /* super-block 第一个 chunk */
};

struct ub_ctrl_msg {
    uint8_t  op;            /* ALLOC / ALLOC_RESP / FREE */
    uint8_t  status;        /* OK / ENOMEM */
    uint16_t count;         /* 1..4 */
    uint32_t seq;           /* 32-bit */
    union {
        struct { struct ub_ctrl_block blocks[4]; } alloc;
        struct { struct ub_ctrl_block block; } free;
        uint8_t raw[56];
    } u;
};
```

- ALLOC 请求：`{op=ALLOC, count=1..4, seq}`。
- ALLOC 响应：`{op=ALLOC_RESP, status=OK/ENOMEM, count=m, seq, alloc.blocks[m]}`；**all-or-nothing**：`m = count` 或 `0`。
- FREE 请求：`{op=FREE, count=1, seq, free.block={owner, chunk_index}}`；**无响应**。
- K = 4 个 block/消息；response ring depth 8（建议）；request ring depth 256（建议）；深度由应用的 `ub_dsm` provider cfg 指定，不在 mempool cfg 里；**不做深度校验**（第一版）。
- response ring 满：`run` 阻塞并检查 stop（v1，不做 pending）；requester 正在 poll 时会腾出空间。
- response 交互：requester enqueue 64B ALLOC 到 master request ring，然后 poll 自己的 response ring，`seq` 匹配；`run` dequeue / process / enqueue 64B response。
- 方向（`ub_dsm` full-mesh 槽位）：requester R 写 master M 的 `req_ring[R]`（`peer_req_rings[M]`）；M 轮询自己的 `self_req_rings[R]`。M 写 R 的 `resp_ring[M]`（`peer_resp_rings[R]`）；R 轮询自己的 `self_resp_rings[M]`。master 自己的请求走 `self_req_rings[M]`，响应走 `self_resp_rings[M]`。
- 所有控制 ring 必须保持 `RING_F_SP_ENQ | RING_F_SC_DEQ`。`ub_dsm` 远端 shm 是 `UBSM_FLAG_ONLY_IMPORT_NONCACHE | UBSM_FLAG_WR_DELAY_COMP`：import 侧 NC、**没有原子操作**、普通 load/store + DMB 有效；控制 ring 绝不能落到 MP/MC 的 CAS 路径。

---

## 7. Master（run / free list）

- `run(mp)` 无参数；单次遍历所有 EP request ring；每 ring `dequeue_burst` 最多 `UB_MEM_RUN_BURST`（默认 64，宏可配）；返回处理请求数，异常负值。
- `run` 处理：
  - **ALLOC**：per-provider 总 free >= k（all-or-nothing）；**own-first fill**：先从 requester 自己的 provider 取 `min(k, own_free)`，不够再按 `(free_count desc, index asc)` 从其他 provider 补；provider 顺序在请求开始时算一次，按 cursor 扫描；pop k 个 block，标记 allocated；response；总 free < k → ENOMEM。
  - **FREE**：校验 `chunk_index % SB == 0`、在 owner 范围、block 当前 allocated；标记 free 并压回 owner 的 free list；非法/重复 log + drop；无 response。
  - **response ring 满**：`run` 用 `rte_pause()` 重试，每次检查 stop flag；stop 置位 → 把刚分配的块退回 free list、丢弃 response，`run` 返回 `-ESHUTDOWN`。这里**不受 `UB_MEM_RETRY_MAX` 限制**（该宏只用于 requester 把请求送进 ring）。requester 线程死亡/不 fini 在 v1 不处理（master 会卡在该 EP），文档要求 requester 必须正常 fini。
- 所有节点生命周期一致：`run` 的存活期覆盖所有 slave 的 FREE；master `fini` 在 `run` 停止后做一次 best-effort final drain（只处理 FREE，丢弃残留 ALLOC），覆盖本地 cache flush 产生的 FREE；v1 不加 `BARRIER`/`FREE_ACK` op。`FREE` 无响应，slave `rte_ub_mempool_fini` 返回时块可能还在 request ring 里，master 的 final drain 会收尾。
- Master free list：per-provider **环形数组 + cursor**；`ALLOC count=k` 从 cursor 向前扫描（尾回绕）找 k 个 free block；总 free < k → ENOMEM；`FREE` 写回原索引；per-provider free count；`run` 单线程。
- Master `mem_init` 顺序：
  1. 写所有 provider ownership header；
  2. `rte_io_wmb()`（保证 NC header 写在 free list/`run` 服务之前完成）；
  3. 建 per-provider free list（所有 block，chunk 0 起，`chunk_count/SB`）；
  4. 建 UB pool；
  返回。应用随后起 `run`。
- 控制 ring 本身依赖 `RING_F_SP_ENQ | RING_F_SC_DEQ` + `rte_smp_*`；平台假设是 import 侧 NC（不是 WC）、DMB 有效。若后续确认 NC 可能是 WC，需要改成自写 64B SPSC ring（payload 和 tail 之间显式 `rte_io_wmb()`）。
- Slave `mem_init`：只建 UB pool；不写 header/free list；它的 alloc 请求留在 request ring 等 master `run`。
- Master state `ub_master_state` 放 `mp` 的 ops state（`rte_malloc`）：per-provider array+cursor/count、per-block state、block metadata。

---

## 8. Data ring / ub mempool ring

- 单进程内（一节点一进程），**不是** primary/secondary 跨进程；ring 是 8B 元素的 `rte_ring`（`rte_ring_create_elem`），元素是自定义 tagged 格式：
  - bit 0 = 1：raw mbuf 指针；bit 0 清零后还原（mbuf 至少 8B 对齐，bit 0 空闲）。
  - bit 0 = 0：packed UB chunk；bits 1..55 = chunk index，bits 56..63 = provider/owner index。
  - 接收端由 tag 直接判断 raw/UB，由 owner 直接判断本节点/远端，不需要读 `m->pool`，也不需要扫描 provider 地址区间。UB 元素与地址无关，接收端用自己的 mapping 还原。
- SPSC；单向；应用建 producer/consumer 线程；库 `rte_ub_mempool_ring_create` 内部 `rte_ring_create_elem(name, sizeof(uint64_t), depth, socket, RING_F_SP_ENQ | RING_F_SC_DEQ)` 并封装；`destroy` 释放 ring/handle；库不拥有线程。
- `send_burst(q, mbufs, n, copy)`：
  - `copy=false`：raw 输入打 raw tag；UB 输入用 `rte_ub_mempool_obj_chunk()` 打包 `{owner, chunk}`；所有权转移给接收端。
  - `copy=true`：**无论输入是 raw 还是 UB，都复制到新的 UB chunk**；入队的 m 个输入中，复制成功的原件（raw 或 UB）由库 `rte_pktmbuf_free`。
  - 拷贝实现参考 `ub_ring` 的 `enc()`：`rte_ub_mempool_ring_cfg.use_headroom` 决定拷贝方式。为 1 时用 `enc_copy64` 一次性拷贝 **hdr + priv + headroom + data**；为 0 时分两段拷贝 **hdr + priv** 和 **data**（跳过 headroom gap）。两种方式 wire layout 相同（`data_off` 保留）。
  - 同样采用 `enc()` 的“先改源、后拷贝、再还原”做法：在本地 raw mbuf 的 header 上先写好目的端字段（`buf_addr` 指向 UB chunk、`buf_iova = RTE_BAD_IOVA`、`pool = ub_mp`、`buf_len`、`next`、`shinfo = NULL`、`refcnt = 1`），然后 `enc_copy64` 一次拷到 UB chunk，最后按字段还原源 mbuf（只备份这 7 个字段，不再整体拷贝 `struct rte_mbuf`）。`priv_size` 由前置校验保证与池一致，indirect/external 由前置校验直接拒绝，因此不再二次改写。这样 UB chunk 的 header 拷贝后即为最终值，不再对远端 chunk 做二次字段写入（也避免对 NC 内存做原子/读改写）。源必须是 priv_size 与池一致的普通 direct mbuf；indirect / external / priv 不一致直接返回失败，不做分段回退。
  - **mbuf 链**：递归从链尾往前拷贝，先得到 UB child，再把 child 指针临时写入父 raw mbuf 的 `next` 后整体拷贝，父 header 的 `next` 无需二次写入；`pkt_len`/`nb_segs`/每段 `data_len` 按源链拷贝；间接 mbuf 不支持。
  - **部分转换失败**：从第一个 `ub_mpr_copy_chain()` 失败开始**停止转换**；只把失败前成功转换的 UB 拷贝按输入顺序入队（返回 m）。失败点及后续原件**不入队**，留在调用者；已准备但未入队的 UB 拷贝由库 free；**不回退到 raw**。
  - 不调用 `rte_ring_free_count`；直接 `rte_ring_enqueue_burst_elem`，返回实际入队 m；**只消费入队的 m 个**；n-m 的输入（转换失败点及之后、或 ring 满未入队）留在调用者；已准备但未入队的 UB 拷贝由库 free。`m < n` 时限频告警，区分“转换失败”和“ring 入队不足”。copy=true 的每个新 UB 头用 `rte_ub_mempool_obj_chunk()` 打包；链的 `next` 仍是同进程内指针。
- `send_burst_auto(q, mbufs, n)`：不传 copy，由库按 ring 占用率选择。占用率 = `rte_ring_count()` / depth，每次调用在入队前采样一次；占用率升过 `cfg->copy_enter_pct`（默认 20%）后进入 copy，降到 `cfg->copy_exit_pct`（默认 15%）以下退回复制关闭，15%~20% 之间保持上一个状态（滞回）；新 ring 从 copy 关闭开始。选择作用于整个 burst，copy / 不 copy 的所有权语义与 `send_burst()` 相同；不 copy 分支要求调用者传入 UB mbuf（或同节点共享内存的 raw mbuf），否则元素按 raw 指针入队，只有映射同一内存的消费端能解析。
- `recv_burst(q, mbufs, max)`：`rte_ring_dequeue_burst_elem` 最多 max（内部上限 256）；按 tag 解码：raw 直接还原指针；UB 用 `rte_ub_mempool_chunk_obj()` 还原。本节点且单段直接交付；远端或带链的走 `mix_chain`。mbuf head 所有权给应用；应用 `rte_pktmbuf_free`/`rte_pktmbuf_free_bulk`；`m->pool` 路由 raw/UB；链式 `next` 本地。
- **ring 空时 flush RX 的 UB mempool cache**：DPDK per-lcore cache 最多可以隐藏 `flushthresh-1` 个已释放对象；TX 的 cache refill 需要一整批。如果 ring 已经空了而 RX cache 里还压着 64~93 个 UB 对象，TX 会看不到它们并向 master 反复 ALLOC/ENOMEM。`recv_burst` 在 dequeue 返回 0 时调用 `rte_mempool_cache_flush()`，把这些对象立即交给共享 free list，打断 TX/RX 互相等待。
- `rte_ub_mempool_ring_create(ub_mp, raw_mp, cfg)`：`ub_mp` 是 UB mempool，`raw_mp` 是 **RX raw mempool**（每 ring 一个，启用 cache，可为 NULL 关闭转换）。`recv_burst` 出队后，raw 元素直接返回；UB 元素先由 `{owner, chunk}` 还原头指针，再逐 segment 处理：属于**本物理节点** provider 的 segment 原样保留（零拷贝，应用直接读）；其他节点的 segment 从 `raw_mp` 取一个 raw mbuf，拷贝 header + priv + data（`data_off` 放不下时移到 0），并释放对应的源 UB segment。最终返回的链**可以是 UB/raw 混合链**，每段的 `m->pool` 负责释放路由；非 UB mbuf 原样返回。raw pool 暂时为空时返回原 UB 链并限频告警，不丢包。
- **远端 RX 避免额外的 NC 读**：ring 元素自带 raw/UB tag 和 owner，`recv_burst` 不再读 `m->pool`，也不再扫描 provider 地址区间来判断类型；`mix_chain` 对远端源 segment 直接 `rte_mempool_put(q->mp, s)`，不走 `rte_pktmbuf_free_seg()`（后者会从远端 header 读 `refcnt` / `pool`）；`ub_mp_free_prepare()` 也从 provider 地址区间推导 owner/chunk，不再读 64B ownership header。这样每个远端包只剩 header + payload 两次块拷贝，和 `ub_ring` 的 `dec_copy_one()` 同量级。`ub_ring` 另外用 dummy pool + drain worker 批量归还，ub_mpr 则由 DPDK per-lcore cache 批量 enqueue。
- **本地节点判定**：mempool init 时缓存每个 provider 的 `local` 标志（`node_name` 与本 endpoint 的 `node_name` 相同即为本地，允许同一物理节点有多个 endpoint）。头部 UB 元素的 owner 直接查 `local`；链的子 segment 用 `rte_ub_mempool_obj_chunk()` 判断是否 UB，再用 `rte_ub_mempool_owner_is_local()` 查 `local`。整个过程只做本地指针/数组访问，不读 chunk header / mbuf header，避免 NC 访问。
- **与 UB 内存之间的拷贝统一走 `enc_copy64`**：发送侧的 header/priv/data、接收侧 UB→raw 的 header/priv/data 都用 `enc_copy64`，按 64 字节分块，余数按实际长度拷贝；`to_raw` 的 priv 尾部仍用 `memset` 清零。这样 AArch64 上使用 paired NEON load/store，其他架构由 `enc_copy64` 回退到 `memcpy`，调用点不再直接写 `memcpy`。
- **RX 先本地化 header 再读字段**：`to_raw` 先 `enc_copy64` 把 128B fixed header 拷到本地 raw mbuf，然后从本地副本读 `priv_size` / `data_off` / `data_len` / `buf_addr` / `next`；payload 源地址用本地副本里的 `buf_addr + data_off`，链式遍历也用本地副本里的 `next` 前进。这样热路径只对 UB 内存做 header/priv/payload 块拷贝，不再逐个 scalar 读 UB 字段。
- 手工拷贝字段（最终版）：
  - `use_headroom=1`：一次性 copy `hdr + priv + headroom + data`；`use_headroom=0`：分两段 copy `hdr + priv` 和 `data`，跳过 headroom gap；
  - 目的字段在 **源 raw mbuf** 上临时赋值后随 header 一起拷贝：`buf_addr = UB chunk payload + sizeof(struct rte_mbuf) + priv_size`；`pool = ub_mp`；`next = UB child`（本地）；`buf_len = UB data room`；`buf_iova = RTE_BAD_IOVA`；`shinfo = NULL`；`refcnt = 1`；
  - 拷贝完成后按字段还原源 mbuf（`buf_addr` / `buf_iova` / `pool` / `buf_len` / `next` / `shinfo` / `refcnt`）；`nb_segs` / `pkt_len` / `data_len` 随 header 拷贝；
  - 保留 `data_off` / `ol_flags` / vlan / hash / tx_offload / dynfield1 / timesync；`priv` 拷贝；
  - 失败只 free 已构建的 UB 链，源链始终还原。
- 支持 chained mbuf（多段），每段一个 UB chunk；wire 的 `next` 用本地 UB child；`rte_pktmbuf_free(head)` 释放整链；indirect 不支持。
- NC import 侧没有原子操作：UB mbuf 的 `refcnt` 必须保持 1，不支持 clone / `rte_pktmbuf_refcnt_update` / indirect；`rte_pktmbuf_free` 的 refcnt==1 快路径是普通 store，NC 可用。

---

## 9. 生命周期

- 应用填 `rte_ub_mempool_cfg`（pool geometry + provider 列表 + region/prefix + chunks）。
- 应用：`rte_ub_mempool_create(cfg)` 内部完成 DSM provider init、`set_data_ready` / `wait_all_data_ready`（phase 2）和 pool 创建；应用不持有 DSM handle。
- `mem_init`：算 master；master 写 header / 建 free list / 建 UB pool；slave 建 UB pool。
- 应用：`is_master` 为真 → 起线程跑 `rte_ub_mempool_run`；创建 `rte_ub_mempool_ring`；起 producer/consumer；send/recv。
- 应用 shutdown 顺序：`rte_ub_mempool_stop(mp)` → join 所有 worker → 销毁 ring → `rte_ub_mempool_fini(mp)`。`fini` 内部释放 DSM；应用不再调用 `rte_ub_dsm_fini()`。`stop` 可以在 signal handler 里调用，只置 atomic flag。
- `mem_fini`（v1 简单版）：
  - 应用必须先 join 所有 worker，保证没有线程在 `get/put` 里；库不做 outstanding ALLOC reconcile、不发 CANCEL，这些约束写进接口注释；
  - flush 所有 lcore 的 native cache：`lcore 0..RTE_MAX_LCORE-1`，`rte_mempool_default_cache(mp, lcore)` + `rte_mempool_cache_flush(cache, mp)`；master 在置 stop **之前** flush（自己的 FREE 还要靠 `run` 处理），slave 在返回前 flush（master 的 `run` 仍活着）；
  - `mem_fini` 置 stop 并等 `run` 退出；master 在 `run` 停止后做一次 best-effort final drain（只处理 request ring 里的 FREE，丢弃残留 ALLOC）；
  - 遍历本地 descriptors，全空闲 block 归还（master 本地 push；slave FREE）；仍有 allocated chunk 的 block 记日志/泄漏；
  - 释放 UB pool，然后 `rte_ub_dsm_fini()`（都在 `rte_ub_mempool_fini` 内部完成）。
- **`rte_ub_mempool_fini` 是唯一 destructor**；应用不要直接调 `rte_mempool_free()`，也不要单独调 `rte_ub_dsm_fini()`。
- **建议** shutdown 顺序：worker → slave `rte_ub_mempool_fini`（master `run` 仍在跑，处理 FREE）→ master `rte_ub_mempool_fini`（停 `run` 并释放 DSM）。

---

## 10. 已废弃 / 被取代（latest wins）

| 早期决定 | 最终决定 |
|---|---|
| 一节点 provider + user 两进程 | **一节点一进程 provider-only** |
| 数据 ring 16B struct / packed `{pi,offset}` / enc-dec / 跨服务器 transport | **8B `rte_ring_create_elem` tagged 元素：raw tag 或 packed `{owner, chunk}`；同进程两线程** |
| `rte_ring_create_elem` 16B 数据 ring | **8B 元素数据 ring；控制 ring 64B 走 `ub_dsm`** |
| 物理共享 `struct rte_mempool` + primary/secondary lookup + `cache_size=0` + per-process state/lcore 隔离 | **每进程 UB pool、native cache 63、一进程内 lcore 独立** |
| `data_shared_ratio` / exclusive 在 `ub_dsm` | **移到 `ub_ring`；新 mempool 全共享、忽略 ratio** |
| chunk 0 reserved | **chunk 0 可用；super-block 从 0；无 63-chunk 尾/control header** |
| super-block 字段放在 `ub_dsm_metadata` | **SB 只在 `ub_mempool`（`UB_SB_CHUNKS` 编译期宏）；dsm 不感知** |
| `ub_dsm` 提供 `get_master` / `is_master` | **选主在新库，从 meta 计算** |
| PARTIAL alloc 响应 | **all-or-nothing** |
| `cache_size = 64` | **63** |
| `blocks[4]` 固定 | **64B header + union，后续扩展** |
| `rte_ring_free_count` 预检查 | **不调用；`rte_ring_enqueue_burst_elem` 返回 m 为准** |
| `send_burst` 失败回退整批 / 保留 raw | **转换成功部分 + 剩余输入（raw/UB）一起发；只消费入队 m；n-m 输入留调用者；预复制 UB free** |
| pending FREE / pending response | **v1 不做 pending；FREE ring 满 retry；response ring 满 block** |
| `mem_stop` 被移除，`fini` 才置 stop | **恢复 `rte_ub_mempool_stop()`：先 stop、join worker，再 `fini` 释放** |
| `run` 带 budget 参数 | **`run` 无参数；内部 `UB_MEM_RUN_BURST` 64** |
| `get_count` 包含 master free | **只报本地** |
| 单锁保护本地状态 | **`state_lock` + `req_lock` + `alloc_lock` 三把锁** |
| cfg 由调用者保证生命周期 | **库堆拷贝 cfg，`ops->free` 释放并容忍 `pool_data == NULL`** |
| 各 provider chunk 几何可不同 | **`chunk_elt_size` 必须一致；`chunk_count` 可不同；每个 provider `chunk_count >= UB_SB_CHUNKS` 且 `% UB_SB_CHUNKS == 0`** |
| slave fini 等 FREE ack / master final drain | **v1 不做 ack；master `fini` 做 best-effort FREE final drain** |
| response ring 满永久阻塞 | **阻塞但检查 stop；stop 时退块、丢 response、返回 `-ESHUTDOWN`** |
| `UB_MEM_RETRY_MAX` 未定 | **默认 1000，`rte_pause()`，cfg 可覆盖** |
| `retry_max` 限制 ALLOC 等待 response | **只限制请求入 request ring；response 等待不限时（stop 除外）** |
| `run` 做 `-EPERM`/`-EBUSY` 守卫 | **不做 `-EBUSY`；非 master 返回 `-EPERM` 作为廉价防护** |
| master response-full 受 `retry_max` 限制 | **不受；阻塞 + 检查 stop，stop 时退块丢 response** |
| 控制 ring 只靠 `rte_smp_*` | **master header 循环后加 `rte_io_wmb()`；控制 ring 依赖 SP/SC + NC/UC + DMB 假设** |
| 一个进程多个 UB pool | **不做 singleton 守卫；文档约定一进程一 pool，多队列用多 ring** |
| copy=true 跳过/拒绝 UB 输入 | **始终复制，包括 UB 输入；失败按原样入队** |
| `private_data_size=0`，不初始化 mbuf pool private | **`sizeof(struct rte_pktmbuf_pool_private)` + `rte_pktmbuf_pool_init`；标准 `rte_pktmbuf_priv_size`/`data_room_size` 可用** |
| `ub_dsm.metadata.priv_size` 当 per-mbuf priv | **`ub_dsm.priv_size` 是全局私有区；mempool cfg 新增 per-mbuf `priv_size` + `data_room`** |
| `data_room` 从 `chunk_elt_size` 推导 | **cfg 同时给 `priv_size`/`data_room`；`rte_ub_mempool_create` 内部算 elt_size 并填给 DSM** |
| 应用持有 `rte_ub_dsm_handle`，自己 init/phase 2/fini | **`ub_mempool` 把 DSM 包在内部；应用只看到 `rte_ub_mempool_create/fini`** |
| `fini` 做 outstanding ALLOC reconcile / CANCEL | **不做；应用先 join worker，接口注释约束** |
| v1 统计 API | **不做；只在协议违规/retry 耗尽/泄漏时打日志** |
| 0-user 要求 `user_nodes` 非 NULL | **允许 `user_nodes == NULL`** |

---

## 11. 仍待定 / 下一轮

- `ub_dsm` 0-user 路径中 `dsm_validate_names(NULL,0)` / `sort_names` / `memcpy` 的边界；`user_nodes == NULL` 允许。
- `ub_dsm` 里 “chunk 0 reserved” 的注释/报错（`rte_ub_dsm_provider_cfg.nb_chunks`、`provider_init` 的 `nb_chunks < 2` 提示）要改成新语义；`nb_chunks >= 2` 是否放宽由 SB 校验替代。
- Demo 细节：队列数/线程数映射、广播复制方式、demo2 的线程选择参数、消息生成/校验、启动参数。

---

## 12. 代码落点（建议）

- `lib/librte_ub_dsm/rte_ub_dsm.c`：
  `dsm_validate_cfg`（0 user、esize 4 的倍数）、`ring_sz`（`rte_ring_get_memsize_elem`）、`layout_offsets`、`init_shm_ring`（64B）、`UB_DSM_VERSION`。**dsm metadata 不加 super-block 字段**。
- 新 `lib/librte_ub_mempool/`：`rte_ub_mempool.[ch]`、`version.map`、`meson.build`。
- 新 `lib/librte_ub_mempool_ring/`：`rte_ub_mempool_ring.[ch]`、`version.map`、`meson.build`。
- `demo5/`：`main.c` + `CMakeLists.txt`，多节点 provider-only 压测/校验 demo。
- 旧 `lib/librte_ub_ring` 不在新实例上使用。

---

## 13. Demo（v1 交付物）

- 多节点，每节点一个进程；所有节点都是 provider-only，`nb_users=0`。
- 每进程：
  - `rte_ub_mempool_create(&cfg)`：cfg 带 provider 列表、region/prefix、chunks；库内部完成 DSM provider init + phase 2；
  - 若 `is_master`，在 **main lcore** 上循环 `rte_ub_mempool_run`（无独立 run-lcore 参数），每秒打印 calls/s、work、idle、reqs、busy；
  - 创建 N 个 `rte_ub_mempool_ring`，所有 ring 共用同一个 UB mempool，每个 ring 传一个 **独立的 cached raw mempool**（`rte_pktmbuf_pool_create(..., cache>0, ...)`）；TX 从对应 ring 的 raw pool 分配，RX 转换也放回同一个 pool；
  - 打印 TX/RX 线程的 lcore/queue 分配，**RX 默认全部启用、不询问；只询问 TX**（`all`/`<Enter>` = 全部 TX，`none` = 不启动任何 TX 线程，逗号列表选择部分 TX；stdin EOF 默认全部 TX）；
  - TX 线程：从 queue 对应的 raw pool 分配单段 mbuf 发包，同一 TX 线程的多个 queue 用同一 seq/payload 广播；debug 构建填完整 payload，**release 构建（`-DNDEBUG`）只设置 data_len/pkt_len，不写 payload**；`send_burst(copy=true)` 复制到 UB 并释放源 raw；
  - RX 线程：`recv_burst` 逐 segment 处理：本节点 UB segment 原样保留，远端 UB segment 转成 raw；返回链可能混合 UB/raw；UB→raw 的 header/priv/data 拷贝走 `enc_copy64`；debug 构建逐 segment 校验 magic/sequence/pattern/length，**release 构建（`-DNDEBUG`）跳过校验**，直接 `rte_pktmbuf_free_bulk`；
  - TX/RX 线程每秒打印 `Gbps`、`Mpps`、`loops`、`work`、`idle`（RX 还打印 `bad`）；带宽按 payload 字节计算，`work` 为该 interval 内有收发的 loop 数，`idle` 为无收发的 loop 数，`work + idle = loops`；
  - 到时/Ctrl+C 停线程、排空未消费的报文、`rte_ub_mempool_ring_destroy`、`rte_ub_mempool_fini`（内部释放 DSM）。
- 启动参数：
  - `--pn=a,b,c`（provider hostname 列表，必须全节点一致）；
  - `--queues=N`（数据 ring 数）；
  - `--tx-threads=N` / `--rx-threads=M`；queue q 默认映射到 tx `q%N` / rx `q%M`；
  - `--tx-lcores=` / `--rx-lcores=`（demo2 风格：EAL `-l` 指定可用 lcore，再用这些参数指定谁工作；不指定则按 enabled lcore 顺序分配）；**给 lcore 列表但没给 `--tx/rx-threads` 时，线程数由列表长度决定**；
  - `--time=S`、`--region=`、`--prefix=`、`--socket=`、`--numa=`、`--chunks=`、`--data-room=`、`--priv-size=`、`--cache-size=`、`--raw`（裸写或 `--raw=1`，copy=false）/ 默认 copy=true；`--help` 打印选项。
- Demo 只做内存池/队列压测与内容校验，不绑定真实 NIC；TX 发单段 mbuf（mbuf 链由库支持，demo 不构造），RX debug 校验后 free_bulk。
- Ctrl-C：signal handler 调 `rte_ub_mempool_stop()`；worker 退出收发循环，join 后 `fini`。如果还在 `ub_dsm` 握手阶段（还没有 pool），直接 `_exit(130)`，避免卡在 1800s 握手等待。
