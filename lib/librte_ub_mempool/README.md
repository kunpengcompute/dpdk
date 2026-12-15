# Optional proactive object supply

`RTE_UB_MEMPOOL_SUPPLY_API` adds process-local control helpers without changing
`rte_ub_mempool_cfg`, transport metadata or 64-byte wire messages.

1. Create the pool, enable any borrow observer, and configure
   `rte_ub_mempool_supply_configure(mp, {low, high})` before traffic.
2. Keep the existing master `rte_ub_mempool_run()` loop running.
3. On every endpoint that needs an object reserve, run
   `rte_ub_mempool_supply_run()` in **one application control thread**, not ingress.
   The master may call it from its existing scheduler loop. Non-masters do not
   call the master-only `rte_ub_mempool_run()`.
4. For an always-on reserve, wait for `supply_get_stats().local_free` to reach a
   bounded startup target. For pressure activation, pause supply immediately
   after configuration and do not wait for a startup reserve.
5. Stop the pool, join packet/control threads, then finalize normally. Finalize
   polls an outstanding response for a bounded time; the master should remain
   available until non-master endpoints have returned their blocks.

Counts are endpoint-ready chunks excluding per-lcore caches. Locality is still
chosen by the master (own provider first, then other providers). low < high <=
pool size; high=low=0 disables proactive allocation. A refill starts at or below
low and continues to high, with one outstanding request shared with gets. A
packet get never waits for a response. Control callers should pace idle checks
and may poll actively during refill; the library does not create a thread.

Supply counters are protected by the existing allocator control lock, not new
per-packet atomics. A get rejected waiting for a response is not proof that
provider capacity is exhausted. Inspect `nomem` separately. Latencies use timer
cycles and include response polling delay.

Compatibility: cfg.cache_size=0 still means the default (63). The new sentinel
`UB_MEM_CACHE_DISABLED` explicitly passes zero to DPDK and disables its object
caches. Existing users that never configure supply retain reactive allocation.

Current scope: no change to ub_ring dispatch, ring copy/drop/FIFO behavior,
super-block size, free bitmap ownership, or the one-outstanding wire protocol.

## Runtime activation and idle reclamation

`RTE_UB_MEMPOOL_RUNTIME_SUPPLY_API` adds optional process-local APIs. The existing
supply configuration/statistics ABI, master selection policy, superblock size
and 64-byte ALLOC/FREE messages stay unchanged. Rebuild applications to use the
new symbols; do not enable them by replacing a header alone.

- One control owner calls `rte_ub_mempool_supply_set_active(mp, 0/1)` to pause or
  resume proactive refill, without changing low/high watermarks. Pausing does
  not cancel an in-flight request. Keep calling `supply_run()` to consume its
  response; demand-driven gets remain nonblocking and can still request blocks.
- With `RTE_UB_MEMPOOL_RING_PRESSURE_API`, `ring_get_occupancy()` returns current
  queued elements and configured depth. `send_burst_pressure(..., -1, &sample)`
  uses one occupancy sample for automatic copying and a lightweight pressure
  hint, avoiding per-packet locality observation. Fixed modes are 0/1. Send,
  FIFO and rejected-tail ownership rules match the existing API.
- When pressure stays low, the control owner requests cooperative **owner-thread**
  flushes of each lcore's default cache at a safe point. Never flush another
  running lcore's cache from the control thread. Repeat requests for late frees
  and run them on empty polls too. No SDK call moves application-held objects.
- `reclaim_run(mp, keep_chunks, max_blocks)` returns at most 128 whole empty
  bitmap blocks per call, retaining at least `keep_chunks` free chunks when
  possible. Partly occupied blocks, including objects in caches, cannot be
  reclaimed. Retry after owner flushes or late frees. The caller must stop
  subsequent batches promptly when pressure returns and resume supply.
- Selection/list removal is under the bitmap lock. FREE is submitted outside
  that lock; failure restores the block. A separate reclaim lock serializes
  submission/commit with legacy trimming, including immediate regrant races;
  packet gets do not acquire that new lock unless they already need trimming.
- `reclaim_get_stats()` distinguishes active/empty/unreclaimable blocks,
  outstanding ALLOC, returning blocks and cumulative submitted/failed FREEs.
  There is no FREE acknowledgement. A successful call means locally submitted,
  not that the master has already processed it. Borrow observer END on the
  master confirms held capacity reached zero. DSM mappings and provider backing
  memory remain until normal shutdown; returning capacity does not return RAM
  to the operating system.

Reclaim has no internal thread and does not collect caches globally. Start the
master scheduler even for provider-only endpoints, stop/join all owners before
fini, and report outstanding objects as incomplete rather than asserting all
memory was reclaimed. The old always-on reserve remains available unchanged.


### Consistent occupancy snapshots (pressure API v2)

`RTE_UB_MEMPOOL_RING_PRESSURE_API >= 2` validates control-thread snapshots using
acquire producer/consumer/producer loads. Accept only a stable producer and an
unmasked uint32 distance within ring capacity, including normal index wrap.
An old producer minus a newer consumer must never be masked into a nearly full
ring. Retry at most eight times; return -EAGAIN with output untouched otherwise.
Callers must treat unavailable samples as unknown, not empty or safe to release;
Suricata restarts the low-pressure hold and defers reclaim batches in that case.
The sending-owner burst path keeps its existing one-sample occupancy read and
does not call the control-plane retry sampler. No new data-path locks, wire
fields, shared layout or ownership changes are introduced.

## Observation overhead and warning output

The existing allocator, supply and reclaim getters share an internal snapshot
implementation. Each getter requests only its own fields and retains the old
lock order and return contract; no public symbol, protocol or shared layout is
added. Applications should reuse a control snapshot when logging several events
for one state transition instead of querying it repeatedly.

The ub_mempool_ring send-short and raw-localization warnings now keep independent
producer/consumer timestamps in each private SPSC ring object. Rings no longer
race on a function-static rate-limit timestamp or suppress one another's warning.
Each warning family emits at most one line per ring per second. Filtering out
Warning for lib.ub_mempool_ring returns before reading the rate-limit timer.
This does not disable allocation/copy/drop counters or change packet ownership.
