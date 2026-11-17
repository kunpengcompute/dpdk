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
4. Wait for `supply_get_stats().local_free` to reach a bounded startup target
   before accepting traffic. A failed/absent peer must not cause an infinite wait.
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
