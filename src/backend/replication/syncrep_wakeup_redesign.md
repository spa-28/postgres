# Sync-replication wakeup redesign — design document

Status: proposal. Target branch `feat/syncrep-wakeup-redesign`, built on top of
`feat/sync-rep-condition-variables` (CV-based wait, with the cancellable-wait /
postmaster-death / dead-barrier fixes already applied). This is the work item
identified as the scalability concern in the PR review ("every LSN advance wakes
every waiter").

## 1. Problem

The current CV-based wait (Stage 2) removed the `SyncRepLock` contention from the
commit path, but replaced the former **targeted** wakeup (walsender walked an
ordered queue and set the latch only of the covered head) with
`ConditionVariableBroadcast(&WalSndCtl->syncRepCV[mode])` on every synchronized
LSN advance.

A CV queue is ordered by **registration time, not by `waitLSN`**, so there is no
cheap "wake only the covered prefix" equivalent: `Signal` would wake an
arbitrary waiter that may be ineligible while an eligible one keeps sleeping.
So we broadcast, which means:

- on every ack, **every** waiter is removed from the CV list, has its latch set,
  wakes, re-reads `lsn[mode]`, and most discover their target is not yet covered
  and re-register and sleep;
- the cost of one ack is `O(N waiters)` latch wakeups + scheduler activity + CV
  spinlock traffic, regardless of how few waiters were actually releasable.

On a fast (100 GbE) primary→standby link, acks arrive frequently enough during a
single commit wait for this "wakeup storm" to dominate. The win from removing
`LWLock/SyncRep` can be traded straight back into CV-spinlock / latch /
scheduler contention. Whether it does is a function of N and ack frequency, and
**must be measured** (see §7), not assumed.

## 2. Goals and non-goals

Goals:

- Keep the per-commit properties already established: no `SyncRepLock` on the
  hot path, cancellable wait (`pg_cancel_backend` / `pg_terminate_backend`),
  vanilla postmaster-death behavior, lockless predicate recheck against an
  atomic synced position.
- Replace the all-waiters broadcast with a **targeted** wakeup: a walsender that
  advances `lsn[mode]` should set the latch **only** of waiters whose `waitLSN`
  is now covered, or cheaply skip when nothing is covered.
- Make the wakeup mechanism **switchable** so baseline (broadcast) and the
  candidate designs coexist in one binary and can be A/B-measured.

Non-goals (this iteration):

- Changing durability semantics, the ack protocol, or `synchronous_commit`
  levels.
- Changing which standby is sync or the priority/quorum selection.

## 3. Switchable mechanism

A single GUC selects the wakeup backend (read once per `SyncRepWaitForLSN` /
`SyncRepReleaseWaiters` call, like the existing `wal_flush_backend_flushers`
pattern, so config reload between statements keeps acquire/release balanced):

```
syncrep_wakeup_method = enum { broadcast, sharded, bitmap, buckets }
```

- `broadcast` — the current Stage-2 behavior (baseline).
- `sharded`, `bitmap`, `buckets` — the three candidates below.

Each design must implement two operations only:

- `waiter_publish(mode, lsn)` — register self as waiting for `lsn` in `mode`
  (called by `SyncRepWaitForLSN` before the predicate loop; re-registered per
  wakeup exactly as today, because a release removes the waiter).
- `release_upto(mode, synced_lsn)` — wake every waiter with `waitLSN <=
  synced_lsn`; called by `SyncRepReleaseWaiters` after it advances `lsn[mode]`.

The predicate loop in `SyncRepWaitForLSN` (WaitLatch + `lsn[mode]` recheck) is
**unchanged across designs**: a waiter always self-completes once it observes
`lsn[mode] >= waitLSN`. The designs differ only in how the walsender finds
covered waiters to set their latch (to cut the storm); the lockless self-check
remains the correctness backstop. This keeps each design's proof small: a design
is correct iff it cannot **lose** a wakeup that covers a still-waiting backend.

## 4. Design A — Sharded ordered queues

Closest to the original vanilla queue, but sharded to spread the insertion lock.

### Data

```
#define SYNCREP_WAKEUP_SHARDS  32     /* power of two; per mode */
typedef struct SyncRepShard
{
    slock_t            lock;
    dlist_head         queue;          /* ordered by waitLSN ascending */
    pg_atomic_uint64   minLSN;         /* min waitLSN currently in queue */
} SyncRepShard;
SyncRepShard  syncRepShard[NUM_SYNC_REP_WAIT_MODE][SYNCREP_WAKEUP_SHARDS];
```

`PGPROC` gains `dlist_node syncRepLinks` (re-introduced) and a `waitMode`/shard
cache. A backend picks its shard by **backend slot**, not by LSN:

```
shard = MyProcNumber % SYNCREP_WAKEUP_SHARDS;
```

vbp1's point: nearby transactions have nearby LSNs, so LSN-based sharding would
pack a burst into one shard; slot-based sharding spreads a burst across shards
and lets a NUMA-aware layout keep a shard's waiters local.

### waiter_publish

Under `shard->lock`: insert `MyProc` into `shard->queue` keeping it ordered by
`waitLSN` (walk from tail; the common case is append-at-tail since LSNs
increase), then `pg_atomic_write_u64(&shard->minLSN, Min(old_min, waitLSN))`
(the head's LSN is the true min, but writing under the lock keeps it exact).

### release_upto

For each shard `s` in `mode`:

```
if (pg_atomic_read_u64(&s->minLSN) > synced_lsn)
    continue;                       /* whole shard is above the bar; skip */
Lock(s);
head_min = read head->waitLSN;
while (queue not empty && head->waitLSN <= synced_lsn)
{
    proc = pop head;
    SetLatch(&proc->procLatch);     /* only covered waiters */
}
/* minLSN = new head's waitLSN, or UINT64_MAX if empty */
pg_atomic_write_u64(&s->minLSN, empty ? PG_UINT64_MAX : head->waitLSN);
Unlock(s);
```

Work per ack ≈ `O(shards) + O(covered)`. Only covered waiters get a latch set;
ineligible ones are never touched.

### Correctness notes

- **No lost wakeup.** `waiter_publish` sets `minLSN` and inserts **before** the
  caller re-reads `lsn[mode]` (the loop already re-registers before each recheck
  after a wakeup). If `release_upto` already ran for this `synced_lsn`, the
  predicate self-check observes `lsn[mode] >= waitLSN` and the backend
  completes; if it runs after, the waiter is in the shard and gets its latch.
- **In-order / no double-release.** A waiter is on exactly one shard's queue;
  `release_upto` pops it under the shard lock, so it is set-once.
- **Slot reuse.** `release_upto` and the waiter's own cleanup both remove the
  `dlist_node` under the shard lock. A reused `PGPROC` that re-publishes inserts
  a fresh node; a stale node can only exist if its owner exited without cleanup,
  which `SyncRepCleanupAtProcExit` prevents. We add a `syncRepGen` counter so a
  walsender never `SetLatch`s a `PGPROC` whose slot was reused (the node's gen
  must match the proc's gen at pop time).
- **Memory ordering.** `minLSN` is atomic; the dlist is guarded by the shard
  spinlock. The `lsn[mode]` advance (full barrier in
  `pg_atomic_monotonic_advance_u64`) is ordered before `release_upto`, so a
  woken waiter that re-reads `lsn[mode]` sees the covered value.

### Tradeoffs

\+ Targeted wakeup; ineligible waiters never woken. Closest to vanilla semantics.
\+ Sharding cuts insertion contention vs the single vanilla queue.
− Re-introduces a per-shard spinlock and an ordered insert (`O(waiters_in_shard)`
  worst case, amortized near-O(1) since LSNs are monotonic).
− `minLSN` per shard is extra state to keep exact.

## 5. Design B — Active-wait bitmap

Drop the shared queue entirely; each waiter advertises itself, and the walsender
scans only the active set.

### Data

`PGPROC` gains `XLogRecPtr waitLSN` (already present, diagnostic today → now
authoritative), `uint8 syncRepWaitMode`, `bool syncRepActive`, and a generation
`syncRepGen`. A segmented bitmap (one bit per backend slot) per mode marks
active waiters:

```
typedef struct SyncRepActiveMap
{
    slock_t lock;                 /* only guards bitarray edits, not the scan */
    bits8   active[(MAX_BACKENDS + 7) / 8];
} SyncRepActiveMap;
SyncRepActiveMap syncRepActive[NUM_SYNC_REP_WAIT_MODE];
```

### waiter_publish

```
MyProc->syncRepWaitMode = mode;
MyProc->syncRepGen++;
pg_write_barrier();
MyProc->waitLSN = lsn;
MyProc->syncRepActive = true;
pg_write_barrier();
Lock(map); set bit[MyProcNumber]; Unlock(map);
```

O(1), lock-free except the single bit set.

### release_upto

Scan `map->active` for the mode; for each set bit → `proc`:

```
if (proc->syncRepActive &&
    proc->syncRepGen == node_gen &&
    proc->waitLSN <= synced_lsn)
{
    /* claim: clear under map lock so only one walsender wakes it */
    Lock(map); clear bit; Unlock(map);
    SetLatch(&proc->procLatch);
}
```

The scan is `O(active waiters)` shared-memory reads, but **only covered waiters
get a latch set** — ineligible ones are read and skipped, never woken. This is
the design's whole point: the cost of *finding* releasable waiters (linear
scan) is decoupled from the much larger possible cost of *waking* ineligible
ones (zero here).

### Correctness notes

- **No lost wakeup.** Publish (`waitLSN`, then `active=true`) happens before the
  predicate recheck; a `release_upto` that ran concurrently either sees the bit
  set and claims it (SetLatch), or ran before publish in which case the
  predicate self-check sees the covered `lsn[mode]`.
- **Slot reuse.** This is the sharp edge: between the walsender reading a bit
  and `SetLatch`, the slot may be reused by a different backend. `syncRepGen`
  (bumped on each publish and on backend exit) is re-checked atomically with the
  claim; a mismatched gen skips the wake. `syncRepActive=false` on cleanup.
- **Multiple walsenders.** Bit clear under the map lock makes the claim
  exclusive, so two concurrent `release_upto` cannot both SetLatch the same
  waiter (harmless if they did — the self-check handles spurious wakeups — but
  the claim avoids redundant work).
- **Memory ordering.** Two `pg_write_barrier()`s in publish order the fields so
  a scanner that sees `active=true` also sees a non-stale `waitLSN`/gen.

### Tradeoffs

\+ Simplest publish (O(1), no sorted insert, no per-waiter lock).
\+ Zero ineligible wakeups — the wakeup storm is eliminated by construction.
\+ No shared mutable queue at all.
− Scan is linear in active waiters on **every** ack (no `minLSN` skip); with many
  waiters and frequent acks the scan cost itself must be measured.
− Slot-reuse/generation protocol is the most delicate part; needs careful
  testing (§6).

## 6. Design C — Range buckets

Bucket waiters by WAL range; fully-covered buckets release wholesale.

### Data

```
#define SYNCREP_BUCKET_SHIFT   24     /* 16 MB per bucket; tunable */
#define SYNCREP_NBUCKETS       1024   /* ring; power of two */
typedef struct SyncRepBucket
{
    slock_t      lock;
    dlist_head   waiters;            /* small; ordered only at the boundary */
    uint32       gen;                /* ring reuse generation */
} SyncRepBucket;
SyncRepBucket syncRepBucket[NUM_SYNC_REP_WAIT_MODE][SYNCREP_NBUCKETS];
```

`idx = (waitLSN >> SYNCREP_BUCKET_SHIFT) % SYNCREP_NBUCKETS`.

### waiter_publish / release_upto

Publish: join `bucket[idx].waiters`. Release: for the range `[old_lsn, new_lsn]`,
all buckets strictly below `new_lsn >> SHIFT` are fully covered → release every
waiter wholesale; the single **boundary** bucket containing `new_lsn` needs a
small ordered scan (or just a scan, since the predicate self-check is the
backstop).

### Correctness notes

- **No lost wakeup.** Same publish-before-recheck argument.
- **Ring reuse / wraparound / large jumps.** A `gen` per bucket, bumped on
  reuse; a waiter records `(bucket_idx, gen)` and ignores a release whose gen
  differs. A large LSN jump (e.g. after a restartpoint) that wraps the ring is
  handled by releasing all buckets whose `gen` matches the waiter's recorded gen
  and whose range is covered.
- **Boundary bucket** can be populous if many waiters cluster at one LSN; the
  ordered-list variant keeps it cheap, the plain-scan variant leans on the
  self-check.

### Tradeoffs

\+ Approaches `O(covered)` useful wakeups with near-constant lookup for full
  buckets.
− Bucket width is a latency/overhead knob; too wide → big boundary bucket, too
  narrow → many buckets to touch.
− Ring/generation/wraparound handling is the most bookkeeping of the three.

## 7. Benchmark plan

Target workload (per the review): `pgbench` TPC-B, **≥ 1000 concurrent clients**,
sync standby over **100 GbE**, identical WAL/storage/compression
(`synchronous_commit=on`, `full_page_writes=on`, `wal_compression=lz4`), clean
restore before each run, baseline = same binary with `syncrep_wakeup_method =
broadcast`.

For each method × a few param points (e.g. sharded: shards ∈ {16,32,64};
buckets: shift ∈ {20,24,28}):

- TPS; commit latency **p50/p95/p99** (pgbench `--log --report-per-command`).
- `pg_stat_activity` wait-event sampling (1 s): `IPC/SyncRep` population, the new
  method's own wait event, `LWLock/*`.
- Primary and walsender CPU (`pidstat -u -r`), context switches, run queue.
- Latch wakeups / scheduler: `perf record -e sched:sched_wakeup*`, `bpftrace` on
  `SetLatch` / `ConditionVariableBroadcast`.
- Spin/lock contention: `perf lock`.
- Cache behavior: `perf stat -e cache-misses,cache-references`, and **`perf c2c`**
  (the false-sharing tool the review explicitly cited).

Decision rule: pick the method that minimizes **wakeup overhead at the target N**
without regressing TPS or p99 vs baseline — not the one that merely removes
`LWLock/SyncRep`.

## 8. Correctness tests (must pass before any benchmark, on this stand)

Extend `055_sync_rep_release` (and add an isolation spec) to run under **each**
`syncrep_wakeup_method`:

- ack release; concurrent commits (no lost wakeup);
- `pg_cancel_backend` / `pg_terminate_backend` prompt release + warnings;
- disable-during-wait release;
- standby loss → takeover release;
- **backend-slot reuse** under churn: spin many short sync-rep transactions so
  `PGPROC` slots recycle, assert no wrong-process wakeup and no lost wakeup
  (critical for bitmap/shard);
- postmaster-death path unchanged.

These all run fine on the current 4-CPU stand (correctness is not
scale-dependent).

## 9. Implementation order

1. This design doc (review the approach before coding).
2. `syncrep_wakeup_method` GUC + the two-operation interface; keep `broadcast`
   as the default and only implementation, build + full recovery/isolation green
   (proves the refactor is behavior-preserving).
3. Design A (sharded) behind the GUC; correctness tests on this stand.
4. Design B (bitmap); correctness tests, with emphasis on slot-reuse.
5. Design C (buckets); correctness tests.
6. Benchmark harness (§7) debugged at small N here.
7. On the 100 GbE stand: measure, choose, drop the losers, make the winner the
   default.

## 10. Open questions

- Shard count / bucket width: defer to measurement, but pick safe defaults for
  step 3–5.
- Whether the walsender release should run with `WL_WAKE_*` flags to batch
  SetLatch (postgres already coalesces latch sets; verify no new hazard).
- Whether to keep the lockless self-check as the sole correctness backstop for
  all designs (yes, proposed here) or require each design to be tight on its
  own.
