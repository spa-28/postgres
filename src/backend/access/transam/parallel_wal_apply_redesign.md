# Parallel WAL apply on standby — design document

Status: proposal / planning. Branch `feat/parallel-wal-apply`, based on clean
upstream `REL_18_STABLE`. This is a **separate** feature from the sync-rep
wakeup redesign (#4, primary-side): that one changes how the primary waits for
acknowledgement; this one changes how the standby **replays** WAL. They compose
but do not depend on each other.

## 1. Problem (the 102 GB replay-lag symptom)

Physical-standby redo is **single-threaded**: one process (the startup process)
reads WAL records in `xlogrecovery.c` and applies them serially in LSN order
(`ApplyWalRecord`, redo loop ~line 1825–1841). Everything else about the standby
is fine: `sent_lag`/`flush_lag` ≈ 0 (WAL is shipped and fsynced promptly), but
`replay_lag` reaches tens/hundreds of GB. Two failure modes:

- **I/O-bound redo**: the single thread stalls on synchronous page reads/writes
  (random I/O against the heap/index); CPU is idle while it waits.
- **CPU-bound redo**: the single thread maxes one core on redo logic
  (decompression, btree splits, full-page-image application, vacuum records).

Either way throughput is capped at one core + synchronous I/O. A 102 GB backlog
on a single redo thread is hours of catch-up, and the queue is self-reinforcing
(larger backlog → longer catch-up → more chance of `remote_apply` stalls on the
primary).

## 2. First rule: diagnose before optimizing

Replay is single-threaded but the **bottleneck inside** it varies; the wrong fix
does nothing. Add a small measurement step before any code change:

- **I/O vs CPU**: `pidstat -d -p <startup_pid>` (read/write MB/s, %wait) and
  `pidstat -u` (%CPU). High `%wait`, low MB/s → I/O-bound. One core pegged, low
  `%wait` → CPU-bound.
- **What's in the backlog**: `pg_waldump --stats=record --rmgr=...` over the
  lagging WAL range → which rmgrs dominate (heap2/vacuum/btree/...). Heavy
  full-page-image or vacuum-heavy workloads behave differently.
- **Recovery conflicts**: `pg_stat_database_conflicts` and long
  `hot_standby` queries pinning `xmin` (they don't make redo slow per se, but
  they *block* redo past `xmin`, which reads as lag).
- **Disk**: `iostat -x` on the standby data device (and WAL device if split).

## 3. Ladder of fixes (cheap → hard), each measurable

### Level 0 — I/O parallelism via existing knobs (often the whole win)

If redo is **I/O-bound** (the common case on spinning/RAID/slow-NVMe), parallelize
the **I/O** without touching the redo model:

- `recovery_prefetch = on` (PG 17+): a separate prefetch stream issues reads
  ahead of the redo cursor, so the redo thread rarely blocks on read. Already
  merged — verify it is enabled and effective (prefetch stats).
- `io_method = io_uring` (PG 18 AIO): async I/O for the buffer manager / recovery
  reads and writes; combined with `recovery_prefetch` this turns the redo thread
  into "issue many async reads, apply as they complete".
- `maintain enough buffers`: a too-small `shared_buffers` turns redo into a
  random-I/O thrash; size it so the working set of the redo stays cached.

**Measure replay MB/s and `%wait` before/after.** If redo was I/O-bound this
alone can take it from one synchronous-I/O-stream to near device-bandwidth.

### Level 1 — parallel redo for **independent** records (the real project)

If redo is **CPU-bound** (or Level 0 saturates a single core and is still not
enough), apply WAL records on **multiple workers**. The hard part is preserving
correctness while breaking the single-threaded LSN order.

#### Where parallelism is legal

Two WAL records are **independent** iff they touch disjoint on-disk state and
neither's result is read by the other:

- Different **blocks** (heap/index pages): records whose modified block sets are
  disjoint can be reordered freely.
- The redo machinery already knows, per record, the **block references** it
  modifies (`XLogRecordBuffer`, `rmgrinfo->rm_redo` reads them). That is the key:
  we can classify a record's *write set* from its block references before applying
  it.

Records that are **not** parallel-safe must stay serial:

- Non-block records (e.g. `XLOG_SWITCH`, `CHECKPOINT_SHUTDOWN`, transaction
  control, `RUNNING_XACTS`, replication-slot, logical-decoding).
- Sequences that read shared state without block references.
- Anything an rmgr marks as `RM_XLOG`-style global.

#### Proposed execution model

A small **dispatcher + worker pool** in the startup process:

```
startup (dispatcher):
  read record R from xlogreader
  if R is not parallel-safe or its block set intersects a "busy" block:
      drain workers to a barrier at the LSN just below R, then apply R serially
  else:
      hand R to a free worker; mark R's blocks busy until that worker acks
  advance the reported replay LSN only up to the highest *contiguously-completed*
  LSN (so the primary's ack view stays monotone and correct)
workers (N):
  apply one assigned record; ack; release its blocks
```

This keeps a **serial prefix invariant**: the replayed LSN reported upstream is
always the LSN of the last contiguously-applied record, exactly as today. Out-of-
order completion is internal; externally redo is still linear.

#### What must be annotated / changed

- `RmgrData` / `rmgrinfo`: a flag per rmgr (or per-record, via a small callback)
  declaring **parallel-safety** and the **read/write block set**. Most rmgrs
  already expose block references; a first cut can mark only the obviously-safe,
  high-volume ones (hint bits, some heap2, index vacuum, btree) and serialize
  everything else.
- **Full-page images**: an FPW for a block must be applied before any later
  hint-bit record on that block; the block-busy mechanism already enforces this
  if FPWs carry their block reference (they do).
- **Buffer manager**: redo applies to buffers; parallel workers must not fight
  over the same buffer. The block-busy set guarantees disjoint buffers per
  in-flight record.
- **Conflict detection** (`ResolveRecoveryConflictWithVirtualXIDs` etc.) and
  snapshot publication stay on the dispatcher (serial), so Hot-Standby semantics
  are unchanged.
- **Shared state that redo assumes serial**: locks, `XLogCtl` recovery fields,
  `LogStandbySnapshot` — must move to dispatcher-only or be re-locked.

### Level 2 — class/workqueue parallelism (optional, for specific workloads)

For vacuum / btree-heavy redo, split work by relation OID into per-relation
queues. This is coarser than block-level but cheaper to make safe (each relation
is independent). Useful if `pg_waldump` shows one or two fat relations dominate.

## 4. Correctness argument (Level 1)

- **Serial prefix invariant**: replayed-LSN reported upstream = highest
  contiguously-completed LSN ⇒ ack view is identical to single-threaded.
- **No reorder within a block**: a block is "busy" from dispatch until its record
  acks; any later record on that block forces a barrier ⇒ per-block ordering is
  preserved.
- **Crash safety**: redo is idempotent w.r.t. its own block state and FPWs make
  torn-page recovery independent of order ⇒ out-of-order application within the
  above rules cannot corrupt a page.
- **Conflicts/snapshots**: stay on the dispatcher ⇒ Hot-Standby visibility and
  conflict resolution behave as today.

This is a strong claim; it **must** be backed by a stress test that cross-checks
page-level state against a serial-replay reference (see §6).

## 5. Risks and scope honesty

- **Page-corruption risk** is the existential one: a subtle ordering bug corrupts
  indexes/heap silently. Mitigation: amcheck/pgindent-style cross-check harness;
  incremental rollout (only the safest rmgrs first); compare on-disk checksums
  vs serial replay.
- This is a **multi-release** project in the wider PostgreSQL sense; a first
  prototype on `REL_18_STABLE` should be treated as research, not prod.
- **It does not help** conflict-bound or network-bound replay — diagnose first.

## 6. Test plan

- **Equivalence harness**: run identical WAL through serial-replay (current) and
  parallel-replay; dump every buffer / run `amcheck`, `pg_amcheck`; assert byte-
  identical on-disk state.
- **Stress**: replay tens of GB of mixed `pgbench`+vacuum+index WAL through N=1,
  2, 4, 8 workers; assert equivalence at the end.
- **Conflict tests**: existing recovery conflict suite must stay green under
  parallel replay.
- **Reporting invariance**: `pg_stat_replication` `replay_lsn` must be monotone
  and never regress; new wait event(s) for "waiting on parallel redo barrier".

## 7. Implementation order (incremental, each step shippable on its own)

1. **Diagnostic harness** (§2) + this design doc — measure where the bottleneck
   actually is on the target standby.
2. **Level 0 tuning**: enable/measure `recovery_prefetch` + `io_method=io_uring`
   + buffer sizing. Often enough; if so, stop.
3. **Level 1 ground work**: annotate rmgr parallel-safety and block sets; build
   the dispatcher + worker pool that, with N=1, behaves **identically** to today
   (this proves the refactor is behavior-preserving).
4. **Level 1 enable**: flip the safest rmgrs to parallel; equivalence harness
   green; benchmark replay MB/s at N=1/2/4/8.
5. **Level 2** (optional) if a specific workload still dominates.

## 8. Open questions

- Worker count: fixed GUC vs adaptive to block-busy pressure?
- Should parallel apply reuse the existing read-stream/AIO infra (PG 18) for the
  worker reads?
- How to surface parallel-redo progress/wait to operators without new race
  surface in `pg_stat_replication`?
- Interaction with `recovery_min_apply_delay` and time-delayed replay (must stay
  on the dispatcher).
