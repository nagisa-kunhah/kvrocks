# Proposal: Micro-Sliced Background Compaction for Cuckoo Filter (`CF.DEL` & `CF.COMPACT`)

> **Languages**: **English** | [简体中文](./cuckoo-filter-compaction.zh-CN.md)
>
> **Status**: Implemented for review in [PR #1 (`feature/cf-del-compaction`)](https://github.com/nagisa-kunhah/kvrocks/pull/1) (baseline: `apache/kvrocks` `unstable` @ `ca62fd99`)
>
> **Related**: [apache/kvrocks#3567](https://github.com/apache/kvrocks/pull/3567) (`CF.DEL`), [initial proposal comment](https://github.com/apache/kvrocks/pull/3567#issuecomment-5306198245), [review feedback](https://github.com/apache/kvrocks/pull/3567#issuecomment-5313223777)

---

## Table of Contents

1. [Motivation & Problem Statement](#1-motivation--problem-statement)
2. [Design Goals & Non-Goals](#2-design-goals--non-goals)
3. [Mathematical Foundation: Exact Downward Bucket Mapping](#3-mathematical-foundation-exact-downward-bucket-mapping)
4. [System Architecture](#4-system-architecture)
5. [Core Algorithm: Micro-Sliced Compaction & Bounded Kick-Out](#5-core-algorithm-micro-sliced-compaction--bounded-kick-out)
6. [Concurrency Control, Lock Ordering & Two-Phase Shrink](#6-concurrency-control-lock-ordering--two-phase-shrink)
7. [Snapshot-Consistent Reads During Cross-Layer Relocation](#7-snapshot-consistent-reads-during-cross-layer-relocation)
8. [Scheduler, Lifecycle & Failure Handling](#8-scheduler-lifecycle--failure-handling)
9. [Command Interface, Compatibility & Observability](#9-command-interface-compatibility--observability)
10. [Empirical Evaluation & Honest Caveats](#10-empirical-evaluation--honest-caveats)
11. [Implementation Map & Verification Matrix](#11-implementation-map--verification-matrix)
12. [Future Evolution & Open Trade-Offs](#12-future-evolution--open-trade-offs)

---

## 1. Motivation & Problem Statement

Kvrocks implements scalable Cuckoo Filters (`CuckooChain`) as a chain of sub-filters `F_0, F_1, ..., F_{n-1}` stored in paged RocksDB subkeys, with metadata tracked in `CuckooChainMetadata` (`n_filters`, `size`, `num_deleted_items`, `base_capacity`, `bucket_size`, `expansion`, `page_size`).

When [PR #3567](https://github.com/apache/kvrocks/pull/3567) added `CF.DEL`, `CuckooPageCache::WriteBackDirtyPages` already ensured that **all-zero pages are automatically deleted from RocksDB**. However, two structural problems remain after heavy deletions:

1. **Persistent read amplification**: As long as `metadata.n_filters` never decreases, negative `CF.EXISTS`, `CF.MEXISTS`, `CF.ADDNX`, `CF.COUNT`, and `CF.DEL` calls must still probe every sub-filter up to `F_{n-1}` (up to 2 RocksDB point lookups per sub-filter), even if tail layers are sparse or completely empty.
2. **Stuck tail layers**: Even a handful of surviving fingerprints in `F_{n-1}` prevents `n_filters` from ever contracting, keeping read amplification and worst-case lookup cost permanently inflated.

```mermaid
flowchart LR
  subgraph Before["After Heavy CF.DEL (No Compaction)"]
    direction TB
    M1["Metadata: n_filters = 3, size = 45,000"]
    F0a["F0 (cap 64K) - 22% full<br/>Many free slots"]
    F1a["F1 (cap 128K) - 18% full<br/>Many free slots"]
    F2a["F2 (cap 256K) - 3% full<br/>Sparse tail blocks shrink!"]
    M1 --> F0a --> F1a --> F2a
  end

  subgraph After["After Micro-Sliced Compaction"]
    direction TB
    M2["Metadata: n_filters = 2 (or 1), size = 45,000"]
    F0b["F0 (cap 64K) - 35% full<br/>Relocated fingerprints"]
    F1b["F1 (cap 128K) - 24% full<br/>Relocated fingerprints"]
    F2b["F2 Reclaimed<br/>All pages deleted & n_filters--"]
    M2 --> F0b --> F1b -.-> F2b
  end

  Before -- "Relocate tail slots downward<br/>across bounded atomic slices" --> After
```

### Why the Initial Full-Pass Proposal Needed Redesign

An earlier draft proposed scanning an entire tail layer `F_n` into each older layer `F_0, F_1, ...` inside a single lock hold. Reviewing it against Kvrocks's storage and threading architecture (and addressing the three review questions raised on PR #3567) exposed five concrete gaps:

| Gap in Full-Pass Draft | Why It Matters in Kvrocks | Solution in This Proposal |
|---|---|---|
| Single full-pass lock hold | Holds `ReadLockGuard` + `WorkConcurrencyGuard` + key `LockGuard` for tens to >100 ms on multi-MB filters, blocking same-stripe writes and `MULTI/EXEC` / `FLUSHDB` / slot switches | **Micro-sliced compaction** with bounded soft/hard budgets and in-memory cursor (`no on-disk metadata change`) |
| Target-Outer loop (`F_n -> F_0`, then `F_n -> F_1`) | Re-scans and re-writes tail pages repeatedly | **Source-Outer** loop: visit each non-zero tail slot once, probing `F_0 .. F_{n-2}` |
| Pure Direct Insert only | Under default `bucket_size = 2`, even 10 blocked slots out of 86,301 prevent shrinking (`0%` shrink rate in 2-layer tests) | **Direct-First + Bounded Kick-Out** (`max_kick_steps = 8`) with full rollback on failure or budget hit |
| Missing server guards & unsafe `Publish` | `Storage::is_txn_mode_` requires `WorkConcurrencyGuard`; blocking `TaskRunner::Publish` from inside the single worker thread can self-deadlock when the queue is full | Strict lock hierarchy + post-lock rechecks + non-blocking **`TryPublish`** with `cron` retry |
| Unpinned `CF.COUNT` / `CF.MEXISTS` reads & TTL WAL format | Under `txn-context-enabled=no`, reading across layers without a pinned snapshot can under/over-count mid-relocation; non-numeric log data breaks `WriteBatchExtractor` on keys with TTL | Pin a single RocksDB snapshot for `CF.COUNT` / `CF.MEXISTS` (`CF.EXISTS`), and emit empty-arg `WriteBatchLogData(kRedisCuckooFilter)` |

---

## 2. Design Goals & Non-Goals

### Goals
- **Zero on-disk format change**: `CuckooChainMetadata` binary layout remains 100% backward- and forward-compatible (no persistent GC/cursor fields, no rolling-upgrade format migration).
- **Strict semantic preservation**: Zero false negatives introduced; duplicate counts (`CF.COUNT`), sequential `CF.DEL` counts, `metadata.size`, `metadata.num_deleted_items`, `version`, and TTL remain exact at every committed state.
- **Bounded per-slice work and memory**: Distinguish soft scheduling yield budgets from hard byte caps (including RocksDB `WriteBatch` overhead with `use-rsid-psync=yes`).
- **Crash safety without persistent state machines**: Every committed slice is a single atomic `WriteBatch`; crashing at any point leaves the filter completely valid.
- **First-class Kvrocks integration**: Safe under `MULTI/EXEC`, `FLUSHDB` (namespace-scoped), `FLUSHALL`, `REPLICAOF`, `Restore`, cluster slot migration (`forbidden_slot_range_`), and TTL replication.
- **Explicit operational control**: Provide asynchronous `CF.COMPACT <key>` and `INFO stats` diagnostic counters while keeping `CF.INFO` strictly RedisBloom-compatible (8 fields).

### Non-Goals
- **No modification to foreground `CF.ADD` / `CF.INSERT` hot path**: We do not couple foreground writes to an in-memory `draining_keys_` routing table in this design. Under heavy sustained concurrent writes to the same key, a compaction round safely aborts contraction (`no-progress`) rather than risking correctness.
- **No hard tail-latency SLA guarantee**: Micro-slicing dramatically cuts single lock-hold duration, but RocksDB disk/write stalls or lock contention under tight re-acquisition can still cause latency spikes (documented transparently in [Section 10](#10-empirical-evaluation--honest-caveats)).

---

## 3. Mathematical Foundation: Exact Downward Bucket Mapping

A natural question is: *Cuckoo filters only store 8-bit fingerprints (`fp`), not the original items or 64-bit hashes—how can we relocate a fingerprint from tail sub-filter `F_n` to an older sub-filter `F_i` (`i < n`) without losing lookup correctness?*

### Power-of-Two Divisibility Invariant

In Kvrocks:
- `CuckooFilterHelper::CalculateRequiredBuckets` guarantees every sub-filter's bucket count $N_k$ is a **power of two**: $N_k = 2^{p_k}$.
- `NormalizeExpansion` guarantees `expansion` is `0` or a power of two ($1, 2, 4, \dots$), so for any older layer $0 \le i < n$:

$$N_i \le N_n \quad \text{and} \quad N_i \mid N_n$$

Suppose an item with 64-bit hash $H$ and non-zero 8-bit fingerprint $fp$ currently resides at bucket $b_n \in [0, N_n)$ in layer $F_n$. Whether $b_n$ was originally the primary bucket $h_1(H) \bmod N_n$ or the alternate bucket $(h_1(H) \oplus \text{mix}(fp)) \bmod N_n$ (where $\text{mix}(fp) = fp \times \text{0x5bd1e995}$):

1. Compute target candidate buckets in $F_i$:
   $$b_{1,i} = b_n \bmod N_i$$
   $$b_{2,i} = \bigl(b_{1,i} \oplus \text{mix}(fp)\bigr) \bmod N_i$$
2. Because $N_i$ divides $N_n$ (a bitmask truncation of the lower $p_i$ bits) and bitwise XOR commutes with bitmask truncation:
   - If $b_n \equiv h_1 \pmod{N_n}$, then $b_{1,i} = h_1 \bmod N_i$ and $b_{2,i} = (h_1 \oplus \text{mix}(fp)) \bmod N_i$.
   - If $b_n \equiv h_1 \oplus \text{mix}(fp) \pmod{N_n}$, then $b_{1,i} = (h_1 \oplus \text{mix}(fp)) \bmod N_i$ and $b_{2,i} = h_1 \bmod N_i$.

In **both** cases, the unordered pair $\{b_{1,i}, b_{2,i}\}$ is **bit-for-bit identical** to the candidate bucket pair computed directly from the original item!

```text
Example: F_n has N_n = 16 buckets (4 bits), F_i has N_i = 4 buckets (2 bits).
Original hash lower bits:  h1 = ...1011 (11)
Fingerprint hash mix:      m  = ...0110 (6)   =>  h1 ^ m = ...1101 (13)

Case A: Fingerprint sits in primary bucket b_n = 11 (1011₂)
  b1_i = 1011₂ mod 4 = 11₂ (3)
  b2_i = (11₂ ^ 10₂) mod 4 = 01₂ (1)      ==> Candidate set in F_i: {3, 1}

Case B: Fingerprint was kicked to alternate bucket b_n = 13 (1101₂)
  b1_i = 1101₂ mod 4 = 01₂ (1)
  b2_i = (01₂ ^ 10₂) mod 4 = 11₂ (3)      ==> Candidate set in F_i: {1, 3}  (IDENTICAL!)
```

### Strict Rules Derived from This Invariant

```mermaid
flowchart TB
  Rule1["1. Downward Only (N_target <= N_source)<br/>High hash bits are lost once stored in a smaller layer;<br/>never relocate upward to a larger layer."]
  Rule2["2. Slot-by-Slot, No Deduplication<br/>Never skip insertion when target already contains fp;<br/>duplicate slots must move 1-for-1 to preserve CF.COUNT & CF.DEL."]
  Rule3["3. Atomic Per-Slice WriteBatch<br/>Target insertion + source slot zeroing (and empty-page deletion)<br/>commit atomically in one RocksDB WriteBatch."]
  Rule1 --> Rule2 --> Rule3
```

---

## 4. System Architecture

Compaction spans three clean layers without polluting the generic `TaskRunner`:

```mermaid
flowchart TB
  subgraph Foreground["Foreground Command Paths"]
    CFDel["CF.DEL<br/>1) O(1) Empty Fast Path (size 1->0 => n_filters=1)<br/>2) Emit CuckooDeleteResult to Manager"]
    CFCompact["CF.COMPACT key<br/>Bypass debounce & cooldown<br/>High-priority async enqueue"]
    CFRead["CF.COUNT / CF.MEXISTS / CF.EXISTS<br/>Pin single RocksDB snapshot (txn=no)<br/>Preserve WriteBatch overlay (MULTI/EXEC)"]
    InfoCmd["INFO stats<br/>7 cuckoo_compaction_* counters<br/>(CF.INFO stays 8-field RedisBloom)"]
  end

  subgraph Manager["CuckooCompactionManager (In-Memory Coordinator)"]
    Pending["Bounded Pending Table (<= 4096 keys)<br/>Fixed-window coalescing (500 ms)"]
    Cooldown["Failure Cooldown LRU (<= 8192 entries)<br/>Exponential backoff 5s..60s + >=64 new deletes"]
    GenGuard["Generation & Namespace Guards<br/>Global gen (FLUSHALL/REPLICAOF/Restore/Stop)<br/>Per-NS gen (FLUSHDB)"]
    Cron["Server::cron() Tick<br/>Pick next due key & retry queue-full"]
  end

  subgraph Executor["Shared Server::task_runner_"]
    TR["TryPublish() Non-Blocking<br/>(Never blocking Publish inside worker!)"]
  end

  subgraph Engine["Storage Engine (CuckooChain::CompactTailSlice)"]
    Locks["Lock Order:<br/>ReadLockGuard -> WorkConcurrencyGuard<br/>-> Post-Lock Safety Rechecks -> Key LockGuard"]
    Slice["Source-Outer Micro-Slice<br/>Direct-First + Bounded Kick-Out (8 steps)<br/>Two-Tier Budgets + RSID WB Cap"]
    TwoPhase["Two-Phase Tail Shrink<br/>Write 1: Dirty/Empty Pages<br/>In-Lock RefreshSnapshot + Prefix Seek<br/>Write 2: n_filters-- (Empty LogData)"]
    RDB[("RocksDB<br/>Atomic WriteBatch")]
  end

  CFDel --> Pending
  CFCompact --> Pending
  Pending --> Cron
  Cooldown -.-> Pending
  GenGuard -.-> Cron
  Cron --> TR
  TR --> Locks
  Locks --> Slice
  Slice --> TwoPhase
  TwoPhase --> RDB
  TwoPhase -- "More slices? TryPublish()" --> TR
  TR -. "Queue full -> re-park in pending" .-> Pending
  Manager --> InfoCmd
```

### On-Disk Key Layout (Unchanged from `unstable`)

```text
Metadata CF:  [ns | user_key] ──► CuckooChainMetadata (27 bytes + expire/version)
                                    n_filters, size, num_deleted_items,
                                    base_capacity, bucket_size, expansion, page_size

Subkey CF:    [ns | user_key | version | filter_idx (2B) | page_index (4B)] ──► page bytes (default 2 KiB)
              ├─ filter_idx = 0:  page 0, page 1, ...        (N_0 buckets)
              ├─ filter_idx = 1:  page 0, page 1, ...        (N_1 = N_0 * exp buckets)
              └─ filter_idx = n-1: [only non-empty pages]    (tail prefix scanned by Seek!)
```

Because subkeys are lexicographically ordered by `(version, filter_idx, page_index)`, scanning the tail layer is a contiguous prefix scan over `[page_key(tail_idx, next_page), next_prefix(tail_idx))`, and proving the tail layer is empty requires only a single `Seek(prefix(tail_idx))`.

### Why Zero Persistent Metadata Fields?

Responding directly to [PR #3567 review point #2](https://github.com/apache/kvrocks/pull/3567#issuecomment-5313223777) (*"Should we add persistent GC fields to `CuckooChainMetadata` to avoid long lock holds?"*):

- **Short lock holds do not require persistent GC metadata.** Because each micro-slice commits its relocated slots and emptied source pages in one atomic `WriteBatch`, **all committed progress is already crash-safe on disk**.
- The in-memory cursor `(expected_version, tail_filter_idx, next_page_index, next_slot_offset)` is purely an optimization to resume scanning from the next page without re-reading already-emptied pages.
- If the process restarts mid-compaction, no recovery state machine or stale GC flag cleanup is needed: any already-emptied pages are already deleted from RocksDB, and a subsequent `CF.DEL` or `CF.COMPACT` simply resumes from the remaining persisted tail pages.

---

## 5. Core Algorithm: Micro-Sliced Compaction & Bounded Kick-Out

### 5.1 `CF.DEL` O(1) Empty Fast Path

When `CF.DEL` decrements `metadata.size` from `1` to `0` while `metadata.n_filters > 1`:
- `WriteBackDirtyPages` has already deleted the last non-empty page (all pages across all layers are now gone).
- In the **same `WriteBatch`** as `CF.DEL`, `CuckooChain::Delete` immediately resets `metadata.n_filters = 1` (preserving `num_deleted_items`, `version`, and `expire`), shrinking the filter in $O(1)$ with zero background work.

### 5.2 Two-Tier Budgets (Soft Yield vs. Hard Byte Cap)

Limiting only source page count is **not** memory-safe: a single default 2 KiB source page holds up to 2,048 1-byte fingerprints, each of which could dirty a distinct target page (up to ~4 MiB of dirty pages from 1 source page!). Therefore `CuckooCompactionBudget` enforces two strictly separated tiers:

| Tier | Field | Default | Semantics |
|---|---|---|---|
| **Soft Yield** | `max_slots_per_slice` | `1024` | Pause after scanning this many non-zero/checked slots (at least 1 slot guaranteed if within hard caps) |
| **Soft Yield** | `max_source_pages_per_slice` | `4` | Pause after visiting this many tail pages |
| **Soft Yield** | `max_target_probes_per_slice` | `1024` | Pause after this many target bucket probes |
| **Soft Yield** | `soft_time_budget_us` | `2000` (2 ms) | Cooperative wall-clock yield hint (**not** a hard latency SLA; a single RocksDB I/O can exceed it) |
| **Hard Cap** | `max_cached_bytes` | `256 KiB` | Checked **before** loading pages (tracks page entry key+value bytes); evicts clean pages via `DiscardCleanPages()` first |
| **Hard Cap** | `max_dirty_bytes` | `64 KiB` | Checked **before** mutating pages; never intentionally exceeded |
| **Hard Cap** | `max_write_batch_bytes` | `128 KiB` | Checked **before** committing `WriteBatch`, explicitly accounting for `Storage::writeToDB` RSID `LogData` overhead when `use-rsid-psync=yes` |
| **Relocation** | `max_kick_steps` | `8` | Maximum bounded kick-out chain length per target sub-filter (`0` = pure Direct Insert) |
| **Relocation** | `fail_fast` | `true` | Stop the round immediately if a slot cannot be relocated to any older layer |

> **Single-slot OOM guard**: Forward progress may cross *soft* limits for the first slot of a slice, **never** *hard* caps. If even a single slot's working set exceeds a hard cap (e.g. an extreme custom `page_size`), the round terminates immediately as `kBudgetExceeded` without advancing the cursor or tight-loop retrying.

### 5.3 Source-Outer Relocation + Bounded Kick-Out Flow

```mermaid
flowchart TD
  Start["Start Slice at Cursor<br/>(tail_idx, next_page_index, next_slot_offset)"] --> Seek["Prefix Seek on tail_idx<br/>[page_key(tail_idx, next_page), next_prefix(tail_idx))"]
  Seek --> HasPage{"More tail pages?"}
  HasPage -- "No (EOF reached)" --> TwoPhase["Go to Two-Phase Tail Shrink<br/>(Write 1 -> RefreshSnapshot -> Prefix Seek -> Write 2)"]
  HasPage -- "Yes" --> NextSlot["Next non-zero slot (bucket_n, fp)<br/>in source page"]
  NextSlot --> BudgetCheck{"Soft limit hit (after >=1 slot)<br/>OR Hard cap would exceed?"}
  BudgetCheck -- "Hard cap on 1st slot" --> BudgetErr["Abort round: kBudgetExceeded"]
  BudgetCheck -- "Yes (have progress)" --> CommitPause["Commit dirty pages (Write 1)<br/>Advance cursor & yield slice"]
  BudgetCheck -- "No" --> DirectLoop["Phase A: Direct Insert<br/>Probe target t = 0 .. tail_idx - 1<br/>Check {b1_t, b2_t} for empty slot"]
  DirectLoop --> DirectOK{"Direct slot found?"}
  DirectOK -- "Yes" --> CommitSlot["Place fp in target slot<br/>Zero source slot (1-for-1, no dedup)"]
  DirectOK -- "No" --> KickEnabled{"max_kick_steps > 0?"}
  KickEnabled -- "No" --> FailFast{"fail_fast?"}
  KickEnabled -- "Yes" --> KickLoop["Phase B: Bounded Kick-Out<br/>Try target t = 0 .. tail_idx - 1<br/>Up to max_kick_steps (8) hops within t<br/>Track rollback journal of touched slots"]
  KickLoop --> KickOK{"Kick-out landed in empty slot<br/>within hard byte caps?"}
  KickOK -- "Yes" --> CommitSlot
  KickOK -- "No" --> Rollback["Rollback all tentative target mutations<br/>for this slot (zero side effects)"]
  Rollback --> FailFast
  FailFast -- "Yes" --> CommitStop["Commit earlier moved slots in slice<br/>End round: kNoProgress (or kShrunk if prior layer shrank)"]
  FailFast -- "No" --> NextSlot
  CommitSlot --> NextSlot
```

Why **Direct-First across all `F_0 .. F_{n-2}`, then Bounded Kick-Out**?
- Checking direct empty slots across all older layers first avoids unnecessary page mutations and keeps dirty-byte consumption minimal.
- Only when **all** older layers lack a direct empty slot in `{b1_t, b2_t}` do we attempt bounded kick-out (up to `8` steps per target layer).
- Every kick-out step operates strictly within a single target sub-filter `t` (using `GetAltBucketIndex(cur_bucket, evicted_fp, N_t)`) and records a lightweight undo log so any failure or hard-cap violation rolls back cleanly without corrupting any page.

---

## 6. Concurrency Control, Lock Ordering & Two-Phase Shrink

In Kvrocks, `Storage::is_txn_mode_` is storage-global state protected by `Server::WorkExclusivityGuard()` (taken by `MULTI/EXEC`, `FLUSHDB`, `FLUSHALL`, slot switches, etc.). Background compaction must strictly obey the same lock hierarchy as foreground commands to prevent deadlocks and transaction-batch corruption.

```mermaid
sequenceDiagram
  autonumber
  participant TR as Server::task_runner_
  participant Mgr as CuckooCompactionManager
  participant Srv as Server / Storage Locks
  participant CC as CuckooChain::CompactTailSlice
  participant RDB as RocksDB

  TR->>Mgr: runSlice(weak_state, task_id, global_gen, ns_gen)
  Mgr->>Srv: 1. ReadLockGuard() [DB lock]
  Mgr->>Srv: 2. WorkConcurrencyGuard() [shared work lock]
  Note over Mgr,Srv: Post-lock safety rechecks (AFTER acquiring both guards!):<br/>- generation valid & !stopped<br/>- !IsClosing && !IsLoading && !IsSlave && !ReachedDBSizeLimit<br/>- Cluster: slot owned & not in forbidden_slot_range_
  Mgr->>Srv: 3. LockGuard(LockManager, ns_key) [key stripe lock]
  Mgr->>CC: CompactTailSlice(fresh Context, user_key, &cursor, budget)
  CC->>RDB: Fresh snapshot + Read & validate CuckooChainMetadata<br/>(check version == expected_version, n_filters - 1 == tail_idx)
  CC->>RDB: Scan tail slice & relocate slots (Direct + Bounded Kick-Out)
  CC->>RDB: Write 1: Atomic WriteBatch (dirty target/source pages + empty-page Deletes)<br/>[Empty-arg WriteBatchLogData(kRedisCuckooFilter)]
  alt Reached EOF of tail layer without blocked slot
    CC->>RDB: ctx.RefreshLatestSnapshot() (still holding ALL 3 locks!)
    CC->>RDB: Fresh Iterator Prefix Seek(tail_idx) + check iter->status()
    alt No persisted pages remain in tail_idx
      CC->>RDB: Write 2: Atomic WriteBatch (metadata.n_filters--)<br/>[Empty-arg WriteBatchLogData(kRedisCuckooFilter)]
      Note over CC: If new n_filters > 1, reset cursor to new tail<br/>for multi-layer chain contraction!
    else Concurrent CF.ADD wrote back an earlier tail page
      Note over CC: Abort shrink safely -> kNoProgress
    end
  end
  CC-->>Mgr: CuckooCompactionSliceResult
  Mgr->>Srv: Unlock reverse order: key_guard -> work_guard -> db_guard
  opt Outcome == kInProgress
    Mgr->>TR: TryPublish(next slice) [non-blocking]
    Note over Mgr,TR: If queue full -> park cursor back in pending<br/>for Server::cron() retry (zero deadlock)
  end
```

### Key Safety Invariants in This Sequence

1. **No cross-slice iterators, snapshots, or page caches**: Every slice creates a fresh `engine::Context` and local `CuckooPageCache` strictly inside the lock scope and destroys them before releasing the locks.
2. **Version & metadata re-validation on every slice**: If the key was deleted, expired, overwritten (`version` changed), or expanded (`n_filters` changed) between slices, the round immediately exits as `kCancelled`.
3. **Why Two-Phase Shrink (`Write 1` → `RefreshLatestSnapshot` → `Seek` → `Write 2`) is mandatory**:
   - Between slice $k-1$ and slice $k$, a foreground `CF.ADD` could have inserted a new fingerprint into an earlier page of `F_n` (before `next_page_index`).
   - Committing Write 1 flushes the last empty tail pages from this slice, then refreshing the snapshot **while still holding `key_guard`** and executing a single prefix `Seek(prefix(tail_idx))` proves with 100% certainty that zero persisted pages exist anywhere in `F_n` before committing `n_filters--` (Write 2).
   - If a crash occurs between Write 1 and Write 2, the database is completely consistent—it simply retains an empty tail layer that a future pass will shrink in one `Seek` + Write 2.

---

## 7. Snapshot-Consistent Reads During Cross-Layer Relocation

During micro-sliced compaction, a fingerprint moves atomically from `F_n` to `F_i` (`i < n`) in a single `WriteBatch`. Consider what happens if a concurrent read command (`CF.COUNT`, `CF.MEXISTS`, or `CF.EXISTS`) does **not** pin a single RocksDB snapshot across sub-filter reads when `txn-context-enabled=no`:

```text
Timeline WITHOUT pinned snapshot (txn-context-enabled=no):
  t0: CF.COUNT reads F_0 -> sees 0 copies of fp
  t1: Compaction slice commits WriteBatch: moves fp from F_1 -> F_0
  t2: CF.COUNT reads F_1 -> sees 0 copies of fp  (FALSE NEGATIVE / UNDER-COUNT!)

Timeline WITH pinned snapshot (implemented in PR #1):
  t0: CF.COUNT / CF.MEXISTS pins one RocksDB snapshot S (or uses active txn batch)
  t0: Reads F_0 at snapshot S -> sees 0 copies
  t1: Compaction commits WriteBatch (newer sequence number > S)
  t2: Reads F_1 at snapshot S -> sees 1 copy     (EXACT COUNT = 1!)
```

- When `txn-context-enabled=no` and `ctx.GetSnapshot()` is not yet pinned, `CuckooChain::Count` and `CuckooChain::MExists` (which `Exists` delegates to) pin a single RocksDB snapshot for the duration of the multi-layer read.
- When running inside a `MULTI/EXEC` transaction (`ctx.txn_context_enabled` / `GetWriteBatch`), reads continue to see the transaction's uncommitted write overlay.
- Note on locking: read-only `CF.EXISTS` / `CF.MEXISTS` / `CF.COUNT` **do not take the key `LockGuard`**, so they are never directly blocked by compaction's key lock; however, like all commands in Kvrocks, they still take `WorkConcurrencyGuard` (shared lock), so an exclusive operation (`WorkExclusivityGuard`) queued behind compaction can indirectly delay them.

---

## 8. Scheduler, Lifecycle & Failure Handling

`CuckooCompactionManager` keeps all compaction policy out of the generic `TaskRunner`:

```mermaid
stateDiagram-v2
  [*] --> Idle
  Idle --> Pending: CF.DEL qualifies\n(size <= 0.95 * older_slots OR deleted tail page)\nFixed-window due_time = now + 500ms
  Idle --> Pending: CF.COMPACT key\n(high_priority=true, due_time=now,\nbypass debounce & cooldown)

  Pending --> Pending: Repeated CF.DEL within window\n(coalesced, due_time NOT pushed out)
  Pending --> Active: Server cron tick picks due key\nand TryPublish succeeds

  Active --> Active: Slice returns kInProgress\n& TryPublish(next slice) succeeds
  Active --> Pending: TryPublish queue full\n(save resume_cursor, cron retries)
  Active --> Cooldown: kNoProgress / kError / kBudgetExceeded\n(backoff 5s..60s + >=64 new deletes)
  Active --> Idle: kShrunk / kCancelled\n(clear cooldown on shrink)
  Active --> Pending: Manual retrigger arrived\nwhile active (start follow-up round)

  Pending --> Idle: InvalidateNamespace (FLUSHDB)\nor InvalidateAll (FLUSHALL/REPLICAOF/Restore/Stop)
  Active --> Idle: Generation mismatch on slice entry\n(clean up only matching task_id & gen)
  Cooldown --> Pending: Cooldown expired + >=64 new deletes\nor CF.COMPACT bypass
```

### Lifecycle & Safety Details

| Mechanism | Design Detail |
|---|---|
| **Fixed-window coalescing** | First qualifying `CF.DEL` sets `due_time = now + 500ms`. Further deletes within that window coalesce into the same entry without perpetually postponing compaction. |
| **Bounded memory** | `pending` capped at `4096` keys; `cooldowns` capped at `8192` entries via a synchronized intrusive `std::list` LRU + `unordered_map` (1:1 cleanup); observer tokens capped at `1024` (and **0 tokens allocated** on the normal `CF.COMPACT` command path where `out_token == nullptr`). |
| **Cooldown backoff** | Failed/blocked rounds record `{last_deleted_items, cooldown_until_ms, consecutive_failures}` with exponential backoff (`5s` → `10s` → ... → `60s`) and require `>= 64` new deletes (`min_new_deletes_after_failure`) before auto-retriggering. |
| **Non-blocking continuation** | Reuses `Server::task_runner_` (single worker, bounded queue). Next slices are always scheduled via `TryPublish`; if full, the active cursor is saved back into `pending` for `Server::cron()` to retry—eliminating single-worker self-deadlock. |
| **Safe invalidation** | `FLUSHDB` increments only that namespace's `ns_generation`; `FLUSHALL`, `REPLICAOF`, `PrepareRestoreDB`, `Cluster::Reset`, and `Server::Stop` increment `global_generation`. **Never clears the shared `task_runner_` queue** (protecting `BGSAVE`, `COMPACT`, `DBSIZE SCAN`). Callbacks hold `std::weak_ptr<State>` and match `(task_id, global_gen, ns_gen)` before erasing active state. |

---

## 9. Command Interface, Compatibility & Observability

### New Command: `CF.COMPACT`
- **Syntax**: `CF.COMPACT key`
- **Command attributes**: arity `2`, flags `"write"`, key spec `1 1 1` (automatically inherits `READONLY`/slave rejection, ACL write checks, cluster slot routing & migration checks, and `max-db-size` checks).
- **Behavior**:
  - Key does not exist → error `ERR Not found` (consistent with `CF.INFO`).
  - Wrong key type → `WRONGTYPE Operation against a key holding the wrong kind of value`.
  - `n_filters <= 1` → immediate `OK` (no-op).
  - `n_filters > 1` → enqueues high-priority compaction (bypassing debounce and cooldown) and returns `OK` **asynchronously** (`OK` confirms acceptance, not completion).

### `CF.INFO` & `INFO stats`
- **`CF.INFO` remains unchanged** (exact 8 RedisBloom fields) to preserve 100% client compatibility.
- **`INFO stats` exposes 7 diagnostic counters**:
  1. `cuckoo_compaction_shrunk`
  2. `cuckoo_compaction_no_progress`
  3. `cuckoo_compaction_cancelled`
  4. `cuckoo_compaction_error`
  5. `cuckoo_compaction_budget_exceeded`
  6. `cuckoo_compaction_layers_shrunk`
  7. `cuckoo_compaction_items_moved`

### WAL, TTL Replication & Cluster Migration Compatibility
- Existing foreground writes (`CF.ADD`, `CF.DEL`, etc.) write a string command tag into `WriteBatchLogData`. However, for keys with TTL, `WriteBatchExtractor::PutCF` parses arguments expecting numeric tokens when non-empty arguments are present—and background compaction is not a user `CF.DEL`.
- Compaction therefore writes **empty-arg `WriteBatchLogData(kRedisCuckooFilter)`** for both Write 1 and Write 2.
- Both **physical replication with TTL** (`REPLICAOF` + `READONLY` rejection) and **raw-key-value cluster slot migration with TTL** are explicitly verified by Go integration tests.
- When `use-rsid-psync=yes`, `Storage::writeToDB` appends an RSID `LogData` record to the `WriteBatch`; the hard `max_write_batch_bytes` budget explicitly accounts for this extra byte overhead so Write 1 and Write 2 never silently exceed the cap.

---

## 10. Empirical Evaluation & Honest Caveats

Before formal implementation, we ran an audited local prototype benchmark (3 alternating rounds per mode, `273,411` Suite 1 lock-hold samples and `31,590` Suite 2 contention samples, independently verified against raw CSVs) on `apache/kvrocks` `ca62fd99` (Release `-O3`, WAL enabled, identical cloned SST snapshots).

### 10.1 Lock-Hold Max Latency: Full-Pass vs. Micro-Sliced (`XL_2M_2L_78del`)

Dataset: `XL_2M_2L_78del` — 2 layers, `12 MiB` logical bucket capacity (`base_cap = 2,097,152`, `bucket_size = 2`, `expansion = 2`), `78%` deleted, `438,846` live items (`~86,301` in tail `F_1`).

```mermaid
xychart-beta
    title "Max Lock-Hold Latency (ms) on XL_2M_2L_78del (3-Round Worst Case)"
    x-axis ["warm:full", "warm:slice", "warm:kick8", "bc:full", "bc:slice", "bc:kick8", "cold:full", "cold:slice", "cold:kick8"]
    y-axis "Max Lock-Hold (ms)" 0 --> 130
    bar [39.51, 6.36, 6.53, 44.06, 6.98, 7.92, 122.64, 8.68, 7.19]
```
*(Legend: `warm` = warm caches; `bc` = `cold_block_cache(os_warm)`; `cold` = `cold_block_and_fadvise`; `full` = `full_pass`; `slice` = `sliced_med_nofailfast`; `kick8` = `sliced_med_kick8`.)*

| Cache State | Mode | Outcome (Layers) | Items Moved | KeyHold P50 | KeyHold P99 | Key/Work/DB Hold Max (3 Rounds) | Write Max | Total Wall |
|---|---|---|---:|---|---|---|---|---|
| `warm` | `full_pass` | `no-progress (2->2)` | 86,291 | 0.22–0.26 ms | N/A (`N=3`) | **37.72–39.51 ms** | 13.24–14.81 ms | 38.0–39.8 ms |
| `warm` | `sliced_med_nofailfast` | `no-progress (2->2)` | **86,291** | 0.01 ms | 0.03–0.04 ms | **4.19–6.36 ms** | 4.14–6.31 ms | 109.2–113.2 ms |
| `warm` | `sliced_med_kick8` | **`shrunk (2->1)`** | **86,301** | 0.01 ms | 0.03–0.04 ms | **4.06–6.53 ms** | 4.02–6.48 ms | 109.8–118.9 ms |
| `cold_block_cache` | `full_pass` | `no-progress (2->2)` | 86,291 | 0.60–0.72 ms | N/A (`N=3`) | **40.41–44.06 ms** | 13.26–14.47 ms | 41.1–44.8 ms |
| `cold_block_cache` | `sliced_med_nofailfast` | `no-progress (2->2)` | **86,291** | 0.01–0.02 ms | 0.07–0.09 ms | **4.37–6.98 ms** | 4.30–6.88 ms | 158.4–166.3 ms |
| `cold_block_cache` | `sliced_med_kick8` | **`shrunk (2->1)`** | **86,301** | 0.01 ms | 0.04 ms | **4.29–7.92 ms** | 4.21–7.82 ms | 148.9–152.8 ms |
| `cold_block_and_fadvise` | `full_pass` | `no-progress (2->2)` | 86,291 | 0.61–0.64 ms | N/A (`N=3`) | **102.59–122.64 ms** | 13.53–17.19 ms | 103.5–123.5 ms |
| `cold_block_and_fadvise` | `sliced_med_nofailfast` | `no-progress (2->2)` | **86,291** | 0.02 ms | 0.29–0.34 ms | **5.10–8.68 ms** | 4.10–6.53 ms | 346.8–372.0 ms |
| `cold_block_and_fadvise` | `sliced_med_kick8` | **`shrunk (2->1)`** | **86,301** | 0.02 ms | 0.28–0.30 ms | **5.16–7.19 ms** | 4.19–6.24 ms | 341.8–356.9 ms |

> **Important distinction**: `full_pass` vs. `sliced_med_nofailfast` is an exact **same-work comparison** (`86,291` items moved), while `sliced_med_kick8` moves the extra `10` blocked items (`86,301` total) and successfully empties and shrinks the tail layer (`2->1`). In the 3-layer `L_256K_3L_75del` dataset (`3.5 MiB` logical bucket capacity, 78% deleted), `full_pass` held locks up to `26.68–29.40 ms` and only reached `3->2`, whereas `sliced_med_kick8` kept per-slice Max at `4.19–6.92 ms` (P99 `0.08–0.10 ms`) and contracted all the way to **`3->1`**.

### 10.2 Why Bounded Kick-Out (`max_kick_steps = 8`) Is Essential

Pure in-memory exact simulation (`base_capacity = 4096, expansion = 2, tail_fill = 5%, 25 seeds`) explains why pure Direct Insert fails under Kvrocks's default `bucket_size = 2`:

| `bucket_size` | `n_filters` | Older Layer Load | Pure Direct Shrink Rate | Direct + KickOut(8) Shrink Rate |
|---:|---:|---:|---:|---:|
| **2 (default)** | 2 | 20% / 40% / 50% | **0.0%** / **0.0%** / **0.0%** | **100.0%** / **84.0%** / **24.0%** |
| **2 (default)** | 3 | 20% / 40% / 50% / 60% | **88.0%** / **0.0%** / **0.0%** / **0.0%** | **100.0%** / **100.0%** / **100.0%** / **72.0%** |
| 4 | 2 | 20% / 40% / 50% / 60% | 68.0% / 0.0% / 0.0% / 0.0% | 100.0% / 100.0% / 100.0% / 88.0% |
| 4 | 3 | 20% / 40% / 50% / 60% | 100.0% / 64.0% / 8.0% / 0.0% | 100.0% / 100.0% / 100.0% / 100.0% |

In real RocksDB (`XL_2M_2L_78del`, `bucket_size = 2`), pure Direct moved `86,291 / 86,301` items and got stuck on **just 10 items**; adding `max_kick_steps = 8` required only **20 extra target probes** (`87,421` vs. `87,401`) to finish `2->1`.

### 10.3 Honest Caveats & Measurement Boundaries

To keep engineering claims strictly grounded:
1. **Guest-only cold-cache eviction**: `cold_block_and_fadvise` runs on WSL2 Linux; `fsync` + `posix_fadvise(POSIX_FADV_DONTNEED)` evicted `3115/3115 -> 0/3115` guest SST pages (`mincore`-verified), but host OS cache is outside guest control. This is not claimed as raw physical disk cold I/O.
2. **Short slices do not automatically guarantee low tail latency under contention**:
   - In the library-level contention proxy (`cold_block_and_fadvise`, tight re-lock loop without `TaskRunner` queuing), `sliced_med_nofailfast` still produced `WorkExcl` proxy max waits of `34.82–68.51 ms` and same-stripe write max of `18.18–31.84 ms` (vs. `87.50–104.04 ms` for `full_pass`).
   - In our real-server warm-cache smoke test (`45,000` live items, 3-layer clone, `2,658` samples, `0` errors), compaction shrank `3->2` in `91 ms` with `45,000/45,000` live items preserved, while all 3 foreground probes observed a single `~26 ms` spike during the compaction window (unattributed, same-build smoke observation rather than cross-version baseline).
3. **Hot keys under sustained writes**: Without modifying foreground `CF.ADD`, closed-loop concurrent `CF.ADD` at `5–20 ms` intervals can write back into `F_n` between slices and cause `no-progress` (safely caught by the in-lock prefix `Seek`).

---

## 11. Implementation Map & Verification Matrix

Full implementation is available in [PR #1 (`feature/cf-del-compaction`, commit `0b0e899`)](https://github.com/nagisa-kunhah/kvrocks/pull/1) (`17` files, `+4049 / -35`).

| Component | Files | Responsibility |
|---|---|---|
| Page & Chain Compaction Engine | `src/types/cuckoo_filter_page.{h,cc}`, `src/types/redis_cuckoo_chain.{h,cc}`, `src/storage/storage.{h,cc}` | O(1) empty `CF.DEL` fast path, `CompactTailSlice`, Source-Outer Direct + Bounded Kick-Out + rollback, hard byte caps incl. RSID `LogData`, two-phase shrink, snapshot-pinned `CF.COUNT`/`CF.MEXISTS` |
| Compaction Manager | `src/server/cuckoo_compaction_manager.{h,cc}` | Pending table, fixed-window coalescing, synchronized cooldown LRU, generation/namespace invalidation, non-blocking `TryPublish`, `OnCronTick`, `GetStats` |
| Server, Cluster & Commands | `src/commands/cmd_cuckoo_filter.cc`, `src/commands/cmd_server.cc`, `src/server/server.{h,cc}`, `src/cluster/cluster.{h,cc}` | `CF.COMPACT` command, `CF.DEL` trigger hook, `INFO stats` 7 metrics, `FLUSHDB`/`FLUSHALL`/`REPLICAOF`/`Restore`/`Stop`/`Cluster::Reset` invalidation, slot ownership & migration write guard |
| C++ Unit Tests | `tests/cppunit/types/cuckoo_compaction_test.cc`, `tests/cppunit/types/cuckoo_filter_test.cc` | 20 compaction unit tests covering empty fast path, multi-layer shrink, kick-out + rollback, RSID WAL byte budget, snapshot consistency, coalescing/cooldown/invalidation, Write 1/Write 2 fault injection |
| Go Integration Tests | `tests/gocase/unit/type/bloom/cuckoo_compaction_test.go` | `CF.COMPACT`, `INFO stats`, `txn-context-enabled=yes/no`, concurrent `MULTI/EXEC`, TTL replication & `READONLY` rejection, `raw-key-value` cluster slot migration with TTL |

### Local Verification Summary
- **Targeted C++ Unit Tests** (Release `-j2`, `*Server*:*Cluster*:*Cuckoo*:*BatchExtractor*:*TaskRunner*`): **168 / 168 passed** (plus independent 21 / 21 review run covering RSID WAL boundary). *(Note: targeted suite, not full-repo unittest.)*
- **Go Integration Suites**: `unit/type/bloom`, `unit/info`, `unit/command` — **all passed**.
- **Formatting & Lint**: `clang-format --dry-run --Werror`, `git diff --check`, `gofmt`, `go vet`, `golangci-lint` (`0` issues) — **all passed**. *(Note: `clang-tidy` was not installed on the local host and was not run.)*

---

## 12. Future Evolution & Open Trade-Offs

1. **Inter-slice pacing & fairness**: `CuckooCompactionConfig` already exposes `inter_slice_yield_us` and `yield_thread_between_slices`; if production workloads observe lock-fairness contention on very large filters, runtime-configurable pacing or a dedicated low-priority compaction worker can be evaluated independently.
2. **Optional draining hint for hot keys**: If busy keys that receive continuous `CF.ADD` while shrinking become a real bottleneck, a lightweight in-memory draining hint (steering `CF.ADD` to try older layers before `F_n`) can be evaluated without changing the on-disk format.
3. **Minor PR cleanup before upstreaming**: `CountForTest` / `MExistsForTest` in `src/types/redis_cuckoo_chain.h` can optionally be moved to private friend-accessible helpers if reviewers prefer a narrower public class surface.
