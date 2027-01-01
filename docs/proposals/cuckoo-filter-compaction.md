# Proposal: Micro-Sliced Background Compaction for Cuckoo Filter

> **Languages**: **English** | [简体中文](./cuckoo-filter-compaction.zh-CN.md)
> **Implementation**: [PR #1 (`feature/cf-del-compaction`)](https://github.com/nagisa-kunhah/kvrocks/pull/1) · **Context**: [apache/kvrocks#3567](https://github.com/apache/kvrocks/pull/3567) ([initial draft](https://github.com/apache/kvrocks/pull/3567#issuecomment-5306198245), [review feedback](https://github.com/apache/kvrocks/pull/3567#issuecomment-5313223777))

### TL;DR
- **Problem**: `CF.DEL` already deletes all-zero RocksDB pages, but `metadata.n_filters` never shrinks—leaving permanent read amplification whenever a few fingerprints remain in tail sub-filters.
- **Solution**: Relocate tail fingerprints downward into older sub-filters via **bounded atomic micro-slices** (Direct-First + 8-step Bounded Kick-Out), then shrink `n_filters` after an in-lock empty-tail check. Also add an O(1) `CF.DEL` empty fast path and an async `CF.COMPACT <key>` command.
- **Zero format change**: No persistent GC/cursor fields in `CuckooChainMetadata`. Every committed slice is crash-safe on disk.
- **Result**: On a 12 MiB 2-layer filter (78% deleted), single lock-hold Max drops from **37.7–122.6 ms** (`full_pass`) to **4.1–8.7 ms** (`P99 0.03–0.34 ms`), and bounded kick-out turns `0%` shrink rate under default `bucket_size=2` into successful `2->1` / `3->1` contraction.

---

## 1. Problem

In Kvrocks, `CuckooChain` stores a chain of sub-filters `F_0 .. F_{n-1}` as paged RocksDB subkeys (`[ns|key|ver|filter_idx(2B)|page_index(4B)]`). While `WriteBackDirtyPages` deletes empty pages, **a single surviving fingerprint in `F_{n-1}` locks `n_filters` permanently**, forcing every negative `CF.EXISTS` / `CF.MEXISTS` / `CF.ADDNX` / `CF.COUNT` / `CF.DEL` to keep probing sparse tail layers.

```mermaid
flowchart LR
  subgraph Before["After Heavy CF.DEL"]
    direction TB
    B0["F0 (64K) - 22% full"] --> B1["F1 (128K) - 18% full"] --> B2["F2 (256K) - 3% full<br/>Blocks n_filters shrink"]
  end
  subgraph After["After Compaction"]
    direction TB
    A0["F0 (64K) - 35% full"] --> A1["F1 (128K) - 24% full"] -.-> A2["F2 Reclaimed<br/>Pages deleted, n_filters--"]
  end
  Before -- "Micro-sliced downward relocation" --> After
```

---

## 2. Why Downward Relocation Works Mathematically

Because Kvrocks requires every sub-filter's bucket count $N_k$ to be a power of two and `expansion` to be `0` or a power of two, any older layer $0 \le i \lt n$ satisfies **$N_i \le N_n$ and $N_i \mid N_n$**.

For any non-zero fingerprint `fp` sitting in bucket $b_n$ of tail layer $F_n$ (whether $b_n$ was originally the primary or alternate bucket), its candidate buckets in $F_i$ are:

$$b_{1,i} = b_n \bmod N_i, \qquad b_{2,i} = \bigl(b_{1,i} \oplus (fp \times \text{0x5bd1e995})\bigr) \bmod N_i$$

Because bitwise XOR commutes with power-of-two bitmasking, $\lbrace b_{1,i}, b_{2,i} \rbrace$ is **bit-for-bit identical** to the candidate pair computed from the original 64-bit hash:

```text
Example: N_n = 16 (4 bits), N_i = 4 (2 bits), h1 = ...1011 (11), mix(fp) = ...0110 (6)
  Primary in F_n:   b_n = 1011₂ -> b1_i = 11₂ (3), b2_i = 11₂^10₂ = 01₂ (1)  => {3, 1}
  Alternate in F_n: b_n = 1101₂ -> b1_i = 01₂ (1), b2_i = 01₂^10₂ = 11₂ (3)  => {1, 3} (identical!)
```

**Three strict invariants**:
1. **Downward only** ($N_{\text{target}} \le N_{\text{source}}$): high hash bits are lost in smaller layers, so upward relocation is invalid.
2. **Slot-by-slot, no deduplication**: move duplicate fingerprints 1-for-1 so `CF.COUNT` and sequential `CF.DEL` remain exact.
3. **Atomic per slice**: target writes and source slot zeroing (with auto-delete of all-zero pages) commit in one RocksDB `WriteBatch`.

---

## 3. Design & Execution

### 3.1 Micro-Sliced Relocation (`CuckooChain::CompactTailSlice`)

- **O(1) empty fast path**: When `CF.DEL` transitions `size: 1 -> 0`, it resets `n_filters = 1` in the same `WriteBatch` (preserving `num_deleted_items`, `version`, and TTL).
- **Source-Outer + Direct-First + Bounded Kick-Out**: Visit each tail slot once. Try direct insertion across `F_0 .. F_{n-2}` first; only if all older layers are blocked at `{b1, b2}`, try up to `max_kick_steps = 8` hops within a target layer (with full rollback on failure or budget hit). On unmovable slot, fail-fast and enter cooldown.
- **Two-tier budgets**:
  - *Soft yield hints* (`1024` slots / `4` source pages / `1024` probes / `2 ms`): cooperative pause points; 1 slot is allowed to cross soft limits for forward progress.
  - *Hard byte caps* (`256 KiB` cached pages / `64 KiB` dirty pages / `128 KiB` `WriteBatch`, including `Storage::writeToDB` RSID `LogData` when `use-rsid-psync=yes`): never exceeded; single-slot breach aborts as `kBudgetExceeded` without OOM or tight retries.

```mermaid
flowchart LR
  S["Resume in-memory cursor<br/>(tail_idx, page, slot)"] --> D["Direct Insert<br/>F_0 .. F_{n-2}"]
  D -- "Found" --> M["Move 1-for-1 & zero source"]
  D -- "Blocked" --> K["Bounded Kick-Out<br/>(<=8 steps + rollback)"]
  K -- "Landed" --> M
  K -- "Failed" --> FF["Rollback & Fail-Fast<br/>(kNoProgress -> cooldown)"]
  M --> B{"Soft limit or<br/>hard cap hit?"}
  B -- "No (more slots)" --> D
  B -- "Yes" --> Y["Commit WriteBatch<br/>Advance cursor & yield"]
  B -- "Tail EOF" --> Shrink["Two-Phase Shrink<br/>(Section 3.2)"]
```

### 3.2 Lock Order, Two-Phase Shrink & Snapshot Reads

```mermaid
sequenceDiagram
  autonumber
  participant TR as Server::task_runner_
  participant Mgr as CuckooCompactionManager
  participant L as Server / Storage Locks
  participant RDB as RocksDB

  TR->>Mgr: runSlice(weak_state, task_id, gen)
  Mgr->>L: ReadLockGuard -> WorkConcurrencyGuard
  Note over Mgr,L: Post-lock checks: gen valid, !closing/loading/slave/dbsize,<br/>cluster slot owned & not in forbidden_slot_range_
  Mgr->>L: Key LockGuard(ns_key)
  Mgr->>RDB: Fresh Context + validate metadata (version, tail_idx)
  Mgr->>RDB: Write 1: dirty target/source pages & empty-page Deletes
  opt Reached tail EOF without blocked slot
    Mgr->>RDB: RefreshLatestSnapshot() + fresh Prefix Seek(tail_idx)
    alt Tail prefix completely empty
      Mgr->>RDB: Write 2: metadata.n_filters-- (chain-shrink if n_filters > 1)
    else Concurrent CF.ADD wrote earlier tail page
      Note over Mgr: Abort shrink safely (kNoProgress)
    end
  end
  Mgr->>L: Unlock (key -> work -> db)
  opt kInProgress
    Mgr->>TR: TryPublish(next slice) [non-blocking; queue full -> cron retry]
  end
```

- **Why two writes inside one lock?** Between slices, concurrent `CF.ADD` may write into an earlier page of `F_n`. Committing Write 1, refreshing the snapshot *still under all three locks*, and doing one `Seek(prefix(tail_idx))` proves `F_n` is empty before committing `n_filters--` (Write 2). Crashing between Write 1 and Write 2 is completely safe—it simply leaves an empty tail layer for a future pass.
- **Snapshot-consistent reads (`txn-context-enabled=no`)**: Without a pinned snapshot, `CF.COUNT` / `CF.MEXISTS` / `CF.EXISTS` reading `F_0` before a slice and `F_1` after it could miss a relocated fingerprint. Both now pin a single RocksDB snapshot (while preserving `MULTI/EXEC` write-batch overlay). Read-only commands still skip the key `LockGuard`, though they take `WorkConcurrencyGuard` (shared).
- **TTL & replication safety**: Both Write 1 and Write 2 emit empty-arg `WriteBatchLogData(kRedisCuckooFilter)`, avoiding `WriteBatchExtractor` `ParseInt` errors on keys with TTL while keeping physical replication and `raw-key-value` cluster slot migration intact.

### 3.3 Scheduler (`CuckooCompactionManager`)

- **Trigger & coalescing**: Auto-triggers after `CF.DEL` when `!IsSlave() && n_filters > 1` and either `size <= 0.95 * older_slots` or a tail page was just deleted. Uses **500 ms fixed-window coalescing** (bounded `4096`-key pending table) and **exponential cooldown** (`5 s .. 60 s` + `>= 64` new deletes, bounded `8192`-entry LRU) after failed rounds.
- **Deadlock-free execution**: Reuses `Server::task_runner_` (single worker, bounded queue) strictly via non-blocking **`TryPublish`**; when full, the cursor is parked back in `pending` for `Server::cron()` to retry.
- **Scoped invalidation**: `FLUSHDB` bumps only that namespace's generation; `FLUSHALL` / `REPLICAOF` / `Restore` / `Cluster::Reset` / `Stop` bump global generation—never clearing the shared `task_runner_` queue.

---

## 4. Key Design Decisions

| Question | Choice | Rationale |
|---|---|---|
| Add persistent GC/cursor fields to `CuckooChainMetadata`? | **No** | Each slice is already crash-safe via atomic `WriteBatch`. Restart simply re-scans remaining persisted tail pages—zero format migration or recovery state machine. |
| Pure Direct Insert vs. Bounded Kick-Out? | **Direct + 8-step Kick-Out** | Under default `bucket_size=2`, pure Direct hits `0%` shrink rate on 2-layer filters even at 20–50% load (10 blocked items out of 86,301). 8-step kick-out adds only 20 extra probes in benchmarks and achieves `2->1` / `3->1`. |
| Modify foreground `CF.ADD` to avoid tail writes? | **Not in v1** | Avoids coupling hot write paths to in-memory draining state. Concurrent writes are caught safely by the in-lock prefix `Seek`; can be revisited later if hot-key shrink failure becomes a bottleneck. |
| Dedicated thread vs. `Server::task_runner_`? | **`task_runner_` + `TryPublish`** | Zero extra thread overhead; best-effort scheduling without risking single-worker self-deadlock. |

---

## 5. Command & Observability

- **`CF.COMPACT <key>`** (`write`, arity 2): returns `ERR Not found` if missing, `WRONGTYPE` on wrong type, immediate `OK` if `n_filters <= 1`, otherwise bypasses debounce/cooldown, enqueues high-priority compaction, and returns `OK` **asynchronously** (accepted, not completed).
- **`CF.INFO`**: **unchanged** (exact 8 RedisBloom fields).
- **`INFO stats`**: adds 7 counters — `cuckoo_compaction_shrunk`, `cuckoo_compaction_no_progress`, `cuckoo_compaction_cancelled`, `cuckoo_compaction_error`, `cuckoo_compaction_budget_exceeded`, `cuckoo_compaction_layers_shrunk`, `cuckoo_compaction_items_moved`.

---

## 6. Benchmark Snapshot & Caveats

Audited local prototype benchmark (`apache/kvrocks` `ca62fd99`, Release `-O3`, WAL on, 3 alternating rounds on identical cloned SST snapshots) on **`XL_2M_2L_78del`** (2 layers, `12 MiB` logical bucket capacity, `bucket_size=2`, `78%` deleted, `~86,301` tail items):

```mermaid
xychart-beta
    title "Max Lock-Hold Latency (ms) on XL_2M_2L_78del (Worst of 3 Rounds)"
    x-axis ["warm:full", "warm:slice", "warm:kick8", "bc:full", "bc:slice", "bc:kick8", "cold:full", "cold:slice", "cold:kick8"]
    y-axis "Max Lock-Hold (ms)" 0 --> 130
    bar [39.51, 6.36, 6.53, 44.06, 6.98, 7.92, 122.64, 8.68, 7.19]
```

| Dataset & Cache | Mode | Outcome | Moved | KeyHold P99 | Hold Max (3 Rounds) | Wall |
|---|---|---|---:|---|---|---|
| `XL_2M_2L` (`warm`) | `full_pass` vs `sliced_nofailfast` | `2->2` vs `2->2` | 86,291 (same) | N/A vs `0.03–0.04 ms` | **37.7–39.5 ms** vs **4.2–6.4 ms** | 39 vs 111 ms |
| `XL_2M_2L` (`warm`) | `sliced_kick8` | **`shrunk (2->1)`** | 86,301 | `0.03–0.04 ms` | **4.1–6.5 ms** | 110–119 ms |
| `XL_2M_2L` (`cold_bc`) | `full_pass` vs `sliced_kick8` | `2->2` vs **`2->1`** | 86,291 vs 86,301 | N/A vs `0.04 ms` | **40.4–44.1 ms** vs **4.3–7.9 ms** | 43 vs 151 ms |
| `XL_2M_2L` (`fadvise`) | `full_pass` vs `sliced_nofailfast` | `2->2` vs `2->2` | 86,291 (same) | N/A vs `0.29–0.34 ms` | **102.6–122.6 ms** vs **5.1–8.7 ms** | 114 vs 360 ms |
| `XL_2M_2L` (`fadvise`) | `sliced_kick8` | **`shrunk (2->1)`** | 86,301 | `0.28–0.30 ms` | **5.2–7.2 ms** | 342–357 ms |
| `L_256K_3L` (`warm`) | `full_pass` vs `sliced_kick8` | `3->2` vs **`3->1`** | 124,200 vs 125,117 | N/A vs `0.08–0.10 ms` | **26.7–29.4 ms** vs **4.2–6.9 ms** | 40 vs 76 ms |

**Honest caveats**:
1. `fadvise` runs on WSL2 (`mincore`-verified `3115 -> 0` guest SST pages evicted), which does not control host OS cache and is not raw physical cold-disk I/O.
2. **Short slices ≠ guaranteed zero tail latency**: tight-loop re-locking under `fadvise` still showed `34.8–68.5 ms` exclusive-lock proxy waits, and a real-server warm-cache smoke run (`45K` live, `3->2` in `91 ms`, `0` errors) saw a single unattributed `~26 ms` probe spike.
3. Under sustained concurrent `CF.ADD` (`5–20 ms` interval on the same key), rounds safely abort as `no-progress`.

### Verification Status ([PR #1](https://github.com/nagisa-kunhah/kvrocks/pull/1))
- **Targeted C++ tests** (`*Server*:*Cluster*:*Cuckoo*:*BatchExtractor*:*TaskRunner*`): **168/168 passed** (incl. 20 new compaction tests + independent RSID WAL regression).
- **Go integration**: `unit/type/bloom` (incl. `txn=yes/no`, `MULTI/EXEC`, TTL replication + `READONLY`, TTL `raw-key-value` slot migration), `unit/info`, `unit/command` passed.
- **Lint**: `clang-format`, `git diff --check`, `gofmt`, `go vet`, `golangci-lint` (0 issues) passed (`clang-tidy` unavailable locally).
