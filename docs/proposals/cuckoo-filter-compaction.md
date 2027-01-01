# Proposal: Background Compaction for Cuckoo Filter (`CF.DEL` & `CF.COMPACT`)

> **Languages**: **English** | [简体中文](./cuckoo-filter-compaction.zh-CN.md)
> **Implementation**: [PR #1 (`feature/cf-del-compaction`)](https://github.com/nagisa-kunhah/kvrocks/pull/1) · **Context**: [apache/kvrocks#3567](https://github.com/apache/kvrocks/pull/3567) ([initial draft](https://github.com/apache/kvrocks/pull/3567#issuecomment-5306198245), [review feedback](https://github.com/apache/kvrocks/pull/3567#issuecomment-5313223777))

### Summary
- **Problem**: `CF.DEL` already deletes all-zero RocksDB pages, but `metadata.n_filters` never decreases. As long as even a few fingerprints remain in the last sub-filter `F_{n-1}`, every negative lookup must still check every sub-filter in the chain.
- **Solution**: Run background compaction in **small, bounded batches** that move fingerprints out of the last sub-filter into earlier sub-filters (`F_0 .. F_{n-2}`). Once the last sub-filter is confirmed empty, decrement `n_filters`. Also add an O(1) fast path when `CF.DEL` empties the whole filter, plus an async `CF.COMPACT <key>` command.
- **No on-disk format change**: `CuckooChainMetadata` stays unchanged (no extra GC/cursor fields on disk). Every committed batch is an atomic RocksDB `WriteBatch`, so a crash at any point leaves the filter consistent.
- **Measured impact** (on latest PR #1 commit `946b8b6`): On a 12 MiB 2-filter dataset (`78%` deleted, `~747K` entries in `F_1`), worst-case single lock-hold time drops from **962.7–1254.4 ms** (processing the whole sub-filter in one lock) to **1.0–3.8 ms** (`P99 0.36–0.76 ms`), and allowing up to 8 cuckoo kick-out steps overcomes the `494` blocked entries under default `bucket_size=2` to shrink `2->1`. On the real server with 100 ms `cron` pacing (`45K` live 3-filter DB, `3->2` in `52.3 s`), `384K` concurrent foreground requests completed with `0` errors and `45,000/45,000` live items preserved.

---

## 1. Background & Problem

Kvrocks stores a Cuckoo Filter (`CuckooChain`) as a list of sub-filters `F_0, F_1, ..., F_{n-1}` backed by paged RocksDB subkeys (`[ns|key|version|filter_idx(2B)|page_index(4B)]`). Each time the filter fills up, Kvrocks appends a new sub-filter `F_n` (typically larger by `expansion`) and increments `metadata.n_filters`.

After heavy `CF.DEL`, `WriteBackDirtyPages` deletes pages that become all zeros, but **if even a handful of fingerprints stay in the last sub-filter `F_{n-1}`, `n_filters` stays high forever**, causing extra RocksDB lookups on every negative `CF.EXISTS`, `CF.MEXISTS`, `CF.ADDNX`, `CF.COUNT`, and `CF.DEL`.

```mermaid
flowchart LR
  subgraph Before["After Heavy CF.DEL"]
    direction TB
    B0["F0 (64K) - 22% full"] --> B1["F1 (128K) - 18% full"] --> B2["F2 (256K) - 3% full<br/>Still has entries, so n_filters stays 3"]
  end
  subgraph After["After Background Compaction"]
    direction TB
    A0["F0 (64K) - 35% full"] --> A1["F1 (128K) - 24% full"] -.-> A2["F2 Empty & Removed<br/>Pages deleted, n_filters becomes 2"]
  end
  Before -- "Move fingerprints from F2<br/>into F0 / F1 in small batches" --> After
```

---

## 2. Why Fingerprints Can Move to Earlier Sub-Filters Safely

Cuckoo filters only store 8-bit fingerprints (`fp`), not the original items or 64-bit hashes. Moving a fingerprint from the last sub-filter $F_n$ into an earlier sub-filter $F_i$ ($0 \le i \lt n$) still works because Kvrocks requires every sub-filter's bucket count $N_k$ to be a power of two and `expansion` to be `0` or a power of two, so **$N_i \le N_n$ and $N_i \mid N_n$**.

For any non-zero fingerprint `fp` stored at bucket $b_n$ in $F_n$ (whether $b_n$ was originally its first bucket or its alternate bucket), its two valid buckets in an earlier sub-filter $F_i$ are:

$$b_{1,i} = b_n \bmod N_i, \qquad b_{2,i} = \bigl(b_{1,i} \oplus (fp \times \text{0x5bd1e995})\bigr) \bmod N_i$$

Because bitwise XOR commutes with taking the low bits ($\bmod\ 2^k$), the pair $\lbrace b_{1,i}, b_{2,i} \rbrace$ is **identical** to the two buckets computed directly from the original 64-bit hash.

### Worked Example: Tracing One Fingerprint (`fp = 0x0B`) End-to-End

Suppose `F_0` has **4 buckets** (`0..3`), `F_1` has **8 buckets** (`0..7`), and `bucket_size = 2` (2 slots per bucket).

**Step 1 — Before compaction (`x` was stored in `F_1`'s alternate bucket)**
- Suppose item `x` has 64-bit hash `H = 10` (`0b1010`):
  - Fingerprint: `fp = 10 % 255 + 1 = 11` (`0x0B`).
  - Mix value: `11 * 0x5bd1e995 = 0x3f2050967` (low 3 bits = `7`, low 2 bits = `3`).
- When `F_0` was full, `x` went into `F_1` (8 buckets): primary `10 % 8 = 2`, alternate `(2 ^ 7) % 8 = 5`. Assume bucket `2` was full, so `0x0B` landed in **`F_1` bucket `5`**.
- Notice: RocksDB only stores `0x0B` inside `F_1` bucket `5`; neither `x` nor `H = 10` is saved.

**Step 2 — Compaction scans `F_1` bucket `5` and computes its two buckets in `F_0` (4 buckets)**
- Using only `b_1 = 5` and `fp = 11 (0x0B)`:
  - Candidate 1: `b1_0 = 5 % 4 = 1`
  - Candidate 2: `b2_0 = (1 ^ (11 * 0x5bd1e995)) % 4 = (1 ^ 3) % 4 = 2`
- Check against original `H = 10` in `F_0`: primary `10 % 4 = 2`, alternate `(2 ^ 3) % 4 = 1` — the exact same pair `{1, 2}` (just swapped).

**Step 3 — Moving `0x0B` into `F_0` (visual walkthrough of both cases)**

![Fingerprint relocation example: direct insert and 1-step kick-out](./assets/cf-relocation-example.en.svg)

- **Case A (free slot available — direct insert)**: Bucket 1 in `F_0` has an empty slot, so compaction writes `0x0B` there and clears `F_1` bucket 5 (auto-deleting the all-zero page) in one `WriteBatch`, then verifies `F_1` is empty via an in-lock snapshot refresh + prefix `Seek` and decrements `n_filters: 2 -> 1`.
- **Case B (both buckets 1 and 2 full — 1-step kick-out)**: Compaction places `0x0B` in bucket 1, evicts `0x01`, computes `0x01`'s alternate bucket `(1 ^ (1 * 0x5bd1e995)) % 4 = (1 ^ 1) % 4 = 0`, and places `0x01` in bucket 0's free slot (rolls back cleanly if 8 steps fail), then clears `F_1` bucket 5 and decrements `n_filters`.

**Step 4 — Lookup after compaction**
- `CF.EXISTS key x` hashes `x` → `H = 10`, `fp = 0x0B`. Since `n_filters == 1`, it only checks `F_0` buckets `{2, 1}` and immediately finds `0x0B` in bucket `1`. Negative lookups now skip `F_1` completely.

**Three rules this requires**:
1. **Only move to equal or smaller sub-filters** ($N_{\text{target}} \le N_{\text{source}}$): smaller sub-filters only keep fewer low hash bits, so you cannot recover the missing high bits needed to move into a larger sub-filter.
2. **Move every duplicate slot 1-for-1 (no deduplication)**: even if the earlier sub-filter already contains `fp`, insert another copy so `CF.COUNT` and repeated `CF.DEL` behave identically.
3. **Commit each batch atomically**: write the moved fingerprint into the earlier sub-filter and clear its slot in the last sub-filter (deleting the page if all zeros) in the same RocksDB `WriteBatch`.

---

## 3. How Compaction Works

### 3.1 Moving Entries in Small Batches (`CuckooChain::CompactTailSlice`)

- **O(1) shortcut when emptied**: When `CF.DEL` drops `size` from `1` to `0`, all pages are already gone, so `CF.DEL` resets `n_filters = 1` in the same `WriteBatch` (keeping `num_deleted_items`, `version`, and TTL unchanged).
- **Single-pass scan + insert with bounded kick-out**: Scan non-zero slots in the last sub-filter one by one. For each fingerprint, try inserting into an empty slot in `F_0 .. F_{n-2}` first. If all earlier sub-filters are full at both candidate buckets, try up to `8` standard cuckoo kick-out steps inside an earlier sub-filter (rolling back all temporary changes if it fails or hits a memory cap). If an entry still cannot be placed anywhere, stop the round right away—since the last sub-filter can no longer be emptied, scanning the rest would not shrink `n_filters`.
- **Two-level per-batch limits**:
  - *Pause hints* (`1024` slots, `4` source pages, `1024` bucket probes, or `2 ms`): once hit (after moving/checking at least 1 slot), commit the batch, save the in-memory position `(page, slot)`, and release all locks.
  - *Hard byte limits* (`256 KiB` cached pages, `64 KiB` modified pages, `128 KiB` `WriteBatch` size including the replication-id record added by `Storage::writeToDB` when `use-rsid-psync=yes`): never exceeded; if even a single slot would exceed them, abort the round cleanly (`kBudgetExceeded`) instead of risking OOM.

```mermaid
flowchart LR
  S["Resume from in-memory position<br/>(filter_idx, page, slot)"] --> D["Try empty slot in<br/>earlier sub-filters F_0 .. F_{n-2}"]
  D -- "Found" --> M["Write to target & clear source slot"]
  D -- "All full" --> K["Try up to 8 cuckoo kick-out steps<br/>(roll back on failure)"]
  K -- "Succeeded" --> M
  K -- "Failed" --> FF["Roll back & stop this round<br/>(enter cooldown)"]
  M --> B{"Reached pause hint<br/>or hard byte limit?"}
  B -- "No (more slots)" --> D
  B -- "Yes" --> Y["Commit WriteBatch<br/>Save position & release locks"]
  B -- "End of last sub-filter" --> Shrink["Verify empty & shrink n_filters<br/>(Section 3.2)"]
```

### 3.2 Lock Order, Safe Shrinking & Consistent Reads

```mermaid
sequenceDiagram
  autonumber
  participant Cron as Server::cron()
  participant Mgr as CuckooCompactionManager
  participant TR as Server::task_runner_
  participant L as Server / Storage Locks
  participant RDB as RocksDB

  Cron->>Mgr: OnCronTick() (every 100 ms)
  Note over Mgr: Under mutex: skip if in_flight == true,<br/>else set in_flight = true and dispatch 1 batch
  Mgr->>TR: TryPublish(1 batch callback)
  TR->>Mgr: Run one compaction batch
  Mgr->>L: 1. DB ReadLockGuard -> 2. WorkConcurrencyGuard
  Note over Mgr,L: Re-check after locking: task still valid, not closing/loading/slave/over db-size,<br/>and cluster slot still owned & not migrating out
  Mgr->>L: 3. Key LockGuard(ns_key)
  Mgr->>RDB: Open fresh read context & verify metadata (version, n_filters)
  Mgr->>RDB: Write 1: commit moved slots & delete emptied pages
  opt Reached end of last sub-filter with no stuck slot
    Mgr->>RDB: Refresh snapshot + prefix Seek on last sub-filter
    alt No pages remain in last sub-filter
      Mgr->>RDB: Write 2: decrement metadata.n_filters (reset cursor if > 1)
    else Concurrent CF.ADD wrote an earlier page between batches
      Note over Mgr: Keep n_filters unchanged & stop round
    end
  end
  Mgr->>L: Release locks (key -> work -> db)
  Mgr->>Mgr: Clear in_flight after task_id check (keep cursor for next cron if more pages remain)
```

- **Lock order per batch**: acquire (1) DB read lock (`storage->ReadLockGuard()`, prevents DB close/reset), (2) `WorkConcurrencyGuard` (coordinates with exclusive ops like `MULTI/EXEC`, `FLUSHDB`, and slot switches), and (3) key lock (`LockGuard(ns_key)`, serializes writes on the same key); release in reverse order.
- **Why flush pages first, then check again before `n_filters--`?** Between two batches, a concurrent `CF.ADD` might insert into a page we already scanned in the last sub-filter. Writing out the emptied pages first (Write 1), then refreshing the RocksDB snapshot *while still holding the DB read lock, `WorkConcurrencyGuard`, and the key lock*, and doing one prefix `Seek` proves no pages remain anywhere in the last sub-filter before updating `n_filters` (Write 2). Crashing between Write 1 and Write 2 is completely safe—it just leaves an empty sub-filter that a later run will remove.
- **Consistent reads while moving entries**: When `txn-context-enabled=no`, `CF.COUNT`, `CF.MEXISTS`, and `CF.EXISTS` previously read each sub-filter without sharing a single RocksDB snapshot—meaning a read could check `F_0` before a batch committed and `F_1` after, missing a moved entry. They now share one RocksDB snapshot per call (while keeping `MULTI/EXEC` uncommitted-write visibility). Read commands still do not take the key lock, though they still take the shared `WorkConcurrencyGuard`.
- **TTL replication & cluster migration**: Compaction writes empty-argument `WriteBatchLogData(kRedisCuckooFilter)` for both writes, avoiding `WriteBatchExtractor` integer-parse errors on keys with TTL while keeping physical replication and `raw-key-value` slot migration working.

### 3.3 Scheduling & Lifecycle (`CuckooCompactionManager`)

- **Auto-trigger & backoff**: Triggered after `CF.DEL` on masters when `n_filters > 1` and either `size <= 0.95 * capacity(F_0 .. F_{n-2})` or a page in the last sub-filter was just deleted. Repeated deletes within **500 ms** merge into one pending task (capped at `4096` keys). If a round cannot shrink the filter, it backs off (`5 s` up to `60 s`, requiring at least `64` new deletes, tracked in a bounded `8192`-entry LRU).
- **Cron-paced dispatch with single `in_flight` guard**: `Server::cron()` calls `OnCronTick()` every `100 ms`. `CuckooCompactionManager` maintains an `in_flight` flag under its internal mutex so at most **1 batch** runs at a time:
  1. Before dispatching, `OnCronTick()` checks `in_flight`: if `true`, it returns immediately (so a batch taking >100 ms never triggers a duplicate dispatch); if `false`, it sets `in_flight = true`, records `task_id`, unlocks, and calls non-blocking `task_runner_->TryPublish(...)` for one batch.
  2. If the queue is full and `TryPublish` fails, `in_flight` resets to `false` immediately and the cursor stays intact for the next `cron` tick.
  3. On callback exit (via an RAII guard covering all return paths), the manager verifies `task_id` and generation before clearing `in_flight`; if pages remain, the updated cursor stays in memory for the next `cron` tick. Manual `CF.COMPACT` dispatches batch 1 immediately when idle, and subsequent batches follow the same `cron` cadence.
- **Safe cancellation**: `FLUSHDB` cancels only tasks in that namespace; `FLUSHALL`, `REPLICAOF`, `Restore`, `Cluster::Reset`, and `Server::Stop` bump a global generation counter and clear active state so stale callbacks exit without touching newer tasks—never clearing unrelated jobs (`BGSAVE`, `COMPACT`, `DBSIZE SCAN`) from `task_runner_`.

---

## 4. Key Design Choices

| Question | Choice | Rationale & Alternatives Considered |
|---|---|---|
| Add persistent GC/cursor fields to `CuckooChainMetadata`? | **No** | Each batch is already atomic and crash-safe on disk. After a restart, compaction simply scans whatever pages remain in the last sub-filter—no disk format migration or crash-recovery state machine. |
| Direct insert only, or allow bounded kick-out? | **Direct + up to 8 kick-out steps** | Under default `bucket_size=2` on `XL_2M_2L_78del` (`747,050` tail items), direct insert alone gets stuck on `494` entries and fails to shrink (`2->2`); adding up to 8 kick-out steps empties `F_1` (`2->1`) with comparable per-batch `P99` lock hold. |
| Change foreground `CF.ADD` to avoid writing to the last sub-filter? | **Not in v1** | Keeps `CF.ADD` untouched and simple. Concurrent writes landing on already-scanned pages between batches are safely detected by the in-lock prefix `Seek`; can be evaluated later if hot keys become a practical issue. |
| Background scheduling model? (cron-paced dispatch vs. callback self-chaining vs. dedicated thread vs. running I/O inside `cron`) | **`Server::cron()` paced dispatch to `task_runner_` (max 1 `in_flight`)** | **Alternatives**: (1) **Callback self-chaining (earlier design)**: each batch immediately calls `TryPublish` for the next batch—faster completion, but tight-loops on lock acquisition when idle and adds recursive requeue/queue-full complexity; (2) **Dedicated background thread**: unjustified for a low-frequency feature and adds `Stop`/`Join`/`PrepareRestoreDB` lifecycle sync; (3) **Running RocksDB I/O directly inside `Server::cron()`**: disk stalls can delay `updateCachedTime()` and `CLIENT PAUSE`. Cron-paced single-in-flight dispatch adds zero threads, prevents re-entrancy, keeps `cron` non-blocking, and gives natural 100 ms pacing; the trade-off is longer wall time on very large filters. |

---

## 5. New Command

- **`CF.COMPACT <key>`** (`write`, 2 args): returns `ERR Not found` if the key does not exist, `WRONGTYPE` on type mismatch, immediate `OK` if `n_filters <= 1`, or queues a high-priority compaction (skipping debounce and cooldown) and returns `OK` **asynchronously** (accepted, not yet finished).
- **Logging**: emits `INFO` / `WARN` logs on shrink completion or errors for operational troubleshooting.

---

## 6. Benchmark Summary & Limitations (PR #1 Commit `946b8b6`)

### 6.1 Per-Batch Lock-Hold Comparison (Linked Directly Against `946b8b6` `CuckooChain::CompactTailSlice`)

Measured in Release `-O3` with WAL enabled across 3 rounds on identical cloned SST snapshots, verifying 100% live items (`missing = 0`) after every run. Large dataset: **`XL_2M_2L_78del`** (2 sub-filters, `12 MiB` logical bucket storage, `bucket_size=2`, `3,776,000` inserted, `78%` deleted → `830,720` live, `747,050` in `F_1`):

```mermaid
xychart-beta
    title "Worst-Case Single Lock-Hold (ms) on XL_2M_2L_78del (Commit 946b8b6, 3 Rounds)"
    x-axis ["warm:full", "warm:direct", "warm:kick8", "bc:full", "bc:direct", "bc:kick8", "cold:full", "cold:direct", "cold:kick8"]
    y-axis "Max Lock-Hold (ms)" 0 --> 1300
    bar [1002.29, 1.54, 3.76, 1043.37, 1.68, 3.59, 1254.41, 2.50, 2.47]
```

| Dataset & Cache | Mode (Same-Build Budget Comparison) | Result | Batches | Moved | KeyHold P99 | Max Lock-Hold (3 Rounds) | Tight-Loop Engine Wall |
|---|---|---|---:|---:|---|---|---|
| `XL_2M_2L_78del` (`warm`) | `full_pass` (unbounded budget) | `no-progress (2->2)` | 1 | 746,556 | N/A | **974.54–1002.29 ms** | 974.5–1002.3 ms |
| `XL_2M_2L_78del` (`warm`) | `default_direct` (kick=0) | `no-progress (2->2)` | 8,192 | 746,556 (same) | `0.42–0.43 ms` | **1.00–1.54 ms** | 1855.9–1867.4 ms |
| `XL_2M_2L_78del` (`warm`) | `default_kick8` (prod defaults) | **`shrunk (2->1)`** | 8,192 | 747,050 | `0.36–0.48 ms` | **3.41–3.76 ms** | 1855.2–1936.9 ms |
| `XL_2M_2L_78del` (`cold block cache`) | `full_pass` vs `default_kick8` | `2->2` vs **`2->1`** | 1 vs 8,192 | 746,556 vs 747,050 | N/A vs `0.48–0.51 ms` | **962.70–1043.37 ms** vs **3.46–3.59 ms** | 963–1043 vs 1912–2008 ms |
| `XL_2M_2L_78del` (`fadvise cold`) | `full_pass` (unbounded budget) | `no-progress (2->2)` | 1 | 746,556 | N/A | **1072.99–1254.41 ms** | 1073.0–1254.4 ms |
| `XL_2M_2L_78del` (`fadvise cold`) | `default_direct` (kick=0) | `no-progress (2->2)` | 8,204 | 746,556 (same) | `0.71–0.76 ms` | **2.29–2.50 ms** | 2312.0–2491.3 ms |
| `XL_2M_2L_78del` (`fadvise cold`) | `default_kick8` (prod defaults) | **`shrunk (2->1)`** | 8,206 | 747,050 | `0.67–0.73 ms` | **2.24–2.47 ms** | 2243.4–2351.2 ms |
| `L_256K_3L_78del` (3.5 MiB, `warm`) | `full_pass` vs `default_kick8` | `3->2` vs `3->2` | 2 vs 1,152 | 126,683 vs 126,809 | N/A vs `0.38–0.43 ms` | **107.21–124.18 ms** vs **0.53–1.14 ms** | 122–140 vs 244–249 ms |

### 6.2 Real-Server End-to-End Test (`946b8b6`, Real 100 ms `Server::cron()` Cadence)

Using the built `946b8b6` `kvrocks` server on identical cloned 3-filter post-delete DBs (`300,000` inserted, `85%` deleted → `45,000` live, `n_filters = 3`, `917,504 B` logical bucket size), running concurrent `CF.EXISTS`, unrelated `SET`, and `MULTI/EXEC` probes (`386,772` total samples, `0` errors):

| Phase | Probe | Samples `N` | P50 | P95 | P99 | Max |
|---|---|---:|---|---|---|---|
| Same-build control (no compaction, 250 ms, `3->3`) | `CF.EXISTS` / `SET` / `MULTI/EXEC` | 939 / 1,277 / 185 | 0.26 / 0.19 / 0.26 ms | 0.34 / 0.26 / 0.37 ms | 0.40 / 0.31 / 0.43 ms | 0.56 / 0.49 / 0.49 ms |
| During `CF.COMPACT` (`cron`-paced, `52.3 s`, `3->2`, logical size `917,504 -> 393,216 B`, `45,000/45,000` live verified) | `CF.EXISTS` | 166,626 | 0.249 ms | 0.476 ms | 1.040 ms | 65.306 ms |
| Same run | `SET` (other key) | 185,143 | 0.227 ms | 0.414 ms | 0.964 ms | 13.789 ms |
| Same run | `MULTI/EXEC` (WorkExcl) | 32,602 | 0.298 ms | 0.751 ms | 4.558 ms | 17.215 ms |

**Known limitations**:
1. `fadvise cold` ran on WSL2 (`mincore` verified `3117/3117 -> 0/3117` guest SST pages dropped), which does not control host OS cache and is not raw physical cold-disk I/O; the engine wall times in Table 6.1 exclude `100 ms` `cron` spacing.
2. **Short batches do not guarantee zero foreground latency spikes**: Table 6.2 is a same-build warm-cache observation (not a cross-commit baseline comparison); across the `52.3 s` compaction window, `SET` / `MULTI/EXEC` / `CF.EXISTS` still saw single-request spikes up to `13.8 ms` / `17.2 ms` / `65.3 ms` (including OS scheduling, Go client, and RocksDB flush jitter).
3. With `100 ms` `cron` pacing, larger filters take longer end-to-end (`52.3 s` for `3->2` on the 45K-live dataset above), and concurrent `CF.ADD` writes landing on already-scanned pages between batches cause the round to safely skip shrinking (`no-progress`).

### Verification ([PR #1](https://github.com/nagisa-kunhah/kvrocks/pull/1), Commit `946b8b6`)
- **Targeted C++ tests** (`*Server*:*Cluster*:*Cuckoo*:*BatchExtractor*:*TaskRunner*`): **169/169 passed** (including 21 new compaction tests covering cron-paced single-`in_flight` dispatch and an independent RSID WAL boundary regression).
- **Go integration tests**: `unit/type/bloom` (including `txn=yes/no`, concurrent `MULTI/EXEC`, TTL replication + `READONLY`, TTL `raw-key-value` slot migration), `unit/info`, and `unit/command` passed.
- **Lint**: `clang-format`, `git diff --check`, `gofmt`, `go vet`, and `golangci-lint` (0 issues) passed (`clang-tidy` not installed locally).
