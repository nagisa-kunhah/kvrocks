# 提案：Cuckoo Filter 后台微切片压缩（`CF.DEL` 自动压缩与 `CF.COMPACT`）

> **语言版本**：[English](./cuckoo-filter-compaction.md) | **简体中文**
> **参考实现**：[PR #1（`feature/cf-del-compaction`）](https://github.com/nagisa-kunhah/kvrocks/pull/1) · **关联**：[apache/kvrocks#3567](https://github.com/apache/kvrocks/pull/3567)（[原提案](https://github.com/apache/kvrocks/pull/3567#issuecomment-5306198245)、[评审建议](https://github.com/apache/kvrocks/pull/3567#issuecomment-5313223777)）

### TL;DR
- **问题**：`CF.DEL` 已自动删除全零 RocksDB 页面，但 `metadata.n_filters` 从不回缩——只要尾层残留少量指纹，负向查询的读放大就会永久存在。
- **方案**：通过**有界原子微切片**将尾层指纹向旧层搬迁（Direct 优先 + 8 步有界 Kick-Out），在同锁确认尾层彻底清空后原子执行 `n_filters--`；同时补齐 `CF.DEL` 删空 O(1) 快路径与异步 `CF.COMPACT <key>` 命令。
- **零磁盘格式变更**：不在 `CuckooChainMetadata` 加持久化 GC/游标字段，每个已提交切片天然崩溃安全。
- **实测效果**：12 MiB 两层过滤器（删 78%）上，单次持锁 Max 从 **37.7–122.6 ms**（整轮）降至 **4.1–8.7 ms**（`P99 0.03–0.34 ms`）；有界 Kick-Out 把默认 `bucket_size=2` 下的 `0%` 缩层率提升到成功完成 `2->1` / `3->1`。

---

## 1. 问题背景

Kvrocks 的 `CuckooChain` 按子过滤器层 `F_0 .. F_{n-1}` 分页存储（Subkey 为 `[ns|key|ver|filter_idx(2B)|page_index(4B)]`）。虽然 `WriteBackDirtyPages` 已在写回时自动删除全零页，但**只要尾层 `F_{n-1}` 残留哪怕极少指纹，`n_filters` 就无法回缩**，导致所有负向 `CF.EXISTS` / `CF.MEXISTS` / `CF.ADDNX` / `CF.COUNT` / `CF.DEL` 持续多做尾层点查。

```mermaid
flowchart LR
  subgraph Before["大量 CF.DEL 之后"]
    direction TB
    B0["F0 (64K) - 负载 22%"] --> B1["F1 (128K) - 负载 18%"] --> B2["F2 (256K) - 负载 3%<br/>卡住 n_filters 无法回缩"]
  end
  subgraph After["微切片压缩之后"]
    direction TB
    A0["F0 (64K) - 负载 35%"] --> A1["F1 (128K) - 负载 24%"] -.-> A2["F2 已回收<br/>空页删光且 n_filters--"]
  end
  Before -- "微切片向下搬迁" --> After
```

---

## 2. 数学原理：为何向下搬迁严格保真

Kvrocks 保证每层桶数 $N_k$ 为 2 的幂且 `expansion` 为 `0` 或 2 的幂，因此对任意旧层 $0 \le i \lt n$ 恒有 **$N_i \le N_n$ 且 $N_i \mid N_n$**。

对于尾层 $F_n$ 中位于桶 $b_n$ 的任意非零指纹 `fp`（无论 $b_n$ 当初是主桶还是备选桶），其在目标层 $F_i$ 的候选桶为：

$$b_{1,i} = b_n \bmod N_i, \qquad b_{2,i} = \bigl(b_{1,i} \oplus (fp \times \text{0x5bd1e995})\bigr) \bmod N_i$$

由于按位异或与 2 的幂低位截断满足交换律，集合 $\lbrace b_{1,i}, b_{2,i} \rbrace$ 与用原始 64-bit 哈希直接算出的候选桶**按位完全一致**：

```text
示例：N_n = 16 (4 bit), N_i = 4 (2 bit), h1 = ...1011 (11), mix(fp) = ...0110 (6)
  源在主桶：  b_n = 1011₂ -> b1_i = 11₂ (3), b2_i = 11₂^10₂ = 01₂ (1)  => {3, 1}
  源在备选桶：b_n = 1101₂ -> b1_i = 01₂ (1), b2_i = 01₂^10₂ = 11₂ (3)  => {1, 3}（完全一致！）
```

**三条硬约束**：
1. **只能向下搬迁**（ $N_{\text{target}} \le N_{\text{source}}$ ）：小层丢失了高位哈希，严禁反向搬到大层。
2. **逐槽搬迁、不去重**：重复指纹 1:1 搬迁，保证 `CF.COUNT` 与逐次 `CF.DEL` 语义完全不变。
3. **单片原子提交**：目标写入与源槽清零（含全零页自动 `Delete`）在同一个 RocksDB `WriteBatch` 内提交。

---

## 3. 核心设计

### 3.1 微切片搬迁算法（`CuckooChain::CompactTailSlice`）

- **`CF.DEL` O(1) 删空快路径**：`size: 1 -> 0` 时在同批 `WriteBatch` 内直接把 `n_filters` 置回 `1`（保留 `num_deleted_items`、`version` 与 TTL）。
- **Source-Outer + Direct 优先 + 有界 Kick-Out**：逐槽扫描尾层，先在 `F_0 .. F_{n-2}` 尝试 Direct Insert；全部卡住时再对目标层做最多 `max_kick_steps = 8` 步有界踢出（失败或触上限完整回滚）；仍无法搬迁则 Fail-Fast 结束本轮并进入冷却。
- **软硬两层预算**：
  - *软让出提示*（`1024` 槽 / `4` 源页 / `1024` 探测 / `2 ms`）：协作式暂停点；允许第 1 个槽位突破软预算以保证前向推进。
  - *硬字节上限*（`256 KiB` 缓存页 / `64 KiB` 脏页 / `128 KiB` `WriteBatch`，显式计入 `use-rsid-psync=yes` 时 `Storage::writeToDB` 追加的 RSID `LogData`）：绝不突破；单槽超限直接返回 `kBudgetExceeded`，防止 OOM 或死循环重试。

```mermaid
flowchart LR
  S["按内存游标续扫<br/>(tail_idx, page, slot)"] --> D["Direct Insert<br/>探测 F_0 .. F_{n-2}"]
  D -- "命中空槽" --> M["1:1 搬迁并清零源槽"]
  D -- "全层无空位" --> K["有界 Kick-Out<br/>(<=8 步，支持回滚)"]
  K -- "成功落位" --> M
  K -- "失败" --> FF["回滚并 Fail-Fast<br/>(kNoProgress -> 冷却)"]
  M --> B{"触及软预算<br/>或硬字节上限？"}
  B -- "否（继续）" --> D
  B -- "是" --> Y["提交 WriteBatch<br/>推进游标并让出"]
  B -- "扫至尾层末尾" --> Shrink["两阶段安全缩层<br/>(见 3.2 节)"]
```

### 3.2 锁顺序、两阶段安全缩层与一致读视图

```mermaid
sequenceDiagram
  autonumber
  participant TR as Server::task_runner_
  participant Mgr as CuckooCompactionManager
  participant L as Server / Storage 锁层
  participant RDB as RocksDB

  TR->>Mgr: runSlice(weak_state, task_id, gen)
  Mgr->>L: ReadLockGuard -> WorkConcurrencyGuard
  Note over Mgr,L: 持锁后复核：gen 有效、!closing/loading/slave/dbsize、<br/>cluster slot 归属且不在 forbidden_slot_range_
  Mgr->>L: Key LockGuard(ns_key)
  Mgr->>RDB: 全新 Context + 校验 metadata (version, tail_idx)
  Mgr->>RDB: Write 1：提交脏目标/源页及全零页删除
  opt 扫完尾层且无阻断槽位
    Mgr->>RDB: RefreshLatestSnapshot() + 新 Iterator 前缀 Seek(tail_idx)
    alt 尾层前缀彻底为空
      Mgr->>RDB: Write 2：metadata.n_filters-- (若仍 >1 可继续连锁缩层)
    else 并发 CF.ADD 写回更早尾层页
      Note over Mgr: 安全放弃缩层 (kNoProgress)
    end
  end
  Mgr->>L: 逆序解锁 (key -> work -> db)
  opt kInProgress
    Mgr->>TR: 非阻塞 TryPublish(下一片) [队满 -> 回落 cron 重试]
  end
```

- **为何同锁内做两阶段写入？** 两片间隙中并发 `CF.ADD` 可能写回尾层游标之前的页。先提交 Write 1 删空本片尾页，**不释放三把锁**直接刷新快照并做一次前缀 `Seek(prefix(tail_idx))`，即可 100% 确认尾层为空后再提交 `n_filters--`（Write 2）。即使两笔写之间崩溃也完全一致，仅多留一层空尾待下次收回。
- **一致读快照（`txn-context-enabled=no`）**：不钉 snapshot 时，`CF.COUNT` / `CF.MEXISTS` / `CF.EXISTS` 可能在跨层搬迁间先读 `F_0` 再读 `F_1` 导致漏计。现已为两者钉住单次 RocksDB snapshot（保留 `MULTI/EXEC` 事务写叠加）。只读命令仍不拿 key 锁，但持有 `WorkConcurrencyGuard` 共享锁。
- **TTL 与复制兼容**：Write 1 / Write 2 均写入空参数 `WriteBatchLogData(kRedisCuckooFilter)`，规避带 TTL 时 `WriteBatchExtractor` 的 `ParseInt` 报错，同时完整兼容主从物理复制与 `raw-key-value` cluster slot 迁移。

### 3.3 后台调度器（`CuckooCompactionManager`）

- **自动触发与合并**：`CF.DEL` 后若 `!IsSlave() && n_filters > 1`，且满足 `size <= 0.95 * 旧层总槽位` 或刚删空一张尾层页即注册；采用 **500 ms 固定窗口合并**（待处理表上限 `4096` key），失败后进入 **5s..60s 指数冷却** + `>= 64` 次新增删除门槛（冷却 LRU 上限 `8192` 条）。
- **防自锁续片**：复用 `Server::task_runner_`（单 worker 有界队列），续片全程用非阻塞 **`TryPublish`**；队满时携游标放回 `pending` 由 `Server::cron()` 重试。
- **隔离失效**：`FLUSHDB` 仅失效当前 namespace，`FLUSHALL` / `REPLICAOF` / `Restore` / `Cluster::Reset` / `Stop` 全局递增 generation，**绝不清空共享 `task_runner_` 队列**。

---

## 4. 关键设计取舍

| 问题 | 决策 | 核心理由 |
|---|---|---|
| 是否在 `CuckooChainMetadata` 加持久化 GC/游标字段？ | **不加** | 每片原子 `WriteBatch` 已保证已提交进度崩溃安全；重启后重新扫描剩余持久化尾页即可，零格式迁移与恢复状态机。 |
| 纯 Direct 还是引入有界 Kick-Out？ | **Direct + 8 步 Kick-Out** | 默认 `bucket_size=2` 下纯 Direct 在 2 层 20–50% 负载缩层率为 `0%`（86,301 项仅卡 10 项）；8 步踢出仅多 20 次探测即实现 `2->1` / `3->1`。 |
| 是否改造前台 `CF.ADD` 绕开尾层？ | **v1 不改** | 避免与前台写热路径耦合；并发新写由锁内前缀 `Seek` 安全拦截，后续若热 key 成为痛点再独立评估。 |
| 独立线程还是复用 `Server::task_runner_`？ | **复用 + `TryPublish`** | 零额外常驻线程成本；best-effort 调度且彻底避免单 worker 队满自锁。 |

---

## 5. 命令与可观测性

- **`CF.COMPACT <key>`**（`write`，2 参数）：不存在返回 `ERR Not found`，类型错误返回 `WRONGTYPE`，`n_filters <= 1` 直接 `OK`；否则跳过防抖与冷却高优入队并**异步返回 `OK`**（表示已受理，非已完成）。
- **`CF.INFO`**：**保持不变**（严格 8 字段 RedisBloom 兼容）。
- **`INFO stats`**：新增 7 项计数 —— `cuckoo_compaction_shrunk`、`cuckoo_compaction_no_progress`、`cuckoo_compaction_cancelled`、`cuckoo_compaction_error`、`cuckoo_compaction_budget_exceeded`、`cuckoo_compaction_layers_shrunk`、`cuckoo_compaction_items_moved`。

---

## 6. 实测数据与客观边界

基于 `apache/kvrocks` `ca62fd99`（Release `-O3`、WAL 开启、3 轮交替复用同源 SST 快照）的原型核验数据，核心大表为 **`XL_2M_2L_78del`**（2 层、`12 MiB` 逻辑桶容量、`bucket_size=2`、删 `78%`、尾层约 `86,301` 项）：

```mermaid
xychart-beta
    title "XL_2M_2L_78del 单次持锁 Max 对比 (ms, 3轮最坏值)"
    x-axis ["warm:full", "warm:slice", "warm:kick8", "bc:full", "bc:slice", "bc:kick8", "cold:full", "cold:slice", "cold:kick8"]
    y-axis "Max Lock-Hold (ms)" 0 --> 130
    bar [39.51, 6.36, 6.53, 44.06, 6.98, 7.92, 122.64, 8.68, 7.19]
```

| 数据集与缓存 | 对比模式 | 终态 | 搬迁项数 | KeyHold P99 | 单次持锁 Max（3 轮） | 总耗时 |
|---|---|---|---:|---|---|---|
| `XL_2M_2L` (`warm`) | `full_pass` vs `sliced_nofailfast` | `2->2` vs `2->2` | 86,291（同量） | N/A vs `0.03–0.04 ms` | **37.7–39.5 ms** vs **4.2–6.4 ms** | 39 vs 111 ms |
| `XL_2M_2L` (`warm`) | `sliced_kick8` | **`shrunk (2->1)`** | 86,301 | `0.03–0.04 ms` | **4.1–6.5 ms** | 110–119 ms |
| `XL_2M_2L` (`cold_bc`) | `full_pass` vs `sliced_kick8` | `2->2` vs **`2->1`** | 86,291 vs 86,301 | N/A vs `0.04 ms` | **40.4–44.1 ms** vs **4.3–7.9 ms** | 43 vs 151 ms |
| `XL_2M_2L` (`fadvise`) | `full_pass` vs `sliced_nofailfast` | `2->2` vs `2->2` | 86,291（同量） | N/A vs `0.29–0.34 ms` | **102.6–122.6 ms** vs **5.1–8.7 ms** | 114 vs 360 ms |
| `XL_2M_2L` (`fadvise`) | `sliced_kick8` | **`shrunk (2->1)`** | 86,301 | `0.28–0.30 ms` | **5.2–7.2 ms** | 342–357 ms |
| `L_256K_3L` (`warm`) | `full_pass` vs `sliced_kick8` | `3->2` vs **`3->1`** | 124,200 vs 125,117 | N/A vs `0.08–0.10 ms` | **26.7–29.4 ms** vs **4.2–6.9 ms** | 40 vs 76 ms |

**客观边界**：
1. `fadvise` 运行在 WSL2（`mincore` 核验 guest SST 驻留页 `3115 -> 0`），不控制宿主机缓存，不等同于真实冷盘 I/O。
2. **单片短持锁 ≠ 绝对零尾延迟**：`fadvise` 下紧循环重抢锁的独占代理仍见 `34.8–68.5 ms` 等待；真实 Server warm-cache smoke（`45K` 存活、`3->2` 耗时 `91 ms`、`0` 错误）中也观测到一次未归因的约 `26 ms` 探针尖刺。
3. 持续高频并发 `CF.ADD`（同 key `5–20 ms` 间隔）会安全退化为 `no-progress`。

### 实现验证现状（[PR #1](https://github.com/nagisa-kunhah/kvrocks/pull/1)）
- **C++ 定向单测**（`*Server*:*Cluster*:*Cuckoo*:*BatchExtractor*:*TaskRunner*`）：**168/168 通过**（含 20 个新单测 + 独立 RSID WAL 边界回归）。
- **Go 集成测试**：`unit/type/bloom`（含 `txn=yes/no`、`MULTI/EXEC`、带 TTL 主从与 `READONLY`、带 TTL `raw-key-value` slot migration）、`unit/info`、`unit/command` 全部通过。
- **Lint**：`clang-format`、`git diff --check`、`gofmt`、`go vet`、`golangci-lint`（0 issues）通过（本机无 `clang-tidy` 未跑）。
