# 提案：Cuckoo Filter 后台微切片压缩方案（`CF.DEL` 自动压缩与 `CF.COMPACT`）

> **语言版本**：[English](./cuckoo-filter-compaction.md) | **简体中文**
>
> **当前状态**：已在 [PR #1（`feature/cf-del-compaction`）](https://github.com/nagisa-kunhah/kvrocks/pull/1) 完成正式实现并待 Review（基线：`apache/kvrocks` `unstable` @ `ca62fd99`）
>
> **关联上下文**：[apache/kvrocks#3567](https://github.com/apache/kvrocks/pull/3567)（`CF.DEL`）、[原始提案留言](https://github.com/apache/kvrocks/pull/3567#issuecomment-5306198245)、[社区评审意见](https://github.com/apache/kvrocks/pull/3567#issuecomment-5313223777)

---

## 目录

1. [背景与问题定义](#1-背景与问题定义)
2. [设计目标与非目标](#2-设计目标与非目标)
3. [数学原理：为何高编号层向低编号层搬迁严格保真](#3-数学原理为何高编号层向低编号层搬迁严格保真)
4. [整体架构](#4-整体架构)
5. [核心算法：微切片搬迁与有界 Kick-Out](#5-核心算法微切片搬迁与有界-kick-out)
6. [并发控制、锁顺序与两阶段安全缩层](#6-并发控制锁顺序与两阶段安全缩层)
7. [跨层搬迁期间的读视图一致性](#7-跨层搬迁期间的读视图一致性)
8. [调度状态机、生命周期与容错](#8-调度状态机生命周期与容错)
9. [命令接口、兼容性与可观测性](#9-命令接口兼容性与可观测性)
10. [实测数据与客观边界说明](#10-实测数据与客观边界说明)
11. [实现文件索引与验证矩阵](#11-实现文件索引与验证矩阵)
12. [后续演进方向与权衡](#12-后续演进方向与权衡)

---

## 1. 背景与问题定义

Kvrocks 的可扩展 Cuckoo Filter（`CuckooChain`）由多层子过滤器 `F_0, F_1, ..., F_{n-1}` 组成，底层按页持久化在 RocksDB 子键中，元数据保存在 `CuckooChainMetadata`（包含 `n_filters`、`size`、`num_deleted_items`、`base_capacity`、`bucket_size`、`expansion`、`page_size` 等字段）。

[PR #3567](https://github.com/apache/kvrocks/pull/3567) 引入 `CF.DEL` 后，`CuckooPageCache::WriteBackDirtyPages` 已经会在写回时**自动删除全零页面**，因此“空页占盘”问题已经解决。但在大量删除之后，仍然存在两个核心痛点：

1. **读放大无法消除**：只要 `metadata.n_filters` 不回缩，负向 `CF.EXISTS`、`CF.MEXISTS`、`CF.ADDNX`、`CF.COUNT`、`CF.DEL` 仍然必须逐层探测到尾部 `F_{n-1}`（每层最多 2 次 RocksDB 点查），即便尾部已经非常稀疏甚至全空。
2. **稀疏尾层长期卡住无法回缩**：只要尾部 `F_{n-1}` 还残留少量存活指纹，`n_filters` 就永远无法下降，查询最坏延迟长期居高不下。

```mermaid
flowchart LR
  subgraph Before["大量 CF.DEL 之后（无压缩）"]
    direction TB
    M1["Metadata: n_filters = 3, size = 45,000"]
    F0a["F0 (容量 64K) - 负载 22%<br/>存在大量空槽位"]
    F1a["F1 (容量 128K) - 负载 18%<br/>存在大量空槽位"]
    F2a["F2 (容量 256K) - 负载 3%<br/>稀疏尾层卡住缩层！"]
    M1 --> F0a --> F1a --> F2a
  end

  subgraph After["微切片后台压缩之后"]
    direction TB
    M2["Metadata: n_filters = 2 (或 1), size = 45,000"]
    F0b["F0 (容量 64K) - 负载 35%<br/>承接下移指纹"]
    F1b["F1 (容量 128K) - 负载 24%<br/>承接下移指纹"]
    F2b["F2 已回收<br/>尾层页全部 Delete 且 n_filters--"]
    M2 --> F0b --> F1b -.-> F2b
  end

  Before -- "按有界原子微切片<br/>将尾层槽位向低层搬迁" --> After
```

### 为什么需要改进最初的“整轮持锁（Full-Pass）”方案？

对比 Kvrocks 现有存储与并发架构，并结合 PR #3567 评审中提出的三个核心问题，原整轮持锁方案存在以下五处需要重构的关键点：

| 原整轮方案的不足 | 在 Kvrocks 架构下的实际影响 | 本提案的解决方案 |
|---|---|---|
| 单次持锁跑完整轮 `F_n -> F_i` | 在数 MB～十余 MB 的过滤器上持锁可达数十到上百毫秒，阻塞同锁条带写请求以及 `MULTI/EXEC`、`FLUSHDB`、slot 切换等独占操作 | **微切片（Micro-Sliced）压缩** + 软硬两层预算 + 内存态游标（**零磁盘格式变更**） |
| Target-Outer 循环（先扫 `F_n -> F_0`，再扫 `F_n -> F_1`） | 重复扫描并重复改写尾层源页，放大读写开销 | 改为 **Source-Outer**：每个非零源槽位单趟依次尝试 `F_0 .. F_{n-2}` |
| 仅做纯 Direct Insert | 在 Kvrocks 默认 `bucket_size = 2` 下，哪怕 86,301 项里只卡住 10 项就会导致缩层完全失败（2 层测试缩层率 `0%`） | **先 Direct、再有界 Kick-Out（默认 8 步）**，失败或触预算完整回滚 |
| 缺少服务端并发守卫与阻塞式 `Publish` 隐患 | `Storage::is_txn_mode_` 依赖 `WorkConcurrencyGuard` 保护；在单 worker 的 `Server::task_runner_` 回调里调用阻塞 `Publish`，队满时会自我死锁 | 严格锁顺序 + 锁后状态复核 + 非阻塞 **`TryPublish`**（队满交 `cron` 重试） |
| 跨层搬迁期间的读视图与 TTL WAL 兼容问题 | 默认 `txn-context-enabled=no` 下，`CF.COUNT`/`CF.MEXISTS` 不钉 snapshot 会产生瞬态漏计/重计；带 TTL 的 key 写入非数字命令参数会导致 `WriteBatchExtractor` 报错 | `CF.COUNT`/`CF.MEXISTS`（含 `CF.EXISTS`）钉单次 RocksDB snapshot；压缩写批次使用空参数 `WriteBatchLogData(kRedisCuckooFilter)` |

---

## 2. 设计目标与非目标

### 核心目标
- **零磁盘格式变更**：完全不改 `CuckooChainMetadata` 编码结构（不新增持久化 GC/游标字段），天然兼容存量数据与滚动升级。
- **语义 100% 等价**：绝不引入漏报（False Negative）；重复元素的 `CF.COUNT`、逐次 `CF.DEL` 次数、`metadata.size`、`metadata.num_deleted_items`、`version` 与 TTL 在任意已提交时刻均严格不变。
- **有界单片开销与内存防线**：严格区分软让出预算与硬字节上限（包含 `use-rsid-psync=yes` 时 `Storage::writeToDB` 追加的 RSID `LogData` 开销）。
- **无持久化状态机的崩溃安全**：每个切片通过单个原子 `WriteBatch` 提交，任意时刻崩溃重启后数据均完全一致，无需崩溃恢复清理流程。
- **完整的服务端生态适配**：正确兼容 `MULTI/EXEC`、`FLUSHDB`（按 namespace 隔离）、`FLUSHALL`、`REPLICAOF`、`Restore`、Cluster slot 迁移（`forbidden_slot_range_`）以及带 TTL 的主从复制。
- **显式控制与可观测性**：提供异步命令 `CF.COMPACT <key>` 与 `INFO stats` 诊断计数，同时保持 `CF.INFO` 与 RedisBloom 8 字段格式严格兼容。

### 明确的非目标
- **不侵入前台 `CF.ADD` / `CF.INSERT` 热路径**：不在本方案中引入内存态 `draining_keys_` 来改写前台插入路由；如果同一个热 key 持续遭受高频并发写入，本轮压缩通过锁内前缀 `Seek` 复核安全放弃缩层（`no-progress`），以正确性为先。
- **不宣称前台尾延迟“绝对有硬上限”**：微切片能把单次连续持锁大幅压低，但 RocksDB 底层磁盘/write stall 或高争用下的锁公平性仍可能造成尖刺（详见[第 10 节](#10-实测数据与客观边界说明)的客观实测说明）。

---

## 3. 数学原理：为何高编号层向低编号层搬迁严格保真

一个常见疑问是：*Cuckoo Filter 里只存了 8-bit 指纹（`fp`），并没有保存原始元素和 64-bit 哈希，凭什么能把尾部子过滤器 `F_n` 里的指纹精准搬到旧层 `F_i`（`i < n`）而不影响后续查询？*

### 2 的幂次整除不变量

在 Kvrocks 的实现中：
- `CuckooFilterHelper::CalculateRequiredBuckets` 保证每一层子过滤器的桶数 $N_k$ 都是 **2 的幂**：$N_k = 2^{p_k}$。
- `NormalizeExpansion` 保证 `expansion` 为 `0` 或 2 的幂（$1, 2, 4, \dots$），因此对任意低编号目标层 $0 \le i < n$ 恒满足：

$$N_i \le N_n \quad \text{且} \quad N_i \mid N_n$$

假设原始元素拥有 64-bit 哈希 $H$ 与非零 8-bit 指纹 $fp$，当前停留在尾层 $F_n$ 的第 $b_n \in [0, N_n)$ 号桶中。无论 $b_n$ 当初是主桶 $h_1(H) \bmod N_n$，还是经过踢出后落入的备选桶 $(h_1(H) \oplus \text{mix}(fp)) \bmod N_n$（其中 $\text{mix}(fp) = fp \times \text{0x5bd1e995}$）：

1. 在目标层 $F_i$ 中构造两个候选桶：
   $$b_{1,i} = b_n \bmod N_i$$
   $$b_{2,i} = \bigl(b_{1,i} \oplus \text{mix}(fp)\bigr) \bmod N_i$$
2. 因为 $N_i \mid N_n$（等价于保留低 $p_i$ 位掩码），而按位异或（XOR）与低位截断满足交换律：
   - 若 $b_n$ 原为主桶，则 $b_{1,i} = h_1 \bmod N_i$，$b_{2,i} = (h_1 \oplus \text{mix}(fp)) \bmod N_i$；
   - 若 $b_n$ 原为备选桶，则 $b_{1,i} = (h_1 \oplus \text{mix}(fp)) \bmod N_i$，$b_{2,i} = h_1 \bmod N_i$。

**两种情况下，无序候选桶集合 $\{b_{1,i}, b_{2,i}\}$ 与用原始元素直接在 $F_i$ 中算出的候选桶集合按位完全一致**（仅主/备次序可能互换）。

```text
位级示例：设尾层 F_n 桶数 N_n = 16（4 bit），目标层 F_i 桶数 N_i = 4（2 bit）
原始哈希低位：  h1 = ...1011 (11)
指纹混淆值：    m  = ...0110 (6)   =>  h1 ^ m = ...1101 (13)

情况 A：指纹当前位于主桶 b_n = 11 (1011₂)
  b1_i = 1011₂ mod 4 = 11₂ (3)
  b2_i = (11₂ ^ 10₂) mod 4 = 01₂ (1)      ==> F_i 候选桶集合：{3, 1}

情况 B：指纹经踢出后位于备选桶 b_n = 13 (1101₂)
  b1_i = 1101₂ mod 4 = 01₂ (1)
  b2_i = (01₂ ^ 10₂) mod 4 = 11₂ (3)      ==> F_i 候选桶集合：{1, 3}  （完全一致！）
```

### 由此推出的三条硬性约束

```mermaid
flowchart TB
  Rule1["约束 1：仅允许向下搬迁 (N_target <= N_source)<br/>小桶数层已丢失高位哈希信息，绝不可反向搬迁到更大层"]
  Rule2["约束 2：逐槽搬迁、严禁去重<br/>即使目标层已有相同 fp，也必须按 1:1 槽位搬迁，<br/>严格保持 CF.COUNT 计数与逐次 CF.DEL 次数不变"]
  Rule3["约束 3：单片原子 WriteBatch<br/>目标页写入与源槽位清零（全零页自动 Delete）<br/>必须在同一个 RocksDB WriteBatch 内原子提交"]
  Rule1 --> Rule2 --> Rule3
```

---

## 4. 整体架构

后台压缩清晰划分为三层，保持通用 `TaskRunner` 的纯执行器职责，不掺杂业务去重逻辑：

```mermaid
flowchart TB
  subgraph Foreground["前台命令路径"]
    CFDel["CF.DEL<br/>1) O(1) 删空快路径 (size 1->0 => n_filters=1)<br/>2) 上报 CuckooDeleteResult 触发自动调度"]
    CFCompact["CF.COMPACT key<br/>跳过防抖与冷却<br/>高优先级异步入队"]
    CFRead["CF.COUNT / CF.MEXISTS / CF.EXISTS<br/>txn=no 下钉住单次 RocksDB snapshot<br/>保留 MULTI/EXEC 事务写叠加"]
    InfoCmd["INFO stats<br/>暴露 7 项 cuckoo_compaction_* 指标<br/>(CF.INFO 保持 8 字段兼容)"]
  end

  subgraph Manager["CuckooCompactionManager（内存态调度协调器）"]
    Pending["有界待处理表 (<= 4096 keys)<br/>固定窗口合并 (500 ms)"]
    Cooldown["失败冷却 LRU (<= 8192 条)<br/>指数退避 5s..60s + 新增 >=64 次删除门槛"]
    GenGuard["代次与命名空间失效守卫<br/>全局 gen (FLUSHALL/REPLICAOF/Restore/Stop)<br/>按 NS 隔离 gen (FLUSHDB)"]
    Cron["Server::cron() 周期驱动<br/>派发到期任务 & 重试队满任务"]
  end

  subgraph Executor["复用 Server::task_runner_"]
    TR["非阻塞 TryPublish()<br/>(严禁在单 worker 回调中阻塞 Publish)"]
  end

  subgraph Engine["存储压缩引擎 (CuckooChain::CompactTailSlice)"]
    Locks["严格锁顺序：<br/>ReadLockGuard -> WorkConcurrencyGuard<br/>-> 锁后状态复核 -> Key LockGuard"]
    Slice["Source-Outer 微切片<br/>Direct 优先 + 有界 Kick-Out (8 步)<br/>软硬两层预算 + RSID WriteBatch 字节上限"]
    TwoPhase["两阶段安全缩层<br/>Write 1: 脏页写回/空页删除<br/>同锁 RefreshSnapshot + 前缀 Seek 判空<br/>Write 2: n_filters-- (空参数 LogData)"]
    RDB[("RocksDB<br/>原子 WriteBatch")]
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
  TwoPhase -- "还有剩余切片？TryPublish()" --> TR
  TR -. "队列已满 -> 携游标回落 pending" .-> Pending
  Manager --> InfoCmd
```

### 磁盘键布局（与 `unstable` 100% 保持一致，零格式变更）

```text
Metadata CF:  [ns | user_key] ──► CuckooChainMetadata（27B + expire/version）
                                    n_filters, size, num_deleted_items,
                                    base_capacity, bucket_size, expansion, page_size

Subkey CF:    [ns | user_key | version | filter_idx (2B) | page_index (4B)] ──► 页面字节（默认 2 KiB）
              ├─ filter_idx = 0:    page 0, page 1, ...        (N_0 桶)
              ├─ filter_idx = 1:    page 0, page 1, ...        (N_1 = N_0 * exp 桶)
              └─ filter_idx = n-1:  [仅保留非空页]               (尾层前缀，单次 Seek 即可判空！)
```

由于 Subkey 按 `(version, filter_idx, page_index)` 字典序连续排列，扫描尾层只需连续前缀扫描 `[page_key(tail_idx, next_page), next_prefix(tail_idx))`，验证尾层是否彻底清空也仅需一次前缀 `Seek(prefix(tail_idx))`。

### 为什么不在 `CuckooChainMetadata` 里新增持久化 GC 字段？

直接回应社区评审意见（[PR #3567 comment #5313223777](https://github.com/apache/kvrocks/pull/3567#issuecomment-5313223777) 第 2 点）：

- **缩短持锁并不依赖持久化 GC 字段**：每个微切片都通过单个原子 `WriteBatch` 将搬迁结果与清空的源页落盘，**所有已提交的进度天然崩溃安全**。
- 内存游标 `(expected_version, tail_filter_idx, next_page_index, next_slot_offset)` 只是避免重扫已清空页的运行期加速状态。
- 如果进程在压缩中途崩溃或重启，不需要任何持久化状态机清理逻辑：之前清空的页已经从 RocksDB 删除，重启后由后续 `CF.DEL` 或 `CF.COMPACT` 重新触发，直接从当前剩余持久化页继续扫描即可。

---

## 5. 核心算法：微切片搬迁与有界 Kick-Out

### 5.1 `CF.DEL` 的 O(1) 删空快路径

当某次 `CF.DEL` 刚好把 `metadata.size` 从 `1` 减到 `0` 且 `metadata.n_filters > 1` 时：
- `WriteBackDirtyPages` 已在同批删除了最后一张非空页（所有层此时均无残留页）；
- `CuckooChain::Delete` 直接在本次 `CF.DEL` 的同一个 `WriteBatch` 内把 `metadata.n_filters` 置回 `1`（严格保留 `num_deleted_items`、`version` 与 `expire`），以 $O(1)$ 零额外开销完成回收。

### 5.2 软硬两层预算（区分“让出时机”与“内存/批量硬防线”）

仅仅限制“每片扫描的源页数”**无法防 OOM**：默认单张 2 KiB 源页最多装 2,048 个 1 字节指纹，每个指纹都可能脏掉一张不同的目标页（1 张源页最坏可脏掉约 4 MiB 目标页）。因此 `CuckooCompactionBudget` 严格划分两层预算：

| 预算层级 | 参数名 | 默认值 | 含义与约束 |
|---|---|---|---|
| **软让出预算** | `max_slots_per_slice` | `1024` | 达到处理槽位数后暂停本片（在硬上限允许前提下保底至少推进 1 个槽位） |
| **软让出预算** | `max_source_pages_per_slice` | `4` | 达到扫描源页数后暂停本片 |
| **软让出预算** | `max_target_probes_per_slice` | `1024` | 达到目标桶探测次数后暂停本片 |
| **软让出预算** | `soft_time_budget_us` | `2000`（2 ms） | 协作式墙钟让出提示（**非硬时延承诺**，单次底层 RocksDB I/O 可能超过该值） |
| **硬字节上限** | `max_cached_bytes` | `256 KiB` | 加载页面**之前**校验（统计页条目 key+value 字节）；超限前先尝试 `DiscardCleanPages()` 释放干净页 |
| **硬字节上限** | `max_dirty_bytes` | `64 KiB` | 修改页面**之前**校验，绝不主动突破 |
| **硬字节上限** | `max_write_batch_bytes` | `128 KiB` | 提交 `WriteBatch` **之前**校验，并显式计入 `use-rsid-psync=yes` 时 `Storage::writeToDB` 追加的 RSID `LogData` 字节 |
| **搬迁策略** | `max_kick_steps` | `8` | 单个目标子过滤器内有界踢出最大步数（`0` 表示退化为纯 Direct Insert） |
| **搬迁策略** | `fail_fast` | `true` | 一旦遇到无法搬迁到任何旧层的槽位，立即终止本轮避免无意义扫描 |

> **单槽 OOM 防护**：单槽前向保底**只允许突破软预算，绝不允许突破硬上限**。若某个极端配置（例如异常巨大的自定义 `page_size`）导致单个槽位的工作集就超过硬上限，本轮立即返回 `kBudgetExceeded`，不推进游标、不死循环重排。

### 5.3 Source-Outer 搬迁与有界 Kick-Out 流程图

```mermaid
flowchart TD
  Start["按游标启动切片<br/>(tail_idx, next_page_index, next_slot_offset)"] --> Seek["尾层前缀 Seek<br/>[page_key(tail_idx, next_page), next_prefix(tail_idx))"]
  Seek --> HasPage{"还有未扫尾层页？"}
  HasPage -- "否（扫至尾层末尾）" --> TwoPhase["进入两阶段安全缩层<br/>(Write 1 -> RefreshSnapshot -> 前缀 Seek -> Write 2)"]
  HasPage -- "是" --> NextSlot["读取源页下一个非零槽位 (bucket_n, fp)"]
  NextSlot --> BudgetCheck{"达到软预算 (已处理>=1槽)<br/>或下一步将超硬字节上限？"}
  BudgetCheck -- "第 1 个槽位即超硬上限" --> BudgetErr["立即中止本轮：kBudgetExceeded"]
  BudgetCheck -- "是（已有推进）" --> CommitPause["提交本片脏页 (Write 1)<br/>推进游标并让出执行权"]
  BudgetCheck -- "否" --> DirectLoop["阶段 A：Direct Insert<br/>依次探测目标层 t = 0 .. tail_idx - 1<br/>检查候选桶 {b1_t, b2_t} 是否有空槽"]
  DirectLoop --> DirectOK{"找到空槽？"}
  DirectOK -- "是" --> CommitSlot["写入目标槽位并清零源槽位<br/>(1:1 逐槽搬迁，不去重)"]
  DirectOK -- "否" --> KickEnabled{"max_kick_steps > 0 ?"}
  KickEnabled -- "否" --> FailFast{"fail_fast ?"}
  KickEnabled -- "是" --> KickLoop["阶段 B：有界 Kick-Out<br/>依次尝试目标层 t = 0 .. tail_idx - 1<br/>在层 t 内最多踢出 8 步，记录回滚日志"]
  KickLoop --> KickOK{"在硬字节上限内落入空槽？"}
  KickOK -- "是" --> CommitSlot
  KickOK -- "否" --> Rollback["完整回滚该槽位产生的全部目标页试探修改<br/>(零副作用)"]
  Rollback --> FailFast
  FailFast -- "是" --> CommitStop["提交本片前序已搬迁槽位<br/>结束本轮：kNoProgress (若前层已缩则 kShrunk)"]
  FailFast -- "否" --> NextSlot
  CommitSlot --> NextSlot
```

为什么采用 **全旧层先 Direct、再有界 Kick-Out**？
- 先在 `F_0 .. F_{n-2}` 尝试 Direct Insert 可以最大限度减少脏页数量和探测次数；
- 只有所有旧层在 `{b1_t, b2_t}` 上均无直接空位时，才尝试单层内有界 Kick-Out（默认 8 步，仅在层 `t` 内部用 `GetAltBucketIndex(cur_bucket, evicted_fp, N_t)` 跳转）；
- 踢出链每一步都会记录轻量级回滚项，一旦失败或触碰硬字节上限立即全量回滚，保证页面状态完全干净。

---

## 6. 并发控制、锁顺序与两阶段安全缩层

在 Kvrocks 中，`Storage::is_txn_mode_` 是 Storage 级全局状态，由 `Server::WorkExclusivityGuard()` 保护（`MULTI/EXEC`、`FLUSHDB`、`FLUSHALL`、slot 切换等独占操作持有它）。后台压缩必须严格遵循与前台命令一致的锁层次，避免死锁或破坏事务 `WriteBatch`。

```mermaid
sequenceDiagram
  autonumber
  participant TR as Server::task_runner_
  participant Mgr as CuckooCompactionManager
  participant Srv as Server / Storage 锁层
  participant CC as CuckooChain::CompactTailSlice
  participant RDB as RocksDB

  TR->>Mgr: runSlice(weak_state, task_id, global_gen, ns_gen)
  Mgr->>Srv: 1. ReadLockGuard() [DB 读锁]
  Mgr->>Srv: 2. WorkConcurrencyGuard() [共享工作锁]
  Note over Mgr,Srv: 取得上述两把锁之后再复核：<br/>- generation 仍有效且未 Stop<br/>- !IsClosing && !IsLoading && !IsSlave && !ReachedDBSizeLimit<br/>- Cluster：slot 仍归属本节点且不在 forbidden_slot_range_
  Mgr->>Srv: 3. LockGuard(LockManager, ns_key) [key 条带锁]
  Mgr->>CC: CompactTailSlice(全新 Context, user_key, &cursor, budget)
  CC->>RDB: 全新 snapshot 读取并校验 CuckooChainMetadata<br/>(检查 version == expected_version 且 n_filters - 1 == tail_idx)
  CC->>RDB: 扫描尾层切片并搬迁槽位 (Direct + 有界 Kick-Out)
  CC->>RDB: Write 1：原子提交脏页写入与全零源页删除<br/>[空参数 WriteBatchLogData(kRedisCuckooFilter)]
  alt 扫完尾层末尾且未遇阻断槽位
    CC->>RDB: ctx.RefreshLatestSnapshot() (保持三把锁不释放！)
    CC->>RDB: 基于新 snapshot 构造全新 Iterator 执行前缀 Seek(tail_idx) + 查 iter->status()
    alt 尾层前缀下确认无任何持久化页
      CC->>RDB: Write 2：原子提交 metadata.n_filters--<br/>[空参数 WriteBatchLogData(kRedisCuckooFilter)]
      Note over CC: 若新 n_filters > 1，重置游标到新尾层<br/>支持多层连续回缩！
    else 两片间并发 CF.ADD 写回了更早的尾层页
      Note over CC: 安全放弃缩层 -> 返回 kNoProgress
    end
  end
  CC-->>Mgr: 返回 CuckooCompactionSliceResult
  Mgr->>Srv: 按逆序解锁：key_guard -> work_guard -> db_guard
  opt outcome == kInProgress
    Mgr->>TR: 非阻塞 TryPublish(下一片)
    Note over Mgr,TR: 若队满 -> 携带游标放回 pending<br/>交由 Server::cron() 重试（杜绝死锁）
  end
```

### 关键并发安全不变量

1. **绝不跨片保留迭代器、Snapshot 或 PageCache**：每个切片都在锁内构造全新的 `engine::Context` 与局部 `CuckooPageCache`，解锁前全部析构。
2. **每片重新校验 Metadata 与 `version`**：若两片之间 key 被删除、TTL 过期、`DEL` 后重建（`version` 变化）或发生扩容（`n_filters` 变化），当前轮次立刻以 `kCancelled` 退出。
3. **为什么必须采用两阶段缩层（Write 1 → 同锁刷新快照 + 前缀 `Seek` → Write 2）**：
   - 两片间隙中，前台并发 `CF.ADD` 可能把新元素写入了尾层游标之前的某个页；
   - 先落盘删除本片清空的尾层页（Write 1），再在**不释放锁**的前提下刷新快照并做一次前缀 `Seek(prefix(tail_idx))`，即可 100% 证明整个尾层已无任何残留页，随后再提交 `n_filters--`（Write 2）；
   - 即便在 Write 1 与 Write 2 之间发生进程崩溃，数据库也完全一致，仅仅是保留了一层已清空的尾层，后续任意一次压缩做一次 `Seek` + Write 2 即可收回。

---

## 7. 跨层搬迁期间的读视图一致性

微切片每次提交会把一个指纹从 `F_n` 原子搬到 `F_i`（`i < n`）。在默认 `txn-context-enabled=no` 模式下，如果 `CF.COUNT`、`CF.MEXISTS` 或 `CF.EXISTS` 读取各子过滤器时不钉住同一个 RocksDB snapshot，就可能发生如下交错：

```text
不钉 Snapshot 时的竞态（txn-context-enabled=no）：
  t0: CF.COUNT 读 F_0 -> 尚未搬入，看到 0 个 fp
  t1: 后台切片提交 WriteBatch：将 fp 从 F_1 原子搬迁到 F_0
  t2: CF.COUNT 读 F_1 -> 已被清零，看到 0 个 fp   （瞬态漏报 / 计数偏小！）

钉住单次 Snapshot 后（PR #1 已实现）：
  t0: CF.COUNT / CF.MEXISTS 钉住单次 RocksDB snapshot S（事务模式仍走事务写叠加）
  t0: 在 S 上读 F_0 -> 看到 0 个 fp
  t1: 后台切片提交 WriteBatch（新 sequence number > S）
  t2: 在 S 上读 F_1 -> 看到 1 个 fp               （精确计数 = 1！）
```

- 在 `txn-context-enabled=no` 且当前 `ctx` 未持有 snapshot 时，`CuckooChain::Count` 与 `CuckooChain::MExists`（`Exists` 复用其路径）会在本次多子层读取期间钉住同一个 RocksDB snapshot。
- 在 `MULTI/EXEC` 事务上下文中，继续保留未提交事务 `WriteBatch` 的可见性叠加。
- 锁影响说明：只读 `CF.EXISTS` / `CF.MEXISTS` / `CF.COUNT` **不获取 key `LockGuard`**，不会被压缩的 key 锁直接阻塞；但它们仍持有 `WorkConcurrencyGuard` 共享锁，当有 `WorkExclusivityGuard` 独占操作在排队或执行时仍可能产生间接等待。

---

## 8. 调度状态机、生命周期与容错

`CuckooCompactionManager` 统一托管防抖、冷却、代次失效与续片重试：

```mermaid
stateDiagram-v2
  [*] --> Idle
  Idle --> Pending: CF.DEL 触发条件满足\n(size <= 0.95 * 旧层总槽位 OR 删空尾层页)\n固定窗口 due_time = now + 500ms
  Idle --> Pending: CF.COMPACT key\n(high_priority=true, due_time=now,\n跳过防抖与冷却)

  Pending --> Pending: 窗口内重复 CF.DEL\n(合并入同一条目，不无限推迟 due_time)
  Pending --> Active: Server cron 选中到期 key\n且 TryPublish 成功

  Active --> Active: 本片返回 kInProgress\n且 TryPublish(下一片) 成功
  Active --> Pending: TryPublish 队满\n(保存 resume_cursor，由 cron 重试)
  Active --> Cooldown: kNoProgress / kError / kBudgetExceeded\n(退避 5s..60s + 新增 >=64 次删除门槛)
  Active --> Idle: kShrunk / kCancelled\n(缩层成功则清除冷却记录)
  Active --> Pending: 运行中收到手动重触发\n(本轮结束后立即接续新一轮)

  Pending --> Idle: InvalidateNamespace (FLUSHDB)\n或 InvalidateAll (FLUSHALL/REPLICAOF/Restore/Stop)
  Active --> Idle: 切片入口检测到 generation 失效\n(仅按匹配的 task_id 与 gen 清理)
  Cooldown --> Pending: 冷却到期且新增 >=64 次删除\n或 CF.COMPACT 手动绕过
```

### 关键调度与内存安全机制

| 机制 | 实现细节 |
|---|---|
| **固定窗口合并** | 首次触发记下 `due_time = now + 500ms`，窗口内重复 `CF.DEL` 只做合并而不反复顺延，避免持续删除流饿死压缩。 |
| **有界内存数据结构** | `pending` 上限 `4096` 个 key；`cooldowns` 上限 `8192` 条，通过侵入式 `std::list` LRU 与 `unordered_map` 保持 1:1 同步清理；完成 token 缓存上限 `1024`（普通 `CF.COMPACT` 命令传 `out_token == nullptr`，**零额外 token 内存分配**）。 |
| **失败冷却退避** | 失败或无法推进时记录 `{last_deleted_items, cooldown_until_ms, consecutive_failures}`，按指数退避（`5s` → `10s` → ... → `60s`）并叠加 `>= 64` 次新增删除门槛，避免无效空转。 |
| **非阻塞续片投递** | 复用 `Server::task_runner_`（单 worker 有界队列），续片全程使用非阻塞 `TryPublish`；队满时把当前游标回存 `pending` 由 `Server::cron()` 后续拉起，彻底消除单 worker 自我死锁。 |
| **隔离失效与回调安全** | `FLUSHDB` 仅递增对应 namespace 的 `ns_generation`；`FLUSHALL`、`REPLICAOF`、`PrepareRestoreDB`、`Cluster::Reset`、`Server::Stop` 递增 `global_generation`，**绝不清空共享的 `task_runner_` 队列**（不误伤 `BGSAVE`/`COMPACT`/`DBSIZE SCAN`）。回调持有 `std::weak_ptr<State>`，清理状态时严格核对 `(task_id, global_gen, ns_gen)`。 |

---

## 9. 命令接口、兼容性与可观测性

### 新增命令：`CF.COMPACT`
- **语法**：`CF.COMPACT key`
- **属性**：参数数 `2`、标志 `"write"`、key 位置 `1 1 1`（自动复用只读/从库 `READONLY` 拒绝、ACL 写权限、Cluster slot 路由与迁移禁写、`max-db-size` 检查）。
- **语义**：
  - key 不存在 → 返回 `ERR Not found`（与 `CF.INFO` 一致）；
  - key 类型不匹配 → 返回 `WRONGTYPE Operation against a key holding the wrong kind of value`；
  - `n_filters <= 1` → 直接返回 `OK`（no-op）；
  - `n_filters > 1` → 跳过防抖与冷却，以高优先级入队后台压缩并**异步返回 `OK`**（`OK` 表示已受理，不代表已完成）。

### `CF.INFO` 与 `INFO stats`
- **`CF.INFO` 严格保持 8 字段不变**，100% 兼容 RedisBloom 客户端解析。
- **`INFO stats` 新增 7 项聚合诊断指标**：
  1. `cuckoo_compaction_shrunk`
  2. `cuckoo_compaction_no_progress`
  3. `cuckoo_compaction_cancelled`
  4. `cuckoo_compaction_error`
  5. `cuckoo_compaction_budget_exceeded`
  6. `cuckoo_compaction_layers_shrunk`
  7. `cuckoo_compaction_items_moved`

### WAL、TTL 复制与 Cluster 迁移兼容性
- 前台 `CF.ADD`/`CF.DEL` 会在 `WriteBatchLogData` 中附带命令名；但当 key 带有 TTL 时，`WriteBatchExtractor::PutCF` 解析非空参数会尝试按整数解析而报错，且后台压缩并非用户 `CF.DEL`。
- 因此压缩的两个写阶段统一使用**空参数 `WriteBatchLogData(kRedisCuckooFilter)`**。
- 已通过 Go 集成测试覆盖**带 TTL 的主从物理复制（及从库 `READONLY` 拒绝）**与**带 TTL 的 `raw-key-value` cluster slot migration**。
- 当开启 `use-rsid-psync=yes` 时，`Storage::writeToDB` 会额外追加 RSID `LogData`；硬上限 `max_write_batch_bytes` 已把这部分额外字节计入预算，确保 Write 1 和 Write 2 均不会越界。

---

## 10. 实测数据与客观边界说明

在正式实现前，我们在未改动 `kvrocks/src/` 的本机原型上开展了严格对照探索性评测（每组 3 轮交替顺序，采集 `273,411` 条 Suite 1 锁段样本与 `31,590` 条 Suite 2 争用样本，并经原始 CSV 独立复算核验），基线为 `apache/kvrocks` `ca62fd99`（Release `-O3`，开启 WAL，同组复用完全一致的克隆 SST 快照）。

### 10.1 单次持锁 Max 耗时对比：整轮 vs. 微切片（`XL_2M_2L_78del`）

数据集：`XL_2M_2L_78del` —— 2 层、`12 MiB` 逻辑桶总容量（`base_cap = 2,097,152`、`bucket_size = 2`、`expansion = 2`），已删除 `78%`，存活 `438,846` 项（其中尾层 `F_1` 约 `86,301` 项）。

```mermaid
xychart-beta
    title "XL_2M_2L_78del 单次持锁 Max 耗时对比 (ms, 3轮最坏值)"
    x-axis ["warm:full", "warm:slice", "warm:kick8", "bc:full", "bc:slice", "bc:kick8", "cold:full", "cold:slice", "cold:kick8"]
    y-axis "Max Lock-Hold (ms)" 0 --> 130
    bar [39.51, 6.36, 6.53, 44.06, 6.98, 7.92, 122.64, 8.68, 7.19]
```
*（图例：`warm` = 热缓存；`bc` = `cold_block_cache(os_warm)`；`cold` = `cold_block_and_fadvise`；`full` = `full_pass`；`slice` = `sliced_med_nofailfast`；`kick8` = `sliced_med_kick8`。）*

| 缓存状态 | 模式 | 终态（层数变化） | 搬迁项数 | KeyHold P50 | KeyHold P99 | Key/Work/DB Hold Max（3 轮范围） | Write Max | 总耗时 Wall |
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

> **口径区分**：`full_pass` 与 `sliced_med_nofailfast` 为严格**同工作量对照**（均搬迁 `86,291` 项），而 `sliced_med_kick8` 额外搬迁了被卡住的 `10` 项（共 `86,301` 项）并成功清空尾层完成 `2->1` 缩层。在 3 层数据集 `L_256K_3L_75del`（`3.5 MiB` 逻辑桶容量，实际删除 78%）上，`full_pass` 单次持锁 Max 为 `26.68–29.40 ms` 且仅缩至 `3->2`，而 `sliced_med_kick8` 单片 Max 保持在 `4.19–6.92 ms`（P99 `0.08–0.10 ms`）并连续回缩至 **`3->1`**。

### 10.2 为什么必须引入有界 Kick-Out（`max_kick_steps = 8`）

纯内存精确数学模拟（`base_capacity = 4096, expansion = 2, tail_fill = 5%, 25 seeds`）清晰揭示了默认 `bucket_size = 2` 下纯 Direct 的瓶颈：

| `bucket_size` | `n_filters` | 旧层负载 `older_load` | 纯 Direct 缩层成功率 | Direct + KickOut(8) 缩层成功率 |
|---:|---:|---:|---:|---:|
| **2（默认）** | 2 | 20% / 40% / 50% | **0.0%** / **0.0%** / **0.0%** | **100.0%** / **84.0%** / **24.0%** |
| **2（默认）** | 3 | 20% / 40% / 50% / 60% | **88.0%** / **0.0%** / **0.0%** / **0.0%** | **100.0%** / **100.0%** / **100.0%** / **72.0%** |
| 4 | 2 | 20% / 40% / 50% / 60% | 68.0% / 0.0% / 0.0% / 0.0% | 100.0% / 100.0% / 100.0% / 88.0% |
| 4 | 3 | 20% / 40% / 50% / 60% | 100.0% / 64.0% / 8.0% / 0.0% | 100.0% / 100.0% / 100.0% / 100.0% |

这一规律与真实 RocksDB 测试完全吻合：在默认 `bucket_size = 2` 的 `XL_2M_2L_78del` 上，纯 Direct 搬完了 `86,291 / 86,301` 项却因**仅 10 项卡住**无法缩层；加上 `max_kick_steps = 8` 后仅多出 **20 次目标探测**（`87,421` vs. `87,401`）即顺利完成 `2->1`。

### 10.3 客观边界与已知局限

为确保技术结论严谨透明，明确保留以下边界说明：
1. **冷页驱逐仅覆盖 Linux guest 侧**：`cold_block_and_fadvise` 运行在 WSL2 Linux，通过 `fsync` + `posix_fadvise(POSIX_FADV_DONTNEED)` 并经 `mincore` 核验 guest SST 驻留页从 `3115/3115` 降至 `0/3115`，但宿主机 OS 缓存不受 guest 控制，不宣称为真实物理冷盘 I/O。
2. **单片短持锁不自动等价于高争用下零尾延迟**：
   - 在库级锁争用代理中（`cold_block_and_fadvise`、紧密循环连续重抢锁），`sliced_med_nofailfast` 的独占锁代理最大等待仍观测到 `34.82–68.51 ms`，同条带写最大 `18.18–31.84 ms`（对比 `full_pass` 为 `87.50–104.04 ms`）。
   - 在正式实现的真实 Server warm-cache smoke 观察中（`45,000` 存活项、3 层克隆对照、`2,658` 条探针样本、`0` 错误），压缩在 `91 ms` 内完成 `3->2` 且 `45,000/45,000` 存活项零丢失，但压缩窗口内 3 类探针均观测到单次约 `26 ms` 的请求尖刺（未作进一步追踪归因；属于同版本 smoke 观察，非跨版本基线对比）。
3. **持续高频写入的热 key**：由于未改写前台 `CF.ADD` 路由，以 `5–20 ms` 闭环间隔持续并发写入尾层时，本轮压缩会通过锁内前缀 `Seek` 检测到新写页并安全退化为 `no-progress`。

---

## 11. 实现文件索引与验证矩阵

完整代码实现位于 [PR #1（`feature/cf-del-compaction`，commit `0b0e899`）](https://github.com/nagisa-kunhah/kvrocks/pull/1)（共 `17` 个文件，`+4049 / -35`）。

| 模块 | 文件列表 | 核心职责 |
|---|---|---|
| 页面与压缩核心引擎 | `src/types/cuckoo_filter_page.{h,cc}`、`src/types/redis_cuckoo_chain.{h,cc}`、`src/storage/storage.{h,cc}` | `CF.DEL` O(1) 删空快路径、`CompactTailSlice`、Source-Outer Direct + 有界 Kick-Out + 回滚、含 RSID `LogData` 的硬字节上限、两阶段缩层、一致快照 `CF.COUNT`/`CF.MEXISTS` |
| 后台压缩调度器 | `src/server/cuckoo_compaction_manager.{h,cc}` | 有界待处理表、固定窗口合并、同步冷却 LRU、全局/分 NS 代次失效、非阻塞 `TryPublish`、`OnCronTick`、`GetStats` |
| 服务端、集群与命令 | `src/commands/cmd_cuckoo_filter.cc`、`src/commands/cmd_server.cc`、`src/server/server.{h,cc}`、`src/cluster/cluster.{h,cc}` | `CF.COMPACT` 命令、`CF.DEL` 触发接入、`INFO stats` 7 项指标、`FLUSHDB`/`FLUSHALL`/`REPLICAOF`/`Restore`/`Stop`/`Cluster::Reset` 失效联动、slot 归属与迁移禁写守卫 |
| C++ 单元测试 | `tests/cppunit/types/cuckoo_compaction_test.cc`、`tests/cppunit/types/cuckoo_filter_test.cc` | 20 个新单测覆盖删空快路径、多层连续回缩、Kick-Out 与回滚、RSID WAL 字节上限、快照一致读、防抖/冷却/失效、Write 1/Write 2 故障注入 |
| Go 集成测试 | `tests/gocase/unit/type/bloom/cuckoo_compaction_test.go` | `CF.COMPACT`、`INFO stats`、`txn-context-enabled=yes/no`、并发 `MULTI/EXEC`、带 TTL 主从复制与 `READONLY` 拒绝、带 TTL `raw-key-value` slot migration |

### 本地验证结果汇总
- **C++ 定向单测**（Release `-j2`，`*Server*:*Cluster*:*Cuckoo*:*BatchExtractor*:*TaskRunner*`）：**168 / 168 通过**（另经独立复核 21 / 21 含 RSID WAL 边界用例通过）。*（注：为定向测试集，非全库单测。）*
- **Go 集成测试**：`unit/type/bloom`、`unit/info`、`unit/command` **全部通过**。
- **格式与 Lint**：`clang-format --dry-run --Werror`、`git diff --check`、`gofmt`、`go vet`、`golangci-lint`（`0` issues）**全部通过**。*（注：本机未安装 `clang-tidy`，未执行 `clang-tidy`。）*

---

## 12. 后续演进方向与权衡

1. **片间节流与锁公平性**：`CuckooCompactionConfig` 已预留 `inter_slice_yield_us` 与 `yield_thread_between_slices`；若线上超大过滤器出现明显的锁争抢或 `TaskRunner` 排队延迟，可独立评估运行期节流配置或专用轻量后台 worker。
2. **热 key 内存态 draining 提示**：若持续高并发 `CF.ADD` 导致忙 key 长期无法缩层成为真实痛点，可在不改磁盘格式的前提下独立评估内存态 draining 写入提示（优先尝试低层插入）。
3. **提上游前的可选接口收敛**：`src/types/redis_cuckoo_chain.h` 中的 `CountForTest` / `MExistsForTest` 可按评审偏好调整为私有辅助函数 + friend 测试访问，以进一步收敛公共类接口面。
