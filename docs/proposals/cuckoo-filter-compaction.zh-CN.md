# 提案：Cuckoo Filter 后台整理与缩容（`CF.DEL` 自动触发与 `CF.COMPACT`）

> **语言版本**：[English](./cuckoo-filter-compaction.md) | **简体中文**
> **参考实现**：[PR #1（`feature/cf-del-compaction`）](https://github.com/nagisa-kunhah/kvrocks/pull/1) · **背景**：[apache/kvrocks#3567](https://github.com/apache/kvrocks/pull/3567)（[最初设想](https://github.com/apache/kvrocks/pull/3567#issuecomment-5306198245)、[社区讨论意见](https://github.com/apache/kvrocks/pull/3567#issuecomment-5313223777)）

### 概述
- **要解决的问题**：`CF.DEL` 已经会自动删除全零的 RocksDB 页面，但子过滤器数量 `metadata.n_filters` 永远不会减少。只要最后扩容出来的子过滤器里还剩一点点指纹，每次查不到的查询就得把所有子过滤器都查一遍。
- **核心做法**：后台**分批小步搬迁**——把最后一个子过滤器 `F_{n-1}` 里的指纹搬回前面更早的子过滤器（`F_0 .. F_{n-2}`），确认最后一个子过滤器彻底清空后再把 `n_filters` 减 1。同时补充两个能力：元素全部删空时 `CF.DEL` 当场 O(1) 把 `n_filters` 置回 1；新增异步命令 `CF.COMPACT <key>` 供手动触发。
- **不改磁盘格式**：不在 `CuckooChainMetadata` 里加任何持久化的 GC 或游标字段。每一批搬迁都在单个 RocksDB `WriteBatch` 里原子落盘，中途崩溃不会破坏数据。
- **实测效果**：在 12 MiB、2 个子过滤器（删掉 78%）的测试集上，单次最长持锁时间从 **37.7–122.6 ms**（一次扫完整个子过滤器）降到 **4.1–8.7 ms**（`P99 0.03–0.34 ms`）；引入最多 8 步的 Cuckoo 踢出后，解决了默认 `bucket_size=2` 下仅靠直接找空位几乎无法缩减的问题（从 `0%` 提升到顺利完成 `2->1` / `3->1`）。

---

## 1. 背景与问题

Kvrocks 的 Cuckoo Filter（`CuckooChain`）由一组按扩容顺序排列的子过滤器 `F_0, F_1, ..., F_{n-1}` 组成，数据按页存在 RocksDB 子键里（`[ns|key|version|filter_idx(2B)|page_index(4B)]`）。每次装满时，Kvrocks 就在末尾追加一个更大的子过滤器并把 `metadata.n_filters` 加 1。

大量执行 `CF.DEL` 后，`WriteBackDirtyPages` 已经会删掉变成全零的页面，但**只要最后一个子过滤器 `F_{n-1}` 里还残留少量指纹，`n_filters` 就一直降不下来**，导致所有查不到的 `CF.EXISTS`、`CF.MEXISTS`、`CF.ADDNX`、`CF.COUNT`、`CF.DEL` 都得多查无用的子过滤器。

```mermaid
flowchart LR
  subgraph Before["大量 CF.DEL 之后"]
    direction TB
    B0["F0 (64K) - 占用 22%"] --> B1["F1 (128K) - 占用 18%"] --> B2["F2 (256K) - 占用 3%<br/>还有残留指纹，n_filters 仍是 3"]
  end
  subgraph After["后台整理之后"]
    direction TB
    A0["F0 (64K) - 占用 35%"] --> A1["F1 (128K) - 占用 24%"] -.-> A2["F2 已清空并移除<br/>空页删光，n_filters 降为 2"]
  end
  Before -- "把 F2 的指纹分批搬回 F0 / F1" --> After
```

---

## 2. 为什么能把指纹直接搬回前面的子过滤器？

Cuckoo Filter 里只存了 8-bit 指纹 `fp`，没有原值和 64-bit 哈希。之所以仍能把最后一个子过滤器 $F_n$ 里的指纹准确搬到前面某个子过滤器 $F_i$（ $0 \le i \lt n$ ），是因为 Kvrocks 规定每个子过滤器的桶数 $N_k$ 都是 2 的幂，且扩容倍数 `expansion` 为 `0` 或 2 的幂，因此恒有 **$N_i \le N_n$ 且 $N_i \mid N_n$**。

对于 $F_n$ 中第 $b_n$ 号桶里的非零指纹 `fp`（不管 $b_n$ 当初是它的主桶还是踢出后的备选桶），它在前面子过滤器 $F_i$ 里的两个合法桶位置就是：

$$b_{1,i} = b_n \bmod N_i, \qquad b_{2,i} = \bigl(b_{1,i} \oplus (fp \times \text{0x5bd1e995})\bigr) \bmod N_i$$

因为异或（XOR）和“取低位（ $\bmod\ 2^k$ ）”顺序可以互换，算出来的两个桶 $\lbrace b_{1,i}, b_{2,i} \rbrace$ 与当初用原始 64-bit 哈希在 $F_i$ 里算出的两个桶**完全一致**。

### 手算示例：追踪一个指纹 `fp = 0x0B` 的完整搬运过程

假设 `F_0` 有 **4 个桶**（编号 `0..3`），`F_1` 有 **8 个桶**（编号 `0..7`），每个桶有 2 个槽位（`bucket_size = 2`）。

**第 1 步：搬迁前（元素 `x` 当初插进了 `F_1` 的备选桶）**
- 设元素 `x` 的 64-bit 哈希为 `H = 10`（二进制 `1010`）：
  - 指纹 `fp = 10 % 255 + 1 = 11`（十六进制 `0x0B`）；
  - 混淆值 `11 * 0x5bd1e995 = 0x3f2050967`（低 3 位是 `7`，低 2 位是 `3`）。
- 当初 `F_0` 满时，`x` 被插入 `F_1`（8 个桶）：主桶 `10 % 8 = 2`，备选桶 `(2 ^ 7) % 8 = 5`。假设 2 号桶已满，`0x0B` 落在了 **`F_1` 的 5 号桶**。
- 注意：此时 RocksDB 里只存了“`F_1` 5 号桶里有个 `0x0B`”，原始元素 `x` 和哈希 `H = 10` 都没有保存。

**第 2 步：后台整理扫描到 `F_1` 的 5 号桶，反算它在 `F_0`（4 个桶）的两个合法桶**
- 仅凭桶号 `b_1 = 5` 和指纹 `fp = 11 (0x0B)`：
  - 候选桶 1：`b1_0 = 5 % 4 = 1`
  - 候选桶 2：`b2_0 = (1 ^ (11 * 0x5bd1e995)) % 4 = (1 ^ 3) % 4 = 2`
- 验算一下：用原始哈希 `H = 10` 直接算 `F_0` 的两个桶，主桶是 `10 % 4 = 2`，备选桶是 `(2 ^ 3) % 4 = 1`——恰好是同一个集合 `{1, 2}`（只是次序互换）。

**第 3 步：把 `0x0B` 搬进 `F_0`（两种情况图解）**

![Cuckoo Filter 指纹搬运示例（直接放入与 1 步踢出）](./assets/cf-relocation-example.zh-CN.svg)

- **情况 A（有空位，直接放入）**：查 `F_0` 桶 1 发现有空槽，写入 `0x0B` 并清零 `F_1` 桶 5（同批自动删空页），随后保持锁不变刷新快照确认前缀 `Seek` 为空，将 `n_filters` 从 `2` 减为 `1`。
- **情况 B（桶 1、桶 2 都满，1 步踢出）**：把 `0x0B` 放进桶 1 并临时踢出 `0x01`，算出 `0x01` 在 `F_0` 的备选桶 `(1 ^ (1 * 0x5bd1e995)) % 4 = (1 ^ 1) % 4 = 0`，放入桶 0 空槽（1 步成功；若 8 步仍放不下则完整回滚），再清零 `F_1` 桶 5 并减 `n_filters`。

**第 4 步：搬完后的查询验算**
- 客户端执行 `CF.EXISTS key x`：重新算出 `H = 10`、`fp = 0x0B`，此时 `n_filters == 1`，只查 `F_0` 的桶 `{2, 1}`，直接在 `F_0` 桶 1 命中 `0x0B` 返回 `1`；查不存在的元素也只需查 `F_0`，不再多查 `F_1`。

**由此必须遵守三条规则**：
1. **只能搬到桶数相等或更小的子过滤器**（ $N_{\text{target}} \le N_{\text{source}}$ ）：桶数更小的子过滤器已经丢掉了高位哈希，没法反推出更大子过滤器里的桶号，因此不能反向搬迁。
2. **重复指纹按槽位 1:1 搬迁、不去重**：哪怕前面子过滤器里已经有一个相同的 `fp`，也要再放一份进去，这样 `CF.COUNT` 和连续 `CF.DEL` 的次数才不会变。
3. **每一批原子提交**：把指纹写入前面的子过滤器、同时清掉最后一个子过滤器里的原槽位（整页全零时自动删除该页），都放在同一个 RocksDB `WriteBatch` 里提交。

---

## 3. 核心实现方案

### 3.1 分批搬迁流程（`CuckooChain::CompactTailSlice`）

- **删空时 O(1) 直接缩容**：当某次 `CF.DEL` 把 `size` 从 `1` 减到 `0` 时，所有数据页都已经清空，直接在同一笔 `WriteBatch` 里把 `n_filters` 置回 `1`（保留 `num_deleted_items`、`version` 和 TTL），无需启动后台任务。
- **单趟扫描 + 先找空位、再有限步踢出**：按顺序扫描最后一个子过滤器的每个非零槽位，先在前面所有子过滤器 `F_0 .. F_{n-2}` 的候选桶里找空位直接放；如果全都满了，就在目标子过滤器里做最多 `8` 步标准 Cuckoo 踢出（踢不动或超出内存上限时把这一步的试探改动全部回滚）。只要遇到一个实在放不进去的指纹，就立刻结束本轮——因为最后一个子过滤器已经不可能被搬空，继续扫下去也减不了 `n_filters`。
- **每批工作量与内存双上限**：
  - *暂停阈值*（处理 `1024` 个槽位、扫描 `4` 个源页、探测 `1024` 次桶，或运行满 `2 ms`）：达到后（至少推进 1 个槽位）就先落盘、把扫描位置 `(page, slot)` 记在内存里并释放锁，把执行权让给前台请求。
  - *内存与批次硬上限*（缓存页 `256 KiB`、脏页 `64 KiB`、`WriteBatch` 总大小 `128 KiB`，已计入开启 `use-rsid-psync=yes` 时 `Storage::writeToDB` 追加的复制 ID 记录）：绝不突破；即使第 1 个槽位就超限，也直接中止本轮（`kBudgetExceeded`），防止 OOM。

```mermaid
flowchart LR
  S["从内存记录的位置继续扫<br/>(filter_idx, page, slot)"] --> D["在前面的子过滤器 F_0 .. F_{n-2}<br/>直接找空位插入"]
  D -- "有空位" --> M["写入目标并清掉原槽位"]
  D -- "全都满了" --> K["在目标子过滤器内做最多 8 步<br/>Cuckoo 踢出（失败则回滚）"]
  K -- "腾出空位" --> M
  K -- "还是放不下" --> FF["回滚并立刻结束本轮<br/>（进入冷却期）"]
  M --> B{"达到暂停阈值<br/>或内存硬上限？"}
  B -- "没有（继续扫）" --> D
  B -- "达到了" --> Y["提交 WriteBatch<br/>记住位置并释放锁"]
  B -- "扫到最后一个子过滤器末尾" --> Shrink["确认全空并减 n_filters<br/>（见 3.2 节）"]
```

### 3.2 加锁顺序、安全减少 `n_filters` 与并发读一致性

```mermaid
sequenceDiagram
  autonumber
  participant Cron as Server::cron()
  participant Mgr as CuckooCompactionManager
  participant TR as Server::task_runner_
  participant L as Server / Storage 锁
  participant RDB as RocksDB

  Cron->>Mgr: OnCronTick() (每 100 ms)
  Note over Mgr: 加锁检查 in_flight：若为 true 直接返回；<br/>否则置 in_flight = true 并派发 1 批
  Mgr->>TR: TryPublish(1 批搬迁回调)
  TR->>Mgr: 执行该批搬迁
  Mgr->>L: 1. DB 读锁 -> 2. WorkConcurrencyGuard
  Note over Mgr,L: 拿到锁后再复核：任务未失效、非关闭/加载/从库/超容量，<br/>集群模式下 slot 仍归属本节点且未在迁出
  Mgr->>L: 3. Key 锁 (ns_key)
  Mgr->>RDB: 创建新读上下文，核对 metadata（version、n_filters 未变）
  Mgr->>RDB: 写入 1：提交搬迁后的页面并删除全零页
  opt 已扫完最后一个子过滤器且没有卡住的指纹
    Mgr->>RDB: 刷新快照 + 对最后一个子过滤器做一次前缀 Seek
    alt 确认没有任何残留页面
      Mgr->>RDB: 写入 2：metadata.n_filters 减 1（若仍 > 1 重置游标到新的最后一个）
    else 两批释放锁的间隙里，前台 CF.ADD 写入了前面的页
      Note over Mgr: 放弃减 n_filters，安全结束本轮
    end
  end
  Mgr->>L: 按逆序解锁（Key 锁 -> Work 锁 -> DB 锁）
  Mgr->>Mgr: 核对 task_id 后清零 in_flight（未扫完则保留游标，待下次 cron 派发）
```

- **每批按固定顺序获取三把锁**：先拿 DB 读锁（`storage->ReadLockGuard()`，防止数据库被关闭或重置），再拿 `WorkConcurrencyGuard`（与 `MULTI/EXEC`、`FLUSHDB`、slot 切换等独占操作互斥），最后拿当前 key 锁（`LockGuard(ns_key)`，串行化同一 key 的并发写），解锁按逆序释放。
- **为什么要分两次写，中间还要再查一次？** 在前后两批的间隙里，前台 `CF.ADD` 可能把新元素写进了刚刚扫过的页。所以必须先落盘删掉本批清空的页（写入 1），**继续持有 DB 读锁、`WorkConcurrencyGuard` 和当前 key 锁不放**，刷新快照并做一次前缀 `Seek`，确认最后一个子过滤器确实一页不剩，才执行 `n_filters--`（写入 2）。就算两次写之间进程崩溃也完全安全，只是多留了一个空的子过滤器，下次整理再做一次 `Seek` 就能删掉。
- **避免搬迁期间查漏**：默认 `txn-context-enabled=no` 时，`CF.COUNT`、`CF.MEXISTS` 和 `CF.EXISTS` 原先逐个查子过滤器时没有共用同一份 RocksDB 快照，如果刚查完 `F_0` 后台就把指纹从 `F_1` 搬到了 `F_0`，接着查 `F_1` 就会漏掉。现在这三个读操作在一次调用内共用同一份快照（同时保留 `MULTI/EXEC` 事务内未提交写的可见性）。只读命令依然不拿 key 锁，但仍需持有 `WorkConcurrencyGuard` 共享锁。
- **兼容 TTL 复制与集群迁移**：后台整理的两笔写都使用空参数的 `WriteBatchLogData(kRedisCuckooFilter)`，既不会让带 TTL 的 key 在 `WriteBatchExtractor` 里解析失败，也保证了主从物理复制与 `raw-key-value` 集群 slot 迁移正常工作。

### 3.3 后台调度与取消机制（`CuckooCompactionManager`）

- **自动触发与冷却**：主节点执行 `CF.DEL` 后，若 `n_filters > 1` 且满足 `当前元素数 <= 0.95 * 前面所有子过滤器总容量`，或者刚刚删空了最后一个子过滤器的一页，就登记整理任务。**500 ms** 内的多次删除合并成一次触发（待处理上限 `4096` 个 key）；如果一轮没能缩减，则进入退避冷却（`5s` 起步、最高 `60s`，且需再新增至少 `64` 次删除才重试，冷却表 LRU 上限 `8192` 条）。
- **`cron` 节拍派发与 `in_flight` 上限**：`Server::cron()` 每 `100 ms` 调用 `OnCronTick()`。`CuckooCompactionManager` 在内部互斥锁保护下维护 `in_flight` 标志，全服最多允许 **1 批**在途：
  1. 派发前检查 `in_flight`：为 `true` 时直接跳过（即使上一批耗时超过 100 ms 也不会重复派发）；为 `false` 时置为 `true` 并记下 `task_id`，解锁后调用非阻塞 `task_runner_->TryPublish(...)` 投递该批。
  2. 若队列满导致 `TryPublish` 失败，立即将 `in_flight` 改回 `false`，游标原样留给下次 `cron`。
  3. 本批回调在 `task_runner_` 执行完毕退出前（通过 RAII 守卫覆盖所有返回路径），核对 `task_id` 与版本号匹配后将 `in_flight` 置回 `false`；若当前子过滤器尚未扫完，保留游标供下一次 `cron` 派发下一批。手动 `CF.COMPACT` 在空闲时可直接派发第 1 批，后续批次按同样节拍推进。
- **精准取消**：`FLUSHDB` 只取消对应 namespace 下的整理任务；`FLUSHALL`、`REPLICAOF`、`Restore`、`Cluster::Reset`、`Server::Stop` 会递增全局版本号并清理当前状态，让旧任务退出时核对版本号不匹配即跳过，**绝不清空共享的 `task_runner_` 队列**（不影响 `BGSAVE`、`COMPACT`、`DBSIZE SCAN`）。

---

## 4. 关键设计取舍

| 问题 | 结论 | 原因与备选方案对比 |
|---|---|---|
| 要不要在 `CuckooChainMetadata` 里加持久化 GC/游标字段？ | **不加** | 每批 `WriteBatch` 本身就是原子且崩溃安全的；进程重启后从磁盘剩下的页面重扫即可，省去磁盘格式升级和恢复状态机。 |
| 只找空位直接插，还是允许有限步踢出？ | **先找空位 + 最多 8 步踢出** | 默认 `bucket_size=2` 下只找空位在 2 层测试集里缩容率为 `0%`（86,301 项里卡住 10 项就失败）；加上 8 步踢出仅多 20 次探测就完成了 `2->1` / `3->1`。 |
| 要不要改前台 `CF.ADD`，让新数据别再写进最后一个子过滤器？ | **第一版不改** | 不侵入 `CF.ADD` 热路径，保持实现简单；两批间隙里写回旧页的并发新写入会被锁内前缀 `Seek` 安全拦住，后续如果高频热 key 成为痛点再单独优化。 |
| 后台调度怎么选？（`cron` 节拍派发 vs 回调自我续投 vs 独立后台线程 vs `cron` 线程直跑） | **`Server::cron()` 节拍派发到 `task_runner_`（最多 1 批在途）** | **备选方案权衡**：① **回调自我续投（旧方案）**：每批跑完立刻 `TryPublish` 下一批，虽然完成快，但队列空时会紧循环连续抢锁，且引入队满回落与递归续投复杂度；② **独立后台线程**：低频能力多占常驻线程，还需同步停机 `Join` 与 `PrepareRestoreDB` 生命周期；③ **`cron` 线程直接做 RocksDB 读写**：遇磁盘抖动会拖慢 `updateCachedTime` 和 `CLIENT PAUSE`。采用 `cron` 节拍 + `in_flight` 单批次上限，零额外线程、不重入、不卡 `cron` 且天然留出 100 ms 间隔；代价是大过滤器总整理时间会随批数拉长。 |

---

## 5. 命令与监控指标

- **`CF.COMPACT <key>`**（写命令，2 个参数）：key 不存在返回 `ERR Not found`，类型不符返回 `WRONGTYPE`，`n_filters <= 1` 直接返回 `OK`；否则跳过防抖和冷却高优先级入队，**异步返回 `OK`**（表示已受理，不代表已跑完）。
- **`CF.INFO`**：**保持不变**（继续严格返回 RedisBloom 的 8 个字段）。
- **`INFO stats`**：新增 7 项计数 —— `cuckoo_compaction_shrunk`、`cuckoo_compaction_no_progress`、`cuckoo_compaction_cancelled`、`cuckoo_compaction_error`、`cuckoo_compaction_budget_exceeded`、`cuckoo_compaction_layers_shrunk`、`cuckoo_compaction_items_moved`。

---

## 6. 实测数据与已知局限

基于 `apache/kvrocks` `ca62fd99`（Release `-O3`、开启 WAL、3 轮交替复用同一份克隆 SST 快照）的原型实测。核心大数据集为 **`XL_2M_2L_78del`**（2 个子过滤器、`12 MiB` 逻辑桶容量、`bucket_size=2`、已删 `78%`、最后一个子过滤器约 `86,301` 项）：

```mermaid
xychart-beta
    title "XL_2M_2L_78del 单次最长持锁时间对比 (ms, 3轮最坏值)"
    x-axis ["warm:整轮", "warm:分批", "warm:分批+踢8", "清BC:整轮", "清BC:分批", "清BC:分批+踢8", "冷页:整轮", "冷页:分批", "冷页:分批+踢8"]
    y-axis "单次最长持锁 (ms)" 0 --> 130
    bar [39.51, 6.36, 6.53, 44.06, 6.98, 7.92, 122.64, 8.68, 7.19]
```

| 数据集与缓存状态 | 对比方式 | 结果 | 搬迁项数 | 单批持锁 P99 | 单次最长持锁（3 轮） | 总耗时 |
|---|---|---|---:|---|---|---|
| `XL_2M_2L`（热缓存） | 整轮 vs 分批（仅直接插） | `2->2` vs `2->2` | 86,291（同工作量） | N/A vs `0.03–0.04 ms` | **37.7–39.5 ms** vs **4.2–6.4 ms** | 39 vs 111 ms |
| `XL_2M_2L`（热缓存） | 分批 + 8 步踢出 | **`缩容 (2->1)`** | 86,301 | `0.03–0.04 ms` | **4.1–6.5 ms** | 110–119 ms |
| `XL_2M_2L`（清 Block Cache） | 整轮 vs 分批 + 8 步踢出 | `2->2` vs **`2->1`** | 86,291 vs 86,301 | N/A vs `0.04 ms` | **40.4–44.1 ms** vs **4.3–7.9 ms** | 43 vs 151 ms |
| `XL_2M_2L`（清缓存 + `fadvise`） | 整轮 vs 分批（仅直接插） | `2->2` vs `2->2` | 86,291（同工作量） | N/A vs `0.29–0.34 ms` | **102.6–122.6 ms** vs **5.1–8.7 ms** | 114 vs 360 ms |
| `XL_2M_2L`（清缓存 + `fadvise`） | 分批 + 8 步踢出 | **`缩容 (2->1)`** | 86,301 | `0.28–0.30 ms` | **5.2–7.2 ms** | 342–357 ms |
| `L_256K_3L`（热缓存） | 整轮 vs 分批 + 8 步踢出 | `3->2` vs **`3->1`** | 124,200 vs 125,117 | N/A vs `0.08–0.10 ms` | **26.7–29.4 ms** vs **4.2–6.9 ms** | 40 vs 76 ms |

**已知局限**：
1. `fadvise` 测试运行在 WSL2 上（`mincore` 核验 Linux guest 侧 `3115 -> 0` 页已驱逐），无法控制宿主机系统缓存，不能等同于真实物理冷盘 I/O。
2. **分批缩短单次持锁，不代表前台绝对没有延迟尖刺**：冷页场景下高频连续抢锁测试中，独占锁最长仍等待了 `34.8–68.5 ms`；真实服务端热缓存测试（`45K` 存活项、`3->2` 用时 `91 ms`、`0` 错误）中也出现过一次约 `26 ms` 的请求尖刺（尚未进一步归因）。
3. 如果同一个 key 持续高频写入（每 `5–20 ms` 一次 `CF.ADD`），当前方案会安全放弃缩容（`no-progress`）。

### 测试验证情况（[PR #1](https://github.com/nagisa-kunhah/kvrocks/pull/1)）
- **C++ 定向单测**（`*Server*:*Cluster*:*Cuckoo*:*BatchExtractor*:*TaskRunner*`）：**168/168 通过**（含 20 个新增整理单测及独立 RSID WAL 边界回归）。
- **Go 集成测试**：`unit/type/bloom`（含 `txn=yes/no`、并发 `MULTI/EXEC`、带 TTL 主从复制与 `READONLY`、带 TTL `raw-key-value` slot 迁移）、`unit/info`、`unit/command` 全部通过。
- **代码格式与检查**：`clang-format`、`git diff --check`、`gofmt`、`go vet`、`golangci-lint`（0 issues）通过（本机未装 `clang-tidy` 未执行）。
- **同步说明**：PR #1 当前分支代码采用的是旧版“回调自我续投”调度，待本方案确认后将同步简化为上述 `cron` 节拍单批次模型并重跑全套测试。
