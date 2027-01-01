/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 *
 */

#pragma once

#include <functional>
#include <vector>

#include "cuckoo_filter.h"
#include "storage/redis_db.h"
#include "storage/redis_metadata.h"

namespace redis {

class CuckooPageCache;

// Default values for a newly created cuckoo filter.
const uint32_t kCFDefaultCapacity = 1024;
const uint8_t kCFDefaultBucketSize = 2;
const uint16_t kCFDefaultMaxIterations = 20;
const uint16_t kCFDefaultExpansion = 1;
const uint16_t kCFMaxExpansion = 32768;

struct CuckooFilterInfo {
  // Logical bucket storage across all sub-filters, in bytes.
  uint64_t bucket_bytes = 0;
  // Bucket count of the initial sub-filter. RedisBloom reports the same value as "Number of buckets".
  uint64_t base_buckets = 0;
  uint16_t n_filters = 0;
  // Number of live items (inserts minus deletes).
  uint64_t item_count = 0;
  // Cumulative number of deleted items.
  uint64_t n_items_deleted = 0;
  uint8_t bucket_size = 0;
  uint16_t expansion = 0;
  uint16_t max_iterations = 0;
};

enum class CuckooFilterInsertResult {
  kOk,
  kFull,
};

struct CuckooFilterInsertOptions {
  uint64_t capacity = kCFDefaultCapacity;
  bool auto_create = true;
};

struct CuckooDeleteResult {
  bool deleted = false;
  bool fast_path_shrunk = false;
  bool deleted_tail_page = false;
  uint16_t n_filters = 0;
  uint64_t size = 0;
  uint64_t num_deleted_items = 0;
  uint64_t base_capacity = 0;
  uint8_t bucket_size = 0;
  uint16_t expansion = 0;
};

enum class CuckooCompactionOutcome : uint8_t {
  kInProgress = 0,
  kShrunk = 1,
  kNoProgress = 2,
  kCancelled = 3,
  kBudgetExceeded = 4,
  kError = 5,
};

struct CuckooCompactionCursor {
  uint64_t expected_version = 0;
  uint16_t tail_filter_idx = 0;
  uint32_t next_page_index = 0;
  uint32_t next_slot_offset = 0;
  uint16_t layers_shrunk = 0;
  bool initialized = false;
};

struct CuckooCompactionBudget {
  // Soft scheduling yield limits (a single slot may exceed soft limits to guarantee forward progress when within hard
  // caps).
  size_t max_slots_per_slice = 1024;
  size_t max_source_pages_per_slice = 4;
  size_t max_target_probes_per_slice = 1024;
  uint64_t soft_time_budget_us = 2000;

  // Hard byte caps (checked before loading/mutating pages and before submitting WriteBatch; never intentionally
  // exceeded). Cached/dirty caps track key+value bytes of page entries (excluding container/allocator/RocksDB
  // overhead).
  size_t max_cached_bytes = 256 * 1024;
  size_t max_dirty_bytes = 64 * 1024;
  size_t max_write_batch_bytes = 128 * 1024;

  // Bounded kick-out steps per target sub-filter (0 = pure Direct Insert).
  uint16_t max_kick_steps = 8;

  // Stop the round immediately if a slot cannot be relocated to any older layer.
  bool fail_fast = true;
};

struct CuckooCompactionSliceResult {
  CuckooCompactionOutcome outcome = CuckooCompactionOutcome::kNoProgress;
  uint64_t moved_items = 0;
  uint64_t scanned_slots = 0;
  uint16_t layers_shrunk_in_slice = 0;
  uint64_t metadata_num_deleted_items = 0;
  uint64_t metadata_size = 0;
  uint16_t metadata_n_filters = 0;
  bool has_metadata = false;
  // True when the remaining tail layer could not be emptied (even if an earlier layer in this round shrank).
  bool tail_blocked = false;
};

// Optional fault-injection hook for unit tests (write_phase: 1 = dirty pages write, 2 = metadata shrink write).
using CuckooCompactionWriteHook = std::function<rocksdb::Status(int write_phase)>;

// Command tags recorded in WriteBatchLogData for cuckoo filter mutations.
constexpr const char *kCFLogDataReserve = "reserve";
constexpr const char *kCFLogDataAdd = "add";
constexpr const char *kCFLogDataAddNx = "addnx";
constexpr const char *kCFLogDataInsert = "insert";
constexpr const char *kCFLogDataDel = "del";

class CuckooChain : public Database {
 public:
  CuckooChain(engine::Storage *storage, const std::string &ns) : Database(storage, ns) {}

  // Creates a new cuckoo filter with the specified parameters.
  rocksdb::Status Reserve(engine::Context &ctx, const Slice &user_key, uint64_t capacity, uint8_t bucket_size,
                          uint16_t max_iterations, uint16_t expansion, uint32_t page_size);

  // Adds one item to the cuckoo filter.
  // Duplicate items are allowed, so added is true whenever insertion succeeds.
  rocksdb::Status Add(engine::Context &ctx, const Slice &user_key, const Slice &item, bool *added);

  // Adds one item only if its fingerprint isn't already present in any sub-filter.
  // *added is false when a matching fingerprint exists (possibly a false positive); nothing is written then.
  rocksdb::Status AddNx(engine::Context &ctx, const Slice &user_key, const Slice &item, bool *added);

  // Counts how many times an item may be present in the cuckoo filter. Returns 0 when the filter does not exist.
  rocksdb::Status Count(engine::Context &ctx, const Slice &user_key, const Slice &item, uint64_t *count);
  // Test hook variant invoked after each sub-filter read to test concurrent interleaving deterministically.
  rocksdb::Status CountForTest(engine::Context &ctx, const Slice &user_key, const Slice &item, uint64_t *count,
                               const std::function<void(uint16_t)> &after_filter_hook);

  // Returns true if the item might exist, and false if it definitely does not.
  rocksdb::Status Exists(engine::Context &ctx, const Slice &user_key, const Slice &item, bool *exists);

  // Returns whether each item might exist in the cuckoo filter.
  rocksdb::Status MExists(engine::Context &ctx, const Slice &user_key, const std::vector<std::string> &items,
                          std::vector<bool> *exists);
  rocksdb::Status MExistsForTest(engine::Context &ctx, const Slice &user_key, const std::vector<std::string> &items,
                                 std::vector<bool> *exists, const std::function<void(uint16_t)> &after_filter_hook);
  // Deletes one matching fingerprint from the cuckoo filter.
  rocksdb::Status Delete(engine::Context &ctx, const Slice &user_key, const Slice &item, bool *deleted);
  rocksdb::Status Delete(engine::Context &ctx, const Slice &user_key, const Slice &item, CuckooDeleteResult *result);

  // Executes one bounded micro-slice of tail-layer background compaction for `user_key`.
  // Caller must hold storage ReadLockGuard, Server WorkConcurrencyGuard (when running inside Server),
  // key LockGuard, and pass a fresh engine::Context scoped inside those locks.
  rocksdb::Status CompactTailSlice(engine::Context &ctx, const Slice &user_key, CuckooCompactionCursor *cursor,
                                   const CuckooCompactionBudget &budget, CuckooCompactionSliceResult *result,
                                   const CuckooCompactionWriteHook &write_hook = nullptr);

  // Retrieves information about the cuckoo filter associated with the given key.
  rocksdb::Status Info(engine::Context &ctx, const Slice &user_key, CuckooFilterInfo *info);

  // Stages all items and commits successful insertions once. Full filters produce per-item failures.
  rocksdb::Status Insert(engine::Context &ctx, const Slice &user_key, const std::vector<std::string> &items,
                         const CuckooFilterInsertOptions &options, std::vector<CuckooFilterInsertResult> &rets);

 private:
  // Loads metadata for a cuckoo filter key.
  rocksdb::Status getCuckooChainMetadata(engine::Context &ctx, const Slice &ns_key, CuckooChainMetadata *metadata);

  static rocksdb::Status validateMetadata(const CuckooChainMetadata &metadata);

  // Calculates the total number of buckets across all sub-filters.
  static rocksdb::Status calculateTotalBuckets(const CuckooChainMetadata &metadata, uint32_t base_buckets,
                                               uint64_t *total_buckets);

  rocksdb::Status addItem(engine::Context &ctx, const Slice &user_key, const Slice &item, bool check_exists,
                          const std::string &log_cmd, bool *added);

  static rocksdb::Status tryInsertFingerprint(CuckooChainMetadata *metadata, CuckooPageCache &pages, uint64_t hash,
                                              uint8_t fingerprint, bool *inserted, bool error_on_limit = true);
  static rocksdb::Status tryCuckooInsert(const CuckooChainMetadata *metadata, CuckooPageCache &pages, uint64_t hash,
                                         uint8_t fingerprint, bool *inserted);
  static rocksdb::Status tryCuckooKickOut(const CuckooChainMetadata *metadata, CuckooPageCache &pages, uint64_t hash,
                                          uint8_t fingerprint, bool *inserted);
  static rocksdb::Status expandAndInsertCuckooChain(CuckooChainMetadata *metadata, CuckooPageCache &pages,
                                                    uint64_t hash, uint8_t fingerprint, bool *inserted,
                                                    bool error_on_limit);
  rocksdb::Status commitPagesAndMetadata(engine::Context &ctx, const Slice &user_key, const std::string &ns_key,
                                         const CuckooChainMetadata *metadata, CuckooPageCache &pages,
                                         const std::string &command, size_t *deleted_pages = nullptr);
  rocksdb::Status commitCompactionDirtyPages(engine::Context &ctx, CuckooPageCache &pages,
                                             const CuckooCompactionBudget &budget, size_t storage_wb_extra,
                                             const CuckooCompactionWriteHook &write_hook, bool *budget_exceeded);
  rocksdb::Status commitCompactionShrinkMetadata(engine::Context &ctx, const std::string &ns_key,
                                                 const CuckooChainMetadata &metadata,
                                                 const CuckooCompactionBudget &budget, size_t storage_wb_extra,
                                                 const CuckooCompactionWriteHook &write_hook, bool *budget_exceeded);
};

}  // namespace redis
