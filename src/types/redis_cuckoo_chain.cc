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

#include "redis_cuckoo_chain.h"

#include <algorithm>
#include <limits>
#include <memory>

#include "common/time_util.h"
#include "cuckoo_filter.h"
#include "cuckoo_filter_page.h"
#include "cuckoo_filter_sub_filter.h"
#include "logging.h"

namespace redis {

namespace {

bool CanFitDirectTarget(CuckooPageCache &pages, const std::string &src_page_key, size_t src_page_bytes,
                        uint16_t target_idx, uint32_t target_num_buckets, uint32_t b1, uint32_t b2,
                        const CuckooCompactionBudget &budget, size_t storage_wb_extra, rocksdb::Status *status) {
  auto compute_fits = [&]() -> bool {
    std::string p1_key, p2_key;
    size_t p1_bytes = 0, p2_bytes = 0;
    bool p1_cached = false, p1_dirty = false;
    bool p2_cached = false, p2_dirty = false;

    *status = pages.GetBucketPageInfo(target_idx, target_num_buckets, b1, &p1_key, &p1_bytes, &p1_cached, &p1_dirty);
    if (!status->ok()) return false;
    *status = pages.GetBucketPageInfo(target_idx, target_num_buckets, b2, &p2_key, &p2_bytes, &p2_cached, &p2_dirty);
    if (!status->ok()) return false;

    size_t added_cached = 0;
    if (!p1_cached) added_cached += p1_bytes;
    if (!p2_cached && p2_key != p1_key) added_cached += p2_bytes;

    size_t target_dirty_delta = 0;
    if (!p1_dirty) target_dirty_delta = std::max(target_dirty_delta, p1_bytes);
    if (!p2_dirty) target_dirty_delta = std::max(target_dirty_delta, p2_bytes);

    bool src_dirty = pages.IsPageDirty(src_page_key);
    size_t src_dirty_delta = src_dirty ? 0 : src_page_bytes;

    size_t target_wb_delta =
        target_dirty_delta > 0 ? (target_dirty_delta + CuckooPageCache::kWriteBatchRecordOverhead) : 0;
    size_t src_wb_delta = src_dirty_delta > 0 ? (src_dirty_delta + CuckooPageCache::kWriteBatchRecordOverhead) : 0;
    size_t base_wb_delta = (pages.DirtyPageCount() == 0 && (src_wb_delta > 0 || target_wb_delta > 0))
                               ? CuckooPageCache::kWriteBatchBaseOverhead
                               : 0;
    size_t extra_wb = (pages.DirtyPageCount() > 0 || src_wb_delta > 0 || target_wb_delta > 0) ? storage_wb_extra : 0;

    return pages.CachedBytes() + added_cached <= budget.max_cached_bytes &&
           pages.DirtyBytes() + src_dirty_delta + target_dirty_delta <= budget.max_dirty_bytes &&
           pages.EstimatedWriteBatchBytes() + base_wb_delta + src_wb_delta + target_wb_delta + extra_wb <=
               budget.max_write_batch_bytes;
  };

  *status = rocksdb::Status::OK();
  if (compute_fits()) return true;
  if (!status->ok()) return false;

  pages.DiscardCleanPagesExcept(src_page_key);
  return compute_fits();
}

bool CanAccessKickBucket(CuckooPageCache &pages, const std::string &src_page_key, size_t src_page_bytes,
                         uint16_t target_idx, uint32_t target_num_buckets, uint32_t bucket_idx,
                         const CuckooCompactionBudget &budget, size_t storage_wb_extra, rocksdb::Status *status) {
  auto compute_fits = [&]() -> bool {
    std::string p_key;
    size_t p_bytes = 0;
    bool p_cached = false, p_dirty = false;
    *status =
        pages.GetBucketPageInfo(target_idx, target_num_buckets, bucket_idx, &p_key, &p_bytes, &p_cached, &p_dirty);
    if (!status->ok()) return false;

    size_t added_cached = p_cached ? 0 : p_bytes;
    size_t target_dirty_delta = p_dirty ? 0 : p_bytes;
    bool src_dirty = pages.IsPageDirty(src_page_key);
    size_t src_dirty_delta = src_dirty ? 0 : src_page_bytes;

    size_t target_wb_delta =
        target_dirty_delta > 0 ? (target_dirty_delta + CuckooPageCache::kWriteBatchRecordOverhead) : 0;
    size_t src_wb_delta = src_dirty_delta > 0 ? (src_dirty_delta + CuckooPageCache::kWriteBatchRecordOverhead) : 0;
    size_t base_wb_delta = (pages.DirtyPageCount() == 0 && (src_wb_delta > 0 || target_wb_delta > 0))
                               ? CuckooPageCache::kWriteBatchBaseOverhead
                               : 0;
    size_t extra_wb = (pages.DirtyPageCount() > 0 || src_wb_delta > 0 || target_wb_delta > 0) ? storage_wb_extra : 0;

    return pages.CachedBytes() + added_cached <= budget.max_cached_bytes &&
           pages.DirtyBytes() + src_dirty_delta + target_dirty_delta <= budget.max_dirty_bytes &&
           pages.EstimatedWriteBatchBytes() + base_wb_delta + src_wb_delta + target_wb_delta + extra_wb <=
               budget.max_write_batch_bytes;
  };

  *status = rocksdb::Status::OK();
  if (compute_fits()) return true;
  if (!status->ok()) return false;

  pages.DiscardCleanPagesExcept(src_page_key);
  return compute_fits();
}

rocksdb::Status TryBoundedKickOutRelocate(CuckooPageCache &pages, const std::string &src_page_key,
                                          size_t src_page_bytes, uint16_t target_idx, uint32_t target_num_buckets,
                                          uint32_t source_bucket_idx, uint8_t fingerprint,
                                          const CuckooCompactionBudget &budget, size_t storage_wb_extra, bool *inserted,
                                          bool *hit_hard_cap, size_t *target_probes) {
  *inserted = false;
  *hit_hard_cap = false;

  uint8_t bucket_size = pages.BucketSize();
  uint32_t current_bucket_idx = source_bucket_idx % target_num_buckets;
  uint8_t current_fp = fingerprint;
  uint32_t victim_slot = 0;
  std::vector<CuckooPageCache::SlotMutation> mutations;
  mutations.reserve(budget.max_kick_steps);

  auto rollback = [&]() {
    for (auto it = mutations.rbegin(); it != mutations.rend(); ++it) {
      auto s = pages.RestoreBucketSlot(*it);
      if (!s.ok()) return s;
    }
    return rocksdb::Status::OK();
  };

  auto rollback_and_return = [&](const rocksdb::Status &status) {
    auto rollback_status = rollback();
    return rollback_status.ok() ? status : rollback_status;
  };

  for (uint16_t step = 0; step < budget.max_kick_steps; ++step) {
    rocksdb::Status cap_status;
    if (!CanAccessKickBucket(pages, src_page_key, src_page_bytes, target_idx, target_num_buckets, current_bucket_idx,
                             budget, storage_wb_extra, &cap_status)) {
      if (!cap_status.ok()) return rollback_and_return(cap_status);
      *hit_hard_cap = true;
      return rollback();
    }

    CuckooPageCache::SlotMutation mutation;
    auto s = pages.SetBucketSlotWithUndo(target_idx, target_num_buckets, current_bucket_idx, victim_slot, current_fp,
                                         &mutation);
    (*target_probes)++;
    if (!s.ok()) return rollback_and_return(s);
    current_fp = mutation.OldFingerprint();
    mutations.push_back(mutation);

    if (current_fp == kEmptyCuckooFingerprint) {
      *inserted = true;
      return rocksdb::Status::OK();
    }

    uint32_t alt_bucket_idx = CuckooFilterHelper::GetAltBucketIndex(current_bucket_idx, current_fp, target_num_buckets);

    if (!CanAccessKickBucket(pages, src_page_key, src_page_bytes, target_idx, target_num_buckets, alt_bucket_idx,
                             budget, storage_wb_extra, &cap_status)) {
      if (!cap_status.ok()) return rollback_and_return(cap_status);
      *hit_hard_cap = true;
      return rollback();
    }

    bool inserted_in_alt = false;
    s = pages.TryInsertInBucket(target_idx, target_num_buckets, alt_bucket_idx, current_fp, &inserted_in_alt);
    (*target_probes)++;
    if (!s.ok()) return rollback_and_return(s);
    if (inserted_in_alt) {
      *inserted = true;
      return rocksdb::Status::OK();
    }

    current_bucket_idx = alt_bucket_idx;
    victim_slot = (victim_slot + 1) % bucket_size;
  }

  return rollback();
}

}  // namespace

rocksdb::Status CuckooChain::getCuckooChainMetadata(engine::Context &ctx, const Slice &ns_key,
                                                    CuckooChainMetadata *metadata) {
  return Database::GetMetadata(ctx, {kRedisCuckooFilter}, ns_key, metadata);
}

rocksdb::Status CuckooChain::validateMetadata(const CuckooChainMetadata &metadata) {
  if (metadata.n_filters == 0) {
    return rocksdb::Status::Corruption("invalid metadata: n_filters is 0");
  }
  if (metadata.expansion == 0 && metadata.n_filters > 1) {
    return rocksdb::Status::Corruption("invalid metadata: non-scaling filter has multiple filters");
  }
  if (metadata.base_capacity == 0) {
    return rocksdb::Status::Corruption("invalid metadata: base_capacity is 0");
  }
  if (metadata.bucket_size == 0) {
    return rocksdb::Status::Corruption("invalid metadata: bucket_size is 0");
  }
  if (metadata.max_iterations == 0) {
    return rocksdb::Status::Corruption("invalid metadata: max_iterations is 0");
  }
  if (metadata.page_size < metadata.bucket_size) {
    return rocksdb::Status::Corruption("invalid metadata: page_size is smaller than bucket_size");
  }
  if (!CuckooFilterHelper::IsCapacitySupported(metadata.base_capacity, metadata.bucket_size)) {
    return rocksdb::Status::Corruption("invalid metadata: base_capacity is too large");
  }
  return rocksdb::Status::OK();
}

rocksdb::Status CuckooChain::Reserve(engine::Context &ctx, const Slice &user_key, uint64_t capacity,
                                     uint8_t bucket_size, uint16_t max_iterations, uint16_t expansion,
                                     uint32_t page_size) {
  if (capacity == 0) {
    return rocksdb::Status::InvalidArgument("capacity must be larger than 0");
  }

  // Require minimum capacity to ensure at least one bucket can be created
  // With load factor 0.955, capacity=1 and bucket_size=4 results in 0 buckets
  if (capacity < 2) {
    return rocksdb::Status::InvalidArgument("capacity must be at least 2");
  }

  if (bucket_size == 0 || bucket_size > 255) {
    return rocksdb::Status::InvalidArgument("bucket_size must be between 1 and 255");
  }

  if (max_iterations == 0) {
    return rocksdb::Status::InvalidArgument("max_iterations must be larger than 0");
  }
  if (page_size == 0) {
    return rocksdb::Status::InvalidArgument("page_size must be larger than 0");
  }
  if (page_size < bucket_size) {
    return rocksdb::Status::InvalidArgument("page_size must be at least bucket_size");
  }
  if (expansion > kCFMaxExpansion) {
    return rocksdb::Status::InvalidArgument("expansion must be between 0 and 32768");
  }
  if (!CuckooFilterHelper::IsCapacitySupported(capacity, bucket_size)) {
    return rocksdb::Status::InvalidArgument("capacity is too large");
  }
  uint16_t normalized_expansion = CuckooFilterHelper::NormalizeExpansion(expansion);

  std::string ns_key = AppendNamespacePrefix(user_key);

  CuckooChainMetadata existing_metadata;
  auto s = getCuckooChainMetadata(ctx, ns_key, &existing_metadata);
  if (!s.ok() && !s.IsNotFound()) return s;
  if (!s.IsNotFound()) {
    return rocksdb::Status::InvalidArgument("the key already exists");
  }

  CuckooChainMetadata metadata;

  metadata.size = 0;
  metadata.base_capacity = capacity;
  metadata.bucket_size = bucket_size;
  metadata.max_iterations = max_iterations;
  metadata.expansion = normalized_expansion;
  metadata.n_filters = 1;
  metadata.num_deleted_items = 0;
  metadata.page_size = page_size;

  // Create a write batch for atomic operation
  auto batch = storage_->GetWriteBatchBase();
  WriteBatchLogData log_data(kRedisCuckooFilter, std::vector<std::string>{kCFLogDataReserve, user_key.ToString()});
  s = batch->PutLogData(log_data.Encode());
  if (!s.ok()) return s;

  std::string metadata_bytes;
  metadata.Encode(&metadata_bytes);
  s = batch->Put(metadata_cf_handle_, ns_key, metadata_bytes);
  if (!s.ok()) return s;

  // Pages are created lazily on first write. Reserve only persists metadata so sparse filters don't preallocate page
  // values that may never be used.

  return storage_->Write(ctx, storage_->DefaultWriteOptions(), batch->GetWriteBatch());
}

rocksdb::Status CuckooChain::Add(engine::Context &ctx, const Slice &user_key, const Slice &item, bool *added) {
  return addItem(ctx, user_key, item, /*check_exists=*/false, kCFLogDataAdd, added);
}

rocksdb::Status CuckooChain::AddNx(engine::Context &ctx, const Slice &user_key, const Slice &item, bool *added) {
  return addItem(ctx, user_key, item, /*check_exists=*/true, kCFLogDataAddNx, added);
}

rocksdb::Status CuckooChain::addItem(engine::Context &ctx, const Slice &user_key, const Slice &item, bool check_exists,
                                     const std::string &log_cmd, bool *added) {
  *added = false;
  std::string ns_key = AppendNamespacePrefix(user_key);

  CuckooChainMetadata metadata(false);
  auto s = getCuckooChainMetadata(ctx, ns_key, &metadata);
  bool is_new = false;
  if (s.IsNotFound()) {
    // RedisBloom CF.ADD auto-creates the filter when the key does not exist:
    // https://redis.io/docs/latest/commands/cf.add/
    metadata = CuckooChainMetadata();
    metadata.size = 0;
    metadata.base_capacity = kCFDefaultCapacity;
    metadata.bucket_size = kCFDefaultBucketSize;
    metadata.max_iterations = kCFDefaultMaxIterations;
    metadata.expansion = kCFDefaultExpansion;
    metadata.n_filters = 1;
    metadata.num_deleted_items = 0;
    metadata.page_size = kCuckooFilterDefaultPageSize;
    is_new = true;
  } else if (!s.ok()) {
    return s;
  }

  s = validateMetadata(metadata);
  if (!s.ok()) return s;

  uint64_t hash = CuckooFilterHelper::Hash(item.data(), item.size());
  uint8_t fingerprint = CuckooFilterHelper::GenerateFingerprint(hash);
  CuckooPageCache pages(storage_, ctx, ns_key, storage_->IsSlotIdEncoded(), metadata.version, metadata.bucket_size,
                        metadata.page_size);

  // Check oldest to newest so the newest filter's pages stay cached for the insert below.
  // A match may be a false positive (same fingerprint in a candidate bucket), as in RedisBloom.
  if (check_exists && !is_new) {
    for (uint16_t idx = 0; idx < metadata.n_filters; ++idx) {
      uint32_t num_buckets = 0;
      s = CuckooFilterHelper::GetFilterNumBuckets(metadata.base_capacity, metadata.expansion, metadata.bucket_size, idx,
                                                  &num_buckets);
      if (!s.ok()) return s;
      CuckooSubFilter sub_filter(pages, idx, num_buckets);
      bool found = false;
      s = sub_filter.Contains(hash, fingerprint, &found);
      if (!s.ok()) return s;
      if (found) return rocksdb::Status::OK();
      if (idx + 1 < metadata.n_filters) pages.DiscardCleanPages();
    }
  }

  bool inserted = false;
  s = tryInsertFingerprint(&metadata, pages, hash, fingerprint, &inserted);
  if (!s.ok()) return s;
  if (!inserted) return rocksdb::Status::Aborted("filter is full");

  s = commitPagesAndMetadata(ctx, user_key, ns_key, &metadata, pages, log_cmd);
  if (!s.ok()) return s;

  *added = true;
  return rocksdb::Status::OK();
}

rocksdb::Status CuckooChain::calculateTotalBuckets(const CuckooChainMetadata &metadata, uint32_t base_buckets,
                                                   uint64_t *total_buckets) {
  *total_buckets = base_buckets;

  if (metadata.expansion == 1) {
    // Equal-sized expansion: every sub-filter has the same bucket count as the initial one.
    *total_buckets *= metadata.n_filters;
    return rocksdb::Status::OK();
  }

  uint64_t capacity = metadata.base_capacity;
  for (uint16_t filter_idx = 1; filter_idx < metadata.n_filters; ++filter_idx) {
    if (metadata.expansion != 0 && capacity > std::numeric_limits<uint64_t>::max() / metadata.expansion) {
      return rocksdb::Status::Corruption("invalid metadata: filter capacity is too large");
    }
    capacity *= metadata.expansion;

    uint32_t num_buckets = 0;
    auto s = CuckooFilterHelper::CalculateRequiredBuckets(capacity, metadata.bucket_size, &num_buckets);
    if (!s.ok()) {
      return rocksdb::Status::Corruption("invalid metadata: filter capacity is too large");
    }
    *total_buckets += num_buckets;
  }
  return rocksdb::Status::OK();
}

rocksdb::Status CuckooChain::Info(engine::Context &ctx, const Slice &user_key, CuckooFilterInfo *info) {
  std::string ns_key = AppendNamespacePrefix(user_key);
  CuckooChainMetadata metadata(false);
  auto s = getCuckooChainMetadata(ctx, ns_key, &metadata);
  if (!s.ok()) {
    return s;
  }

  s = validateMetadata(metadata);
  if (!s.ok()) {
    return s;
  }

  uint32_t base_buckets = 0;
  s = CuckooFilterHelper::GetFilterNumBuckets(metadata.base_capacity, metadata.expansion, metadata.bucket_size, 0,
                                              &base_buckets);
  if (!s.ok()) return s;

  uint64_t total_buckets = 0;
  s = calculateTotalBuckets(metadata, base_buckets, &total_buckets);
  if (!s.ok()) return s;

  info->base_buckets = base_buckets;
  info->bucket_bytes = metadata.bucket_size * total_buckets;
  info->n_filters = metadata.n_filters;
  info->item_count = metadata.size;
  info->n_items_deleted = metadata.num_deleted_items;
  info->bucket_size = metadata.bucket_size;
  info->expansion = metadata.expansion;
  info->max_iterations = metadata.max_iterations;
  return rocksdb::Status::OK();
}

rocksdb::Status CuckooChain::Insert(engine::Context &ctx, const Slice &user_key, const std::vector<std::string> &items,
                                    const CuckooFilterInsertOptions &insert_options,
                                    std::vector<CuckooFilterInsertResult> &ret) {
  if (items.empty()) {
    return rocksdb::Status::InvalidArgument("num of items should be greater than 0");
  }
  if (insert_options.capacity == 0) {
    return rocksdb::Status::InvalidArgument("capacity must be larger than 0");
  }
  if (insert_options.capacity < 2) {
    return rocksdb::Status::InvalidArgument("capacity must be at least 2");
  }
  if (!CuckooFilterHelper::IsCapacitySupported(insert_options.capacity, kCFDefaultBucketSize)) {
    return rocksdb::Status::InvalidArgument("capacity is too large");
  }

  ret.resize(items.size());
  std::string ns_key = AppendNamespacePrefix(user_key);

  CuckooChainMetadata metadata(false);
  auto s = getCuckooChainMetadata(ctx, ns_key, &metadata);

  if (s.IsNotFound()) {
    if (!insert_options.auto_create) {
      return s;
    }

    metadata = CuckooChainMetadata();
    metadata.size = 0;
    metadata.base_capacity = insert_options.capacity;
    metadata.bucket_size = kCFDefaultBucketSize;
    metadata.max_iterations = kCFDefaultMaxIterations;
    metadata.expansion = kCFDefaultExpansion;
    metadata.n_filters = 1;
    metadata.num_deleted_items = 0;
    metadata.page_size = kCuckooFilterDefaultPageSize;
  } else if (!s.ok()) {
    return s;
  }

  s = validateMetadata(metadata);
  if (!s.ok()) return s;

  CuckooPageCache pages(storage_, ctx, ns_key, storage_->IsSlotIdEncoded(), metadata.version, metadata.bucket_size,
                        metadata.page_size);
  bool inserted_something = false;

  for (size_t i = 0; i < items.size(); ++i) {
    const auto &item = items[i];
    uint64_t hash = CuckooFilterHelper::Hash(item.data(), item.size());
    uint8_t fingerprint = CuckooFilterHelper::GenerateFingerprint(hash);

    bool inserted = false;
    s = tryInsertFingerprint(&metadata, pages, hash, fingerprint, &inserted, /*error_on_limit=*/false);
    if (!s.ok()) return s;
    if (inserted) {
      inserted_something = true;
      ret[i] = CuckooFilterInsertResult::kOk;
      continue;
    }

    // A full filter or expansion limit affects only this item.
    ret[i] = CuckooFilterInsertResult::kFull;
  }

  if (inserted_something) {
    s = commitPagesAndMetadata(ctx, user_key, ns_key, &metadata, pages, kCFLogDataInsert);
    if (!s.ok()) return s;
  }
  return rocksdb::Status::OK();
}

rocksdb::Status CuckooChain::Delete(engine::Context &ctx, const Slice &user_key, const Slice &item, bool *deleted) {
  CuckooDeleteResult result;
  auto s = Delete(ctx, user_key, item, &result);
  if (!s.ok()) return s;
  *deleted = result.deleted;
  return rocksdb::Status::OK();
}

rocksdb::Status CuckooChain::Delete(engine::Context &ctx, const Slice &user_key, const Slice &item,
                                    CuckooDeleteResult *result) {
  *result = CuckooDeleteResult{};
  std::string ns_key = AppendNamespacePrefix(user_key);

  CuckooChainMetadata metadata(false);
  auto s = getCuckooChainMetadata(ctx, ns_key, &metadata);
  if (s.IsNotFound()) return rocksdb::Status::OK();
  if (!s.ok()) return s;

  s = validateMetadata(metadata);
  if (!s.ok()) return s;

  uint64_t hash = CuckooFilterHelper::Hash(item.data(), item.size());
  uint8_t fingerprint = CuckooFilterHelper::GenerateFingerprint(hash);

  CuckooPageCache pages(storage_, ctx, ns_key, storage_->IsSlotIdEncoded(), metadata.version, metadata.bucket_size,
                        metadata.page_size);

  uint16_t original_tail_idx = metadata.n_filters - 1;
  for (int filter_idx = static_cast<int>(metadata.n_filters) - 1; filter_idx >= 0; --filter_idx) {
    uint32_t num_buckets = 0;
    s = CuckooFilterHelper::GetFilterNumBuckets(metadata.base_capacity, metadata.expansion, metadata.bucket_size,
                                                static_cast<uint16_t>(filter_idx), &num_buckets);
    if (!s.ok()) return s;

    CuckooSubFilter sub_filter(pages, static_cast<uint16_t>(filter_idx), num_buckets);
    bool found = false;
    s = sub_filter.Delete(hash, fingerprint, &found);
    if (!s.ok()) return s;
    if (!found) {
      pages.DiscardCleanPages();
      continue;
    }

    if (metadata.size == 0) return rocksdb::Status::Corruption("invalid metadata: size is 0");
    metadata.size--;
    metadata.num_deleted_items++;

    // O(1) fast path: when the last live item is deleted, all-zero pages are deleted by WriteBackDirtyPages
    // in the same WriteBatch, so n_filters can safely collapse to 1 atomically.
    if (metadata.size == 0 && metadata.n_filters > 1) {
      metadata.n_filters = 1;
      result->fast_path_shrunk = true;
    }

    size_t deleted_pages = 0;
    s = commitPagesAndMetadata(ctx, user_key, ns_key, &metadata, pages, kCFLogDataDel, &deleted_pages);
    if (!s.ok()) return s;

    result->deleted = true;
    result->deleted_tail_page = (static_cast<uint16_t>(filter_idx) == original_tail_idx && deleted_pages > 0);
    result->n_filters = metadata.n_filters;
    result->size = metadata.size;
    result->num_deleted_items = metadata.num_deleted_items;
    result->base_capacity = metadata.base_capacity;
    result->bucket_size = metadata.bucket_size;
    result->expansion = metadata.expansion;
    return rocksdb::Status::OK();
  }

  return rocksdb::Status::OK();
}

rocksdb::Status CuckooChain::CompactTailSlice(engine::Context &ctx, const Slice &user_key,
                                              CuckooCompactionCursor *cursor, const CuckooCompactionBudget &budget,
                                              CuckooCompactionSliceResult *result,
                                              const CuckooCompactionWriteHook &write_hook) {
  *result = CuckooCompactionSliceResult{};
  std::string ns_key = AppendNamespacePrefix(user_key);

  CuckooChainMetadata metadata(false);
  auto s = getCuckooChainMetadata(ctx, ns_key, &metadata);
  if (s.IsNotFound()) {
    result->outcome = CuckooCompactionOutcome::kCancelled;
    return rocksdb::Status::OK();
  }
  if (!s.ok()) {
    result->outcome = CuckooCompactionOutcome::kError;
    return s;
  }

  s = validateMetadata(metadata);
  if (!s.ok()) {
    result->outcome = CuckooCompactionOutcome::kError;
    return s;
  }

  result->has_metadata = true;
  result->metadata_num_deleted_items = metadata.num_deleted_items;
  result->metadata_size = metadata.size;
  result->metadata_n_filters = metadata.n_filters;

  if (metadata.n_filters <= 1) {
    result->outcome =
        cursor->layers_shrunk > 0 ? CuckooCompactionOutcome::kShrunk : CuckooCompactionOutcome::kCancelled;
    return rocksdb::Status::OK();
  }

  if (!cursor->initialized) {
    cursor->expected_version = metadata.version;
    cursor->tail_filter_idx = metadata.n_filters - 1;
    cursor->next_page_index = 0;
    cursor->next_slot_offset = 0;
    cursor->layers_shrunk = 0;
    cursor->initialized = true;
  } else if (metadata.version != cursor->expected_version || metadata.n_filters - 1 != cursor->tail_filter_idx) {
    result->outcome = CuckooCompactionOutcome::kCancelled;
    return rocksdb::Status::OK();
  }

  uint16_t tail_idx = cursor->tail_filter_idx;
  std::vector<uint32_t> num_buckets(tail_idx + 1, 0);
  for (uint16_t i = 0; i <= tail_idx; ++i) {
    s = CuckooFilterHelper::GetFilterNumBuckets(metadata.base_capacity, metadata.expansion, metadata.bucket_size, i,
                                                &num_buckets[i]);
    if (!s.ok()) {
      result->outcome = CuckooCompactionOutcome::kError;
      return s;
    }
  }

  // Mathematical precondition: target layer bucket count must divide source (tail) bucket count.
  for (uint16_t i = 0; i < tail_idx; ++i) {
    if (num_buckets[i] == 0 || num_buckets[tail_idx] < num_buckets[i] ||
        (num_buckets[tail_idx] % num_buckets[i]) != 0) {
      result->outcome = CuckooCompactionOutcome::kError;
      return rocksdb::Status::Corruption("cuckoo compaction requires target num_buckets to divide tail num_buckets");
    }
  }

  uint32_t buckets_per_page = CuckooPageCache::GetBucketsPerPage(metadata.page_size, metadata.bucket_size);
  uint32_t total_tail_pages = (num_buckets[tail_idx] + buckets_per_page - 1) / buckets_per_page;
  size_t storage_wb_extra = storage_->GetWriteBatchExtraLogDataBytes();

  CuckooPageCache pages(storage_, ctx, ns_key, storage_->IsSlotIdEncoded(), metadata.version, metadata.bucket_size,
                        metadata.page_size);

  std::string tail_prefix =
      CuckooPageCache::GetFilterPrefix(ns_key, metadata.version, storage_->IsSlotIdEncoded(), tail_idx);
  std::string start_key = CuckooPageCache::GetPageKey(ns_key, metadata.version, storage_->IsSlotIdEncoded(), tail_idx,
                                                      cursor->next_page_index);

  auto slice_start_us = util::GetTimeStampUS();
  size_t source_pages_visited = 0;
  size_t slots_processed = 0;
  size_t target_probes = 0;
  uint64_t moved_in_slice = 0;
  bool slice_has_progress = false;
  bool paused = false;
  bool hit_unmovable = false;
  bool hit_budget_exceeded = false;
  uint32_t resume_page_index = cursor->next_page_index;
  uint32_t resume_slot_offset = cursor->next_slot_offset;

  {
    std::unique_ptr<rocksdb::Iterator> iter(storage_->NewIterator(ctx, ctx.DefaultScanOptions()));
    for (iter->Seek(start_key); iter->Valid() && iter->key().starts_with(tail_prefix); iter->Next()) {
      uint16_t decoded_filter_idx = 0;
      uint32_t page_idx = 0;
      s = CuckooPageCache::DecodePageKey(iter->key(), storage_->IsSlotIdEncoded(), &decoded_filter_idx, &page_idx);
      if (!s.ok()) {
        result->outcome = CuckooCompactionOutcome::kError;
        return s;
      }
      if (decoded_filter_idx != tail_idx || page_idx >= total_tail_pages) {
        result->outcome = CuckooCompactionOutcome::kError;
        return rocksdb::Status::Corruption("invalid cuckoo filter tail page key");
      }

      if (slice_has_progress && source_pages_visited >= budget.max_source_pages_per_slice) {
        resume_page_index = page_idx;
        resume_slot_offset = (page_idx == cursor->next_page_index) ? cursor->next_slot_offset : 0;
        paused = true;
        break;
      }

      uint32_t expected_page_size =
          CuckooPageCache::GetExpectedPageSize(page_idx, num_buckets[tail_idx], buckets_per_page, metadata.bucket_size);
      if (iter->value().size() != expected_page_size) {
        result->outcome = CuckooCompactionOutcome::kError;
        return rocksdb::Status::Corruption("invalid cuckoo filter page size");
      }

      uint32_t start_slot = (page_idx == cursor->next_page_index) ? cursor->next_slot_offset : 0;
      if (start_slot >= expected_page_size) {
        continue;
      }

      std::string src_page_key = iter->key().ToString();
      size_t src_page_bytes = src_page_key.size() + expected_page_size;

      // Hard cache cap pre-check before caching this source page.
      if (!pages.IsPageCached(src_page_key)) {
        if (pages.CachedBytes() + src_page_bytes > budget.max_cached_bytes) {
          pages.DiscardCleanPages();
        }
        if (pages.CachedBytes() + src_page_bytes > budget.max_cached_bytes) {
          if (pages.DirtyPageCount() > 0) {
            resume_page_index = page_idx;
            resume_slot_offset = start_slot;
            paused = true;
            break;
          }
          hit_budget_exceeded = true;
          break;
        }
      }

      s = pages.LoadPageFromSlice(tail_idx, num_buckets[tail_idx], page_idx, iter->value());
      if (!s.ok()) {
        result->outcome = CuckooCompactionOutcome::kError;
        return s;
      }
      source_pages_visited++;

      uint32_t first_bucket_of_page = page_idx * buckets_per_page;
      for (uint32_t slot_off = start_slot; slot_off < expected_page_size; ++slot_off) {
        if (slice_has_progress &&
            (slots_processed >= budget.max_slots_per_slice || target_probes >= budget.max_target_probes_per_slice ||
             (budget.soft_time_budget_us > 0 &&
              static_cast<uint64_t>(util::GetTimeStampUS() - slice_start_us) >= budget.soft_time_budget_us))) {
          resume_page_index = page_idx;
          resume_slot_offset = slot_off;
          paused = true;
          break;
        }

        uint32_t bucket_idx = first_bucket_of_page + (slot_off / metadata.bucket_size);
        uint32_t slot_in_bucket = slot_off % metadata.bucket_size;

        uint8_t fp = kEmptyCuckooFingerprint;
        s = pages.GetBucketSlot(tail_idx, num_buckets[tail_idx], bucket_idx, slot_in_bucket, &fp);
        if (!s.ok()) {
          result->outcome = CuckooCompactionOutcome::kError;
          return s;
        }

        slots_processed++;
        result->scanned_slots++;

        if (fp == kEmptyCuckooFingerprint) {
          slice_has_progress = true;
          continue;
        }

        // Phase 1: Source-Outer Direct Insert across 0 .. tail_idx - 1 (no Contains deduplication).
        bool relocated = false;
        bool need_pause_for_cap = false;
        for (uint16_t target_idx = 0; target_idx < tail_idx; ++target_idx) {
          uint32_t b1 = bucket_idx % num_buckets[target_idx];
          uint32_t b2 = CuckooFilterHelper::GetAltBucketIndex(b1, fp, num_buckets[target_idx]);

          rocksdb::Status cap_status;
          if (!CanFitDirectTarget(pages, src_page_key, src_page_bytes, target_idx, num_buckets[target_idx], b1, b2,
                                  budget, storage_wb_extra, &cap_status)) {
            if (!cap_status.ok()) {
              result->outcome = CuckooCompactionOutcome::kError;
              return cap_status;
            }
            if (pages.DirtyPageCount() > 0) {
              need_pause_for_cap = true;
            } else {
              hit_budget_exceeded = true;
            }
            break;
          }

          CuckooSubFilter target_filter(pages, target_idx, num_buckets[target_idx]);
          s = target_filter.TryInsert(bucket_idx, fp, &relocated);
          target_probes++;
          if (!s.ok()) {
            result->outcome = CuckooCompactionOutcome::kError;
            return s;
          }
          if (relocated) break;
        }

        if (hit_budget_exceeded) break;
        if (need_pause_for_cap) {
          resume_page_index = page_idx;
          resume_slot_offset = slot_off;
          paused = true;
          break;
        }

        // Phase 2: Bounded Kick-Out across 0 .. tail_idx - 1 if Direct Insert failed.
        if (!relocated && budget.max_kick_steps > 0) {
          for (uint16_t target_idx = 0; target_idx < tail_idx; ++target_idx) {
            bool kick_hit_cap = false;
            s = TryBoundedKickOutRelocate(pages, src_page_key, src_page_bytes, target_idx, num_buckets[target_idx],
                                          bucket_idx, fp, budget, storage_wb_extra, &relocated, &kick_hit_cap,
                                          &target_probes);
            if (!s.ok()) {
              result->outcome = CuckooCompactionOutcome::kError;
              return s;
            }
            if (relocated) break;
            if (kick_hit_cap && pages.DirtyPageCount() > 0) {
              need_pause_for_cap = true;
              break;
            }
            // If kick_hit_cap on a clean slate (DirtyPageCount() == 0), this target layer cannot complete kick-out
            // within hard caps; try remaining layers rather than looping forever.
          }
        }

        if (need_pause_for_cap) {
          resume_page_index = page_idx;
          resume_slot_offset = slot_off;
          paused = true;
          break;
        }

        if (relocated) {
          s = pages.SetBucketSlot(tail_idx, num_buckets[tail_idx], bucket_idx, slot_in_bucket, kEmptyCuckooFingerprint);
          if (!s.ok()) {
            result->outcome = CuckooCompactionOutcome::kError;
            return s;
          }
          moved_in_slice++;
          slice_has_progress = true;
        } else {
          hit_unmovable = true;
          if (budget.fail_fast) break;
          slice_has_progress = true;
        }
      }

      if (paused || hit_budget_exceeded || (hit_unmovable && budget.fail_fast)) {
        break;
      }
      pages.DiscardCleanPages();
    }

    if (!iter->status().ok()) {
      result->outcome = CuckooCompactionOutcome::kError;
      return iter->status();
    }
  }

  if (hit_budget_exceeded) {
    result->outcome = CuckooCompactionOutcome::kBudgetExceeded;
    return rocksdb::Status::OK();
  }

  if (paused) {
    if (pages.HasDirtyPages()) {
      bool wb_exceeded = false;
      s = commitCompactionDirtyPages(ctx, pages, budget, storage_wb_extra, write_hook, &wb_exceeded);
      if (!s.ok()) {
        result->outcome = CuckooCompactionOutcome::kError;
        return s;
      }
      if (wb_exceeded) {
        result->outcome = CuckooCompactionOutcome::kBudgetExceeded;
        return rocksdb::Status::OK();
      }
      result->moved_items = moved_in_slice;
    }
    cursor->next_page_index = resume_page_index;
    cursor->next_slot_offset = resume_slot_offset;
    result->outcome = CuckooCompactionOutcome::kInProgress;
    return rocksdb::Status::OK();
  }

  if (hit_unmovable) {
    if (pages.HasDirtyPages()) {
      bool wb_exceeded = false;
      s = commitCompactionDirtyPages(ctx, pages, budget, storage_wb_extra, write_hook, &wb_exceeded);
      if (!s.ok()) {
        result->outcome = CuckooCompactionOutcome::kError;
        return s;
      }
      if (wb_exceeded) {
        result->outcome = CuckooCompactionOutcome::kBudgetExceeded;
        return rocksdb::Status::OK();
      }
      result->moved_items = moved_in_slice;
    }
    result->tail_blocked = true;
    result->outcome =
        cursor->layers_shrunk > 0 ? CuckooCompactionOutcome::kShrunk : CuckooCompactionOutcome::kNoProgress;
    return rocksdb::Status::OK();
  }

  // Reached end of tail filter without unmovable slots:
  // Write 1: commit remaining dirty pages (deleting emptied source pages).
  if (pages.HasDirtyPages()) {
    bool wb_exceeded = false;
    s = commitCompactionDirtyPages(ctx, pages, budget, storage_wb_extra, write_hook, &wb_exceeded);
    if (!s.ok()) {
      result->outcome = CuckooCompactionOutcome::kError;
      return s;
    }
    if (wb_exceeded) {
      result->outcome = CuckooCompactionOutcome::kBudgetExceeded;
      return rocksdb::Status::OK();
    }
    result->moved_items = moved_in_slice;
  }

  // Same-lock fresh-snapshot verification: ensure NO persisted page remains under tail_prefix
  // (catches concurrent CF.ADD writes to earlier pages between slices).
  if (ctx.txn_context_enabled) {
    ctx.RefreshLatestSnapshot();
  }
  bool tail_has_residual_pages = false;
  {
    std::unique_ptr<rocksdb::Iterator> verify_iter(storage_->NewIterator(ctx, ctx.DefaultScanOptions()));
    verify_iter->Seek(tail_prefix);
    if (!verify_iter->status().ok()) {
      result->outcome = CuckooCompactionOutcome::kError;
      return verify_iter->status();
    }
    tail_has_residual_pages = verify_iter->Valid() && verify_iter->key().starts_with(tail_prefix);
  }

  if (tail_has_residual_pages) {
    result->tail_blocked = true;
    result->outcome =
        cursor->layers_shrunk > 0 ? CuckooCompactionOutcome::kShrunk : CuckooCompactionOutcome::kNoProgress;
    return rocksdb::Status::OK();
  }

  // Write 2: atomically decrement n_filters while preserving size, num_deleted_items, version, and expire.
  CuckooChainMetadata shrunk_meta = metadata;
  shrunk_meta.n_filters--;
  bool wb_exceeded = false;
  s = commitCompactionShrinkMetadata(ctx, ns_key, shrunk_meta, budget, storage_wb_extra, write_hook, &wb_exceeded);
  if (!s.ok()) {
    result->outcome = CuckooCompactionOutcome::kError;
    return s;
  }
  if (wb_exceeded) {
    result->outcome = CuckooCompactionOutcome::kBudgetExceeded;
    return rocksdb::Status::OK();
  }

  cursor->layers_shrunk++;
  result->layers_shrunk_in_slice = 1;
  result->metadata_n_filters = shrunk_meta.n_filters;

  if (shrunk_meta.n_filters > 1) {
    cursor->tail_filter_idx = shrunk_meta.n_filters - 1;
    cursor->next_page_index = 0;
    cursor->next_slot_offset = 0;
    result->outcome = CuckooCompactionOutcome::kInProgress;
  } else {
    result->outcome = CuckooCompactionOutcome::kShrunk;
  }
  return rocksdb::Status::OK();
}

rocksdb::Status CuckooChain::Count(engine::Context &ctx, const Slice &user_key, const Slice &item, uint64_t *count) {
  return CountForTest(ctx, user_key, item, count, nullptr);
}

rocksdb::Status CuckooChain::CountForTest(engine::Context &ctx, const Slice &user_key, const Slice &item,
                                          uint64_t *count, const std::function<void(uint16_t)> &after_filter_hook) {
  *count = 0;
  std::string ns_key = AppendNamespacePrefix(user_key);

  // Pin a consistent RocksDB snapshot across metadata and all sub-filter reads even when txn-context-enabled=no,
  // preventing under-counting or double-counting while background compaction relocates fingerprints between layers.
  // When txn_context_enabled is already true, reuse caller's ctx directly to preserve ctx.batch overlays;
  // when false, Storage::Get/MultiGet still overlay storage->txn_write_batch_ during MULTI/EXEC.
  std::optional<engine::Context> snapshot_ctx;
  engine::Context *read_ctx = &ctx;
  if (!ctx.txn_context_enabled) {
    snapshot_ctx.emplace(storage_);
    snapshot_ctx->txn_context_enabled = true;
    read_ctx = &(*snapshot_ctx);
  }

  CuckooChainMetadata metadata(false);
  auto s = getCuckooChainMetadata(*read_ctx, ns_key, &metadata);
  if (s.IsNotFound()) {
    // CF.COUNT treats a missing or empty filter as count zero.
    return rocksdb::Status::OK();
  }
  if (!s.ok()) {
    return s;
  }

  s = validateMetadata(metadata);
  if (!s.ok()) {
    return s;
  }

  uint64_t hash = CuckooFilterHelper::Hash(item.data(), item.size());
  uint8_t fingerprint = CuckooFilterHelper::GenerateFingerprint(hash);

  CuckooPageCache pages(storage_, *read_ctx, ns_key, storage_->IsSlotIdEncoded(), metadata.version,
                        metadata.bucket_size, metadata.page_size);

  for (uint16_t filter_idx = 0; filter_idx < metadata.n_filters; filter_idx++) {
    uint32_t num_buckets = 0;
    s = CuckooFilterHelper::GetFilterNumBuckets(metadata.base_capacity, metadata.expansion, metadata.bucket_size,
                                                filter_idx, &num_buckets);
    if (!s.ok()) {
      return s;
    }

    CuckooSubFilter sub_filter(pages, filter_idx, num_buckets);
    uint32_t sub_count = 0;
    s = sub_filter.Count(hash, fingerprint, &sub_count);
    if (!s.ok()) {
      return s;
    }
    *count += static_cast<uint64_t>(sub_count);
    pages.DiscardCleanPages();
    if (after_filter_hook) after_filter_hook(filter_idx);
  }
  return rocksdb::Status::OK();
}

rocksdb::Status CuckooChain::tryInsertFingerprint(CuckooChainMetadata *metadata, CuckooPageCache &pages, uint64_t hash,
                                                  uint8_t fingerprint, bool *inserted, bool error_on_limit) {
  auto s = tryCuckooInsert(metadata, pages, hash, fingerprint, inserted);
  if (!s.ok()) return s;

  if (!*inserted) {
    s = tryCuckooKickOut(metadata, pages, hash, fingerprint, inserted);
    if (!s.ok()) return s;
  }

  if (!*inserted) {
    s = expandAndInsertCuckooChain(metadata, pages, hash, fingerprint, inserted, error_on_limit);
    if (!s.ok()) return s;
  }

  if (*inserted) metadata->size++;
  return rocksdb::Status::OK();
}

rocksdb::Status CuckooChain::tryCuckooInsert(const CuckooChainMetadata *metadata, CuckooPageCache &pages, uint64_t hash,
                                             uint8_t fingerprint, bool *inserted) {
  *inserted = false;

  // RedisBloom prioritizes the newest sub-filter to avoid repeatedly probing older, fuller filters.
  for (int filter_idx = static_cast<int>(metadata->n_filters) - 1; filter_idx >= 0; --filter_idx) {
    auto current_filter_idx = static_cast<uint16_t>(filter_idx);
    uint32_t num_buckets = 0;
    auto s = CuckooFilterHelper::GetFilterNumBuckets(metadata->base_capacity, metadata->expansion,
                                                     metadata->bucket_size, current_filter_idx, &num_buckets);
    if (!s.ok()) return s;

    CuckooSubFilter sub_filter(pages, current_filter_idx, num_buckets);
    bool current_inserted = false;
    s = sub_filter.TryInsert(hash, fingerprint, &current_inserted);
    if (!s.ok()) return s;

    if (current_inserted) {
      *inserted = true;
      return rocksdb::Status::OK();
    }
    pages.DiscardCleanPages();
  }

  return rocksdb::Status::OK();
}

rocksdb::Status CuckooChain::tryCuckooKickOut(const CuckooChainMetadata *metadata, CuckooPageCache &pages,
                                              uint64_t hash, uint8_t fingerprint, bool *inserted) {
  *inserted = false;

  // No space found in any filter, try kick-out on the last filter
  uint16_t last_filter_idx = metadata->n_filters - 1;
  uint32_t num_buckets = 0;
  auto s = CuckooFilterHelper::GetFilterNumBuckets(metadata->base_capacity, metadata->expansion, metadata->bucket_size,
                                                   last_filter_idx, &num_buckets);
  if (!s.ok()) return s;

  CuckooSubFilter last_filter(pages, last_filter_idx, num_buckets);
  bool kickout_inserted = false;
  s = last_filter.TryKickOutInsert(hash, fingerprint, metadata->max_iterations, &kickout_inserted);
  if (!s.ok()) return s;
  if (kickout_inserted) {
    *inserted = true;
    return rocksdb::Status::OK();
  }

  return rocksdb::Status::OK();
}

rocksdb::Status CuckooChain::expandAndInsertCuckooChain(CuckooChainMetadata *metadata, CuckooPageCache &pages,
                                                        uint64_t hash, uint8_t fingerprint, bool *inserted,
                                                        bool error_on_limit) {
  *inserted = false;

  // Kick-out failed, try to expand if allowed
  if (metadata->expansion == 0) return rocksdb::Status::OK();

  if (metadata->n_filters >= UINT16_MAX) {
    return error_on_limit ? rocksdb::Status::Aborted("maximum number of filters reached") : rocksdb::Status::OK();
  }

  // Retry insertion in the new expanded filter
  uint16_t new_filter_idx = metadata->n_filters;
  uint32_t new_num_buckets = 0;
  auto s = CuckooFilterHelper::GetFilterNumBuckets(metadata->base_capacity, metadata->expansion, metadata->bucket_size,
                                                   new_filter_idx, &new_num_buckets);
  if (s.IsCorruption()) {
    return error_on_limit ? rocksdb::Status::Aborted("maximum filter capacity reached") : rocksdb::Status::OK();
  }
  if (!s.ok()) return s;

  CuckooSubFilter new_filter(pages, new_filter_idx, new_num_buckets);
  bool new_filter_inserted = false;
  s = new_filter.TryInsert(hash, fingerprint, &new_filter_inserted);
  if (!s.ok()) return s;
  if (!new_filter_inserted) return rocksdb::Status::Corruption("failed to insert into new cuckoo filter");

  metadata->n_filters++;
  *inserted = true;
  return rocksdb::Status::OK();
}

rocksdb::Status CuckooChain::commitPagesAndMetadata(engine::Context &ctx, const Slice &user_key,
                                                    const std::string &ns_key, const CuckooChainMetadata *metadata,
                                                    CuckooPageCache &pages, const std::string &command,
                                                    size_t *deleted_pages) {
  auto batch = storage_->GetWriteBatchBase();
  WriteBatchLogData log_data(kRedisCuckooFilter, std::vector<std::string>{command, user_key.ToString()});
  auto s = batch->PutLogData(log_data.Encode());
  if (!s.ok()) return s;

  s = pages.WriteBackDirtyPages(batch.Get(), deleted_pages);
  if (!s.ok()) return s;

  std::string metadata_bytes;
  metadata->Encode(&metadata_bytes);
  s = batch->Put(metadata_cf_handle_, ns_key, metadata_bytes);
  if (!s.ok()) return s;

  return storage_->Write(ctx, storage_->DefaultWriteOptions(), batch->GetWriteBatch());
}

rocksdb::Status CuckooChain::commitCompactionDirtyPages(engine::Context &ctx, CuckooPageCache &pages,
                                                        const CuckooCompactionBudget &budget, size_t storage_wb_extra,
                                                        const CuckooCompactionWriteHook &write_hook,
                                                        bool *budget_exceeded) {
  *budget_exceeded = false;
  if (pages.EstimatedWriteBatchBytes() + storage_wb_extra > budget.max_write_batch_bytes) {
    *budget_exceeded = true;
    return rocksdb::Status::OK();
  }

  auto batch = storage_->GetWriteBatchBase();
  // Use empty-argument WriteBatchLogData so WriteBatchExtractor does not choke on non-numeric command args
  // when a key carries TTL, and so compaction never fabricates a user CF.DEL command.
  WriteBatchLogData log_data(kRedisCuckooFilter);
  auto s = batch->PutLogData(log_data.Encode());
  if (!s.ok()) return s;

  s = pages.WriteBackDirtyPages(batch.Get());
  if (!s.ok()) return s;

  size_t final_extra = batch->GetWriteBatch()->Count() > 0 ? storage_wb_extra : 0;
  if (batch->GetWriteBatch()->GetDataSize() + final_extra > budget.max_write_batch_bytes) {
    *budget_exceeded = true;
    return rocksdb::Status::OK();
  }

  if (write_hook) {
    auto hook_status = write_hook(1);
    if (!hook_status.ok()) return hook_status;
  }

  return storage_->Write(ctx, storage_->DefaultWriteOptions(), batch->GetWriteBatch());
}

rocksdb::Status CuckooChain::commitCompactionShrinkMetadata(engine::Context &ctx, const std::string &ns_key,
                                                            const CuckooChainMetadata &metadata,
                                                            const CuckooCompactionBudget &budget,
                                                            size_t storage_wb_extra,
                                                            const CuckooCompactionWriteHook &write_hook,
                                                            bool *budget_exceeded) {
  *budget_exceeded = false;
  // Pre-check minimum encoded WriteBatch footprint (including Storage RSID LogData overhead) before encoding metadata.
  if (ns_key.size() + CuckooPageCache::kWriteBatchBaseOverhead + storage_wb_extra > budget.max_write_batch_bytes) {
    *budget_exceeded = true;
    return rocksdb::Status::OK();
  }

  auto batch = storage_->GetWriteBatchBase();
  WriteBatchLogData log_data(kRedisCuckooFilter);
  auto s = batch->PutLogData(log_data.Encode());
  if (!s.ok()) return s;

  std::string metadata_bytes;
  metadata.Encode(&metadata_bytes);
  s = batch->Put(metadata_cf_handle_, ns_key, metadata_bytes);
  if (!s.ok()) return s;

  if (batch->GetWriteBatch()->GetDataSize() + storage_wb_extra > budget.max_write_batch_bytes) {
    *budget_exceeded = true;
    return rocksdb::Status::OK();
  }

  if (write_hook) {
    auto hook_status = write_hook(2);
    if (!hook_status.ok()) return hook_status;
  }

  return storage_->Write(ctx, storage_->DefaultWriteOptions(), batch->GetWriteBatch());
}

rocksdb::Status CuckooChain::Exists(engine::Context &ctx, const Slice &user_key, const Slice &item, bool *exists) {
  std::vector<bool> result;
  auto s = MExists(ctx, user_key, std::vector<std::string>{item.ToString()}, &result);
  if (!s.ok()) return s;
  *exists = result[0];
  return rocksdb::Status::OK();
}

rocksdb::Status CuckooChain::MExists(engine::Context &ctx, const Slice &user_key, const std::vector<std::string> &items,
                                     std::vector<bool> *exists) {
  return MExistsForTest(ctx, user_key, items, exists, nullptr);
}

rocksdb::Status CuckooChain::MExistsForTest(engine::Context &ctx, const Slice &user_key,
                                            const std::vector<std::string> &items, std::vector<bool> *exists,
                                            const std::function<void(uint16_t)> &after_filter_hook) {
  exists->assign(items.size(), false);
  std::string ns_key = AppendNamespacePrefix(user_key);

  // Pin a consistent RocksDB snapshot across metadata and all sub-filter/page reads even when txn-context-enabled=no,
  // preventing torn reads across pages/sub-filters during concurrent bounded kick-out or tail relocation.
  std::optional<engine::Context> snapshot_ctx;
  engine::Context *read_ctx = &ctx;
  if (!ctx.txn_context_enabled) {
    snapshot_ctx.emplace(storage_);
    snapshot_ctx->txn_context_enabled = true;
    read_ctx = &(*snapshot_ctx);
  }

  CuckooChainMetadata metadata(false);
  auto s = getCuckooChainMetadata(*read_ctx, ns_key, &metadata);
  if (s.IsNotFound()) return rocksdb::Status::OK();
  if (!s.ok()) return s;

  s = validateMetadata(metadata);
  if (!s.ok()) return s;

  std::vector<uint64_t> hashes(items.size());
  std::vector<uint8_t> fingerprints(items.size());
  for (size_t i = 0; i < items.size(); ++i) {
    hashes[i] = CuckooFilterHelper::Hash(items[i].data(), items[i].size());
    fingerprints[i] = CuckooFilterHelper::GenerateFingerprint(hashes[i]);
    CHECK(fingerprints[i] != 0);
  }

  size_t found_count = 0;
  CuckooPageCache pages(storage_, *read_ctx, ns_key, storage_->IsSlotIdEncoded(), metadata.version,
                        metadata.bucket_size, metadata.page_size);
  for (int filter_idx = static_cast<int>(metadata.n_filters) - 1; filter_idx >= 0; --filter_idx) {
    auto current_filter_idx = static_cast<uint16_t>(filter_idx);
    uint32_t num_buckets = 0;
    s = CuckooFilterHelper::GetFilterNumBuckets(metadata.base_capacity, metadata.expansion, metadata.bucket_size,
                                                current_filter_idx, &num_buckets);
    if (!s.ok()) return s;

    CuckooSubFilter sub_filter(pages, current_filter_idx, num_buckets);
    for (size_t i = 0; i < items.size(); ++i) {
      if ((*exists)[i]) continue;

      bool item_exists = false;
      s = sub_filter.Contains(hashes[i], fingerprints[i], &item_exists);
      if (!s.ok()) return s;
      if (item_exists) {
        (*exists)[i] = true;
        ++found_count;
      }
    }

    if (found_count == items.size()) {
      break;
    }
    pages.DiscardCleanPages();
    if (after_filter_hook) after_filter_hook(current_filter_idx);
  }

  return rocksdb::Status::OK();
}

}  // namespace redis
