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

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <future>
#include <map>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "cluster/cluster.h"
#include "cluster/redis_slot.h"
#include "common/task_runner.h"
#include "common/time_util.h"
#include "server/cuckoo_compaction_manager.h"
#include "server/server.h"
#include "storage/batch_extractor.h"
#include "storage/redis_db.h"
#include "storage/redis_metadata.h"
#include "test_base.h"
#include "types/cuckoo_filter.h"
#include "types/cuckoo_filter_page.h"
#include "types/redis_cuckoo_chain.h"

namespace {

class CuckooCompactionTest : public TestBase {
 protected:
  CuckooCompactionTest() : TestBase() {
    cuckoo_ = std::make_unique<redis::CuckooChain>(storage_.get(), "cf_compact_ns");
    db_ = std::make_unique<redis::Database>(storage_.get(), "cf_compact_ns");
  }

  ~CuckooCompactionTest() override {
    cuckoo_.reset();
    db_.reset();
  }

  void SetUp() override {
    const auto *info = ::testing::UnitTest::GetInstance()->current_test_info();
    key_ = std::string("cf_cmp_") + info->name();
  }

  CuckooChainMetadata loadMetadata(const std::string &key, const std::string &ns = "cf_compact_ns") {
    redis::Database db(storage_.get(), ns);
    engine::Context ctx(storage_.get());
    std::string ns_key = db.AppendNamespacePrefix(key);
    CuckooChainMetadata metadata(false);
    auto s = db.GetMetadata(ctx, {kRedisCuckooFilter}, ns_key, &metadata);
    EXPECT_TRUE(s.ok()) << key << ": " << s.ToString();
    return metadata;
  }

  // Audits physical pages in RocksDB: counts non-zero slots, checks no all-zero page exists,
  // and checks no page exists for filter_idx >= metadata.n_filters.
  void verifyPhysicalInvariants(const std::string &key, const std::vector<std::string> &live_items,
                                const std::string &ns = "cf_compact_ns") {
    redis::Database db(storage_.get(), ns);
    redis::CuckooChain cf(storage_.get(), ns);
    engine::Context ctx(storage_.get());
    std::string ns_key = db.AppendNamespacePrefix(key);
    CuckooChainMetadata metadata(false);
    ASSERT_TRUE(db.GetMetadata(ctx, {kRedisCuckooFilter}, ns_key, &metadata).ok());

    std::string key_prefix = InternalKey(ns_key, "", metadata.version, storage_->IsSlotIdEncoded()).Encode();
    std::unique_ptr<rocksdb::Iterator> iter(storage_->NewIterator(ctx, ctx.DefaultScanOptions()));

    uint64_t total_nonzero_slots = 0;
    for (iter->Seek(key_prefix); iter->Valid() && iter->key().starts_with(key_prefix); iter->Next()) {
      uint16_t filter_idx = 0;
      uint32_t page_idx = 0;
      ASSERT_TRUE(
          redis::CuckooPageCache::DecodePageKey(iter->key(), storage_->IsSlotIdEncoded(), &filter_idx, &page_idx).ok());
      EXPECT_LT(filter_idx, metadata.n_filters) << "residual page for shrunk filter " << filter_idx;

      uint64_t page_nonzero = 0;
      for (char ch : iter->value().ToStringView()) {
        if (static_cast<uint8_t>(ch) != 0) page_nonzero++;
      }
      EXPECT_GT(page_nonzero, 0u) << "all-zero page left on disk: filter=" << filter_idx << " page=" << page_idx;
      total_nonzero_slots += page_nonzero;
    }
    ASSERT_TRUE(iter->status().ok());
    EXPECT_EQ(total_nonzero_slots, metadata.size);

    if (!live_items.empty()) {
      std::vector<bool> exists;
      ASSERT_TRUE(cf.MExists(ctx, key, live_items, &exists).ok());
      ASSERT_EQ(exists.size(), live_items.size());
      for (size_t i = 0; i < live_items.size(); ++i) {
        ASSERT_TRUE(exists[i]) << "live item missing after compaction: " << live_items[i];
      }
    }
  }

  std::map<std::string, std::string> snapshotFilterPages(const std::string &key, const CuckooChainMetadata &metadata) {
    engine::Context ctx(storage_.get());
    std::string ns_key = db_->AppendNamespacePrefix(key);
    std::string key_prefix = InternalKey(ns_key, "", metadata.version, storage_->IsSlotIdEncoded()).Encode();
    std::unique_ptr<rocksdb::Iterator> iter(storage_->NewIterator(ctx, ctx.DefaultScanOptions()));
    std::map<std::string, std::string> out;
    for (iter->Seek(key_prefix); iter->Valid() && iter->key().starts_with(key_prefix); iter->Next()) {
      out.emplace(iter->key().ToString(), iter->value().ToString());
    }
    EXPECT_TRUE(iter->status().ok());
    return out;
  }

  // Runs CompactTailSlice to a terminal outcome, returning total slices run and last slice result.
  redis::CuckooCompactionSliceResult runCompactionToTerminal(
      const std::string &key, const redis::CuckooCompactionBudget &budget, int *slices_run = nullptr,
      const redis::CuckooCompactionWriteHook &write_hook = nullptr) {
    redis::CuckooCompactionCursor cursor;
    redis::CuckooCompactionSliceResult res;
    int slices = 0;
    while (slices < 20000) {
      engine::Context ctx(storage_.get());
      auto s = cuckoo_->CompactTailSlice(ctx, key, &cursor, budget, &res, write_hook);
      slices++;
      if (!s.ok() || res.outcome != redis::CuckooCompactionOutcome::kInProgress) {
        break;
      }
    }
    if (slices_run) *slices_run = slices;
    return res;
  }

  std::unique_ptr<redis::CuckooChain> cuckoo_;
  std::unique_ptr<redis::Database> db_;
};

TEST_F(CuckooCompactionTest, FastPathDeleteCollapsesFiltersAndPreservesTTL) {
  ASSERT_TRUE(cuckoo_->Reserve(*ctx_, key_, 64, 2, 20, 2, 128).ok());
  std::vector<std::string> items;
  for (int i = 0; i < 400; ++i) {
    std::string item = "fp_item_" + std::to_string(i);
    bool added = false;
    ASSERT_TRUE(cuckoo_->Add(*ctx_, key_, item, &added).ok());
    ASSERT_TRUE(added);
    items.push_back(item);
  }

  auto meta_before = loadMetadata(key_);
  ASSERT_GE(meta_before.n_filters, 3);

  uint64_t expire_ts = util::GetTimeStampMS() + 600000;
  ASSERT_TRUE(db_->Expire(*ctx_, key_, expire_ts).ok());
  meta_before = loadMetadata(key_);
  ASSERT_EQ(meta_before.expire, expire_ts);

  bool saw_fast_path = false;
  for (size_t i = 0; i < items.size(); ++i) {
    engine::Context ctx(storage_.get());
    redis::CuckooDeleteResult del_res;
    ASSERT_TRUE(cuckoo_->Delete(ctx, key_, items[i], &del_res).ok());
    ASSERT_TRUE(del_res.deleted);
    if (i + 1 == items.size()) {
      EXPECT_TRUE(del_res.fast_path_shrunk);
      EXPECT_EQ(del_res.n_filters, 1);
      EXPECT_EQ(del_res.size, 0u);
      saw_fast_path = true;
    } else {
      EXPECT_FALSE(del_res.fast_path_shrunk);
    }
  }
  ASSERT_TRUE(saw_fast_path);

  auto meta_after = loadMetadata(key_);
  EXPECT_EQ(meta_after.n_filters, 1);
  EXPECT_EQ(meta_after.size, 0u);
  EXPECT_EQ(meta_after.num_deleted_items, items.size());
  EXPECT_EQ(meta_after.version, meta_before.version);
  EXPECT_EQ(meta_after.expire, expire_ts);
  verifyPhysicalInvariants(key_, {});
}

TEST_F(CuckooCompactionTest, DuplicateFingerprintsPreservedOnRelocation) {
  for (uint16_t max_kicks : {static_cast<uint16_t>(0), static_cast<uint16_t>(8)}) {
    std::string k = key_ + "_kick_" + std::to_string(max_kicks);
    ASSERT_TRUE(cuckoo_->Reserve(*ctx_, k, 64, 2, 20, 2, 128).ok());

    std::vector<std::string> fillers;
    for (int i = 0; i < 120; ++i) {
      std::string item = "fill_" + std::to_string(i);
      bool added = false;
      ASSERT_TRUE(cuckoo_->Add(*ctx_, k, item, &added).ok());
      ASSERT_TRUE(added);
      fillers.push_back(item);
    }

    auto meta = loadMetadata(k);
    ASSERT_GE(meta.n_filters, 2);

    // Add duplicate item 4 times while n_filters >= 2 so copies land in the tail filter.
    const std::string dup_item = "duplicate_target_item";
    for (int c = 0; c < 4; ++c) {
      bool added = false;
      ASSERT_TRUE(cuckoo_->Add(*ctx_, k, dup_item, &added).ok());
      ASSERT_TRUE(added);
    }

    uint64_t count_before = 0;
    ASSERT_TRUE(cuckoo_->Count(*ctx_, k, dup_item, &count_before).ok());
    ASSERT_GE(count_before, 4u);

    // Delete 85% of fillers so older layer has ample room for all 4 copies.
    std::vector<std::string> live_items;
    for (size_t i = 0; i < fillers.size(); ++i) {
      if (i % 7 != 0) {
        bool deleted = false;
        ASSERT_TRUE(cuckoo_->Delete(*ctx_, k, fillers[i], &deleted).ok());
        ASSERT_TRUE(deleted);
      } else {
        live_items.push_back(fillers[i]);
      }
    }
    live_items.push_back(dup_item);

    auto pre_meta = loadMetadata(k);
    ASSERT_GE(pre_meta.n_filters, 2);

    redis::CuckooCompactionBudget budget;
    budget.max_kick_steps = max_kicks;
    budget.max_slots_per_slice = 32;
    auto res = runCompactionToTerminal(k, budget);
    EXPECT_EQ(res.outcome, redis::CuckooCompactionOutcome::kShrunk);

    auto post_meta = loadMetadata(k);
    EXPECT_EQ(post_meta.n_filters, 1);
    EXPECT_EQ(post_meta.size, pre_meta.size);
    EXPECT_EQ(post_meta.num_deleted_items, pre_meta.num_deleted_items);
    EXPECT_EQ(post_meta.version, pre_meta.version);
    verifyPhysicalInvariants(k, live_items);

    uint64_t count_after = 0;
    ASSERT_TRUE(cuckoo_->Count(*ctx_, k, dup_item, &count_after).ok());
    EXPECT_EQ(count_after, count_before);

    // Sequential deletes must succeed exactly count_before times (no dedup occurred).
    for (uint64_t c = 0; c < count_before; ++c) {
      bool deleted = false;
      ASSERT_TRUE(cuckoo_->Delete(*ctx_, k, dup_item, &deleted).ok());
      ASSERT_TRUE(deleted) << "delete #" << c << " failed";
    }
    bool extra_deleted = false;
    ASSERT_TRUE(cuckoo_->Delete(*ctx_, k, dup_item, &extra_deleted).ok());
    EXPECT_FALSE(extra_deleted);
  }
}

TEST_F(CuckooCompactionTest, AlternateBucketSlotInTailRelocatesCorrectly) {
  ASSERT_TRUE(cuckoo_->Reserve(*ctx_, key_, 32, 2, 20, 2, 64).ok());

  // Force expansion to 2 layers.
  std::vector<std::string> fillers;
  for (int i = 0; i < 80; ++i) {
    std::string item = "alt_fill_" + std::to_string(i);
    bool added = false;
    ASSERT_TRUE(cuckoo_->Add(*ctx_, key_, item, &added).ok());
    ASSERT_TRUE(added);
    fillers.push_back(item);
  }
  auto meta = loadMetadata(key_);
  ASSERT_EQ(meta.n_filters, 2);

  // Delete all items except one, then manually place a known item's fingerprint strictly in its
  // alternate bucket in tail filter F1 (simulating a post-kick-out slot in F1).
  for (const auto &f : fillers) {
    bool deleted = false;
    ASSERT_TRUE(cuckoo_->Delete(*ctx_, key_, f, &deleted).ok());
  }
  // Re-expand cleanly to 2 layers via metadata + direct page write of 1 item in F1's alternate bucket.
  const std::string target_item = "alt_bucket_probe_item";
  uint64_t hash = redis::CuckooFilterHelper::Hash(target_item);
  uint8_t fp = redis::CuckooFilterHelper::GenerateFingerprint(hash);

  uint32_t n0 = 0, n1 = 0;
  ASSERT_TRUE(
      redis::CuckooFilterHelper::GetFilterNumBuckets(meta.base_capacity, meta.expansion, meta.bucket_size, 0, &n0)
          .ok());
  ASSERT_TRUE(
      redis::CuckooFilterHelper::GetFilterNumBuckets(meta.base_capacity, meta.expansion, meta.bucket_size, 1, &n1)
          .ok());
  uint32_t b1_in_f1 = static_cast<uint32_t>(hash % n1);
  uint32_t b2_in_f1 = redis::CuckooFilterHelper::GetAltBucketIndex(b1_in_f1, fp, n1);
  ASSERT_NE(b1_in_f1, b2_in_f1);

  {
    engine::Context ctx(storage_.get());
    std::string ns_key = db_->AppendNamespacePrefix(key_);
    CuckooChainMetadata m = loadMetadata(key_);
    m.n_filters = 2;
    m.size = 1;
    redis::CuckooPageCache pages(storage_.get(), ctx, ns_key, storage_->IsSlotIdEncoded(), m.version, m.bucket_size,
                                 m.page_size);
    ASSERT_TRUE(pages.SetBucketSlot(1, n1, b2_in_f1, 1, fp).ok());
    auto batch = storage_->GetWriteBatchBase();
    ASSERT_TRUE(pages.WriteBackDirtyPages(batch.Get()).ok());
    std::string meta_bytes;
    m.Encode(&meta_bytes);
    ASSERT_TRUE(batch->Put(storage_->GetCFHandle(ColumnFamilyID::Metadata), ns_key, meta_bytes).ok());
    ASSERT_TRUE(storage_->Write(ctx, storage_->DefaultWriteOptions(), batch->GetWriteBatch()).ok());
  }

  bool exists_before = false;
  ASSERT_TRUE(cuckoo_->Exists(*ctx_, key_, target_item, &exists_before).ok());
  ASSERT_TRUE(exists_before);

  redis::CuckooCompactionBudget budget;
  budget.max_kick_steps = 0;
  auto res = runCompactionToTerminal(key_, budget);
  EXPECT_EQ(res.outcome, redis::CuckooCompactionOutcome::kShrunk);

  auto post_meta = loadMetadata(key_);
  EXPECT_EQ(post_meta.n_filters, 1);
  EXPECT_EQ(post_meta.size, 1u);
  verifyPhysicalInvariants(key_, {target_item});

  bool deleted = false;
  ASSERT_TRUE(cuckoo_->Delete(*ctx_, key_, target_item, &deleted).ok());
  EXPECT_TRUE(deleted);
  bool exists_after = true;
  ASSERT_TRUE(cuckoo_->Exists(*ctx_, key_, target_item, &exists_after).ok());
  EXPECT_FALSE(exists_after);
}

TEST_F(CuckooCompactionTest, ChainedMultiLayerShrinkBothExpansionsAndMicroSliceResume) {
  for (uint16_t expansion : {static_cast<uint16_t>(1), static_cast<uint16_t>(2)}) {
    std::string k = key_ + "_exp_" + std::to_string(expansion);
    ASSERT_TRUE(cuckoo_->Reserve(*ctx_, k, 64, 2, 20, expansion, 64).ok());

    std::vector<std::string> items;
    int count = (expansion == 1) ? 260 : 520;
    for (int i = 0; i < count; ++i) {
      std::string item = "chain_" + std::to_string(expansion) + "_" + std::to_string(i);
      bool added = false;
      ASSERT_TRUE(cuckoo_->Add(*ctx_, k, item, &added).ok());
      ASSERT_TRUE(added);
      items.push_back(item);
    }

    auto meta_before = loadMetadata(k);
    ASSERT_GE(meta_before.n_filters, 3);

    uint64_t expire_ts = util::GetTimeStampMS() + 900000;
    ASSERT_TRUE(db_->Expire(*ctx_, k, expire_ts).ok());
    meta_before = loadMetadata(k);

    // Keep ~10% of items so all layers can collapse cleanly to 1.
    std::vector<std::string> live_items;
    for (size_t i = 0; i < items.size(); ++i) {
      if (i % 10 == 0) {
        live_items.push_back(items[i]);
      } else {
        bool deleted = false;
        ASSERT_TRUE(cuckoo_->Delete(*ctx_, k, items[i], &deleted).ok());
        ASSERT_TRUE(deleted);
      }
    }

    // Force tiny micro-slices (pause inside a source page and across multiple pages).
    redis::CuckooCompactionBudget budget;
    budget.max_slots_per_slice = 8;
    budget.max_source_pages_per_slice = 1;
    budget.max_kick_steps = 8;

    redis::CuckooCompactionCursor cursor;
    redis::CuckooCompactionSliceResult res;
    int slices = 0;
    bool saw_intra_page_resume = false;
    while (slices < 5000) {
      engine::Context ctx(storage_.get());
      ASSERT_TRUE(cuckoo_->CompactTailSlice(ctx, k, &cursor, budget, &res).ok());
      slices++;
      // Every intermediate slice commit must preserve 100% physical & membership invariants.
      verifyPhysicalInvariants(k, live_items);
      if (res.outcome == redis::CuckooCompactionOutcome::kInProgress) {
        if (cursor.next_slot_offset > 0) saw_intra_page_resume = true;
      } else {
        break;
      }
    }

    EXPECT_GT(slices, 3);
    EXPECT_TRUE(saw_intra_page_resume);
    EXPECT_EQ(res.outcome, redis::CuckooCompactionOutcome::kShrunk);

    auto meta_after = loadMetadata(k);
    EXPECT_EQ(meta_after.n_filters, 1);
    EXPECT_EQ(meta_after.size, live_items.size());
    EXPECT_EQ(meta_after.num_deleted_items, items.size() - live_items.size());
    EXPECT_EQ(meta_after.version, meta_before.version);
    EXPECT_EQ(meta_after.expire, expire_ts);
    verifyPhysicalInvariants(k, live_items);
  }
}

TEST_F(CuckooCompactionTest, BoundedKickOutSucceedsWherePureDirectBlocksAndRollsBackWhenFull) {
  // Part 1: Deterministic fixture where F0's {b1, b2} for tail item are full, while an alternate bucket in F0 is free.
  ASSERT_TRUE(cuckoo_->Reserve(*ctx_, key_, 16, 2, 20, 2, 64).ok());
  auto meta = loadMetadata(key_);
  uint32_t n0 = 0, n1 = 0;
  ASSERT_TRUE(
      redis::CuckooFilterHelper::GetFilterNumBuckets(meta.base_capacity, meta.expansion, meta.bucket_size, 0, &n0)
          .ok());
  ASSERT_TRUE(
      redis::CuckooFilterHelper::GetFilterNumBuckets(meta.base_capacity, meta.expansion, meta.bucket_size, 1, &n1)
          .ok());

  const std::string tail_item = "kick_needed_item";
  uint64_t h = redis::CuckooFilterHelper::Hash(tail_item);
  uint8_t fp = redis::CuckooFilterHelper::GenerateFingerprint(h);
  uint32_t b1_0 = static_cast<uint32_t>(h % n0);
  uint32_t b2_0 = redis::CuckooFilterHelper::GetAltBucketIndex(b1_0, fp, n0);
  uint32_t b1_1 = static_cast<uint32_t>(h % n1);

  // Pick a distinct occupant fingerprint whose alt bucket from b1_0 is neither b1_0 nor b2_0.
  uint8_t occ_fp = (fp == 1) ? 2 : 1;
  while (true) {
    uint32_t occ_alt = redis::CuckooFilterHelper::GetAltBucketIndex(b1_0, occ_fp, n0);
    if (occ_alt != b1_0 && occ_alt != b2_0) break;
    occ_fp = static_cast<uint8_t>((occ_fp % 255) + 1);
  }

  {
    engine::Context ctx(storage_.get());
    std::string ns_key = db_->AppendNamespacePrefix(key_);
    meta.n_filters = 2;
    meta.size = 5;  // 2 in b1_0, 2 in b2_0, 1 in tail F1
    redis::CuckooPageCache pages(storage_.get(), ctx, ns_key, storage_->IsSlotIdEncoded(), meta.version,
                                 meta.bucket_size, meta.page_size);
    ASSERT_TRUE(pages.SetBucketSlot(0, n0, b1_0, 0, occ_fp).ok());
    ASSERT_TRUE(pages.SetBucketSlot(0, n0, b1_0, 1, occ_fp).ok());
    ASSERT_TRUE(pages.SetBucketSlot(0, n0, b2_0, 0, occ_fp).ok());
    ASSERT_TRUE(pages.SetBucketSlot(0, n0, b2_0, 1, occ_fp).ok());
    ASSERT_TRUE(pages.SetBucketSlot(1, n1, b1_1, 0, fp).ok());

    auto batch = storage_->GetWriteBatchBase();
    ASSERT_TRUE(pages.WriteBackDirtyPages(batch.Get()).ok());
    std::string meta_bytes;
    meta.Encode(&meta_bytes);
    ASSERT_TRUE(batch->Put(storage_->GetCFHandle(ColumnFamilyID::Metadata), ns_key, meta_bytes).ok());
    ASSERT_TRUE(storage_->Write(ctx, storage_->DefaultWriteOptions(), batch->GetWriteBatch()).ok());
  }

  // Pure Direct (max_kick_steps = 0) must fail with kNoProgress and leave pages intact.
  auto pages_before = snapshotFilterPages(key_, meta);
  redis::CuckooCompactionBudget direct_budget;
  direct_budget.max_kick_steps = 0;
  auto direct_res = runCompactionToTerminal(key_, direct_budget);
  EXPECT_EQ(direct_res.outcome, redis::CuckooCompactionOutcome::kNoProgress);
  EXPECT_EQ(loadMetadata(key_).n_filters, 2);
  EXPECT_EQ(snapshotFilterPages(key_, meta), pages_before);

  // Bounded Kick-Out (max_kick_steps = 8) must kick occ_fp to its free alt bucket and shrink 2 -> 1!
  redis::CuckooCompactionBudget kick_budget;
  kick_budget.max_kick_steps = 8;
  auto kick_res = runCompactionToTerminal(key_, kick_budget);
  EXPECT_EQ(kick_res.outcome, redis::CuckooCompactionOutcome::kShrunk);
  EXPECT_EQ(loadMetadata(key_).n_filters, 1);
  verifyPhysicalInvariants(key_, {tail_item});

  // Part 2: Completely full F0 -> bounded kick-out must roll back all mutations cleanly (byte-for-byte identical).
  std::string full_key = key_ + "_full_rollback";
  ASSERT_TRUE(cuckoo_->Reserve(*ctx_, full_key, 16, 2, 20, 2, 64).ok());
  auto full_meta = loadMetadata(full_key);
  {
    engine::Context ctx(storage_.get());
    std::string ns_key = db_->AppendNamespacePrefix(full_key);
    full_meta.n_filters = 2;
    full_meta.size = static_cast<uint64_t>(n0) * full_meta.bucket_size + 1;
    redis::CuckooPageCache pages(storage_.get(), ctx, ns_key, storage_->IsSlotIdEncoded(), full_meta.version,
                                 full_meta.bucket_size, full_meta.page_size);
    for (uint32_t b = 0; b < n0; ++b) {
      for (uint32_t s = 0; s < full_meta.bucket_size; ++s) {
        uint8_t fill_fp = static_cast<uint8_t>(((b * 7 + s * 13) % 254) + 1);
        ASSERT_TRUE(pages.SetBucketSlot(0, n0, b, s, fill_fp).ok());
      }
    }
    ASSERT_TRUE(pages.SetBucketSlot(1, n1, b1_1, 0, fp).ok());
    auto batch = storage_->GetWriteBatchBase();
    ASSERT_TRUE(pages.WriteBackDirtyPages(batch.Get()).ok());
    std::string meta_bytes;
    full_meta.Encode(&meta_bytes);
    ASSERT_TRUE(batch->Put(storage_->GetCFHandle(ColumnFamilyID::Metadata), ns_key, meta_bytes).ok());
    ASSERT_TRUE(storage_->Write(ctx, storage_->DefaultWriteOptions(), batch->GetWriteBatch()).ok());
  }

  auto full_pages_before = snapshotFilterPages(full_key, full_meta);
  auto full_res = runCompactionToTerminal(full_key, kick_budget);
  EXPECT_EQ(full_res.outcome, redis::CuckooCompactionOutcome::kNoProgress);
  EXPECT_EQ(loadMetadata(full_key).n_filters, 2);
  EXPECT_EQ(snapshotFilterPages(full_key, full_meta), full_pages_before);
  verifyPhysicalInvariants(full_key, {tail_item});
}

TEST_F(CuckooCompactionTest, HardByteCapReturnsBudgetExceededWithoutAdvancingCursor) {
  ASSERT_TRUE(cuckoo_->Reserve(*ctx_, key_, 64, 2, 20, 2, 256).ok());
  for (int i = 0; i < 120; ++i) {
    bool added = false;
    ASSERT_TRUE(cuckoo_->Add(*ctx_, key_, "cap_item_" + std::to_string(i), &added).ok());
  }
  ASSERT_GE(loadMetadata(key_).n_filters, 2);

  redis::CuckooCompactionBudget tiny_budget;
  tiny_budget.max_cached_bytes = 32;  // Smaller than a single page
  tiny_budget.max_dirty_bytes = 32;
  tiny_budget.max_write_batch_bytes = 32;

  redis::CuckooCompactionCursor cursor;
  redis::CuckooCompactionSliceResult res;
  engine::Context ctx(storage_.get());
  ASSERT_TRUE(cuckoo_->CompactTailSlice(ctx, key_, &cursor, tiny_budget, &res).ok());
  EXPECT_EQ(res.outcome, redis::CuckooCompactionOutcome::kBudgetExceeded);
  EXPECT_EQ(cursor.next_page_index, 0u);
  EXPECT_EQ(cursor.next_slot_offset, 0u);
}

TEST_F(CuckooCompactionTest, WritePhase1AndPhase2FailureRollbackAndRetryRecovery) {
  ASSERT_TRUE(cuckoo_->Reserve(*ctx_, key_, 64, 2, 20, 2, 64).ok());
  std::vector<std::string> early_items;
  std::vector<std::string> tail_items;
  for (int i = 0; i < 120; ++i) {
    std::string item = "wf_item_" + std::to_string(i);
    uint16_t filters_before = loadMetadata(key_).n_filters;
    bool added = false;
    ASSERT_TRUE(cuckoo_->Add(*ctx_, key_, item, &added).ok());
    if (filters_before == 1 && loadMetadata(key_).n_filters == 1) {
      early_items.push_back(item);
    } else {
      tail_items.push_back(item);
    }
  }
  ASSERT_GE(loadMetadata(key_).n_filters, 2);
  ASSERT_FALSE(tail_items.empty());

  // Delete early items (making space in F0) while keeping tail_items live in F1 so Write 1 definitely has dirty pages.
  std::vector<std::string> live_items = tail_items;
  for (size_t i = 0; i < early_items.size(); ++i) {
    if (i % 10 == 0) {
      live_items.push_back(early_items[i]);
    } else {
      bool deleted = false;
      ASSERT_TRUE(cuckoo_->Delete(*ctx_, key_, early_items[i], &deleted).ok());
    }
  }
  ASSERT_GE(loadMetadata(key_).n_filters, 2);
  auto meta_before = loadMetadata(key_);

  // Phase 1 write failure: cursor must NOT advance when Write 1 fails, DB unchanged.
  redis::CuckooCompactionBudget full_slice_budget;
  full_slice_budget.max_slots_per_slice = 100000;
  full_slice_budget.max_source_pages_per_slice = 10000;
  full_slice_budget.max_target_probes_per_slice = 100000;
  full_slice_budget.soft_time_budget_us = 0;
  full_slice_budget.max_kick_steps = 8;

  redis::CuckooCompactionCursor cursor;
  redis::CuckooCompactionSliceResult res;
  {
    engine::Context ctx(storage_.get());
    auto s = cuckoo_->CompactTailSlice(ctx, key_, &cursor, full_slice_budget, &res, [](int phase) {
      return phase == 1 ? rocksdb::Status::IOError("injected write1 error") : rocksdb::Status::OK();
    });
    EXPECT_TRUE(s.IsIOError());
    EXPECT_EQ(res.outcome, redis::CuckooCompactionOutcome::kError);
    EXPECT_EQ(cursor.next_page_index, 0u);
    EXPECT_EQ(cursor.next_slot_offset, 0u);
  }
  EXPECT_EQ(loadMetadata(key_).n_filters, meta_before.n_filters);
  verifyPhysicalInvariants(key_, live_items);

  // Phase 2 (n_filters--) write failure: must report kError (NOT kShrunk), n_filters stays unchanged,
  // and subsequent retry cleanly shrinks.
  cursor = redis::CuckooCompactionCursor{};
  {
    engine::Context ctx(storage_.get());
    auto s = cuckoo_->CompactTailSlice(ctx, key_, &cursor, full_slice_budget, &res, [](int phase) {
      return phase == 2 ? rocksdb::Status::IOError("injected write2 error") : rocksdb::Status::OK();
    });
    EXPECT_TRUE(s.IsIOError());
    EXPECT_EQ(res.outcome, redis::CuckooCompactionOutcome::kError);
    EXPECT_EQ(cursor.layers_shrunk, 0u);
  }
  EXPECT_EQ(loadMetadata(key_).n_filters, meta_before.n_filters);
  verifyPhysicalInvariants(key_, live_items);

  // Retry without error hook: tail is already empty from Write 1, so Write 2 completes cleanly.
  auto retry_res = runCompactionToTerminal(key_, full_slice_budget);
  EXPECT_EQ(retry_res.outcome, redis::CuckooCompactionOutcome::kShrunk);
  EXPECT_EQ(loadMetadata(key_).n_filters, 1);
  verifyPhysicalInvariants(key_, live_items);
}

TEST_F(CuckooCompactionTest, ConcurrentAddToEarlierTailPageInterceptedByFreshSnapshotVerify) {
  for (bool txn_ctx : {true, false}) {
    config_.txn_context_enabled = txn_ctx;
    std::string k = key_ + (txn_ctx ? "_txn_on" : "_txn_off");

    ASSERT_TRUE(cuckoo_->Reserve(*ctx_, k, 64, 2, 20, 2, 64).ok());
    std::vector<std::string> items;
    for (int i = 0; i < 120; ++i) {
      std::string item = "conc_item_" + std::to_string(i);
      bool added = false;
      ASSERT_TRUE(cuckoo_->Add(*ctx_, k, item, &added).ok());
      items.push_back(item);
    }
    std::vector<std::string> live_items;
    for (size_t i = 0; i < items.size(); ++i) {
      if (i % 5 == 0) {
        live_items.push_back(items[i]);
      } else {
        bool deleted = false;
        ASSERT_TRUE(cuckoo_->Delete(*ctx_, k, items[i], &deleted).ok());
      }
    }
    auto meta = loadMetadata(k);
    ASSERT_EQ(meta.n_filters, 2);

    // Run 1 small slice to advance past page 0.
    redis::CuckooCompactionBudget small_budget;
    small_budget.max_source_pages_per_slice = 1;
    small_budget.max_slots_per_slice = 1000;
    small_budget.max_kick_steps = 8;

    redis::CuckooCompactionCursor cursor;
    redis::CuckooCompactionSliceResult res;
    {
      engine::Context ctx(storage_.get());
      ASSERT_TRUE(cuckoo_->CompactTailSlice(ctx, k, &cursor, small_budget, &res).ok());
      ASSERT_EQ(res.outcome, redis::CuckooCompactionOutcome::kInProgress);
      ASSERT_GE(cursor.next_page_index, 1u);
    }

    // Simulate concurrent CF.ADD landing on page 0 of tail filter F1 (before cursor.next_page_index).
    uint32_t n1 = 0;
    ASSERT_TRUE(
        redis::CuckooFilterHelper::GetFilterNumBuckets(meta.base_capacity, meta.expansion, meta.bucket_size, 1, &n1)
            .ok());
    uint32_t bpp = redis::CuckooPageCache::GetBucketsPerPage(meta.page_size, meta.bucket_size);
    std::string injected_item;
    for (int probe = 0; probe < 10000; ++probe) {
      std::string cand = "injected_earlier_" + std::to_string(probe);
      uint64_t h = redis::CuckooFilterHelper::Hash(cand);
      uint32_t b1 = static_cast<uint32_t>(h % n1);
      if (redis::CuckooPageCache::GetPageIndex(b1, bpp) == 0) {
        injected_item = cand;
        break;
      }
    }
    ASSERT_FALSE(injected_item.empty());
    {
      engine::Context ctx(storage_.get());
      bool added = false;
      ASSERT_TRUE(cuckoo_->Add(ctx, k, injected_item, &added).ok());
      ASSERT_TRUE(added);
      live_items.push_back(injected_item);
    }

    // Finish remaining slices from cursor.next_page_index >= 1 to end of F1.
    // Same-lock fresh-snapshot Seek(tail_prefix) MUST see page 0 and refuse to shrink.
    redis::CuckooCompactionBudget finish_budget;
    finish_budget.max_slots_per_slice = 100000;
    finish_budget.max_source_pages_per_slice = 10000;
    finish_budget.soft_time_budget_us = 0;
    finish_budget.max_kick_steps = 8;

    {
      engine::Context ctx(storage_.get());
      ASSERT_TRUE(cuckoo_->CompactTailSlice(ctx, k, &cursor, finish_budget, &res).ok());
    }
    EXPECT_EQ(res.outcome, redis::CuckooCompactionOutcome::kNoProgress);
    EXPECT_TRUE(res.tail_blocked);
    EXPECT_EQ(loadMetadata(k).n_filters, 2);
    verifyPhysicalInvariants(k, live_items);
  }
}

TEST_F(CuckooCompactionTest, VersionMismatchAndTTLExpiryCancelCompaction) {
  ASSERT_TRUE(cuckoo_->Reserve(*ctx_, key_, 64, 2, 20, 2, 64).ok());
  for (int i = 0; i < 120; ++i) {
    bool added = false;
    ASSERT_TRUE(cuckoo_->Add(*ctx_, key_, "ver_item_" + std::to_string(i), &added).ok());
  }
  ASSERT_GE(loadMetadata(key_).n_filters, 2);

  redis::CuckooCompactionBudget small_budget;
  small_budget.max_slots_per_slice = 4;
  redis::CuckooCompactionCursor cursor;
  redis::CuckooCompactionSliceResult res;
  {
    engine::Context ctx(storage_.get());
    ASSERT_TRUE(cuckoo_->CompactTailSlice(ctx, key_, &cursor, small_budget, &res).ok());
    ASSERT_TRUE(cursor.initialized);
  }

  // Delete and recreate key -> version changes.
  ASSERT_TRUE(db_->Del(*ctx_, key_).ok());
  ASSERT_TRUE(cuckoo_->Reserve(*ctx_, key_, 64, 2, 20, 2, 64).ok());
  for (int i = 0; i < 120; ++i) {
    bool added = false;
    ASSERT_TRUE(cuckoo_->Add(*ctx_, key_, "new_ver_item_" + std::to_string(i), &added).ok());
  }
  auto new_meta = loadMetadata(key_);
  ASSERT_NE(new_meta.version, cursor.expected_version);

  {
    engine::Context ctx(storage_.get());
    ASSERT_TRUE(cuckoo_->CompactTailSlice(ctx, key_, &cursor, small_budget, &res).ok());
    EXPECT_EQ(res.outcome, redis::CuckooCompactionOutcome::kCancelled);
  }

  // TTL expiration -> returns kCancelled.
  ASSERT_TRUE(db_->Expire(*ctx_, key_, 1).ok());  // Already expired timestamp (1 ms since epoch).
  redis::CuckooCompactionCursor fresh_cursor;
  {
    engine::Context ctx(storage_.get());
    ASSERT_TRUE(cuckoo_->CompactTailSlice(ctx, key_, &fresh_cursor, small_budget, &res).ok());
    EXPECT_EQ(res.outcome, redis::CuckooCompactionOutcome::kCancelled);
  }
}

TEST_F(CuckooCompactionTest, WriteBatchExtractorSucceedsOnCompactionWithTTL) {
  ASSERT_TRUE(cuckoo_->Reserve(*ctx_, key_, 64, 2, 20, 2, 64).ok());
  std::vector<std::string> items;
  for (int i = 0; i < 120; ++i) {
    std::string item = "wal_item_" + std::to_string(i);
    bool added = false;
    ASSERT_TRUE(cuckoo_->Add(*ctx_, key_, item, &added).ok());
    items.push_back(item);
  }
  for (size_t i = 0; i < items.size(); ++i) {
    if (i % 6 != 0) {
      bool deleted = false;
      ASSERT_TRUE(cuckoo_->Delete(*ctx_, key_, items[i], &deleted).ok());
    }
  }
  uint64_t expire_ts = util::GetTimeStampMS() + 600000;
  ASSERT_TRUE(db_->Expire(*ctx_, key_, expire_ts).ok());

  rocksdb::SequenceNumber seq_before = storage_->LatestSeqNumber();
  redis::CuckooCompactionBudget budget;
  budget.max_kick_steps = 8;
  auto res = runCompactionToTerminal(key_, budget);
  ASSERT_EQ(res.outcome, redis::CuckooCompactionOutcome::kShrunk);
  rocksdb::SequenceNumber seq_after = storage_->LatestSeqNumber();
  ASSERT_GT(seq_after, seq_before);

  // Iterate WAL batches written by compaction and verify WriteBatchExtractor does not fail.
  std::unique_ptr<rocksdb::TransactionLogIterator> wal_iter;
  ASSERT_TRUE(storage_->GetWALIter(seq_before + 1, &wal_iter).IsOK());
  int batches_checked = 0;
  for (; wal_iter->Valid(); wal_iter->Next()) {
    auto batch_res = wal_iter->GetBatch();
    if (batch_res.sequence > seq_after) break;
    WriteBatchExtractor extractor(storage_->IsSlotIdEncoded(), -1, true);
    ASSERT_TRUE(batch_res.writeBatchPtr->Iterate(&extractor).ok())
        << "WriteBatchExtractor failed on compaction batch seq=" << batch_res.sequence;
    batches_checked++;
  }
  EXPECT_GE(batches_checked, 1);
}

class CuckooCompactionManagerServerTest : public TestBase {
 protected:
  void SetUp() override {
    server_ = std::make_unique<Server>(storage_.get(), storage_->GetConfig());
    // Stop Server's worker/cron threads if not started; use dedicated TaskRunner or start TaskRunner cleanly.
  }

  void TearDown() override {
    if (server_) {
      server_->Stop();
      server_->Join();
      server_.reset();
    }
  }

  void createShrinkableFilter(const std::string &ns, const std::string &key, std::vector<std::string> *live_items) {
    redis::CuckooChain cf(storage_.get(), ns);
    engine::Context ctx(storage_.get());
    ASSERT_TRUE(cf.Reserve(ctx, key, 64, 2, 20, 2, 64).ok());
    std::vector<std::string> all;
    for (int i = 0; i < 120; ++i) {
      std::string item = "mgr_" + key + "_" + std::to_string(i);
      bool added = false;
      ASSERT_TRUE(cf.Add(ctx, key, item, &added).ok());
      all.push_back(item);
    }
    live_items->clear();
    for (size_t i = 0; i < all.size(); ++i) {
      if (i % 8 == 0) {
        live_items->push_back(all[i]);
      } else {
        bool deleted = false;
        ASSERT_TRUE(cf.Delete(ctx, key, all[i], &deleted).ok());
      }
    }
  }

  bool driveCronUntilDone(CuckooCompactionManager &mgr, uint64_t token, std::chrono::milliseconds timeout,
                          redis::CuckooCompactionOutcome *outcome) {
    auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
      if (auto res = mgr.GetRequestOutcome(token); res.has_value()) {
        if (outcome) *outcome = *res;
        return true;
      }
      mgr.OnCronTick();
      if (mgr.WaitForRequest(token, std::chrono::milliseconds(10), outcome)) {
        return true;
      }
    }
    return mgr.WaitForRequest(token, std::chrono::milliseconds(1), outcome);
  }

  std::unique_ptr<Server> server_;
};

TEST_F(CuckooCompactionManagerServerTest, ManualEnqueueAndNamespaceIsolationAndQueueFullFallback) {
  TaskRunner small_runner(/*n_threads=*/1, /*max_queue_size=*/1);
  ASSERT_TRUE(small_runner.Start().IsOK());

  CuckooCompactionConfig cfg;
  cfg.slice_budget.max_slots_per_slice = 16;
  cfg.slice_budget.max_kick_steps = 8;
  CuckooCompactionManager mgr(server_.get(), &small_runner, cfg);

  std::vector<std::string> live_a, live_b;
  createShrinkableFilter("ns_a", "key_a", &live_a);
  createShrinkableFilter("ns_b", "key_b", &live_b);

  // Block the single-worker runner with a barrier and fill its 1-slot queue so TryPublish fails.
  std::promise<void> entered_barrier;
  std::promise<void> release_barrier;
  auto release_future = release_barrier.get_future().share();
  ASSERT_TRUE(small_runner
                  .TryPublish([&]() {
                    entered_barrier.set_value();
                    release_future.wait();
                  })
                  .IsOK());
  entered_barrier.get_future().wait();

  // Fill the single remaining queue slot with a no-op task so TryPublish returns NotOK.
  ASSERT_TRUE(small_runner.TryPublish([]() {}).IsOK());

  uint64_t tok_a = 0, tok_b = 0;
  ASSERT_TRUE(mgr.EnqueueManual("ns_a", "key_a", &tok_a).IsOK());
  ASSERT_TRUE(mgr.EnqueueManual("ns_b", "key_b", &tok_b).IsOK());

  // EnqueueManual must NOT deadlock; key_a fell back to pending after TryPublish failed.
  auto stats_while_blocked = mgr.GetStats();
  EXPECT_GE(stats_while_blocked.queue_full_retries, 1u);
  EXPECT_EQ(stats_while_blocked.pending_count, 2u);

  // Invalidate ns_a only: tok_a must become kCancelled, while key_b remains pending.
  mgr.InvalidateNamespace("ns_a");
  auto out_a = mgr.GetRequestOutcome(tok_a);
  ASSERT_TRUE(out_a.has_value());
  EXPECT_EQ(*out_a, redis::CuckooCompactionOutcome::kCancelled);
  EXPECT_FALSE(mgr.GetRequestOutcome(tok_b).has_value());

  // Unblock runner and drive cron ticks until key_b finishes all slices with kShrunk!
  release_barrier.set_value();
  redis::CuckooCompactionOutcome out_b = redis::CuckooCompactionOutcome::kError;
  ASSERT_TRUE(driveCronUntilDone(mgr, tok_b, std::chrono::seconds(5), &out_b));
  EXPECT_EQ(out_b, redis::CuckooCompactionOutcome::kShrunk);

  // Verify key_b actually shrank to 1 filter while key_a stayed untouched (>= 2 filters).
  {
    redis::CuckooChain cf_a(storage_.get(), "ns_a");
    redis::CuckooChain cf_b(storage_.get(), "ns_b");
    engine::Context ctx(storage_.get());
    redis::CuckooFilterInfo info_a, info_b;
    ASSERT_TRUE(cf_a.Info(ctx, "key_a", &info_a).ok());
    ASSERT_TRUE(cf_b.Info(ctx, "key_b", &info_b).ok());
    EXPECT_GE(info_a.n_filters, 2);
    EXPECT_EQ(info_b.n_filters, 1);
  }

  mgr.Stop();
  small_runner.Cancel();
  auto _ = small_runner.Join();
}

TEST_F(CuckooCompactionManagerServerTest, WorkExclusivityGuardSerializesCompactionSlices) {
  TaskRunner runner(/*n_threads=*/1, /*max_queue_size=*/64);
  ASSERT_TRUE(runner.Start().IsOK());

  CuckooCompactionConfig cfg;
  cfg.slice_budget.max_kick_steps = 8;
  CuckooCompactionManager mgr(server_.get(), &runner, cfg);

  std::vector<std::string> live;
  createShrinkableFilter(kDefaultNamespace, "excl_key", &live);

  uint64_t tok = 0;
  {
    // Hold WorkExclusivityGuard (simulating MULTI/EXEC or FLUSHDB): compaction must block on WorkConcurrencyGuard.
    auto excl = server_->WorkExclusivityGuard();
    ASSERT_TRUE(mgr.EnqueueManual(kDefaultNamespace, "excl_key", &tok).IsOK());
    std::this_thread::sleep_for(std::chrono::milliseconds(30));
    EXPECT_FALSE(mgr.GetRequestOutcome(tok).has_value());
  }

  // Once WorkExclusivityGuard is released, drive cron ticks until compaction completes.
  redis::CuckooCompactionOutcome out = redis::CuckooCompactionOutcome::kError;
  ASSERT_TRUE(driveCronUntilDone(mgr, tok, std::chrono::seconds(5), &out));
  EXPECT_EQ(out, redis::CuckooCompactionOutcome::kShrunk);

  mgr.Stop();
  runner.Cancel();
  auto _ = runner.Join();
}

TEST_F(CuckooCompactionManagerServerTest, StaleGenerationDoesNotEraseNewGenerationTask) {
  TaskRunner runner(/*n_threads=*/1, /*max_queue_size=*/64);
  ASSERT_TRUE(runner.Start().IsOK());

  CuckooCompactionConfig cfg;
  cfg.slice_budget.max_slots_per_slice = 8;
  cfg.slice_budget.max_kick_steps = 8;
  CuckooCompactionManager mgr(server_.get(), &runner, cfg);

  std::vector<std::string> live;
  createShrinkableFilter(kDefaultNamespace, "gen_key", &live);

  uint64_t tok1 = 0, tok2 = 0;
  {
    auto excl = server_->WorkExclusivityGuard();
    ASSERT_TRUE(mgr.EnqueueManual(kDefaultNamespace, "gen_key", &tok1).IsOK());
    // Wait briefly so task 1's callback is blocked on WorkConcurrencyGuard.
    std::this_thread::sleep_for(std::chrono::milliseconds(20));

    // Invalidate all (simulating FLUSHALL) and enqueue a new generation task for the exact same key!
    mgr.InvalidateAll();
    auto out1 = mgr.GetRequestOutcome(tok1);
    ASSERT_TRUE(out1.has_value());
    EXPECT_EQ(*out1, redis::CuckooCompactionOutcome::kCancelled);

    ASSERT_TRUE(mgr.EnqueueManual(kDefaultNamespace, "gen_key", &tok2).IsOK());
  }

  // Task 1 wakes up, sees stale generation, and must NOT erase Task 2! Task 2 must finish with kShrunk!
  redis::CuckooCompactionOutcome out2 = redis::CuckooCompactionOutcome::kError;
  ASSERT_TRUE(driveCronUntilDone(mgr, tok2, std::chrono::seconds(5), &out2));
  EXPECT_EQ(out2, redis::CuckooCompactionOutcome::kShrunk);

  mgr.Stop();
  runner.Cancel();
  auto _ = runner.Join();
}

TEST_F(CuckooCompactionManagerServerTest, AutoScheduleCoalescingAndCooldownBackoff) {
  TaskRunner runner(/*n_threads=*/1, /*max_queue_size=*/64);
  ASSERT_TRUE(runner.Start().IsOK());

  CuckooCompactionConfig cfg;
  cfg.debounce_window_ms = 50;
  cfg.base_cooldown_ms = 5000;
  cfg.min_new_deletes_after_failure = 10;
  cfg.slice_budget.max_kick_steps = 0;  // Force no-progress on a full older layer
  CuckooCompactionManager mgr(server_.get(), &runner, cfg);

  // Build a filter where F0 is full so compaction returns kNoProgress and enters cooldown.
  redis::CuckooChain cf(storage_.get(), kDefaultNamespace);
  {
    engine::Context ctx(storage_.get());
    ASSERT_TRUE(cf.Reserve(ctx, "cd_key", 16, 2, 20, 2, 64).ok());
    for (int i = 0; i < 60; ++i) {
      bool added = false;
      ASSERT_TRUE(cf.Add(ctx, "cd_key", "cd_item_" + std::to_string(i), &added).ok());
    }
  }

  // Trigger a manual compaction first to verify cooldown entry on kNoProgress (or auto-trigger).
  redis::CuckooDeleteResult fake_del;
  fake_del.deleted = true;
  fake_del.n_filters = 2;
  fake_del.size = 10;
  fake_del.num_deleted_items = 1;
  fake_del.base_capacity = 16;
  fake_del.bucket_size = 2;
  fake_del.expansion = 2;

  // Fixed-window coalescing: repeated calls keep single pending entry.
  EXPECT_TRUE(mgr.MaybeScheduleAfterDelete(kDefaultNamespace, "cd_key", fake_del));
  EXPECT_TRUE(mgr.MaybeScheduleAfterDelete(kDefaultNamespace, "cd_key", fake_del));
  EXPECT_EQ(mgr.GetStats().pending_count, 1u);

  // Wait past debounce_window_ms and drive cron ticks -> runs and finishes kNoProgress, setting cooldown.
  std::this_thread::sleep_for(std::chrono::milliseconds(70));
  for (int i = 0; i < 100 && mgr.GetStats().no_progress == 0; ++i) {
    mgr.OnCronTick();
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  EXPECT_EQ(mgr.GetStats().no_progress, 1u);

  // During cooldown, normal delete without empty-tail signal must be suppressed.
  fake_del.num_deleted_items = 2;
  fake_del.deleted_tail_page = false;
  EXPECT_FALSE(mgr.MaybeScheduleAfterDelete(kDefaultNamespace, "cd_key", fake_del));

  // Empty-tail signal bypasses cooldown so an emptied tail page can still be checked.
  fake_del.deleted_tail_page = true;
  EXPECT_TRUE(mgr.MaybeScheduleAfterDelete(kDefaultNamespace, "cd_key", fake_del));

  mgr.Stop();
  runner.Cancel();
  auto _ = runner.Join();
}

TEST_F(CuckooCompactionManagerServerTest, ClusterUnownedOrMigratedSlotCancelsCompaction) {
  config_.cluster_enabled = true;
  server_->Stop();
  server_->Join();
  server_ = std::make_unique<Server>(storage_.get(), &config_);

  const std::string my_id = "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx01";
  const std::string other_id = "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx02";
  ASSERT_TRUE(server_->cluster->SetNodeId(my_id).IsOK());
  std::string nodes = my_id + " 127.0.0.1 6666 master - 0-100\n" + other_id + " 127.0.0.1 6667 master - 101-16383";
  ASSERT_TRUE(server_->cluster->SetClusterNodes(nodes, 1, false).IsOK());

  // Pick a key that hashes to a slot owned by other_id (>= 101) and a key owned by my_id (<= 100).
  std::string owned_key, unowned_key;
  for (int i = 0; i < 10000 && (owned_key.empty() || unowned_key.empty()); ++i) {
    std::string cand = "cluster_cf_" + std::to_string(i);
    int slot = GetSlotIdFromKey(cand);
    if (slot <= 100 && owned_key.empty()) owned_key = cand;
    if (slot > 100 && unowned_key.empty()) unowned_key = cand;
  }
  ASSERT_FALSE(owned_key.empty());
  ASSERT_FALSE(unowned_key.empty());

  std::vector<std::string> live1, live2;
  createShrinkableFilter(kDefaultNamespace, owned_key, &live1);
  createShrinkableFilter(kDefaultNamespace, unowned_key, &live2);

  TaskRunner runner(/*n_threads=*/1, /*max_queue_size=*/64);
  ASSERT_TRUE(runner.Start().IsOK());
  CuckooCompactionConfig cfg;
  cfg.slice_budget.max_kick_steps = 8;
  CuckooCompactionManager mgr(server_.get(), &runner, cfg);

  // Unowned slot must be cancelled.
  uint64_t tok_unowned = 0;
  ASSERT_TRUE(mgr.EnqueueManual(kDefaultNamespace, unowned_key, &tok_unowned).IsOK());
  redis::CuckooCompactionOutcome out_unowned = redis::CuckooCompactionOutcome::kError;
  ASSERT_TRUE(mgr.WaitForRequest(tok_unowned, std::chrono::seconds(5), &out_unowned));
  EXPECT_EQ(out_unowned, redis::CuckooCompactionOutcome::kCancelled);

  // Mark owned slot as migrated -> must also be cancelled.
  int owned_slot = GetSlotIdFromKey(owned_key);
  ASSERT_TRUE(server_->cluster->SetSlotRangeMigrated({owned_slot, owned_slot}, "127.0.0.1:6667").IsOK());
  uint64_t tok_migrated = 0;
  ASSERT_TRUE(mgr.EnqueueManual(kDefaultNamespace, owned_key, &tok_migrated).IsOK());
  redis::CuckooCompactionOutcome out_migrated = redis::CuckooCompactionOutcome::kError;
  ASSERT_TRUE(mgr.WaitForRequest(tok_migrated, std::chrono::seconds(5), &out_migrated));
  EXPECT_EQ(out_migrated, redis::CuckooCompactionOutcome::kCancelled);

  mgr.Stop();
  runner.Cancel();
  auto _ = runner.Join();
}

TEST_F(CuckooCompactionTest, CountAndMExistsStayConsistentDuringRelocationInBothTxnModes) {
  for (bool txn_ctx : {false, true}) {
    config_.txn_context_enabled = txn_ctx;
    std::string k = key_ + (txn_ctx ? "_txn_on" : "_txn_off");
    ASSERT_TRUE(cuckoo_->Reserve(*ctx_, k, 32, 2, 20, 2, 64).ok());

    auto meta = loadMetadata(k);
    uint32_t n1 = 0;
    ASSERT_TRUE(
        redis::CuckooFilterHelper::GetFilterNumBuckets(meta.base_capacity, meta.expansion, meta.bucket_size, 1, &n1)
            .ok());

    const std::string item = "unique_tail_item";
    uint64_t hash = redis::CuckooFilterHelper::Hash(item);
    uint8_t fp = redis::CuckooFilterHelper::GenerateFingerprint(hash);
    uint32_t b1_f1 = static_cast<uint32_t>(hash % n1);

    // Place the sole copy strictly in tail filter F1 (F0 empty).
    {
      engine::Context ctx(storage_.get());
      std::string ns_key = db_->AppendNamespacePrefix(k);
      meta.n_filters = 2;
      meta.size = 1;
      redis::CuckooPageCache pages(storage_.get(), ctx, ns_key, storage_->IsSlotIdEncoded(), meta.version,
                                   meta.bucket_size, meta.page_size);
      ASSERT_TRUE(pages.SetBucketSlot(1, n1, b1_f1, 0, fp).ok());
      auto batch = storage_->GetWriteBatchBase();
      ASSERT_TRUE(pages.WriteBackDirtyPages(batch.Get()).ok());
      std::string meta_bytes;
      meta.Encode(&meta_bytes);
      ASSERT_TRUE(batch->Put(storage_->GetCFHandle(ColumnFamilyID::Metadata), ns_key, meta_bytes).ok());
      ASSERT_TRUE(storage_->Write(ctx, storage_->DefaultWriteOptions(), batch->GetWriteBatch()).ok());
    }

    uint64_t count_before = 0;
    {
      engine::Context ctx(storage_.get());
      ASSERT_TRUE(cuckoo_->Count(ctx, k, item, &count_before).ok());
    }
    ASSERT_EQ(count_before, 1u);

    // Interleave full tail relocation + shrink immediately after Count finishes reading F0 (filter_idx == 0).
    // Snapshot pinning must keep during-count == 1 (neither 0 under-count nor 2 double-count).
    bool compaction_ran = false;
    uint64_t count_during = 0;
    {
      engine::Context ctx(storage_.get());
      ASSERT_TRUE(cuckoo_
                      ->CountForTest(ctx, k, item, &count_during,
                                     [&](uint16_t filter_idx) {
                                       if (filter_idx == 0 && !compaction_ran) {
                                         compaction_ran = true;
                                         redis::CuckooCompactionBudget budget;
                                         budget.max_kick_steps = 8;
                                         auto res = runCompactionToTerminal(k, budget);
                                         EXPECT_EQ(res.outcome, redis::CuckooCompactionOutcome::kShrunk);
                                       }
                                     })
                      .ok());
    }
    EXPECT_TRUE(compaction_ran);
    EXPECT_EQ(count_during, 1u);
    EXPECT_EQ(loadMetadata(k).n_filters, 1);

    uint64_t count_after = 0;
    {
      engine::Context ctx(storage_.get());
      ASSERT_TRUE(cuckoo_->Count(ctx, k, item, &count_after).ok());
    }
    EXPECT_EQ(count_after, 1u);

    // Also verify MExists sees consistent snapshot across sub-filter boundary during relocation.
    std::string mk = k + "_mexists";
    ASSERT_TRUE(cuckoo_->Reserve(*ctx_, mk, 32, 2, 20, 2, 64).ok());
    auto mmeta = loadMetadata(mk);
    {
      engine::Context ctx(storage_.get());
      std::string ns_key = db_->AppendNamespacePrefix(mk);
      mmeta.n_filters = 2;
      mmeta.size = 1;
      redis::CuckooPageCache pages(storage_.get(), ctx, ns_key, storage_->IsSlotIdEncoded(), mmeta.version,
                                   mmeta.bucket_size, mmeta.page_size);
      ASSERT_TRUE(pages.SetBucketSlot(1, n1, b1_f1, 0, fp).ok());
      auto batch = storage_->GetWriteBatchBase();
      ASSERT_TRUE(pages.WriteBackDirtyPages(batch.Get()).ok());
      std::string meta_bytes;
      mmeta.Encode(&meta_bytes);
      ASSERT_TRUE(batch->Put(storage_->GetCFHandle(ColumnFamilyID::Metadata), ns_key, meta_bytes).ok());
      ASSERT_TRUE(storage_->Write(ctx, storage_->DefaultWriteOptions(), batch->GetWriteBatch()).ok());
    }
    bool mexists_compaction_ran = false;
    std::vector<bool> exists_during;
    {
      engine::Context ctx(storage_.get());
      ASSERT_TRUE(cuckoo_
                      ->MExistsForTest(ctx, mk, {"absent_probe_xyz", item}, &exists_during,
                                       [&](uint16_t filter_idx) {
                                         if (filter_idx == 1 && !mexists_compaction_ran) {
                                           mexists_compaction_ran = true;
                                           redis::CuckooCompactionBudget budget;
                                           budget.max_kick_steps = 8;
                                           auto res = runCompactionToTerminal(mk, budget);
                                           EXPECT_EQ(res.outcome, redis::CuckooCompactionOutcome::kShrunk);
                                         }
                                       })
                      .ok());
    }
    ASSERT_EQ(exists_during.size(), 2u);
    EXPECT_TRUE(exists_during[1]);

    // Verify transactional overlay (BeginTxn / txn_write_batch_) is preserved even with txn_context_enabled=false.
    std::string tk = k + "_txn_overlay";
    ASSERT_TRUE(storage_->BeginTxn().IsOK());
    {
      engine::Context ctx(storage_.get());
      bool added = false;
      ASSERT_TRUE(cuckoo_->Add(ctx, tk, "uncommitted_item", &added).ok());
      ASSERT_TRUE(added);
      uint64_t txn_count = 0;
      ASSERT_TRUE(cuckoo_->Count(ctx, tk, "uncommitted_item", &txn_count).ok());
      EXPECT_EQ(txn_count, 1u);
      bool txn_exists = false;
      ASSERT_TRUE(cuckoo_->Exists(ctx, tk, "uncommitted_item", &txn_exists).ok());
      EXPECT_TRUE(txn_exists);
    }
    ASSERT_TRUE(storage_->CommitTxn().IsOK());
  }
}

TEST_F(CuckooCompactionTest, EmptyTailMetadataShrinkHonorsHardWriteBatchBudget) {
  ASSERT_TRUE(cuckoo_->Reserve(*ctx_, key_, 32, 2, 20, 2, 64).ok());
  auto meta = loadMetadata(key_);
  uint32_t n0 = 0;
  ASSERT_TRUE(
      redis::CuckooFilterHelper::GetFilterNumBuckets(meta.base_capacity, meta.expansion, meta.bucket_size, 0, &n0)
          .ok());

  // Construct a valid 2-layer filter whose tail F1 is already empty (0 pages on disk).
  const std::string item = "f0_only_item";
  uint64_t hash = redis::CuckooFilterHelper::Hash(item);
  uint8_t fp = redis::CuckooFilterHelper::GenerateFingerprint(hash);
  uint32_t b0 = static_cast<uint32_t>(hash % n0);
  {
    engine::Context ctx(storage_.get());
    std::string ns_key = db_->AppendNamespacePrefix(key_);
    meta.n_filters = 2;
    meta.size = 1;
    redis::CuckooPageCache pages(storage_.get(), ctx, ns_key, storage_->IsSlotIdEncoded(), meta.version,
                                 meta.bucket_size, meta.page_size);
    ASSERT_TRUE(pages.SetBucketSlot(0, n0, b0, 0, fp).ok());
    auto batch = storage_->GetWriteBatchBase();
    ASSERT_TRUE(pages.WriteBackDirtyPages(batch.Get()).ok());
    std::string meta_bytes;
    meta.Encode(&meta_bytes);
    ASSERT_TRUE(batch->Put(storage_->GetCFHandle(ColumnFamilyID::Metadata), ns_key, meta_bytes).ok());
    ASSERT_TRUE(storage_->Write(ctx, storage_->DefaultWriteOptions(), batch->GetWriteBatch()).ok());
  }

  // Test both 1-byte cap (pre-check) and tight cap just below actual WriteBatch size (post-encode check).
  std::string ns_key = db_->AppendNamespacePrefix(key_);
  for (size_t tight_cap : {static_cast<size_t>(1), ns_key.size() + 36}) {
    redis::CuckooCompactionBudget budget;
    budget.max_write_batch_bytes = tight_cap;
    redis::CuckooCompactionCursor cursor;
    redis::CuckooCompactionSliceResult res;
    engine::Context ctx(storage_.get());
    ASSERT_TRUE(cuckoo_->CompactTailSlice(ctx, key_, &cursor, budget, &res).ok());
    EXPECT_EQ(res.outcome, redis::CuckooCompactionOutcome::kBudgetExceeded) << "cap=" << tight_cap;
    EXPECT_EQ(cursor.layers_shrunk, 0u);
    EXPECT_EQ(loadMetadata(key_).n_filters, 2);
  }

  // With normal budget, empty-tail shrink succeeds.
  redis::CuckooCompactionBudget normal_budget;
  auto res = runCompactionToTerminal(key_, normal_budget);
  EXPECT_EQ(res.outcome, redis::CuckooCompactionOutcome::kShrunk);
  EXPECT_EQ(loadMetadata(key_).n_filters, 1);
  verifyPhysicalInvariants(key_, {item});
}

TEST_F(CuckooCompactionTest, WriteBatchBudgetHonorsStorageRsidLogDataOnAndOff) {
  for (bool enable_rsid : {false, true}) {
    if (enable_rsid) {
      config_.use_rsid_psync = true;
      engine::Context shift_ctx(storage_.get());
      ASSERT_TRUE(storage_->ShiftReplId(shift_ctx).IsOK());
      ASSERT_GT(storage_->GetWriteBatchExtraLogDataBytes(), 0u);
    } else {
      ASSERT_EQ(storage_->GetWriteBatchExtraLogDataBytes(), 0u);
    }

    // Part A: Write 2 (empty-tail metadata shrink) exact-byte boundary verified against persisted WAL batch size.
    std::string k = key_ + (enable_rsid ? "_rsid_on" : "_rsid_off");
    ASSERT_TRUE(cuckoo_->Reserve(*ctx_, k, 32, 2, 20, 2, 64).ok());
    auto meta = loadMetadata(k);
    uint32_t n0 = 0;
    ASSERT_TRUE(
        redis::CuckooFilterHelper::GetFilterNumBuckets(meta.base_capacity, meta.expansion, meta.bucket_size, 0, &n0)
            .ok());

    const std::string item = "rsid_f0_item";
    uint64_t hash = redis::CuckooFilterHelper::Hash(item);
    uint8_t fp = redis::CuckooFilterHelper::GenerateFingerprint(hash);
    uint32_t b0 = static_cast<uint32_t>(hash % n0);
    std::string ns_key = db_->AppendNamespacePrefix(k);
    {
      engine::Context ctx(storage_.get());
      meta.n_filters = 2;
      meta.size = 1;
      redis::CuckooPageCache pages(storage_.get(), ctx, ns_key, storage_->IsSlotIdEncoded(), meta.version,
                                   meta.bucket_size, meta.page_size);
      ASSERT_TRUE(pages.SetBucketSlot(0, n0, b0, 0, fp).ok());
      auto batch = storage_->GetWriteBatchBase();
      ASSERT_TRUE(pages.WriteBackDirtyPages(batch.Get()).ok());
      std::string meta_bytes;
      meta.Encode(&meta_bytes);
      ASSERT_TRUE(batch->Put(storage_->GetCFHandle(ColumnFamilyID::Metadata), ns_key, meta_bytes).ok());
      ASSERT_TRUE(storage_->Write(ctx, storage_->DefaultWriteOptions(), batch->GetWriteBatch()).ok());
    }

    // Compute exact locally encoded Write 2 batch size and exact persisted final size (including Storage RSID LogData).
    CuckooChainMetadata shrunk_meta = loadMetadata(k);
    shrunk_meta.n_filters--;
    auto probe_batch = storage_->GetWriteBatchBase();
    redis::WriteBatchLogData log_data(kRedisCuckooFilter);
    ASSERT_TRUE(probe_batch->PutLogData(log_data.Encode()).ok());
    std::string shrunk_bytes;
    shrunk_meta.Encode(&shrunk_bytes);
    ASSERT_TRUE(probe_batch->Put(storage_->GetCFHandle(ColumnFamilyID::Metadata), ns_key, shrunk_bytes).ok());

    size_t local_w2_size = probe_batch->GetWriteBatch()->GetDataSize();
    size_t rsid_extra = storage_->GetWriteBatchExtraLogDataBytes();
    size_t exact_w2_final = local_w2_size + rsid_extra;

    // 1 byte under exact persisted size (and specifically local_w2_size when RSID is enabled) must return
    // kBudgetExceeded with zero WAL writes.
    rocksdb::SequenceNumber seq_before = storage_->LatestSeqNumber();
    for (size_t under_cap : {local_w2_size, exact_w2_final - 1}) {
      if (under_cap >= exact_w2_final) continue;
      redis::CuckooCompactionBudget tight_budget;
      tight_budget.max_write_batch_bytes = under_cap;
      redis::CuckooCompactionCursor cursor;
      redis::CuckooCompactionSliceResult res;
      engine::Context ctx(storage_.get());
      ASSERT_TRUE(cuckoo_->CompactTailSlice(ctx, k, &cursor, tight_budget, &res).ok());
      EXPECT_EQ(res.outcome, redis::CuckooCompactionOutcome::kBudgetExceeded)
          << "rsid=" << enable_rsid << " cap=" << under_cap << " exact=" << exact_w2_final;
      EXPECT_EQ(loadMetadata(k).n_filters, 2);
      EXPECT_EQ(storage_->LatestSeqNumber(), seq_before);
    }

    // Exact fitting boundary: max_write_batch_bytes == exact_w2_final must succeed AND persisted WAL batch <= cap.
    {
      redis::CuckooCompactionBudget exact_budget;
      exact_budget.max_write_batch_bytes = exact_w2_final;
      redis::CuckooCompactionCursor cursor;
      redis::CuckooCompactionSliceResult res;
      engine::Context ctx(storage_.get());
      ASSERT_TRUE(cuckoo_->CompactTailSlice(ctx, k, &cursor, exact_budget, &res).ok());
      EXPECT_EQ(res.outcome, redis::CuckooCompactionOutcome::kShrunk) << "rsid=" << enable_rsid;
      EXPECT_EQ(loadMetadata(k).n_filters, 1);

      rocksdb::SequenceNumber seq_after = storage_->LatestSeqNumber();
      ASSERT_GT(seq_after, seq_before);
      std::unique_ptr<rocksdb::TransactionLogIterator> wal_iter;
      ASSERT_TRUE(storage_->GetWALIter(seq_before + 1, &wal_iter).IsOK());
      ASSERT_TRUE(wal_iter->Valid());
      auto wal_batch = wal_iter->GetBatch();
      EXPECT_EQ(wal_batch.writeBatchPtr->GetDataSize(), exact_w2_final);
      EXPECT_LE(wal_batch.writeBatchPtr->GetDataSize(), exact_budget.max_write_batch_bytes);
    }

    // Part B: Write 1 (dirty pages relocation) under RSID on/off must also respect max_write_batch_bytes in WAL.
    std::string k1 = k + "_w1";
    ASSERT_TRUE(cuckoo_->Reserve(*ctx_, k1, 32, 2, 20, 2, 64).ok());
    auto meta1 = loadMetadata(k1);
    uint32_t n1 = 0;
    ASSERT_TRUE(
        redis::CuckooFilterHelper::GetFilterNumBuckets(meta1.base_capacity, meta1.expansion, meta1.bucket_size, 1, &n1)
            .ok());
    uint32_t b1_f1 = static_cast<uint32_t>(hash % n1);
    std::string ns_key1 = db_->AppendNamespacePrefix(k1);
    {
      engine::Context ctx(storage_.get());
      meta1.n_filters = 2;
      meta1.size = 1;
      redis::CuckooPageCache pages(storage_.get(), ctx, ns_key1, storage_->IsSlotIdEncoded(), meta1.version,
                                   meta1.bucket_size, meta1.page_size);
      ASSERT_TRUE(pages.SetBucketSlot(1, n1, b1_f1, 0, fp).ok());
      auto batch = storage_->GetWriteBatchBase();
      ASSERT_TRUE(pages.WriteBackDirtyPages(batch.Get()).ok());
      std::string meta_bytes;
      meta1.Encode(&meta_bytes);
      ASSERT_TRUE(batch->Put(storage_->GetCFHandle(ColumnFamilyID::Metadata), ns_key1, meta_bytes).ok());
      ASSERT_TRUE(storage_->Write(ctx, storage_->DefaultWriteOptions(), batch->GetWriteBatch()).ok());
    }

    // Build exact Write 1 batch footprint (F0 page Put + F1 page Delete + LogData + RSID overhead).
    uint32_t bpp = redis::CuckooPageCache::GetBucketsPerPage(meta1.page_size, meta1.bucket_size);
    std::string f0_pkey = redis::CuckooPageCache::GetPageKey(ns_key1, meta1.version, storage_->IsSlotIdEncoded(), 0,
                                                             redis::CuckooPageCache::GetPageIndex(b0, bpp));
    std::string f1_pkey = redis::CuckooPageCache::GetPageKey(ns_key1, meta1.version, storage_->IsSlotIdEncoded(), 1,
                                                             redis::CuckooPageCache::GetPageIndex(b1_f1, bpp));
    uint32_t f0_psize = redis::CuckooPageCache::GetExpectedPageSize(redis::CuckooPageCache::GetPageIndex(b0, bpp), n0,
                                                                    bpp, meta1.bucket_size);
    auto w1_probe = storage_->GetWriteBatchBase();
    ASSERT_TRUE(w1_probe->PutLogData(log_data.Encode()).ok());
    ASSERT_TRUE(w1_probe->Put(f0_pkey, std::string(f0_psize, '\1')).ok());
    ASSERT_TRUE(w1_probe->Delete(f1_pkey).ok());
    size_t exact_w1_final = w1_probe->GetWriteBatch()->GetDataSize() + rsid_extra;

    rocksdb::SequenceNumber w1_seq_before = storage_->LatestSeqNumber();
    {
      redis::CuckooCompactionBudget tight_w1;
      tight_w1.max_write_batch_bytes = exact_w1_final - 1;
      redis::CuckooCompactionCursor cursor;
      redis::CuckooCompactionSliceResult res;
      engine::Context ctx(storage_.get());
      ASSERT_TRUE(cuckoo_->CompactTailSlice(ctx, k1, &cursor, tight_w1, &res).ok());
      EXPECT_EQ(res.outcome, redis::CuckooCompactionOutcome::kBudgetExceeded) << "rsid=" << enable_rsid;
      EXPECT_EQ(storage_->LatestSeqNumber(), w1_seq_before);
      EXPECT_EQ(loadMetadata(k1).n_filters, 2);
    }

    // With sufficient budget for the conservative pre-check, verify every persisted WAL batch <= cap.
    {
      uint32_t f1_psize = redis::CuckooPageCache::GetExpectedPageSize(redis::CuckooPageCache::GetPageIndex(b1_f1, bpp),
                                                                      n1, bpp, meta1.bucket_size);
      size_t precheck_fit_cap = redis::CuckooPageCache::kWriteBatchBaseOverhead + rsid_extra +
                                (f0_pkey.size() + f0_psize + redis::CuckooPageCache::kWriteBatchRecordOverhead) +
                                (f1_pkey.size() + f1_psize + redis::CuckooPageCache::kWriteBatchRecordOverhead);
      redis::CuckooCompactionBudget fit_w1;
      fit_w1.max_write_batch_bytes = precheck_fit_cap;
      auto res = runCompactionToTerminal(k1, fit_w1);
      EXPECT_EQ(res.outcome, redis::CuckooCompactionOutcome::kShrunk) << "rsid=" << enable_rsid;
      EXPECT_EQ(loadMetadata(k1).n_filters, 1);

      rocksdb::SequenceNumber w1_seq_after = storage_->LatestSeqNumber();
      ASSERT_GT(w1_seq_after, w1_seq_before);
      std::unique_ptr<rocksdb::TransactionLogIterator> wal_iter;
      ASSERT_TRUE(storage_->GetWALIter(w1_seq_before + 1, &wal_iter).IsOK());
      int checked = 0;
      for (; wal_iter->Valid(); wal_iter->Next()) {
        auto b = wal_iter->GetBatch();
        if (b.sequence > w1_seq_after) break;
        EXPECT_LE(b.writeBatchPtr->GetDataSize(), fit_w1.max_write_batch_bytes);
        checked++;
      }
      EXPECT_GE(checked, 2);
      verifyPhysicalInvariants(k1, {item});
    }
  }
}

TEST_F(CuckooCompactionManagerServerTest, ManualRequestsAreStrictlyBoundedWithAndWithoutTokens) {
  // Use a stopped/unstarted TaskRunner so tasks stay queued (modeling a busy/full runner).
  TaskRunner unstarted_runner(/*n_threads=*/1, /*max_queue_size=*/1);
  CuckooCompactionConfig cfg;
  cfg.max_pending_keys = 16;
  CuckooCompactionManager mgr(server_.get(), &unstarted_runner, cfg);

  // Fill the 1-slot queue so TryPublish fails and leaves the key in pending.
  ASSERT_TRUE(unstarted_runner.TryPublish([]() {}).IsOK());

  // 10,000 manual requests with out_token == nullptr must retain 0 tokens and <= 1 pending entry.
  for (int i = 0; i < 10000; ++i) {
    ASSERT_TRUE(mgr.EnqueueManual(kDefaultNamespace, "spam_no_tok", nullptr).IsOK());
  }
  auto st = mgr.GetStats();
  EXPECT_EQ(st.pending_count, 1u);
  EXPECT_EQ(st.retained_tokens, 0u);

  // 10,000 manual requests WITH out_token != nullptr must coalesce to a single shared token.
  uint64_t first_tok = 0;
  for (int i = 0; i < 10000; ++i) {
    uint64_t tok = 0;
    ASSERT_TRUE(mgr.EnqueueManual(kDefaultNamespace, "spam_with_tok", &tok).IsOK());
    if (i == 0) {
      first_tok = tok;
    } else {
      EXPECT_EQ(tok, first_tok);
    }
  }
  st = mgr.GetStats();
  EXPECT_EQ(st.pending_count, 2u);
  EXPECT_EQ(st.retained_tokens, 1u);

  // Verify active-task coalescing is also strictly bounded when runner is running and blocked by WorkExclusivityGuard.
  TaskRunner active_runner(/*n_threads=*/1, /*max_queue_size=*/64);
  ASSERT_TRUE(active_runner.Start().IsOK());
  CuckooCompactionManager active_mgr(server_.get(), &active_runner, cfg);
  std::vector<std::string> live;
  createShrinkableFilter(kDefaultNamespace, "active_spam_key", &live);

  uint64_t active_tok = 0;
  uint64_t retrigger_tok = 0;
  {
    auto excl = server_->WorkExclusivityGuard();
    ASSERT_TRUE(active_mgr.EnqueueManual(kDefaultNamespace, "active_spam_key", &active_tok).IsOK());
    for (int i = 0; i < 1000; ++i) {
      ASSERT_TRUE(active_mgr.EnqueueManual(kDefaultNamespace, "active_spam_key", nullptr).IsOK());
    }
    EXPECT_EQ(active_mgr.GetStats().retained_tokens, 1u);

    for (int i = 0; i < 1000; ++i) {
      uint64_t tok = 0;
      ASSERT_TRUE(active_mgr.EnqueueManual(kDefaultNamespace, "active_spam_key", &tok).IsOK());
      if (i == 0) {
        retrigger_tok = tok;
      } else {
        EXPECT_EQ(tok, retrigger_tok);
      }
    }
    EXPECT_EQ(active_mgr.GetStats().retained_tokens, 2u);
  }

  redis::CuckooCompactionOutcome out1 = redis::CuckooCompactionOutcome::kError;
  redis::CuckooCompactionOutcome out2 = redis::CuckooCompactionOutcome::kError;
  ASSERT_TRUE(driveCronUntilDone(active_mgr, active_tok, std::chrono::seconds(5), &out1));
  ASSERT_TRUE(driveCronUntilDone(active_mgr, retrigger_tok, std::chrono::seconds(5), &out2));
  EXPECT_EQ(out1, redis::CuckooCompactionOutcome::kShrunk);
  EXPECT_EQ(out2, redis::CuckooCompactionOutcome::kShrunk);
  EXPECT_EQ(active_mgr.GetStats().retained_tokens, 0u);

  mgr.Stop();
  active_mgr.Stop();
  active_runner.Cancel();
  auto _ = active_runner.Join();
}

TEST_F(CuckooCompactionManagerServerTest, CooldownOrderListStaysBoundedAcrossRetriesAndInvalidation) {
  TaskRunner runner(/*n_threads=*/1, /*max_queue_size=*/128);
  ASSERT_TRUE(runner.Start().IsOK());

  CuckooCompactionConfig cfg;
  cfg.max_cooldown_entries = 8;
  cfg.base_cooldown_ms = 60000;
  cfg.slice_budget.max_kick_steps = 0;  // Force kNoProgress on full older layer
  CuckooCompactionManager mgr(server_.get(), &runner, cfg);

  // Create 12 full 2-layer filters (exceeds max_cooldown_entries=8) across two namespaces.
  for (int idx = 0; idx < 12; ++idx) {
    std::string ns = (idx < 6) ? "cd_ns_1" : "cd_ns_2";
    std::string k = "cd_full_" + std::to_string(idx);
    redis::CuckooChain cf(storage_.get(), ns);
    engine::Context ctx(storage_.get());
    ASSERT_TRUE(cf.Reserve(ctx, k, 16, 2, 20, 2, 64).ok());
    for (int i = 0; i < 60; ++i) {
      bool added = false;
      ASSERT_TRUE(cf.Add(ctx, k, "v_" + std::to_string(i), &added).ok());
    }
  }

  // Repeat failure -> manual retry (which erases cooldown) many times on the same key.
  for (int round = 0; round < 50; ++round) {
    uint64_t tok = 0;
    ASSERT_TRUE(mgr.EnqueueManual("cd_ns_1", "cd_full_0", &tok).IsOK());
    redis::CuckooCompactionOutcome out = redis::CuckooCompactionOutcome::kError;
    ASSERT_TRUE(mgr.WaitForRequest(tok, std::chrono::seconds(5), &out));
    EXPECT_EQ(out, redis::CuckooCompactionOutcome::kNoProgress);

    auto st = mgr.GetStats();
    EXPECT_EQ(st.cooldown_count, 1u);
    EXPECT_EQ(st.cooldown_order_count, 1u);
  }

  // Trigger kNoProgress on all 12 keys: cooldown_count and cooldown_order_count must stay capped at 8.
  for (int idx = 0; idx < 12; ++idx) {
    std::string ns = (idx < 6) ? "cd_ns_1" : "cd_ns_2";
    std::string k = "cd_full_" + std::to_string(idx);
    uint64_t tok = 0;
    ASSERT_TRUE(mgr.EnqueueManual(ns, k, &tok).IsOK());
    redis::CuckooCompactionOutcome out = redis::CuckooCompactionOutcome::kError;
    ASSERT_TRUE(mgr.WaitForRequest(tok, std::chrono::seconds(5), &out));
    EXPECT_EQ(out, redis::CuckooCompactionOutcome::kNoProgress);

    auto st = mgr.GetStats();
    EXPECT_EQ(st.cooldown_count, st.cooldown_order_count);
    EXPECT_LE(st.cooldown_order_count, 8u);
  }

  // InvalidateNamespace("cd_ns_1") must remove only cd_ns_1 entries from BOTH map and intrusive list.
  mgr.InvalidateNamespace("cd_ns_1");
  auto st_after_ns = mgr.GetStats();
  EXPECT_EQ(st_after_ns.cooldown_count, st_after_ns.cooldown_order_count);
  EXPECT_EQ(st_after_ns.cooldown_count, 6u);  // cd_full_6..11 in cd_ns_2 remain

  // Re-adding cd_full_0 must NOT be evicted by any stale order entry.
  uint64_t tok = 0;
  ASSERT_TRUE(mgr.EnqueueManual("cd_ns_1", "cd_full_0", &tok).IsOK());
  redis::CuckooCompactionOutcome out = redis::CuckooCompactionOutcome::kError;
  ASSERT_TRUE(mgr.WaitForRequest(tok, std::chrono::seconds(5), &out));
  EXPECT_EQ(out, redis::CuckooCompactionOutcome::kNoProgress);
  auto st_recreated = mgr.GetStats();
  EXPECT_EQ(st_recreated.cooldown_count, 7u);
  EXPECT_EQ(st_recreated.cooldown_order_count, 7u);

  mgr.Stop();
  runner.Cancel();
  auto _ = runner.Join();
}

TEST_F(CuckooCompactionManagerServerTest, CronPacedSingleInFlightPreventsDuplicateDispatch) {
  TaskRunner runner(/*n_threads=*/1, /*max_queue_size=*/64);
  ASSERT_TRUE(runner.Start().IsOK());

  CuckooCompactionConfig cfg;
  cfg.slice_budget.max_slots_per_slice = 4;
  cfg.slice_budget.max_source_pages_per_slice = 1;
  cfg.slice_budget.max_kick_steps = 8;
  CuckooCompactionManager mgr(server_.get(), &runner, cfg);

  std::vector<std::string> live;
  createShrinkableFilter(kDefaultNamespace, "cron_paced_key", &live);

  uint64_t tok = 0;
  {
    // Hold WorkExclusivityGuard to simulate a slice running longer than a 100 ms cron interval.
    auto excl = server_->WorkExclusivityGuard();
    ASSERT_TRUE(mgr.EnqueueManual(kDefaultNamespace, "cron_paced_key", &tok).IsOK());
    EXPECT_TRUE(mgr.GetStats().in_flight);

    // Repeated cron ticks while in_flight == true must never dispatch duplicate slices.
    for (int i = 0; i < 10; ++i) {
      mgr.OnCronTick();
    }
    auto st = mgr.GetStats();
    EXPECT_TRUE(st.in_flight);
    EXPECT_EQ(st.active_count, 1u);
    EXPECT_EQ(st.slices_executed, 0u);
  }

  // Wait for slice 1 to finish. Because callbacks do not self-chain, execution must pause after 1 slice.
  for (int i = 0; i < 200 && mgr.GetStats().in_flight; ++i) {
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  }
  std::this_thread::sleep_for(std::chrono::milliseconds(40));
  auto st_after_one = mgr.GetStats();
  EXPECT_FALSE(st_after_one.in_flight);
  EXPECT_EQ(st_after_one.slices_executed, 1u);
  EXPECT_EQ(st_after_one.active_count, 1u);
  EXPECT_FALSE(mgr.GetRequestOutcome(tok).has_value());

  // Driving cron ticks advances one batch per tick until the filter shrinks cleanly.
  redis::CuckooCompactionOutcome out = redis::CuckooCompactionOutcome::kError;
  ASSERT_TRUE(driveCronUntilDone(mgr, tok, std::chrono::seconds(5), &out));
  EXPECT_EQ(out, redis::CuckooCompactionOutcome::kShrunk);

  auto st_final = mgr.GetStats();
  EXPECT_FALSE(st_final.in_flight);
  EXPECT_EQ(st_final.active_count, 0u);
  EXPECT_GT(st_final.slices_executed, 1u);

  redis::CuckooChain cf(storage_.get(), kDefaultNamespace);
  engine::Context ctx(storage_.get());
  redis::CuckooFilterInfo info;
  ASSERT_TRUE(cf.Info(ctx, "cron_paced_key", &info).ok());
  EXPECT_EQ(info.n_filters, 1);
  for (const auto &item : live) {
    bool exists = false;
    ASSERT_TRUE(cf.Exists(ctx, "cron_paced_key", item, &exists).ok());
    EXPECT_TRUE(exists);
  }

  mgr.Stop();
  runner.Cancel();
  auto _ = runner.Join();
}

}  // namespace
