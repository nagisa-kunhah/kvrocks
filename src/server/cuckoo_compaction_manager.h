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

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <list>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>

#include "common/status.h"
#include "common/task_runner.h"
#include "types/redis_cuckoo_chain.h"

class Server;

struct CuckooCompactionConfig {
  redis::CuckooCompactionBudget slice_budget;
  uint64_t debounce_window_ms = 500;
  uint64_t base_cooldown_ms = 5000;
  uint64_t max_cooldown_ms = 60000;
  uint64_t min_new_deletes_after_failure = 64;
  double auto_trigger_load_ratio = 0.95;
  size_t max_pending_keys = 4096;
  size_t max_cooldown_entries = 8192;
  size_t max_completed_tokens = 1024;
};

struct CuckooCompactionStats {
  uint64_t shrunk = 0;
  uint64_t no_progress = 0;
  uint64_t cancelled = 0;
  uint64_t error = 0;
  uint64_t budget_exceeded = 0;
  uint64_t slices_executed = 0;
  uint64_t items_moved = 0;
  uint64_t layers_shrunk = 0;
  uint64_t queue_full_retries = 0;
  uint64_t dropped_pending_full = 0;
  size_t pending_count = 0;
  size_t active_count = 0;
  bool in_flight = false;
  size_t retained_tokens = 0;
  size_t cooldown_count = 0;
  size_t cooldown_order_count = 0;
};

class CuckooCompactionManager {
 public:
  CuckooCompactionManager(Server *srv, TaskRunner *task_runner, CuckooCompactionConfig config = {});
  ~CuckooCompactionManager();

  CuckooCompactionManager(const CuckooCompactionManager &) = delete;
  CuckooCompactionManager &operator=(const CuckooCompactionManager &) = delete;

  // Evaluates whether a CF.DEL result qualifies for automatic background compaction and registers
  // the key using fixed-window coalescing and cooldown backoff.
  bool MaybeScheduleAfterDelete(const std::string &ns, const std::string &user_key,
                                const redis::CuckooDeleteResult &delete_result);

  // Enqueues a high-priority manual compaction (CF.COMPACT), skipping debounce and cooldown.
  // When out_token is nullptr (the normal CF.COMPACT command path), no observer token is allocated.
  // When out_token is non-null, coalesced calls for the same pending or follow-up round share one bounded token.
  Status EnqueueManual(const std::string &ns, const std::string &user_key, uint64_t *out_token = nullptr);

  // Called periodically from Server::cron() to dispatch due pending keys and retry queue-full tasks.
  void OnCronTick();

  // Invalidates all pending and in-flight compactions across all namespaces (Stop/Reset/REPLICAOF/FLUSHALL).
  void InvalidateAll();

  // Invalidates pending and in-flight compactions belonging to a single namespace (FLUSHDB).
  void InvalidateNamespace(const std::string &ns);

  // Marks the manager as stopped and cancels pending/active tasks. Does not clear the shared TaskRunner.
  void Stop();

  // Observability and deterministic test synchronization helpers.
  std::optional<redis::CuckooCompactionOutcome> GetRequestOutcome(uint64_t token) const;
  bool WaitForRequest(uint64_t token, std::chrono::milliseconds timeout, redis::CuckooCompactionOutcome *outcome) const;
  CuckooCompactionStats GetStats() const;

  // Test/runtime tuning hooks.
  void SetConfig(const CuckooCompactionConfig &config);
  CuckooCompactionConfig GetConfig() const;
  void SetWriteHookForTest(redis::CuckooCompactionWriteHook hook);

 private:
  struct PendingEntry {
    std::string ns;
    std::string user_key;
    std::string ns_key;
    uint64_t due_time_ms = 0;
    uint64_t seq = 0;
    bool high_priority = false;
    uint64_t global_gen = 0;
    uint64_t ns_gen = 0;
    std::optional<uint64_t> request_token;
    std::optional<uint64_t> retrigger_token;
    std::optional<redis::CuckooCompactionCursor> resume_cursor;
  };

  struct ActiveTask {
    std::string ns;
    std::string user_key;
    std::string ns_key;
    uint64_t task_id = 0;
    uint64_t global_gen = 0;
    uint64_t ns_gen = 0;
    bool high_priority = false;
    redis::CuckooCompactionCursor cursor;
    std::optional<uint64_t> request_token;
    bool retrigger_requested = false;
    std::optional<uint64_t> next_request_token;
  };

  struct CooldownEntry {
    std::string ns;
    uint64_t last_deleted_items = 0;
    uint64_t cooldown_until_ms = 0;
    uint32_t consecutive_failures = 0;
    std::list<std::string>::iterator lru_iter;
  };

  struct State {
    Server *srv = nullptr;
    TaskRunner *task_runner = nullptr;

    mutable std::mutex mu;
    mutable std::condition_variable cv;
    std::atomic<bool> stopped{false};

    CuckooCompactionConfig config;
    redis::CuckooCompactionWriteHook write_hook;

    uint64_t global_generation = 1;
    std::unordered_map<std::string, uint64_t> ns_generations;
    uint64_t next_task_id = 1;
    uint64_t next_pending_seq = 1;
    uint64_t next_request_token = 1;

    std::unordered_map<std::string, PendingEntry> pending;
    std::optional<ActiveTask> active;
    bool in_flight = false;

    std::unordered_map<std::string, CooldownEntry> cooldowns;
    std::list<std::string> cooldown_lru;

    std::unordered_map<uint64_t, redis::CuckooCompactionOutcome> completed_tokens;
    std::deque<uint64_t> completed_token_fifo;

    CuckooCompactionStats stats;

    uint64_t GetNsGenLocked(const std::string &ns) const;
    void RecordTokenOutcomeLocked(const std::optional<uint64_t> &token, redis::CuckooCompactionOutcome outcome);
    void EraseCooldownLocked(const std::string &ns_key);
    void RecordCooldownLocked(const std::string &ns, const std::string &ns_key, uint64_t now_ms, bool has_deleted_items,
                              uint64_t num_deleted_items);
    bool PickNextSliceLocked(uint64_t now_ms, bool allow_resume_active, uint64_t *task_id, uint64_t *global_gen,
                             uint64_t *ns_gen);
  };

  static void publishSlice(const std::shared_ptr<State> &state, uint64_t task_id, uint64_t global_gen, uint64_t ns_gen);
  static void runSlice(const std::weak_ptr<State> &weak_state, uint64_t task_id, uint64_t global_gen, uint64_t ns_gen);
  static void finishActiveAsCancelled(const std::shared_ptr<State> &state, uint64_t task_id, uint64_t global_gen,
                                      uint64_t ns_gen);

  std::shared_ptr<State> state_;
};
