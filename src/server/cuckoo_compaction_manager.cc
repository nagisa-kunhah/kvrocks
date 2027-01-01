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

#include "cuckoo_compaction_manager.h"

#include <algorithm>
#include <limits>

#include "cluster/redis_slot.h"
#include "common/lock_manager.h"
#include "common/logging.h"
#include "common/scope_exit.h"
#include "common/time_util.h"
#include "server/server.h"
#include "storage/redis_metadata.h"

namespace {

uint64_t CalculateOlderLayersTotalSlots(const redis::CuckooDeleteResult &delete_result) {
  if (delete_result.n_filters <= 1 || delete_result.bucket_size == 0) return 0;

  uint64_t total_slots = 0;
  for (uint16_t idx = 0; idx + 1 < delete_result.n_filters; ++idx) {
    uint32_t num_buckets = 0;
    auto s = redis::CuckooFilterHelper::GetFilterNumBuckets(delete_result.base_capacity, delete_result.expansion,
                                                            delete_result.bucket_size, idx, &num_buckets);
    if (!s.ok()) return 0;
    uint64_t layer_slots = static_cast<uint64_t>(num_buckets) * delete_result.bucket_size;
    if (total_slots > std::numeric_limits<uint64_t>::max() - layer_slots) {
      return std::numeric_limits<uint64_t>::max();
    }
    total_slots += layer_slots;
  }
  return total_slots;
}

}  // namespace

uint64_t CuckooCompactionManager::State::GetNsGenLocked(const std::string &ns) const {
  auto it = ns_generations.find(ns);
  return it == ns_generations.end() ? 0 : it->second;
}

void CuckooCompactionManager::State::RecordTokenOutcomeLocked(const std::optional<uint64_t> &token,
                                                              redis::CuckooCompactionOutcome outcome) {
  if (!token.has_value()) return;
  size_t limit = std::max<size_t>(1, config.max_completed_tokens);
  auto [it, inserted] = completed_tokens.emplace(*token, outcome);
  if (inserted) {
    completed_token_fifo.push_back(*token);
    while (completed_token_fifo.size() > limit) {
      completed_tokens.erase(completed_token_fifo.front());
      completed_token_fifo.pop_front();
    }
  } else {
    it->second = outcome;
  }
}

void CuckooCompactionManager::State::EraseCooldownLocked(const std::string &ns_key) {
  auto it = cooldowns.find(ns_key);
  if (it == cooldowns.end()) return;
  cooldown_lru.erase(it->second.lru_iter);
  cooldowns.erase(it);
}

void CuckooCompactionManager::State::RecordCooldownLocked(const std::string &ns, const std::string &ns_key,
                                                          uint64_t now_ms, bool has_deleted_items,
                                                          uint64_t num_deleted_items) {
  auto it = cooldowns.find(ns_key);
  uint32_t failures = 0;
  if (it != cooldowns.end()) {
    failures = it->second.consecutive_failures + 1;
    // Refresh recency in place without inserting duplicate keys into cooldown_lru.
    cooldown_lru.splice(cooldown_lru.end(), cooldown_lru, it->second.lru_iter);
  } else {
    size_t limit = std::max<size_t>(1, config.max_cooldown_entries);
    while (cooldowns.size() >= limit && !cooldown_lru.empty()) {
      cooldowns.erase(cooldown_lru.front());
      cooldown_lru.pop_front();
    }
    auto list_it = cooldown_lru.insert(cooldown_lru.end(), ns_key);
    auto [inserted_it, _] = cooldowns.emplace(ns_key, CooldownEntry{});
    inserted_it->second.lru_iter = list_it;
    it = inserted_it;
    failures = 1;
  }

  uint32_t shift = std::min<uint32_t>(failures - 1, 4);
  uint64_t backoff_ms = config.base_cooldown_ms;
  if (backoff_ms > 0 && backoff_ms <= (std::numeric_limits<uint64_t>::max() >> shift)) {
    backoff_ms <<= shift;
  } else if (backoff_ms > 0) {
    backoff_ms = config.max_cooldown_ms;
  }
  backoff_ms = std::min(backoff_ms, config.max_cooldown_ms);

  CooldownEntry &entry = it->second;
  entry.ns = ns;
  if (has_deleted_items) {
    entry.last_deleted_items = num_deleted_items;
  }
  entry.cooldown_until_ms = now_ms + backoff_ms;
  entry.consecutive_failures = failures;
}

bool CuckooCompactionManager::State::PickNextSliceLocked(uint64_t now_ms, bool allow_resume_active, uint64_t *task_id,
                                                         uint64_t *global_gen, uint64_t *ns_gen) {
  if (stopped.load(std::memory_order_acquire) || in_flight) {
    return false;
  }

  // Resume an already-active multi-slice round on the next cron tick.
  if (active.has_value()) {
    if (!allow_resume_active) {
      return false;
    }
    if (active->global_gen != global_generation || active->ns_gen != GetNsGenLocked(active->ns)) {
      stats.cancelled++;
      RecordTokenOutcomeLocked(active->request_token, redis::CuckooCompactionOutcome::kCancelled);
      RecordTokenOutcomeLocked(active->next_request_token, redis::CuckooCompactionOutcome::kCancelled);
      active.reset();
      cv.notify_all();
    } else {
      in_flight = true;
      *task_id = active->task_id;
      *global_gen = active->global_gen;
      *ns_gen = active->ns_gen;
      return true;
    }
  }

  if (pending.empty()) {
    return false;
  }

  // Drop any entries with stale generations first.
  for (auto it = pending.begin(); it != pending.end();) {
    if (it->second.global_gen != global_generation || it->second.ns_gen != GetNsGenLocked(it->second.ns)) {
      RecordTokenOutcomeLocked(it->second.request_token, redis::CuckooCompactionOutcome::kCancelled);
      RecordTokenOutcomeLocked(it->second.retrigger_token, redis::CuckooCompactionOutcome::kCancelled);
      it = pending.erase(it);
    } else {
      ++it;
    }
  }
  if (pending.empty()) return false;

  auto best_it = pending.end();
  for (auto it = pending.begin(); it != pending.end(); ++it) {
    const auto &entry = it->second;
    if (!entry.high_priority && entry.due_time_ms > now_ms) {
      continue;
    }
    if (best_it == pending.end()) {
      best_it = it;
      continue;
    }
    const auto &best = best_it->second;
    if (entry.high_priority != best.high_priority) {
      if (entry.high_priority) best_it = it;
    } else if (entry.due_time_ms != best.due_time_ms) {
      if (entry.due_time_ms < best.due_time_ms) best_it = it;
    } else if (entry.seq < best.seq) {
      best_it = it;
    }
  }

  if (best_it == pending.end()) return false;

  ActiveTask task;
  task.ns = std::move(best_it->second.ns);
  task.user_key = std::move(best_it->second.user_key);
  task.ns_key = std::move(best_it->second.ns_key);
  task.task_id = next_task_id++;
  task.global_gen = best_it->second.global_gen;
  task.ns_gen = best_it->second.ns_gen;
  task.high_priority = best_it->second.high_priority;
  if (best_it->second.resume_cursor.has_value()) {
    task.cursor = *best_it->second.resume_cursor;
  }
  task.request_token = best_it->second.request_token;
  if (best_it->second.retrigger_token.has_value()) {
    task.retrigger_requested = true;
    task.next_request_token = best_it->second.retrigger_token;
  }

  pending.erase(best_it);

  *task_id = task.task_id;
  *global_gen = task.global_gen;
  *ns_gen = task.ns_gen;
  active = std::move(task);
  in_flight = true;
  return true;
}

CuckooCompactionManager::CuckooCompactionManager(Server *srv, TaskRunner *task_runner, CuckooCompactionConfig config)
    : state_(std::make_shared<State>()) {
  state_->srv = srv;
  state_->task_runner = task_runner;
  state_->config = std::move(config);
}

CuckooCompactionManager::~CuckooCompactionManager() { Stop(); }

bool CuckooCompactionManager::MaybeScheduleAfterDelete(const std::string &ns, const std::string &user_key,
                                                       const redis::CuckooDeleteResult &delete_result) {
  auto state = state_;
  if (!state || state->stopped.load(std::memory_order_acquire)) return false;
  if (!delete_result.deleted || delete_result.fast_path_shrunk || delete_result.n_filters <= 1) {
    return false;
  }
  if (state->srv->IsSlave() || state->srv->IsLoading() || state->srv->IsStopped() || state->srv->storage->IsClosing() ||
      state->srv->storage->ReachedDBSizeLimit()) {
    return false;
  }

  uint64_t older_total_slots = CalculateOlderLayersTotalSlots(delete_result);
  bool empty_tail_signal = delete_result.deleted_tail_page;

  std::string ns_key = ComposeNamespaceKey(ns, user_key, state->srv->storage->IsSlotIdEncoded());
  uint64_t now_ms = util::GetTimeStampMS();

  std::lock_guard<std::mutex> lg(state->mu);
  if (state->stopped.load(std::memory_order_acquire)) return false;

  bool capacity_feasible = (older_total_slots > 0 &&
                            static_cast<long double>(delete_result.size) <=
                                static_cast<long double>(older_total_slots) * state->config.auto_trigger_load_ratio);
  if (!empty_tail_signal && !capacity_feasible) {
    return false;
  }

  if (!empty_tail_signal) {
    auto cd_it = state->cooldowns.find(ns_key);
    if (cd_it != state->cooldowns.end()) {
      if (now_ms < cd_it->second.cooldown_until_ms) {
        return false;
      }
      if (delete_result.num_deleted_items <
          cd_it->second.last_deleted_items + state->config.min_new_deletes_after_failure) {
        return false;
      }
    }
  }

  if (state->active.has_value() && state->active->ns_key == ns_key) {
    return false;
  }

  auto pend_it = state->pending.find(ns_key);
  if (pend_it != state->pending.end()) {
    // Fixed-window coalescing: keep the existing due_time_ms so continuous deletes do not starve compaction.
    return true;
  }

  if (state->pending.size() >= state->config.max_pending_keys) {
    state->stats.dropped_pending_full++;
    return false;
  }

  PendingEntry entry;
  entry.ns = ns;
  entry.user_key = user_key;
  entry.ns_key = ns_key;
  entry.due_time_ms = now_ms + state->config.debounce_window_ms;
  entry.seq = state->next_pending_seq++;
  entry.high_priority = false;
  entry.global_gen = state->global_generation;
  entry.ns_gen = state->GetNsGenLocked(ns);
  state->pending.emplace(ns_key, std::move(entry));
  return true;
}

Status CuckooCompactionManager::EnqueueManual(const std::string &ns, const std::string &user_key, uint64_t *out_token) {
  auto state = state_;
  if (!state || state->stopped.load(std::memory_order_acquire)) {
    return {Status::NotOK, "cuckoo compaction manager is stopped"};
  }

  std::string ns_key = ComposeNamespaceKey(ns, user_key, state->srv->storage->IsSlotIdEncoded());
  uint64_t now_ms = util::GetTimeStampMS();

  bool should_dispatch = false;
  uint64_t dispatch_task_id = 0;
  uint64_t dispatch_global_gen = 0;
  uint64_t dispatch_ns_gen = 0;

  {
    std::lock_guard<std::mutex> lg(state->mu);
    if (state->stopped.load(std::memory_order_acquire)) {
      return {Status::NotOK, "cuckoo compaction manager is stopped"};
    }

    // Manual CF.COMPACT bypasses cooldown and cleans up its intrusive LRU entry.
    state->EraseCooldownLocked(ns_key);

    if (state->active.has_value() && state->active->ns_key == ns_key) {
      state->active->retrigger_requested = true;
      if (out_token != nullptr) {
        if (!state->active->next_request_token.has_value()) {
          state->active->next_request_token = state->next_request_token++;
        }
        *out_token = *state->active->next_request_token;
      }
      return Status::OK();
    }

    auto pend_it = state->pending.find(ns_key);
    if (pend_it != state->pending.end()) {
      pend_it->second.high_priority = true;
      pend_it->second.due_time_ms = 0;
      pend_it->second.global_gen = state->global_generation;
      pend_it->second.ns_gen = state->GetNsGenLocked(ns);
      if (out_token != nullptr) {
        if (!pend_it->second.request_token.has_value()) {
          pend_it->second.request_token = state->next_request_token++;
        }
        *out_token = *pend_it->second.request_token;
      }
    } else {
      if (state->pending.size() >= state->config.max_pending_keys) {
        // Evict one lowest-priority (auto-triggered) entry to make room for manual CF.COMPACT.
        auto victim = state->pending.end();
        for (auto it = state->pending.begin(); it != state->pending.end(); ++it) {
          if (!it->second.high_priority) {
            if (victim == state->pending.end() || it->second.seq < victim->second.seq) {
              victim = it;
            }
          }
        }
        if (victim == state->pending.end()) {
          state->stats.dropped_pending_full++;
          return {Status::NotOK, "cuckoo compaction queue is full"};
        }
        state->RecordTokenOutcomeLocked(victim->second.request_token, redis::CuckooCompactionOutcome::kCancelled);
        state->RecordTokenOutcomeLocked(victim->second.retrigger_token, redis::CuckooCompactionOutcome::kCancelled);
        state->pending.erase(victim);
      }

      PendingEntry entry;
      entry.ns = ns;
      entry.user_key = user_key;
      entry.ns_key = ns_key;
      entry.due_time_ms = 0;
      entry.seq = state->next_pending_seq++;
      entry.high_priority = true;
      entry.global_gen = state->global_generation;
      entry.ns_gen = state->GetNsGenLocked(ns);
      if (out_token != nullptr) {
        entry.request_token = state->next_request_token++;
        *out_token = *entry.request_token;
      }
      state->pending.emplace(ns_key, std::move(entry));
    }

    should_dispatch = state->PickNextSliceLocked(now_ms, /*allow_resume_active=*/false, &dispatch_task_id,
                                                 &dispatch_global_gen, &dispatch_ns_gen);
  }

  if (should_dispatch) {
    publishSlice(state, dispatch_task_id, dispatch_global_gen, dispatch_ns_gen);
  }
  return Status::OK();
}

void CuckooCompactionManager::OnCronTick() {
  auto state = state_;
  if (!state || state->stopped.load(std::memory_order_acquire)) return;
  if (state->srv->IsSlave() || state->srv->IsLoading() || state->srv->IsStopped() || state->srv->storage->IsClosing() ||
      state->srv->storage->ReachedDBSizeLimit()) {
    return;
  }

  uint64_t now_ms = util::GetTimeStampMS();
  bool should_dispatch = false;
  uint64_t task_id = 0;
  uint64_t global_gen = 0;
  uint64_t ns_gen = 0;

  {
    std::lock_guard<std::mutex> lg(state->mu);
    should_dispatch = state->PickNextSliceLocked(now_ms, /*allow_resume_active=*/true, &task_id, &global_gen, &ns_gen);
  }

  if (should_dispatch) {
    publishSlice(state, task_id, global_gen, ns_gen);
  }
}

void CuckooCompactionManager::InvalidateAll() {
  auto state = state_;
  if (!state) return;

  std::lock_guard<std::mutex> lg(state->mu);
  state->global_generation++;

  if (state->active.has_value()) {
    state->stats.cancelled++;
    state->RecordTokenOutcomeLocked(state->active->request_token, redis::CuckooCompactionOutcome::kCancelled);
    state->RecordTokenOutcomeLocked(state->active->next_request_token, redis::CuckooCompactionOutcome::kCancelled);
    state->active.reset();
  }
  state->in_flight = false;
  for (const auto &[_, entry] : state->pending) {
    state->RecordTokenOutcomeLocked(entry.request_token, redis::CuckooCompactionOutcome::kCancelled);
    state->RecordTokenOutcomeLocked(entry.retrigger_token, redis::CuckooCompactionOutcome::kCancelled);
  }
  state->pending.clear();
  state->cooldowns.clear();
  state->cooldown_lru.clear();
  state->cv.notify_all();
}

void CuckooCompactionManager::InvalidateNamespace(const std::string &ns) {
  auto state = state_;
  if (!state) return;

  std::lock_guard<std::mutex> lg(state->mu);
  state->ns_generations[ns]++;

  if (state->active.has_value() && state->active->ns == ns) {
    state->stats.cancelled++;
    state->RecordTokenOutcomeLocked(state->active->request_token, redis::CuckooCompactionOutcome::kCancelled);
    state->RecordTokenOutcomeLocked(state->active->next_request_token, redis::CuckooCompactionOutcome::kCancelled);
    state->active.reset();
    state->in_flight = false;
  }
  for (auto it = state->pending.begin(); it != state->pending.end();) {
    if (it->second.ns == ns) {
      state->RecordTokenOutcomeLocked(it->second.request_token, redis::CuckooCompactionOutcome::kCancelled);
      state->RecordTokenOutcomeLocked(it->second.retrigger_token, redis::CuckooCompactionOutcome::kCancelled);
      it = state->pending.erase(it);
    } else {
      ++it;
    }
  }
  for (auto it = state->cooldowns.begin(); it != state->cooldowns.end();) {
    if (it->second.ns == ns) {
      state->cooldown_lru.erase(it->second.lru_iter);
      it = state->cooldowns.erase(it);
    } else {
      ++it;
    }
  }
  state->cv.notify_all();
}

void CuckooCompactionManager::Stop() {
  auto state = state_;
  if (!state) return;

  state->stopped.store(true, std::memory_order_release);
  InvalidateAll();
}

std::optional<redis::CuckooCompactionOutcome> CuckooCompactionManager::GetRequestOutcome(uint64_t token) const {
  auto state = state_;
  if (!state) return std::nullopt;
  std::lock_guard<std::mutex> lg(state->mu);
  auto it = state->completed_tokens.find(token);
  if (it == state->completed_tokens.end()) return std::nullopt;
  return it->second;
}

bool CuckooCompactionManager::WaitForRequest(uint64_t token, std::chrono::milliseconds timeout,
                                             redis::CuckooCompactionOutcome *outcome) const {
  auto state = state_;
  if (!state) return false;

  std::unique_lock<std::mutex> lk(state->mu);
  bool found = state->cv.wait_for(
      lk, timeout, [&]() { return state->completed_tokens.find(token) != state->completed_tokens.end(); });
  if (!found) return false;
  if (outcome) *outcome = state->completed_tokens.at(token);
  return true;
}

CuckooCompactionStats CuckooCompactionManager::GetStats() const {
  auto state = state_;
  if (!state) return {};

  std::lock_guard<std::mutex> lg(state->mu);
  CuckooCompactionStats copy = state->stats;
  copy.pending_count = state->pending.size();
  copy.active_count = state->active.has_value() ? 1 : 0;
  copy.in_flight = state->in_flight;
  size_t tokens = 0;
  if (state->active.has_value()) {
    if (state->active->request_token.has_value()) tokens++;
    if (state->active->next_request_token.has_value()) tokens++;
  }
  for (const auto &[_, entry] : state->pending) {
    if (entry.request_token.has_value()) tokens++;
    if (entry.retrigger_token.has_value()) tokens++;
  }
  copy.retained_tokens = tokens;
  copy.cooldown_count = state->cooldowns.size();
  copy.cooldown_order_count = state->cooldown_lru.size();
  return copy;
}

void CuckooCompactionManager::SetConfig(const CuckooCompactionConfig &config) {
  auto state = state_;
  if (!state) return;
  std::lock_guard<std::mutex> lg(state->mu);
  state->config = config;
}

CuckooCompactionConfig CuckooCompactionManager::GetConfig() const {
  auto state = state_;
  if (!state) return {};
  std::lock_guard<std::mutex> lg(state->mu);
  return state->config;
}

void CuckooCompactionManager::SetWriteHookForTest(redis::CuckooCompactionWriteHook hook) {
  auto state = state_;
  if (!state) return;
  std::lock_guard<std::mutex> lg(state->mu);
  state->write_hook = std::move(hook);
}

void CuckooCompactionManager::publishSlice(const std::shared_ptr<State> &state, uint64_t task_id, uint64_t global_gen,
                                           uint64_t ns_gen) {
  std::weak_ptr<State> weak_state = state;
  auto s = state->task_runner->TryPublish(
      [weak_state, task_id, global_gen, ns_gen]() { runSlice(weak_state, task_id, global_gen, ns_gen); });
  if (s.IsOK()) return;

  std::lock_guard<std::mutex> lg(state->mu);
  if (!state->active.has_value() || state->active->task_id != task_id || state->active->global_gen != global_gen ||
      state->active->ns_gen != ns_gen) {
    return;
  }

  state->in_flight = false;

  if (state->stopped.load(std::memory_order_acquire)) {
    state->stats.cancelled++;
    state->RecordTokenOutcomeLocked(state->active->request_token, redis::CuckooCompactionOutcome::kCancelled);
    state->RecordTokenOutcomeLocked(state->active->next_request_token, redis::CuckooCompactionOutcome::kCancelled);
    state->active.reset();
    state->cv.notify_all();
    return;
  }

  // Queue is full: requeue back into pending with resume cursor intact so Server::cron() retries later.
  state->stats.queue_full_retries++;
  ActiveTask task = std::move(*state->active);
  state->active.reset();

  PendingEntry entry;
  entry.ns = std::move(task.ns);
  entry.user_key = std::move(task.user_key);
  entry.ns_key = std::move(task.ns_key);
  entry.due_time_ms = 0;
  entry.seq = state->next_pending_seq++;
  entry.high_priority = task.high_priority || task.retrigger_requested;
  entry.global_gen = task.global_gen;
  entry.ns_gen = task.ns_gen;
  entry.request_token = task.request_token;
  entry.retrigger_token = task.next_request_token;
  if (!task.retrigger_requested && task.cursor.initialized) {
    entry.resume_cursor = task.cursor;
  }
  state->pending[entry.ns_key] = std::move(entry);
  state->cv.notify_all();
}

void CuckooCompactionManager::finishActiveAsCancelled(const std::shared_ptr<State> &state, uint64_t task_id,
                                                      uint64_t global_gen, uint64_t ns_gen) {
  std::lock_guard<std::mutex> lg(state->mu);
  if (!state->active.has_value() || state->active->task_id != task_id || state->active->global_gen != global_gen ||
      state->active->ns_gen != ns_gen) {
    return;
  }

  state->stats.cancelled++;
  state->RecordTokenOutcomeLocked(state->active->request_token, redis::CuckooCompactionOutcome::kCancelled);
  state->RecordTokenOutcomeLocked(state->active->next_request_token, redis::CuckooCompactionOutcome::kCancelled);
  state->active.reset();
  state->in_flight = false;
  state->cv.notify_all();
}

void CuckooCompactionManager::runSlice(const std::weak_ptr<State> &weak_state, uint64_t task_id, uint64_t global_gen,
                                       uint64_t ns_gen) {
  auto state = weak_state.lock();
  if (!state) return;

  // Always clear in_flight for this matching slice on every exit path (normal, cancelled, or error)
  // so subsequent Server::cron() ticks are never permanently blocked.
  auto in_flight_guard = MakeScopeExit([&]() {
    std::lock_guard<std::mutex> lg(state->mu);
    if (state->active.has_value() && state->active->task_id == task_id && state->active->global_gen == global_gen &&
        state->active->ns_gen == ns_gen) {
      state->in_flight = false;
      state->cv.notify_all();
    }
  });

  if (state->stopped.load(std::memory_order_acquire)) return;

  std::string ns;
  std::string user_key;
  std::string ns_key;
  redis::CuckooCompactionBudget budget;
  redis::CuckooCompactionWriteHook write_hook;

  {
    std::lock_guard<std::mutex> lg(state->mu);
    if (state->stopped.load(std::memory_order_acquire) || !state->active.has_value() ||
        state->active->task_id != task_id || state->active->global_gen != global_gen ||
        state->active->ns_gen != ns_gen || state->global_generation != global_gen ||
        state->GetNsGenLocked(state->active->ns) != ns_gen) {
      return;
    }
    ns = state->active->ns;
    user_key = state->active->user_key;
    ns_key = state->active->ns_key;
    budget = state->config.slice_budget;
    write_hook = state->write_hook;
  }

  Server *srv = state->srv;
  redis::CuckooCompactionCursor local_cursor;
  redis::CuckooCompactionSliceResult slice_result;
  rocksdb::Status slice_status;
  bool cancelled_before_slice = false;
  bool stale_before_slice = false;

  {
    // Strict lock ordering: storage ReadLockGuard -> Server WorkConcurrencyGuard -> key LockGuard.
    auto db_guard = srv->storage->ReadLockGuard();
    if (srv->storage->IsClosing()) {
      cancelled_before_slice = true;
    } else {
      auto work_guard = srv->WorkConcurrencyGuard();

      // Post-lock re-verification (cannot trust checks made prior to acquiring db_guard & work_guard).
      if (state->stopped.load(std::memory_order_acquire) || srv->storage->IsClosing() || srv->IsStopped() ||
          srv->IsLoading() || srv->IsSlave() || srv->storage->ReachedDBSizeLimit()) {
        cancelled_before_slice = true;
      } else if (srv->GetConfig()->cluster_enabled) {
        int slot = GetSlotIdFromKey(user_key);
        if (!srv->cluster || !srv->cluster->IsSlotWritableByMyself(slot)) {
          cancelled_before_slice = true;
        }
      }

      if (!cancelled_before_slice) {
        // Re-check generation and snapshot cursor AFTER acquiring work_guard (FLUSHDB/FLUSHALL/REPLICAOF
        // run under WorkExclusivityGuard and may have invalidated this task while we waited).
        std::lock_guard<std::mutex> lg(state->mu);
        if (state->stopped.load(std::memory_order_acquire) || !state->active.has_value() ||
            state->active->task_id != task_id || state->active->global_gen != global_gen ||
            state->active->ns_gen != ns_gen || state->global_generation != global_gen ||
            state->GetNsGenLocked(ns) != ns_gen) {
          stale_before_slice = true;
        } else {
          local_cursor = state->active->cursor;
        }
      }

      if (!cancelled_before_slice && !stale_before_slice) {
        LockGuard key_guard(srv->storage->GetLockManager(), ns_key);
        // Fresh engine::Context scoped strictly inside all locks so its snapshot is released before db_guard unlocks.
        engine::Context ctx(srv->storage);
        redis::CuckooChain cuckoo_db(srv->storage, ns);
        slice_status = cuckoo_db.CompactTailSlice(ctx, user_key, &local_cursor, budget, &slice_result, write_hook);
      }
    }
  }

  if (stale_before_slice) return;
  if (cancelled_before_slice) {
    finishActiveAsCancelled(state, task_id, global_gen, ns_gen);
    return;
  }

  if (!slice_status.ok()) {
    WARN("[cuckoo-compact] Slice failed for ns={}, key={}: {}", ns, user_key, slice_status.ToString());
  } else if (slice_result.outcome == redis::CuckooCompactionOutcome::kShrunk) {
    INFO("[cuckoo-compact] Shrunk filter ns={}, key={}: layers_shrunk={}, remaining_filters={}", ns, user_key,
         local_cursor.layers_shrunk, slice_result.metadata_n_filters);
  }

  {
    std::lock_guard<std::mutex> lg(state->mu);
    if (state->stopped.load(std::memory_order_acquire) || !state->active.has_value() ||
        state->active->task_id != task_id || state->active->global_gen != global_gen ||
        state->active->ns_gen != ns_gen || state->global_generation != global_gen ||
        state->GetNsGenLocked(ns) != ns_gen) {
      // Stale generation or already invalidated: never touch newer state for this key.
      return;
    }

    state->stats.slices_executed++;
    state->stats.items_moved += slice_result.moved_items;
    state->stats.layers_shrunk += slice_result.layers_shrunk_in_slice;

    if (slice_result.outcome == redis::CuckooCompactionOutcome::kInProgress) {
      // Keep the active cursor in memory and release in_flight; Server::cron() dispatches the next batch.
      state->active->cursor = local_cursor;
      state->in_flight = false;
      state->cv.notify_all();
      return;
    }

    uint64_t now_ms = util::GetTimeStampMS();
    switch (slice_result.outcome) {
      case redis::CuckooCompactionOutcome::kShrunk:
        state->stats.shrunk++;
        if (slice_result.tail_blocked) {
          state->RecordCooldownLocked(ns, ns_key, now_ms, slice_result.has_metadata,
                                      slice_result.metadata_num_deleted_items);
        } else {
          state->EraseCooldownLocked(ns_key);
        }
        break;
      case redis::CuckooCompactionOutcome::kNoProgress:
        state->stats.no_progress++;
        state->RecordCooldownLocked(ns, ns_key, now_ms, slice_result.has_metadata,
                                    slice_result.metadata_num_deleted_items);
        break;
      case redis::CuckooCompactionOutcome::kCancelled:
        state->stats.cancelled++;
        break;
      case redis::CuckooCompactionOutcome::kBudgetExceeded:
        state->stats.budget_exceeded++;
        state->RecordCooldownLocked(ns, ns_key, now_ms, slice_result.has_metadata,
                                    slice_result.metadata_num_deleted_items);
        break;
      case redis::CuckooCompactionOutcome::kError:
        state->stats.error++;
        state->RecordCooldownLocked(ns, ns_key, now_ms, slice_result.has_metadata,
                                    slice_result.metadata_num_deleted_items);
        break;
      case redis::CuckooCompactionOutcome::kInProgress:
        break;
    }

    ActiveTask finished = std::move(*state->active);
    state->active.reset();
    state->in_flight = false;

    state->RecordTokenOutcomeLocked(finished.request_token, slice_result.outcome);

    if (finished.retrigger_requested) {
      if (slice_result.outcome == redis::CuckooCompactionOutcome::kShrunk && !slice_result.tail_blocked) {
        // Already collapsed all the way to n_filters == 1; satisfy coalesced manual request immediately.
        state->RecordTokenOutcomeLocked(finished.next_request_token, redis::CuckooCompactionOutcome::kShrunk);
      } else {
        PendingEntry retrigger;
        retrigger.ns = std::move(finished.ns);
        retrigger.user_key = std::move(finished.user_key);
        retrigger.ns_key = std::move(finished.ns_key);
        retrigger.due_time_ms = 0;
        retrigger.seq = state->next_pending_seq++;
        retrigger.high_priority = true;
        retrigger.global_gen = state->global_generation;
        retrigger.ns_gen = state->GetNsGenLocked(retrigger.ns);
        retrigger.request_token = finished.next_request_token;
        state->pending[retrigger.ns_key] = std::move(retrigger);
      }
    }

    state->cv.notify_all();
  }
}
