// Copyright 2021-present StarRocks, Inc. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "storage/lake/lake_compaction_manager.h"

#include <bvar/bvar.h>
#include <google/protobuf/service.h>

#include <algorithm>

#include "base/testutil/sync_point.h"
#include "common/config_lake_fwd.h"
#include "common/logging.h"
#include "gen_cpp/lake_service.pb.h"
#include "storage/lake/compaction_policy.h"
#include "storage/lake/compaction_result_manager.h"
#include "storage/lake/compaction_scheduler.h"
#include "storage/lake/compaction_task_context.h"
#include "storage/lake/rowset.h"
#include "storage/lake/tablet_manager.h"

namespace starrocks::lake {

// Phase 5 metrics. These are best-effort counters that allow operators to detect
// queue blow-ups, dispatch starvation, or local-result accumulation. Values are
// approximate (queue size sampled lazily; running_tasks updated on each dispatch
// and finish).
static bvar::Adder<int64_t> g_autonomous_completed_tasks("lake_autonomous_compaction_completed_tasks");
static bvar::Adder<int64_t> g_autonomous_dispatched_tasks("lake_autonomous_compaction_dispatched_tasks");
static bvar::Adder<int64_t> g_autonomous_skipped_tasks("lake_autonomous_compaction_skipped_tasks");
static bvar::Adder<int64_t> g_autonomous_expired_results("lake_autonomous_compaction_expired_results");

LakeCompactionManager* LakeCompactionManager::instance() {
    static LakeCompactionManager s_instance;
    return &s_instance;
}

void LakeCompactionManager::start(TabletManager* tablet_mgr, CompactionResultManager* result_mgr) {
    std::lock_guard<std::mutex> guard(_mu);
    if (_started) return;
    _tablet_mgr = tablet_mgr;
    _result_mgr = result_mgr;
    _stopping.store(false, std::memory_order_relaxed);
    _started = true;
    _dispatch_thread = std::thread([this] { dispatch_loop(); });
    LOG(INFO) << "LakeCompactionManager started";
}

void LakeCompactionManager::stop() {
    {
        std::lock_guard<std::mutex> guard(_mu);
        if (!_started) return;
        _stopping.store(true, std::memory_order_relaxed);
        _cv.notify_all();
    }
    if (_dispatch_thread.joinable()) _dispatch_thread.join();
    std::lock_guard<std::mutex> guard(_mu);
    _started = false;
    // The next publish or collect of a tablet enqueues it again. Running tasks keep their reservations until they
    // finish.
    _queue = decltype(_queue)();
    _enqueued.clear();
    _deferred.clear();
    LOG(INFO) << "LakeCompactionManager stopped";
}

void LakeCompactionManager::update_tablet_async(int64_t tablet_id, const TabletMetadataPB* metadata) {
    if (!config::enable_lake_autonomous_compaction) return;
    std::lock_guard<std::mutex> guard(_mu);
    if (!_started) return;
    if (metadata != nullptr) {
        enqueue_locked(tablet_id, static_cast<double>(metadata->rowsets_size()), metadata->version());
    } else {
        enqueue_locked(tablet_id);
    }
}

void LakeCompactionManager::enqueue_locked(int64_t tablet_id, double uncached_score, int64_t uncached_version) {
    if (_enqueued.count(tablet_id) > 0) return;
    double score = compute_score_locked(tablet_id);
    int64_t version = 0;
    if (score <= 0) {
        score = uncached_score;
        version = uncached_version;
    }
    if (score < config::lake_autonomous_compaction_score_threshold) {
        return;
    }
    TabletEntry e;
    e.tablet_id = tablet_id;
    e.score = score;
    e.enqueue_time_ms = static_cast<int64_t>(time(nullptr)) * 1000;
    e.version = version;
    _queue.push(e);
    _enqueued.insert(tablet_id);
    _cv.notify_one();
}

double LakeCompactionManager::compute_score_locked(int64_t tablet_id) {
    // Score from the latest cached metadata: rowset count is a cheap proxy that
    // matches the SizeTieredCompactionPolicy intuition (more rowsets -> more
    // value to compact). Returning 0 when no cache hit deliberately suppresses
    // dispatch for cold tablets — they will be picked up the first time
    // publish_version warms their metadata.
    if (_tablet_mgr == nullptr) return 0.0;
    auto metadata = _tablet_mgr->get_latest_cached_tablet_metadata(tablet_id);
    if (metadata == nullptr) return 0.0;
    return static_cast<double>(metadata->rowsets_size());
}

void LakeCompactionManager::notify_task_finished(int64_t tablet_id,
                                                 const std::vector<uint32_t>& consumed_input_rowsets) {
    std::lock_guard<std::mutex> guard(_mu);
    // Only decrement when there is a matching reservation. notify without a
    // prior dispatch (test fixtures, racy retry paths) must not let counters
    // go negative — that would break the global-cap check in dispatch_loop.
    auto it = _running_per_tablet.find(tablet_id);
    bool had_reservation = (it != _running_per_tablet.end());
    if (had_reservation) {
        if (--it->second <= 0) _running_per_tablet.erase(it);
    }
    auto rit = _running_inputs.find(tablet_id);
    if (rit != _running_inputs.end()) {
        for (uint32_t rid : consumed_input_rowsets) {
            auto pit = rit->second.find(rid);
            if (pit != rit->second.end()) rit->second.erase(pit);
        }
        if (rit->second.empty()) _running_inputs.erase(rit);
    }
    if (had_reservation) {
        int64_t prev = _running_total.fetch_sub(1, std::memory_order_relaxed);
        DCHECK_GT(prev, 0) << "running_total underflow";
        g_autonomous_completed_tasks << 1;
        auto dit = _deferred.find(tablet_id);
        if (dit != _deferred.end()) {
            TabletEntry deferred = dit->second;
            _deferred.erase(dit);
            if (_started && config::enable_lake_autonomous_compaction) {
                enqueue_locked(tablet_id, deferred.score, deferred.version);
            }
        }
    }
    _cv.notify_one();
}

size_t LakeCompactionManager::queue_size() const {
    std::lock_guard<std::mutex> guard(_mu);
    return _queue.size();
}

int64_t LakeCompactionManager::running_tasks_for_tablet(int64_t tablet_id) const {
    std::lock_guard<std::mutex> guard(_mu);
    auto it = _running_per_tablet.find(tablet_id);
    return it == _running_per_tablet.end() ? 0 : it->second;
}

std::unordered_set<uint32_t> LakeCompactionManager::running_inputs(int64_t tablet_id) const {
    std::lock_guard<std::mutex> guard(_mu);
    auto it = _running_inputs.find(tablet_id);
    if (it == _running_inputs.end()) return {};
    return std::unordered_set<uint32_t>(it->second.begin(), it->second.end());
}

StatusOr<std::vector<RowsetPtr>> LakeCompactionManager::pick_and_reserve_inputs(CompactionTaskContext* context,
                                                                                CompactionPolicy* policy,
                                                                                const TabletMetadataPB& metadata) {
    const int64_t tablet_id = context->tablet_id;

    // Let the policy choose its natural input set. pick_rowsets() returns a
    // CONTIGUOUS (adjacent in metadata) run of rowsets — the apply path
    // (apply_compaction_log_single_output) requires adjacency, so we must NOT
    // post-filter individual rowsets out of this block (that could leave a
    // non-adjacent set that fails at publish/apply). We therefore reserve the
    // block all-or-nothing below.
    ASSIGN_OR_RETURN(auto picked, policy->pick_rowsets());

    // The rowset ids that are off-limits: those held by an in-flight task on this tablet (running_inputs) plus those
    // held by a not-yet-published local result (excluded_inputs). This is THE invariant that prevents the same rowsets
    // from being compacted twice between an autonomous EXECUTE and the eventual FE COLLECT_AND_PUBLISH. Read them
    // under _mu: a task records its result before notify_task_finished releases its reservation under _mu, so every
    // rowset of a finishing task is in one of the two sets.
    auto held_inputs_locked = [&]() {
        std::unordered_set<uint32_t> held;
        if (_result_mgr != nullptr) {
            held = _result_mgr->excluded_inputs(tablet_id, metadata);
        }
        auto it = _running_inputs.find(tablet_id);
        if (it != _running_inputs.end()) {
            held.insert(it->second.begin(), it->second.end());
        }
        return held;
    };
    // All-or-nothing: if ANY rowset of the block is held, another task is (or will be) compacting an overlapping
    // range, so the block is not reserved; this keeps input sets disjoint AND each block adjacent.
    std::vector<RowsetPtr> reserved;
    auto reserve_if_free_locked = [&](const std::vector<RowsetPtr>& block, const std::unordered_set<uint32_t>& held) {
        if (block.empty()) return;
        for (auto& r : block) {
            if (held.count(r->id()) > 0) return;
        }
        auto& running = _running_inputs[tablet_id];
        for (auto& r : block) {
            running.insert(r->id());
            reserved.push_back(r);
        }
    };

    std::unordered_set<uint32_t> held;
    {
        std::lock_guard<std::mutex> guard(_mu);
        // A memory-limit retry runs the same context again without finish_task: give back what its earlier
        // attempt reserved, or the retry conflicts with that reservation and leaves it held forever.
        auto it = _running_inputs.find(tablet_id);
        if (it != _running_inputs.end()) {
            for (uint32_t rid : context->autonomous_reserved_inputs) {
                auto rit = it->second.find(rid);
                if (rit != it->second.end()) it->second.erase(rit);
            }
            if (it->second.empty()) _running_inputs.erase(it);
        }
        context->autonomous_reserved_inputs.clear();
        held = held_inputs_locked();
        reserve_if_free_locked(picked, held);
    }

    // The natural pick overlaps rowsets that a running task or an unpublished result holds. A result is held until
    // the next publish of its partition, at least lake_compaction_interval_ms_on_success later, while loads keep
    // adding rowsets behind it; waiting for that publish leaves the tablet uncompacted for a whole publish interval.
    // Pick again among the rowsets after the last held one: loads append rowsets, so these are adjacent in the tablet,
    // as the apply path requires, and no other task or result holds any of them.
    context->autonomous_tail_pick = false;
    if (reserved.empty() && !picked.empty() && !held.empty()) {
        int first = 0;
        for (int i = 0; i < metadata.rowsets_size(); i++) {
            if (held.count(metadata.rowsets(i).id()) > 0) first = i + 1;
        }
        if (first > 0 && metadata.rowsets_size() - first >= 2) {
            ASSIGN_OR_RETURN(auto tail_picked, policy->pick_rowsets_from(first));
            std::lock_guard<std::mutex> guard(_mu);
            // Another task may have reserved some of them since `held` was read.
            reserve_if_free_locked(tail_picked, held_inputs_locked());
            context->autonomous_tail_pick = !reserved.empty();
        }
    }

    // Record exactly what we reserved so finish_task releases the same set on any
    // outcome (success or failure), making the reservation leak-proof.
    context->autonomous_reserved_inputs.reserve(reserved.size());
    for (auto& r : reserved) {
        context->autonomous_reserved_inputs.push_back(r->id());
    }
    context->autonomous_nothing_to_do = reserved.empty();
    return reserved;
}

void LakeCompactionManager::dispatch_loop() {
    std::unique_lock<std::mutex> lock(_mu);
    while (!_stopping.load(std::memory_order_relaxed)) {
        _cv.wait_for(lock, std::chrono::seconds(1), [this] {
            if (_stopping.load(std::memory_order_relaxed)) return true;
            if (_queue.empty()) return false;
            // Wake when there's queue work AND we're under global cap.
            return _running_total.load(std::memory_order_relaxed) <
                   config::lake_autonomous_compaction_max_concurrent_tasks;
        });
        if (_stopping.load(std::memory_order_relaxed)) break;
        expire_results_if_needed(lock);
        while (!_queue.empty() && _running_total.load(std::memory_order_relaxed) <
                                          config::lake_autonomous_compaction_max_concurrent_tasks) {
            if (!try_dispatch_one_locked(lock)) break;
        }
    }
}

void LakeCompactionManager::expire_results_if_needed(std::unique_lock<std::mutex>& lock) {
    const int64_t now = static_cast<int64_t>(time(nullptr));
    if (_result_mgr == nullptr || now - _last_expire_time_s < kExpireIntervalSeconds) {
        return;
    }
    _last_expire_time_s = now;
    // A result that no collect took for this long will not be collected here: its tablet was dropped, moved to
    // another node or replaced. Without this its file would stay, also across restarts, counting against
    // lake_autonomous_compaction_local_result_dir_max_bytes until no result fits any more.
    lock.unlock();
    size_t expired = _result_mgr->expire_results((now - CompactionResultManager::kResultTtlSeconds) * 1000);
    lock.lock();
    if (expired > 0) {
        g_autonomous_expired_results << static_cast<int64_t>(expired);
    }
}

namespace {
// Owns a synthesized CompactRequest/CompactResponse so the existing
// CompactionScheduler can run an autonomous compaction without an RPC. The
// scheduler invokes Run() once after CompactionTaskCallback::finish_task has
// already called notify_task_finished + update_tablet_async (wired in
// compaction_scheduler.cpp::finish_task when context->write_to_local_result is
// set), so this closure only has to release the heap allocations.
class AutonomousDispatchClosure : public ::google::protobuf::Closure {
public:
    AutonomousDispatchClosure(std::unique_ptr<CompactRequest> req, std::unique_ptr<CompactResponse> resp)
            : _req(std::move(req)), _resp(std::move(resp)) {}

    CompactRequest* request() { return _req.get(); }
    CompactResponse* response() { return _resp.get(); }

    void Run() override { delete this; }

private:
    std::unique_ptr<CompactRequest> _req;
    std::unique_ptr<CompactResponse> _resp;
};
} // namespace

bool LakeCompactionManager::try_dispatch_one_locked(std::unique_lock<std::mutex>& lock) {
    if (_queue.empty()) return false;
    TabletEntry top = _queue.top();
    int64_t tablet_id = top.tablet_id;
    auto perTabletIt = _running_per_tablet.find(tablet_id);
    int64_t per_tablet_running = (perTabletIt == _running_per_tablet.end()) ? 0 : perTabletIt->second;
    if (per_tablet_running >= config::lake_autonomous_compaction_max_tasks_per_tablet) {
        // This tablet is saturated. To avoid head-of-line blocking we take it off the
        // queue, and notify_task_finished enqueues it again with a fresh score.
        _queue.pop();
        _enqueued.erase(tablet_id);
        if (per_tablet_running > 0) {
            _deferred.insert_or_assign(tablet_id, top);
        }
        g_autonomous_skipped_tasks << 1;
        return true; // we did make progress on the queue
    }
    if (_tablet_mgr == nullptr || _tablet_mgr->compaction_scheduler() == nullptr) {
        // Defensive: start() ran without a fully-initialized tablet_mgr. Drop the
        // entry to avoid hot-looping on the same tablet; update_tablet_async is
        // idempotent so callers will eventually re-enqueue.
        _queue.pop();
        _enqueued.erase(tablet_id);
        g_autonomous_skipped_tasks << 1;
        return true;
    }

    if (_result_mgr != nullptr && _result_mgr->is_full()) {
        // Its result could not be persisted: do not compact (and write output files) for nothing. The tablet
        // is enqueued again by its next publish.
        _queue.pop();
        _enqueued.erase(tablet_id);
        g_autonomous_skipped_tasks << 1;
        LOG_EVERY_N(WARNING, 100) << "LakeCompactionManager: local result dir is full (" << _result_mgr->total_bytes()
                                  << " bytes), skipping autonomous compaction";
        return true;
    }

    // Resolve the base_version under the lock so we don't race with a concurrent
    // notify_task_finished re-evaluating priority. A cold tablet has no cached
    // metadata; unless it was enqueued with a version, treat that as "skip" rather
    // than dispatch with version=0.
    auto metadata = _tablet_mgr->get_latest_cached_tablet_metadata(tablet_id);
    int64_t base_version = std::max(metadata != nullptr ? metadata->version() : int64_t{0}, top.version);
    if (base_version <= 0) {
        _queue.pop();
        _enqueued.erase(tablet_id);
        g_autonomous_skipped_tasks << 1;
        return true;
    }

    _queue.pop();
    _enqueued.erase(tablet_id);

    // Reserve slots before releasing the lock so a concurrent dispatch sees us.
    // The matching decrement happens in compaction_scheduler.cpp::finish_task
    // (via notify_task_finished) when the task completes.
    _running_per_tablet[tablet_id] = per_tablet_running + 1;
    _running_total.fetch_add(1, std::memory_order_relaxed);

    int64_t txn_id = _autonomous_txn_counter.fetch_add(1, std::memory_order_relaxed);
    auto* scheduler = _tablet_mgr->compaction_scheduler();

    // Drop the lock for the actual scheduler->compact() call so workers that
    // run finish_task can re-enter notify_task_finished without deadlocking.
    lock.unlock();

    auto req = std::make_unique<CompactRequest>();
    req->add_tablet_ids(tablet_id);
    req->set_txn_id(txn_id);
    req->set_version(base_version);
    req->set_write_to_local_result(true);
    auto resp = std::make_unique<CompactResponse>();
    auto* done = new AutonomousDispatchClosure(std::move(req), std::move(resp));
    LOG(INFO) << "LakeCompactionManager dispatching tablet=" << tablet_id << " score=" << top.score
              << " base_version=" << base_version << " txn=" << txn_id;
    g_autonomous_dispatched_tasks << 1;
    // A test can take the place of the scheduler, and then finishes the task itself.
    bool taken_by_test = false;
    TEST_SYNC_POINT_CALLBACK("LakeCompactionManager::try_dispatch_one_locked:compact", &taken_by_test);
    if (taken_by_test) {
        done->Run();
    } else {
        // Pass nullptr controller: CompactionScheduler::compact only touches the
        // controller in reject_request, which itself does not dereference it.
        scheduler->compact(/*controller=*/nullptr, done->request(), done->response(), done);
    }

    lock.lock();
    return true;
}

} // namespace starrocks::lake
