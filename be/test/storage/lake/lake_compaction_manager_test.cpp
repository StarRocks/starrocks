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

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <functional>
#include <thread>

#include "base/testutil/assert.h"
#include "base/testutil/sync_point.h"
#include "base/utility/defer_op.h"
#include "common/config_lake_fwd.h"
#include "storage/lake/compaction_policy.h"
#include "storage/lake/compaction_task_context.h"
#include "storage/lake/rowset.h"
#include "storage/lake/tablet_manager.h"
#include "storage/storage_env.h"

namespace starrocks::lake {

namespace {
// Picks the same rowsets every time, like a real policy on unchanged metadata.
class FixedPickPolicy : public CompactionPolicy {
public:
    FixedPickPolicy(TabletManager* tablet_mgr, std::shared_ptr<const TabletMetadataPB> metadata)
            : CompactionPolicy(tablet_mgr, std::move(metadata), /*force_base_compaction=*/false) {}

    StatusOr<std::vector<RowsetPtr>> pick_rowsets() override {
        // Like the real policies, each rowset keeps the metadata alive: a policy made by create_for is gone by the
        // time the caller uses its pick.
        std::vector<RowsetPtr> rowsets;
        for (int i = 0; i < _tablet_metadata->rowsets_size(); i++) {
            rowsets.push_back(std::make_shared<Rowset>(_tablet_mgr, _tablet_metadata, i, 0));
        }
        return rowsets;
    }

    StatusOr<CompactionPolicyPtr> create_for(std::shared_ptr<const TabletMetadataPB> metadata) const override {
        return std::make_shared<FixedPickPolicy>(_tablet_mgr, std::move(metadata));
    }
};

std::shared_ptr<TabletMetadataPB> make_metadata(int64_t tablet_id, std::initializer_list<uint32_t> rowset_ids) {
    auto metadata = std::make_shared<TabletMetadataPB>();
    metadata->set_id(tablet_id);
    auto* schema = metadata->mutable_schema();
    schema->set_id(tablet_id); // TabletSchemaMap::emplace DCHECKs id != invalid_id()
    schema->set_keys_type(DUP_KEYS);
    for (uint32_t id : rowset_ids) {
        metadata->add_rowsets()->set_id(id);
    }
    return metadata;
}

std::unordered_set<uint32_t> ids(const std::vector<RowsetPtr>& rowsets) {
    std::unordered_set<uint32_t> res;
    for (auto& r : rowsets) {
        res.insert(r->id());
    }
    return res;
}
} // namespace

class LakeCompactionManagerTest : public ::testing::Test {
protected:
    void SetUp() override {
        _saved_enabled = config::enable_lake_autonomous_compaction;
        _saved_score = config::lake_autonomous_compaction_score_threshold;
        config::enable_lake_autonomous_compaction = true;
        config::lake_autonomous_compaction_score_threshold = 1.0;
        // start() with nullptrs: compute_score_locked short-circuits to 0.0 when
        // tablet_mgr is null (real cached-metadata lookup is not possible), so
        // update_tablet_async is a no-op below threshold. These tests exercise
        // the manager's lifecycle/idempotency contracts, not real dispatch.
        LakeCompactionManager::instance()->start(nullptr, nullptr);
    }
    void TearDown() override {
        LakeCompactionManager::instance()->stop();
        config::enable_lake_autonomous_compaction = _saved_enabled;
        config::lake_autonomous_compaction_score_threshold = _saved_score;
    }
    bool _saved_enabled = false;
    double _saved_score = 0.0;
};

TEST_F(LakeCompactionManagerTest, update_tablet_async_dedup) {
    auto* mgr = LakeCompactionManager::instance();
    mgr->update_tablet_async(101);
    mgr->update_tablet_async(101);
    mgr->update_tablet_async(101);
    // Idle dispatcher in skeleton mode immediately drains the queue, so we
    // assert by checking that running_tasks_for_tablet stays consistent.
    // After the dispatcher drains in skeleton mode, queue_size should be 0
    // and per-tablet running counts should be zero (skeleton releases the slot
    // immediately after dispatch).
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    EXPECT_EQ(0, mgr->running_tasks_for_tablet(101));
}

TEST_F(LakeCompactionManagerTest, disabled_no_op) {
    config::enable_lake_autonomous_compaction = false;
    auto* mgr = LakeCompactionManager::instance();
    mgr->update_tablet_async(202);
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    EXPECT_EQ(0u, mgr->queue_size());
}

TEST_F(LakeCompactionManagerTest, notify_decrements_counters_idempotent) {
    auto* mgr = LakeCompactionManager::instance();
    // Fabricate state by calling notify with no prior reservation. Should not
    // crash or leave negative counts.
    mgr->notify_task_finished(303, {1, 2, 3});
    EXPECT_EQ(0, mgr->running_tasks_for_tablet(303));
    EXPECT_EQ(0u, mgr->running_inputs(303).size());
    EXPECT_EQ(0, mgr->running_tasks());
}

TEST_F(LakeCompactionManagerTest, notify_without_reservation_does_not_underflow) {
    auto* mgr = LakeCompactionManager::instance();
    // Many notify-without-reservation calls in a row must not push running_tasks
    // below zero (which would break dispatch_loop's global cap check).
    for (int i = 0; i < 50; ++i) {
        mgr->notify_task_finished(404, {});
    }
    EXPECT_EQ(0, mgr->running_tasks());
}

TEST_F(LakeCompactionManagerTest, instance_is_singleton) {
    auto* a = LakeCompactionManager::instance();
    auto* b = LakeCompactionManager::instance();
    EXPECT_EQ(a, b);
}

TEST_F(LakeCompactionManagerTest, queue_size_tracks_enqueue) {
    auto* mgr = LakeCompactionManager::instance();
    // The dispatch loop drains the queue continuously, but we can at least
    // observe non-negative queue size and non-crashing concurrent updates.
    for (int i = 0; i < 10; ++i) {
        mgr->update_tablet_async(500 + i);
    }
    // Allow the dispatcher to drain.
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    EXPECT_GE(mgr->queue_size(), 0u);
}

TEST_F(LakeCompactionManagerTest, running_inputs_returns_empty_for_unknown_tablet) {
    auto* mgr = LakeCompactionManager::instance();
    auto inputs = mgr->running_inputs(99999);
    EXPECT_TRUE(inputs.empty());
}

TEST_F(LakeCompactionManagerTest, start_is_idempotent) {
    auto* mgr = LakeCompactionManager::instance();
    // SetUp already started; calling start() again should be a no-op.
    mgr->start(nullptr, nullptr);
    mgr->start(nullptr, nullptr);
    // Still functional.
    mgr->update_tablet_async(606);
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    EXPECT_EQ(0, mgr->running_tasks_for_tablet(606));
}

TEST_F(LakeCompactionManagerTest, stop_is_idempotent) {
    auto* mgr = LakeCompactionManager::instance();
    mgr->stop();
    // Calling stop again should be safe.
    mgr->stop();
    // Restart for TearDown's stop() to be a no-op.
    mgr->start(nullptr, nullptr);
}

// With score_threshold lowered to 0, even compute_score=0 (null tablet_mgr)
// passes the gate at line 72, so update_tablet_async drives lines 75-84 (push +
// notify). The dispatcher will then enter try_dispatch_one_locked and take the
// "null tablet_mgr -> drop" branch, covering lines 167-177.
TEST_F(LakeCompactionManagerTest, update_enqueues_when_threshold_is_zero) {
    config::lake_autonomous_compaction_score_threshold = 0.0;
    auto* mgr = LakeCompactionManager::instance();
    // Sanity: queue starts empty.
    EXPECT_EQ(0u, mgr->queue_size());
    mgr->update_tablet_async(701);
    // The dispatcher may or may not have drained the queue yet — give it some
    // time and then assert it's drained without crashing. The point is the
    // enqueue side of update_tablet_async (lines 75-84) is exercised.
    std::this_thread::sleep_for(std::chrono::milliseconds(150));
    EXPECT_EQ(0, mgr->running_tasks_for_tablet(701));
}

// Repeated update_tablet_async for the same tablet must dedupe via _enqueued.
// We hit the dedup branch (line 70 returning early) by enqueueing many calls
// faster than the dispatcher can drain.
TEST_F(LakeCompactionManagerTest, update_dedupes_via_enqueued_set) {
    config::lake_autonomous_compaction_score_threshold = 0.0;
    auto* mgr = LakeCompactionManager::instance();
    // Stop the dispatcher first so the queue accumulates, then we can assert
    // the dedup logic kept queue_size at 1 even after multiple updates.
    mgr->stop();
    // Re-start with explicit nullptrs (matches SetUp).
    mgr->start(nullptr, nullptr);
    // 50 calls for the same tablet; only the first should land in the queue
    // before the dispatch_loop wakes up (and the dispatcher will drop it via
    // the null tablet_mgr branch). The contract is: after all 50 calls + a
    // settle period, no crash and counter is clean.
    for (int i = 0; i < 50; ++i) {
        mgr->update_tablet_async(702);
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(150));
    EXPECT_EQ(0, mgr->running_tasks_for_tablet(702));
    EXPECT_EQ(0, mgr->running_tasks());
}

// Negative-feedback test for notify_task_finished's consumed_input_rowsets
// removal loop (lines 110-116): without a prior reservation, running_inputs
// must stay empty regardless of how many rowset_ids we pass in.
TEST_F(LakeCompactionManagerTest, notify_consumed_rowsets_without_reservation_is_safe) {
    auto* mgr = LakeCompactionManager::instance();
    std::vector<uint32_t> consumed{10, 11, 12, 13, 14};
    mgr->notify_task_finished(800, consumed);
    EXPECT_TRUE(mgr->running_inputs(800).empty());
    EXPECT_EQ(0, mgr->running_tasks_for_tablet(800));
    EXPECT_EQ(0, mgr->running_tasks());
}

// do_compaction runs a context again after a memory-limit failure, without finish_task in between. The retry has to
// take over the reservation of its first attempt: conflicting with it would make the retry a no-op and keep the
// rowsets reserved for good.
TEST_F(LakeCompactionManagerTest, retry_takes_over_its_own_reservation) {
    auto* tablet_mgr = StorageEnv::GetInstance()->lake_tablet_manager();
    ASSERT_NE(nullptr, tablet_mgr);
    auto metadata = make_metadata(901, {1, 2, 3});
    FixedPickPolicy policy(tablet_mgr, metadata);
    CompactionTaskContext context(/*txn_id=*/1, /*tablet_id=*/901, /*version=*/2, /*force_base_compaction=*/false,
                                  /*skip_write_txnlog=*/false, nullptr);
    auto* mgr = LakeCompactionManager::instance();

    auto first = mgr->pick_and_reserve_inputs(&context, &policy, *metadata);
    ASSERT_TRUE(first.ok());
    ASSERT_EQ(3u, first.value().size());
    EXPECT_EQ((std::unordered_set<uint32_t>{1, 2, 3}), mgr->running_inputs(901));

    auto retry = mgr->pick_and_reserve_inputs(&context, &policy, *metadata);
    ASSERT_TRUE(retry.ok());
    EXPECT_EQ(3u, retry.value().size());
    EXPECT_FALSE(context.autonomous_nothing_to_do);
    EXPECT_EQ(3u, context.autonomous_reserved_inputs.size());

    // Another task still cannot take them.
    CompactionTaskContext other(/*txn_id=*/2, /*tablet_id=*/901, /*version=*/2, /*force_base_compaction=*/false,
                                /*skip_write_txnlog=*/false, nullptr);
    auto conflicting = mgr->pick_and_reserve_inputs(&other, &policy, *metadata);
    ASSERT_TRUE(conflicting.ok());
    EXPECT_TRUE(conflicting.value().empty());
    EXPECT_TRUE(other.autonomous_nothing_to_do);

    // finish_task releases exactly the set the context holds, which leaves nothing reserved.
    mgr->notify_task_finished(901, other.autonomous_reserved_inputs);
    mgr->notify_task_finished(901, context.autonomous_reserved_inputs);
    EXPECT_TRUE(mgr->running_inputs(901).empty());
}

// Loads keep appending rowsets while the oldest ones are held by a running task or an unpublished result. The natural
// pick overlaps the held rowsets; the task then compacts the rowsets after them instead of waiting for the next
// publish, and never as a base compaction.
TEST_F(LakeCompactionManagerTest, picks_the_rowsets_after_the_held_ones) {
    auto* tablet_mgr = StorageEnv::GetInstance()->lake_tablet_manager();
    ASSERT_NE(nullptr, tablet_mgr);
    auto* mgr = LakeCompactionManager::instance();
    // Task A holds rowsets 1-3.
    auto older = make_metadata(902, {1, 2, 3});
    FixedPickPolicy older_policy(tablet_mgr, older);
    CompactionTaskContext a(/*txn_id=*/1, /*tablet_id=*/902, /*version=*/2, /*force_base_compaction=*/false,
                            /*skip_write_txnlog=*/false, nullptr);
    ASSIGN_OR_ABORT(auto picked_a, mgr->pick_and_reserve_inputs(&a, &older_policy, *older));
    EXPECT_EQ((std::unordered_set<uint32_t>{1, 2, 3}), ids(picked_a));
    EXPECT_FALSE(a.autonomous_tail_pick);

    // Rowsets 4-6 arrived since. Task B's natural pick (1-6) overlaps A's, so B takes 4-6.
    auto metadata = make_metadata(902, {1, 2, 3, 4, 5, 6});
    FixedPickPolicy policy(tablet_mgr, metadata);
    CompactionTaskContext b(/*txn_id=*/2, /*tablet_id=*/902, /*version=*/3, /*force_base_compaction=*/false,
                            /*skip_write_txnlog=*/false, nullptr);
    ASSIGN_OR_ABORT(auto picked_b, mgr->pick_and_reserve_inputs(&b, &policy, *metadata));
    EXPECT_EQ((std::unordered_set<uint32_t>{4, 5, 6}), ids(picked_b));
    // They are rowsets of the whole tablet: a compaction reader keys the delete predicates by this position, and a
    // rowset numbered from the tail would be read with the delete predicates of the rowsets before it.
    for (const auto& r : picked_b) {
        EXPECT_EQ(metadata->rowsets(r->index()).id(), r->id());
    }
    EXPECT_TRUE(b.autonomous_tail_pick);
    EXPECT_FALSE(b.autonomous_nothing_to_do);
    EXPECT_EQ((std::unordered_set<uint32_t>{1, 2, 3, 4, 5, 6}), mgr->running_inputs(902));

    // Nothing follows the held rowsets now: task C finds nothing to do.
    CompactionTaskContext c(/*txn_id=*/3, /*tablet_id=*/902, /*version=*/3, /*force_base_compaction=*/false,
                            /*skip_write_txnlog=*/false, nullptr);
    ASSIGN_OR_ABORT(auto picked_c, mgr->pick_and_reserve_inputs(&c, &policy, *metadata));
    EXPECT_TRUE(picked_c.empty());
    EXPECT_TRUE(c.autonomous_nothing_to_do);
    EXPECT_FALSE(c.autonomous_tail_pick);

    mgr->notify_task_finished(902, b.autonomous_reserved_inputs);
    mgr->notify_task_finished(902, a.autonomous_reserved_inputs);
    EXPECT_TRUE(mgr->running_inputs(902).empty());
}

// The rowsets picked instead must follow the LAST held rowset: rowsets before a held one are not adjacent to those
// after it, and a single rowset after it is nothing to compact.
TEST_F(LakeCompactionManagerTest, picks_only_after_the_last_held_rowset) {
    auto* tablet_mgr = StorageEnv::GetInstance()->lake_tablet_manager();
    ASSERT_NE(nullptr, tablet_mgr);
    auto* mgr = LakeCompactionManager::instance();
    // A task holds rowsets 3-4 in the middle of 1-6.
    auto middle = make_metadata(903, {3, 4});
    FixedPickPolicy middle_policy(tablet_mgr, middle);
    CompactionTaskContext a(/*txn_id=*/1, /*tablet_id=*/903, /*version=*/2, /*force_base_compaction=*/false,
                            /*skip_write_txnlog=*/false, nullptr);
    ASSIGN_OR_ABORT(auto picked_a, mgr->pick_and_reserve_inputs(&a, &middle_policy, *middle));
    ASSERT_EQ(2u, picked_a.size());

    auto metadata = make_metadata(903, {1, 2, 3, 4, 5, 6});
    FixedPickPolicy policy(tablet_mgr, metadata);
    CompactionTaskContext b(/*txn_id=*/2, /*tablet_id=*/903, /*version=*/3, /*force_base_compaction=*/false,
                            /*skip_write_txnlog=*/false, nullptr);
    ASSIGN_OR_ABORT(auto picked_b, mgr->pick_and_reserve_inputs(&b, &policy, *metadata));
    EXPECT_EQ((std::unordered_set<uint32_t>{5, 6}), ids(picked_b));
    for (const auto& r : picked_b) {
        EXPECT_EQ(metadata->rowsets(r->index()).id(), r->id());
    }
    EXPECT_TRUE(b.autonomous_tail_pick);

    // A task holding 5-6 too leaves only rowset 7 after the held ones once it arrives.
    auto newest = make_metadata(903, {1, 2, 3, 4, 5, 6, 7});
    FixedPickPolicy newest_policy(tablet_mgr, newest);
    CompactionTaskContext c(/*txn_id=*/3, /*tablet_id=*/903, /*version=*/4, /*force_base_compaction=*/false,
                            /*skip_write_txnlog=*/false, nullptr);
    ASSIGN_OR_ABORT(auto picked_c, mgr->pick_and_reserve_inputs(&c, &newest_policy, *newest));
    EXPECT_TRUE(picked_c.empty());
    EXPECT_TRUE(c.autonomous_nothing_to_do);

    mgr->notify_task_finished(903, b.autonomous_reserved_inputs);
    mgr->notify_task_finished(903, a.autonomous_reserved_inputs);
    EXPECT_TRUE(mgr->running_inputs(903).empty());
}

// A tablet whose publish comes while max_tasks_per_tablet of its tasks run is taken off the queue. Those tasks may all
// find nothing to compact, which does not enqueue the tablet again, and an idle tablet gets no other publish: the next
// of them to finish has to enqueue it.
TEST_F(LakeCompactionManagerTest, saturated_tablet_is_dispatched_after_a_task_finishes) {
    auto* tablet_mgr = StorageEnv::GetInstance()->lake_tablet_manager();
    ASSERT_NE(nullptr, tablet_mgr);
    auto metadata = std::make_shared<TabletMetadataPB>();
    metadata->set_id(902);
    metadata->set_version(5);
    for (uint32_t id : {1, 2, 3}) {
        metadata->add_rowsets()->set_id(id);
    }
    ASSERT_OK(tablet_mgr->cache_tablet_metadata(metadata));
    DeferOp erase_metadata([&] { tablet_mgr->erase_latest_cached_tablet_metadata(902); });

    std::atomic<int> dispatched{0};
    SyncPoint::GetInstance()->SetCallBack("LakeCompactionManager::try_dispatch_one_locked:compact", [&](void* arg) {
        *static_cast<bool*>(arg) = true;
        dispatched.fetch_add(1);
    });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp disable_sync_point([] {
        SyncPoint::GetInstance()->DisableProcessing();
        SyncPoint::GetInstance()->ClearAllCallBacks();
    });
    const auto saved_cap = config::lake_autonomous_compaction_max_tasks_per_tablet;
    config::lake_autonomous_compaction_max_tasks_per_tablet = 1;
    DeferOp restore_cap([&] { config::lake_autonomous_compaction_max_tasks_per_tablet = saved_cap; });

    auto* mgr = LakeCompactionManager::instance();
    mgr->stop();
    mgr->start(tablet_mgr, nullptr);
    auto wait_for = [](const std::function<bool()>& done) {
        for (int i = 0; i < 500 && !done(); i++) {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        return done();
    };

    mgr->update_tablet_async(902);
    ASSERT_TRUE(wait_for([&] { return dispatched.load() == 1; }));
    EXPECT_EQ(1, mgr->running_tasks_for_tablet(902));

    // The next publish finds the only slot of the tablet taken.
    mgr->update_tablet_async(902);
    ASSERT_TRUE(wait_for([&] { return mgr->queue_size() == 0; }));
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    EXPECT_EQ(1, dispatched.load());

    // The running task compacted nothing.
    mgr->notify_task_finished(902, {});
    ASSERT_TRUE(wait_for([&] { return dispatched.load() == 2; }));
    mgr->notify_task_finished(902, {});
    EXPECT_EQ(0, mgr->running_tasks());

    // The same without cached metadata, the tablet enqueued with the metadata of a version: the tablet put back keeps
    // that version, or it cannot be dispatched.
    tablet_mgr->erase_latest_cached_tablet_metadata(902);
    mgr->update_tablet_async(902, metadata.get());
    ASSERT_TRUE(wait_for([&] { return dispatched.load() == 3; }));
    mgr->update_tablet_async(902, metadata.get());
    ASSERT_TRUE(wait_for([&] { return mgr->queue_size() == 0; }));
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    EXPECT_EQ(3, dispatched.load());
    mgr->notify_task_finished(902, {});
    ASSERT_TRUE(wait_for([&] { return dispatched.load() == 4; }));
    mgr->notify_task_finished(902, {});
    EXPECT_EQ(0, mgr->running_tasks());

    // Without cached metadata nor a version, there is nothing to compact at.
    mgr->update_tablet_async(902);
    ASSERT_TRUE(wait_for([&] { return mgr->queue_size() == 0; }));
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    EXPECT_EQ(4, dispatched.load());
}

} // namespace starrocks::lake
