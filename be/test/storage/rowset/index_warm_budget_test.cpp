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

#include "storage/rowset/index_warm_budget.h"

#include <gtest/gtest.h>

#include <atomic>
#include <memory>
#include <thread>
#include <vector>

#include "common/config_lake_fwd.h"
#include "common/config_staros_worker_fwd.h"
#include "io/seekable_input_stream.h"
#include "storage/storage_metrics.h"

namespace starrocks {

namespace {

// A warm whose fills finish when the test says so.
class FakeWarmHandle final : public io::CacheWarmHandle {
public:
    explicit FakeWarmHandle(size_t submitted) : _submitted(submitted), _pending(submitted) {}
    size_t submitted_blocks() const override { return _submitted; }
    size_t pending_blocks() const override { return _pending.load(); }
    void set_pending(size_t pending) { _pending.store(pending); }

private:
    const size_t _submitted;
    std::atomic<size_t> _pending;
};

// A stream that is a slice starting at |bundle_offset| of its physical file.
class SliceStream final : public io::SeekableInputStream {
public:
    explicit SliceStream(int64_t bundle_offset) : _bundle_offset(bundle_offset) {}
    StatusOr<int64_t> read(void*, int64_t) override { return 0; }
    Status seek(int64_t) override { return Status::OK(); }
    StatusOr<int64_t> position() override { return 0; }
    StatusOr<int64_t> get_size() override { return 0; }
    int64_t bundle_offset() const override { return _bundle_offset; }

private:
    const int64_t _bundle_offset;
};

class IndexWarmBudgetTest : public testing::Test {
protected:
    void SetUp() override {
        _old_limit = config::lake_scan_warm_index_max_urgent_blocks;
        config::lake_scan_warm_index_max_urgent_blocks = 4;
        _budget = IndexWarmBudget::instance();
        // Handles of earlier tests that are gone give their blocks back.
        _budget->reclaim();
        ASSERT_EQ(0, _budget->held_blocks());
    }
    void TearDown() override {
        _budget->reclaim();
        config::lake_scan_warm_index_max_urgent_blocks = _old_limit;
    }

    // Reserves |blocks| and tracks a handle of |blocks| pending blocks for them when urgent.
    std::shared_ptr<FakeWarmHandle> warm(size_t blocks, bool* urgent) {
        const auto reservation = _budget->reserve(blocks);
        *urgent = reservation.urgent;
        auto handle = std::make_shared<FakeWarmHandle>(blocks);
        _budget->track(reservation, handle);
        return handle;
    }

    int64_t _old_limit = 0;
    IndexWarmBudget* _budget = nullptr;
};

} // namespace

TEST_F(IndexWarmBudgetTest, blocks_of_counts_the_cache_blocks_of_the_physical_file) {
#ifdef USE_STAROS
    const int64_t bs = config::starlet_star_cache_block_size_bytes;
#else
    const int64_t bs = 1 << 20;
#endif
    SliceStream whole(0);
    EXPECT_EQ(0u, IndexWarmBudget::blocks_of(whole, 0, 0));
    EXPECT_EQ(1u, IndexWarmBudget::blocks_of(whole, 0, 1));
    EXPECT_EQ(1u, IndexWarmBudget::blocks_of(whole, 0, bs));
    EXPECT_EQ(2u, IndexWarmBudget::blocks_of(whole, 0, bs + 1));
    EXPECT_EQ(2u, IndexWarmBudget::blocks_of(whole, bs - 1, 2));
    EXPECT_EQ(3u, IndexWarmBudget::blocks_of(whole, bs - 1, bs + 2));
    // The same range of a slice that starts one byte before a block boundary crosses it.
    SliceStream slice(bs - 1);
    EXPECT_EQ(1u, IndexWarmBudget::blocks_of(whole, 0, 2));
    EXPECT_EQ(2u, IndexWarmBudget::blocks_of(slice, 0, 2));
}

TEST_F(IndexWarmBudgetTest, a_warm_is_urgent_while_it_fits_and_read_ahead_beyond) {
    const int64_t downgraded = StorageMetrics::instance()->lake_scan_warm_index_downgraded_blocks_total.value();
    bool urgent = false;
    auto a = warm(3, &urgent);
    EXPECT_TRUE(urgent);
    EXPECT_EQ(3, _budget->held_blocks());
    auto b = warm(1, &urgent);
    EXPECT_TRUE(urgent);
    EXPECT_EQ(4, _budget->held_blocks());
    // Nothing finished: a warm of any size is read-ahead, and reserves nothing.
    auto c = warm(1, &urgent);
    EXPECT_FALSE(urgent);
    EXPECT_EQ(4, _budget->held_blocks());
    EXPECT_EQ(2u, _budget->tracked_handles());
    EXPECT_EQ(downgraded + 1, StorageMetrics::instance()->lake_scan_warm_index_downgraded_blocks_total.value());

    // A warm larger than the limit never fits.
    a.reset();
    b.reset();
    auto d = warm(5, &urgent);
    EXPECT_FALSE(urgent);
    EXPECT_EQ(0, _budget->held_blocks());
}

TEST_F(IndexWarmBudgetTest, finished_and_dropped_warms_give_their_blocks_back_when_needed) {
    bool urgent = false;
    auto a = warm(2, &urgent);
    ASSERT_TRUE(urgent);
    auto b = warm(2, &urgent);
    ASSERT_TRUE(urgent);
    EXPECT_EQ(4, _budget->held_blocks());

    // One block of |a| is filled, and the scan of |b| is gone.
    a->set_pending(1);
    b.reset();
    auto c = warm(3, &urgent);
    EXPECT_TRUE(urgent);
    EXPECT_EQ(4, _budget->held_blocks());
    EXPECT_EQ(2u, _budget->tracked_handles());

    a->set_pending(0);
    c->set_pending(0);
    _budget->reclaim();
    EXPECT_EQ(0, _budget->held_blocks());
    EXPECT_EQ(0u, _budget->tracked_handles());
}

TEST_F(IndexWarmBudgetTest, track_keeps_only_the_blocks_the_warm_has_pending) {
    // Two of the three blocks were cached already, so the warm queued one.
    auto reservation = _budget->reserve(3);
    ASSERT_TRUE(reservation.urgent);
    auto handle = std::make_shared<FakeWarmHandle>(1);
    _budget->track(reservation, handle);
    EXPECT_EQ(1, _budget->held_blocks());

    // All of them were cached: the handle is not kept.
    reservation = _budget->reserve(2);
    ASSERT_TRUE(reservation.urgent);
    _budget->track(reservation, std::make_shared<FakeWarmHandle>(0));
    EXPECT_EQ(1, _budget->held_blocks());
    EXPECT_EQ(1u, _budget->tracked_handles());

    // A warm that failed gives everything back.
    reservation = _budget->reserve(3);
    ASSERT_TRUE(reservation.urgent);
    _budget->track(reservation, Status::NotSupported("test"));
    EXPECT_EQ(1, _budget->held_blocks());
}

TEST_F(IndexWarmBudgetTest, no_limit_reserves_and_tracks_nothing) {
    config::lake_scan_warm_index_max_urgent_blocks = 0;
    for (int i = 0; i < 10; i++) {
        bool urgent = false;
        auto handle = warm(1000, &urgent);
        EXPECT_TRUE(urgent);
    }
    EXPECT_EQ(0, _budget->held_blocks());
    EXPECT_EQ(0u, _budget->tracked_handles());
}

TEST_F(IndexWarmBudgetTest, a_lower_limit_takes_effect_once_the_blocks_held_drain) {
    bool urgent = false;
    auto a = warm(4, &urgent);
    ASSERT_TRUE(urgent);
    config::lake_scan_warm_index_max_urgent_blocks = 2;
    auto b = warm(1, &urgent);
    EXPECT_FALSE(urgent);
    a->set_pending(1);
    auto c = warm(1, &urgent);
    EXPECT_TRUE(urgent);
    EXPECT_EQ(2, _budget->held_blocks());
}

// Concurrent scans never take the blocks held past the limit, and give all of them back once their warms are done.
TEST_F(IndexWarmBudgetTest, concurrent_warms_stay_within_the_limit) {
    const int64_t limit = 16;
    config::lake_scan_warm_index_max_urgent_blocks = limit;
    std::atomic<int64_t> max_held{0};
    std::atomic<int64_t> urgent_count{0};
    std::atomic<int64_t> downgraded_count{0};
    std::vector<std::thread> threads;
    for (int t = 0; t < 8; t++) {
        threads.emplace_back([&, t] {
            std::vector<std::shared_ptr<FakeWarmHandle>> handles;
            for (int i = 0; i < 2000; i++) {
                const size_t blocks = 1 + (t + i) % 3;
                const auto reservation = _budget->reserve(blocks);
                auto handle = std::make_shared<FakeWarmHandle>(blocks);
                _budget->track(reservation, handle);
                (reservation.urgent ? urgent_count : downgraded_count)++;
                int64_t held = _budget->held_blocks();
                int64_t cur = max_held.load();
                while (held > cur && !max_held.compare_exchange_weak(cur, held)) {
                }
                handles.push_back(std::move(handle));
                // Fills finish out of order; a scan drops its handles now and then.
                if (i % 5 == 0) {
                    handles[handles.size() / 2]->set_pending(0);
                }
                if (handles.size() > 50) {
                    handles.erase(handles.begin(), handles.begin() + 25);
                }
            }
        });
    }
    for (auto& t : threads) {
        t.join();
    }
    EXPECT_LE(max_held.load(), limit);
    EXPECT_GT(urgent_count.load(), 0);
    EXPECT_GT(downgraded_count.load(), 0);
    // Every handle is gone: everything comes back.
    _budget->reclaim();
    EXPECT_EQ(0, _budget->held_blocks());
    EXPECT_EQ(0u, _budget->tracked_handles());
}

} // namespace starrocks
