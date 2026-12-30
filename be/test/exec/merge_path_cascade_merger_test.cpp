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

#include <fmt/format.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <random>
#include <thread>
#include <unordered_map>
#include <vector>

#include "base/testutil/assert.h"
#include "base/utility/defer_op.h"
#include "column/chunk.h"
#include "column/column_helper.h"
#include "common/config_exec_fwd.h"
#include "common/object_pool.h"
#include "common/runtime_profile.h"
#include "compute_env/sorting/merge_path.h"
#include "exec_primitive/pipeline/primitives/pipeline_observer.h"
#include "exprs/column_ref.h"
#include "exprs/expr_context.h"
#include "exprs/expr_executor.h"
#include "runtime/runtime_state.h"

namespace starrocks::merge_path {

namespace {

// Counts the wake-ups of one driver. A driver reads the count before it checks for work, and waits for it to change
// when there is none, so it misses no wake-up that comes after its check, like a driver of the event scheduler.
class StressObserver final : public pipeline::PipelineObserver {
public:
    void source_trigger() override { wake(); }
    void sink_trigger() override { wake(); }
    void all_trigger() override { wake(); }
    void cancel_trigger() override {}
    void runtime_filter_timeout_trigger() override {}
    std::string debug_string() const override { return "StressObserver"; }

    uint64_t count() {
        std::lock_guard guard(_mutex);
        return _count;
    }

    // Returns false if no wake-up came within the timeout.
    bool wait_for_wake(uint64_t seen, std::chrono::milliseconds timeout) {
        std::unique_lock lock(_mutex);
        return _cv.wait_for(lock, timeout, [&] { return _count != seen; });
    }

private:
    void wake() {
        {
            std::lock_guard guard(_mutex);
            _count++;
        }
        _cv.notify_all();
    }

    std::mutex _mutex;
    std::condition_variable _cv;
    uint64_t _count = 0;
};

// One sorted input of the merger. When it is pending, its chunks become readable one by one from another thread.
struct StressInput {
    std::mutex mutex;
    std::vector<std::vector<int32_t>> chunk_keys;
    std::vector<std::vector<int64_t>> chunk_ids;
    size_t readable = 0;
    size_t next = 0;
    bool eos_with_last_chunk = false;
};

struct StressCase {
    int32_t dop;
    size_t num_inputs;
    size_t chunk_size;
    size_t max_rows_per_input;
    int32_t key_range;
    bool pending_inputs;
    int64_t offset;
    int64_t limit;
    TLateMaterializeMode::type late_materialize_mode;
    // The slot id of the sort key; the payload column is at the next one.
    SlotId first_slot_id;

    std::string to_string() const {
        return fmt::format(
                "dop={} inputs={} chunk_size={} max_rows={} key_range={} pending={} offset={} limit={} late_mode={} "
                "first_slot_id={}",
                dop, num_inputs, chunk_size, max_rows_per_input, key_range, pending_inputs, offset, limit,
                static_cast<int>(late_materialize_mode), first_slot_id);
    }
};

std::shared_ptr<RuntimeState> create_runtime_state() {
    TUniqueId fragment_id;
    TQueryOptions query_options;
    query_options.batch_size = config::vector_chunk_size;
    TQueryGlobals query_globals;
    auto runtime_state = std::make_shared<RuntimeState>(fragment_id, query_options, query_globals, nullptr);
    runtime_state->init_instance_mem_tracker();
    runtime_state->set_enable_event_scheduler(true);
    return runtime_state;
}

// Runs a merger with dop driver threads that check for work and pull like LocalParallelMergeSortSourceOperator, and
// wait for a wake-up of the merger when there is none. Fails if a driver waits too long, which means a lost wake-up,
// or if the output is not the sorted rows of the inputs.
void run_stress_case(const StressCase& c, std::mt19937& rng) {
    SCOPED_TRACE(c.to_string());
    auto state = create_runtime_state();
    Chunk::SlotHashMap slot_map;
    slot_map[c.first_slot_id] = 0;
    slot_map[c.first_slot_id + 1] = 1;

    ColumnRef key_ref(TYPE_INT_DESC, c.first_slot_id);
    std::vector<ExprContext*> sort_exprs{new ExprContext(&key_ref)};
    DeferOp free_exprs([&] {
        for (auto* ctx : sort_exprs) {
            delete ctx;
        }
    });
    ASSERT_OK(ExprExecutor::prepare(sort_exprs, state.get()));
    ASSERT_OK(ExprExecutor::open(sort_exprs, state.get()));

    // Inputs: sorted keys with ties, split into chunks of up to chunk_size rows.
    std::vector<std::unique_ptr<StressInput>> inputs;
    std::vector<int32_t> all_keys;
    std::unordered_map<int64_t, int32_t> key_of_id;
    int64_t next_id = 0;
    std::uniform_int_distribution<int32_t> u_key(0, c.key_range - 1);
    std::uniform_int_distribution<size_t> u_rows(0, c.max_rows_per_input);
    std::uniform_int_distribution<size_t> u_chunk_rows(1, c.chunk_size);
    for (size_t i = 0; i < c.num_inputs; i++) {
        auto input = std::make_unique<StressInput>();
        std::vector<int32_t> keys(u_rows(rng));
        for (auto& key : keys) {
            key = u_key(rng);
        }
        std::sort(keys.begin(), keys.end());
        for (size_t pos = 0; pos < keys.size();) {
            const size_t count = std::min(u_chunk_rows(rng), keys.size() - pos);
            input->chunk_keys.emplace_back(keys.begin() + pos, keys.begin() + pos + count);
            auto& ids = input->chunk_ids.emplace_back();
            for (size_t r = 0; r < count; r++) {
                ids.push_back(next_id);
                key_of_id[next_id++] = keys[pos + r];
            }
            pos += count;
        }
        all_keys.insert(all_keys.end(), keys.begin(), keys.end());
        input->readable = c.pending_inputs ? 0 : input->chunk_keys.size();
        input->eos_with_last_chunk = rng() % 2 == 0;
        inputs.push_back(std::move(input));
    }

    std::vector<MergePathChunkProvider> providers;
    for (auto& input : inputs) {
        providers.emplace_back([in = input.get(), &slot_map](bool only_check_if_has_data, ChunkPtr* chunk, bool* eos) {
            std::lock_guard guard(in->mutex);
            if (in->next == in->readable && in->readable < in->chunk_keys.size()) {
                return false;
            }
            if (only_check_if_has_data) {
                return true;
            }
            if (in->next == in->chunk_keys.size()) {
                *chunk = nullptr;
                *eos = true;
                return true;
            }
            auto keys = ColumnHelper::create_column(TYPE_INT_DESC, false);
            auto ids = ColumnHelper::create_column(TYPE_BIGINT_DESC, false);
            for (size_t r = 0; r < in->chunk_keys[in->next].size(); r++) {
                keys->append_datum(Datum(in->chunk_keys[in->next][r]));
                ids->append_datum(Datum(in->chunk_ids[in->next][r]));
            }
            MutableColumns columns;
            columns.emplace_back(std::move(keys));
            columns.emplace_back(std::move(ids));
            *chunk = std::make_shared<Chunk>(ColumnHelper::to_columns(std::move(columns)), slot_map);
            in->next++;
            *eos = in->eos_with_last_chunk && in->next == in->chunk_keys.size();
            return true;
        });
    }

    SortDescs sort_descs(std::vector<bool>{true}, std::vector<bool>{false});
    MergePathCascadeMerger merger(c.chunk_size, c.dop, sort_exprs, sort_descs, RecordDescriptor(),
                                  TTopNType::ROW_NUMBER, c.offset, c.limit, std::move(providers),
                                  c.late_materialize_mode);
    ObjectPool pool;
    std::vector<std::unique_ptr<StressObserver>> observers;
    for (int32_t i = 0; i < c.dop; i++) {
        merger.bind_profile(i, pool.add(new RuntimeProfile(fmt::format("merger_{}", i))));
        observers.push_back(std::make_unique<StressObserver>());
        merger.attach_observer(state.get(), observers.back().get());
    }

    constexpr auto kHangTimeout = std::chrono::seconds(30);
    std::atomic<bool> stop{false};
    std::atomic<int32_t> hung_driver{-1};
    std::mutex output_mutex;
    std::vector<ChunkPtr> output;

    // Makes the chunks of pending inputs readable one at a time, and wakes the drivers as a receiver does.
    std::thread feeder;
    if (c.pending_inputs) {
        feeder = std::thread([&, seed = rng()] {
            std::mt19937 feed_rng(seed);
            while (!stop) {
                std::vector<StressInput*> unfinished;
                for (auto& input : inputs) {
                    std::lock_guard guard(input->mutex);
                    if (input->readable < input->chunk_keys.size()) {
                        unfinished.push_back(input.get());
                    }
                }
                if (unfinished.empty()) {
                    break;
                }
                auto* input = unfinished[feed_rng() % unfinished.size()];
                {
                    std::lock_guard guard(input->mutex);
                    input->readable++;
                }
                for (auto& observer : observers) {
                    observer->source_trigger();
                }
                std::this_thread::sleep_for(std::chrono::microseconds(feed_rng() % 200));
            }
        });
    }

    std::vector<std::thread> drivers;
    for (int32_t idx = 0; idx < c.dop; idx++) {
        drivers.emplace_back([&, idx] {
            auto& observer = *observers[idx];
            while (!stop && !merger.is_finished()) {
                const uint64_t seen = observer.count();
                // LocalParallelMergeSortSourceOperator::has_output()
                const bool has_output = !merger.is_current_stage_finished(idx, false) && !merger.is_pending(idx);
                if (has_output) {
                    ChunkPtr chunk = merger.try_get_next(idx);
                    if (chunk != nullptr && !chunk->is_empty()) {
                        std::lock_guard guard(output_mutex);
                        output.push_back(std::move(chunk));
                    }
                    continue;
                }
                if (merger.is_finished()) {
                    break;
                }
                if (!observer.wait_for_wake(seen, kHangTimeout)) {
                    hung_driver = idx;
                    stop = true;
                }
            }
        });
    }
    for (auto& driver : drivers) {
        driver.join();
    }
    stop = true;
    if (feeder.joinable()) {
        feeder.join();
    }
    ASSERT_EQ(-1, hung_driver.load()) << "driver " << hung_driver.load() << " was not woken up";
    ASSERT_TRUE(merger.is_finished());

    // The output is the sorted keys from offset, limit rows of them, each row with the key of its id.
    std::sort(all_keys.begin(), all_keys.end());
    size_t begin = 0;
    size_t end = all_keys.size();
    if (c.limit >= 0) {
        begin = std::min<size_t>(c.offset, all_keys.size());
        end = std::min<size_t>(begin + c.limit, all_keys.size());
    }
    std::vector<int32_t> keys;
    std::vector<int64_t> ids;
    for (const auto& chunk : output) {
        ASSERT_EQ(2, chunk->num_columns());
        for (size_t r = 0; r < chunk->num_rows(); r++) {
            keys.push_back(chunk->get_column_by_index(0)->get(r).get_int32());
            ids.push_back(chunk->get_column_by_index(1)->get(r).get_int64());
        }
    }
    ASSERT_EQ(std::vector<int32_t>(all_keys.begin() + begin, all_keys.begin() + end), keys);
    for (size_t r = 0; r < ids.size(); r++) {
        ASSERT_EQ(key_of_id.at(ids[r]), keys[r]) << "row " << r;
    }
    std::sort(ids.begin(), ids.end());
    ASSERT_TRUE(std::adjacent_find(ids.begin(), ids.end()) == ids.end()) << "a row is output twice";
}

} // namespace

// Drives the merger with many drivers, inputs that become readable over time and early ends by LIMIT, to catch lost
// wake-ups (a driver waits forever) and wrong output. Each run uses new seeds, so --gtest_repeat runs more cases.
TEST(MergePathCascadeMergerTest, stress_wake_ups_and_output) {
    static std::atomic<uint32_t> s_round{0};
    const uint32_t round = s_round++;
    std::mt19937 rng(20261222 + round);
    constexpr int kCases = 200;
    const TLateMaterializeMode::type modes[] = {TLateMaterializeMode::AUTO, TLateMaterializeMode::ALWAYS,
                                                TLateMaterializeMode::NEVER};
    for (int i = 0; i < kCases; i++) {
        StressCase c;
        c.dop = 1 + rng() % 32;
        c.num_inputs = rng() % 3 == 0 ? c.dop : 1 + rng() % 40;
        c.chunk_size = 1 + rng() % 256;
        c.max_rows_per_input = rng() % 4 == 0 ? 0 : rng() % 3000;
        c.key_range = rng() % 2 == 0 ? 8 : 1000000;
        c.pending_inputs = rng() % 2 == 0;
        if (rng() % 3 == 0) {
            c.limit = -1;
            c.offset = 0;
        } else {
            c.limit = rng() % (c.num_inputs * c.max_rows_per_input / 2 + 10);
            c.offset = rng() % 50;
        }
        c.late_materialize_mode = modes[rng() % 3];
        c.first_slot_id = rng() % 2;
        SCOPED_TRACE(fmt::format("round {} case {}", round, i));
        run_stress_case(c, rng);
        if (HasFatalFailure()) {
            return;
        }
    }
}

// A late-materialized merge merges ordinal chunks, whose only column is at slot id 0. A sort key at slot id 0 must not
// be taken for that column.
TEST(MergePathCascadeMergerTest, late_materialization_with_sort_key_at_slot_id_zero) {
    std::mt19937 rng(0);
    for (int32_t dop : {1, 3, 8}) {
        StressCase c{.dop = dop,
                     .num_inputs = 5,
                     .chunk_size = 64,
                     .max_rows_per_input = 500,
                     .key_range = 100,
                     .pending_inputs = false,
                     .offset = 0,
                     .limit = -1,
                     .late_materialize_mode = TLateMaterializeMode::ALWAYS,
                     .first_slot_id = 0};
        run_stress_case(c, rng);
        if (HasFatalFailure()) {
            return;
        }
    }
}

} // namespace starrocks::merge_path
