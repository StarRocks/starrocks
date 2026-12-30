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
#include "exec/pipeline/exchange/row_delta_file_shuffle_exchanger.h"

#include <gtest/gtest.h>

#include <map>
#include <memory>
#include <numeric>
#include <random>
#include <set>
#include <thread>
#include <vector>

#include "base/testutil/assert.h"
#include "column/chunk.h"
#include "exec/chunk_buffer_memory_manager.h"
#include "exec/exec_env.h"
#include "exec/pipeline/exchange/local_exchange.h"
#include "exec/pipeline/exchange/local_exchange_sink_operator.h"
#include "exec/pipeline/exchange/local_exchange_source_operator.h"
#include "exec/pipeline/query_context.h"
#include "exprs/expr_factory.h"
#include "runtime/runtime_state.h"
#include "testutil/column_test_helper.h"
#include "testutil/exprs_test_helper.h"
#include "types/logical_type.h"

namespace starrocks::pipeline {

class RowDeltaFileShuffleExchangerTest : public ::testing::TestWithParam<int32_t> {
public:
    void SetUp() override {
        auto* exec_env = ExecEnv::GetInstance();
        _query_context = std::make_shared<QueryContext>();
        _query_context->set_query_execution_services(&exec_env->query_execution_services());
        _query_context->init_mem_tracker(-1, RuntimeEnv::GetInstance()->process_mem_tracker());
        TQueryOptions query_options;
        query_options.batch_size = kChunkSize;
        query_options.__set_exchange_hash_function_version(GetParam());
        TQueryGlobals query_globals;
        _runtime_state = std::make_shared<RuntimeState>(TUniqueId(), query_options, query_globals,
                                                        &exec_env->query_execution_services(), exec_env);
        _query_context->attach_to_runtime_state(_runtime_state.get());
        _runtime_state->init_instance_mem_tracker();
    }

protected:
    static constexpr int32_t kChunkSize = 4096;
    static constexpr SlotId kKeySlot = 1;
    static constexpr SlotId kFileSlot = 2;
    static constexpr int32_t kInserted = 1'000'000;
    // the rows of each key that a driver got
    using Rows = std::vector<std::map<int32_t, size_t>>;

    // An exchanger between num_sinks and num_drivers.
    struct Exchange {
        std::shared_ptr<ChunkBufferMemoryManager> memory_manager;
        std::unique_ptr<LocalExchangeSourceOperatorFactory> source_factory;
        std::vector<OperatorPtr> sources;
        std::unique_ptr<LocalExchangeSinkOperatorFactory> sink_factory;
        std::vector<OperatorPtr> sinks;

        int64_t metric(const std::string& name) const {
            int64_t sum = 0;
            for (const auto& sink : sinks) {
                auto* counter = sink->unique_metrics()->get_counter(name);
                sum += counter == nullptr ? 0 : counter->value();
            }
            return sum;
        }
    };

    ExprContext* _expr(TExpr t_expr) {
        std::vector<ExprContext*> exprs;
        CHECK(ExprFactory::create_expr_trees(&_object_pool, {t_expr}, &exprs, nullptr).ok());
        return exprs[0];
    }

    // file_shuffle: the exchanger under test, else the one that hashes
    std::unique_ptr<Exchange> _create(size_t num_sinks, size_t num_drivers, bool file_shuffle = true) {
        auto exchange = std::make_unique<Exchange>();
        exchange->memory_manager = std::make_shared<ChunkBufferMemoryManager>(num_sinks, 1024 * 1024);
        exchange->source_factory = std::make_unique<LocalExchangeSourceOperatorFactory>(0, 1, exchange->memory_manager);
        auto* source_factory = exchange->source_factory.get();
        source_factory->set_runtime_state(_runtime_state.get());
        for (size_t i = 0; i < num_drivers; i++) {
            exchange->sources.emplace_back(source_factory->create(num_drivers, i));
        }
        std::vector<ExprContext*> key{
                _expr(ExprsTestHelper::create_column_ref_t_expr<TYPE_INT>(kKeySlot, /*is_nullable=*/false))};
        std::shared_ptr<LocalExchanger> exchanger;
        if (file_shuffle) {
            auto* file = _expr(ExprsTestHelper::create_column_ref_t_expr<TYPE_VARCHAR>(kFileSlot, true));
            exchanger = std::make_shared<RowDeltaFileShuffleExchanger>(exchange->memory_manager, source_factory, file,
                                                                       key, num_drivers);
        } else {
            exchanger = std::make_shared<PartitionExchanger>(exchange->memory_manager, source_factory,
                                                             TPartitionType::HASH_PARTITIONED, key,
                                                             std::vector<TBucketProperty>{});
        }
        exchange->sink_factory = std::make_unique<LocalExchangeSinkOperatorFactory>(2, 1, std::move(exchanger));
        CHECK(exchange->sink_factory->prepare(_runtime_state.get()).ok());
        for (size_t i = 0; i < num_sinks; i++) {
            exchange->sinks.emplace_back(exchange->sink_factory->create(num_sinks, i));
            CHECK(exchange->sinks.back()->prepare(_runtime_state.get()).ok());
        }
        return exchange;
    }

    // The keys from kInserted on have no _file. It is not the first column: the order of the columns of a chunk is
    // not that of the sink's expressions.
    static ChunkPtr _chunk(const std::vector<int32_t>& keys) {
        std::vector<uint8_t> null_file(keys.size());
        std::transform(keys.begin(), keys.end(), null_file.begin(), [](int32_t key) { return key >= kInserted; });
        auto chunk = std::make_shared<Chunk>();
        chunk->append_column(ColumnTestHelper::build_column<int32_t>(keys), kKeySlot);
        chunk->append_column(
                ColumnTestHelper::build_nullable_column<Slice>(std::vector<Slice>(keys.size(), Slice("f")), null_file),
                kFileSlot);
        return chunk;
    }

    void _push(Exchange* exchange, size_t sink, const std::vector<int32_t>& keys) {
        for (size_t from = 0; from < keys.size(); from += kChunkSize) {
            std::vector<int32_t> part(keys.begin() + from, keys.begin() + std::min(keys.size(), from + kChunkSize));
            ASSERT_OK(exchange->sinks[sink]->push_chunk(_runtime_state.get(), _chunk(part)));
        }
    }

    Rows _finish(Exchange* exchange) {
        for (auto& sink : exchange->sinks) {
            CHECK(sink->set_finishing(_runtime_state.get()).ok());
        }
        auto rows = _pull(exchange);
        exchange->sink_factory->close(_runtime_state.get());
        return rows;
    }

    // what the sources have so far
    Rows _pull(Exchange* exchange) {
        Rows rows(exchange->sources.size());
        for (size_t i = 0; i < rows.size(); i++) {
            while (exchange->sources[i]->has_output()) {
                auto chunk = exchange->sources[i]->pull_chunk(_runtime_state.get());
                CHECK(chunk.ok());
                const auto& keys = chunk.value()->get_column_by_slot_id(kKeySlot);
                for (size_t row = 0; row < keys->size(); row++) {
                    rows[i][keys->get(row).get_int32()]++;
                }
            }
        }
        return rows;
    }

    static std::vector<int32_t> _range(int32_t from, int32_t to) {
        std::vector<int32_t> keys(to - from);
        std::iota(keys.begin(), keys.end(), from);
        return keys;
    }

    static size_t _driver_of(const Rows& rows, int32_t key) {
        for (size_t i = 0; i < rows.size(); i++) {
            if (rows[i].count(key) > 0) {
                return i;
            }
        }
        return rows.size();
    }

    std::shared_ptr<QueryContext> _query_context;
    std::shared_ptr<RuntimeState> _runtime_state;
    ObjectPool _object_pool;
};

// FNV and XXH3
INSTANTIATE_TEST_SUITE_P(HashFunctions, RowDeltaFileShuffleExchangerTest, ::testing::Values(0, 1));

TEST_P(RowDeltaFileShuffleExchangerTest, gives_each_driver_as_many_keys) {
    auto exchange = _create(1, 8);
    _push(exchange.get(), 0, _range(0, 80));
    auto rows = _finish(exchange.get());
    for (const auto& driver : rows) {
        EXPECT_EQ(10, driver.size());
    }
    EXPECT_EQ(80, exchange->metric("FileShuffleAssignedKeys"));
    EXPECT_EQ(0, exchange->metric("FileShuffleUnassignedRows"));
}

TEST_P(RowDeltaFileShuffleExchangerTest, prefers_the_driver_with_fewer_rows_among_those_with_as_many_keys) {
    auto exchange = _create(1, 3);
    _push(exchange.get(), 0, std::vector<int32_t>(100, 0));
    _push(exchange.get(), 0, std::vector<int32_t>(50, 1));
    _push(exchange.get(), 0, std::vector<int32_t>(10, 2));
    // the second key of each driver
    for (int32_t key : {3, 4, 5}) {
        _push(exchange.get(), 0, {key});
    }
    auto rows = _finish(exchange.get());
    EXPECT_EQ(_driver_of(rows, 2), _driver_of(rows, 3));
    EXPECT_EQ(_driver_of(rows, 1), _driver_of(rows, 4));
    EXPECT_EQ(_driver_of(rows, 0), _driver_of(rows, 5));
}

TEST_P(RowDeltaFileShuffleExchangerTest, sends_a_key_to_one_driver_from_every_sink) {
    constexpr size_t kSinks = 8;
    constexpr int32_t kKeys = 1000;
    constexpr size_t kRowsPerKey = 20;
    auto exchange = _create(kSinks, 5);
    std::vector<std::thread> threads;
    for (size_t sink = 0; sink < kSinks; sink++) {
        threads.emplace_back([&, sink] {
            std::vector<int32_t> keys;
            for (size_t i = 0; i < kRowsPerKey; i++) {
                auto all = _range(0, kKeys);
                keys.insert(keys.end(), all.begin(), all.end());
            }
            std::shuffle(keys.begin(), keys.end(), std::mt19937(sink));
            _push(exchange.get(), sink, keys);
        });
    }
    for (auto& thread : threads) {
        thread.join();
    }
    auto rows = _finish(exchange.get());
    std::set<int32_t> seen;
    for (const auto& driver : rows) {
        EXPECT_EQ(kKeys / rows.size(), driver.size());
        for (const auto& [key, num_rows] : driver) {
            EXPECT_TRUE(seen.insert(key).second) << "key " << key << " is on two drivers";
            EXPECT_EQ(kSinks * kRowsPerKey, num_rows);
        }
    }
    EXPECT_EQ(kKeys, seen.size());
    EXPECT_EQ(kKeys, exchange->metric("FileShuffleAssignedKeys"));
}

// The inserted rows of a MERGE have no _file, and may have a random salt, so a key each. They are among the updated
// ones.
TEST_P(RowDeltaFileShuffleExchangerTest, hashes_the_rows_without_a_file) {
    auto exchange = _create(1, 4);
    auto hashed = _create(1, 4, /*file_shuffle=*/false);
    auto inserted = _range(kInserted, kInserted + 10000);
    std::vector<int32_t> merged;
    for (int32_t key : inserted) {
        merged.insert(merged.end(), {key % 40, key});
    }
    _push(exchange.get(), 0, merged);
    _push(hashed.get(), 0, inserted);
    auto rows = _finish(exchange.get());
    auto expected = _finish(hashed.get());
    EXPECT_EQ(40, exchange->metric("FileShuffleAssignedKeys"));
    EXPECT_EQ(0, exchange->metric("FileShuffleUnassignedRows"));
    for (size_t i = 0; i < rows.size(); i++) {
        auto first_inserted = rows[i].lower_bound(kInserted);
        EXPECT_EQ(10, std::distance(rows[i].begin(), first_inserted));
        EXPECT_EQ(expected[i], (std::map<int32_t, size_t>(first_inserted, rows[i].end())));
    }
}

TEST_P(RowDeltaFileShuffleExchangerTest, hashes_the_keys_beyond_the_limit) {
    constexpr int32_t kLimit = RowDeltaKeyAssignment::MAX_KEYS;
    auto exchange = _create(2, 4);
    auto hashed = _create(1, 4, /*file_shuffle=*/false);
    auto late = _range(kLimit, kLimit + 1000);
    _push(exchange.get(), 0, _range(0, kLimit));
    _push(exchange.get(), 0, late);
    // a sink that has not seen any of them
    _push(exchange.get(), 1, late);
    _push(exchange.get(), 1, _range(0, kLimit));
    _push(hashed.get(), 0, late);
    auto rows = _finish(exchange.get());
    auto expected = _finish(hashed.get());
    EXPECT_EQ(kLimit, exchange->metric("FileShuffleAssignedKeys"));
    EXPECT_EQ(2 * late.size(), exchange->metric("FileShuffleUnassignedRows"));
    for (size_t i = 0; i < rows.size(); i++) {
        auto first_late = rows[i].lower_bound(kLimit);
        EXPECT_EQ(kLimit / rows.size(), std::distance(rows[i].begin(), first_late));
        for (const auto& [key, num_rows] : rows[i]) {
            EXPECT_EQ(2, num_rows) << "key " << key << " is on two drivers";
        }
        EXPECT_EQ(expected[i].size(), std::distance(first_late, rows[i].end()));
        for (const auto& [key, _] : expected[i]) {
            EXPECT_EQ(1, rows[i].count(key));
        }
    }
}

TEST_P(RowDeltaFileShuffleExchangerTest, holds_the_sinks_back_while_the_buffer_is_full) {
    auto exchange = _create(2, 4);
    // a chunk fills it
    exchange->memory_manager->update_max_memory_usage(1);
    auto expect_need_input = [&](bool need_input) {
        for (const auto& sink : exchange->sinks) {
            EXPECT_EQ(need_input, sink->need_input());
        }
        EXPECT_EQ(need_input, exchange->memory_manager->get_memory_usage() == 0);
    };
    auto push = [&] { _push(exchange.get(), 0, _range(0, kChunkSize)); };
    expect_need_input(true);
    push();
    expect_need_input(false);
    // no source has a whole chunk, but each gives out what it has
    for (const auto& source : exchange->sources) {
        expect_need_input(false);
        ASSERT_TRUE(source->has_output());
        ASSIGN_OR_ASSERT_FAIL(auto chunk, source->pull_chunk(_runtime_state.get()));
        EXPECT_EQ(kChunkSize / 4, chunk->num_rows());
    }
    expect_need_input(true);

    // the rows for a source that is done early are dropped
    ASSERT_OK(exchange->sources[1]->set_finished(_runtime_state.get()));
    push();
    expect_need_input(false);
    auto rows = _pull(exchange.get());
    EXPECT_TRUE(rows[1].empty());
    EXPECT_EQ(kChunkSize / 4, rows[0].size());
    expect_need_input(true);

    // cancelled with rows in the buffer
    push();
    for (size_t i : {0, 2, 3}) {
        ASSERT_OK(exchange->sources[i]->set_finished(_runtime_state.get()));
    }
    EXPECT_EQ(0, exchange->memory_manager->get_memory_usage());
    for (const auto& sink : exchange->sinks) {
        EXPECT_TRUE(sink->is_finished());
    }
    _finish(exchange.get());
}

} // namespace starrocks::pipeline
