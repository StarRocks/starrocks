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

// Per-row cost of max_by/min_by batch updates with a fixed-width value.
//
// "fixed_width=1" runs with the argument types in the FunctionContext, as the aggregate operator sets them, so the
// value column is read as raw bytes. "fixed_width=0" leaves them out, which takes the row-by-row path that reads
// the value through Column virtual calls. Both run in the same binary on the same chunks.

#include <benchmark/benchmark.h>

#include <algorithm>
#include <memory>
#include <random>
#include <vector>

#include "column/column_helper.h"
#include "column/fixed_length_column.h"
#include "column/nullable_column.h"
#include "exprs/agg/aggregate.h"
#include "exprs/agg/aggregate_factory.h"
#include "exprs/function_context.h"
#include "runtime/mem_pool.h"

namespace starrocks {

static constexpr size_t kChunkSize = 4096;
static constexpr size_t kChunks = 64;

enum class KeyOrder : int { Increasing = 0, Random = 1 };

struct Input {
    std::vector<Columns> chunks;
    std::vector<std::vector<uint32_t>> groups;
};

// BIGINT keys (like a millisecond timestamp) and DOUBLE values, NULL in 1% of the values when nullable.
static Input make_input(KeyOrder order, size_t num_groups, bool nullable_value) {
    std::mt19937_64 rng(42);
    Input input;
    int64_t next_key = 0;
    for (size_t c = 0; c < kChunks; ++c) {
        auto keys = Int64Column::create();
        auto values = DoubleColumn::create();
        auto nulls = NullColumn::create();
        std::vector<uint32_t> group(kChunkSize);
        for (size_t i = 0; i < kChunkSize; ++i) {
            keys->append(order == KeyOrder::Increasing ? next_key++ : static_cast<int64_t>(rng() % 1000000));
            values->append(static_cast<double>(rng() % 100000) / 100);
            nulls->append(rng() % 100 == 0);
            // Increasing keys come in time order, so consecutive rows share a group, as with GROUP BY hour.
            group[i] = order == KeyOrder::Increasing ? (c * kChunkSize + i) * num_groups / (kChunks * kChunkSize)
                                                     : rng() % num_groups;
        }
        ColumnPtr value_column;
        if (nullable_value) {
            auto nullable = NullableColumn::create(std::move(values), std::move(nulls));
            nullable->update_has_null();
            value_column = std::move(nullable);
        } else {
            value_column = std::move(values);
        }
        input.chunks.push_back(Columns{std::move(value_column), std::move(keys)});
        input.groups.push_back(std::move(group));
    }
    return input;
}

// groups = 0 runs update_batch_single_state.
static void BM_maxmin_by_update(benchmark::State& state) {
    const bool fixed_width = state.range(0);
    const bool is_max_by = state.range(1);
    const auto order = static_cast<KeyOrder>(state.range(2));
    const size_t num_groups = state.range(3);
    const bool nullable_value = state.range(4);

    const AggregateFunction* func =
            get_aggregate_function(is_max_by ? "max_by" : "min_by", TYPE_BIGINT, TYPE_DOUBLE, false);
    if (func == nullptr) {
        state.SkipWithError("max_by/min_by(DOUBLE, BIGINT) not found");
        return;
    }
    std::unique_ptr<FunctionContext> ctx(
            fixed_width
                    ? FunctionContext::create_test_context({TypeDescriptor(TYPE_DOUBLE), TypeDescriptor(TYPE_BIGINT)},
                                                           TypeDescriptor(TYPE_DOUBLE))
                    : FunctionContext::create_test_context());

    const Input input = make_input(order, std::max<size_t>(num_groups, 1), nullable_value);
    MemPool pool;
    std::vector<AggDataPtr> group_states(std::max<size_t>(num_groups, 1));
    for (auto& group_state : group_states) {
        group_state = pool.allocate_aligned(func->size(), func->alignof_size());
        func->create(ctx.get(), group_state);
    }
    std::vector<AggDataPtr> row_states(kChunkSize);

    for (auto _ : state) {
        for (size_t c = 0; c < kChunks; ++c) {
            const Column* columns[] = {input.chunks[c][0].get(), input.chunks[c][1].get()};
            if (num_groups == 0) {
                func->update_batch_single_state(ctx.get(), kChunkSize, columns, group_states[0]);
            } else {
                for (size_t i = 0; i < kChunkSize; ++i) {
                    row_states[i] = group_states[input.groups[c][i]];
                }
                func->update_batch(ctx.get(), kChunkSize, 0, columns, row_states.data());
            }
        }
        for (auto& group_state : group_states) {
            func->reset(ctx.get(), {}, group_state);
        }
    }
    benchmark::DoNotOptimize(group_states.data());
    for (auto& group_state : group_states) {
        func->destroy(ctx.get(), group_state);
    }
    state.counters["time_per_row"] =
            benchmark::Counter(static_cast<double>(kChunks * kChunkSize),
                               benchmark::Counter::kIsIterationInvariantRate | benchmark::Counter::kInvert);
}

static void maxmin_by_args(benchmark::Benchmark* b) {
    b->ArgNames({"fixed_width", "max_by", "key_order", "groups", "nullable"});
    for (int is_max_by : {1, 0}) {
        for (int order : {0, 1}) {
            for (int groups : {0, 64, 4096}) {
                for (int nullable : {0, 1}) {
                    for (int fixed_width : {0, 1}) {
                        b->Args({fixed_width, is_max_by, order, groups, nullable});
                    }
                }
            }
        }
    }
}

BENCHMARK(BM_maxmin_by_update)->Apply(maxmin_by_args)->Unit(benchmark::kMillisecond);

} // namespace starrocks

BENCHMARK_MAIN();
