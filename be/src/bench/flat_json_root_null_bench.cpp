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

// Isolate the cost of retaining top-level JSON null in FlatJson. Run this same benchmark on the
// parent and repaired revisions: 2/32 fields, 0/1/20 percent JSON null, and an already-remain control.
// Input construction/parsing is outside the timer. These are in-memory component costs, not disk
// throughput or compressed storage sizes; pair them with a real-cluster write/read comparison.
//
// cmake -S be -B be/build_Release -DWITH_BENCH=ON
// cmake --build be/build_Release --target flat_json_root_null_bench -j 16
// be/build_Release/src/bench/output/flat_json_root_null_bench --benchmark_repetitions=5

#include <benchmark/benchmark.h>

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "column/flat_json/json_flattener.h"
#include "column/flat_json/json_merger.h"
#include "column/json_column.h"
#include "common/config_json_flat_fwd.h"
#include "storage/json_path_deriver.h"
#include "types/json_value.h"

namespace starrocks {
namespace {

constexpr size_t kRows = 4096;

MutableColumnPtr make_input(int fields, int null_percent, bool existing_remain) {
    auto input = JsonColumn::create();
    for (size_t row = 0; row < kRows; ++row) {
        if (row % 100 < null_percent) {
            input->append(JsonValue::from_null());
            continue;
        }
        std::string doc = "{";
        for (int field = 0; field < fields; ++field) {
            if (field != 0) doc += ',';
            doc += "\"a" + std::to_string(field) + "\":" + std::to_string(row + field);
        }
        if (existing_remain && row % 100 == 99) doc += ",\"rare\":\"kept in remain\"";
        doc += '}';
        input->append(JsonValue::parse(doc).value());
    }
    return input;
}

void describe(benchmark::State& state, const JsonPathDeriver& deriver) {
    if (deriver.flat_paths().size() != state.range(0) || (state.range(2) && !deriver.has_remain_json())) {
        state.SkipWithError("unexpected flat schema; benchmark control is invalid");
        return;
    }
    state.counters["fields"] = deriver.flat_paths().size();
    state.counters["remain"] = deriver.has_remain_json();
    state.SetItemsProcessed(state.iterations() * kRows);
}

void BM_DeriveRootNull(benchmark::State& state) {
    auto input = make_input(state.range(0), state.range(1), state.range(2));
    for (auto _ : state) {
        JsonPathDeriver deriver;
        deriver.set_generate_filter(true);
        deriver.derived({input.get()});
        benchmark::DoNotOptimize(deriver.has_remain_json());
    }
    JsonPathDeriver deriver;
    deriver.derived({input.get()});
    describe(state, deriver);
}

void BM_FlattenRootNull(benchmark::State& state) {
    auto input = make_input(state.range(0), state.range(1), state.range(2));
    JsonPathDeriver deriver;
    deriver.derived({input.get()});
    for (auto _ : state) {
        JsonFlattener flattener(deriver.flat_paths(), deriver.flat_types(), deriver.has_remain_json());
        flattener.flatten(input.get());
        auto flat = flattener.mutable_result();
        benchmark::DoNotOptimize(flat.data());
    }
    describe(state, deriver);
}

void BM_MergeRootNull(benchmark::State& state) {
    auto input = make_input(state.range(0), state.range(1), state.range(2));
    JsonPathDeriver deriver;
    deriver.derived({input.get()});
    JsonFlattener flattener(deriver.flat_paths(), deriver.flat_types(), deriver.has_remain_json());
    flattener.flatten(input.get());
    Columns flat;
    for (auto& column : flattener.mutable_result()) flat.emplace_back(std::move(column));
    JsonMerger merger(deriver.flat_paths(), deriver.flat_types(), deriver.has_remain_json());
    for (auto _ : state) {
        auto merged = merger.merge(flat);
        benchmark::DoNotOptimize(merged.get());
    }
    describe(state, deriver);
}

void shapes(benchmark::internal::Benchmark* benchmark) {
    for (int fields : {2, 32}) {
        for (int null_percent : {0, 1, 20}) benchmark->Args({fields, null_percent, 0});
        benchmark->Args({fields, 20, 1});
    }
}

BENCHMARK(BM_DeriveRootNull)->Apply(shapes)->Unit(benchmark::kMicrosecond);
BENCHMARK(BM_FlattenRootNull)->Apply(shapes)->Unit(benchmark::kMicrosecond);
BENCHMARK(BM_MergeRootNull)->Apply(shapes)->Unit(benchmark::kMicrosecond);

} // namespace
} // namespace starrocks

int main(int argc, char** argv) {
    // A standalone benchmark does not run the BE's config initialization. Set the production
    // defaults explicitly, otherwise zero-initialized sparsity extracts even the rare control key.
    starrocks::config::json_flat_sparsity_factor = 0.3;
    starrocks::config::json_flat_null_factor = 0.3;
    starrocks::config::json_flat_column_max = 100;
    benchmark::Initialize(&argc, argv);
    if (benchmark::ReportUnrecognizedArguments(argc, argv)) return 1;
    benchmark::RunSpecifiedBenchmarks();
    benchmark::Shutdown();
    return 0;
}
