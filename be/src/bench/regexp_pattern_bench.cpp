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

// Benchmarks regexp_replace with a NON-CONSTANT pattern column, the path that has to
// deal with a pattern that can differ from row to row. A constant pattern is compiled
// once in prepare() and is not what this measures.
//
// The axis that matters is how often the pattern actually changes between consecutive
// rows, because compiling an RE2 costs far more than matching with one:
//
//   SAME_PATTERN     every row carries the same pattern. The common shape when the
//                    pattern column comes from a small dimension table or is constant in
//                    practice without being a literal.
//   TWO_PATTERNS     alternates between two patterns on every row, so consecutive rows
//                    never agree. This is the adversarial case for remembering only the
//                    previous pattern.
//   RUNS_OF_16       the pattern changes every 16 rows, e.g. data clustered by whatever
//                    supplies the pattern.
//   ALL_DISTINCT     every row has its own pattern. Nothing can be reused; this measures
//                    the overhead added on top of a compile that has to happen anyway.
//
// Pattern complexity is a second axis: a trivial pattern is cheap to compile, so it sets
// a floor on what avoiding the compile can save.

#include <benchmark/benchmark.h>
#include <glog/logging.h>

#include <memory>
#include <string>
#include <vector>

#include "column/binary_column.h"
#include "column/column_helper.h"
#include "column/const_column.h"
#include "exprs/function_context.h"
#include "exprs/string_functions.h"
#include "types/logical_type.h"

namespace starrocks {

enum PatternMix {
    SAME_PATTERN = 0,
    RUNS_OF_16 = 1,
    TWO_PATTERNS = 2,
    ALL_DISTINCT = 3,
};

enum PatternKind {
    TRIVIAL = 0,  // a literal, cheapest possible compile
    MODERATE = 1, // character classes and a quantifier
};

namespace {

std::string make_pattern(PatternKind kind, int variant) {
    // `variant` keeps otherwise-identical patterns textually distinct.
    switch (kind) {
    case TRIVIAL:
        return "x" + std::to_string(variant);
    case MODERATE:
        return "[a-z]+" + std::to_string(variant) + "[0-9]{2,4}";
    }
    return "x";
}

int variant_for(PatternMix mix, int row) {
    switch (mix) {
    case SAME_PATTERN:
        return 0;
    case RUNS_OF_16:
        return row / 16;
    case TWO_PATTERNS:
        return row % 2;
    case ALL_DISTINCT:
        return row;
    }
    return 0;
}

struct ReplaceCase {
    Columns columns;
    std::unique_ptr<FunctionContext> ctx;
};

ReplaceCase build_case(PatternMix mix, PatternKind kind, size_t num_rows) {
    ReplaceCase c;
    c.ctx.reset(FunctionContext::create_test_context());

    auto str = BinaryColumn::create();
    auto ptn = BinaryColumn::create();
    auto rpl = BinaryColumn::create();
    for (size_t row = 0; row < num_rows; row++) {
        str->append("the quick brown fox jumps over the lazy dog 1234");
        ptn->append(make_pattern(kind, variant_for(mix, static_cast<int>(row))));
        rpl->append("-");
    }

    c.columns = Columns{std::move(str), std::move(ptn), std::move(rpl)};
    c.ctx->set_constant_columns(c.columns);
    CHECK(StringFunctions::regexp_replace_prepare(c.ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                  .ok());
    return c;
}

} // namespace

static void BM_RegexpReplaceVaryingPattern(benchmark::State& state) {
    const auto mix = static_cast<PatternMix>(state.range(0));
    const auto kind = static_cast<PatternKind>(state.range(1));
    const size_t num_rows = state.range(2);

    ReplaceCase c = build_case(mix, kind, num_rows);

    size_t produced = 0;
    for (auto _ : state) {
        auto result = StringFunctions::regexp_replace(c.ctx.get(), c.columns);
        CHECK(result.ok());
        produced += result.value()->size();
        benchmark::DoNotOptimize(produced);
    }
    state.SetItemsProcessed(static_cast<int64_t>(state.iterations()) * static_cast<int64_t>(num_rows));

    CHECK(StringFunctions::regexp_close(c.ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
}

static void BM_RegexpReplaceVaryingPattern_Args(benchmark::internal::Benchmark* b) {
    for (int mix = SAME_PATTERN; mix <= ALL_DISTINCT; mix++) {
        for (int kind = TRIVIAL; kind <= MODERATE; kind++) {
            b->Args({mix, kind, 4096});
        }
    }
    b->Unit(benchmark::kMicrosecond);
}

BENCHMARK(BM_RegexpReplaceVaryingPattern)->Apply(BM_RegexpReplaceVaryingPattern_Args);

} // namespace starrocks

BENCHMARK_MAIN();
