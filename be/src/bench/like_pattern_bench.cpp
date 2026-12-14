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

// Benchmarks LIKE and REGEXP with a NON-CONSTANT pattern column. A constant pattern is
// compiled once in prepare() (into a Hyperscan database, usually) and is not what this
// measures -- the per-row path only runs when the pattern column is not constant.
//
// Both operators are covered because they degrade differently:
//
//   LIKE     extract_fast_path() first classifies the pattern. EQUALS / START_WITH /
//            END_WITH / SUBSTRING are answered by a string compare and never build a regex;
//            only a pattern holding '_' or an interior '%' falls through to REGEX, where the
//            pattern is translated to regex syntax and compiled. So LIKE has two populations
//            and the benchmark must price both: the fast-path one to show that remembering a
//            pattern costs nothing where no regex is built, and the REGEX one for the win.
//   REGEXP   has no such classification: every row compiles.
//
// The axis that decides whether anything can be reused is how often the pattern changes
// between consecutive rows -- see PatternMix. TWO_PATTERNS and ALL_DISTINCT exist to price
// the case that cannot benefit, not the one that can.

#include <benchmark/benchmark.h>
#include <glog/logging.h>

#include <memory>
#include <string>
#include <vector>

#include "column/binary_column.h"
#include "column/column_helper.h"
#include "exprs/function_context.h"
#include "exprs/like_predicate.h"
#include "types/logical_type.h"

namespace starrocks {

enum PatternMix {
    SAME_PATTERN = 0,
    RUNS_OF_16 = 1,
    TWO_PATTERNS = 2,
    ALL_DISTINCT = 3,
};

enum PatternKind {
    LIKE_FAST_PATH = 0, // '%abcN%' -> SUBSTRING, answered without building a regex
    LIKE_REGEX = 1,     // '%abcN_x%' -> holds '_', so it reaches the REGEX branch
    REGEXP = 2,         // regexp_predicate, which always compiles
};

enum Operator {
    OP_LIKE = 0,
    OP_REGEXP = 1,
};

namespace {

std::string make_pattern(PatternKind kind, int variant) {
    const std::string v = std::to_string(variant);
    switch (kind) {
    case LIKE_FAST_PATH:
        return "%brown" + v + "%";
    case LIKE_REGEX:
        return "%brown" + v + "_fox%";
    case REGEXP:
        return "[a-z]+" + v + "[0-9]{2,4}";
    }
    return "%x%";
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

struct LikeCase {
    Columns columns;
    std::unique_ptr<FunctionContext> ctx;
    Operator op;
};

LikeCase build_case(Operator op, PatternMix mix, PatternKind kind, size_t num_rows) {
    LikeCase c;
    c.op = op;
    c.ctx.reset(FunctionContext::create_test_context());

    auto str = BinaryColumn::create();
    auto ptn = BinaryColumn::create();
    for (size_t row = 0; row < num_rows; row++) {
        str->append("the quick brown0_fox jumps over the lazy dog 1234");
        ptn->append(make_pattern(kind, variant_for(mix, static_cast<int>(row))));
    }

    c.columns = Columns{std::move(str), std::move(ptn)};
    c.ctx->set_constant_columns(c.columns);
    if (op == OP_LIKE) {
        CHECK(LikePredicate::like_prepare(c.ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
    } else {
        CHECK(LikePredicate::regex_prepare(c.ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
    }
    return c;
}

} // namespace

static void BM_LikeVaryingPattern(benchmark::State& state) {
    const auto op = static_cast<Operator>(state.range(0));
    const auto mix = static_cast<PatternMix>(state.range(1));
    const auto kind = static_cast<PatternKind>(state.range(2));
    const size_t num_rows = state.range(3);

    LikeCase c = build_case(op, mix, kind, num_rows);

    size_t produced = 0;
    for (auto _ : state) {
        auto result = op == OP_LIKE ? LikePredicate::like(c.ctx.get(), c.columns)
                                    : LikePredicate::regex(c.ctx.get(), c.columns);
        CHECK(result.ok());
        produced += result.value()->size();
        benchmark::DoNotOptimize(produced);
    }
    state.SetItemsProcessed(static_cast<int64_t>(state.iterations()) * static_cast<int64_t>(num_rows));

    if (op == OP_LIKE) {
        CHECK(LikePredicate::like_close(c.ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
    } else {
        CHECK(LikePredicate::regex_close(c.ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
    }
}

static void BM_LikeVaryingPattern_Args(benchmark::internal::Benchmark* b) {
    for (int mix = SAME_PATTERN; mix <= ALL_DISTINCT; mix++) {
        b->Args({OP_LIKE, mix, LIKE_FAST_PATH, 4096});
        b->Args({OP_LIKE, mix, LIKE_REGEX, 4096});
        b->Args({OP_REGEXP, mix, REGEXP, 4096});
    }
    b->Unit(benchmark::kMicrosecond);
}

BENCHMARK(BM_LikeVaryingPattern)->Apply(BM_LikeVaryingPattern_Args);

} // namespace starrocks

BENCHMARK_MAIN();
