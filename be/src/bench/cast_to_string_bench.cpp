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

// CAST(<integer / floating point / temporal> AS VARCHAR), whose result column is built row by row.
// used_B/row and cap_B/row are the size and the capacity of the result bytes, per row.

#include <benchmark/benchmark.h>

#include <memory>
#include <random>

#include "column/binary_column.h"
#include "column/chunk.h"
#include "column/column_helper.h"
#include "column/decimalv3_column.h"
#include "column/fixed_length_column.h"
#include "common/object_pool.h"
#include "exprs/cast_expr.h"
#include "exprs/column_ref.h"
#include "types/decimalv2_value.h"
#include "types/timestamp_value.h"

namespace starrocks {

namespace {

constexpr size_t kRows = 4096;

enum ValueShape {
    SMALL = 0, // ids / counters: up to 6 digits
    FULL = 1,  // uniformly random over the type's range (64-bit range for LARGEINT)
    WIDE = 2,  // LARGEINT only: values beyond the int64 range
};

template <LogicalType LT>
ColumnPtr make_numeric(ValueShape shape) {
    using T = RunTimeCppType<LT>;
    std::mt19937_64 rng(7);
    auto col = RunTimeColumnType<LT>::create();
    for (size_t i = 0; i < kRows; i++) {
        T v;
        if constexpr (std::is_floating_point_v<T>) {
            v = shape == SMALL ? static_cast<T>(rng() % 100000) / 100 : static_cast<T>(rng()) / 3.7e7;
        } else if constexpr (LT == TYPE_BOOLEAN) {
            v = rng() & 1;
        } else if constexpr (LT == TYPE_LARGEINT) {
            if (shape == SMALL) {
                v = rng() % 1000000;
            } else if (shape == FULL) {
                v = static_cast<int64_t>(rng());
            } else {
                v = (static_cast<int128_t>(static_cast<int64_t>(rng())) << 64) | rng();
            }
        } else {
            v = shape == SMALL ? static_cast<T>(rng() % 1000000 % std::numeric_limits<T>::max())
                               : static_cast<T>(rng());
        }
        col->append(v);
    }
    return col;
}

ColumnPtr make_datetimes() {
    std::mt19937_64 rng(7);
    auto col = TimestampColumn::create();
    for (size_t i = 0; i < kRows; i++) {
        col->append(TimestampValue::create(2020 + rng() % 6, 1 + rng() % 12, 1 + rng() % 28, rng() % 24, rng() % 60,
                                           rng() % 60, 0));
    }
    return col;
}

// Unscaled decimal values: SMALL ones have up to 8 digits (a price with 2 decimals, say), FULL ones
// are uniform over the precision.
template <typename T>
T make_unscaled(std::mt19937_64& rng, ValueShape shape, int precision) {
    if (shape == SMALL) {
        return static_cast<T>(rng() % 100000000);
    }
    int128_t limit = 1;
    for (int i = 0; i < precision; i++) {
        limit *= 10;
    }
    int128_t v = ((static_cast<int128_t>(rng()) << 64) | rng()) % limit;
    if (v < 0) {
        v = -v;
    }
    return static_cast<T>(rng() & 1 ? -v : v);
}

template <LogicalType LT>
ColumnPtr make_decimalv3(ValueShape shape, int precision, int scale) {
    using T = RunTimeCppType<LT>;
    std::mt19937_64 rng(7);
    auto col = RunTimeColumnType<LT>::create(precision, scale);
    for (size_t i = 0; i < kRows; i++) {
        col->append(make_unscaled<T>(rng, shape, precision));
    }
    return col;
}

ColumnPtr make_decimalv2(ValueShape shape) {
    std::mt19937_64 rng(7);
    auto col = DecimalColumn::create();
    for (size_t i = 0; i < kRows; i++) {
        // SMALL: a price with 2 decimals, stored at DECIMALV2's fixed scale of 9.
        int128_t v = shape == SMALL ? make_unscaled<int128_t>(rng, shape, 27) * 10000000
                                    : make_unscaled<int128_t>(rng, shape, 27);
        col->append(DecimalV2Value(v));
    }
    return col;
}

void run_cast(benchmark::State& state, const TypeDescriptor& from_type, ColumnPtr input) {
    ObjectPool pool;
    auto* ref = pool.add(new ColumnRef(from_type, 0));
    Expr* expr =
            VectorizedCastExprFactory::from_type(from_type, TypeDescriptor::create_varchar_type(65533), ref, &pool);
    // from_type() hands the new expr to `pool`.
    CHECK(expr != nullptr);
    Chunk chunk;
    chunk.append_column(std::move(input), 0);

    size_t bytes = 0;
    size_t used = 0;
    size_t capacity = 0;
    for (auto _ : state) {
        auto result = expr->evaluate_checked(nullptr, &chunk);
        CHECK(result.ok());
        bytes += result.value()->byte_size();
        benchmark::DoNotOptimize(bytes);
        auto* bin = down_cast<BinaryColumn*>(const_cast<Column*>(ColumnHelper::get_data_column(result.value().get())));
        used = bin->get_bytes().size();
        capacity = bin->get_bytes().capacity();
    }
    state.counters["used_B/row"] = static_cast<double>(used) / kRows;
    state.counters["cap_B/row"] = static_cast<double>(capacity) / kRows;
    state.SetItemsProcessed(static_cast<int64_t>(state.iterations()) * kRows);
}

void run_cast(benchmark::State& state, LogicalType from, ColumnPtr input) {
    run_cast(state, TypeDescriptor(from), std::move(input));
}

} // namespace

static void BM_CastToString_TinyInt(benchmark::State& state) {
    run_cast(state, TYPE_TINYINT, make_numeric<TYPE_TINYINT>(static_cast<ValueShape>(state.range(0))));
}
static void BM_CastToString_Int(benchmark::State& state) {
    run_cast(state, TYPE_INT, make_numeric<TYPE_INT>(static_cast<ValueShape>(state.range(0))));
}
static void BM_CastToString_BigInt(benchmark::State& state) {
    run_cast(state, TYPE_BIGINT, make_numeric<TYPE_BIGINT>(static_cast<ValueShape>(state.range(0))));
}
static void BM_CastToString_LargeInt(benchmark::State& state) {
    run_cast(state, TYPE_LARGEINT, make_numeric<TYPE_LARGEINT>(static_cast<ValueShape>(state.range(0))));
}
static void BM_CastToString_Decimal32(benchmark::State& state) {
    run_cast(state, TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL32, 9, 2),
             make_decimalv3<TYPE_DECIMAL32>(static_cast<ValueShape>(state.range(0)), 9, 2));
}
static void BM_CastToString_Decimal64(benchmark::State& state) {
    run_cast(state, TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL64, 18, 2),
             make_decimalv3<TYPE_DECIMAL64>(static_cast<ValueShape>(state.range(0)), 18, 2));
}
static void BM_CastToString_Decimal128(benchmark::State& state) {
    run_cast(state, TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL128, 38, 6),
             make_decimalv3<TYPE_DECIMAL128>(static_cast<ValueShape>(state.range(0)), 38, 6));
}
static void BM_CastToString_DecimalV2(benchmark::State& state) {
    run_cast(state, TypeDescriptor::create_decimalv2_type(27, 9),
             make_decimalv2(static_cast<ValueShape>(state.range(0))));
}
static void BM_CastToString_Double(benchmark::State& state) {
    run_cast(state, TYPE_DOUBLE, make_numeric<TYPE_DOUBLE>(static_cast<ValueShape>(state.range(0))));
}
static void BM_CastToString_Datetime(benchmark::State& state) {
    run_cast(state, TYPE_DATETIME, make_datetimes());
}

BENCHMARK(BM_CastToString_TinyInt)->Arg(SMALL)->Arg(FULL)->Unit(benchmark::kMicrosecond);
BENCHMARK(BM_CastToString_Int)->Arg(SMALL)->Arg(FULL)->Unit(benchmark::kMicrosecond);
BENCHMARK(BM_CastToString_BigInt)->Arg(SMALL)->Arg(FULL)->Unit(benchmark::kMicrosecond);
BENCHMARK(BM_CastToString_LargeInt)->Arg(SMALL)->Arg(FULL)->Arg(WIDE)->Unit(benchmark::kMicrosecond);
BENCHMARK(BM_CastToString_Decimal32)->Arg(SMALL)->Arg(FULL)->Unit(benchmark::kMicrosecond);
BENCHMARK(BM_CastToString_Decimal64)->Arg(SMALL)->Arg(FULL)->Unit(benchmark::kMicrosecond);
BENCHMARK(BM_CastToString_Decimal128)->Arg(SMALL)->Arg(FULL)->Unit(benchmark::kMicrosecond);
BENCHMARK(BM_CastToString_DecimalV2)->Arg(SMALL)->Arg(FULL)->Unit(benchmark::kMicrosecond);
BENCHMARK(BM_CastToString_Double)->Arg(SMALL)->Arg(FULL)->Unit(benchmark::kMicrosecond);
BENCHMARK(BM_CastToString_Datetime)->Unit(benchmark::kMicrosecond);

} // namespace starrocks

BENCHMARK_MAIN();
