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

#include <gtest/gtest.h>

#include <cmath>
#include <functional>
#include <memory>
#include <optional>
#include <random>
#include <string>
#include <vector>

#include "column/column_helper.h"
#include "column/const_column.h"
#include "column/nullable_column.h"
#include "exprs/agg/aggregate_factory.h"
#include "exprs/agg/base_aggregate_test.h"
#include "testutil/function_utils.h"

namespace starrocks {

namespace {

constexpr size_t kChunkSize = 4096;
const std::vector<std::string> kFunctions = {"covar_pop", "covar_samp", "corr"};

// Corrected two-pass in long double, far more accurate than either double path.
std::optional<double> reference(const std::string& name, const std::vector<double>& xs, const std::vector<double>& ys) {
    const size_t n = xs.size();
    if (n == 0 || ((name == "covar_samp" || name == "corr") && n < 2)) {
        return std::nullopt;
    }
    long double sum_x = 0, sum_y = 0;
    for (size_t i = 0; i < n; ++i) {
        sum_x += xs[i];
        sum_y += ys[i];
    }
    const long double mean_x = sum_x / n, mean_y = sum_y / n;
    long double rx = 0, ry = 0, cxy = 0, cxx = 0, cyy = 0;
    for (size_t i = 0; i < n; ++i) {
        const long double dx = xs[i] - mean_x, dy = ys[i] - mean_y;
        rx += dx;
        ry += dy;
        cxy += dx * dy;
        cxx += dx * dx;
        cyy += dy * dy;
    }
    cxy -= rx * ry / n;
    cxx -= rx * rx / n;
    cyy -= ry * ry / n;
    if (name == "covar_pop") {
        return static_cast<double>(cxy / n);
    }
    if (name == "covar_samp") {
        return static_cast<double>(cxy / (n - 1));
    }
    return static_cast<double>(cxy / std::sqrt(cxx) / std::sqrt(cyy));
}

double relative_error(double value, double expected) {
    if (std::isnan(expected)) {
        return std::isnan(value) ? 0 : INFINITY;
    }
    if (expected == 0) {
        return std::fabs(value);
    }
    return std::fabs(value - expected) / std::fabs(expected);
}

enum class UpdatePath { kPerRow, kBatch };

class CovarianceTest : public testing::Test {
protected:
    void SetUp() override {
        _utils = std::make_unique<FunctionUtils>(
                nullptr, TypeDescriptor(TYPE_DOUBLE),
                std::vector<TypeDescriptor>{TypeDescriptor(TYPE_DOUBLE), TypeDescriptor(TYPE_DOUBLE)});
        _ctx = _utils->get_fn_ctx();
    }

    // nullopt is a NULL result.
    std::optional<double> aggregate(const AggregateFunction* func, const std::vector<ColumnPtr>& x_chunks,
                                    const std::vector<ColumnPtr>& y_chunks, UpdatePath path,
                                    std::string* serialized = nullptr) {
        auto state = ManagedAggrState::create(_ctx, func);
        for (size_t c = 0; c < x_chunks.size(); ++c) {
            const Column* columns[2] = {x_chunks[c].get(), y_chunks[c].get()};
            const size_t rows = std::max(x_chunks[c]->size(), y_chunks[c]->size());
            if (path == UpdatePath::kBatch) {
                func->update_batch_single_state(_ctx, rows, columns, state->state());
            } else {
                for (size_t i = 0; i < rows; ++i) {
                    func->update(_ctx, columns, state->state(), i);
                }
            }
        }
        if (serialized != nullptr) {
            auto column = ColumnHelper::create_column(TypeDescriptor(TYPE_VARBINARY), false);
            func->serialize_to_column(_ctx, state->state(), column.get());
            *serialized = column->get(0).get_slice().to_string();
        }
        return finalize(func, state->state());
    }

    std::optional<double> finalize(const AggregateFunction* func, AggDataPtr state) {
        const bool nullable = func->get_name().starts_with("nullable ");
        auto result = ColumnHelper::create_column(TypeDescriptor(TYPE_DOUBLE), nullable);
        func->finalize_to_column(_ctx, state, result.get());
        if (result->is_null(0)) {
            return std::nullopt;
        }
        return ColumnHelper::get_data_column(result.get())->get(0).get_double();
    }

    std::unique_ptr<FunctionUtils> _utils;
    FunctionContext* _ctx = nullptr;
};

template <typename ColumnType, typename T>
std::vector<ColumnPtr> to_chunks(const std::vector<T>& values, bool nullable) {
    std::vector<ColumnPtr> chunks;
    for (size_t start = 0; start < values.size(); start += kChunkSize) {
        const size_t end = std::min(values.size(), start + kChunkSize);
        auto data = ColumnType::create();
        for (size_t i = start; i < end; ++i) {
            data->append(values[i]);
        }
        if (nullable) {
            chunks.emplace_back(NullableColumn::create(std::move(data), NullColumn::create(end - start, 0)));
        } else {
            chunks.emplace_back(std::move(data));
        }
    }
    return chunks;
}

struct Dataset {
    std::string name;
    std::vector<double> xs;
    std::vector<double> ys;
    // Bound on the batch path's relative error against the reference.
    double tolerance;
};

std::vector<Dataset> make_datasets() {
    std::mt19937_64 rng(20261216);
    std::normal_distribution<double> normal(0, 1);
    std::uniform_real_distribution<double> uniform(0, 1);
    const size_t n = 3 * kChunkSize + 1001;
    auto make = [&](std::string name, double tolerance, const std::function<double(size_t)>& fx,
                    const std::function<double(size_t, double)>& fy) {
        Dataset d{std::move(name), {}, {}, tolerance};
        for (size_t i = 0; i < n; ++i) {
            d.xs.push_back(fx(i));
            d.ys.push_back(fy(i, d.xs.back()));
        }
        return d;
    };
    std::vector<Dataset> datasets;
    datasets.push_back(make(
            "uniform", 1e-13, [&](size_t) { return uniform(rng); },
            [&](size_t, double x) { return 0.3 * x + uniform(rng); }));
    datasets.push_back(make(
            "offset 1e9, unit spread", 1e-9, [&](size_t) { return 1e9 + uniform(rng); },
            [&](size_t, double x) { return 1e9 + 2 * (x - 1e9) + 0.5 * uniform(rng); }));
    // Inputs carry only ~4 significant digits of their spread here; the bound reflects the data, not the algorithm.
    datasets.push_back(make(
            "offset 1e9, spread 1e-3", 1e-5, [&](size_t) { return 1e9 + 1e-3 * normal(rng); },
            [&](size_t, double x) { return -5e8 + 1e-3 * normal(rng) + (x - 1e9); }));
    datasets.push_back(make(
            "variance 1e-20", 1e-8, [&](size_t) { return 1 + 1e-10 * normal(rng); },
            [&](size_t, double x) { return 1 - (x - 1) + 1e-12 * normal(rng); }));
    datasets.push_back(make(
            "near-perfect correlation", 1e-11, [&](size_t) { return 1e6 + normal(rng); },
            [&](size_t, double x) { return 3 * x + 7 + 1e-9 * normal(rng); }));
    datasets.push_back(make(
            "trend", 1e-13, [&](size_t i) { return static_cast<double>(i); },
            [&](size_t i, double) { return 0.5 * static_cast<double>(i) + normal(rng); }));
    datasets.push_back(make(
            "mean drifting by chunk", 1e-13,
            [&](size_t i) { return 1e4 * static_cast<double>(i / kChunkSize) + normal(rng); },
            [&](size_t, double x) { return x + normal(rng); }));
    return datasets;
}

} // namespace

TEST_F(CovarianceTest, batch_update_matches_row_update) {
    for (const auto& d : make_datasets()) {
        for (bool nullable_input : {false, true}) {
            const auto x_chunks = to_chunks<DoubleColumn>(d.xs, nullable_input);
            const auto y_chunks = to_chunks<DoubleColumn>(d.ys, nullable_input);
            for (const auto& name : kFunctions) {
                for (bool nullable_func : {false, true}) {
                    if (nullable_input && !nullable_func) {
                        continue;
                    }
                    SCOPED_TRACE(d.name + " " + name + (nullable_func ? " nullable" : "") +
                                 (nullable_input ? " nullable input" : ""));
                    const auto* func = get_aggregate_function(name, TYPE_DOUBLE, TYPE_DOUBLE, nullable_func);
                    ASSERT_NE(nullptr, func);
                    const double expected = reference(name, d.xs, d.ys).value();
                    const auto per_row = aggregate(func, x_chunks, y_chunks, UpdatePath::kPerRow);
                    const auto batch = aggregate(func, x_chunks, y_chunks, UpdatePath::kBatch);
                    ASSERT_TRUE(per_row.has_value());
                    ASSERT_TRUE(batch.has_value());
                    const double per_row_error = relative_error(*per_row, expected);
                    const double batch_error = relative_error(*batch, expected);
                    EXPECT_LE(batch_error, d.tolerance) << "batch " << *batch << " expected " << expected;
                    EXPECT_LE(batch_error, std::max(per_row_error, 1e-14))
                            << "batch " << *batch << " per row " << *per_row << " expected " << expected;
                }
            }
        }
    }
}

TEST_F(CovarianceTest, integer_input) {
    std::mt19937_64 rng(7);
    std::vector<int64_t> xs, ys;
    std::vector<double> xs_double, ys_double;
    for (size_t i = 0; i < 2 * kChunkSize + 17; ++i) {
        xs.push_back(4'000'000'000'000'000LL + static_cast<int64_t>(rng() % 1'000'000));
        ys.push_back(xs.back() / 3 + static_cast<int64_t>(rng() % 1000));
        xs_double.push_back(static_cast<double>(xs.back()));
        ys_double.push_back(static_cast<double>(ys.back()));
    }
    const auto x_chunks = to_chunks<Int64Column>(xs, false);
    const auto y_chunks = to_chunks<Int64Column>(ys, false);
    for (const auto& name : kFunctions) {
        SCOPED_TRACE(name);
        const auto* func = get_aggregate_function(name, TYPE_BIGINT, TYPE_DOUBLE, true);
        ASSERT_NE(nullptr, func);
        const double expected = reference(name, xs_double, ys_double).value();
        const auto per_row = aggregate(func, x_chunks, y_chunks, UpdatePath::kPerRow);
        const auto batch = aggregate(func, x_chunks, y_chunks, UpdatePath::kBatch);
        EXPECT_LE(relative_error(*batch, expected), 1e-8);
        EXPECT_LE(relative_error(*batch, expected), std::max(relative_error(*per_row, expected), 1e-14));
    }
}

TEST_F(CovarianceTest, constant_column_gives_zero_covariance) {
    std::mt19937_64 rng(3);
    std::uniform_real_distribution<double> uniform(0, 1);
    std::vector<double> xs(kChunkSize + 5, 0.1), ys;
    for (size_t i = 0; i < xs.size(); ++i) {
        ys.push_back(uniform(rng));
    }
    const auto x_chunks = to_chunks<DoubleColumn>(xs, false);
    const auto y_chunks = to_chunks<DoubleColumn>(ys, false);
    for (auto path : {UpdatePath::kPerRow, UpdatePath::kBatch}) {
        const auto covar = aggregate(get_aggregate_function("covar_pop", TYPE_DOUBLE, TYPE_DOUBLE, true), x_chunks,
                                     y_chunks, path);
        EXPECT_EQ(0.0, covar.value());
        const auto corr =
                aggregate(get_aggregate_function("corr", TYPE_DOUBLE, TYPE_DOUBLE, true), x_chunks, y_chunks, path);
        EXPECT_TRUE(std::isnan(corr.value()));
    }
}

// Inputs where a naive batch kernel loses or overflows what the per-row update handles.
TEST_F(CovarianceTest, extreme_values_no_worse_than_row_update) {
    struct Case {
        std::string name;
        std::vector<double> xs;
        std::vector<double> ys;
    };
    std::vector<Case> cases = {
            // The first value is an outlier much larger than the other residuals.
            {"outlier_first", {1e16, -1e16, 1, -1}, {0, 0, 1, -1}},
            // The difference of means squared overflows when merged into an empty state.
            {"huge_mean", {1e155, 1e155 + 1e140, 1e155, 1e155 + 1e140}, {1, 2, 1, 2}},
            {"sum_overflows", std::vector<double>(kChunkSize, 1e307), std::vector<double>(kChunkSize, 1.0)},
            {"nan_input", {1, std::nan(""), 3, 4}, {1, 2, 3, 4}},
    };
    cases[2].xs[0] = 0;
    cases[2].ys[0] = 0;
    for (const auto& c : cases) {
        const auto x_chunks = to_chunks<DoubleColumn>(c.xs, false);
        const auto y_chunks = to_chunks<DoubleColumn>(c.ys, false);
        for (const auto& name : kFunctions) {
            SCOPED_TRACE(c.name + " " + name);
            const auto* func = get_aggregate_function(name, TYPE_DOUBLE, TYPE_DOUBLE, true);
            const double expected = reference(name, c.xs, c.ys).value();
            const double per_row = aggregate(func, x_chunks, y_chunks, UpdatePath::kPerRow).value();
            const double batch = aggregate(func, x_chunks, y_chunks, UpdatePath::kBatch).value();
            EXPECT_LE(relative_error(batch, expected), std::max(relative_error(per_row, expected), 1e-12))
                    << "batch " << batch << " per row " << per_row << " expected " << expected;
        }
    }
}

TEST_F(CovarianceTest, few_rows) {
    const std::vector<double> xs = {1.5, 2.5, 4.0, -7.25, 3.0};
    const std::vector<double> ys = {1.0, 3.0, 2.0, 0.5, -4.0};
    for (size_t n = 1; n <= xs.size(); ++n) {
        const std::vector<double> x_prefix(xs.begin(), xs.begin() + n), y_prefix(ys.begin(), ys.begin() + n);
        const auto x_chunks = to_chunks<DoubleColumn>(x_prefix, false);
        const auto y_chunks = to_chunks<DoubleColumn>(y_prefix, false);
        for (const auto& name : kFunctions) {
            SCOPED_TRACE(name + " n=" + std::to_string(n));
            const auto* func = get_aggregate_function(name, TYPE_DOUBLE, TYPE_DOUBLE, true);
            const auto expected = reference(name, x_prefix, y_prefix);
            const auto batch = aggregate(func, x_chunks, y_chunks, UpdatePath::kBatch);
            ASSERT_EQ(expected.has_value(), batch.has_value());
            if (expected.has_value()) {
                EXPECT_LE(relative_error(*batch, *expected), 1e-15);
            }
        }
    }
}

TEST_F(CovarianceTest, nullable_input_with_nulls) {
    std::mt19937_64 rng(11);
    std::uniform_real_distribution<double> uniform(0, 1);
    const size_t n = kChunkSize + 300;
    auto x_data = DoubleColumn::create();
    auto y_data = DoubleColumn::create();
    auto x_nulls = NullColumn::create();
    auto y_nulls = NullColumn::create();
    std::vector<double> xs, ys;
    for (size_t i = 0; i < n; ++i) {
        const double x = uniform(rng);
        const double y = 2 * x + uniform(rng);
        x_data->append(x);
        y_data->append(y);
        x_nulls->append(i % 7 == 0);
        y_nulls->append(i % 11 == 0);
        if (i % 7 != 0 && i % 11 != 0) {
            xs.push_back(x);
            ys.push_back(y);
        }
    }
    const std::vector<ColumnPtr> x_chunks = {NullableColumn::create(std::move(x_data), std::move(x_nulls))};
    const std::vector<ColumnPtr> y_chunks = {NullableColumn::create(std::move(y_data), std::move(y_nulls))};
    for (const auto& name : kFunctions) {
        SCOPED_TRACE(name);
        const auto* func = get_aggregate_function(name, TYPE_DOUBLE, TYPE_DOUBLE, true);
        const auto batch = aggregate(func, x_chunks, y_chunks, UpdatePath::kBatch);
        EXPECT_LE(relative_error(batch.value(), reference(name, xs, ys).value()), 1e-13);
    }
}

TEST_F(CovarianceTest, null_patterns_match_row_update) {
    constexpr size_t n = 2 * kChunkSize + 77;
    std::mt19937_64 rng(17);
    std::normal_distribution<double> normal(0, 1);
    std::uniform_real_distribution<double> uniform(0, 1);
    std::vector<double> xs, ys;
    for (size_t i = 0; i < n; ++i) {
        xs.push_back(1e6 + normal(rng));
        ys.push_back(0.5 * xs.back() + normal(rng));
    }
    struct Case {
        std::string name;
        std::function<bool(size_t)> x_null;
        std::function<bool(size_t)> y_null;
    };
    const std::vector<Case> cases = {
            {"1% in both", [&](size_t) { return uniform(rng) < 0.01; }, [&](size_t) { return uniform(rng) < 0.01; }},
            {"x only", [](size_t i) { return i % 3 == 0; }, [](size_t) { return false; }},
            {"y only", [](size_t) { return false; }, [](size_t i) { return i % 5 != 0; }},
            {"first chunk all NULL", [](size_t i) { return i < kChunkSize; }, [](size_t) { return false; }},
            {"one valid row", [](size_t i) { return i != n - 1; }, [](size_t) { return false; }},
            {"all NULL", [](size_t) { return true; }, [](size_t i) { return i % 2 == 0; }},
    };
    for (const auto& c : cases) {
        std::vector<ColumnPtr> x_chunks, y_chunks;
        std::vector<double> kept_xs, kept_ys;
        for (size_t start = 0; start < n; start += kChunkSize) {
            const size_t end = std::min(n, start + kChunkSize);
            auto x_data = DoubleColumn::create();
            auto y_data = DoubleColumn::create();
            auto x_nulls = NullColumn::create();
            auto y_nulls = NullColumn::create();
            for (size_t i = start; i < end; ++i) {
                const bool x_null = c.x_null(i);
                const bool y_null = c.y_null(i);
                x_data->append(xs[i]);
                y_data->append(ys[i]);
                x_nulls->append(x_null);
                y_nulls->append(y_null);
                if (!x_null && !y_null) {
                    kept_xs.push_back(xs[i]);
                    kept_ys.push_back(ys[i]);
                }
            }
            x_chunks.emplace_back(NullableColumn::create(std::move(x_data), std::move(x_nulls)));
            y_chunks.emplace_back(NullableColumn::create(std::move(y_data), std::move(y_nulls)));
        }
        for (const auto& name : kFunctions) {
            SCOPED_TRACE(c.name + " " + name);
            const auto* func = get_aggregate_function(name, TYPE_DOUBLE, TYPE_DOUBLE, true);
            const auto expected = reference(name, kept_xs, kept_ys);
            const auto per_row = aggregate(func, x_chunks, y_chunks, UpdatePath::kPerRow);
            const auto batch = aggregate(func, x_chunks, y_chunks, UpdatePath::kBatch);
            ASSERT_EQ(expected.has_value(), per_row.has_value());
            ASSERT_EQ(expected.has_value(), batch.has_value());
            if (expected.has_value()) {
                const double batch_error = relative_error(*batch, *expected);
                EXPECT_LE(batch_error, 5e-12) << "batch " << *batch << " expected " << *expected;
                EXPECT_LE(batch_error, std::max(relative_error(*per_row, *expected), 1e-14))
                        << "batch " << *batch << " per row " << *per_row << " expected " << *expected;
            }
        }
    }

    std::vector<ColumnPtr> x_chunks, y_chunks;
    auto x_data = DoubleColumn::create();
    auto x_nulls = NullColumn::create();
    for (size_t i = 0; i < kChunkSize; ++i) {
        x_data->append(xs[i]);
        x_nulls->append(i % 4 == 0);
    }
    x_chunks.emplace_back(NullableColumn::create(std::move(x_data), std::move(x_nulls)));
    auto value = DoubleColumn::create();
    value->append(5.0);
    y_chunks.emplace_back(ConstColumn::create(std::move(value), kChunkSize));
    const auto* func = get_aggregate_function("covar_samp", TYPE_DOUBLE, TYPE_DOUBLE, true);
    EXPECT_EQ(0.0, aggregate(func, x_chunks, y_chunks, UpdatePath::kBatch).value());
}

TEST_F(CovarianceTest, small_chunks_with_nulls) {
    std::mt19937_64 rng(19);
    std::uniform_real_distribution<double> uniform(0, 1);
    const size_t n = 500;
    std::vector<double> xs, ys, kept_xs, kept_ys;
    std::vector<uint8_t> x_nulls;
    for (size_t i = 0; i < n; ++i) {
        xs.push_back(uniform(rng));
        ys.push_back(0.7 * xs.back() + uniform(rng));
        x_nulls.push_back(i % 3 == 0);
        if (i % 3 != 0) {
            kept_xs.push_back(xs.back());
            kept_ys.push_back(ys.back());
        }
    }
    for (size_t chunk_size : {1, 2, 3, 4, 5, 63, 64, 65, 200}) {
        std::vector<ColumnPtr> x_chunks, y_chunks;
        for (size_t start = 0; start < n; start += chunk_size) {
            const size_t end = std::min(n, start + chunk_size);
            auto x_data = DoubleColumn::create();
            auto y_data = DoubleColumn::create();
            auto nulls = NullColumn::create();
            for (size_t i = start; i < end; ++i) {
                x_data->append(xs[i]);
                y_data->append(ys[i]);
                nulls->append(x_nulls[i]);
            }
            x_chunks.emplace_back(NullableColumn::create(std::move(x_data), std::move(nulls)));
            y_chunks.emplace_back(std::move(y_data));
        }
        for (const auto& name : kFunctions) {
            SCOPED_TRACE(name + " chunk " + std::to_string(chunk_size));
            const auto* func = get_aggregate_function(name, TYPE_DOUBLE, TYPE_DOUBLE, true);
            const auto batch = aggregate(func, x_chunks, y_chunks, UpdatePath::kBatch);
            EXPECT_LE(relative_error(batch.value(), reference(name, kept_xs, kept_ys).value()), 1e-13);
        }
    }
}

// GROUP BY: rows spread over several states go through update_batch.
TEST_F(CovarianceTest, update_batch_with_several_states) {
    constexpr size_t kGroups = 3;
    std::mt19937_64 rng(13);
    std::uniform_real_distribution<double> uniform(0, 1);
    for (bool with_nulls : {false, true}) {
        auto x_data = DoubleColumn::create();
        auto y_data = DoubleColumn::create();
        auto x_nulls = NullColumn::create();
        auto y_nulls = NullColumn::create();
        for (size_t i = 0; i < kChunkSize; ++i) {
            const double x = uniform(rng);
            x_data->append(x);
            y_data->append(3 * x + uniform(rng));
            x_nulls->append(with_nulls && i % 5 == 0);
            y_nulls->append(0);
        }
        const ColumnPtr x_column = NullableColumn::create(std::move(x_data), std::move(x_nulls));
        const ColumnPtr y_column = NullableColumn::create(std::move(y_data), std::move(y_nulls));
        const Column* columns[2] = {x_column.get(), y_column.get()};
        for (const auto& name : kFunctions) {
            SCOPED_TRACE(name + (with_nulls ? " with nulls" : ""));
            const auto* func = get_aggregate_function(name, TYPE_DOUBLE, TYPE_DOUBLE, true);
            std::vector<std::unique_ptr<ManagedAggrState>> batch_states, row_states;
            for (size_t g = 0; g < kGroups; ++g) {
                batch_states.push_back(ManagedAggrState::create(_ctx, func));
                row_states.push_back(ManagedAggrState::create(_ctx, func));
            }
            std::vector<AggDataPtr> row_to_state(kChunkSize);
            for (size_t i = 0; i < kChunkSize; ++i) {
                row_to_state[i] = batch_states[i % kGroups]->state();
                func->update(_ctx, columns, row_states[i % kGroups]->state(), i);
            }
            func->update_batch(_ctx, kChunkSize, 0, columns, row_to_state.data());
            for (size_t g = 0; g < kGroups; ++g) {
                EXPECT_EQ(finalize(func, row_states[g]->state()), finalize(func, batch_states[g]->state()));
            }
        }
    }
}

TEST_F(CovarianceTest, only_null_and_empty_input) {
    const auto* func = get_aggregate_function("covar_pop", TYPE_DOUBLE, TYPE_DOUBLE, true);
    auto x_data = DoubleColumn::create();
    x_data->append(1.0);
    x_data->append(2.0);
    const std::vector<ColumnPtr> x_chunks = {std::move(x_data)};
    const std::vector<ColumnPtr> null_chunks = {ColumnHelper::create_const_null_column(2)};
    EXPECT_FALSE(aggregate(func, x_chunks, null_chunks, UpdatePath::kBatch).has_value());

    const std::vector<ColumnPtr> empty_x = {DoubleColumn::create()};
    const std::vector<ColumnPtr> empty_y = {DoubleColumn::create()};
    EXPECT_FALSE(aggregate(func, empty_x, empty_y, UpdatePath::kBatch).has_value());
}

// A constant argument folded by the optimizer reaches the aggregate as a ConstColumn.
TEST_F(CovarianceTest, constant_argument) {
    std::vector<double> xs;
    for (size_t i = 0; i < kChunkSize + 9; ++i) {
        xs.push_back(static_cast<double>(i % 13));
    }
    const auto x_chunks = to_chunks<DoubleColumn>(xs, false);
    std::vector<ColumnPtr> y_chunks;
    for (const auto& chunk : x_chunks) {
        auto value = DoubleColumn::create();
        value->append(5.0);
        y_chunks.emplace_back(ConstColumn::create(std::move(value), chunk->size()));
    }
    for (bool nullable_func : {false, true}) {
        const auto* func = get_aggregate_function("covar_samp", TYPE_DOUBLE, TYPE_DOUBLE, nullable_func);
        EXPECT_EQ(0.0, aggregate(func, x_chunks, y_chunks, UpdatePath::kBatch).value());
        EXPECT_EQ(0.0, aggregate(func, x_chunks, y_chunks, UpdatePath::kPerRow).value());
    }
}

// The serialized state keeps its layout: a state built by the batch path merges into a fresh state unchanged.
TEST_F(CovarianceTest, serialized_state_after_batch_update) {
    const auto datasets = make_datasets();
    const auto& d = datasets.front();
    const auto x_chunks = to_chunks<DoubleColumn>(d.xs, false);
    const auto y_chunks = to_chunks<DoubleColumn>(d.ys, false);
    for (const auto& name : kFunctions) {
        SCOPED_TRACE(name);
        const auto* func = get_aggregate_function(name, TYPE_DOUBLE, TYPE_DOUBLE, false);
        std::string serialized;
        const auto batch = aggregate(func, x_chunks, y_chunks, UpdatePath::kBatch, &serialized);
        const size_t expected_size = sizeof(double) * 3 + sizeof(int64_t) + (name == "corr" ? 2 * sizeof(double) : 0);
        ASSERT_EQ(expected_size, serialized.size());
        int64_t count;
        memcpy(&count, serialized.data() + 3 * sizeof(double), sizeof(count));
        EXPECT_EQ(static_cast<int64_t>(d.xs.size()), count);

        auto column = ColumnHelper::create_column(TypeDescriptor(TYPE_VARBINARY), false);
        down_cast<BinaryColumn*>(column.get())->append(Slice(serialized));
        auto merged = ManagedAggrState::create(_ctx, func);
        func->merge(_ctx, column.get(), merged->state(), 0);
        EXPECT_EQ(batch.value(), finalize(func, merged->state()).value());
    }
}

// A one-phase aggregation that spills runs the nullable function, because its result may be NULL, but creates a
// non-nullable intermediate column when the arguments are NOT NULL.
TEST_F(CovarianceTest, convert_to_non_nullable_serialize_column) {
    const std::vector<double> xs = {1, 2, 4, 7, 11};
    const std::vector<double> ys = {3, 1, 5, 9, 2};
    const auto x_chunks = to_chunks<DoubleColumn>(xs, false);
    const auto y_chunks = to_chunks<DoubleColumn>(ys, false);
    const Columns src = {x_chunks[0], y_chunks[0]};
    for (const auto& name : kFunctions) {
        SCOPED_TRACE(name);
        const auto* func = get_aggregate_function(name, TYPE_DOUBLE, TYPE_DOUBLE, true);
        MutableColumnPtr dst = ColumnHelper::create_column(TypeDescriptor(TYPE_VARBINARY), false);
        func->convert_to_serialize_format(_ctx, src, xs.size(), dst);
        ASSERT_FALSE(dst->is_nullable());
        ASSERT_EQ(xs.size(), dst->size());

        auto merged = ManagedAggrState::create(_ctx, func);
        for (size_t i = 0; i < xs.size(); ++i) {
            func->merge(_ctx, dst.get(), merged->state(), i);
        }
        const auto result = finalize(func, merged->state());
        ASSERT_TRUE(result.has_value());
        EXPECT_NEAR(reference(name, xs, ys).value(), *result, 1e-12);
    }
}

} // namespace starrocks
