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
#include <memory>
#include <numeric>
#include <random>
#include <string>
#include <vector>

#include "column/array_column.h"
#include "column/binary_column.h"
#include "column/const_column.h"
#include "column/fixed_length_column.h"
#include "column/nullable_column.h"
#include "exprs/agg/aggregate_factory.h"
#include "exprs/agg/base_aggregate_test.h"
#include "testutil/column_test_helper.h"
#include "testutil/function_utils.h"
#include "types/percentile_value.h"

namespace starrocks {

namespace {

constexpr double kCompression = 2048;
// Enough rows for several TDigest::process() rounds: the unprocessed buffer holds 8 * compression centroids.
constexpr size_t kRows = 70000;
constexpr size_t kChunkSize = 4096;

enum class Distribution { kUniform, kTicks, kDescending, kWithNaN };

std::vector<double> make_values(Distribution distribution, size_t n, uint64_t seed) {
    std::mt19937_64 rng(seed);
    std::vector<double> values(n);
    std::uniform_real_distribution<double> uniform(0, 1);
    std::geometric_distribution<int> geometric(0.35);
    for (size_t i = 0; i < n; ++i) {
        switch (distribution) {
        case Distribution::kUniform:
            values[i] = uniform(rng) * 2e6 - 1e6;
            break;
        case Distribution::kTicks:
            // Few distinct values with a long tail, like bid-ask spreads.
            values[i] = 0.01 * (1 + geometric(rng)) * (uniform(rng) < 0.01 ? -1 : 1);
            break;
        case Distribution::kDescending:
            values[i] = static_cast<double>(n - i) * 0.25;
            break;
        case Distribution::kWithNaN:
            values[i] = uniform(rng) < 0.05 ? std::nan("") : uniform(rng) * 100;
            break;
        }
    }
    return values;
}

// serialize_size() reserves a size_t for each of the three lengths, serialize() writes a uint32_t, and
// serialize_to_column() leaves the rest of its stack buffer uninitialized; digests are compared without that tail.
constexpr size_t kUnwrittenTailSize = 3 * (sizeof(size_t) - sizeof(uint32_t));

std::string serialize_digest(const PercentileValue& value) {
    std::string bytes(value.serialize_size(), '\0');
    value.serialize(reinterpret_cast<uint8_t*>(bytes.data()));
    return bytes.substr(0, bytes.size() - kUnwrittenTailSize);
}

// The digest the per-row path produced before batching: one TDigest::add per row, in row order.
std::unique_ptr<PercentileValue> row_by_row_value(const std::vector<double>& values,
                                                  const std::vector<uint8_t>& is_null,
                                                  const std::vector<size_t>& rows) {
    auto value = std::make_unique<PercentileValue>(kCompression);
    for (size_t row : rows) {
        if (is_null.empty() || !is_null[row]) {
            value->add(static_cast<float>(values[row]));
        }
    }
    return value;
}

int64_t mem_usage_growth(const PercentileValue& value) {
    return static_cast<int64_t>(value.mem_usage()) - static_cast<int64_t>(PercentileValue(kCompression).mem_usage());
}

struct FunctionCase {
    bool array_quantiles;
    bool nullable_input;
    bool has_null;
};

class PercentileApproxBatchUpdateTest : public testing::TestWithParam<std::tuple<FunctionCase, Distribution>> {
protected:
    void SetUp() override {
        const auto& [function_case, distribution] = GetParam();
        _case = function_case;
        _values = make_values(distribution, kRows, 7);
        if (_case.has_null) {
            std::mt19937_64 rng(11);
            _is_null.resize(kRows);
            for (auto& null : _is_null) {
                null = rng() % 7 == 0;
            }
        }

        TypeDescriptor quantile_type = TYPE_DOUBLE_DESC;
        if (_case.array_quantiles) {
            quantile_type = TypeDescriptor::create_array_type(TYPE_DOUBLE_DESC);
            auto offsets = UInt32Column::create();
            offsets->append(0);
            offsets->append(3);
            _quantiles = ConstColumn::create(
                    ArrayColumn::create(ColumnHelper::cast_to_nullable_column(
                                                ColumnTestHelper::build_column<double>({0.5, 0.95, 0.99})),
                                        std::move(offsets)),
                    1);
            _digest_offset = sizeof(uint32_t) + 3 * sizeof(double);
        } else {
            _quantiles = ColumnHelper::create_const_column<TYPE_DOUBLE>(0.95, 1);
            _digest_offset = sizeof(double);
        }
        _compression = ColumnHelper::create_const_column<TYPE_DOUBLE>(kCompression, 1);
        std::vector<TypeDescriptor> arg_types = {TYPE_DOUBLE_DESC, quantile_type, TYPE_DOUBLE_DESC};
        _utils = std::make_unique<FunctionUtils>(nullptr, quantile_type, arg_types);
        _ctx = _utils->get_fn_ctx();
        _ctx->set_constant_columns({nullptr, _quantiles, _compression});
        _func = get_aggregate_function("percentile_approx", TYPE_DOUBLE,
                                       _case.array_quantiles ? TYPE_ARRAY : TYPE_DOUBLE, _case.nullable_input);
        ASSERT_NE(nullptr, _func);
    }

    ColumnPtr input_column(size_t begin, size_t end) const {
        auto data = DoubleColumn::create();
        for (size_t i = begin; i < end; ++i) {
            data->append(_values[i]);
        }
        if (!_case.nullable_input) {
            return data;
        }
        auto nulls = NullColumn::create(end - begin, 0);
        for (size_t i = begin; _case.has_null && i < end; ++i) {
            nulls->get_data()[i - begin] = _is_null[i];
        }
        return NullableColumn::create(std::move(data), std::move(nulls));
    }

    std::string state_digest(AggDataPtr state) const {
        MutableColumnPtr column = BinaryColumn::create();
        if (_case.nullable_input) {
            column = NullableColumn::create(BinaryColumn::create(), NullColumn::create());
        }
        _func->serialize_to_column(_ctx, state, column.get());
        Slice slice = down_cast<const BinaryColumn*>(ColumnHelper::get_data_column(column.get()))->get_slice(0);
        return {slice.data + _digest_offset, slice.size - _digest_offset - kUnwrittenTailSize};
    }

    FunctionCase _case{};
    std::vector<double> _values;
    std::vector<uint8_t> _is_null;
    ColumnPtr _quantiles;
    ColumnPtr _compression;
    size_t _digest_offset = 0;
    std::unique_ptr<FunctionUtils> _utils;
    FunctionContext* _ctx = nullptr;
    const AggregateFunction* _func = nullptr;
};

TEST_P(PercentileApproxBatchUpdateTest, single_state_matches_row_by_row) {
    auto state = ManagedAggrState::create(_ctx, _func);
    int64_t mem_before = _ctx->mem_usage();
    for (size_t begin = 0; begin < kRows; begin += kChunkSize) {
        size_t end = std::min(kRows, begin + kChunkSize);
        ColumnPtr input = input_column(begin, end);
        const Column* columns[] = {input.get(), _quantiles.get(), _compression.get()};
        _func->update_batch_single_state(_ctx, end - begin, columns, state->state());
    }

    std::vector<size_t> rows(kRows);
    std::iota(rows.begin(), rows.end(), 0);
    auto expected = row_by_row_value(_values, _is_null, rows);
    ASSERT_EQ(serialize_digest(*expected), state_digest(state->state()));
    ASSERT_EQ(mem_usage_growth(*expected), _ctx->mem_usage() - mem_before);
}

TEST_P(PercentileApproxBatchUpdateTest, grouped_states_match_row_by_row) {
    constexpr size_t kGroups = 5;
    std::vector<std::unique_ptr<ManagedAggrState>> group_states;
    for (size_t g = 0; g < kGroups; ++g) {
        group_states.push_back(ManagedAggrState::create(_ctx, _func));
    }
    // Runs of 1-40 consecutive rows share a group, so both single-row and long runs reach update_batch.
    std::mt19937_64 rng(3);
    std::vector<size_t> group_of_row(kRows);
    for (size_t row = 0; row < kRows;) {
        size_t run = 1 + rng() % 40;
        size_t group = rng() % kGroups;
        for (size_t end = std::min(kRows, row + run); row < end; ++row) {
            group_of_row[row] = group;
        }
    }

    int64_t mem_before = _ctx->mem_usage();
    for (size_t begin = 0; begin < kRows; begin += kChunkSize) {
        size_t end = std::min(kRows, begin + kChunkSize);
        ColumnPtr input = input_column(begin, end);
        const Column* columns[] = {input.get(), _quantiles.get(), _compression.get()};
        std::vector<AggDataPtr> states;
        for (size_t row = begin; row < end; ++row) {
            states.push_back(group_states[group_of_row[row]]->state());
        }
        _func->update_batch(_ctx, end - begin, 0, columns, states.data());
    }

    int64_t expected_mem_usage = 0;
    for (size_t g = 0; g < kGroups; ++g) {
        std::vector<size_t> rows;
        for (size_t row = 0; row < kRows; ++row) {
            if (group_of_row[row] == g) {
                rows.push_back(row);
            }
        }
        auto expected = row_by_row_value(_values, _is_null, rows);
        ASSERT_EQ(serialize_digest(*expected), state_digest(group_states[g]->state())) << "group " << g;
        expected_mem_usage += mem_usage_growth(*expected);
    }
    ASSERT_EQ(expected_mem_usage, _ctx->mem_usage() - mem_before);
}

TEST_P(PercentileApproxBatchUpdateTest, merged_states_match_row_by_row) {
    // Two partial aggregations, merged through their serialized states as the merge phase does.
    constexpr size_t kParts = 2;
    std::vector<std::unique_ptr<ManagedAggrState>> partial;
    MutableColumnPtr serialized = BinaryColumn::create();
    if (_case.nullable_input) {
        serialized = NullableColumn::create(BinaryColumn::create(), NullColumn::create());
    }
    for (size_t part = 0; part < kParts; ++part) {
        partial.push_back(ManagedAggrState::create(_ctx, _func));
        size_t begin = kRows * part / kParts;
        size_t end = kRows * (part + 1) / kParts;
        ColumnPtr input = input_column(begin, end);
        const Column* columns[] = {input.get(), _quantiles.get(), _compression.get()};
        _func->update_batch_single_state(_ctx, end - begin, columns, partial.back()->state());
        _func->serialize_to_column(_ctx, partial.back()->state(), serialized.get());
    }
    auto merged = ManagedAggrState::create(_ctx, _func);
    _func->merge_batch_single_state(_ctx, merged->state(), serialized.get(), 0, kParts);

    PercentileValue expected(kCompression);
    for (size_t part = 0; part < kParts; ++part) {
        std::vector<size_t> rows;
        for (size_t row = kRows * part / kParts; row < kRows * (part + 1) / kParts; ++row) {
            rows.push_back(row);
        }
        auto part_value = row_by_row_value(_values, _is_null, rows);
        std::string bytes(part_value->serialize_size(), '\0');
        part_value->serialize(reinterpret_cast<uint8_t*>(bytes.data()));
        PercentileValue deserialized;
        deserialized.deserialize(bytes.data());
        expected.merge(&deserialized);
    }
    ASSERT_EQ(serialize_digest(expected), state_digest(merged->state()));

    MutableColumnPtr result = _case.array_quantiles
                                      ? ColumnHelper::create_column(TypeDescriptor::create_array_type(TYPE_DOUBLE_DESC),
                                                                    _case.nullable_input)
                                      : ColumnHelper::create_column(TYPE_DOUBLE_DESC, _case.nullable_input);
    _func->finalize_to_column(_ctx, merged->state(), result.get());
    const Column* result_values = ColumnHelper::get_data_column(result.get());
    std::vector<double> quantiles = {0.95};
    if (_case.array_quantiles) {
        quantiles = {0.5, 0.95, 0.99};
        result_values =
                ColumnHelper::get_data_column(down_cast<const ArrayColumn*>(result_values)->elements_column().get());
    }
    const auto& actual = down_cast<const DoubleColumn*>(result_values)->immutable_data();
    ASSERT_EQ(quantiles.size(), actual.size());
    for (size_t i = 0; i < quantiles.size(); ++i) {
        ASSERT_EQ(static_cast<double>(expected.quantile(quantiles[i])), actual[i]) << quantiles[i];
    }
}

INSTANTIATE_TEST_SUITE_P(
        PercentileApproxBatchUpdate, PercentileApproxBatchUpdateTest,
        testing::Combine(testing::Values(FunctionCase{false, false, false}, FunctionCase{false, true, false},
                                         FunctionCase{false, true, true}, FunctionCase{true, false, false},
                                         FunctionCase{true, true, false}, FunctionCase{true, true, true}),
                         testing::Values(Distribution::kUniform, Distribution::kTicks, Distribution::kDescending,
                                         Distribution::kWithNaN)));

// percentile_approx_weighted shares PercentileApproxState but has no batch update of its own.
TEST(PercentileApproxWeightedTest, chunks_with_nulls_match_row_by_row) {
    constexpr size_t kWeightedRows = 20000;
    const std::vector<double> values = make_values(Distribution::kUniform, kWeightedRows, 7);
    std::mt19937_64 rng(13);
    std::vector<int64_t> weights(kWeightedRows);
    std::vector<uint8_t> value_is_null(kWeightedRows);
    std::vector<uint8_t> weight_is_null(kWeightedRows);
    for (size_t row = 0; row < kWeightedRows; ++row) {
        weights[row] = rng() % 5;
        value_is_null[row] = rng() % 7 == 0;
        weight_is_null[row] = rng() % 11 == 0;
    }

    const ColumnPtr quantile = ColumnHelper::create_const_column<TYPE_DOUBLE>(0.95, 1);
    const ColumnPtr compression = ColumnHelper::create_const_column<TYPE_DOUBLE>(kCompression, 1);
    const AggregateFunction* func =
            get_aggregate_function("percentile_approx_weighted", TYPE_DOUBLE, TYPE_DOUBLE, true);
    ASSERT_NE(nullptr, func);
    for (bool constant_weight : {false, true}) {
        const ColumnPtr weight_constant =
                constant_weight ? ColumnPtr(ColumnHelper::create_const_column<TYPE_BIGINT>(3, 1)) : nullptr;
        FunctionUtils utils(nullptr, TYPE_DOUBLE_DESC,
                            {TYPE_DOUBLE_DESC, TYPE_BIGINT_DESC, TYPE_DOUBLE_DESC, TYPE_DOUBLE_DESC});
        FunctionContext* ctx = utils.get_fn_ctx();
        ctx->set_constant_columns({nullptr, weight_constant, quantile, compression});
        for (size_t chunk_size : {1, 63, 64, 4096}) {
            auto state = ManagedAggrState::create(ctx, func);
            PercentileValue expected(kCompression);
            for (size_t begin = 0; begin < kWeightedRows; begin += chunk_size) {
                const size_t end = std::min(kWeightedRows, begin + chunk_size);
                auto value_data = DoubleColumn::create();
                auto value_nulls = NullColumn::create();
                auto weight_data = Int64Column::create();
                auto weight_nulls = NullColumn::create();
                for (size_t row = begin; row < end; ++row) {
                    value_data->append(values[row]);
                    value_nulls->append(value_is_null[row]);
                    weight_data->append(weights[row]);
                    weight_nulls->append(weight_is_null[row]);
                    const int64_t weight = constant_weight ? 3 : weights[row];
                    if (!value_is_null[row] && (constant_weight || !weight_is_null[row]) && weight != 0) {
                        expected.add(static_cast<float>(values[row]), weight);
                    }
                }
                const ColumnPtr value_column = NullableColumn::create(std::move(value_data), std::move(value_nulls));
                const ColumnPtr weight_column =
                        constant_weight
                                ? weight_constant
                                : ColumnPtr(NullableColumn::create(std::move(weight_data), std::move(weight_nulls)));
                const Column* columns[] = {value_column.get(), weight_column.get(), quantile.get(), compression.get()};
                func->update_batch_single_state(ctx, end - begin, columns, state->state());
            }
            auto serialized = NullableColumn::create(BinaryColumn::create(), NullColumn::create());
            func->serialize_to_column(ctx, state->state(), serialized.get());
            const Slice slice =
                    down_cast<const BinaryColumn*>(ColumnHelper::get_data_column(serialized.get()))->get_slice(0);
            const std::string digest(slice.data + sizeof(double), slice.size - sizeof(double) - kUnwrittenTailSize);
            ASSERT_EQ(serialize_digest(expected), digest)
                    << "constant_weight " << constant_weight << ", chunk_size " << chunk_size;
        }
    }
}

TEST(TDigestAddBatchTest, matches_add_per_value) {
    for (auto distribution :
         {Distribution::kUniform, Distribution::kTicks, Distribution::kDescending, Distribution::kWithNaN}) {
        std::vector<double> values = make_values(distribution, 200000, 5);
        TDigest expected(kCompression);
        for (double value : values) {
            expected.add(static_cast<float>(value));
        }
        TDigest actual(kCompression);
        for (size_t begin = 0, step = 1; begin < values.size(); begin += step, step = step * 3 + 1) {
            actual.add_batch(values.data() + begin, std::min(step, values.size() - begin));
        }
        std::string expected_bytes(expected.serialize_size(), '\0');
        expected.serialize(reinterpret_cast<uint8_t*>(expected_bytes.data()));
        std::string actual_bytes(actual.serialize_size(), '\0');
        actual.serialize(reinterpret_cast<uint8_t*>(actual_bytes.data()));
        ASSERT_EQ(expected_bytes, actual_bytes) << static_cast<int>(distribution);
    }
}

} // namespace

} // namespace starrocks
