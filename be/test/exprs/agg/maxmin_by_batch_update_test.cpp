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

#include <cstring>
#include <memory>
#include <random>
#include <string>
#include <utility>
#include <vector>

#include "column/binary_column.h"
#include "column/column_helper.h"
#include "column/nullable_column.h"
#include "column/runtime_type_traits.h"
#include "exprs/agg/aggregate_factory.h"
#include "exprs/agg/base_aggregate_test.h"
#include "exprs/function_context.h"

namespace starrocks {

// The batch updates of max_by/min_by must leave every state exactly as calling update() row by row does,
// including which row wins a tie and how a NULL value or key is handled.
class MaxMinByBatchUpdateTest : public testing::Test {
protected:
    static constexpr size_t kRows = 2000;
    static constexpr size_t kGroups = 7;
    static constexpr size_t kChunks = 2;

    std::mt19937_64 _rng{20261216};

    MutableColumnPtr make_null_column(size_t rows, int null_percent) {
        auto nulls = NullColumn::create(rows, 0);
        for (auto& flag : nulls->get_data()) {
            flag = static_cast<int>(_rng() % 100) < null_percent;
        }
        return nulls;
    }

    ColumnPtr maybe_nullable(MutableColumnPtr data, bool nullable, int null_percent) {
        if (!nullable) {
            return data;
        }
        const size_t rows = data->size();
        auto column = NullableColumn::create(std::move(data), make_null_column(rows, null_percent));
        column->update_has_null();
        return column;
    }

    // max_by/min_by copy the bytes of a fixed-width value as they are, so random bytes cover every value.
    template <LogicalType VLT>
    ColumnPtr make_fixed_width_values(const TypeDescriptor& type, size_t rows, bool nullable) {
        auto data = ColumnHelper::create_column(type, false);
        data->resize(rows);
        uint8_t* bytes = down_cast<RunTimeColumnType<VLT>*>(data.get())->mutable_raw_data();
        for (size_t i = 0; i < rows * sizeof(RunTimeCppType<VLT>); ++i) {
            bytes[i] = static_cast<uint8_t>(_rng());
        }
        return maybe_nullable(std::move(data), nullable, 30);
    }

    ColumnPtr make_string_values(size_t rows, bool nullable) {
        auto data = BinaryColumn::create();
        for (size_t i = 0; i < rows; ++i) {
            data->append(std::string(_rng() % 6, static_cast<char>('a' + _rng() % 26)));
        }
        return maybe_nullable(std::move(data), nullable, 30);
    }

    // Few distinct keys, so most rows tie with the current winner; the type limits are the initial state values.
    template <LogicalType KLT>
    ColumnPtr make_keys(size_t rows, bool nullable) {
        using K = RunTimeCppType<KLT>;
        std::vector<K> pool{RunTimeTypeLimits<KLT>::min_value(), RunTimeTypeLimits<KLT>::max_value()};
        for (int key : {-1, 0, 1, 2}) {
            pool.push_back(static_cast<K>(key));
        }
        auto data = RunTimeColumnType<KLT>::create();
        for (size_t i = 0; i < rows; ++i) {
            data->append(pool[_rng() % pool.size()]);
        }
        return maybe_nullable(std::move(data), nullable, 20);
    }

    static std::string serialize(FunctionContext* ctx, const AggregateFunction* func, AggDataPtr state) {
        auto out = BinaryColumn::create();
        func->serialize_to_column(ctx, state, out.get());
        return out->get_slice(0).to_string();
    }

    void check_same_as_update(const std::string& name, const TypeDescriptor& value_type, const TypeDescriptor& key_type,
                              const std::vector<Columns>& chunks) {
        SCOPED_TRACE(name + "(" + value_type.debug_string() + ", " + key_type.debug_string() + ")");
        const AggregateFunction* func = get_aggregate_function(name, key_type.type, value_type.type, false);
        ASSERT_NE(nullptr, func);
        std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context({value_type, key_type}, value_type));

        std::vector<std::vector<size_t>> groups;
        std::vector<Filter> filters;
        for (size_t c = 0; c < chunks.size(); ++c) {
            std::vector<size_t> group(kRows);
            Filter filter(kRows);
            for (size_t i = 0; i < kRows; ++i) {
                group[i] = _rng() % kGroups;
                filter[i] = _rng() % 3 == 0;
            }
            groups.push_back(std::move(group));
            filters.push_back(std::move(filter));
        }

        auto new_states = [&]() {
            std::vector<std::unique_ptr<ManagedAggrState>> states;
            for (size_t g = 0; g < kGroups; ++g) {
                states.push_back(ManagedAggrState::create(ctx.get(), func));
            }
            return states;
        };
        auto raw = [](const Columns& columns) {
            return std::vector<const Column*>{columns[0].get(), columns[1].get()};
        };

        auto batch = new_states();
        auto selective = new_states();
        auto single = ManagedAggrState::create(ctx.get(), func);
        auto expected_batch = new_states();
        auto expected_selective = new_states();
        auto expected_single = ManagedAggrState::create(ctx.get(), func);

        for (size_t c = 0; c < chunks.size(); ++c) {
            auto columns = raw(chunks[c]);
            std::vector<AggDataPtr> batch_ptrs(kRows);
            std::vector<AggDataPtr> selective_ptrs(kRows);
            for (size_t i = 0; i < kRows; ++i) {
                batch_ptrs[i] = batch[groups[c][i]]->state();
                selective_ptrs[i] = selective[groups[c][i]]->state();
            }
            func->update_batch(ctx.get(), kRows, 0, columns.data(), batch_ptrs.data());
            func->update_batch_selectively(ctx.get(), kRows, 0, columns.data(), selective_ptrs.data(), filters[c]);
            func->update_batch_single_state(ctx.get(), kRows, columns.data(), single->state());

            for (size_t i = 0; i < kRows; ++i) {
                func->update(ctx.get(), columns.data(), expected_batch[groups[c][i]]->state(), i);
                if (filters[c][i] == 0) {
                    func->update(ctx.get(), columns.data(), expected_selective[groups[c][i]]->state(), i);
                }
                func->update(ctx.get(), columns.data(), expected_single->state(), i);
            }
        }

        for (size_t g = 0; g < kGroups; ++g) {
            ASSERT_EQ(serialize(ctx.get(), func, expected_batch[g]->state()),
                      serialize(ctx.get(), func, batch[g]->state()))
                    << "update_batch, group " << g;
            ASSERT_EQ(serialize(ctx.get(), func, expected_selective[g]->state()),
                      serialize(ctx.get(), func, selective[g]->state()))
                    << "update_batch_selectively, group " << g;
        }
        ASSERT_EQ(serialize(ctx.get(), func, expected_single->state()), serialize(ctx.get(), func, single->state()))
                << "update_batch_single_state";
    }

    template <LogicalType KLT>
    void check_value_type(const TypeDescriptor& value_type,
                          const std::function<ColumnPtr(size_t rows, bool nullable)>& make_values) {
        const TypeDescriptor key_type = TypeDescriptor::from_logical_type(KLT);
        for (bool nullable_value : {false, true}) {
            for (bool nullable_key : {false, true}) {
                std::vector<Columns> chunks;
                for (size_t c = 0; c < kChunks; ++c) {
                    chunks.push_back(Columns{make_values(kRows, nullable_value), make_keys<KLT>(kRows, nullable_key)});
                }
                for (const char* name : {"max_by", "min_by", "max_by_v2", "min_by_v2"}) {
                    SCOPED_TRACE(std::string("nullable value ") + (nullable_value ? "yes" : "no") + ", nullable key " +
                                 (nullable_key ? "yes" : "no"));
                    check_same_as_update(name, value_type, key_type, chunks);
                }
            }
        }
    }

    template <LogicalType KLT, LogicalType VLT>
    void check_fixed_width_value(const TypeDescriptor& value_type) {
        check_value_type<KLT>(value_type, [&](size_t rows, bool nullable) {
            return make_fixed_width_values<VLT>(value_type, rows, nullable);
        });
    }

    template <LogicalType KLT>
    void check_all_value_types() {
        check_fixed_width_value<KLT, TYPE_BOOLEAN>(TypeDescriptor(TYPE_BOOLEAN));
        check_fixed_width_value<KLT, TYPE_TINYINT>(TypeDescriptor(TYPE_TINYINT));
        check_fixed_width_value<KLT, TYPE_SMALLINT>(TypeDescriptor(TYPE_SMALLINT));
        check_fixed_width_value<KLT, TYPE_INT>(TypeDescriptor(TYPE_INT));
        check_fixed_width_value<KLT, TYPE_BIGINT>(TypeDescriptor(TYPE_BIGINT));
        check_fixed_width_value<KLT, TYPE_LARGEINT>(TypeDescriptor(TYPE_LARGEINT));
        check_fixed_width_value<KLT, TYPE_FLOAT>(TypeDescriptor(TYPE_FLOAT));
        check_fixed_width_value<KLT, TYPE_DOUBLE>(TypeDescriptor(TYPE_DOUBLE));
        check_fixed_width_value<KLT, TYPE_DATE>(TypeDescriptor(TYPE_DATE));
        check_fixed_width_value<KLT, TYPE_DATETIME>(TypeDescriptor(TYPE_DATETIME));
        check_fixed_width_value<KLT, TYPE_DECIMALV2>(TypeDescriptor::from_logical_type(TYPE_DECIMALV2));
        check_fixed_width_value<KLT, TYPE_DECIMAL32>(TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL32, 9, 2));
        check_fixed_width_value<KLT, TYPE_DECIMAL64>(TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL64, 18, 4));
        check_fixed_width_value<KLT, TYPE_DECIMAL128>(TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL128, 38, 6));
        check_fixed_width_value<KLT, TYPE_DECIMAL256>(TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL256, 76, 8));
        check_value_type<KLT>(TypeDescriptor::create_varchar_type(10),
                              [&](size_t rows, bool nullable) { return make_string_values(rows, nullable); });
    }
};

TEST_F(MaxMinByBatchUpdateTest, int_key) {
    check_all_value_types<TYPE_INT>();
}

TEST_F(MaxMinByBatchUpdateTest, bigint_key) {
    check_all_value_types<TYPE_BIGINT>();
}

TEST_F(MaxMinByBatchUpdateTest, double_key) {
    check_all_value_types<TYPE_DOUBLE>();
}

// A constant value column, NULL or not, takes the row-by-row path.
TEST_F(MaxMinByBatchUpdateTest, constant_value_column) {
    const TypeDescriptor value_type(TYPE_BIGINT);
    const TypeDescriptor key_type(TYPE_BIGINT);
    for (const char* name : {"max_by", "min_by", "max_by_v2", "min_by_v2"}) {
        std::vector<Columns> chunks;
        for (size_t c = 0; c < kChunks; ++c) {
            chunks.push_back(
                    Columns{ColumnHelper::create_const_null_column(kRows), make_keys<TYPE_BIGINT>(kRows, true)});
            chunks.push_back(Columns{ColumnHelper::create_const_column<TYPE_BIGINT>(static_cast<int64_t>(c), kRows),
                                     make_keys<TYPE_BIGINT>(kRows, true)});
        }
        check_same_as_update(name, value_type, key_type, chunks);
    }
}

// The winning row is not row 0, so reading a constant value column at the winning row number is out of bounds.
TEST_F(MaxMinByBatchUpdateTest, constant_value_result) {
    const TypeDescriptor value_type(TYPE_BIGINT);
    ColumnPtr value = ColumnHelper::create_const_column<TYPE_BIGINT>(42, kRows);
    auto int_keys = Int64Column::create();
    auto string_keys = BinaryColumn::create();
    for (size_t i = 0; i < kRows; ++i) {
        // The middle row is the largest key, the last row the smallest one.
        const int64_t key = i == kRows / 2 ? 9 : (i + 1 == kRows ? 1 : 5);
        int_keys->append(key);
        string_keys->append(std::to_string(key));
    }
    const std::vector<std::pair<TypeDescriptor, ColumnPtr>> keys = {
            {TypeDescriptor(TYPE_BIGINT), std::move(int_keys)},
            {TypeDescriptor::create_varchar_type(10), std::move(string_keys)}};

    for (const auto& [key_type, key] : keys) {
        for (const char* name : {"max_by", "min_by", "max_by_v2", "min_by_v2"}) {
            SCOPED_TRACE(std::string(name) + " " + key_type.debug_string());
            const AggregateFunction* func = get_aggregate_function(name, key_type.type, value_type.type, false);
            ASSERT_NE(nullptr, func);
            std::unique_ptr<FunctionContext> ctx(
                    FunctionContext::create_test_context({value_type, key_type}, value_type));
            std::vector<const Column*> columns{value.get(), key.get()};

            auto by_row = ManagedAggrState::create(ctx.get(), func);
            for (size_t i = 0; i < kRows; ++i) {
                func->update(ctx.get(), columns.data(), by_row->state(), i);
            }
            auto batch = ManagedAggrState::create(ctx.get(), func);
            func->update_batch_single_state(ctx.get(), kRows, columns.data(), batch->state());

            for (AggDataPtr state : {by_row->state(), batch->state()}) {
                auto result = ColumnHelper::create_column(value_type, true);
                func->finalize_to_column(ctx.get(), state, result.get());
                ASSERT_EQ(1, result->size());
                ASSERT_FALSE(result->is_null(0));
                ASSERT_EQ(42, result->get(0).get_int64());
            }
        }
    }
}

} // namespace starrocks
