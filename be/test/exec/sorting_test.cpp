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

#include "column/sorting/sorting.h"

#include <gtest/gtest.h>

<<<<<<< HEAD
#include <cmath>
=======
>>>>>>> cd7ada6ed5e ([BugFix][RB-2933] Treat NaN as its comparator does when merging two sorted runs column by column (#74792))
#include <limits>
#include <memory>
#include <numeric>
#include <random>
#include <utility>

#include "base/testutil/assert.h"
#include "base/utility/defer_op.h"
#include "column/array_column.h"
#include "column/chunk.h"
#include "column/column.h"
#include "column/column_helper.h"
#include "column/const_column.h"
#include "column/decimalv3_column.h"
#include "column/sorting/sort_helper.h"
#include "column/sorting/sort_permute.h"
#include "column/vectorized_fwd.h"
#include "common/config_exec_fwd.h"
#include "compute_env/sorting/merge.h"
#include "compute_env/sorting/merge_path.h"
#include "compute_env/sorting/sort_cursor.h"
#include "exprs/column_ref.h"
#include "exprs/expr_context.h"
#include "exprs/expr_executor.h"
#include "runtime/runtime_state.h"
#include "testutil/column_test_helper.h"
#include "testutil/type_test_helper.h"
#include "types/logical_type.h"
#include "types/type_descriptor.h"

namespace starrocks {

template <typename T>
class FloatingPointSorterComparatorTest : public testing::Test {};

using FloatingPointSorterTypes = testing::Types<float, double>;
TYPED_TEST_SUITE(FloatingPointSorterComparatorTest, FloatingPointSorterTypes);

TYPED_TEST(FloatingPointSorterComparatorTest, CompareNaN) {
    using T = TypeParam;
    const T inf = std::numeric_limits<T>::infinity();
    const T nan = std::numeric_limits<T>::quiet_NaN();
    const std::vector<T> nans = {nan, -nan, static_cast<T>(std::nan("1"))};
    const std::vector<T> numbers = {-inf, T{-2}, -T{0}, T{0}, T{2}, inf};

    for (T lhs : nans) {
        for (T rhs : nans) {
            EXPECT_EQ(0, SorterComparator<T>::compare(lhs, rhs));
        }
        for (T rhs : numbers) {
            EXPECT_EQ(1, SorterComparator<T>::compare(lhs, rhs));
            EXPECT_EQ(-1, SorterComparator<T>::compare(rhs, lhs));
        }
    }

    for (size_t i = 0; i < numbers.size(); ++i) {
        for (size_t j = 0; j < numbers.size(); ++j) {
            const int expected = (i == j || (i >= 2 && i <= 3 && j >= 2 && j <= 3)) ? 0 : (i < j ? -1 : 1);
            EXPECT_EQ(expected, SorterComparator<T>::compare(numbers[i], numbers[j]));
        }
    }
}

TYPED_TEST(FloatingPointSorterComparatorTest, SortNaN) {
    using T = TypeParam;
    const T inf = std::numeric_limits<T>::infinity();
    const T nan = std::numeric_limits<T>::quiet_NaN();
    const std::vector<T> input = {nan, T{0}, inf, -nan, T{-2}, -inf, T{2}, -T{0}, static_cast<T>(std::nan("1"))};
    const std::vector<T> ascending = {-inf, T{-2}, -T{0}, T{0}, T{2}, inf, nan, nan, nan};

    for (bool is_asc : {true, false}) {
        SCOPED_TRACE(is_asc ? "ascending" : "descending");
        auto values = input;
        ::pdqsort(values.begin(), values.end(), [is_asc](T lhs, T rhs) {
            const int cmp = SorterComparator<T>::compare(lhs, rhs);
            return is_asc ? cmp < 0 : cmp > 0;
        });

        for (size_t i = 0; i < values.size(); ++i) {
            SCOPED_TRACE(i);
            const T expected = ascending[is_asc ? i : ascending.size() - i - 1];
            if (std::isnan(expected)) {
                EXPECT_TRUE(std::isnan(values[i]));
            } else {
                EXPECT_EQ(expected, values[i]);
            }
        }
    }
}

static MutableColumnPtr build_sorted_column(const TypeDescriptor& type_desc, int32_t start, int32_t count,
                                            int32_t step) {
    DCHECK_EQ(TYPE_INT, type_desc.type);

    MutableColumnPtr column = ColumnHelper::create_column(type_desc, false);
    for (int i = 0; i < count; i++) {
        column->append_datum(Datum(start + step * i));
    }
    return column;
}

static MutableColumns build_random_sorted_columns(const TypeDescriptor& type_desc, int32_t segment_num,
                                                  const std::vector<std::pair<size_t, size_t>>& paddings, int32_t start,
                                                  int32_t total_row_count, int32_t max_step) {
    DCHECK_EQ(TYPE_INT, type_desc.type);
    static std::default_random_engine e(0);
    std::uniform_int_distribution<int32_t> u32(0, max_step);

    const int32_t avg_row_count = total_row_count / segment_num;
    int32_t val = start;
    int32_t cnt = 0;
    MutableColumns columns;
    for (int seg_idx = 0; seg_idx < segment_num; seg_idx++) {
        MutableColumnPtr column = ColumnHelper::create_column(type_desc, false);
        int32_t row_count;
        if (seg_idx == segment_num - 1) {
            row_count = total_row_count - (segment_num - 1) * avg_row_count;
        } else {
            row_count = avg_row_count;
        }
        const size_t row_count_with_padding = row_count + paddings[seg_idx].first + paddings[seg_idx].second;
        for (int i = 0; i < row_count_with_padding; i++) {
            column->append_datum(Datum(val));
            val += u32(e);
        }
        columns.push_back(std::move(column));

        cnt += row_count;
    }
    DCHECK_EQ(total_row_count, cnt);
    return columns;
}

static void clear_exprs(std::vector<ExprContext*>& exprs) {
    for (ExprContext* ctx : exprs) {
        delete ctx;
    }
    exprs.clear();
}

static std::shared_ptr<RuntimeState> create_runtime_state() {
    TUniqueId fragment_id;
    TQueryOptions query_options;
    query_options.batch_size = config::vector_chunk_size;
    TQueryGlobals query_globals;
    auto runtime_state = std::make_shared<RuntimeState>(fragment_id, query_options, query_globals, nullptr);
    runtime_state->init_instance_mem_tracker();
    return runtime_state;
}

using MergeParamType = std::tuple<std::vector<int>, std::vector<std::vector<int32_t>>>;
class MergeTestFixture : public testing::TestWithParam<MergeParamType> {};

TEST_P(MergeTestFixture, merge_sorter_chunks_two_way) {
    auto runtime_state = create_runtime_state();
    TypeDescriptor type_desc = TYPE_INT_DESC;
    std::vector<int> sort_slots = std::get<0>(GetParam());
    std::vector<std::vector<int32_t>> sorting_data = std::get<1>(GetParam());
    int total_columns = sorting_data.size();
    ASSERT_TRUE(total_columns % 2 == 0);
    Columns left_columns;
    Columns right_columns;

    Chunk::SlotHashMap map;
    int left_rows = 0, right_rows = 0;
    int num_columns = sort_slots.empty() ? total_columns / 2 : sort_slots.size();
    if (sort_slots.empty()) {
        sort_slots.resize(num_columns);
        std::iota(sort_slots.begin(), sort_slots.end(), 0);
    }

    for (int i = 0; i < total_columns; i++) {
        MutableColumnPtr col = ColumnHelper::create_column(type_desc, false);
        auto& data = sorting_data[i];
        for (int j : data) {
            col->append_datum(Datum(j));
        }
        if (i < total_columns / 2) {
            left_rows = data.size();
            map[i] = i;
            left_columns.emplace_back(std::move(col));
        } else {
            right_rows = data.size();
            right_columns.emplace_back(std::move(col));
        }
    }
    auto left_chunk = std::make_unique<Chunk>(std::move(left_columns), map);
    auto right_chunk = std::make_unique<Chunk>(std::move(right_columns), map);
    Permutation perm;
    SortDescs sort_desc(std::vector<int>(num_columns, 1), std::vector<int>(num_columns, -1));

    std::vector<std::unique_ptr<ColumnRef>> exprs;
    std::vector<ExprContext*> sort_exprs;
    DeferOp defer([&]() { clear_exprs(sort_exprs); });
    for (int slot_index : sort_slots) {
        auto expr = std::make_unique<ColumnRef>(type_desc, slot_index);
        exprs.emplace_back(std::move(expr));
        sort_exprs.emplace_back(new ExprContext(exprs.back().get()));
    }

    ASSERT_OK(ExprExecutor::prepare(sort_exprs, runtime_state.get()));
    ASSERT_OK(ExprExecutor::open(sort_exprs, runtime_state.get()));

    size_t expected_size = left_rows + right_rows;
    ChunkPtr output;
    SortedRuns output_run;
    std::vector<ChunkUniquePtr> chunks;
    chunks.emplace_back(std::move(left_chunk));
    chunks.emplace_back(std::move(right_chunk));
    ASSERT_OK(merge_sorted_chunks(sort_desc, &sort_exprs, chunks, &output_run));
    output = output_run.assemble();
    ASSERT_EQ(expected_size, output->num_rows());

    std::vector<std::vector<int>> output_data;
    for (int i = 0; i < output->num_rows(); i++) {
        std::vector<int> row;
        for (int slot_index : sort_slots) {
            const Column* output_col = output->get_column_by_index(slot_index).get();
            row.emplace_back(output_col->get(i).get_int32());
        }
        output_data.emplace_back(row);
    }
    auto output_string = [&]() {
        std::string str;
        for (auto& row : output_data) {
            str += fmt::format("({})", fmt::join(row, ","));
            str += ", ";
        }
        return str;
    };
    auto row_less = [&](const std::vector<int>& lhs, const std::vector<int>& rhs) {
        for (int i = 0; i < lhs.size(); i++) {
            if (lhs[i] != rhs[i]) {
                return lhs[i] <= rhs[i];
            }
        }
        return false;
    };

    ASSERT_EQ(expected_size, output->num_rows());
    ASSERT_TRUE(std::is_sorted(output_data.begin(), output_data.end(), row_less)) << "merged data: " << output_string();
}

INSTANTIATE_TEST_SUITE_P(
        MergeTest, MergeTestFixture,
        testing::Values(
                std::make_tuple(std::vector<int>(), std::vector<std::vector<int32_t>>{{1, 2, 3}, {1, 2, 3}}),
                std::make_tuple(std::vector<int>(), std::vector<std::vector<int32_t>>{{1, 2, 3}, {4, 5, 6}}),
                std::make_tuple(std::vector<int>(), std::vector<std::vector<int32_t>>{{4, 5, 6}, {1, 2, 3}}),
                std::make_tuple(std::vector<int>(), std::vector<std::vector<int32_t>>{{}, {1, 2, 3}}),
                std::make_tuple(std::vector<int>(), std::vector<std::vector<int32_t>>{{1, 2, 3}, {}}),
                std::make_tuple(std::vector<int>(), std::vector<std::vector<int32_t>>{{1, 3, 5}, {2, 4}}),
                std::make_tuple(std::vector<int>(), std::vector<std::vector<int32_t>>{{1, 3, 5}, {3, 4, 5}}),
                std::make_tuple(std::vector<int>(), std::vector<std::vector<int32_t>>{{1, 2, 2}, {2, 2, 3}}),
                std::make_tuple(std::vector<int>(), std::vector<std::vector<int32_t>>{{2, 2, 2}, {2, 2, 3}}),

                std::make_tuple(std::vector<int>(), std::vector<std::vector<int32_t>>{{1, 1, 1, 2, 2, 3, 4, 5, 6},
                                                                                      {1, 2, 2, 2, 3, 3, 6, 7, 8},
                                                                                      {1, 2, 2, 2, 3, 3, 6, 7, 8},
                                                                                      {2, 3, 4, 4, 4, 8, 9, 7, 11}}),

                std::make_tuple(std::vector<int>{0}, std::vector<std::vector<int32_t>>{{1, 1, 1, 2, 2, 3, 4, 5, 6},
                                                                                       {1, 2, 2, 2, 3, 3, 6, 7, 8},
                                                                                       {1, 2, 2, 2, 3, 3, 6, 7, 8},
                                                                                       {2, 3, 4, 4, 4, 7, 8, 9, 11}}),

                std::make_tuple(std::vector<int>{1}, std::vector<std::vector<int32_t>>{{9, 8, 7, 6, 2, 3, 4, 5, 6},
                                                                                       {1, 2, 2, 2, 3, 3, 6, 7, 8},
                                                                                       {10, 20, 9, 7, 3, 3, 6, 7, 8},
                                                                                       {2, 3, 4, 4, 4, 7, 8, 9, 11}})

                        ));

TEST(SortingTest, materialize_by_permutation_binary) {
    auto input1 = BinaryColumn::create();
    auto input2 = BinaryColumn::create();
    down_cast<BinaryColumn*>(input1.get())->append_string("star");
    down_cast<BinaryColumn*>(input2.get())->append_string("rock");

    auto merged = BinaryColumn::create();
    Permutation perm{{0, 0}, {1, 0}};
    materialize_column_by_permutation(merged.get(), {input1, input2}, perm);
    ASSERT_EQ("['star', 'rock']", merged->debug_string());
}

TEST(SortingTest, materialize_by_permutation_int) {
    auto input1 = ColumnTestHelper::build_column<int32_t>({1024});
    auto input2 = ColumnTestHelper::build_column<int32_t>({2048});

    {
        auto merged = Int32Column::create();
        Permutation perm{{0, 0}, {1, 0}};
        materialize_column_by_permutation(merged.get(), {input1, input2}, perm);
        ASSERT_EQ("[1024, 2048]", merged->debug_string());
    }
    // Empty permutation
    {
        auto merged = Int32Column::create();
        Permutation perm{};
        materialize_column_by_permutation(merged.get(), {input1, input2}, perm);
        ASSERT_EQ(0, merged->size());
    }
}

TEST(SortingTest, materialize_by_permutation_decimalv3) {
    using ColumnType = DecimalV3Column<int32_t>;
    auto input1 = ColumnType::create();
    auto input2 = ColumnType::create();
    input1->append(1024);
    input1->append(1337);
    input2->append(2048);
    input2->append(2456);

    {
        auto merged = input1->clone_empty();
        Permutation perm{{0, 1}, {1, 1}, {1, 0}, {0, 0}};
        materialize_column_by_permutation(merged.get(), {input1, input2}, perm);
        ASSERT_EQ("[1337, 2456, 2048, 1024]", merged->debug_string());
    }
    // Empty permutation
    {
        auto merged = input1->clone_empty();
        Permutation perm{};
        materialize_column_by_permutation(merged.get(), {input1, input2}, perm);
        ASSERT_EQ(0, merged->size());
    }
}

TEST(SortingTest, materialize_by_permutation_array) {
    auto int_data_col = Int32Column::create();
    std::vector<int32_t> nums{1, 2, -99, 3, 4, 5, 6};
    int_data_col->append_numbers(nums.data(), sizeof(int32_t) * nums.size());
    auto int_null_col = UInt8Column::create();
    std::vector<uint8_t> nulls{0, 0, 1, 0, 0, 0, 0};
    int_null_col->append_numbers(nulls.data(), sizeof(uint8_t) * nulls.size());
    auto int_col = NullableColumn::create(std::move(int_data_col), std::move(int_null_col));

    auto offsets_col = UInt32Column::create();
    std::vector<uint32_t> offsets{0, 1, 1, 1, 4, 6, 7};
    offsets_col->append_numbers(offsets.data(), sizeof(uint32_t) * offsets.size());
    auto array_data_col = ArrayColumn::create(std::move(int_col), std::move(offsets_col));

    auto materialized = array_data_col->clone_empty();
    SmallPermutation perm{{0}, {2}, {4}, {1}, {3}, {5}};
    materialize_column_by_permutation_single(materialized.get(), array_data_col, perm);

    auto array_cmp = [](const std::vector<std::optional<int32_t>>& cmp_vec, const DatumArray& arr) {
        ASSERT_EQ(cmp_vec.size(), arr.size());
        for (size_t i = 0; i < arr.size(); ++i) {
            if (!cmp_vec.at(i).has_value()) {
                ASSERT_TRUE(arr.at(i).is_null());
                continue;
            }
            ASSERT_EQ(cmp_vec.at(i), arr.at(i).get_int32());
        }
    };

    ASSERT_EQ(6, materialized->size());
    array_cmp({1}, materialized->get(0).get_array());
    array_cmp({}, materialized->get(1).get_array());
    array_cmp({4, 5}, materialized->get(2).get_array());
    array_cmp({}, materialized->get(3).get_array());
    array_cmp({2, std::nullopt, 3}, materialized->get(4).get_array());
    array_cmp({6}, materialized->get(5).get_array());
}

TEST(SortingTest, materialize_by_permutation_struct) {
    std::vector<std::string> field_name{"id", "name"};
    auto id = NullableColumn::create(UInt64Column::create(), NullColumn::create());
    auto name = NullableColumn::create(BinaryColumn::create(), NullColumn::create());
    auto column = StructColumn::create(ColumnHelper::to_mutable_columns({std::move(id), std::move(name)}), field_name);

    ASSERT_TRUE(column->is_struct());
    ASSERT_FALSE(column->is_nullable());
    ASSERT_EQ(0, column->size());

    DatumStruct struct1{uint64_t(1), Slice("smith")};
    DatumStruct struct2{uint64_t(2), Slice("cruise")};
    DatumStruct struct3{uint64_t(3), Slice("hello")};
    column->as_mutable_ptr()->append_datum(struct1);
    column->as_mutable_ptr()->append_datum(struct2);
    column->as_mutable_ptr()->append_datum(struct3);

    auto materialized = column->clone_empty();
    SmallPermutation perm{{2}, {0}, {1}};
    materialize_column_by_permutation_single(materialized.get(), column, perm);
    ASSERT_EQ(3, materialized->size());
    ASSERT_EQ("{id:3,name:'hello'}", materialized->debug_item(0));
    ASSERT_EQ("{id:1,name:'smith'}", materialized->debug_item(1));
    ASSERT_EQ("{id:2,name:'cruise'}", materialized->debug_item(2));
}

TEST(SortingTest, materialize_by_permutation_json) {
    // clang-format off
    std::vector<JsonValue> jsons = {
    JsonValue::parse(R"( {"k1": 1, "k2": 2} )").value(),
    JsonValue::parse(R"( {"k1": 2, "k2": 4} )").value(),
    JsonValue::parse(R"( {"k1": 3, "k2": 6} )").value()
    };
    // clang-format on

    auto json_column = JsonColumn::create();
    for (auto& json : jsons) {
        json_column->append_datum(&json);
    }
    auto materialized = json_column->clone_empty();
    SmallPermutation perm{{1}, {2}, {0}};
    materialize_column_by_permutation_single(materialized.get(), json_column, perm);
    ASSERT_EQ(3, materialized->size());
    ASSERT_EQ(jsons.at(1), *materialized->get(0).get_json());
    ASSERT_EQ(jsons.at(2), *materialized->get(1).get_json());
    ASSERT_EQ(jsons.at(0), *materialized->get(2).get_json());
}

TEST(SortingTest, steal_chunk) {
    ColumnPtr col1 = build_sorted_column(TYPE_INT_DESC, 0, 100, 1);
    ColumnPtr col2 = build_sorted_column(TYPE_INT_DESC, 0, 100, 1);
    Chunk::SlotHashMap slot_map{{0, 0}, {1, 1}};
    ChunkPtr chunk = std::make_shared<Chunk>(Columns{std::move(col1), std::move(col2)}, slot_map);

    for (size_t chunk_size : std::vector<size_t>{1, 3, 4, 5, 7, 33, 101, 205}) {
        SortedRun run(chunk, chunk->columns());
        ChunkPtr sum = chunk->clone_empty();
        while (!run.empty()) {
            ChunkPtr stealed = run.steal_chunk(chunk_size);
            sum->append(*stealed);
        }
        ASSERT_EQ(chunk->num_rows(), sum->num_rows());
        ASSERT_EQ(chunk->num_columns(), sum->num_columns());
        ASSERT_TRUE(run.empty());
        ASSERT_TRUE(run.chunk == nullptr);
    }
}

TEST(SortingTest, sorted_runs) {
    ColumnPtr col1 = build_sorted_column(TYPE_INT_DESC, 0, 100, 1);
    ColumnPtr col2 = build_sorted_column(TYPE_INT_DESC, 0, 100, 1);
    Chunk::SlotHashMap slot_map{{0, 0}, {1, 1}};
    ChunkPtr chunk = std::make_shared<Chunk>(Columns{std::move(col1), std::move(col2)}, slot_map);

    SortedRuns runs;
    runs.chunks.emplace_back(chunk, chunk->columns());
    runs.chunks.emplace_back(chunk, chunk->columns());

    ASSERT_EQ(2, runs.num_chunks());
    ASSERT_EQ(200, runs.num_rows());

    runs.resize(199);
    ASSERT_EQ(199, runs.num_rows());

    runs.resize(99);
    ASSERT_EQ(99, runs.num_rows());
    ASSERT_EQ(1, runs.num_chunks());

    ChunkPtr slice = runs.assemble();
    ASSERT_EQ(99, slice->num_rows());
}

TEST(SortingTest, merge_sorted_chunks) {
    auto runtime_state = create_runtime_state();
    std::vector<ChunkUniquePtr> input_chunks;
    Chunk::SlotHashMap slot_map{{0, 0}};

    std::vector<std::vector<int>> input_runs = {{-2074, -1691, -1400, -969, -767, -725},
                                                {-680, -571, -568},
                                                {-2118, -2065, -1328, -1103, -1099, -1093},
                                                {-950, -807, -604}};
    for (auto& input_numbers : input_runs) {
        MutableColumnPtr column = ColumnHelper::create_column(TYPE_INT_DESC, false);
        for (int x : input_numbers) {
            column->append_datum(Datum((int32_t)x));
        }
        auto chunk = std::make_unique<Chunk>(Columns{std::move(column)}, slot_map);
        input_chunks.emplace_back(std::move(chunk));
    }

    std::vector<std::unique_ptr<ColumnRef>> exprs;
    std::vector<ExprContext*> sort_exprs;
    exprs.emplace_back(std::make_unique<ColumnRef>(TYPE_INT_DESC, 0));
    sort_exprs.emplace_back(new ExprContext(exprs.back().get()));
    ASSERT_OK(ExprExecutor::prepare(sort_exprs, runtime_state.get()));
    ASSERT_OK(ExprExecutor::open(sort_exprs, runtime_state.get()));

    DeferOp defer([&]() { clear_exprs(sort_exprs); });

    SortDescs sort_desc(std::vector<int>{1}, std::vector<int>{-1});
    SortedRuns output;
    ASSERT_OK(merge_sorted_chunks(sort_desc, &sort_exprs, input_chunks, &output));
    ASSERT_TRUE(output.is_sorted(sort_desc));
}

// Regression test for https://github.com/StarRocks/starrocks/issues/77374
//
// Sorting a run and merging several sorted runs must agree on where a NULL nested in an ARRAY goes, otherwise
// a full sort that buffers its input into several runs returns a wrongly ordered result.
class ArrayNestedNullSortTest : public testing::Test {
protected:
    // The rows of issue #77374, `id` in column 0 and `arr` in column 1
    static constexpr int kNumRows = 8;

    static ChunkUniquePtr build_chunk(int32_t first_id, size_t num_rows) {
        static const std::vector<std::vector<std::optional<int32_t>>> arrays = {
                {std::nullopt}, {5}, {4}, {3}, {std::nullopt, 2}, {7}, {std::nullopt, 9}, {8}};

        auto id_column = Int32Column::create();
        auto elements = NullableColumn::create(Int32Column::create(), NullColumn::create());
        auto offsets = UInt32Column::create();
        offsets->append(0);
        uint32_t offset = 0;
        for (size_t i = 0; i < num_rows; i++) {
            int32_t id = first_id + static_cast<int32_t>(i);
            id_column->append_datum(Datum(id));
            for (const auto& element : arrays[id - 1]) {
                if (element.has_value()) {
                    elements->append_datum(Datum(element.value()));
                } else {
                    elements->append_nulls(1);
                }
                offset++;
            }
            offsets->append(offset);
        }
        auto array_column = ArrayColumn::create(std::move(elements), std::move(offsets));

        Chunk::SlotHashMap slot_map{{0, 0}, {1, 1}};
        return std::make_unique<Chunk>(Columns{std::move(id_column), std::move(array_column)}, slot_map);
    }

    // Sort a single chunk by its array column, and return the ids in the sorted order
    static std::vector<int32_t> sort_chunk(const SortDescs& sort_desc, ChunkUniquePtr* chunk) {
        std::atomic<bool> cancel{false};
        Columns key_columns{(*chunk)->get_column_by_index(1)};
        auto perm = create_small_permutation((*chunk)->num_rows());
        CHECK_OK(sort_and_tie_columns(cancel, key_columns, sort_desc, perm));

        ChunkUniquePtr sorted = (*chunk)->clone_empty_with_slot();
        ChunkPtr input = std::move(*chunk);
        materialize_by_permutation_single(sorted.get(), input, perm);
        std::vector<int32_t> ids = collect_ids(*sorted);
        *chunk = std::move(sorted);
        return ids;
    }

    static std::vector<int32_t> collect_ids(const Chunk& chunk) {
        std::vector<int32_t> ids;
        const auto& id_column = chunk.get_column_by_index(0);
        for (size_t i = 0; i < chunk.num_rows(); i++) {
            ids.push_back(id_column->get(i).get_int32());
        }
        return ids;
    }

    void check(const SortDescs& sort_desc, const std::vector<int32_t>& expected) {
        auto runtime_state = create_runtime_state();
        std::vector<std::unique_ptr<ColumnRef>> exprs;
        std::vector<ExprContext*> sort_exprs;
        exprs.emplace_back(std::make_unique<ColumnRef>(TYPE_ARRAY_INT_DESC, 1));
        sort_exprs.emplace_back(new ExprContext(exprs.back().get()));
        ASSERT_OK(ExprExecutor::prepare(sort_exprs, runtime_state.get()));
        ASSERT_OK(ExprExecutor::open(sort_exprs, runtime_state.get()));
        DeferOp defer([&]() { clear_exprs(sort_exprs); });

        // 1. A single sorted run: the order of a run must satisfy the comparator used by the merge phase
        auto single_run = build_chunk(1, kNumRows);
        ASSERT_EQ(expected, sort_chunk(sort_desc, &single_run));
        ChunkPtr single_chunk = std::move(single_run);
        ASSERT_TRUE(SortedRun(single_chunk, Columns{single_chunk->get_column_by_index(1)}).is_sorted(sort_desc));

        // 2. Several sorted runs merged together must produce the very same order
        std::vector<ChunkUniquePtr> input_chunks;
        for (int32_t first_id = 1; first_id <= kNumRows; first_id += 2) {
            auto chunk = build_chunk(first_id, 2);
            sort_chunk(sort_desc, &chunk);
            input_chunks.emplace_back(std::move(chunk));
        }
        SortedRuns output;
        ASSERT_OK(merge_sorted_chunks(sort_desc, &sort_exprs, input_chunks, &output));
        ASSERT_TRUE(output.is_sorted(sort_desc));
        ASSERT_EQ(expected, collect_ids(*output.assemble()));
    }
};

TEST_F(ArrayNestedNullSortTest, asc_null_first) {
    check(SortDescs(std::vector<int>{1}, std::vector<int>{-1}), {1, 5, 7, 4, 3, 2, 6, 8});
}

TEST_F(ArrayNestedNullSortTest, desc_null_last) {
    // The reverse of the ascending order: a NULL element is the smallest, so it is the last one
    check(SortDescs(std::vector<int>{-1}, std::vector<int>{-1}), {8, 6, 2, 3, 4, 7, 5, 1});
}

TEST_F(ArrayNestedNullSortTest, desc_null_first) {
    check(SortDescs(std::vector<int>{-1}, std::vector<int>{1}), {7, 5, 1, 8, 6, 2, 3, 4});
}

TEST_F(ArrayNestedNullSortTest, asc_null_last) {
    check(SortDescs(std::vector<int>{1}, std::vector<int>{1}), {4, 3, 2, 6, 8, 1, 5, 7});
}

TEST(SortingTest, merge_sorted_stream) {
    auto runtime_state = create_runtime_state();
    constexpr int num_columns = 3;
    constexpr int num_runs = 4;
    constexpr int num_chunks_per_run = 4;
    std::vector<std::unique_ptr<ColumnRef>> exprs;
    std::vector<ExprContext*> sort_exprs;
    Chunk::SlotHashMap map;
    TypeDescriptor type_desc = TYPE_INT_DESC;
    SortDescs sort_desc(std::vector<int>{1, 1, 1}, std::vector<int>{-1, -1, -1});

    for (int i = 0; i < num_columns; i++) {
        auto expr = std::make_unique<ColumnRef>(type_desc, i);
        exprs.emplace_back(std::move(expr));
        sort_exprs.emplace_back(new ExprContext(exprs.back().get()));
        map[i] = i;
    }
    ASSERT_OK(ExprExecutor::prepare(sort_exprs, runtime_state.get()));
    ASSERT_OK(ExprExecutor::open(sort_exprs, runtime_state.get()));
    DeferOp defer([&]() { clear_exprs(sort_exprs); });

    std::vector<ChunkProvider> chunk_providers;
    std::vector<int> chunk_probe_index(num_runs, 0);
    std::vector<int> chunk_run_max(num_runs, 0);
    for (int run = 0; run < num_runs; run++) {
        ChunkProvider chunk_probe_supplier = [&, run](ChunkUniquePtr* output, bool* eos) -> bool {
            if (chunk_probe_index[run]++ > num_chunks_per_run) {
                *output = nullptr;
                *eos = true;
                return false;
            } else if (output && eos) {
                Columns columns;
                for (int col_idx = 0; col_idx < num_columns; col_idx++) {
                    auto column = build_sorted_column(type_desc, col_idx * 10 * chunk_probe_index[run], 10, col_idx);
                    columns.push_back(std::move(column));
                }
                *output = std::make_unique<Chunk>(std::move(columns), map);
            }
            return true;
        };
        chunk_providers.emplace_back(chunk_probe_supplier);
    }

    std::vector<std::unique_ptr<SimpleChunkSortCursor>> input_cursors;
    for (int run = 0; run < num_runs; run++) {
        input_cursors.emplace_back(std::make_unique<SimpleChunkSortCursor>(chunk_providers[run], &sort_exprs));
    }

    std::vector<ChunkUniquePtr> output_chunks;
    ASSERT_OK(merge_sorted_cursor_cascade(sort_desc, std::move(input_cursors), [&](ChunkUniquePtr chunk) {
        output_chunks.emplace_back(std::move(chunk));
        return Status::OK();
    }));

    for (auto& chunk : output_chunks) {
        for (int i = 0; i < chunk->num_rows(); i++) {
            fmt::print("row: {}\n", chunk->debug_row(i));
            if (i > 0) {
                int x = compare_chunk_row(sort_desc, chunk->columns(), chunk->columns(), i - 1, i);
                ASSERT_LE(x, 0);
            }
        }
    }
}

static void test_merge_path(const size_t num_cols, const size_t left_start, const size_t left_num_rows,
                            const size_t right_start, const size_t right_num_rows, const size_t dest_num_rows,
                            const size_t processor_num, bool& success) {
    ASSERT_LE(dest_num_rows, (left_num_rows - left_start) + (right_num_rows - right_start));
    auto runtime_state = create_runtime_state();
    TypeDescriptor type_desc = TYPE_INT_DESC;
    std::vector<bool> orders(num_cols, true);
    std::vector<bool> null_firsts(num_cols, false);
    SortDescs sort_descs(std::move(orders), std::move(null_firsts));
    std::vector<ExprContext*> sort_exprs;
    std::vector<std::unique_ptr<ColumnRef>> exprs;
    Chunk::SlotHashMap map;

    for (int i = 0; i < num_cols; i++) {
        auto expr = std::make_unique<ColumnRef>(type_desc, i);
        exprs.emplace_back(std::move(expr));
        sort_exprs.emplace_back(new ExprContext(exprs.back().get()));
        map[i] = i;
    }
    ASSERT_OK(ExprExecutor::prepare(sort_exprs, runtime_state.get()));
    ASSERT_OK(ExprExecutor::open(sort_exprs, runtime_state.get()));
    DeferOp defer([&]() { clear_exprs(sort_exprs); });

    static std::default_random_engine e(0);
    static std::uniform_int_distribution<int32_t> u_segment(1, 4);
    static std::uniform_int_distribution<size_t> u_run_extra(0, 4);
    SortedRuns left_runs;
    size_t left_segment_num = u_segment(e);
    if (left_segment_num > left_num_rows) {
        left_segment_num = 1;
    }
    std::vector<MutableColumns> left_segment_columns(left_segment_num);
    // make SortedRun::range be the subpart of the whole chunk, like:
    // (left_pad, start_index, ...., end_index, right_pad)
    std::vector<std::pair<size_t, size_t>> left_segment_paddings;
    for (int i = 0; i < left_segment_num; i++) {
        left_segment_paddings.emplace_back(u_run_extra(e), u_run_extra(e));
    }
    for (size_t col = 0; col < num_cols; col++) {
        auto columns =
                build_random_sorted_columns(type_desc, left_segment_num, left_segment_paddings, 0, left_num_rows, 256);
        for (size_t seg = 0; seg < left_segment_num; seg++) {
            left_segment_columns[seg].push_back(std::move(columns[seg]));
        }
    }
    size_t left_cnt = 0;
    for (size_t seg = 0; seg < left_segment_num; seg++) {
        auto left_chunk = std::make_shared<Chunk>(ColumnHelper::to_columns(std::move(left_segment_columns[seg])), map);
        size_t start_index = left_segment_paddings[seg].first;
        size_t end_index = left_chunk->num_rows() - left_segment_paddings[seg].second;
        SortedRun left_run(std::move(left_chunk), &sort_exprs);
        left_run.set_range(start_index, end_index);
        left_cnt += left_run.num_rows();
        left_runs.chunks.emplace_back(std::move(left_run));
    }
    ASSERT_EQ(left_num_rows, left_cnt);

    SortedRuns right_runs;
    size_t right_segment_num = u_segment(e);
    if (right_segment_num > right_num_rows) {
        right_segment_num = 1;
    }
    std::vector<MutableColumns> right_segment_columns(right_segment_num);
    // make SortedRun::range be the subpart of the whole chunk, like:
    // (left_pad, start_index, ...., end_index, right_pad)
    std::vector<std::pair<size_t, size_t>> right_segment_paddings;
    for (int i = 0; i < right_segment_num; i++) {
        right_segment_paddings.emplace_back(u_run_extra(e), u_run_extra(e));
    }
    for (size_t col = 0; col < num_cols; col++) {
        auto columns = build_random_sorted_columns(type_desc, right_segment_num, right_segment_paddings, 0,
                                                   right_num_rows, 256);
        for (size_t seg = 0; seg < right_segment_num; seg++) {
            right_segment_columns[seg].push_back(std::move(columns[seg]));
        }
    }
    size_t right_cnt = 0;
    for (size_t seg = 0; seg < right_segment_num; seg++) {
        auto right_chunk =
                std::make_shared<Chunk>(ColumnHelper::to_columns(std::move(right_segment_columns[seg])), map);
        size_t start_index = right_segment_paddings[seg].first;
        size_t end_index = right_chunk->num_rows() - right_segment_paddings[seg].second;
        SortedRun right_run(std::move(right_chunk), &sort_exprs);
        right_run.set_range(start_index, end_index);
        right_cnt += right_run.num_rows();
        right_runs.chunks.emplace_back(std::move(right_run));
    }
    ASSERT_EQ(right_num_rows, right_cnt);

    MutableColumns dest_columns;
    for (size_t col = 0; col < num_cols; col++) {
        auto column = ColumnHelper::create_column(type_desc, false);
        dest_columns.emplace_back(std::move(column));
    }
    auto primitive_dest_chunk = std::make_shared<Chunk>(ColumnHelper::to_columns(std::move(dest_columns)), map);

    ASSERT_LE(left_start, left_num_rows);
    ASSERT_LE(right_start, right_num_rows);
    const size_t left_len = left_num_rows - left_start;
    const size_t right_len = right_num_rows - right_start;

    merge_path::InputSegment left(std::move(left_runs), left_start, left_len);
    merge_path::InputSegment right(std::move(right_runs), right_start, right_len);
    std::vector<merge_path::OutputSegment> dests;
    for (size_t processor_idx = 0; processor_idx < processor_num; processor_idx++) {
        ChunkPtr dest_chunk = primitive_dest_chunk->clone_empty_with_slot();
        Columns dest_orderby;
        std::vector<int32_t> orderby_indexes;
        for (size_t col = 0; col < num_cols; col++) {
            auto column = ColumnHelper::create_column(type_desc, false);
            dest_orderby.emplace_back(std::move(column));
            orderby_indexes.emplace_back(-1);
        }
        SortedRun dest_run(std::move(dest_chunk), std::move(dest_orderby));
        dests.emplace_back(std::move(dest_run), std::move(orderby_indexes), dest_num_rows);
    }

    std::vector<std::thread> threads;
    for (size_t processor_idx = 0; processor_idx < processor_num; processor_idx++) {
        threads.emplace_back([&sort_descs, &left, &right, &dests, processor_idx, processor_num]() {
            merge_path::merge(sort_descs, left, right, dests[processor_idx], processor_idx, processor_num);
        });
    }
    for (size_t processor_idx = 0; processor_idx < processor_num; processor_idx++) {
        threads[processor_idx].join();
    }

    auto gathered_dest_chunk = dests[0].run.chunk;
    auto& gathered_dest_orderby = dests[0].run.orderby;
    for (size_t processor_idx = 1; processor_idx < processor_num; processor_idx++) {
        gathered_dest_chunk->append(*dests[processor_idx].run.chunk);
        for (int col = 0; col < num_cols; col++) {
            gathered_dest_orderby[col]->as_mutable_raw_ptr()->append(*dests[processor_idx].run.orderby[col]);
        }
    }

    ASSERT_EQ(dest_num_rows, gathered_dest_chunk->num_rows());
    for (size_t col = 0; col < num_cols; col++) {
        ASSERT_EQ(dest_num_rows, gathered_dest_orderby[col]->size());
    }

    for (size_t row = 1; row < dest_num_rows; row++) {
        for (size_t col = 0; col < num_cols; col++) {
            auto column = gathered_dest_chunk->get_column_by_index(col);
            auto cmp = column->compare_at(row - 1, row, *column, sort_descs.get_column_desc(col).null_first);
            ASSERT_TRUE(cmp <= 0);
            if (cmp < 0) {
                break;
            }
        }
        for (size_t col = 0; col < num_cols; col++) {
            auto& column = gathered_dest_orderby[col];
            auto cmp = column->compare_at(row - 1, row, *column, sort_descs.get_column_desc(col).null_first);
            ASSERT_TRUE(cmp <= 0);
            if (cmp < 0) {
                break;
            }
        }
    }

    success = true;
}

TEST(MergePathTest, test1) {
    for (size_t num_col = 1; num_col <= 2; num_col++) {
        for (size_t left_num_rows = 0; left_num_rows <= 4096; left_num_rows += 2048) {
            for (size_t right_num_rows = 0; right_num_rows <= 4096; right_num_rows += 2048) {
                for (size_t left_start : std::array<size_t, 2>{0, left_num_rows / 2}) {
                    for (size_t right_start : std::array<size_t, 2>{0, right_num_rows / 2}) {
                        for (int processor_num = 1; processor_num <= 8; processor_num *= 2) {
                            const size_t left_len = left_num_rows - left_start;
                            const size_t right_len = right_num_rows - right_start;
                            const size_t dest_size = left_len + right_len;
                            bool success = false;
                            test_merge_path(num_col, left_start, left_num_rows, right_start, right_num_rows, dest_size,
                                            processor_num, success);
                            ASSERT_TRUE(success);

                            const size_t half_dest_size = dest_size / 2;
                            if (half_dest_size > 0 && half_dest_size < dest_size) {
                                success = false;
                                test_merge_path(num_col, left_start, left_num_rows, right_start, right_num_rows,
                                                half_dest_size, processor_num, success);
                                ASSERT_TRUE(success);
                            }
                        }
                    }
                }
            }
        }
    }
}

// Merges runs of a nullable key with many ties and nulls, and checks every merged row, its payload included, and how
// far each input moved forward, against a row-by-row merge that puts the left row first on ties.
static void test_merge_path_against_stable_merge(bool asc, bool null_first, bool orderby_is_chunk_column,
                                                 size_t left_rows, size_t right_rows, size_t left_start,
                                                 size_t right_start, bool half_dest, size_t processor_num,
                                                 std::default_random_engine& rng) {
    SortDescs sort_descs(std::vector<bool>{asc}, std::vector<bool>{null_first});
    const auto& desc = sort_descs.get_column_desc(0);
    Chunk::SlotHashMap map;
    map[0] = 0;
    map[1] = 1;
    int64_t next_id = 0;

    auto new_chunk_columns = []() {
        MutableColumns columns;
        columns.emplace_back(ColumnHelper::create_column(TYPE_INT_DESC, true));
        columns.emplace_back(ColumnHelper::create_column(TYPE_BIGINT_DESC, false));
        return columns;
    };

    // Splits sorted keys into a few runs, each of them only a range of its chunk.
    auto build_runs = [&](size_t num_rows) {
        auto keys = ColumnHelper::create_column(TYPE_INT_DESC, true);
        std::uniform_int_distribution<int32_t> u_key(0, 9);
        std::uniform_int_distribution<int32_t> u_null(0, 7);
        for (size_t i = 0; i < num_rows; i++) {
            if (u_null(rng) == 0) {
                keys->append_nulls(1);
            } else {
                keys->append_datum(Datum(u_key(rng)));
            }
        }
        std::vector<uint32_t> order(num_rows);
        std::iota(order.begin(), order.end(), 0);
        std::stable_sort(order.begin(), order.end(), [&](uint32_t a, uint32_t b) {
            return keys->compare_at(a, b, *keys, desc.null_first) * desc.sort_order < 0;
        });

        SortedRuns runs;
        std::uniform_int_distribution<size_t> u_runs(1, 4);
        std::uniform_int_distribution<size_t> u_pad(0, 3);
        const size_t num_runs = std::min(u_runs(rng), std::max<size_t>(num_rows, 1));
        size_t pos = 0;
        for (size_t run_idx = 0; run_idx < num_runs; run_idx++) {
            const size_t count = (num_rows - pos) / (num_runs - run_idx);
            const size_t front_pad = u_pad(rng);
            const size_t back_pad = u_pad(rng);
            MutableColumns columns = new_chunk_columns();
            for (size_t i = 0; i < front_pad + count + back_pad; i++) {
                if (i < front_pad || i >= front_pad + count) {
                    columns[0]->append_default();
                    columns[1]->append_datum(Datum(int64_t(-1)));
                } else {
                    columns[0]->append(*keys, order[pos++], 1);
                    columns[1]->append_datum(Datum(next_id++));
                }
            }
            auto chunk = std::make_shared<Chunk>(ColumnHelper::to_columns(std::move(columns)), map);
            Columns orderby;
            orderby.push_back(chunk->get_column_by_index(0));
            SortedRun run(chunk, std::move(orderby));
            run.set_range(front_pad, front_pad + count);
            runs.chunks.push_back(std::move(run));
        }
        return runs;
    };
    auto rows_of = [](const SortedRuns& runs) {
        std::vector<std::pair<const SortedRun*, size_t>> rows;
        for (const auto& run : runs.chunks) {
            for (size_t i = run.start_index(); i < run.end_index(); i++) {
                rows.emplace_back(&run, i);
            }
        }
        return rows;
    };

    SortedRuns left_runs = build_runs(left_rows);
    SortedRuns right_runs = build_runs(right_rows);
    // Moving a deque keeps its elements in place.
    const auto l_rows = rows_of(left_runs);
    const auto r_rows = rows_of(right_runs);
    ASSERT_EQ(left_rows, l_rows.size());
    ASSERT_EQ(right_rows, r_rows.size());

    const size_t total = (left_rows - left_start) + (right_rows - right_start);
    const size_t dest_num_rows = half_dest ? total / 2 : total;

    std::vector<std::pair<const SortedRun*, size_t>> expected;
    size_t l = left_start;
    size_t r = right_start;
    while (expected.size() < dest_num_rows) {
        bool take_left;
        if (l == left_rows) {
            take_left = false;
        } else if (r == right_rows) {
            take_left = true;
        } else {
            take_left =
                    l_rows[l].first->compare_row(sort_descs, *r_rows[r].first, l_rows[l].second, r_rows[r].second) <= 0;
        }
        expected.push_back(take_left ? l_rows[l++] : r_rows[r++]);
    }

    merge_path::InputSegment left(std::move(left_runs), left_start, left_rows - left_start);
    merge_path::InputSegment right(std::move(right_runs), right_start, right_rows - right_start);
    auto dest_template = std::make_shared<Chunk>(ColumnHelper::to_columns(new_chunk_columns()), map);
    std::vector<merge_path::OutputSegment> dests;
    for (size_t processor_idx = 0; processor_idx < processor_num; processor_idx++) {
        Columns dest_orderby;
        dest_orderby.emplace_back(ColumnHelper::create_column(TYPE_INT_DESC, true));
        SortedRun dest_run(dest_template->clone_empty_with_slot(), std::move(dest_orderby));
        std::vector<int32_t> orderby_indexes{orderby_is_chunk_column ? 0 : -1};
        dests.emplace_back(std::move(dest_run), std::move(orderby_indexes), dest_num_rows);
    }
    for (size_t processor_idx = 0; processor_idx < processor_num; processor_idx++) {
        merge_path::merge(sort_descs, left, right, dests[processor_idx], processor_idx, processor_num);
    }

    size_t k = 0;
    for (const auto& dest : dests) {
        const auto& chunk = dest.run.chunk;
        ASSERT_EQ(chunk->num_rows(), dest.run.orderby[0]->size());
        for (size_t row = 0; row < chunk->num_rows(); row++, k++) {
            ASSERT_LT(k, expected.size());
            const auto& [run, idx] = expected[k];
            const auto& expected_key = run->chunk->get_column_by_index(0);
            ASSERT_EQ(0, chunk->get_column_by_index(0)->compare_at(row, idx, *expected_key, 1)) << "row " << k;
            ASSERT_EQ(0, dest.run.orderby[0]->compare_at(row, idx, *expected_key, 1)) << "row " << k;
            ASSERT_EQ(run->chunk->get_column_by_index(1)->get(idx).get_int64(),
                      chunk->get_column_by_index(1)->get(row).get_int64())
                    << "row " << k;
        }
    }
    ASSERT_EQ(dest_num_rows, k);
    if (dest_num_rows > 0) {
        ASSERT_EQ(l - left_start, left.forward);
        ASSERT_EQ(r - right_start, right.forward);
    }
}

TEST(MergePathTest, matches_stable_merge) {
    std::default_random_engine rng(42);
    for (bool asc : {true, false}) {
        for (bool null_first : {true, false}) {
            for (bool orderby_is_chunk_column : {true, false}) {
                for (size_t left_rows : {0, 1, 37, 1000}) {
                    for (size_t right_rows : {0, 5, 1000}) {
                        for (size_t processor_num : {1, 3, 8}) {
                            for (bool half_dest : {false, true}) {
                                SCOPED_TRACE(
                                        fmt::format("asc={} null_first={} chunk_column={} left={} right={} "
                                                    "processors={} half={}",
                                                    asc, null_first, orderby_is_chunk_column, left_rows, right_rows,
                                                    processor_num, half_dest));
                                test_merge_path_against_stable_merge(asc, null_first, orderby_is_chunk_column,
                                                                     left_rows, right_rows, left_rows / 3,
                                                                     right_rows / 4, half_dest, processor_num, rng);
                                if (HasFatalFailure()) {
                                    return;
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

// The comparator of a floating-point sort key takes NaN as zero: rows tied on such a key are merged by the next key.
TEST(SortingTest, merge_treats_nan_as_its_comparator_does) {
    const double nan = std::numeric_limits<double>::quiet_NaN();
    Chunk::SlotHashMap map;
    map[0] = 0;
    map[1] = 1;
    auto make_run = [&map](const std::vector<double>& keys, const std::vector<int32_t>& values) {
        MutableColumns columns;
        columns.emplace_back(ColumnHelper::create_column(TYPE_DOUBLE_DESC, false));
        columns.emplace_back(ColumnHelper::create_column(TYPE_INT_DESC, false));
        for (size_t i = 0; i < keys.size(); i++) {
            columns[0]->append_datum(Datum(keys[i]));
            columns[1]->append_datum(Datum(values[i]));
        }
        auto chunk = std::make_shared<Chunk>(ColumnHelper::to_columns(std::move(columns)), map);
        return SortedRun(chunk, chunk->columns());
    };
    SortDescs sort_descs(std::vector<bool>{true, true}, std::vector<bool>{false, false});
    const SortedRun left = make_run({nan, 0}, {1, 2});
    const SortedRun right = make_run({0, 0}, {0, 3});
    const std::vector<int32_t> expected{0, 1, 2, 3};

    Permutation perm;
    ASSERT_OK(merge_sorted_chunks_two_way(sort_descs, left, right, &perm));
    auto merged = left.chunk->clone_empty();
    materialize_by_permutation(merged.get(), {left.chunk, right.chunk}, perm);
    ASSERT_EQ(expected.size(), merged->num_rows());
    for (size_t i = 0; i < expected.size(); i++) {
        ASSERT_EQ(expected[i], merged->get_column_by_index(1)->get(i).get_int32()) << "row " << i;
    }

    // The same through a parallel merge path.
    for (size_t processor_num : {1, 2, 3}) {
        merge_path::InputSegment left_input(SortedRuns(left), 0, left.num_rows());
        merge_path::InputSegment right_input(SortedRuns(right), 0, right.num_rows());
        std::vector<merge_path::OutputSegment> dests;
        for (size_t processor_idx = 0; processor_idx < processor_num; processor_idx++) {
            SortedRun dest_run(left.chunk->clone_empty(),
                               {left.orderby[0]->clone_empty(), left.orderby[1]->clone_empty()});
            dests.emplace_back(std::move(dest_run), std::vector<int32_t>{0, 1}, expected.size());
        }
        std::vector<int32_t> values;
        for (size_t processor_idx = 0; processor_idx < processor_num; processor_idx++) {
            merge_path::merge(sort_descs, left_input, right_input, dests[processor_idx], processor_idx, processor_num);
            const auto& chunk = dests[processor_idx].run.chunk;
            for (size_t i = 0; i < chunk->num_rows(); i++) {
                values.push_back(chunk->get_column_by_index(1)->get(i).get_int32());
            }
        }
        ASSERT_EQ(expected, values) << "processors " << processor_num;
    }
}

TEST(SortingTest, compare) {
    // any type
    std::vector<TypeDescriptor> type_lists;
    for (auto type : {TYPE_INT, TYPE_JSON, TYPE_VARCHAR}) {
        type_lists.emplace_back(type);
    }
    for (auto type : {TYPE_INT, TYPE_JSON, TYPE_VARCHAR}) {
        TypeDescriptor desc(TYPE_ARRAY);
        desc.children.emplace_back(type);
        type_lists.emplace_back(desc);
    }

    for (size_t i = 0; i < type_lists.size(); ++i) {
        auto column = ColumnHelper::create_column(type_lists[i], false);
        column->append_default();
        auto rhs_col = column->clone();
        Datum rhs_value = rhs_col->get(0);
        CompareVector vector(1);
        EXPECT_EQ(1, compare_column(column, vector, rhs_value, SortDesc(1, 1)));
    }
}

} // namespace starrocks
