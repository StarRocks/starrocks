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

#include "exprs_ext/utility/utility_functions.h"

#include <cctz/civil_time.h>
#include <glog/logging.h>
#include <gtest/gtest.h>

#include <thread>

#include "base/random/random.h"
#include "base/testutil/assert.h"
#include "base/time/time.h"
#include "column/column_builder.h"
#include "column/column_helper.h"
#include "column/column_viewer.h"
#include "common/statusor.h"
#include "exprs/function_context.h"
#include "runtime/runtime_state.h"
#include "testutil/column_test_helper.h"
#include "types/logical_type.h"

namespace starrocks {

class UtilityFunctionsTest : public ::testing::Test {
public:
    void SetUp() override {}
};

TEST_F(UtilityFunctionsTest, versionTest) {
    FunctionContext* ctx = FunctionContext::create_test_context();
    auto ptr = std::unique_ptr<FunctionContext>(ctx);

    // test version
    {
        auto var1_col = ColumnHelper::create_const_column<TYPE_INT>(2, 1);

        Columns columns;
        columns.emplace_back(std::move(var1_col));

        ColumnPtr result = UtilityFunctions::version(ctx, columns).value();

        ASSERT_TRUE(result->is_constant());

        auto v = ColumnHelper::get_const_value<TYPE_VARCHAR>(result);

        ASSERT_EQ("5.1.0", v);
    }
}

TEST_F(UtilityFunctionsTest, sleepTest) {
    FunctionContext* ctx = FunctionContext::create_test_context();
    auto ptr = std::unique_ptr<FunctionContext>(ctx);
    RuntimeState state;
    ptr->set_runtime_state(&state);

    // test sleep
    {
        auto var1_col = ColumnHelper::create_const_column<TYPE_INT>(1, 1);

        Columns columns;
        columns.emplace_back(std::move(var1_col));

        ColumnPtr result = UtilityFunctions::sleep(ctx, columns).value();

        ASSERT_EQ(1, result->size());

        auto v = ColumnHelper::get_const_value<TYPE_BOOLEAN>(result);
        ASSERT_TRUE(v);
    }
}

// enable_sleep_function=false: sleep() returns its usual result without sleeping, even for many rows.
TEST_F(UtilityFunctionsTest, sleepDisabledTest) {
    FunctionContext* ctx = FunctionContext::create_test_context();
    auto ptr = std::unique_ptr<FunctionContext>(ctx);
    TQueryOptions query_options;
    query_options.__set_enable_sleep_function(false);
    RuntimeState state(TUniqueId(), query_options, TQueryGlobals(), nullptr);
    ptr->set_runtime_state(&state);

    const size_t num_rows = 4096;
    ColumnBuilder<TYPE_INT> seconds(num_rows);
    for (size_t i = 0; i < num_rows; ++i) {
        if (i % 2) {
            seconds.append_null();
        } else {
            seconds.append(30);
        }
    }
    Columns columns;
    columns.emplace_back(seconds.build(false));

    const auto start = MonotonicMillis();
    ColumnPtr result = UtilityFunctions::sleep(ctx, columns).value();
    ASSERT_LT(MonotonicMillis() - start, 1000);

    ASSERT_EQ(num_rows, result->size());
    ColumnViewer<TYPE_BOOLEAN> viewer(result);
    for (size_t i = 0; i < num_rows; ++i) {
        ASSERT_EQ(i % 2 == 1, viewer.is_null(i));
        if (i % 2 == 0) {
            ASSERT_TRUE(viewer.value(i));
        }
    }
}

TEST_F(UtilityFunctionsTest, uuidTest) {
    FunctionContext* ctx = FunctionContext::create_test_context();
    auto ptr = std::unique_ptr<FunctionContext>(ctx);

    // test uuid
    {
        int column_size = static_cast<int>(Random(GetCurrentTimeNanos()).Uniform(10) + 1);
        auto var1_col = ColumnHelper::create_const_column<TYPE_INT>(column_size, column_size);

        Columns columns;
        columns.emplace_back(std::move(var1_col));

        ColumnPtr result = UtilityFunctions::uuid(ctx, columns).value();

        ASSERT_FALSE(result->is_constant());

        std::set<int> hyphens_position = {8, 13, 18, 23};
        std::set<std::string> deduplication;
        ColumnViewer<TYPE_VARCHAR> column_viewer(result);

        ASSERT_EQ(column_viewer.size(), column_size);

        for (int column_idx = 0; column_idx < column_viewer.size(); column_idx++) {
            auto& uuid = column_viewer.value(column_idx);
            ASSERT_EQ(36, uuid.get_size());
            deduplication.insert(uuid.to_string());
        }

        ASSERT_EQ(deduplication.size(), column_size);
    }

    {
        int32_t chunk_size = 4096;
        auto var1_col = ColumnHelper::create_const_column<TYPE_INT>(chunk_size, 1);
        Columns columns;
        columns.emplace_back(std::move(var1_col));
        ColumnPtr result = UtilityFunctions::uuid_numeric(ctx, columns).value();
        const Int128Column* col = ColumnHelper::cast_to_raw<TYPE_LARGEINT>(result);
        std::set<int128_t> vals;
        vals.insert(col->get_data().begin(), col->get_data().end());
        ASSERT_EQ(vals.size(), chunk_size);
    }

    {
        Columns columns;
        ColumnPtr result = UtilityFunctions::host_name(ctx, columns).value();
        ColumnViewer<TYPE_VARCHAR> column_viewer(result);
        ASSERT_EQ(column_viewer.size(), 1);
    }
}

TEST_F(UtilityFunctionsTest, uuidV7Test) {
    FunctionContext* ctx = FunctionContext::create_test_context();
    auto ptr = std::unique_ptr<FunctionContext>(ctx);

    // Test uuid_v7 generation
    {
        int column_size = 100;
        auto var1_col = ColumnHelper::create_const_column<TYPE_INT>(column_size, column_size);

        Columns columns;
        columns.emplace_back(std::move(var1_col));

        ColumnPtr result = UtilityFunctions::uuid_v7(ctx, columns).value();

        ASSERT_FALSE(result->is_constant());
        ASSERT_EQ(result->size(), column_size);

        std::set<std::string> deduplication;
        ColumnViewer<TYPE_VARCHAR> column_viewer(result);

        for (int i = 0; i < column_viewer.size(); i++) {
            auto& uuid = column_viewer.value(i);
            // Verify UUID format (8-4-4-4-12 = 36 chars)
            ASSERT_EQ(36, uuid.get_size()) << "UUID v7 should be 36 characters";

            std::string uuid_str = uuid.to_string();

            // Check hyphen positions
            ASSERT_EQ('-', uuid_str[8]);
            ASSERT_EQ('-', uuid_str[13]);
            ASSERT_EQ('-', uuid_str[18]);
            ASSERT_EQ('-', uuid_str[23]);

            // Check version (character at position 14 should be '7')
            ASSERT_EQ('7', uuid_str[14]) << "UUID version should be 7";

            // Check variant (character at position 19 should be '8', '9', 'a', or 'b')
            char variant_char = uuid_str[19];
            ASSERT_TRUE(variant_char == '8' || variant_char == '9' || variant_char == 'a' || variant_char == 'b')
                    << "UUID variant should be RFC 4122 compliant";

            deduplication.insert(uuid_str);
        }

        // Verify all UUIDs are unique
        ASSERT_EQ(deduplication.size(), column_size) << "All UUID v7 should be unique";
    }

    // Test uuid_v7_numeric
    {
        int32_t chunk_size = 1000;
        auto var1_col = ColumnHelper::create_const_column<TYPE_INT>(chunk_size, 1);
        Columns columns;
        columns.emplace_back(std::move(var1_col));

        ColumnPtr result = UtilityFunctions::uuid_v7_numeric(ctx, columns).value();
        const Int128Column* col = ColumnHelper::cast_to_raw<TYPE_LARGEINT>(result);

        // Verify all values are unique
        std::set<int128_t> vals;
        vals.insert(col->get_data().begin(), col->get_data().end());
        ASSERT_EQ(vals.size(), chunk_size) << "All UUID v7 numeric values should be unique";
    }

    // Test time ordering of uuid_v7
    {
        // Generate UUIDs in sequence and verify they are time-ordered
        int num_batches = 5;
        std::vector<std::string> all_uuids;

        for (int batch = 0; batch < num_batches; batch++) {
            auto var1_col = ColumnHelper::create_const_column<TYPE_INT>(10, 10);
            Columns columns;
            columns.emplace_back(std::move(var1_col));

            ColumnPtr result = UtilityFunctions::uuid_v7(ctx, columns).value();
            ColumnViewer<TYPE_VARCHAR> column_viewer(result);

            for (int i = 0; i < column_viewer.size(); i++) {
                all_uuids.push_back(column_viewer.value(i).to_string());
            }

            // Small delay to ensure different timestamps
            std::this_thread::sleep_for(std::chrono::milliseconds(2));
        }

        // Verify UUIDs from later batches have equal or greater timestamp prefixes
        // Compare first 15 characters (timestamp portion before version nibble)
        for (size_t i = 1; i < all_uuids.size(); i += 10) {
            std::string prev_prefix = all_uuids[i - 1].substr(0, 13);
            std::string curr_prefix = all_uuids[i].substr(0, 13);
            ASSERT_LE(prev_prefix, curr_prefix) << "UUID v7 should be time-ordered across batches";
        }
    }
}

TEST_F(UtilityFunctionsTest, encodeSortKeyBasicOrdering) {
    FunctionContext* ctx = FunctionContext::create_test_context();
    auto ptr = std::unique_ptr<FunctionContext>(ctx);

    // Prepare columns of different types
    // int32
    auto c_int = ColumnTestHelper::build_column<int32_t>({1, 2, 10});

    // binary
    auto c_str = ColumnTestHelper::build_column<Slice>({"a", "b", "c"});

    // date
    auto c_date = DateColumn::create();
    c_date->append(DateValue::create(2021, 1, 1));
    c_date->append(DateValue::create(2021, 1, 2));
    c_date->append(DateValue::create(2021, 1, 10));

    // timestamp
    auto c_timestamp = TimestampColumn::create();
    c_timestamp->append(TimestampValue::create(2021, 1, 1, 0, 0, 0, 0));
    c_timestamp->append(TimestampValue::create(2021, 1, 2, 0, 0, 0, 0));
    c_timestamp->append(TimestampValue::create(2021, 1, 10, 0, 0, 0, 0));

    // float32
    auto c_float32 = ColumnTestHelper::build_column<float>({1.0f, 2.0f, 10.0f});

    // float64
    auto c_float64 = ColumnTestHelper::build_column<double>({1.0, 2.0, 10.0});

    Columns cols;
    cols.emplace_back(c_int);
    cols.emplace_back(c_str);
    cols.emplace_back(c_date);
    cols.emplace_back(c_timestamp);
    cols.emplace_back(c_float32);
    cols.emplace_back(c_float64);

    // verify each column
    for (auto& col : cols) {
        ASSIGN_OR_ASSERT_FAIL(ColumnPtr out, UtilityFunctions::encode_sort_key(ctx, {col}));
        auto* bin = ColumnHelper::cast_to_raw<TYPE_VARBINARY>(out);
        ASSERT_EQ(3, bin->size());

        std::vector<Slice> keys = {bin->get_slice(0), bin->get_slice(1), bin->get_slice(2)};
        ASSERT_LT(keys[0].compare(keys[1]), 0) << col->get_name();
        ASSERT_LT(keys[1].compare(keys[2]), 0) << col->get_name();
    }

    // verify all columns
    ASSIGN_OR_ASSERT_FAIL(ColumnPtr out, UtilityFunctions::encode_sort_key(ctx, cols));
    auto* bin = ColumnHelper::cast_to_raw<TYPE_VARBINARY>(out);
    ASSERT_EQ(3, bin->size());

    // Verify lexicographic order aligns with tuple order
    std::vector<Slice> keys = {bin->get_slice(0), bin->get_slice(1), bin->get_slice(2)};
    ASSERT_LT(keys[0].compare(keys[1]), 0);
    ASSERT_LT(keys[1].compare(keys[2]), 0);
}

TEST_F(UtilityFunctionsTest, encodeSortKeyNullHandling) {
    FunctionContext* ctx = FunctionContext::create_test_context();
    auto ptr = std::unique_ptr<FunctionContext>(ctx);

    // Create nullable columns with mixed null and non-null values
    auto c_int = NullableColumn::create(Int32Column::create(), NullColumn::create());
    c_int->append_datum(Datum(int32_t(1))); // non-null
    c_int->append_nulls(1);                 // null
    c_int->append_datum(Datum(int32_t(2))); // non-null
    c_int->append_nulls(1);                 // null

    auto c_str = NullableColumn::create(BinaryColumn::create(), NullColumn::create());
    c_str->append_nulls(1);                 // null
    c_str->append_datum(Datum(Slice("z"))); // non-null
    c_str->append_nulls(1);                 // null
    c_str->append_datum(Datum(Slice("a"))); // non-null

    Columns cols;
    cols.emplace_back(c_int);
    cols.emplace_back(c_str);

    ASSIGN_OR_ASSERT_FAIL(ColumnPtr out, UtilityFunctions::encode_sort_key(ctx, cols));
    auto* bin = ColumnHelper::cast_to_raw<TYPE_VARBINARY>(out);
    ASSERT_EQ(4, bin->size());

    // Get the sort keys for each row
    Slice k0 = bin->get_slice(0); // (1,NULL) - first non-null, second null
    Slice k1 = bin->get_slice(1); // (NULL,"z") - first null, second non-null
    Slice k2 = bin->get_slice(2); // (2,NULL) - first non-null, second null
    Slice k3 = bin->get_slice(3); // (NULL,"a") - first null, second non-null

    // Verify that null values sort before non-null values
    // Row 1 (NULL,"z") should sort before Row 0 (1,NULL) - null in first column takes precedence
    ASSERT_LT(k1.compare(k0), 0) << "NULL should sort before non-NULL in first column";

    // Row 3 (NULL,"a") should sort before Row 2 (2,NULL) - null in first column takes precedence
    ASSERT_LT(k3.compare(k2), 0) << "NULL should sort before non-NULL in first column";

    // Row 3 (NULL,"a") should sort before Row 0 (1,NULL) - null in first column takes precedence
    ASSERT_LT(k3.compare(k0), 0) << "NULL in first column should sort before any non-NULL";

    // Verify that null values only contain null markers and no underlying data encoding
    // This tests the fix where null rows don't process underlying data
    // The first byte should be the null marker (\0 for null, \1 for non-null)
    ASSERT_EQ('\0', k1.data[0]) << "First column null marker should be \\0";
    ASSERT_EQ('\1', k0.data[0]) << "First column non-null marker should be \\1";
    ASSERT_EQ('\0', k3.data[0]) << "First column null marker should be \\0";
    ASSERT_EQ('\1', k2.data[0]) << "First column non-null marker should be \\1";

    // Verify that rows with null in second column also have correct null markers
    // The second column null marker should be at position after first column encoding
    // For row 0: first column is non-null (1), so second column null marker should be after int32 encoding
    // For row 2: first column is non-null (2), so second column null marker should be after int32 encoding
    ASSERT_EQ('\0', k0.data[5])
            << "Second column null marker should be \\0 for row 0"; // After int32 encoding (4 bytes) + null marker (1 byte)
    ASSERT_EQ('\0', k2.data[5]) << "Second column null marker should be \\0 for row 2";

    // Verify that the sort keys are deterministic and consistent
    // Running the same operation should produce identical results
    ASSIGN_OR_ASSERT_FAIL(ColumnPtr out2, UtilityFunctions::encode_sort_key(ctx, cols));
    auto* bin2 = ColumnHelper::cast_to_raw<TYPE_VARBINARY>(out2);
    ASSERT_EQ(4, bin2->size());

    for (size_t i = 0; i < 4; i++) {
        ASSERT_EQ(bin->get_slice(i).to_string(), bin2->get_slice(i).to_string())
                << "Sort keys should be deterministic for row " << i;
    }
}

TEST_F(UtilityFunctionsTest, encodeSortKeyStringEscaping) {
    FunctionContext* ctx = FunctionContext::create_test_context();
    auto ptr = std::unique_ptr<FunctionContext>(ctx);

    auto c1 = BinaryColumn::create();
    auto c2 = BinaryColumn::create();
    c1->append(Slice("a\0b", 3));
    c1->append(Slice("a", 1));
    c2->append(Slice("x", 1));
    c2->append(Slice("\0", 1));

    Columns cols;
    cols.emplace_back(c1);
    cols.emplace_back(c2);

    ASSIGN_OR_ASSERT_FAIL(ColumnPtr out, UtilityFunctions::encode_sort_key(ctx, cols));
    auto* bin = ColumnHelper::cast_to_raw<TYPE_VARBINARY>(out);
    ASSERT_EQ(2, bin->size());
    // Ensure keys are comparable and not identical
    Slice k0 = bin->get_slice(0);
    Slice k1 = bin->get_slice(1);
    ASSERT_NE(k0.to_string(), k1.to_string());
}

TEST_F(UtilityFunctionsTest, encodeSortKeyConstColumn) {
    FunctionContext* ctx = FunctionContext::create_test_context();
    auto ptr = std::unique_ptr<FunctionContext>(ctx);

    // Size > 1: a one-row constant column encodes correctly even with the defect present.
    constexpr int kRows = 4096;

    auto const_case_ids = Int64Column::create();
    auto column_case_ids = Int64Column::create();
    auto column_case_tag = Int64Column::create();
    for (int i = 0; i < kRows; i++) {
        const_case_ids->append(i + 1);
        column_case_ids->append(i + 1);
        column_case_tag->append(7);
    }

    Columns const_case;
    const_case.emplace_back(ColumnHelper::create_const_column<TYPE_BIGINT>(7, kRows));
    const_case.emplace_back(const_case_ids);

    Columns column_case;
    column_case.emplace_back(column_case_tag);
    column_case.emplace_back(column_case_ids);

    ASSIGN_OR_ASSERT_FAIL(ColumnPtr const_out, UtilityFunctions::encode_sort_key(ctx, const_case));
    ASSIGN_OR_ASSERT_FAIL(ColumnPtr column_out, UtilityFunctions::encode_sort_key(ctx, column_case));

    auto* const_bin = ColumnHelper::cast_to_raw<TYPE_VARBINARY>(const_out);
    auto* column_bin = ColumnHelper::cast_to_raw<TYPE_VARBINARY>(column_out);
    ASSERT_EQ(kRows, const_bin->size());
    ASSERT_EQ(kRows, column_bin->size());

    for (int i = 0; i < kRows; i++) {
        ASSERT_EQ(column_bin->get_slice(i).to_string(), const_bin->get_slice(i).to_string()) << "row " << i;
    }
}

TEST_F(UtilityFunctionsTest, encodeSortKeyConstNullColumn) {
    FunctionContext* ctx = FunctionContext::create_test_context();
    auto ptr = std::unique_ptr<FunctionContext>(ctx);

    constexpr int kRows = 4096;

    auto const_case_ids = Int64Column::create();
    auto column_case_ids = Int64Column::create();
    auto column_case_tag = NullableColumn::create(Int64Column::create(), NullColumn::create());
    for (int i = 0; i < kRows; i++) {
        const_case_ids->append(i + 1);
        column_case_ids->append(i + 1);
        column_case_tag->append_nulls(1);
    }

    Columns const_case;
    const_case.emplace_back(ColumnHelper::create_const_null_column(kRows));
    const_case.emplace_back(const_case_ids);

    Columns column_case;
    column_case.emplace_back(column_case_tag);
    column_case.emplace_back(column_case_ids);

    ASSIGN_OR_ASSERT_FAIL(ColumnPtr const_out, UtilityFunctions::encode_sort_key(ctx, const_case));
    ASSIGN_OR_ASSERT_FAIL(ColumnPtr column_out, UtilityFunctions::encode_sort_key(ctx, column_case));

    auto* const_bin = ColumnHelper::cast_to_raw<TYPE_VARBINARY>(const_out);
    auto* column_bin = ColumnHelper::cast_to_raw<TYPE_VARBINARY>(column_out);
    ASSERT_EQ(kRows, const_bin->size());
    ASSERT_EQ(kRows, column_bin->size());

    for (int i = 0; i < kRows; i++) {
        ASSERT_EQ(column_bin->get_slice(i).to_string(), const_bin->get_slice(i).to_string()) << "row " << i;
    }
}

// The message argument can be an only-null const column, e.g. a CASE that is NULL for every row of the chunk
TEST_F(UtilityFunctionsTest, assertTrueOnlyNullMessage) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());

    {
        Columns columns{ColumnHelper::create_const_column<TYPE_BOOLEAN>(true, 3),
                        ColumnHelper::create_const_null_column(3)};
        ASSIGN_OR_ABORT(auto result, UtilityFunctions::assert_true(ctx.get(), columns));
        ASSERT_EQ(3, result->size());
        ASSERT_TRUE(ColumnHelper::get_const_value<TYPE_BOOLEAN>(result));
    }

    {
        auto cond = BooleanColumn::create();
        cond->append(1);
        cond->append(0);
        Columns columns{std::move(cond), ColumnHelper::create_const_null_column(2)};
        try {
            (void)UtilityFunctions::assert_true(ctx.get(), columns);
            FAIL() << "assert_true should fail on a false value";
        } catch (const std::runtime_error& e) {
            ASSERT_STREQ("assert_true failed due to false value", e.what());
        }
    }
}

// A NULL gives NULL, whatever value is stored behind it: -1 is out of the range [10, 100].
TEST_F(UtilityFunctionsTest, barAndEquiwidthBucketNull) {
    std::unique_ptr<FunctionContext> ctx(FunctionContext::create_test_context());

    auto make_columns = [](ColumnPtr size, ColumnPtr min) {
        Columns columns;
        columns.emplace_back(std::move(size));
        columns.emplace_back(std::move(min));
        columns.emplace_back(ColumnHelper::create_const_column<TYPE_BIGINT>(100, 3));
        columns.emplace_back(ColumnHelper::create_const_column<TYPE_BIGINT>(9, 3));
        return columns;
    };
    auto data = Int64Column::create();
    auto nulls = NullColumn::create();
    for (auto [value, is_null] : std::vector<std::pair<int64_t, uint8_t>>{{20, 0}, {-1, 1}, {100, 0}}) {
        data->append(value);
        nulls->append(is_null);
    }
    ColumnPtr size = NullableColumn::create(std::move(data), std::move(nulls));
    ColumnPtr min = ColumnHelper::create_const_column<TYPE_BIGINT>(10, 3);

    ASSIGN_OR_ASSERT_FAIL(ColumnPtr bar, UtilityFunctions::bar(ctx.get(), make_columns(size, min)));
    ASSERT_EQ(3, bar->size());
    ColumnViewer<TYPE_VARCHAR> bar_viewer(bar);
    ASSERT_FALSE(bar_viewer.is_null(0));
    ASSERT_EQ("\u2593", bar_viewer.value(0).to_string());
    ASSERT_TRUE(bar_viewer.is_null(1));
    ASSERT_FALSE(bar_viewer.is_null(2));
    ASSERT_EQ(9 * strlen("\u2593"), bar_viewer.value(2).size);

    ASSIGN_OR_ASSERT_FAIL(ColumnPtr bucket, UtilityFunctions::equiwidth_bucket(ctx.get(), make_columns(size, min)));
    ASSERT_EQ(3, bucket->size());
    ColumnViewer<TYPE_BIGINT> bucket_viewer(bucket);
    ASSERT_FALSE(bucket_viewer.is_null(0));
    ASSERT_EQ(1, bucket_viewer.value(0));
    ASSERT_TRUE(bucket_viewer.is_null(1));
    ASSERT_FALSE(bucket_viewer.is_null(2));
    ASSERT_EQ(9, bucket_viewer.value(2));

    // a NULL column or a NULL bound
    ColumnPtr only_null = ColumnHelper::create_const_null_column(3);
    for (const auto& columns : {make_columns(only_null, min), make_columns(size, only_null)}) {
        ASSIGN_OR_ASSERT_FAIL(bar, UtilityFunctions::bar(ctx.get(), columns));
        ASSERT_TRUE(bar->only_null());
        ASSIGN_OR_ASSERT_FAIL(bucket, UtilityFunctions::equiwidth_bucket(ctx.get(), columns));
        ASSERT_TRUE(bucket->only_null());
    }

    // a value out of the range is still an error
    ColumnPtr small = ColumnHelper::create_const_column<TYPE_BIGINT>(1, 3);
    ASSERT_FALSE(UtilityFunctions::bar(ctx.get(), make_columns(small, min)).ok());
    ASSERT_FALSE(UtilityFunctions::equiwidth_bucket(ctx.get(), make_columns(small, min)).ok());
}

} // namespace starrocks
