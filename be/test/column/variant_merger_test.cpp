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

#include "column/variant_merger.h"

#include <gtest/gtest.h>

#include <limits>

#include "base/testutil/parallel_test.h"
#include "column/array_column.h"
#include "column/binary_column.h"
#include "column/decimalv3_column.h"
#include "column/fixed_length_column.h"
#include "column/nullable_column.h"
#include "column/variant_column.h"
#include "column/variant_converter.h"
#include "column/variant_encoder.h"
#include "gutil/casts.h"
#include "testutil/type_test_helper.h"
#include "types/decimalv2_value.h"
#include "types/timestamp_value.h"

namespace starrocks {

static uint8_t primitive_header(VariantType type) {
    return static_cast<uint8_t>(type) << 2;
}

static void append_primitive_int8_row(BinaryColumn* metadata, BinaryColumn* remain, int8_t value) {
    const std::string metadata_bytes(VariantMetadata::kEmptyMetadata);
    const char payload[2] = {static_cast<char>(primitive_header(VariantType::INT8)), static_cast<char>(value)};
    metadata->append(Slice(metadata_bytes));
    remain->append(Slice(payload, sizeof(payload)));
}

static MutableColumnPtr build_nullable_int64_column(const std::vector<int64_t>& values,
                                                    const std::vector<uint8_t>& is_null) {
    auto data = Int64Column::create();
    auto null = NullColumn::create();
    DCHECK_EQ(values.size(), is_null.size());
    for (size_t i = 0; i < values.size(); ++i) {
        data->append(values[i]);
        null->append(is_null[i]);
    }
    return NullableColumn::create(std::move(data), std::move(null));
}

static MutableColumnPtr build_nullable_varchar_column(const std::vector<std::string>& values,
                                                      const std::vector<uint8_t>& is_null) {
    auto data = BinaryColumn::create();
    auto null = NullColumn::create();
    DCHECK_EQ(values.size(), is_null.size());
    for (size_t i = 0; i < values.size(); ++i) {
        data->append(values[i]);
        null->append(is_null[i]);
    }
    return NullableColumn::create(std::move(data), std::move(null));
}

static MutableColumnPtr build_nullable_root_int64_typed_only_column(const std::vector<int64_t>& values,
                                                                    const std::vector<uint8_t>& is_null) {
    auto data = Int64Column::create();
    auto null = NullColumn::create();
    DCHECK_EQ(values.size(), is_null.size());
    for (size_t i = 0; i < values.size(); ++i) {
        data->append(values[i]);
        null->append(is_null[i]);
    }
    return NullableColumn::create(std::move(data), std::move(null));
}

static MutableColumnPtr build_nullable_decimalv2_column(const std::vector<DecimalV2Value>& values,
                                                        const std::vector<uint8_t>& is_null) {
    auto data = DecimalColumn::create();
    auto null = NullColumn::create();
    DCHECK_EQ(values.size(), is_null.size());
    for (size_t i = 0; i < values.size(); ++i) {
        data->append(values[i]);
        null->append(is_null[i]);
    }
    return NullableColumn::create(std::move(data), std::move(null));
}

static MutableColumnPtr build_nullable_decimal32_column(const std::vector<int32_t>& values,
                                                        const std::vector<uint8_t>& is_null, int precision, int scale) {
    auto data = Decimal32Column::create(precision, scale);
    auto null = NullColumn::create();
    DCHECK_EQ(values.size(), is_null.size());
    for (size_t i = 0; i < values.size(); ++i) {
        data->append(values[i]);
        null->append(is_null[i]);
    }
    return NullableColumn::create(std::move(data), std::move(null));
}

static MutableColumnPtr build_nullable_decimal64_column(const std::vector<int64_t>& values,
                                                        const std::vector<uint8_t>& is_null, int precision, int scale) {
    auto data = Decimal64Column::create(precision, scale);
    auto null = NullColumn::create();
    DCHECK_EQ(values.size(), is_null.size());
    for (size_t i = 0; i < values.size(); ++i) {
        data->append(values[i]);
        null->append(is_null[i]);
    }
    return NullableColumn::create(std::move(data), std::move(null));
}

static MutableColumnPtr build_nullable_array_int64_column(const std::vector<std::vector<int64_t>>& rows,
                                                          const std::vector<uint8_t>& row_is_null) {
    DCHECK_EQ(rows.size(), row_is_null.size());
    auto elem_data = Int64Column::create();
    auto elem_null = NullColumn::create();
    auto offsets = UInt32Column::create();
    offsets->append(0);
    uint32_t offset = 0;
    for (size_t i = 0; i < rows.size(); ++i) {
        if (!row_is_null[i]) {
            for (int64_t v : rows[i]) {
                elem_data->append(v);
                elem_null->append(0);
                ++offset;
            }
        }
        offsets->append(offset);
    }
    auto row_null = NullColumn::create();
    for (uint8_t v : row_is_null) {
        row_null->append(v);
    }
    auto elements = NullableColumn::create(std::move(elem_data), std::move(elem_null));
    auto array = ArrayColumn::create(std::move(elements), std::move(offsets));
    return NullableColumn::create(std::move(array), std::move(row_null));
}

static MutableColumnPtr build_nullable_array_double_column(const std::vector<std::vector<double>>& rows,
                                                           const std::vector<uint8_t>& row_is_null) {
    DCHECK_EQ(rows.size(), row_is_null.size());
    auto elem_data = DoubleColumn::create();
    auto elem_null = NullColumn::create();
    auto offsets = UInt32Column::create();
    offsets->append(0);
    uint32_t offset = 0;
    for (size_t i = 0; i < rows.size(); ++i) {
        if (!row_is_null[i]) {
            for (double v : rows[i]) {
                elem_data->append(v);
                elem_null->append(0);
                ++offset;
            }
        }
        offsets->append(offset);
    }
    auto row_null = NullColumn::create();
    for (uint8_t v : row_is_null) {
        row_null->append(v);
    }
    auto elements = NullableColumn::create(std::move(elem_data), std::move(elem_null));
    auto array = ArrayColumn::create(std::move(elements), std::move(offsets));
    return NullableColumn::create(std::move(array), std::move(row_null));
}

static MutableColumnPtr build_single_path_bigint_shredded_variant(std::string path, int64_t typed_value) {
    auto col = VariantColumn::create();
    auto metadata = BinaryColumn::create();
    auto remain = BinaryColumn::create();
    append_primitive_int8_row(metadata.get(), remain.get(), 1);
    MutableColumns typed;
    typed.emplace_back(build_nullable_int64_column({typed_value}, {0}));
    col->set_shredded_columns({std::move(path)}, {TYPE_BIGINT_DESC}, std::move(typed), std::move(metadata),
                              std::move(remain));
    return col;
}

static void assert_variant_row_json(const VariantColumn* col, size_t row, std::string_view expected_json) {
    VariantRowValue buffer;
    const VariantRowValue* value = col->get_row_value(row, &buffer);
    ASSERT_NE(nullptr, value);
    auto json = value->to_json();
    ASSERT_TRUE(json.ok());
    ASSERT_EQ(expected_json, json.value());
}

static MutableColumnPtr build_nullable_variant_column_from_json(const std::vector<std::string>& json_rows,
                                                                const std::vector<uint8_t>& is_null) {
    DCHECK_EQ(json_rows.size(), is_null.size());
    ColumnBuilder<TYPE_VARIANT> builder(json_rows.size());
    for (size_t i = 0; i < json_rows.size(); ++i) {
        if (is_null[i]) {
            builder.append_null();
            continue;
        }
        auto encoded = VariantEncoder::encode_json_text_to_variant(json_rows[i]);
        DCHECK(encoded.ok()) << encoded.status().to_string();
        builder.append(std::move(encoded).value());
    }
    return builder.build(false);
}

static MutableColumnPtr build_nullable_variant_column_from_timestamp_ntz_micros(const std::vector<int64_t>& values,
                                                                                const std::vector<uint8_t>& is_null) {
    DCHECK_EQ(values.size(), is_null.size());
    auto datetime_data = TimestampColumn::create();
    auto datetime_null = NullColumn::create();
    for (size_t i = 0; i < values.size(); ++i) {
        if (is_null[i]) {
            datetime_data->append_default();
            datetime_null->append(1);
            continue;
        }
        TimestampValue ts;
        ts.from_unix_second(values[i] / USECS_PER_SEC, values[i] % USECS_PER_SEC);
        datetime_data->append(ts);
        datetime_null->append(0);
    }

    auto datetime_col = NullableColumn::create(std::move(datetime_data), std::move(datetime_null));
    ColumnBuilder<TYPE_VARIANT> builder(values.size());
    auto st = VariantEncoder::encode_column(datetime_col, TYPE_DATETIME_DESC, &builder, false);
    DCHECK(st.ok()) << st.to_string();
    if (!st.ok()) {
        return nullptr;
    }
    return builder.build(false);
}

PARALLEL_TEST(VariantColumnMergerTest, choose_common_type_numeric_and_decimal_cases) {
    // A BIGINT does not fit a double exactly, so a BIGINT / DOUBLE path is hoisted to VARIANT.
    auto numeric = VariantColumnMerger::choose_common_type(TYPE_BIGINT_DESC, TYPE_DOUBLE_DESC);
    ASSERT_TRUE(numeric.ok());
    ASSERT_EQ(TypeDescriptor(TYPE_VARIANT), numeric.value());

    auto decimal =
            VariantColumnMerger::choose_common_type(TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL32, 9, 2),
                                                    TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL64, 18, 2));
    ASSERT_TRUE(decimal.ok());
    ASSERT_EQ(TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL64, 18, 2), decimal.value());

    auto array_conflict = VariantColumnMerger::choose_common_type(TYPE_ARRAY_BIGINT_DESC, TYPE_BIGINT_DESC);
    ASSERT_TRUE(array_conflict.ok());
    ASSERT_EQ(TypeDescriptor(TYPE_VARIANT), array_conflict.value());
}

PARALLEL_TEST(VariantColumnMergerTest, cast_variant_typed_column_to_bigint_preserves_query_cast_semantics) {
    auto src = build_nullable_variant_column_from_json({"1", "\"L2\"", "3", "null"}, {0, 0, 0, 0});
    auto casted = VariantColumnMerger::cast_typed_column(*src, TypeDescriptor(TYPE_VARIANT), TYPE_BIGINT_DESC);
    ASSERT_TRUE(casted.ok()) << casted.status().to_string();

    const auto* nullable = down_cast<const NullableColumn*>(casted.value().get());
    ASSERT_EQ("[1, NULL, 3, NULL]", nullable->debug_string());
}

// A narrowing numeric cast of a shredded typed column (as get_variant_int does on a DOUBLE path) must return NULL
// for a value the target cannot hold, like the same value read from the variant binary and an ordinary CAST.
PARALLEL_TEST(VariantColumnMergerTest, cast_numeric_typed_column_nulls_out_of_range_values) {
    auto bigint_src = build_nullable_int64_column(
            {1, 4294967297LL, std::numeric_limits<int32_t>::min(), -2147483649LL, std::numeric_limits<int32_t>::max()},
            {0, 0, 0, 0, 0});
    auto to_int = VariantColumnMerger::cast_typed_column(*bigint_src, TYPE_BIGINT_DESC, TYPE_INT_DESC);
    ASSERT_TRUE(to_int.ok()) << to_int.status().to_string();
    ASSERT_EQ("[1, NULL, -2147483648, NULL, 2147483647]", to_int.value()->debug_string());

    auto double_data = DoubleColumn::create();
    auto double_null = NullColumn::create();
    for (double v : {3.9, -3.9, 1e20, 9223372036854775808.0, std::numeric_limits<double>::quiet_NaN(),
                     std::numeric_limits<double>::infinity(), 0.0}) {
        double_data->append(v);
        double_null->append(0);
    }
    double_null->get_data().back() = 1;
    auto double_src = NullableColumn::create(std::move(double_data), std::move(double_null));
    auto to_bigint = VariantColumnMerger::cast_typed_column(*double_src, TYPE_DOUBLE_DESC, TYPE_BIGINT_DESC);
    ASSERT_TRUE(to_bigint.ok()) << to_bigint.status().to_string();
    ASSERT_EQ("[3, -3, NULL, NULL, NULL, NULL, NULL]", to_bigint.value()->debug_string());

    // Widening, as merging does, keeps every value.
    auto to_largeint =
            VariantColumnMerger::cast_typed_column(*bigint_src, TYPE_BIGINT_DESC, TypeDescriptor(TYPE_LARGEINT));
    ASSERT_TRUE(to_largeint.ok()) << to_largeint.status().to_string();
    ASSERT_EQ(5, to_largeint.value()->size());
    EXPECT_EQ(static_cast<int128_t>(4294967297LL), to_largeint.value()->get(1).get_int128());
    EXPECT_EQ(static_cast<int128_t>(-2147483649LL), to_largeint.value()->get(3).get_int128());
}

PARALLEL_TEST(VariantColumnMergerTest, cast_const_variant_typed_column_uses_outer_constness) {
    auto data = build_nullable_variant_column_from_json({"1"}, {0});
    auto src = ConstColumn::create(std::move(data), 3);
    auto casted = VariantColumnMerger::cast_typed_column(*src, TypeDescriptor(TYPE_VARIANT), TYPE_BIGINT_DESC);
    ASSERT_TRUE(casted.ok()) << casted.status().to_string();

    const Column* result = casted.value().get();
    ASSERT_EQ("[1, 1, 1]", result->debug_string());
}

PARALLEL_TEST(VariantColumnMergerTest, cast_variant_typed_column_to_varchar_formats_rows) {
    auto src = build_nullable_variant_column_from_json({"\"dept_0\"", "100", "null"}, {0, 0, 0});
    auto casted = VariantColumnMerger::cast_typed_column(*src, TypeDescriptor(TYPE_VARIANT), TYPE_VARCHAR_DESC);
    ASSERT_TRUE(casted.ok()) << casted.status().to_string();

    const auto* nullable = down_cast<const NullableColumn*>(casted.value().get());
    ASSERT_EQ("['dept_0', '100', NULL]", nullable->debug_string());
}

PARALLEL_TEST(VariantColumnMergerTest, cast_variant_typed_column_to_datetime_requires_explicit_timezone_context) {
    auto src = build_nullable_variant_column_from_json({"1711497600"}, {0});
    auto casted = VariantColumnMerger::cast_typed_column(*src, TypeDescriptor(TYPE_VARIANT), TYPE_DATETIME_DESC);
    ASSERT_FALSE(casted.ok());
    ASSERT_TRUE(casted.status().is_not_supported());
}

PARALLEL_TEST(VariantColumnMergerTest, cast_variant_typed_column_to_datetime_with_timezone_context) {
    TimestampValue expected;
    expected.from_unix_second(1711497600L, 0);

    auto src = build_nullable_variant_column_from_timestamp_ntz_micros({1711497600L * USECS_PER_SEC}, {0});
    const auto* variant = down_cast<const VariantColumn*>(ColumnHelper::get_data_column(src.get()));
    ASSERT_NE(nullptr, variant);
    VariantRowValue row_buffer;
    const VariantRowValue* row = variant->get_row_value(0, &row_buffer);
    ASSERT_NE(nullptr, row);
    EXPECT_EQ(VariantType::TIMESTAMP_NTZ, row->as_ref().get_value().type());
    ASSERT_TRUE(row->as_ref().get_value().get_timestamp_micros_ntz().ok());
    EXPECT_EQ(1711497600L * USECS_PER_SEC, row->as_ref().get_value().get_timestamp_micros_ntz().value());

    ColumnBuilder<TYPE_DATETIME> direct_builder(1);
    auto direct_status =
            VariantRowConverter::cast_to<TYPE_DATETIME, true>(row->as_ref(), cctz::utc_time_zone(), direct_builder);
    ASSERT_TRUE(direct_status.ok()) << direct_status.to_string();
    auto direct_column = direct_builder.build(false);
    const auto* direct_data = ColumnHelper::cast_to_raw<TYPE_DATETIME>(direct_column.get());
    ASSERT_NE(nullptr, direct_data);
    EXPECT_EQ(expected, direct_data->get_data()[0]);

    auto casted = VariantColumnMerger::cast_typed_column(*src, TypeDescriptor(TYPE_VARIANT), TYPE_DATETIME_DESC,
                                                         cctz::utc_time_zone());
    ASSERT_TRUE(casted.ok()) << casted.status().to_string();

    const Column* result = casted.value().get();
    ASSERT_EQ(1, result->size());
    EXPECT_FALSE(result->is_null(0));
    const auto* data = ColumnHelper::cast_to_raw<TYPE_DATETIME>(ColumnHelper::get_data_column(result));
    ASSERT_NE(nullptr, data);
    EXPECT_EQ(expected, data->get_data()[0]);
}

PARALLEL_TEST(VariantColumnMergerTest, merge_shredded_schema_union) {
    auto src0 = VariantColumn::create();
    auto src0_metadata = BinaryColumn::create();
    auto src0_remain = BinaryColumn::create();
    append_primitive_int8_row(src0_metadata.get(), src0_remain.get(), 1);
    MutableColumns src0_typed;
    src0_typed.emplace_back(build_nullable_int64_column({10}, {0}));
    src0_typed.emplace_back(build_nullable_int64_column({20}, {0}));
    src0->set_shredded_columns({"a", "b"}, {TYPE_BIGINT_DESC, TYPE_BIGINT_DESC}, std::move(src0_typed),
                               std::move(src0_metadata), std::move(src0_remain));

    auto src1 = VariantColumn::create();
    auto src1_metadata = BinaryColumn::create();
    auto src1_remain = BinaryColumn::create();
    append_primitive_int8_row(src1_metadata.get(), src1_remain.get(), 2);
    MutableColumns src1_typed;
    src1_typed.emplace_back(build_nullable_int64_column({200}, {0}));
    src1_typed.emplace_back(build_nullable_int64_column({300}, {0}));
    src1->set_shredded_columns({"b", "c"}, {TYPE_BIGINT_DESC, TYPE_BIGINT_DESC}, std::move(src1_typed),
                               std::move(src1_metadata), std::move(src1_remain));

    Columns inputs{src0, src1};
    auto merged_status = VariantColumnMerger::merge(inputs);
    ASSERT_TRUE(merged_status.ok()) << merged_status.status().to_string();

    auto* merged = down_cast<VariantColumn*>(merged_status.value().get());
    ASSERT_EQ(2, merged->size());
    ASSERT_EQ((std::vector<std::string>{"b", "c", "a"}), merged->shredded_paths());

    const auto* typed_b = down_cast<const NullableColumn*>(merged->typed_column_by_index(0));
    const auto* typed_c = down_cast<const NullableColumn*>(merged->typed_column_by_index(1));
    const auto* typed_a = down_cast<const NullableColumn*>(merged->typed_column_by_index(2));
    ASSERT_EQ(20, typed_b->get(0).get_int64());
    ASSERT_EQ(200, typed_b->get(1).get_int64());
    ASSERT_TRUE(typed_c->get(0).is_null());
    ASSERT_EQ(300, typed_c->get(1).get_int64());
    ASSERT_EQ(10, typed_a->get(0).get_int64());
    ASSERT_TRUE(typed_a->get(1).is_null());
}

PARALLEL_TEST(VariantColumnMergerTest, merge_shredded_type_conflict_hoist_variant) {
    auto src0 = VariantColumn::create();
    auto src0_metadata = BinaryColumn::create();
    auto src0_remain = BinaryColumn::create();
    append_primitive_int8_row(src0_metadata.get(), src0_remain.get(), 1);
    MutableColumns src0_typed;
    src0_typed.emplace_back(build_nullable_int64_column({10}, {0}));
    src0->set_shredded_columns({"a"}, {TYPE_BIGINT_DESC}, std::move(src0_typed), std::move(src0_metadata),
                               std::move(src0_remain));

    auto src1 = VariantColumn::create();
    auto src1_metadata = BinaryColumn::create();
    auto src1_remain = BinaryColumn::create();
    append_primitive_int8_row(src1_metadata.get(), src1_remain.get(), 2);
    MutableColumns src1_typed;
    src1_typed.emplace_back(build_nullable_varchar_column({"x"}, {0}));
    src1->set_shredded_columns({"a"}, {TYPE_VARCHAR_DESC}, std::move(src1_typed), std::move(src1_metadata),
                               std::move(src1_remain));

    Columns inputs{src0, src1};
    auto merged_status = VariantColumnMerger::merge(inputs);
    ASSERT_TRUE(merged_status.ok()) << merged_status.status().to_string();

    auto* merged = down_cast<VariantColumn*>(merged_status.value().get());
    ASSERT_EQ((std::vector<std::string>{"a"}), merged->shredded_paths());
    ASSERT_EQ((std::vector<TypeDescriptor>{TypeDescriptor(TYPE_VARIANT)}), merged->shredded_types());
    assert_variant_row_json(merged, 0, R"({"a":10})");
    assert_variant_row_json(merged, 1, R"({"a":"x"})");
}

PARALLEL_TEST(VariantColumnMergerTest, merge_shredded_numeric_widen) {
    auto src0 = VariantColumn::create();
    auto src0_metadata = BinaryColumn::create();
    auto src0_remain = BinaryColumn::create();
    append_primitive_int8_row(src0_metadata.get(), src0_remain.get(), 1);
    MutableColumns src0_typed;
    src0_typed.emplace_back(build_nullable_int64_column({10}, {0}));
    src0->set_shredded_columns({"a"}, {TYPE_BIGINT_DESC}, std::move(src0_typed), std::move(src0_metadata),
                               std::move(src0_remain));

    auto src2 = VariantColumn::create();
    auto src2_metadata = BinaryColumn::create();
    auto src2_remain = BinaryColumn::create();
    append_primitive_int8_row(src2_metadata.get(), src2_remain.get(), 3);
    MutableColumns src2_typed;
    auto data = DoubleColumn::create();
    auto null = NullColumn::create();
    data->append(30.5);
    null->append(0);
    src2_typed.emplace_back(NullableColumn::create(std::move(data), std::move(null)));
    src2->set_shredded_columns({"a"}, {TYPE_DOUBLE_DESC}, std::move(src2_typed), std::move(src2_metadata),
                               std::move(src2_remain));

    Columns inputs{src0, src2};
    auto merged_status = VariantColumnMerger::merge(inputs);
    ASSERT_TRUE(merged_status.ok()) << merged_status.status().to_string();

    auto* merged = down_cast<VariantColumn*>(merged_status.value().get());
    ASSERT_EQ((std::vector<std::string>{"a"}), merged->shredded_paths());
    // A BIGINT does not fit a double exactly, so a BIGINT / DOUBLE path is hoisted to VARIANT, which keeps the type
    // of each value.
    ASSERT_EQ((std::vector<TypeDescriptor>{TypeDescriptor(TYPE_VARIANT)}), merged->shredded_types());
    assert_variant_row_json(merged, 0, R"({"a":10})");
    assert_variant_row_json(merged, 1, R"({"a":30.5})");
}

PARALLEL_TEST(VariantColumnMergerTest, merge_shredded_array_conflict_hoist_variant) {
    auto src0 = VariantColumn::create();
    auto src0_metadata = BinaryColumn::create();
    auto src0_remain = BinaryColumn::create();
    append_primitive_int8_row(src0_metadata.get(), src0_remain.get(), 1);
    MutableColumns src0_typed;
    src0_typed.emplace_back(build_nullable_array_int64_column({{10, 20}}, {0}));
    src0->set_shredded_columns({"a"}, {TYPE_ARRAY_BIGINT_DESC}, std::move(src0_typed), std::move(src0_metadata),
                               std::move(src0_remain));

    auto src1 = VariantColumn::create();
    auto src1_metadata = BinaryColumn::create();
    auto src1_remain = BinaryColumn::create();
    append_primitive_int8_row(src1_metadata.get(), src1_remain.get(), 2);
    MutableColumns src1_typed;
    src1_typed.emplace_back(build_nullable_array_double_column({{30.5}}, {0}));
    src1->set_shredded_columns({"a"}, {TYPE_ARRAY_DOUBLE_DESC}, std::move(src1_typed), std::move(src1_metadata),
                               std::move(src1_remain));

    Columns inputs{src0, src1};
    auto merged_status = VariantColumnMerger::merge(inputs);
    ASSERT_TRUE(merged_status.ok()) << merged_status.status().to_string();

    auto* merged = down_cast<VariantColumn*>(merged_status.value().get());
    ASSERT_EQ((std::vector<std::string>{"a"}), merged->shredded_paths());
    ASSERT_EQ((std::vector<TypeDescriptor>{TypeDescriptor(TYPE_VARIANT)}), merged->shredded_types());
    assert_variant_row_json(merged, 0, R"({"a":[10,20]})");
    assert_variant_row_json(merged, 1, R"({"a":[30.5]})");
}

PARALLEL_TEST(VariantColumnMergerTest, merge_shredded_array_nonarray_conflict_hoist_variant) {
    auto src0 = VariantColumn::create();
    auto src0_metadata = BinaryColumn::create();
    auto src0_remain = BinaryColumn::create();
    append_primitive_int8_row(src0_metadata.get(), src0_remain.get(), 1);
    MutableColumns src0_typed;
    src0_typed.emplace_back(build_nullable_array_int64_column({{10, 20}}, {0}));
    src0->set_shredded_columns({"a"}, {TYPE_ARRAY_BIGINT_DESC}, std::move(src0_typed), std::move(src0_metadata),
                               std::move(src0_remain));

    auto src1 = VariantColumn::create();
    auto src1_metadata = BinaryColumn::create();
    auto src1_remain = BinaryColumn::create();
    append_primitive_int8_row(src1_metadata.get(), src1_remain.get(), 2);
    MutableColumns src1_typed;
    src1_typed.emplace_back(build_nullable_int64_column({7}, {0}));
    src1->set_shredded_columns({"a"}, {TYPE_BIGINT_DESC}, std::move(src1_typed), std::move(src1_metadata),
                               std::move(src1_remain));

    Columns inputs{src0, src1};
    auto merged_status = VariantColumnMerger::merge(inputs);
    ASSERT_TRUE(merged_status.ok()) << merged_status.status().to_string();

    auto* merged = down_cast<VariantColumn*>(merged_status.value().get());
    ASSERT_EQ((std::vector<std::string>{"a"}), merged->shredded_paths());
    ASSERT_EQ((std::vector<TypeDescriptor>{TypeDescriptor(TYPE_VARIANT)}), merged->shredded_types());
    assert_variant_row_json(merged, 0, R"({"a":[10,20]})");
    assert_variant_row_json(merged, 1, R"({"a":7})");
}

PARALLEL_TEST(VariantColumnMergerTest, merge_invalid_input_fail) {
    Columns inputs;
    inputs.emplace_back(Int64Column::create());
    auto merged_status = VariantColumnMerger::merge(inputs);
    ASSERT_FALSE(merged_status.ok());
    ASSERT_TRUE(merged_status.status().is_invalid_argument());
}

PARALLEL_TEST(VariantColumnMergerTest, merge_into_row_dst_with_existing_rows_and_shredded_src_ok) {
    auto dst = VariantColumn::create();
    auto row = VariantEncoder::encode_json_text_to_variant(R"({"keep":1})");
    ASSERT_TRUE(row.ok());
    dst->append(&row.value());

    auto src = build_single_path_bigint_shredded_variant("a", 10);

    auto st = VariantColumnMerger::merge_into(dst.get(), *down_cast<const VariantColumn*>(src.get()));
    ASSERT_TRUE(st.ok()) << st.to_string();
    ASSERT_EQ(2, dst->size());
    ASSERT_EQ((std::vector<std::string>{"a"}), dst->shredded_paths());

    assert_variant_row_json(dst.get(), 0, R"({"keep":1})");
    assert_variant_row_json(dst.get(), 1, R"({"a":10})");
}

PARALLEL_TEST(VariantColumnMergerTest, merge_into_empty_row_dst_with_shredded_src_ok) {
    auto dst = VariantColumn::create();

    auto src = VariantColumn::create();
    auto src_metadata = BinaryColumn::create();
    auto src_remain = BinaryColumn::create();
    append_primitive_int8_row(src_metadata.get(), src_remain.get(), 1);
    MutableColumns src_typed;
    src_typed.emplace_back(build_nullable_int64_column({10}, {0}));
    src->set_shredded_columns({"a"}, {TYPE_BIGINT_DESC}, std::move(src_typed), std::move(src_metadata),
                              std::move(src_remain));

    auto st = VariantColumnMerger::merge_into(dst.get(), *down_cast<const VariantColumn*>(src.get()));
    ASSERT_TRUE(st.ok()) << st.to_string();
    ASSERT_EQ(1, dst->size());
    ASSERT_EQ((std::vector<std::string>{"a"}), dst->shredded_paths());

    const auto* typed_a = down_cast<const NullableColumn*>(dst->typed_column_by_index(0));
    ASSERT_EQ(10, typed_a->get(0).get_int64());
}

PARALLEL_TEST(VariantColumnMergerTest, merge_shredded_decimal_conflict_hoist_variant) {
    auto src0 = VariantColumn::create();
    auto src0_metadata = BinaryColumn::create();
    auto src0_remain = BinaryColumn::create();
    append_primitive_int8_row(src0_metadata.get(), src0_remain.get(), 1);
    MutableColumns src0_typed;
    src0_typed.emplace_back(build_nullable_decimalv2_column({DecimalV2Value(10)}, {0}));
    src0->set_shredded_columns({"a"}, {TypeDescriptor(TYPE_DECIMALV2)}, std::move(src0_typed), std::move(src0_metadata),
                               std::move(src0_remain));

    auto src1 = VariantColumn::create();
    auto src1_metadata = BinaryColumn::create();
    auto src1_remain = BinaryColumn::create();
    append_primitive_int8_row(src1_metadata.get(), src1_remain.get(), 2);
    MutableColumns src1_typed;
    src1_typed.emplace_back(build_nullable_varchar_column({"x"}, {0}));
    src1->set_shredded_columns({"a"}, {TYPE_VARCHAR_DESC}, std::move(src1_typed), std::move(src1_metadata),
                               std::move(src1_remain));

    Columns inputs{src0, src1};
    auto merged_status = VariantColumnMerger::merge(inputs);
    ASSERT_TRUE(merged_status.ok()) << merged_status.status().to_string();

    auto* merged = down_cast<VariantColumn*>(merged_status.value().get());
    ASSERT_EQ((std::vector<std::string>{"a"}), merged->shredded_paths());
    ASSERT_EQ((std::vector<TypeDescriptor>{TypeDescriptor(TYPE_VARIANT)}), merged->shredded_types());
}

PARALLEL_TEST(VariantColumnMergerTest, merge_shredded_decimalv3_widen_same_scale) {
    auto src0 = VariantColumn::create();
    auto src0_metadata = BinaryColumn::create();
    auto src0_remain = BinaryColumn::create();
    append_primitive_int8_row(src0_metadata.get(), src0_remain.get(), 1);
    MutableColumns src0_typed;
    src0_typed.emplace_back(build_nullable_decimal32_column({12345}, {0}, 9, 2));
    src0->set_shredded_columns({"a"}, {TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL32, 9, 2)},
                               std::move(src0_typed), std::move(src0_metadata), std::move(src0_remain));

    auto src1 = VariantColumn::create();
    auto src1_metadata = BinaryColumn::create();
    auto src1_remain = BinaryColumn::create();
    append_primitive_int8_row(src1_metadata.get(), src1_remain.get(), 2);
    MutableColumns src1_typed;
    src1_typed.emplace_back(build_nullable_decimal64_column({67890}, {0}, 18, 2));
    src1->set_shredded_columns({"a"}, {TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL64, 18, 2)},
                               std::move(src1_typed), std::move(src1_metadata), std::move(src1_remain));

    Columns inputs{src0, src1};
    auto merged_status = VariantColumnMerger::merge(inputs);
    ASSERT_TRUE(merged_status.ok()) << merged_status.status().to_string();

    auto* merged = down_cast<VariantColumn*>(merged_status.value().get());
    ASSERT_EQ((std::vector<std::string>{"a"}), merged->shredded_paths());
    ASSERT_EQ((std::vector<TypeDescriptor>{TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL64, 18, 2)}),
              merged->shredded_types());

    const auto* typed_a = down_cast<const NullableColumn*>(merged->typed_column_by_index(0));
    ASSERT_EQ(typed_a->get(0).get_int64(), 12345);
    ASSERT_EQ(typed_a->get(1).get_int64(), 67890);
}

PARALLEL_TEST(VariantColumnMergerTest, merge_shredded_decimalv3_scale_mismatch_hoist_variant) {
    auto src0 = VariantColumn::create();
    auto src0_metadata = BinaryColumn::create();
    auto src0_remain = BinaryColumn::create();
    append_primitive_int8_row(src0_metadata.get(), src0_remain.get(), 1);
    MutableColumns src0_typed;
    src0_typed.emplace_back(build_nullable_decimal32_column({12345}, {0}, 9, 2));
    src0->set_shredded_columns({"a"}, {TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL32, 9, 2)},
                               std::move(src0_typed), std::move(src0_metadata), std::move(src0_remain));

    auto src1 = VariantColumn::create();
    auto src1_metadata = BinaryColumn::create();
    auto src1_remain = BinaryColumn::create();
    append_primitive_int8_row(src1_metadata.get(), src1_remain.get(), 2);
    MutableColumns src1_typed;
    src1_typed.emplace_back(build_nullable_decimal64_column({67890}, {0}, 18, 3));
    src1->set_shredded_columns({"a"}, {TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL64, 18, 3)},
                               std::move(src1_typed), std::move(src1_metadata), std::move(src1_remain));

    Columns inputs{src0, src1};
    auto merged_status = VariantColumnMerger::merge(inputs);
    ASSERT_TRUE(merged_status.ok()) << merged_status.status().to_string();

    auto* merged = down_cast<VariantColumn*>(merged_status.value().get());
    ASSERT_EQ((std::vector<TypeDescriptor>{TypeDescriptor(TYPE_VARIANT)}), merged->shredded_types());
}

PARALLEL_TEST(VariantColumnMergerTest, merge_root_typed_only_with_base_shredded_ok) {
    auto root_typed_only = VariantColumn::create();
    MutableColumns root_typed_only_typed;
    root_typed_only_typed.emplace_back(build_nullable_root_int64_typed_only_column({7}, {0}));
    root_typed_only->set_shredded_columns({"a"}, {TYPE_BIGINT_DESC}, std::move(root_typed_only_typed), nullptr,
                                          nullptr);

    auto base_shredded = VariantColumn::create();
    auto full_metadata = BinaryColumn::create();
    auto full_remain = BinaryColumn::create();
    append_primitive_int8_row(full_metadata.get(), full_remain.get(), 1);
    MutableColumns full_typed;
    full_typed.emplace_back(build_nullable_int64_column({10}, {0}));
    base_shredded->set_shredded_columns({"a"}, {TYPE_BIGINT_DESC}, std::move(full_typed), std::move(full_metadata),
                                        std::move(full_remain));

    Columns inputs{root_typed_only, base_shredded};
    auto merged_status = VariantColumnMerger::merge(inputs);
    ASSERT_TRUE(merged_status.ok()) << merged_status.status().to_string();

    auto* merged = down_cast<VariantColumn*>(merged_status.value().get());
    ASSERT_EQ(2, merged->size());
    ASSERT_EQ((std::vector<std::string>{"a"}), merged->shredded_paths());
    ASSERT_TRUE(merged->has_metadata_column());
    ASSERT_TRUE(merged->has_remain_value());

    VariantRowValue row0;
    VariantRowValue row1;
    const VariantRowValue* v0 = merged->get_row_value(0, &row0);
    const VariantRowValue* v1 = merged->get_row_value(1, &row1);
    ASSERT_NE(nullptr, v0);
    ASSERT_NE(nullptr, v1);
    auto json0 = v0->to_json();
    auto json1 = v1->to_json();
    ASSERT_TRUE(json0.ok());
    ASSERT_TRUE(json1.ok());
    ASSERT_EQ(R"({"a":7})", json0.value());
    ASSERT_EQ(R"({"a":10})", json1.value());
}

PARALLEL_TEST(VariantColumnMergerTest, merge_root_typed_only_with_root_typed_only_ok) {
    auto src0 = VariantColumn::create();
    MutableColumns src0_typed;
    src0_typed.emplace_back(build_nullable_root_int64_typed_only_column({7}, {0}));
    src0->set_shredded_columns({"a"}, {TYPE_BIGINT_DESC}, std::move(src0_typed), nullptr, nullptr);

    auto src1 = VariantColumn::create();
    MutableColumns src1_typed;
    src1_typed.emplace_back(build_nullable_root_int64_typed_only_column({8}, {0}));
    src1->set_shredded_columns({"a"}, {TYPE_BIGINT_DESC}, std::move(src1_typed), nullptr, nullptr);

    Columns inputs{src0, src1};
    auto merged_status = VariantColumnMerger::merge(inputs);
    ASSERT_TRUE(merged_status.ok()) << merged_status.status().to_string();

    auto* merged = down_cast<VariantColumn*>(merged_status.value().get());
    ASSERT_EQ(2, merged->size());
    ASSERT_EQ((std::vector<std::string>{"a"}), merged->shredded_paths());
    ASSERT_TRUE(merged->has_metadata_column());
    ASSERT_TRUE(merged->has_remain_value());

    VariantRowValue row0;
    VariantRowValue row1;
    const VariantRowValue* v0 = merged->get_row_value(0, &row0);
    const VariantRowValue* v1 = merged->get_row_value(1, &row1);
    ASSERT_NE(nullptr, v0);
    ASSERT_NE(nullptr, v1);
    auto json0 = v0->to_json();
    auto json1 = v1->to_json();
    ASSERT_TRUE(json0.ok());
    ASSERT_TRUE(json1.ok());
    ASSERT_EQ(R"({"a":7})", json0.value());
    ASSERT_EQ(R"({"a":8})", json1.value());
}

PARALLEL_TEST(VariantColumnMergerTest, merge_prefers_shredded_even_when_row_input_comes_first) {
    auto row_src = VariantColumn::create();
    row_src->append_default();

    auto shredded_src = VariantColumn::create();
    auto metadata = BinaryColumn::create();
    auto remain = BinaryColumn::create();
    append_primitive_int8_row(metadata.get(), remain.get(), 1);
    MutableColumns typed;
    typed.emplace_back(build_nullable_int64_column({42}, {0}));
    shredded_src->set_shredded_columns({"a"}, {TYPE_BIGINT_DESC}, std::move(typed), std::move(metadata),
                                       std::move(remain));

    Columns inputs{row_src, shredded_src};
    auto merged_status = VariantColumnMerger::merge(inputs);
    ASSERT_TRUE(merged_status.ok()) << merged_status.status().to_string();

    auto* merged = down_cast<VariantColumn*>(merged_status.value().get());
    ASSERT_EQ(2, merged->size());
    ASSERT_EQ((std::vector<std::string>{"a"}), merged->shredded_paths());
    ASSERT_EQ((std::vector<TypeDescriptor>{TYPE_BIGINT_DESC}), merged->shredded_types());
}

PARALLEL_TEST(VariantColumnMergerTest, merge_rejects_duplicate_shredded_paths) {
    auto bad_src = VariantColumn::create();
    auto bad_metadata = BinaryColumn::create();
    auto bad_remain = BinaryColumn::create();
    append_primitive_int8_row(bad_metadata.get(), bad_remain.get(), 1);
    MutableColumns bad_typed;
    bad_typed.emplace_back(build_nullable_int64_column({10}, {0}));
    bad_typed.emplace_back(build_nullable_int64_column({20}, {0}));
    bad_src->set_shredded_columns({"a", "b"}, {TYPE_BIGINT_DESC, TYPE_BIGINT_DESC}, std::move(bad_typed),
                                  std::move(bad_metadata), std::move(bad_remain));

    auto ok_src = VariantColumn::create();
    auto ok_metadata = BinaryColumn::create();
    auto ok_remain = BinaryColumn::create();
    append_primitive_int8_row(ok_metadata.get(), ok_remain.get(), 2);
    MutableColumns ok_typed;
    ok_typed.emplace_back(build_nullable_int64_column({30}, {0}));
    ok_src->set_shredded_columns({"a"}, {TYPE_BIGINT_DESC}, std::move(ok_typed), std::move(ok_metadata),
                                 std::move(ok_remain));

    // Simulate corrupted/non-conforming input and verify merger rejects it explicitly.
    auto& bad_paths = const_cast<std::vector<std::string>&>(bad_src->shredded_paths());
    bad_paths[1] = "a";

    Columns inputs{bad_src, ok_src};
    auto merged_status = VariantColumnMerger::merge(inputs);
    ASSERT_FALSE(merged_status.ok());
    ASSERT_TRUE(merged_status.status().is_invalid_argument());
}

PARALLEL_TEST(VariantColumnMergerTest, merge_into_rejects_duplicate_paths_in_src) {
    auto dst = VariantColumn::create();
    auto dst_metadata = BinaryColumn::create();
    auto dst_remain = BinaryColumn::create();
    append_primitive_int8_row(dst_metadata.get(), dst_remain.get(), 1);
    MutableColumns dst_typed;
    dst_typed.emplace_back(build_nullable_int64_column({10}, {0}));
    dst->set_shredded_columns({"a"}, {TYPE_BIGINT_DESC}, std::move(dst_typed), std::move(dst_metadata),
                              std::move(dst_remain));

    auto src = VariantColumn::create();
    auto src_metadata = BinaryColumn::create();
    auto src_remain = BinaryColumn::create();
    append_primitive_int8_row(src_metadata.get(), src_remain.get(), 2);
    MutableColumns src_typed;
    src_typed.emplace_back(build_nullable_int64_column({20}, {0}));
    src_typed.emplace_back(build_nullable_int64_column({30}, {0}));
    src->set_shredded_columns({"a", "b"}, {TYPE_BIGINT_DESC, TYPE_BIGINT_DESC}, std::move(src_typed),
                              std::move(src_metadata), std::move(src_remain));
    auto& src_paths = const_cast<std::vector<std::string>&>(src->shredded_paths());
    src_paths[1] = "a";

    auto st = VariantColumnMerger::merge_into(dst.get(), *down_cast<const VariantColumn*>(src.get()));
    ASSERT_FALSE(st.ok());
    ASSERT_TRUE(st.is_not_supported() || st.is_invalid_argument());
}

PARALLEL_TEST(VariantColumnMergerTest, merge_into_rejects_duplicate_paths_in_dst) {
    auto dst = VariantColumn::create();
    auto dst_metadata = BinaryColumn::create();
    auto dst_remain = BinaryColumn::create();
    append_primitive_int8_row(dst_metadata.get(), dst_remain.get(), 1);
    MutableColumns dst_typed;
    dst_typed.emplace_back(build_nullable_int64_column({10}, {0}));
    dst_typed.emplace_back(build_nullable_int64_column({11}, {0}));
    dst->set_shredded_columns({"a", "b"}, {TYPE_BIGINT_DESC, TYPE_BIGINT_DESC}, std::move(dst_typed),
                              std::move(dst_metadata), std::move(dst_remain));
    auto& dst_paths = const_cast<std::vector<std::string>&>(dst->shredded_paths());
    dst_paths[1] = "a";

    auto src = VariantColumn::create();
    auto src_metadata = BinaryColumn::create();
    auto src_remain = BinaryColumn::create();
    append_primitive_int8_row(src_metadata.get(), src_remain.get(), 2);
    MutableColumns src_typed;
    src_typed.emplace_back(build_nullable_int64_column({20}, {0}));
    src->set_shredded_columns({"a"}, {TYPE_BIGINT_DESC}, std::move(src_typed), std::move(src_metadata),
                              std::move(src_remain));

    auto st = VariantColumnMerger::merge_into(dst.get(), *down_cast<const VariantColumn*>(src.get()));
    ASSERT_FALSE(st.ok());
    ASSERT_TRUE(st.is_invalid_argument());
}

PARALLEL_TEST(VariantColumnMergerTest, choose_common_type_string_like_types_are_compatible) {
    // Any two string-like types (VARCHAR/CHAR/VARBINARY/BINARY) share physical BinaryColumn
    // storage and should resolve to the lhs type rather than hoisting to VARIANT.
    auto varchar_varbinary = VariantColumnMerger::choose_common_type(TYPE_VARCHAR_DESC, TypeDescriptor(TYPE_VARBINARY));
    ASSERT_TRUE(varchar_varbinary.ok());
    EXPECT_EQ(TYPE_VARCHAR_DESC, varchar_varbinary.value());

    auto char_varchar = VariantColumnMerger::choose_common_type(TYPE_CHAR_DESC, TYPE_VARCHAR_DESC);
    ASSERT_TRUE(char_varchar.ok());
    EXPECT_EQ(TYPE_CHAR_DESC, char_varchar.value());

    auto varbinary_binary =
            VariantColumnMerger::choose_common_type(TypeDescriptor(TYPE_VARBINARY), TypeDescriptor(TYPE_BINARY));
    ASSERT_TRUE(varbinary_binary.ok());
    EXPECT_EQ(TypeDescriptor(TYPE_VARBINARY), varbinary_binary.value());

    // A string-like type vs a non-string-like type falls through to numeric/variant hoisting.
    auto varchar_bigint = VariantColumnMerger::choose_common_type(TYPE_VARCHAR_DESC, TYPE_BIGINT_DESC);
    ASSERT_TRUE(varchar_bigint.ok());
    EXPECT_EQ(TypeDescriptor(TYPE_VARIANT), varchar_bigint.value());
}

PARALLEL_TEST(VariantColumnMergerTest, cast_typed_column_string_like_is_noop_clone) {
    // Casting between string-like types must return a clone of the source column
    // without any byte-level conversion (they all use BinaryColumn storage).
    auto src = build_nullable_varchar_column({"hello", "world", ""}, {0, 0, 1});

    auto to_varbinary = VariantColumnMerger::cast_typed_column(*src, TYPE_VARCHAR_DESC, TypeDescriptor(TYPE_VARBINARY));
    ASSERT_TRUE(to_varbinary.ok()) << to_varbinary.status().to_string();
    ASSERT_EQ(3, to_varbinary.value()->size());
    const auto* result = down_cast<const NullableColumn*>(to_varbinary.value().get());
    const auto* result_bin = down_cast<const BinaryColumn*>(result->data_column().get());
    EXPECT_EQ(Slice("hello"), result_bin->get_slice(0));
    EXPECT_EQ(Slice("world"), result_bin->get_slice(1));
    EXPECT_EQ(1, result->null_column_data()[2]);

    auto to_char = VariantColumnMerger::cast_typed_column(*src, TYPE_VARCHAR_DESC, TYPE_CHAR_DESC);
    ASSERT_TRUE(to_char.ok()) << to_char.status().to_string();
    ASSERT_EQ(3, to_char.value()->size());
}

// One base row whose remain is the JSON object `json`, with the given typed path.
static MutableColumnPtr build_one_row_variant_with_typed_path(const std::string& json, const std::string& path,
                                                              const TypeDescriptor& type, MutableColumnPtr typed) {
    auto encoded = VariantEncoder::encode_json_text_to_variant(json);
    DCHECK(encoded.ok()) << encoded.status().to_string();
    auto metadata = BinaryColumn::create();
    auto remain = BinaryColumn::create();
    auto metadata_raw = encoded->get_metadata().raw();
    auto value_raw = encoded->get_value().raw();
    metadata->append(Slice(metadata_raw.data(), metadata_raw.size()));
    remain->append(Slice(value_raw.data(), value_raw.size()));
    MutableColumns typed_columns;
    typed_columns.emplace_back(std::move(typed));
    auto col = VariantColumn::create();
    col->set_shredded_columns({path}, {type}, std::move(typed_columns), std::move(metadata), std::move(remain));
    return col;
}

// A path read as ARRAY<VARIANT> (shredded array) in one chunk and as VARIANT in another merges into VARIANT
// without losing the array elements, which are a VariantColumn.
PARALLEL_TEST(VariantColumnMergerTest, merge_array_of_variant_path_with_variant_path) {
    const TypeDescriptor array_of_variant = TypeDescriptor::create_array_type(TypeDescriptor(TYPE_VARIANT));
    auto elements = NullableColumn::create(VariantColumn::create(), NullColumn::create());
    for (const char* element_json : {R"({"k":1})", R"({"k":2})"}) {
        auto element = VariantEncoder::encode_json_text_to_variant(element_json);
        ASSERT_TRUE(element.ok());
        elements->append_datum(Datum(&element.value()));
    }
    auto offsets = UInt32Column::create();
    offsets->append(0);
    offsets->append(2);
    auto array_typed = NullableColumn::create(ArrayColumn::create(std::move(elements), std::move(offsets)),
                                              NullColumn::create(1, 0));
    auto src0 = build_one_row_variant_with_typed_path(R"({"x":1})", "a", array_of_variant, std::move(array_typed));

    auto variant_typed = NullableColumn::create(VariantColumn::create(), NullColumn::create());
    auto value = VariantEncoder::encode_json_text_to_variant("[3]");
    ASSERT_TRUE(value.ok());
    variant_typed->append_datum(Datum(&value.value()));
    auto src1 = build_one_row_variant_with_typed_path(R"({"x":2})", "a", TypeDescriptor(TYPE_VARIANT),
                                                      std::move(variant_typed));

    Columns inputs{std::move(src0), std::move(src1)};
    auto merged_status = VariantColumnMerger::merge(inputs);
    ASSERT_TRUE(merged_status.ok()) << merged_status.status().to_string();
    auto* merged = down_cast<VariantColumn*>(merged_status.value().get());
    ASSERT_EQ(2, merged->size());
    EXPECT_EQ(TYPE_VARIANT, merged->shredded_types()[merged->find_shredded_path("a")].type);
    assert_variant_row_json(merged, 0, R"({"a":[{"k":1},{"k":2}],"x":1})");
    assert_variant_row_json(merged, 1, R"({"a":[3],"x":2})");
}

// A float and an integer are merged into a double only when the double holds every value of the integer type exactly.
PARALLEL_TEST(VariantColumnMergerTest, choose_common_type_float_and_other_numbers_keep_their_types) {
    const auto choose = [](const TypeDescriptor& lhs, const TypeDescriptor& rhs) {
        auto common = VariantColumnMerger::choose_common_type(lhs, rhs);
        EXPECT_TRUE(common.ok()) << common.status().to_string();
        return common.ok() ? common.value() : TypeDescriptor(TYPE_NULL);
    };
    const TypeDescriptor largeint(TYPE_LARGEINT);
    const TypeDescriptor variant(TYPE_VARIANT);

    // Widening to DOUBLE would change the variant type (and the text) of the other side's values, so both sides keep
    // their own type under VARIANT, whatever the order.
    EXPECT_EQ(variant, choose(TYPE_INT_DESC, TYPE_DOUBLE_DESC));
    EXPECT_EQ(variant, choose(TYPE_DOUBLE_DESC, TYPE_INT_DESC));
    EXPECT_EQ(variant, choose(TYPE_SMALLINT_DESC, TYPE_FLOAT_DESC));
    EXPECT_EQ(variant, choose(TYPE_FLOAT_DESC, TYPE_DOUBLE_DESC));
    EXPECT_EQ(variant, choose(TYPE_BIGINT_DESC, TYPE_DOUBLE_DESC));
    EXPECT_EQ(variant, choose(TYPE_DOUBLE_DESC, TYPE_BIGINT_DESC));
    EXPECT_EQ(variant, choose(TYPE_BIGINT_DESC, TYPE_FLOAT_DESC));
    EXPECT_EQ(variant, choose(largeint, TYPE_DOUBLE_DESC));
    // The same type, and integers alone, are unchanged / widened: integer widths are one logical number type.
    EXPECT_EQ(TYPE_DOUBLE_DESC, choose(TYPE_DOUBLE_DESC, TYPE_DOUBLE_DESC));
    EXPECT_EQ(TYPE_BIGINT_DESC, choose(TYPE_INT_DESC, TYPE_BIGINT_DESC));
}

// The hoist that choose_common_type asks for must keep a BIGINT value that a double would round: 2^53 + 1 and the
// largest BIGINT.
PARALLEL_TEST(VariantColumnMergerTest, bigint_typed_column_hoisted_to_variant_keeps_the_exact_value) {
    auto src = build_nullable_int64_column({9007199254740993LL, 9223372036854775807LL, -9007199254740993LL},
                                           {0, 0, 0}); // 2^53 + 1, INT64_MAX, -(2^53 + 1)
    auto casted = VariantColumnMerger::cast_typed_column(*src, TYPE_BIGINT_DESC, TypeDescriptor(TYPE_VARIANT));
    ASSERT_TRUE(casted.ok()) << casted.status().to_string();

    const auto* variant = down_cast<const VariantColumn*>(ColumnHelper::get_data_column(casted.value().get()));
    ASSERT_NE(nullptr, variant);
    assert_variant_row_json(variant, 0, "9007199254740993");
    assert_variant_row_json(variant, 1, "9223372036854775807");
    assert_variant_row_json(variant, 2, "-9007199254740993");
}

// One shredded path per input, as a scan produces from data files whose writers inferred different layouts.
static MutableColumnPtr build_single_path_shredded_variant(std::string path, const TypeDescriptor& type,
                                                           MutableColumnPtr typed) {
    auto col = VariantColumn::create();
    auto metadata = BinaryColumn::create();
    auto remain = BinaryColumn::create();
    for (size_t i = 0; i < typed->size(); ++i) {
        append_primitive_int8_row(metadata.get(), remain.get(), 1);
    }
    MutableColumns typed_columns;
    typed_columns.emplace_back(std::move(typed));
    col->set_shredded_columns({std::move(path)}, {type}, std::move(typed_columns), std::move(metadata),
                              std::move(remain));
    return col;
}

static MutableColumnPtr build_nullable_double_column(const std::vector<double>& values) {
    auto data = DoubleColumn::create();
    auto null = NullColumn::create();
    for (double v : values) {
        data->append(v);
        null->append(0);
    }
    return NullableColumn::create(std::move(data), std::move(null));
}

// Appending chunks whose shredded schemas differ (the per-chunk path that sorts, unions and exchanges take)
// must keep every row and every value: BIGINT above 2^53 + DOUBLE + ARRAY on the same path, then a disjoint path.
PARALLEL_TEST(VariantColumnMergerTest, append_across_shredded_schemas_keeps_rows_and_values) {
    auto a_bigint = build_single_path_shredded_variant("a", TYPE_BIGINT_DESC,
                                                       build_nullable_int64_column({9007199254740993, 2}, {0, 0}));
    auto a_double = build_single_path_shredded_variant("a", TYPE_DOUBLE_DESC, build_nullable_double_column({1.5}));
    auto a_array = build_single_path_shredded_variant("a", TYPE_ARRAY_BIGINT_DESC,
                                                      build_nullable_array_int64_column({{1, 2}}, {0}));
    auto b_varchar =
            build_single_path_shredded_variant("b", TYPE_VARCHAR_DESC, build_nullable_varchar_column({"x"}, {0}));

    auto dst = VariantColumn::create();
    dst->append(*a_bigint);
    ASSERT_EQ(2, dst->size());
    dst->append(*a_double, 0, 1);
    ASSERT_EQ(3, dst->size());
    const uint32_t first[] = {0};
    dst->append_selective(*a_array, first, 0, 1);
    ASSERT_EQ(4, dst->size());
    dst->append(*b_varchar, 0, 1);
    ASSERT_EQ(5, dst->size());
    dst->append_value_multiple_times(*a_bigint, 1, 2);
    ASSERT_EQ(7, dst->size());

    assert_variant_row_json(dst.get(), 0, R"({"a":9007199254740993})");
    assert_variant_row_json(dst.get(), 1, R"({"a":2})");
    assert_variant_row_json(dst.get(), 2, R"({"a":1.5})");
    assert_variant_row_json(dst.get(), 3, R"({"a":[1,2]})");
    assert_variant_row_json(dst.get(), 4, R"({"b":"x"})");
    assert_variant_row_json(dst.get(), 5, R"({"a":2})");
    assert_variant_row_json(dst.get(), 6, R"({"a":2})");
}

} // namespace starrocks
