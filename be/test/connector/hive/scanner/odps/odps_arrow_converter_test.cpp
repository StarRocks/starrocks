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

#include "connector/hive/scanner/odps/odps_arrow_converter.h"

#include <arrow/api.h>
#include <gtest/gtest.h>

#include <array>
#include <cmath>
#include <limits>
#include <string_view>
#include <utility>

#include "column/array_column.h"
#include "column/binary_column.h"
#include "column/chunk.h"
#include "column/column_helper.h"
#include "column/map_column.h"
#include "column/nullable_column.h"
#include "column/struct_column.h"
#include "runtime/descriptor_helper.h"
#include "runtime/descriptors_ext.h"
#include "types/date_value.h"
#include "types/timestamp_value.h"

namespace starrocks {

TEST(OdpsArrowConverterTest, MaterializesReorderedNullableArrowSlice) {
    SlotDescriptor id(TSlotDescriptorBuilder().id(0).column_name("id").type(TYPE_BIGINT).nullable(true).build());
    SlotDescriptor status(TSlotDescriptorBuilder().id(1).column_name("status").string_type(32).nullable(true).build());

    arrow::Int64Builder numbers;
    ASSERT_TRUE(numbers.Append(std::numeric_limits<int64_t>::min()).ok());
    ASSERT_TRUE(numbers.AppendNull().ok());
    ASSERT_TRUE(numbers.Append(std::numeric_limits<int64_t>::max()).ok());
    auto ids = numbers.Finish();
    ASSERT_TRUE(ids.ok()) << ids.status();

    arrow::StringBuilder strings;
    ASSERT_TRUE(strings.Append("ignored").ok());
    ASSERT_TRUE(strings.Append("ready").ok());
    ASSERT_TRUE(strings.AppendNull().ok());
    auto states = strings.Finish();
    ASSERT_TRUE(states.ok()) << states.status();
    auto batch = arrow::RecordBatch::Make(
            arrow::schema({arrow::field("status", arrow::utf8()), arrow::field("id", arrow::int64())}), 3,
            {*states, *ids});

    Chunk chunk;
    chunk.append_column(ColumnHelper::create_column(id.type(), true), id.id());
    chunk.append_column(ColumnHelper::create_column(status.type(), true), status.id());
    const std::vector<SlotDescriptor*> slots{&id, &status};
    OdpsArrowConverter converter(slots);
    auto read = converter.convert(*batch, 1, 2, &chunk);
    ASSERT_TRUE(read.ok()) << read.to_string();
    ASSERT_EQ(2, chunk.num_rows());
    const auto& id_column = chunk.get_column_by_slot_id(id.id());
    const auto& status_column = chunk.get_column_by_slot_id(status.id());
    EXPECT_TRUE(id_column->get(0).is_null());
    EXPECT_EQ(std::numeric_limits<int64_t>::max(), id_column->get(1).get_int64());
    EXPECT_EQ("ready", status_column->get(0).get_slice().to_string());
    EXPECT_TRUE(status_column->get(1).is_null());

    Chunk next_chunk;
    next_chunk.append_column(ColumnHelper::create_column(id.type(), true), id.id());
    next_chunk.append_column(ColumnHelper::create_column(status.type(), true), status.id());
    auto next_batch = batch->Slice(0, 1);
    read = converter.convert(*next_batch, 0, 1, &next_chunk);
    ASSERT_TRUE(read.ok()) << read.to_string();
    ASSERT_EQ(1, next_chunk.num_rows());
    EXPECT_EQ(std::numeric_limits<int64_t>::min(), next_chunk.get_column_by_slot_id(id.id())->get(0).get_int64());
    EXPECT_EQ("ignored", next_chunk.get_column_by_slot_id(status.id())->get(0).get_slice().to_string());
}

TEST(OdpsArrowConverterTest, UnpacksBooleanAndValidityAcrossUnalignedSlicesAndCancellationBlocks) {
    arrow::Int32Builder values;
    arrow::BooleanBuilder bits;
    // Include all 256 possible validity bytes, followed by a long range without NULLs.
    for (int i = 0; i < 6170; ++i) {
        const bool bit = ((i / 8) & (1 << (i % 8))) != 0;
        ASSERT_TRUE(bits.Append(bit).ok());
        const bool valid = i >= 2048 || bit;
        ASSERT_TRUE((valid ? values.Append(i) : values.AppendNull()).ok());
    }
    auto array = values.Finish();
    ASSERT_TRUE(array.ok()) << array.status();
    auto booleans = bits.Finish();
    ASSERT_TRUE(booleans.ok());
    const auto& input = down_cast<arrow::BooleanArray&>(**booleans);
    auto batch = arrow::RecordBatch::Make(
            arrow::schema({arrow::field("n", arrow::int32()), arrow::field("b", arrow::boolean())}), 6167,
            {(*array)->Slice(3), (*booleans)->Slice(3)});
    SlotDescriptor slot(TSlotDescriptorBuilder().id(0).column_name("n").type(TYPE_INT).nullable(true).build());
    SlotDescriptor flag(TSlotDescriptorBuilder().id(1).column_name("b").type(TYPE_BOOLEAN).nullable(false).build());
    Chunk chunk;
    chunk.append_column(ColumnHelper::create_column(slot.type(), true), slot.id());
    chunk.append_column(ColumnHelper::create_column(flag.type(), false), flag.id());
    OdpsArrowConverter converter({&slot, &flag});
    for (int offset = 0; offset < 8; ++offset) {
        for (int rows : {1, 7, 8, 9, 4097, 6167 - offset}) {
            auto status = converter.convert(*batch, offset, rows, &chunk, [] { return false; });
            ASSERT_TRUE(status.ok()) << status;
            const auto& col = chunk.get_column_by_slot_id(slot.id());
            const auto& flags = down_cast<const BooleanColumn&>(*chunk.get_column_by_slot_id(flag.id()));
            for (int i = 0; i < rows; ++i) {
                const int pos = 3 + offset + i;
                ASSERT_EQ((*array)->IsNull(pos), col->is_null(i));
                if (!col->is_null(i)) {
                    ASSERT_EQ(pos, col->get(i).get_int32());
                }
                ASSERT_EQ(input.Value(pos), flags.immutable_data()[i]);
            }
            chunk.reset();
        }
    }
    ASSERT_TRUE(converter.convert(*batch, 2048, 4096, &chunk).ok());
    EXPECT_FALSE(chunk.get_column_by_slot_id(slot.id())->has_null());
}

TEST(OdpsArrowConverterTest, UnpacksNullableBooleanListAcrossBlocks) {
    auto values = std::make_shared<arrow::BooleanBuilder>();
    arrow::ListBuilder lists(arrow::default_memory_pool(), values);
    ASSERT_TRUE(lists.Append().ok());
    ASSERT_TRUE(values->Append(false).ok());
    ASSERT_TRUE(lists.Append().ok());
    constexpr int count = 4103;
    for (int i = 0; i < count; ++i) {
        ASSERT_TRUE((i % 5 == 0 ? values->AppendNull() : values->Append(i % 3 == 0)).ok());
    }
    auto array = lists.Finish();
    ASSERT_TRUE(array.ok());
    auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("a", (*array)->type())}), 2, {*array});
    auto type = TypeDescriptor::create_array_type(TYPE_BOOLEAN_DESC);
    SlotDescriptor slot(TSlotDescriptorBuilder().id(0).column_name("a").type(type).nullable(true).build());
    Chunk chunk;
    chunk.append_column(ColumnHelper::create_column(slot.type(), true), slot.id());
    OdpsArrowConverter converter({&slot});
    auto status = converter.convert(*batch, 1, 1, &chunk, [] { return false; });
    ASSERT_TRUE(status.ok()) << status;
    const auto& list = down_cast<const ArrayColumn&>(*ColumnHelper::get_data_column(chunk.get_column_by_slot_id(0)));
    const auto& elements = list.elements();
    ASSERT_EQ(count, elements.size());
    const auto& flags = down_cast<const BooleanColumn&>(*ColumnHelper::get_data_column(&elements));
    for (int i = 0; i < count; ++i) {
        ASSERT_EQ(i % 5 == 0, elements.is_null(i));
        if (i % 5 != 0) {
            ASSERT_EQ(i % 3 == 0, flags.immutable_data()[i]);
        }
    }
}

TEST(OdpsArrowConverterTest, ChecksInteriorOffsetsAndReusesWideStringStorage) {
    SlotDescriptor slot(TSlotDescriptorBuilder().id(0).column_name("s").type(TYPE_VARCHAR_DESC).nullable(true).build());
    Chunk chunk;
    chunk.append_column(ColumnHelper::create_column(slot.type(), true), slot.id());
    OdpsArrowConverter converter({&slot});
    auto schema = arrow::schema({arrow::field("s", arrow::large_utf8())});
    auto bytes = arrow::Buffer::FromString("abcd");
    for (int64_t middle : {int64_t{-1}, INT64_MAX, int64_t{3}}) {
        auto offsets = arrow::Buffer::FromVector<int64_t>({0, 1, middle, 4});
        auto strings = std::make_shared<arrow::LargeStringArray>(3, offsets, bytes);
        auto batch = arrow::RecordBatch::Make(schema, 3, {strings});
        auto* col = ColumnHelper::get_binary_column(chunk.get_column_raw_ptr_by_index(0));
        col->get_offset().ensure_width_for_value(uint64_t{1} << 32);
        auto status = converter.convert(*batch, 1, 2, &chunk);
        if (middle != 3) {
            ASSERT_TRUE(status.is_data_quality_error()) << status;
            EXPECT_EQ(0, chunk.num_rows());
        } else {
            ASSERT_TRUE(status.ok()) << status;
            EXPECT_TRUE(col->get_offset().is_large());
            EXPECT_EQ("bc", col->get_slice(0).to_string());
            EXPECT_EQ("d", col->get_slice(1).to_string());
        }
    }
}

TEST(OdpsArrowConverterTest, InvalidatesCachedStringViewsWhenReusingChunk) {
    SlotDescriptor slot(TSlotDescriptorBuilder().id(0).column_name("s").type(TYPE_VARCHAR_DESC).nullable(true).build());
    Chunk chunk;
    chunk.append_column(ColumnHelper::create_column(slot.type(), true), slot.id());
    OdpsArrowConverter converter({&slot});
    const std::string large(8192, 'z');
    arrow::StringBuilder strings;
    ASSERT_TRUE(strings.AppendValues({"old", "old value stored by reference", "new", large, "tail"}).ok());
    auto values = strings.Finish();
    ASSERT_TRUE(values.ok());
    auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("s", arrow::utf8())}), 5, {*values});
    auto* column = ColumnHelper::get_binary_column(chunk.get_column_raw_ptr_by_index(0));
    ASSERT_TRUE(converter.convert(*batch, 0, 2, &chunk).ok());
    ASSERT_EQ(2, column->get_german_strings().size());
    chunk.reset();
    ASSERT_TRUE(converter.convert(*batch, 2, 3, &chunk).ok());
    const auto& cached = column->get_german_strings();
    ASSERT_EQ(3, cached.size());
    EXPECT_EQ("new", cached[0].to_string());
    EXPECT_EQ(large, cached[1].to_string());
    EXPECT_EQ("tail", cached[2].to_string());
    chunk.reset();
    auto nulls = arrow::RecordBatch::Make(arrow::schema({arrow::field("s", arrow::null())}), 1,
                                          {std::make_shared<arrow::NullArray>(1)});
    ASSERT_TRUE(converter.convert(*nulls, 0, 1, &chunk).ok());
    EXPECT_EQ(1, column->get_german_strings().size());
    EXPECT_TRUE(chunk.get_column_by_slot_id(slot.id())->is_null(0));
}

TEST(OdpsArrowConverterTest, ChecksIndividualLargeBinaryLengthsBeforeCopying) {
    SlotDescriptor slot(
            TSlotDescriptorBuilder().id(0).column_name("b").type(TYPE_VARBINARY_DESC).nullable(true).build());
    Chunk chunk;
    chunk.append_column(ColumnHelper::create_column(slot.type(), true), slot.id());
    OdpsArrowConverter converter({&slot});
    // Offset-only fixtures avoid allocating GiBs. Legal individual lengths must reach the buffer check.
    const int64_t limit = INT32_MAX;
    for (int64_t length : {limit, limit + 1}) {
        auto offsets = arrow::Buffer::FromVector<int64_t>({0, 2, 3, 3 + length});
        auto array = std::make_shared<arrow::LargeBinaryArray>(3, offsets, arrow::Buffer::FromString("abc"));
        auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("b", arrow::large_binary())}), 3, {array});
        auto status = converter.convert(*batch, 1, 2, &chunk);
        ASSERT_TRUE(status.is_data_quality_error()) << status;
        const auto* expected = length == limit ? "outside data buffer" : "exceeds INT32_MAX";
        EXPECT_NE(std::string::npos, status.to_string().find(expected)) << status;
        EXPECT_EQ(0, chunk.num_rows());
    }
}

TEST(OdpsArrowConverterTest, RejectsUnexpectedArrowType) {
    SlotDescriptor id(TSlotDescriptorBuilder().id(0).column_name("id").type(TYPE_BIGINT).nullable(true).build());
    arrow::StringBuilder strings;
    ASSERT_TRUE(strings.Append("1").ok());
    auto ids = strings.Finish();
    ASSERT_TRUE(ids.ok()) << ids.status();
    auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("id", arrow::utf8())}), 1, {*ids});

    Chunk chunk;
    chunk.append_column(ColumnHelper::create_column(id.type(), true), id.id());
    OdpsArrowConverter converter({&id});
    auto read = converter.convert(*batch, 0, 1, &chunk);
    EXPECT_TRUE(read.is_data_quality_error());
}

TEST(OdpsArrowConverterTest, RejectsImplicitCastsAndUnsignedAliasesDuringBinding) {
    SlotDescriptor id(TSlotDescriptorBuilder().id(0).column_name("id").type(TYPE_BIGINT).nullable(true).build());
    OdpsArrowConverter converter({&id});
    Chunk chunk;
    chunk.append_column(ColumnHelper::create_column(id.type(), true), id.id());

    // The generic Arrow converter can widen INT32 and maps UINT64 to BIGINT.
    // Neither is the wire type of an ODPS BIGINT, even for an all-NULL batch.
    for (const auto& type : {arrow::int32(), arrow::uint64(), arrow::float64(), arrow::int64()}) {
        auto array = arrow::MakeArrayOfNull(type, 1);
        ASSERT_TRUE(array.ok()) << array.status();
        auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("id", type)}), 1, {*array});
        auto status = converter.convert(*batch, 0, 1, &chunk);
        if (type->id() == arrow::Type::INT64) {
            ASSERT_TRUE(status.ok()) << status;
            ASSERT_EQ(1, chunk.num_rows());
            EXPECT_TRUE(chunk.get_column_by_slot_id(id.id())->is_null(0));
        } else {
            EXPECT_TRUE(status.is_data_quality_error()) << status;
            EXPECT_EQ(0, chunk.num_rows());
        }
    }
}

TEST(OdpsArrowConverterTest, PreservesVarcharAndBinaryBytes) {
    SlotDescriptor text(TSlotDescriptorBuilder().id(0).column_name("s").string_type(2).nullable(true).build());
    SlotDescriptor binary(
            TSlotDescriptorBuilder().id(1).column_name("b").type(TYPE_VARBINARY).length(2).nullable(true).build());
    const std::string utf8 = "\xe4\xb8\xad";
    const std::string bytes("\x00\xff ", 3);
    arrow::StringBuilder strings;
    ASSERT_TRUE(strings.Append("prefix").ok());
    ASSERT_TRUE(strings.Append(utf8).ok());
    ASSERT_TRUE(strings.Append("").ok());
    ASSERT_TRUE(strings.AppendNull().ok());
    auto text_values = strings.Finish();
    ASSERT_TRUE(text_values.ok()) << text_values.status();

    arrow::LargeBinaryBuilder binaries;
    ASSERT_TRUE(binaries.Append("prefix").ok());
    ASSERT_TRUE(binaries.Append(bytes).ok());
    ASSERT_TRUE(binaries.Append("").ok());
    ASSERT_TRUE(binaries.AppendNull().ok());
    auto binary_values = binaries.Finish();
    ASSERT_TRUE(binary_values.ok()) << binary_values.status();
    auto batch = arrow::RecordBatch::Make(
            arrow::schema({arrow::field("s", arrow::utf8()), arrow::field("b", arrow::large_binary())}), 4,
            {*text_values, *binary_values});

    const std::vector<SlotDescriptor*> slots{&text, &binary};
    OdpsArrowConverter converter(slots);
    Chunk chunk;
    chunk.append_column(ColumnHelper::create_column(text.type(), true), text.id());
    chunk.append_column(ColumnHelper::create_column(binary.type(), true), binary.id());
    auto result = converter.convert(*batch, 1, 1, &chunk);
    ASSERT_TRUE(result.ok()) << result.to_string();
    ASSERT_EQ(1, chunk.num_rows());
    EXPECT_EQ(utf8, chunk.get_column_by_slot_id(text.id())->get(0).get_slice().to_string());
    EXPECT_EQ(bytes, chunk.get_column_by_slot_id(binary.id())->get(0).get_slice().to_string());

    Chunk empty_payload;
    empty_payload.append_column(ColumnHelper::create_column(text.type(), true), text.id());
    empty_payload.append_column(ColumnHelper::create_column(binary.type(), true), binary.id());
    result = converter.convert(*batch, 2, 2, &empty_payload);
    ASSERT_TRUE(result.ok()) << result.to_string();
    ASSERT_EQ(2, empty_payload.num_rows());
    for (auto* slot : slots) {
        const auto& column = empty_payload.get_column_by_slot_id(slot->id());
        ASSERT_FALSE(column->get(0).is_null());
        EXPECT_EQ(0, column->get(0).get_slice().size);
        EXPECT_TRUE(column->get(1).is_null());
    }
}

TEST(OdpsArrowConverterTest, MaterializesCharDateTimestampAndDecimal) {
    SlotDescriptor text(
            TSlotDescriptorBuilder().id(0).column_name("s").type(TYPE_CHAR).length(10).nullable(true).build());
    SlotDescriptor date(TSlotDescriptorBuilder().id(1).column_name("d").type(TYPE_DATE).nullable(true).build());
    SlotDescriptor time(TSlotDescriptorBuilder().id(2).column_name("t").type(TYPE_DATETIME).nullable(true).build());
    SlotDescriptor decimal(TSlotDescriptorBuilder()
                                   .id(3)
                                   .column_name("n")
                                   .type(TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL64, 12, 2))
                                   .nullable(true)
                                   .build());
    arrow::StringBuilder strings;
    ASSERT_TRUE(strings.Append(" a \t  ").ok());
    ASSERT_TRUE(strings.AppendNull().ok());
    auto text_array = strings.Finish();
    ASSERT_TRUE(text_array.ok());

    arrow::Date32Builder dates;
    ASSERT_TRUE(dates.Append(-1).ok());
    ASSERT_TRUE(dates.AppendNull().ok());
    auto date_array = dates.Finish();
    ASSERT_TRUE(date_array.ok());

    const auto timestamp_type = arrow::timestamp(arrow::TimeUnit::NANO, "UTC");
    arrow::TimestampBuilder times(timestamp_type, arrow::default_memory_pool());
    ASSERT_TRUE(times.Append(-1).ok());
    ASSERT_TRUE(times.AppendNull().ok());
    auto time_array = times.Finish();
    ASSERT_TRUE(time_array.ok());

    const auto decimal_type = arrow::decimal256(30, 2);
    arrow::Decimal256Builder decimals(decimal_type);
    ASSERT_TRUE(decimals.Append(arrow::Decimal256(-1234)).ok());
    ASSERT_TRUE(decimals.AppendNull().ok());
    auto decimal_array = decimals.Finish();
    ASSERT_TRUE(decimal_array.ok());
    auto batch = arrow::RecordBatch::Make(
            arrow::schema({arrow::field("s", arrow::utf8()), arrow::field("d", arrow::date32()),
                           arrow::field("t", timestamp_type), arrow::field("n", decimal_type)}),
            2, {*text_array, *date_array, *time_array, *decimal_array});

    const std::vector<SlotDescriptor*> slots{&text, &date, &time, &decimal};
    OdpsArrowConverter converter(slots);
    Chunk chunk;
    for (auto* slot : slots) {
        chunk.append_column(ColumnHelper::create_column(slot->type(), true), slot->id());
    }
    auto result = converter.convert(*batch, 0, 2, &chunk);
    ASSERT_TRUE(result.ok()) << result.to_string();
    EXPECT_EQ(" a", chunk.get_column_by_slot_id(text.id())->get(0).get_slice().to_string());
    EXPECT_EQ("1969-12-31", chunk.get_column_by_slot_id(date.id())->get(0).get_date().to_string());
    TimestampValue expected;
    expected.from_unixtime(-1, 999999, cctz::utc_time_zone());
    EXPECT_EQ(expected, chunk.get_column_by_slot_id(time.id())->get(0).get_timestamp());
    EXPECT_EQ(-1234, chunk.get_column_by_slot_id(decimal.id())->get(0).get_int64());
    for (auto* slot : slots) {
        EXPECT_TRUE(chunk.get_column_by_slot_id(slot->id())->get(1).is_null());
    }
}

TEST(OdpsArrowConverterTest, ConvertsSlicedDateBoundsAndIgnoresNullPayloads) {
    const int32_t first = DateValue::MIN_DATE_VALUE.to_days_since_unix_epoch();
    const int32_t last = DateValue::MAX_DATE_VALUE.to_days_since_unix_epoch();
    // Mask the invalid payloads at physical indices 6 and 7, leaving the same extremes visible later.
    auto days = arrow::Buffer::FromVector<int32_t>(
            {0, first - 1, first, -1, 0, last, INT32_MIN, INT32_MAX, last + 1, INT32_MIN, INT32_MAX});
    auto validity = arrow::Buffer::FromVector<uint8_t>({0x3f, 0x07});
    auto dates = std::make_shared<arrow::Date32Array>(11, days, validity, 2);
    auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("d", arrow::date32())}), 10, {dates->Slice(1)});
    SlotDescriptor slot(TSlotDescriptorBuilder().id(0).column_name("d").type(TYPE_DATE).nullable(true).build());
    Chunk chunk;
    chunk.append_column(ColumnHelper::create_column(slot.type(), true), slot.id());
    OdpsArrowConverter converter({&slot});
    for (int offset : {0, 7, 8, 9}) {
        auto status = converter.convert(*batch, offset, 1, &chunk);
        ASSERT_TRUE(status.is_data_quality_error()) << status;
        ASSERT_EQ(0, chunk.num_rows());
    }
    auto status = converter.convert(*batch, 1, 6, &chunk);
    ASSERT_TRUE(status.ok()) << status;
    const auto& column = *chunk.get_column_by_slot_id(slot.id());
    ASSERT_EQ(6, column.size());
    EXPECT_EQ(first, column.get(0).get_date().to_days_since_unix_epoch());
    EXPECT_EQ(-1, column.get(1).get_date().to_days_since_unix_epoch());
    EXPECT_EQ(0, column.get(2).get_date().to_days_since_unix_epoch());
    EXPECT_EQ(last, column.get(3).get_date().to_days_since_unix_epoch());
    EXPECT_TRUE(column.is_null(4));
    EXPECT_TRUE(column.is_null(5));
}

TEST(OdpsArrowConverterTest, AppendsRequiredDateBlocksAndRollsBackLateOverflow) {
    arrow::Date32Builder days;
    for (int i = 0; i < 4100; ++i) {
        ASSERT_TRUE(days.Append(i - 2048).ok());
    }
    ASSERT_TRUE(days.Append(INT32_MAX).ok());
    auto dates = days.Finish();
    ASSERT_TRUE(dates.ok());
    auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("d", arrow::date32())}), 4101, {*dates});
    SlotDescriptor slot(TSlotDescriptorBuilder().id(0).column_name("d").type(TYPE_DATE).nullable(false).build());
    Chunk chunk;
    chunk.append_column(ColumnHelper::create_column(slot.type(), false), slot.id());
    OdpsArrowConverter converter({&slot});
    auto status = converter.convert(*batch, 0, 4101, &chunk, [] { return false; });
    ASSERT_TRUE(status.is_data_quality_error()) << status;
    ASSERT_EQ(0, chunk.num_rows());
    status = converter.convert(*batch, 0, 4100, &chunk, [] { return false; });
    ASSERT_TRUE(status.ok()) << status;
    const auto& column = *chunk.get_column_by_slot_id(slot.id());
    ASSERT_EQ(4100, column.size());
    for (int i = 0; i < 4100; ++i) {
        ASSERT_EQ(i - 2048, column.get(i).get_date().to_days_since_unix_epoch());
    }
}

TEST(OdpsArrowConverterTest, MaterializesDatetimeAcrossTimezoneTransitionsAndEpochBoundaries) {
    SlotDescriptor slot(TSlotDescriptorBuilder().id(0).column_name("t").type(TYPE_DATETIME).nullable(true).build());
    const auto utc = [](int year, int month, int day, int hour) {
        return cctz::convert(cctz::civil_second(year, month, day, hour), cctz::utc_time_zone())
                .time_since_epoch()
                .count();
    };
    const auto new_york_transition = utc(2021, 11, 7, 6);
    const auto shanghai_transition = utc(1991, 9, 14, 17);
    const std::array<int64_t, 7> seconds = {new_york_transition - 1,
                                            new_york_transition,
                                            shanghai_transition - 1,
                                            shanghai_transition,
                                            -1,
                                            0,
                                            static_cast<int64_t>(std::numeric_limits<int32_t>::max()) + 1};
    const std::array<std::pair<arrow::TimeUnit::type, int64_t>, 4> units = {{{arrow::TimeUnit::SECOND, 1},
                                                                             {arrow::TimeUnit::MILLI, 1000},
                                                                             {arrow::TimeUnit::MICRO, 1000000},
                                                                             {arrow::TimeUnit::NANO, 1000000000}}};
    for (const char* name : {"UTC", "America/New_York", "Asia/Shanghai"}) {
        SCOPED_TRACE(name);
        cctz::time_zone zone;
        ASSERT_TRUE(cctz::load_time_zone(name, &zone));
        for (const auto& [unit, scale] : units) {
            SCOPED_TRACE(scale);
            auto type = arrow::timestamp(unit, "UTC");
            arrow::TimestampBuilder input(type, arrow::default_memory_pool());
            ASSERT_TRUE(input.AppendNull().ok());
            for (const auto epoch_seconds : seconds) {
                ASSERT_TRUE(input.Append(epoch_seconds * scale + scale - 1).ok());
            }
            auto array = input.Finish();
            ASSERT_TRUE(array.ok()) << array.status();
            auto batch =
                    arrow::RecordBatch::Make(arrow::schema({arrow::field("t", type)}), seconds.size() + 1, {*array});
            for (const int offset : {0, 2, 3, 4}) {
                SCOPED_TRACE(offset);
                Chunk chunk;
                chunk.append_column(ColumnHelper::create_column(slot.type(), true), slot.id());
                OdpsArrowConverter converter({&slot}, nullptr, zone);
                const auto size = batch->num_rows() - offset;
                const auto status = converter.convert(*batch, offset, size, &chunk);
                ASSERT_TRUE(status.ok()) << status.to_string();
                const auto& output = chunk.get_column_by_slot_id(slot.id());
                ASSERT_EQ(size, output->size());
                for (int i = offset; i < batch->num_rows(); ++i) {
                    SCOPED_TRACE(i);
                    const auto value = output->get(i - offset);
                    if (i == 0) {
                        EXPECT_TRUE(value.is_null());
                    } else {
                        TimestampValue expected;
                        expected.from_unixtime(seconds[i - 1], (scale - 1) * 1000000 / scale, zone);
                        EXPECT_EQ(expected, value.get_timestamp());
                    }
                }
            }
        }
    }
}

TEST(OdpsArrowConverterTest, RejectsOutOfRangeDatetimeAfterValidRow) {
    SlotDescriptor slot(TSlotDescriptorBuilder().id(0).column_name("t").type(TYPE_DATETIME).nullable(true).build());
    const auto type = arrow::timestamp(arrow::TimeUnit::SECOND);
    arrow::TimestampBuilder input(type, arrow::default_memory_pool());
    ASSERT_TRUE(input.Append(0).ok());
    ASSERT_TRUE(input.Append(253402473600).ok()); // 10000-01-03 UTC, out of range in every timezone.
    auto array = input.Finish();
    ASSERT_TRUE(array.ok()) << array.status();
    SlotDescriptor id(TSlotDescriptorBuilder().id(1).column_name("id").type(TYPE_INT).nullable(true).build());
    arrow::Int32Builder ids;
    ASSERT_TRUE(ids.AppendValues({7, 8}).ok());
    auto numbers = ids.Finish();
    ASSERT_TRUE(numbers.ok());
    auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("id", arrow::int32()), arrow::field("t", type)}),
                                          2, {*numbers, *array});

    for (bool with_id : {false, true}) {
        SCOPED_TRACE(with_id);
        std::vector<SlotDescriptor*> slots;
        if (with_id) {
            slots.push_back(&id);
        }
        slots.push_back(&slot);
        Chunk chunk;
        for (auto* s : slots) {
            chunk.append_column(ColumnHelper::create_column(s->type(), true), s->id());
        }
        OdpsArrowConverter converter(slots);
        auto result = converter.convert(*batch, 0, 2, &chunk);
        ASSERT_TRUE(result.is_data_quality_error()) << result.to_string();
        for (auto* s : slots) {
            const auto* empty = down_cast<const NullableColumn*>(chunk.get_column_by_slot_id(s->id()).get());
            ASSERT_EQ(0, empty->immutable_null_column_data().size());
            ASSERT_EQ(0, empty->size());
        }

        // Reuse the same output without a caller-side reset.
        ASSERT_TRUE(converter.convert(*batch, 0, 1, &chunk).ok());
        ASSERT_EQ(1, chunk.num_rows());
        TimestampValue expected;
        expected.from_unixtime(0, 0, cctz::utc_time_zone());
        EXPECT_EQ(expected, chunk.get_column_by_slot_id(slot.id())->get(0).get_timestamp());
        if (with_id) {
            EXPECT_EQ(7, chunk.get_column_by_slot_id(id.id())->get(0).get_int32());
        }
    }
}

TEST(OdpsArrowConverterTest, UsesSliceLocalNullsForStructWithHiddenDates) {
    const auto target = TypeDescriptor::create_struct_type({"d"}, {TYPE_DATE_DESC});
    SlotDescriptor slot(TSlotDescriptorBuilder().id(0).column_name("r").type(target).nullable(true).build());
    arrow::Date32Builder dates;
    ASSERT_TRUE(dates.AppendValues({-1, INT32_MAX, 0, INT32_MAX, 1, 2, 3}).ok());
    auto values = dates.Finish();
    ASSERT_TRUE(values.ok());
    // Rows 1 and 3 hide invalid dates. The final slice contains no NULL parents.
    auto valid = arrow::Buffer::FromString(std::string(1, '\x75'));
    auto records = arrow::StructArray::Make({*values}, std::vector<std::string>{"d"}, valid, 2);
    ASSERT_TRUE(records.ok());
    auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("r", (*records)->type())}), 7, {*records});

    OdpsArrowConverter converter({&slot});
    Chunk chunk;
    chunk.append_column(ColumnHelper::create_column(slot.type(), true), slot.id());
    const auto& column = chunk.get_column_by_slot_id(slot.id());
    ASSERT_TRUE(converter.convert(*batch, 1, 4, &chunk).ok());
    ASSERT_EQ(4, column->size());
    EXPECT_TRUE(column->is_null(0));
    ASSERT_FALSE(column->is_null(1));
    EXPECT_EQ("1970-01-01", column->get(1).get_struct()[0].get_date().to_string());
    EXPECT_TRUE(column->is_null(2));
    ASSERT_FALSE(column->is_null(3));
    EXPECT_EQ("1970-01-02", column->get(3).get_struct()[0].get_date().to_string());

    chunk.reset();
    ASSERT_TRUE(converter.convert(*batch, 5, 2, &chunk).ok());
    ASSERT_EQ(2, column->size());
    ASSERT_FALSE(column->has_null());
    EXPECT_EQ("1970-01-03", column->get(0).get_struct()[0].get_date().to_string());
    EXPECT_EQ("1970-01-04", column->get(1).get_struct()[0].get_date().to_string());
}

TEST(OdpsArrowConverterTest, SkipsHiddenDatesInNullListsWithEmptyAndNonemptyRanges) {
    const auto target = TypeDescriptor::create_array_type(TYPE_DATE_DESC);
    SlotDescriptor slot(TSlotDescriptorBuilder().id(0).column_name("a").type(target).nullable(true).build());
    arrow::Date32Builder dates;
    ASSERT_TRUE(dates.AppendValues({0, INT32_MAX, 1, 2}).ok());
    auto values = dates.Finish();
    ASSERT_TRUE(values.ok());
    arrow::Int32Builder offsets;
    ASSERT_TRUE(offsets.AppendValues({0, 1, 1, 2, 2, 4}).ok());
    auto bounds = offsets.Finish();
    ASSERT_TRUE(bounds.ok());
    // [epoch], NULL (empty), NULL (invalid date), [], [epoch+1, epoch+2].
    auto valid = arrow::Buffer::FromString(std::string(1, 0x19));
    auto lists = arrow::ListArray::FromArrays(**bounds, **values, arrow::default_memory_pool(), valid, 2);
    ASSERT_TRUE(lists.ok()) << lists.status();
    auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("a", (*lists)->type())}), 5, {*lists});
    OdpsArrowConverter converter({&slot});
    Chunk chunk;
    chunk.append_column(ColumnHelper::create_column(slot.type(), true), slot.id());
    auto status = converter.convert(*batch, 0, 5, &chunk);
    ASSERT_TRUE(status.ok()) << status.to_string();
    const auto& column = chunk.get_column_by_slot_id(slot.id());
    ASSERT_EQ(5, column->size());
    EXPECT_TRUE(column->is_null(1));
    EXPECT_TRUE(column->is_null(2));
    EXPECT_FALSE(column->is_null(3));
    const auto& list = down_cast<const ArrayColumn&>(*ColumnHelper::get_data_column(column.get()));
    ASSERT_EQ(3, list.elements().size());
    for (int i = 1; i <= 4; ++i) {
        EXPECT_EQ(1, list.offsets().get_data()[i]);
    }
    EXPECT_EQ("1970-01-01", list.elements().get(0).get_date().to_string());
    EXPECT_EQ("1970-01-02", list.elements().get(1).get_date().to_string());
    EXPECT_EQ("1970-01-03", list.elements().get(2).get_date().to_string());
}

template <typename IndexBuilder>
static void check_dictionary_slice() {
    SlotDescriptor slot(TSlotDescriptorBuilder().id(0).column_name("s").string_type(16).nullable(true).build());
    arrow::StringBuilder values;
    ASSERT_TRUE(values.Append("ignored").ok());
    ASSERT_TRUE(values.Append(std::string_view("a\0b", 3)).ok());
    ASSERT_TRUE(values.AppendNull().ok());
    auto dictionary = values.Finish();
    ASSERT_TRUE(dictionary.ok());
    IndexBuilder indices;
    ASSERT_TRUE(indices.AppendValues({0, -1, 0, 1}).ok());
    ASSERT_TRUE(indices.AppendNull().ok());
    ASSERT_TRUE(indices.AppendValues({0, 2}).ok());
    auto array = indices.Finish();
    ASSERT_TRUE(array.ok());
    // Exercise both the Arrow array's own offset and the scanner's chunk offset.
    auto type = arrow::dictionary((*array)->type(), arrow::utf8());
    auto encoded = std::make_shared<arrow::DictionaryArray>(type, (*array)->Slice(1), (*dictionary)->Slice(1));
    auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("s", type)}), 6, {encoded});
    arrow::ProxyMemoryPool pool(arrow::default_memory_pool());
    OdpsArrowConverter converter({&slot}, nullptr, cctz::utc_time_zone(), &pool);
    Chunk chunk;
    chunk.append_column(ColumnHelper::create_column(slot.type(), true), slot.id());
    for (int offset : {0, 4}) {
        EXPECT_TRUE(converter.convert(*batch, offset, 2, &chunk).is_data_quality_error());
        EXPECT_EQ(0, chunk.num_rows());
        EXPECT_EQ(0, pool.bytes_allocated());
    }
    auto status = converter.convert(*batch, 1, 4, &chunk);
    ASSERT_TRUE(status.ok()) << status;
    const auto& out = chunk.get_column_by_slot_id(0);
    ASSERT_EQ(4, out->size());
    EXPECT_EQ(std::string("a\0b", 3), out->get(0).get_slice().to_string());
    EXPECT_TRUE(out->get(1).is_null()); // NULL dictionary entry
    EXPECT_TRUE(out->get(2).is_null()); // NULL index
    EXPECT_EQ(std::string("a\0b", 3), out->get(3).get_slice().to_string());
    EXPECT_EQ(0, pool.max_memory());

    SlotDescriptor required(TSlotDescriptorBuilder().id(0).column_name("s").string_type(16).nullable(false).build());
    OdpsArrowConverter strict({&required});
    Chunk nonnull;
    nonnull.append_column(ColumnHelper::create_column(required.type(), false), required.id());
    for (int offset : {2, 3}) {
        EXPECT_TRUE(strict.convert(*batch, offset, 1, &nonnull).is_data_quality_error());
        EXPECT_EQ(0, nonnull.num_rows());
    }
    ASSERT_TRUE(strict.convert(*batch, 4, 1, &nonnull).ok());
    EXPECT_EQ(std::string("a\0b", 3), nonnull.get_column_by_slot_id(0)->get(0).get_slice().to_string());
}

TEST(OdpsArrowConverterTest, DecodesOnlyRequestedDictionarySliceAndRollsBackInvalidIndices) {
    check_dictionary_slice<arrow::Int8Builder>();
}

TEST(OdpsArrowConverterTest, DecodesSlicedInt32DictionaryAndRollsBackInvalidIndices) {
    check_dictionary_slice<arrow::Int32Builder>();
}

TEST(OdpsArrowConverterTest, ChecksSignedDictionaryIndicesBeforeGatheringStrings) {
    SlotDescriptor slot(TSlotDescriptorBuilder().id(0).column_name("s").string_type(16).nullable(true).build());
    Chunk chunk;
    chunk.append_column(ColumnHelper::create_column(slot.type(), true), slot.id());
    OdpsArrowConverter converter({&slot});
    std::vector<int32_t> offsets(257, 0);
    offsets.back() = 1;
    auto values = std::make_shared<arrow::StringArray>(256, arrow::Buffer::FromVector(std::move(offsets)),
                                                       arrow::Buffer::FromString("x"));
    auto bytes = arrow::Buffer::FromVector<uint8_t>({255});
    auto convert = [&](const std::shared_ptr<arrow::Array>& indices) {
        auto type = arrow::dictionary(indices->type(), values->type());
        auto column = std::make_shared<arrow::DictionaryArray>(type, indices, values);
        auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("s", type)}), 1, {column});
        return converter.convert(*batch, 0, 1, &chunk);
    };
    EXPECT_TRUE(convert(std::make_shared<arrow::Int8Array>(1, bytes)).is_data_quality_error());
    EXPECT_EQ(0, chunk.num_rows());
    ASSERT_TRUE(convert(std::make_shared<arrow::UInt8Array>(1, bytes)).ok());
    EXPECT_EQ("x", chunk.get_column_by_slot_id(0)->get(0).get_slice().to_string());
}

TEST(OdpsArrowConverterTest, GathersOnlySelectedStringsWithoutExpandingSkewedDictionaries) {
    // Take would reserve about 2 GiB for 4 KiB of selected strings.
    constexpr int rows = 4096;
    constexpr int large = 1 << 20;
    auto bytes = arrow::Buffer::FromString(std::string(large, 'x') + "a \t");
    auto strings =
            std::make_shared<arrow::StringArray>(2, arrow::Buffer::FromVector<int32_t>({0, large, large + 1}), bytes);
    auto chars = std::make_shared<arrow::LargeStringArray>(2, arrow::Buffer::FromVector<int64_t>({0, large, large + 3}),
                                                           bytes);
    auto binary = std::make_shared<arrow::LargeBinaryArray>(
            2, arrow::Buffer::FromVector<int64_t>({0, large, large + 3}), bytes);
    auto indices = std::make_shared<arrow::Int8Array>(rows, arrow::Buffer::FromVector(std::vector<int8_t>(rows, 1)));
    SlotDescriptor s(TSlotDescriptorBuilder().id(0).column_name("s").string_type(16).nullable(true).build());
    SlotDescriptor c(TSlotDescriptorBuilder().id(1).column_name("c").type(TYPE_CHAR).length(16).nullable(true).build());
    SlotDescriptor b(TSlotDescriptorBuilder().id(2).column_name("b").type(TYPE_VARBINARY_DESC).nullable(true).build());
    Chunk chunk;
    arrow::FieldVector fields;
    arrow::ArrayVector columns;
    const arrow::ArrayVector values{strings, chars, binary};
    for (auto* slot : {&s, &c, &b}) {
        auto encoded = arrow::DictionaryArray::FromArrays(indices, values[slot->id()]);
        ASSERT_TRUE(encoded.ok());
        fields.push_back(arrow::field(std::string(slot->col_name()), (*encoded)->type()));
        columns.push_back(*encoded);
        chunk.append_column(ColumnHelper::create_column(slot->type(), true), slot->id());
    }
    auto batch = arrow::RecordBatch::Make(arrow::schema(fields), rows, columns);
    arrow::ProxyMemoryPool pool(arrow::default_memory_pool());
    arrow::CappedMemoryPool limited(&pool, 0);
    OdpsArrowConverter converter({&s, &c, &b}, nullptr, cctz::utc_time_zone(), &limited);
    auto status = converter.convert(*batch, 0, rows, &chunk);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_EQ(0, pool.max_memory());
    ASSERT_EQ(rows, chunk.num_rows());
    for (int i = 0; i < rows; ++i) {
        ASSERT_EQ("a", chunk.get_column_by_slot_id(0)->get(i).get_slice().to_string());
        ASSERT_EQ("a", chunk.get_column_by_slot_id(1)->get(i).get_slice().to_string());
        ASSERT_EQ("a \t", chunk.get_column_by_slot_id(2)->get(i).get_slice().to_string());
    }
}

TEST(OdpsArrowConverterTest, AvoidsExpandingStringsInsideDictionaryLists) {
    auto items = std::make_shared<arrow::StringBuilder>();
    arrow::ListBuilder lists(arrow::default_memory_pool(), items);
    ASSERT_TRUE(lists.Append().ok());
    ASSERT_TRUE(items->Append(std::string(32768, 'x')).ok());
    ASSERT_TRUE(lists.Append().ok());
    ASSERT_TRUE(items->Append("a").ok());
    ASSERT_TRUE(lists.AppendNull().ok());
    auto values = lists.Finish();
    ASSERT_TRUE(values.ok());
    arrow::Int8Builder indices;
    ASSERT_TRUE(indices.AppendValues({1, 2}).ok());
    ASSERT_TRUE(indices.AppendNull().ok());
    ASSERT_TRUE(indices.Append(1).ok());
    auto ids = indices.Finish();
    ASSERT_TRUE(ids.ok());
    auto encoded = arrow::DictionaryArray::FromArrays(*ids, *values);
    ASSERT_TRUE(encoded.ok());
    auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("a", (*encoded)->type())}), 4, {*encoded});
    auto type = TypeDescriptor::create_array_type(TYPE_VARCHAR_DESC);
    SlotDescriptor slot(TSlotDescriptorBuilder().id(0).column_name("a").type(type).nullable(true).build());
    Chunk chunk;
    chunk.append_column(ColumnHelper::create_column(slot.type(), true), slot.id());
    arrow::CappedMemoryPool limited(arrow::default_memory_pool(), 0);
    OdpsArrowConverter converter({&slot}, nullptr, cctz::utc_time_zone(), &limited);
    auto status = converter.convert(*batch, 0, 4, &chunk);
    ASSERT_TRUE(status.ok()) << status;
    const auto& output = chunk.get_column_by_slot_id(0);
    ASSERT_EQ(4, output->size());
    EXPECT_TRUE(output->is_null(1));
    EXPECT_TRUE(output->is_null(2));
    const auto& list = down_cast<const ArrayColumn&>(*ColumnHelper::get_data_column(output));
    ASSERT_EQ(2, list.elements().size());
    EXPECT_EQ("a", list.elements().get(0).get_slice().to_string());
    EXPECT_EQ("a", list.elements().get(1).get_slice().to_string());
}

TEST(OdpsArrowConverterTest, ChecksNestedDictionaryIndicesAndReplacementAcrossChunks) {
    auto items = std::make_shared<arrow::StringBuilder>();
    arrow::ListBuilder lists(arrow::default_memory_pool(), items);
    auto dictionary = [&](std::string_view text) {
        EXPECT_TRUE(lists.Append().ok());
        EXPECT_TRUE(items->Append(text).ok());
        return lists.Finish().ValueOrDie();
    };
    auto indices = std::make_shared<arrow::Int8Array>(4, arrow::Buffer::FromVector<int8_t>({0, 1, -1, 0}));
    auto make_batch = [&](const std::shared_ptr<arrow::Array>& values) {
        auto type = arrow::dictionary(indices->type(), values->type());
        auto encoded = std::make_shared<arrow::DictionaryArray>(type, indices, values);
        return arrow::RecordBatch::Make(arrow::schema({arrow::field("a", type)}), 4, {encoded});
    };
    auto type = TypeDescriptor::create_array_type(TYPE_VARCHAR_DESC);
    SlotDescriptor slot(TSlotDescriptorBuilder().id(0).column_name("a").type(type).nullable(true).build());
    OdpsArrowConverter converter({&slot});
    Chunk chunk;
    chunk.append_column(ColumnHelper::create_column(slot.type(), true), slot.id());
    std::weak_ptr<arrow::ArrayData> previous;
    {
        auto values = dictionary("first");
        previous = values->data();
        auto batch = make_batch(values);
        ASSERT_TRUE(converter.convert(*batch, 0, 1, &chunk).ok());
        chunk.reset();
        for (int offset : {1, 2}) {
            EXPECT_TRUE(converter.convert(*batch, offset, 1, &chunk).is_data_quality_error());
            EXPECT_EQ(0, chunk.num_rows());
        }
    }
    EXPECT_TRUE(previous.expired());
    // Invalid UTF-8 in a replacement dictionary must be revalidated even with the same schema.
    EXPECT_TRUE(converter.convert(*make_batch(dictionary("\xff")), 3, 1, &chunk).is_data_quality_error());
    EXPECT_EQ(0, chunk.num_rows());
    ASSERT_TRUE(converter.convert(*make_batch(dictionary("second")), 3, 1, &chunk).ok());
    const auto& list = down_cast<const ArrayColumn&>(*ColumnHelper::get_data_column(chunk.get_column_by_slot_id(0)));
    EXPECT_EQ("second", list.elements().get(0).get_slice().to_string());
}

TEST(OdpsArrowConverterTest, BoundsTimestampDictionaryScratchAndCancelsInsideOneMap) {
    constexpr int count = 65537;
    // One 4096-key block needs 32 KiB. Allow Arrow overhead, independent of the map size.
    constexpr int64_t max_scratch_bytes = 64 * 1024;
    arrow::TimestampBuilder timestamps(arrow::timestamp(arrow::TimeUnit::NANO), arrow::default_memory_pool());
    // Equal timestamps at different indices are true duplicates, including across block boundaries.
    ASSERT_TRUE(timestamps.AppendValues({9999, 1001, 2000, 1001}).ok());
    arrow::Int32Builder indices;
    ASSERT_TRUE(indices.Append(2).ok());
    arrow::Int32Builder values;
    for (int i = 0; i < count; ++i) {
        ASSERT_TRUE(indices.Append(i % 3).ok());
        ASSERT_TRUE(values.Append(i).ok());
    }
    auto keys = arrow::DictionaryArray::FromArrays(indices.Finish().ValueOrDie()->Slice(1),
                                                   timestamps.Finish().ValueOrDie()->Slice(1));
    ASSERT_TRUE(keys.ok());
    arrow::Int32Builder offsets;
    ASSERT_TRUE(offsets.AppendValues({0, count}).ok());
    auto data = arrow::MapArray::FromArrays(offsets.Finish().ValueOrDie(), *keys, values.Finish().ValueOrDie());
    ASSERT_TRUE(data.ok());
    auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("m", (*data)->type())}), 1, {*data});
    auto type = TypeDescriptor::create_map_type(TypeDescriptor(TYPE_DATETIME), TYPE_INT_DESC);
    SlotDescriptor slot(TSlotDescriptorBuilder().id(0).column_name("m").type(type).nullable(true).build());
    Chunk chunk;
    chunk.append_column(ColumnHelper::create_column(slot.type(), true), slot.id());
    arrow::ProxyMemoryPool pool(arrow::default_memory_pool());
    OdpsArrowConverter converter({&slot}, nullptr, cctz::utc_time_zone(), &pool);
    auto status = converter.convert(*batch, 0, 1, &chunk, [&] { return pool.max_memory() > 0; });
    EXPECT_TRUE(status.is_cancelled()) << status;
    EXPECT_EQ(0, chunk.num_rows());
    EXPECT_EQ(0, pool.bytes_allocated());
    EXPECT_LE(pool.max_memory(), max_scratch_bytes);
    ASSERT_TRUE(converter.convert(*batch, 0, 1, &chunk).ok());
    const auto& map = down_cast<const MapColumn&>(*ColumnHelper::get_data_column(chunk.get_column_by_slot_id(0)));
    ASSERT_EQ(2, map.get_map_size(0));
    EXPECT_EQ(count - 2, map.values().get(0).get_int32());
    EXPECT_EQ(count - 1, map.values().get(1).get_int32());
    EXPECT_EQ(0, pool.bytes_allocated());
    EXPECT_LE(pool.max_memory(), max_scratch_bytes);
}

TEST(OdpsArrowConverterTest, RollsBackFixedWidthDictionaryOnAllocationFailure) {
    SlotDescriptor slot(TSlotDescriptorBuilder().id(0).column_name("i").type(TYPE_INT).nullable(true).build());
    auto values = std::make_shared<arrow::Int32Array>(1, arrow::Buffer::FromVector<int32_t>({42}));
    auto indices = std::make_shared<arrow::Int8Array>(1, arrow::Buffer::FromVector<int8_t>({0}));
    auto encoded = arrow::DictionaryArray::FromArrays(indices, values);
    ASSERT_TRUE(encoded.ok());
    auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("i", (*encoded)->type())}), 1, {*encoded});
    Chunk chunk;
    chunk.append_column(ColumnHelper::create_column(slot.type(), true), slot.id());
    arrow::ProxyMemoryPool pool(arrow::default_memory_pool());
    arrow::CappedMemoryPool limited(&pool, 0);
    OdpsArrowConverter constrained({&slot}, nullptr, cctz::utc_time_zone(), &limited);
    auto failed = constrained.convert(*batch, 0, 1, &chunk);
    EXPECT_TRUE(failed.is_mem_limit_exceeded()) << failed;
    EXPECT_EQ(0, chunk.num_rows());
    EXPECT_EQ(0, pool.bytes_allocated());
}

TEST(OdpsArrowConverterTest, RejectsInvalidDictionaryOffsetsBeforeGather) {
    SlotDescriptor slot(TSlotDescriptorBuilder().id(0).column_name("s").string_type(16).nullable(true).build());
    Chunk chunk;
    chunk.append_column(ColumnHelper::create_column(slot.type(), true), slot.id());
    OdpsArrowConverter converter({&slot});
    auto indices = std::make_shared<arrow::Int32Array>(1, arrow::Buffer::FromVector<int32_t>({1}));
    auto offsets = arrow::Buffer::FromVector<int64_t>({0, 1, INT64_MAX, 2});
    auto values = std::make_shared<arrow::LargeStringArray>(3, offsets, arrow::Buffer::FromString("ab"));
    auto encoded = arrow::DictionaryArray::FromArrays(indices, values);
    ASSERT_TRUE(encoded.ok());
    auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("s", (*encoded)->type())}), 1, {*encoded});
    auto status = converter.convert(*batch, 0, 1, &chunk);
    EXPECT_TRUE(status.is_data_quality_error()) << status;
    EXPECT_EQ(0, chunk.num_rows());
}

TEST(OdpsArrowConverterTest, RejectsDictionaryExpansionBeyondArrowOffsetLimit) {
    // A single 1 MiB entry can exceed INT32_MAX when gathered into a string array.
    constexpr int rows = 2048;
    auto values = std::make_shared<arrow::StringArray>(1, arrow::Buffer::FromVector<int32_t>({0, 1 << 20}),
                                                       arrow::Buffer::FromString(std::string(1 << 20, 'x')));
    auto indices = std::make_shared<arrow::Int8Array>(rows, arrow::Buffer::FromVector(std::vector<int8_t>(rows, 0)));
    auto encoded = arrow::DictionaryArray::FromArrays(indices, values);
    ASSERT_TRUE(encoded.ok());
    auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("s", (*encoded)->type())}), rows, {*encoded});
    SlotDescriptor slot(TSlotDescriptorBuilder().id(0).column_name("s").type(TYPE_VARCHAR_DESC).nullable(true).build());
    Chunk chunk;
    chunk.append_column(ColumnHelper::create_column(slot.type(), true), slot.id());
    arrow::ProxyMemoryPool pool(arrow::default_memory_pool());
    arrow::CappedMemoryPool limited(&pool, 1024);
    OdpsArrowConverter converter({&slot}, nullptr, cctz::utc_time_zone(), &limited);
    auto status = converter.convert(*batch, 0, rows, &chunk);
    EXPECT_TRUE(status.is_data_quality_error()) << status;
    EXPECT_EQ(0, pool.max_memory());
    EXPECT_EQ(0, chunk.num_rows());
}

TEST(OdpsArrowConverterTest, RejectsNullMapKeyHiddenBehindValidDictionaryIndex) {
    // The Arrow MAP has no null indices, but its first key decodes to NULL.
    arrow::DoubleBuilder dictionary;
    ASSERT_TRUE(dictionary.AppendNull().ok());
    ASSERT_TRUE(dictionary.Append(0.0).ok());
    auto key_values = dictionary.Finish();
    ASSERT_TRUE(key_values.ok());
    auto indices = std::make_shared<arrow::Int32Array>(2, arrow::Buffer::FromVector<int32_t>({0, 1}));
    auto keys = arrow::DictionaryArray::FromArrays(indices, *key_values);
    ASSERT_TRUE(keys.ok());
    auto offsets = std::make_shared<arrow::Int32Array>(2, arrow::Buffer::FromVector<int32_t>({0, 2}));
    auto entries = arrow::MapArray::FromArrays(offsets, *keys, indices);
    ASSERT_TRUE(entries.ok()) << entries.status();
    auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("m", (*entries)->type())}), 1, {*entries});
    auto type = TypeDescriptor::create_map_type(TypeDescriptor(TYPE_DOUBLE), TYPE_INT_DESC);
    SlotDescriptor slot(TSlotDescriptorBuilder().id(0).column_name("m").type(type).nullable(true).build());
    Chunk chunk;
    chunk.append_column(ColumnHelper::create_column(slot.type(), true), slot.id());
    OdpsArrowConverter converter({&slot});
    auto status = converter.convert(*batch, 0, 1, &chunk);
    EXPECT_TRUE(status.is_data_quality_error()) << status;
    EXPECT_EQ(0, chunk.num_rows());
}

TEST(OdpsArrowConverterTest, DecodesDictionaryChildrenInSlicedList) {
    auto values = std::make_shared<arrow::DictionaryBuilder<arrow::Int32Type>>();
    arrow::ListBuilder lists(arrow::default_memory_pool(), values);
    ASSERT_TRUE(lists.Append().ok());
    ASSERT_TRUE(values->Append(42).ok());
    ASSERT_TRUE(lists.Append().ok());
    ASSERT_TRUE(values->Append(-7).ok());
    ASSERT_TRUE(values->AppendNull().ok());
    ASSERT_TRUE(values->Append(42).ok());
    auto array = lists.Finish();
    ASSERT_TRUE(array.ok()) << array.status();
    auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("a", (*array)->type())}), 2, {*array});
    auto type = TypeDescriptor::create_array_type(TYPE_INT_DESC);
    SlotDescriptor slot(TSlotDescriptorBuilder().id(0).column_name("a").type(type).nullable(true).build());
    Chunk chunk;
    chunk.append_column(ColumnHelper::create_column(slot.type(), true), slot.id());
    OdpsArrowConverter converter({&slot});
    auto status = converter.convert(*batch, 1, 1, &chunk);
    ASSERT_TRUE(status.ok()) << status;
    const auto& list = down_cast<const ArrayColumn&>(*ColumnHelper::get_data_column(chunk.get_column_by_slot_id(0)));
    ASSERT_EQ(3, list.elements().size());
    EXPECT_EQ(-7, list.elements().get(0).get_int32());
    EXPECT_TRUE(list.elements().get(1).is_null());
    EXPECT_EQ(42, list.elements().get(2).get_int32());
}

TEST(OdpsArrowConverterTest, RejectsDecimalV2BeforeWritingTheChunk) {
    auto type = arrow::decimal128(12, 2);
    arrow::Decimal128Builder values(type);
    ASSERT_TRUE(values.Append(arrow::Decimal128(123)).ok());
    auto data = values.Finish();
    ASSERT_TRUE(data.ok()) << data.status();
    auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("d", type)}), 1, {*data});
    auto target = TypeDescriptor::create_decimalv2_type(12, 2);
    SlotDescriptor slot(TSlotDescriptorBuilder().id(0).column_name("d").type(target).nullable(true).build());
    Chunk chunk;
    chunk.append_column(ColumnHelper::create_column(slot.type(), true), slot.id());
    OdpsArrowConverter converter({&slot});
    const auto status = converter.convert(*batch, 0, 1, &chunk);
    ASSERT_TRUE(status.is_not_supported()) << status;
    EXPECT_NE(std::string_view::npos, status.message().find("enable_decimal_v3"));
    EXPECT_EQ(0, chunk.num_rows());
}

TEST(OdpsArrowConverterTest, RejectsEmptyProjectionAndUnexpectedDecimalInStringField) {
    auto type = arrow::decimal128(10, 2);
    arrow::Decimal128Builder values(type);
    ASSERT_TRUE(values.Append(arrow::Decimal128(123)).ok());
    auto data = values.Finish().ValueOrDie();
    auto record = arrow::StructArray::Make({data}, {"price"}).ValueOrDie();
    auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("order", record->type())}), 1, {record});
    Chunk chunk;
    OdpsArrowConverter empty({});
    EXPECT_TRUE(empty.convert(*batch, 0, 1, &chunk).is_invalid_argument());
    auto target = TypeDescriptor::create_struct_type({"price"}, {TYPE_VARCHAR_DESC});
    SlotDescriptor slot(TSlotDescriptorBuilder().id(0).column_name("order").type(target).nullable(true).build());
    chunk.append_column(ColumnHelper::create_column(target, true), slot.id());
    OdpsArrowConverter converter({&slot});
    auto status = converter.convert(*batch, 0, 1, &chunk);
    EXPECT_FALSE(status.ok());
    EXPECT_NE(std::string::npos, status.to_string().find("order: price:")) << status;
    EXPECT_EQ(0, chunk.num_rows());
}

TEST(OdpsArrowConverterTest, MaterializesLegacyDecimalAsCatalogString) {
    SlotDescriptor slot(TSlotDescriptorBuilder().id(0).column_name("d").string_type(128).nullable(true).build());
    auto type = arrow::decimal128(38, 18);
    arrow::Decimal128Builder values(type);
    // Unscaled input and the final string returned by the Java SDK at scale 18.
    constexpr std::pair<const char*, const char*> cases[] = {
            {"0", "0"},
            {"80000000000000000000", "80"},
            {"-1234000000000000000", "-1.234"},
            {"1000000000000", "0.000001"},
            {"100000000000", "1E-7"},
            {"-123456789", "-1.23456789E-10"},
            {"120000000", "1.2E-10"},
            {"1", "1E-18"},
            {"99999999999999999999999999999999999999", "99999999999999999999.999999999999999999"},
    };
    for (const auto& [input, expected] : cases) {
        ASSERT_TRUE(values.Append(arrow::Decimal128::FromString(input).ValueOrDie()).ok());
    }
    ASSERT_TRUE(values.AppendNull().ok());
    auto array = values.Finish();
    ASSERT_TRUE(array.ok());
    auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("d", type)}), (*array)->length(), {*array});
    Chunk chunk;
    chunk.append_column(ColumnHelper::create_column(slot.type(), true), slot.id());
    OdpsArrowConverter converter({&slot});
    ASSERT_TRUE(converter.convert(*batch, 0, batch->num_rows(), &chunk).ok());
    const auto& output = chunk.get_column_by_slot_id(slot.id());
    for (size_t i = 0; i < std::size(cases); ++i) {
        EXPECT_EQ(cases[i].second, output->get(i).get_slice().to_string()) << cases[i].first;
    }
    EXPECT_TRUE(output->is_null(std::size(cases)));
    const auto* strings = ColumnHelper::get_binary_column(output.get());
    ASSERT_EQ(batch->num_rows(), strings->get_german_strings().size());

    // An unmodified wide wire type must also keep all digits when exposed as VARCHAR.
    auto wide_type = arrow::decimal256(54, 18);
    arrow::Decimal256Builder wide(wide_type);
    ASSERT_TRUE(
            wide.Append(arrow::Decimal256::FromString("1234567890123456789012345678901234567890").ValueOrDie()).ok());
    auto wide_batch =
            arrow::RecordBatch::Make(arrow::schema({arrow::field("d", wide_type)}), 1, {wide.Finish().ValueOrDie()});
    chunk.reset();
    auto status = converter.convert(*wide_batch, 0, 1, &chunk);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_EQ("1234567890123456789012.34567890123456789", output->get(0).get_slice().to_string());
    ASSERT_EQ(1, strings->get_german_strings().size());
    EXPECT_EQ(output->get(0).get_slice().to_string(), strings->get_german_strings()[0].to_string());
}

TEST(OdpsArrowConverterTest, GathersOnlyVisibleStructFieldsAcrossNullRuns) {
    constexpr int rows = 4096;
    SlotDescriptor slot(TSlotDescriptorBuilder()
                                .id(0)
                                .column_name("r")
                                .type(TypeDescriptor::create_struct_type({"name"}, {TYPE_VARCHAR_DESC}))
                                .nullable(true)
                                .build());
    arrow::StringBuilder words;
    for (int i = 0; i < rows; ++i) {
        ASSERT_TRUE(words.Append(std::to_string(i)).ok());
    }
    auto values = words.Finish();
    ASSERT_TRUE(values.ok());
    auto valid = arrow::Buffer::FromString(std::string(rows / 8, '\x55'));
    auto records = arrow::StructArray::Make({*values}, std::vector<std::string>{"NAME"}, valid, rows / 2);
    ASSERT_TRUE(records.ok());
    auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("r", (*records)->type())}), rows, {*records});
    OdpsArrowConverter converter({&slot});
    Chunk chunk;
    chunk.append_column(ColumnHelper::create_column(slot.type(), true), slot.id());
    const auto status = converter.convert(*batch, 0, rows, &chunk);
    ASSERT_TRUE(status.ok()) << status.to_string();
    const auto& column = chunk.get_column_by_slot_id(slot.id());
    ASSERT_EQ(rows, column->size());
    for (int i = 0; i < rows; i += 2) {
        ASSERT_FALSE(column->is_null(i));
        EXPECT_EQ(std::to_string(i), column->get(i).get_struct()[0].get_slice().to_string());
        EXPECT_TRUE(column->is_null(i + 1));
    }

    const auto& record = down_cast<const StructColumn&>(*ColumnHelper::get_data_column(column));
    const auto* names = ColumnHelper::get_binary_column(record.field_column_raw_ptr(0));
    ASSERT_EQ(rows, names->get_german_strings().size());
    chunk.reset();
    // A NULL parent bypasses the child's append entirely.
    ASSERT_TRUE(converter.convert(*batch, 1, 1, &chunk).ok());
    ASSERT_TRUE(column->is_null(0));
    ASSERT_EQ(1, names->get_german_strings().size());
    EXPECT_TRUE(names->get_german_strings()[0].to_string().empty());
}

TEST(OdpsArrowConverterTest, MaterializesNestedColumnsByFieldName) {
    const auto target = TypeDescriptor::create_struct_type(
            {"a", "s"}, {TypeDescriptor::create_array_type(TypeDescriptor(TYPE_INT)), TYPE_VARCHAR_DESC});
    SlotDescriptor record(TSlotDescriptorBuilder().id(0).column_name("rec").type(target).nullable(true).build());
    auto items = std::make_shared<arrow::Int32Builder>();
    arrow::ListBuilder lists(arrow::default_memory_pool(), items);
    ASSERT_TRUE(lists.Append().ok());
    ASSERT_TRUE(items->Append(7).ok());
    ASSERT_TRUE(items->AppendNull().ok());
    ASSERT_TRUE(lists.Append().ok());
    ASSERT_TRUE(lists.AppendNull().ok());
    auto arrays = lists.Finish();
    ASSERT_TRUE(arrays.ok());
    arrow::StringBuilder strings;
    ASSERT_TRUE(strings.Append("repeat").ok());
    ASSERT_TRUE(strings.AppendNull().ok());
    ASSERT_TRUE(strings.Append("repeat").ok());
    auto texts = strings.Finish();
    ASSERT_TRUE(texts.ok());
    auto records = arrow::StructArray::Make({*texts, *arrays}, std::vector<std::string>{"S", "A"});
    ASSERT_TRUE(records.ok()) << records.status();
    auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("rec", (*records)->type())}), 3, {*records});

    OdpsArrowConverter converter({&record});
    Chunk chunk;
    chunk.append_column(ColumnHelper::create_column(record.type(), true), record.id());
    auto result = converter.convert(*batch, 0, 3, &chunk);
    ASSERT_TRUE(result.ok()) << result.to_string();
    const auto& column = chunk.get_column_by_slot_id(record.id());
    ASSERT_EQ(3, column->size());
    const auto first = column->get(0);
    ASSERT_EQ(2, first.get_struct()[0].get_array().size());
    EXPECT_EQ(7, first.get_struct()[0].get_array()[0].get_int32());
    EXPECT_TRUE(first.get_struct()[0].get_array()[1].is_null());
    EXPECT_EQ("repeat", first.get_struct()[1].get_slice().to_string());
    const auto second = column->get(1);
    EXPECT_TRUE(second.get_struct()[0].get_array().empty());
    EXPECT_TRUE(second.get_struct()[1].is_null());
    const auto third = column->get(2);
    EXPECT_TRUE(third.get_struct()[0].is_null());
    EXPECT_EQ("repeat", third.get_struct()[1].get_slice().to_string());
}

TEST(OdpsArrowConverterTest, RejectsAmbiguousStructFieldNames) {
    const auto target = TypeDescriptor::create_struct_type({"a"}, {TYPE_INT_DESC});
    SlotDescriptor slot(TSlotDescriptorBuilder().id(0).column_name("rec").type(target).nullable(true).build());
    arrow::Int32Builder builder;
    ASSERT_TRUE(builder.Append(7).ok());
    auto array = builder.Finish();
    ASSERT_TRUE(array.ok()) << array.status();
    auto record = arrow::StructArray::Make({*array, *array}, std::vector<std::string>{"a", "A"});
    ASSERT_TRUE(record.ok()) << record.status();
    auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("rec", (*record)->type())}), 1, {*record});

    Chunk chunk;
    chunk.append_column(ColumnHelper::create_column(slot.type(), true), slot.id());
    OdpsArrowConverter converter({&slot});
    auto status = converter.convert(*batch, 0, 1, &chunk);
    ASSERT_TRUE(status.is_data_quality_error()) << status.to_string();
    EXPECT_NE(std::string::npos, status.to_string().find("Duplicate ODPS Arrow STRUCT field ignoring case"));
}

TEST(OdpsArrowConverterTest, MaterializesMapWithNullValueAndLastDuplicateKey) {
    const auto target = TypeDescriptor::create_map_type(TYPE_VARCHAR_DESC, TYPE_INT_DESC);
    SlotDescriptor slot(TSlotDescriptorBuilder().id(0).column_name("m").type(target).nullable(true).build());
    auto keys = std::make_shared<arrow::StringBuilder>();
    auto values = std::make_shared<arrow::Int32Builder>();
    arrow::MapBuilder maps(arrow::default_memory_pool(), keys, values);
    ASSERT_TRUE(maps.Append().ok());
    ASSERT_TRUE(keys->AppendValues({"x", "y", "x"}).ok());
    ASSERT_TRUE(values->Append(10).ok());
    ASSERT_TRUE(values->AppendNull().ok());
    ASSERT_TRUE(values->Append(11).ok());
    ASSERT_TRUE(maps.AppendNull().ok());
    ASSERT_TRUE(maps.Append().ok());
    ASSERT_TRUE(keys->AppendValues({"z", "x", "z"}).ok());
    ASSERT_TRUE(values->AppendValues({20, 21, 22}).ok());
    auto entries = maps.Finish();
    ASSERT_TRUE(entries.ok()) << entries.status();
    auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("m", (*entries)->type())}), 3, {*entries});

    OdpsArrowConverter converter({&slot}, nullptr);
    Chunk chunk;
    chunk.append_column(ColumnHelper::create_column(slot.type(), true), slot.id());
    auto result = converter.convert(*batch, 0, 3, &chunk);
    ASSERT_TRUE(result.ok()) << result.to_string();
    const auto& column = chunk.get_column_by_slot_id(slot.id());
    const auto& map = down_cast<const MapColumn&>(*ColumnHelper::get_data_column(column.get()));
    ASSERT_EQ(2, map.get_map_size(0));
    EXPECT_EQ("x", map.keys().get(0).get_slice().to_string());
    EXPECT_EQ("y", map.keys().get(1).get_slice().to_string());
    EXPECT_EQ(11, map.values().get(0).get_int32());
    EXPECT_TRUE(map.values().is_null(1));
    EXPECT_TRUE(column->get(1).is_null());
    ASSERT_EQ(2, map.get_map_size(2));
    EXPECT_EQ("z", map.keys().get(2).get_slice().to_string());
    EXPECT_EQ("x", map.keys().get(3).get_slice().to_string());
    EXPECT_EQ(22, map.values().get(2).get_int32());
    EXPECT_EQ(21, map.values().get(3).get_int32());
}

TEST(OdpsArrowConverterTest, KeepsFirstPositionAndLastValueAcrossMapSizes) {
    auto keys = std::make_shared<arrow::Int32Builder>();
    auto values = std::make_shared<arrow::Int32Builder>();
    arrow::MapBuilder maps(arrow::default_memory_pool(), keys, values);
    for (int n : {3, 4, 5, 8, 9, 3}) {
        ASSERT_TRUE(maps.Append().ok());
        for (int i = 0; i < n; ++i) {
            ASSERT_TRUE(keys->Append(i == 1 ? 8 : 7).ok());
            ASSERT_TRUE((i == n - 1 && n == 4 ? values->AppendNull() : values->Append(i)).ok());
        }
    }
    auto entries = maps.Finish();
    ASSERT_TRUE(entries.ok()) << entries.status();
    auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("m", (*entries)->type())}), 6, {*entries});
    auto type = TypeDescriptor::create_map_type(TYPE_INT_DESC, TYPE_INT_DESC);
    SlotDescriptor slot(TSlotDescriptorBuilder().id(0).column_name("m").type(type).nullable(true).build());
    Chunk chunk;
    chunk.append_column(ColumnHelper::create_column(slot.type(), true), slot.id());
    OdpsArrowConverter converter({&slot});
    auto status = converter.convert(*batch, 0, 6, &chunk);
    ASSERT_TRUE(status.ok()) << status;
    const auto& map = down_cast<const MapColumn&>(*ColumnHelper::get_data_column(chunk.get_column_by_slot_id(0)));
    int row = 0;
    for (int n : {3, 4, 5, 8, 9, 3}) {
        ASSERT_EQ(2, map.get_map_size(row));
        const int pos = 2 * row++;
        EXPECT_EQ(7, map.keys().get(pos).get_int32());
        EXPECT_EQ(8, map.keys().get(pos + 1).get_int32());
        EXPECT_EQ(1, map.values().get(pos + 1).get_int32());
        if (n == 4) {
            EXPECT_TRUE(map.values().is_null(pos));
        } else {
            EXPECT_EQ(n - 1, map.values().get(pos).get_int32());
        }
    }
}

TEST(OdpsArrowConverterTest, DistinguishesDuplicateTimestampKeysFromLossyMapKeyCollisions) {
    auto keys = std::make_shared<arrow::TimestampBuilder>(arrow::timestamp(arrow::TimeUnit::NANO),
                                                          arrow::default_memory_pool());
    auto values = std::make_shared<arrow::Int32Builder>();
    arrow::MapBuilder maps(arrow::default_memory_pool(), keys, values);
    ASSERT_TRUE(maps.Append().ok());
    ASSERT_TRUE(keys->AppendValues({1001, 2000, 1001}).ok());
    ASSERT_TRUE(values->AppendValues({10, 20, 11}).ok());
    // Force a second append after the first row has been compacted.
    for (int i = 1; i < 4096; ++i) {
        ASSERT_TRUE(maps.Append().ok());
    }
    ASSERT_TRUE(maps.Append().ok());
    ASSERT_TRUE(keys->AppendValues({-999, -1}).ok());
    ASSERT_TRUE(values->AppendValues({30, 31}).ok());
    ASSERT_TRUE(maps.Append().ok());
    ASSERT_TRUE(keys->AppendValues({1001, 2000, 1002}).ok());
    ASSERT_TRUE(values->AppendValues({40, 50, 41}).ok());
    auto entries = maps.Finish();
    ASSERT_TRUE(entries.ok()) << entries.status();
    const auto full_type = TypeDescriptor::create_map_type(TypeDescriptor(TYPE_DATETIME), TYPE_INT_DESC);
    TColumn table_column;
    table_column.__set_column_name("m");
    table_column.__set_type_desc(full_type.to_thrift());
    THdfsTable hdfs_table;
    hdfs_table.__set_columns({table_column});
    TTableDescriptor table_descriptor;
    table_descriptor.__set_hdfsTable(hdfs_table);
    ObjectPool pool;
    OdpsTableDescriptor table(table_descriptor, &pool);

    const auto& map_array = down_cast<arrow::MapArray&>(**entries);
    arrow::Int32Builder indices;
    ASSERT_TRUE(indices.AppendValues({0, 1, 2, 3, 4, 5, 6, 7}).ok());
    auto index_array = indices.Finish();
    ASSERT_TRUE(index_array.ok());
    auto encoded_keys = arrow::DictionaryArray::FromArrays(*index_array, map_array.keys());
    ASSERT_TRUE(encoded_keys.ok());
    auto encoded = arrow::MapArray::FromArrays(map_array.offsets(), *encoded_keys, map_array.items());
    ASSERT_TRUE(encoded.ok()) << encoded.status();
    // Slice the index array and exercise the non-INT32 lookup path.
    arrow::Int8Builder narrow;
    ASSERT_TRUE(narrow.AppendValues({0, 0, 1, 2, 3, 4, 5, 6, 7}).ok());
    auto sliced_indices = narrow.Finish().ValueOrDie()->Slice(1);
    auto narrow_keys = arrow::DictionaryArray::FromArrays(sliced_indices, map_array.keys());
    ASSERT_TRUE(narrow_keys.ok());
    auto narrow_map = arrow::MapArray::FromArrays(map_array.offsets(), *narrow_keys, map_array.items());
    ASSERT_TRUE(narrow_map.ok());
    for (const auto& input : {*entries, *encoded, *narrow_map}) {
        SCOPED_TRACE(input->type()->ToString());
        auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("m", input->type())}), 4098, {input});
        for (bool prune_keys : {false, true}) {
            auto target = full_type;
            if (prune_keys) {
                target.children[0] = TypeDescriptor{TYPE_UNKNOWN};
            }
            SlotDescriptor slot(TSlotDescriptorBuilder().id(0).column_name("m").type(target).nullable(true).build());
            Chunk chunk;
            chunk.append_column(ColumnHelper::create_column(slot.type(), true), slot.id());
            OdpsArrowConverter converter({&slot}, &table);
            auto status = converter.convert(*batch, 0, 4097, &chunk, [] { return false; });
            EXPECT_TRUE(status.is_data_quality_error()) << status;
            EXPECT_NE(std::string_view::npos, status.message().find("Distinct ODPS MAP timestamp keys"));
            EXPECT_EQ(0, chunk.num_rows());
            status = converter.convert(*batch, 4097, 1, &chunk);
            EXPECT_TRUE(status.is_data_quality_error()) << status;
            EXPECT_EQ(0, chunk.num_rows());

            status = converter.convert(*batch, 0, 1, &chunk);
            ASSERT_TRUE(status.ok()) << status;
            const auto& column = chunk.get_column_by_slot_id(slot.id());
            const auto& map = down_cast<const MapColumn&>(*ColumnHelper::get_data_column(column.get()));
            ASSERT_EQ(2, map.get_map_size(0));
            EXPECT_EQ(11, map.values().get(0).get_int32());
            EXPECT_EQ(20, map.values().get(1).get_int32());
        }
    }
}

TEST(OdpsArrowConverterTest, AvoidsQuadraticComparisonsForZeroFilledMapKeys) {
    // Count equality probes instead of relying on wall time or a particular hash value.
    struct CountingKeys final : NullableColumn {
        CountingKeys() : NullableColumn(BinaryColumn::create(), NullColumn::create()) {}
        int equals(size_t left, const Column& rhs, size_t right, bool safe_eq) const override {
            ++comparisons;
            return NullableColumn::equals(left, rhs, right, safe_eq);
        }
        mutable size_t comparisons = 0;
    };

    constexpr int kKeys = 128;
    auto keys = std::make_shared<arrow::StringBuilder>();
    auto values = std::make_shared<arrow::Int32Builder>();
    arrow::MapBuilder maps(arrow::default_memory_pool(), keys, values);
    ASSERT_TRUE(maps.Append().ok());
    for (int i = 1; i <= kKeys; ++i) {
        ASSERT_TRUE(keys->Append(std::string(i, '\0')).ok());
        ASSERT_TRUE(values->Append(i).ok());
    }
    ASSERT_TRUE(keys->Append(std::string(1, '\0')).ok());
    ASSERT_TRUE(values->Append(999).ok());
    auto entries = maps.Finish();
    ASSERT_TRUE(entries.ok()) << entries.status();
    auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("m", (*entries)->type())}), 1, {*entries});

    const auto target = TypeDescriptor::create_map_type(TYPE_VARCHAR_DESC, TYPE_INT_DESC);
    SlotDescriptor slot(TSlotDescriptorBuilder().id(0).column_name("m").type(target).nullable(true).build());
    Chunk chunk;
    auto column = ColumnHelper::create_column(slot.type(), true);
    auto* map = down_cast<MapColumn*>(ColumnHelper::get_data_column(column.get()));
    map->keys_column().reset(new CountingKeys());
    chunk.append_column(std::move(column), slot.id());
    OdpsArrowConverter converter({&slot}, nullptr);
    auto status = converter.convert(*batch, 0, 1, &chunk);
    ASSERT_TRUE(status.ok()) << status.to_string();
    ASSERT_EQ(kKeys, map->get_map_size(0));
    const auto& output_keys = down_cast<CountingKeys&>(map->keys());
    EXPECT_LT(output_keys.comparisons, 8 * kKeys);
    for (int i = 0; i < kKeys; ++i) {
        EXPECT_EQ(std::string(i + 1, '\0'), output_keys.get(i).get_slice().to_string());
        EXPECT_EQ(i == 0 ? 999 : i + 1, map->values().get(i).get_int32());
    }
}

TEST(OdpsArrowConverterTest, RollsBackCancellationBetweenMapKeyAndValueCompaction) {
    const auto target = TypeDescriptor::create_map_type(TYPE_INT_DESC, TYPE_INT_DESC);
    SlotDescriptor slot(TSlotDescriptorBuilder().id(0).column_name("m").type(target).nullable(true).build());
    auto keys = std::make_shared<arrow::Int32Builder>();
    auto values = std::make_shared<arrow::Int32Builder>();
    arrow::MapBuilder maps(arrow::default_memory_pool(), keys, values);
    ASSERT_TRUE(maps.Append().ok());
    constexpr int kEntries = 10000;
    for (int i = 0; i < kEntries; ++i) {
        ASSERT_TRUE(keys->Append(i % 2).ok());
        ASSERT_TRUE(values->Append(i).ok());
    }
    auto entries = maps.Finish();
    ASSERT_TRUE(entries.ok()) << entries.status();
    auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("m", (*entries)->type())}), 1, {*entries});
    Chunk chunk;
    chunk.append_column(ColumnHelper::create_column(slot.type(), true), slot.id());
    OdpsArrowConverter converter({&slot});
    const auto& map = down_cast<const MapColumn&>(*ColumnHelper::get_data_column(chunk.get_column_by_slot_id(0).get()));
    auto status = converter.convert(*batch, 0, 1, &chunk,
                                    [&] { return map.keys().size() == 2 && map.values().size() == kEntries; });
    ASSERT_TRUE(status.is_cancelled()) << status;
    EXPECT_EQ(0, chunk.num_rows());
    EXPECT_EQ(0, map.keys().size());
    EXPECT_EQ(0, map.values().size());
    status = converter.convert(*batch, 0, 1, &chunk);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(2, map.get_map_size(0));
    EXPECT_EQ(kEntries - 2, map.values().get(0).get_int32());
    EXPECT_EQ(kEntries - 1, map.values().get(1).get_int32());
}

TEST(OdpsArrowConverterTest, PreservesSkewedMapsAndLateDuplicateUpdates) {
    constexpr int kRows = 4096;
    constexpr int kWide = 50000;
    const auto target = TypeDescriptor::create_map_type(TYPE_INT_DESC, TYPE_INT_DESC);
    SlotDescriptor slot(TSlotDescriptorBuilder().id(0).column_name("m").type(target).nullable(true).build());
    for (int wide_row : {0, kRows - 1}) {
        SCOPED_TRACE(wide_row);
        auto keys = std::make_shared<arrow::Int32Builder>();
        auto values = std::make_shared<arrow::Int32Builder>();
        arrow::MapBuilder maps(arrow::default_memory_pool(), keys, values);
        for (int row = 0; row < kRows; ++row) {
            ASSERT_TRUE(maps.Append().ok());
            for (int key = 0; key < (row == wide_row ? kWide : 2); ++key) {
                ASSERT_TRUE(keys->Append(key).ok());
                ASSERT_TRUE(values->Append(row * kWide + key).ok());
            }
        }
        // Duplicates in the last two rows must not change the earlier rows.
        ASSERT_TRUE(maps.Append().ok());
        ASSERT_TRUE(keys->AppendValues({7, 8, 7, 7}).ok());
        ASSERT_TRUE(values->AppendValues({10, 20, 30, 40}).ok());
        ASSERT_TRUE(maps.Append().ok());
        ASSERT_TRUE(keys->AppendValues({8, 8}).ok());
        ASSERT_TRUE(values->AppendValues({50, 60}).ok());
        auto entries = maps.Finish();
        ASSERT_TRUE(entries.ok()) << entries.status();
        auto batch =
                arrow::RecordBatch::Make(arrow::schema({arrow::field("m", (*entries)->type())}), kRows + 2, {*entries});
        OdpsArrowConverter converter({&slot}, nullptr);
        Chunk chunk;
        chunk.append_column(ColumnHelper::create_column(slot.type(), true), slot.id());
        const int rows = kRows + 2;
        // Cancel with a partially populated map and then reuse the same binding.
        int checks = 0;
        auto interrupted = converter.convert(*batch, 0, rows, &chunk, [&] { return ++checks == 3; });
        ASSERT_TRUE(interrupted.is_cancelled()) << interrupted;
        EXPECT_EQ(0, chunk.num_rows());
        // Let both children finish, then stop during key hashing.
        interrupted = converter.convert(*batch, 0, rows, &chunk, [&] { return converter.scratch_bytes() > 0; });
        ASSERT_TRUE(interrupted.is_cancelled()) << interrupted;
        EXPECT_EQ(0, chunk.num_rows());
        auto status = converter.convert(*batch, 0, rows, &chunk, [] { return false; });
        EXPECT_GT(converter.scratch_bytes(), 0);
        ASSERT_TRUE(status.ok()) << status.to_string();
        const auto& column = chunk.get_column_by_slot_id(slot.id());
        const auto& map = down_cast<const MapColumn&>(*ColumnHelper::get_data_column(column.get()));
        ASSERT_EQ(rows, map.size());
        ASSERT_EQ(kWide + 2 * (kRows - 1) + 3, map.keys().size());
        ASSERT_EQ(map.keys().size(), map.values().size());
        int pos = 0;
        for (int row = 0; row < kRows; ++row) {
            ASSERT_EQ(pos, map.offsets().get_data()[row]);
            for (int key = 0; key < (row == wide_row ? kWide : 2); ++key, ++pos) {
                ASSERT_EQ(key, map.keys().get(pos).get_int32());
                ASSERT_EQ(row * kWide + key, map.values().get(pos).get_int32());
            }
        }
        EXPECT_EQ(pos, map.offsets().get_data()[kRows]);
        EXPECT_EQ(pos + 2, map.offsets().get_data()[kRows + 1]);
        EXPECT_EQ(pos + 3, map.offsets().get_data().back());
        EXPECT_EQ(7, map.keys().get(pos).get_int32());
        EXPECT_EQ(40, map.values().get(pos).get_int32());
        EXPECT_EQ(8, map.keys().get(pos + 1).get_int32());
        EXPECT_EQ(20, map.values().get(pos + 1).get_int32());
        EXPECT_EQ(8, map.keys().get(pos + 2).get_int32());
        EXPECT_EQ(60, map.values().get(pos + 2).get_int32());
    }
}

TEST(OdpsArrowConverterTest, MatchesJavaFloatingKeyEqualityEvenWhenPruned) {
    auto verify = []<typename ArrowBuilder, typename Float>(LogicalType type) {
        const auto full_type = TypeDescriptor::create_map_type(TypeDescriptor(type), TYPE_INT_DESC);
        auto keys = std::make_shared<ArrowBuilder>();
        auto values = std::make_shared<arrow::Int32Builder>();
        arrow::MapBuilder maps(arrow::default_memory_pool(), keys, values);
        constexpr Float infinity = std::numeric_limits<Float>::infinity();
        const std::array special_keys{std::numeric_limits<Float>::quiet_NaN(), infinity, -infinity, Float{0},
                                      -Float{0}};
        for (Float key : special_keys) {
            ASSERT_TRUE(maps.Append().ok());
            ASSERT_TRUE(keys->Append(key).ok());
            ASSERT_TRUE(values->Append(10).ok());
        }
        ASSERT_TRUE(maps.Append().ok());
        const Float nan = std::numeric_limits<Float>::quiet_NaN();
        ASSERT_TRUE(keys->AppendValues({nan, Float{0}, -Float{0}, -nan}).ok());
        ASSERT_TRUE(values->AppendValues({11, 22, 33, 44}).ok());
        auto entries = maps.Finish();
        ASSERT_TRUE(entries.ok()) << entries.status();
        const auto valid_row = special_keys.size();
        auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("m", (*entries)->type())}), valid_row + 1,
                                              {*entries});

        TColumn table_column;
        table_column.__set_column_name("m");
        table_column.__set_type_desc(full_type.to_thrift());
        THdfsTable hdfs_table;
        hdfs_table.__set_columns({table_column});
        TTableDescriptor table_descriptor;
        table_descriptor.__set_hdfsTable(hdfs_table);
        ObjectPool pool;
        OdpsTableDescriptor table(table_descriptor, &pool);

        for (bool prune_keys : {false, true}) {
            auto target = full_type;
            if (prune_keys) {
                target.children[0] = TypeDescriptor{TYPE_UNKNOWN};
            }
            SlotDescriptor slot(TSlotDescriptorBuilder().id(0).column_name("m").type(target).nullable(true).build());
            OdpsArrowConverter converter({&slot}, &table);
            for (size_t row = 0; row < special_keys.size(); ++row) {
                Chunk chunk;
                chunk.append_column(ColumnHelper::create_column(slot.type(), true), slot.id());
                const auto status = converter.convert(*batch, row, 1, &chunk);
                ASSERT_TRUE(status.ok()) << status.to_string();
            }

            Chunk chunk;
            chunk.append_column(ColumnHelper::create_column(slot.type(), true), slot.id());
            const auto status = converter.convert(*batch, valid_row, 1, &chunk);
            ASSERT_TRUE(status.ok()) << status.to_string();
            const auto& column = *chunk.get_column_by_slot_id(slot.id());
            const auto& map = down_cast<const MapColumn&>(*ColumnHelper::get_data_column(&column));
            ASSERT_EQ(3, map.get_map_size(0));
            if (!prune_keys) {
                const Float first = type == TYPE_FLOAT ? map.keys().get(0).get_float() : map.keys().get(0).get_double();
                EXPECT_TRUE(std::isnan(first));
                EXPECT_EQ(std::signbit(nan), std::signbit(first));
            }
            EXPECT_EQ(44, map.values().get(0).get_int32());
            EXPECT_EQ(22, map.values().get(1).get_int32());
            EXPECT_EQ(33, map.values().get(2).get_int32());
        }
    };
    verify.operator()<arrow::FloatBuilder, float>(TYPE_FLOAT);
    verify.operator()<arrow::DoubleBuilder, double>(TYPE_DOUBLE);
}

TEST(OdpsArrowConverterTest, MaterializesEitherSideOfPrunedMapWithDuplicateKeys) {
    const auto full_type = TypeDescriptor::create_map_type(TYPE_VARCHAR_DESC, TYPE_INT_DESC);
    auto keys = std::make_shared<arrow::StringBuilder>();
    auto values = std::make_shared<arrow::Int32Builder>();
    arrow::MapBuilder maps(arrow::default_memory_pool(), keys, values);
    ASSERT_TRUE(maps.Append().ok());
    ASSERT_TRUE(keys->AppendValues({"x", "y", "x"}).ok());
    ASSERT_TRUE(values->Append(10).ok());
    ASSERT_TRUE(values->AppendNull().ok());
    ASSERT_TRUE(values->Append(11).ok());
    ASSERT_TRUE(maps.AppendNull().ok());
    ASSERT_TRUE(maps.Append().ok());
    ASSERT_TRUE(keys->Append("x").ok());
    ASSERT_TRUE(values->Append(30).ok());
    auto entries = maps.Finish();
    ASSERT_TRUE(entries.ok()) << entries.status();
    auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("m", (*entries)->type())}), 3, {*entries});

    TColumn table_column;
    table_column.__set_column_name("m");
    table_column.__set_type_desc(full_type.to_thrift());
    THdfsTable hdfs_table;
    hdfs_table.__set_columns({table_column});
    TTableDescriptor table_descriptor;
    table_descriptor.__set_hdfsTable(hdfs_table);
    ObjectPool pool;
    OdpsTableDescriptor table(table_descriptor, &pool);

    for (size_t pruned_side : {0, 1}) {
        auto target = full_type;
        target.children[pruned_side] = TypeDescriptor{TYPE_UNKNOWN};
        SlotDescriptor slot(TSlotDescriptorBuilder().id(0).column_name("m").type(target).nullable(true).build());
        Chunk chunk;
        chunk.append_column(ColumnHelper::create_column(slot.type(), true), slot.id());
        OdpsArrowConverter converter({&slot}, &table);
        auto status = converter.convert(*batch, 0, 3, &chunk);
        ASSERT_TRUE(status.ok()) << status.to_string();
        const auto& column = *chunk.get_column_by_slot_id(slot.id());
        EXPECT_TRUE(column.is_null(1));
        const auto& map = down_cast<const MapColumn&>(*ColumnHelper::get_data_column(&column));
        EXPECT_EQ(0, map.offsets().get_data()[0]);
        EXPECT_EQ(2, map.offsets().get_data()[1]);
        EXPECT_EQ(2, map.offsets().get_data()[2]);
        EXPECT_EQ(3, map.offsets().get_data()[3]);
        const auto& pruned = pruned_side == 0 ? map.keys() : map.values();
        EXPECT_TRUE(pruned.is_null(0));
        EXPECT_TRUE(pruned.is_null(1));
        EXPECT_TRUE(pruned.is_null(2));
        if (pruned_side == 0) {
            EXPECT_EQ(11, map.values().get(0).get_int32());
            EXPECT_TRUE(map.values().is_null(1));
            EXPECT_EQ(30, map.values().get(2).get_int32());
        } else {
            EXPECT_EQ("x", map.keys().get(0).get_slice().to_string());
            EXPECT_EQ("y", map.keys().get(1).get_slice().to_string());
            EXPECT_EQ("x", map.keys().get(2).get_slice().to_string());
        }
    }
}

TEST(OdpsArrowConverterTest, PrunedMapKeepsAbsoluteOffsetsAcrossNullRunsInNestedLists) {
    auto keys = std::make_shared<arrow::StringBuilder>();
    auto values = std::make_shared<arrow::StringBuilder>();
    arrow::MapBuilder maps(arrow::default_memory_pool(), keys, values);
    // Force a nonzero prefix in both the output and the scratch-key column before deduplication.
    for (auto value : {"prefix", "gap", "single", "duplicate", "tail"}) {
        ASSERT_TRUE(maps.Append().ok());
        ASSERT_TRUE(keys->Append("k").ok());
        ASSERT_TRUE(values->Append(value).ok());
        if (std::string_view(value) == "duplicate") {
            ASSERT_TRUE(keys->Append("z").ok());
            ASSERT_TRUE(values->AppendNull().ok());
            ASSERT_TRUE(keys->Append("k").ok());
            ASSERT_TRUE(values->Append("middle").ok());
            ASSERT_TRUE(keys->Append("k").ok());
            ASSERT_TRUE(values->Append("last").ok());
        }
    }
    auto entries = maps.Finish();
    ASSERT_TRUE(entries.ok());
    auto valid = arrow::Buffer::FromString(std::string(1, 0x1d));
    auto records = arrow::StructArray::Make({*entries}, std::vector<std::string>{"ATTRS"}, valid, 1);
    ASSERT_TRUE(records.ok());
    arrow::Int32Builder offsets;
    ASSERT_TRUE(offsets.AppendValues({0, 2, 5}).ok());
    auto bounds = offsets.Finish();
    ASSERT_TRUE(bounds.ok());
    auto lists = arrow::ListArray::FromArrays(**bounds, **records);
    ASSERT_TRUE(lists.ok());
    auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("r", (*lists)->type())}), 2, {*lists});

    const auto full_type = TypeDescriptor::create_array_type(TypeDescriptor::create_struct_type(
            {"attrs"}, {TypeDescriptor::create_map_type(TYPE_VARCHAR_DESC, TYPE_VARCHAR_DESC)}));
    TColumn original;
    original.__set_column_name("r");
    original.__set_type_desc(full_type.to_thrift());
    THdfsTable hdfs;
    hdfs.__set_columns({original});
    TTableDescriptor desc;
    desc.__set_hdfsTable(hdfs);
    ObjectPool pool;
    OdpsTableDescriptor table(desc, &pool);

    for (bool prune : {false, true}) {
        auto target = full_type;
        if (prune) {
            target.children[0].children[0].children[0] = TypeDescriptor{TYPE_UNKNOWN};
        }
        SlotDescriptor slot(TSlotDescriptorBuilder().id(0).column_name("r").type(target).nullable(true).build());
        OdpsArrowConverter converter({&slot}, &table);
        for (int pass = 0; pass < 2; ++pass) {
            Chunk chunk;
            chunk.append_column(ColumnHelper::create_column(slot.type(), true), slot.id());
            auto status = converter.convert(*batch, 0, 2, &chunk);
            ASSERT_TRUE(status.ok()) << status.to_string();
            const auto& column = chunk.get_column_by_slot_id(slot.id());
            const auto& array = down_cast<const ArrayColumn&>(*ColumnHelper::get_data_column(column.get()));
            ASSERT_EQ(5, array.elements().size());
            ASSERT_TRUE(array.elements().is_null(1));
            const auto& fields = down_cast<const StructColumn&>(*ColumnHelper::get_data_column(&array.elements()));
            const auto& map = down_cast<const MapColumn&>(*ColumnHelper::get_data_column(fields.fields()[0].get()));
            ASSERT_EQ(5, map.size());
            ASSERT_EQ(5, map.keys().size());
            ASSERT_EQ(5, map.values().size());
            EXPECT_EQ(0, map.get_map_size(1));
            EXPECT_EQ(2, map.get_map_size(3));
            EXPECT_EQ("prefix", map.values().get(0).get_slice().to_string());
            EXPECT_EQ("single", map.values().get(1).get_slice().to_string());
            EXPECT_EQ("last", map.values().get(2).get_slice().to_string());
            EXPECT_TRUE(map.values().is_null(3));
            EXPECT_EQ("tail", map.values().get(4).get_slice().to_string());
            EXPECT_EQ(prune, map.keys().is_null(2));
            if (!prune) {
                EXPECT_EQ("z", map.keys().get(3).get_slice().to_string());
            }
        }
    }
}

TEST(OdpsArrowConverterTest, DeduplicatesPrunedKeysAcrossHashBlocksAndReusesScratchOnSlices) {
    constexpr int kKeys = 8193;
    auto keys = std::make_shared<arrow::Int32Builder>();
    auto values = std::make_shared<arrow::Int32Builder>();
    arrow::MapBuilder maps(arrow::default_memory_pool(), keys, values);
    ASSERT_TRUE(maps.Append().ok());
    ASSERT_TRUE(keys->Append(42).ok());
    ASSERT_TRUE(values->Append(-1).ok());
    ASSERT_TRUE(maps.Append().ok());
    for (int i = 0; i < kKeys; ++i) {
        ASSERT_TRUE(keys->Append(i).ok());
        ASSERT_TRUE(values->Append(i).ok());
    }
    // The replacements occur in a different hash block from the original keys.
    ASSERT_TRUE(keys->AppendValues({0, 4095, 4096, 0}).ok());
    ASSERT_TRUE(values->AppendValues({10, 20, 30}).ok());
    ASSERT_TRUE(values->AppendNull().ok());
    ASSERT_TRUE(maps.Append().ok());
    ASSERT_TRUE(keys->AppendValues({0, 0}).ok());
    ASSERT_TRUE(values->AppendValues({11, 12}).ok());
    auto entries = maps.Finish().ValueOrDie();
    auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("m", entries->type())}), 3, {entries});

    auto target = TypeDescriptor::create_map_type(TYPE_INT_DESC, TYPE_INT_DESC);
    TColumn column;
    column.__set_column_name("m");
    column.__set_type_desc(target.to_thrift());
    THdfsTable hdfs;
    hdfs.__set_columns({column});
    TTableDescriptor desc;
    desc.__set_hdfsTable(hdfs);
    ObjectPool pool;
    OdpsTableDescriptor table(desc, &pool);
    target.children[0] = TypeDescriptor{TYPE_UNKNOWN};
    SlotDescriptor slot(TSlotDescriptorBuilder().id(0).column_name("m").type(target).nullable(true).build());
    Chunk chunk;
    chunk.append_column(ColumnHelper::create_column(target, true), slot.id());
    OdpsArrowConverter converter({&slot}, &table);
    for (int offset : {1, 2, 1}) {
        SCOPED_TRACE(offset);
        chunk.reset();
        auto status = converter.convert(*batch, offset, 1, &chunk, [] { return false; });
        ASSERT_TRUE(status.ok()) << status;
        const auto& map =
                down_cast<const MapColumn&>(*ColumnHelper::get_data_column(chunk.get_column_by_slot_id(0).get()));
        ASSERT_EQ(offset == 1 ? kKeys : 1, map.get_map_size(0));
        ASSERT_EQ(map.keys().size(), map.values().size());
        EXPECT_TRUE(map.keys().is_null(0));
        if (offset == 2) {
            EXPECT_EQ(12, map.values().get(0).get_int32());
            continue;
        }
        EXPECT_TRUE(map.values().is_null(0));
        for (int i = 1; i < kKeys; ++i) {
            const int expected = i == 4095 ? 20 : i == 4096 ? 30 : i;
            ASSERT_EQ(expected, map.values().get(i).get_int32()) << i;
        }
    }
}

TEST(OdpsArrowConverterTest, RollsBackAllColumnsAfterNestedConversionErrorAndReusesBinding) {
    arrow::Int64Builder ids;
    ASSERT_TRUE(ids.AppendValues({11, 12, 13}).ok());
    auto dates = std::make_shared<arrow::Date32Builder>();
    arrow::ListBuilder lists(arrow::default_memory_pool(), dates);
    for (int day : {0, std::numeric_limits<int32_t>::max(), 1}) {
        ASSERT_TRUE(lists.Append().ok());
        ASSERT_TRUE(dates->Append(day).ok());
    }
    auto record = arrow::StructArray::Make({lists.Finish().ValueOrDie()}, {"days"}).ValueOrDie();
    auto schema = arrow::schema({arrow::field("id", arrow::int64()), arrow::field("event", record->type())});
    auto batch = arrow::RecordBatch::Make(schema, 3, {ids.Finish().ValueOrDie(), record});
    auto target = TypeDescriptor::create_struct_type({"days"}, {TypeDescriptor::create_array_type(TYPE_DATE_DESC)});
    SlotDescriptor id(TSlotDescriptorBuilder().id(0).column_name("id").type(TYPE_BIGINT).nullable(false).build());
    SlotDescriptor event(TSlotDescriptorBuilder().id(1).column_name("event").type(target).nullable(true).build());
    Chunk chunk;
    chunk.append_column(ColumnHelper::create_column(id.type(), false), id.id());
    chunk.append_column(ColumnHelper::create_column(target, true), event.id());
    OdpsArrowConverter converter({&id, &event});
    auto status = converter.convert(*batch, 0, 3, &chunk);
    ASSERT_TRUE(status.is_data_quality_error()) << status;
    EXPECT_NE(std::string::npos, status.to_string().find("event: days: ARRAY element:")) << status;
    EXPECT_EQ(0, chunk.get_column_by_slot_id(0)->size());
    EXPECT_EQ(0, chunk.get_column_by_slot_id(1)->size());

    // Do not reset the chunk here. The failed conversion must have cleaned nested offsets too.
    status = converter.convert(*batch, 2, 1, &chunk);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(1, chunk.num_rows());
    EXPECT_EQ(13, chunk.get_column_by_slot_id(0)->get(0).get_int64());
    const auto& row =
            down_cast<const StructColumn&>(*ColumnHelper::get_data_column(chunk.get_column_by_slot_id(1).get()));
    const auto& list = down_cast<const ArrayColumn&>(*ColumnHelper::get_data_column(row.fields()[0].get()));
    ASSERT_EQ(1, list.elements().size());
    EXPECT_EQ("1970-01-02", list.elements().get(0).get_date().to_string());
}

TEST(OdpsArrowConverterTest, ChecksDecimal128PrecisionBeforeNarrowingOnSlices) {
    auto verify = []<typename T>(LogicalType type, int precision) {
        SCOPED_TRACE(precision);
        const auto target = TypeDescriptor::create_decimalv3_type(type, precision, 2);
        SlotDescriptor slot(TSlotDescriptorBuilder().id(0).column_name("n").type(target).nullable(true).build());
        const auto source = arrow::decimal128(38, 2);
        int128_t limit = 1;
        for (int i = 0; i < precision; ++i) {
            limit *= 10;
        }
        // Unaligned storage, nonzero Arrow offset, and a NULL hiding an out-of-range payload.
        // The last value would wrap to 1 if narrowed before checking the high word.
        const std::array<int128_t, 7> raw{0, limit, 1 - limit, limit, limit - 1, -limit, (int128_t{1} << 64) + 1};
        std::string bytes(1, 0);
        bytes.append(reinterpret_cast<const char*>(raw.data()), sizeof(raw));
        auto data = arrow::SliceBuffer(arrow::Buffer::FromString(std::move(bytes)), 1);
        auto valid = arrow::Buffer::FromString(std::string(1, 0x77));
        auto array = arrow::MakeArray(arrow::ArrayData::Make(source, 7, {valid, data}, 1))->Slice(1);
        auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("n", source)}), 6, {array});
        OdpsArrowConverter converter({&slot});
        Chunk chunk;
        chunk.append_column(ColumnHelper::create_column(slot.type(), true), slot.id());
        auto status = converter.convert(*batch, 1, 3, &chunk);
        ASSERT_TRUE(status.ok()) << status.to_string();
        const auto& column = chunk.get_column_by_slot_id(slot.id());
        ASSERT_EQ(3, column->size());
        EXPECT_EQ(1 - limit, column->get(0).get<T>());
        EXPECT_TRUE(column->is_null(1));
        EXPECT_EQ(limit - 1, column->get(2).get<T>());
        for (int offset : {0, 4, 5}) {
            if (offset == 5 && type == TYPE_DECIMAL128) {
                continue;
            }
            chunk.reset();
            status = converter.convert(*batch, offset, 1, &chunk);
            EXPECT_TRUE(status.is_data_quality_error()) << status.to_string();
            EXPECT_NE(std::string::npos, status.to_string().find("ODPS Arrow decimal exceeds StarRocks precision"));
            EXPECT_EQ(0, chunk.num_rows());
        }
    };
    verify.operator()<int32_t>(TYPE_DECIMAL32, 9);
    verify.operator()<int64_t>(TYPE_DECIMAL64, 12);
    verify.operator()<int64_t>(TYPE_DECIMAL64, 18);
    verify.operator()<int128_t>(TYPE_DECIMAL128, 38);
}

TEST(OdpsArrowConverterTest, AppendsDecimal64AfterNullParentGap) {
    const auto target =
            TypeDescriptor::create_struct_type({"n"}, {TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL64, 12, 2)});
    SlotDescriptor slot(TSlotDescriptorBuilder().id(0).column_name("r").type(target).nullable(true).build());
    arrow::Decimal128Builder values(arrow::decimal128(20, 2));
    for (int64_t value : {123LL, 1000000000000LL, -456LL}) {
        ASSERT_TRUE(values.Append(arrow::Decimal128(value)).ok());
    }
    auto decimals = values.Finish();
    ASSERT_TRUE(decimals.ok()) << decimals.status();
    auto valid = arrow::Buffer::FromString(std::string(1, 0x05));
    auto records = arrow::StructArray::Make({*decimals}, std::vector<std::string>{"n"}, valid, 1);
    ASSERT_TRUE(records.ok()) << records.status();
    auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("r", (*records)->type())}), 3, {*records});
    OdpsArrowConverter converter({&slot});
    Chunk chunk;
    chunk.append_column(ColumnHelper::create_column(slot.type(), true), slot.id());
    auto status = converter.convert(*batch, 0, 3, &chunk);
    ASSERT_TRUE(status.ok()) << status.to_string();
    const auto& column = chunk.get_column_by_slot_id(slot.id());
    ASSERT_EQ(3, column->size());
    EXPECT_EQ(123, column->get(0).get_struct()[0].get_int64());
    EXPECT_TRUE(column->is_null(1));
    EXPECT_EQ(-456, column->get(2).get_struct()[0].get_int64());
}

TEST(OdpsArrowConverterTest, AcceptsDecimal256StorageWithinSupportedPrecision) {
    const auto target = TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL128, 30, 2);
    SlotDescriptor slot(TSlotDescriptorBuilder().id(0).column_name("n").type(target).nullable(true).build());
    const auto source = arrow::decimal256(30, 2);
    arrow::Decimal256Builder values(source);
    auto value = arrow::Decimal256::FromString("-100000000000000000001");
    ASSERT_TRUE(value.ok());
    ASSERT_TRUE(values.Append(*value).ok());
    auto array = values.Finish();
    ASSERT_TRUE(array.ok());
    auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("n", source)}), 1, {*array});
    Chunk chunk;
    chunk.append_column(ColumnHelper::create_column(slot.type(), true), slot.id());
    OdpsArrowConverter converter({&slot});
    ASSERT_TRUE(converter.convert(*batch, 0, 1, &chunk).ok());
    const int128_t expected = -static_cast<int128_t>(10000000000LL) * 10000000000LL - 1;
    EXPECT_EQ(expected, chunk.get_column_by_slot_id(slot.id())->get(0).get_int128());
}

TEST(OdpsArrowConverterTest, RejectsWideArrowDecimalSchema) {
    const auto target = TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL128, 38, 18);
    SlotDescriptor slot(TSlotDescriptorBuilder().id(0).column_name("n").type(target).nullable(true).build());
    const auto source = arrow::decimal256(54, 18);
    arrow::Decimal256Builder values(source);
    ASSERT_TRUE(values.Append(arrow::Decimal256(1)).ok());
    auto array = values.Finish();
    ASSERT_TRUE(array.ok()) << array.status();
    auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("n", source)}), 1, {*array});

    Chunk chunk;
    chunk.append_column(ColumnHelper::create_column(slot.type(), true), slot.id());
    OdpsArrowConverter converter({&slot});
    auto status = converter.convert(*batch, 0, 1, &chunk);
    EXPECT_TRUE(status.is_data_quality_error()) << status.to_string();
    EXPECT_NE(std::string::npos, status.to_string().find("ODPS decimal precision exceeds 38"));
}

TEST(OdpsArrowConverterTest, RejectsOverflowInDecimal128BulkCopy) {
    const auto target = TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL128, 38, 0);
    SlotDescriptor slot(TSlotDescriptorBuilder().id(0).column_name("n").type(target).nullable(true).build());
    const auto source = arrow::decimal128(38, 0);
    arrow::Decimal128Builder values(source);
    auto limit = arrow::Decimal128::FromString("100000000000000000000000000000000000000");
    ASSERT_TRUE(limit.ok()) << limit.status();
    ASSERT_TRUE(values.Append(*limit).ok());
    auto array = values.Finish();
    ASSERT_TRUE(array.ok()) << array.status();
    auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("n", source)}), 1, {*array});

    Chunk chunk;
    chunk.append_column(ColumnHelper::create_column(slot.type(), true), slot.id());
    OdpsArrowConverter converter({&slot});
    auto status = converter.convert(*batch, 0, 1, &chunk);
    EXPECT_TRUE(status.is_data_quality_error()) << status.to_string();
    EXPECT_NE(std::string::npos, status.to_string().find("ODPS Arrow decimal exceeds StarRocks precision"));
}

TEST(OdpsArrowConverterTest, RescalesOnlyExactDecimalsWithinTargetPrecision) {
    const auto target = TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL32, 6, 2);
    SlotDescriptor slot(TSlotDescriptorBuilder().id(0).column_name("n").type(target).nullable(true).build());
    auto verify = [&]<typename Builder, typename Decimal>(const std::shared_ptr<arrow::DataType>& source) {
        const bool upscale = down_cast<const arrow::DecimalType*>(source.get())->scale() == 1;
        Builder values(source);
        ASSERT_TRUE(values.Append(Decimal(-12340)).ok());
        ASSERT_TRUE(values.AppendNull().ok());
        ASSERT_TRUE(values.Append(Decimal(0)).ok());
        ASSERT_TRUE(values.Append(Decimal(upscale ? 100000 : 12345)).ok());
        auto array = values.Finish();
        ASSERT_TRUE(array.ok()) << array.status();
        auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("n", source)}), 4, {*array});
        Chunk chunk;
        chunk.append_column(ColumnHelper::create_column(slot.type(), true), slot.id());
        OdpsArrowConverter converter({&slot});
        auto status = converter.convert(*batch, 0, 4, &chunk);
        EXPECT_TRUE(status.is_data_quality_error()) << status;
        EXPECT_NE(std::string_view::npos, status.message().find(upscale ? "exceeds StarRocks precision" : "Inexact"));
        EXPECT_EQ(0, chunk.num_rows());
        status = converter.convert(*batch, 0, 3, &chunk);
        ASSERT_TRUE(status.ok()) << status;
        const auto& column = chunk.get_column_by_slot_id(slot.id());
        EXPECT_EQ(upscale ? -123400 : -1234, column->get(0).get_int32());
        EXPECT_TRUE(column->is_null(1));
        EXPECT_EQ(0, column->get(2).get_int32());
    };
    for (int scale : {1, 3}) {
        verify.operator()<arrow::Decimal128Builder, arrow::Decimal128>(arrow::decimal128(10, scale));
        verify.operator()<arrow::Decimal256Builder, arrow::Decimal256>(arrow::decimal256(10, scale));
    }
}

TEST(OdpsArrowConverterTest, RejectsOverflowAndFractionLossAtMaximumScaleDelta) {
    for (int scale : {0, 38}) {
        const auto target = TypeDescriptor::create_decimalv3_type(TYPE_DECIMAL128, 38, 38 - scale);
        SlotDescriptor slot(TSlotDescriptorBuilder().id(0).column_name("n").type(target).nullable(true).build());
        auto source = arrow::decimal128(38, scale);
        arrow::Decimal128Builder values(source);
        ASSERT_TRUE(values.Append(arrow::Decimal128(0)).ok());
        ASSERT_TRUE(values.Append(arrow::Decimal128::FromString("-99999999999999999999999999999999999999").ValueOrDie())
                            .ok());
        auto array = values.Finish();
        ASSERT_TRUE(array.ok()) << array.status();
        auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("n", source)}), 2, {*array});
        Chunk chunk;
        chunk.append_column(ColumnHelper::create_column(slot.type(), true), slot.id());
        OdpsArrowConverter converter({&slot});
        auto status = converter.convert(*batch, 0, 2, &chunk);
        EXPECT_TRUE(status.is_data_quality_error()) << status;
        EXPECT_EQ(0, chunk.num_rows());
        status = converter.convert(*batch, 0, 1, &chunk);
        ASSERT_TRUE(status.ok()) << status;
        EXPECT_EQ(0, chunk.get_column_by_slot_id(slot.id())->get(0).get_int128());
    }
}

TEST(OdpsArrowConverterTest, BindsOneProjectionAndRebindsOnSchemaChange) {
    SlotDescriptor a(TSlotDescriptorBuilder().id(0).column_name("a").type(TYPE_INT).nullable(true).build());
    SlotDescriptor b(TSlotDescriptorBuilder().id(1).column_name("b").type(TYPE_INT).nullable(true).build());
    arrow::Int32Builder values;
    ASSERT_TRUE(values.AppendValues({11, 22}).ok());
    auto array = values.Finish();
    ASSERT_TRUE(array.ok());
    auto schema = arrow::schema({arrow::field("a", arrow::int32()), arrow::field("b", arrow::int32())});
    auto batch = arrow::RecordBatch::Make(schema, 1, {(*array)->Slice(0, 1), (*array)->Slice(1, 1)});
    std::vector<SlotDescriptor*> slots{&a};
    OdpsArrowConverter first(slots);
    slots[0] = &b;
    OdpsArrowConverter second(slots);
    Chunk left;
    Chunk right;
    left.append_column(ColumnHelper::create_column(a.type(), true), a.id());
    right.append_column(ColumnHelper::create_column(b.type(), true), b.id());
    ASSERT_FALSE(first.convert(*batch, 0, 1, &right).ok());
    ASSERT_TRUE(first.convert(*batch, 0, 1, &left).ok());
    ASSERT_FALSE(first.convert(*batch, 0, 1, &right).ok());
    ASSERT_TRUE(second.convert(*batch, 0, 1, &right).ok());
    EXPECT_EQ(11, left.get_column_by_slot_id(a.id())->get(0).get_int32());
    EXPECT_EQ(22, right.get_column_by_slot_id(b.id())->get(0).get_int32());
    left.reset();
    auto reversed = arrow::RecordBatch::Make(arrow::schema({schema->field(1), schema->field(0)}), 1, batch->columns());
    ASSERT_TRUE(first.convert(*reversed, 0, 1, &left).ok());
    EXPECT_EQ(22, left.get_column_by_slot_id(a.id())->get(0).get_int32());
}

TEST(OdpsArrowConverterTest, PreservesNaNAndNestedNullsAcrossParentGaps) {
    auto target = TypeDescriptor::create_array_type(TypeDescriptor(TYPE_DOUBLE));
    SlotDescriptor slot(TSlotDescriptorBuilder().id(0).column_name("a").type(target).nullable(true).build());
    auto values = std::make_shared<arrow::DoubleBuilder>();
    arrow::ListBuilder lists(arrow::default_memory_pool(), values);
    ASSERT_TRUE(lists.Append().ok());
    ASSERT_TRUE(values->AppendNull().ok());
    ASSERT_TRUE(lists.AppendNull().ok());
    ASSERT_TRUE(lists.Append().ok());
    ASSERT_TRUE(values->Append(std::numeric_limits<double>::quiet_NaN()).ok());
    auto arrays = lists.Finish();
    ASSERT_TRUE(arrays.ok());
    auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("a", (*arrays)->type())}), 3, {*arrays});
    OdpsArrowConverter converter({&slot});
    Chunk chunk;
    chunk.append_column(ColumnHelper::create_column(slot.type(), true), slot.id());
    ASSERT_TRUE(converter.convert(*batch, 0, 3, &chunk).ok());
    const auto& column = chunk.get_column_by_slot_id(slot.id());
    EXPECT_TRUE(column->get(0).get_array()[0].is_null());
    EXPECT_TRUE(column->is_null(1));
    const double value = column->get(2).get_array()[0].get_double();
    EXPECT_TRUE(std::isnan(value));
}

TEST(OdpsArrowConverterTest, AccountsForOverlappingMapDeduplicationBuffers) {
    const auto target = TypeDescriptor::create_map_type(TYPE_INT_DESC, TYPE_VARCHAR_DESC);
    SlotDescriptor slot(TSlotDescriptorBuilder().id(0).column_name("m").type(target).nullable(true).build());
    auto keys = std::make_shared<arrow::Int32Builder>();
    auto values = std::make_shared<arrow::StringBuilder>();
    arrow::MapBuilder maps(arrow::default_memory_pool(), keys, values);
    constexpr int kEntries = 1024;
    for (bool duplicate : {false, true}) {
        ASSERT_TRUE(maps.Append().ok());
        for (int i = 0; i < kEntries; ++i) {
            ASSERT_TRUE(keys->Append(duplicate ? 1 : i).ok());
            ASSERT_TRUE(values->Append("a").ok());
        }
    }
    ASSERT_TRUE(maps.Append().ok());
    ASSERT_TRUE(keys->AppendValues({2, 2}).ok());
    ASSERT_TRUE(values->AppendValues({"old", "last"}).ok());
    ASSERT_TRUE(maps.Append().ok());
    const std::string payload(128 * 1024, 'x');
    ASSERT_TRUE(keys->Append(3).ok());
    ASSERT_TRUE(values->Append(payload).ok());
    auto entries = maps.Finish().ValueOrDie();
    auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("m", entries->type())}), 4, {entries});
    OdpsArrowConverter converter({&slot});
    Chunk chunk;
    chunk.append_column(ColumnHelper::create_column(target, true), slot.id());

    ASSERT_TRUE(converter.convert(*batch, 0, 1, &chunk).ok());
    const auto hash_bytes = converter.scratch_bytes();
    chunk.reset();
    ASSERT_TRUE(converter.convert(*batch, 1, 1, &chunk).ok());
    // The value indices coexist with both hash buffers even though only one entry survives.
    EXPECT_GE(converter.scratch_bytes(), hash_bytes + kEntries * sizeof(uint32_t));
    chunk.reset();
    ASSERT_TRUE(converter.convert(*batch, 2, 2, &chunk).ok());
    // The temporary value column also contains the large, unchanged row after the duplicate.
    const auto peak = converter.scratch_bytes();
    EXPECT_GE(peak, payload.size());
    const auto& map = down_cast<const MapColumn&>(*ColumnHelper::get_data_column(chunk.get_column_by_slot_id(0)));
    ASSERT_EQ(2, map.values().size());
    EXPECT_EQ("last", map.values().get(0).get_slice().to_string());
    EXPECT_EQ(payload, map.values().get(1).get_slice().to_string());
    chunk.reset();
    ASSERT_TRUE(converter.convert(*batch, 3, 1, &chunk).ok());
    EXPECT_EQ(peak, converter.scratch_bytes());
}

TEST(OdpsArrowConverterTest, CountsOriginalValuesDuringMapKeyCompaction) {
    const auto target = TypeDescriptor::create_map_type(TYPE_VARCHAR_DESC, TYPE_VARCHAR_DESC);
    SlotDescriptor slot(TSlotDescriptorBuilder().id(0).column_name("m").type(target).nullable(true).build());
    auto keys = std::make_shared<arrow::StringBuilder>();
    auto values = std::make_shared<arrow::StringBuilder>();
    arrow::MapBuilder maps(arrow::default_memory_pool(), keys, values);
    const std::string payload(8192, 'k');
    constexpr size_t kEntries = 16;
    ASSERT_TRUE(maps.Append().ok());
    for (size_t i = 0; i < kEntries; ++i) {
        ASSERT_TRUE(keys->Append(payload).ok());
        ASSERT_TRUE(values->Append(payload).ok());
    }
    auto entries = maps.Finish().ValueOrDie();
    auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("m", entries->type())}), 1, {entries});
    OdpsArrowConverter converter({&slot});
    Chunk chunk;
    chunk.append_column(ColumnHelper::create_column(target, true), slot.id());
    ASSERT_TRUE(converter.convert(*batch, 0, 1, &chunk).ok());
    EXPECT_GE(converter.scratch_bytes(), 2 * (kEntries - 1) * payload.size());
}

} // namespace starrocks
