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

#include <vector>

#include "base/testutil/assert.h"
#include "column/column_helper.h"
#include "column/fixed_length_column.h"
#include "column/nullable_column.h"
#include "column/serde/column_array_serde.h"
#include "exprs/cast_expr.h"
#include "types/logical_type.h"
#include "types/timestamp_tz_value.h"
#include "types/type_descriptor.h"

namespace starrocks {

namespace {

TimestampTzValue tstz(std::string_view text) {
    TimestampTzValue v;
    EXPECT_TRUE(TimestampTzValue::from_string(text, ZoneKeys::UTC_KEY, &v)) << text;
    return v;
}

} // namespace

TEST(TimestampTzColumnTest, type_plumbing) {
    EXPECT_EQ(TYPE_TIMESTAMPTZ, thrift_to_type(TPrimitiveType::TIMESTAMPTZ));
    EXPECT_EQ(TPrimitiveType::TIMESTAMPTZ, to_thrift(TYPE_TIMESTAMPTZ));
    EXPECT_EQ("TIMESTAMPTZ", type_to_string(TYPE_TIMESTAMPTZ));
    EXPECT_EQ(sizeof(TimestampTzValue), get_size_of_fixed_length_type(TYPE_TIMESTAMPTZ));

    TypeDescriptor type(TYPE_TIMESTAMPTZ);
    EXPECT_TRUE(type.is_timestamptz_type());
    EXPECT_EQ(16, type.get_slot_size());
    // Hashing does not ignore the zone yet, so the type is kept out of hash-based operators.
    EXPECT_FALSE(type.support_join());
    EXPECT_FALSE(type.support_groupby());
    EXPECT_FALSE(type.support_orderby());
    EXPECT_FALSE(is_zone_map_key_type(TYPE_TIMESTAMPTZ));

    TypeDescriptor from_thrift = TypeDescriptor::from_thrift(type.to_thrift());
    EXPECT_EQ(TYPE_TIMESTAMPTZ, from_thrift.type);
}

TEST(TimestampTzColumnTest, column_and_datum) {
    auto column = ColumnHelper::create_column(TypeDescriptor(TYPE_TIMESTAMPTZ), true);
    ASSERT_TRUE(column->is_nullable());
    auto* nullable = down_cast<NullableColumn*>(column.get());
    ASSERT_NE(nullptr, dynamic_cast<TimestampTzColumn*>(nullable->data_column_raw_ptr()));

    const TimestampTzValue tokyo = tstz("2024-08-19 01:36:41 Asia/Tokyo");
    column->append_datum(Datum(tokyo));
    column->append_nulls(1);
    column->append_datum(Datum(tstz("2024-08-19 14:36:41.5 -08:00")));
    ASSERT_EQ(3u, column->size());

    EXPECT_TRUE(tokyo.identical(column->get(0).get_timestamptz()));
    EXPECT_TRUE(column->get(1).is_null());
    EXPECT_EQ("timestamptz", nullable->data_column_raw_ptr()->get_name());
    EXPECT_EQ("2024-08-19 01:36:41 Asia/Tokyo", nullable->data_column_raw_ptr()->debug_item(0));
    EXPECT_EQ("2024-08-19 14:36:41.500000 -08:00", nullable->data_column_raw_ptr()->debug_item(2));

    // The same instant in another zone compares equal.
    auto other = TimestampTzColumn::create();
    other->append(tstz("2024-08-18 16:36:41 UTC"));
    EXPECT_EQ(0, nullable->data_column_raw_ptr()->compare_at(0, 0, *other, 1));
}

TEST(TimestampTzColumnTest, serde_round_trip) {
    auto column = TimestampTzColumn::create();
    for (std::string_view text : {"2024-08-19 01:36:41 Asia/Tokyo", "1969-12-31 23:59:59.999999 UTC",
                                  "2026-11-01 01:30:00 America/New_York", "0001-01-01 00:00:00 +14:00"}) {
        column->append(tstz(text));
    }
    for (int encode_level : {0, 2}) {
        std::vector<uint8_t> buffer(ColumnArraySerde::max_serialized_size(*column, encode_level));
        ASSIGN_OR_ABORT(auto end, ColumnArraySerde::serialize(*column, buffer.data(), false, encode_level));
        buffer.resize(end - buffer.data());

        auto restored = TimestampTzColumn::create();
        ASSIGN_OR_ABORT(auto read_end, ColumnArraySerde::deserialize(buffer.data(), buffer.data() + buffer.size(),
                                                                     restored.get(), false, encode_level));
        EXPECT_EQ(buffer.data() + buffer.size(), read_end);
        ASSERT_EQ(column->size(), restored->size());
        for (size_t i = 0; i < column->size(); ++i) {
            EXPECT_TRUE(column->get_data()[i].identical(restored->get_data()[i])) << i;
        }
    }
}

TEST(TimestampTzColumnTest, to_string) {
    EXPECT_TRUE(CastToString::extend_type<TimestampTzValue>());
    EXPECT_EQ("2024-08-19 01:36:41 Asia/Tokyo",
              (CastToString::apply<TimestampTzValue, std::string>(tstz("2024-08-19 01:36:41 Asia/Tokyo"))));
}

} // namespace starrocks
