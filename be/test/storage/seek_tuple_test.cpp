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

#include "storage/seek_tuple.h"

#include <gtest/gtest.h>

#include <thread>

#include "column/field.h"
#include "storage/base/short_key_index.h"
#include "storage/seek_range.h"

namespace starrocks {

static Schema make_key_schema() {
    Fields fields;
    fields.emplace_back(std::make_shared<Field>(0, "k0", get_type_info(TYPE_INT), STORAGE_AGGREGATE_NONE,
                                                /*short_key_length=*/4, /*is_key=*/true, /*nullable=*/false));
    fields.emplace_back(std::make_shared<Field>(1, "k1", get_type_info(TYPE_BIGINT), STORAGE_AGGREGATE_NONE,
                                                /*short_key_length=*/8, /*is_key=*/true, /*nullable=*/true));
    return Schema(std::move(fields));
}

TEST(SeekTupleTest, default_is_empty) {
    SeekTuple tuple;
    EXPECT_TRUE(tuple.empty());
    EXPECT_EQ(0, tuple.columns());
    EXPECT_EQ(0, tuple.schema().num_fields());
    EXPECT_EQ("()", tuple.debug_string());

    SeekRange range;
    EXPECT_TRUE(range.all_range());
}

TEST(SeekTupleTest, schema_without_values_is_empty) {
    SeekTuple tuple(make_key_schema(), {});
    EXPECT_TRUE(tuple.empty());
    EXPECT_EQ(0, tuple.columns());
    EXPECT_EQ(2, tuple.schema().num_fields());
}

TEST(SeekTupleTest, copies_share_schema_and_values) {
    std::vector<Datum> values;
    values.emplace_back(int32_t{7});
    values.emplace_back(Datum());
    SeekTuple tuple(make_key_schema(), std::move(values));

    SeekRange range(tuple, SeekTuple());
    range.set_inclusive_lower(true);
    std::vector<SeekRange> ranges{range};
    std::vector<SeekRange> copied = ranges;
    ranges.clear();

    const SeekTuple& lower = copied[0].lower();
    EXPECT_FALSE(lower.empty());
    EXPECT_EQ(2, lower.columns());
    EXPECT_EQ(7, lower.get(0).get_int32());
    EXPECT_TRUE(lower.get(1).is_null());
    EXPECT_EQ("k1", lower.schema().field(1)->name());
    EXPECT_TRUE(copied[0].inclusive_lower());
    EXPECT_TRUE(copied[0].upper().empty());
    // A copy refers to the same immutable schema rather than a deep copy of it.
    EXPECT_EQ(&tuple.schema(), &lower.schema());
    EXPECT_EQ(&tuple.get(0), &lower.get(0));
}

static SeekTuple make_tuple_7_null() {
    std::vector<Datum> values;
    values.emplace_back(int32_t{7});
    values.emplace_back(Datum());
    return SeekTuple(make_key_schema(), std::move(values));
}

TEST(SeekTupleTest, short_key_encode) {
    SeekTuple tuple = make_tuple_7_null();
    EXPECT_EQ(0, tuple.debug_string().find("(7,"));

    // k0 as a 4-byte key, then a NULL k1, then the padding for the missing third key.
    std::string encoded = tuple.short_key_encode(3, 0xFF);
    ASSERT_EQ(size_t{1 + 4 + 1 + 1}, encoded.size());
    EXPECT_EQ(KEY_NORMAL_MARKER, static_cast<uint8_t>(encoded[0]));
    EXPECT_EQ(KEY_NULL_FIRST_MARKER, static_cast<uint8_t>(encoded[5]));
    EXPECT_EQ(0xFF, static_cast<uint8_t>(encoded.back()));

    // Sort key order (k1, k0): the NULL comes first, and no padding since both keys are present.
    std::string by_sort_key = tuple.short_key_encode(2, {1, 0}, 0xFF);
    ASSERT_EQ(size_t{1 + 1 + 4}, by_sort_key.size());
    EXPECT_EQ(KEY_NULL_FIRST_MARKER, static_cast<uint8_t>(by_sort_key[0]));
    EXPECT_EQ(KEY_NORMAL_MARKER, static_cast<uint8_t>(by_sort_key[1]));
    EXPECT_EQ(encoded.substr(1, 4), by_sort_key.substr(2, 4));

    // A copy shares the tuple and encodes the same bytes.
    SeekTuple copy = tuple;
    EXPECT_EQ(encoded, copy.short_key_encode(3, 0xFF));
}

// The short key encoding of DECIMAL256 is empty, so index entries are ordered only by the columns before it. The bound
// must cover all the entries that share those columns, whatever the DECIMAL256 value and the padding are.
TEST(SeekTupleTest, short_key_index_bound_stops_at_decimal256) {
    Fields fields;
    fields.emplace_back(std::make_shared<Field>(0, "k0", get_type_info(TYPE_INT), STORAGE_AGGREGATE_NONE,
                                                /*short_key_length=*/4, /*is_key=*/true, /*nullable=*/false));
    fields.emplace_back(std::make_shared<Field>(1, "k1", get_type_info(TYPE_DECIMAL256, 53, 9), STORAGE_AGGREGATE_NONE,
                                                /*short_key_length=*/32, /*is_key=*/true, /*nullable=*/true));
    fields.emplace_back(std::make_shared<Field>(2, "k2", get_type_info(TYPE_INT), STORAGE_AGGREGATE_NONE,
                                                /*short_key_length=*/4, /*is_key=*/true, /*nullable=*/false));
    Schema schema(std::move(fields));
    auto entry = [&](Datum decimal, int32_t k2) {
        return SeekTuple(schema, {Datum(int32_t{7}), decimal, Datum(k2)}).short_key_encode(3, 0);
    };

    SeekTuple key(schema, {Datum(int32_t{7}), Datum(int256_t(100))});
    for (uint8_t padding : {KEY_MINIMAL_MARKER, KEY_MAXIMAL_MARKER}) {
        std::string lower = key.short_key_index_bound(3, padding, false);
        std::string upper = key.short_key_index_bound(3, padding, true);
        for (const auto& e : {entry(Datum(), 5), entry(Datum(int256_t(1)), 5), entry(Datum(int256_t(200)), -5)}) {
            EXPECT_LT(Slice(lower).compare(Slice(e)), 0);
            EXPECT_GT(Slice(upper).compare(Slice(e)), 0);
        }
    }

    // A key that ends before the DECIMAL256 column is encoded as usual.
    SeekTuple prefix(schema, {Datum(int32_t{7})});
    EXPECT_EQ(prefix.short_key_encode(3, KEY_MAXIMAL_MARKER),
              prefix.short_key_index_bound(3, KEY_MAXIMAL_MARKER, true));
}

// VARBINARY is encoded without a terminator: (X'61', 5) encodes to a byte string greater than (X'6101', 1) does, although
// its row is smaller. Unless VARBINARY is the last short key column, the bound must not depend on its value.
TEST(SeekTupleTest, short_key_index_bound_stops_at_varbinary) {
    Fields fields;
    fields.emplace_back(std::make_shared<Field>(0, "k0", get_type_info(TYPE_VARBINARY), STORAGE_AGGREGATE_NONE,
                                                /*short_key_length=*/16, /*is_key=*/true, /*nullable=*/false));
    fields.emplace_back(std::make_shared<Field>(1, "k1", get_type_info(TYPE_INT), STORAGE_AGGREGATE_NONE,
                                                /*short_key_length=*/4, /*is_key=*/true, /*nullable=*/false));
    Schema schema(std::move(fields));
    const Slice shorter("a", 1);
    const Slice longer("a\x01", 2);
    auto entry = [&](const Slice& binary, int32_t k1) {
        return SeekTuple(schema, {Datum(binary), Datum(k1)}).short_key_encode(2, 0);
    };
    ASSERT_GT(Slice(entry(shorter, 5)).compare(Slice(entry(longer, 1))), 0);

    for (const Slice& value : {shorter, longer}) {
        SeekTuple key(schema, {Datum(value)});
        for (uint8_t padding : {KEY_MINIMAL_MARKER, KEY_MAXIMAL_MARKER}) {
            std::string lower = key.short_key_index_bound(2, padding, false);
            std::string upper = key.short_key_index_bound(2, padding, true);
            for (const auto& e : {entry(shorter, 5), entry(longer, 1)}) {
                EXPECT_LT(Slice(lower).compare(Slice(e)), 0);
                EXPECT_GT(Slice(upper).compare(Slice(e)), 0);
            }
        }
        // As the last short key column it keeps the entries ordered, and the index is used as usual.
        EXPECT_EQ(key.short_key_encode(1, KEY_MAXIMAL_MARKER), key.short_key_index_bound(1, KEY_MAXIMAL_MARKER, true));
    }
}

// Copies of a tuple share one Schema, and readers copy that schema concurrently (e.g. to build a key chunk).
// Copying a Schema must then only read the shared source; run under TSAN to catch a write.
TEST(SeekTupleTest, concurrent_schema_copies) {
    SeekTuple tuple = make_tuple_7_null();
    std::vector<std::thread> threads;
    for (int t = 0; t < 4; t++) {
        threads.emplace_back([copy = tuple] {
            for (int i = 0; i < 1000; i++) {
                Schema schema(copy.schema());
                ASSERT_EQ(size_t{2}, schema.num_fields());
                ASSERT_EQ(size_t{1}, schema.get_field_index_by_name("k1"));
            }
        });
    }
    for (auto& thread : threads) {
        thread.join();
    }
}

} // namespace starrocks
