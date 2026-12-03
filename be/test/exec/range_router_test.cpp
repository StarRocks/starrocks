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

#include "exec/range_router.h"

#include <gtest/gtest.h>

#include <numeric>
#include <optional>
#include <string>
#include <tuple>
#include <vector>

#include "column/binary_column.h"
#include "column/chunk.h"
#include "column/datum.h"
#include "column/field.h"
#include "column/fixed_length_column.h"
#include "column/nullable_column.h"
#include "column/schema.h"
#include "runtime/descriptors.h"
#include "runtime/types.h"
#include "storage/type_utils.h"
#include "testutil/assert.h"

namespace starrocks {

// Test fixture providing helpers to construct chunks and tablet ranges
// in the same way as the FE encodes TVariant / TTabletRange.
class RangeRouterTest : public ::testing::Test {
protected:
    // ---- TVariant helpers ----

    TVariant make_int_variant(int64_t v) {
        TVariant tv;
        tv.__set_type(TYPE_INT_DESC.to_thrift());
        tv.__set_value(std::to_string(v));
        return tv;
    }

    TVariant make_null_variant(const TypeDescriptor& type_desc) {
        TVariant tv;
        tv.__set_type(type_desc.to_thrift());
        tv.__set_variant_type(TVariantType::NULL_VALUE);
        return tv;
    }

    TVariant make_varchar_variant(const std::string& v) {
        TVariant tv;
        tv.__set_type(TYPE_VARCHAR_DESC.to_thrift());
        tv.__set_value(v);
        return tv;
    }

    // A CHAR-typed boundary, as the FE emits it for a CHAR sort key (the routing key is VARCHAR
    // because SlotRef normalizes CHAR to VARCHAR, so init() must accept this CHAR/VARCHAR pairing).
    TVariant make_char_variant(const std::string& v) {
        TVariant tv;
        tv.__set_type(TYPE_CHAR_DESC.to_thrift());
        tv.__set_value(v);
        return tv;
    }

    TVariant make_datetime_variant(const std::string& v) {
        TVariant tv;
        tv.__set_type(TYPE_DATETIME_DESC.to_thrift());
        tv.__set_value(v);
        return tv;
    }

    TVariant make_string_variant(const std::string& v) {
        TVariant tv;
        tv.__set_type(TYPE_VARCHAR_DESC.to_thrift());
        tv.__set_value(v);
        return tv;
    }

    TVariant make_hll_variant(const std::string& v) {
        TVariant tv;
        TypeDescriptor type_desc = TypeDescriptor::create_hll_type();
        tv.__set_type(type_desc.to_thrift());
        tv.__set_value(v);
        return tv;
    }

    // ---- Chunk helpers ----

    Chunk make_int_chunk(const std::string& name, const std::vector<int32_t>& values) {
        auto col = FixedLengthColumn<int32_t>::create();
        for (int32_t v : values) {
            col->append(v);
        }
        Columns cols;
        cols.emplace_back(col);

        Fields fields;
        fields.emplace_back(std::make_shared<Field>(0, name, get_type_info(TYPE_INT), false));
        auto schema = std::make_shared<Schema>(fields);
        return Chunk(std::move(cols), std::move(schema));
    }

    Chunk make_varchar_chunk(const std::string& name, const std::vector<std::string>& values) {
        auto col = BinaryColumn::create();
        for (const auto& v : values) {
            col->append_string(v);
        }
        Columns cols;
        cols.emplace_back(col);

        Fields fields;
        fields.emplace_back(std::make_shared<Field>(0, name, get_type_info(TYPE_VARCHAR), false));
        auto schema = std::make_shared<Schema>(fields);
        return Chunk(std::move(cols), std::move(schema));
    }

    // ---- Routing-key type helpers ----

    static std::vector<TypeDescriptor> int_types(size_t n) {
        return std::vector<TypeDescriptor>(n, TypeDescriptor::from_logical_type(TYPE_INT));
    }
    static std::vector<TypeDescriptor> varchar_types(size_t n) {
        return std::vector<TypeDescriptor>(n, TypeDescriptor::from_logical_type(TYPE_VARCHAR));
    }

    // ---- Single-column TTabletRange helpers ----

    // Helper to build a TTabletRange on a single INT column using long_value.
    // If lower/upper is std::nullopt, the corresponding bound is treated as -inf / +inf.
    TTabletRange make_single_long_range(std::optional<int64_t> lower, bool lower_included, std::optional<int64_t> upper,
                                        bool upper_included) {
        TTabletRange range;
        if (lower.has_value()) {
            TVariant v = make_int_variant(lower.value());
            TTuple tuple;
            tuple.__set_values(std::vector<TVariant>{v});
            range.__set_lower_bound(tuple);
            range.__set_lower_bound_included(lower_included);
        }
        if (upper.has_value()) {
            TVariant v = make_int_variant(upper.value());
            TTuple tuple;
            tuple.__set_values(std::vector<TVariant>{v});
            range.__set_upper_bound(tuple);
            range.__set_upper_bound_included(upper_included);
        }
        return range;
    }

    // Helper to build a TTabletRange on a single VARCHAR column using string_value.
    TTabletRange make_single_string_range(const std::optional<std::string>& lower, bool lower_included,
                                          const std::optional<std::string>& upper, bool upper_included) {
        TTabletRange range;
        if (lower.has_value()) {
            TVariant v = make_varchar_variant(lower.value());
            TTuple tuple;
            tuple.__set_values(std::vector<TVariant>{v});
            range.__set_lower_bound(tuple);
            range.__set_lower_bound_included(lower_included);
        }
        if (upper.has_value()) {
            TVariant v = make_varchar_variant(upper.value());
            TTuple tuple;
            tuple.__set_values(std::vector<TVariant>{v});
            range.__set_upper_bound(tuple);
            range.__set_upper_bound_included(upper_included);
        }
        return range;
    }
};

// Small helper to assert that an error Status message contains a substring.
static void assert_status_message_contains(const Status& status, const std::string& needle) {
    ASSERT_NE(status.message().find(needle), std::string::npos)
            << "Expected error message to contain '" << needle << "', got: " << status.message();
}

// ----------------------------------------------------------------------
// Happy-path routing tests
// ----------------------------------------------------------------------

// Single (-inf, +inf) tablet range: every row should be routed to the only
// candidate destination.
// This also exercises the fast path in route_chunk_rows() when there is only
// one range.
// NOLINTNEXTLINE
TEST_F(RangeRouterTest, SingleInfiniteRangeSelectAll) {
    std::vector<TTabletRange> ranges(1); // no lower / upper bound set => (-inf, +inf)
    std::vector<int64_t> tablet_ids{42};

    RangeRouter router;
    ASSERT_TRUE(router.init(ranges, int_types(1)).ok());

    std::vector<int32_t> values{-100, -1, 0, 5, 10, 100};
    Chunk chunk = make_int_chunk("c1", values);

    SlotDescriptor slot_desc(0, "c1", TypeDescriptor::from_logical_type(TYPE_INT));
    std::vector<SlotDescriptor*> slot_descs{&slot_desc};
    chunk.set_slot_id_to_index(slot_desc.id(), 0);

    std::vector<uint16_t> row_indices;
    for (int i = 0; i < chunk.num_rows(); ++i) {
        row_indices.emplace_back(i);
    }
    std::vector<int64_t> routed_ids;

    ASSERT_TRUE(router.route_chunk_rows(&chunk, slot_descs, row_indices, tablet_ids, &routed_ids).ok());
    ASSERT_EQ(row_indices.size(), routed_ids.size());
    for (size_t i = 0; i < row_indices.size(); ++i) {
        ASSERT_EQ(42, routed_ids[i]) << "row " << row_indices[i] << " mismatch";
    }
}

// Three ranges on a single INT column fully covering (-inf, +inf) with left-closed/right-open semantics:
//   R0: (-inf, 10)
//   R1: [10, 20)
//   R2: [20, +inf)
// NOLINTNEXTLINE
TEST_F(RangeRouterTest, IntThreeRangesFullCoverage) {
    std::vector<TTabletRange> ranges;
    ranges.emplace_back(make_single_long_range(std::nullopt, false, 10, false)); // (-inf, 10)
    ranges.emplace_back(make_single_long_range(10, true, 20, false));            // [10, 20)
    ranges.emplace_back(make_single_long_range(20, true, std::nullopt, false));  // [20, +inf)

    std::vector<int64_t> tablet_ids{100, 200, 300};

    RangeRouter router;
    ASSERT_TRUE(router.init(ranges, int_types(1)).ok());

    std::vector<int32_t> values{-5, 0, 5, 10, 11, 19, 20, 21, 100};
    Chunk chunk = make_int_chunk("c1", values);

    SlotDescriptor slot_desc(0, "c1", TypeDescriptor::from_logical_type(TYPE_INT));
    std::vector<SlotDescriptor*> slot_descs{&slot_desc};
    chunk.set_slot_id_to_index(slot_desc.id(), 0);

    std::vector<uint16_t> row_indices;
    for (int i = 0; i < chunk.num_rows(); ++i) {
        row_indices.emplace_back(i);
    }
    std::vector<int64_t> routed_ids;

    ASSERT_TRUE(router.route_chunk_rows(&chunk, slot_descs, row_indices, tablet_ids, &routed_ids).ok());

    // With left-closed/right-open ranges, value 10 belongs to R1 and value 20 belongs to R2.
    std::vector<int64_t> expected = {100, 100, 100, 200, 200, 200, 300, 300, 300};
    ASSERT_EQ(expected.size(), routed_ids.size());
    for (int i = 0; i < static_cast<int>(expected.size()); ++i) {
        ASSERT_EQ(expected[i], routed_ids[i]) << "row " << i << " value " << values[i] << " mismatch";
    }
}

// Many consecutive ranges to exercise the binary search logic in
// _find_tablet_index_for_row().
// Ranges (left-closed/right-open):
//   R0: (-inf, 0)
//   R1: [0, 10)
//   R2: [10, 20)
//   ...
//   R7: [60, 70)
//   R8: [70, +inf)
// NOLINTNEXTLINE
TEST_F(RangeRouterTest, ManyRangesBinarySearchFullCoverage) {
    std::vector<TTabletRange> ranges;
    std::vector<int64_t> tablet_ids;

    // R0: (-inf, 0)
    ranges.emplace_back(make_single_long_range(std::nullopt, false, 0, false));
    tablet_ids.emplace_back(100);
    // R1..R7: [k*10, (k+1)*10) for k = 0..6 -> values [0,10), ..., [60,70)
    for (int k = 1; k <= 7; ++k) {
        ranges.emplace_back(make_single_long_range((k - 1) * 10, true, k * 10, false));
        tablet_ids.emplace_back(100 + k);
    }
    // R8: [70, +inf)
    ranges.emplace_back(make_single_long_range(70, true, std::nullopt, false));
    tablet_ids.emplace_back(108);

    RangeRouter router;
    ASSERT_TRUE(router.init(ranges, int_types(1)).ok());

    // For each range, pick two sample points.
    std::vector<int32_t> values = {
            -10, 0,  // R0
            1,   10, // R1
            11,  20, // R2
            21,  30, // R3
            31,  40, // R4
            41,  50, // R5
            51,  60, // R6
            61,  70, // R7
            71,  100 // R8
    };
    Chunk chunk = make_int_chunk("c1", values);

    SlotDescriptor slot_desc(0, "c1", TypeDescriptor::from_logical_type(TYPE_INT));
    std::vector<SlotDescriptor*> slot_descs{&slot_desc};
    chunk.set_slot_id_to_index(slot_desc.id(), 0);

    std::vector<uint16_t> row_indices;
    for (int i = 0; i < chunk.num_rows(); ++i) {
        row_indices.emplace_back(i);
    }
    std::vector<int64_t> routed_ids;

    ASSERT_TRUE(router.route_chunk_rows(&chunk, slot_descs, row_indices, tablet_ids, &routed_ids).ok());

    auto expected_range_idx = [](int v) -> int {
        if (v < 0) return 0;
        if (v < 10) return 1;
        if (v < 20) return 2;
        if (v < 30) return 3;
        if (v < 40) return 4;
        if (v < 50) return 5;
        if (v < 60) return 6;
        if (v < 70) return 7;
        return 8;
    };

    for (int i = 0; i < chunk.num_rows(); ++i) {
        int v = values[i];
        int idx = expected_range_idx(v);
        ASSERT_EQ(tablet_ids[idx], routed_ids[i]) << "row " << i << " value " << v << " mismatch";
    }
}

// Multi-column routing with two ranges fully covering (-inf, +inf) lexicographically.
// Ranges (left-closed/right-open):
//   R0: (-inf, -inf) .. (2, 50)
//   R1: [2, 50) .. (+inf, +inf)
// NOLINTNEXTLINE
TEST_F(RangeRouterTest, MultiColumnTwoRangesFullCoverage) {
    std::vector<TTabletRange> ranges;

    // R0: (-inf, -inf) .. (2, 50)
    TTabletRange r0;
    {
        TVariant v1_up = make_int_variant(2);
        TVariant v2_up = make_int_variant(50);
        TTuple upper;
        upper.__set_values(std::vector<TVariant>{v1_up, v2_up});
        r0.__set_upper_bound(upper);
        r0.__set_upper_bound_included(false);
    }

    // R1: [2, 50) .. (+inf, +inf)
    TTabletRange r1;
    {
        TVariant v1_low = make_int_variant(2);
        TVariant v2_low = make_int_variant(50);
        TTuple lower;
        lower.__set_values(std::vector<TVariant>{v1_low, v2_low});
        r1.__set_lower_bound(lower);
        r1.__set_lower_bound_included(true);
    }

    ranges.push_back(r0);
    ranges.push_back(r1);

    std::vector<int64_t> tablet_ids{100, 200};

    RangeRouter router;
    ASSERT_TRUE(router.init(ranges, int_types(2)).ok());

    // (c1, c2) tuples:
    // 0: (1,10)   -> R0
    // 1: (2,10)   -> R0
    // 2: (2,50)   -> R1 (lower inclusive)
    // 3: (3,10)   -> R1
    // 4: (3,60)   -> R1
    std::vector<int32_t> col1_vals{1, 2, 2, 3, 3};
    std::vector<int32_t> col2_vals{10, 10, 50, 10, 60};

    auto c1 = FixedLengthColumn<int32_t>::create();
    auto c2 = FixedLengthColumn<int32_t>::create();
    for (auto v : col1_vals) c1->append(v);
    for (auto v : col2_vals) c2->append(v);

    Chunk chunk;
    chunk.append_column(c1, 0);
    chunk.append_column(c2, 1);

    SlotDescriptor slot_desc1(0, "c1", TypeDescriptor::from_logical_type(TYPE_INT));
    SlotDescriptor slot_desc2(1, "c2", TypeDescriptor::from_logical_type(TYPE_INT));
    std::vector<SlotDescriptor*> slot_descs{&slot_desc1, &slot_desc2};
    chunk.set_slot_id_to_index(slot_desc1.id(), 0);
    chunk.set_slot_id_to_index(slot_desc2.id(), 1);

    std::vector<uint16_t> row_indices;
    for (int i = 0; i < chunk.num_rows(); ++i) {
        row_indices.emplace_back(i);
    }
    std::vector<int64_t> routed_ids;

    ASSERT_TRUE(router.route_chunk_rows(&chunk, slot_descs, row_indices, tablet_ids, &routed_ids).ok());

    std::vector<int64_t> expected = {100, 100, 200, 200, 200};
    ASSERT_EQ(expected.size(), routed_ids.size());
    for (int i = 0; i < static_cast<int>(expected.size()); ++i) {
        ASSERT_EQ(expected[i], routed_ids[i]) << "row " << i << " mismatch";
    }
}

// Multi-column ranges with NULL boundaries (infinite bounds).
// This test is adapted from the legacy MultiColumnNullBoundaries test to
// match the current RangeRouter invariants.
// Ranges:
//   R0: (-inf, -inf) .. (10, "b")
//   R1: [10, "b") .. (+inf, +inf)
// NOLINTNEXTLINE
TEST_F(RangeRouterTest, MultiColumnNullBoundaries) {
    std::vector<TTabletRange> ranges;

    // R0: (-inf, -inf) .. (10, "b")
    TTabletRange r0;
    r0.upper_bound.values.push_back(make_int_variant(10));
    r0.upper_bound.values.push_back(make_string_variant("b"));
    r0.upper_bound.__isset.values = true;
    r0.upper_bound_included = false;
    r0.__isset.upper_bound_included = true;
    r0.__isset.upper_bound = true;

    // R1: [10, "b") .. (+inf, +inf)
    TTabletRange r1;
    r1.lower_bound.values.push_back(make_int_variant(10));
    r1.lower_bound.values.push_back(make_string_variant("b"));
    r1.lower_bound.__isset.values = true;
    r1.lower_bound_included = true;
    r1.__isset.lower_bound_included = true;
    r1.__isset.lower_bound = true;
    // No upper_bound means (+inf, +inf)

    ranges.push_back(r0);
    ranges.push_back(r1);

    std::vector<int64_t> tablet_ids{100, 200};

    RangeRouter router;
    std::vector<TypeDescriptor> key_types{TypeDescriptor::from_logical_type(TYPE_INT),
                                          TypeDescriptor::from_logical_type(TYPE_VARCHAR)};
    ASSERT_TRUE(router.init(ranges, key_types).ok());

    // Test data: (c1, c2, expected_tablet_id)
    std::vector<std::tuple<int32_t, std::string, int64_t>> test_data = {
            {5, "a", 100},  // < (10,"b")
            {10, "a", 100}, // < (10,"b")
            {10, "b", 200}, // boundary, goes to R1 (inclusive lower)
            {10, "c", 200}, // > (10,"b")
            {20, "a", 200}, // > (10,"b")
    };

    std::vector<int32_t> col1_values;
    std::vector<std::string> col2_strings;
    for (const auto& [v1, v2, expected] : test_data) {
        (void)expected;
        col1_values.push_back(v1);
        col2_strings.push_back(v2);
    }

    auto col1 = FixedLengthColumn<int32_t>::create();
    for (auto v : col1_values) {
        col1->append(v);
    }
    auto col2 = BinaryColumn::create();
    for (const auto& s : col2_strings) {
        col2->append_string(s);
    }

    Chunk chunk;
    chunk.append_column(col1, 0);
    chunk.append_column(col2, 1);

    SlotDescriptor slot_desc1(0, "c1", TypeDescriptor::from_logical_type(TYPE_INT));
    SlotDescriptor slot_desc2(1, "c2", TypeDescriptor::from_logical_type(TYPE_VARCHAR));
    std::vector<SlotDescriptor*> slot_descs{&slot_desc1, &slot_desc2};
    chunk.set_slot_id_to_index(slot_desc1.id(), 0);
    chunk.set_slot_id_to_index(slot_desc2.id(), 1);

    std::vector<uint16_t> row_indices;
    for (size_t i = 0; i < test_data.size(); ++i) {
        row_indices.emplace_back(i);
    }
    std::vector<int64_t> routed_ids;

    ASSERT_TRUE(router.route_chunk_rows(&chunk, slot_descs, row_indices, tablet_ids, &routed_ids).ok());
    ASSERT_EQ(row_indices.size(), routed_ids.size());

    for (size_t i = 0; i < row_indices.size(); ++i) {
        const auto& [v1, v2, expected] = test_data[i];
        ASSERT_EQ(expected, routed_ids[i]) << "Value (" << v1 << ", " << v2 << ") mismatch";
    }
}

// VARCHAR ranges with three ranges fully covering (-inf, +inf) with left-closed/right-open semantics:
//   R0: (-inf, "banana")
//   R1: ["banana", "date")
//   R2: ["date", +inf)
// NOLINTNEXTLINE
TEST_F(RangeRouterTest, VarcharThreeRangesFullCoverage) {
    std::vector<TTabletRange> ranges;
    ranges.emplace_back(
            make_single_string_range(std::nullopt, false, std::string("banana"), false)); // (-inf, "banana")
    ranges.emplace_back(
            make_single_string_range(std::string("banana"), true, std::string("date"), false));    // ["banana","date")
    ranges.emplace_back(make_single_string_range(std::string("date"), true, std::nullopt, false)); // ["date", +inf)

    std::vector<int64_t> tablet_ids{10, 20, 30};

    RangeRouter router;
    ASSERT_TRUE(router.init(ranges, varchar_types(1)).ok());

    std::vector<std::string> values = {"apple", "banana", "cherry", "date", "fig"};
    Chunk chunk = make_varchar_chunk("s1", values);

    SlotDescriptor slot_desc(0, "s1", TypeDescriptor::from_logical_type(TYPE_VARCHAR));
    std::vector<SlotDescriptor*> slot_descs{&slot_desc};
    chunk.set_slot_id_to_index(slot_desc.id(), 0);

    std::vector<uint16_t> row_indices;
    for (int i = 0; i < chunk.num_rows(); ++i) {
        row_indices.emplace_back(i);
    }
    std::vector<int64_t> routed_ids;

    ASSERT_TRUE(router.route_chunk_rows(&chunk, slot_descs, row_indices, tablet_ids, &routed_ids).ok());

    // "apple"           -> R0 (10)
    // "banana","cherry" -> R1 (20)
    // "date", "fig"     -> R2 (30)
    std::vector<int64_t> expected = {10, 20, 20, 30, 30};
    ASSERT_EQ(expected.size(), routed_ids.size());
    for (int i = 0; i < static_cast<int>(expected.size()); ++i) {
        ASSERT_EQ(expected[i], routed_ids[i]) << "row " << i << " value " << values[i] << " mismatch";
    }
}

// A CHAR sort-key emits CHAR-typed tablet-range boundaries, but its routing key is VARCHAR (SlotRef
// normalizes CHAR -> VARCHAR). init() must accept that CHAR/VARCHAR pairing (before the fix it
// failed with "routing key type mismatch"), and routing must place rows the same as VARCHAR.
// NOLINTNEXTLINE
TEST_F(RangeRouterTest, CharBoundaryVarcharKeyRoutingMatches) {
    std::vector<TTabletRange> ranges;
    {
        TTabletRange r0; // (-inf, "m")
        TTuple upper;
        upper.__set_values(std::vector<TVariant>{make_char_variant("m")});
        r0.__set_upper_bound(upper);
        r0.__set_upper_bound_included(false);
        ranges.emplace_back(r0);
    }
    {
        TTabletRange r1; // ["m", +inf)
        TTuple lower;
        lower.__set_values(std::vector<TVariant>{make_char_variant("m")});
        r1.__set_lower_bound(lower);
        r1.__set_lower_bound_included(true);
        ranges.emplace_back(r1);
    }

    std::vector<int64_t> tablet_ids{10, 20};

    RangeRouter router;
    // CHAR boundary vs VARCHAR routing key must be accepted.
    ASSERT_TRUE(router.init(ranges, varchar_types(1)).ok());

    std::vector<std::string> values = {"apple", "m", "zebra"};
    Chunk chunk = make_varchar_chunk("s1", values);
    SlotDescriptor slot_desc(0, "s1", TypeDescriptor::from_logical_type(TYPE_VARCHAR));
    std::vector<SlotDescriptor*> slot_descs{&slot_desc};
    chunk.set_slot_id_to_index(slot_desc.id(), 0);
    std::vector<uint16_t> row_indices{0, 1, 2};
    std::vector<int64_t> routed_ids;
    ASSERT_TRUE(router.route_chunk_rows(&chunk, slot_descs, row_indices, tablet_ids, &routed_ids).ok());

    // "apple" -> R0 (10); "m" (== inclusive lower bound) and "zebra" -> R1 (20).
    std::vector<int64_t> expected = {10, 20, 20};
    ASSERT_EQ(expected, routed_ids);
}

// NULL_TYPE boundary values should be treated as NULL and route with NULL as minimum.
// Ranges:
//   R0: (-inf, NULL)
//   R1: [NULL, 10)
//   R2: [10, +inf)
// NOLINTNEXTLINE
TEST_F(RangeRouterTest, NullTypeBoundaryRouting) {
    std::vector<TTabletRange> ranges;

    TTabletRange r0;
    {
        TTuple upper;
        upper.__set_values(std::vector<TVariant>{make_null_variant(TYPE_INT_DESC)});
        r0.__set_upper_bound(upper);
        r0.__set_upper_bound_included(false);
    }

    TTabletRange r1;
    {
        TTuple lower;
        lower.__set_values(std::vector<TVariant>{make_null_variant(TYPE_INT_DESC)});
        r1.__set_lower_bound(lower);
        r1.__set_lower_bound_included(true);

        TTuple upper;
        upper.__set_values(std::vector<TVariant>{make_int_variant(10)});
        r1.__set_upper_bound(upper);
        r1.__set_upper_bound_included(false);
    }

    TTabletRange r2;
    {
        TTuple lower;
        lower.__set_values(std::vector<TVariant>{make_int_variant(10)});
        r2.__set_lower_bound(lower);
        r2.__set_lower_bound_included(true);
    }

    ranges.push_back(r0);
    ranges.push_back(r1);
    ranges.push_back(r2);

    std::vector<int64_t> tablet_ids{10, 20, 30};

    RangeRouter router;
    ASSERT_TRUE(router.init(ranges, int_types(1)).ok());

    auto data = FixedLengthColumn<int32_t>::create();
    auto nulls = NullColumn::create();
    auto nullable = NullableColumn::create(std::move(data), std::move(nulls));
    nullable->append_nulls(1);
    nullable->append_datum(Datum(0));
    nullable->append_datum(Datum(5));
    nullable->append_datum(Datum(10));
    nullable->append_datum(Datum(20));

    Chunk chunk;
    chunk.append_column(nullable, 0);

    SlotDescriptor slot_desc(0, "v1", TypeDescriptor::from_logical_type(TYPE_INT));
    std::vector<SlotDescriptor*> slot_descs{&slot_desc};
    chunk.set_slot_id_to_index(slot_desc.id(), 0);

    std::vector<uint16_t> row_indices;
    for (int i = 0; i < chunk.num_rows(); ++i) {
        row_indices.emplace_back(i);
    }
    std::vector<int64_t> routed_ids;

    ASSERT_TRUE(router.route_chunk_rows(&chunk, slot_descs, row_indices, tablet_ids, &routed_ids).ok());

    std::vector<int64_t> expected = {20, 20, 20, 30, 30};
    ASSERT_EQ(expected.size(), routed_ids.size());
    for (int i = 0; i < static_cast<int>(expected.size()); ++i) {
        ASSERT_EQ(expected[i], routed_ids[i]) << "row " << i << " mismatch";
    }
}

// ----------------------------------------------------------------------
// Tests that explicitly exercise RangeRouter::_validate_range() error
// branches.

TEST_F(RangeRouterTest, InitRejectsInvalidBoundVariantType) {
    TVariant invalid_variant;
    invalid_variant.__set_type(TYPE_INT_DESC.to_thrift());
    invalid_variant.__set_variant_type(TVariantType::MINIMUM);
    invalid_variant.__set_value("0");

    TTabletRange r0;
    {
        TTuple upper;
        upper.__set_values(std::vector<TVariant>{invalid_variant});
        r0.__set_upper_bound(upper);
        r0.__set_upper_bound_included(false);
    }

    TTabletRange r1;
    {
        TTuple lower;
        lower.__set_values(std::vector<TVariant>{invalid_variant});
        r1.__set_lower_bound(lower);
        r1.__set_lower_bound_included(true);
    }

    std::vector<TTabletRange> ranges{r0, r1};
    RangeRouter router;
    auto status = router.init(ranges, int_types(1));
    ASSERT_FALSE(status.ok());
    ASSERT_TRUE(status.is_invalid_argument());
    ASSERT_NE(std::string::npos, status.message().find("MINIMUM/MAXIMUM variant is not supported in range bound"));
}

TEST_F(RangeRouterTest, ValidateRangeRejectsInvalidVariantValue) {
    TVariant invalid_variant;
    invalid_variant.__set_type(TYPE_INT_DESC.to_thrift());
    invalid_variant.__set_variant_type(TVariantType::NORMAL_VALUE);

    TTabletRange r0;
    {
        TTuple upper;
        upper.__set_values(std::vector<TVariant>{invalid_variant});
        r0.__set_upper_bound(upper);
        r0.__set_upper_bound_included(false);
    }

    TTabletRange r1;
    {
        TTuple lower;
        lower.__set_values(std::vector<TVariant>{invalid_variant});
        r1.__set_lower_bound(lower);
        r1.__set_lower_bound_included(true);
    }

    std::vector<TTabletRange> ranges{r0, r1};
    RangeRouter router;
    auto status = router.init(ranges, int_types(1));
    ASSERT_FALSE(status.ok());
    ASSERT_TRUE(status.is_internal_error());
    ASSERT_EQ("Invalid variant for range validation", status.message());
}
// ----------------------------------------------------------------------

// NOLINTNEXTLINE
TEST_F(RangeRouterTest, ValidateRangeRejectsOverlappingInclusiveBounds) {
    // Two ranges that both include the shared boundary value at 10.
    // R0: (-inf, 10]
    // R1: [10, +inf)
    std::vector<TTabletRange> ranges;
    ranges.emplace_back(make_single_long_range(std::nullopt, false, 10, true));
    ranges.emplace_back(make_single_long_range(10, true, std::nullopt, false));

    RangeRouter router;
    Status st = router.init(ranges, int_types(1));
    ASSERT_FALSE(st.ok());
    assert_status_message_contains(
            st, "adjacent ranges are overlapping / not complementary for the inclusive/exclusive bound");
}

// NOLINTNEXTLINE
TEST_F(RangeRouterTest, ValidateRangeRejectsTypeMismatchOnBoundary) {
    // Two ranges whose boundary values are equal in string form but use
    // different TVariant.type descriptors, which should be rejected.
    //
    // To simulate this, construct the TTabletRanges manually instead of using
    // the helpers above.
    std::vector<TTabletRange> ranges(2);

    // R0: (-inf, 10) with INT type
    {
        TVariant v;
        v.__set_type(TYPE_INT_DESC.to_thrift());
        v.__set_value("10");
        TTuple upper;
        upper.__set_values(std::vector<TVariant>{v});
        ranges[0].__set_upper_bound(upper);
        ranges[0].__set_upper_bound_included(false);
    }

    // R1: [10, +inf) with VARCHAR type
    {
        TVariant v;
        v.__set_type(TYPE_VARCHAR_DESC.to_thrift());
        v.__set_value("10");
        TTuple lower;
        lower.__set_values(std::vector<TVariant>{v});
        ranges[1].__set_lower_bound(lower);
        ranges[1].__set_lower_bound_included(true);
    }

    RangeRouter router;
    Status st = router.init(ranges, int_types(1));
    ASSERT_FALSE(st.ok());
    assert_status_message_contains(st, "Type mismatch at column 0 between range[0] and range[1]");
}

// NOLINTNEXTLINE
TEST_F(RangeRouterTest, ValidateRangeRejectsUpperLowerValueMismatch) {
    // Two ranges whose boundary types are the same but the encoded values
    // differ, which should be rejected.
    //
    // R0: (-inf, 10)
    // R1: [20, +inf)
    std::vector<TTabletRange> ranges(2);

    {
        TVariant v;
        v.__set_type(TYPE_INT_DESC.to_thrift());
        v.__set_value("10");
        TTuple upper;
        upper.__set_values(std::vector<TVariant>{v});
        ranges[0].__set_upper_bound(upper);
        ranges[0].__set_upper_bound_included(false);
    }

    {
        TVariant v;
        v.__set_type(TYPE_INT_DESC.to_thrift());
        v.__set_value("20");
        TTuple lower;
        lower.__set_values(std::vector<TVariant>{v});
        ranges[1].__set_lower_bound(lower);
        ranges[1].__set_lower_bound_included(true);
    }

    RangeRouter router;
    Status st = router.init(ranges, int_types(1));
    ASSERT_FALSE(st.ok());
    assert_status_message_contains(st, "Range[0] != range[1] at column 0");
}

// NOLINTNEXTLINE
TEST_F(RangeRouterTest, RangeRouterSingleIntRangesRouting) {
    // Build four ranges on a single INT column:
    //   R0: (-inf, 10)
    //   R1: [10, 20)
    //   R2: [20, 30)
    //   R3: [30, +inf)
    //
    // Verify that RangeRouter correctly routes values into these ranges.
    std::vector<TTabletRange> ranges;
    ranges.emplace_back(make_single_long_range(std::nullopt, false, 10, false));
    ranges.emplace_back(make_single_long_range(10, true, 20, false));
    ranges.emplace_back(make_single_long_range(20, true, 30, false));
    ranges.emplace_back(make_single_long_range(30, true, std::nullopt, false));

    // The RangeRouter should be able to initialize and route correctly.
    std::vector<int64_t> tablet_ids{100, 200, 300, 400};
    RangeRouter router;
    ASSERT_TRUE(router.init(ranges, int_types(1)).ok());

    std::vector<int32_t> values{5, 10, 15, 20, 25, 30, 35};
    Chunk chunk = make_int_chunk("c1", values);

    SlotDescriptor slot_desc(0, "c1", TypeDescriptor::from_logical_type(TYPE_INT));
    std::vector<SlotDescriptor*> slot_descs{&slot_desc};
    chunk.set_slot_id_to_index(slot_desc.id(), 0);

    std::vector<uint16_t> row_indices;
    for (int i = 0; i < chunk.num_rows(); ++i) {
        row_indices.emplace_back(i);
    }
    std::vector<int64_t> routed_ids;

    ASSERT_TRUE(router.route_chunk_rows(&chunk, slot_descs, row_indices, tablet_ids, &routed_ids).ok());

    std::vector<int64_t> expected = {100, 200, 200, 300, 300, 400, 400};
    ASSERT_EQ(expected.size(), routed_ids.size());
    for (int i = 0; i < static_cast<int>(expected.size()); ++i) {
        ASSERT_EQ(expected[i], routed_ids[i]) << "row " << i << " value " << values[i] << " mismatch";
    }
}

// ----------------------------------------------------------------------
// Validation tests for _validate_range()
// ----------------------------------------------------------------------

// Missing -inf/+inf ranges should be rejected.
// NOLINTNEXTLINE
TEST_F(RangeRouterTest, ValidateRangeMissingInfiniteBounds) {
    // Case 1: no -inf and no +inf (both ranges have finite lower/upper)
    {
        std::vector<TTabletRange> ranges;
        ranges.emplace_back(make_single_long_range(0, true, 10, true));   // [0,10]
        ranges.emplace_back(make_single_long_range(10, false, 20, true)); // (10,20]

        RangeRouter router;
        auto st = router.init(ranges, int_types(1));
        ASSERT_FALSE(st.ok());
        assert_status_message_contains(st, "lower_inf_count and upper_inf_count must be 1");
    }

    // Case 2: two -inf ranges (both missing lower bound)
    {
        std::vector<TTabletRange> ranges;
        ranges.emplace_back(make_single_long_range(std::nullopt, false, 10, true)); // (-inf,10]
        ranges.emplace_back(make_single_long_range(std::nullopt, false, 20, true)); // another -inf range

        RangeRouter router;
        auto st = router.init(ranges, int_types(1));
        ASSERT_FALSE(st.ok());
        assert_status_message_contains(st, "lower_inf_count and upper_inf_count must be 1");
    }
}

// -inf/+inf ranges must be placed at the first / last tablet range.
// NOLINTNEXTLINE
TEST_F(RangeRouterTest, ValidateRangeInfiniteNotAtEdges) {
    // Case 1: -inf range exists but is not at first position.
    // We also keep a single +inf range so that lower_inf_count == upper_inf_count == 1,
    // and the error is triggered by the "at edges" check instead of the count check.
    {
        std::vector<TTabletRange> ranges;
        // finite range at index 0: [0,10)
        TTabletRange finite = make_single_long_range(0, true, 10, false);

        // r1 has no lower bound => -inf, but appears at index 1.
        TTabletRange r1;
        TTuple upper_tuple;
        upper_tuple.__set_values(std::vector<TVariant>{make_int_variant(20)});
        r1.__set_upper_bound(upper_tuple);
        r1.__set_upper_bound_included(false);

        // r2 is the +inf range at the last position: [20,+inf)
        TTabletRange r2 = make_single_long_range(20, true, std::nullopt, false);

        ranges.push_back(finite);
        ranges.push_back(r1);
        ranges.push_back(r2);

        RangeRouter router;
        auto st = router.init(ranges, int_types(1));
        ASSERT_FALSE(st.ok());
        assert_status_message_contains(st, "-inf/inf range must be set for the first and last tablet range");
    }

    // Case 2: +inf range exists but is not at last position.
    // Similarly, we keep a single -inf range so that the count check passes first.
    {
        std::vector<TTabletRange> ranges;

        // r0 has no lower bound => -inf and is placed at index 0.
        TTabletRange r0 = make_single_long_range(std::nullopt, false, 10, true); // (-inf,10]

        // r1 has no upper bound => +inf, but it is not the last range.
        TTabletRange r1 = make_single_long_range(10, true, std::nullopt, false); // [10,+inf)

        // finite range at the last index
        TTabletRange r2 = make_single_long_range(20, true, 30, false); // [20,30)

        ranges.push_back(r0);
        ranges.push_back(r1);
        ranges.push_back(r2);

        RangeRouter router;
        auto st = router.init(ranges, int_types(1));
        ASSERT_FALSE(st.ok());
        assert_status_message_contains(st, "-inf/inf range must be set for the first and last tablet range");
    }
}

// Adjacent ranges must have complementary inclusive/exclusive flags on the
// shared boundary; both-inclusive or both-exclusive should be rejected.
// NOLINTNEXTLINE
TEST_F(RangeRouterTest, ValidateRangeAdjacentInclusiveExclusiveOverlap) {
    // Case 1: both-inclusive at boundary 10: (-inf,10] and [10,+inf)
    {
        std::vector<TTabletRange> ranges;
        ranges.emplace_back(make_single_long_range(std::nullopt, false, 10, true)); // (-inf,10]
        ranges.emplace_back(make_single_long_range(10, true, std::nullopt, false)); // [10,+inf)

        RangeRouter router;
        auto st = router.init(ranges, int_types(1));
        ASSERT_FALSE(st.ok());
        assert_status_message_contains(
                st, "adjacent ranges are overlapping / not complementary for the inclusive/exclusive bound");
    }

    // Case 2: both-exclusive at boundary 10: (-inf,10) and (10,+inf)
    {
        std::vector<TTabletRange> ranges;
        ranges.emplace_back(make_single_long_range(std::nullopt, false, 10, false)); // (-inf,10)
        ranges.emplace_back(make_single_long_range(10, false, std::nullopt, false)); // (10,+inf)

        RangeRouter router;
        auto st = router.init(ranges, int_types(1));
        ASSERT_FALSE(st.ok());
        assert_status_message_contains(
                st, "adjacent ranges are overlapping / not complementary for the inclusive/exclusive bound");
    }
}

// Type mismatch on adjacent boundaries should be detected.
// NOLINTNEXTLINE
TEST_F(RangeRouterTest, ValidateRangeTypeMismatchAtBoundary) {
    std::vector<TTabletRange> ranges;

    // R0 upper bound uses INT (long_value)
    TTabletRange r0;
    {
        TVariant v_up = make_int_variant(10);
        TTuple upper;
        upper.__set_values(std::vector<TVariant>{v_up});
        r0.__set_upper_bound(upper);
        r0.__set_upper_bound_included(false);
    }

    // R1 lower bound uses VARCHAR (string_value) => type mismatch in TVariant payload.
    TTabletRange r1;
    {
        TVariant v_low = make_string_variant("10");
        TTuple lower;
        lower.__set_values(std::vector<TVariant>{v_low});
        r1.__set_lower_bound(lower);
        r1.__set_lower_bound_included(true);
    }

    ranges.push_back(r0);
    ranges.push_back(r1);

    RangeRouter router;
    auto st = router.init(ranges, int_types(1));
    ASSERT_FALSE(st.ok());
    assert_status_message_contains(st, "Type mismatch at column 0 between range[0] and range[1]");
}

// Adjacent boundaries with different values should be rejected as they would
// leave a gap or create overlap.
// NOLINTNEXTLINE
TEST_F(RangeRouterTest, ValidateRangeEndpointsNotEqual) {
    std::vector<TTabletRange> ranges;

    // R0: (-inf,10)
    TTabletRange r0 = make_single_long_range(std::nullopt, false, 10, false);
    // R1: [20,+inf) -> lower bound 20, which does not equal the previous upper bound 10.
    TTabletRange r1 = make_single_long_range(20, true, std::nullopt, false);

    ranges.push_back(r0);
    ranges.push_back(r1);

    RangeRouter router;
    auto st = router.init(ranges, int_types(1));
    ASSERT_FALSE(st.ok());
    assert_status_message_contains(st, "Range[0] != range[1] at column 0");
}

// ----------------------------------------------------------------------
// HLL type handling
// ----------------------------------------------------------------------

// HLL TVariant encoded using string_value only. RangeRouter currently does not
// support building HLL boundaries via datum_from_string(), but it should fail
// gracefully with a NotSupported status once _validate_range() passes.
// NOLINTNEXTLINE
TEST_F(RangeRouterTest, HllVariantInitNotSupported) {
    // Build two HLL ranges that satisfy _validate_range():
    //   R0: (-inf, "boundary"]
    //   R1: ("boundary", +inf)
    std::vector<TTabletRange> ranges;

    // R0: (-inf, "boundary")
    {
        TTabletRange r0;
        TTuple upper;
        upper.__set_values(std::vector<TVariant>{make_hll_variant("boundary")});
        r0.__set_upper_bound(upper);
        r0.__set_upper_bound_included(false);
        ranges.push_back(r0);
    }

    // R1: ["boundary", +inf)
    {
        TTabletRange r1;
        TTuple lower;
        lower.__set_values(std::vector<TVariant>{make_hll_variant("boundary")});
        r1.__set_lower_bound(lower);
        r1.__set_lower_bound_included(true);
        ranges.push_back(r1);
    }

    RangeRouter router;
    std::vector<TypeDescriptor> key_types{TypeDescriptor::create_hll_type()};
    Status st = router.init(ranges, key_types);
    // The exact error code is implementation-defined, but we at least
    // expect a NotSupported error rather than a crash.
    ASSERT_TRUE(st.is_not_supported()) << st.to_string();
}

// ----------------------------------------------------------------------
// Datetime TVariant with ISO-8601 + nanos format
// ----------------------------------------------------------------------

// Simulate FE sending a DATETIME boundary encoded as Instant.toString(),
// e.g. "2024-01-01T00:00:00.123456789Z". RangeRouter should still be able
// to initialize successfully via the generic datetime parser.
// NOLINTNEXTLINE
TEST_F(RangeRouterTest, DateTimeIsoWithNanosInitOk) {
    std::vector<TTabletRange> ranges;

    // Boundary in ISO-8601 format with 9 fractional digits and 'Z' suffix.
    const std::string boundary = "2024-01-01T00:00:00.123456789Z";

    // R0: (-inf, boundary)
    TTabletRange r0;
    {
        TVariant v_up = make_datetime_variant(boundary);
        TTuple upper;
        upper.__set_values(std::vector<TVariant>{v_up});
        r0.__set_upper_bound(upper);
        r0.__set_upper_bound_included(false);
    }

    // R1: [boundary, +inf)
    TTabletRange r1;
    {
        TVariant v_low = make_datetime_variant(boundary);
        TTuple lower;
        lower.__set_values(std::vector<TVariant>{v_low});
        r1.__set_lower_bound(lower);
        r1.__set_lower_bound_included(true);
    }

    ranges.push_back(r0);
    ranges.push_back(r1);

    RangeRouter router;
    std::vector<TypeDescriptor> key_types{TypeDescriptor::from_logical_type(TYPE_DATETIME)};
    // If the FE-style ISO-8601 datetime with nanos cannot be parsed, init()
    // would return an error here. We only care that initialization succeeds.
    ASSERT_TRUE(router.init(ranges, key_types).ok());
}

// ----------------------------------------------------------------------
// init() routing-key type validation (key_types vs declared boundary type)
// ----------------------------------------------------------------------

// init() must reject a routing-key type that is incompatible with the type
// declared by the tablet-range boundary (here: VARCHAR key vs INT boundary).
// NOLINTNEXTLINE
TEST_F(RangeRouterTest, InitRejectsKeyTypeIncompatibleWithBoundary) {
    std::vector<TTabletRange> ranges;
    ranges.emplace_back(make_single_long_range(std::nullopt, false, 10, false)); // (-inf, 10) on INT
    ranges.emplace_back(make_single_long_range(10, true, std::nullopt, false));  // [10, +inf) on INT

    RangeRouter router;
    Status st = router.init(ranges, varchar_types(1)); // key type VARCHAR != boundary INT
    ASSERT_FALSE(st.ok());
    ASSERT_TRUE(st.is_internal_error());
    assert_status_message_contains(st, "routing key type mismatch at column 0");
}

// init() succeeds when key types match the boundary types and the arity matches.
// NOLINTNEXTLINE
TEST_F(RangeRouterTest, InitAcceptsMatchingKeyTypesAndArity) {
    std::vector<TTabletRange> ranges;
    ranges.emplace_back(make_single_long_range(std::nullopt, false, 10, false));
    ranges.emplace_back(make_single_long_range(10, true, std::nullopt, false));

    RangeRouter router;
    ASSERT_TRUE(router.init(ranges, int_types(1)).ok());
}

// init() must reject a key_types arity that does not match the boundary arity.
// NOLINTNEXTLINE
TEST_F(RangeRouterTest, InitRejectsArityMismatch) {
    std::vector<TTabletRange> ranges;
    ranges.emplace_back(make_single_long_range(std::nullopt, false, 10, false)); // single-column boundary
    ranges.emplace_back(make_single_long_range(10, true, std::nullopt, false));

    RangeRouter router;
    Status st = router.init(ranges, int_types(2)); // arity 2 vs boundary arity 1
    ASSERT_FALSE(st.ok());
    ASSERT_TRUE(st.is_internal_error());
    assert_status_message_contains(st, "value size is not equal to column size");
}

// ----------------------------------------------------------------------
// Pre-evaluated key-columns overload
// ----------------------------------------------------------------------

// route_chunk_rows(key_columns, ...) routes rows to the correct tablets based
// solely on the supplied key columns (no Chunk / slot lookup).
// Ranges (INT, left-closed/right-open):
//   R0: (-inf, 10)  -> 100
//   R1: [10, 20)    -> 200
//   R2: [20, +inf)  -> 300
// NOLINTNEXTLINE
TEST_F(RangeRouterTest, RouteByPreEvaluatedColumns) {
    std::vector<TTabletRange> ranges;
    ranges.emplace_back(make_single_long_range(std::nullopt, false, 10, false));
    ranges.emplace_back(make_single_long_range(10, true, 20, false));
    ranges.emplace_back(make_single_long_range(20, true, std::nullopt, false));

    std::vector<int64_t> tablet_ids{100, 200, 300};

    RangeRouter router;
    ASSERT_TRUE(router.init(ranges, int_types(1)).ok());

    std::vector<int32_t> values{-5, 0, 5, 10, 11, 19, 20, 21, 100};
    auto col = FixedLengthColumn<int32_t>::create();
    for (int32_t v : values) {
        col->append(v);
    }
    std::vector<ColumnPtr> key_columns{col};

    std::vector<uint16_t> row_indices;
    for (size_t i = 0; i < values.size(); ++i) {
        row_indices.emplace_back(static_cast<uint16_t>(i));
    }
    std::vector<int64_t> routed_ids;

    ASSERT_TRUE(router.route_chunk_rows(key_columns, row_indices, tablet_ids, &routed_ids).ok());

    std::vector<int64_t> expected = {100, 100, 100, 200, 200, 200, 300, 300, 300};
    ASSERT_EQ(expected.size(), routed_ids.size());
    for (size_t i = 0; i < expected.size(); ++i) {
        ASSERT_EQ(expected[i], routed_ids[i]) << "row " << i << " value " << values[i] << " mismatch";
    }
}

// The pre-evaluated overload also honors the single (-inf, +inf) fast path:
// every row should be routed to the single candidate destination.
// NOLINTNEXTLINE
TEST_F(RangeRouterTest, RouteByPreEvaluatedColumnsSingleRange) {
    std::vector<TTabletRange> ranges(1); // (-inf, +inf)
    std::vector<int64_t> tablet_ids{42};

    RangeRouter router;
    ASSERT_TRUE(router.init(ranges, int_types(1)).ok());

    auto col = FixedLengthColumn<int32_t>::create();
    for (int32_t v : {-100, -1, 0, 5, 10, 100}) {
        col->append(v);
    }
    std::vector<ColumnPtr> key_columns{col};

    std::vector<uint16_t> row_indices{0, 1, 2, 3, 4, 5};
    std::vector<int64_t> routed_ids;

    ASSERT_TRUE(router.route_chunk_rows(key_columns, row_indices, tablet_ids, &routed_ids).ok());
    ASSERT_EQ(row_indices.size(), routed_ids.size());
    for (int64_t id : routed_ids) {
        ASSERT_EQ(42, id);
    }
}

namespace {

// Ranges (-inf, cuts[0]), [cuts[0], cuts[1]), ..., [cuts.back(), +inf).
std::vector<TTabletRange> ranges_cut_at(const std::vector<std::vector<TVariant>>& cuts) {
    std::vector<TTabletRange> ranges(cuts.size() + 1);
    for (size_t i = 0; i < cuts.size(); ++i) {
        TTuple cut;
        cut.__set_values(cuts[i]);
        ranges[i].__set_upper_bound(cut);
        ranges[i].__set_upper_bound_included(false);
        ranges[i + 1].__set_lower_bound(cut);
        ranges[i + 1].__set_lower_bound_included(true);
    }
    return ranges;
}

// A CHAR column whose values are padded with NULs to |width|, the way OlapTableSink pads a CHAR slot
// before the rows are routed. std::nullopt is a NULL and makes the column nullable.
ColumnPtr make_padded_char_column(const std::vector<std::optional<std::string>>& values, size_t width) {
    bool has_null = false;
    for (const auto& v : values) has_null |= !v.has_value();
    MutableColumnPtr column =
            has_null ? MutableColumnPtr(NullableColumn::create(BinaryColumn::create(), NullColumn::create()))
                     : MutableColumnPtr(BinaryColumn::create());
    for (const auto& v : values) {
        if (!v.has_value()) {
            column->append_nulls(1);
            continue;
        }
        std::string padded = *v;
        padded.resize(width, '\0');
        column->append_datum(Datum(Slice(padded)));
    }
    return column;
}

ColumnPtr make_int_column(const std::vector<int32_t>& values) {
    auto column = FixedLengthColumn<int32_t>::create();
    for (auto v : values) column->append(v);
    return column;
}

std::vector<uint16_t> all_rows(size_t n) {
    std::vector<uint16_t> rows(n);
    std::iota(rows.begin(), rows.end(), 0);
    return rows;
}

// Routes a (CHAR, INT) chunk through the slot-descriptor entry point.
std::vector<int64_t> route_char_int_chunk(RangeRouter* router, const ColumnPtr& c1, const ColumnPtr& c2,
                                          const TypeDescriptor& char_type, const std::vector<uint16_t>& rows,
                                          const std::vector<int64_t>& tablet_ids) {
    Chunk chunk;
    chunk.append_column(c1, 0);
    chunk.append_column(c2, 1);
    SlotDescriptor slot1(0, "c1", char_type);
    SlotDescriptor slot2(1, "c2", TYPE_INT_DESC);
    std::vector<SlotDescriptor*> slots{&slot1, &slot2};
    chunk.set_slot_id_to_index(slot1.id(), 0);
    chunk.set_slot_id_to_index(slot2.id(), 1);
    std::vector<int64_t> routed;
    CHECK_OK(router->route_chunk_rows(&chunk, slots, rows, tablet_ids, &routed));
    return routed;
}

} // namespace

// The range bounds are parsed with their CHAR values cut at the first NUL, while the sink pads a
// CHAR slot with NULs before routing. A padded "b" must still compare equal to the bound "b", so
// that the INT column decides: ("b", 600) belongs before the cut ("b", 632).
TEST_F(RangeRouterTest, CompositeCharCutRoutesPaddedRowsByValue) {
    const TypeDescriptor char4 = TypeDescriptor::create_char_type(4);
    RangeRouter router;
    ASSERT_OK(router.init(ranges_cut_at({{make_char_variant("b"), make_int_variant(632)}}), {char4, TYPE_INT_DESC}));
    auto c1 = make_padded_char_column({"a", "b", "b", "b", "c"}, 4);
    auto c2 = make_int_column({900, 600, 632, 700, 0});
    EXPECT_EQ((std::vector<int64_t>{100, 100, 200, 200, 200}),
              route_char_int_chunk(&router, c1, c2, char4, all_rows(5), {100, 200}));
    // The values sent on to storage keep their padding.
    for (size_t i = 0; i < c1->size(); ++i) {
        EXPECT_EQ(4u, c1->get(i).get_slice().size) << "row " << i;
    }
}

// The per-index distribution expressions route by evaluated key columns, where a CHAR SlotRef is
// typed VARCHAR but still holds the padded bytes. The bound's declared CHAR type decides.
TEST_F(RangeRouterTest, CompositeCharCutRoutesPaddedKeyColumnsByValue) {
    RangeRouter router;
    ASSERT_OK(router.init(ranges_cut_at({{make_char_variant("b"), make_int_variant(632)}}),
                          {TYPE_VARCHAR_DESC, TYPE_INT_DESC}));
    std::vector<ColumnPtr> key_columns{make_padded_char_column({"a", "b", "b", "b", "c"}, 4),
                                       make_int_column({900, 600, 632, 700, 0})};
    std::vector<int64_t> routed;
    ASSERT_OK(router.route_chunk_rows(key_columns, all_rows(5), {100, 200}, &routed));
    EXPECT_EQ((std::vector<int64_t>{100, 100, 200, 200, 200}), routed);
}

// One partition's rows: a non-contiguous subset, answered in the order asked.
TEST_F(RangeRouterTest, CompositeCharCutRoutesASubsetOfRows) {
    const TypeDescriptor char4 = TypeDescriptor::create_char_type(4);
    RangeRouter router;
    ASSERT_OK(router.init(ranges_cut_at({{make_char_variant("b"), make_int_variant(632)}}), {char4, TYPE_INT_DESC}));
    auto c1 = make_padded_char_column({"a", "b", "b", "b", "c"}, 4);
    auto c2 = make_int_column({900, 600, 632, 700, 0});
    EXPECT_EQ((std::vector<int64_t>{200, 100, 200}),
              route_char_int_chunk(&router, c1, c2, char4, {4, 1, 3}, {100, 200}));
}

TEST_F(RangeRouterTest, NullableCharRoutingColumnSortsNullsFirst) {
    const TypeDescriptor char4 = TypeDescriptor::create_char_type(4);
    RangeRouter router;
    ASSERT_OK(router.init(ranges_cut_at({{make_char_variant("b"), make_int_variant(632)}}), {char4, TYPE_INT_DESC}));
    auto c1 = make_padded_char_column({std::nullopt, "b", "b"}, 4);
    auto c2 = make_int_column({700, 600, 700});
    EXPECT_EQ((std::vector<int64_t>{100, 100, 200}),
              route_char_int_chunk(&router, c1, c2, char4, all_rows(3), {100, 200}));
}

// The first cut's CHAR value is a NULL, so the column is known to be CHAR only from that NULL's
// declared type; the later cut ("b", 632) must still be compared by value.
TEST_F(RangeRouterTest, CharCutWithNullValueRoutesPaddedRows) {
    const TypeDescriptor char4 = TypeDescriptor::create_char_type(4);
    RangeRouter router;
    ASSERT_OK(router.init(ranges_cut_at({{make_null_variant(char4), make_int_variant(5)},
                                         {make_char_variant("b"), make_int_variant(632)}}),
                          {char4, TYPE_INT_DESC}));
    auto c1 = make_padded_char_column({std::nullopt, std::nullopt, "b", "b"}, 4);
    auto c2 = make_int_column({4, 5, 600, 632});
    EXPECT_EQ((std::vector<int64_t>{100, 200, 200, 300}),
              route_char_int_chunk(&router, c1, c2, char4, all_rows(4), {100, 200, 300}));
}

// An empty CHAR value in a column that never allocated its byte buffer sorts before any other.
TEST_F(RangeRouterTest, EmptyCharValueRoutesBeforeOtherValues) {
    RangeRouter router;
    ASSERT_OK(router.init(ranges_cut_at({{make_char_variant("b"), make_int_variant(632)}}),
                          {TYPE_VARCHAR_DESC, TYPE_INT_DESC}));
    auto c1 = BinaryColumn::create();
    c1->append_default();
    std::vector<ColumnPtr> key_columns{std::move(c1), make_int_column({9})};
    std::vector<int64_t> routed;
    ASSERT_OK(router.route_chunk_rows(key_columns, all_rows(1), {100, 200}, &routed));
    EXPECT_EQ((std::vector<int64_t>{100}), routed);
}

TEST_F(RangeRouterTest, SingleColumnCharCutRoutesPaddedRows) {
    const TypeDescriptor char4 = TypeDescriptor::create_char_type(4);
    RangeRouter router;
    ASSERT_OK(router.init(ranges_cut_at({{make_char_variant("b")}}), {char4}));
    std::vector<ColumnPtr> key_columns{make_padded_char_column({"a", "b", "c"}, 4)};
    std::vector<int64_t> routed;
    ASSERT_OK(router.route_chunk_rows(key_columns, all_rows(3), {100, 200}, &routed));
    EXPECT_EQ((std::vector<int64_t>{100, 200, 200}), routed);
}

// Only CHAR values are cut at a NUL: a VARCHAR value may hold NUL bytes and compares as is.
TEST_F(RangeRouterTest, VarcharValuesWithNulBytesAreNotCut) {
    const std::string b_nul("b\0", 2);
    RangeRouter router;
    ASSERT_OK(router.init(ranges_cut_at({{make_varchar_variant(b_nul), make_int_variant(5)}}),
                          {TYPE_VARCHAR_DESC, TYPE_INT_DESC}));
    auto c1 = BinaryColumn::create();
    c1->append_string("b");
    c1->append_string(b_nul);
    c1->append_string(b_nul);
    std::vector<ColumnPtr> key_columns{std::move(c1), make_int_column({9, 4, 5})};
    std::vector<int64_t> routed;
    ASSERT_OK(router.route_chunk_rows(key_columns, all_rows(3), {100, 200}, &routed));
    EXPECT_EQ((std::vector<int64_t>{100, 100, 200}), routed);
}

// With a CHAR column in the key the CHAR-aware comparison is used, but it still cuts only the CHAR
// column: the VARCHAR column after it compares its NUL bytes as they are.
TEST_F(RangeRouterTest, VarcharNextToACharColumnIsNotCut) {
    const std::string b_nul("b\0", 2);
    RangeRouter router;
    ASSERT_OK(router.init(ranges_cut_at({{make_char_variant("a"), make_varchar_variant(b_nul), make_int_variant(5)}}),
                          {TYPE_VARCHAR_DESC, TYPE_VARCHAR_DESC, TYPE_INT_DESC}));
    auto c2 = BinaryColumn::create();
    c2->append_string("b");
    c2->append_string(b_nul);
    c2->append_string(b_nul);
    std::vector<ColumnPtr> key_columns{make_padded_char_column({"a", "a", "a"}, 4), std::move(c2),
                                       make_int_column({9, 4, 5})};
    std::vector<int64_t> routed;
    ASSERT_OK(router.route_chunk_rows(key_columns, all_rows(3), {100, 200}, &routed));
    EXPECT_EQ((std::vector<int64_t>{100, 100, 200}), routed);
}

// Routing does not depend on the width recorded with the bound: a CHAR(4) bound and rows padded to
// 8 bytes route as rows padded to 4 do.
TEST_F(RangeRouterTest, CharSlotWiderThanBoundRoutesTheSame) {
    TVariant b_char4;
    b_char4.__set_type(TypeDescriptor::create_char_type(4).to_thrift());
    b_char4.__set_value("b");
    const TypeDescriptor char8 = TypeDescriptor::create_char_type(8);
    RangeRouter router;
    ASSERT_OK(router.init(ranges_cut_at({{b_char4, make_int_variant(632)}}), {char8, TYPE_INT_DESC}));
    auto c1 = make_padded_char_column({"a", "b", "b", "b", "c"}, 8);
    auto c2 = make_int_column({900, 600, 632, 700, 0});
    EXPECT_EQ((std::vector<int64_t>{100, 100, 200, 200, 200}),
              route_char_int_chunk(&router, c1, c2, char8, all_rows(5), {100, 200}));
}

} // namespace starrocks
