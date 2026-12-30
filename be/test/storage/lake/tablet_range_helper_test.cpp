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

#include "storage/lake/tablet_range_helper.h"

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <array>

#include "base/testutil/assert.h"
#include "column/binary_column.h"
#include "column/chunk_factory.h"
#include "column/column_helper.h"
#include "column/raw_data_visitor.h"
#include "gen_cpp/AgentService_types.h"
#include "storage/chunk_helper.h"
#include "storage/tablet_range.h"
#include "storage/tablet_schema.h"
#include "storage_primitive/primary_key_encoder.h"
#include "testutil/column_test_helper.h"
#include "types/type_descriptor.h"

namespace starrocks::lake {

using google::protobuf::RepeatedPtrField;

namespace {

static VariantTuple make_int_tuple(int32_t value) {
    VariantTuple tuple;
    tuple.append(DatumVariant(get_type_info(LogicalType::TYPE_INT), Datum(value)));
    return tuple;
}

static TuplePB make_int_tuple_pb(int32_t value) {
    TuplePB tuple_pb;
    make_int_tuple(value).to_proto(&tuple_pb);
    return tuple_pb;
}

} // namespace

TEST(TabletRangeHelperTest, test_tablet_range_intersect) {
    TabletRange lhs(make_int_tuple(1), make_int_tuple(10), true, false);
    TabletRange rhs(make_int_tuple(5), make_int_tuple(12), true, false);
    ASSIGN_OR_ABORT(auto r1, lhs.intersect(rhs));
    EXPECT_TRUE(r1.lower_bound_included());
    EXPECT_FALSE(r1.upper_bound_included());
    EXPECT_EQ(0, r1.lower_bound().compare(make_int_tuple(5)));
    EXPECT_EQ(0, r1.upper_bound().compare(make_int_tuple(10)));

    TabletRange rhs2(make_int_tuple(10), make_int_tuple(12), true, false);
    ASSIGN_OR_ABORT(auto r2, lhs.intersect(rhs2));
    EXPECT_TRUE(r2.is_empty());
    EXPECT_EQ(0, r2.lower_bound().compare(make_int_tuple(10)));
    EXPECT_EQ(0, r2.upper_bound().compare(make_int_tuple(10)));
    EXPECT_TRUE(r2.lower_bound_included());
    EXPECT_FALSE(r2.upper_bound_included());

    TabletRange lhs_all;
    TabletRange rhs3(make_int_tuple(3), make_int_tuple(4), true, false);
    ASSIGN_OR_ABORT(auto r3, lhs_all.intersect(rhs3));
    EXPECT_EQ(0, r3.lower_bound().compare(make_int_tuple(3)));
    EXPECT_EQ(0, r3.upper_bound().compare(make_int_tuple(4)));
}

TEST(TabletRangeHelperTest, test_tablet_range_intersect_branch_coverage) {
    // rhs has minimum lower bound.
    TabletRange rhs_min;
    TabletRangePB rhs_min_pb;
    rhs_min_pb.mutable_upper_bound()->CopyFrom(make_int_tuple_pb(8));
    rhs_min_pb.set_upper_bound_included(false);
    ASSERT_OK(rhs_min.from_proto(rhs_min_pb));
    TabletRange lhs1(make_int_tuple(3), make_int_tuple(10), true, false);
    ASSIGN_OR_ABORT(auto r1, lhs1.intersect(rhs_min));
    EXPECT_EQ(0, r1.lower_bound().compare(make_int_tuple(3)));
    EXPECT_EQ(0, r1.upper_bound().compare(make_int_tuple(8)));
    EXPECT_TRUE(r1.lower_bound_included());
    EXPECT_FALSE(r1.upper_bound_included());

    // lower cmp > 0, upper cmp > 0.
    TabletRange lhs2(make_int_tuple(5), make_int_tuple(12), true, false);
    TabletRange rhs2(make_int_tuple(3), make_int_tuple(8), true, true);
    ASSIGN_OR_ABORT(auto r2, lhs2.intersect(rhs2));
    EXPECT_EQ(0, r2.lower_bound().compare(make_int_tuple(5)));
    EXPECT_EQ(0, r2.upper_bound().compare(make_int_tuple(8)));
    EXPECT_TRUE(r2.lower_bound_included());
    EXPECT_TRUE(r2.upper_bound_included());

    // lower cmp < 0, upper cmp < 0.
    TabletRange lhs3(make_int_tuple(1), make_int_tuple(7), true, false);
    TabletRange rhs3(make_int_tuple(3), make_int_tuple(9), false, true);
    ASSIGN_OR_ABORT(auto r3, lhs3.intersect(rhs3));
    EXPECT_EQ(0, r3.lower_bound().compare(make_int_tuple(3)));
    EXPECT_EQ(0, r3.upper_bound().compare(make_int_tuple(7)));
    EXPECT_FALSE(r3.lower_bound_included());
    EXPECT_FALSE(r3.upper_bound_included());

    // lower cmp == 0.
    TabletRange lhs4(make_int_tuple(5), make_int_tuple(10), true, false);
    TabletRange rhs4(make_int_tuple(5), make_int_tuple(12), false, true);
    ASSIGN_OR_ABORT(auto r4, lhs4.intersect(rhs4));
    EXPECT_EQ(0, r4.lower_bound().compare(make_int_tuple(5)));
    EXPECT_FALSE(r4.lower_bound_included());

    // rhs has maximum upper bound.
    TabletRange rhs_max;
    TabletRangePB rhs_max_pb;
    rhs_max_pb.mutable_lower_bound()->CopyFrom(make_int_tuple_pb(6));
    rhs_max_pb.set_lower_bound_included(true);
    ASSERT_OK(rhs_max.from_proto(rhs_max_pb));
    TabletRange lhs5(make_int_tuple(4), make_int_tuple(9), true, true);
    ASSIGN_OR_ABORT(auto r5, lhs5.intersect(rhs_max));
    EXPECT_EQ(0, r5.upper_bound().compare(make_int_tuple(9)));
    EXPECT_TRUE(r5.upper_bound_included());

    // upper cmp == 0.
    TabletRange lhs6(make_int_tuple(1), make_int_tuple(10), true, true);
    TabletRange rhs6(make_int_tuple(2), make_int_tuple(10), true, false);
    ASSIGN_OR_ABORT(auto r6, lhs6.intersect(rhs6));
    EXPECT_EQ(0, r6.upper_bound().compare(make_int_tuple(10)));
    EXPECT_FALSE(r6.upper_bound_included());

    // Canonicalize empty range.
    TabletRange lhs7(make_int_tuple(10), make_int_tuple(20), true, false);
    TabletRange rhs7(make_int_tuple(1), make_int_tuple(5), true, false);
    ASSIGN_OR_ABORT(auto r7, lhs7.intersect(rhs7));
    EXPECT_TRUE(r7.is_empty());
    EXPECT_EQ(0, r7.lower_bound().compare(make_int_tuple(10)));
    EXPECT_EQ(0, r7.upper_bound().compare(make_int_tuple(10)));
    EXPECT_TRUE(r7.lower_bound_included());
    EXPECT_FALSE(r7.upper_bound_included());
}

TEST(TabletRangeHelperTest, test_create_sst_seek_range_from) {
    TabletSchemaPB schema_pb;
    schema_pb.set_keys_type(PRIMARY_KEYS);
    schema_pb.set_primary_key_encoding_type(PrimaryKeyEncodingTypePB::PK_ENCODING_TYPE_V2);

    // c0, c1 are keys
    auto c0 = schema_pb.add_column();
    c0->set_name("c0");
    c0->set_type("INT");
    c0->set_is_key(true);
    c0->set_is_nullable(false);

    auto c1 = schema_pb.add_column();
    c1->set_name("c1");
    c1->set_type("INT");
    c1->set_is_key(true);
    c1->set_is_nullable(false);

    auto c2 = schema_pb.add_column();
    c2->set_name("c2");
    c2->set_type("INT");
    c2->set_is_key(false);
    c2->set_is_nullable(true);

    // Case 1: sort keys are the same as pk keys (c0, c1) -> index (0, 1)
    schema_pb.clear_sort_key_idxes();
    schema_pb.add_sort_key_idxes(0);
    schema_pb.add_sort_key_idxes(1);

    auto tablet_schema = TabletSchema::create(schema_pb);

    TabletRangePB range_pb;
    auto lower = range_pb.mutable_lower_bound();
    auto v0 = lower->add_values();
    v0->mutable_type()->CopyFrom(TYPE_INT_DESC.to_protobuf());
    v0->set_value("1");
    auto v1 = lower->add_values();
    v1->mutable_type()->CopyFrom(TYPE_INT_DESC.to_protobuf());
    v1->set_value("2");
    range_pb.set_lower_bound_included(true);

    auto res = TabletRangeHelper::create_sst_seek_range_from(range_pb, tablet_schema);
    ASSERT_OK(res.status());
    ASSERT_FALSE(res.value().seek_key.empty());

    // Case 2: the sort key is a permutation of the keys. A primary-key tablet's range is always in
    // primary-key space, so the sort key does not enter the encoding and the result is unchanged.
    schema_pb.clear_sort_key_idxes();
    schema_pb.add_sort_key_idxes(1);
    schema_pb.add_sort_key_idxes(0);
    auto reordered_schema = TabletSchema::create(schema_pb);
    auto res2 = TabletRangeHelper::create_sst_seek_range_from(range_pb, reordered_schema);
    ASSERT_OK(res2.status());
    ASSERT_EQ(res.value().seek_key, res2.value().seek_key);

    // Case 3: ORDER BY a value column -- still primary-key space, still the same encoding.
    schema_pb.clear_sort_key_idxes();
    schema_pb.add_sort_key_idxes(2);
    schema_pb.add_sort_key_idxes(0);
    auto separate_sort_key_schema = TabletSchema::create(schema_pb);
    ASSERT_TRUE(separate_sort_key_schema->has_separate_sort_key());
    auto res3 = TabletRangeHelper::create_sst_seek_range_from(range_pb, separate_sort_key_schema);
    ASSERT_OK(res3.status());
    ASSERT_EQ(res.value().seek_key, res3.value().seek_key);
}

TEST(TabletRangeHelperTest, test_range_key_idxes) {
    TabletSchemaPB schema_pb;
    auto add_column = [&](const char* name, bool is_key) {
        auto c = schema_pb.add_column();
        c->set_name(name);
        c->set_type("INT");
        c->set_is_key(is_key);
        c->set_is_nullable(!is_key);
        c->set_aggregation(is_key ? "NONE" : "REPLACE");
    };
    add_column("c0", true);
    add_column("c1", true);
    add_column("c2", false);
    schema_pb.add_sort_key_idxes(2);
    schema_pb.add_sort_key_idxes(0);

    // A primary-key tablet routes by primary key whatever its physical order is.
    schema_pb.set_keys_type(PRIMARY_KEYS);
    EXPECT_EQ(std::vector<ColumnId>({0, 1}), TabletRangeHelper::range_key_idxes(*TabletSchema::create(schema_pb)));

    // Every other key model keeps the historical sort-key boundary semantics.
    schema_pb.set_keys_type(DUP_KEYS);
    EXPECT_EQ(std::vector<ColumnId>({2, 0}), TabletRangeHelper::range_key_idxes(*TabletSchema::create(schema_pb)));
}

TEST(TabletRangeHelperTest, test_primary_key_range_filter_with_separate_sort_key) {
    TabletSchemaPB schema_pb;
    schema_pb.set_keys_type(PRIMARY_KEYS);
    schema_pb.set_primary_key_encoding_type(PrimaryKeyEncodingTypePB::PK_ENCODING_TYPE_V2);
    const std::array<std::string, 3> column_names = {"c0", "c1", "c2"};
    for (int i = 0; i < 3; ++i) {
        auto* column = schema_pb.add_column();
        column->set_name(column_names[i]);
        column->set_type("INT");
        column->set_is_key(i < 2);
        column->set_is_nullable(false);
    }
    schema_pb.add_sort_key_idxes(2);
    auto tablet_schema = TabletSchema::create(schema_pb);

    TabletRangePB range;
    range.mutable_lower_bound()->CopyFrom(make_int_tuple_pb(2));
    *range.mutable_lower_bound()->add_values() = make_int_tuple_pb(0).values(0);
    range.set_lower_bound_included(true);
    range.mutable_upper_bound()->CopyFrom(make_int_tuple_pb(4));
    *range.mutable_upper_bound()->add_values() = make_int_tuple_pb(0).values(0);
    range.set_upper_bound_included(false);

    auto chunk = ChunkFactory::new_chunk(ChunkHelper::convert_schema(tablet_schema), 4);
    const std::vector<std::pair<int32_t, int32_t>> keys = {{1, 9}, {2, 0}, {3, 5}, {4, 0}};
    for (const auto& [c0, c1] : keys) {
        chunk->get_column_raw_ptr_by_index(0)->append_datum(Datum(c0));
        chunk->get_column_raw_ptr_by_index(1)->append_datum(Datum(c1));
        chunk->get_column_raw_ptr_by_index(2)->append_datum(Datum(100));
    }

    ASSIGN_OR_ABORT(auto pk_filter, PrimaryKeyRangeFilter::create(range, tablet_schema));
    ASSIGN_OR_ABORT(auto filter, pk_filter.build(*chunk));
    ASSERT_EQ(4, filter.size());
    EXPECT_EQ(0, filter[0]);
    EXPECT_EQ(1, filter[1]);
    EXPECT_EQ(1, filter[2]);
    EXPECT_EQ(0, filter[3]);

    // The same instance is reused chunk after chunk during a compaction: a second call must not be
    // polluted by the encoded keys of the first.
    auto chunk2 = ChunkFactory::new_chunk(ChunkHelper::convert_schema(tablet_schema), 2);
    for (const auto& [c0, c1] : std::vector<std::pair<int32_t, int32_t>>{{0, 0}, {2, 5}}) {
        chunk2->get_column_raw_ptr_by_index(0)->append_datum(Datum(c0));
        chunk2->get_column_raw_ptr_by_index(1)->append_datum(Datum(c1));
        chunk2->get_column_raw_ptr_by_index(2)->append_datum(Datum(100));
    }
    ASSIGN_OR_ABORT(auto filter2, pk_filter.build(*chunk2));
    ASSERT_EQ(2, filter2.size());
    EXPECT_EQ(0, filter2[0]);
    EXPECT_EQ(1, filter2[1]);

    ASSIGN_OR_ABORT(auto empty,
                    pk_filter.build(*ChunkFactory::new_chunk(ChunkHelper::convert_schema(tablet_schema), 0)));
    EXPECT_TRUE(empty.empty());
}

// NULL on a non-nullable PK column is treated as type-minimum (MIN sentinel from FE).
TEST(TabletRangeHelperTest, test_non_nullable_key_null_fills_type_min) {
    TabletSchemaPB schema_pb;
    schema_pb.set_keys_type(PRIMARY_KEYS);
    schema_pb.set_primary_key_encoding_type(PrimaryKeyEncodingTypePB::PK_ENCODING_TYPE_V2);

    auto c0 = schema_pb.add_column();
    c0->set_name("c0");
    c0->set_type("INT");
    c0->set_is_key(true);
    c0->set_is_nullable(false);

    schema_pb.clear_sort_key_idxes();
    schema_pb.add_sort_key_idxes(0);
    auto tablet_schema = TabletSchema::create(schema_pb);

    TabletRangePB range_pb;
    auto lower = range_pb.mutable_lower_bound();
    auto v0 = lower->add_values();
    v0->mutable_type()->CopyFrom(TYPE_INT_DESC.to_protobuf());
    v0->set_variant_type(VariantTypePB::NULL_VALUE);
    range_pb.set_lower_bound_included(true);

    // Should succeed — NULL is filled with INT_MIN.
    auto res = TabletRangeHelper::create_sst_seek_range_from(range_pb, tablet_schema);
    ASSERT_OK(res.status());
    ASSERT_FALSE(res.value().seek_key.empty());
}

TEST(TabletRangeHelperTest, test_create_sst_seek_range_requires_v2_encoding) {
    TabletSchemaPB schema_pb;
    schema_pb.set_keys_type(PRIMARY_KEYS);
    schema_pb.set_primary_key_encoding_type(PrimaryKeyEncodingTypePB::PK_ENCODING_TYPE_V1);

    auto c0 = schema_pb.add_column();
    c0->set_name("c0");
    c0->set_type("INT");
    c0->set_is_key(true);
    c0->set_is_nullable(false);

    schema_pb.clear_sort_key_idxes();
    schema_pb.add_sort_key_idxes(0);
    auto tablet_schema = TabletSchema::create(schema_pb);

    TabletRangePB range_pb;
    auto lower = range_pb.mutable_lower_bound();
    auto v0 = lower->add_values();
    v0->mutable_type()->CopyFrom(TYPE_INT_DESC.to_protobuf());
    v0->set_value("1");
    range_pb.set_lower_bound_included(true);

    auto res = TabletRangeHelper::create_sst_seek_range_from(range_pb, tablet_schema);
    ASSERT_FALSE(res.ok());
    ASSERT_TRUE(res.status().is_invalid_argument());
    ASSERT_THAT(res.status().to_string(),
                testing::HasSubstr("Big-endian encoding is required for range-distribution table in share data mode"));
}

TEST(TabletRangeHelperTest, test_convert_t_range_to_pb_range_full_range) {
    TTabletRange t_range;

    // Set lower bound with multiple values
    TTuple lower_bound;

    TVariant value1;
    TTypeDesc type_desc1;
    type_desc1.types.resize(1);
    type_desc1.__isset.types = true;
    type_desc1.types[0].type = TTypeNodeType::SCALAR;
    type_desc1.types[0].scalar_type.__set_type(TPrimitiveType::INT);
    type_desc1.types[0].__isset.scalar_type = true;
    value1.__set_type(type_desc1);
    value1.__set_value("100");
    value1.__set_variant_type(TVariantType::NORMAL_VALUE);
    lower_bound.values.push_back(value1);

    TVariant value2;
    TTypeDesc type_desc2;
    type_desc2.types.resize(1);
    type_desc2.__isset.types = true;
    type_desc2.types[0].type = TTypeNodeType::SCALAR;
    type_desc2.types[0].scalar_type.__set_type(TPrimitiveType::VARCHAR);
    type_desc2.types[0].scalar_type.__set_len(10);
    type_desc2.types[0].__isset.scalar_type = true;
    value2.__set_type(type_desc2);
    value2.__set_value("test_str");
    value2.__set_variant_type(TVariantType::NORMAL_VALUE);
    lower_bound.values.push_back(value2);

    t_range.__set_lower_bound(lower_bound);

    // Set upper bound with multiple values
    TTuple upper_bound;

    TVariant value3;
    value3.__set_type(type_desc1);
    value3.__set_value("200");
    value3.__set_variant_type(TVariantType::NORMAL_VALUE);
    upper_bound.values.push_back(value3);

    TVariant value4;
    value4.__set_type(type_desc2);
    value4.__set_value("test_end");
    value4.__set_variant_type(TVariantType::NORMAL_VALUE);
    upper_bound.values.push_back(value4);

    t_range.__set_upper_bound(upper_bound);
    t_range.__set_lower_bound_included(true);
    t_range.__set_upper_bound_included(false);

    // Convert and verify
    auto res = TabletRangeHelper::convert_t_range_to_pb_range(t_range);
    ASSERT_OK(res.status());
    TabletRangePB pb_range = res.value();

    ASSERT_TRUE(pb_range.has_lower_bound());
    ASSERT_EQ(2, pb_range.lower_bound().values_size());
    ASSERT_EQ("100", pb_range.lower_bound().values(0).value());
    ASSERT_EQ(VariantTypePB::NORMAL_VALUE, pb_range.lower_bound().values(0).variant_type());
    ASSERT_EQ("test_str", pb_range.lower_bound().values(1).value());

    ASSERT_TRUE(pb_range.has_upper_bound());
    ASSERT_EQ(2, pb_range.upper_bound().values_size());
    ASSERT_EQ("200", pb_range.upper_bound().values(0).value());
    ASSERT_EQ("test_end", pb_range.upper_bound().values(1).value());

    ASSERT_TRUE(pb_range.has_lower_bound_included());
    ASSERT_TRUE(pb_range.lower_bound_included());
    ASSERT_TRUE(pb_range.has_upper_bound_included());
    ASSERT_FALSE(pb_range.upper_bound_included());
}

TEST(TabletRangeHelperTest, test_convert_t_range_to_pb_range_with_nulls) {
    TTabletRange t_range;

    // Lower bound with NULL value
    TTuple lower_bound;

    TVariant null_value;
    TTypeDesc type_desc;
    type_desc.types.resize(1);
    type_desc.__isset.types = true;
    type_desc.types[0].type = TTypeNodeType::SCALAR;
    type_desc.types[0].scalar_type.__set_type(TPrimitiveType::INT);
    type_desc.types[0].__isset.scalar_type = true;
    null_value.__set_type(type_desc);
    null_value.__set_variant_type(TVariantType::NULL_VALUE);
    lower_bound.values.push_back(null_value);

    t_range.__set_lower_bound(lower_bound);
    t_range.__set_lower_bound_included(true);

    // Convert and verify
    auto res = TabletRangeHelper::convert_t_range_to_pb_range(t_range);
    ASSERT_OK(res.status());
    TabletRangePB pb_range = res.value();

    ASSERT_TRUE(pb_range.has_lower_bound());
    ASSERT_EQ(1, pb_range.lower_bound().values_size());
    ASSERT_EQ(VariantTypePB::NULL_VALUE, pb_range.lower_bound().values(0).variant_type());
    ASSERT_FALSE(pb_range.lower_bound().values(0).has_value());
    ASSERT_TRUE(pb_range.has_lower_bound_included());
    ASSERT_TRUE(pb_range.lower_bound_included());
    ASSERT_FALSE(pb_range.has_upper_bound());
}

// MINIMUM/MAXIMUM in TTabletRange should be rejected at conversion time.
TEST(TabletRangeHelperTest, test_convert_t_range_to_pb_range_rejects_min_max_in_lower) {
    TTabletRange t_range;
    TTuple lower_bound;
    TVariant min_value;
    TTypeDesc type_desc;
    type_desc.types.resize(1);
    type_desc.__isset.types = true;
    type_desc.types[0].type = TTypeNodeType::SCALAR;
    type_desc.types[0].scalar_type.__set_type(TPrimitiveType::BIGINT);
    type_desc.types[0].__isset.scalar_type = true;
    min_value.__set_type(type_desc);
    min_value.__set_variant_type(TVariantType::MINIMUM);
    lower_bound.values.push_back(min_value);
    t_range.__set_lower_bound(lower_bound);

    auto res = TabletRangeHelper::convert_t_range_to_pb_range(t_range);
    ASSERT_FALSE(res.ok());
    ASSERT_TRUE(res.status().is_invalid_argument());
    ASSERT_THAT(res.status().to_string(),
                testing::HasSubstr("MINIMUM/MAXIMUM variant is not supported in tablet range"));
}

TEST(TabletRangeHelperTest, test_convert_t_range_to_pb_range_only_lower_bound) {
    TTabletRange t_range;

    TTuple lower_bound;
    TVariant value;
    TTypeDesc type_desc;
    type_desc.types.resize(1);
    type_desc.__isset.types = true;
    type_desc.types[0].type = TTypeNodeType::SCALAR;
    type_desc.types[0].scalar_type.__set_type(TPrimitiveType::DOUBLE);
    type_desc.types[0].__isset.scalar_type = true;
    value.__set_type(type_desc);
    value.__set_value("3.14159");
    value.__set_variant_type(TVariantType::NORMAL_VALUE);
    lower_bound.values.push_back(value);

    t_range.__set_lower_bound(lower_bound);
    t_range.__set_lower_bound_included(false);

    auto res = TabletRangeHelper::convert_t_range_to_pb_range(t_range);
    ASSERT_OK(res.status());
    TabletRangePB pb_range = res.value();

    ASSERT_TRUE(pb_range.has_lower_bound());
    ASSERT_EQ(1, pb_range.lower_bound().values_size());
    ASSERT_EQ("3.14159", pb_range.lower_bound().values(0).value());
    ASSERT_TRUE(pb_range.has_lower_bound_included());
    ASSERT_FALSE(pb_range.lower_bound_included());
    ASSERT_FALSE(pb_range.has_upper_bound());
    ASSERT_FALSE(pb_range.has_upper_bound_included());
}

// TabletRange.toThrift() sets BOTH *_bound_included flags unconditionally, so a one-sided or Range.all
// range arrives with a stray inclusivity flag whose matching bound is absent. convert_t_range_to_pb_range
// must persist an inclusivity flag only alongside a present bound, otherwise the persisted metadata is
// inconsistent (has_*_bound_included() == true while has_*_bound() == false).
TEST(TabletRangeHelperTest, test_convert_t_range_drops_included_flag_without_bound) {
    TTabletRange t_range;

    TTuple lower_bound;
    TVariant value;
    TTypeDesc type_desc;
    type_desc.types.resize(1);
    type_desc.__isset.types = true;
    type_desc.types[0].type = TTypeNodeType::SCALAR;
    type_desc.types[0].scalar_type.__set_type(TPrimitiveType::INT);
    type_desc.types[0].__isset.scalar_type = true;
    value.__set_type(type_desc);
    value.__set_value("10");
    value.__set_variant_type(TVariantType::NORMAL_VALUE);
    lower_bound.values.push_back(value);

    t_range.__set_lower_bound(lower_bound);
    // Simulate toThrift(): both flags __set even though upper_bound is absent.
    t_range.__set_lower_bound_included(true);
    t_range.__set_upper_bound_included(false);

    auto res = TabletRangeHelper::convert_t_range_to_pb_range(t_range);
    ASSERT_OK(res.status());
    TabletRangePB pb_range = res.value();

    ASSERT_TRUE(pb_range.has_lower_bound());
    ASSERT_TRUE(pb_range.has_lower_bound_included()); // kept: matching bound present
    ASSERT_FALSE(pb_range.has_upper_bound());
    ASSERT_FALSE(pb_range.has_upper_bound_included()); // dropped: no matching bound
}

TEST(TabletRangeHelperTest, test_convert_t_range_to_pb_range_only_upper_bound) {
    TTabletRange t_range;

    TTuple upper_bound;
    TVariant value;
    TTypeDesc type_desc;
    type_desc.types.resize(1);
    type_desc.__isset.types = true;
    type_desc.types[0].type = TTypeNodeType::SCALAR;
    type_desc.types[0].scalar_type.__set_type(TPrimitiveType::DATE);
    type_desc.types[0].__isset.scalar_type = true;
    value.__set_type(type_desc);
    value.__set_value("2024-01-01");
    value.__set_variant_type(TVariantType::NORMAL_VALUE);
    upper_bound.values.push_back(value);

    t_range.__set_upper_bound(upper_bound);
    t_range.__set_upper_bound_included(true);

    auto res = TabletRangeHelper::convert_t_range_to_pb_range(t_range);
    ASSERT_OK(res.status());
    TabletRangePB pb_range = res.value();

    ASSERT_FALSE(pb_range.has_lower_bound());
    ASSERT_TRUE(pb_range.has_upper_bound());
    ASSERT_EQ(1, pb_range.upper_bound().values_size());
    ASSERT_EQ("2024-01-01", pb_range.upper_bound().values(0).value());
    ASSERT_TRUE(pb_range.has_upper_bound_included());
    ASSERT_TRUE(pb_range.upper_bound_included());
    ASSERT_FALSE(pb_range.has_lower_bound_included());
}

TEST(TabletRangeHelperTest, test_convert_t_range_to_pb_range_empty_range) {
    TTabletRange t_range;

    auto res = TabletRangeHelper::convert_t_range_to_pb_range(t_range);
    ASSERT_OK(res.status());
    TabletRangePB pb_range = res.value();

    ASSERT_FALSE(pb_range.has_lower_bound());
    ASSERT_FALSE(pb_range.has_upper_bound());
    ASSERT_FALSE(pb_range.has_lower_bound_included());
    ASSERT_FALSE(pb_range.has_upper_bound_included());
}

TEST(TabletRangeHelperTest, test_convert_t_range_to_pb_range_empty_values_list) {
    TTabletRange t_range;

    // Lower bound with empty values list
    TTuple lower_bound;
    t_range.__set_lower_bound(lower_bound);

    // Upper bound with empty values list
    TTuple upper_bound;
    t_range.__set_upper_bound(upper_bound);

    t_range.__set_lower_bound_included(true);
    t_range.__set_upper_bound_included(false);

    auto res = TabletRangeHelper::convert_t_range_to_pb_range(t_range);
    ASSERT_OK(res.status());
    TabletRangePB pb_range = res.value();

    ASSERT_TRUE(pb_range.has_lower_bound());
    ASSERT_EQ(0, pb_range.lower_bound().values_size());
    ASSERT_TRUE(pb_range.has_upper_bound());
    ASSERT_EQ(0, pb_range.upper_bound().values_size());
    ASSERT_TRUE(pb_range.has_lower_bound_included());
    ASSERT_TRUE(pb_range.lower_bound_included());
    ASSERT_TRUE(pb_range.has_upper_bound_included());
    ASSERT_FALSE(pb_range.upper_bound_included());
}

TEST(TabletRangeHelperTest, test_convert_t_range_to_pb_range_complex_types) {
    TTabletRange t_range;

    TTuple lower_bound;

    // DECIMAL type
    TVariant decimal_value;
    TTypeDesc decimal_type;
    decimal_type.types.resize(1);
    decimal_type.__isset.types = true;
    decimal_type.types[0].type = TTypeNodeType::SCALAR;
    decimal_type.types[0].scalar_type.__set_type(TPrimitiveType::DECIMAL128);
    decimal_type.types[0].scalar_type.__set_precision(10);
    decimal_type.types[0].scalar_type.__set_scale(2);
    decimal_type.types[0].__isset.scalar_type = true;
    decimal_value.__set_type(decimal_type);
    decimal_value.__set_value("123.45");
    decimal_value.__set_variant_type(TVariantType::NORMAL_VALUE);
    lower_bound.values.push_back(decimal_value);

    // DATETIME type
    TVariant datetime_value;
    TTypeDesc datetime_type;
    datetime_type.types.resize(1);
    datetime_type.__isset.types = true;
    datetime_type.types[0].type = TTypeNodeType::SCALAR;
    datetime_type.types[0].scalar_type.__set_type(TPrimitiveType::DATETIME);
    datetime_type.types[0].__isset.scalar_type = true;
    datetime_value.__set_type(datetime_type);
    datetime_value.__set_value("2024-01-01 12:00:00");
    datetime_value.__set_variant_type(TVariantType::NORMAL_VALUE);
    lower_bound.values.push_back(datetime_value);

    t_range.__set_lower_bound(lower_bound);

    auto res = TabletRangeHelper::convert_t_range_to_pb_range(t_range);
    ASSERT_OK(res.status());
    TabletRangePB pb_range = res.value();

    ASSERT_TRUE(pb_range.has_lower_bound());
    ASSERT_EQ(2, pb_range.lower_bound().values_size());

    // Verify DECIMAL type conversion
    const auto& pb_decimal_val = pb_range.lower_bound().values(0);
    ASSERT_EQ("123.45", pb_decimal_val.value());
    ASSERT_EQ(TPrimitiveType::DECIMAL128, pb_decimal_val.type().types(0).scalar_type().type());
    ASSERT_EQ(10, pb_decimal_val.type().types(0).scalar_type().precision());
    ASSERT_EQ(2, pb_decimal_val.type().types(0).scalar_type().scale());

    // Verify DATETIME type conversion
    const auto& pb_datetime_val = pb_range.lower_bound().values(1);
    ASSERT_EQ("2024-01-01 12:00:00", pb_datetime_val.value());
    ASSERT_EQ(TPrimitiveType::DATETIME, pb_datetime_val.type().types(0).scalar_type().type());
}

// MINIMUM/MAXIMUM variants should be rejected — FE must map them to NULL_VALUE.
TEST(TabletRangeHelperTest, test_convert_t_range_to_pb_range_rejects_min_max) {
    TTypeDesc type_desc;
    type_desc.types.resize(1);
    type_desc.__isset.types = true;
    type_desc.types[0].type = TTypeNodeType::SCALAR;
    type_desc.types[0].scalar_type.__set_type(TPrimitiveType::INT);
    type_desc.types[0].__isset.scalar_type = true;

    {
        TTabletRange t_range;
        TTuple lower_bound;
        TVariant min_val;
        min_val.__set_type(type_desc);
        min_val.__set_variant_type(TVariantType::MINIMUM);
        lower_bound.values.push_back(min_val);
        t_range.__set_lower_bound(lower_bound);

        auto res = TabletRangeHelper::convert_t_range_to_pb_range(t_range);
        ASSERT_FALSE(res.ok());
        ASSERT_TRUE(res.status().is_invalid_argument());
        ASSERT_THAT(res.status().to_string(),
                    testing::HasSubstr("MINIMUM/MAXIMUM variant is not supported in tablet range"));
    }

    {
        TTabletRange t_range;
        TTuple upper_bound;
        TVariant max_val;
        max_val.__set_type(type_desc);
        max_val.__set_variant_type(TVariantType::MAXIMUM);
        upper_bound.values.push_back(max_val);
        t_range.__set_upper_bound(upper_bound);

        auto res = TabletRangeHelper::convert_t_range_to_pb_range(t_range);
        ASSERT_FALSE(res.ok());
        ASSERT_TRUE(res.status().is_invalid_argument());
        ASSERT_THAT(res.status().to_string(),
                    testing::HasSubstr("MINIMUM/MAXIMUM variant is not supported in tablet range"));
    }
}

TEST(TabletRangeHelperTest, test_convert_t_range_to_pb_range_missing_fields) {
    TTypeDesc type_int;
    type_int.types.resize(1);
    type_int.__isset.types = true;
    type_int.types[0].type = TTypeNodeType::SCALAR;
    type_int.types[0].scalar_type.__set_type(TPrimitiveType::INT);
    type_int.types[0].__isset.scalar_type = true;

    {
        // Missing type
        TTabletRange t_range;
        TTuple lower_bound;
        TVariant value;
        value.__set_value("100");
        value.__set_variant_type(TVariantType::NORMAL_VALUE);
        lower_bound.values.push_back(value);
        t_range.__set_lower_bound(lower_bound);
        auto res = TabletRangeHelper::convert_t_range_to_pb_range(t_range);
        ASSERT_FALSE(res.ok());
        ASSERT_TRUE(res.status().is_invalid_argument());
        ASSERT_THAT(res.status().to_string(), testing::HasSubstr("TVariant type is required"));
    }

    {
        // Missing value
        TTabletRange t_range;
        TTuple lower_bound;
        TVariant value;
        value.__set_type(type_int);
        value.__set_variant_type(TVariantType::NORMAL_VALUE);
        lower_bound.values.push_back(value);
        t_range.__set_lower_bound(lower_bound);
        auto res = TabletRangeHelper::convert_t_range_to_pb_range(t_range);
        ASSERT_FALSE(res.ok());
        ASSERT_TRUE(res.status().is_invalid_argument());
        ASSERT_THAT(res.status().to_string(),
                    testing::HasSubstr("TVariant value is required for NORMAL_VALUE variant"));
    }

    {
        // Missing variant_type
        TTabletRange t_range;
        TTuple lower_bound;
        TVariant value;
        value.__set_type(type_int);
        value.__set_value("100");
        lower_bound.values.push_back(value);
        t_range.__set_lower_bound(lower_bound);
        auto res = TabletRangeHelper::convert_t_range_to_pb_range(t_range);
        ASSERT_FALSE(res.ok());
        ASSERT_TRUE(res.status().is_invalid_argument());
        ASSERT_THAT(res.status().to_string(), testing::HasSubstr("TVariant variant_type is required"));
    }
}

TEST(TabletRangeHelperTest, test_convert_t_range_to_pb_range_invalid_type) {
    TTabletRange t_range;
    TTuple lower_bound;
    TVariant value;
    TTypeDesc type_desc;
    // type_desc.types is empty
    type_desc.__isset.types = true;
    value.__set_type(type_desc);
    value.__set_value("");
    value.__set_variant_type(TVariantType::NORMAL_VALUE);
    lower_bound.values.push_back(value);
    t_range.__set_lower_bound(lower_bound);

    auto res = TabletRangeHelper::convert_t_range_to_pb_range(t_range);
    ASSERT_FALSE(res.ok());
    ASSERT_TRUE(res.status().is_invalid_argument());
    ASSERT_THAT(res.status().to_string(), testing::HasSubstr("TVariant type is set but types list is empty"));
}

// NULL on a non-nullable PK column is treated as type-minimum (MIN sentinel from FE).
TEST(TabletRangeHelperTest, test_sst_seek_range_null_as_min_on_non_nullable_pk) {
    TabletSchemaPB schema_pb;
    schema_pb.set_keys_type(PRIMARY_KEYS);
    schema_pb.set_primary_key_encoding_type(PrimaryKeyEncodingTypePB::PK_ENCODING_TYPE_V2);

    auto c0 = schema_pb.add_column();
    c0->set_name("c0");
    c0->set_type("INT");
    c0->set_is_key(true);
    c0->set_is_nullable(false);

    auto c1 = schema_pb.add_column();
    c1->set_name("c1");
    c1->set_type("INT");
    c1->set_is_key(true);
    c1->set_is_nullable(false);

    schema_pb.clear_sort_key_idxes();
    schema_pb.add_sort_key_idxes(0);
    schema_pb.add_sort_key_idxes(1);
    auto tablet_schema = TabletSchema::create(schema_pb);

    // Build range [(100, NULL), (200, NULL)) where NULL represents MIN from FE.
    TabletRangePB range_pb;
    {
        auto* lower = range_pb.mutable_lower_bound();
        auto* v0 = lower->add_values();
        v0->mutable_type()->CopyFrom(TYPE_INT_DESC.to_protobuf());
        v0->set_value("100");
        v0->set_variant_type(VariantTypePB::NORMAL_VALUE);
        auto* v1 = lower->add_values();
        v1->mutable_type()->CopyFrom(TYPE_INT_DESC.to_protobuf());
        v1->set_variant_type(VariantTypePB::NULL_VALUE);
        range_pb.set_lower_bound_included(true);
    }
    {
        auto* upper = range_pb.mutable_upper_bound();
        auto* v0 = upper->add_values();
        v0->mutable_type()->CopyFrom(TYPE_INT_DESC.to_protobuf());
        v0->set_value("200");
        v0->set_variant_type(VariantTypePB::NORMAL_VALUE);
        auto* v1 = upper->add_values();
        v1->mutable_type()->CopyFrom(TYPE_INT_DESC.to_protobuf());
        v1->set_variant_type(VariantTypePB::NULL_VALUE);
        range_pb.set_upper_bound_included(false);
    }

    // Should succeed — NULL on non-nullable column is filled with type-min.
    ASSIGN_OR_ABORT(auto sst_seek_range, TabletRangeHelper::create_sst_seek_range_from(range_pb, tablet_schema));

    // Build expected: encode (100, INT_MIN) and (200, INT_MIN).
    std::vector<ColumnId> pk_columns = {0, 1};
    auto pkey_schema = ChunkHelper::convert_schema(tablet_schema, pk_columns);

    auto encode_key = [&](int32_t v1, int32_t v2) {
        auto chunk = std::make_unique<Chunk>();
        auto col1 = ColumnTestHelper::build_column<int32_t>({v1});
        chunk->append_column(std::move(col1), (SlotId)0);
        auto col2 = ColumnTestHelper::build_column<int32_t>({v2});
        chunk->append_column(std::move(col2), (SlotId)1);

        MutableColumnPtr pk_column;
        EXPECT_OK(
                PrimaryKeyEncoder::create_column(pkey_schema, &pk_column, PrimaryKeyEncodingType::PK_ENCODING_TYPE_V2));
        PrimaryKeyEncoder::encode(pkey_schema, *chunk, 0, 1, pk_column.get(),
                                  PrimaryKeyEncodingType::PK_ENCODING_TYPE_V2);
        if (pk_column->is_binary()) {
            return down_cast<BinaryColumn*>(pk_column.get())->get_slice(0).to_string();
        } else {
            RawDataVisitor visitor;
            EXPECT_OK(pk_column->accept(&visitor));
            return std::string(reinterpret_cast<const char*>(visitor.result()), pk_column->type_size());
        }
    };

    ASSERT_EQ(sst_seek_range.seek_key, encode_key(100, std::numeric_limits<int32_t>::lowest()));
    ASSERT_EQ(sst_seek_range.stop_key, encode_key(200, std::numeric_limits<int32_t>::lowest()));
}

// Exercise datum_from_type_min() for every PK-supported type.
// Each case builds a 1-column PK schema, puts NULL in the range bound,
// and verifies that create_sst_seek_range_from succeeds (NULL → type-min fill).
TEST(TabletRangeHelperTest, test_sst_seek_range_null_as_min_all_pk_types) {
    struct TypeCase {
        const char* type_name;
        LogicalType logical_type;
    };
    // All types from APPLY_FOR_ALL_PK_SUPPORT_TYPE (logical_type_infra.h).
    std::vector<TypeCase> cases = {
            {"BOOLEAN", TYPE_BOOLEAN}, {"TINYINT", TYPE_TINYINT},   {"SMALLINT", TYPE_SMALLINT},
            {"INT", TYPE_INT},         {"BIGINT", TYPE_BIGINT},     {"LARGEINT", TYPE_LARGEINT},
            {"DATE", TYPE_DATE},       {"DATETIME", TYPE_DATETIME}, {"VARCHAR", TYPE_VARCHAR},
    };

    for (const auto& tc : cases) {
        SCOPED_TRACE(tc.type_name);

        TabletSchemaPB schema_pb;
        schema_pb.set_keys_type(PRIMARY_KEYS);
        schema_pb.set_primary_key_encoding_type(PrimaryKeyEncodingTypePB::PK_ENCODING_TYPE_V2);
        auto c0 = schema_pb.add_column();
        c0->set_name("c0");
        c0->set_type(tc.type_name);
        c0->set_is_key(true);
        c0->set_is_nullable(false);
        schema_pb.add_sort_key_idxes(0);
        auto tablet_schema = TabletSchema::create(schema_pb);

        TabletRangePB range_pb;
        auto* lower = range_pb.mutable_lower_bound();
        auto* v0 = lower->add_values();
        TypeDescriptor type_desc(tc.logical_type);
        v0->mutable_type()->CopyFrom(type_desc.to_protobuf());
        v0->set_variant_type(VariantTypePB::NULL_VALUE);
        range_pb.set_lower_bound_included(true);

        auto res = TabletRangeHelper::create_sst_seek_range_from(range_pb, tablet_schema);
        ASSERT_TRUE(res.ok()) << "type=" << tc.type_name << " error=" << res.status().to_string();
    }
}

// Unsupported type should return NotSupported, not crash.
TEST(TabletRangeHelperTest, test_sst_seek_range_null_as_min_unsupported_type) {
    TabletSchemaPB schema_pb;
    schema_pb.set_keys_type(PRIMARY_KEYS);
    schema_pb.set_primary_key_encoding_type(PrimaryKeyEncodingTypePB::PK_ENCODING_TYPE_V2);
    auto c0 = schema_pb.add_column();
    c0->set_name("c0");
    c0->set_type("FLOAT");
    c0->set_is_key(true);
    c0->set_is_nullable(false);
    schema_pb.add_sort_key_idxes(0);
    auto tablet_schema = TabletSchema::create(schema_pb);

    TabletRangePB range_pb;
    auto* lower = range_pb.mutable_lower_bound();
    auto* v0 = lower->add_values();
    v0->mutable_type()->CopyFrom(TYPE_FLOAT_DESC.to_protobuf());
    v0->set_variant_type(VariantTypePB::NULL_VALUE);
    range_pb.set_lower_bound_included(true);

    auto res = TabletRangeHelper::create_sst_seek_range_from(range_pb, tablet_schema);
    ASSERT_FALSE(res.ok());
    ASSERT_TRUE(res.status().is_not_supported());
    ASSERT_THAT(res.status().to_string(), testing::HasSubstr("unsupported type for PK min datum"));
}

// =============================================================================
// validate_new_tablet_ranges: structural (schema-free) validator used by the
// external-boundaries path. These tests exercise every rejection branch directly so coverage
// does not rely on routing through compute_split_ranges_from_external_boundaries.
// =============================================================================

namespace {

// Builds a closed-open [lower, upper) range with INT bounds. nullopt skips
// the corresponding bound — used to construct half-bounded edge ranges.
static TabletRangePB make_int_range_pb(std::optional<int32_t> lower, std::optional<int32_t> upper) {
    TabletRangePB r;
    if (lower.has_value()) {
        *r.mutable_lower_bound() = make_int_tuple_pb(*lower);
        r.set_lower_bound_included(true);
    }
    if (upper.has_value()) {
        *r.mutable_upper_bound() = make_int_tuple_pb(*upper);
        r.set_upper_bound_included(false);
    }
    return r;
}

static RepeatedPtrField<TabletRangePB> as_pb_list(std::initializer_list<TabletRangePB> ranges) {
    RepeatedPtrField<TabletRangePB> out;
    for (const auto& r : ranges) {
        *out.Add() = r;
    }
    return out;
}

} // namespace

TEST(TabletRangeHelperTest, validate_new_tablet_ranges_empty_list_rejected) {
    TabletRangePB parent = make_int_range_pb(0, 100);
    auto ranges = as_pb_list({});
    auto s = TabletRangeHelper::validate_new_tablet_ranges(parent, ranges);
    ASSERT_FALSE(s.ok());
    ASSERT_TRUE(s.is_invalid_argument()) << s;
    ASSERT_THAT(s.to_string(), testing::HasSubstr("new_tablet_ranges is empty"));
}

TEST(TabletRangeHelperTest, validate_new_tablet_ranges_zero_width_range_rejected) {
    TabletRangePB parent = make_int_range_pb(0, 100);
    // Synthesize a single range whose lower and upper bounds are byte-equal.
    TabletRangePB r;
    *r.mutable_lower_bound() = make_int_tuple_pb(50);
    *r.mutable_upper_bound() = make_int_tuple_pb(50);
    r.set_lower_bound_included(true);
    r.set_upper_bound_included(false);
    auto ranges = as_pb_list({r});
    auto s = TabletRangeHelper::validate_new_tablet_ranges(parent, ranges);
    ASSERT_FALSE(s.ok());
    ASSERT_THAT(s.to_string(), testing::HasSubstr("zero-width"));
}

TEST(TabletRangeHelperTest, validate_new_tablet_ranges_first_lower_must_be_inclusive) {
    TabletRangePB parent = make_int_range_pb(0, 100);
    TabletRangePB r = make_int_range_pb(0, 100);
    r.set_lower_bound_included(false); // Violation: first.lower must be inclusive when set.
    auto ranges = as_pb_list({r});
    auto s = TabletRangeHelper::validate_new_tablet_ranges(parent, ranges);
    ASSERT_FALSE(s.ok());
    // The per-range guard (validate_tablet_range) fires before the positional
    // "first.lower_bound must be inclusive" check and emits the generic message.
    ASSERT_THAT(s.to_string(), testing::HasSubstr("Lower bound is exclusive"));
}

TEST(TabletRangeHelperTest, validate_new_tablet_ranges_first_lower_mismatch_rejected) {
    TabletRangePB parent = make_int_range_pb(0, 100);
    TabletRangePB r = make_int_range_pb(10, 100); // first.lower=10 != parent.lower=0
    auto ranges = as_pb_list({r});
    auto s = TabletRangeHelper::validate_new_tablet_ranges(parent, ranges);
    ASSERT_FALSE(s.ok());
    ASSERT_THAT(s.to_string(), testing::HasSubstr("first.lower_bound != old_tablet_range.lower_bound"));
}

TEST(TabletRangeHelperTest, validate_new_tablet_ranges_last_upper_mismatch_rejected) {
    TabletRangePB parent = make_int_range_pb(0, 100);
    TabletRangePB r = make_int_range_pb(0, 99); // last.upper=99 != parent.upper=100
    auto ranges = as_pb_list({r});
    auto s = TabletRangeHelper::validate_new_tablet_ranges(parent, ranges);
    ASSERT_FALSE(s.ok());
    ASSERT_THAT(s.to_string(), testing::HasSubstr("last.upper_bound != old_tablet_range.upper_bound"));
}

TEST(TabletRangeHelperTest, validate_new_tablet_ranges_last_upper_must_be_exclusive) {
    TabletRangePB parent = make_int_range_pb(0, 100);
    TabletRangePB r = make_int_range_pb(0, 100);
    r.set_upper_bound_included(true); // Violation: last.upper must be exclusive when set.
    auto ranges = as_pb_list({r});
    auto s = TabletRangeHelper::validate_new_tablet_ranges(parent, ranges);
    ASSERT_FALSE(s.ok());
    // The per-range guard (validate_tablet_range) fires before the positional
    // "last.upper_bound must be exclusive" check and emits the generic message.
    ASSERT_THAT(s.to_string(), testing::HasSubstr("Upper bound is inclusive"));
}

TEST(TabletRangeHelperTest, validate_new_tablet_ranges_interior_gap_missing_bound_rejected) {
    TabletRangePB parent = make_int_range_pb(0, 100);
    TabletRangePB first = make_int_range_pb(0, 50);
    TabletRangePB second = make_int_range_pb(std::nullopt, 100); // missing lower
    auto ranges = as_pb_list({first, second});
    auto s = TabletRangeHelper::validate_new_tablet_ranges(parent, ranges);
    ASSERT_FALSE(s.ok());
    ASSERT_THAT(s.to_string(), testing::HasSubstr("gap at boundary 0"));
}

TEST(TabletRangeHelperTest, validate_new_tablet_ranges_interior_bound_flags_rejected) {
    TabletRangePB parent = make_int_range_pb(0, 100);
    TabletRangePB first = make_int_range_pb(0, 50);
    first.set_upper_bound_included(true); // Violation: left boundary must be exclusive.
    TabletRangePB second = make_int_range_pb(50, 100);
    auto ranges = as_pb_list({first, second});
    auto s = TabletRangeHelper::validate_new_tablet_ranges(parent, ranges);
    ASSERT_FALSE(s.ok());
    // The per-range guard (validate_tablet_range) fires before the positional
    // "invalid bound flags" check and emits the generic message.
    ASSERT_THAT(s.to_string(), testing::HasSubstr("Upper bound is inclusive"));
}

TEST(TabletRangeHelperTest, validate_new_tablet_ranges_adjacency_gap_rejected) {
    TabletRangePB parent = make_int_range_pb(0, 100);
    TabletRangePB first = make_int_range_pb(0, 40);
    TabletRangePB second = make_int_range_pb(50, 100); // gap: first.upper=40 != second.lower=50
    auto ranges = as_pb_list({first, second});
    auto s = TabletRangeHelper::validate_new_tablet_ranges(parent, ranges);
    ASSERT_FALSE(s.ok());
    ASSERT_THAT(s.to_string(), testing::HasSubstr("gap or overlap at boundary 0"));
}

TEST(TabletRangeHelperTest, validate_new_tablet_ranges_happy_path_two_adjacent_ranges) {
    TabletRangePB parent = make_int_range_pb(0, 100);
    TabletRangePB first = make_int_range_pb(0, 50);
    TabletRangePB second = make_int_range_pb(50, 100);
    auto ranges = as_pb_list({first, second});
    auto s = TabletRangeHelper::validate_new_tablet_ranges(parent, ranges);
    ASSERT_TRUE(s.ok()) << s;
}

TEST(TabletRangeHelperTest, validate_new_tablet_ranges_happy_path_unbounded_parent) {
    // Parent is (-inf, +inf); 3-way split with explicit interior boundaries.
    TabletRangePB parent;
    auto ranges = as_pb_list(
            {make_int_range_pb(std::nullopt, 50), make_int_range_pb(50, 100), make_int_range_pb(100, std::nullopt)});
    auto s = TabletRangeHelper::validate_new_tablet_ranges(parent, ranges);
    ASSERT_TRUE(s.ok()) << s;
}

namespace {

// Re-encodes a bound the way FE serializes it: PScalarType::len is left unset for
// non-string types (TypeSerializer.scalarTypeToProtobuf), whereas BE's
// TypeDescriptor::to_protobuf always sets it. Same declared type, different bytes.
static TuplePB as_fe_encoded_tuple(TuplePB tuple_pb) {
    for (int i = 0; i < tuple_pb.values_size(); ++i) {
        tuple_pb.mutable_values(i)->mutable_type()->mutable_types(0)->mutable_scalar_type()->clear_len();
    }
    return tuple_pb;
}

// [lower, upper) with FE-encoded bounds. nullopt skips the corresponding bound.
static TabletRangePB make_fe_encoded_int_range_pb(std::optional<int32_t> lower, std::optional<int32_t> upper) {
    TabletRangePB r;
    if (lower.has_value()) {
        *r.mutable_lower_bound() = as_fe_encoded_tuple(make_int_tuple_pb(*lower));
        r.set_lower_bound_included(true);
    }
    if (upper.has_value()) {
        *r.mutable_upper_bound() = as_fe_encoded_tuple(make_int_tuple_pb(*upper));
        r.set_upper_bound_included(false);
    }
    return r;
}

} // namespace

// Regression: the endpoint checks must compare a bound's value, not its serialized bytes.
// A bounded parent's range is written by BE (PScalarType::len set) while the new-tablet
// ranges arrive from FE (len unset), so a byte-level comparison rejected every alignment
// split of an already-split tablet. The rejection fell back to an identical tablet, so the
// layout never changed, the range-colocate group never re-stabilised, and the size-driven
// split stayed blocked behind the unstable-group guard.
TEST(TabletRangeHelperTest, validate_new_tablet_ranges_accepts_fe_encoded_bounds_on_bounded_parent) {
    TabletRangePB parent = make_int_range_pb(0, 100);
    auto ranges = as_pb_list({make_fe_encoded_int_range_pb(0, 50), make_fe_encoded_int_range_pb(50, 100)});
    // Guard the premise: the two encodings really are byte-distinct, so this case would
    // have been rejected before the fix.
    ASSERT_NE(parent.upper_bound().SerializeAsString(),
              ranges.Get(ranges.size() - 1).upper_bound().SerializeAsString());
    auto s = TabletRangeHelper::validate_new_tablet_ranges(parent, ranges);
    ASSERT_TRUE(s.ok()) << s;
}

// The relaxation covers the encoding only: a genuinely different endpoint value is still
// rejected, so malformed FE input cannot slip a non-tiling split through.
TEST(TabletRangeHelperTest, validate_new_tablet_ranges_fe_encoded_last_upper_value_mismatch_rejected) {
    TabletRangePB parent = make_int_range_pb(0, 100);
    auto ranges = as_pb_list({make_fe_encoded_int_range_pb(0, 50), make_fe_encoded_int_range_pb(50, 99)});
    auto s = TabletRangeHelper::validate_new_tablet_ranges(parent, ranges);
    ASSERT_FALSE(s.ok());
    ASSERT_TRUE(s.is_invalid_argument()) << s;
    ASSERT_THAT(s.to_string(), testing::HasSubstr("last.upper_bound != old_tablet_range.upper_bound"));
}

TEST(TabletRangeHelperTest, validate_new_tablet_ranges_fe_encoded_first_lower_value_mismatch_rejected) {
    TabletRangePB parent = make_int_range_pb(0, 100);
    auto ranges = as_pb_list({make_fe_encoded_int_range_pb(1, 50), make_fe_encoded_int_range_pb(50, 100)});
    auto s = TabletRangeHelper::validate_new_tablet_ranges(parent, ranges);
    ASSERT_FALSE(s.ok());
    ASSERT_TRUE(s.is_invalid_argument()) << s;
    ASSERT_THAT(s.to_string(), testing::HasSubstr("first.lower_bound != old_tablet_range.lower_bound"));
}

// A tuple arity mismatch must not read as equality now that the comparison walks positions
// instead of delegating to whole-message equality.
TEST(TabletRangeHelperTest, validate_new_tablet_ranges_arity_mismatch_rejected) {
    TabletRangePB parent = make_int_range_pb(0, 100);
    TabletRangePB only = make_int_range_pb(0, 100);
    // Give the child's upper bound a second value so its arity no longer matches the parent's.
    *only.mutable_upper_bound()->add_values() = make_int_tuple_pb(7).values(0);
    auto ranges = as_pb_list({only});
    auto s = TabletRangeHelper::validate_new_tablet_ranges(parent, ranges);
    ASSERT_FALSE(s.ok());
    ASSERT_TRUE(s.is_invalid_argument()) << s;
    ASSERT_THAT(s.to_string(), testing::HasSubstr("last.upper_bound != old_tablet_range.upper_bound"));
}

// =============================================================================
// validate_range_structural / validate_range_transition: schema-aware validators
// for the metadata-only trailing sort-key ADD.
// =============================================================================

namespace {

// Builds a DUP schema whose first `num_sort_keys` INT columns are the (contiguous) sort key,
// followed by a single INT value column. Unique ids are stable (100, 101, ...) so a transition
// schema can share the prefix uids. The trailing sort-key column is nullable to allow a NULL
// boundary sentinel.
static TabletSchemaSPtr make_range_schema(int num_sort_keys, int64_t schema_id = 1) {
    TabletSchemaPB pb;
    pb.set_keys_type(DUP_KEYS);
    pb.set_id(schema_id);
    pb.set_num_short_key_columns(1);
    for (int i = 0; i < num_sort_keys; ++i) {
        auto* c = pb.add_column();
        c->set_unique_id(100 + i);
        c->set_name("k" + std::to_string(i));
        c->set_type("INT");
        c->set_is_key(true);
        c->set_is_nullable(i == num_sort_keys - 1);
        c->set_aggregation("NONE");
        pb.add_sort_key_idxes(i);
    }
    auto* v = pb.add_column();
    v->set_unique_id(200);
    v->set_name("v");
    v->set_type("INT");
    v->set_is_key(false);
    v->set_is_nullable(true);
    v->set_aggregation("NONE");
    return TabletSchema::create(pb);
}

static void add_int_val(TuplePB* t, int32_t v) {
    auto* pb = t->add_values();
    pb->mutable_type()->CopyFrom(TYPE_INT_DESC.to_protobuf());
    pb->set_value(std::to_string(v));
    pb->set_variant_type(VariantTypePB::NORMAL_VALUE);
}

static void add_typed_val(TuplePB* t, LogicalType lt, const std::string& v) {
    auto* pb = t->add_values();
    TypeDescriptor td(lt);
    pb->mutable_type()->CopyFrom(td.to_protobuf());
    pb->set_value(v);
    pb->set_variant_type(VariantTypePB::NORMAL_VALUE);
}

static void add_null_val(TuplePB* t, LogicalType lt = TYPE_INT) {
    auto* pb = t->add_values();
    TypeDescriptor td(lt);
    pb->mutable_type()->CopyFrom(td.to_protobuf());
    pb->set_variant_type(VariantTypePB::NULL_VALUE);
}

} // namespace

TEST(TabletRangeHelperTest, validate_range_structural_accepts_well_formed) {
    auto schema = make_range_schema(2);
    // [(1, NULL), (2, NULL))
    TabletRangePB range;
    add_int_val(range.mutable_lower_bound(), 1);
    add_null_val(range.mutable_lower_bound());
    add_int_val(range.mutable_upper_bound(), 2);
    add_null_val(range.mutable_upper_bound());
    range.set_lower_bound_included(true);
    range.set_upper_bound_included(false);
    ASSERT_OK(TabletRangeHelper::validate_range_structural(range, *schema));
}

TEST(TabletRangeHelperTest, validate_range_structural_accepts_range_all) {
    auto schema = make_range_schema(2);
    TabletRangePB range; // both bounds unbounded
    ASSERT_OK(TabletRangeHelper::validate_range_structural(range, *schema));
}

TEST(TabletRangeHelperTest, validate_range_structural_rejects_wrong_arity) {
    auto schema = make_range_schema(2);
    TabletRangePB range;
    add_int_val(range.mutable_lower_bound(), 1); // only 1 value, schema wants 2
    range.set_lower_bound_included(true);
    auto s = TabletRangeHelper::validate_range_structural(range, *schema);
    ASSERT_FALSE(s.ok());
    ASSERT_TRUE(s.is_corruption()) << s;
    ASSERT_THAT(s.to_string(), testing::HasSubstr("arity"));
}

TEST(TabletRangeHelperTest, validate_range_structural_rejects_wrong_variant_type) {
    auto schema = make_range_schema(2);
    TabletRangePB range;
    add_int_val(range.mutable_lower_bound(), 1);
    add_typed_val(range.mutable_lower_bound(), TYPE_BIGINT, "5"); // should be INT
    add_int_val(range.mutable_upper_bound(), 2);
    add_null_val(range.mutable_upper_bound());
    range.set_lower_bound_included(true);
    range.set_upper_bound_included(false);
    auto s = TabletRangeHelper::validate_range_structural(range, *schema);
    ASSERT_FALSE(s.ok());
    ASSERT_TRUE(s.is_corruption()) << s;
    ASSERT_THAT(s.to_string(), testing::HasSubstr("type"));
}

TEST(TabletRangeHelperTest, validate_range_structural_rejects_reversed_bounds) {
    auto schema = make_range_schema(2);
    // lower=(5,NULL) > upper=(2,NULL)
    TabletRangePB range;
    add_int_val(range.mutable_lower_bound(), 5);
    add_null_val(range.mutable_lower_bound());
    add_int_val(range.mutable_upper_bound(), 2);
    add_null_val(range.mutable_upper_bound());
    range.set_lower_bound_included(true);
    range.set_upper_bound_included(false);
    auto s = TabletRangeHelper::validate_range_structural(range, *schema);
    ASSERT_FALSE(s.ok());
    ASSERT_TRUE(s.is_corruption()) << s;
    ASSERT_THAT(s.to_string(), testing::HasSubstr("less than"));
}

TEST(TabletRangeHelperTest, validate_range_structural_rejects_missing_half_open_flag) {
    auto schema = make_range_schema(2);
    TabletRangePB range;
    add_int_val(range.mutable_lower_bound(), 1);
    add_null_val(range.mutable_lower_bound());
    // lower_bound present but lower_bound_included flag omitted.
    auto s = TabletRangeHelper::validate_range_structural(range, *schema);
    ASSERT_FALSE(s.ok());
    ASSERT_TRUE(s.is_corruption()) << s;
    ASSERT_THAT(s.to_string(), testing::HasSubstr("lower_bound_included is required"));
}

TEST(TabletRangeHelperTest, validate_range_structural_rejects_oversized_arity) {
    auto schema = make_range_schema(2);
    TabletRangePB range;
    for (int i = 0; i < 200; ++i) { // far beyond the arity cap
        add_int_val(range.mutable_lower_bound(), i);
    }
    range.set_lower_bound_included(true);
    auto s = TabletRangeHelper::validate_range_structural(range, *schema);
    ASSERT_FALSE(s.ok());
    ASSERT_TRUE(s.is_corruption()) << s;
    ASSERT_THAT(s.to_string(), testing::HasSubstr("cap"));
}

// ---- validate_range_transition (apply only) ----

namespace {

// old_meta = schema with `old_sort_keys` sort keys + range [(lo..),(hi..)) using leading INT value
// `lo`/`hi` and trailing NULLs to fill the remaining sort-key positions.
static TabletMetadataPB make_old_meta(int old_sort_keys, std::optional<int32_t> lo, std::optional<int32_t> hi) {
    TabletMetadataPB meta;
    auto schema = make_range_schema(old_sort_keys, /*schema_id=*/7);
    schema->to_schema_pb(meta.mutable_schema());
    auto* range = meta.mutable_range();
    if (lo.has_value()) {
        add_int_val(range->mutable_lower_bound(), *lo);
        for (int i = 1; i < old_sort_keys; ++i) add_null_val(range->mutable_lower_bound());
        range->set_lower_bound_included(true);
    }
    if (hi.has_value()) {
        add_int_val(range->mutable_upper_bound(), *hi);
        for (int i = 1; i < old_sort_keys; ++i) add_null_val(range->mutable_upper_bound());
        range->set_upper_bound_included(false);
    }
    return meta;
}

} // namespace

TEST(TabletRangeHelperTest, validate_range_transition_accepts_trailing_null_add) {
    // old: 1 sort key, range [(1),(2)); new: 2 sort keys, range [(1,NULL),(2,NULL)).
    auto old_meta = make_old_meta(1, 1, 2);
    auto new_schema = make_range_schema(2, /*schema_id=*/8);
    TabletRangePB new_range;
    add_int_val(new_range.mutable_lower_bound(), 1);
    add_null_val(new_range.mutable_lower_bound());
    add_int_val(new_range.mutable_upper_bound(), 2);
    add_null_val(new_range.mutable_upper_bound());
    new_range.set_lower_bound_included(true);
    new_range.set_upper_bound_included(false);
    ASSERT_OK(TabletRangeHelper::validate_range_transition(old_meta, *new_schema, new_range));
}

TEST(TabletRangeHelperTest, validate_range_transition_accepts_multiple_trailing_null_adds) {
    // old: 1 sort key, range [(1),(2)); new: 3 sort keys, range [(1,NULL,NULL),(2,NULL,NULL)).
    auto old_meta = make_old_meta(1, 1, 2);
    auto new_schema = make_range_schema(3, /*schema_id=*/8);
    TabletRangePB new_range;
    add_int_val(new_range.mutable_lower_bound(), 1);
    add_null_val(new_range.mutable_lower_bound());
    add_null_val(new_range.mutable_lower_bound());
    add_int_val(new_range.mutable_upper_bound(), 2);
    add_null_val(new_range.mutable_upper_bound());
    add_null_val(new_range.mutable_upper_bound());
    new_range.set_lower_bound_included(true);
    new_range.set_upper_bound_included(false);
    ASSERT_OK(TabletRangeHelper::validate_range_transition(old_meta, *new_schema, new_range));
}

TEST(TabletRangeHelperTest, validate_range_transition_accepts_reencoded_prefix) {
    // Reshard-before-add: the FE reprojects an already-bounded (post-reshard) per-tablet range and the
    // task path re-encodes the leading boundary Variants, so the new range's prefix can be byte-different
    // from the BE's persisted old range even though the value and type are identical. The transition
    // check must compare the prefix SEMANTICALLY, not by raw proto bytes, or the metadata-only publish
    // wedges. Here the old range's leading values leave variant_type DEFAULTED while the new range sets
    // it explicitly (add_int_val) -- same value, different bytes.
    TabletMetadataPB old_meta;
    auto old_schema = make_range_schema(1, /*schema_id=*/7);
    old_schema->to_schema_pb(old_meta.mutable_schema());
    auto* old_range = old_meta.mutable_range();
    auto* lo = old_range->mutable_lower_bound()->add_values();
    lo->mutable_type()->CopyFrom(TYPE_INT_DESC.to_protobuf());
    lo->set_value("1"); // variant_type intentionally left unset (defaults to NORMAL_VALUE)
    auto* hi = old_range->mutable_upper_bound()->add_values();
    hi->mutable_type()->CopyFrom(TYPE_INT_DESC.to_protobuf());
    hi->set_value("2");
    old_range->set_lower_bound_included(true);
    old_range->set_upper_bound_included(false);

    auto new_schema = make_range_schema(2, /*schema_id=*/8);
    TabletRangePB new_range;
    add_int_val(new_range.mutable_lower_bound(), 1); // variant_type SET -> different bytes, same value
    add_null_val(new_range.mutable_lower_bound());
    add_int_val(new_range.mutable_upper_bound(), 2);
    add_null_val(new_range.mutable_upper_bound());
    new_range.set_lower_bound_included(true);
    new_range.set_upper_bound_included(false);
    ASSERT_OK(TabletRangeHelper::validate_range_transition(old_meta, *new_schema, new_range));

    // Control: a genuinely different prefix value is still rejected.
    TabletRangePB changed = new_range;
    changed.mutable_lower_bound()->mutable_values(0)->set_value("999");
    auto s = TabletRangeHelper::validate_range_transition(old_meta, *new_schema, changed);
    ASSERT_FALSE(s.ok());
    ASSERT_TRUE(s.is_corruption()) << s;
}

TEST(TabletRangeHelperTest, validate_range_transition_rejects_wrong_trailing_count_for_multi_add) {
    // old: 1 sort key; new: 3 sort keys, but the range appends only ONE trailing NULL (needs two).
    auto old_meta = make_old_meta(1, 1, 2);
    auto new_schema = make_range_schema(3, /*schema_id=*/8);
    TabletRangePB new_range;
    add_int_val(new_range.mutable_lower_bound(), 1);
    add_null_val(new_range.mutable_lower_bound());
    add_int_val(new_range.mutable_upper_bound(), 2);
    add_null_val(new_range.mutable_upper_bound());
    new_range.set_lower_bound_included(true);
    new_range.set_upper_bound_included(false);
    auto s = TabletRangeHelper::validate_range_transition(old_meta, *new_schema, new_range);
    ASSERT_FALSE(s.ok());
    ASSERT_TRUE(s.is_corruption()) << s;
}

TEST(TabletRangeHelperTest, validate_range_transition_rejects_promoting_existing_column) {
    // old: 1 sort key k0(uid 100) + value v(uid 200), range [(1),(2)). make_range_schema(1) gives
    // exactly this shape (v has uid 200).
    auto old_meta = make_old_meta(1, 1, 2);
    // new: sort key [k0(uid 100), v(uid 200)] -- v is an EXISTING column promoted to a sort key, not a
    // brand-new column. Must be rejected even though the prefix is unchanged and the arity grows by one.
    TabletSchemaPB pb;
    pb.set_keys_type(DUP_KEYS);
    pb.set_id(9);
    pb.set_num_short_key_columns(1);
    auto* c0 = pb.add_column();
    c0->set_unique_id(100);
    c0->set_name("k0");
    c0->set_type("INT");
    c0->set_is_key(true);
    c0->set_aggregation("NONE");
    auto* c1 = pb.add_column();
    c1->set_unique_id(200);
    c1->set_name("v");
    c1->set_type("INT");
    c1->set_is_key(true);
    c1->set_is_nullable(true);
    c1->set_aggregation("NONE");
    pb.add_sort_key_idxes(0);
    pb.add_sort_key_idxes(1);
    auto new_schema = TabletSchema::create(pb);

    TabletRangePB new_range;
    add_int_val(new_range.mutable_lower_bound(), 1);
    add_null_val(new_range.mutable_lower_bound());
    add_int_val(new_range.mutable_upper_bound(), 2);
    add_null_val(new_range.mutable_upper_bound());
    new_range.set_lower_bound_included(true);
    new_range.set_upper_bound_included(false);

    auto s = TabletRangeHelper::validate_range_transition(old_meta, *new_schema, new_range);
    ASSERT_FALSE(s.ok());
    ASSERT_TRUE(s.is_corruption()) << s;
    ASSERT_THAT(s.to_string(), testing::HasSubstr("brand-new"));
}

TEST(TabletRangeHelperTest, validate_range_transition_accepts_range_all_stays_all) {
    auto old_meta = make_old_meta(1, std::nullopt, std::nullopt); // Range.all()
    auto new_schema = make_range_schema(2, /*schema_id=*/8);
    TabletRangePB new_range; // still all
    ASSERT_OK(TabletRangeHelper::validate_range_transition(old_meta, *new_schema, new_range));
}

TEST(TabletRangeHelperTest, validate_range_transition_rejects_altered_prefix) {
    auto old_meta = make_old_meta(1, 1, 2);
    auto new_schema = make_range_schema(2, /*schema_id=*/8);
    TabletRangePB new_range;
    add_int_val(new_range.mutable_lower_bound(), 9); // prefix changed (was 1)
    add_null_val(new_range.mutable_lower_bound());
    add_int_val(new_range.mutable_upper_bound(), 2);
    add_null_val(new_range.mutable_upper_bound());
    new_range.set_lower_bound_included(true);
    new_range.set_upper_bound_included(false);
    auto s = TabletRangeHelper::validate_range_transition(old_meta, *new_schema, new_range);
    ASSERT_FALSE(s.ok());
    ASSERT_TRUE(s.is_corruption()) << s;
    ASSERT_THAT(s.to_string(), testing::HasSubstr("prefix"));
}

TEST(TabletRangeHelperTest, validate_range_transition_rejects_changed_inclusivity) {
    auto old_meta = make_old_meta(1, 1, 2);
    auto new_schema = make_range_schema(2, /*schema_id=*/8);
    TabletRangePB new_range;
    add_int_val(new_range.mutable_lower_bound(), 1);
    add_null_val(new_range.mutable_lower_bound());
    add_int_val(new_range.mutable_upper_bound(), 2);
    add_null_val(new_range.mutable_upper_bound());
    new_range.set_lower_bound_included(false); // old was inclusive
    new_range.set_upper_bound_included(false);
    auto s = TabletRangeHelper::validate_range_transition(old_meta, *new_schema, new_range);
    ASSERT_FALSE(s.ok());
    ASSERT_TRUE(s.is_corruption()) << s;
    ASSERT_THAT(s.to_string(), testing::HasSubstr("inclusiv"));
}

TEST(TabletRangeHelperTest, validate_range_transition_rejects_range_all_to_non_all) {
    auto old_meta = make_old_meta(1, std::nullopt, std::nullopt); // Range.all()
    auto new_schema = make_range_schema(2, /*schema_id=*/8);
    TabletRangePB new_range; // becomes bounded
    add_int_val(new_range.mutable_lower_bound(), 1);
    add_null_val(new_range.mutable_lower_bound());
    new_range.set_lower_bound_included(true);
    auto s = TabletRangeHelper::validate_range_transition(old_meta, *new_schema, new_range);
    ASSERT_FALSE(s.ok());
    ASSERT_TRUE(s.is_corruption()) << s;
    ASSERT_THAT(s.to_string(), testing::HasSubstr("presence"));
}

TEST(TabletRangeHelperTest, validate_range_transition_rejects_non_trailing_add) {
    // new schema changes the existing sort key's unique id -> not a trailing ADD.
    auto old_meta = make_old_meta(1, 1, 2);
    TabletSchemaPB pb;
    pb.set_keys_type(DUP_KEYS);
    pb.set_id(8);
    pb.set_num_short_key_columns(1);
    {
        auto* c = pb.add_column();
        c->set_unique_id(999); // changed from 100
        c->set_name("k0");
        c->set_type("INT");
        c->set_is_key(true);
        c->set_is_nullable(false);
        c->set_aggregation("NONE");
        pb.add_sort_key_idxes(0);
    }
    {
        auto* c = pb.add_column();
        c->set_unique_id(101);
        c->set_name("k1");
        c->set_type("INT");
        c->set_is_key(true);
        c->set_is_nullable(true);
        c->set_aggregation("NONE");
        pb.add_sort_key_idxes(1);
    }
    {
        auto* v = pb.add_column();
        v->set_unique_id(200);
        v->set_name("v");
        v->set_type("INT");
        v->set_is_key(false);
        v->set_is_nullable(true);
        v->set_aggregation("NONE");
    }
    auto new_schema = TabletSchema::create(pb);
    TabletRangePB new_range;
    add_int_val(new_range.mutable_lower_bound(), 1);
    add_null_val(new_range.mutable_lower_bound());
    add_int_val(new_range.mutable_upper_bound(), 2);
    add_null_val(new_range.mutable_upper_bound());
    new_range.set_lower_bound_included(true);
    new_range.set_upper_bound_included(false);
    auto s = TabletRangeHelper::validate_range_transition(old_meta, *new_schema, new_range);
    ASSERT_FALSE(s.ok());
    ASSERT_TRUE(s.is_corruption()) << s;
    ASSERT_THAT(s.to_string(), testing::HasSubstr("sort key"));
}

TEST(TabletRangeHelperTest, validate_range_transition_rejects_trailing_not_null) {
    // new trailing value is a normal value instead of the NULL sentinel.
    auto old_meta = make_old_meta(1, 1, 2);
    auto new_schema = make_range_schema(2, /*schema_id=*/8);
    TabletRangePB new_range;
    add_int_val(new_range.mutable_lower_bound(), 1);
    add_int_val(new_range.mutable_lower_bound(), 7); // should be NULL
    add_int_val(new_range.mutable_upper_bound(), 2);
    add_null_val(new_range.mutable_upper_bound());
    new_range.set_lower_bound_included(true);
    new_range.set_upper_bound_included(false);
    auto s = TabletRangeHelper::validate_range_transition(old_meta, *new_schema, new_range);
    ASSERT_FALSE(s.ok());
    ASSERT_TRUE(s.is_corruption()) << s;
    ASSERT_THAT(s.to_string(), testing::HasSubstr("NULL"));
}

namespace {

// A DUP-key schema with `num_keys` INT sort-key columns (k0..k{num_keys-1}). The trailing key column takes
// the given nullability/default so read-time-default resolution can be exercised.
static TabletSchemaCSPtr make_dup_key_schema(int schema_id, int num_keys, bool last_nullable, bool last_has_default,
                                             const std::string& last_default) {
    TabletSchemaPB pb;
    pb.set_keys_type(DUP_KEYS);
    pb.set_id(schema_id);
    pb.set_num_short_key_columns(1);
    pb.set_num_rows_per_row_block(65535);
    for (int i = 0; i < num_keys; i++) {
        auto* c = pb.add_column();
        c->set_unique_id(i + 1);
        c->set_name(std::string("k") + std::to_string(i));
        c->set_type("INT");
        c->set_is_key(true);
        const bool is_last = (i == num_keys - 1);
        c->set_is_nullable(is_last ? last_nullable : false);
        if (is_last && last_has_default) {
            c->set_default_value(last_default);
        }
        pb.add_sort_key_idxes(i);
    }
    return TabletSchema::create(pb);
}

static void append_int(TuplePB* t, int32_t v) {
    DatumVariant(get_type_info(LogicalType::TYPE_INT), Datum(v)).to_proto(t->add_values());
}

static void append_null_int(TuplePB* t) {
    Datum d;
    d.set_null();
    DatumVariant(get_type_info(LogicalType::TYPE_INT), d).to_proto(t->add_values());
}

} // namespace

// A range written under a wider sort key than the target segment (a reshard stamps a current-arity
// per-rowset range after a metadata-only trailing key add, onto an old rowset that still carries its
// archived schema) is projected onto the segment's sort key by comparing the added column's read-time
// default D against the dropped trailing bound values. This makes a boundary-prefix old row route exactly
// as under the full-arity range -- the correctness core of the reshard-after-add read/merge path.
TEST(TabletRangeHelperTest, test_create_seek_range_projects_wider_bound_with_default) {
    // Segment sort key: [k0] (archived, arity 1). Current sort key: [k0, k1], k1 INT DEFAULT '0'.
    auto seg = make_dup_key_schema(100, 1, /*last_nullable=*/false, /*last_has_default=*/false, "");
    auto cur = make_dup_key_schema(200, 2, /*last_nullable=*/false, /*last_has_default=*/true, "0"); // D(k1)=0

    // [ (lo0, lo1), (hi0, hi1) ), lower inclusive / upper exclusive.
    auto project = [&](int lo0, int lo1, int hi0, int hi1) {
        TabletRangePB r;
        r.set_lower_bound_included(true);
        r.set_upper_bound_included(false);
        append_int(r.mutable_lower_bound(), lo0);
        append_int(r.mutable_lower_bound(), lo1);
        append_int(r.mutable_upper_bound(), hi0);
        append_int(r.mutable_upper_bound(), hi1);
        return TabletRangeHelper::create_seek_range_from(r, seg, nullptr, cur);
    };

    // Trailing > default (D=0 < 5): an old row (p, 0) sorts BELOW (p, 5), so it is excluded from
    // [ (10,5), .. ) (lower drops to exclusive at 10) and included in [ .., (20,5) ) (upper becomes
    // inclusive at 20). Both bounds also project down to a single (leading) column.
    {
        ASSIGN_OR_ABORT(auto sr, project(10, 5, 20, 5));
        EXPECT_EQ(1u, sr.lower().columns());
        EXPECT_EQ(1u, sr.upper().columns());
        EXPECT_FALSE(sr.inclusive_lower());
        EXPECT_TRUE(sr.inclusive_upper());
    }
    // Trailing < default (D=0 > -5): symmetric -- lower stays inclusive, upper drops to exclusive.
    {
        ASSIGN_OR_ABORT(auto sr, project(10, -5, 20, -5));
        EXPECT_TRUE(sr.inclusive_lower());
        EXPECT_FALSE(sr.inclusive_upper());
    }
    // Trailing == default (boundary sampled from an old row): standard prefix truncation.
    {
        ASSIGN_OR_ABORT(auto sr, project(10, 0, 20, 0));
        EXPECT_TRUE(sr.inclusive_lower());
        EXPECT_FALSE(sr.inclusive_upper());
    }
    // Trailing == NULL sentinel (the add-time reprojected range): NULL is the minimum, so D=0 > NULL --
    // same shape as the exact prefix range (lower inclusive, upper exclusive).
    {
        TabletRangePB r;
        r.set_lower_bound_included(true);
        r.set_upper_bound_included(false);
        append_int(r.mutable_lower_bound(), 10);
        append_null_int(r.mutable_lower_bound());
        append_int(r.mutable_upper_bound(), 20);
        append_null_int(r.mutable_upper_bound());
        ASSIGN_OR_ABORT(auto sr, TabletRangeHelper::create_seek_range_from(r, seg, nullptr, cur));
        EXPECT_TRUE(sr.inclusive_lower());
        EXPECT_FALSE(sr.inclusive_upper());
    }
}

// When the added trailing key is nullable with no default, old rows read it as NULL (the minimum), so a
// non-NULL boundary trailing value sorts ABOVE every old row at that prefix.
TEST(TabletRangeHelperTest, test_create_seek_range_projection_null_default) {
    auto seg = make_dup_key_schema(101, 1, false, false, "");
    auto cur = make_dup_key_schema(201, 2, /*last_nullable=*/true, /*last_has_default=*/false, ""); // D(k1)=NULL

    TabletRangePB r;
    r.set_lower_bound_included(true);
    r.set_upper_bound_included(false);
    append_int(r.mutable_lower_bound(), 10);
    append_int(r.mutable_lower_bound(), 5);
    append_int(r.mutable_upper_bound(), 20);
    append_int(r.mutable_upper_bound(), 5);
    ASSIGN_OR_ABORT(auto sr, TabletRangeHelper::create_seek_range_from(r, seg, nullptr, cur));
    // D=NULL < 5: an old row (p, NULL) is excluded from the lower bound and included under the upper.
    EXPECT_FALSE(sr.inclusive_lower());
    EXPECT_TRUE(sr.inclusive_upper());
}

// A string trailing key declared `DEFAULT 'NULL'`: the projection must route an old row by the value the segment
// scan reads for it (TabletColumn::old_rows_read_default()), or the range and the rows it covers disagree. A NOT
// NULL key reads the string "NULL", a nullable key keeps reading SQL NULL.
TEST(TabletRangeHelperTest, test_create_seek_range_projection_string_null_text_default) {
    auto seg = make_dup_key_schema(104, 1, false, false, "");

    // Current sort key: [k0 INT, k1 VARCHAR(10) DEFAULT 'NULL'].
    auto make_current_schema = [](int schema_id, bool k1_nullable) {
        TabletSchemaPB pb;
        pb.set_keys_type(DUP_KEYS);
        pb.set_id(schema_id);
        pb.set_num_short_key_columns(1);
        pb.set_num_rows_per_row_block(65535);
        auto* k0 = pb.add_column();
        k0->set_unique_id(1);
        k0->set_name("k0");
        k0->set_type("INT");
        k0->set_is_key(true);
        k0->set_is_nullable(false);
        pb.add_sort_key_idxes(0);
        auto* k1 = pb.add_column();
        k1->set_unique_id(2);
        k1->set_name("k1");
        k1->set_type("VARCHAR");
        k1->set_length(10);
        k1->set_is_key(true);
        k1->set_is_nullable(k1_nullable);
        k1->set_default_value("NULL");
        pb.add_sort_key_idxes(1);
        return TabletSchema::create(pb);
    };

    auto append_varchar = [](TuplePB* t, const std::string& v) {
        DatumVariant(get_type_info(LogicalType::TYPE_VARCHAR), Datum(Slice(v))).to_proto(t->add_values());
    };
    auto project = [&](const TabletSchemaCSPtr& cur, const std::string& trailing) {
        TabletRangePB r;
        r.set_lower_bound_included(true);
        r.set_upper_bound_included(false);
        append_int(r.mutable_lower_bound(), 10);
        append_varchar(r.mutable_lower_bound(), trailing);
        append_int(r.mutable_upper_bound(), 20);
        append_varchar(r.mutable_upper_bound(), trailing);
        return TabletRangeHelper::create_seek_range_from(r, seg, nullptr, cur);
    };

    TabletSchemaCSPtr not_null_key = make_current_schema(204, /*k1_nullable=*/false);
    // D = "NULL" > "M": an old row (p, "NULL") sorts above (p, "M"), so it stays under the lower bound and
    // falls outside the upper.
    {
        ASSIGN_OR_ABORT(auto sr, project(not_null_key, "M"));
        EXPECT_TRUE(sr.inclusive_lower());
        EXPECT_FALSE(sr.inclusive_upper());
    }
    // D = "NULL" < "O": the old row sorts below (p, "O").
    {
        ASSIGN_OR_ABORT(auto sr, project(not_null_key, "O"));
        EXPECT_FALSE(sr.inclusive_lower());
        EXPECT_TRUE(sr.inclusive_upper());
    }

    // D = NULL < "M": the old row sorts below (p, "M"). An earlier version may have compacted one child of a split
    // at (p, "M") on this basis, so the row must not move to the other child.
    TabletSchemaCSPtr nullable_key = make_current_schema(205, /*k1_nullable=*/true);
    {
        ASSIGN_OR_ABORT(auto sr, project(nullable_key, "M"));
        EXPECT_FALSE(sr.inclusive_lower());
        EXPECT_TRUE(sr.inclusive_upper());
    }
}

// Projecting a wider bound requires the current schema; without it the helper must fail loudly rather than
// silently drop the trailing values (which would misroute boundary-prefix rows).
TEST(TabletRangeHelperTest, test_create_seek_range_wider_bound_requires_current_schema) {
    auto seg = make_dup_key_schema(102, 1, false, false, "");
    TabletRangePB r;
    r.set_lower_bound_included(true);
    r.set_upper_bound_included(false);
    append_int(r.mutable_lower_bound(), 10);
    append_int(r.mutable_lower_bound(), 5);
    append_int(r.mutable_upper_bound(), 20);
    append_int(r.mutable_upper_bound(), 5);
    auto st = TabletRangeHelper::create_seek_range_from(r, seg, nullptr, /*current_schema=*/nullptr);
    ASSERT_FALSE(st.ok());
    ASSERT_TRUE(st.status().is_corruption()) << st.status();
}

// Rowset::get_seek_range() looks the current schema up only when needs_current_schema() is true, so it must be
// true exactly when create_seek_range_from() reads the current schema: when a present bound is wider than the
// segment's sort key.
TEST(TabletRangeHelperTest, test_needs_current_schema_only_for_wider_bound) {
    auto seg = make_dup_key_schema(103, 2, false, false, ""); // sort key [k0, k1]

    // A range whose lower and upper bounds have |lower_values| and |upper_values| values; 0 leaves it unbounded.
    auto make_range = [](int lower_values, int upper_values) {
        TabletRangePB r;
        if (lower_values > 0) {
            r.set_lower_bound_included(true);
            for (int i = 0; i < lower_values; i++) {
                append_int(r.mutable_lower_bound(), 10);
            }
        }
        if (upper_values > 0) {
            r.set_upper_bound_included(false);
            for (int i = 0; i < upper_values; i++) {
                append_int(r.mutable_upper_bound(), 20);
            }
        }
        return r;
    };

    // Without a current schema, decoding a bound of at least the sort-key arity succeeds exactly when
    // needs_current_schema() is false.
    const std::vector<std::pair<int, int>> cases = {{0, 0}, {2, 2}, {2, 0}, {0, 2}, {3, 2}, {2, 3}, {0, 3}, {3, 0}};
    for (const auto& [lower_values, upper_values] : cases) {
        auto r = make_range(lower_values, upper_values);
        const bool needs = TabletRangeHelper::needs_current_schema(r, *seg);
        EXPECT_EQ(lower_values > 2 || upper_values > 2, needs) << lower_values << "/" << upper_values;
        auto decoded = TabletRangeHelper::create_seek_range_from(r, seg, nullptr, /*current_schema=*/nullptr);
        EXPECT_EQ(!needs, decoded.ok()) << lower_values << "/" << upper_values << ": " << decoded.status();
    }
    // A narrower bound is rejected whatever the current schema is, so it needs none.
    EXPECT_FALSE(TabletRangeHelper::needs_current_schema(make_range(1, 1), *seg));
}

} // namespace starrocks::lake
