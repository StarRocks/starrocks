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

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <vector>

#include "base/testutil/assert.h"
#include "base/utility/defer_op.h"
#include "column/binary_column.h"
#include "column/chunk.h"
#include "column/chunk_factory.h"
#include "column/const_column.h"
#include "column/container_resource.h"
#include "column/fixed_length_column.h"
#include "column/nullable_column.h"
#include "column/schema.h"
#include "common/config_local_io_fwd.h"
#include "common/object_pool.h"
#include "gtest/gtest.h"
#include "runtime/runtime_filter.h"
#include "storage_primitive/column_predicate_factory.h"
#include "storage_primitive/conjunctive_predicates.h"
#include "storage_primitive/predicate_tree/predicate_tree.hpp"
#include "types/geo_type_info.h"
#include "types/type_descriptor.h"

namespace starrocks {

TEST(GeoStorageFieldTest, rejects_comparison_predicates_and_zone_maps) {
    const TypeDescriptor inputs[] = {
            TypeDescriptor::create_geo_type(TYPE_GEOGRAPHY, {GEO_LOGICAL_TYPE_GEOGRAPHY, GEO_EDGE_ALGORITHM_SPHERICAL,
                                                             "OGC:CRS84", std::nullopt}),
            TypeDescriptor::create_geo_type(TYPE_GEOMETRY,
                                            {GEO_LOGICAL_TYPE_GEOMETRY, GEO_EDGE_ALGORITHM_PLANAR, "EPSG:3857", 3857}),
    };
    for (const auto& input : inputs) {
        SCOPED_TRACE(input.type);
        auto result = get_geo_type_info(input);
        ASSERT_TRUE(result.ok()) << result.status();
        const auto& info = *result;
        ASSERT_NE(nullptr, info);
        EXPECT_EQ(nullptr, new_column_eq_predicate(info, 0, Slice("value")));
        EXPECT_EQ(nullptr, new_column_lt_predicate(info, 0, Slice("value")));
        EXPECT_FALSE(is_zone_map_key_type(info->type()));
        Slice value("value");
        Slice output;
        EXPECT_TRUE(info->from_string(&output, "value").is_not_supported());
        EXPECT_THROW(info->to_string(&value), std::runtime_error);
        EXPECT_EQ(sizeof(Slice), info->size());
        EXPECT_THROW(info->deep_copy(&output, &value, nullptr), std::runtime_error);
        EXPECT_THROW(info->direct_copy(&output, &value), std::runtime_error);
        EXPECT_THROW(info->set_to_max(&output), std::runtime_error);
        EXPECT_THROW(info->set_to_min(&output), std::runtime_error);
        EXPECT_THROW(info->cmp(Datum(value), Datum(value)), std::runtime_error);
        EXPECT_EQ(0, info->cmp(Datum(), Datum()));
        EXPECT_EQ(-1, info->cmp(Datum(), Datum(value)));
        EXPECT_EQ(1, info->cmp(Datum(value), Datum()));
    }
}

// to string of boolean values, e.g,
//   [1,2,3] => "1,1,1"
//   [1,0,3] => "1,0,1"
static inline std::string to_string(const std::vector<uint8_t>& v) {
    std::stringstream ss;
    for (uint8_t n : v) {
        ss << (n != 0) << ",";
    }
    std::string s = ss.str();
    s.pop_back();
    return s;
}
static inline std::string to_string(const std::vector<uint16_t>& values) {
    std::stringstream ss;
    for (uint16_t value : values) {
        ss << value << ",";
    }
    std::string s = ss.str();
    s.pop_back();
    return s;
}

// NOLINTNEXTLINE
TEST(ColumnPredicateTest, test_eq) {
    // boolean
    {
        std::unique_ptr<ColumnPredicate> p(new_column_eq_predicate(get_type_info(TYPE_BOOLEAN), 0, "1"));
        auto c = ChunkFactory::column_from_field_type(TYPE_BOOLEAN, false);
        c->append_datum(Datum((uint8_t)1));
        c->append_datum(Datum((uint8_t)0));
        c->append_datum(Datum((uint8_t)0));

        ASSERT_EQ(PredicateType::kEQ, p->type());
        ASSERT_TRUE(p->can_vectorized());
        ASSERT_EQ(1, p->value().get_int8());
        ASSERT_EQ(1u, p->values().size());
        ASSERT_EQ(1, p->values()[0].get_int8());

        // ---------------------------------------------
        // evaluate()
        // ---------------------------------------------
        std::vector<uint8_t> buff(3);
        p->evaluate(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("1,0,0", to_string(buff));

        p->evaluate(c.get(), buff.data(), 0, 0);
        ASSERT_EQ("1,0,0", to_string(buff));

        p->evaluate(c.get(), buff.data(), 1, 2);
        ASSERT_EQ("1,0,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_and()
        // ---------------------------------------------
        buff.assign(3, 0);
        p->evaluate_and(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("0,0,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_or()
        // ---------------------------------------------
        buff.assign(3, 1);
        p->evaluate_or(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("1,1,1", to_string(buff));
    }
    // tinyint
    {
        std::unique_ptr<ColumnPredicate> p(new_column_eq_predicate(get_type_info(TYPE_TINYINT), 0, "1"));
        auto c = ChunkFactory::column_from_field_type(TYPE_TINYINT, false);
        c->append_datum(Datum((int8_t)1));
        c->append_datum(Datum((int8_t)2));
        c->append_datum(Datum((int8_t)3));

        ASSERT_EQ(PredicateType::kEQ, p->type());
        ASSERT_TRUE(p->can_vectorized());
        ASSERT_EQ(1, p->value().get_int8());
        ASSERT_EQ(1u, p->values().size());
        ASSERT_EQ(1, p->values()[0].get_int8());

        // ---------------------------------------------
        // evaluate()
        // ---------------------------------------------
        std::vector<uint8_t> buff(3);
        p->evaluate(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("1,0,0", to_string(buff));

        p->evaluate(c.get(), buff.data(), 0, 0);
        ASSERT_EQ("1,0,0", to_string(buff));

        p->evaluate(c.get(), buff.data(), 1, 2);
        ASSERT_EQ("1,0,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_and()
        // ---------------------------------------------
        buff.assign(3, 0);
        p->evaluate_and(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("0,0,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_or()
        // ---------------------------------------------
        buff.assign(3, 1);
        p->evaluate_or(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("1,1,1", to_string(buff));
    }
    // smallint
    {
        std::unique_ptr<ColumnPredicate> p(new_column_eq_predicate(get_type_info(TYPE_SMALLINT), 0, "1"));
        auto c = ChunkFactory::column_from_field_type(TYPE_SMALLINT, false);
        c->append_datum(Datum((int16_t)1));
        c->append_datum(Datum((int16_t)2));
        c->append_datum(Datum((int16_t)3));

        ASSERT_EQ(PredicateType::kEQ, p->type());
        ASSERT_TRUE(p->can_vectorized());
        ASSERT_EQ(1, p->value().get_int16());
        ASSERT_EQ(1u, p->values().size());
        ASSERT_EQ(1, p->values()[0].get_int16());

        // ---------------------------------------------
        // evaluate()
        // ---------------------------------------------
        std::vector<uint8_t> buff(3);
        p->evaluate(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("1,0,0", to_string(buff));

        p->evaluate(c.get(), buff.data(), 0, 0);
        ASSERT_EQ("1,0,0", to_string(buff));

        p->evaluate(c.get(), buff.data(), 1, 2);
        ASSERT_EQ("1,0,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_and()
        // ---------------------------------------------
        buff.assign(3, 0);
        p->evaluate_and(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("0,0,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_or()
        // ---------------------------------------------
        buff.assign(3, 1);
        p->evaluate_or(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("1,1,1", to_string(buff));
    }
    // int
    {
        std::unique_ptr<ColumnPredicate> p(new_column_eq_predicate(get_type_info(TYPE_INT), 0, "1"));
        auto c = ChunkFactory::column_from_field_type(TYPE_INT, false);
        c->append_datum(Datum((int32_t)1));
        c->append_datum(Datum((int32_t)2));
        c->append_datum(Datum((int32_t)3));

        ASSERT_EQ(PredicateType::kEQ, p->type());
        ASSERT_TRUE(p->can_vectorized());
        ASSERT_EQ(1, p->value().get_int32());
        ASSERT_EQ(1u, p->values().size());
        ASSERT_EQ(1, p->values()[0].get_int32());

        // ---------------------------------------------
        // evaluate()
        // ---------------------------------------------
        std::vector<uint8_t> buff(3);
        p->evaluate(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("1,0,0", to_string(buff));

        p->evaluate(c.get(), buff.data(), 0, 0);
        ASSERT_EQ("1,0,0", to_string(buff));

        p->evaluate(c.get(), buff.data(), 1, 2);
        ASSERT_EQ("1,0,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_and()
        // ---------------------------------------------
        buff.assign(3, 0);
        p->evaluate_and(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("0,0,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_or()
        // ---------------------------------------------
        buff.assign(3, 1);
        p->evaluate_or(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("1,1,1", to_string(buff));
    }
    // nullable int
    {
        std::unique_ptr<ColumnPredicate> p(new_column_eq_predicate(get_type_info(TYPE_INT), 0, "101"));
        auto c = ChunkFactory::column_from_field_type(TYPE_INT, true);
        c->append_datum(Datum((int32_t)1));
        c->append_datum(Datum((int32_t)2));
        c->append_datum(Datum((int32_t)101));
        (void)c->append_nulls(1);
        c->append_datum(Datum((int32_t)101));

        ASSERT_EQ(PredicateType::kEQ, p->type());
        ASSERT_TRUE(p->can_vectorized());

        // ---------------------------------------------
        // evaluate()
        // ---------------------------------------------
        std::vector<uint8_t> buff(5);
        p->evaluate(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,1,0,1", to_string(buff));

        p->evaluate(c.get(), buff.data(), 1, 3);
        ASSERT_EQ("0,0,1,0,1", to_string(buff));

        // ---------------------------------------------
        // evaluate_and()
        // ---------------------------------------------
        buff.assign(5, 1);
        p->evaluate_and(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,1,0,1", to_string(buff));

        p->evaluate_and(c.get(), buff.data(), 1, 3);
        ASSERT_EQ("0,0,1,0,1", to_string(buff));

        buff.assign(5, 0);
        p->evaluate_and(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,0,0,0", to_string(buff));

        buff[2] = 1;
        p->evaluate_and(c.get(), buff.data(), 0, 4);
        ASSERT_EQ("0,0,1,0,0", to_string(buff));

        p->evaluate_and(c.get(), buff.data(), 2, 5);
        ASSERT_EQ("0,0,1,0,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_or()
        // ---------------------------------------------
        buff.assign(5, 0);
        p->evaluate_or(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,1,0,1", to_string(buff));

        p->evaluate_or(c.get(), buff.data(), 2, 5);
        ASSERT_EQ("0,0,1,0,1", to_string(buff));

        buff.assign(5, 1);
        p->evaluate_or(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("1,1,1,1,1", to_string(buff));

        p->evaluate_or(c.get(), buff.data(), 2, 5);
        ASSERT_EQ("1,1,1,1,1", to_string(buff));
    }
    // bigint
    {
        std::unique_ptr<ColumnPredicate> p(new_column_eq_predicate(get_type_info(TYPE_BIGINT), 0, "1"));
        auto c = ChunkFactory::column_from_field_type(TYPE_BIGINT, false);
        c->append_datum(Datum((int64_t)1));
        c->append_datum(Datum((int64_t)2));
        c->append_datum(Datum((int64_t)3));

        ASSERT_EQ(PredicateType::kEQ, p->type());
        ASSERT_TRUE(p->can_vectorized());
        ASSERT_EQ(1, p->value().get_int64());
        ASSERT_EQ(1u, p->values().size());
        ASSERT_EQ(1, p->values()[0].get_int64());

        // ---------------------------------------------
        // evaluate()
        // ---------------------------------------------
        std::vector<uint8_t> buff(3);
        p->evaluate(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("1,0,0", to_string(buff));

        p->evaluate(c.get(), buff.data(), 0, 0);
        ASSERT_EQ("1,0,0", to_string(buff));

        p->evaluate(c.get(), buff.data(), 1, 2);
        ASSERT_EQ("1,0,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_and()
        // ---------------------------------------------
        buff.assign(3, 0);
        p->evaluate_and(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("0,0,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_or()
        // ---------------------------------------------
        buff.assign(3, 1);
        p->evaluate_or(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("1,1,1", to_string(buff));
    }
    // laregeint
    {
        std::unique_ptr<ColumnPredicate> p(new_column_eq_predicate(get_type_info(TYPE_LARGEINT), 0, "1"));
        auto c = ChunkFactory::column_from_field_type(TYPE_LARGEINT, false);
        c->append_datum(Datum((int128_t)1));
        c->append_datum(Datum((int128_t)2));
        c->append_datum(Datum((int128_t)3));

        ASSERT_EQ(PredicateType::kEQ, p->type());
        ASSERT_TRUE(p->can_vectorized());
        ASSERT_EQ(1, p->value().get_int128());
        ASSERT_EQ(1u, p->values().size());
        ASSERT_EQ(1, p->values()[0].get_int128());

        // ---------------------------------------------
        // evaluate()
        // ---------------------------------------------
        std::vector<uint8_t> buff(3);
        p->evaluate(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("1,0,0", to_string(buff));

        p->evaluate(c.get(), buff.data(), 0, 0);
        ASSERT_EQ("1,0,0", to_string(buff));

        p->evaluate(c.get(), buff.data(), 1, 2);
        ASSERT_EQ("1,0,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_and()
        // ---------------------------------------------
        buff.assign(3, 0);
        p->evaluate_and(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("0,0,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_or()
        // ---------------------------------------------
        buff.assign(3, 1);
        p->evaluate_or(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("1,1,1", to_string(buff));
    }
    // float
    {
        std::unique_ptr<ColumnPredicate> p(new_column_eq_predicate(get_type_info(TYPE_FLOAT), 0, "1.0"));
        auto c = ChunkFactory::column_from_field_type(TYPE_FLOAT, false);
        c->append_datum(Datum((float)1.0));
        c->append_datum(Datum((float)2.1));
        c->append_datum(Datum((float)3.1));

        ASSERT_EQ(PredicateType::kEQ, p->type());
        ASSERT_TRUE(p->can_vectorized());
        ASSERT_FLOAT_EQ(1.0, p->value().get_float());
        ASSERT_EQ(1u, p->values().size());
        ASSERT_FLOAT_EQ(1.0, p->values()[0].get_float());

        // ---------------------------------------------
        // evaluate()
        // ---------------------------------------------
        std::vector<uint8_t> buff(3);
        p->evaluate(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("1,0,0", to_string(buff));

        p->evaluate(c.get(), buff.data(), 0, 0);
        ASSERT_EQ("1,0,0", to_string(buff));

        p->evaluate(c.get(), buff.data(), 1, 2);
        ASSERT_EQ("1,0,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_and()
        // ---------------------------------------------
        buff.assign(3, 0);
        p->evaluate_and(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("0,0,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_or()
        // ---------------------------------------------
        buff.assign(3, 1);
        p->evaluate_or(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("1,1,1", to_string(buff));
    }
    // double
    {
        std::unique_ptr<ColumnPredicate> p(new_column_eq_predicate(get_type_info(TYPE_DOUBLE), 0, "1.0"));
        auto c = ChunkFactory::column_from_field_type(TYPE_DOUBLE, false);
        c->append_datum(Datum((double)1.0));
        c->append_datum(Datum((double)2.1));
        c->append_datum(Datum((double)3.1));

        ASSERT_EQ(PredicateType::kEQ, p->type());
        ASSERT_TRUE(p->can_vectorized());
        ASSERT_FLOAT_EQ(1.0, p->value().get_double());
        ASSERT_EQ(1u, p->values().size());
        ASSERT_FLOAT_EQ(1.0, p->values()[0].get_double());

        // ---------------------------------------------
        // evaluate()
        // ---------------------------------------------
        std::vector<uint8_t> buff(3);
        p->evaluate(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("1,0,0", to_string(buff));

        p->evaluate(c.get(), buff.data(), 0, 0);
        ASSERT_EQ("1,0,0", to_string(buff));

        p->evaluate(c.get(), buff.data(), 1, 2);
        ASSERT_EQ("1,0,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_and()
        // ---------------------------------------------
        buff.assign(3, 0);
        p->evaluate_and(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("0,0,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_or()
        // ---------------------------------------------
        buff.assign(3, 1);
        p->evaluate_or(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("1,1,1", to_string(buff));
    }
    // date_v2
    {
        std::unique_ptr<ColumnPredicate> p(new_column_eq_predicate(get_type_info(TYPE_DATE), 0, "1990-01-01"));
        auto c = ChunkFactory::column_from_field_type(TYPE_DATE, false);
        c->append_datum(Datum(DateValue::create(1990, 1, 1)));
        c->append_datum(Datum(DateValue::create(1991, 1, 1)));
        c->append_datum(Datum(DateValue::create(1992, 1, 1)));

        ASSERT_EQ(PredicateType::kEQ, p->type());
        ASSERT_TRUE(p->can_vectorized());
        ASSERT_EQ(DateValue::create(1990, 1, 1), p->value().get_date());
        ASSERT_EQ(1u, p->values().size());
        ASSERT_EQ(DateValue::create(1990, 1, 1), p->values()[0].get_date());

        // ---------------------------------------------
        // evaluate()
        // ---------------------------------------------
        std::vector<uint8_t> buff(3);
        p->evaluate(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("1,0,0", to_string(buff));

        p->evaluate(c.get(), buff.data(), 0, 0);
        ASSERT_EQ("1,0,0", to_string(buff));

        p->evaluate(c.get(), buff.data(), 1, 2);
        ASSERT_EQ("1,0,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_and()
        // ---------------------------------------------
        buff.assign(3, 0);
        p->evaluate_and(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("0,0,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_or()
        // ---------------------------------------------
        buff.assign(3, 1);
        p->evaluate_or(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("1,1,1", to_string(buff));
    }
    // timestamp
    {
        std::unique_ptr<ColumnPredicate> p(
                new_column_eq_predicate(get_type_info(TYPE_DATETIME), 0, "1990-01-01 00:00:00"));
        auto c = ChunkFactory::column_from_field_type(TYPE_DATETIME, false);
        c->append_datum(Datum(TimestampValue::create(1990, 1, 1, 0, 0, 0)));
        c->append_datum(Datum(TimestampValue::create(1990, 1, 1, 0, 0, 1)));
        c->append_datum(Datum(TimestampValue::create(1990, 1, 1, 0, 0, 2)));

        ASSERT_EQ(PredicateType::kEQ, p->type());
        ASSERT_TRUE(p->can_vectorized());
        ASSERT_EQ(TimestampValue::create(1990, 1, 1, 0, 0, 0), p->value().get_timestamp());
        ASSERT_EQ(1u, p->values().size());
        ASSERT_EQ(TimestampValue::create(1990, 1, 1, 0, 0, 0), p->values()[0].get_timestamp());

        // ---------------------------------------------
        // evaluate()
        // ---------------------------------------------
        std::vector<uint8_t> buff(3);
        p->evaluate(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("1,0,0", to_string(buff));

        p->evaluate(c.get(), buff.data(), 0, 0);
        ASSERT_EQ("1,0,0", to_string(buff));

        p->evaluate(c.get(), buff.data(), 1, 2);
        ASSERT_EQ("1,0,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_and()
        // ---------------------------------------------
        buff.assign(3, 0);
        p->evaluate_and(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("0,0,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_or()
        // ---------------------------------------------
        buff.assign(3, 1);
        p->evaluate_or(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("1,1,1", to_string(buff));
    }
    // decimal_v2
    {
        std::unique_ptr<ColumnPredicate> p(new_column_eq_predicate(get_type_info(TYPE_DECIMALV2), 0, "1.23"));
        auto field = std::make_shared<Field>(1, "test", TYPE_DECIMALV2, 27, 9, false);
        auto c = ChunkFactory::column_from_field(*field);
        c->append_datum(Datum(DecimalV2Value("1.23")));
        c->append_datum(Datum(DecimalV2Value("1.24")));
        c->append_datum(Datum(DecimalV2Value("1.25")));

        ASSERT_EQ(PredicateType::kEQ, p->type());
        ASSERT_TRUE(p->can_vectorized());
        ASSERT_EQ(DecimalV2Value("1.23"), p->value().get_decimal());
        ASSERT_EQ(1u, p->values().size());
        ASSERT_EQ(DecimalV2Value("1.23"), p->values()[0].get_decimal());

        // ---------------------------------------------
        // evaluate()
        // ---------------------------------------------
        std::vector<uint8_t> buff(3);
        p->evaluate(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("1,0,0", to_string(buff));

        p->evaluate(c.get(), buff.data(), 0, 0);
        ASSERT_EQ("1,0,0", to_string(buff));

        p->evaluate(c.get(), buff.data(), 1, 2);
        ASSERT_EQ("1,0,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_and()
        // ---------------------------------------------
        buff.assign(3, 0);
        p->evaluate_and(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("0,0,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_or()
        // ---------------------------------------------
        buff.assign(3, 1);
        p->evaluate_or(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("1,1,1", to_string(buff));
    }
    // varchar
    {
        std::unique_ptr<ColumnPredicate> p(new_column_eq_predicate(get_type_info(TYPE_VARCHAR), 0, "aa"));
        auto c = ChunkFactory::column_from_field_type(TYPE_VARCHAR, false);
        c->append_datum(Datum("aa"));
        c->append_datum(Datum("ab"));
        c->append_datum(Datum("ac"));

        ASSERT_EQ(PredicateType::kEQ, p->type());
        ASSERT_TRUE(p->can_vectorized());
        ASSERT_EQ("aa", p->value().get_slice());
        ASSERT_EQ(1u, p->values().size());
        ASSERT_EQ("aa", p->values()[0].get_slice());

        // ---------------------------------------------
        // evaluate()
        // ---------------------------------------------
        std::vector<uint8_t> buff(3);
        p->evaluate(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("1,0,0", to_string(buff));

        p->evaluate(c.get(), buff.data(), 0, 0);
        ASSERT_EQ("1,0,0", to_string(buff));

        p->evaluate(c.get(), buff.data(), 1, 2);
        ASSERT_EQ("1,0,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_and()
        // ---------------------------------------------
        buff.assign(3, 0);
        p->evaluate_and(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("0,0,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_or()
        // ---------------------------------------------
        buff.assign(3, 1);
        p->evaluate_or(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("1,1,1", to_string(buff));
    }
    // nullable char
    {
        std::unique_ptr<ColumnPredicate> p(new_column_eq_predicate(get_type_info(TYPE_CHAR), 0, "abc"));
        auto c = ChunkFactory::column_from_field_type(TYPE_CHAR, true);
        c->append_datum(Datum("xxx"));
        c->append_datum(Datum("yyy"));
        c->append_datum(Datum("abc"));
        (void)c->append_nulls(1);
        c->append_datum(Datum("abc"));

        ASSERT_EQ(PredicateType::kEQ, p->type());
        ASSERT_TRUE(p->can_vectorized());

        // ---------------------------------------------
        // evaluate()
        // ---------------------------------------------
        std::vector<uint8_t> buff(5);
        p->evaluate(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,1,0,1", to_string(buff));

        p->evaluate(c.get(), buff.data(), 1, 3);
        ASSERT_EQ("0,0,1,0,1", to_string(buff));

        // ---------------------------------------------
        // evaluate_and()
        // ---------------------------------------------
        buff.assign(5, 1);
        p->evaluate_and(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,1,0,1", to_string(buff));

        p->evaluate_and(c.get(), buff.data(), 1, 3);
        ASSERT_EQ("0,0,1,0,1", to_string(buff));

        buff.assign(5, 0);
        p->evaluate_and(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,0,0,0", to_string(buff));

        buff[2] = 1;
        p->evaluate_and(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,1,0,0", to_string(buff));

        p->evaluate_and(c.get(), buff.data(), 2, 4);
        ASSERT_EQ("0,0,1,0,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_or()
        // ---------------------------------------------
        buff.assign(5, 0);
        p->evaluate_or(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,1,0,1", to_string(buff));

        p->evaluate_or(c.get(), buff.data(), 2, 4);
        ASSERT_EQ("0,0,1,0,1", to_string(buff));

        buff[3] = 1;
        p->evaluate_or(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,1,1,1", to_string(buff));

        p->evaluate_or(c.get(), buff.data(), 2, 4);
        ASSERT_EQ("0,0,1,1,1", to_string(buff));
    }
    // unsupported types.
    {
        ASSERT_TRUE(new_column_eq_predicate(get_type_info(TYPE_UNSIGNED_TINYINT), 0, "1") == nullptr);
        ASSERT_TRUE(new_column_eq_predicate(get_type_info(TYPE_UNSIGNED_SMALLINT), 0, "1") == nullptr);
        ASSERT_TRUE(new_column_eq_predicate(get_type_info(TYPE_UNSIGNED_INT), 0, "1") == nullptr);
        ASSERT_TRUE(new_column_eq_predicate(get_type_info(TYPE_UNSIGNED_BIGINT), 0, "1") == nullptr);
        ASSERT_TRUE(new_column_eq_predicate(get_type_info(TYPE_ARRAY), 0, "a") == nullptr);
        ASSERT_TRUE(new_column_eq_predicate(get_type_info(TYPE_MAP), 0, "a") == nullptr);
        ASSERT_TRUE(new_column_eq_predicate(get_type_info(TYPE_STRUCT), 0, "a") == nullptr);
        ASSERT_TRUE(new_column_eq_predicate(get_type_info(TYPE_NONE), 0, "a") == nullptr);
        ASSERT_TRUE(new_column_eq_predicate(get_type_info(TYPE_HLL), 0, "a") == nullptr);
        ASSERT_TRUE(new_column_eq_predicate(get_type_info(TYPE_OBJECT), 0, "a") == nullptr);
        ASSERT_TRUE(new_column_eq_predicate(get_type_info(TYPE_MAX_VALUE), 0, "a") == nullptr);
    }
}

// NOLINTNEXTLINE
TEST(ColumnPredicateTest, test_ne) {
    // boolean
    {
        std::unique_ptr<ColumnPredicate> p(new_column_ne_predicate(get_type_info(TYPE_BOOLEAN), 0, "1"));
        auto c = ChunkFactory::column_from_field_type(TYPE_BOOLEAN, false);
        c->append_datum(Datum((uint8_t)1));
        c->append_datum(Datum((uint8_t)0));
        c->append_datum(Datum((uint8_t)1));

        ASSERT_EQ(PredicateType::kNE, p->type());
        ASSERT_TRUE(p->can_vectorized());

        // ---------------------------------------------
        // evaluate()
        // ---------------------------------------------
        std::vector<uint8_t> buff(3);
        p->evaluate(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("0,1,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_and()
        // ---------------------------------------------
        buff.assign(3, 1);
        p->evaluate_and(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("0,1,0", to_string(buff));

        buff.assign(3, 0);
        p->evaluate_and(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("0,0,0", to_string(buff));

        buff[0] = 1;
        buff[1] = 0;
        p->evaluate_and(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("0,0,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_or()
        // ---------------------------------------------
        buff.assign(3, 0);
        p->evaluate_or(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("0,1,0", to_string(buff));

        buff[0] = 1;
        p->evaluate_or(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("1,1,0", to_string(buff));
    }
    // tinyint
    {
        std::unique_ptr<ColumnPredicate> p(new_column_ne_predicate(get_type_info(TYPE_TINYINT), 0, "1"));
        auto c = ChunkFactory::column_from_field_type(TYPE_TINYINT, false);
        c->append_datum(Datum((int8_t)1));
        c->append_datum(Datum((int8_t)0));
        c->append_datum(Datum((int8_t)1));

        ASSERT_EQ(PredicateType::kNE, p->type());
        ASSERT_TRUE(p->can_vectorized());

        // ---------------------------------------------
        // evaluate()
        // ---------------------------------------------
        std::vector<uint8_t> buff(3);
        p->evaluate(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("0,1,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_and()
        // ---------------------------------------------
        buff.assign(3, 1);
        p->evaluate_and(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("0,1,0", to_string(buff));

        buff.assign(3, 0);
        p->evaluate_and(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("0,0,0", to_string(buff));

        buff[0] = 1;
        buff[1] = 0;
        p->evaluate_and(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("0,0,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_or()
        // ---------------------------------------------
        buff.assign(3, 0);
        p->evaluate_or(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("0,1,0", to_string(buff));

        buff[0] = 1;
        p->evaluate_or(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("1,1,0", to_string(buff));
    }
    // smallint
    {
        std::unique_ptr<ColumnPredicate> p(new_column_ne_predicate(get_type_info(TYPE_SMALLINT), 0, "1"));
        auto c = ChunkFactory::column_from_field_type(TYPE_SMALLINT, false);
        c->append_datum(Datum((int16_t)1));
        c->append_datum(Datum((int16_t)0));
        c->append_datum(Datum((int16_t)1));

        ASSERT_EQ(PredicateType::kNE, p->type());
        ASSERT_TRUE(p->can_vectorized());

        // ---------------------------------------------
        // evaluate()
        // ---------------------------------------------
        std::vector<uint8_t> buff(3);
        p->evaluate(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("0,1,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_and()
        // ---------------------------------------------
        buff.assign(3, 1);
        p->evaluate_and(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("0,1,0", to_string(buff));

        buff.assign(3, 0);
        p->evaluate_and(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("0,0,0", to_string(buff));

        buff[0] = 1;
        buff[1] = 0;
        p->evaluate_and(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("0,0,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_or()
        // ---------------------------------------------
        buff.assign(3, 0);
        p->evaluate_or(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("0,1,0", to_string(buff));

        buff[0] = 1;
        p->evaluate_or(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("1,1,0", to_string(buff));
    }
    // nullable int
    {
        std::unique_ptr<ColumnPredicate> p(new_column_ne_predicate(get_type_info(TYPE_INT), 0, "101"));
        auto c = ChunkFactory::column_from_field_type(TYPE_INT, true);
        c->append_datum(Datum(1));
        c->append_datum(Datum(2));
        c->append_datum(Datum(101));
        (void)c->append_nulls(1);
        c->append_datum(Datum(101));

        ASSERT_EQ(PredicateType::kNE, p->type());
        ASSERT_TRUE(p->can_vectorized());

        // ---------------------------------------------
        // evaluate()
        // ---------------------------------------------
        std::vector<uint8_t> buff(5);
        p->evaluate(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("1,1,0,0,0", to_string(buff));

        p->evaluate(c.get(), buff.data(), 1, 3);
        ASSERT_EQ("1,1,0,0,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_and()
        // ---------------------------------------------
        buff.assign(5, 1);
        p->evaluate_and(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("1,1,0,0,0", to_string(buff));

        p->evaluate_and(c.get(), buff.data(), 1, 3);
        ASSERT_EQ("1,1,0,0,0", to_string(buff));

        buff.assign(5, 0);
        p->evaluate_and(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,0,0,0", to_string(buff));

        buff[3] = 1;
        p->evaluate_and(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,0,0,0", to_string(buff));

        p->evaluate_and(c.get(), buff.data(), 2, 4);
        ASSERT_EQ("0,0,0,0,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_or()
        // ---------------------------------------------
        buff.assign(5, 0);
        p->evaluate_or(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("1,1,0,0,0", to_string(buff));

        p->evaluate_or(c.get(), buff.data(), 2, 4);
        ASSERT_EQ("1,1,0,0,0", to_string(buff));

        buff.assign(5, 1);
        p->evaluate_or(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("1,1,1,1,1", to_string(buff));

        p->evaluate_or(c.get(), buff.data(), 2, 4);
        ASSERT_EQ("1,1,1,1,1", to_string(buff));
    }
    // bigint
    {
        std::unique_ptr<ColumnPredicate> p(new_column_ne_predicate(get_type_info(TYPE_BIGINT), 0, "1"));
        auto c = ChunkFactory::column_from_field_type(TYPE_BIGINT, false);
        c->append_datum(Datum((int64_t)1));
        c->append_datum(Datum((int64_t)0));
        c->append_datum(Datum((int64_t)1));

        ASSERT_EQ(PredicateType::kNE, p->type());
        ASSERT_TRUE(p->can_vectorized());

        // ---------------------------------------------
        // evaluate()
        // ---------------------------------------------
        std::vector<uint8_t> buff(3);
        p->evaluate(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("0,1,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_and()
        // ---------------------------------------------
        buff.assign(3, 1);
        p->evaluate_and(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("0,1,0", to_string(buff));

        buff.assign(3, 0);
        p->evaluate_and(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("0,0,0", to_string(buff));

        buff[0] = 1;
        buff[1] = 0;
        p->evaluate_and(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("0,0,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_or()
        // ---------------------------------------------
        buff.assign(3, 0);
        p->evaluate_or(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("0,1,0", to_string(buff));

        buff[0] = 1;
        p->evaluate_or(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("1,1,0", to_string(buff));
    }
    // largeint
    {
        std::unique_ptr<ColumnPredicate> p(new_column_ne_predicate(get_type_info(TYPE_LARGEINT), 0, "1"));
        auto c = ChunkFactory::column_from_field_type(TYPE_LARGEINT, false);
        c->append_datum(Datum((int128_t)1));
        c->append_datum(Datum((int128_t)0));
        c->append_datum(Datum((int128_t)1));

        ASSERT_EQ(PredicateType::kNE, p->type());
        ASSERT_TRUE(p->can_vectorized());

        // ---------------------------------------------
        // evaluate()
        // ---------------------------------------------
        std::vector<uint8_t> buff(3);
        p->evaluate(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("0,1,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_and()
        // ---------------------------------------------
        buff.assign(3, 1);
        p->evaluate_and(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("0,1,0", to_string(buff));

        buff.assign(3, 0);
        p->evaluate_and(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("0,0,0", to_string(buff));

        buff[0] = 1;
        buff[1] = 0;
        p->evaluate_and(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("0,0,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_or()
        // ---------------------------------------------
        buff.assign(3, 0);
        p->evaluate_or(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("0,1,0", to_string(buff));

        buff[0] = 1;
        p->evaluate_or(c.get(), buff.data(), 0, 3);
        ASSERT_EQ("1,1,0", to_string(buff));
    }
    {
        std::unique_ptr<ColumnPredicate> p(new_column_ne_predicate(get_type_info(TYPE_CHAR), 0, "abc"));
        auto c = ChunkFactory::column_from_field_type(TYPE_CHAR, true);
        c->append_datum(Datum("xyz"));
        c->append_datum(Datum("yyy"));
        c->append_datum(Datum("abc"));
        (void)c->append_nulls(1);
        c->append_datum(Datum("abc"));

        ASSERT_EQ(PredicateType::kNE, p->type());
        ASSERT_TRUE(p->can_vectorized());

        // ---------------------------------------------
        // evaluate()
        // ---------------------------------------------
        std::vector<uint8_t> buff(5);
        p->evaluate(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("1,1,0,0,0", to_string(buff));

        p->evaluate(c.get(), buff.data(), 1, 3);
        ASSERT_EQ("1,1,0,0,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_and()
        // ---------------------------------------------
        buff.assign(5, 1);
        p->evaluate_and(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("1,1,0,0,0", to_string(buff));

        p->evaluate_and(c.get(), buff.data(), 1, 3);
        ASSERT_EQ("1,1,0,0,0", to_string(buff));

        buff.assign(5, 0);
        p->evaluate_and(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,0,0,0", to_string(buff));

        buff[3] = 1;
        p->evaluate_and(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,0,0,0", to_string(buff));

        p->evaluate_and(c.get(), buff.data(), 2, 4);
        ASSERT_EQ("0,0,0,0,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_or()
        // ---------------------------------------------
        buff.assign(5, 0);
        p->evaluate_or(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("1,1,0,0,0", to_string(buff));

        p->evaluate_or(c.get(), buff.data(), 2, 4);
        ASSERT_EQ("1,1,0,0,0", to_string(buff));

        buff.assign(5, 1);
        p->evaluate_or(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("1,1,1,1,1", to_string(buff));

        p->evaluate_or(c.get(), buff.data(), 2, 4);
        ASSERT_EQ("1,1,1,1,1", to_string(buff));
    }
}

// NOLINTNEXTLINE
TEST(ColumnPredicateTest, test_gt) {
    {
        std::unique_ptr<ColumnPredicate> p(new_column_gt_predicate(get_type_info(TYPE_INT), 0, "3"));
        auto c = ChunkFactory::column_from_field_type(TYPE_INT, true);
        c->append_datum(Datum(1));
        c->append_datum(Datum(2));
        c->append_datum(Datum(3));
        (void)c->append_nulls(1);
        c->append_datum(Datum(4));

        ASSERT_EQ(PredicateType::kGT, p->type());
        ASSERT_TRUE(p->can_vectorized());

        // ---------------------------------------------
        // evaluate()
        // ---------------------------------------------
        std::vector<uint8_t> buff(5);
        p->evaluate(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,0,0,1", to_string(buff));

        p->evaluate(c.get(), buff.data(), 1, 3);
        ASSERT_EQ("0,0,0,0,1", to_string(buff));

        // ---------------------------------------------
        // evaluate_and()
        // ---------------------------------------------
        buff.assign(5, 1);
        p->evaluate_and(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,0,0,1", to_string(buff));

        p->evaluate_and(c.get(), buff.data(), 1, 3);
        ASSERT_EQ("0,0,0,0,1", to_string(buff));

        buff.assign(5, 0);
        p->evaluate_and(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,0,0,0", to_string(buff));

        buff[3] = 1;
        p->evaluate_and(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,0,0,0", to_string(buff));

        p->evaluate_and(c.get(), buff.data(), 2, 4);
        ASSERT_EQ("0,0,0,0,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_or()
        // ---------------------------------------------
        buff.assign(5, 0);
        p->evaluate_or(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,0,0,1", to_string(buff));

        p->evaluate_or(c.get(), buff.data(), 2, 4);
        ASSERT_EQ("0,0,0,0,1", to_string(buff));

        buff.assign(5, 1);
        p->evaluate_or(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("1,1,1,1,1", to_string(buff));

        p->evaluate_or(c.get(), buff.data(), 2, 4);
        ASSERT_EQ("1,1,1,1,1", to_string(buff));
    }
    {
        std::unique_ptr<ColumnPredicate> p(new_column_gt_predicate(get_type_info(TYPE_CHAR), 0, "xyz"));
        auto c = ChunkFactory::column_from_field_type(TYPE_CHAR, true);
        c->append_datum(Datum("abc"));
        c->append_datum(Datum("def"));
        c->append_datum(Datum("xyz"));
        (void)c->append_nulls(1);
        c->append_datum(Datum("yyy"));

        ASSERT_EQ(PredicateType::kGT, p->type());
        ASSERT_FALSE(p->can_vectorized());

        // ---------------------------------------------
        // evaluate()
        // ---------------------------------------------
        std::vector<uint8_t> buff(5);
        p->evaluate(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,0,0,1", to_string(buff));

        p->evaluate(c.get(), buff.data(), 1, 3);
        ASSERT_EQ("0,0,0,0,1", to_string(buff));

        // ---------------------------------------------
        // evaluate_and()
        // ---------------------------------------------
        buff.assign(5, 1);
        p->evaluate_and(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,0,0,1", to_string(buff));

        p->evaluate_and(c.get(), buff.data(), 1, 3);
        ASSERT_EQ("0,0,0,0,1", to_string(buff));

        buff.assign(5, 0);
        p->evaluate_and(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,0,0,0", to_string(buff));

        buff[3] = 1;
        p->evaluate_and(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,0,0,0", to_string(buff));

        p->evaluate_and(c.get(), buff.data(), 2, 4);
        ASSERT_EQ("0,0,0,0,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_or()
        // ---------------------------------------------
        buff.assign(5, 0);
        p->evaluate_or(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,0,0,1", to_string(buff));

        p->evaluate_or(c.get(), buff.data(), 2, 4);
        ASSERT_EQ("0,0,0,0,1", to_string(buff));

        buff.assign(5, 1);
        p->evaluate_or(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("1,1,1,1,1", to_string(buff));

        p->evaluate_or(c.get(), buff.data(), 2, 4);
        ASSERT_EQ("1,1,1,1,1", to_string(buff));
    }
}

// NOLINTNEXTLINE
TEST(ColumnPredicateTest, test_ge) {
    {
        std::unique_ptr<ColumnPredicate> p(new_column_ge_predicate(get_type_info(TYPE_INT), 0, "3"));
        auto c = ChunkFactory::column_from_field_type(TYPE_INT, true);
        c->append_datum(Datum(1));
        c->append_datum(Datum(2));
        c->append_datum(Datum(3));
        (void)c->append_nulls(1);
        c->append_datum(Datum(4));

        ASSERT_EQ(PredicateType::kGE, p->type());
        ASSERT_TRUE(p->can_vectorized());

        // ---------------------------------------------
        // evaluate()
        // ---------------------------------------------
        std::vector<uint8_t> buff(5);
        p->evaluate(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,1,0,1", to_string(buff));

        p->evaluate(c.get(), buff.data(), 1, 3);
        ASSERT_EQ("0,0,1,0,1", to_string(buff));

        // ---------------------------------------------
        // evaluate_and()
        // ---------------------------------------------
        buff.assign(5, 1);
        p->evaluate_and(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,1,0,1", to_string(buff));

        p->evaluate_and(c.get(), buff.data(), 1, 3);
        ASSERT_EQ("0,0,1,0,1", to_string(buff));

        buff.assign(5, 0);
        p->evaluate_and(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,0,0,0", to_string(buff));

        buff[3] = 1;
        p->evaluate_and(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,0,0,0", to_string(buff));

        p->evaluate_and(c.get(), buff.data(), 2, 4);
        ASSERT_EQ("0,0,0,0,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_or()
        // ---------------------------------------------
        buff.assign(5, 0);
        p->evaluate_or(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,1,0,1", to_string(buff));

        p->evaluate_or(c.get(), buff.data(), 2, 4);
        ASSERT_EQ("0,0,1,0,1", to_string(buff));

        buff.assign(5, 1);
        p->evaluate_or(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("1,1,1,1,1", to_string(buff));

        p->evaluate_or(c.get(), buff.data(), 2, 4);
        ASSERT_EQ("1,1,1,1,1", to_string(buff));
    }
    {
        std::unique_ptr<ColumnPredicate> p(new_column_ge_predicate(get_type_info(TYPE_CHAR), 0, "xyz"));
        auto c = ChunkFactory::column_from_field_type(TYPE_CHAR, true);
        c->append_datum(Datum("abc"));
        c->append_datum(Datum("def"));
        c->append_datum(Datum("xyz"));
        (void)c->append_nulls(1);
        c->append_datum(Datum("yyy"));

        ASSERT_EQ(PredicateType::kGE, p->type());
        ASSERT_FALSE(p->can_vectorized());

        // ---------------------------------------------
        // evaluate()
        // ---------------------------------------------
        std::vector<uint8_t> buff(5);
        p->evaluate(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,1,0,1", to_string(buff));

        p->evaluate(c.get(), buff.data(), 1, 3);
        ASSERT_EQ("0,0,1,0,1", to_string(buff));

        // ---------------------------------------------
        // evaluate_and()
        // ---------------------------------------------
        buff.assign(5, 1);
        p->evaluate_and(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,1,0,1", to_string(buff));

        p->evaluate_and(c.get(), buff.data(), 1, 3);
        ASSERT_EQ("0,0,1,0,1", to_string(buff));

        buff.assign(5, 0);
        p->evaluate_and(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,0,0,0", to_string(buff));

        buff[3] = 1;
        p->evaluate_and(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,0,0,0", to_string(buff));

        p->evaluate_and(c.get(), buff.data(), 2, 4);
        ASSERT_EQ("0,0,0,0,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_or()
        // ---------------------------------------------
        buff.assign(5, 0);
        p->evaluate_or(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,1,0,1", to_string(buff));

        p->evaluate_or(c.get(), buff.data(), 2, 4);
        ASSERT_EQ("0,0,1,0,1", to_string(buff));

        buff.assign(5, 1);
        p->evaluate_or(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("1,1,1,1,1", to_string(buff));

        p->evaluate_or(c.get(), buff.data(), 2, 4);
        ASSERT_EQ("1,1,1,1,1", to_string(buff));
    }
}

// NOLINTNEXTLINE
TEST(ColumnPredicateTest, test_lt) {
    {
        std::unique_ptr<ColumnPredicate> p(new_column_lt_predicate(get_type_info(TYPE_INT), 0, "3"));
        auto c = ChunkFactory::column_from_field_type(TYPE_INT, true);
        c->append_datum(Datum(1));
        c->append_datum(Datum(2));
        c->append_datum(Datum(3));
        (void)c->append_nulls(1);
        c->append_datum(Datum(4));

        ASSERT_EQ(PredicateType::kLT, p->type());
        ASSERT_TRUE(p->can_vectorized());

        // ---------------------------------------------
        // evaluate()
        // ---------------------------------------------
        std::vector<uint8_t> buff(5);
        p->evaluate(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("1,1,0,0,0", to_string(buff));

        p->evaluate(c.get(), buff.data(), 1, 3);
        ASSERT_EQ("1,1,0,0,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_and()
        // ---------------------------------------------
        buff.assign(5, 1);
        p->evaluate_and(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("1,1,0,0,0", to_string(buff));

        p->evaluate_and(c.get(), buff.data(), 1, 3);
        ASSERT_EQ("1,1,0,0,0", to_string(buff));

        buff.assign(5, 0);
        p->evaluate_and(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,0,0,0", to_string(buff));

        buff[3] = 1;
        p->evaluate_and(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,0,0,0", to_string(buff));

        p->evaluate_and(c.get(), buff.data(), 2, 4);
        ASSERT_EQ("0,0,0,0,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_or()
        // ---------------------------------------------
        buff.assign(5, 0);
        p->evaluate_or(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("1,1,0,0,0", to_string(buff));

        p->evaluate_or(c.get(), buff.data(), 2, 4);
        ASSERT_EQ("1,1,0,0,0", to_string(buff));

        buff.assign(5, 1);
        p->evaluate_or(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("1,1,1,1,1", to_string(buff));

        p->evaluate_or(c.get(), buff.data(), 2, 4);
        ASSERT_EQ("1,1,1,1,1", to_string(buff));
    }
    {
        std::unique_ptr<ColumnPredicate> p(new_column_lt_predicate(get_type_info(TYPE_CHAR), 0, "xyz"));
        auto c = ChunkFactory::column_from_field_type(TYPE_CHAR, true);
        c->append_datum(Datum("abc"));
        c->append_datum(Datum("def"));
        c->append_datum(Datum("xyz"));
        (void)c->append_nulls(1);
        c->append_datum(Datum("yyy"));

        ASSERT_EQ(PredicateType::kLT, p->type());
        ASSERT_FALSE(p->can_vectorized());

        // ---------------------------------------------
        // evaluate()
        // ---------------------------------------------
        std::vector<uint8_t> buff(5);
        p->evaluate(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("1,1,0,0,0", to_string(buff));

        p->evaluate(c.get(), buff.data(), 1, 3);
        ASSERT_EQ("1,1,0,0,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_and()
        // ---------------------------------------------
        buff.assign(5, 1);
        p->evaluate_and(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("1,1,0,0,0", to_string(buff));

        p->evaluate_and(c.get(), buff.data(), 1, 3);
        ASSERT_EQ("1,1,0,0,0", to_string(buff));

        buff.assign(5, 0);
        p->evaluate_and(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,0,0,0", to_string(buff));

        buff[3] = 1;
        p->evaluate_and(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,0,0,0", to_string(buff));

        p->evaluate_and(c.get(), buff.data(), 2, 4);
        ASSERT_EQ("0,0,0,0,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_or()
        // ---------------------------------------------
        buff.assign(5, 0);
        p->evaluate_or(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("1,1,0,0,0", to_string(buff));

        p->evaluate_or(c.get(), buff.data(), 2, 4);
        ASSERT_EQ("1,1,0,0,0", to_string(buff));

        buff.assign(5, 1);
        p->evaluate_or(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("1,1,1,1,1", to_string(buff));

        p->evaluate_or(c.get(), buff.data(), 2, 4);
        ASSERT_EQ("1,1,1,1,1", to_string(buff));
    }
}

// NOLINTNEXTLINE
TEST(ColumnPredicateTest, test_le) {
    {
        std::unique_ptr<ColumnPredicate> p(new_column_le_predicate(get_type_info(TYPE_INT), 0, "3"));
        auto c = ChunkFactory::column_from_field_type(TYPE_INT, true);
        c->append_datum(Datum(1));
        c->append_datum(Datum(2));
        c->append_datum(Datum(3));
        (void)c->append_nulls(1);
        c->append_datum(Datum(4));

        ASSERT_EQ(PredicateType::kLE, p->type());
        ASSERT_TRUE(p->can_vectorized());

        // ---------------------------------------------
        // evaluate()
        // ---------------------------------------------
        std::vector<uint8_t> buff(5);
        p->evaluate(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("1,1,1,0,0", to_string(buff));

        p->evaluate(c.get(), buff.data(), 1, 3);
        ASSERT_EQ("1,1,1,0,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_and()
        // ---------------------------------------------
        buff.assign(5, 1);
        p->evaluate_and(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("1,1,1,0,0", to_string(buff));

        p->evaluate_and(c.get(), buff.data(), 1, 3);
        ASSERT_EQ("1,1,1,0,0", to_string(buff));

        buff.assign(5, 0);
        p->evaluate_and(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,0,0,0", to_string(buff));

        buff[3] = 1;
        p->evaluate_and(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,0,0,0", to_string(buff));

        p->evaluate_and(c.get(), buff.data(), 2, 4);
        ASSERT_EQ("0,0,0,0,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_or()
        // ---------------------------------------------
        buff.assign(5, 0);
        p->evaluate_or(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("1,1,1,0,0", to_string(buff));

        p->evaluate_or(c.get(), buff.data(), 2, 4);
        ASSERT_EQ("1,1,1,0,0", to_string(buff));

        buff.assign(5, 1);
        p->evaluate_or(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("1,1,1,1,1", to_string(buff));

        p->evaluate_or(c.get(), buff.data(), 2, 4);
        ASSERT_EQ("1,1,1,1,1", to_string(buff));
    }
    {
        std::unique_ptr<ColumnPredicate> p(new_column_le_predicate(get_type_info(TYPE_CHAR), 0, "xyz"));
        auto c = ChunkFactory::column_from_field_type(TYPE_CHAR, true);
        c->append_datum(Datum("abc"));
        c->append_datum(Datum("def"));
        c->append_datum(Datum("xyz"));
        (void)c->append_nulls(1);
        c->append_datum(Datum("yyy"));

        ASSERT_EQ(PredicateType::kLE, p->type());
        ASSERT_FALSE(p->can_vectorized());

        // ---------------------------------------------
        // evaluate()
        // ---------------------------------------------
        std::vector<uint8_t> buff(5);
        p->evaluate(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("1,1,1,0,0", to_string(buff));

        p->evaluate(c.get(), buff.data(), 1, 3);
        ASSERT_EQ("1,1,1,0,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_and()
        // ---------------------------------------------
        buff.assign(5, 1);
        p->evaluate_and(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("1,1,1,0,0", to_string(buff));

        p->evaluate_and(c.get(), buff.data(), 1, 3);
        ASSERT_EQ("1,1,1,0,0", to_string(buff));

        buff.assign(5, 0);
        p->evaluate_and(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,0,0,0", to_string(buff));

        buff[3] = 1;
        p->evaluate_and(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,0,0,0", to_string(buff));

        p->evaluate_and(c.get(), buff.data(), 2, 4);
        ASSERT_EQ("0,0,0,0,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_or()
        // ---------------------------------------------
        buff.assign(5, 0);
        p->evaluate_or(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("1,1,1,0,0", to_string(buff));

        p->evaluate_or(c.get(), buff.data(), 2, 4);
        ASSERT_EQ("1,1,1,0,0", to_string(buff));

        buff.assign(5, 1);
        p->evaluate_or(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("1,1,1,1,1", to_string(buff));

        p->evaluate_or(c.get(), buff.data(), 2, 4);
        ASSERT_EQ("1,1,1,1,1", to_string(buff));
    }
}

// NOLINTNEXTLINE
TEST(ColumnPredicateTest, test_in) {
    {
        std::unique_ptr<ColumnPredicate> p(new_column_in_predicate(get_type_info(TYPE_INT), 0, {"3", "4"}));
        auto c = ChunkFactory::column_from_field_type(TYPE_INT, true);
        c->append_datum(Datum(1));
        c->append_datum(Datum(2));
        c->append_datum(Datum(3));
        (void)c->append_nulls(1);
        c->append_datum(Datum(4));

        ASSERT_EQ(PredicateType::kInList, p->type());
        ASSERT_FALSE(p->can_vectorized());

        // ---------------------------------------------
        // evaluate()
        // ---------------------------------------------
        std::vector<uint8_t> buff(5);
        p->evaluate(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,1,0,1", to_string(buff));

        p->evaluate(c.get(), buff.data(), 1, 3);
        ASSERT_EQ("0,0,1,0,1", to_string(buff));

        // ---------------------------------------------
        // evaluate_and()
        // ---------------------------------------------
        buff.assign(5, 1);
        p->evaluate_and(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,1,0,1", to_string(buff));

        p->evaluate_and(c.get(), buff.data(), 1, 3);
        ASSERT_EQ("0,0,1,0,1", to_string(buff));

        buff.assign(5, 0);
        p->evaluate_and(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,0,0,0", to_string(buff));

        buff[3] = 1;
        p->evaluate_and(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,0,0,0", to_string(buff));

        p->evaluate_and(c.get(), buff.data(), 2, 4);
        ASSERT_EQ("0,0,0,0,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_or()
        // ---------------------------------------------
        buff.assign(5, 0);
        p->evaluate_or(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,1,0,1", to_string(buff));

        p->evaluate_or(c.get(), buff.data(), 2, 4);
        ASSERT_EQ("0,0,1,0,1", to_string(buff));

        buff.assign(5, 1);
        p->evaluate_or(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("1,1,1,1,1", to_string(buff));

        p->evaluate_or(c.get(), buff.data(), 2, 4);
        ASSERT_EQ("1,1,1,1,1", to_string(buff));
    }
    {
        std::unique_ptr<ColumnPredicate> p(new_column_in_predicate(get_type_info(TYPE_CHAR), 0, {"xyz", "yyy"}));
        auto c = ChunkFactory::column_from_field_type(TYPE_CHAR, true);
        c->append_datum(Datum("abc"));
        c->append_datum(Datum("def"));
        c->append_datum(Datum("xyz"));
        (void)c->append_nulls(1);
        c->append_datum(Datum("yyy"));

        ASSERT_EQ(PredicateType::kInList, p->type());
        ASSERT_FALSE(p->can_vectorized());

        // ---------------------------------------------
        // evaluate()
        // ---------------------------------------------
        std::vector<uint8_t> buff(5);
        p->evaluate(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,1,0,1", to_string(buff));

        p->evaluate(c.get(), buff.data(), 1, 3);
        ASSERT_EQ("0,0,1,0,1", to_string(buff));

        // ---------------------------------------------
        // evaluate_and()
        // ---------------------------------------------
        buff.assign(5, 1);
        p->evaluate_and(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,1,0,1", to_string(buff));

        p->evaluate_and(c.get(), buff.data(), 1, 3);
        ASSERT_EQ("0,0,1,0,1", to_string(buff));

        buff.assign(5, 0);
        p->evaluate_and(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,0,0,0", to_string(buff));

        buff[3] = 1;
        p->evaluate_and(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,0,0,0", to_string(buff));

        p->evaluate_and(c.get(), buff.data(), 2, 4);
        ASSERT_EQ("0,0,0,0,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_or()
        // ---------------------------------------------
        buff.assign(5, 0);
        p->evaluate_or(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,1,0,1", to_string(buff));

        p->evaluate_or(c.get(), buff.data(), 2, 4);
        ASSERT_EQ("0,0,1,0,1", to_string(buff));

        buff.assign(5, 1);
        p->evaluate_or(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("1,1,1,1,1", to_string(buff));

        p->evaluate_or(c.get(), buff.data(), 2, 4);
        ASSERT_EQ("1,1,1,1,1", to_string(buff));
    }
}

TEST(ColumnPredicateTest, test_in_bitset) {
    Bitset<TYPE_INT> bitset;
    bitset.set_min_max(10, 100);
    bitset.init();
    for (int i = 10; i < 100; i += 2) {
        bitset.insert(i);
    }
    std::unique_ptr<ColumnPredicate> bitset_pred(new_bitset_in_predicate(get_type_info(TYPE_INT), 0, bitset));

    ASSERT_EQ(PredicateType::kInList, bitset_pred->type());
    ASSERT_TRUE(bitset_pred->can_vectorized());

    auto nullable_col = ChunkFactory::column_from_field_type(TYPE_INT, true);
    nullable_col->append_datum(Datum(1));   // 0
    nullable_col->append_datum(Datum(12));  // 1
    nullable_col->append_datum(Datum(13));  // 0
    nullable_col->append_datum(Datum(14));  // 1
    nullable_col->append_datum(Datum(105)); // 0
    (void)nullable_col->append_nulls(1);    // 0
    (void)nullable_col->append_nulls(1);    // 0

    auto col = ChunkFactory::column_from_field_type(TYPE_INT, true);
    col->append_datum(Datum(1));   // 0
    col->append_datum(Datum(12));  // 1
    col->append_datum(Datum(13));  // 0
    col->append_datum(Datum(14));  // 1
    col->append_datum(Datum(105)); // 0

    std::vector<uint8_t> buff(7);

    // ---------------------------------------------
    // evaluate()
    // ---------------------------------------------
    bitset_pred->evaluate(nullable_col.get(), buff.data(), 0, 7);
    ASSERT_EQ("0,1,0,1,0,0,0", to_string(buff));

    bitset_pred->evaluate(nullable_col.get(), buff.data(), 1, 6);
    ASSERT_EQ("0,1,0,1,0,0,0", to_string(buff));

    bitset_pred->evaluate(col.get(), buff.data(), 0, 5);
    ASSERT_EQ("0,1,0,1,0,0,0", to_string(buff));

    bitset_pred->evaluate(nullable_col.get(), buff.data(), 1, 4);
    ASSERT_EQ("0,1,0,1,0,0,0", to_string(buff));

    // ---------------------------------------------
    // evaluate_and()
    // ---------------------------------------------
    buff.assign(7, 1);

    bitset_pred->evaluate_and(nullable_col.get(), buff.data(), 0, 7);
    ASSERT_EQ("0,1,0,1,0,0,0", to_string(buff));

    bitset_pred->evaluate_and(nullable_col.get(), buff.data(), 1, 6);
    ASSERT_EQ("0,1,0,1,0,0,0", to_string(buff));

    bitset_pred->evaluate_and(col.get(), buff.data(), 0, 5);
    ASSERT_EQ("0,1,0,1,0,0,0", to_string(buff));

    bitset_pred->evaluate_and(nullable_col.get(), buff.data(), 1, 4);
    ASSERT_EQ("0,1,0,1,0,0,0", to_string(buff));

    buff.assign(7, 0);
    bitset_pred->evaluate_and(nullable_col.get(), buff.data(), 0, 7);
    ASSERT_EQ("0,0,0,0,0,0,0", to_string(buff));

    buff[1] = 1;
    bitset_pred->evaluate_and(nullable_col.get(), buff.data(), 0, 7);
    ASSERT_EQ("0,1,0,0,0,0,0", to_string(buff));

    // ---------------------------------------------
    // evaluate_or()
    // ---------------------------------------------
    buff.assign(7, 0);

    bitset_pred->evaluate_or(nullable_col.get(), buff.data(), 0, 7);
    ASSERT_EQ("0,1,0,1,0,0,0", to_string(buff));

    bitset_pred->evaluate_or(nullable_col.get(), buff.data(), 1, 6);
    ASSERT_EQ("0,1,0,1,0,0,0", to_string(buff));

    bitset_pred->evaluate_or(col.get(), buff.data(), 0, 5);
    ASSERT_EQ("0,1,0,1,0,0,0", to_string(buff));

    bitset_pred->evaluate_or(nullable_col.get(), buff.data(), 1, 4);
    ASSERT_EQ("0,1,0,1,0,0,0", to_string(buff));

    buff.assign(7, 1);
    bitset_pred->evaluate_or(nullable_col.get(), buff.data(), 0, 7);
    ASSERT_EQ("1,1,1,1,1,1,1", to_string(buff));

    // ---------------------------------------------
    // evaluate_branchless()
    // ---------------------------------------------

    {
        std::vector<uint16_t> sel{0, 1, 2, 3, 4, 5, 6};
        auto status_sel_size = bitset_pred->evaluate_branchless(nullable_col.get(), sel.data(), 7);
        ASSERT_TRUE(status_sel_size.ok());
        ASSERT_EQ(2, status_sel_size.value());
        sel.resize(2);
        ASSERT_EQ("1,3", to_string(sel));
    }
    {
        std::vector<uint16_t> sel{0, 2, 3, 5, 6};
        auto status_sel_size = bitset_pred->evaluate_branchless(nullable_col.get(), sel.data(), 5);
        ASSERT_TRUE(status_sel_size.ok());
        ASSERT_EQ(1, status_sel_size.value());
        sel.resize(1);
        ASSERT_EQ("3", to_string(sel));
    }
    {
        std::vector<uint16_t> sel{0, 1, 2, 3, 4};
        auto status_sel_size = bitset_pred->evaluate_branchless(col.get(), sel.data(), 5);
        ASSERT_TRUE(status_sel_size.ok());
        ASSERT_EQ(2, status_sel_size.value());
        sel.resize(2);
        ASSERT_EQ("1,3", to_string(sel));
    }
    {
        std::vector<uint16_t> sel{0, 2, 3, 4};
        auto status_sel_size = bitset_pred->evaluate_branchless(col.get(), sel.data(), 4);
        ASSERT_TRUE(status_sel_size.ok());
        ASSERT_EQ(1, status_sel_size.value());
        sel.resize(1);
        ASSERT_EQ("3", to_string(sel));
    }
}

// NOLINTNEXTLINE
TEST(ColumnPredicateTest, test_dict_in) {
    {
        std::unique_ptr<ColumnPredicate> p(
                new_dictionary_code_in_predicate(get_type_info(TYPE_INT), 0, {3, 4, 6, 8, 10}, 200));
        auto c = ChunkFactory::column_from_field_type(TYPE_INT, true);
        c->append_datum(Datum(1));
        c->append_datum(Datum(2));
        c->append_datum(Datum(3));
        (void)c->append_nulls(1);
        c->append_datum(Datum(4));
        c->append_datum(Datum(5));
        c->append_datum(Datum(3));
        c->append_datum(Datum(4));

        ASSERT_EQ(PredicateType::kInList, p->type());
        ASSERT_FALSE(p->can_vectorized());

        // ---------------------------------------------
        // evaluate()
        // ---------------------------------------------
        std::vector<uint8_t> buff(8);
        p->evaluate(c.get(), buff.data(), 0, 8);
        ASSERT_EQ("0,0,1,0,1,0,1,1", to_string(buff));

        buff.assign(8, 0);
        p->evaluate(c.get(), buff.data(), 1, 3);
        ASSERT_EQ("0,0,1,0,0,0,0,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_and()
        // ---------------------------------------------
        buff.assign(8, 1);
        p->evaluate_and(c.get(), buff.data(), 0, 8);
        ASSERT_EQ("0,0,1,0,1,0,1,1", to_string(buff));

        p->evaluate_and(c.get(), buff.data(), 1, 3);
        ASSERT_EQ("0,0,1,0,1,0,1,1", to_string(buff));

        buff.assign(8, 0);
        p->evaluate_and(c.get(), buff.data(), 0, 8);
        ASSERT_EQ("0,0,0,0,0,0,0,0", to_string(buff));

        buff[3] = 1;
        p->evaluate_and(c.get(), buff.data(), 0, 8);
        ASSERT_EQ("0,0,0,0,0,0,0,0", to_string(buff));

        buff[2] = 1;
        p->evaluate_and(c.get(), buff.data(), 2, 4);
        ASSERT_EQ("0,0,1,0,0,0,0,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_or()
        // ---------------------------------------------
        buff.assign(8, 0);
        p->evaluate_or(c.get(), buff.data(), 0, 8);
        ASSERT_EQ("0,0,1,0,1,0,1,1", to_string(buff));

        p->evaluate_or(c.get(), buff.data(), 2, 4);
        ASSERT_EQ("0,0,1,0,1,0,1,1", to_string(buff));

        buff.assign(8, 1);
        p->evaluate_or(c.get(), buff.data(), 0, 8);
        ASSERT_EQ("1,1,1,1,1,1,1,1", to_string(buff));

        buff[0] = 0;
        p->evaluate_or(c.get(), buff.data(), 2, 4);
        ASSERT_EQ("0,1,1,1,1,1,1,1", to_string(buff));
    }
}

// NOLINTNEXTLINE
TEST(ColumnPredicateTest, test_no_in) {
    {
        std::unique_ptr<ColumnPredicate> p(new_column_not_in_predicate(get_type_info(TYPE_INT), 0, {"3", "4"}));
        auto c = ChunkFactory::column_from_field_type(TYPE_INT, true);
        c->append_datum(Datum(1));
        c->append_datum(Datum(2));
        c->append_datum(Datum(3));
        (void)c->append_nulls(1);
        c->append_datum(Datum(4));

        ASSERT_EQ(PredicateType::kNotInList, p->type());
        ASSERT_FALSE(p->can_vectorized());

        // ---------------------------------------------
        // evaluate()
        // ---------------------------------------------
        std::vector<uint8_t> buff(5);
        p->evaluate(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("1,1,0,0,0", to_string(buff));

        p->evaluate(c.get(), buff.data(), 1, 3);
        ASSERT_EQ("1,1,0,0,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_and()
        // ---------------------------------------------
        buff.assign(5, 1);
        p->evaluate_and(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("1,1,0,0,0", to_string(buff));

        p->evaluate_and(c.get(), buff.data(), 1, 3);
        ASSERT_EQ("1,1,0,0,0", to_string(buff));

        buff.assign(5, 0);
        p->evaluate_and(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,0,0,0", to_string(buff));

        buff[3] = 1;
        p->evaluate_and(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,0,0,0", to_string(buff));

        p->evaluate_and(c.get(), buff.data(), 2, 4);
        ASSERT_EQ("0,0,0,0,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_or()
        // ---------------------------------------------
        buff.assign(5, 0);
        p->evaluate_or(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("1,1,0,0,0", to_string(buff));

        p->evaluate_or(c.get(), buff.data(), 2, 4);
        ASSERT_EQ("1,1,0,0,0", to_string(buff));

        buff.assign(5, 1);
        p->evaluate_or(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("1,1,1,1,1", to_string(buff));

        p->evaluate_or(c.get(), buff.data(), 2, 4);
        ASSERT_EQ("1,1,1,1,1", to_string(buff));
    }
    {
        std::unique_ptr<ColumnPredicate> p(new_column_not_in_predicate(get_type_info(TYPE_CHAR), 0, {"xyz", "yyy"}));
        auto c = ChunkFactory::column_from_field_type(TYPE_CHAR, true);
        c->append_datum(Datum("abc"));
        c->append_datum(Datum("def"));
        c->append_datum(Datum("xyz"));
        (void)c->append_nulls(1);
        c->append_datum(Datum("yyy"));

        ASSERT_EQ(PredicateType::kNotInList, p->type());
        ASSERT_FALSE(p->can_vectorized());

        // ---------------------------------------------
        // evaluate()
        // ---------------------------------------------
        std::vector<uint8_t> buff(5);
        p->evaluate(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("1,1,0,0,0", to_string(buff));

        p->evaluate(c.get(), buff.data(), 1, 3);
        ASSERT_EQ("1,1,0,0,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_and()
        // ---------------------------------------------
        buff.assign(5, 1);
        p->evaluate_and(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("1,1,0,0,0", to_string(buff));

        p->evaluate_and(c.get(), buff.data(), 1, 3);
        ASSERT_EQ("1,1,0,0,0", to_string(buff));

        buff.assign(5, 0);
        p->evaluate_and(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,0,0,0", to_string(buff));

        buff[3] = 1;
        p->evaluate_and(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,0,0,0", to_string(buff));

        p->evaluate_and(c.get(), buff.data(), 2, 4);
        ASSERT_EQ("0,0,0,0,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_or()
        // ---------------------------------------------
        buff.assign(5, 0);
        p->evaluate_or(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("1,1,0,0,0", to_string(buff));

        p->evaluate_or(c.get(), buff.data(), 2, 4);
        ASSERT_EQ("1,1,0,0,0", to_string(buff));

        buff.assign(5, 1);
        p->evaluate_or(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("1,1,1,1,1", to_string(buff));

        p->evaluate_or(c.get(), buff.data(), 2, 4);
        ASSERT_EQ("1,1,1,1,1", to_string(buff));
    }
}

// NOLINTNEXTLINE
TEST(ColumnPredicateTest, test_is_null) {
    {
        std::unique_ptr<ColumnPredicate> p(new_column_null_predicate(get_type_info(TYPE_INT), 0, true));
        auto c = ChunkFactory::column_from_field_type(TYPE_INT, true);
        c->append_datum(Datum(1));
        c->append_datum(Datum(2));
        c->append_datum(Datum(3));
        (void)c->append_nulls(1);
        c->append_datum(Datum(4));

        // ---------------------------------------------
        // evaluate()
        // ---------------------------------------------
        std::vector<uint8_t> buff(5);
        p->evaluate(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,0,1,0", to_string(buff));

        p->evaluate(c.get(), buff.data(), 1, 3);
        ASSERT_EQ("0,0,0,1,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_and()
        // ---------------------------------------------
        buff.assign(5, 1);
        p->evaluate_and(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,0,1,0", to_string(buff));

        p->evaluate_and(c.get(), buff.data(), 1, 3);
        ASSERT_EQ("0,0,0,1,0", to_string(buff));

        buff.assign(5, 0);
        p->evaluate_and(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,0,0,0", to_string(buff));

        buff[3] = 1;
        p->evaluate_and(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,0,1,0", to_string(buff));

        p->evaluate_and(c.get(), buff.data(), 2, 4);
        ASSERT_EQ("0,0,0,1,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_or()
        // ---------------------------------------------
        buff.assign(5, 0);
        p->evaluate_or(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,0,1,0", to_string(buff));

        p->evaluate_or(c.get(), buff.data(), 2, 4);
        ASSERT_EQ("0,0,0,1,0", to_string(buff));

        buff.assign(5, 1);
        p->evaluate_or(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("1,1,1,1,1", to_string(buff));

        p->evaluate_or(c.get(), buff.data(), 2, 4);
        ASSERT_EQ("1,1,1,1,1", to_string(buff));
    }
}

// NOLINTNEXTLINE
TEST(ColumnPredicateTest, test_not_null) {
    {
        std::unique_ptr<ColumnPredicate> p(new_column_null_predicate(get_type_info(TYPE_INT), 0, false));
        auto c = ChunkFactory::column_from_field_type(TYPE_INT, true);
        c->append_datum(Datum(1));
        c->append_datum(Datum(2));
        c->append_datum(Datum(3));
        (void)c->append_nulls(1);
        c->append_datum(Datum(4));

        // ---------------------------------------------
        // evaluate()
        // ---------------------------------------------
        std::vector<uint8_t> buff(5);
        p->evaluate(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("1,1,1,0,1", to_string(buff));

        p->evaluate(c.get(), buff.data(), 1, 3);
        ASSERT_EQ("1,1,1,0,1", to_string(buff));

        // ---------------------------------------------
        // evaluate_and()
        // ---------------------------------------------
        buff.assign(5, 1);
        p->evaluate_and(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("1,1,1,0,1", to_string(buff));

        p->evaluate_and(c.get(), buff.data(), 1, 3);
        ASSERT_EQ("1,1,1,0,1", to_string(buff));

        buff.assign(5, 0);
        p->evaluate_and(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,0,0,0", to_string(buff));

        buff[2] = 1;
        p->evaluate_and(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("0,0,1,0,0", to_string(buff));

        p->evaluate_and(c.get(), buff.data(), 2, 4);
        ASSERT_EQ("0,0,1,0,0", to_string(buff));

        // ---------------------------------------------
        // evaluate_or()
        // ---------------------------------------------
        buff.assign(5, 0);
        p->evaluate_or(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("1,1,1,0,1", to_string(buff));

        p->evaluate_or(c.get(), buff.data(), 2, 4);
        ASSERT_EQ("1,1,1,0,1", to_string(buff));

        buff.assign(5, 1);
        p->evaluate_or(c.get(), buff.data(), 0, 5);
        ASSERT_EQ("1,1,1,1,1", to_string(buff));

        p->evaluate_or(c.get(), buff.data(), 2, 4);
        ASSERT_EQ("1,1,1,1,1", to_string(buff));
    }
}

#define ZMF(min, max) zone_map_filter(ZoneMapDetail(min, max))

// NOLINTNEXTLINE
TEST(ColumnPredicateTest, zone_map_filter) {
    std::unique_ptr<ColumnPredicate> eq_100(new_column_eq_predicate(get_type_info(TYPE_INT), 0, "100"));
    std::unique_ptr<ColumnPredicate> ne_100(new_column_ne_predicate(get_type_info(TYPE_INT), 0, "100"));
    std::unique_ptr<ColumnPredicate> gt_100(new_column_gt_predicate(get_type_info(TYPE_INT), 0, "100"));
    std::unique_ptr<ColumnPredicate> ge_100(new_column_ge_predicate(get_type_info(TYPE_INT), 0, "100"));
    std::unique_ptr<ColumnPredicate> lt_100(new_column_lt_predicate(get_type_info(TYPE_INT), 0, "100"));
    std::unique_ptr<ColumnPredicate> le_100(new_column_le_predicate(get_type_info(TYPE_INT), 0, "100"));
    std::unique_ptr<ColumnPredicate> is_null(new_column_null_predicate(get_type_info(TYPE_INT), 0, true));
    std::unique_ptr<ColumnPredicate> not_null(new_column_null_predicate(get_type_info(TYPE_INT), 0, false));
    std::unique_ptr<ColumnPredicate> in_90_100(new_column_in_predicate(get_type_info(TYPE_INT), 0, {"90", "100"}));
    std::unique_ptr<ColumnPredicate> not_in_90_100(
            new_column_not_in_predicate(get_type_info(TYPE_INT), 0, {"90", "100"}));

    EXPECT_TRUE(eq_100->ZMF(Datum(90), Datum(100)));
    EXPECT_TRUE(eq_100->ZMF(Datum(100), Datum(100)));
    EXPECT_FALSE(eq_100->ZMF(Datum(101), Datum(200)));
    EXPECT_TRUE(eq_100->ZMF(Datum(), Datum(200)));
    EXPECT_FALSE(eq_100->ZMF(Datum(), Datum()));

    EXPECT_TRUE(ne_100->ZMF(Datum(90), Datum(99)));
    EXPECT_TRUE(ne_100->ZMF(Datum(90), Datum(200)));
    EXPECT_TRUE(ne_100->ZMF(Datum(), Datum()));
    EXPECT_TRUE(ne_100->ZMF(Datum(), Datum(99)));

    EXPECT_TRUE(gt_100->ZMF(Datum(90), Datum(101)));
    EXPECT_TRUE(gt_100->ZMF(Datum(), Datum(101)));
    EXPECT_FALSE(gt_100->ZMF(Datum(90), Datum(100)));
    EXPECT_FALSE(gt_100->ZMF(Datum(90), Datum(99)));
    EXPECT_FALSE(gt_100->ZMF(Datum(), Datum()));

    EXPECT_TRUE(ge_100->ZMF(Datum(90), Datum(101)));
    EXPECT_TRUE(ge_100->ZMF(Datum(), Datum(101)));
    EXPECT_TRUE(ge_100->ZMF(Datum(90), Datum(100)));
    EXPECT_FALSE(ge_100->ZMF(Datum(90), Datum(99)));
    EXPECT_FALSE(ge_100->ZMF(Datum(), Datum()));

    EXPECT_TRUE(lt_100->ZMF(Datum(), Datum(101)));
    EXPECT_TRUE(lt_100->ZMF(Datum(99), Datum(200)));
    EXPECT_FALSE(lt_100->ZMF(Datum(100), Datum(200)));
    EXPECT_FALSE(lt_100->ZMF(Datum(), Datum()));

    EXPECT_TRUE(le_100->ZMF(Datum(), Datum(101)));
    EXPECT_TRUE(le_100->ZMF(Datum(100), Datum(200)));
    EXPECT_FALSE(le_100->ZMF(Datum(101), Datum(200)));
    EXPECT_FALSE(le_100->ZMF(Datum(), Datum()));

    EXPECT_TRUE(is_null->ZMF(Datum(), Datum()));
    EXPECT_TRUE(is_null->ZMF(Datum(), Datum(100)));
    EXPECT_FALSE(is_null->ZMF(Datum(100), Datum(200)));

    EXPECT_TRUE(not_null->ZMF(Datum(), Datum(100)));
    EXPECT_TRUE(not_null->ZMF(Datum(100), Datum(200)));
    EXPECT_FALSE(not_null->ZMF(Datum(), Datum()));

    EXPECT_TRUE(in_90_100->ZMF(Datum(), Datum(100)));
    EXPECT_TRUE(in_90_100->ZMF(Datum(100), Datum(110)));
    EXPECT_TRUE(in_90_100->ZMF(Datum(90), Datum(99)));
    EXPECT_FALSE(in_90_100->ZMF(Datum(80), Datum(89)));
    EXPECT_FALSE(in_90_100->ZMF(Datum(101), Datum(110)));

    EXPECT_TRUE(not_in_90_100->ZMF(Datum(), Datum(100)));
    EXPECT_TRUE(not_in_90_100->ZMF(Datum(100), Datum(110)));
    EXPECT_TRUE(not_in_90_100->ZMF(Datum(90), Datum(99)));
    EXPECT_TRUE(not_in_90_100->ZMF(Datum(80), Datum(89)));
    EXPECT_TRUE(not_in_90_100->ZMF(Datum(101), Datum(110)));
}

// NOLINTNEXTLINE
TEST(ColumnPredicateTest, zone_map_filter_char) {
    std::unique_ptr<ColumnPredicate> eq_xx(new_column_eq_predicate(get_type_info(TYPE_CHAR), 0, "xx\0\0\0"));
    std::unique_ptr<ColumnPredicate> ne_xx(new_column_ne_predicate(get_type_info(TYPE_CHAR), 0, "xx\0\0\0"));
    std::unique_ptr<ColumnPredicate> gt_xx(new_column_gt_predicate(get_type_info(TYPE_CHAR), 0, "xx\0\0\0"));
    std::unique_ptr<ColumnPredicate> ge_xx(new_column_ge_predicate(get_type_info(TYPE_CHAR), 0, "xx\0\0\0"));
    std::unique_ptr<ColumnPredicate> lt_xx(new_column_lt_predicate(get_type_info(TYPE_CHAR), 0, "xx\0\0\0"));
    std::unique_ptr<ColumnPredicate> le_xx(new_column_le_predicate(get_type_info(TYPE_CHAR), 0, "xx\0\0\0"));
    std::unique_ptr<ColumnPredicate> is_null(new_column_null_predicate(get_type_info(TYPE_CHAR), 0, true));
    std::unique_ptr<ColumnPredicate> not_null(new_column_null_predicate(get_type_info(TYPE_CHAR), 0, false));
    std::unique_ptr<ColumnPredicate> in_xx_yy(
            new_column_in_predicate(get_type_info(TYPE_CHAR), 0, {"xx\0\0", "yy\0\0"}));
    std::unique_ptr<ColumnPredicate> not_in_xx_yy(
            new_column_not_in_predicate(get_type_info(TYPE_CHAR), 0, {"xx\0\0", "yy\0\0"}));

    EXPECT_TRUE(eq_xx->ZMF(Datum("tt"), Datum("xx")));
    EXPECT_TRUE(eq_xx->ZMF(Datum("xx"), Datum("xx")));
    EXPECT_FALSE(eq_xx->ZMF(Datum("xy"), Datum("yy")));
    EXPECT_TRUE(eq_xx->ZMF(Datum(), Datum("yy")));
    EXPECT_FALSE(eq_xx->ZMF(Datum(), Datum()));

    EXPECT_TRUE(ne_xx->ZMF(Datum("tt"), Datum("xa")));
    EXPECT_TRUE(ne_xx->ZMF(Datum("tt"), Datum("yy")));
    EXPECT_TRUE(ne_xx->ZMF(Datum(), Datum()));
    EXPECT_TRUE(ne_xx->ZMF(Datum(), Datum("xa")));

    EXPECT_TRUE(gt_xx->ZMF(Datum("tt"), Datum("xy")));
    EXPECT_TRUE(gt_xx->ZMF(Datum(), Datum("xy")));
    EXPECT_FALSE(gt_xx->ZMF(Datum("tt"), Datum("xx")));
    EXPECT_FALSE(gt_xx->ZMF(Datum("tt"), Datum("xw")));
    EXPECT_FALSE(gt_xx->ZMF(Datum(), Datum()));

    EXPECT_TRUE(ge_xx->ZMF(Datum("tt"), Datum("xy")));
    EXPECT_TRUE(ge_xx->ZMF(Datum(), Datum("xy")));
    EXPECT_TRUE(ge_xx->ZMF(Datum("tt"), Datum("xx")));
    EXPECT_FALSE(ge_xx->ZMF(Datum("tt"), Datum("xw")));
    EXPECT_FALSE(ge_xx->ZMF(Datum(), Datum()));

    EXPECT_TRUE(lt_xx->ZMF(Datum(), Datum("xy")));
    EXPECT_TRUE(lt_xx->ZMF(Datum("xw"), Datum("yy")));
    EXPECT_FALSE(lt_xx->ZMF(Datum("xx"), Datum("yy")));
    EXPECT_FALSE(lt_xx->ZMF(Datum(), Datum()));

    EXPECT_TRUE(le_xx->ZMF(Datum(), Datum("xy")));
    EXPECT_TRUE(le_xx->ZMF(Datum("xx"), Datum("yy")));
    EXPECT_FALSE(le_xx->ZMF(Datum("xy"), Datum("yy")));
    EXPECT_FALSE(le_xx->ZMF(Datum(), Datum()));

    EXPECT_TRUE(is_null->ZMF(Datum(), Datum()));
    EXPECT_TRUE(is_null->ZMF(Datum(), Datum("xx")));
    EXPECT_FALSE(is_null->ZMF(Datum("xx"), Datum("yy")));

    EXPECT_TRUE(not_null->ZMF(Datum(), Datum("xx")));
    EXPECT_TRUE(not_null->ZMF(Datum("xx"), Datum("yy")));
    EXPECT_FALSE(not_null->ZMF(Datum(), Datum()));

    EXPECT_TRUE(in_xx_yy->ZMF(Datum(), Datum("xx")));
    EXPECT_TRUE(in_xx_yy->ZMF(Datum("yy"), Datum("yy\0")));
    EXPECT_TRUE(in_xx_yy->ZMF(Datum("tt"), Datum("xx")));
    EXPECT_FALSE(in_xx_yy->ZMF(Datum("ab"), Datum("tt")));
    EXPECT_FALSE(in_xx_yy->ZMF(Datum("yz"), Datum("zz")));

    EXPECT_TRUE(not_in_xx_yy->ZMF(Datum(), Datum("xx")));
    EXPECT_TRUE(not_in_xx_yy->ZMF(Datum("xx"), Datum("yy")));
    EXPECT_TRUE(not_in_xx_yy->ZMF(Datum("tt"), Datum("x")));
    EXPECT_TRUE(not_in_xx_yy->ZMF(Datum("ab"), Datum("cd")));
    EXPECT_TRUE(not_in_xx_yy->ZMF(Datum("xy"), Datum("zz")));
}

// NOLINTNEXTLINE
TEST(ColumnPredicateTest, zone_map_filter_varchar) {
    std::unique_ptr<ColumnPredicate> eq_xx(new_column_eq_predicate(get_type_info(TYPE_VARCHAR), 0, "xx"));
    std::unique_ptr<ColumnPredicate> ne_xx(new_column_ne_predicate(get_type_info(TYPE_VARCHAR), 0, "xx"));
    std::unique_ptr<ColumnPredicate> gt_xx(new_column_gt_predicate(get_type_info(TYPE_VARCHAR), 0, "xx"));
    std::unique_ptr<ColumnPredicate> ge_xx(new_column_ge_predicate(get_type_info(TYPE_VARCHAR), 0, "xx"));
    std::unique_ptr<ColumnPredicate> lt_xx(new_column_lt_predicate(get_type_info(TYPE_VARCHAR), 0, "xx"));
    std::unique_ptr<ColumnPredicate> le_xx(new_column_le_predicate(get_type_info(TYPE_VARCHAR), 0, "xx"));
    std::unique_ptr<ColumnPredicate> is_null(new_column_null_predicate(get_type_info(TYPE_VARCHAR), 0, true));
    std::unique_ptr<ColumnPredicate> not_null(new_column_null_predicate(get_type_info(TYPE_VARCHAR), 0, false));
    std::unique_ptr<ColumnPredicate> in_xx_yy(new_column_in_predicate(get_type_info(TYPE_VARCHAR), 0, {"xx", "yy"}));
    std::unique_ptr<ColumnPredicate> not_in_xx_yy(
            new_column_not_in_predicate(get_type_info(TYPE_VARCHAR), 0, {"xx", "yy"}));

    EXPECT_TRUE(eq_xx->ZMF(Datum("tt"), Datum("xx")));
    EXPECT_TRUE(eq_xx->ZMF(Datum("xx"), Datum("xx")));
    EXPECT_FALSE(eq_xx->ZMF(Datum("xy"), Datum("yy")));
    EXPECT_TRUE(eq_xx->ZMF(Datum(), Datum("yy")));
    EXPECT_FALSE(eq_xx->ZMF(Datum(), Datum()));

    EXPECT_TRUE(ne_xx->ZMF(Datum("tt"), Datum("xa")));
    EXPECT_TRUE(ne_xx->ZMF(Datum("tt"), Datum("yy")));
    EXPECT_TRUE(ne_xx->ZMF(Datum(), Datum()));
    EXPECT_TRUE(ne_xx->ZMF(Datum(), Datum("xa")));

    EXPECT_TRUE(gt_xx->ZMF(Datum("tt"), Datum("xy")));
    EXPECT_TRUE(gt_xx->ZMF(Datum(), Datum("xy")));
    EXPECT_FALSE(gt_xx->ZMF(Datum("tt"), Datum("xx")));
    EXPECT_FALSE(gt_xx->ZMF(Datum("tt"), Datum("xw")));
    EXPECT_FALSE(gt_xx->ZMF(Datum(), Datum()));

    EXPECT_TRUE(ge_xx->ZMF(Datum("tt"), Datum("xy")));
    EXPECT_TRUE(ge_xx->ZMF(Datum(), Datum("xy")));
    EXPECT_TRUE(ge_xx->ZMF(Datum("tt"), Datum("xx")));
    EXPECT_FALSE(ge_xx->ZMF(Datum("tt"), Datum("xw")));
    EXPECT_FALSE(ge_xx->ZMF(Datum(), Datum()));

    EXPECT_TRUE(lt_xx->ZMF(Datum(), Datum("xy")));
    EXPECT_TRUE(lt_xx->ZMF(Datum("xw"), Datum("yy")));
    EXPECT_FALSE(lt_xx->ZMF(Datum("xx"), Datum("yy")));
    EXPECT_FALSE(lt_xx->ZMF(Datum(), Datum()));

    EXPECT_TRUE(le_xx->ZMF(Datum(), Datum("xy")));
    EXPECT_TRUE(le_xx->ZMF(Datum("xx"), Datum("yy")));
    EXPECT_FALSE(le_xx->ZMF(Datum("xy"), Datum("yy")));
    EXPECT_FALSE(le_xx->ZMF(Datum(), Datum()));

    EXPECT_TRUE(is_null->ZMF(Datum(), Datum()));
    EXPECT_TRUE(is_null->ZMF(Datum(), Datum("xx")));
    EXPECT_FALSE(is_null->ZMF(Datum("xx"), Datum("yy")));

    EXPECT_TRUE(not_null->ZMF(Datum(), Datum("xx")));
    EXPECT_TRUE(not_null->ZMF(Datum("xx"), Datum("yy")));
    EXPECT_FALSE(not_null->ZMF(Datum(), Datum()));

    EXPECT_TRUE(in_xx_yy->ZMF(Datum(), Datum("xx")));
    EXPECT_TRUE(in_xx_yy->ZMF(Datum("yy"), Datum("yy\0")));
    EXPECT_TRUE(in_xx_yy->ZMF(Datum("tt"), Datum("xx")));
    EXPECT_FALSE(in_xx_yy->ZMF(Datum("ab"), Datum("tt")));
    EXPECT_FALSE(in_xx_yy->ZMF(Datum("yz"), Datum("zz")));

    EXPECT_TRUE(not_in_xx_yy->ZMF(Datum(), Datum("xx")));
    EXPECT_TRUE(not_in_xx_yy->ZMF(Datum("xx"), Datum("yy")));
    EXPECT_TRUE(not_in_xx_yy->ZMF(Datum("tt"), Datum("x")));
    EXPECT_TRUE(not_in_xx_yy->ZMF(Datum("ab"), Datum("cd")));
    EXPECT_TRUE(not_in_xx_yy->ZMF(Datum("xy"), Datum("zz")));
}

// NOLINTNEXTLINE
TEST(ColumnPredicateTest, test_convert_cmp_predicate) {
    // clang-format off
    std::vector<PredicateType> testcases = {
        PredicateType::kEQ,
        PredicateType::kNE,
        PredicateType::kLT,
        PredicateType::kLE,
        PredicateType::kGT,
        PredicateType::kGE
    };
    // clang-format on

    for (auto predicate : testcases) {
        std::unique_ptr<ColumnPredicate> p(new_column_cmp_predicate(predicate, get_type_info(TYPE_BOOLEAN), 0, "1"));
        const ColumnPredicate* new_p;
        ObjectPool op;

        // different type
        {
            TypeInfoPtr new_type = get_type_info(TYPE_INT);
            ASSERT_OK(p->convert_to(&new_p, new_type, &op));
            EXPECT_EQ(new_p->type(), p->type());
        }

        // same type
        {
            TypeInfoPtr new_type = get_type_info(TYPE_BOOLEAN);
            ASSERT_OK(p->convert_to(&new_p, new_type, &op));
            EXPECT_EQ(new_p->type(), p->type());
        }
    }
}

// NOLINTNEXTLINE
TEST(ColumnPredicateTest, test_convert_cmp_binary_predicate) {
    // clang-format off
    std::vector<PredicateType> testcases = {
        PredicateType::kEQ,
        PredicateType::kNE,
        PredicateType::kLT,
        PredicateType::kLE,
        PredicateType::kGT,
        PredicateType::kGE
    };
    // clang-format on

    for (auto predicate : testcases) {
        std::unique_ptr<ColumnPredicate> p(new_column_cmp_predicate(predicate, get_type_info(TYPE_VARCHAR), 0, "1"));

        const ColumnPredicate* new_p;
        TypeInfoPtr new_type = get_type_info(TYPE_VARCHAR);
        ObjectPool op;

        ASSERT_OK(p->convert_to(&new_p, new_type, &op));
        EXPECT_EQ(new_p->type(), p->type());
    }
}

namespace {

std::string make_test_pattern(size_t len) {
    if (len == 0) {
        return "";
    }
    if (len == 24) {
        return "acct_0123456789abcdef012";
    }
    if (len == 36) {
        return "550e8400-e29b-41d4-a716-446655440000";
    }
    std::string pat(len, 'a');
    for (size_t i = 0; i < len; ++i) {
        pat[i] = static_cast<char>('a' + (i % 26));
    }
    if (len >= 4) {
        pat[len / 3] = '\0';
    }
    return pat;
}

std::vector<std::string> build_matrix_rows(const std::string& pat) {
    std::vector<std::string> rows;
    rows.reserve(24);

    auto flip_at = [&](size_t pos) {
        std::string s = pat;
        s[pos] = static_cast<char>(s[pos] ^ 0x01);
        return s;
    };

    rows.push_back(pat); // 0: match
    rows.push_back("");  // 1: empty
    if (pat.empty()) {
        rows.push_back("a");
        rows.push_back(std::string(1, '\0'));
        rows.push_back("ab");
        rows.push_back("12345678");
        rows.push_back(std::string(8, '\0'));
        rows.push_back(pat); // 7: match (lane 7 of block 0)
        rows.push_back(pat); // 8: match (lane 0 of block 1)
        rows.push_back("longer_non_empty_value");
    } else {
        rows.push_back(flip_at(0));
        rows.push_back(flip_at(pat.size() - 1));
        rows.push_back(flip_at(pat.size() / 2));
        if (pat.size() > 8) {
            rows.push_back(flip_at(8));
            rows.push_back(flip_at(pat.size() - 8));
        }
        if (pat.size() > 16) {
            rows.push_back(flip_at(16));
            rows.push_back(flip_at(pat.size() - 9));
        }
        if (pat.size() > 32) {
            rows.push_back(flip_at(24));
            rows.push_back(flip_at(pat.size() - 17));
        }
        rows.push_back(pat.substr(0, pat.size() - 1));
        rows.push_back(pat + "X");
        rows.push_back(pat + "tail1234");
        std::string diff(pat.size(), 'z');
        if (diff == pat) {
            diff[0] = 'y';
        }
        rows.push_back(std::move(diff));
    }

    while (rows.size() < 21) {
        const size_t idx = rows.size();
        if (idx == 7 || idx == 8 || idx == 15 || idx == 16 || idx == 19) {
            rows.push_back(pat);
        } else if (pat.empty()) {
            rows.push_back("row_" + std::to_string(idx));
        } else {
            rows.push_back(flip_at(idx % pat.size()));
        }
    }
    rows.push_back(pat); // tail match
    return rows;
}

BinaryColumn::MutablePtr build_binary_column(const std::vector<std::string>& rows, bool large_offsets = false) {
    auto col = BinaryColumn::create();
    if (large_offsets) {
        col->get_offset().ensure_width_for_value(uint64_t{std::numeric_limits<uint32_t>::max()} + 1);
    }
    for (const auto& r : rows) {
        col->append(Slice(r.data(), r.size()));
    }
    return col;
}

NullableColumn::MutablePtr build_nullable_binary_column(const std::vector<std::string>& rows,
                                                        const std::vector<uint8_t>& nulls, bool large_offsets = false) {
    auto data = build_binary_column(rows, large_offsets);
    auto null_col = NullColumn::create();
    null_col->append_numbers(nulls.data(), nulls.size());
    return NullableColumn::create(std::move(data), std::move(null_col));
}

BinaryColumn::MutablePtr build_container_resource_binary_column(const std::vector<std::string>& rows,
                                                                std::shared_ptr<std::vector<uint8_t>>* out_buf,
                                                                const uint8_t** out_data_ptr) {
    static constexpr char kHeader[] = "PAGE_HDR_1234";
    constexpr size_t kHeaderSize = sizeof(kHeader) - 1;

    size_t total_bytes = 0;
    for (const auto& r : rows) {
        total_bytes += r.size();
    }

    auto buf = std::make_shared<std::vector<uint8_t>>(kHeaderSize + total_bytes);
    std::memcpy(buf->data(), kHeader, kHeaderSize);

    BinaryColumn::Offsets offsets;
    offsets.resize_uninitialized(rows.size() + 1, total_bytes);
    offsets.visit_storage([&](auto& offset_buf) {
        using OffsetT = typename std::decay_t<decltype(offset_buf)>::value_type;
        size_t pos = 0;
        offset_buf[0] = 0;
        for (size_t i = 0; i < rows.size(); ++i) {
            if (!rows[i].empty()) {
                std::memcpy(buf->data() + kHeaderSize + pos, rows[i].data(), rows[i].size());
                pos += rows[i].size();
            }
            offset_buf[i + 1] = static_cast<OffsetT>(pos);
        }
    });

    const uint8_t* data_ptr = buf->data() + kHeaderSize;
    ContainerResource res(buf, data_ptr, total_bytes);
    *out_buf = std::move(buf);
    *out_data_ptr = data_ptr;
    return BinaryColumn::create(std::move(res), std::move(offsets));
}

std::vector<uint8_t> scalar_eval_expected(const std::vector<std::string>& rows, const std::vector<uint8_t>* nulls,
                                          const std::string& pat, bool is_ne) {
    std::vector<uint8_t> expected(rows.size(), 0);
    for (size_t i = 0; i < rows.size(); ++i) {
        if (nulls != nullptr && (*nulls)[i] != 0) {
            expected[i] = 0;
        } else {
            expected[i] = static_cast<uint8_t>((rows[i] == pat) ^ is_ne);
        }
    }
    return expected;
}

void verify_ops_on_range(const ColumnPredicate* pred, const Column* col, const std::vector<uint8_t>& expected,
                         uint16_t from, uint16_t to) {
    constexpr uint8_t kSentinel = 0xAA;
    const size_t n = expected.size();

    auto check_sentinels = [&](const std::vector<uint8_t>& sel, const char* label) {
        for (size_t i = 0; i < from; ++i) {
            ASSERT_EQ(kSentinel, sel[i]) << label << " modified prefix at " << i;
        }
        for (size_t i = to; i < n; ++i) {
            ASSERT_EQ(kSentinel, sel[i]) << label << " modified suffix at " << i;
        }
    };

    // Assign (evaluate)
    {
        std::vector<uint8_t> sel(n, kSentinel);
        ASSERT_OK(pred->evaluate(col, sel.data(), from, to));
        check_sentinels(sel, "evaluate");
        for (size_t i = from; i < to; ++i) {
            ASSERT_EQ(expected[i], sel[i]) << "evaluate mismatch at row " << i;
        }
    }

    // And at 0%, ~1-row, 50%, and 100% pre-selected
    for (int mode = 0; mode < 4; ++mode) {
        std::vector<uint8_t> initial(n, kSentinel);
        for (size_t i = from; i < to; ++i) {
            if (mode == 0) {
                initial[i] = 0;
            } else if (mode == 1) {
                initial[i] = static_cast<uint8_t>(i == from);
            } else if (mode == 2) {
                initial[i] = static_cast<uint8_t>((i & 1u) == 0);
            } else {
                initial[i] = 1;
            }
        }
        std::vector<uint8_t> sel = initial;
        ASSERT_OK(pred->evaluate_and(col, sel.data(), from, to));
        check_sentinels(sel, "evaluate_and");
        for (size_t i = from; i < to; ++i) {
            ASSERT_EQ(static_cast<uint8_t>(initial[i] & expected[i]), sel[i])
                    << "evaluate_and mode=" << mode << " mismatch at row " << i;
        }
    }

    // Or at 0%, 50%, and 100% pre-selected
    for (int mode = 0; mode < 3; ++mode) {
        std::vector<uint8_t> initial(n, kSentinel);
        for (size_t i = from; i < to; ++i) {
            if (mode == 0) {
                initial[i] = 0;
            } else if (mode == 1) {
                initial[i] = static_cast<uint8_t>((i & 1u) == 0);
            } else {
                initial[i] = 1;
            }
        }
        std::vector<uint8_t> sel = initial;
        ASSERT_OK(pred->evaluate_or(col, sel.data(), from, to));
        check_sentinels(sel, "evaluate_or");
        for (size_t i = from; i < to; ++i) {
            ASSERT_EQ(static_cast<uint8_t>(initial[i] | expected[i]), sel[i])
                    << "evaluate_or mode=" << mode << " mismatch at row " << i;
        }
    }
}

void verify_branchless_cases(const ColumnPredicate* pred, const Column* col, const std::vector<uint8_t>& expected,
                             const std::vector<std::vector<uint16_t>>& sel_cases) {
    for (const auto& orig_sel : sel_cases) {
        std::vector<uint16_t> sel = orig_sel;
        auto res = pred->evaluate_branchless(col, sel.data(), static_cast<uint16_t>(sel.size()));
        ASSERT_OK(res.status());
        std::vector<uint16_t> expected_sel;
        for (uint16_t idx : orig_sel) {
            if (expected[idx] != 0) {
                expected_sel.push_back(idx);
            }
        }
        ASSERT_EQ(expected_sel.size(), res.value());
        sel.resize(res.value());
        ASSERT_EQ(expected_sel, sel);
    }
}

ChunkPtr make_chunk_with_cids(Columns cols) {
    Chunk::SlotHashMap slot_map;
    for (size_t i = 0; i < cols.size(); ++i) {
        slot_map[static_cast<SlotId>(i)] = i;
    }
    auto chunk = std::make_shared<Chunk>(std::move(cols), std::move(slot_map));
    for (size_t i = 0; i < chunk->num_columns(); ++i) {
        chunk->_cid_to_index[static_cast<ColumnId>(i)] = i;
    }
    return chunk;
}

} // namespace

TEST(ColumnPredicateTest, BinaryEqNeSimdLengthMatrix) {
    const std::vector<size_t> lengths = {0, 1, 2, 3, 4, 5, 7, 8, 9, 15, 16, 17, 24, 25, 32, 33, 36, 48, 64, 100, 128};
    const std::vector<LogicalType> types = {TYPE_VARCHAR, TYPE_CHAR};
    const std::vector<bool> ops = {false, true}; // false = EQ, true = NE

    for (LogicalType ltype : types) {
        auto type_info = get_type_info(ltype);
        for (bool is_ne : ops) {
            for (size_t len : lengths) {
                const std::string pat = make_test_pattern(len);
                const auto rows = build_matrix_rows(pat);
                auto col = build_binary_column(rows);
                const Slice pat_slice(pat.data(), pat.size());
                std::unique_ptr<ColumnPredicate> pred(is_ne ? new_column_ne_predicate(type_info, 0, pat_slice)
                                                            : new_column_eq_predicate(type_info, 0, pat_slice));
                SCOPED_TRACE(testing::Message() << "ltype=" << ltype << " is_ne=" << is_ne << " len=" << len);
                ASSERT_TRUE(pred->can_vectorized());

                const auto expected = scalar_eval_expected(rows, nullptr, pat, is_ne);
                verify_ops_on_range(pred.get(), col.get(), expected, 0, static_cast<uint16_t>(rows.size()));

                std::vector<uint16_t> full_sel(rows.size());
                for (size_t i = 0; i < rows.size(); ++i) {
                    full_sel[i] = static_cast<uint16_t>(i);
                }
                std::vector<uint16_t> sparse_sel = {0, 3, 7, 8, 15, 16, static_cast<uint16_t>(rows.size() - 1)};
                verify_branchless_cases(pred.get(), col.get(), expected, {{}, full_sel, sparse_sel});
            }
        }
    }

    // Also verify non-EQ/NE binary comparisons stay non-vectorized.
    for (PredicateType pt : {PredicateType::kLT, PredicateType::kLE, PredicateType::kGT, PredicateType::kGE}) {
        std::unique_ptr<ColumnPredicate> p(new_column_cmp_predicate(pt, get_type_info(TYPE_VARCHAR), 0, "abc"));
        ASSERT_FALSE(p->can_vectorized());
    }

    // 64-bit AdaptiveOffsets path
    for (bool is_ne : ops) {
        for (const std::string& pat : {std::string(""), make_test_pattern(36)}) {
            auto rows = build_matrix_rows(pat);
            auto col = build_binary_column(rows, /*large_offsets=*/true);
            ASSERT_TRUE(col->get_offset().is_large());
            std::unique_ptr<ColumnPredicate> pred(
                    is_ne ? new_column_ne_predicate(get_type_info(TYPE_VARCHAR), 0, Slice(pat))
                          : new_column_eq_predicate(get_type_info(TYPE_VARCHAR), 0, Slice(pat)));
            const auto expected = scalar_eval_expected(rows, nullptr, pat, is_ne);
            verify_ops_on_range(pred.get(), col.get(), expected, 0, static_cast<uint16_t>(rows.size()));
            verify_branchless_cases(pred.get(), col.get(), expected, {{0, 1, 7, 8, 15, 16}});
        }
    }

    // total_bytes < pat_size (including total_bytes == 0 with all empty strings)
    {
        std::vector<std::string> short_rows = {"", "a", "bc", ""};
        auto short_col = build_binary_column(short_rows);
        for (const std::string& pat : {make_test_pattern(4), make_test_pattern(36), make_test_pattern(64)}) {
            for (bool is_ne : ops) {
                std::unique_ptr<ColumnPredicate> pred(
                        is_ne ? new_column_ne_predicate(get_type_info(TYPE_VARCHAR), 0, Slice(pat))
                              : new_column_eq_predicate(get_type_info(TYPE_VARCHAR), 0, Slice(pat)));
                const auto expected = scalar_eval_expected(short_rows, nullptr, pat, is_ne);
                verify_ops_on_range(pred.get(), short_col.get(), expected, 0, static_cast<uint16_t>(short_rows.size()));
                verify_branchless_cases(pred.get(), short_col.get(), expected, {{}, {0, 1, 2, 3}});
            }
        }

        std::vector<std::string> all_empty_rows(17, "");
        auto all_empty_col = build_binary_column(all_empty_rows);
        for (const std::string& pat : {std::string(""), std::string("abc")}) {
            for (bool is_ne : ops) {
                std::unique_ptr<ColumnPredicate> pred(
                        is_ne ? new_column_ne_predicate(get_type_info(TYPE_VARCHAR), 0, Slice(pat))
                              : new_column_eq_predicate(get_type_info(TYPE_VARCHAR), 0, Slice(pat)));
                const auto expected = scalar_eval_expected(all_empty_rows, nullptr, pat, is_ne);
                verify_ops_on_range(pred.get(), all_empty_col.get(), expected, 0,
                                    static_cast<uint16_t>(all_empty_rows.size()));
                verify_branchless_cases(pred.get(), all_empty_col.get(), expected, {{}, {0, 7, 8, 16}});
            }
        }
    }

    // Empty column (0 rows)
    {
        auto empty_col = BinaryColumn::create();
        for (const std::string& pat : {std::string(""), make_test_pattern(16)}) {
            for (bool is_ne : ops) {
                std::unique_ptr<ColumnPredicate> pred(
                        is_ne ? new_column_ne_predicate(get_type_info(TYPE_VARCHAR), 0, Slice(pat))
                              : new_column_eq_predicate(get_type_info(TYPE_VARCHAR), 0, Slice(pat)));
                ASSERT_OK(pred->evaluate(empty_col.get(), nullptr, 0, 0));
                ASSERT_OK(pred->evaluate_and(empty_col.get(), nullptr, 0, 0));
                ASSERT_OK(pred->evaluate_or(empty_col.get(), nullptr, 0, 0));
                auto res = pred->evaluate_branchless(empty_col.get(), nullptr, 0);
                ASSERT_OK(res.status());
                ASSERT_EQ(0, res.value());
            }
        }
    }
}

TEST(ColumnPredicateTest, BinaryEqNeSubrangeAndOps) {
    const std::vector<std::string> patterns = {"", "alpha_123456", make_test_pattern(36)};
    for (const std::string& pat : patterns) {
        std::vector<std::string> rows = build_matrix_rows(pat);
        rows.insert(rows.begin(), {pat, "prefix_noise", ""});
        rows.push_back(pat);
        rows.push_back("suffix_noise");
        // Ensure >= 26 rows so [3, 19) and [2, 25) hit unaligned SIMD blocks and scalar tails.
        std::vector<uint8_t> nulls(rows.size(), 0);
        for (size_t i = 0; i < nulls.size(); i += 5) {
            nulls[i] = 1;
        }

        auto col = build_binary_column(rows);
        auto nullable_col = build_nullable_binary_column(rows, nulls);

        for (bool is_ne : {false, true}) {
            std::unique_ptr<ColumnPredicate> pred(
                    is_ne ? new_column_ne_predicate(get_type_info(TYPE_VARCHAR), 0, Slice(pat))
                          : new_column_eq_predicate(get_type_info(TYPE_VARCHAR), 0, Slice(pat)));

            const auto expected_non_null = scalar_eval_expected(rows, nullptr, pat, is_ne);
            const auto expected_null = scalar_eval_expected(rows, &nulls, pat, is_ne);

            for (auto [from, to] :
                 std::vector<std::pair<uint16_t, uint16_t>>{{3, 19}, {2, 25}, {1, 2}, {5, 5}, {0, 0}}) {
                verify_ops_on_range(pred.get(), col.get(), expected_non_null, from, to);
                verify_ops_on_range(pred.get(), nullable_col.get(), expected_null, from, to);
            }
        }
    }
}

TEST(ColumnPredicateTest, BinaryEqNeNullableAndCharPadding) {
    // 1) NullableColumn with has_null() == false
    {
        const std::string pat = "user_account_42";
        const auto rows = build_matrix_rows(pat);
        const std::vector<uint8_t> all_zero_nulls(rows.size(), 0);
        auto col = build_nullable_binary_column(rows, all_zero_nulls);
        ASSERT_FALSE(col->has_null());

        for (bool is_ne : {false, true}) {
            std::unique_ptr<ColumnPredicate> pred(
                    is_ne ? new_column_ne_predicate(get_type_info(TYPE_VARCHAR), 0, Slice(pat))
                          : new_column_eq_predicate(get_type_info(TYPE_VARCHAR), 0, Slice(pat)));
            const auto expected = scalar_eval_expected(rows, nullptr, pat, is_ne);
            verify_ops_on_range(pred.get(), col.get(), expected, 0, static_cast<uint16_t>(rows.size()));
            verify_branchless_cases(pred.get(), col.get(), expected, {{0, 1, 7, 8, 15, 16, 19}});
        }
    }

    // 2) Sparse nulls (including rows whose underlying BinaryColumn data matches the pattern!)
    {
        for (const std::string& pat : {std::string(""), std::string("abc"), make_test_pattern(36)}) {
            auto rows = build_matrix_rows(pat);
            std::vector<uint8_t> nulls(rows.size(), 0);
            nulls[0] = 1; // underlying data == pat, must yield 0!
            nulls[1] = 1; // underlying data == "", must yield 0!
            nulls[7] = 1;
            nulls[8] = 1;
            nulls[16] = 1;
            auto col = build_nullable_binary_column(rows, nulls);
            ASSERT_TRUE(col->has_null());

            for (bool is_ne : {false, true}) {
                std::unique_ptr<ColumnPredicate> pred(
                        is_ne ? new_column_ne_predicate(get_type_info(TYPE_VARCHAR), 0, Slice(pat))
                              : new_column_eq_predicate(get_type_info(TYPE_VARCHAR), 0, Slice(pat)));
                const auto expected = scalar_eval_expected(rows, &nulls, pat, is_ne);
                verify_ops_on_range(pred.get(), col.get(), expected, 0, static_cast<uint16_t>(rows.size()));
                verify_branchless_cases(pred.get(), col.get(), expected, {{0, 1, 2, 7, 8, 15, 16, 17}});
            }
        }
    }

    // 3) All nulls: NULL = x, NULL != x, NULL = "", NULL != "" all yield 0 across Assign/And/Or/branchless
    {
        std::vector<std::string> rows(20, "abc");
        rows[3] = "";
        rows[9] = "different";
        std::vector<uint8_t> all_nulls(rows.size(), 1);
        auto col = build_nullable_binary_column(rows, all_nulls);
        ASSERT_TRUE(col->has_null());

        for (const std::string& pat : {std::string("abc"), std::string("")}) {
            for (bool is_ne : {false, true}) {
                std::unique_ptr<ColumnPredicate> pred(
                        is_ne ? new_column_ne_predicate(get_type_info(TYPE_VARCHAR), 0, Slice(pat))
                              : new_column_eq_predicate(get_type_info(TYPE_VARCHAR), 0, Slice(pat)));
                const std::vector<uint8_t> all_zeros(rows.size(), 0);
                verify_ops_on_range(pred.get(), col.get(), all_zeros, 0, static_cast<uint16_t>(rows.size()));
                verify_branchless_cases(pred.get(), col.get(), all_zeros, {{0, 1, 3, 7, 8, 9, 16, 19}});
            }
        }
    }

    // 4) TYPE_CHAR after pred->padding_zeros(16)
    {
        const std::string padded_abc = std::string("abc") + std::string(13, '\0');
        const std::string padded_empty(16, '\0');

        std::vector<std::string> rows = {"abc", "abc", padded_abc, "abd", "",   padded_empty, "ab",
                                         "abc", "xyz", "abc",      "abc", "",   "abc",        "abc",
                                         "abc", "abc", "abc",      "123", "abc"};
        auto col = build_binary_column(rows);

        for (bool is_ne : {false, true}) {
            std::unique_ptr<ColumnPredicate> pred(is_ne ? new_column_ne_predicate(get_type_info(TYPE_CHAR), 0, "abc")
                                                        : new_column_eq_predicate(get_type_info(TYPE_CHAR), 0, "abc"));
            ASSERT_TRUE(pred->padding_zeros(16));
            ASSERT_EQ(padded_abc, pred->value().get_slice().to_string());
            ASSERT_EQ(1u, pred->values().size());
            ASSERT_EQ("abc", pred->values()[0].get_slice().to_string());

            const auto expected = scalar_eval_expected(rows, nullptr, "abc", is_ne);
            verify_ops_on_range(pred.get(), col.get(), expected, 0, static_cast<uint16_t>(rows.size()));
            verify_branchless_cases(pred.get(), col.get(), expected, {{0, 2, 4, 7, 8, 16, 18}});
        }

        // Empty-string CHAR predicate with padding_zeros(16)
        for (bool is_ne : {false, true}) {
            std::unique_ptr<ColumnPredicate> pred(is_ne ? new_column_ne_predicate(get_type_info(TYPE_CHAR), 0, "")
                                                        : new_column_eq_predicate(get_type_info(TYPE_CHAR), 0, ""));
            ASSERT_TRUE(pred->padding_zeros(16));
            ASSERT_EQ(padded_empty, pred->value().get_slice().to_string());
            ASSERT_EQ("", pred->values()[0].get_slice().to_string());

            const auto expected = scalar_eval_expected(rows, nullptr, "", is_ne);
            verify_ops_on_range(pred.get(), col.get(), expected, 0, static_cast<uint16_t>(rows.size()));
            verify_branchless_cases(pred.get(), col.get(), expected, {{0, 4, 5, 11}});
        }
    }
}

TEST(ColumnPredicateTest, BinaryEqNeContainerResourceAndBranchless) {
    const bool old_zero_copy = config::enable_zero_copy_from_page_cache;
    config::enable_zero_copy_from_page_cache = true;
    DeferOp restore_zero_copy([old_zero_copy] { config::enable_zero_copy_from_page_cache = old_zero_copy; });

    const std::string uuid_pat = make_test_pattern(36);
    const auto rows = build_matrix_rows(uuid_pat);

    std::shared_ptr<std::vector<uint8_t>> page_buf;
    const uint8_t* expected_data_ptr = nullptr;
    auto zc_col = build_container_resource_binary_column(rows, &page_buf, &expected_data_ptr);
    ASSERT_EQ(expected_data_ptr, zc_col->raw_bytes());

    std::vector<uint8_t> nulls(rows.size(), 0);
    nulls[0] = 1;
    nulls[8] = 1;
    nulls[15] = 1;
    auto null_col = NullColumn::create();
    null_col->append_numbers(nulls.data(), nulls.size());
    auto zc_nullable = NullableColumn::create(zc_col, std::move(null_col));

    const std::vector<uint16_t> sparse_sel = {0, 3, 7, 8, 12, 16, static_cast<uint16_t>(rows.size() - 1)};
    const std::vector<uint16_t> out_of_order_sel = {static_cast<uint16_t>(rows.size() - 1), 8, 1, 16, 0, 7, 4};

    for (const std::string& pat : {uuid_pat, std::string(""), make_test_pattern(1000)}) {
        for (bool is_ne : {false, true}) {
            std::unique_ptr<ColumnPredicate> pred(
                    is_ne ? new_column_ne_predicate(get_type_info(TYPE_VARCHAR), 0, Slice(pat))
                          : new_column_eq_predicate(get_type_info(TYPE_VARCHAR), 0, Slice(pat)));

            const auto expected = scalar_eval_expected(rows, nullptr, pat, is_ne);
            verify_ops_on_range(pred.get(), zc_col.get(), expected, 0, static_cast<uint16_t>(rows.size()));
            verify_branchless_cases(pred.get(), zc_col.get(), expected, {{}, sparse_sel, out_of_order_sel});

            const auto expected_null = scalar_eval_expected(rows, &nulls, pat, is_ne);
            verify_ops_on_range(pred.get(), zc_nullable.get(), expected_null, 0, static_cast<uint16_t>(rows.size()));
            verify_branchless_cases(pred.get(), zc_nullable.get(), expected_null, {{}, sparse_sel, out_of_order_sel});

            // Verify zero-copy ContainerResource was never materialized/copied during evaluation.
            ASSERT_EQ(expected_data_ptr, zc_col->raw_bytes());
        }
    }

    // Zero-copy ContainerResource with total_bytes == 0 (all empty strings)
    {
        std::vector<std::string> empty_rows(12, "");
        std::shared_ptr<std::vector<uint8_t>> empty_page_buf;
        const uint8_t* empty_data_ptr = nullptr;
        auto zc_empty_col = build_container_resource_binary_column(empty_rows, &empty_page_buf, &empty_data_ptr);
        ASSERT_EQ(empty_data_ptr, zc_empty_col->raw_bytes());

        for (const std::string& pat : {std::string(""), std::string("non_empty")}) {
            for (bool is_ne : {false, true}) {
                std::unique_ptr<ColumnPredicate> pred(
                        is_ne ? new_column_ne_predicate(get_type_info(TYPE_VARCHAR), 0, Slice(pat))
                              : new_column_eq_predicate(get_type_info(TYPE_VARCHAR), 0, Slice(pat)));
                const auto expected = scalar_eval_expected(empty_rows, nullptr, pat, is_ne);
                verify_ops_on_range(pred.get(), zc_empty_col.get(), expected, 0,
                                    static_cast<uint16_t>(empty_rows.size()));
                verify_branchless_cases(pred.get(), zc_empty_col.get(), expected, {{}, {9, 2, 0, 11}});
                ASSERT_EQ(empty_data_ptr, zc_empty_col->raw_bytes());
            }
        }
    }

    // ConstColumn fallback (size 1) does not crash and matches expected scalar semantics.
    {
        auto inner = BinaryColumn::create();
        inner->append(Slice("const_val"));
        auto const_col = ConstColumn::create(std::move(inner), 1);
        std::unique_ptr<ColumnPredicate> eq_hit(new_column_eq_predicate(get_type_info(TYPE_VARCHAR), 0, "const_val"));
        std::unique_ptr<ColumnPredicate> ne_hit(new_column_ne_predicate(get_type_info(TYPE_VARCHAR), 0, "const_val"));
        uint8_t sel = 0;
        ASSERT_OK(eq_hit->evaluate(const_col.get(), &sel, 0, 1));
        ASSERT_EQ(1, sel);
        ASSERT_OK(ne_hit->evaluate(const_col.get(), &sel, 0, 1));
        ASSERT_EQ(0, sel);
    }
}

TEST(ColumnPredicateTest, BinaryEqNePredicateTreeAndCompoundEval) {
    const std::string ws_target = "ws_550e8400-e29b-41d4";
    const std::string page_target = "page_0123456789abcdef";
    const int32_t int_target = 42;
    constexpr size_t kNumRows = 28;

    std::vector<std::string> ws_vals(kNumRows);
    std::vector<uint8_t> ws_nulls(kNumRows, 0);
    std::vector<std::string> page_vals(kNumRows);
    std::vector<uint8_t> page_nulls(kNumRows, 0);
    std::vector<int32_t> int_vals(kNumRows);

    for (size_t i = 0; i < kNumRows; ++i) {
        ws_vals[i] = (i % 2 == 0) ? ws_target : "ws_other_" + std::to_string(i);
        page_vals[i] = (i % 3 == 0) ? page_target : "page_other_" + std::to_string(i);
        int_vals[i] = (i % 4 == 0) ? int_target : static_cast<int32_t>(i);
        if (i == 6 || i == 18) {
            ws_nulls[i] = 1; // would otherwise match ws_target
        }
        if (i == 12 || i == 24) {
            page_nulls[i] = 1; // would otherwise match page_target
        }
    }

    auto ws_col = build_nullable_binary_column(ws_vals, ws_nulls);
    auto page_col = build_nullable_binary_column(page_vals, page_nulls);
    auto int_col = Int32Column::create();
    int_col->append_numbers(int_vals.data(), int_vals.size() * sizeof(int32_t));

    auto chunk = make_chunk_with_cids({ws_col, page_col, int_col});

    ObjectPool pool;
    auto* eq_ws = pool.add(new_column_eq_predicate(get_type_info(TYPE_VARCHAR), 0, Slice(ws_target)));
    auto* eq_page = pool.add(new_column_eq_predicate(get_type_info(TYPE_VARCHAR), 1, Slice(page_target)));
    auto* ne_page = pool.add(new_column_ne_predicate(get_type_info(TYPE_VARCHAR), 1, Slice(page_target)));
    auto* eq_int = pool.add(new_column_eq_predicate(get_type_info(TYPE_INT), 2, "42"));

    // 1) PredicateCompoundNode<AND>: WHERE workspace_id = ? AND page_id = ?
    {
        PredicateAndNode root;
        root.add_child(PredicateColumnNode(eq_ws));
        root.add_child(PredicateColumnNode(eq_page));
        auto tree = PredicateTree::create(std::move(root));

        std::vector<uint8_t> selection(kNumRows, 0);
        ASSERT_OK(tree.evaluate(chunk.get(), selection.data()));
        for (size_t i = 0; i < kNumRows; ++i) {
            const bool expected =
                    (!ws_nulls[i] && ws_vals[i] == ws_target) && (!page_nulls[i] && page_vals[i] == page_target);
            ASSERT_EQ(static_cast<uint8_t>(expected), selection[i]) << "AND(ws,page) mismatch at " << i;
        }
    }

    // 2) PredicateCompoundNode<AND>: WHERE int_col = ? AND workspace_id = ?
    {
        PredicateAndNode root;
        root.add_child(PredicateColumnNode(eq_int));
        root.add_child(PredicateColumnNode(eq_ws));
        auto tree = PredicateTree::create(std::move(root));

        std::vector<uint8_t> selection(kNumRows, 0);
        ASSERT_OK(tree.evaluate(chunk.get(), selection.data(), 3, 25));
        for (size_t i = 3; i < 25; ++i) {
            const bool expected = (int_vals[i] == int_target) && (!ws_nulls[i] && ws_vals[i] == ws_target);
            ASSERT_EQ(static_cast<uint8_t>(expected), selection[i]) << "AND(int,ws) mismatch at " << i;
        }
    }

    // 3) PredicateCompoundNode<OR>: WHERE workspace_id = ? OR page_id != ?
    {
        PredicateOrNode or_node;
        or_node.add_child(PredicateColumnNode(eq_ws));
        or_node.add_child(PredicateColumnNode(ne_page));

        PredicateAndNode root;
        root.add_child(std::move(or_node));
        auto tree = PredicateTree::create(std::move(root));

        std::vector<uint8_t> selection(kNumRows, 0);
        ASSERT_OK(tree.evaluate(chunk.get(), selection.data()));
        for (size_t i = 0; i < kNumRows; ++i) {
            const bool expected =
                    (!ws_nulls[i] && ws_vals[i] == ws_target) || (!page_nulls[i] && page_vals[i] != page_target);
            ASSERT_EQ(static_cast<uint8_t>(expected), selection[i]) << "OR(ws,ne_page) mismatch at " << i;
        }
    }

    // 4) ConjunctivePredicates (verifies vec_preds routing via can_vectorized())
    {
        ConjunctivePredicates conj;
        conj.add(eq_ws);
        conj.add(ne_page);
        conj.add(eq_int);
        ASSERT_EQ(3u, conj.vec_preds().size());
        ASSERT_TRUE(conj.non_vec_preds().empty());

        std::vector<uint8_t> selection(kNumRows, 0);
        ASSERT_OK(conj.evaluate(chunk.get(), selection.data()));
        for (size_t i = 0; i < kNumRows; ++i) {
            const bool expected = (!ws_nulls[i] && ws_vals[i] == ws_target) &&
                                  (!page_nulls[i] && page_vals[i] != page_target) && (int_vals[i] == int_target);
            ASSERT_EQ(static_cast<uint8_t>(expected), selection[i]) << "Conjunctive mismatch at " << i;
        }
    }

    // 5) compound_and_predicates_evaluate (mix vectorized NE + non-vectorized LT on same column)
    {
        auto* ne_page_cid0 = pool.add(new_column_ne_predicate(get_type_info(TYPE_VARCHAR), 0, Slice(page_target)));
        auto* lt_page_cid0 = pool.add(new_column_lt_predicate(get_type_info(TYPE_VARCHAR), 0, "page_other_2"));
        ASSERT_TRUE(ne_page_cid0->can_vectorized());
        ASSERT_FALSE(lt_page_cid0->can_vectorized());

        std::vector<const ColumnPredicate*> preds = {ne_page_cid0, lt_page_cid0};
        std::vector<uint8_t> selection(kNumRows, 0xAA);
        std::vector<uint16_t> selected_idx(kNumRows, 0);
        ASSERT_OK(
                compound_and_predicates_evaluate(preds, page_col.get(), selection.data(), selected_idx.data(), 2, 26));
        for (size_t i = 0; i < 2; ++i) {
            ASSERT_EQ(0xAA, selection[i]);
        }
        for (size_t i = 26; i < kNumRows; ++i) {
            ASSERT_EQ(0xAA, selection[i]);
        }
        for (size_t i = 2; i < 26; ++i) {
            const bool expected = (!page_nulls[i] && page_vals[i] != page_target && page_vals[i] < "page_other_2");
            ASSERT_EQ(static_cast<uint8_t>(expected), selection[i]) << "compound_and mismatch at " << i;
        }
    }
}
} // namespace starrocks
