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

#include <string>
#include <vector>

#include "column/binary_column.h"
#include "column/column_helper.h"
#include "column/fixed_length_column.h"
#include "column/nullable_column.h"
#include "exec/aggregate/agg_hash_variant.h"
#include "runtime/mem_pool.h"

namespace starrocks {

// build_hash_set_with_new_keys() must insert every key and flag exactly the first row of each key that was not in
// the set before, across chunks, including the first NULL key.
class AggHashSetNewKeysTest : public ::testing::Test {
protected:
    template <typename HashSet>
    void check(HashSet& set, const Columns& keys, const std::vector<uint8_t>& expected) {
        Filter new_keys;
        set.build_hash_set_with_new_keys(expected.size(), keys, &_pool, &new_keys);
        ASSERT_EQ(expected.size(), new_keys.size());
        for (size_t i = 0; i < expected.size(); i++) {
            EXPECT_EQ(expected[i], new_keys[i]) << "row " << i;
        }
    }

    static ColumnPtr ints(const std::vector<int32_t>& values) {
        auto c = Int32Column::create();
        for (auto v : values) c->append(v);
        return c;
    }

    static ColumnPtr nullable_ints(const std::vector<int32_t>& values, const std::vector<uint8_t>& nulls) {
        auto c = NullableColumn::create(Int32Column::create(), NullColumn::create());
        for (size_t i = 0; i < values.size(); i++) {
            if (nulls[i]) {
                c->append_nulls(1);
            } else {
                c->append_datum(Datum(values[i]));
            }
        }
        return c;
    }

    static ColumnPtr strings(const std::vector<std::string>& values) {
        auto c = BinaryColumn::create();
        for (const auto& v : values) c->append(Slice(v));
        return c;
    }

    MemPool _pool;
};

TEST_F(AggHashSetNewKeysTest, one_number_key) {
    Int32AggHashSetOfOneNumberKey<PhmapSeed2> set(4096, nullptr);
    check(set, {ints({1, 2, 1, 3, 2})}, {1, 1, 0, 1, 0});
    check(set, {ints({3, 4, 4, 1})}, {0, 1, 0, 0});
    EXPECT_EQ(4, set.hash_set.size());
}

TEST_F(AggHashSetNewKeysTest, small_fixed_number_key) {
    Int8AggHashSetOfOneNumberKey<PhmapSeed2> set(4096, nullptr);
    auto c = Int8Column::create();
    for (int8_t v : {5, -1, 5, 7}) c->append(v);
    check(set, {c}, {1, 1, 0, 1});
    EXPECT_EQ(3, set.hash_set.size());
}

TEST_F(AggHashSetNewKeysTest, one_nullable_number_key) {
    NullInt32AggHashSetOfOneNumberKey<PhmapSeed2> set(4096, nullptr);
    check(set, {nullable_ints({1, 0, 1, 0, 2}, {0, 1, 0, 1, 0})}, {1, 1, 0, 0, 1});
    check(set, {nullable_ints({0, 2, 3}, {1, 0, 0})}, {0, 0, 1});
    EXPECT_TRUE(set.has_null_key);
    EXPECT_EQ(3, set.hash_set.size());
}

TEST_F(AggHashSetNewKeysTest, empty_const_null_key) {
    NullInt32AggHashSetOfOneNumberKey<PhmapSeed2> set(4096, nullptr);
    check(set, {ColumnHelper::create_const_null_column(0)}, {});
    EXPECT_FALSE(set.has_null_key);
    check(set, {ColumnHelper::create_const_null_column(2)}, {1, 0});
    EXPECT_TRUE(set.has_null_key);

    NullOneStringAggHashSet<PhmapSeed2> str_set(4096, nullptr);
    check(str_set, {ColumnHelper::create_const_null_column(0)}, {});
    EXPECT_FALSE(str_set.has_null_key);
}

TEST_F(AggHashSetNewKeysTest, one_string_key) {
    OneStringAggHashSet<PhmapSeed2> set(4096, nullptr);
    check(set, {strings({"a", "bb", "a", "ccc"})}, {1, 1, 0, 1});
    check(set, {strings({"bb", "dddd"})}, {0, 1});
    EXPECT_EQ(4, set.hash_set.size());
}

TEST_F(AggHashSetNewKeysTest, serialized_key) {
    SerializedKeyAggHashSet<PhmapSeed2> set(4096, nullptr);
    check(set, {ints({1, 1, 2, 1}), strings({"x", "y", "x", "x"})}, {1, 1, 1, 0});
    check(set, {ints({2, 3}), strings({"x", "x"})}, {0, 1});
    EXPECT_EQ(4, set.hash_set.size());
}

TEST_F(AggHashSetNewKeysTest, serialized_fixed_size_key) {
    SerializedKeyAggHashSetFixedSize8<PhmapSeed2> set(4096, nullptr);
    set.has_null_column = false;
    set.fixed_byte_size = 8;
    check(set, {ints({1, 1, 2, 1}), ints({7, 8, 7, 7})}, {1, 1, 1, 0});
    check(set, {ints({2, 9}), ints({7, 9})}, {0, 1});
    EXPECT_EQ(4, set.hash_set.size());
}

TEST_F(AggHashSetNewKeysTest, two_level_serialized_key) {
    SerializedTwoLevelKeyAggHashSet<PhmapSeed2> set(4096, nullptr);
    check(set, {ints({1, 2, 1}), ints({1, 2, 1})}, {1, 1, 0});
    EXPECT_EQ(2, set.hash_set.size());
}

} // namespace starrocks
