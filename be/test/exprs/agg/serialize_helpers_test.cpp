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

#include "exprs/agg/helpers/serialize_helpers.hpp"

#include <gtest/gtest.h>

#include <array>
#include <cstdint>
#include <map>
#include <string>
#include <tuple>
#include <unordered_set>
#include <vector>

namespace starrocks {

static_assert(serialize_helpers::RawValue<int32_t>);
static_assert(serialize_helpers::RawValue<std::array<double, 3>>);
static_assert(!serialize_helpers::RawValue<int32_t*>);
static_assert(!serialize_helpers::RawValue<const char*>);
static_assert(!serialize_helpers::RawValue<std::string>);
static_assert(serialize_helpers::MapType<std::map<int, std::string>>);
static_assert(!serialize_helpers::MapType<std::vector<int>>);
static_assert(serialize_helpers::SetType<std::unordered_set<int>>);
static_assert(!serialize_helpers::SetType<std::map<int, int>>);

// The address of a local is the value it points to, not the pointer: one byte for a uint8_t, four for a uint32_t.
TEST(SerializeHelpersTest, addressOfALocalCopiesTheValue) {
    uint8_t flag = 1;
    uint32_t length = 0x01020304;
    std::vector<uint8_t> bytes(sizeof(flag) + sizeof(length));
    uint8_t* out = bytes.data();
    SerializeHelpers::serialize(&flag, out);
    SerializeHelpers::serialize(&length, out);
    ASSERT_EQ(bytes.data() + bytes.size(), out);

    uint8_t flag_back = 0;
    uint32_t length_back = 0;
    const uint8_t* in = bytes.data();
    SerializeHelpers::deserialize(in, &flag_back);
    SerializeHelpers::deserialize(in, &length_back);
    EXPECT_EQ(flag, flag_back);
    EXPECT_EQ(length, length_back);
}

TEST(SerializeHelpersTest, containersRoundTrip) {
    int64_t scalar = -42;
    std::string text = "starrocks";
    std::vector<double> values{1.5, -2.25, 3};
    std::map<int, std::string> names{{1, "a"}, {2, "bc"}};
    std::unordered_set<int> keys{3, 5, 8};
    std::array<std::vector<double>, 2> groups{std::vector<double>{1}, std::vector<double>{2, 3}};
    std::tuple<int32_t, std::string> pair{7, "x"};

    size_t size = SerializeHelpers::serialized_size_all(scalar, text, values, names, keys, groups, pair);
    std::vector<uint8_t> bytes(size);
    uint8_t* out = bytes.data();
    SerializeHelpers::serialize_all(out, scalar, text, values, names, keys, groups, pair);
    ASSERT_EQ(bytes.data() + size, out);

    int64_t scalar_back = 0;
    std::string text_back;
    std::vector<double> values_back;
    std::map<int, std::string> names_back;
    std::unordered_set<int> keys_back;
    std::array<std::vector<double>, 2> groups_back;
    std::tuple<int32_t, std::string> pair_back;
    const uint8_t* in = bytes.data();
    SerializeHelpers::deserialize_all(in, scalar_back, text_back, values_back, names_back, keys_back, groups_back,
                                      pair_back);
    ASSERT_EQ(bytes.data() + size, in);
    EXPECT_EQ(scalar, scalar_back);
    EXPECT_EQ(text, text_back);
    EXPECT_EQ(values, values_back);
    EXPECT_EQ(names, names_back);
    EXPECT_EQ(keys, keys_back);
    EXPECT_EQ(groups, groups_back);
    EXPECT_EQ(pair, pair_back);
}

} // namespace starrocks
