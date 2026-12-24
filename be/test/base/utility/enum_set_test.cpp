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

#include "base/utility/enum_set.h"

#include <gtest/gtest.h>

namespace starrocks {
namespace {

enum Color { RED = 0, GREEN = 1, BLUE = 2, WORD_EDGE = 63, NEXT_WORD = 64, LAST = 69, COLOR_MAX = 70 };
using ColorSet = EnumSet<Color, COLOR_MAX>;

constexpr ColorSet kWarm{RED, LAST};
constexpr ColorSet kCool{GREEN, BLUE};

// Everything below is evaluated at compile time.
static_assert(ColorSet{}.empty());
static_assert(kWarm.contains(RED) && kWarm.contains(LAST));
static_assert(!kWarm.contains(GREEN));
static_assert(kWarm.size() == 2);
static_assert((kWarm | kCool).size() == 4);
static_assert((kWarm & kCool).empty());
static_assert((kWarm | kCool) - kCool == kWarm);
static_assert(ColorSet{WORD_EDGE, NEXT_WORD}.contains(WORD_EDGE));
static_assert(ColorSet{WORD_EDGE, NEXT_WORD}.contains(NEXT_WORD));
static_assert(!ColorSet{WORD_EDGE}.contains(NEXT_WORD));

TEST(EnumSetTest, RuntimeMembership) {
    volatile int raw = BLUE;
    const auto value = static_cast<Color>(raw);
    EXPECT_TRUE(kCool.contains(value));
    EXPECT_FALSE(kWarm.contains(value));
}

TEST(EnumSetTest, OutOfRangeIsNeverAMember) {
    const ColorSet all = kWarm | kCool | ColorSet{WORD_EDGE, NEXT_WORD};
    EXPECT_FALSE(all.contains(COLOR_MAX));
    EXPECT_FALSE(all.contains(static_cast<Color>(100)));
}

TEST(EnumSetTest, SetAlgebra) {
    const ColorSet both = kWarm | kCool;
    EXPECT_EQ(4, both.size());
    EXPECT_EQ(kWarm, both - kCool);
    EXPECT_EQ(kCool, both & kCool);
    EXPECT_NE(kWarm, kCool);
    EXPECT_TRUE((both - both).empty());
}

} // namespace
} // namespace starrocks
