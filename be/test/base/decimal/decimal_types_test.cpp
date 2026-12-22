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

#include "base/decimal_types.h"

#include <gtest/gtest.h>

namespace starrocks {

TEST(DecimalTypesTest, Exp10ClampsOutOfRange) {
    constexpr int max32 = decimal_precision_limit<int32_t>;
    constexpr int max64 = decimal_precision_limit<int64_t>;

    EXPECT_EQ(exp10_int32(0), exp10_int32(-1));
    EXPECT_EQ(exp10_int32(max32), exp10_int32(max32 + 1));

    EXPECT_EQ(exp10_int64(0), exp10_int64(-1));
    EXPECT_EQ(exp10_int64(max64), exp10_int64(max64 + 1));

    constexpr int max128 = decimal_precision_limit<int128_t>;
    constexpr int max256 = decimal_precision_limit<int256_t>;
    EXPECT_EQ(exp10_int128(0), exp10_int128(-1));
    EXPECT_EQ(exp10_int128(max128), exp10_int128(max128 + 1));
    EXPECT_EQ(exp10_int256(0), exp10_int256(-1));
    EXPECT_EQ(exp10_int256(max256), exp10_int256(max256 + 1));
}

// Every power up to the precision limit, against repeated multiplication.
TEST(DecimalTypesTest, Exp10MatchesRepeatedMultiplication) {
    int256_t p = 1;
    for (int n = 0; n <= decimal_precision_limit<int256_t>; ++n) {
        ASSERT_EQ(p, exp10_int256(n)) << n;
        if (n <= decimal_precision_limit<int128_t>) {
            ASSERT_EQ(static_cast<int128_t>(p), exp10_int128(n)) << n;
            ASSERT_EQ(static_cast<int128_t>(p), get_scale_factor<int128_t>(n)) << n;
        }
        if (n <= decimal_precision_limit<int64_t>) {
            ASSERT_EQ(static_cast<int64_t>(p), exp10_int64(n)) << n;
        }
        if (n <= decimal_precision_limit<int32_t>) {
            ASSERT_EQ(static_cast<int32_t>(p), exp10_int32(n)) << n;
        }
        p = p * int256_t(10);
    }
    static_assert(exp10_int64(18) == 1000000000000000000LL);
    static_assert(get_scale_factor<int32_t>(9) == 1000000000);
}

} // namespace starrocks
