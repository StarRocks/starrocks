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

#include "base/simd/mask_select.h"

#include <gtest/gtest.h>

#include <array>
#include <cstdint>
#include <vector>

namespace SIMD {

namespace {

template <bool PositiveSelect, typename T>
void verify_sparse_filter(const std::vector<T>& src, const std::vector<uint8_t>& mask) {
    std::vector<T> expected;
    for (size_t i = 0; i < mask.size(); ++i) {
        if (PositiveSelect ? (mask[i] != 0) : (mask[i] == 0)) {
            expected.push_back(src[i]);
        }
    }
    std::vector<T> dst(expected.size());
    const size_t written = sparse_filter<PositiveSelect>(dst.data(), src.data(), mask.data(), mask.size());
    ASSERT_EQ(expected.size(), written);
    EXPECT_EQ(expected, dst);
}

} // namespace

TEST(MaskSelectTest, EmptyAndNullMask) {
    int32_t src[4] = {1, 2, 3, 4};
    int32_t dst[4] = {};
    const uint8_t mask[4] = {1, 0, 1, 0};
    EXPECT_EQ(0u, sparse_filter<true>(dst, src, nullptr, 4));
    EXPECT_EQ(0u, sparse_filter<false>(dst, src, nullptr, 4));
    EXPECT_EQ(0u, sparse_filter<true>(dst, src, mask, 0));
    EXPECT_EQ(0u, sparse_filter<false>(dst, src, mask, 0));
}

TEST(MaskSelectTest, PositiveAndNegativeAcrossSizesAndNonZeroBytes) {
    constexpr std::array<uint8_t, 5> kNonZeroValues = {1, 2, 0x7F, 0x80, 0xFF};
    for (size_t n : {size_t(1), size_t(15), size_t(16), size_t(17), size_t(31), size_t(32), size_t(33), size_t(63),
                     size_t(64), size_t(97)}) {
        std::vector<int32_t> src32(n);
        std::vector<int64_t> src64(n);
        std::vector<uint8_t> src8(n);
        for (size_t i = 0; i < n; ++i) {
            src32[i] = static_cast<int32_t>(i * 3 - 50);
            src64[i] = static_cast<int64_t>(i * 1000 + 7);
            src8[i] = static_cast<uint8_t>(i & 0xFF);
        }

        // All-zero, all-nonzero, sparse edges, and periodic mixed with arbitrary non-zero byte values
        std::vector<std::vector<uint8_t>> masks;
        masks.emplace_back(n, 0);
        masks.emplace_back(n, 0xFF);

        std::vector<uint8_t> edges(n, 0);
        edges[0] = 0x80;
        edges[n - 1] = 2;
        masks.push_back(std::move(edges));

        std::vector<uint8_t> mixed(n, 0);
        for (size_t i = 0; i < n; ++i) {
            if (i % 7 == 0 || i % 13 == 0) {
                mixed[i] = kNonZeroValues[i % kNonZeroValues.size()];
            }
        }
        masks.push_back(std::move(mixed));

        for (const auto& mask : masks) {
            verify_sparse_filter<true>(src32, mask);
            verify_sparse_filter<false>(src32, mask);
            verify_sparse_filter<true>(src64, mask);
            verify_sparse_filter<false>(src64, mask);
            verify_sparse_filter<true>(src8, mask);
            verify_sparse_filter<false>(src8, mask);
        }
    }
}

TEST(MaskSelectTest, WideElementStructOver32Bytes) {
    struct WideElem {
        uint64_t data[5];
        bool operator==(const WideElem& o) const {
            return data[0] == o.data[0] && data[1] == o.data[1] && data[2] == o.data[2] && data[3] == o.data[3] &&
                   data[4] == o.data[4];
        }
    };
    static_assert(sizeof(WideElem) == 40);

    constexpr size_t kN = 70;
    std::vector<WideElem> src(kN);
    std::vector<uint8_t> mask(kN, 0);
    for (size_t i = 0; i < kN; ++i) {
        src[i] = {{i, i + 1, i + 2, i + 3, i + 4}};
        if (i % 19 == 0) {
            mask[i] = 0xAB;
        }
    }
    verify_sparse_filter<true>(src, mask);
    verify_sparse_filter<false>(src, mask);
}

} // namespace SIMD
