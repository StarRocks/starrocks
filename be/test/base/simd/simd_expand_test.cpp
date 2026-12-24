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

#include <cstring>
#include <ostream>
#include <random>
#include <type_traits>
#include <vector>

#include "base/simd/expand.h"
#include "base/testutil/parallel_test.h"
#include "gtest/gtest.h"
#include "types/value_generator.h"

namespace starrocks {

namespace {

struct Byte12 {
    uint32_t a = 0;
    uint32_t b = 0;
    uint32_t c = 0;

    bool operator==(const Byte12& rhs) const { return a == rhs.a && b == rhs.b && c == rhs.c; }
};
static_assert(sizeof(Byte12) == 12);
static_assert(std::is_trivially_copyable_v<Byte12>);

std::ostream& operator<<(std::ostream& os, const Byte12& v) {
    return os << "Byte12{" << v.a << ", " << v.b << ", " << v.c << "}";
}

struct Byte16 {
    uint64_t lo = 0;
    uint64_t hi = 0;

    bool operator==(const Byte16& rhs) const { return lo == rhs.lo && hi == rhs.hi; }
};
static_assert(sizeof(Byte16) == 16);
static_assert(std::is_trivially_copyable_v<Byte16>);

std::ostream& operator<<(std::ostream& os, const Byte16& v) {
    return os << "Byte16{" << v.lo << ", " << v.hi << "}";
}

template <class CppType>
CppType make_test_value(size_t i) {
    if constexpr (std::is_same_v<CppType, Byte12>) {
        return Byte12{static_cast<uint32_t>(i * 37 + 11), static_cast<uint32_t>(i * 101 + 3),
                      static_cast<uint32_t>(i * 7 + 19)};
    } else if constexpr (std::is_same_v<CppType, Byte16>) {
        return Byte16{static_cast<uint64_t>(i * 37 + 11), static_cast<uint64_t>(i * 131 + 29)};
    } else {
        return static_cast<CppType>((i * 37) + 11);
    }
}

template <class CppType>
CppType make_zero_value() {
    return CppType{};
}

} // namespace

template <class CppType>
void test_expand_load() {
    const size_t chunk_size = 4095;
    std::vector<CppType> srcs;
    std::vector<CppType> dsts;

    srcs.resize(chunk_size);
    dsts.resize(chunk_size);

    for (size_t i = 0; i < chunk_size; ++i) {
        srcs[i] = i;
    }

    {
        // test no nulls
        std::vector<uint8_t> nulls;
        nulls.resize(chunk_size);

        SIMD::Expand::expand_load(dsts.data(), srcs.data(), nulls.data(), chunk_size);
        for (size_t i = 0; i < chunk_size; ++i) {
            ASSERT_EQ(srcs[i], dsts[i]);
        }

        SIMD::Expand::expand_load_branchless(dsts.data(), srcs.data(), nulls.data(), chunk_size);
        for (size_t i = 0; i < chunk_size; ++i) {
            ASSERT_EQ(srcs[i], dsts[i]);
        }
    }
    {
        // test all nulls
        std::vector<uint8_t> nulls;
        nulls.resize(chunk_size, 1);
        // all nulls we don't have to check result
        SIMD::Expand::expand_load_branchless(dsts.data(), srcs.data(), nulls.data(), chunk_size);
        SIMD::Expand::expand_load(dsts.data(), srcs.data(), nulls.data(), chunk_size);
    }
    {
        // test interleave
        std::vector<uint8_t> nulls;
        nulls.resize(chunk_size);
        for (size_t i = 0; i < chunk_size; ++i) {
            nulls[i] = i % 2;
        }

        std::vector<CppType> dsts1(chunk_size);
        std::vector<CppType> dsts2(chunk_size);

        SIMD::Expand::expand_load_branchless(dsts1.data(), srcs.data(), nulls.data(), chunk_size);
        SIMD::Expand::expand_load(dsts2.data(), srcs.data(), nulls.data(), chunk_size);
        for (size_t i = 0; i < chunk_size; ++i) {
            if (nulls[i] == 0) {
                ASSERT_EQ(dsts1[i], dsts2[i]);
            }
        }
    }
    {
        // test enum

        std::vector<uint8_t> nulls;
        nulls.resize(chunk_size);
        // Enumerate every non-zero 8-bit null pattern. Iterating the masks directly instead of using
        // std::next_permutation avoids a GCC -Wstringop-overflow false positive on the vectorized std::reverse.
        size_t i = 0;
        for (uint32_t mask = 1; mask < 256 && i + 8 < chunk_size; ++mask) {
            for (int j = 0; j < 8; ++j) {
                nulls[i++] = (mask >> j) & 1;
            }
        }

        std::vector<CppType> dsts1(chunk_size);
        std::vector<CppType> dsts2(chunk_size);

        SIMD::Expand::expand_load_branchless(dsts1.data(), srcs.data(), nulls.data(), chunk_size);
        SIMD::Expand::expand_load(dsts2.data(), srcs.data(), nulls.data(), chunk_size);

        for (size_t i = 0; i < chunk_size; ++i) {
            if (nulls[i] == 0) {
                ASSERT_EQ(dsts1[i], dsts2[i]);
            }
        }
    }

    // test full rand
    {
        using Gen = RandomGenerator<uint8_t, 2>;
        std::vector<uint8_t> nulls;
        nulls.resize(chunk_size);
        for (size_t i = 0; i < chunk_size; ++i) {
            nulls[i] = Gen::next_value();
        }

        std::vector<CppType> dsts1(chunk_size);
        std::vector<CppType> dsts2(chunk_size);

        SIMD::Expand::expand_load_branchless(dsts1.data(), srcs.data(), nulls.data(), chunk_size);
        SIMD::Expand::expand_load(dsts2.data(), srcs.data(), nulls.data(), chunk_size);

        for (size_t i = 0; i < chunk_size; ++i) {
            if (nulls[i] == 0) {
                ASSERT_EQ(dsts1[i], dsts2[i]);
            }
        }
    }
}

PARALLEL_TEST(ExpandTest, All) {
    test_expand_load<int8_t>();
    test_expand_load<int16_t>();
    test_expand_load<int32_t>();
    test_expand_load<int64_t>();
    test_expand_load<float>();
    test_expand_load<double>();
}

// The source may be misaligned for the element type (a parquet page's values start wherever the definition
// levels end): every variant must read it correctly, including the scalar tails.
template <class CppType>
void test_expand_load_misaligned() {
    std::mt19937 rng(7);
    for (size_t count : {1, 3, 17, 64, 4095}) {
        std::vector<uint8_t> nulls(count);
        std::vector<CppType> values;
        for (size_t i = 0; i < count; ++i) {
            nulls[i] = rng() % 3 == 0;
            if (!nulls[i]) values.push_back(static_cast<CppType>(rng()));
        }
        // trailing nulls would read one element past the values; stop at the last non-null row as callers do
        size_t expand_count = count;
        while (expand_count > 0 && nulls[expand_count - 1]) --expand_count;
        std::vector<char> bytes(1 + values.size() * sizeof(CppType));
        if (!values.empty()) memcpy(bytes.data() + 1, values.data(), values.size() * sizeof(CppType));
        const auto* src = reinterpret_cast<const CppType*>(bytes.data() + 1);

        std::vector<CppType> dst(count), dst_branchless(count);
        SIMD::Expand::expand_load(dst.data(), src, nulls.data(), expand_count);
        SIMD::Expand::expand_load_branchless(dst_branchless.data(), src, nulls.data(), expand_count);
        size_t k = 0;
        for (size_t i = 0; i < count; ++i) {
            if (!nulls[i]) {
                ASSERT_EQ(values[k], dst[i]) << "count " << count << " row " << i;
                ASSERT_EQ(values[k], dst_branchless[i]) << "count " << count << " row " << i;
                k++;
            }
        }
    }
}

PARALLEL_TEST(ExpandTest, Misaligned) {
    test_expand_load_misaligned<int8_t>();
    test_expand_load_misaligned<int16_t>();
    test_expand_load_misaligned<int32_t>();
    test_expand_load_misaligned<int64_t>();
    test_expand_load_misaligned<float>();
    test_expand_load_misaligned<double>();
}

template <class CppType>
void verify_expand_load_pattern(const std::vector<uint8_t>& nulls) {
    const size_t count = nulls.size();
    size_t total_valid = 0;
    for (size_t i = 0; i < count; ++i) {
        total_valid += (nulls[i] == 0);
    }

    // Allocate src strictly to total_valid elements so ASan catches any out-of-bounds read.
    std::vector<CppType> src(total_valid);
    for (size_t i = 0; i < total_valid; ++i) {
        src[i] = make_test_value<CppType>(i);
    }
    const CppType* src_ptr = (total_valid == 0) ? nullptr : src.data();

    // 1. Test 4-argument overload
    {
        std::vector<CppType> dst(count, make_zero_value<CppType>());
        SIMD::Expand::expand_load(dst.data(), src_ptr, nulls.data(), count);
        size_t k = 0;
        for (size_t i = 0; i < count; ++i) {
            if (nulls[i] == 0) {
                ASSERT_EQ(src[k], dst[i])
                        << "4-arg mismatch at count=" << count << " total_valid=" << total_valid << " row=" << i;
                ++k;
            }
        }
        ASSERT_EQ(total_valid, k);
    }

    // 2. Test 5-argument overload (with precomputed total_valid)
    {
        std::vector<CppType> dst(count, make_zero_value<CppType>());
        SIMD::Expand::expand_load(dst.data(), src_ptr, nulls.data(), count, total_valid);
        size_t k = 0;
        for (size_t i = 0; i < count; ++i) {
            if (nulls[i] == 0) {
                ASSERT_EQ(src[k], dst[i])
                        << "5-arg mismatch at count=" << count << " total_valid=" << total_valid << " row=" << i;
                ++k;
            }
        }
        ASSERT_EQ(total_valid, k);
    }

    // 3. Test branchless reference overloads with strict src sizing
    {
        std::vector<CppType> dst4(count, make_zero_value<CppType>());
        std::vector<CppType> dst5(count, make_zero_value<CppType>());
        SIMD::Expand::expand_load_branchless(dst4.data(), src_ptr, nulls.data(), count);
        SIMD::Expand::expand_load_branchless(dst5.data(), src_ptr, nulls.data(), count, total_valid);
        size_t k = 0;
        for (size_t i = 0; i < count; ++i) {
            if (nulls[i] == 0) {
                ASSERT_EQ(src[k], dst4[i]) << "branchless 4-arg mismatch at count=" << count << " row=" << i;
                ASSERT_EQ(src[k], dst5[i]) << "branchless 5-arg mismatch at count=" << count << " row=" << i;
                ++k;
            }
        }
        ASSERT_EQ(total_valid, k);
    }
}

template <class CppType>
void test_expand_load_comprehensive() {
    const size_t sizes[] = {0, 1, 3, 4, 7, 8, 15, 16, 17, 31, 32, 33, 64, 128, 1024};
    std::mt19937 rng(42);

    for (size_t count : sizes) {
        // 1. All-null (total_valid == 0)
        {
            std::vector<uint8_t> nulls(count, 1);
            verify_expand_load_pattern<CppType>(nulls);
        }

        // 2. All-valid (total_valid == count)
        {
            std::vector<uint8_t> nulls(count, 0);
            verify_expand_load_pattern<CppType>(nulls);
        }

        // 3. Leading all-valid 16-row and 32-row batches followed by all-null or mixed
        for (size_t batch_width : {size_t(16), size_t(32)}) {
            // Leading all-valid batch, trailing all-null
            {
                std::vector<uint8_t> nulls(count, 1);
                for (size_t i = 0; i < std::min(count, batch_width); ++i) {
                    nulls[i] = 0;
                }
                verify_expand_load_pattern<CppType>(nulls);
            }
            // Leading all-null batch, trailing all-valid
            {
                std::vector<uint8_t> nulls(count, 0);
                for (size_t i = 0; i < std::min(count, batch_width); ++i) {
                    nulls[i] = 1;
                }
                verify_expand_load_pattern<CppType>(nulls);
            }
            // Trailing all-valid batch, leading all-null
            if (count >= batch_width) {
                std::vector<uint8_t> nulls(count, 1);
                for (size_t i = count - batch_width; i < count; ++i) {
                    nulls[i] = 0;
                }
                verify_expand_load_pattern<CppType>(nulls);
            }
            // Trailing all-null batch, leading all-valid
            if (count >= batch_width) {
                std::vector<uint8_t> nulls(count, 0);
                for (size_t i = count - batch_width; i < count; ++i) {
                    nulls[i] = 1;
                }
                verify_expand_load_pattern<CppType>(nulls);
            }
            // Alternating 16/32-row all-valid / all-null / mixed blocks
            {
                std::vector<uint8_t> nulls(count, 0);
                for (size_t i = 0; i < count; ++i) {
                    size_t block = (i / batch_width) % 3;
                    if (block == 0) {
                        nulls[i] = 0;
                    } else if (block == 1) {
                        nulls[i] = 1;
                    } else {
                        nulls[i] = static_cast<uint8_t>((i % 3 == 0) ? 1 : 0);
                    }
                }
                verify_expand_load_pattern<CppType>(nulls);
            }
        }

        // 4. Random mixed null masks across multiple densities (10%, 50%, 90% nulls)
        for (int null_pct : {10, 25, 50, 75, 90}) {
            std::vector<uint8_t> nulls(count);
            for (size_t i = 0; i < count; ++i) {
                nulls[i] = (static_cast<int>(rng() % 100) < null_pct) ? 1 : 0;
            }
            verify_expand_load_pattern<CppType>(nulls);
        }
    }
}

PARALLEL_TEST(ExpandTest, ComprehensiveOverloadsAndStrictBounds) {
    test_expand_load_comprehensive<int8_t>();
    test_expand_load_comprehensive<int16_t>();
    test_expand_load_comprehensive<int32_t>();
    test_expand_load_comprehensive<int64_t>();
    test_expand_load_comprehensive<float>();
    test_expand_load_comprehensive<double>();
    test_expand_load_comprehensive<Byte12>();
    test_expand_load_comprehensive<Byte16>();
}

template <class SimdType>
void test_direct_expand_load_simd() {
    // count == 0 with nullptr buffers
    SIMD::Expand::expand_load_simd(static_cast<SimdType*>(nullptr), static_cast<const SimdType*>(nullptr), nullptr, 0);
    SIMD::Expand::expand_load_simd(static_cast<SimdType*>(nullptr), static_cast<const SimdType*>(nullptr), nullptr, 0,
                                   0);

    const size_t sizes[] = {0, 1, 3, 4, 7, 8, 15, 16, 17, 31, 32, 33, 64, 129};
    for (size_t count : sizes) {
        // total_valid == 0 (all null, nullptr src)
        {
            std::vector<uint8_t> nulls(count, 1);
            std::vector<SimdType> dst4(count, static_cast<SimdType>(77));
            std::vector<SimdType> dst5(count, static_cast<SimdType>(77));
            SIMD::Expand::expand_load_simd(dst4.data(), static_cast<const SimdType*>(nullptr), nulls.data(), count);
            SIMD::Expand::expand_load_simd(dst5.data(), static_cast<const SimdType*>(nullptr), nulls.data(), count, 0);
            for (size_t i = 0; i < count; ++i) {
                ASSERT_EQ(static_cast<SimdType>(77), dst4[i]);
                ASSERT_EQ(static_cast<SimdType>(77), dst5[i]);
            }
        }

        // total_valid == count (all valid fast path)
        {
            std::vector<uint8_t> nulls(count, 0);
            std::vector<SimdType> src(count);
            for (size_t i = 0; i < count; ++i) {
                src[i] = make_test_value<SimdType>(i);
            }
            const SimdType* src_ptr = (count == 0) ? nullptr : src.data();
            std::vector<SimdType> dst4(count, 0);
            std::vector<SimdType> dst5(count, 0);
            SIMD::Expand::expand_load_simd(dst4.data(), src_ptr, nulls.data(), count);
            SIMD::Expand::expand_load_simd(dst5.data(), src_ptr, nulls.data(), count, count);
            for (size_t i = 0; i < count; ++i) {
                ASSERT_EQ(src[i], dst4[i]);
                ASSERT_EQ(src[i], dst5[i]);
            }
        }

        // Sparse tail: 2 valid rows widely separated by null blocks
        if (count >= 4) {
            std::vector<uint8_t> nulls(count, 1);
            nulls[0] = 0;
            nulls[count - 1] = 0;
            std::vector<SimdType> src{make_test_value<SimdType>(0), make_test_value<SimdType>(1)};
            std::vector<SimdType> dst4(count, 0);
            std::vector<SimdType> dst5(count, 0);
            SIMD::Expand::expand_load_simd(dst4.data(), src.data(), nulls.data(), count);
            SIMD::Expand::expand_load_simd(dst5.data(), src.data(), nulls.data(), count, 2);
            ASSERT_EQ(src[0], dst4[0]);
            ASSERT_EQ(src[1], dst4[count - 1]);
            ASSERT_EQ(src[0], dst5[0]);
            ASSERT_EQ(src[1], dst5[count - 1]);
        }
    }
}

PARALLEL_TEST(ExpandTest, DirectExpandLoadSimd) {
    test_direct_expand_load_simd<int8_t>();
    test_direct_expand_load_simd<int16_t>();
    test_direct_expand_load_simd<int32_t>();
    test_direct_expand_load_simd<int64_t>();
}

template <class CppType>
void test_non_binary_null_bytes() {
    const uint8_t null_markers[] = {2, 3, 42, 0x7f, 0x80, 0xfe, 0xff};
    const size_t sizes[] = {1, 3, 4, 7, 8, 15, 16, 17, 32, 65, 128};
    for (size_t count : sizes) {
        // All-null using non-1 null markers
        {
            std::vector<uint8_t> nulls(count);
            for (size_t i = 0; i < count; ++i) {
                nulls[i] = null_markers[i % std::size(null_markers)];
            }
            verify_expand_load_pattern<CppType>(nulls);
        }

        // Mixed valid (0) and non-1 null bytes across SIMD block boundaries
        {
            std::vector<uint8_t> nulls(count);
            for (size_t i = 0; i < count; ++i) {
                nulls[i] = (i % 3 == 0) ? 0 : null_markers[i % std::size(null_markers)];
            }
            verify_expand_load_pattern<CppType>(nulls);

            if constexpr (std::is_same_v<CppType, int8_t> || std::is_same_v<CppType, int16_t> ||
                          std::is_same_v<CppType, int32_t> || std::is_same_v<CppType, int64_t>) {
                size_t total_valid = 0;
                for (uint8_t v : nulls) {
                    total_valid += (v == 0);
                }
                std::vector<CppType> src(total_valid);
                for (size_t i = 0; i < total_valid; ++i) {
                    src[i] = make_test_value<CppType>(i);
                }
                std::vector<CppType> dst(count, 0);
                SIMD::Expand::expand_load_simd(dst.data(), src.data(), nulls.data(), count, total_valid);
                size_t k = 0;
                for (size_t i = 0; i < count; ++i) {
                    if (nulls[i] == 0) {
                        ASSERT_EQ(src[k++], dst[i]);
                    }
                }
                ASSERT_EQ(total_valid, k);
            }
        }
    }
}

PARALLEL_TEST(ExpandTest, NonBinaryNullBytes) {
    test_non_binary_null_bytes<int8_t>();
    test_non_binary_null_bytes<int16_t>();
    test_non_binary_null_bytes<int32_t>();
    test_non_binary_null_bytes<int64_t>();
    test_non_binary_null_bytes<Byte12>();
    test_non_binary_null_bytes<Byte16>();
}

template <class CppType>
void test_expand_load_misaligned_untrimmed() {
    std::mt19937 rng(12345);
    for (size_t count : {1, 3, 7, 8, 16, 17, 33, 64, 129, 513}) {
        for (size_t trailing_nulls : {size_t(0), size_t(1), size_t(7), size_t(16), size_t(33), count}) {
            const size_t prefix = (trailing_nulls >= count) ? 0 : (count - trailing_nulls);
            std::vector<uint8_t> nulls(count, 1);
            std::vector<CppType> values;
            for (size_t i = 0; i < prefix; ++i) {
                nulls[i] = (rng() % 3 == 0) ? 1 : 0;
                if (nulls[i] == 0) {
                    values.push_back(make_test_value<CppType>(values.size()));
                }
            }
            const size_t total_valid = values.size();

            // Strictly sized misaligned buffer: 1 byte prefix + exact total_valid * sizeof(CppType), no extra padding.
            std::vector<char> bytes(1 + total_valid * sizeof(CppType));
            if (total_valid > 0) {
                std::memcpy(bytes.data() + 1, values.data(), total_valid * sizeof(CppType));
            }
            const auto* src = (total_valid == 0) ? nullptr : reinterpret_cast<const CppType*>(bytes.data() + 1);

            std::vector<CppType> dst4(count, make_zero_value<CppType>());
            std::vector<CppType> dst5(count, make_zero_value<CppType>());
            std::vector<CppType> dst_bl4(count, make_zero_value<CppType>());
            std::vector<CppType> dst_bl5(count, make_zero_value<CppType>());

            // Pass UNTRIMMED count directly — ASan catches any read past total_valid elements.
            SIMD::Expand::expand_load(dst4.data(), src, nulls.data(), count);
            SIMD::Expand::expand_load(dst5.data(), src, nulls.data(), count, total_valid);
            SIMD::Expand::expand_load_branchless(dst_bl4.data(), src, nulls.data(), count);
            SIMD::Expand::expand_load_branchless(dst_bl5.data(), src, nulls.data(), count, total_valid);

            size_t k = 0;
            for (size_t i = 0; i < count; ++i) {
                if (nulls[i] == 0) {
                    ASSERT_EQ(values[k], dst4[i]);
                    ASSERT_EQ(values[k], dst5[i]);
                    ASSERT_EQ(values[k], dst_bl4[i]);
                    ASSERT_EQ(values[k], dst_bl5[i]);
                    ++k;
                }
            }
            ASSERT_EQ(total_valid, k);

            if constexpr (std::is_same_v<CppType, int8_t> || std::is_same_v<CppType, int16_t> ||
                          std::is_same_v<CppType, int32_t> || std::is_same_v<CppType, int64_t>) {
                std::vector<CppType> dst_simd4(count, 0);
                std::vector<CppType> dst_simd5(count, 0);
                SIMD::Expand::expand_load_simd(dst_simd4.data(), src, nulls.data(), count);
                SIMD::Expand::expand_load_simd(dst_simd5.data(), src, nulls.data(), count, total_valid);
                size_t sk = 0;
                for (size_t i = 0; i < count; ++i) {
                    if (nulls[i] == 0) {
                        ASSERT_EQ(values[sk], dst_simd4[i]);
                        ASSERT_EQ(values[sk], dst_simd5[i]);
                        ++sk;
                    }
                }
                ASSERT_EQ(total_valid, sk);
            }
        }
    }
}

PARALLEL_TEST(ExpandTest, MisalignedUntrimmedStrictBounds) {
    test_expand_load_misaligned_untrimmed<int8_t>();
    test_expand_load_misaligned_untrimmed<int16_t>();
    test_expand_load_misaligned_untrimmed<int32_t>();
    test_expand_load_misaligned_untrimmed<int64_t>();
    test_expand_load_misaligned_untrimmed<float>();
    test_expand_load_misaligned_untrimmed<double>();
    test_expand_load_misaligned_untrimmed<Byte12>();
    test_expand_load_misaligned_untrimmed<Byte16>();
}

template <class CppType>
void test_empty_count_null_pointers() {
    SIMD::Expand::expand_load(static_cast<CppType*>(nullptr), static_cast<const CppType*>(nullptr), nullptr, 0);
    SIMD::Expand::expand_load(static_cast<CppType*>(nullptr), static_cast<const CppType*>(nullptr), nullptr, 0, 0);
    SIMD::Expand::expand_load_branchless(static_cast<CppType*>(nullptr), static_cast<const CppType*>(nullptr), nullptr,
                                         0);
    SIMD::Expand::expand_load_branchless(static_cast<CppType*>(nullptr), static_cast<const CppType*>(nullptr), nullptr,
                                         0, 0);
}

PARALLEL_TEST(ExpandTest, EmptyCountNullPointers) {
    test_empty_count_null_pointers<int8_t>();
    test_empty_count_null_pointers<int16_t>();
    test_empty_count_null_pointers<int32_t>();
    test_empty_count_null_pointers<int64_t>();
    test_empty_count_null_pointers<Byte12>();
    test_empty_count_null_pointers<Byte16>();
}

template <class CppType>
void test_branchless_fast_paths() {
    const CppType sentinel = make_test_value<CppType>(999);
    for (size_t count : {size_t(0), size_t(1), size_t(7), size_t(16), size_t(65)}) {
        // 4-arg all-null (trailing-null trim reduces count to 0 without touching src or dst)
        {
            std::vector<uint8_t> nulls(count, 0xff);
            std::vector<CppType> dst4(count, sentinel);
            std::vector<CppType> dst5(count, sentinel);
            SIMD::Expand::expand_load_branchless(dst4.data(), static_cast<const CppType*>(nullptr), nulls.data(),
                                                 count);
            SIMD::Expand::expand_load_branchless(dst5.data(), static_cast<const CppType*>(nullptr), nulls.data(), count,
                                                 0);
            for (size_t i = 0; i < count; ++i) {
                ASSERT_EQ(sentinel, dst4[i]);
                ASSERT_EQ(sentinel, dst5[i]);
            }
        }

        // 5-arg all-valid memcpy fast path with misaligned strict-bounds src
        {
            std::vector<uint8_t> nulls(count, 0);
            std::vector<CppType> values(count);
            for (size_t i = 0; i < count; ++i) {
                values[i] = make_test_value<CppType>(i);
            }
            std::vector<char> bytes(1 + count * sizeof(CppType));
            if (count > 0) {
                std::memcpy(bytes.data() + 1, values.data(), count * sizeof(CppType));
            }
            const auto* src = (count == 0) ? nullptr : reinterpret_cast<const CppType*>(bytes.data() + 1);
            std::vector<CppType> dst4(count, sentinel);
            std::vector<CppType> dst5(count, sentinel);
            SIMD::Expand::expand_load_branchless(dst4.data(), src, nulls.data(), count);
            SIMD::Expand::expand_load_branchless(dst5.data(), src, nulls.data(), count, count);
            for (size_t i = 0; i < count; ++i) {
                ASSERT_EQ(values[i], dst4[i]);
                ASSERT_EQ(values[i], dst5[i]);
            }
        }
    }
}

PARALLEL_TEST(ExpandTest, BranchlessFastPaths) {
    test_branchless_fast_paths<int8_t>();
    test_branchless_fast_paths<int16_t>();
    test_branchless_fast_paths<int32_t>();
    test_branchless_fast_paths<int64_t>();
    test_branchless_fast_paths<Byte12>();
    test_branchless_fast_paths<Byte16>();
}

template <class SimdType>
void test_sparse_tail_patterns() {
    // Exercise sparse-tail blocks where fewer than W (4/8/16) valid elements remain
    // across many all-null and partially-valid SIMD blocks, with strict-bounds src.
    for (size_t count : {size_t(16), size_t(31), size_t(64), size_t(131), size_t(256)}) {
        for (size_t num_valid : {size_t(1), size_t(2), size_t(3), size_t(5), size_t(7), size_t(9)}) {
            if (num_valid > count) {
                continue;
            }
            // Spread valid elements across widely separated blocks including start, middle, and tail.
            std::vector<uint8_t> nulls(count, 1);
            size_t step = std::max<size_t>(1, count / num_valid);
            size_t placed = 0;
            for (size_t pos = 0; pos < count && placed < num_valid; pos += step) {
                nulls[pos] = 0;
                ++placed;
            }
            verify_expand_load_pattern<SimdType>(nulls);

            // Also test leading full valid blocks followed by a sparse tail with < W valid elements.
            if (count >= 64) {
                std::vector<uint8_t> nulls_tail(count, 1);
                for (size_t i = 0; i < 16; ++i) {
                    nulls_tail[i] = 0;
                }
                for (size_t k = 0; k < std::min<size_t>(num_valid, 3); ++k) {
                    size_t pos = 32 + k * 25;
                    if (pos < count) {
                        nulls_tail[pos] = 0;
                    }
                }
                verify_expand_load_pattern<SimdType>(nulls_tail);
            }
        }
    }
}

PARALLEL_TEST(ExpandTest, SparseTailPatterns) {
    test_sparse_tail_patterns<int8_t>();
    test_sparse_tail_patterns<int16_t>();
    test_sparse_tail_patterns<int32_t>();
    test_sparse_tail_patterns<int64_t>();
}

#if GTEST_HAS_DEATH_TEST && !defined(NDEBUG)
template <class SimdType>
void expect_simd_total_valid_precondition_death() {
    std::vector<uint8_t> nulls{0, 1, 0, 1};
    std::vector<SimdType> src(8, static_cast<SimdType>(1));
    std::vector<SimdType> dst(4, static_cast<SimdType>(0));

    // count == 0 with non-zero total_valid
    EXPECT_DEATH(SIMD::Expand::expand_load_simd(static_cast<SimdType*>(nullptr), static_cast<const SimdType*>(nullptr),
                                                nullptr, 0, 1),
                 "Check failed");
    // total_valid > count
    EXPECT_DEATH(SIMD::Expand::expand_load_simd(dst.data(), src.data(), nulls.data(), 4, 5), "Check failed");
    // total_valid < actual valid count
    EXPECT_DEATH(SIMD::Expand::expand_load_simd(dst.data(), src.data(), nulls.data(), 4, 1), "Check failed");
    // total_valid == 0 when nulls has valid elements
    EXPECT_DEATH(SIMD::Expand::expand_load_simd(dst.data(), src.data(), nulls.data(), 4, 0), "Check failed");
}

TEST(ExpandDeathTest, TotalValidPrecondition) {
    testing::FLAGS_gtest_death_test_style = "threadsafe";

    expect_simd_total_valid_precondition_death<int8_t>();
    expect_simd_total_valid_precondition_death<int16_t>();
    expect_simd_total_valid_precondition_death<int32_t>();
    expect_simd_total_valid_precondition_death<int64_t>();

    std::vector<uint8_t> nulls{0, 1, 0, 1};
    std::vector<int32_t> src32(8, 1);
    std::vector<int32_t> dst32(4, 0);
    EXPECT_DEATH(SIMD::Expand::expand_load(static_cast<int32_t*>(nullptr), static_cast<const int32_t*>(nullptr),
                                           nullptr, 0, 1),
                 "Check failed");
    EXPECT_DEATH(SIMD::Expand::expand_load(dst32.data(), src32.data(), nulls.data(), 4, 5), "Check failed");
    EXPECT_DEATH(SIMD::Expand::expand_load(dst32.data(), src32.data(), nulls.data(), 4, 1), "Check failed");
    EXPECT_DEATH(SIMD::Expand::expand_load(dst32.data(), src32.data(), nulls.data(), 4, 0), "Check failed");

    EXPECT_DEATH(SIMD::Expand::expand_load_branchless(static_cast<int32_t*>(nullptr),
                                                      static_cast<const int32_t*>(nullptr), nullptr, 0, 1),
                 "Check failed");
    EXPECT_DEATH(SIMD::Expand::expand_load_branchless(dst32.data(), src32.data(), nulls.data(), 4, 5), "Check failed");
    EXPECT_DEATH(SIMD::Expand::expand_load_branchless(dst32.data(), src32.data(), nulls.data(), 4, 1), "Check failed");
    EXPECT_DEATH(SIMD::Expand::expand_load_branchless(dst32.data(), src32.data(), nulls.data(), 4, 0), "Check failed");

    std::vector<Byte12> src12(8, Byte12{1, 2, 3});
    std::vector<Byte12> dst12(4);
    EXPECT_DEATH(SIMD::Expand::expand_load(dst12.data(), src12.data(), nulls.data(), 4, 5), "Check failed");
    EXPECT_DEATH(SIMD::Expand::expand_load(dst12.data(), src12.data(), nulls.data(), 4, 1), "Check failed");
    EXPECT_DEATH(SIMD::Expand::expand_load_branchless(dst12.data(), src12.data(), nulls.data(), 4, 5), "Check failed");
    EXPECT_DEATH(SIMD::Expand::expand_load_branchless(dst12.data(), src12.data(), nulls.data(), 4, 0), "Check failed");
}
#endif

} // namespace starrocks
