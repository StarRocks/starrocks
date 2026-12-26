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

#include "base/simd/rle_simd.h"

#include <algorithm>
#include <limits>
#include <random>
#include <vector>

#include "base/simd/simd_utils.h"
#include "base/testutil/parallel_test.h"
#include "gtest/gtest.h"

namespace starrocks {

// Sizes chosen to exercise every code path: empty, < SIMD width, one full vector,
// multiple vectors with unroll, vectors + tail, large enough to defeat unroll.
static const std::vector<int32_t> kRleTestSizes = {0,  1,  3,  4,  7,  8,   15,  16,  17,  31,
                                                   32, 33, 63, 64, 65, 127, 128, 257, 1024};

// ----------------------------------------------------------------------------
// simd_fill_int16 / simd_fill_int32 / SIMDUtils::simd_fill<T>
// Contract: dst[i] = value for i in [0, count).
// ----------------------------------------------------------------------------

PARALLEL_TEST(RleSimdTest, simd_fill_int16) {
    for (int32_t n : kRleTestSizes) {
        std::vector<int16_t> dst(static_cast<size_t>(n) + 1, static_cast<int16_t>(-12345));
        dst.back() = 0x4242; // sentinel: must not be overwritten
        const int16_t value = static_cast<int16_t>(0x1234);

        simd_fill_int16(dst.data(), value, n);

        for (int32_t i = 0; i < n; ++i) {
            ASSERT_EQ(dst[i], value) << "n=" << n << " i=" << i;
        }
        ASSERT_EQ(dst.back(), static_cast<int16_t>(0x4242)) << "n=" << n << " sentinel overwritten";
    }
}

PARALLEL_TEST(RleSimdTest, simd_fill_int32) {
    for (int32_t n : kRleTestSizes) {
        std::vector<int32_t> dst(static_cast<size_t>(n) + 1, -1);
        dst.back() = 0xCAFEBABE;
        const int32_t value = 0x12345678;

        simd_fill_int32(dst.data(), value, n);

        for (int32_t i = 0; i < n; ++i) {
            ASSERT_EQ(dst[i], value) << "n=" << n << " i=" << i;
        }
        ASSERT_EQ(dst.back(), static_cast<int32_t>(0xCAFEBABE)) << "n=" << n;
    }
}

template <class T>
static void test_simdutils_fill(T value, T sentinel) {
    constexpr size_t kMaxCount = 257;
    for (size_t n :
         {size_t{0}, size_t{1}, size_t{15}, size_t{16}, size_t{31}, size_t{32}, size_t{63}, size_t{64}, kMaxCount}) {
        // Size the buffer independently of n. With dst(n + 1), GCC jump-threads the n == SIZE_MAX path, where n + 1
        // wraps to 0 and the vector is empty, and reports a bogus -Wstringop-overflow on the memset in fill_n.
        std::vector<T> dst(kMaxCount + 1, sentinel);
        SIMDUtils::simd_fill<T>(dst.data(), value, n);
        for (size_t i = 0; i < n; ++i) {
            ASSERT_EQ(dst[i], value) << "n=" << n << " i=" << i << " sizeof(T)=" << sizeof(T);
        }
        for (size_t i = n; i < dst.size(); ++i) {
            ASSERT_EQ(dst[i], sentinel) << "n=" << n << " i=" << i << " sentinel";
        }
    }
}

PARALLEL_TEST(RleSimdTest, simdutils_simd_fill) {
    test_simdutils_fill<int8_t>(0x55, static_cast<int8_t>(-1));
    test_simdutils_fill<int16_t>(0x1234, static_cast<int16_t>(-1));
    test_simdutils_fill<int32_t>(0x12345678, -1);
    test_simdutils_fill<int64_t>(0x123456789ABCDEFLL, -1LL);
    test_simdutils_fill<uint8_t>(0xAB, 0x77);
}

// ----------------------------------------------------------------------------
// simd_minmax_int32
// Contract: out_min = *min_element([data, data+count)),
//           out_max = *max_element([data, data+count)).
// On empty input: out_min = INT32_MAX, out_max = INT32_MIN.
// ----------------------------------------------------------------------------

PARALLEL_TEST(RleSimdTest, simd_minmax_int32) {
    std::mt19937 rng(0xC0FFEE);
    std::uniform_int_distribution<int32_t> dist(std::numeric_limits<int32_t>::min(),
                                                std::numeric_limits<int32_t>::max());

    for (int32_t n : kRleTestSizes) {
        std::vector<int32_t> data(n);
        for (auto& v : data) v = dist(rng);

        int32_t got_min = 0, got_max = 0;
        simd_minmax_int32(data.data(), n, got_min, got_max);

        int32_t expected_min, expected_max;
        if (n == 0) {
            expected_min = std::numeric_limits<int32_t>::max();
            expected_max = std::numeric_limits<int32_t>::min();
        } else {
            expected_min = *std::min_element(data.begin(), data.end());
            expected_max = *std::max_element(data.begin(), data.end());
        }
        ASSERT_EQ(got_min, expected_min) << "n=" << n;
        ASSERT_EQ(got_max, expected_max) << "n=" << n;

        // Cross-check against the default scalar variant.
        int32_t def_min = 0, def_max = 0;
        simd_minmax_int32_default(data.data(), n, def_min, def_max);
        ASSERT_EQ(def_min, expected_min) << "n=" << n;
        ASSERT_EQ(def_max, expected_max) << "n=" << n;

#if defined(__x86_64__)
        if (__builtin_cpu_supports("avx2")) {
            int32_t avx2_min = 0, avx2_max = 0;
            simd_minmax_int32_avx2(data.data(), n, avx2_min, avx2_max);
            ASSERT_EQ(avx2_min, expected_min) << "n=" << n;
            ASSERT_EQ(avx2_max, expected_max) << "n=" << n;
        }
#if !defined(ADDRESS_SANITIZER)
        if (__builtin_cpu_supports("avx512f")) {
            int32_t avx512_min = 0, avx512_max = 0;
            simd_minmax_int32_avx512(data.data(), n, avx512_min, avx512_max);
            ASSERT_EQ(avx512_min, expected_min) << "n=" << n;
            ASSERT_EQ(avx512_max, expected_max) << "n=" << n;
        }
#endif
#endif
    }

    // Edge: negative count <= 0 returns [INT32_MAX, INT32_MIN].
    {
        int32_t dummy = 42;
        int32_t mn = 0, mx = 0;
        simd_minmax_int32(&dummy, -1, mn, mx);
        ASSERT_EQ(mn, std::numeric_limits<int32_t>::max());
        ASSERT_EQ(mx, std::numeric_limits<int32_t>::min());
#if defined(__x86_64__)
        if (__builtin_cpu_supports("avx2")) {
            mn = 0;
            mx = 0;
            simd_minmax_int32_avx2(&dummy, -1, mn, mx);
            ASSERT_EQ(mn, std::numeric_limits<int32_t>::max());
            ASSERT_EQ(mx, std::numeric_limits<int32_t>::min());
        }
#if !defined(ADDRESS_SANITIZER)
        if (__builtin_cpu_supports("avx512f")) {
            mn = 0;
            mx = 0;
            simd_minmax_int32_avx512(&dummy, -1, mn, mx);
            ASSERT_EQ(mn, std::numeric_limits<int32_t>::max());
            ASSERT_EQ(mx, std::numeric_limits<int32_t>::min());
        }
#endif
#endif
    }

    // Edge: all identical, signed extremes, negatives.
    {
        std::vector<int32_t> data(40, -5);
        int32_t mn, mx;
        simd_minmax_int32(data.data(), data.size(), mn, mx);
        ASSERT_EQ(mn, -5);
        ASSERT_EQ(mx, -5);
    }
    {
        std::vector<int32_t> data = {std::numeric_limits<int32_t>::min(), 0, std::numeric_limits<int32_t>::max()};
        int32_t mn, mx;
        simd_minmax_int32(data.data(), data.size(), mn, mx);
        ASSERT_EQ(mn, std::numeric_limits<int32_t>::min());
        ASSERT_EQ(mx, std::numeric_limits<int32_t>::max());
    }
}

PARALLEL_TEST(RleSimdTest, simd_minmax_uint32) {
    std::mt19937 rng(0xFACEB00C);
    std::uniform_int_distribution<uint32_t> dist(0, std::numeric_limits<uint32_t>::max());

    const std::vector<int32_t> sizes = {0, 1, 7, 8, 15, 16, 31, 32, 100};
    for (int32_t n : sizes) {
        std::vector<uint32_t> data(n);
        for (int32_t i = 0; i < n; ++i) {
            if (i == 0) {
                data[i] = 0x80000000u;
            } else if (i == n - 1) {
                data[i] = std::numeric_limits<uint32_t>::max();
            } else {
                data[i] = dist(rng);
            }
        }

        uint32_t got_min = 0, got_max = 0;
        simd_minmax_uint32(data.data(), n, got_min, got_max);

        uint32_t expected_min, expected_max;
        if (n == 0) {
            expected_min = std::numeric_limits<uint32_t>::max();
            expected_max = std::numeric_limits<uint32_t>::min();
        } else {
            expected_min = *std::min_element(data.begin(), data.end());
            expected_max = *std::max_element(data.begin(), data.end());
        }
        ASSERT_EQ(got_min, expected_min) << "n=" << n;
        ASSERT_EQ(got_max, expected_max) << "n=" << n;

        // Cross-check against the template dispatcher simd_minmax<uint32_t>.
        uint32_t tmpl_min = 0, tmpl_max = 0;
        simd_minmax<uint32_t>(data.data(), n, tmpl_min, tmpl_max);
        ASSERT_EQ(tmpl_min, expected_min) << "n=" << n;
        ASSERT_EQ(tmpl_max, expected_max) << "n=" << n;

        // Cross-check against the default scalar variant.
        uint32_t def_min = 0, def_max = 0;
        simd_minmax_uint32_default(data.data(), n, def_min, def_max);
        ASSERT_EQ(def_min, expected_min) << "n=" << n;
        ASSERT_EQ(def_max, expected_max) << "n=" << n;

#if defined(__x86_64__)
        if (__builtin_cpu_supports("avx2")) {
            uint32_t avx2_min = 0, avx2_max = 0;
            simd_minmax_uint32_avx2(data.data(), n, avx2_min, avx2_max);
            ASSERT_EQ(avx2_min, expected_min) << "n=" << n;
            ASSERT_EQ(avx2_max, expected_max) << "n=" << n;
        }
#if !defined(ADDRESS_SANITIZER)
        if (__builtin_cpu_supports("avx512f")) {
            uint32_t avx512_min = 0, avx512_max = 0;
            simd_minmax_uint32_avx512(data.data(), n, avx512_min, avx512_max);
            ASSERT_EQ(avx512_min, expected_min) << "n=" << n;
            ASSERT_EQ(avx512_max, expected_max) << "n=" << n;
        }
#endif
#endif
    }

    // Edge: negative count <= 0 returns [UINT32_MAX, 0].
    {
        uint32_t dummy = 42u;
        uint32_t mn = 0, mx = 123u;
        simd_minmax_uint32(&dummy, -1, mn, mx);
        ASSERT_EQ(mn, std::numeric_limits<uint32_t>::max());
        ASSERT_EQ(mx, std::numeric_limits<uint32_t>::min());
#if defined(__x86_64__)
        if (__builtin_cpu_supports("avx2")) {
            mn = 0;
            mx = 123u;
            simd_minmax_uint32_avx2(&dummy, -1, mn, mx);
            ASSERT_EQ(mn, std::numeric_limits<uint32_t>::max());
            ASSERT_EQ(mx, std::numeric_limits<uint32_t>::min());
        }
#if !defined(ADDRESS_SANITIZER)
        if (__builtin_cpu_supports("avx512f")) {
            mn = 0;
            mx = 123u;
            simd_minmax_uint32_avx512(&dummy, -1, mn, mx);
            ASSERT_EQ(mn, std::numeric_limits<uint32_t>::max());
            ASSERT_EQ(mx, std::numeric_limits<uint32_t>::min());
        }
#endif
#endif
    }

    // Edge: values spanning 0, INT32_MAX, 0x80000000U, UINT32_MAX.
    {
        std::vector<uint32_t> data = {0u, 1u, 0x7fffffffu, 0x80000000u, std::numeric_limits<uint32_t>::max()};
        uint32_t mn = 0, mx = 0;
        simd_minmax_uint32(data.data(), static_cast<int32_t>(data.size()), mn, mx);
        ASSERT_EQ(mn, 0u);
        ASSERT_EQ(mx, std::numeric_limits<uint32_t>::max());
    }
    // Edge: all values > INT32_MAX (would invert under signed comparison).
    {
        std::vector<uint32_t> data(35, 0x80000000u);
        data[17] = std::numeric_limits<uint32_t>::max();
        data[34] = 0x80000001u;
        uint32_t mn = 0, mx = 0;
        simd_minmax_uint32(data.data(), static_cast<int32_t>(data.size()), mn, mx);
        ASSERT_EQ(mn, 0x80000000u);
        ASSERT_EQ(mx, std::numeric_limits<uint32_t>::max());
    }
}

PARALLEL_TEST(RleSimdTest, simd_minmax_short_counts_and_aliasing_tail) {
    // Exercise every short count 1..15 plus vector+tail counts, including cases where
    // out_min or out_max aliases data[0] or the final tail element data[n - 1].
    const std::vector<int32_t> counts = {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 31, 33};
    for (int32_t n : counts) {
        std::vector<int32_t> base_i32(n);
        std::vector<uint32_t> base_u32(n);
        for (int32_t i = 0; i < n; ++i) {
            base_i32[i] = (i % 2 == 0) ? (100 - i * 7) : (-50 + i * 11);
            base_u32[i] = (i % 2 == 0) ? (0x80000000u + static_cast<uint32_t>(i) * 13u)
                                       : (1000u - static_cast<uint32_t>(i) * 17u);
        }
        const int32_t exp_i32_min = *std::min_element(base_i32.begin(), base_i32.end());
        const int32_t exp_i32_max = *std::max_element(base_i32.begin(), base_i32.end());
        const uint32_t exp_u32_min = *std::min_element(base_u32.begin(), base_u32.end());
        const uint32_t exp_u32_max = *std::max_element(base_u32.begin(), base_u32.end());

        auto check_i32_fn = [&](const char* label, void (*fn)(const int32_t*, int32_t, int32_t&, int32_t&)) {
            // Non-aliasing
            {
                int32_t mn = 0, mx = 0;
                fn(base_i32.data(), n, mn, mx);
                ASSERT_EQ(mn, exp_i32_min) << label << " n=" << n;
                ASSERT_EQ(mx, exp_i32_max) << label << " n=" << n;
            }
            // out_min aliases &data[0]
            {
                std::vector<int32_t> buf = base_i32;
                int32_t mx = 0;
                fn(buf.data(), n, buf[0], mx);
                ASSERT_EQ(buf[0], exp_i32_min) << label << " alias min=&data[0] n=" << n;
                ASSERT_EQ(mx, exp_i32_max) << label << " alias min=&data[0] n=" << n;
            }
            // out_max aliases &data[0]
            {
                std::vector<int32_t> buf = base_i32;
                int32_t mn = 0;
                fn(buf.data(), n, mn, buf[0]);
                ASSERT_EQ(mn, exp_i32_min) << label << " alias max=&data[0] n=" << n;
                ASSERT_EQ(buf[0], exp_i32_max) << label << " alias max=&data[0] n=" << n;
            }
            // out_min aliases &data[n - 1] (tail element)
            {
                std::vector<int32_t> buf = base_i32;
                int32_t mx = 0;
                fn(buf.data(), n, buf[n - 1], mx);
                ASSERT_EQ(buf[n - 1], exp_i32_min) << label << " alias min=&data[n-1] n=" << n;
                ASSERT_EQ(mx, exp_i32_max) << label << " alias min=&data[n-1] n=" << n;
            }
            // out_max aliases &data[n - 1] (tail element)
            {
                std::vector<int32_t> buf = base_i32;
                int32_t mn = 0;
                fn(buf.data(), n, mn, buf[n - 1]);
                ASSERT_EQ(mn, exp_i32_min) << label << " alias max=&data[n-1] n=" << n;
                ASSERT_EQ(buf[n - 1], exp_i32_max) << label << " alias max=&data[n-1] n=" << n;
            }
        };

        auto check_u32_fn = [&](const char* label, void (*fn)(const uint32_t*, int32_t, uint32_t&, uint32_t&)) {
            // Non-aliasing
            {
                uint32_t mn = 0, mx = 0;
                fn(base_u32.data(), n, mn, mx);
                ASSERT_EQ(mn, exp_u32_min) << label << " n=" << n;
                ASSERT_EQ(mx, exp_u32_max) << label << " n=" << n;
            }
            // out_min aliases &data[0]
            {
                std::vector<uint32_t> buf = base_u32;
                uint32_t mx = 0;
                fn(buf.data(), n, buf[0], mx);
                ASSERT_EQ(buf[0], exp_u32_min) << label << " alias min=&data[0] n=" << n;
                ASSERT_EQ(mx, exp_u32_max) << label << " alias min=&data[0] n=" << n;
            }
            // out_max aliases &data[0]
            {
                std::vector<uint32_t> buf = base_u32;
                uint32_t mn = 0;
                fn(buf.data(), n, mn, buf[0]);
                ASSERT_EQ(mn, exp_u32_min) << label << " alias max=&data[0] n=" << n;
                ASSERT_EQ(buf[0], exp_u32_max) << label << " alias max=&data[0] n=" << n;
            }
            // out_min aliases &data[n - 1] (tail element)
            {
                std::vector<uint32_t> buf = base_u32;
                uint32_t mx = 0;
                fn(buf.data(), n, buf[n - 1], mx);
                ASSERT_EQ(buf[n - 1], exp_u32_min) << label << " alias min=&data[n-1] n=" << n;
                ASSERT_EQ(mx, exp_u32_max) << label << " alias min=&data[n-1] n=" << n;
            }
            // out_max aliases &data[n - 1] (tail element)
            {
                std::vector<uint32_t> buf = base_u32;
                uint32_t mn = 0;
                fn(buf.data(), n, mn, buf[n - 1]);
                ASSERT_EQ(mn, exp_u32_min) << label << " alias max=&data[n-1] n=" << n;
                ASSERT_EQ(buf[n - 1], exp_u32_max) << label << " alias max=&data[n-1] n=" << n;
            }
        };

        check_i32_fn("int32_dispatch", &simd_minmax_int32);
        check_i32_fn("int32_default", &simd_minmax_int32_default);
        check_u32_fn("uint32_dispatch", &simd_minmax_uint32);
        check_u32_fn("uint32_default", &simd_minmax_uint32_default);
#if defined(__x86_64__)
        if (__builtin_cpu_supports("avx2")) {
            check_i32_fn("int32_avx2", &simd_minmax_int32_avx2);
            check_u32_fn("uint32_avx2", &simd_minmax_uint32_avx2);
        }
#if !defined(ADDRESS_SANITIZER)
        if (__builtin_cpu_supports("avx512f")) {
            check_i32_fn("int32_avx512", &simd_minmax_int32_avx512);
            check_u32_fn("uint32_avx512", &simd_minmax_uint32_avx512);
        }
#endif
#endif

        // Short counts 1..15 for widening dispatchers too.
        std::vector<int8_t> src8(n);
        std::vector<int16_t> src16(n);
        for (int32_t i = 0; i < n; ++i) {
            src8[i] = static_cast<int8_t>(-100 + i * 7);
            src16[i] = static_cast<int16_t>(-10000 + i * 777);
        }
        std::vector<int32_t> dst8(static_cast<size_t>(n) + 1, 0x55555555);
        std::vector<int32_t> dst16(static_cast<size_t>(n) + 1, 0x55555555);
        simd_widen_int8_to_int32(dst8.data(), src8.data(), n);
        simd_widen_int16_to_int32(dst16.data(), src16.data(), n);
        for (int32_t i = 0; i < n; ++i) {
            ASSERT_EQ(dst8[i], static_cast<int32_t>(src8[i])) << "widen8 n=" << n << " i=" << i;
            ASSERT_EQ(dst16[i], static_cast<int32_t>(src16[i])) << "widen16 n=" << n << " i=" << i;
        }
        ASSERT_EQ(dst8.back(), 0x55555555) << "widen8 sentinel n=" << n;
        ASSERT_EQ(dst16.back(), 0x55555555) << "widen16 sentinel n=" << n;
    }
}

PARALLEL_TEST(RleSimdTest, simd_minmax_template_type_safety) {
    // float with negative and positive values must not be reinterpreted as signed int32_t.
    for (int32_t n : kRleTestSizes) {
        if (n == 0) continue;
        std::vector<float> data(n);
        for (int32_t i = 0; i < n; ++i) {
            data[i] = static_cast<float>(i - n / 2) * 1.25f - 0.5f;
        }
        float got_min = 0.0f, got_max = 0.0f;
        simd_minmax<float>(data.data(), n, got_min, got_max);
        ASSERT_FLOAT_EQ(got_min, *std::min_element(data.begin(), data.end())) << "n=" << n;
        ASSERT_FLOAT_EQ(got_max, *std::max_element(data.begin(), data.end())) << "n=" << n;
    }

    // All-negative floats: max must still be the largest (least-negative) float, not +FLT_MIN.
    {
        std::vector<float> neg_floats = {-100.5f, -42.25f, -3.75f, -0.125f, -19.0f};
        float got_min = 0.0f, got_max = 0.0f;
        simd_minmax<float>(neg_floats.data(), static_cast<int32_t>(neg_floats.size()), got_min, got_max);
        ASSERT_FLOAT_EQ(got_min, -100.5f);
        ASSERT_FLOAT_EQ(got_max, -0.125f);
    }

    // double with mixed and all-negative values (max must use lowest(), not +DBL_MIN).
    for (int32_t n : kRleTestSizes) {
        if (n == 0) continue;
        std::vector<double> data(n);
        for (int32_t i = 0; i < n; ++i) {
            data[i] = static_cast<double>(i - n / 2) * 1.125 - 0.375;
        }
        double got_min = 0.0, got_max = 0.0;
        simd_minmax<double>(data.data(), n, got_min, got_max);
        ASSERT_DOUBLE_EQ(got_min, *std::min_element(data.begin(), data.end())) << "n=" << n;
        ASSERT_DOUBLE_EQ(got_max, *std::max_element(data.begin(), data.end())) << "n=" << n;
    }
    {
        std::vector<double> neg_doubles = {-1000.5, -42.25, -3.75, -0.0625, -19.0};
        double got_min = 0.0, got_max = 0.0;
        simd_minmax<double>(neg_doubles.data(), static_cast<int32_t>(neg_doubles.size()), got_min, got_max);
        ASSERT_DOUBLE_EQ(got_min, -1000.5);
        ASSERT_DOUBLE_EQ(got_max, -0.0625);
    }

    // int32_t via simd_minmax<int32_t> template wrapper.
    for (int32_t n : kRleTestSizes) {
        std::vector<int32_t> data(n);
        for (int32_t i = 0; i < n; ++i) {
            data[i] = (i % 2 == 0) ? (i * 1000 - 50000) : (std::numeric_limits<int32_t>::max() - i * 17);
        }
        int32_t got_min = 0, got_max = 0;
        simd_minmax<int32_t>(data.data(), n, got_min, got_max);
        if (n == 0) {
            ASSERT_EQ(got_min, std::numeric_limits<int32_t>::max());
            ASSERT_EQ(got_max, std::numeric_limits<int32_t>::min());
        } else {
            ASSERT_EQ(got_min, *std::min_element(data.begin(), data.end())) << "n=" << n;
            ASSERT_EQ(got_max, *std::max_element(data.begin(), data.end())) << "n=" << n;
        }
    }

    // Distinct 4-byte integral type (wchar_t) must stay on the typed scalar path without strict-aliasing UB.
    {
        std::vector<wchar_t> data = {L'z', L'a', L'm', L'0', L'~'};
        wchar_t got_min = 0, got_max = 0;
        simd_minmax<wchar_t>(data.data(), static_cast<int32_t>(data.size()), got_min, got_max);
        ASSERT_EQ(got_min, *std::min_element(data.begin(), data.end()));
        ASSERT_EQ(got_max, *std::max_element(data.begin(), data.end()));
    }

    // uint32_t with values > INT32_MAX must compare as unsigned, not wrap negative via int32_t.
    for (int32_t n : kRleTestSizes) {
        if (n == 0) continue;
        std::vector<uint32_t> data(n);
        for (int32_t i = 0; i < n; ++i) {
            // Mix values below and above INT32_MAX (0x7fffffff).
            data[i] = (i % 2 == 0) ? static_cast<uint32_t>(10 + i) : (0x80000000u + static_cast<uint32_t>(i * 100));
        }
        uint32_t got_min = 0, got_max = 0;
        simd_minmax<uint32_t>(data.data(), n, got_min, got_max);
        ASSERT_EQ(got_min, *std::min_element(data.begin(), data.end())) << "n=" << n;
        ASSERT_EQ(got_max, *std::max_element(data.begin(), data.end())) << "n=" << n;
    }
}

// ----------------------------------------------------------------------------
// simd_dict_gather_{int32,int64,float,double}
// Contract: dest[i] = dict[indices[i]].
// ----------------------------------------------------------------------------

template <class T>
static void test_dict_gather(void (*gather)(T*, const T*, const uint32_t*, int32_t)) {
    constexpr int32_t kDictSize = 137;
    std::mt19937 rng(0xDEADBEEF);
    std::uniform_int_distribution<uint32_t> idx_dist(0, kDictSize - 1);

    std::vector<T> dict(kDictSize);
    for (int32_t i = 0; i < kDictSize; ++i) {
        // Use values that exercise the full bit pattern (signed/unsigned aliasing
        // for float-via-int32 reinterpret).
        dict[i] = static_cast<T>(i * 31 - 1000);
    }

    for (int32_t n : kRleTestSizes) {
        std::vector<uint32_t> indices(n);
        for (auto& v : indices) v = idx_dist(rng);

        std::vector<T> dest(static_cast<size_t>(n) + 1, static_cast<T>(0xAA));
        const T sentinel = dest.back();

        gather(dest.data(), dict.data(), indices.data(), n);

        for (int32_t i = 0; i < n; ++i) {
            ASSERT_EQ(dest[i], dict[indices[i]]) << "n=" << n << " i=" << i;
        }
        ASSERT_EQ(dest.back(), sentinel) << "n=" << n;
    }
}

PARALLEL_TEST(RleSimdTest, simd_dict_gather_int32) {
    test_dict_gather<int32_t>(&simd_dict_gather_int32);
    // Default variant directly.
    int32_t dict[8] = {10, 20, 30, 40, 50, 60, 70, 80};
    uint32_t indices[5] = {7, 0, 3, 5, 2};
    int32_t dest[5] = {0};
    simd_dict_gather_int32_default(dest, dict, indices, 5);
    EXPECT_EQ(dest[0], 80);
    EXPECT_EQ(dest[1], 10);
    EXPECT_EQ(dest[2], 40);
    EXPECT_EQ(dest[3], 60);
    EXPECT_EQ(dest[4], 30);
}

PARALLEL_TEST(RleSimdTest, simd_dict_gather_int64) {
    test_dict_gather<int64_t>(&simd_dict_gather_int64);
    // Default variant directly.
    int64_t dict[8] = {10, 20, 30, 40, 50, 60, 70, 80};
    uint32_t indices[5] = {7, 0, 3, 5, 2};
    int64_t dest[5] = {0};
    simd_dict_gather_int64_default(dest, dict, indices, 5);
    EXPECT_EQ(dest[0], 80);
    EXPECT_EQ(dest[1], 10);
    EXPECT_EQ(dest[2], 40);
    EXPECT_EQ(dest[3], 60);
    EXPECT_EQ(dest[4], 30);
}

PARALLEL_TEST(RleSimdTest, simd_dict_gather_float) {
    constexpr int32_t kDictSize = 64;
    std::vector<float> dict(kDictSize);
    for (int32_t i = 0; i < kDictSize; ++i) dict[i] = static_cast<float>(i) * 0.5f - 1.25f;

    std::mt19937 rng(7);
    std::uniform_int_distribution<uint32_t> idx_dist(0, kDictSize - 1);
    for (int32_t n : kRleTestSizes) {
        std::vector<uint32_t> indices(n);
        for (auto& v : indices) v = idx_dist(rng);
        std::vector<float> dest(static_cast<size_t>(n) + 1, -7.5f);
        simd_dict_gather_float(dest.data(), dict.data(), indices.data(), n);
        for (int32_t i = 0; i < n; ++i) {
            ASSERT_EQ(dest[i], dict[indices[i]]) << "n=" << n << " i=" << i;
        }
        ASSERT_EQ(dest.back(), -7.5f) << "n=" << n;
    }
    // Default scalar variant directly.
    {
        float dict[8] = {1.5f, -2.5f, 3.25f, -4.75f, 5.0f, -6.125f, 7.5f, -8.25f};
        uint32_t indices[5] = {7, 0, 3, 5, 2};
        float dest[5] = {0.0f};
        simd_dict_gather_float_default(dest, dict, indices, 5);
        EXPECT_FLOAT_EQ(dest[0], -8.25f);
        EXPECT_FLOAT_EQ(dest[1], 1.5f);
        EXPECT_FLOAT_EQ(dest[2], -4.75f);
        EXPECT_FLOAT_EQ(dest[3], -6.125f);
        EXPECT_FLOAT_EQ(dest[4], 3.25f);
    }
}

PARALLEL_TEST(RleSimdTest, simd_dict_gather_double) {
    constexpr int32_t kDictSize = 64;
    std::vector<double> dict(kDictSize);
    for (int32_t i = 0; i < kDictSize; ++i) dict[i] = static_cast<double>(i) * 0.25 - 3.14;

    std::mt19937 rng(13);
    std::uniform_int_distribution<uint32_t> idx_dist(0, kDictSize - 1);
    for (int32_t n : kRleTestSizes) {
        std::vector<uint32_t> indices(n);
        for (auto& v : indices) v = idx_dist(rng);
        std::vector<double> dest(static_cast<size_t>(n) + 1, -9.5);
        simd_dict_gather_double(dest.data(), dict.data(), indices.data(), n);
        for (int32_t i = 0; i < n; ++i) {
            ASSERT_EQ(dest[i], dict[indices[i]]) << "n=" << n << " i=" << i;
        }
        ASSERT_EQ(dest.back(), -9.5) << "n=" << n;
    }
    // Default scalar variant directly.
    {
        double dict[8] = {1.5, -2.5, 3.25, -4.75, 5.0, -6.125, 7.5, -8.25};
        uint32_t indices[5] = {7, 0, 3, 5, 2};
        double dest[5] = {0.0};
        simd_dict_gather_double_default(dest, dict, indices, 5);
        EXPECT_DOUBLE_EQ(dest[0], -8.25);
        EXPECT_DOUBLE_EQ(dest[1], 1.5);
        EXPECT_DOUBLE_EQ(dest[2], -4.75);
        EXPECT_DOUBLE_EQ(dest[3], -6.125);
        EXPECT_DOUBLE_EQ(dest[4], 3.25);
    }
}

template <typename DstT, typename SrcT, typename IdxT = uint32_t>
static void test_simd_dict_gather_template(DstT sentinel) {
    constexpr int32_t kDictSize = 137;
    std::mt19937 rng(0xBADC0FFE);
    std::uniform_int_distribution<int32_t> idx_dist(0, kDictSize - 1);

    std::vector<SrcT> dict(kDictSize);
    for (int32_t i = 0; i < kDictSize; ++i) {
        dict[i] = static_cast<SrcT>(i * 17 - 500) + static_cast<SrcT>(0.25);
    }

    for (int32_t n : kRleTestSizes) {
        std::vector<IdxT> indices(n);
        for (auto& v : indices) v = static_cast<IdxT>(idx_dist(rng));

        std::vector<DstT> dst(static_cast<size_t>(n) + 1, sentinel);
        simd_dict_gather(dst.data(), dict.data(), indices.data(), n);

        for (int32_t i = 0; i < n; ++i) {
            if constexpr (std::is_same_v<DstT, char32_t>) {
                ASSERT_EQ(static_cast<uint32_t>(dst[i]), static_cast<uint32_t>(dict[indices[i]]))
                        << "n=" << n << " i=" << i;
            } else {
                ASSERT_EQ(dst[i], static_cast<DstT>(dict[indices[i]])) << "n=" << n << " i=" << i;
            }
        }
        if constexpr (std::is_same_v<DstT, char32_t>) {
            ASSERT_EQ(static_cast<uint32_t>(dst.back()), static_cast<uint32_t>(sentinel))
                    << "n=" << n << " sentinel overwritten";
        } else {
            ASSERT_EQ(dst.back(), sentinel) << "n=" << n << " sentinel overwritten";
        }
    }
}

PARALLEL_TEST(RleSimdTest, simd_dict_gather_template_dispatch) {
    // Compile-time strict-aliasing dispatch constraints: only exact int32_t/uint32_t and
    // int64_t/uint64_t (which may alias each other per [basic.lval]/11.3) qualify for
    // integer SIMD fast-path reinterpret_cast. Distinct integral types like char32_t,
    // wchar_t, and (on LP64) long long must stay on the typed scalar loop.
    static_assert(detail::kIsExactInt32OrUint32<int32_t>);
    static_assert(detail::kIsExactInt32OrUint32<uint32_t>);
    static_assert(!detail::kIsExactInt32OrUint32<char32_t>);
    static_assert(!detail::kIsExactInt32OrUint32<wchar_t>);
    static_assert(!detail::kIsExactInt32OrUint32<uint16_t>);
    static_assert(!detail::kIsExactInt32OrUint32<float>);
    static_assert(detail::kIsExactInt64OrUint64<int64_t>);
    static_assert(detail::kIsExactInt64OrUint64<uint64_t>);
    static_assert(detail::kIsExactInt64OrUint64<long long> == std::is_same_v<long long, int64_t>);
    static_assert(detail::kIsExactInt64OrUint64<unsigned long long> == std::is_same_v<unsigned long long, uint64_t>);
    static_assert(!detail::kIsExactInt64OrUint64<double>);

    // Same-type 4-byte and 8-byte fast paths (both uint32_t and int32_t index types)
    test_simd_dict_gather_template<int32_t, int32_t, uint32_t>(static_cast<int32_t>(0x7F7F7F7F));
    test_simd_dict_gather_template<int32_t, int32_t, int32_t>(static_cast<int32_t>(0x7F7F7F7F));
    test_simd_dict_gather_template<uint32_t, uint32_t, uint32_t>(0xDEADBEEFu);
    test_simd_dict_gather_template<int64_t, int64_t, uint32_t>(0x123456789ABCDEF0LL);
    test_simd_dict_gather_template<uint64_t, uint64_t, uint32_t>(0xFEDCBA9876543210ULL);
    test_simd_dict_gather_template<float, float, uint32_t>(-77.25f);
    test_simd_dict_gather_template<float, float, int32_t>(-77.25f);
    test_simd_dict_gather_template<double, double, uint32_t>(-99.125);
    test_simd_dict_gather_template<double, double, int32_t>(-99.125);

    // Distinct integral types and non-32-bit index types must fall back cleanly without aliasing UB.
    test_simd_dict_gather_template<long long, long long, uint32_t>(0x1122334455667788LL);
    test_simd_dict_gather_template<unsigned long long, unsigned long long, uint32_t>(0x8877665544332211ULL);
    test_simd_dict_gather_template<char32_t, char32_t, uint32_t>(U'Z');
    test_simd_dict_gather_template<int32_t, int32_t, uint16_t>(0x12345678);
    test_simd_dict_gather_template<int32_t, int32_t, uint64_t>(0x12345678);
    test_simd_dict_gather_template<int32_t, int32_t, char32_t>(0x12345678);

    // Cross-width and cross-category DstT != SrcT fallback paths (must convert, never corrupt memory)
    test_simd_dict_gather_template<int64_t, int32_t, uint32_t>(0x1122334455667788LL);
    test_simd_dict_gather_template<int32_t, int16_t, uint32_t>(0x13572468);
    test_simd_dict_gather_template<double, float, uint32_t>(-123.75);
    test_simd_dict_gather_template<float, int32_t, uint32_t>(-456.5f);
    test_simd_dict_gather_template<int32_t, float, uint32_t>(-12345);
    test_simd_dict_gather_template<double, int64_t, uint32_t>(-789.25);
}

// ----------------------------------------------------------------------------
// simd_widen_int{8,16}_to_int32
// Contract: dest[i] = static_cast<int32_t>(src[i]) (sign-extending).
// ----------------------------------------------------------------------------

PARALLEL_TEST(RleSimdTest, simd_widen_int8_to_int32) {
    std::mt19937 rng(0xABCD1234);
    std::uniform_int_distribution<int32_t> dist(std::numeric_limits<int8_t>::min(), std::numeric_limits<int8_t>::max());

    for (int32_t n : kRleTestSizes) {
        std::vector<int8_t> src(n);
        for (auto& v : src) v = static_cast<int8_t>(dist(rng));
        std::vector<int32_t> dest(static_cast<size_t>(n) + 1, static_cast<int32_t>(0xDEADBEEFu));

        simd_widen_int8_to_int32(dest.data(), src.data(), n);

        for (int32_t i = 0; i < n; ++i) {
            ASSERT_EQ(dest[i], static_cast<int32_t>(src[i])) << "n=" << n << " i=" << i;
        }
        ASSERT_EQ(dest.back(), static_cast<int32_t>(0xDEADBEEFu)) << "n=" << n;

#if defined(__x86_64__)
        if (__builtin_cpu_supports("avx2")) {
            std::vector<int32_t> avx2_dest(static_cast<size_t>(n) + 1, static_cast<int32_t>(0xDEADBEEFu));
            simd_widen_int8_to_int32_avx2(avx2_dest.data(), src.data(), n);
            ASSERT_EQ(avx2_dest, dest) << "n=" << n;
        }
#if !defined(ADDRESS_SANITIZER)
        if (__builtin_cpu_supports("avx512f")) {
            std::vector<int32_t> avx512_dest(static_cast<size_t>(n) + 1, static_cast<int32_t>(0xDEADBEEFu));
            simd_widen_int8_to_int32_avx512(avx512_dest.data(), src.data(), n);
            ASSERT_EQ(avx512_dest, dest) << "n=" << n;
        }
#endif
#endif
    }
    // Sign-extension on the extreme negative explicitly.
    {
        int8_t src[8] = {-128, -1, 0, 1, 127, -64, 64, -2};
        int32_t dest[8] = {0};
        simd_widen_int8_to_int32(dest, src, 8);
        EXPECT_EQ(dest[0], -128);
        EXPECT_EQ(dest[1], -1);
        EXPECT_EQ(dest[4], 127);
        EXPECT_EQ(dest[5], -64);
    }
    // Default scalar variant directly.
    {
        int8_t src[8] = {-128, -1, 0, 1, 127, -64, 64, -2};
        int32_t dest[8] = {0};
        simd_widen_int8_to_int32_default(dest, src, 8);
        EXPECT_EQ(dest[0], -128);
        EXPECT_EQ(dest[4], 127);
        EXPECT_EQ(dest[5], -64);
        EXPECT_EQ(dest[7], -2);
    }
}

PARALLEL_TEST(RleSimdTest, simd_widen_int16_to_int32) {
    std::mt19937 rng(0x55AA55AA);
    std::uniform_int_distribution<int32_t> dist(std::numeric_limits<int16_t>::min(),
                                                std::numeric_limits<int16_t>::max());

    for (int32_t n : kRleTestSizes) {
        std::vector<int16_t> src(n);
        for (auto& v : src) v = static_cast<int16_t>(dist(rng));
        std::vector<int32_t> dest(static_cast<size_t>(n) + 1, static_cast<int32_t>(0xDEADBEEFu));

        simd_widen_int16_to_int32(dest.data(), src.data(), n);

        for (int32_t i = 0; i < n; ++i) {
            ASSERT_EQ(dest[i], static_cast<int32_t>(src[i])) << "n=" << n << " i=" << i;
        }
        ASSERT_EQ(dest.back(), static_cast<int32_t>(0xDEADBEEFu)) << "n=" << n;

#if defined(__x86_64__)
        if (__builtin_cpu_supports("avx2")) {
            std::vector<int32_t> avx2_dest(static_cast<size_t>(n) + 1, static_cast<int32_t>(0xDEADBEEFu));
            simd_widen_int16_to_int32_avx2(avx2_dest.data(), src.data(), n);
            ASSERT_EQ(avx2_dest, dest) << "n=" << n;
        }
#if !defined(ADDRESS_SANITIZER)
        if (__builtin_cpu_supports("avx512f")) {
            std::vector<int32_t> avx512_dest(static_cast<size_t>(n) + 1, static_cast<int32_t>(0xDEADBEEFu));
            simd_widen_int16_to_int32_avx512(avx512_dest.data(), src.data(), n);
            ASSERT_EQ(avx512_dest, dest) << "n=" << n;
        }
#endif
#endif
    }
    {
        int16_t src[8] = {-32768, -1, 0, 1, 32767, -16000, 16000, -2};
        int32_t dest[8] = {0};
        simd_widen_int16_to_int32(dest, src, 8);
        EXPECT_EQ(dest[0], -32768);
        EXPECT_EQ(dest[4], 32767);
        EXPECT_EQ(dest[5], -16000);
    }
    // Default scalar variant directly.
    {
        int16_t src[8] = {-32768, -1, 0, 1, 32767, -16000, 16000, -2};
        int32_t dest[8] = {0};
        simd_widen_int16_to_int32_default(dest, src, 8);
        EXPECT_EQ(dest[0], -32768);
        EXPECT_EQ(dest[4], 32767);
        EXPECT_EQ(dest[5], -16000);
        EXPECT_EQ(dest[7], -2);
    }
}

} // namespace starrocks
