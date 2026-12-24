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

#include "base/simd/range_scan.h"

#include <algorithm>
#include <cstdint>
#include <limits>
#include <memory>
#include <random>
#include <vector>

#include "gtest/gtest.h"

namespace starrocks {

namespace {

const std::vector<size_t> kBoundarySizes = {0,  1,  2,  3,  4,  5,  7,  8,  9,  15,  16,  17,  31,  32,  33,
                                            47, 63, 64, 65, 78, 79, 80, 95, 96, 127, 128, 143, 144, 1000};

std::unique_ptr<uint32_t[]> make_exact_offsets(const std::vector<uint32_t>& lengths, uint32_t base = 0) {
    // Exact-size heap allocation lets ASan catch any read past offsets[count].
    std::unique_ptr<uint32_t[]> off(new uint32_t[lengths.size() + 1]);
    off[0] = base;
    for (size_t i = 0; i < lengths.size(); ++i) {
        off[i + 1] = off[i] + lengths[i];
    }
    return off;
}

void verify_offset_scan_all_kernels(const uint32_t* offsets, size_t count, uint32_t limit, bool expected_ok,
                                    uint32_t expected_max) {
    constexpr uint32_t kSentinel = 0xDEADBEEFu;

    auto check = [&](const char* label, auto fn) {
        uint32_t got_max = kSentinel;
        const bool ok = fn(offsets, count, limit, got_max);
        ASSERT_EQ(ok, expected_ok) << label << " count=" << count << " limit=" << limit;
        if (expected_ok) {
            ASSERT_EQ(got_max, expected_max) << label << " count=" << count << " limit=" << limit;
        } else {
            ASSERT_EQ(got_max, kSentinel) << label << " modified out_max on failure";
        }
    };

    check("dispatch", [](const uint32_t* o, size_t n, uint32_t lim, uint32_t& m) {
        return SIMD::max_offset_length_bounded(o, n, lim, m);
    });
    check("scalar", [](const uint32_t* o, size_t n, uint32_t lim, uint32_t& m) {
        return SIMD::detail::max_offset_length_bounded_scalar(o, n, lim, m);
    });

#if defined(__GNUC__) && defined(__x86_64__)
    if (__builtin_cpu_supports("avx2")) {
        check("avx2", [](const uint32_t* o, size_t n, uint32_t lim, uint32_t& m) {
            return SIMD::detail::max_offset_length_bounded_avx2(o, n, lim, m);
        });
    }
#if !defined(ADDRESS_SANITIZER) && !defined(__SANITIZE_ADDRESS__)
    if (__builtin_cpu_supports("avx512f")) {
        check("avx512", [](const uint32_t* o, size_t n, uint32_t lim, uint32_t& m) {
            return SIMD::detail::max_offset_length_bounded_avx512(o, n, lim, m);
        });
    }
#endif
#elif defined(__ARM_NEON) && defined(__aarch64__)
    check("neon", [](const uint32_t* o, size_t n, uint32_t lim, uint32_t& m) {
        return SIMD::detail::max_offset_length_bounded_neon(o, n, lim, m);
    });
#endif
}

template <typename T>
void verify_minmax_all_kernels(const T* data, size_t count) {
    const bool expected_ok = count > 0;
    T expected_min = 0;
    T expected_max = 0;
    if (expected_ok) {
        expected_min = *std::min_element(data, data + count);
        expected_max = *std::max_element(data, data + count);
    }

    constexpr T kMinSentinel = static_cast<T>(1234567);
    constexpr T kMaxSentinel = static_cast<T>(-7654321);

    auto check = [&](const char* label, auto fn) {
        T got_min = kMinSentinel;
        T got_max = kMaxSentinel;
        const bool ok = fn(data, count, got_min, got_max);
        ASSERT_EQ(ok, expected_ok) << label << " count=" << count;
        if (expected_ok) {
            ASSERT_EQ(got_min, expected_min) << label << " count=" << count;
            ASSERT_EQ(got_max, expected_max) << label << " count=" << count;
        } else {
            ASSERT_EQ(got_min, kMinSentinel) << label << " modified out_min on count=0";
            ASSERT_EQ(got_max, kMaxSentinel) << label << " modified out_max on count=0";
        }
    };

    check("dispatch", [](const T* d, size_t n, T& mn, T& mx) { return SIMD::minmax(d, n, mn, mx); });
    if constexpr (std::is_same_v<T, int32_t>) {
        check("scalar", [](const int32_t* d, size_t n, int32_t& mn, int32_t& mx) {
            return SIMD::detail::minmax_int32_scalar(d, n, mn, mx);
        });
#if defined(__GNUC__) && defined(__x86_64__)
        if (__builtin_cpu_supports("avx2")) {
            check("avx2", [](const int32_t* d, size_t n, int32_t& mn, int32_t& mx) {
                return SIMD::detail::minmax_int32_avx2(d, n, mn, mx);
            });
        }
#if !defined(ADDRESS_SANITIZER) && !defined(__SANITIZE_ADDRESS__)
        if (__builtin_cpu_supports("avx512f")) {
            check("avx512", [](const int32_t* d, size_t n, int32_t& mn, int32_t& mx) {
                return SIMD::detail::minmax_int32_avx512(d, n, mn, mx);
            });
        }
#endif
#elif defined(__ARM_NEON) && defined(__aarch64__)
        check("neon", [](const int32_t* d, size_t n, int32_t& mn, int32_t& mx) {
            return SIMD::detail::minmax_int32_neon(d, n, mn, mx);
        });
#endif
    } else {
        check("scalar", [](const int64_t* d, size_t n, int64_t& mn, int64_t& mx) {
            return SIMD::detail::minmax_int64_scalar(d, n, mn, mx);
        });
#if defined(__GNUC__) && defined(__x86_64__)
        if (__builtin_cpu_supports("avx2")) {
            check("avx2", [](const int64_t* d, size_t n, int64_t& mn, int64_t& mx) {
                return SIMD::detail::minmax_int64_avx2(d, n, mn, mx);
            });
        }
#if !defined(ADDRESS_SANITIZER) && !defined(__SANITIZE_ADDRESS__)
        if (__builtin_cpu_supports("avx512f")) {
            check("avx512", [](const int64_t* d, size_t n, int64_t& mn, int64_t& mx) {
                return SIMD::detail::minmax_int64_avx512(d, n, mn, mx);
            });
        }
#endif
#elif defined(__ARM_NEON) && defined(__aarch64__)
        check("neon", [](const int64_t* d, size_t n, int64_t& mn, int64_t& mx) {
            return SIMD::detail::minmax_int64_neon(d, n, mn, mx);
        });
#endif
    }
}

} // namespace

// ============================================================================
// max_offset_length_bounded tests
// ============================================================================

TEST(RangeScanTest, max_offset_length_empty_and_nullptr) {
    verify_offset_scan_all_kernels(nullptr, 0, 0, true, 0);
    verify_offset_scan_all_kernels(nullptr, 0, 16, true, 0);
    verify_offset_scan_all_kernels(nullptr, 0, std::numeric_limits<uint32_t>::max(), true, 0);
}

TEST(RangeScanTest, max_offset_length_all_empty_strings) {
    for (size_t n : kBoundarySizes) {
        std::vector<uint32_t> lengths(n, 0);
        auto off = make_exact_offsets(lengths, 42u);
        verify_offset_scan_all_kernels(off.get(), n, 0, true, 0);
        verify_offset_scan_all_kernels(off.get(), n, 16, true, 0);
        verify_offset_scan_all_kernels(off.get(), n, std::numeric_limits<uint32_t>::max(), true, 0);
    }
}

TEST(RangeScanTest, max_offset_length_exact_limit_and_boundary_sizes) {
    constexpr uint32_t kLimit = 16;
    std::mt19937 rng(0x5CA1AB1E);
    std::uniform_int_distribution<uint32_t> dist(0, kLimit);

    for (size_t n : kBoundarySizes) {
        std::vector<uint32_t> lengths(n);
        uint32_t true_max = 0;
        for (size_t i = 0; i < n; ++i) {
            lengths[i] = dist(rng);
            true_max = std::max(true_max, lengths[i]);
        }
        // Test with non-zero base offset to ensure offsets[0] != 0 works.
        auto off = make_exact_offsets(lengths, 1024u);
        verify_offset_scan_all_kernels(off.get(), n, kLimit, true, true_max);

        // Pin exact max == limit at the last element when n > 0.
        if (n > 0) {
            lengths[n - 1] = kLimit;
            auto off_exact = make_exact_offsets(lengths, 7u);
            verify_offset_scan_all_kernels(off_exact.get(), n, kLimit, true, kLimit);
        }
    }
}

TEST(RangeScanTest, max_offset_length_exceed_every_lane_and_tail) {
    constexpr uint32_t kLimit = 16;
    // Test sizes covering scalar-only, 1 AVX2 vector + tail, 4x AVX2 + tail,
    // and AVX-512 alignr loop + 16-lane tail + scalar tail.
    for (size_t n : {size_t{1}, size_t{7}, size_t{8}, size_t{9}, size_t{15}, size_t{16}, size_t{17}, size_t{31},
                     size_t{32}, size_t{33}, size_t{79}, size_t{80}, size_t{95}, size_t{100}}) {
        for (size_t bad_pos = 0; bad_pos < n; ++bad_pos) {
            std::vector<uint32_t> lengths(n, 5);
            lengths[bad_pos] = kLimit + 1;
            auto off = make_exact_offsets(lengths, 100u);
            verify_offset_scan_all_kernels(off.get(), n, kLimit, false, 0);
        }
    }
}

TEST(RangeScanTest, max_offset_length_limit_zero_exceed) {
    for (size_t n : {size_t{1}, size_t{8}, size_t{17}, size_t{35}, size_t{90}}) {
        std::vector<uint32_t> lengths(n, 0);
        lengths[n - 1] = 1;
        auto off = make_exact_offsets(lengths, 13u);
        verify_offset_scan_all_kernels(off.get(), n, 0, false, 0);
    }
}

// Regression guard for signed 32-bit comparison bugs (e.g. _mm256_cmpgt_epi32 /
// _mm256_max_epi32): lengths >= 2^31 must be compared and maximised as uint32_t.
TEST(RangeScanTest, max_offset_length_unsigned_over_int32_max) {
    constexpr uint32_t kOverSignBit = 0x80000000u; // 2^31
    constexpr uint32_t kHugeLen = 0x80000123u;
    constexpr uint32_t kMaxU32 = std::numeric_limits<uint32_t>::max();

    for (size_t n : {size_t{1}, size_t{8}, size_t{17}, size_t{33}, size_t{90}}) {
        for (size_t pos : {size_t{0}, n / 2, n - 1}) {
            std::vector<uint32_t> lengths(n, 4);
            lengths[pos] = kOverSignBit;
            auto off = make_exact_offsets(lengths, 0u);

            // Length 2^31 exceeds limit 16 and limit INT32_MAX.
            verify_offset_scan_all_kernels(off.get(), n, 16, false, 0);
            verify_offset_scan_all_kernels(off.get(), n, 0x7FFFFFFFu, false, 0);
            // Length 2^31 is within limit 2^31 and limit UINT32_MAX.
            verify_offset_scan_all_kernels(off.get(), n, kOverSignBit, true, kOverSignBit);
            verify_offset_scan_all_kernels(off.get(), n, kMaxU32, true, kOverSignBit);

            lengths[pos] = kHugeLen;
            auto off_huge = make_exact_offsets(lengths, 0u);
            verify_offset_scan_all_kernels(off_huge.get(), n, kOverSignBit, false, 0);
            verify_offset_scan_all_kernels(off_huge.get(), n, kHugeLen, true, kHugeLen);
            verify_offset_scan_all_kernels(off_huge.get(), n, kMaxU32, true, kHugeLen);
        }
    }

    // Single string of length UINT32_MAX: offsets = {0, UINT32_MAX}.
    {
        std::vector<uint32_t> lengths = {kMaxU32};
        auto off = make_exact_offsets(lengths, 0u);
        verify_offset_scan_all_kernels(off.get(), 1, kMaxU32 - 1, false, 0);
        verify_offset_scan_all_kernels(off.get(), 1, kMaxU32, true, kMaxU32);
    }

    // Length UINT32_MAX inside a full vector (all other lengths are 0).
    for (size_t n : {size_t{8}, size_t{32}, size_t{90}}) {
        std::vector<uint32_t> lengths(n, 0);
        lengths[n / 2] = kMaxU32;
        auto off = make_exact_offsets(lengths, 0u);
        verify_offset_scan_all_kernels(off.get(), n, kMaxU32 - 1, false, 0);
        verify_offset_scan_all_kernels(off.get(), n, kMaxU32, true, kMaxU32);
    }
}

// ============================================================================
// minmax<int32_t> & minmax<int64_t> tests
// ============================================================================

template <typename T>
void run_minmax_suite(uint64_t seed) {
    // count == 0 with nullptr must return false without dereferencing.
    verify_minmax_all_kernels<T>(nullptr, 0);

    std::mt19937_64 rng(seed);
    std::uniform_int_distribution<T> full_dist(std::numeric_limits<T>::min(), std::numeric_limits<T>::max());

    for (size_t n : kBoundarySizes) {
        if (n == 0) {
            continue;
        }

        // Exact-size allocation for ASan over-read detection.
        std::unique_ptr<T[]> buf(new T[n]);

        // 1. Random full-range values.
        for (size_t i = 0; i < n; ++i) {
            buf[i] = full_dist(rng);
        }
        verify_minmax_all_kernels(buf.get(), n);

        // 2. All-equal values (positive, zero, negative, min, max).
        for (T val : {T{0}, T{42}, T{-42}, std::numeric_limits<T>::min(), std::numeric_limits<T>::max()}) {
            std::fill_n(buf.get(), n, val);
            verify_minmax_all_kernels(buf.get(), n);
        }

        // 3. Strictly ascending.
        for (size_t i = 0; i < n; ++i) {
            buf[i] = static_cast<T>(i) - static_cast<T>(n / 2);
        }
        verify_minmax_all_kernels(buf.get(), n);

        // 4. Strictly descending.
        for (size_t i = 0; i < n; ++i) {
            buf[i] = static_cast<T>(n - i) - static_cast<T>(n / 2);
        }
        verify_minmax_all_kernels(buf.get(), n);

        // 5. Single extreme min/max placed at index 0, mid, and count-1.
        for (size_t pos : {size_t{0}, n / 2, n - 1}) {
            std::fill_n(buf.get(), n, T{7});
            buf[pos] = std::numeric_limits<T>::min();
            verify_minmax_all_kernels(buf.get(), n);

            std::fill_n(buf.get(), n, T{-7});
            buf[pos] = std::numeric_limits<T>::max();
            verify_minmax_all_kernels(buf.get(), n);
        }
    }
}

TEST(RangeScanTest, minmax_int32_comprehensive) {
    run_minmax_suite<int32_t>(0x32323232ULL);
}

TEST(RangeScanTest, minmax_int64_comprehensive) {
    run_minmax_suite<int64_t>(0x64646464ULL);
}

} // namespace starrocks
