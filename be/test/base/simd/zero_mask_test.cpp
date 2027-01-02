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

#include "base/simd/zero_mask.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <limits>
#include <memory>
#include <random>
#include <vector>

namespace starrocks {

namespace {

constexpr uint32_t kCanary = 0xDEADBEEFu;

std::vector<uint8_t> make_fill_oracle(const std::vector<uint32_t>& src) {
    std::vector<uint8_t> expected(src.size());
    for (size_t i = 0; i < src.size(); ++i) {
        expected[i] = (src[i] == 0) ? 1 : 0;
    }
    return expected;
}

void verify_fill_all_kernels(const std::vector<uint32_t>& src) {
    const size_t n = src.size();
    const auto expected = make_fill_oracle(src);

    // Public dispatcher (exact-size allocation to catch any OOB read/write under ASan).
    {
        std::unique_ptr<uint32_t[]> src_buf(new uint32_t[n]);
        std::unique_ptr<uint8_t[]> dst_buf(new uint8_t[n + 1]);
        std::copy(src.begin(), src.end(), src_buf.get());
        std::fill_n(dst_buf.get(), n, static_cast<uint8_t>(0xAA));
        dst_buf[n] = 0x5A;

        SIMD::fill_zero_mask_u32(src_buf.get(), dst_buf.get(), n);
        ASSERT_EQ(dst_buf[n], static_cast<uint8_t>(0x5A)) << "canary overwritten for n=" << n;
        for (size_t i = 0; i < n; ++i) {
            ASSERT_EQ(dst_buf[i], expected[i]) << "public mismatch at i=" << i << " n=" << n;
        }
    }

    // Explicit scalar kernel.
    {
        std::vector<uint8_t> dst(n + 1, 0xAA);
        dst[n] = 0x5A;
        SIMD::detail::fill_zero_mask_u32_scalar(src.data(), dst.data(), n);
        ASSERT_EQ(dst[n], static_cast<uint8_t>(0x5A));
        for (size_t i = 0; i < n; ++i) {
            ASSERT_EQ(dst[i], expected[i]) << "scalar mismatch at i=" << i << " n=" << n;
        }
    }

#if defined(__GNUC__) && defined(__x86_64__)
    if (__builtin_cpu_supports("avx2")) {
        std::vector<uint8_t> dst(n + 1, 0xAA);
        dst[n] = 0x5A;
        SIMD::detail::fill_zero_mask_u32_avx2(src.data(), dst.data(), n);
        ASSERT_EQ(dst[n], static_cast<uint8_t>(0x5A));
        for (size_t i = 0; i < n; ++i) {
            ASSERT_EQ(dst[i], expected[i]) << "avx2 mismatch at i=" << i << " n=" << n;
        }
    }
#elif defined(__ARM_NEON) && defined(__aarch64__)
    {
        std::vector<uint8_t> dst(n + 1, 0xAA);
        dst[n] = 0x5A;
        SIMD::detail::fill_zero_mask_u32_neon(src.data(), dst.data(), n);
        ASSERT_EQ(dst[n], static_cast<uint8_t>(0x5A));
        for (size_t i = 0; i < n; ++i) {
            ASSERT_EQ(dst[i], expected[i]) << "neon mismatch at i=" << i << " n=" << n;
        }
    }
#endif
}

template <typename ExtractFn>
void verify_extract_single_and_paginated(ExtractFn fn, const char* label, const std::vector<uint8_t>& src, size_t start,
                                         size_t end, size_t max_out) {
    // Reference single call from scalar oracle.
    std::vector<uint32_t> oracle_out(max_out + 1, kCanary);
    size_t oracle_next = std::numeric_limits<size_t>::max();
    const size_t oracle_count =
            SIMD::detail::extract_zero_indices_scalar(src.data(), start, end, oracle_out.data(), max_out, &oracle_next);

    // Candidate single call with exact-size src copy and tight canary guard after min(max_out, range_len).
    const size_t range_len = (start < end) ? (end - start) : 0;
    const size_t cap = std::min(max_out, range_len);
    std::unique_ptr<uint8_t[]> src_buf(new uint8_t[src.size()]);
    std::copy(src.begin(), src.end(), src_buf.get());
    std::unique_ptr<uint32_t[]> out(new uint32_t[cap + 1]);
    std::fill_n(out.get(), cap + 1, kCanary);
    size_t next_pos = std::numeric_limits<size_t>::max();
    const size_t count = fn(src_buf.get(), start, end, out.get(), max_out, &next_pos);

    ASSERT_EQ(count, oracle_count) << label << " start=" << start << " end=" << end << " max_out=" << max_out;
    ASSERT_EQ(next_pos, oracle_next) << label << " start=" << start << " end=" << end << " max_out=" << max_out;
    ASSERT_EQ(out[cap], kCanary) << label << " canary overwritten! cap=" << cap << " max_out=" << max_out;
    for (size_t i = 0; i < count; ++i) {
        ASSERT_EQ(out[i], oracle_out[i]) << label << " idx=" << i << " max_out=" << max_out;
    }

    // Full pagination loop over [start, end) when max_out > 0 and start < end.
    if (max_out > 0 && start < end) {
        std::vector<uint32_t> expected_all;
        for (size_t i = start; i < end; ++i) {
            if (src[i] == 0) {
                expected_all.push_back(static_cast<uint32_t>(i));
            }
        }

        std::vector<uint32_t> actual_all;
        size_t pos = start;
        size_t steps = 0;
        while (pos < end) {
            std::vector<uint32_t> chunk(max_out + 1, kCanary);
            size_t next = pos;
            const size_t got = fn(src_buf.get(), pos, end, chunk.data(), max_out, &next);
            ASSERT_LE(got, max_out) << label;
            ASSERT_EQ(chunk[max_out], kCanary) << label << " pagination canary overwritten!";
            ASSERT_GT(next, pos) << label << " pagination did not advance from pos=" << pos;
            ASSERT_LE(next, end) << label << " next_pos exceeded end";
            actual_all.insert(actual_all.end(), chunk.begin(), chunk.begin() + got);
            pos = next;
            ++steps;
            ASSERT_LE(steps, (end - start) + 2) << label << " infinite pagination loop";
        }
        ASSERT_EQ(pos, end) << label;
        ASSERT_EQ(actual_all, expected_all) << label << " paginated output mismatch, max_out=" << max_out;
    }
}

void verify_extract_all_kernels(const std::vector<uint8_t>& src, size_t start, size_t end, size_t max_out) {
    verify_extract_single_and_paginated(SIMD::extract_zero_indices, "public", src, start, end, max_out);
    verify_extract_single_and_paginated(SIMD::detail::extract_zero_indices_scalar, "scalar", src, start, end, max_out);
#if defined(__GNUC__) && defined(__x86_64__)
    if (__builtin_cpu_supports("avx2")) {
        verify_extract_single_and_paginated(SIMD::detail::extract_zero_indices_avx2, "avx2", src, start, end, max_out);
    }
#elif defined(__ARM_NEON) && defined(__aarch64__)
    verify_extract_single_and_paginated(SIMD::detail::extract_zero_indices_neon, "neon", src, start, end, max_out);
#endif
}

std::vector<uint8_t> make_density_bytes(size_t n, int zero_pct, uint64_t seed) {
    static constexpr uint8_t kNonZeroValues[] = {1, 2, 127, 255};
    std::mt19937_64 rng(seed);
    std::vector<uint8_t> data(n);
    for (size_t i = 0; i < n; ++i) {
        if (zero_pct == 0) {
            data[i] = kNonZeroValues[i % 4];
        } else if (zero_pct == 100) {
            data[i] = 0;
        } else if (static_cast<int>(rng() % 100) < zero_pct) {
            data[i] = 0;
        } else {
            data[i] = kNonZeroValues[rng() % 4];
        }
    }
    return data;
}

} // namespace

TEST(ZeroMaskTest, FillZeroMaskU32EmptyAndNull) {
    SIMD::fill_zero_mask_u32(nullptr, nullptr, 0);
    SIMD::detail::fill_zero_mask_u32_scalar(nullptr, nullptr, 0);
#if defined(__GNUC__) && defined(__x86_64__)
    if (__builtin_cpu_supports("avx2")) {
        SIMD::detail::fill_zero_mask_u32_avx2(nullptr, nullptr, 0);
    }
#endif
}

TEST(ZeroMaskTest, FillZeroMaskU32SizesAndDensities) {
    const size_t sizes[] = {0, 1, 7, 8, 15, 16, 17, 31, 32, 33, 63, 64, 65, 100, 4096, 4097};
    const int densities[] = {0, 1, 50, 99, 100};
    const uint32_t nonzeros[] = {1u, 2u, 127u, 255u, 0x7FFFFFFFu, 0x80000000u, 0xFFFFFFFFu};

    std::mt19937_64 rng(20261224);
    for (size_t n : sizes) {
        for (int pct : densities) {
            std::vector<uint32_t> src(n);
            for (size_t i = 0; i < n; ++i) {
                if (pct == 0) {
                    src[i] = nonzeros[i % 7];
                } else if (pct == 100) {
                    src[i] = 0;
                } else if (static_cast<int>(rng() % 100) < pct) {
                    src[i] = 0;
                } else {
                    src[i] = nonzeros[rng() % 7];
                }
            }
            verify_fill_all_kernels(src);
        }
    }
}

TEST(ZeroMaskTest, FillZeroMaskU32EverySingleLanePosition) {
    // Verify lane permutation ordering by placing a single zero (and single non-zero) at every position in [0, 65).
    for (size_t pos = 0; pos < 65; ++pos) {
        std::vector<uint32_t> single_zero(65, 0x12345678u);
        single_zero[pos] = 0;
        verify_fill_all_kernels(single_zero);

        std::vector<uint32_t> single_nonzero(65, 0);
        single_nonzero[pos] = 0x80000000u;
        verify_fill_all_kernels(single_nonzero);
    }
}

TEST(ZeroMaskTest, ExtractZeroIndicesEdgeCases) {
    size_t next_pos = 999;
    // Empty range / start >= end / max_out == 0 with nullptr pointers.
    EXPECT_EQ(0u, SIMD::extract_zero_indices(nullptr, 0, 0, nullptr, 0, &next_pos));
    EXPECT_EQ(0u, next_pos);

    EXPECT_EQ(0u, SIMD::extract_zero_indices(nullptr, 10, 10, nullptr, 4096, &next_pos));
    EXPECT_EQ(10u, next_pos);

    EXPECT_EQ(0u, SIMD::extract_zero_indices(nullptr, 15, 5, nullptr, 4096, &next_pos));
    EXPECT_EQ(15u, next_pos);

    std::vector<uint8_t> zeros(64, 0);
    EXPECT_EQ(0u, SIMD::extract_zero_indices(zeros.data(), 7, 64, nullptr, 0, &next_pos));
    EXPECT_EQ(7u, next_pos);

    // Explicit scalar & AVX2 edge checks.
    EXPECT_EQ(0u, SIMD::detail::extract_zero_indices_scalar(zeros.data(), 7, 64, nullptr, 0, &next_pos));
    EXPECT_EQ(7u, next_pos);
#if defined(__GNUC__) && defined(__x86_64__)
    if (__builtin_cpu_supports("avx2")) {
        EXPECT_EQ(0u, SIMD::detail::extract_zero_indices_avx2(zeros.data(), 7, 64, nullptr, 0, &next_pos));
        EXPECT_EQ(7u, next_pos);
        EXPECT_EQ(0u, SIMD::detail::extract_zero_indices_avx2(nullptr, 15, 5, nullptr, 4096, &next_pos));
        EXPECT_EQ(15u, next_pos);
    }
#endif

    // Huge max_out (SIZE_MAX) must not overflow max_out - match_count check.
    std::vector<uint32_t> out(65, kCanary);
    EXPECT_EQ(64u, SIMD::extract_zero_indices(zeros.data(), 0, 64, out.data(), std::numeric_limits<size_t>::max(),
                                              &next_pos));
    EXPECT_EQ(64u, next_pos);
    EXPECT_EQ(out[64], kCanary);
}

TEST(ZeroMaskTest, ExtractZeroIndicesSizesAndMaxOutBoundaries) {
    const size_t sizes[] = {0, 1, 7, 8, 15, 16, 17, 31, 32, 33, 63, 64, 65, 100, 4096, 4097};
    const size_t max_outs[] = {0, 1, 15, 16, 31, 32, 33, 64, 4096};
    const int densities[] = {0, 1, 50, 99, 100};

    uint64_t seed = 1000;
    for (size_t n : sizes) {
        for (int pct : densities) {
            const auto src = make_density_bytes(n, pct, ++seed);
            for (size_t max_out : max_outs) {
                verify_extract_all_kernels(src, 0, n, max_out);
            }
        }
    }
}

TEST(ZeroMaskTest, ExtractZeroIndicesSF100Boundary4096And4097) {
    // Exact SF100 4096/4097 case: SIMD loop exits with match_count == max_out while more zeros remain.
    {
        std::vector<uint8_t> all_zeros(4097, 0);
        verify_extract_all_kernels(all_zeros, 0, 4097, 4096);
        verify_extract_all_kernels(all_zeros, 1, 4097, 4096);
    }

    // 4096 zeros in first 4096 + 1 more zero after a non-zero gap, plus partial block hitting max_out mid-vector.
    for (size_t extra_pos : {size_t{4096}, size_t{4097}, size_t{4127}, size_t{4128}, size_t{4200}}) {
        std::vector<uint8_t> src(extra_pos + 10, 1);
        for (size_t i = 0; i < 4096; ++i) {
            src[i] = 0;
        }
        src[extra_pos] = 0;
        verify_extract_all_kernels(src, 0, src.size(), 4096);
    }

    // Partial 32-byte block where mask != 0xFFFFFFFFu AND hits max_out mid-mask (e.g., max_out = 31 or 33 or 4096).
    for (size_t max_out : {size_t{1}, size_t{15}, size_t{16}, size_t{31}, size_t{32}, size_t{33}, size_t{4096}}) {
        std::vector<uint8_t> alternating(4200, 1);
        for (size_t i = 0; i < alternating.size(); i += 2) {
            alternating[i] = 0;
        }
        verify_extract_all_kernels(alternating, 0, alternating.size(), max_out);
        verify_extract_all_kernels(alternating, 3, alternating.size(), max_out);
        verify_extract_all_kernels(alternating, 31, alternating.size(), max_out);
        verify_extract_all_kernels(alternating, 33, alternating.size(), max_out);
    }
}

TEST(ZeroMaskTest, ExtractZeroIndicesNonZeroByteValues) {
    // Ensure non-zero byte values (1, 2, 127, 128, 255) are never mistaken for 0 (e.g., signed char issues).
    std::vector<uint8_t> src(256);
    for (size_t i = 0; i < 256; ++i) {
        src[i] = static_cast<uint8_t>(i);
    }
    verify_extract_all_kernels(src, 0, 256, 4096);
    verify_extract_all_kernels(src, 0, 256, 1);
    verify_extract_all_kernels(src, 1, 256, 4096);
}

TEST(ZeroMaskTest, ExtractZeroIndicesTailAfterSparseNearMaxOut) {
    // Hit max_out - 5, followed by a long non-zero gap, then zeros in SIMD block and scalar tail.
    std::vector<uint8_t> src(1024, 1);
    for (size_t i = 0; i < 60; ++i) {
        src[i] = 0;
    }
    src[500] = 0;
    src[515] = 0;
    src[516] = 0;
    src[1000] = 0;
    src[1020] = 0;
    src[1023] = 0;
    verify_extract_all_kernels(src, 0, src.size(), 64);
    verify_extract_all_kernels(src, 0, src.size(), 62);
    verify_extract_all_kernels(src, 0, src.size(), 63);
}

} // namespace starrocks
