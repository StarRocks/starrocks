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

#pragma once

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string>
#include <string_view>

#if defined(__AVX2__)
#include <immintrin.h>
#elif defined(__SSE2__)
#include <emmintrin.h>
#elif defined(__ARM_NEON) && defined(__aarch64__) && !defined(__AARCH64EB__)
#include <arm_neon.h>
#endif

namespace starrocks {

// Self-contained, precomputed 3-anchor SIMD multi-byte delimiter searcher for CSVReader.
// Precomputes three anchor bytes (first, last, and a discriminating interior byte) once at
// reader construction so repeated field/row delimiter lookups avoid glibc memmem()'s per-call
// stack shift-table setup and run vectorized on x86_64 (AVX2 / SSE2) and ARM64 (NEON).
//
// Strict bounds guarantee: never reads past haystack + haystack_len (no page-safety
// assumptions), so it is safe under ASAN/MSAN and across arbitrary buffer alignments.
class CSVDelimiterSearcher {
public:
    CSVDelimiterSearcher() = default;

    explicit CSVDelimiterSearcher(std::string_view needle) { reset(needle); }

    void reset(std::string_view needle) {
        _needle.assign(needle);
        _len = _needle.size();
        if (_len == 0) {
            _first = 0;
            _last = 0;
            _mid = 0;
            _mid_pos = 0;
            return;
        }
        _first = static_cast<uint8_t>(_needle[0]);
        _last = static_cast<uint8_t>(_needle[_len - 1]);
        if (_len <= 2) {
            _mid_pos = 0;
            _mid = _first;
            return;
        }
        // Pick the middle-most interior byte distinct from both _first and _last so
        // shared-prefix/symmetric delimiters (e.g. "|^col+|" vs "|^delim+|") discriminate
        // immediately on the first SIMD anchor check.
        const size_t center = _len / 2;
        _mid_pos = center;
        for (size_t d = 0; d < _len; ++d) {
            if (center + d <= _len - 2) {
                const uint8_t b = static_cast<uint8_t>(_needle[center + d]);
                if (b != _first && b != _last) {
                    _mid_pos = center + d;
                    break;
                }
            }
            if (d > 0 && center >= d + 1) {
                const uint8_t b = static_cast<uint8_t>(_needle[center - d]);
                if (b != _first && b != _last) {
                    _mid_pos = center - d;
                    break;
                }
            }
        }
        _mid = static_cast<uint8_t>(_needle[_mid_pos]);
    }

    size_t size() const { return _len; }

    const char* find(const char* haystack, size_t haystack_len) const {
        if (_len == 0) {
            return haystack;
        }
        if (haystack_len < _len) {
            return nullptr;
        }
        if (_len == 1) {
            return static_cast<const char*>(std::memchr(haystack, _first, haystack_len));
        }

        const char* p = haystack;
        const char* const end = haystack + haystack_len;
        const size_t tail_span = _len - 1;

#if defined(__AVX2__)
        if (static_cast<size_t>(end - p) >= 32 + tail_span) {
            const __m256i v_first = _mm256_set1_epi8(static_cast<char>(_first));
            const __m256i v_mid = _mm256_set1_epi8(static_cast<char>(_mid));
            const __m256i v_last = _mm256_set1_epi8(static_cast<char>(_last));
            while (static_cast<size_t>(end - p) >= 32 + tail_span) {
                const __m256i b0 = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(p));
                const __m256i bm = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(p + _mid_pos));
                const __m256i bl = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(p + tail_span));
                const __m256i eq =
                        _mm256_and_si256(_mm256_and_si256(_mm256_cmpeq_epi8(b0, v_first), _mm256_cmpeq_epi8(bm, v_mid)),
                                         _mm256_cmpeq_epi8(bl, v_last));
                uint32_t mask = static_cast<uint32_t>(_mm256_movemask_epi8(eq));
                while (mask != 0) {
                    const unsigned idx = static_cast<unsigned>(__builtin_ctz(mask));
                    if (_verify_candidate(p + idx)) {
                        return p + idx;
                    }
                    mask &= (mask - 1);
                }
                p += 32;
            }
        }
        if (static_cast<size_t>(end - p) >= 16 + tail_span) {
            const __m128i v_first = _mm_set1_epi8(static_cast<char>(_first));
            const __m128i v_mid = _mm_set1_epi8(static_cast<char>(_mid));
            const __m128i v_last = _mm_set1_epi8(static_cast<char>(_last));
            const __m128i b0 = _mm_loadu_si128(reinterpret_cast<const __m128i*>(p));
            const __m128i bm = _mm_loadu_si128(reinterpret_cast<const __m128i*>(p + _mid_pos));
            const __m128i bl = _mm_loadu_si128(reinterpret_cast<const __m128i*>(p + tail_span));
            const __m128i eq = _mm_and_si128(_mm_and_si128(_mm_cmpeq_epi8(b0, v_first), _mm_cmpeq_epi8(bm, v_mid)),
                                             _mm_cmpeq_epi8(bl, v_last));
            uint32_t mask = static_cast<uint32_t>(_mm_movemask_epi8(eq));
            while (mask != 0) {
                const unsigned idx = static_cast<unsigned>(__builtin_ctz(mask));
                if (_verify_candidate(p + idx)) {
                    return p + idx;
                }
                mask &= (mask - 1);
            }
            p += 16;
        }
#elif defined(__SSE2__)
        if (static_cast<size_t>(end - p) >= 16 + tail_span) {
            const __m128i v_first = _mm_set1_epi8(static_cast<char>(_first));
            const __m128i v_mid = _mm_set1_epi8(static_cast<char>(_mid));
            const __m128i v_last = _mm_set1_epi8(static_cast<char>(_last));
            while (static_cast<size_t>(end - p) >= 16 + tail_span) {
                const __m128i b0 = _mm_loadu_si128(reinterpret_cast<const __m128i*>(p));
                const __m128i bm = _mm_loadu_si128(reinterpret_cast<const __m128i*>(p + _mid_pos));
                const __m128i bl = _mm_loadu_si128(reinterpret_cast<const __m128i*>(p + tail_span));
                const __m128i eq = _mm_and_si128(_mm_and_si128(_mm_cmpeq_epi8(b0, v_first), _mm_cmpeq_epi8(bm, v_mid)),
                                                 _mm_cmpeq_epi8(bl, v_last));
                uint32_t mask = static_cast<uint32_t>(_mm_movemask_epi8(eq));
                while (mask != 0) {
                    const unsigned idx = static_cast<unsigned>(__builtin_ctz(mask));
                    if (_verify_candidate(p + idx)) {
                        return p + idx;
                    }
                    mask &= (mask - 1);
                }
                p += 16;
            }
        }
#elif defined(__ARM_NEON) && defined(__aarch64__) && !defined(__AARCH64EB__)
        // Future ARM64 optimization notes:
        // - PMULL (vmull_p64) is carryless multiply in GF(2); it does not accelerate v1 3-anchor
        //   equality or NEON movemask (vshrn_n_u16 already extracts a 16-lane nibble mask in 1
        //   instruction), though PMULL prefix-XOR would benefit a future v2 (enclose != 0) path.
        // - SVE/SVE2 chained predicated svcmpeq_n_u8 (with SVE2.1 PMOV on the hit path) is a
        //   candidate for future evaluation on 256-bit+ VL / ARMv9.4+ cores. Note that SVE2 MATCH
        //   is a set-membership disjunction rather than a 3-anchor conjunction, and on 128-bit VL
        //   cores (e.g. Neoverse V2 / Graviton4 / Axion) 2x-unrolled NEON saturates all 4 ASIMD
        //   pipes without predicate-pipe serialization.
        if (static_cast<size_t>(end - p) >= 16 + tail_span) {
            const uint8x16_t v_first = vdupq_n_u8(_first);
            const uint8x16_t v_mid = vdupq_n_u8(_mid);
            const uint8x16_t v_last = vdupq_n_u8(_last);

            auto check_neon_mask = [&](const char* base, uint8x16_t eq) -> const char* {
                uint64_t mask = vget_lane_u64(vreinterpret_u64_u8(vshrn_n_u16(vreinterpretq_u16_u8(eq), 4)), 0);
                while (mask != 0) {
                    const unsigned idx = static_cast<unsigned>(__builtin_ctzll(mask) >> 2);
                    if (_verify_candidate(base + idx)) {
                        return base + idx;
                    }
                    mask &= ~(0xFULL << (idx * 4));
                }
                return nullptr;
            };

            // 2x-unrolled 32B fast loop: amortizes horizontal vmaxvq_u32 reject over 32 bytes.
            const size_t mid_pos = _mid_pos;
            while (static_cast<size_t>(end - p) >= 32 + tail_span) {
                const uint8_t* up = reinterpret_cast<const uint8_t*>(p);
                const uint8_t* um = up + mid_pos;
                const uint8_t* ul = up + tail_span;
                const uint8x16_t eq0 =
                        vandq_u8(vandq_u8(vceqq_u8(vld1q_u8(up), v_first), vceqq_u8(vld1q_u8(um), v_mid)),
                                 vceqq_u8(vld1q_u8(ul), v_last));
                const uint8x16_t eq1 =
                        vandq_u8(vandq_u8(vceqq_u8(vld1q_u8(up + 16), v_first), vceqq_u8(vld1q_u8(um + 16), v_mid)),
                                 vceqq_u8(vld1q_u8(ul + 16), v_last));
                if (__builtin_expect(vmaxvq_u32(vreinterpretq_u32_u8(vorrq_u8(eq0, eq1))) != 0, 0)) {
                    if (const char* hit = check_neon_mask(p, eq0); hit != nullptr) {
                        return hit;
                    }
                    if (const char* hit = check_neon_mask(p + 16, eq1); hit != nullptr) {
                        return hit;
                    }
                }
                p += 32;
            }
            if (static_cast<size_t>(end - p) >= 16 + tail_span) {
                const uint8_t* up = reinterpret_cast<const uint8_t*>(p);
                const uint8x16_t eq =
                        vandq_u8(vandq_u8(vceqq_u8(vld1q_u8(up), v_first), vceqq_u8(vld1q_u8(up + mid_pos), v_mid)),
                                 vceqq_u8(vld1q_u8(up + tail_span), v_last));
                if (__builtin_expect(vmaxvq_u32(vreinterpretq_u32_u8(eq)) != 0, 0)) {
                    if (const char* hit = check_neon_mask(p, eq); hit != nullptr) {
                        return hit;
                    }
                }
                p += 16;
            }
        }
#endif

        // Scalar tail & portable fallback: strictly bounded to [p, end - _len].
        const char* const max_start = end - _len;
        while (p <= max_start) {
            const char* cand = static_cast<const char*>(std::memchr(p, _first, static_cast<size_t>(max_start - p + 1)));
            if (cand == nullptr) {
                return nullptr;
            }
            if (static_cast<uint8_t>(cand[tail_span]) == _last && static_cast<uint8_t>(cand[_mid_pos]) == _mid &&
                _verify_candidate(cand)) {
                return cand;
            }
            p = cand + 1;
        }
        return nullptr;
    }

private:
    static inline uint16_t _load_u16(const char* p) {
        uint16_t v;
        std::memcpy(&v, p, sizeof(v));
        return v;
    }

    static inline uint32_t _load_u32(const char* p) {
        uint32_t v;
        std::memcpy(&v, p, sizeof(v));
        return v;
    }

    static inline uint64_t _load_u64(const char* p) {
        uint64_t v;
        std::memcpy(&v, p, sizeof(v));
        return v;
    }

    // Call-free inline interior comparison: avoids calling memcmp@plt inside the SIMD loop.
    // On AArch64, no 128-bit vector register is callee-saved, so any function call inside the
    // NEON loop forces GCC to spill/reload v_first/v_mid/v_last and eq1 on every 32B iteration.
    inline bool _verify_candidate(const char* cand) const {
        if (_len <= 3) {
            // For len == 2, first & last are checked; for len == 3, first, mid (idx 1), & last are checked.
            return true;
        }
        const char* a = cand + 1;
        const char* b = _needle.data() + 1;
        const size_t n = _len - 2;
        if (n < 4) {
            return _load_u16(a) == _load_u16(b) && _load_u16(a + n - 2) == _load_u16(b + n - 2);
        }
        if (n < 8) {
            return _load_u32(a) == _load_u32(b) && _load_u32(a + n - 4) == _load_u32(b + n - 4);
        }
        for (size_t i = 0; i + 8 <= n; i += 8) {
            if (_load_u64(a + i) != _load_u64(b + i)) {
                return false;
            }
        }
        return _load_u64(a + n - 8) == _load_u64(b + n - 8);
    }

    std::string _needle;
    size_t _len = 0;
    uint8_t _first = 0;
    uint8_t _last = 0;
    uint8_t _mid = 0;
    size_t _mid_pos = 0;
};

} // namespace starrocks
