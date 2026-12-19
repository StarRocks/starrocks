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

#include <algorithm>
#include <cstdint>
#include <limits>
#include <type_traits>

#include "base/simd/multi_version.h"

namespace starrocks {

// ============================================================================
// Trivial std::fill_n wrappers. The compiler emits an AVX2 / AVX-512 / NEON
// broadcast-store sequence from these at -O3; no hand-rolled SIMD variant.
// ============================================================================

inline void simd_fill_int16(int16_t* __restrict dst, int16_t value, int32_t count) {
    std::fill_n(dst, count, value);
}

inline void simd_fill_int32(int32_t* __restrict dst, int32_t value, int32_t count) {
    std::fill_n(dst, count, value);
}

// ============================================================================
// Scalar fallbacks. Kept file-local in each TU that includes this header so
// callers and unit tests can exercise the scalar path directly without going
// through the dispatcher. The dispatcher in rle_simd.cpp also calls its own
// file-local copy.
// ============================================================================

MFV_AUTOVEC_STATIC(void simd_minmax_int32_default(const int32_t* __restrict data, int32_t count, int32_t& out_min,
                                                  int32_t& out_max) {
    // Reduce into locals so the compiler can hoist running min/max into
    // registers; writing to the reference parameters in the loop blocks
    // auto-vectorisation because `data` may alias `&out_min`/`&out_max`.
    int32_t local_min = std::numeric_limits<int32_t>::max();
    int32_t local_max = std::numeric_limits<int32_t>::min();
    for (int32_t i = 0; i < count; ++i) {
        local_min = std::min(local_min, data[i]);
        local_max = std::max(local_max, data[i]);
    }
    out_min = local_min;
    out_max = local_max;
})

MFV_AUTOVEC_STATIC(void simd_minmax_uint32_default(const uint32_t* __restrict data, int32_t count, uint32_t& out_min,
                                                   uint32_t& out_max) {
    uint32_t local_min = std::numeric_limits<uint32_t>::max();
    uint32_t local_max = std::numeric_limits<uint32_t>::min();
    for (int32_t i = 0; i < count; ++i) {
        local_min = std::min(local_min, data[i]);
        local_max = std::max(local_max, data[i]);
    }
    out_min = local_min;
    out_max = local_max;
})

MFV_AUTOVEC_STATIC(void simd_dict_gather_int32_default(int32_t* __restrict dest, const int32_t* __restrict dict,
                                                       const uint32_t* __restrict indices, int32_t count) {
    int32_t i = 0;
    if (count >= 4) {
        for (; i <= count - 4; i += 4) {
            const uint32_t idx0 = indices[i];
            const uint32_t idx1 = indices[i + 1];
            const uint32_t idx2 = indices[i + 2];
            const uint32_t idx3 = indices[i + 3];
            const int32_t v0 = dict[idx0];
            const int32_t v1 = dict[idx1];
            const int32_t v2 = dict[idx2];
            const int32_t v3 = dict[idx3];
            dest[i] = v0;
            dest[i + 1] = v1;
            dest[i + 2] = v2;
            dest[i + 3] = v3;
        }
    }
    for (; i < count; ++i) dest[i] = dict[indices[i]];
})

MFV_AUTOVEC_STATIC(void simd_dict_gather_int64_default(int64_t* __restrict dest, const int64_t* __restrict dict,
                                                       const uint32_t* __restrict indices, int32_t count) {
    int32_t i = 0;
    if (count >= 4) {
        for (; i <= count - 4; i += 4) {
            const uint32_t idx0 = indices[i];
            const uint32_t idx1 = indices[i + 1];
            const uint32_t idx2 = indices[i + 2];
            const uint32_t idx3 = indices[i + 3];
            const int64_t v0 = dict[idx0];
            const int64_t v1 = dict[idx1];
            const int64_t v2 = dict[idx2];
            const int64_t v3 = dict[idx3];
            dest[i] = v0;
            dest[i + 1] = v1;
            dest[i + 2] = v2;
            dest[i + 3] = v3;
        }
    }
    for (; i < count; ++i) dest[i] = dict[indices[i]];
})

MFV_AUTOVEC_STATIC(void simd_dict_gather_float_default(float* __restrict dest, const float* __restrict dict,
                                                       const uint32_t* __restrict indices, int32_t count) {
    int32_t i = 0;
    if (count >= 4) {
        for (; i <= count - 4; i += 4) {
            const uint32_t idx0 = indices[i];
            const uint32_t idx1 = indices[i + 1];
            const uint32_t idx2 = indices[i + 2];
            const uint32_t idx3 = indices[i + 3];
            const float v0 = dict[idx0];
            const float v1 = dict[idx1];
            const float v2 = dict[idx2];
            const float v3 = dict[idx3];
            dest[i] = v0;
            dest[i + 1] = v1;
            dest[i + 2] = v2;
            dest[i + 3] = v3;
        }
    }
    for (; i < count; ++i) dest[i] = dict[indices[i]];
})

MFV_AUTOVEC_STATIC(void simd_dict_gather_double_default(double* __restrict dest, const double* __restrict dict,
                                                        const uint32_t* __restrict indices, int32_t count) {
    int32_t i = 0;
    if (count >= 4) {
        for (; i <= count - 4; i += 4) {
            const uint32_t idx0 = indices[i];
            const uint32_t idx1 = indices[i + 1];
            const uint32_t idx2 = indices[i + 2];
            const uint32_t idx3 = indices[i + 3];
            const double v0 = dict[idx0];
            const double v1 = dict[idx1];
            const double v2 = dict[idx2];
            const double v3 = dict[idx3];
            dest[i] = v0;
            dest[i + 1] = v1;
            dest[i + 2] = v2;
            dest[i + 3] = v3;
        }
    }
    for (; i < count; ++i) dest[i] = dict[indices[i]];
})

MFV_AUTOVEC_STATIC(void simd_widen_int8_to_int32_default(int32_t* __restrict dest, const int8_t* __restrict src,
                                                         int32_t count) {
    for (int32_t i = 0; i < count; ++i) dest[i] = static_cast<int32_t>(src[i]);
})

MFV_AUTOVEC_STATIC(void simd_widen_int16_to_int32_default(int32_t* __restrict dest, const int16_t* __restrict src,
                                                          int32_t count) {
    for (int32_t i = 0; i < count; ++i) dest[i] = static_cast<int32_t>(src[i]);
})

// ============================================================================
// Public dispatchers and target-specific kernels. Implementations live in
// rle_simd.cpp so intrinsic headers stay out of the inclusion graph for callers.
// ============================================================================

#if defined(__x86_64__)
void simd_minmax_int32_avx2(const int32_t* __restrict data, int32_t count, int32_t& out_min, int32_t& out_max);
void simd_minmax_int32_avx512(const int32_t* __restrict data, int32_t count, int32_t& out_min, int32_t& out_max);
void simd_minmax_uint32_avx2(const uint32_t* __restrict data, int32_t count, uint32_t& out_min, uint32_t& out_max);
void simd_minmax_uint32_avx512(const uint32_t* __restrict data, int32_t count, uint32_t& out_min, uint32_t& out_max);
void simd_widen_int8_to_int32_avx2(int32_t* __restrict dest, const int8_t* __restrict src, int32_t count);
void simd_widen_int8_to_int32_avx512(int32_t* __restrict dest, const int8_t* __restrict src, int32_t count);
void simd_widen_int16_to_int32_avx2(int32_t* __restrict dest, const int16_t* __restrict src, int32_t count);
void simd_widen_int16_to_int32_avx512(int32_t* __restrict dest, const int16_t* __restrict src, int32_t count);
#endif

void simd_minmax_int32(const int32_t* __restrict data, int32_t count, int32_t& out_min, int32_t& out_max);
void simd_minmax_uint32(const uint32_t* __restrict data, int32_t count, uint32_t& out_min, uint32_t& out_max);

void simd_dict_gather_int32(int32_t* __restrict dest, const int32_t* __restrict dict,
                            const uint32_t* __restrict indices, int32_t count);
void simd_dict_gather_int64(int64_t* __restrict dest, const int64_t* __restrict dict,
                            const uint32_t* __restrict indices, int32_t count);
void simd_dict_gather_float(float* __restrict dest, const float* __restrict dict, const uint32_t* __restrict indices,
                            int32_t count);
void simd_dict_gather_double(double* __restrict dest, const double* __restrict dict, const uint32_t* __restrict indices,
                             int32_t count);

void simd_widen_int8_to_int32(int32_t* __restrict dest, const int8_t* __restrict src, int32_t count);
void simd_widen_int16_to_int32(int32_t* __restrict dest, const int16_t* __restrict src, int32_t count);

// ============================================================================
// Generic template wrappers. Keep call sites free of size dispatch; the
// constexpr ladder here either routes to a typed primitive above or falls
// through to a scalar loop the compiler can auto-vectorise.
// ============================================================================

namespace detail {
// Exact-type checks for strict-aliasing-safe reinterpret_cast dispatch.
// Per C++ [basic.lval]/11.3, signed/unsigned counterparts of the same integer type
// (e.g. int32_t and uint32_t, int64_t and uint64_t) may alias each other, whereas
// distinct integral types of the same width (e.g. char32_t, wchar_t, or long long
// vs long on LP64) may not.
template <typename T>
inline constexpr bool kIsExactInt32OrUint32 =
        std::is_same_v<std::remove_cv_t<T>, int32_t> || std::is_same_v<std::remove_cv_t<T>, uint32_t>;

template <typename T>
inline constexpr bool kIsExactInt64OrUint64 =
        std::is_same_v<std::remove_cv_t<T>, int64_t> || std::is_same_v<std::remove_cv_t<T>, uint64_t>;
} // namespace detail

template <typename T>
inline void simd_minmax(const T* __restrict data, int32_t count, T& out_min, T& out_max) {
    using RawT = std::remove_cv_t<T>;
    if constexpr (std::is_same_v<RawT, int32_t>) {
        simd_minmax_int32(data, count, out_min, out_max);
    } else if constexpr (std::is_same_v<RawT, uint32_t>) {
        simd_minmax_uint32(data, count, out_min, out_max);
    } else {
        T mn = std::numeric_limits<T>::max();
        T mx = std::numeric_limits<T>::lowest();
        for (int32_t i = 0; i < count; ++i) {
            mn = std::min(mn, data[i]);
            mx = std::max(mx, data[i]);
        }
        out_min = mn;
        out_max = mx;
    }
}

// dst[i] = dict[indices[i]] for i in [0, count). Indices must be 32-bit and
// already bounds-checked by the caller.
template <typename DstT, typename SrcT, typename IdxT>
inline void simd_dict_gather(DstT* __restrict dst, const SrcT* __restrict dict, const IdxT* __restrict indices,
                             int32_t count) {
    using RawDstT = std::remove_cv_t<DstT>;
    using RawSrcT = std::remove_cv_t<SrcT>;
    if constexpr (detail::kIsExactInt32OrUint32<IdxT>) {
        if constexpr (std::is_same_v<RawDstT, float> && std::is_same_v<RawSrcT, float>) {
            simd_dict_gather_float(dst, dict, reinterpret_cast<const uint32_t*>(indices), count);
            return;
        } else if constexpr (std::is_same_v<RawDstT, double> && std::is_same_v<RawSrcT, double>) {
            simd_dict_gather_double(dst, dict, reinterpret_cast<const uint32_t*>(indices), count);
            return;
        } else if constexpr (detail::kIsExactInt32OrUint32<RawDstT> && detail::kIsExactInt32OrUint32<RawSrcT>) {
            simd_dict_gather_int32(reinterpret_cast<int32_t*>(dst), reinterpret_cast<const int32_t*>(dict),
                                   reinterpret_cast<const uint32_t*>(indices), count);
            return;
        } else if constexpr (detail::kIsExactInt64OrUint64<RawDstT> && detail::kIsExactInt64OrUint64<RawSrcT>) {
            simd_dict_gather_int64(reinterpret_cast<int64_t*>(dst), reinterpret_cast<const int64_t*>(dict),
                                   reinterpret_cast<const uint32_t*>(indices), count);
            return;
        }
    }

    int32_t i = 0;
    if (count >= 4) {
        for (; i <= count - 4; i += 4) {
            const IdxT idx0 = indices[i];
            const IdxT idx1 = indices[i + 1];
            const IdxT idx2 = indices[i + 2];
            const IdxT idx3 = indices[i + 3];
            const DstT v0 = static_cast<DstT>(dict[idx0]);
            const DstT v1 = static_cast<DstT>(dict[idx1]);
            const DstT v2 = static_cast<DstT>(dict[idx2]);
            const DstT v3 = static_cast<DstT>(dict[idx3]);
            dst[i] = v0;
            dst[i + 1] = v1;
            dst[i + 2] = v2;
            dst[i + 3] = v3;
        }
    }
    for (; i < count; ++i) dst[i] = static_cast<DstT>(dict[indices[i]]);
}

} // namespace starrocks
