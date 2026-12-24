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
#include <limits>
#include <type_traits>
#include <utility>

#include "base/hash/unaligned_access.h"
#include "base/simd/string_length_filter.h"
#include "base/string/memcmp.h"
#include "base/string/slice.h"

namespace starrocks {

enum class OffsetStringMatchMode {
    EQUALS,
    NOT_EQUALS,
    STARTS_WITH,
    ENDS_WITH,
};

enum class OffsetStringWriteOp {
    ASSIGN,
    AND,
    OR,
};

namespace detail {

// Dispatches `driver(match_fn)` where `match_fn(const char* cand)` returns true iff
// `cand[0..pat_size)` equals `pat_data[0..pat_size)`.
// Centralizes the 1..32B unaligned word comparator ladder and >32B SIMD interior path
// so callers (const eval, masked/op eval, storage predicate eval) share one implementation.
template <typename DriverFn>
inline decltype(auto) dispatch_pattern_comparator(const char* pat_data, size_t pat_size, DriverFn&& driver) {
    switch (pat_size) {
    case 0:
        return std::forward<DriverFn>(driver)([](const char*) { return true; });
    case 1: {
        const char c0 = pat_data[0];
        return std::forward<DriverFn>(driver)([c0](const char* cand) { return cand[0] == c0; });
    }
    case 2: {
        const uint16_t w16 = unaligned_load<uint16_t>(pat_data);
        return std::forward<DriverFn>(driver)(
                [w16](const char* cand) { return unaligned_load<uint16_t>(cand) == w16; });
    }
    case 3: {
        const uint16_t head16 = unaligned_load<uint16_t>(pat_data);
        const char tail8 = pat_data[2];
        return std::forward<DriverFn>(driver)([head16, tail8](const char* cand) {
            return (unaligned_load<uint16_t>(cand) == head16) && (cand[2] == tail8);
        });
    }
    case 4: {
        const uint32_t w32 = unaligned_load<uint32_t>(pat_data);
        return std::forward<DriverFn>(driver)(
                [w32](const char* cand) { return unaligned_load<uint32_t>(cand) == w32; });
    }
    case 5:
    case 6:
    case 7: {
        const uint32_t head32 = unaligned_load<uint32_t>(pat_data);
        const uint32_t tail32 = unaligned_load<uint32_t>(pat_data + pat_size - 4);
        return std::forward<DriverFn>(driver)([head32, tail32, pat_size](const char* cand) {
            return ((unaligned_load<uint32_t>(cand) ^ head32) |
                    (unaligned_load<uint32_t>(cand + pat_size - 4) ^ tail32)) == 0;
        });
    }
    case 8: {
        const uint64_t w64 = unaligned_load<uint64_t>(pat_data);
        return std::forward<DriverFn>(driver)(
                [w64](const char* cand) { return unaligned_load<uint64_t>(cand) == w64; });
    }
    case 9:
    case 10:
    case 11:
    case 12:
    case 13:
    case 14:
    case 15:
    case 16: {
        const uint64_t head64 = unaligned_load<uint64_t>(pat_data);
        const uint64_t tail64 = unaligned_load<uint64_t>(pat_data + pat_size - 8);
        return std::forward<DriverFn>(driver)([head64, tail64, pat_size](const char* cand) {
            return ((unaligned_load<uint64_t>(cand) ^ head64) |
                    (unaligned_load<uint64_t>(cand + pat_size - 8) ^ tail64)) == 0;
        });
    }
    case 17:
    case 18:
    case 19:
    case 20:
    case 21:
    case 22:
    case 23:
    case 24: {
        const uint64_t head64 = unaligned_load<uint64_t>(pat_data);
        const uint64_t tail64 = unaligned_load<uint64_t>(pat_data + pat_size - 8);
        const uint64_t mid64 = unaligned_load<uint64_t>(pat_data + 8);
        return std::forward<DriverFn>(driver)([head64, tail64, mid64, pat_size](const char* cand) {
            return (((unaligned_load<uint64_t>(cand) ^ head64) |
                     (unaligned_load<uint64_t>(cand + pat_size - 8) ^ tail64)) == 0) &&
                   (unaligned_load<uint64_t>(cand + 8) == mid64);
        });
    }
    case 25:
    case 26:
    case 27:
    case 28:
    case 29:
    case 30:
    case 31:
    case 32: {
        const uint64_t head64 = unaligned_load<uint64_t>(pat_data);
        const uint64_t tail64 = unaligned_load<uint64_t>(pat_data + pat_size - 8);
        const uint64_t mid_head64 = unaligned_load<uint64_t>(pat_data + 8);
        const uint64_t mid_tail64 = unaligned_load<uint64_t>(pat_data + pat_size - 16);
        return std::forward<DriverFn>(driver)([head64, tail64, mid_head64, mid_tail64, pat_size](const char* cand) {
            return (((unaligned_load<uint64_t>(cand) ^ head64) |
                     (unaligned_load<uint64_t>(cand + pat_size - 8) ^ tail64)) == 0) &&
                   (((unaligned_load<uint64_t>(cand + 8) ^ mid_head64) |
                     (unaligned_load<uint64_t>(cand + pat_size - 16) ^ mid_tail64)) == 0);
        });
    }
    default: {
        const uint64_t head64 = unaligned_load<uint64_t>(pat_data);
        const uint64_t tail64 = unaligned_load<uint64_t>(pat_data + pat_size - 8);
        return std::forward<DriverFn>(driver)([head64, tail64, pat_data, pat_size](const char* cand) {
            if (((unaligned_load<uint64_t>(cand) ^ head64) |
                 (unaligned_load<uint64_t>(cand + pat_size - 8) ^ tail64)) != 0) {
                return false;
            }
            return SIMD::memequal_interior_gt32(cand, pat_data, pat_size);
        });
    }
    }
}

template <OffsetStringMatchMode Mode>
inline uint32_t compute_len_mask(const uint32_t* offsets32, size_t base, uint32_t pat_len32) {
    if constexpr (Mode == OffsetStringMatchMode::EQUALS || Mode == OffsetStringMatchMode::NOT_EQUALS) {
        return SIMD::length_eq_mask(offsets32, base, pat_len32);
    } else {
        return SIMD::length_in_range_mask(offsets32, base, pat_len32, std::numeric_limits<uint32_t>::max());
    }
}

template <OffsetStringMatchMode Mode>
inline bool row_len_matches(size_t row_len, size_t pat_len) {
    if constexpr (Mode == OffsetStringMatchMode::EQUALS || Mode == OffsetStringMatchMode::NOT_EQUALS) {
        return row_len == pat_len;
    } else {
        return row_len >= pat_len;
    }
}

template <OffsetStringMatchMode Mode, typename OffsetT>
inline const char* make_cand(const char* base_ptr, OffsetT off0, OffsetT off1, size_t pat_len) {
    if constexpr (Mode == OffsetStringMatchMode::ENDS_WITH) {
        return base_ptr + (off1 - pat_len);
    } else {
        return base_ptr + off0;
    }
}

template <OffsetStringMatchMode Mode, typename OffsetT>
inline const char* make_cand(const char* base_ptr, const OffsetT* offset_data, size_t row, size_t pat_len) {
    if constexpr (Mode == OffsetStringMatchMode::ENDS_WITH) {
        return base_ptr + (offset_data[row + 1] - pat_len);
    } else {
        return base_ptr + offset_data[row];
    }
}

template <typename ResultT>
inline void write_mask_bytes(ResultT* __restrict dst, uint32_t mask, size_t width) {
    for (size_t k = 0; k < width; ++k) {
        dst[k] = static_cast<ResultT>((mask >> k) & 1u);
    }
}

template <typename ResultT>
inline void clear_mask_bits(ResultT* __restrict dst, uint32_t mask) {
    while (mask != 0) {
        dst[__builtin_ctz(mask)] = 0;
        mask &= (mask - 1);
    }
}

template <typename ResultT>
inline void set_mask_bits(ResultT* __restrict dst, uint32_t mask) {
    while (mask != 0) {
        dst[__builtin_ctz(mask)] = 1;
        mask &= (mask - 1);
    }
}

// Clears active lanes where `is_null` is non-zero and returns the surviving active mask.
// When all active lanes are null, clears the block with memset (inactive lanes are already 0) and returns 0.
template <typename ResultT>
inline uint32_t clear_active_nulls(ResultT* __restrict dst, const uint8_t* __restrict is_null, size_t width,
                                   uint32_t active) {
    const uint32_t null_mask = SIMD::nonzero_byte_mask_len_width(is_null);
    const uint32_t active_null = active & null_mask;
    if (active_null != 0) {
        if (active_null == active) {
            std::memset(dst, 0, width);
            return 0;
        }
        clear_mask_bits(dst, active_null);
        active &= ~null_mask;
    }
    return active;
}

template <bool ConstantPred, OffsetStringWriteOp WriteOp, bool HasNulls, typename ResultT>
inline void apply_constant_bool_pred(size_t num_rows, ResultT* __restrict dst, const uint8_t* __restrict is_null) {
    if constexpr (!ConstantPred) {
        if constexpr (WriteOp != OffsetStringWriteOp::OR) {
            std::memset(dst, 0, num_rows);
        }
        return;
    } else if constexpr (!HasNulls) {
        if constexpr (WriteOp != OffsetStringWriteOp::AND) {
            std::memset(dst, 1, num_rows);
        }
        return;
    } else {
        // ConstantPred == true && HasNulls == true: predicate evaluates to (is_null[i] == 0).
        size_t i = 0;
        if constexpr (SIMD::kStringLenSimdWidth > 1) {
            constexpr size_t kSimdWidth = SIMD::kStringLenSimdWidth;
            for (; i + kSimdWidth <= num_rows; i += kSimdWidth) {
                if constexpr (WriteOp == OffsetStringWriteOp::ASSIGN) {
                    const uint32_t null_mask = SIMD::nonzero_byte_mask_len_width(is_null + i);
                    if (null_mask == 0) {
                        std::memset(dst + i, 1, kSimdWidth);
                    } else if (null_mask == SIMD::kStringLenSimdMask) {
                        std::memset(dst + i, 0, kSimdWidth);
                    } else {
                        write_mask_bytes(dst + i, SIMD::kStringLenSimdMask & ~null_mask, kSimdWidth);
                    }
                } else if constexpr (WriteOp == OffsetStringWriteOp::AND) {
                    const uint32_t active =
                            SIMD::nonzero_byte_mask_len_width(reinterpret_cast<const uint8_t*>(dst + i));
                    if (active != 0) {
                        (void)clear_active_nulls(dst + i, is_null + i, kSimdWidth, active);
                    }
                } else {
                    const uint32_t active =
                            SIMD::kStringLenSimdMask &
                            ~SIMD::nonzero_byte_mask_len_width(reinterpret_cast<const uint8_t*>(dst + i));
                    if (active == 0) {
                        continue;
                    }
                    const uint32_t null_mask = SIMD::nonzero_byte_mask_len_width(is_null + i);
                    const uint32_t pass = active & ~null_mask;
                    if (pass == SIMD::kStringLenSimdMask) {
                        std::memset(dst + i, 1, kSimdWidth);
                    } else if (pass != 0) {
                        set_mask_bits(dst + i, pass);
                    }
                }
            }
        }
        for (; i < num_rows; ++i) {
            if constexpr (WriteOp == OffsetStringWriteOp::ASSIGN) {
                dst[i] = static_cast<ResultT>(is_null[i] == 0);
            } else if constexpr (WriteOp == OffsetStringWriteOp::AND) {
                if (dst[i] != 0 && is_null[i] != 0) {
                    dst[i] = 0;
                }
            } else {
                if (dst[i] == 0 && is_null[i] == 0) {
                    dst[i] = 1;
                }
            }
        }
    }
}

template <OffsetStringMatchMode Mode, OffsetStringWriteOp WriteOp, bool HasNulls, typename OffsetT, typename ResultT>
inline void eval_empty_eq_ne_block(const uint32_t* __restrict offsets32, size_t i, ResultT* __restrict dst,
                                   const uint8_t* __restrict is_null) {
    constexpr bool kIsNe = (Mode == OffsetStringMatchMode::NOT_EQUALS);
    constexpr size_t kSimdWidth = SIMD::kStringLenSimdWidth;

    if constexpr (WriteOp == OffsetStringWriteOp::ASSIGN) {
        uint32_t non_null = SIMD::kStringLenSimdMask;
        if constexpr (HasNulls) {
            const uint32_t null_mask = SIMD::nonzero_byte_mask_len_width(is_null + i);
            non_null = SIMD::kStringLenSimdMask & ~null_mask;
            if (non_null == 0) {
                std::memset(dst + i, 0, kSimdWidth);
                return;
            }
        }
        const uint32_t len_mask = SIMD::length_eq_mask(offsets32, i, 0);
        const uint32_t res_mask = (kIsNe ? (SIMD::kStringLenSimdMask & ~len_mask) : len_mask) & non_null;
        if (res_mask == 0) {
            std::memset(dst + i, 0, kSimdWidth);
        } else if (res_mask == SIMD::kStringLenSimdMask) {
            std::memset(dst + i, 1, kSimdWidth);
        } else {
            write_mask_bytes(dst + i, res_mask, kSimdWidth);
        }
        return;
    }

    if constexpr (WriteOp == OffsetStringWriteOp::AND) {
        uint32_t active = SIMD::nonzero_byte_mask_len_width(reinterpret_cast<const uint8_t*>(dst + i));
        if (active == 0) {
            return;
        }
        if constexpr (HasNulls) {
            active = clear_active_nulls(dst + i, is_null + i, kSimdWidth, active);
            if (active == 0) {
                return;
            }
        }
        const uint32_t len_mask = SIMD::length_eq_mask(offsets32, i, 0);
        const uint32_t fail = kIsNe ? (active & len_mask) : (active & ~len_mask);
        if (fail == active) {
            std::memset(dst + i, 0, kSimdWidth);
        } else if (fail != 0) {
            clear_mask_bits(dst + i, fail);
        }
        return;
    }

    uint32_t active =
            SIMD::kStringLenSimdMask & ~SIMD::nonzero_byte_mask_len_width(reinterpret_cast<const uint8_t*>(dst + i));
    if (active == 0) {
        return;
    }
    if constexpr (HasNulls) {
        active &= ~SIMD::nonzero_byte_mask_len_width(is_null + i);
        if (active == 0) {
            return;
        }
    }
    const uint32_t len_mask = SIMD::length_eq_mask(offsets32, i, 0);
    const uint32_t pass = kIsNe ? (active & ~len_mask) : (active & len_mask);
    if (pass == SIMD::kStringLenSimdMask) {
        std::memset(dst + i, 1, kSimdWidth);
    } else if (pass != 0) {
        set_mask_bits(dst + i, pass);
    }
}

template <OffsetStringMatchMode Mode, OffsetStringWriteOp WriteOp, bool HasNulls, typename OffsetT, typename ResultT>
inline void eval_empty_eq_ne_row(const OffsetT* __restrict offset_data, size_t i, ResultT* __restrict dst,
                                 const uint8_t* __restrict is_null) {
    constexpr bool kIsNe = (Mode == OffsetStringMatchMode::NOT_EQUALS);

    if constexpr (WriteOp == OffsetStringWriteOp::ASSIGN) {
        if constexpr (HasNulls) {
            if (is_null[i] != 0) {
                dst[i] = 0;
                return;
            }
        }
        dst[i] = static_cast<ResultT>((offset_data[i + 1] == offset_data[i]) ^ kIsNe);
        return;
    }

    if constexpr (WriteOp == OffsetStringWriteOp::AND) {
        if (dst[i] == 0) {
            return;
        }
        if constexpr (HasNulls) {
            if (is_null[i] != 0) {
                dst[i] = 0;
                return;
            }
        }
        if (!((offset_data[i + 1] == offset_data[i]) ^ kIsNe)) {
            dst[i] = 0;
        }
        return;
    }

    if (dst[i] != 0) {
        return;
    }
    if constexpr (HasNulls) {
        if (is_null[i] != 0) {
            return;
        }
    }
    if ((offset_data[i + 1] == offset_data[i]) ^ kIsNe) {
        dst[i] = 1;
    }
}

template <OffsetStringMatchMode Mode, OffsetStringWriteOp WriteOp, bool HasNulls, typename OffsetT, typename ResultT>
inline void eval_empty_pattern_eq_ne(const OffsetT* __restrict offset_data, size_t num_rows, ResultT* __restrict dst,
                                     const uint8_t* __restrict is_null) {
    size_t i = 0;
    if constexpr (sizeof(OffsetT) == sizeof(uint32_t) && SIMD::kStringLenSimdWidth > 1) {
        constexpr size_t kSimdWidth = SIMD::kStringLenSimdWidth;
        const auto* offsets32 = reinterpret_cast<const uint32_t*>(offset_data);
        for (; i + kSimdWidth <= num_rows; i += kSimdWidth) {
            eval_empty_eq_ne_block<Mode, WriteOp, HasNulls, OffsetT>(offsets32, i, dst, is_null);
        }
    }
    for (; i < num_rows; ++i) {
        eval_empty_eq_ne_row<Mode, WriteOp, HasNulls>(offset_data, i, dst, is_null);
    }
}

template <OffsetStringMatchMode Mode, OffsetStringWriteOp WriteOp, bool HasNulls, typename OffsetT, typename ResultT,
          typename MatchFn>
inline void eval_comparator_block(const uint32_t* __restrict offsets32, const OffsetT* __restrict offset_data,
                                  const char* __restrict base_ptr, size_t pat_len, uint32_t pat_len32, size_t i,
                                  ResultT* __restrict dst, const uint8_t* __restrict is_null, MatchFn&& match_fn) {
    constexpr bool kIsNe = (Mode == OffsetStringMatchMode::NOT_EQUALS);
    constexpr size_t kSimdWidth = SIMD::kStringLenSimdWidth;

    if constexpr (WriteOp == OffsetStringWriteOp::ASSIGN) {
        uint32_t non_null = SIMD::kStringLenSimdMask;
        if constexpr (HasNulls) {
            const uint32_t null_mask = SIMD::nonzero_byte_mask_len_width(is_null + i);
            non_null = SIMD::kStringLenSimdMask & ~null_mask;
            if (non_null == 0) {
                std::memset(dst + i, 0, kSimdWidth);
                return;
            }
        }

        const uint32_t len_mask = compute_len_mask<Mode>(offsets32, i, pat_len32);
        if (!HasNulls || non_null == SIMD::kStringLenSimdMask) {
            if (len_mask == 0) {
                std::memset(dst + i, kIsNe ? 1 : 0, kSimdWidth);
                return;
            }
            if (len_mask == SIMD::kStringLenSimdMask) {
                for (size_t k = 0; k < kSimdWidth; ++k) {
                    const size_t row = i + k;
                    const char* cand = make_cand<Mode>(base_ptr, offset_data, row, pat_len);
                    dst[row] = static_cast<ResultT>(match_fn(cand) ^ kIsNe);
                }
                return;
            }
            std::memset(dst + i, kIsNe ? 1 : 0, kSimdWidth);
            uint32_t hit = len_mask;
            do {
                const auto bit = static_cast<uint32_t>(__builtin_ctz(hit));
                const size_t row = i + bit;
                const char* cand = make_cand<Mode>(base_ptr, offset_data, row, pat_len);
                dst[row] = static_cast<ResultT>(match_fn(cand) ^ kIsNe);
                hit &= (hit - 1);
            } while (hit != 0);
            return;
        }

        if constexpr (kIsNe) {
            write_mask_bytes(dst + i, non_null, kSimdWidth);
        } else {
            std::memset(dst + i, 0, kSimdWidth);
        }
        uint32_t hit = non_null & len_mask;
        while (hit != 0) {
            const auto bit = static_cast<uint32_t>(__builtin_ctz(hit));
            const size_t row = i + bit;
            const char* cand = make_cand<Mode>(base_ptr, offset_data, row, pat_len);
            dst[row] = static_cast<ResultT>(match_fn(cand) ^ kIsNe);
            hit &= (hit - 1);
        }
        return;
    }

    if constexpr (WriteOp == OffsetStringWriteOp::AND) {
        uint32_t active = SIMD::nonzero_byte_mask_len_width(reinterpret_cast<const uint8_t*>(dst + i));
        if (active == 0) {
            return;
        }
        if constexpr (HasNulls) {
            active = clear_active_nulls(dst + i, is_null + i, kSimdWidth, active);
            if (active == 0) {
                return;
            }
        }
        const uint32_t len_mask = compute_len_mask<Mode>(offsets32, i, pat_len32);
        if constexpr (!kIsNe) {
            const uint32_t miss = active & ~len_mask;
            if (miss != 0) {
                if (miss == active) {
                    std::memset(dst + i, 0, kSimdWidth);
                    return;
                }
                clear_mask_bits(dst + i, miss);
            }
        }
        uint32_t hit = active & len_mask;
        while (hit != 0) {
            const auto bit = static_cast<uint32_t>(__builtin_ctz(hit));
            const size_t row = i + bit;
            const char* cand = make_cand<Mode>(base_ptr, offset_data, row, pat_len);
            if (!(match_fn(cand) ^ kIsNe)) {
                dst[row] = 0;
            }
            hit &= (hit - 1);
        }
        return;
    }

    uint32_t active =
            SIMD::kStringLenSimdMask & ~SIMD::nonzero_byte_mask_len_width(reinterpret_cast<const uint8_t*>(dst + i));
    if (active == 0) {
        return;
    }
    if constexpr (HasNulls) {
        active &= ~SIMD::nonzero_byte_mask_len_width(is_null + i);
        if (active == 0) {
            return;
        }
    }
    const uint32_t len_mask = compute_len_mask<Mode>(offsets32, i, pat_len32);
    if constexpr (kIsNe) {
        const uint32_t miss = active & ~len_mask;
        if (miss == SIMD::kStringLenSimdMask) {
            std::memset(dst + i, 1, kSimdWidth);
            return;
        }
        if (miss != 0) {
            set_mask_bits(dst + i, miss);
        }
    }
    uint32_t hit = active & len_mask;
    while (hit != 0) {
        const auto bit = static_cast<uint32_t>(__builtin_ctz(hit));
        const size_t row = i + bit;
        const char* cand = make_cand<Mode>(base_ptr, offset_data, row, pat_len);
        if (match_fn(cand) ^ kIsNe) {
            dst[row] = 1;
        }
        hit &= (hit - 1);
    }
}

template <OffsetStringMatchMode Mode, OffsetStringWriteOp WriteOp, bool HasNulls, typename OffsetT, typename ResultT,
          typename MatchFn>
inline void eval_comparator_row(const OffsetT* __restrict offset_data, const char* __restrict base_ptr, size_t pat_len,
                                size_t i, ResultT* __restrict dst, const uint8_t* __restrict is_null,
                                MatchFn&& match_fn) {
    constexpr bool kIsNe = (Mode == OffsetStringMatchMode::NOT_EQUALS);

    if constexpr (WriteOp == OffsetStringWriteOp::ASSIGN) {
        if constexpr (HasNulls) {
            if (is_null[i] != 0) {
                dst[i] = 0;
                return;
            }
        }
        const OffsetT off0 = offset_data[i];
        const OffsetT off1 = offset_data[i + 1];
        const auto row_len = static_cast<size_t>(off1 - off0);
        if (row_len_matches<Mode>(row_len, pat_len)) {
            const char* cand = make_cand<Mode>(base_ptr, off0, off1, pat_len);
            dst[i] = static_cast<ResultT>(match_fn(cand) ^ kIsNe);
        } else {
            dst[i] = static_cast<ResultT>(kIsNe);
        }
        return;
    }

    if constexpr (WriteOp == OffsetStringWriteOp::AND) {
        if (dst[i] == 0) {
            return;
        }
        if constexpr (HasNulls) {
            if (is_null[i] != 0) {
                dst[i] = 0;
                return;
            }
        }
        const OffsetT off0 = offset_data[i];
        const OffsetT off1 = offset_data[i + 1];
        const auto row_len = static_cast<size_t>(off1 - off0);
        if (row_len_matches<Mode>(row_len, pat_len)) {
            const char* cand = make_cand<Mode>(base_ptr, off0, off1, pat_len);
            if (!(match_fn(cand) ^ kIsNe)) {
                dst[i] = 0;
            }
        } else if constexpr (!kIsNe) {
            dst[i] = 0;
        }
        return;
    }

    if (dst[i] != 0) {
        return;
    }
    if constexpr (HasNulls) {
        if (is_null[i] != 0) {
            return;
        }
    }
    const OffsetT off0 = offset_data[i];
    const OffsetT off1 = offset_data[i + 1];
    const auto row_len = static_cast<size_t>(off1 - off0);
    if (row_len_matches<Mode>(row_len, pat_len)) {
        const char* cand = make_cand<Mode>(base_ptr, off0, off1, pat_len);
        if (match_fn(cand) ^ kIsNe) {
            dst[i] = 1;
        }
    } else if constexpr (kIsNe) {
        dst[i] = 1;
    }
}

template <OffsetStringMatchMode Mode, OffsetStringWriteOp WriteOp, bool HasNulls, typename OffsetT, typename ResultT,
          typename MatchFn>
inline void eval_with_comparator(const OffsetT* __restrict offset_data, const char* __restrict base_ptr, size_t pat_len,
                                 size_t num_rows, ResultT* __restrict dst, const uint8_t* __restrict is_null,
                                 MatchFn&& match_fn) {
    static_assert(sizeof(ResultT) == 1);

    size_t i = 0;
    if constexpr (sizeof(OffsetT) == sizeof(uint32_t) && SIMD::kStringLenSimdWidth > 1) {
        constexpr size_t kSimdWidth = SIMD::kStringLenSimdWidth;
        const auto* offsets32 = reinterpret_cast<const uint32_t*>(offset_data);
        const auto pat_len32 = static_cast<uint32_t>(pat_len);
        for (; i + kSimdWidth <= num_rows; i += kSimdWidth) {
            eval_comparator_block<Mode, WriteOp, HasNulls>(offsets32, offset_data, base_ptr, pat_len, pat_len32, i, dst,
                                                           is_null, match_fn);
        }
    }
    for (; i < num_rows; ++i) {
        eval_comparator_row<Mode, WriteOp, HasNulls>(offset_data, base_ptr, pat_len, i, dst, is_null, match_fn);
    }
}

template <OffsetStringMatchMode Mode, OffsetStringWriteOp WriteOp, bool HasNulls, typename OffsetT, typename ResultT>
inline void eval_offset_string_const_impl(const OffsetT* __restrict offsets, const uint8_t* __restrict base_ptr,
                                          size_t total_bytes, const Slice& pattern, size_t num_rows,
                                          ResultT* __restrict dst, const uint8_t* __restrict is_null) {
    static_assert(sizeof(ResultT) == 1);
    constexpr bool kIsNe = (Mode == OffsetStringMatchMode::NOT_EQUALS);

    if (num_rows == 0) {
        return;
    }

    const size_t pat_size = pattern.size;
    if (pat_size == 0) {
        if constexpr (Mode == OffsetStringMatchMode::STARTS_WITH || Mode == OffsetStringMatchMode::ENDS_WITH) {
            apply_constant_bool_pred<true, WriteOp, HasNulls>(num_rows, dst, is_null);
        } else {
            eval_empty_pattern_eq_ne<Mode, WriteOp, HasNulls>(offsets, num_rows, dst, is_null);
        }
        return;
    }

    if (total_bytes < pat_size ||
        (sizeof(OffsetT) == sizeof(uint32_t) && pat_size > static_cast<size_t>(std::numeric_limits<uint32_t>::max()))) {
        apply_constant_bool_pred<kIsNe, WriteOp, HasNulls>(num_rows, dst, is_null);
        return;
    }

    const char* const pat_data = pattern.data;
    const char* const base_char = reinterpret_cast<const char*>(base_ptr);
    dispatch_pattern_comparator(pat_data, pat_size,
                                [offsets, base_char, pat_size, num_rows, dst, is_null](auto&& match_fn) {
                                    eval_with_comparator<Mode, WriteOp, HasNulls, OffsetT, ResultT>(
                                            offsets, base_char, pat_size, num_rows, dst, is_null, match_fn);
                                });
}

template <bool ConstantPred, bool HasNulls>
inline uint16_t apply_constant_bool_selected(uint16_t* __restrict sel, uint16_t sel_size,
                                             const uint8_t* __restrict is_null) {
    if constexpr (!ConstantPred) {
        return 0;
    } else if constexpr (!HasNulls) {
        return sel_size;
    } else {
        uint16_t new_size = 0;
        for (uint16_t i = 0; i < sel_size; ++i) {
            const uint16_t idx = sel[i];
            const auto res = static_cast<uint16_t>(is_null[idx] == 0);
            sel[new_size] = idx;
            new_size += res;
        }
        return new_size;
    }
}

template <OffsetStringMatchMode Mode, bool HasNulls, typename OffsetT>
inline uint16_t eval_empty_pattern_eq_ne_selected(const OffsetT* __restrict offset_data, uint16_t* __restrict sel,
                                                  uint16_t sel_size, const uint8_t* __restrict is_null) {
    constexpr bool kIsNe = (Mode == OffsetStringMatchMode::NOT_EQUALS);
    uint16_t new_size = 0;
    for (uint16_t i = 0; i < sel_size; ++i) {
        const uint16_t idx = sel[i];
        bool res = false;
        if (!HasNulls || is_null[idx] == 0) {
            res = (offset_data[idx + 1] == offset_data[idx]) ^ kIsNe;
        }
        sel[new_size] = idx;
        new_size += static_cast<uint16_t>(res);
    }
    return new_size;
}

template <OffsetStringMatchMode Mode, bool HasNulls, typename OffsetT, typename MatchFn>
inline uint16_t eval_selected_with_comparator(const OffsetT* __restrict offset_data, const char* __restrict base_ptr,
                                              size_t pat_len, uint16_t* __restrict sel, uint16_t sel_size,
                                              const uint8_t* __restrict is_null, MatchFn&& match_fn) {
    constexpr bool kIsNe = (Mode == OffsetStringMatchMode::NOT_EQUALS);
    uint16_t new_size = 0;
    for (uint16_t i = 0; i < sel_size; ++i) {
        const uint16_t idx = sel[i];
        bool res = false;
        if (!HasNulls || is_null[idx] == 0) {
            const OffsetT off0 = offset_data[idx];
            const OffsetT off1 = offset_data[idx + 1];
            const auto row_len = static_cast<size_t>(off1 - off0);
            if (row_len_matches<Mode>(row_len, pat_len)) {
                const char* cand = make_cand<Mode>(base_ptr, off0, off1, pat_len);
                res = match_fn(cand) ^ kIsNe;
            } else {
                res = kIsNe;
            }
        }
        sel[new_size] = idx;
        new_size += static_cast<uint16_t>(res);
    }
    return new_size;
}

template <OffsetStringMatchMode Mode, bool HasNulls, typename OffsetT>
inline uint16_t eval_offset_string_const_selected_impl(const OffsetT* __restrict offsets,
                                                       const uint8_t* __restrict base_ptr, size_t total_bytes,
                                                       const Slice& pattern, uint16_t* __restrict sel,
                                                       uint16_t sel_size, const uint8_t* __restrict is_null) {
    constexpr bool kIsNe = (Mode == OffsetStringMatchMode::NOT_EQUALS);

    const size_t pat_size = pattern.size;
    if (pat_size == 0) {
        if constexpr (Mode == OffsetStringMatchMode::STARTS_WITH || Mode == OffsetStringMatchMode::ENDS_WITH) {
            return apply_constant_bool_selected<true, HasNulls>(sel, sel_size, is_null);
        } else {
            return eval_empty_pattern_eq_ne_selected<Mode, HasNulls>(offsets, sel, sel_size, is_null);
        }
    }

    if (total_bytes < pat_size ||
        (sizeof(OffsetT) == sizeof(uint32_t) && pat_size > static_cast<size_t>(std::numeric_limits<uint32_t>::max()))) {
        return apply_constant_bool_selected<kIsNe, HasNulls>(sel, sel_size, is_null);
    }

    const char* const pat_data = pattern.data;
    const char* const base_char = reinterpret_cast<const char*>(base_ptr);
    return dispatch_pattern_comparator(pat_data, pat_size,
                                       [offsets, base_char, pat_size, sel, sel_size, is_null](auto&& match_fn) {
                                           return eval_selected_with_comparator<Mode, HasNulls, OffsetT>(
                                                   offsets, base_char, pat_size, sel, sel_size, is_null, match_fn);
                                       });
}

} // namespace detail

template <OffsetStringMatchMode Mode, OffsetStringWriteOp WriteOp, typename OffsetT, typename ResultT>
inline void eval_offset_string_const_op(const OffsetT* __restrict offsets, const uint8_t* __restrict base_ptr,
                                        size_t total_bytes, const Slice& pattern, size_t num_rows,
                                        ResultT* __restrict dst, const uint8_t* __restrict is_null = nullptr) {
    if (is_null != nullptr) {
        detail::eval_offset_string_const_impl<Mode, WriteOp, true>(offsets, base_ptr, total_bytes, pattern, num_rows,
                                                                   dst, is_null);
    } else {
        detail::eval_offset_string_const_impl<Mode, WriteOp, false>(offsets, base_ptr, total_bytes, pattern, num_rows,
                                                                    dst, nullptr);
    }
}

template <OffsetStringMatchMode Mode, typename OffsetT, typename ResultT>
inline void eval_offset_string_const(const OffsetT* __restrict offsets, const uint8_t* __restrict base_ptr,
                                     size_t total_bytes, const Slice& pattern, size_t num_rows,
                                     ResultT* __restrict dst) {
    eval_offset_string_const_op<Mode, OffsetStringWriteOp::ASSIGN>(offsets, base_ptr, total_bytes, pattern, num_rows,
                                                                   dst, nullptr);
}

template <OffsetStringMatchMode Mode, typename OffsetT>
inline uint16_t eval_offset_string_const_selected(const OffsetT* __restrict offsets, const uint8_t* __restrict base_ptr,
                                                  size_t total_bytes, const Slice& pattern, uint16_t* __restrict sel,
                                                  uint16_t sel_size, const uint8_t* __restrict is_null = nullptr) {
    if (sel_size == 0) {
        return 0;
    }
    if (is_null != nullptr) {
        return detail::eval_offset_string_const_selected_impl<Mode, true>(offsets, base_ptr, total_bytes, pattern, sel,
                                                                          sel_size, is_null);
    }
    return detail::eval_offset_string_const_selected_impl<Mode, false>(offsets, base_ptr, total_bytes, pattern, sel,
                                                                       sel_size, nullptr);
}

template <bool IsNe, typename OffsetT1, typename OffsetT2, typename ResultT>
inline void eval_offset_string_vec(const OffsetT1* __restrict off1, const uint8_t* __restrict base1,
                                   const OffsetT2* __restrict off2, const uint8_t* __restrict base2, size_t num_rows,
                                   ResultT* __restrict dst) {
    static_assert(sizeof(ResultT) == 1);
    const char* const b1 = reinterpret_cast<const char*>(base1);
    const char* const b2 = reinterpret_cast<const char*>(base2);
    for (size_t i = 0; i < num_rows; ++i) {
        const OffsetT1 o1 = off1[i];
        const OffsetT2 o2 = off2[i];
        const auto len1 = static_cast<size_t>(off1[i + 1] - o1);
        const auto len2 = static_cast<size_t>(off2[i + 1] - o2);
        const bool eq = (len1 == len2) && (len1 == 0 || memequal(b1 + o1, len1, b2 + o2, len1));
        dst[i] = static_cast<ResultT>(eq ^ IsNe);
    }
}

} // namespace starrocks
