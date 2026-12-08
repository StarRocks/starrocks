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

#include "base/string/offset_string_cmp.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <cstring>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

namespace starrocks {

namespace {

template <typename OffsetT>
void build_offset_buffer(const std::vector<std::string>& rows, OffsetT base_offset, std::vector<OffsetT>* offsets,
                         std::vector<uint8_t>* bytes) {
    offsets->clear();
    offsets->reserve(rows.size() + 1);
    size_t total = static_cast<size_t>(base_offset);
    for (const auto& r : rows) {
        total += r.size();
    }
    bytes->assign(total, 0x7F);
    OffsetT cur = base_offset;
    offsets->push_back(cur);
    for (const auto& r : rows) {
        if (!r.empty()) {
            std::memcpy(bytes->data() + cur, r.data(), r.size());
        }
        cur += static_cast<OffsetT>(r.size());
        offsets->push_back(cur);
    }
}

template <typename OffsetT>
void run_all_modes_size_classes_and_regimes(OffsetT base_offset) {
    std::vector<size_t> pat_lengths;
    pat_lengths.reserve(67);
    for (size_t len = 0; len <= 64; ++len) {
        pat_lengths.push_back(len);
    }
    pat_lengths.push_back(100);
    pat_lengths.push_back(128);

    const std::vector<size_t> row_counts = {0, 1, 3, 4, 7, 8, 9, 15, 16, 17, 63, 64, 65};

    for (size_t pat_len : pat_lengths) {
        std::string pat_str(pat_len, '\0');
        for (size_t i = 0; i < pat_len; ++i) {
            pat_str[i] = (i == 2 && pat_len >= 4) ? '\0' : static_cast<char>('a' + (i % 23));
        }
        Slice pat_slice(pat_str);

        for (size_t n_rows : row_counts) {
            std::vector<std::string> rows;
            rows.reserve(n_rows);
            std::vector<uint8_t> exp_eq(n_rows, 0);
            std::vector<uint8_t> exp_ne(n_rows, 0);
            std::vector<uint8_t> exp_starts(n_rows, 0);
            std::vector<uint8_t> exp_ends(n_rows, 0);

            for (size_t r = 0; r < n_rows; ++r) {
                std::string val;
                if (pat_len == 0) {
                    val = (r % 3 == 0) ? "" : "non_empty";
                } else if (r < 16 && n_rows >= 32) {
                    // Regime 1: 16 consecutive length-rejected rows (mask == 0)
                    val = pat_str.substr(0, pat_len - 1);
                } else if (r >= 16 && r < 32 && n_rows >= 48) {
                    // Regime 2: 16 consecutive length-equal rows (mask == kStringLenSimdMask)
                    val = pat_str;
                    if (r % 2 == 1) {
                        val[pat_len / 2] ^= 0x01;
                    }
                } else {
                    // Regime 3: partial mask + tail
                    switch (r % 7) {
                    case 0:
                        val = pat_str;
                        break;
                    case 1:
                        val = pat_str + "tail_extra";
                        break;
                    case 2:
                        val = std::string("head_extra") + pat_str;
                        break;
                    case 3:
                        val = pat_str.substr(0, pat_len / 2);
                        break;
                    case 4: {
                        val = pat_str;
                        val.front() ^= 0x01;
                        break;
                    }
                    case 5: {
                        val = pat_str;
                        val.back() ^= 0x01;
                        break;
                    }
                    case 6: {
                        val = pat_str;
                        val[pat_len / 2] ^= 0x01;
                        val = "x" + val + "y";
                        break;
                    }
                    }
                }
                rows.push_back(val);
                const bool is_eq = (val.size() == pat_len && std::memcmp(val.data(), pat_str.data(), pat_len) == 0);
                const bool is_starts = (val.size() >= pat_len && std::memcmp(val.data(), pat_str.data(), pat_len) == 0);
                const bool is_ends = (val.size() >= pat_len &&
                                      std::memcmp(val.data() + val.size() - pat_len, pat_str.data(), pat_len) == 0);
                exp_eq[r] = static_cast<uint8_t>(is_eq);
                exp_ne[r] = static_cast<uint8_t>(!is_eq);
                exp_starts[r] = static_cast<uint8_t>(is_starts);
                exp_ends[r] = static_cast<uint8_t>(is_ends);
            }

            std::vector<OffsetT> offsets;
            std::vector<uint8_t> bytes;
            build_offset_buffer(rows, base_offset, &offsets, &bytes);
            const size_t payload_bytes = bytes.size() - static_cast<size_t>(base_offset);

            std::vector<uint8_t> dst_eq(n_rows, 0xAA);
            std::vector<uint8_t> dst_ne(n_rows, 0xAA);
            std::vector<uint8_t> dst_starts(n_rows, 0xAA);
            std::vector<uint8_t> dst_ends(n_rows, 0xAA);

            eval_offset_string_const<OffsetStringMatchMode::EQUALS>(offsets.data(), bytes.data(), payload_bytes,
                                                                    pat_slice, n_rows, dst_eq.data());
            eval_offset_string_const<OffsetStringMatchMode::NOT_EQUALS>(offsets.data(), bytes.data(), payload_bytes,
                                                                        pat_slice, n_rows, dst_ne.data());
            eval_offset_string_const<OffsetStringMatchMode::STARTS_WITH>(offsets.data(), bytes.data(), payload_bytes,
                                                                         pat_slice, n_rows, dst_starts.data());
            eval_offset_string_const<OffsetStringMatchMode::ENDS_WITH>(offsets.data(), bytes.data(), payload_bytes,
                                                                       pat_slice, n_rows, dst_ends.data());

            for (size_t r = 0; r < n_rows; ++r) {
                ASSERT_EQ(exp_eq[r], dst_eq[r]) << "pat_len=" << pat_len << " n_rows=" << n_rows << " r=" << r;
                ASSERT_EQ(exp_ne[r], dst_ne[r]) << "pat_len=" << pat_len << " n_rows=" << n_rows << " r=" << r;
                ASSERT_EQ(exp_starts[r], dst_starts[r]) << "pat_len=" << pat_len << " n_rows=" << n_rows << " r=" << r;
                ASSERT_EQ(exp_ends[r], dst_ends[r]) << "pat_len=" << pat_len << " n_rows=" << n_rows << " r=" << r;
            }
        }
    }
}

} // namespace

TEST(OffsetStringCmpTest, Const32BitOffsetsAllModesAndRegimes) {
    run_all_modes_size_classes_and_regimes<uint32_t>(0);
    run_all_modes_size_classes_and_regimes<uint32_t>(7);
}

TEST(OffsetStringCmpTest, Const64BitOffsetsAllModesAndRegimes) {
    run_all_modes_size_classes_and_regimes<uint64_t>(0);
    run_all_modes_size_classes_and_regimes<uint64_t>(11);
}

TEST(OffsetStringCmpTest, WholeColumnEarlyExitWhenTotalBytesLessThanPattern) {
    std::vector<std::string> rows = {"a", "bb", "ccc", ""};
    std::vector<uint32_t> offsets;
    std::vector<uint8_t> bytes;
    build_offset_buffer<uint32_t>(rows, 0, &offsets, &bytes);

    Slice long_pattern("pattern_longer_than_total_bytes");
    ASSERT_LT(bytes.size(), long_pattern.size);

    std::vector<uint8_t> dst_eq(rows.size(), 0xFF);
    std::vector<uint8_t> dst_ne(rows.size(), 0x00);
    std::vector<uint8_t> dst_starts(rows.size(), 0xFF);
    std::vector<uint8_t> dst_ends(rows.size(), 0xFF);

    eval_offset_string_const<OffsetStringMatchMode::EQUALS>(offsets.data(), bytes.data(), bytes.size(), long_pattern,
                                                            rows.size(), dst_eq.data());
    eval_offset_string_const<OffsetStringMatchMode::NOT_EQUALS>(offsets.data(), bytes.data(), bytes.size(),
                                                                long_pattern, rows.size(), dst_ne.data());
    eval_offset_string_const<OffsetStringMatchMode::STARTS_WITH>(offsets.data(), bytes.data(), bytes.size(),
                                                                 long_pattern, rows.size(), dst_starts.data());
    eval_offset_string_const<OffsetStringMatchMode::ENDS_WITH>(offsets.data(), bytes.data(), bytes.size(), long_pattern,
                                                               rows.size(), dst_ends.data());

    for (size_t i = 0; i < rows.size(); ++i) {
        EXPECT_EQ(0, dst_eq[i]);
        EXPECT_EQ(1, dst_ne[i]);
        EXPECT_EQ(0, dst_starts[i]);
        EXPECT_EQ(0, dst_ends[i]);
    }
}

TEST(OffsetStringCmpTest, VectorVectorEqAndNeMixedOffsetWidths) {
    std::vector<std::string> lhs_rows = {
            "",      "a", std::string("ab\0cd", 5), std::string("ab\0cd", 5), "0123456789abcdef0123456789abcdef_long",
            "short",
    };
    std::vector<std::string> rhs_rows = {
            "",
            "b",
            std::string("ab\0cd", 5),
            std::string("ab\0cx", 5),
            "0123456789abcdef0123456789abcdef_long",
            "short_extra",
    };
    const std::vector<uint8_t> exp_eq = {1, 0, 1, 0, 1, 0};

    std::vector<uint32_t> off32_lhs;
    std::vector<uint8_t> bytes_lhs;
    build_offset_buffer<uint32_t>(lhs_rows, 3, &off32_lhs, &bytes_lhs);

    std::vector<uint64_t> off64_rhs;
    std::vector<uint8_t> bytes_rhs;
    build_offset_buffer<uint64_t>(rhs_rows, 5, &off64_rhs, &bytes_rhs);

    const size_t n = lhs_rows.size();
    std::vector<uint8_t> dst_eq(n, 0xFF);
    std::vector<uint8_t> dst_ne(n, 0xFF);

    eval_offset_string_vec<false>(off32_lhs.data(), bytes_lhs.data(), off64_rhs.data(), bytes_rhs.data(), n,
                                  dst_eq.data());
    eval_offset_string_vec<true>(off32_lhs.data(), bytes_lhs.data(), off64_rhs.data(), bytes_rhs.data(), n,
                                 dst_ne.data());

    for (size_t i = 0; i < n; ++i) {
        EXPECT_EQ(exp_eq[i], dst_eq[i]) << "row=" << i;
        EXPECT_EQ(static_cast<uint8_t>(exp_eq[i] ^ 1), dst_ne[i]) << "row=" << i;
    }
}

TEST(OffsetStringCmpTest, ExplicitTemplateInstantiationCompatibility) {
    // Pin explicit <Mode, OffsetT, ResultT> and <IsNe, OffsetT1, OffsetT2, ResultT> calls for PR #2 compatibility.
    const std::string pat_str("ab\0cd", 5);
    const Slice pat(pat_str);
    const std::vector<std::string> test_rows = {
            pat_str,
            std::string("ab\0cx", 5),
            std::string("ab\0cd_tail", 10),
            std::string("head_ab\0cd", 10),
    };

    std::vector<uint32_t> off32;
    std::vector<uint8_t> bytes32;
    build_offset_buffer<uint32_t>(test_rows, 0, &off32, &bytes32);

    std::vector<uint64_t> off64;
    std::vector<uint8_t> bytes64;
    build_offset_buffer<uint64_t>(test_rows, 4, &off64, &bytes64);

    std::vector<uint8_t> dst_u8(test_rows.size(), 0xFF);
    std::vector<int8_t> dst_i8(test_rows.size(), -1);

    eval_offset_string_const<OffsetStringMatchMode::EQUALS, uint32_t, uint8_t>(
            off32.data(), bytes32.data(), bytes32.size(), pat, test_rows.size(), dst_u8.data());
    EXPECT_EQ((std::vector<uint8_t>{1, 0, 0, 0}), dst_u8);

    eval_offset_string_const<OffsetStringMatchMode::NOT_EQUALS, uint64_t, int8_t>(
            off64.data(), bytes64.data(), bytes64.size() - 4, pat, test_rows.size(), dst_i8.data());
    EXPECT_EQ((std::vector<int8_t>{0, 1, 1, 1}), dst_i8);

    eval_offset_string_const<OffsetStringMatchMode::STARTS_WITH, uint32_t, int8_t>(
            off32.data(), bytes32.data(), bytes32.size(), pat, test_rows.size(), dst_i8.data());
    EXPECT_EQ((std::vector<int8_t>{1, 0, 1, 0}), dst_i8);

    eval_offset_string_const<OffsetStringMatchMode::ENDS_WITH, uint64_t, uint8_t>(
            off64.data(), bytes64.data(), bytes64.size() - 4, pat, test_rows.size(), dst_u8.data());
    EXPECT_EQ((std::vector<uint8_t>{1, 0, 0, 1}), dst_u8);

    eval_offset_string_vec<false, uint32_t, uint64_t, uint8_t>(off32.data(), bytes32.data(), off64.data(),
                                                               bytes64.data(), test_rows.size(), dst_u8.data());
    EXPECT_EQ((std::vector<uint8_t>{1, 1, 1, 1}), dst_u8);

    eval_offset_string_vec<true, uint64_t, uint32_t, int8_t>(off64.data(), bytes64.data(), off32.data(), bytes32.data(),
                                                             test_rows.size(), dst_i8.data());
    EXPECT_EQ((std::vector<int8_t>{0, 0, 0, 0}), dst_i8);

    EXPECT_NE(OffsetStringWriteOp::ASSIGN, OffsetStringWriteOp::AND);
    EXPECT_NE(OffsetStringWriteOp::AND, OffsetStringWriteOp::OR);
}

TEST(OffsetStringCmpTest, NullBasePtrAllEmptyStrings) {
    // Empty-string columns can back offsets with a nullptr byte buffer.
    // Neither const nor vec evaluation may pass nullptr to memcmp or dereference base_ptr.
    const std::vector<uint32_t> empty_off32(17, 0);
    const std::vector<uint64_t> empty_off64(17, 0);
    const size_t n = 16;
    std::vector<uint8_t> dst(n, 0xFF);

    // Const evaluation with pat_size == 0 and base_ptr == nullptr.
    Slice empty_pat("");
    eval_offset_string_const<OffsetStringMatchMode::EQUALS>(empty_off32.data(), nullptr, 0, empty_pat, n, dst.data());
    EXPECT_EQ(std::vector<uint8_t>(n, 1), dst);

    eval_offset_string_const<OffsetStringMatchMode::NOT_EQUALS>(empty_off32.data(), nullptr, 0, empty_pat, n,
                                                                dst.data());
    EXPECT_EQ(std::vector<uint8_t>(n, 0), dst);

    eval_offset_string_const<OffsetStringMatchMode::STARTS_WITH>(empty_off64.data(), nullptr, 0, empty_pat, n,
                                                                 dst.data());
    EXPECT_EQ(std::vector<uint8_t>(n, 1), dst);

    eval_offset_string_const<OffsetStringMatchMode::ENDS_WITH>(empty_off64.data(), nullptr, 0, empty_pat, n,
                                                               dst.data());
    EXPECT_EQ(std::vector<uint8_t>(n, 1), dst);

    // Const evaluation with pat_size > 0 and total_bytes == 0, base_ptr == nullptr.
    Slice non_empty_pat("abc");
    eval_offset_string_const<OffsetStringMatchMode::EQUALS>(empty_off32.data(), nullptr, 0, non_empty_pat, n,
                                                            dst.data());
    EXPECT_EQ(std::vector<uint8_t>(n, 0), dst);

    eval_offset_string_const<OffsetStringMatchMode::NOT_EQUALS>(empty_off32.data(), nullptr, 0, non_empty_pat, n,
                                                                dst.data());
    EXPECT_EQ(std::vector<uint8_t>(n, 1), dst);

    eval_offset_string_const<OffsetStringMatchMode::STARTS_WITH>(empty_off64.data(), nullptr, 0, non_empty_pat, n,
                                                                 dst.data());
    EXPECT_EQ(std::vector<uint8_t>(n, 0), dst);

    eval_offset_string_const<OffsetStringMatchMode::ENDS_WITH>(empty_off64.data(), nullptr, 0, non_empty_pat, n,
                                                               dst.data());
    EXPECT_EQ(std::vector<uint8_t>(n, 0), dst);

    // Vector-vector evaluation with both base1 and base2 == nullptr (all empty strings).
    eval_offset_string_vec<false>(empty_off32.data(), nullptr, empty_off64.data(), nullptr, n, dst.data());
    EXPECT_EQ(std::vector<uint8_t>(n, 1), dst);

    eval_offset_string_vec<true>(empty_off64.data(), nullptr, empty_off32.data(), nullptr, n, dst.data());
    EXPECT_EQ(std::vector<uint8_t>(n, 0), dst);

    // Vector-vector evaluation with one nullptr empty column and one non-empty column.
    const std::vector<std::string> mixed_rows = {"", "x", "", "yy"};
    std::vector<uint32_t> mixed_off;
    std::vector<uint8_t> mixed_bytes;
    build_offset_buffer<uint32_t>(mixed_rows, 0, &mixed_off, &mixed_bytes);
    std::vector<uint8_t> mixed_dst(mixed_rows.size(), 0xFF);

    eval_offset_string_vec<false>(empty_off32.data(), nullptr, mixed_off.data(), mixed_bytes.data(), mixed_rows.size(),
                                  mixed_dst.data());
    EXPECT_EQ((std::vector<uint8_t>{1, 0, 1, 0}), mixed_dst);

    eval_offset_string_vec<true>(mixed_off.data(), mixed_bytes.data(), empty_off64.data(), nullptr, mixed_rows.size(),
                                 mixed_dst.data());
    EXPECT_EQ((std::vector<uint8_t>{0, 1, 0, 1}), mixed_dst);
}

namespace {

template <OffsetStringMatchMode Mode>
uint8_t oracle_pred(const std::string& row, const std::string& pat, uint8_t is_null_byte) {
    if (is_null_byte != 0) {
        return 0;
    }
    bool raw_match = false;
    if constexpr (Mode == OffsetStringMatchMode::EQUALS || Mode == OffsetStringMatchMode::NOT_EQUALS) {
        raw_match = (row.size() == pat.size()) && (pat.empty() || std::memcmp(row.data(), pat.data(), pat.size()) == 0);
    } else if constexpr (Mode == OffsetStringMatchMode::STARTS_WITH) {
        raw_match = (row.size() >= pat.size()) && (pat.empty() || std::memcmp(row.data(), pat.data(), pat.size()) == 0);
    } else {
        raw_match = (row.size() >= pat.size()) &&
                    (pat.empty() || std::memcmp(row.data() + row.size() - pat.size(), pat.data(), pat.size()) == 0);
    }
    constexpr bool kIsNe = (Mode == OffsetStringMatchMode::NOT_EQUALS);
    return static_cast<uint8_t>(raw_match ^ kIsNe);
}

template <OffsetStringWriteOp WriteOp>
uint8_t apply_oracle_op(uint8_t init_dst, uint8_t pred) {
    if constexpr (WriteOp == OffsetStringWriteOp::ASSIGN) {
        return pred;
    } else if constexpr (WriteOp == OffsetStringWriteOp::AND) {
        return static_cast<uint8_t>((init_dst != 0) && (pred != 0));
    } else {
        return static_cast<uint8_t>((init_dst != 0) || (pred != 0));
    }
}

template <OffsetStringMatchMode Mode, OffsetStringWriteOp WriteOp, typename OffsetT, typename ResultT>
void verify_op_case(const std::vector<std::string>& rows, const OffsetT* offsets, const uint8_t* base_ptr,
                    size_t total_bytes, const Slice& pat_slice, const std::string& pat_str,
                    const std::vector<uint8_t>& init_dst, const uint8_t* is_null, const char* tag) {
    const size_t n = rows.size();
    std::vector<ResultT> dst(n);
    for (size_t i = 0; i < n; ++i) {
        dst[i] = static_cast<ResultT>(init_dst[i]);
    }
    eval_offset_string_const_op<Mode, WriteOp, OffsetT, ResultT>(offsets, base_ptr, total_bytes, pat_slice, n,
                                                                 dst.data(), is_null);
    for (size_t i = 0; i < n; ++i) {
        const uint8_t null_b = (is_null != nullptr) ? is_null[i] : 0;
        const uint8_t pred = oracle_pred<Mode>(rows[i], pat_str, null_b);
        const ResultT expected = static_cast<ResultT>(apply_oracle_op<WriteOp>(init_dst[i], pred));
        ASSERT_EQ(expected, dst[i]) << tag << " row=" << i;
    }
}

template <OffsetStringMatchMode Mode, typename OffsetT, typename ResultT>
void verify_all_ops_for_mode(const std::vector<std::string>& rows, const OffsetT* offsets, const uint8_t* base_ptr,
                             size_t total_bytes, const Slice& pat_slice, const std::string& pat_str,
                             const std::vector<uint8_t>& init_dst, const uint8_t* is_null, const std::string& ctx) {
    verify_op_case<Mode, OffsetStringWriteOp::ASSIGN, OffsetT, ResultT>(
            rows, offsets, base_ptr, total_bytes, pat_slice, pat_str, init_dst, is_null, (ctx + " ASSIGN").c_str());
    verify_op_case<Mode, OffsetStringWriteOp::AND, OffsetT, ResultT>(
            rows, offsets, base_ptr, total_bytes, pat_slice, pat_str, init_dst, is_null, (ctx + " AND").c_str());
    verify_op_case<Mode, OffsetStringWriteOp::OR, OffsetT, ResultT>(rows, offsets, base_ptr, total_bytes, pat_slice,
                                                                    pat_str, init_dst, is_null, (ctx + " OR").c_str());
}

template <typename OffsetT, typename ResultT>
void verify_all_modes_and_ops(const std::vector<std::string>& rows, const OffsetT* offsets, const uint8_t* base_ptr,
                              size_t total_bytes, const Slice& pat_slice, const std::string& pat_str,
                              const std::vector<uint8_t>& init_dst, const uint8_t* is_null, const std::string& ctx) {
    verify_all_ops_for_mode<OffsetStringMatchMode::EQUALS, OffsetT, ResultT>(
            rows, offsets, base_ptr, total_bytes, pat_slice, pat_str, init_dst, is_null, ctx + " EQ");
    verify_all_ops_for_mode<OffsetStringMatchMode::NOT_EQUALS, OffsetT, ResultT>(
            rows, offsets, base_ptr, total_bytes, pat_slice, pat_str, init_dst, is_null, ctx + " NE");
    verify_all_ops_for_mode<OffsetStringMatchMode::STARTS_WITH, OffsetT, ResultT>(
            rows, offsets, base_ptr, total_bytes, pat_slice, pat_str, init_dst, is_null, ctx + " SW");
    verify_all_ops_for_mode<OffsetStringMatchMode::ENDS_WITH, OffsetT, ResultT>(
            rows, offsets, base_ptr, total_bytes, pat_slice, pat_str, init_dst, is_null, ctx + " EW");
}

std::vector<std::string> build_matrix_rows(const std::string& pat_str, size_t n_rows) {
    const size_t pat_len = pat_str.size();
    std::vector<std::string> rows;
    rows.reserve(n_rows);
    for (size_t r = 0; r < n_rows; ++r) {
        std::string val;
        if (pat_len == 0) {
            val = (r % 3 == 0) ? "" : ((r % 3 == 1) ? "a" : "non_empty");
        } else if (r < 16 && n_rows >= 32) {
            val = pat_str.substr(0, pat_len - 1);
        } else if (r >= 16 && r < 32 && n_rows >= 48) {
            val = pat_str;
            if (r % 2 == 1) {
                val[pat_len / 2] ^= 0x01;
            }
        } else {
            switch (r % 7) {
            case 0:
                val = pat_str;
                break;
            case 1:
                val = pat_str + "tail_extra";
                break;
            case 2:
                val = std::string("head_extra") + pat_str;
                break;
            case 3:
                val = pat_str.substr(0, pat_len / 2);
                break;
            case 4:
                val = pat_str;
                val.front() ^= 0x01;
                break;
            case 5:
                val = pat_str;
                val.back() ^= 0x01;
                break;
            case 6:
                val = pat_str;
                val[pat_len / 2] ^= 0x01;
                val = "x" + val + "y";
                break;
            }
        }
        rows.push_back(std::move(val));
    }
    return rows;
}

template <typename OffsetT>
void run_op_null_matrix_for_offset(OffsetT base_offset) {
    const std::vector<size_t> pat_lengths = {0,  1,  2,  3,  4,  5,  7,  8,  9,   15, 16,
                                             17, 24, 25, 32, 33, 36, 48, 64, 100, 128};
    const std::vector<size_t> row_counts = {0, 1, 3, 4, 5, 7, 8, 9, 15, 16, 17, 63, 64, 65};
    const uint8_t nz_vals[] = {0x01, 0x02, 0x80, 0xFF};

    for (size_t n_rows : row_counts) {
        std::vector<uint8_t> null_sparse(n_rows, 0);
        std::vector<uint8_t> null_dense(n_rows, 0);
        std::vector<uint8_t> null_all(n_rows);
        for (size_t r = 0; r < n_rows; ++r) {
            const uint8_t nz = nz_vals[r % 4];
            if (r % 17 == 9) {
                null_sparse[r] = nz;
            }
            if ((r >= 8 && r < 16) || (r % 3 != 0)) {
                null_dense[r] = nz;
            }
            null_all[r] = nz;
        }
        struct NullCase {
            const char* name;
            const uint8_t* ptr;
        };
        const NullCase null_cases[] = {
                {"non_null", nullptr},
                {"sparse_nulls", null_sparse.data()},
                {"dense_nulls", null_dense.data()},
                {"all_nulls", null_all.data()},
        };

        std::vector<uint8_t> dst_all0(n_rows, 0);
        std::vector<uint8_t> dst_all1(n_rows, 1);
        std::vector<uint8_t> dst_alt(n_rows, 0);
        std::vector<uint8_t> dst_sparse1(n_rows, 0);
        for (size_t r = 0; r < n_rows; ++r) {
            dst_alt[r] = static_cast<uint8_t>(r % 2 == 0);
            if (r % 64 == 17 || (n_rows <= 17 && r == 0)) {
                dst_sparse1[r] = 1;
            }
        }
        struct DstCase {
            const char* name;
            const std::vector<uint8_t>* init;
        };
        const DstCase dst_cases[] = {
                {"all0", &dst_all0},
                {"all1", &dst_all1},
                {"alt", &dst_alt},
                {"sparse1pct", &dst_sparse1},
        };

        for (size_t pat_len : pat_lengths) {
            std::string pat_str(pat_len, '\0');
            for (size_t i = 0; i < pat_len; ++i) {
                pat_str[i] = (i == 2 && pat_len >= 4) ? '\0' : static_cast<char>('a' + (i % 23));
            }
            const Slice pat_slice(pat_str);
            const std::vector<std::string> rows = build_matrix_rows(pat_str, n_rows);

            std::vector<OffsetT> offsets;
            std::vector<uint8_t> bytes;
            build_offset_buffer(rows, base_offset, &offsets, &bytes);
            const size_t payload_bytes = bytes.size() - static_cast<size_t>(base_offset);

            for (const auto& nc : null_cases) {
                for (const auto& dc : dst_cases) {
                    const std::string ctx = "off=" + std::to_string(sizeof(OffsetT)) +
                                            " pat_len=" + std::to_string(pat_len) + " n=" + std::to_string(n_rows) +
                                            " null=" + nc.name + " dst=" + dc.name;
                    verify_all_modes_and_ops<OffsetT, uint8_t>(rows, offsets.data(), bytes.data(), payload_bytes,
                                                               pat_slice, pat_str, *dc.init, nc.ptr, ctx);
                }
            }
        }
    }
}

} // namespace

TEST(OffsetStringCmpTest, OpModesAndNullabilityMatrix) {
    run_op_null_matrix_for_offset<uint32_t>(5);
    run_op_null_matrix_for_offset<uint64_t>(9);

    // Also verify ResultT = int8_t across all 4 modes x 3 ops x nullable/non-null on both offset widths.
    const std::string pat_str("ab\0cd_0123456789_xyz", 20);
    const Slice pat_slice(pat_str);
    const std::vector<std::string> rows = build_matrix_rows(pat_str, 19);
    const std::vector<uint8_t> init_dst = {1, 0, 1, 0, 1, 1, 0, 0, 1, 0, 1, 0, 0, 1, 1, 0, 1, 0, 1};
    const std::vector<uint8_t> is_null = {0, 1, 0, 0x80, 0, 0, 0xFF, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x02, 0, 0};

    std::vector<uint32_t> off32;
    std::vector<uint8_t> bytes32;
    build_offset_buffer<uint32_t>(rows, 0, &off32, &bytes32);
    verify_all_modes_and_ops<uint32_t, int8_t>(rows, off32.data(), bytes32.data(), bytes32.size(), pat_slice, pat_str,
                                               init_dst, nullptr, "i8_off32_nonnull");
    verify_all_modes_and_ops<uint32_t, int8_t>(rows, off32.data(), bytes32.data(), bytes32.size(), pat_slice, pat_str,
                                               init_dst, is_null.data(), "i8_off32_null");

    std::vector<uint64_t> off64;
    std::vector<uint8_t> bytes64;
    build_offset_buffer<uint64_t>(rows, 4, &off64, &bytes64);
    verify_all_modes_and_ops<uint64_t, int8_t>(rows, off64.data(), bytes64.data(), bytes64.size() - 4, pat_slice,
                                               pat_str, init_dst, nullptr, "i8_off64_nonnull");
    verify_all_modes_and_ops<uint64_t, int8_t>(rows, off64.data(), bytes64.data(), bytes64.size() - 4, pat_slice,
                                               pat_str, init_dst, is_null.data(), "i8_off64_null");
}

TEST(OffsetStringCmpTest, EarlyOutNullSemanticsAndNullBasePtr) {
    // Verify total_bytes == 0, base_ptr == nullptr for both pat_size == 0 and pat_size == 10.
    // Explicitly assert SQL 3VL: NULL != 'long' and NULL != '' evaluate to 0.
    const size_t n = 19; // Covers multiple SIMD blocks + scalar tail.
    const std::vector<uint32_t> empty_off32(n + 1, 0);
    const std::vector<uint64_t> empty_off64(n + 1, 0);
    const std::vector<std::string> empty_rows(n, "");

    std::vector<uint8_t> mixed_nulls(n, 0);
    std::vector<uint8_t> all_nulls(n, 1);
    std::vector<uint8_t> dst_alt(n, 0);
    for (size_t i = 0; i < n; ++i) {
        mixed_nulls[i] = (i % 2 == 1) ? 0x01 : 0x00;
        dst_alt[i] = static_cast<uint8_t>(i % 2 == 0);
    }
    const std::vector<uint8_t> dst_all0(n, 0);
    const std::vector<uint8_t> dst_all1(n, 1);

    const std::string empty_pat_str("");
    const Slice empty_pat(empty_pat_str);
    const std::string long_pat_str("0123456789");
    const Slice long_pat(long_pat_str);

    // Explicit NULL != 'long' checks on total_bytes == 0, base_ptr == nullptr.
    {
        std::vector<uint8_t> dst = dst_all1;
        eval_offset_string_const_op<OffsetStringMatchMode::NOT_EQUALS, OffsetStringWriteOp::ASSIGN>(
                empty_off32.data(), nullptr, 0, long_pat, n, dst.data(), mixed_nulls.data());
        for (size_t i = 0; i < n; ++i) {
            EXPECT_EQ(mixed_nulls[i] ? 0 : 1, dst[i]) << "ASSIGN NULL != 'long' row=" << i;
        }

        dst = dst_all1;
        eval_offset_string_const_op<OffsetStringMatchMode::NOT_EQUALS, OffsetStringWriteOp::AND>(
                empty_off32.data(), nullptr, 0, long_pat, n, dst.data(), mixed_nulls.data());
        for (size_t i = 0; i < n; ++i) {
            EXPECT_EQ(mixed_nulls[i] ? 0 : 1, dst[i]) << "AND(1) NULL != 'long' row=" << i;
        }

        std::vector<uint8_t> dst_mix = {0, 1, 0, 1, 1, 0, 1, 0, 0, 1, 0, 1, 1, 0, 1, 0, 0, 1, 0};
        eval_offset_string_const_op<OffsetStringMatchMode::NOT_EQUALS, OffsetStringWriteOp::OR>(
                empty_off32.data(), nullptr, 0, long_pat, n, dst_mix.data(), mixed_nulls.data());
        // Odd rows are NULL: 1 stays 1, 0 stays 0. Even rows are non-null: all become 1.
        const std::vector<uint8_t> exp_or = {1, 1, 1, 1, 1, 0, 1, 0, 1, 1, 1, 1, 1, 0, 1, 0, 1, 1, 1};
        EXPECT_EQ(exp_or, dst_mix);
    }

    // Explicit NULL != '' checks on total_bytes == 0, base_ptr == nullptr.
    {
        std::vector<uint8_t> dst = dst_all1;
        eval_offset_string_const_op<OffsetStringMatchMode::NOT_EQUALS, OffsetStringWriteOp::ASSIGN>(
                empty_off32.data(), nullptr, 0, empty_pat, n, dst.data(), mixed_nulls.data());
        EXPECT_EQ(std::vector<uint8_t>(n, 0), dst);

        dst = dst_all1;
        eval_offset_string_const_op<OffsetStringMatchMode::NOT_EQUALS, OffsetStringWriteOp::AND>(
                empty_off32.data(), nullptr, 0, empty_pat, n, dst.data(), mixed_nulls.data());
        EXPECT_EQ(std::vector<uint8_t>(n, 0), dst);

        std::vector<uint8_t> dst_mix = {0, 1, 0, 1, 1, 0, 1, 0, 0, 1, 0, 1, 1, 0, 1, 0, 0, 1, 0};
        const std::vector<uint8_t> exp_or = dst_mix; // '' != '' is 0, NULL != '' is 0 => OR leaves dst unchanged.
        eval_offset_string_const_op<OffsetStringMatchMode::NOT_EQUALS, OffsetStringWriteOp::OR>(
                empty_off32.data(), nullptr, 0, empty_pat, n, dst_mix.data(), mixed_nulls.data());
        EXPECT_EQ(exp_or, dst_mix);
    }

    const std::array<const uint8_t*, 3> null_ptrs = {nullptr, mixed_nulls.data(), all_nulls.data()};
    const std::array<const std::vector<uint8_t>*, 3> init_dsts = {&dst_all0, &dst_all1, &dst_alt};

    // Full oracle sweep for total_bytes == 0, base_ptr == nullptr across both pattern sizes, modes, ops, null cases,
    // and offset widths.
    for (const auto& [pat_slice, pat_str] :
         std::vector<std::pair<Slice, std::string>>{{empty_pat, empty_pat_str}, {long_pat, long_pat_str}}) {
        for (const uint8_t* null_ptr : null_ptrs) {
            for (const std::vector<uint8_t>* init : init_dsts) {
                verify_all_modes_and_ops<uint32_t, uint8_t>(empty_rows, empty_off32.data(), nullptr, 0, pat_slice,
                                                            pat_str, *init, null_ptr, "null_base_off32");
                verify_all_modes_and_ops<uint64_t, uint8_t>(empty_rows, empty_off64.data(), nullptr, 0, pat_slice,
                                                            pat_str, *init, null_ptr, "null_base_off64");
            }
        }
    }

    // Also test non-null base_ptr with 0 < total_bytes < pat_size.
    const std::vector<std::string> short_rows = {"a", "bb", "", "ccc", "d", "ee", "", "ff", "g", "hh",
                                                 "i", "jj", "", "kkk", "l", "mm", "", "nn", "o"};
    std::vector<uint32_t> short_off32;
    std::vector<uint8_t> short_bytes;
    build_offset_buffer<uint32_t>(short_rows, 0, &short_off32, &short_bytes);
    ASSERT_LT(short_bytes.size(), long_pat_str.size() + 30);
    const std::string very_long_pat_str(short_bytes.size() + 5, 'z');
    const Slice very_long_pat(very_long_pat_str);
    for (const uint8_t* null_ptr : null_ptrs) {
        for (const std::vector<uint8_t>* init : init_dsts) {
            verify_all_modes_and_ops<uint32_t, uint8_t>(short_rows, short_off32.data(), short_bytes.data(),
                                                        short_bytes.size(), very_long_pat, very_long_pat_str, *init,
                                                        null_ptr, "short_total_bytes");
        }
    }
}

TEST(OffsetStringCmpTest, SubrangePointerOffsetting) {
    constexpr size_t kTotalRows = 32;
    constexpr size_t kFrom = 3;
    constexpr size_t kTo = 19;
    constexpr size_t kSubRows = kTo - kFrom;
    constexpr uint8_t kSentinel = 0xAA;

    const std::vector<std::string> pat_strs = {"", std::string("abc\0xyz_12345", 13), std::string(2000, 'q')};
    for (const std::string& pat_str : pat_strs) {
        const Slice pat_slice(pat_str);
        const std::vector<std::string> rows =
                build_matrix_rows(pat_str.empty() ? std::string("") : std::string("abc\0xyz_12345", 13), kTotalRows);

        std::vector<uint32_t> off32;
        std::vector<uint8_t> bytes32;
        build_offset_buffer<uint32_t>(rows, 2, &off32, &bytes32);

        std::vector<uint64_t> off64;
        std::vector<uint8_t> bytes64;
        build_offset_buffer<uint64_t>(rows, 5, &off64, &bytes64);

        std::vector<uint8_t> is_null(kTotalRows, 0);
        for (size_t i = 0; i < kTotalRows; ++i) {
            if (i % 4 == 1) {
                is_null[i] = 1;
            }
        }

        auto check_subrange = [&](auto mode_tag, auto op_tag, const auto* offsets, const uint8_t* base_ptr,
                                  size_t total_bytes, const uint8_t* null_ptr) {
            constexpr OffsetStringMatchMode Mode = decltype(mode_tag)::value;
            constexpr OffsetStringWriteOp WriteOp = decltype(op_tag)::value;

            std::vector<uint8_t> dst(kTotalRows, kSentinel);
            for (size_t i = kFrom; i < kTo; ++i) {
                dst[i] = static_cast<uint8_t>(i % 3 == 0);
            }
            const std::vector<uint8_t> init_dst = dst;

            eval_offset_string_const_op<Mode, WriteOp>(offsets + kFrom, base_ptr, total_bytes, pat_slice, kSubRows,
                                                       dst.data() + kFrom,
                                                       null_ptr != nullptr ? null_ptr + kFrom : nullptr);

            for (size_t i = 0; i < kFrom; ++i) {
                ASSERT_EQ(kSentinel, dst[i]) << "corrupted prefix sentinel at " << i;
            }
            for (size_t i = kFrom; i < kTo; ++i) {
                const uint8_t null_b = (null_ptr != nullptr) ? null_ptr[i] : 0;
                const uint8_t pred = oracle_pred<Mode>(rows[i], pat_str, null_b);
                const uint8_t expected = apply_oracle_op<WriteOp>(init_dst[i], pred);
                ASSERT_EQ(expected, dst[i]) << "mismatch inside [from, to) at " << i;
            }
            for (size_t i = kTo; i < kTotalRows; ++i) {
                ASSERT_EQ(kSentinel, dst[i]) << "corrupted suffix sentinel at " << i;
            }
        };

        auto run_modes_ops = [&](const auto* offsets, const uint8_t* base_ptr, size_t total_bytes,
                                 const uint8_t* null_ptr) {
            auto run_ops = [&](auto mode_tag) {
                check_subrange(mode_tag, std::integral_constant<OffsetStringWriteOp, OffsetStringWriteOp::ASSIGN>{},
                               offsets, base_ptr, total_bytes, null_ptr);
                check_subrange(mode_tag, std::integral_constant<OffsetStringWriteOp, OffsetStringWriteOp::AND>{},
                               offsets, base_ptr, total_bytes, null_ptr);
                check_subrange(mode_tag, std::integral_constant<OffsetStringWriteOp, OffsetStringWriteOp::OR>{},
                               offsets, base_ptr, total_bytes, null_ptr);
            };
            run_ops(std::integral_constant<OffsetStringMatchMode, OffsetStringMatchMode::EQUALS>{});
            run_ops(std::integral_constant<OffsetStringMatchMode, OffsetStringMatchMode::NOT_EQUALS>{});
            run_ops(std::integral_constant<OffsetStringMatchMode, OffsetStringMatchMode::STARTS_WITH>{});
            run_ops(std::integral_constant<OffsetStringMatchMode, OffsetStringMatchMode::ENDS_WITH>{});
        };

        run_modes_ops(off32.data(), bytes32.data(), bytes32.size() - 2, nullptr);
        run_modes_ops(off32.data(), bytes32.data(), bytes32.size() - 2, is_null.data());
        run_modes_ops(off64.data(), bytes64.data(), bytes64.size() - 5, nullptr);
        run_modes_ops(off64.data(), bytes64.data(), bytes64.size() - 5, is_null.data());

        // Also test empty subrange [5, 5) leaves every sentinel intact.
        std::vector<uint8_t> dst_empty_sub(kTotalRows, kSentinel);
        eval_offset_string_const_op<OffsetStringMatchMode::EQUALS, OffsetStringWriteOp::ASSIGN>(
                off32.data() + 5, bytes32.data(), bytes32.size() - 2, pat_slice, 0, dst_empty_sub.data() + 5,
                is_null.data() + 5);
        EXPECT_EQ(std::vector<uint8_t>(kTotalRows, kSentinel), dst_empty_sub);
    }
}

TEST(OffsetStringCmpTest, ActiveLaneShortCircuitSkipsDeadLanes) {
    // Prove that AND skips dst[i] == 0 blocks and OR skips dst[i] == 1 blocks before reading is_null, offsets, or
    // base_ptr; and that null / length-rejected lanes never dereference base_ptr.
    constexpr size_t n = 19;
    const Slice pat("abcd");
    const uint32_t* null_off32 = nullptr;
    const uint64_t* null_off64 = nullptr;

    // 1. All-0 dst in AND and all-1 dst in OR never touch is_null, offsets, or base_ptr (pass nullptr for all three).
    {
        std::vector<uint8_t> dst(n, 0);
        eval_offset_string_const_op<OffsetStringMatchMode::EQUALS, OffsetStringWriteOp::AND>(
                null_off32, nullptr, 100, pat, n, dst.data(), nullptr);
        EXPECT_EQ(std::vector<uint8_t>(n, 0), dst);

        eval_offset_string_const_op<OffsetStringMatchMode::NOT_EQUALS, OffsetStringWriteOp::AND>(
                null_off64, nullptr, 100, pat, n, dst.data(), nullptr);
        EXPECT_EQ(std::vector<uint8_t>(n, 0), dst);

        std::fill(dst.begin(), dst.end(), 1);
        eval_offset_string_const_op<OffsetStringMatchMode::EQUALS, OffsetStringWriteOp::OR>(
                null_off32, nullptr, 100, pat, n, dst.data(), nullptr);
        EXPECT_EQ(std::vector<uint8_t>(n, 1), dst);

        eval_offset_string_const_op<OffsetStringMatchMode::NOT_EQUALS, OffsetStringWriteOp::OR>(
                null_off64, nullptr, 100, pat, n, dst.data(), nullptr);
        EXPECT_EQ(std::vector<uint8_t>(n, 1), dst);
    }

    // 2. When every active lane is NULL, AND clears active lanes to 0 and OR leaves dst unchanged without reading
    // offsets or base_ptr.
    {
        std::vector<uint8_t> dst_and(n, 0);
        std::vector<uint8_t> dst_or(n, 1);
        std::vector<uint8_t> is_null(n, 0);
        for (size_t i = 0; i < n; i += 3) {
            dst_and[i] = 1;
            dst_or[i] = 0;
            is_null[i] = 1;
        }
        const std::vector<uint8_t> orig_or = dst_or;

        eval_offset_string_const_op<OffsetStringMatchMode::NOT_EQUALS, OffsetStringWriteOp::AND>(
                null_off32, nullptr, 100, pat, n, dst_and.data(), is_null.data());
        EXPECT_EQ(std::vector<uint8_t>(n, 0), dst_and);

        eval_offset_string_const_op<OffsetStringMatchMode::NOT_EQUALS, OffsetStringWriteOp::OR>(
                null_off32, nullptr, 100, pat, n, dst_or.data(), is_null.data());
        EXPECT_EQ(orig_or, dst_or);
    }

    // 3. When active non-null lanes fail length filter (len=2 != 4) while inactive lanes have len=4, base_ptr is
    // never read.
    {
        std::vector<uint32_t> off32(n + 1, 0);
        std::vector<uint8_t> dst_and(n, 0);
        std::vector<uint8_t> dst_or(n, 1);
        for (size_t i = 0; i < n; ++i) {
            const uint32_t len = (i % 2 == 0) ? 2u : 4u; // Active lanes (even) have len=2; dead lanes (odd) have len=4.
            off32[i + 1] = off32[i] + len;
            if (i % 2 == 0) {
                dst_and[i] = 1;
                dst_or[i] = 0;
            }
        }

        std::vector<uint8_t> d = dst_and;
        eval_offset_string_const_op<OffsetStringMatchMode::EQUALS, OffsetStringWriteOp::AND>(off32.data(), nullptr, 100,
                                                                                             pat, n, d.data(), nullptr);
        EXPECT_EQ(std::vector<uint8_t>(n, 0), d);

        d = dst_and;
        eval_offset_string_const_op<OffsetStringMatchMode::NOT_EQUALS, OffsetStringWriteOp::AND>(
                off32.data(), nullptr, 100, pat, n, d.data(), nullptr);
        EXPECT_EQ(dst_and, d);

        d = dst_or;
        eval_offset_string_const_op<OffsetStringMatchMode::EQUALS, OffsetStringWriteOp::OR>(off32.data(), nullptr, 100,
                                                                                            pat, n, d.data(), nullptr);
        EXPECT_EQ(dst_or, d);

        d = dst_or;
        eval_offset_string_const_op<OffsetStringMatchMode::NOT_EQUALS, OffsetStringWriteOp::OR>(
                off32.data(), nullptr, 100, pat, n, d.data(), nullptr);
        EXPECT_EQ(std::vector<uint8_t>(n, 1), d);
    }
}

namespace {

template <OffsetStringMatchMode Mode, typename OffsetT>
void verify_selected_case(const std::vector<std::string>& rows, const OffsetT* offsets, const uint8_t* base_ptr,
                          size_t total_bytes, const Slice& pat_slice, const std::string& pat_str,
                          const std::vector<uint16_t>& init_sel, const uint8_t* is_null, const std::string& ctx) {
    std::vector<uint16_t> sel = init_sel;
    const auto sel_size = static_cast<uint16_t>(sel.size());
    const uint16_t new_size = eval_offset_string_const_selected<Mode, OffsetT>(
            offsets, base_ptr, total_bytes, pat_slice, sel.data(), sel_size, is_null);

    std::vector<uint16_t> expected;
    expected.reserve(init_sel.size());
    for (uint16_t idx : init_sel) {
        const uint8_t null_b = (is_null != nullptr) ? is_null[idx] : 0;
        if (oracle_pred<Mode>(rows[idx], pat_str, null_b) != 0) {
            expected.push_back(idx);
        }
    }

    ASSERT_EQ(expected.size(), new_size) << ctx;
    for (size_t i = 0; i < new_size; ++i) {
        ASSERT_EQ(expected[i], sel[i]) << ctx << " pos=" << i;
    }
}

template <typename OffsetT>
void run_selected_matrix_for_offset(OffsetT base_offset) {
    const std::vector<size_t> pat_lengths = {0, 1, 2, 3, 4, 5, 8, 12, 16, 17, 24, 32, 33, 36, 48, 64, 128};
    constexpr size_t kNumRows = 65;
    const uint8_t nz_vals[] = {0x01, 0x02, 0x80, 0xFF};

    std::vector<uint8_t> null_sparse(kNumRows, 0);
    std::vector<uint8_t> null_all(kNumRows, 0);
    for (size_t r = 0; r < kNumRows; ++r) {
        const uint8_t nz = nz_vals[r % 4];
        if (r % 7 == 2) {
            null_sparse[r] = nz;
        }
        null_all[r] = nz;
    }
    struct NullCase {
        const char* name;
        const uint8_t* ptr;
    };
    const NullCase null_cases[] = {
            {"non_null", nullptr},
            {"sparse_nulls", null_sparse.data()},
            {"all_nulls", null_all.data()},
    };

    std::vector<uint16_t> sel_empty;
    std::vector<uint16_t> sel_dense(kNumRows);
    std::vector<uint16_t> sel_strided;
    std::vector<uint16_t> sel_reverse;
    std::vector<uint16_t> sel_duplicates;
    for (size_t r = 0; r < kNumRows; ++r) {
        sel_dense[r] = static_cast<uint16_t>(r);
        if (r % 3 == 1) {
            sel_strided.push_back(static_cast<uint16_t>(r));
        }
        sel_reverse.push_back(static_cast<uint16_t>(kNumRows - 1 - r));
    }
    for (size_t r = 0; r < kNumRows; r += 4) {
        sel_duplicates.push_back(static_cast<uint16_t>(r));
        sel_duplicates.push_back(static_cast<uint16_t>(r));
        if (r + 1 < kNumRows) {
            sel_duplicates.push_back(static_cast<uint16_t>(kNumRows - 1 - r));
        }
    }

    struct SelCase {
        const char* name;
        const std::vector<uint16_t>* sel;
    };
    const SelCase sel_cases[] = {
            {"empty", &sel_empty},     {"dense", &sel_dense},           {"strided", &sel_strided},
            {"reverse", &sel_reverse}, {"duplicates", &sel_duplicates},
    };

    for (size_t pat_len : pat_lengths) {
        std::string pat_str(pat_len, '\0');
        for (size_t i = 0; i < pat_len; ++i) {
            pat_str[i] = (i == 2 && pat_len >= 4) ? '\0' : static_cast<char>('a' + (i % 23));
        }
        const Slice pat_slice(pat_str);
        const std::vector<std::string> rows = build_matrix_rows(pat_str, kNumRows);

        std::vector<OffsetT> offsets;
        std::vector<uint8_t> bytes;
        build_offset_buffer(rows, base_offset, &offsets, &bytes);
        const size_t payload_bytes = bytes.size() - static_cast<size_t>(base_offset);

        for (const auto& nc : null_cases) {
            for (const auto& sc : sel_cases) {
                const std::string ctx = "off=" + std::to_string(sizeof(OffsetT)) +
                                        " pat_len=" + std::to_string(pat_len) + " null=" + nc.name + " sel=" + sc.name;
                verify_selected_case<OffsetStringMatchMode::EQUALS, OffsetT>(rows, offsets.data(), bytes.data(),
                                                                             payload_bytes, pat_slice, pat_str, *sc.sel,
                                                                             nc.ptr, ctx + " EQ");
                verify_selected_case<OffsetStringMatchMode::NOT_EQUALS, OffsetT>(rows, offsets.data(), bytes.data(),
                                                                                 payload_bytes, pat_slice, pat_str,
                                                                                 *sc.sel, nc.ptr, ctx + " NE");
                verify_selected_case<OffsetStringMatchMode::STARTS_WITH, OffsetT>(rows, offsets.data(), bytes.data(),
                                                                                  payload_bytes, pat_slice, pat_str,
                                                                                  *sc.sel, nc.ptr, ctx + " SW");
                verify_selected_case<OffsetStringMatchMode::ENDS_WITH, OffsetT>(rows, offsets.data(), bytes.data(),
                                                                                payload_bytes, pat_slice, pat_str,
                                                                                *sc.sel, nc.ptr, ctx + " EW");
            }
        }
    }
}

} // namespace

TEST(OffsetStringCmpTest, SelectedIndexMatrix) {
    run_selected_matrix_for_offset<uint32_t>(5);
    run_selected_matrix_for_offset<uint64_t>(9);
}

TEST(OffsetStringCmpTest, SelectedIndexEarlyOuts) {
    constexpr size_t kNumRows = 19;
    const std::vector<uint32_t> empty_off32(kNumRows + 1, 0);
    const std::vector<uint64_t> empty_off64(kNumRows + 1, 0);
    const std::vector<std::string> empty_rows(kNumRows, "");

    std::vector<uint8_t> sparse_nulls(kNumRows, 0);
    for (size_t i = 0; i < kNumRows; ++i) {
        if (i % 3 == 1) {
            sparse_nulls[i] = static_cast<uint8_t>((i % 2 == 0) ? 0x01 : 0x80);
        }
    }
    const std::vector<uint8_t> all_nulls(kNumRows, 0xFF);
    const std::vector<uint16_t> init_sel = {18, 0, 1, 4, 4, 7, 10, 13, 16, 2, 5};
    std::vector<uint16_t> expected_non_null;
    for (uint16_t idx : init_sel) {
        if (sparse_nulls[idx] == 0) {
            expected_non_null.push_back(idx);
        }
    }

    const std::string empty_pat_str("");
    const Slice empty_pat(empty_pat_str);
    const std::string pat12_str("0123456789ab");
    const Slice pat12(pat12_str);

    // 1. sel_size == 0 never touches offsets, base_ptr, sel, or is_null.
    EXPECT_EQ(0u, (eval_offset_string_const_selected<OffsetStringMatchMode::EQUALS, uint32_t>(
                          nullptr, nullptr, 0, pat12, nullptr, 0, nullptr)));
    EXPECT_EQ(0u, (eval_offset_string_const_selected<OffsetStringMatchMode::NOT_EQUALS, uint64_t>(
                          nullptr, nullptr, 0, empty_pat, nullptr, 0, sparse_nulls.data())));

    // 2. total_bytes == 0, base_ptr == nullptr with pat_size == 12 (total_bytes < pat_size):
    //    - EQUALS returns 0 (non-null and nullable)
    //    - NOT_EQUALS non-null returns sel_size with sel unchanged
    //    - NOT_EQUALS nullable compacts out null rows
    {
        auto check_pat12 = [&](const auto* offsets) {
            using OffsetT = std::decay_t<decltype(*offsets)>;

            std::vector<uint16_t> sel = init_sel;
            EXPECT_EQ(0u, (eval_offset_string_const_selected<OffsetStringMatchMode::EQUALS, OffsetT>(
                                  offsets, nullptr, 0, pat12, sel.data(), static_cast<uint16_t>(sel.size()), nullptr)));

            sel = init_sel;
            EXPECT_EQ(0u, (eval_offset_string_const_selected<OffsetStringMatchMode::EQUALS, OffsetT>(
                                  offsets, nullptr, 0, pat12, sel.data(), static_cast<uint16_t>(sel.size()),
                                  sparse_nulls.data())));

            sel = init_sel;
            const uint16_t ne_nonnull_sz =
                    eval_offset_string_const_selected<OffsetStringMatchMode::NOT_EQUALS, OffsetT>(
                            offsets, nullptr, 0, pat12, sel.data(), static_cast<uint16_t>(sel.size()), nullptr);
            EXPECT_EQ(init_sel.size(), ne_nonnull_sz);
            EXPECT_EQ(init_sel, sel);

            sel = init_sel;
            const uint16_t ne_sparse_sz = eval_offset_string_const_selected<OffsetStringMatchMode::NOT_EQUALS, OffsetT>(
                    offsets, nullptr, 0, pat12, sel.data(), static_cast<uint16_t>(sel.size()), sparse_nulls.data());
            ASSERT_EQ(expected_non_null.size(), ne_sparse_sz);
            EXPECT_EQ(expected_non_null, (std::vector<uint16_t>(sel.begin(), sel.begin() + ne_sparse_sz)));

            sel = init_sel;
            EXPECT_EQ(0u, (eval_offset_string_const_selected<OffsetStringMatchMode::NOT_EQUALS, OffsetT>(
                                  offsets, nullptr, 0, pat12, sel.data(), static_cast<uint16_t>(sel.size()),
                                  all_nulls.data())));
        };
        check_pat12(empty_off32.data());
        check_pat12(empty_off64.data());
    }

    // 3. total_bytes == 0, base_ptr == nullptr with pat_size == 0 (offset-diff only, never touches base_ptr).
    {
        const std::array<const uint8_t*, 3> null_ptrs = {nullptr, sparse_nulls.data(), all_nulls.data()};
        for (const uint8_t* null_ptr : null_ptrs) {
            verify_selected_case<OffsetStringMatchMode::EQUALS, uint32_t>(empty_rows, empty_off32.data(), nullptr, 0,
                                                                          empty_pat, empty_pat_str, init_sel, null_ptr,
                                                                          "early_pat0_off32_eq");
            verify_selected_case<OffsetStringMatchMode::NOT_EQUALS, uint32_t>(empty_rows, empty_off32.data(), nullptr,
                                                                              0, empty_pat, empty_pat_str, init_sel,
                                                                              null_ptr, "early_pat0_off32_ne");
            verify_selected_case<OffsetStringMatchMode::STARTS_WITH, uint32_t>(empty_rows, empty_off32.data(), nullptr,
                                                                               0, empty_pat, empty_pat_str, init_sel,
                                                                               null_ptr, "early_pat0_off32_sw");
            verify_selected_case<OffsetStringMatchMode::ENDS_WITH, uint32_t>(empty_rows, empty_off32.data(), nullptr, 0,
                                                                             empty_pat, empty_pat_str, init_sel,
                                                                             null_ptr, "early_pat0_off32_ew");

            verify_selected_case<OffsetStringMatchMode::EQUALS, uint64_t>(empty_rows, empty_off64.data(), nullptr, 0,
                                                                          empty_pat, empty_pat_str, init_sel, null_ptr,
                                                                          "early_pat0_off64_eq");
            verify_selected_case<OffsetStringMatchMode::NOT_EQUALS, uint64_t>(empty_rows, empty_off64.data(), nullptr,
                                                                              0, empty_pat, empty_pat_str, init_sel,
                                                                              null_ptr, "early_pat0_off64_ne");
            verify_selected_case<OffsetStringMatchMode::STARTS_WITH, uint64_t>(empty_rows, empty_off64.data(), nullptr,
                                                                               0, empty_pat, empty_pat_str, init_sel,
                                                                               null_ptr, "early_pat0_off64_sw");
            verify_selected_case<OffsetStringMatchMode::ENDS_WITH, uint64_t>(empty_rows, empty_off64.data(), nullptr, 0,
                                                                             empty_pat, empty_pat_str, init_sel,
                                                                             null_ptr, "early_pat0_off64_ew");
        }
    }

    // 4. Non-empty offsets with pat_size == 0 (mix of empty and non-empty rows) never dereferences base_ptr.
    {
        const std::vector<std::string> mixed_rows = {"", "a", "", "bc", "", "def"};
        std::vector<uint32_t> mixed_off32;
        std::vector<uint8_t> mixed_bytes;
        build_offset_buffer<uint32_t>(mixed_rows, 0, &mixed_off32, &mixed_bytes);
        const std::vector<uint16_t> mixed_sel = {5, 4, 3, 2, 1, 0, 4};
        const std::vector<uint8_t> mixed_nulls = {0, 1, 0, 0, 1, 0};

        verify_selected_case<OffsetStringMatchMode::EQUALS, uint32_t>(mixed_rows, mixed_off32.data(), nullptr, 0,
                                                                      empty_pat, empty_pat_str, mixed_sel, nullptr,
                                                                      "mixed_pat0_eq_nonnull");
        verify_selected_case<OffsetStringMatchMode::EQUALS, uint32_t>(mixed_rows, mixed_off32.data(), nullptr, 0,
                                                                      empty_pat, empty_pat_str, mixed_sel,
                                                                      mixed_nulls.data(), "mixed_pat0_eq_null");
        verify_selected_case<OffsetStringMatchMode::NOT_EQUALS, uint32_t>(mixed_rows, mixed_off32.data(), nullptr, 0,
                                                                          empty_pat, empty_pat_str, mixed_sel, nullptr,
                                                                          "mixed_pat0_ne_nonnull");
        verify_selected_case<OffsetStringMatchMode::NOT_EQUALS, uint32_t>(mixed_rows, mixed_off32.data(), nullptr, 0,
                                                                          empty_pat, empty_pat_str, mixed_sel,
                                                                          mixed_nulls.data(), "mixed_pat0_ne_null");
    }
}

TEST(OffsetStringCmpTest, ExhaustiveSingleByteFlipEveryPosition) {
    // Exhaustively flip every single byte index pos in [0, pat_len) across all pattern length tiers
    // (1..34, 40, 48, 49, 64), verifying overlapping word loads (mid_head64/mid_tail64) and >32B SIMD
    // interior body + tail overlap catch any single-byte mismatch at every position.
    std::vector<size_t> pat_lengths;
    for (size_t len = 1; len <= 34; ++len) {
        pat_lengths.push_back(len);
    }
    for (size_t len : {40, 48, 49, 64}) {
        pat_lengths.push_back(len);
    }

    auto verify_for_offset_type = [&](auto tag) {
        using OffsetT = decltype(tag);
        const OffsetT base_offset = static_cast<OffsetT>(5);

        for (size_t pat_len : pat_lengths) {
            std::string pat_str(pat_len, '\0');
            for (size_t i = 0; i < pat_len; ++i) {
                pat_str[i] = (i == 2 && pat_len >= 4) ? '\0' : static_cast<char>('a' + (i % 23));
            }
            const Slice pat_slice(pat_str);

            // Exact-length rows: row 0 matches; row pos + 1 flips byte pos.
            std::vector<std::string> exact_rows;
            exact_rows.reserve(pat_len + 1);
            exact_rows.push_back(pat_str);
            for (size_t pos = 0; pos < pat_len; ++pos) {
                std::string mutated = pat_str;
                mutated[pos] ^= 0x01;
                exact_rows.push_back(std::move(mutated));
            }

            // Prefix rows (trailing suffix) and suffix rows (leading prefix) with single-byte flips.
            std::vector<std::string> prefix_rows;
            std::vector<std::string> suffix_rows;
            prefix_rows.reserve(pat_len + 1);
            suffix_rows.reserve(pat_len + 1);
            prefix_rows.push_back(pat_str + "_tail");
            suffix_rows.push_back(std::string("head_") + pat_str);
            for (size_t pos = 0; pos < pat_len; ++pos) {
                std::string mutated = pat_str;
                mutated[pos] ^= 0x01;
                prefix_rows.push_back(mutated + "_tail");
                suffix_rows.push_back(std::string("head_") + mutated);
            }

            const size_t n = pat_len + 1;

            // Test EQUALS, NOT_EQUALS, STARTS_WITH, ENDS_WITH on exact-length rows.
            {
                std::vector<OffsetT> offsets;
                std::vector<uint8_t> bytes;
                build_offset_buffer<OffsetT>(exact_rows, base_offset, &offsets, &bytes);
                const size_t payload_bytes = bytes.size() - static_cast<size_t>(base_offset);

                std::vector<uint8_t> dst_eq(n, 0xAA);
                std::vector<uint8_t> dst_ne(n, 0xAA);
                std::vector<uint8_t> dst_sw(n, 0xAA);
                std::vector<uint8_t> dst_ew(n, 0xAA);

                eval_offset_string_const<OffsetStringMatchMode::EQUALS>(offsets.data(), bytes.data(), payload_bytes,
                                                                        pat_slice, n, dst_eq.data());
                eval_offset_string_const<OffsetStringMatchMode::NOT_EQUALS>(offsets.data(), bytes.data(), payload_bytes,
                                                                            pat_slice, n, dst_ne.data());
                eval_offset_string_const<OffsetStringMatchMode::STARTS_WITH>(
                        offsets.data(), bytes.data(), payload_bytes, pat_slice, n, dst_sw.data());
                eval_offset_string_const<OffsetStringMatchMode::ENDS_WITH>(offsets.data(), bytes.data(), payload_bytes,
                                                                           pat_slice, n, dst_ew.data());

                for (size_t r = 0; r < n; ++r) {
                    const uint8_t exp_match = (r == 0) ? 1 : 0;
                    ASSERT_EQ(exp_match, dst_eq[r]) << "EQ pat_len=" << pat_len << " row=" << r;
                    ASSERT_EQ(static_cast<uint8_t>(exp_match ^ 1), dst_ne[r])
                            << "NE pat_len=" << pat_len << " row=" << r;
                    ASSERT_EQ(exp_match, dst_sw[r]) << "SW-exact pat_len=" << pat_len << " row=" << r;
                    ASSERT_EQ(exp_match, dst_ew[r]) << "EW-exact pat_len=" << pat_len << " row=" << r;
                }
            }

            // Test STARTS_WITH on longer prefix rows.
            {
                std::vector<OffsetT> offsets;
                std::vector<uint8_t> bytes;
                build_offset_buffer<OffsetT>(prefix_rows, base_offset, &offsets, &bytes);
                const size_t payload_bytes = bytes.size() - static_cast<size_t>(base_offset);
                std::vector<uint8_t> dst_sw(n, 0xAA);

                eval_offset_string_const<OffsetStringMatchMode::STARTS_WITH>(
                        offsets.data(), bytes.data(), payload_bytes, pat_slice, n, dst_sw.data());
                for (size_t r = 0; r < n; ++r) {
                    ASSERT_EQ((r == 0) ? 1 : 0, dst_sw[r]) << "SW-longer pat_len=" << pat_len << " row=" << r;
                }
            }

            // Test ENDS_WITH on longer suffix rows.
            {
                std::vector<OffsetT> offsets;
                std::vector<uint8_t> bytes;
                build_offset_buffer<OffsetT>(suffix_rows, base_offset, &offsets, &bytes);
                const size_t payload_bytes = bytes.size() - static_cast<size_t>(base_offset);
                std::vector<uint8_t> dst_ew(n, 0xAA);

                eval_offset_string_const<OffsetStringMatchMode::ENDS_WITH>(offsets.data(), bytes.data(), payload_bytes,
                                                                           pat_slice, n, dst_ew.data());
                for (size_t r = 0; r < n; ++r) {
                    ASSERT_EQ((r == 0) ? 1 : 0, dst_ew[r]) << "EW-longer pat_len=" << pat_len << " row=" << r;
                }
            }
        }
    };

    verify_for_offset_type(uint32_t{0});
    verify_for_offset_type(uint64_t{0});
}

} // namespace starrocks
