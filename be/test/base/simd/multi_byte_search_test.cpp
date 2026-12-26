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

#include "base/simd/multi_byte_search.h"

#include <gtest/gtest.h>

#include <cstring>
#include <string>
#include <vector>

namespace SIMD {

TEST(MultiByteSearchTest, EmptyAndSingleByte) {
    const std::string hay = "hello,world";
    {
        MultiByteSearcher empty_searcher("");
        EXPECT_EQ(0u, empty_searcher.size());
        EXPECT_EQ(hay.data(), empty_searcher.find(hay.data(), hay.size()));
        EXPECT_EQ(hay.data(), empty_searcher.find(hay.data(), 0));
    }
    {
        MultiByteSearcher single_searcher(",");
        EXPECT_EQ(1u, single_searcher.size());
        EXPECT_EQ(hay.data() + 5, single_searcher.find(hay.data(), hay.size()));
        EXPECT_EQ(nullptr, single_searcher.find(hay.data(), 5));
        EXPECT_EQ(nullptr, single_searcher.find(hay.data(), 0));
    }
    {
        MultiByteSearcher longer("this_needle_is_longer_than_haystack");
        EXPECT_EQ(nullptr, longer.find(hay.data(), hay.size()));
        EXPECT_EQ(nullptr, longer.find(nullptr, 0));

        // Verify reset() reuse across different needle lengths (including default-constructed view)
        longer.reset(std::string_view{});
        EXPECT_EQ(0u, longer.size());
        EXPECT_EQ(nullptr, longer.find(nullptr, 0));
        longer.reset(",");
        EXPECT_EQ(1u, longer.size());
        EXPECT_EQ(hay.data() + 5, longer.find(hay.data(), hay.size()));
        longer.reset("world");
        EXPECT_EQ(5u, longer.size());
        EXPECT_EQ(hay.data() + 6, longer.find(hay.data(), hay.size()));
    }
}

TEST(MultiByteSearchTest, NeedleLengths2To64) {
    const std::vector<std::string> needles = {
            "::",
            "|||",
            "|^col+|",
            "|^delim+|",
            "0123456789ABCDEF!",
            "0123456789abcdef0123456789abcdefX",
            std::string(31, 'a') + "Z" + std::string(32, 'b'),
    };
    for (const auto& needle : needles) {
        SCOPED_TRACE("needle_len=" + std::to_string(needle.size()));
        MultiByteSearcher searcher(needle);
        EXPECT_EQ(needle.size(), searcher.size());

        // Short haystack (scalar tail only) and long haystack (exercises 32B/16B SIMD loops)
        for (size_t prefix_len : {0u, 1u, 7u, 15u, 16u, 31u, 32u, 63u, 64u, 137u}) {
            std::string hay(prefix_len, 'x');
            hay.append(needle);
            hay.append("trailing_payload_data_1234567890");
            const char* found = searcher.find(hay.data(), hay.size());
            ASSERT_NE(nullptr, found);
            EXPECT_EQ(prefix_len, static_cast<size_t>(found - hay.data()));

            // Verify no match when needle is absent
            std::string no_match(prefix_len + needle.size() + 33, 'q');
            EXPECT_EQ(nullptr, searcher.find(no_match.data(), no_match.size()));
        }
    }
}

TEST(MultiByteSearchTest, BoundaryAndAlignment) {
    const std::vector<std::string> needles = {"|^col+|", "|^delim+|", "::", "0123456789ABCDEF!"};
    for (const auto& needle : needles) {
        MultiByteSearcher searcher(needle);
        // Include offsets 0..64 (explicitly covering 15/16, 31/32, and 63/64 boundaries)
        // using exact-size heap allocations (no trailing NUL or spare capacity) so ASAN
        // catches any 1-byte over-read past haystack_len.
        for (size_t offset = 0; offset <= 64; ++offset) {
            const size_t total = offset + needle.size();
            auto exact_buf = std::make_unique<char[]>(total);
            std::memset(exact_buf.get(), 'a', offset);
            std::memcpy(exact_buf.get() + offset, needle.data(), needle.size());

            const char* found = searcher.find(exact_buf.get(), total);
            ASSERT_NE(nullptr, found) << "offset=" << offset << " needle=" << needle;
            EXPECT_EQ(offset, static_cast<size_t>(found - exact_buf.get()));

            // Exact-size allocation truncated by 1 byte must return nullptr and never over-read.
            if (total > 1) {
                auto trunc_buf = std::make_unique<char[]>(total - 1);
                std::memcpy(trunc_buf.get(), exact_buf.get(), total - 1);
                EXPECT_EQ(nullptr, searcher.find(trunc_buf.get(), total - 1))
                        << "offset=" << offset << " needle=" << needle;
            }
        }
    }
}

TEST(MultiByteSearchTest, SharedPrefixAndDecoys) {
    MultiByteSearcher col_searcher("|^col+|");
    MultiByteSearcher row_searcher("|^delim+|");

    const std::string payload =
            "{\n  \"decoy1\": \"|^c\",\n  \"decoy2\": \"|^col+\",\n  \"decoy3\": \"|^delim+\",\n"
            "  \"decoy4\": \"|x|^col+x|\"\n}|^col+|next_field|^delim+|after_row";

    const char* col_pos = col_searcher.find(payload.data(), payload.size());
    ASSERT_NE(nullptr, col_pos);
    EXPECT_EQ(payload.find("|^col+|"), static_cast<size_t>(col_pos - payload.data()));

    const char* row_pos = row_searcher.find(payload.data(), payload.size());
    ASSERT_NE(nullptr, row_pos);
    EXPECT_EQ(payload.find("|^delim+|"), static_cast<size_t>(row_pos - payload.data()));

    // Row searcher must not match col delimiter, and col searcher must not match row delimiter
    const std::string only_col = "abc|^col+|def|^col+|ghi";
    EXPECT_EQ(nullptr, row_searcher.find(only_col.data(), only_col.size()));
    const std::string only_row = "abc|^delim+|def|^delim+|ghi";
    EXPECT_EQ(nullptr, col_searcher.find(only_row.data(), only_row.size()));

    // 3-anchor decoys: match first ('|'), mid ('o' at +3 / 'l' at +4), AND last ('|'),
    // forcing _verify_candidate() rejection and bitmask continuation before the real match.
    for (size_t pad : {0u, 15u, 16u, 31u, 32u, 63u, 64u}) {
        std::string col_decoy_hay(pad, 'x');
        col_decoy_hay += "|XXoXX|_|^XoX+|_|XXoXX|__|^col+|tail";
        const char* c_hit = col_searcher.find(col_decoy_hay.data(), col_decoy_hay.size());
        ASSERT_NE(nullptr, c_hit) << "pad=" << pad;
        EXPECT_EQ(col_decoy_hay.find("|^col+|"), static_cast<size_t>(c_hit - col_decoy_hay.data()));

        std::string row_decoy_hay(pad, 'y');
        row_decoy_hay += "|XXXlXXX|_|^XXlXX+|_|XXXlXXX|__|^delim+|tail";
        const char* r_hit = row_searcher.find(row_decoy_hay.data(), row_decoy_hay.size());
        ASSERT_NE(nullptr, r_hit) << "pad=" << pad;
        EXPECT_EQ(row_decoy_hay.find("|^delim+|"), static_cast<size_t>(r_hit - row_decoy_hay.data()));
    }
}

TEST(MultiByteSearchTest, InteriorByteMismatchAllTiers) {
    // Exhaustively test every interior byte position across all _verify_candidate() tiers:
    //   n = len - 2 < 4  (_load_u16):        len in {4, 5}
    //   n = len - 2 < 8  (_load_u32):        len in {6, 7, 8, 9}
    //   n = len - 2 >= 8 (_load_u64 + tail): len in {10, 11, 16, 17, 18, 33, 64}
    const std::vector<size_t> lengths = {4, 5, 6, 7, 8, 9, 10, 11, 16, 17, 18, 33, 64};
    // Cover scalar-only exact buffer, scalar-with-offset, 16B SIMD, 32B SIMD (lane 0 and non-zero lane),
    // and SIMD-followed-by-scalar-tail positions.
    const std::vector<std::pair<size_t, size_t>> layouts = {
            {0u, 0u}, {5u, 0u}, {0u, 16u}, {0u, 40u}, {17u, 40u}, {33u, 0u},
    };

    for (size_t len : lengths) {
        std::string needle(len, 'a');
        needle[0] = '|';
        needle[len - 1] = '|';
        for (size_t k = 1; k + 1 < len; ++k) {
            needle[k] = static_cast<char>('a' + (k % 26));
        }

        // Because every interior byte differs from '|', reset() selects _mid_pos == len / 2.
        const size_t mid_pos = len / 2;
        MultiByteSearcher searcher(needle);

        for (size_t i = 1; i + 1 < len; ++i) {
            if (i == mid_pos) {
                continue;
            }
            std::string decoy = needle;
            decoy[i] = '~';

            for (const auto& [pad, suffix] : layouts) {
                const size_t total = pad + len + suffix;
                auto buf = std::make_unique<char[]>(total);
                std::memset(buf.get(), '_', total);
                std::memcpy(buf.get() + pad, decoy.data(), len);
                EXPECT_EQ(nullptr, searcher.find(buf.get(), total))
                        << "len=" << len << " flip_pos=" << i << " pad=" << pad << " suffix=" << suffix;
            }

            // Also verify that after rejecting the 3-anchor decoy, find() locates a trailing true match.
            for (size_t pad : {0u, 17u}) {
                std::string hay(pad, '_');
                hay.append(decoy);
                hay.push_back('_');
                const size_t expected = hay.size();
                hay.append(needle);
                hay.append(40, '_');
                const char* found = searcher.find(hay.data(), hay.size());
                ASSERT_NE(nullptr, found) << "len=" << len << " flip_pos=" << i << " pad=" << pad;
                EXPECT_EQ(expected, static_cast<size_t>(found - hay.data()))
                        << "len=" << len << " flip_pos=" << i << " pad=" << pad;
            }
        }
    }
}

TEST(MultiByteSearchTest, RepeatedAndOverlappingNeedles) {
    const std::vector<std::pair<std::string, std::string>> cases = {
            {"$$$", "a$b$$c$$$$d"},
            {"aaaa", "baabaaabaaaaac"},
            {"ababa", "ababcabababa"},
            {"|^|^|", "|^|x|^|^x|^|^|^|"},
    };
    for (const auto& [needle, hay] : cases) {
        MultiByteSearcher searcher(needle);
        const size_t expected = hay.find(needle);
        ASSERT_NE(std::string::npos, expected);
        // Test both short (scalar) and padded (SIMD) haystacks
        for (size_t pad : {0u, 17u, 64u}) {
            std::string padded(pad, 'z');
            padded.append(hay);
            const char* found = searcher.find(padded.data(), padded.size());
            ASSERT_NE(nullptr, found);
            EXPECT_EQ(pad + expected, static_cast<size_t>(found - padded.data()));
        }
    }
}

} // namespace SIMD
