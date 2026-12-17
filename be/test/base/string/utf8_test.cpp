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

#include "base/string/utf8.h"

#include <gtest/gtest.h>

#include <random>
#include <string>
#include <vector>

namespace starrocks {

// The definition truncate_utf8() has to match: the start of every character, then cut at character max_size.
static Slice truncate_by_index(const Slice& str, size_t max_size) {
    std::vector<size_t> index;
    const size_t num_chars = get_utf8_index(str, &index);
    return {str.data, num_chars > max_size ? index[max_size] : str.size};
}

TEST(Utf8Test, truncate_utf8) {
    const std::string ascii = "abcdef";
    EXPECT_EQ("abcdef", truncate_utf8(ascii, 6).to_string());
    EXPECT_EQ("abcdef", truncate_utf8(ascii, 64).to_string());
    EXPECT_EQ("abc", truncate_utf8(ascii, 3).to_string());
    EXPECT_EQ("", truncate_utf8(ascii, 0).to_string());
    EXPECT_EQ("", truncate_utf8(Slice("", 0), 0).to_string());
    EXPECT_EQ("", truncate_utf8(Slice("", 0), 5).to_string());

    // 2 one-byte, 2 three-byte and 1 four-byte character: 12 bytes, 5 characters.
    const std::string mixed =
            "a\xe4\xbd\xa0"
            "b\xe5\xa5\xbd\xf0\x9f\x98\x80";
    EXPECT_EQ(mixed, truncate_utf8(mixed, 12).to_string());
    EXPECT_EQ(mixed, truncate_utf8(mixed, 5).to_string());
    EXPECT_EQ(
            "a\xe4\xbd\xa0"
            "b\xe5\xa5\xbd",
            truncate_utf8(mixed, 4).to_string());
    EXPECT_EQ("a\xe4\xbd\xa0", truncate_utf8(mixed, 2).to_string());
    EXPECT_EQ("a", truncate_utf8(mixed, 1).to_string());

    // The last character is cut short: its lead byte announces more bytes than the string has.
    const std::string cut = "ab\xe4\xbd";
    EXPECT_EQ(cut, truncate_utf8(cut, 3).to_string());
    EXPECT_EQ("ab", truncate_utf8(cut, 2).to_string());
}

TEST(Utf8Test, truncate_utf8_matches_index) {
    std::mt19937 rng(20261217);
    const std::vector<std::string> pieces = {
            "a",    "Z",    "0",    " ",       "\xc3\xa9", "\xe4\xbd\xa0", "\xef\xbc\x8c", "\xf0\x9f\x98\x80",
            "\x80", "\xff", "\xe4", "\xf0\x9f"};
    for (int i = 0; i < 20000; i++) {
        std::string s;
        const int n = rng() % 24;
        for (int j = 0; j < n; j++) {
            s += pieces[rng() % pieces.size()];
        }
        for (size_t max_size : {size_t{0}, size_t{1}, size_t{rng() % 40}, s.size(), s.size() + 1, size_t{1} << 40}) {
            const Slice expect = truncate_by_index(s, max_size);
            const Slice actual = truncate_utf8(s, max_size);
            ASSERT_EQ(expect.data, actual.data);
            ASSERT_EQ(expect.size, actual.size) << "max_size=" << max_size << " bytes=" << s.size();
        }
    }
}

// Every prefix of whole characters must come back exactly, whatever script the characters are from.
static void check_all_prefixes(const std::vector<std::string>& chars) {
    std::string all;
    for (const auto& c : chars) {
        all += c;
    }
    std::string prefix;
    for (size_t k = 0; k <= chars.size() + 2; k++) {
        if (k >= 1 && k <= chars.size()) {
            prefix += chars[k - 1];
        }
        const Slice actual = truncate_utf8(all, k);
        ASSERT_EQ(all.data(), actual.data);
        ASSERT_EQ(prefix, actual.to_string()) << "characters kept: " << k << " of " << chars.size();
    }
}

TEST(Utf8Test, truncate_utf8_scripts) {
    // One byte per character.
    check_all_prefixes({"S", "t", "a", "r", "R", "o", "c", "k", "s", " ", "4", ".", "0", "\t", "~"});
    // Two bytes per character: Latin with accents, Greek, Cyrillic, Hebrew, Arabic.
    check_all_prefixes({"é", "ñ", "ü", "ß", "ø", "Ž"});
    check_all_prefixes({"α", "β", "γ", "δ", "Ω"});
    check_all_prefixes({"П", "р", "и", "в", "е", "т"});
    check_all_prefixes({"ש", "ל", "ו", "ם"});
    check_all_prefixes({"م", "ر", "ح", "ب", "ا"});
    // Three bytes per character: Chinese, Japanese kana, Korean, Devanagari, Thai, fullwidth punctuation.
    check_all_prefixes({"数", "据", "库", "查", "询", "引", "擎"});
    check_all_prefixes({"こ", "ん", "に", "ち", "は", "カ", "タ", "カ", "ナ"});
    check_all_prefixes({"안", "녕", "하", "세", "요"});
    check_all_prefixes({"न", "म", "स", "्", "त", "े"});
    check_all_prefixes({"ส", "ว", "ั", "ส", "ด", "ี"});
    check_all_prefixes({"，", "。", "！", "？", "（", "）", "€", "￥"});
    // Four bytes per character: emoji, a CJK extension B character, a mathematical letter.
    check_all_prefixes({"😀", "🚀", "🎉", "𠀀", "𝒳"});
    // A combining accent, a zero width joiner and a variation selector each count as a character of their own,
    // as they did before.
    check_all_prefixes({"e", "\xcc\x81", "👨", "\xe2\x80\x8d", "👩", "\xe2\x80\x8d", "👧", "❤", "\xef\xb8\x8f"});
    // A byte order mark counts as one character.
    check_all_prefixes({"\xef\xbb\xbf", "a", "b"});
    // All widths in one string.
    check_all_prefixes({"a", "é", "中", "😀", "b", "я", "한", "🚀", "，", "z"});
    // The first and last code point of each width.
    check_all_prefixes({std::string(1, '\0'), "\x7f", "\xc2\x80", "\xdf\xbf", "\xe0\xa0\x80", "\xef\xbf\xbf",
                        "\xf0\x90\x80\x80", "\xf4\x8f\xbf\xbf"});
}

// Text in another encoding is not valid UTF-8. The result must still be what the index gives, and must stay
// inside the input.
TEST(Utf8Test, truncate_utf8_other_encodings) {
    const std::vector<std::string> inputs = {// GBK: "中文数据"
                                             "\xd6\xd0\xce\xc4\xca\xfd\xbe\xdd",
                                             // Big5: "中文資料"
                                             "\xa4\xa4\xa4\xe5\xb8\xea\xae\xc6",
                                             // Shift_JIS: "こんにちは"
                                             "\x82\xb1\x82\xf1\x82\xc9\x82\xbf\x82\xcd",
                                             // EUC-KR: "안녕"
                                             "\xbe\xc8\xb3\xe7",
                                             // ISO-8859-1: "café ñandú"
                                             "caf\xe9 \xf1"
                                             "and\xfa",
                                             // Windows-1252 quotes and a euro sign
                                             "\x93quoted\x94 \x80"
                                             "100",
                                             // UTF-16LE with a byte order mark: "a中b", has zero bytes
                                             std::string("\xff\xfe"
                                                         "a\x00\x2d\x4e"
                                                         "b\x00",
                                                         8),
                                             // UTF-16BE: "a中"
                                             std::string("\x00"
                                                         "a\x4e\x2d",
                                                         4),
                                             // UTF-32LE: "a"
                                             std::string("a\x00\x00\x00", 4),
                                             // CESU-8 surrogate pair for an emoji, and an overlong encoding of '/'
                                             "\xed\xa0\xbd\xed\xb8\x80", "\xc0\xaf",
                                             // Lead bytes with nothing after them, and continuation bytes alone
                                             "\xc3", "\xe4\xb8", "\xf0\x9f\x98", "ab\xf0", "\x80\x80\x80", "\xbf",
                                             "\xfe\xff\xf8\xfc",
                                             // Valid characters followed by a character that is cut short
                                             "中文\xe6\x95", "ok😀\xf0\x9f"};
    for (const std::string& s : inputs) {
        for (size_t max_size = 0; max_size <= s.size() + 1; max_size++) {
            const Slice expect = truncate_by_index(s, max_size);
            const Slice actual = truncate_utf8(s, max_size);
            ASSERT_EQ(s.data(), actual.data);
            ASSERT_LE(actual.size, s.size());
            ASSERT_EQ(expect.size, actual.size) << "max_size=" << max_size << " bytes=" << s.size();
        }
        // No limit in practice: nothing is cut.
        ASSERT_EQ(s.size(), truncate_utf8(s, 1048576).size);
    }
}

} // namespace starrocks
