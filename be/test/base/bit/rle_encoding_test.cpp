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

// This file is based on code available under the Apache license here:
//   https://github.com/apache/incubator-doris/blob/master/be/test/util/rle_encoding_test.cpp

// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#include <algorithm>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <iomanip>
#include <limits>
#include <ostream>
#include <random>
#include <sstream>
#include <string>
#include <vector>

// Must come before gtest.h.
#include <glog/logging.h>
#include <gtest/gtest.h>

#include "base/bit/bit_util.h"
#include "base/bit/rle_encoding.h"
#include "base/string/faststring.h"

using std::string;
using std::vector;

namespace starrocks {

const int kMaxWidth = 64;

class TestRle : public testing::Test {};

static std::string hex_dump(const uint8_t* data, size_t size) {
    std::ostringstream oss;
    oss << std::hex << std::setfill('0');
    for (size_t i = 0; i < size; ++i) {
        oss << std::setw(2) << static_cast<int>(data[i]);
    }
    return oss.str();
}
// Validates encoding of values by encoding and decoding them.  If
// expected_encoding != NULL, also validates that the encoded buffer is
// exactly 'expected_encoding'.
// if expected_len is not -1, it will validate the encoded size is correct.
template <typename T>
void ValidateRle(const std::vector<T>& values, int bit_width, uint8_t* expected_encoding, int expected_len) {
    faststring buffer;
    RleEncoder<T> encoder(&buffer, bit_width);

    for (const auto& value : values) {
        encoder.Put(value);
    }
    int encoded_len = encoder.Flush();

    if (expected_len != -1) {
        EXPECT_EQ(encoded_len, expected_len);
    }
    if (expected_encoding != nullptr) {
        EXPECT_EQ(memcmp(buffer.data(), expected_encoding, expected_len), 0)
                << "\n"
                << "Expected: " << hex_dump(expected_encoding, expected_len) << "\n"
                << "Got:      " << hex_dump(buffer.data(), buffer.size());
    }

    // Verify read
    RleDecoder<T> decoder(buffer.data(), encoded_len, bit_width);
    for (const auto& value : values) {
        T val = 0;
        bool result = decoder.Get(&val);
        EXPECT_TRUE(result);
        EXPECT_EQ(value, val);
    }
}

template <typename T>
void ValidateRleBatch(const std::vector<T>& values, int bit_width, uint8_t* expected_encoding, int expected_len) {
    faststring buffer;
    RleEncoder<T> encoder(&buffer, bit_width);

    for (const auto& value : values) {
        encoder.Put(value);
    }
    int encoded_len = encoder.Flush();

    if (expected_len != -1) {
        EXPECT_EQ(encoded_len, expected_len);
    }
    if (expected_encoding != nullptr) {
        EXPECT_EQ(memcmp(buffer.data(), expected_encoding, expected_len), 0)
                << "\n"
                << "Expected: " << hex_dump(expected_encoding, expected_len) << "\n"
                << "Got:      " << hex_dump(buffer.data(), buffer.size());
    }

    // Verify read
    RleDecoder<T> decoder(buffer.data(), encoded_len, bit_width);
    std::vector<T> to_check(values.size());
    ASSERT_TRUE(decoder.GetBatch(to_check.data(), values.size()));
    for (int i = 0; i < values.size(); ++i) {
        EXPECT_EQ(values[i], to_check[i]);
    }
}

TEST(Rle, SpecificSequences) {
    const int kTestLen = 1024;
    uint8_t expected_buffer[kTestLen];
    std::vector<uint64_t> values;

    // Test 50 0' followed by 50 1's
    values.resize(100);
    for (int i = 0; i < 50; ++i) {
        values[i] = 0;
    }
    for (int i = 50; i < 100; ++i) {
        values[i] = 1;
    }

    // expected_buffer valid for bit width <= 1 byte
    expected_buffer[0] = (50 << 1);
    expected_buffer[1] = 0;
    expected_buffer[2] = (50 << 1);
    expected_buffer[3] = 1;
    for (int width = 1; width <= 8; ++width) {
        ValidateRle(values, width, expected_buffer, 4);
    }

    for (int width = 9; width <= kMaxWidth; ++width) {
        ValidateRle(values, width, nullptr, 2 * (1 + BitUtil::Ceil(width, 8)));
    }

    // Test 100 0's and 1's alternating
    for (int i = 0; i < 100; ++i) {
        values[i] = i % 2;
    }
    int num_groups = BitUtil::Ceil(100, 8);
    expected_buffer[0] = (num_groups << 1) | 1;
    for (int i = 0; i < 100 / 8; ++i) {
        expected_buffer[i + 1] = 0b10101010; // 0xaa
    }
    // Values for the last 4 0 and 1's
    expected_buffer[1 + 100 / 8] = 0b00001010; // 0x0a

    // num_groups and expected_buffer only valid for bit width = 1
    ValidateRle(values, 1, expected_buffer, 1 + num_groups);
    for (int width = 2; width <= kMaxWidth; ++width) {
        int num_values = static_cast<int>(BitUtil::Ceil(100, 8)) * 8;
        ValidateRle(values, width, nullptr, 1 + BitUtil::Ceil(width * num_values, 8));
    }
}

// ValidateRle on 'num_vals' values with width 'bit_width'. If 'value' != -1, that value
// is used, otherwise alternating values are used.
void TestRleValues(int bit_width, int num_vals, int value = -1) {
    const uint64_t mod = bit_width == 64 ? 1ULL : 1ULL << bit_width;
    std::vector<uint64_t> values;
    for (uint64_t v = 0; v < num_vals; ++v) {
        values.push_back((value != -1) ? value : (bit_width == 64 ? v : (v % mod)));
    }
    ValidateRle(values, bit_width, nullptr, -1);
}

TEST(Rle, TestValues) {
    for (int width = 1; width <= kMaxWidth; ++width) {
        TestRleValues(width, 1);
        TestRleValues(width, 1024);
        TestRleValues(width, 1024, 0);
        TestRleValues(width, 1024, 1);
    }
}

class BitRle : public testing::Test {
public:
    BitRle() = default;

    ~BitRle() override = default;
};

// Tests all true/false values
TEST_F(BitRle, AllSame) {
    const int kTestLen = 1024;
    std::vector<bool> values;

    for (int v = 0; v < 2; ++v) {
        values.clear();
        for (int i = 0; i < kTestLen; ++i) {
            values.push_back(v ? true : false);
        }

        ValidateRle(values, 1, nullptr, 3);
    }
}

// Test that writes out a repeated group and then a literal
// group but flush before finishing.
TEST_F(BitRle, Flush) {
    std::vector<bool> values;
    for (int i = 0; i < 16; ++i) values.push_back(true);
    values.push_back(false);
    ValidateRle(values, 1, nullptr, -1);
    values.push_back(true);
    ValidateRle(values, 1, nullptr, -1);
    values.push_back(true);
    ValidateRle(values, 1, nullptr, -1);
    values.push_back(true);
    ValidateRle(values, 1, nullptr, -1);
}

// Test some random bool sequences.
TEST_F(BitRle, RandomBools) {
    int iters = 0;
    const int n_iters = 1;
    while (iters < n_iters) {
        srand(iters++);
        if (iters % 10000 == 0) LOG(ERROR) << "Seed: " << iters;
        std::vector<uint64_t> values;
        bool parity = false;
        for (int i = 0; i < 1000; ++i) {
            int group_size = rand() % 20 + 1; // NOLINT(*)
            if (group_size > 16) {
                group_size = 1;
            }
            for (int i = 0; i < group_size; ++i) {
                values.push_back(parity);
            }
            parity = !parity;
        }
        ValidateRle(values, (iters % kMaxWidth) + 1, nullptr, -1);
        ValidateRleBatch(values, (iters % kMaxWidth) + 1, nullptr, -1);
    }
}

// Test some random 64-bit sequences.
TEST_F(BitRle, Random64Bit) {
    int iters = 0;
    const int n_iters = 20;
    while (iters < n_iters) {
        srand(iters++);
        if (iters % 10000 == 0) LOG(ERROR) << "Seed: " << iters;
        std::vector<uint64_t> values;
        for (int i = 0; i < 1000; ++i) {
            int group_size = rand() % 20 + 1; // NOLINT(*)
            uint64_t cur_value = (static_cast<uint64_t>(rand()) << 32) + static_cast<uint64_t>(rand());
            if (group_size > 16) {
                group_size = 1;
            }
            for (int i = 0; i < group_size; ++i) {
                values.push_back(cur_value);
            }
        }
        ValidateRle(values, 64, nullptr, -1);
        ValidateRleBatch(values, 64, nullptr, -1);
    }
}

// Test a sequence of 1 0's, 2 1's, 3 0's. etc
// e.g. 011000111100000
TEST_F(BitRle, RepeatedPattern) {
    std::vector<bool> values;
    const int min_run = 1;
    const int max_run = 32;

    for (int i = min_run; i <= max_run; ++i) {
        int v = i % 2;
        for (int j = 0; j < i; ++j) {
            values.push_back(v);
        }
    }

    // And go back down again
    for (int i = max_run; i >= min_run; --i) {
        int v = i % 2;
        for (int j = 0; j < i; ++j) {
            values.push_back(v);
        }
    }

    ValidateRle(values, 1, nullptr, -1);
}

TEST_F(TestRle, TestBulkPut) {
    size_t run_length;
    bool val = false;

    faststring buffer(1);
    RleEncoder<bool> encoder(&buffer, 1);
    encoder.Put(true, 10);
    encoder.Put(false, 7);
    encoder.Put(true, 5);
    encoder.Put(true, 15);
    encoder.Flush();

    RleDecoder<bool> decoder(buffer.data(), encoder.len(), 1);
    run_length = decoder.GetNextRun(&val, std::numeric_limits<std::size_t>::max());
    ASSERT_TRUE(val);
    ASSERT_EQ(10, run_length);

    run_length = decoder.GetNextRun(&val, std::numeric_limits<std::size_t>::max());
    ASSERT_FALSE(val);
    ASSERT_EQ(7, run_length);

    run_length = decoder.GetNextRun(&val, std::numeric_limits<std::size_t>::max());
    ASSERT_TRUE(val);
    ASSERT_EQ(20, run_length);

    ASSERT_EQ(0, decoder.GetNextRun(&val, std::numeric_limits<std::size_t>::max()));
}

TEST_F(TestRle, TestGetNextRun) {
    // Repeat the test with different number of items
    for (int num_items = 7; num_items < 200; num_items += 13) {
        // Test different block patterns
        //    1: 01010101 01010101
        //    2: 00110011 00110011
        //    3: 00011100 01110001
        //    ...
        for (int block = 1; block <= 20; ++block) {
            faststring buffer(1);
            RleEncoder<bool> encoder(&buffer, 1);
            for (int j = 0; j < num_items; ++j) {
                encoder.Put(!!(j & 1), block);
            }
            encoder.Flush();

            RleDecoder<bool> decoder(buffer.data(), encoder.len(), 1);
            size_t count = num_items * block;
            for (int j = 0; j < num_items; ++j) {
                size_t run_length;
                bool val = false;
                DCHECK_GT(count, 0);
                run_length = decoder.GetNextRun(&val, std::numeric_limits<std::size_t>::max());
                run_length = std::min(run_length, count);

                ASSERT_EQ(!!(j & 1), val);
                ASSERT_EQ(block, run_length);
                count -= run_length;
            }
            DCHECK_EQ(count, 0);
        }
    }
}

// Generate a random bit string which consists of 'num_runs' runs,
// each with a random length between 1 and 100. Returns the number
// of values encoded (i.e the sum run length).
static size_t GenerateRandomBitString(int num_runs, faststring* enc_buf, string* string_rep) {
    RleEncoder<bool> enc(enc_buf, 1);
    int num_bits = 0;
    for (int i = 0; i < num_runs; i++) {
        int run_length = random() % 100;
        bool value = static_cast<bool>(i & 1);
        enc.Put(value, run_length);
        string_rep->append(run_length, value ? '1' : '0');
        num_bits += run_length;
    }
    enc.Flush();
    return num_bits;
}

TEST_F(TestRle, TestRoundTripRandomSequencesWithRuns) {
    srand(time(nullptr));

    // Test the limiting function of GetNextRun.
    const int kMaxToReadAtOnce = (random() % 20) + 1;

    // Generate a bunch of random bit sequences, and "round-trip" them
    // through the encode/decode sequence.
    for (int rep = 0; rep < 100; rep++) {
        faststring buf;
        std::string string_rep;
        int num_bits = GenerateRandomBitString(10, &buf, &string_rep);
        RleDecoder<bool> decoder(buf.data(), buf.size(), 1);
        std::string roundtrip_str;
        int rem_to_read = num_bits;
        size_t run_len;
        bool val = false;
        while (rem_to_read > 0 && (run_len = decoder.GetNextRun(&val, std::min(kMaxToReadAtOnce, rem_to_read))) != 0) {
            ASSERT_LE(run_len, kMaxToReadAtOnce);
            roundtrip_str.append(run_len, val ? '1' : '0');
            rem_to_read -= run_len;
        }

        ASSERT_EQ(string_rep, roundtrip_str);
    }
}
TEST_F(TestRle, TestSkip) {
    faststring buffer(1);
    RleEncoder<bool> encoder(&buffer, 1);

    // 0101010[1] 01010101 01
    //        "A"
    for (int j = 0; j < 18; ++j) {
        encoder.Put(!!(j & 1));
    }

    // 0011[00] 11001100 11001100 11001100 11001100
    //      "B"
    for (int j = 0; j < 19; ++j) {
        encoder.Put(!!(j & 1), 2);
    }

    // 000000000000 11[1111111111] 000000000000 111111111111
    //                   "C"
    // 000000000000 111111111111 0[00000000000] 111111111111
    //                                  "D"
    // 000000000000 111111111111 000000000000 111111111111
    for (int j = 0; j < 12; ++j) {
        encoder.Put(!!(j & 1), 12);
    }
    encoder.Flush();

    bool val = false;
    size_t run_length;
    RleDecoder<bool> decoder(buffer.data(), encoder.len(), 1);

    size_t not_null_cnt = 0;
    // position before "A"
    ASSERT_TRUE(decoder.Skip(7, &not_null_cnt));
    ASSERT_EQ(3, not_null_cnt);
    run_length = decoder.GetNextRun(&val, std::numeric_limits<std::size_t>::max());
    ASSERT_TRUE(val);
    ASSERT_EQ(1, run_length);

    // position before "B"
    not_null_cnt = 0;
    ASSERT_TRUE(decoder.Skip(14, &not_null_cnt));
    ASSERT_EQ(7, not_null_cnt);
    run_length = decoder.GetNextRun(&val, std::numeric_limits<std::size_t>::max());
    ASSERT_FALSE(val);
    ASSERT_EQ(2, run_length);

    // position before "C"
    not_null_cnt = 0;
    ASSERT_TRUE(decoder.Skip(46, &not_null_cnt));
    ASSERT_EQ(18, not_null_cnt);
    run_length = decoder.GetNextRun(&val, std::numeric_limits<std::size_t>::max());
    ASSERT_TRUE(val);
    ASSERT_EQ(10, run_length);

    // position before "D"
    not_null_cnt = 0;
    ASSERT_TRUE(decoder.Skip(49, &not_null_cnt));
    ASSERT_EQ(24, not_null_cnt);
    run_length = decoder.GetNextRun(&val, std::numeric_limits<std::size_t>::max());
    ASSERT_FALSE(val);
    ASSERT_EQ(11, run_length);

    encoder.Flush();
}

TEST_F(TestRle, TestBatch) {
    faststring buffer;
    RleEncoder<int> encoder(&buffer, 16);
    std::vector<int> values;
    for (int i = 0; i < 1024; ++i) {
        values.push_back(i);
        encoder.Put(i);
    }
    encoder.Flush();

    RleDecoder<int> decoder(buffer.data(), buffer.size(), 16);
    std::vector<int> to_check(2048);
    ASSERT_FALSE(decoder.GetBatch(&to_check[0], 2048));
}

TEST_F(TestRle, TestGetBatchWithDict) {
    faststring buffer;
    RleEncoder<int> encoder(&buffer, 16);
    std::vector<int> values;
    std::vector<int> dict;
    for (int i = 0; i < 1024; ++i) {
        dict.push_back(i % 5);
        values.push_back(dict[i]);
        encoder.Put(i);
    }
    encoder.Flush();

    RleBatchDecoder<int> decoder(buffer.data(), buffer.size(), 16);
    std::vector<int> to_check(2048);
    auto n = decoder.GetBatchWithDict(dict.data(), dict.size(), &to_check[0], 2048);
    for (int i = 0; i < values.size(); i++) {
        ASSERT_EQ(to_check[i], values[i]);
    }
    ASSERT_EQ(1024, n);
}

TEST_F(TestRle, TestGetBatchWithDictOutOfRange) {
    faststring buffer;
    RleEncoder<int> encoder(&buffer, 16);
    std::vector<int> values;
    std::vector<int> dict;
    for (int i = 0; i < 1023; i++) {
        dict.push_back(i % 5);
    }
    for (int i = 0; i < 1023; ++i) {
        values.push_back(dict[i]);
        encoder.Put(i);
    }
    values.push_back(dict[0]);
    encoder.Put(1024);
    encoder.Flush();

    RleBatchDecoder<int> decoder(buffer.data(), buffer.size(), 16);
    std::vector<int> to_check(2048);
    auto n = decoder.GetBatchWithDict(dict.data(), dict.size(), &to_check[0], 2048);
    ASSERT_EQ(-1, n);
}

// GetBitBatchAsBytes decodes exactly what GetBatch does for 1-bit RLE data: repeated and literal runs, batch
// sizes that cut runs anywhere, mixing with GetBatch on one stream, and a truncated stream.
// Skip jumps over whole runs on the bytes and over literal values without decoding them. Wherever it starts
// (between runs or inside one) and lands, it must reach the same value and count the same non-zero values as
// reading the values one by one.
template <typename T>
static void check_skip_matches_reading(int bit_width) {
    const uint64_t mask = bit_width == 64 ? ~0ULL : (1ULL << bit_width) - 1;
    for (int pattern = 0; pattern < 3; pattern++) {
        std::mt19937_64 rng(bit_width * 10 + pattern);
        std::vector<T> values;
        faststring buffer;
        RleEncoder<T> encoder(&buffer, bit_width);
        while (values.size() < 50000) {
            T v;
            if (pattern == 0) { // random: mostly literal runs
                v = static_cast<T>(rng() & mask);
            } else if (pattern == 1) { // sparse non-zero: short repeated runs between literal groups
                v = static_cast<T>(rng() % 20 == 0 ? rng() & mask : 0);
            } else { // long repeated runs
                v = static_cast<T>((values.size() / 700) % 2 == 0 ? 0 : mask);
            }
            size_t run = rng() % 4 == 0 ? 1 + rng() % 30 : 1;
            for (size_t i = 0; i < run; i++) {
                encoder.Put(v);
                values.push_back(v);
            }
        }
        encoder.Flush();
        std::vector<size_t> non_zero_before(values.size() + 1, 0);
        for (size_t i = 0; i < values.size(); i++) {
            non_zero_before[i + 1] = non_zero_before[i] + (values[i] != 0);
        }

        for (int t = 0; t < 300; t++) {
            size_t target = rng() % values.size();
            size_t first = rng() % (target + 1);
            RleDecoder<T> decoder(buffer.data(), static_cast<int>(buffer.size()), bit_width);
            size_t non_zero = 0;
            ASSERT_TRUE(decoder.Skip(first, &non_zero));
            ASSERT_EQ(non_zero_before[first], non_zero) << "width " << bit_width << " pattern " << pattern;
            ASSERT_TRUE(decoder.Skip(target - first));
            // read a few values, then skip again from inside a run
            size_t pos = target;
            for (int k = 0; k < 3 && pos < values.size(); k++, pos++) {
                T got;
                ASSERT_TRUE(decoder.Get(&got));
                ASSERT_EQ(values[pos], got) << "width " << bit_width << " pattern " << pattern << " pos " << pos;
            }
            if (pos < values.size()) {
                size_t more = rng() % (values.size() - pos);
                non_zero = 0;
                ASSERT_TRUE(decoder.Skip(more, &non_zero));
                ASSERT_EQ(non_zero_before[pos + more] - non_zero_before[pos], non_zero);
                T got;
                ASSERT_TRUE(decoder.Get(&got));
                ASSERT_EQ(values[pos + more], got) << "width " << bit_width << " pattern " << pattern;
            }
        }

        RleDecoder<T> decoder(buffer.data(), static_cast<int>(buffer.size()), bit_width);
        ASSERT_TRUE(decoder.Skip(values.size()));
        RleDecoder<T> cut(buffer.data(), static_cast<int>(buffer.size() / 2), bit_width);
        ASSERT_FALSE(cut.Skip(values.size()));
    }
}

TEST(Rle, SkipMatchesReading) {
    check_skip_matches_reading<bool>(1);
    check_skip_matches_reading<uint8_t>(3);
    check_skip_matches_reading<uint8_t>(8);
    check_skip_matches_reading<uint16_t>(13);
    check_skip_matches_reading<uint32_t>(32);
    check_skip_matches_reading<uint64_t>(64);
}

TEST(Rle, GetBitBatchAsBytesMatchesGetBatch) {
    std::mt19937 rng(53);
    for (int pattern = 0; pattern < 4; pattern++) {
        std::vector<int16_t> values(30000);
        for (size_t i = 0; i < values.size(); i++) {
            switch (pattern) {
            case 0: // sparse zeros: short repeated runs with literal groups between them
                values[i] = rng() % 20 != 0;
                break;
            case 1: // random: literal runs
                values[i] = rng() % 2;
                break;
            case 2: // long runs
                values[i] = (i / 1000) % 2;
                break;
            default: // all ones: one long repeated run
                values[i] = 1;
                break;
            }
        }
        faststring buffer;
        RleEncoder<int16_t> encoder(&buffer, 1);
        for (auto v : values) encoder.Put(v);
        encoder.Flush();

        RleDecoder<int16_t> decoder(buffer.data(), static_cast<int>(buffer.size()), 1);
        size_t pos = 0;
        bool use_bytes = true;
        while (pos < values.size()) {
            size_t n = std::min<size_t>(values.size() - pos, 1 + rng() % 3000);
            if (use_bytes) {
                std::vector<uint8_t> got(n);
                ASSERT_TRUE(decoder.GetBitBatchAsBytes(got.data(), n)) << "pattern " << pattern << " pos " << pos;
                for (size_t i = 0; i < n; i++) {
                    ASSERT_EQ(values[pos + i], got[i]) << "pattern " << pattern << " value " << pos + i;
                }
            } else {
                std::vector<int16_t> got(n);
                ASSERT_TRUE(decoder.GetBatch(got.data(), n)) << "pattern " << pattern << " pos " << pos;
                for (size_t i = 0; i < n; i++) {
                    ASSERT_EQ(values[pos + i], got[i]) << "pattern " << pattern << " value " << pos + i;
                }
            }
            pos += n;
            use_bytes = rng() % 4 != 0;
        }

        // a stream cut in the middle fails the same way as GetBatch
        int cut = static_cast<int>(buffer.size() / 2);
        RleDecoder<int16_t> short_decoder(buffer.data(), cut, 1);
        RleDecoder<int16_t> short_reference(buffer.data(), cut, 1);
        std::vector<uint8_t> got(values.size());
        std::vector<int16_t> expected(values.size());
        ASSERT_EQ(short_reference.GetBatch(expected.data(), values.size()),
                  short_decoder.GetBitBatchAsBytes(got.data(), values.size()));
    }
}

} // namespace starrocks
