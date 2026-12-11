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
//   https://github.com/apache/incubator-doris/blob/master/be/test/olap/rowset/segment_v2/binary_prefix_page_test.cpp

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

#include "storage/rowset/binary_prefix_page.h"

#include <gtest/gtest.h>

#include <iostream>
#include <string>
#include <vector>

#include "base/testutil/assert.h"
#include "column/binary_column.h"
#include "common/logging.h"
#include "runtime/mem_pool.h"
#include "storage/olap_common.h"
#include "storage/rowset/page_decoder.h"
#include "storage/types.h"

namespace starrocks {

class BinaryPrefixPageTest : public testing::Test {
public:
    void test_encode_and_decode2() {
        std::vector<std::string> test_data;
        test_data.emplace_back("ab");
        test_data.emplace_back("c");
        std::vector<Slice> slices;
        for (auto& i : test_data) {
            Slice s(i);
            slices.emplace_back(s);
        }
        // encode
        PageBuilderOptions options;
        BinaryPrefixPageBuilder page_builder(options);

        size_t count = slices.size();
        const Slice* ptr = &slices[0];
        count = page_builder.add(reinterpret_cast<const uint8_t*>(ptr), count);

        OwnedSlice dict_slice = page_builder.finish()->build();

        auto page_decoder = std::make_unique<BinaryPrefixPageDecoder<TYPE_VARCHAR>>(dict_slice.slice());
        Status ret = page_decoder->init();
        ASSERT_TRUE(ret.ok());

        Slice slice("c");
        bool exact_match;
        ret = page_decoder->seek_at_or_after_value(&slice, &exact_match);
        ASSERT_TRUE(ret.ok());
        ASSERT_TRUE(exact_match);
    }

    void test_vectorized() {
        std::vector<std::string> test_data;
        for (int i = 1000; i < 1038; ++i) {
            test_data.push_back(std::to_string(i));
        }
        std::vector<Slice> slices;
        for (auto& i : test_data) {
            Slice s(i);
            slices.emplace_back(s);
        }
        // encode
        PageBuilderOptions options;
        BinaryPrefixPageBuilder page_builder(options);

        size_t count = slices.size();
        const Slice* ptr = &slices[0];
        count = page_builder.add(reinterpret_cast<const uint8_t*>(ptr), count);

        OwnedSlice dict_slice = page_builder.finish()->build();
        ASSERT_EQ(slices.size(), page_builder.count());
        ASSERT_FALSE(page_builder.is_page_full());

        //check first value and last value
        Slice first_value;
        page_builder.get_first_value(&first_value);
        ASSERT_EQ(slices[0], first_value);
        Slice last_value;
        page_builder.get_last_value(&last_value);
        ASSERT_EQ(slices[count - 1], last_value);

        auto page_decoder = std::make_unique<BinaryPrefixPageDecoder<TYPE_VARCHAR>>(dict_slice.slice());
        Status ret = page_decoder->init();
        ASSERT_TRUE(ret.ok());
        // because every slice is unique
        ASSERT_EQ(slices.size(), page_decoder->count());

        //check values
        auto column = BinaryColumn::create();
        size_t size = slices.size();
        ret = page_decoder->next_batch(&size, column.get());
        ASSERT_TRUE(ret.ok());
        ASSERT_EQ(slices.size(), size);
        for (int i = 1000; i < 1038; ++i) {
            ASSERT_EQ(std::to_string(i), column->get_slice(i - 1000));
        }

        ret = page_decoder->seek_to_position_in_page(15);
        ASSERT_TRUE(ret.ok());
        auto column2 = BinaryColumn::create();
        ret = page_decoder->next_batch(&size, column2.get());
        ASSERT_TRUE(ret.ok());
        ASSERT_EQ(23, size);
        for (int i = 1015; i < 1038; ++i) {
            ASSERT_EQ(std::to_string(i), column2->get_slice(i - 1015));
        }

        ret = page_decoder->seek_to_position_in_page(0);
        ASSERT_TRUE(ret.ok());
        auto column3 = BinaryColumn::create();
        SparseRange<> read_range;
        read_range.add(Range<>(0, 10));
        read_range.add(Range<>(15, 25));
        read_range.add(Range<>(28, 38));
        ret = page_decoder->next_batch(read_range, column3.get());
        ASSERT_TRUE(ret.ok());
        ASSERT_EQ(30, column3->size());
        for (int i = 1000; i < 1010; ++i) {
            ASSERT_EQ(std::to_string(i), column3->get_slice(i - 1000));
        }
        for (int i = 1015; i < 1025; ++i) {
            ASSERT_EQ(std::to_string(i), column3->get_slice(i - 1015 + 10));
        }
        for (int i = 1028; i < 1038; ++i) {
            ASSERT_EQ(std::to_string(i), column3->get_slice(i - 1028 + 20));
        }

        std::string v1_string = std::to_string(1039);
        auto v1 = Slice(v1_string);
        bool exact_match;
        ret = page_decoder->seek_at_or_after_value(&v1, &exact_match);
        ASSERT_TRUE(ret.is_not_found());

        std::string v2_string = std::to_string(1000);
        auto v2 = Slice(v2_string);
        ret = page_decoder->seek_at_or_after_value(&v2, &exact_match);
        ASSERT_TRUE(ret.ok());
        ASSERT_TRUE(exact_match);

        std::string v3_string = std::to_string(1037);
        auto v3 = Slice(v3_string);
        ret = page_decoder->seek_at_or_after_value(&v3, &exact_match);
        ASSERT_TRUE(ret.ok());
        ASSERT_TRUE(exact_match);

        std::string v4_string = std::to_string(100);
        auto v4 = Slice(v4_string);
        ret = page_decoder->seek_at_or_after_value(&v4, &exact_match);
        ASSERT_TRUE(ret.ok());
        ASSERT_TRUE(!exact_match);
    }
};

// NOLINTNEXTLINE
TEST_F(BinaryPrefixPageTest, TestEncodeAndDecode2) {
    test_encode_and_decode2();
}

// NOLINTNEXTLINE
TEST_F(BinaryPrefixPageTest, TestVectorized) {
    test_vectorized();
}

// Reads that follow each other without a seek continue after the last value read: ParsedPageV1::seek() does not
// move the decoder when the position is where the previous read ended. Every CHAR value comes back without its
// '\0' padding, the first of a read included.
TEST_F(BinaryPrefixPageTest, TestConsecutiveReadsWithoutSeek) {
    std::vector<std::string> values;
    for (int i = 0; i < 100; ++i) {
        std::string v = "value " + std::to_string(1000 + i);
        v.resize(16, '\0'); // stored like a CHAR(16)
        values.push_back(v);
    }
    std::vector<Slice> slices(values.begin(), values.end());
    PageBuilderOptions options;
    BinaryPrefixPageBuilder page_builder(options);
    ASSERT_EQ(slices.size(), page_builder.add(reinterpret_cast<const uint8_t*>(slices.data()), slices.size()));
    OwnedSlice page = page_builder.finish()->build();

    auto check = [&](PageDecoder* decoder, bool trimmed) {
        ASSERT_OK(decoder->init());
        auto column = BinaryColumn::create();
        size_t total = 0;
        for (size_t n : {1, 7, 16, 3, 50, 40}) { // more than the 100 values in all
            size_t read = n;
            ASSERT_OK(decoder->next_batch(&read, column.get()));
            ASSERT_EQ(std::min(n, values.size() - total), read);
            total += read;
            ASSERT_EQ(total, decoder->current_index());
        }
        ASSERT_EQ(values.size(), column->size());
        for (size_t i = 0; i < values.size(); ++i) {
            std::string expected = trimmed ? "value " + std::to_string(1000 + i) : values[i];
            ASSERT_EQ(Slice(expected), column->get_slice(i)) << i;
        }
        size_t read = 5;
        ASSERT_OK(decoder->next_batch(&read, column.get()));
        ASSERT_EQ(0, read);
    };
    BinaryPrefixPageDecoder<TYPE_VARCHAR> varchar_decoder(page.slice());
    check(&varchar_decoder, false);
    BinaryPrefixPageDecoder<TYPE_CHAR> char_decoder(page.slice());
    check(&char_decoder, true);

    // a read of several ranges, then a plain read that continues after the last range
    BinaryPrefixPageDecoder<TYPE_VARCHAR> decoder(page.slice());
    ASSERT_OK(decoder.init());
    SparseRange<> ranges;
    ranges.add(Range<>(3, 10));
    ranges.add(Range<>(40, 45));
    auto column = BinaryColumn::create();
    ASSERT_OK(decoder.next_batch(ranges, column.get()));
    ASSERT_EQ(12, column->size());
    ASSERT_EQ(45, decoder.current_index());
    size_t read = 3;
    ASSERT_OK(decoder.next_batch(&read, column.get()));
    ASSERT_EQ(3, read);
    for (size_t i = 0; i < 3; ++i) {
        ASSERT_EQ(Slice(values[45 + i]), column->get_slice(12 + i));
    }
}

// A read does not decode the value after the last one it returns: that value may be large and never asked for, as
// when a lookup reads one short dictionary entry next to a long one. Here the value after "aaa" cannot be decoded, so
// a read of "aaa" that succeeds did not decode it; reading that value then fails.
TEST_F(BinaryPrefixPageTest, TestReadDoesNotDecodeTheNextValue) {
    std::vector<std::string> values = {"aaa", "bbb", "ccc"};
    std::vector<Slice> slices(values.begin(), values.end());
    PageBuilderOptions options;
    BinaryPrefixPageBuilder page_builder(options);
    ASSERT_EQ(slices.size(), page_builder.add(reinterpret_cast<const uint8_t*>(slices.data()), slices.size()));
    OwnedSlice page = page_builder.finish()->build();
    std::string data(page.slice().data, page.slice().size);
    // each entry is its shared length, its non-shared length and its non-shared bytes: "bbb" starts at byte 5
    ASSERT_EQ(std::string("\x00\x03"
                          "aaa"
                          "\x00\x03"
                          "bbb",
                          10),
              data.substr(0, 10));
    data[6] = '\x7f'; // a non-shared length that runs past the end of the page
    BinaryPrefixPageDecoder<TYPE_VARCHAR> decoder{Slice(data)};
    ASSERT_OK(decoder.init());
    auto column = BinaryColumn::create();
    size_t n = 1;
    ASSERT_OK(decoder.next_batch(&n, column.get()));
    ASSERT_EQ(1, n);
    ASSERT_EQ("aaa", column->get_slice(0).to_string());
    ASSERT_EQ(1, decoder.current_index());
    n = 1;
    ASSERT_TRUE(decoder.next_batch(&n, column.get()).is_corruption());
}

} // namespace starrocks
