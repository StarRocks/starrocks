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
//   https://github.com/apache/incubator-doris/blob/master/be/test/olap/rowset/segment_v2/binary_plain_page_test.cpp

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

#include "storage/rowset/binary_plain_page.h"

#include <gtest/gtest.h>
#include <jemalloc/jemalloc.h>

#include <algorithm>
#include <cstdio>
#include <string>
#include <vector>

#include "base/testutil/assert.h"
#include "column/binary_column.h"
#include "column/chunk_factory.h"
#include "column/nullable_column.h"
#include "column/vectorized_fwd.h"
#include "gutil/casts.h"
#include "runtime/mem_pool.h"
#include "storage/chunk_helper.h"
#include "storage/olap_common.h"
#include "storage/types.h"
#include "storage_primitive/column_predicate_factory.h"
#include "storage_primitive/range.h"
#include "types/type_descriptor.h"

namespace starrocks {

class BinaryPlainPageTest : public testing::Test {
public:
    BinaryPlainPageTest() = default;

    ~BinaryPlainPageTest() override = default;

    template <class PageBuilderType, class PageDecoderType, bool vectorize = false>
    void TestBinarySeekByValueSmallPage() {
        std::vector<Slice> slices;
        slices.emplace_back("Hello");
        slices.emplace_back(",");
        slices.emplace_back("StarRocks");

        PageBuilderOptions options;
        options.data_page_size = 256 * 1024;
        PageBuilderType page_builder(options);
        size_t count = slices.size();

        Slice* ptr = &slices[0];
        count = page_builder.add(reinterpret_cast<const uint8_t*>(ptr), count);

        OwnedSlice owned_slice = page_builder.finish()->build();

        //check first value and last value
        Slice first_value;
        page_builder.get_first_value(&first_value);
        ASSERT_EQ(slices[0], first_value);
        Slice last_value;
        page_builder.get_last_value(&last_value);
        ASSERT_EQ(slices[count - 1], last_value);

        PageDecoderType page_decoder(owned_slice.slice());
        Status status = page_decoder.init();
        ASSERT_TRUE(status.ok());

        //test1

        auto column = BinaryColumn::create();
        column->reserve(1024);
        size_t size = 1024;
        status = page_decoder.next_batch(&size, column.get());
        ASSERT_TRUE(status.ok());
        ASSERT_EQ(3U, size);
        ASSERT_EQ("['Hello', ',', 'StarRocks']", column->debug_string());

        size = 1024;
        auto column1 = BinaryColumn::create();
        ASSERT_OK(page_decoder.seek_to_position_in_page(2));
        status = page_decoder.next_batch(&size, column1.get());
        ASSERT_TRUE(status.ok());
        ASSERT_EQ(1, size);
        ASSERT_EQ("StarRocks", column1->immutable_data()[0]);

        auto column2 = BinaryColumn::create();
        ASSERT_OK(page_decoder.seek_to_position_in_page(0));
        SparseRange<> read_range;
        read_range.add(Range<>(0, 1));
        read_range.add(Range<>(2, 3));
        status = page_decoder.next_batch(read_range, column2.get());
        ASSERT_TRUE(status.ok());
        ASSERT_EQ(2, column2->size());
        ASSERT_EQ("['Hello', 'StarRocks']", column2->debug_string());
    }
};

// NOLINTNEXTLINE
TEST_F(BinaryPlainPageTest, test_seek_by_value) {
    TestBinarySeekByValueSmallPage<BinaryPlainPageBuilder, BinaryPlainPageDecoder<TYPE_VARCHAR>, false>();
    TestBinarySeekByValueSmallPage<BinaryPlainPageBuilder, BinaryPlainPageDecoder<TYPE_VARCHAR>, true>();
}

// NOLINTNEXTLINE
TEST_F(BinaryPlainPageTest, test_reserve_head) {
    PageBuilderOptions options;
    options.data_page_size = 256 * 1024;
    BinaryPlainPageBuilder builder(options);
    builder.reserve_head(4);
    Slice slices[] = {
            "first value", "second value", "third value", "fourth value", "fifth value",
    };

    ASSERT_EQ(5, builder.add((const uint8_t*)slices, 5));
    for (int i = 0; i < 5; i++) {
        EXPECT_EQ(slices[i], builder.get_value(i));
    }

    OwnedSlice data_with_head = builder.finish()->build();

    Slice slice;
    EXPECT_EQ(5, builder.count());

    ASSERT_TRUE(builder.get_first_value(&slice).ok());
    EXPECT_EQ(slices[0], slice);

    ASSERT_TRUE(builder.get_last_value(&slice).ok());
    EXPECT_EQ(slices[4], slice);

    Slice data_without_head = data_with_head.slice();
    data_without_head.remove_prefix(4);

    BinaryPlainPageDecoder<TYPE_VARCHAR> decoder(data_without_head);
    ASSERT_TRUE(decoder.init().ok());
    ASSERT_EQ(5, decoder.count());
    for (uint32_t i = 0; i < 5; i++) {
        EXPECT_EQ(slices[i], decoder.string_at_index(i));
    }

    auto column = BinaryColumn::create();
    SparseRange<> range(0, 5);
    ASSERT_OK(decoder.next_batch(range, column.get()));
    ASSERT_EQ(column->debug_string(), "['first value', 'second value', 'third value', 'fourth value', 'fifth value']");

    ASSERT_OK(decoder.seek_to_position_in_page(0));
    ASSERT_OK(decoder.next_batch(SparseRange<>(0, 1), column.get()));
    ASSERT_EQ(column->debug_string(),
              "['first value', 'second value', 'third value', 'fourth value', 'fifth value', 'first value']");
}

// The buffer grows as values are appended instead of being reserved whole by reset(): a builder with a 1 MB page, the
// size of a dictionary page, writes a page of a few values into a buffer far smaller than the page, and after reset()
// fills a page to its size limit again.
TEST_F(BinaryPlainPageTest, test_buffer_grows_with_the_page) {
    PageBuilderOptions options;
    options.data_page_size = 1024 * 1024;
    BinaryPlainPageBuilder builder(options);

    Slice few[] = {"a", "bb", "ccc"};
    ASSERT_EQ(3, builder.add((const uint8_t*)few, 3));
    faststring* small = builder.finish();
    ASSERT_LT(small->capacity(), size_t(1024));
    OwnedSlice small_page = small->build();
    BinaryPlainPageDecoder<TYPE_VARCHAR> small_decoder(small_page.slice());
    ASSERT_TRUE(small_decoder.init().ok());
    ASSERT_EQ(3, small_decoder.count());
    for (uint32_t i = 0; i < 3; i++) {
        EXPECT_EQ(few[i], small_decoder.string_at_index(i));
    }

    builder.reset();
    std::vector<std::string> values;
    while (!builder.is_page_full()) {
        values.emplace_back("value-" + std::to_string(values.size()));
        Slice s(values.back());
        ASSERT_EQ(1, builder.add((const uint8_t*)&s, 1));
    }
    ASSERT_GT(builder.size(), options.data_page_size);
    OwnedSlice full_page = builder.finish()->build();
    BinaryPlainPageDecoder<TYPE_VARCHAR> decoder(full_page.slice());
    ASSERT_TRUE(decoder.init().ok());
    ASSERT_EQ(values.size(), decoder.count());
    for (uint32_t i = 0; i < values.size(); i++) {
        ASSERT_EQ(Slice(values[i]), decoder.string_at_index(i)) << "at index " << i;
    }
}

// After the first page the buffer holds a page and reset() keeps it, so add() no longer scans each batch for the room
// to reserve. The pages written after that, with values of uneven lengths and on the last page one value longer than
// the room left in the buffer, decode back.
TEST_F(BinaryPlainPageTest, test_pages_after_the_buffer_holds_a_page) {
    PageBuilderOptions options;
    options.data_page_size = 64 * 1024;
    BinaryPlainPageBuilder builder(options);
    for (int page = 0; page < 3; page++) {
        std::vector<std::string> values;
        for (size_t i = 0; i < 20000; i++) {
            values.emplace_back(page == 2 && i == 1500 ? std::string(32 * 1024, 'x')
                                                       : std::string(i % 64, static_cast<char>('a' + i % 26)));
        }
        std::vector<Slice> slices(values.begin(), values.end());
        uint32_t added = 0;
        while (added < slices.size()) {
            uint32_t n = std::min<uint32_t>(1000, slices.size() - added);
            uint32_t got = builder.add(reinterpret_cast<const uint8_t*>(slices.data() + added), n);
            added += got;
            if (got < n) {
                break;
            }
        }
        ASSERT_TRUE(builder.is_page_full());
        ASSERT_GT(added, 1500);
        faststring* encoded = builder.finish();
        std::string bytes(reinterpret_cast<const char*>(encoded->data()), encoded->size());
        BinaryPlainPageDecoder<TYPE_VARCHAR> decoder((Slice(bytes)));
        ASSERT_TRUE(decoder.init().ok());
        ASSERT_EQ(added, decoder.count());
        for (uint32_t i = 0; i < added; i++) {
            ASSERT_EQ(slices[i], decoder.string_at_index(i)) << "page " << page << " index " << i;
        }
        builder.reset();
    }
}

// A page stored uncompressed hands its buffer out, and the column writer gives the builder the compression buffer in
// its place: a little under a page when compression saved a little. Pages written into such a buffer decode back.
TEST_F(BinaryPlainPageTest, test_pages_after_the_buffer_is_swapped) {
    PageBuilderOptions options;
    options.data_page_size = 64 * 1024;
    BinaryPlainPageBuilder builder(options);
    std::vector<std::string> values;
    for (size_t i = 0; i < 40000; i++) {
        values.emplace_back(std::to_string(i % 100));
    }
    std::vector<Slice> slices(values.begin(), values.end());
    size_t next = 0;
    for (int page = 0; page < 3; page++) {
        uint32_t added = builder.add(reinterpret_cast<const uint8_t*>(slices.data() + next), slices.size() - next);
        ASSERT_TRUE(builder.is_page_full());
        faststring* encoded = builder.finish();
        OwnedSlice owned = encoded->build();
        BinaryPlainPageDecoder<TYPE_VARCHAR> decoder(owned.slice());
        ASSERT_TRUE(decoder.init().ok());
        ASSERT_EQ(added, decoder.count());
        for (uint32_t i = 0; i < added; i++) {
            ASSERT_EQ(slices[next + i], decoder.string_at_index(i)) << "page " << page << " index " << i;
        }
        // What ScalarColumnWriter::finish_current_page() does with a page it stores uncompressed.
        faststring compression_buffer;
        compression_buffer.reserve(63 * 1024);
        encoded->swap(compression_buffer);
        builder.reset();
        next += added;
    }
}

// Values longer than the page, one per page and each a little longer than the last, with the buffer kept between pages
// as a column writer keeps it when the page compresses. The buffer grows before the value is added, with room for the
// trailer, so finish() appends the trailer without allocating the buffer again and copying the value.
TEST_F(BinaryPlainPageTest, test_value_longer_than_the_page_leaves_room_for_the_trailer) {
    PageBuilderOptions options;
    options.data_page_size = 64 * 1024;
    BinaryPlainPageBuilder builder(options);
    for (size_t page = 0; page < 4; page++) {
        std::string value(96 * 1024 + 16 * page, static_cast<char>('a' + page));
        Slice s(value);
        ASSERT_EQ(1, builder.add((const uint8_t*)&s, 1));
        ASSERT_TRUE(builder.is_page_full());
        const void* data = builder.get_value(0).data;
        faststring* encoded = builder.finish();
        ASSERT_EQ(data, static_cast<const void*>(encoded->data())) << "page " << page;
        std::string bytes(reinterpret_cast<const char*>(encoded->data()), encoded->size());
        BinaryPlainPageDecoder<TYPE_VARCHAR> decoder((Slice(bytes)));
        ASSERT_TRUE(decoder.init().ok());
        ASSERT_EQ(1, decoder.count());
        ASSERT_EQ(s, decoder.string_at_index(0)) << "page " << page;
        builder.reset();
    }
}

// A page stored uncompressed hands its buffer out and the builder gets the compression buffer back, the size of the
// page compressed: here LZ4 saved 5%, a little under what the next page needs. add() grows it to the page when the next
// page starts, while it holds no value, so the values fill it without moving it. finish() then takes the full page past
// the page for its trailer, as main does, with room under the tenth free that would make the column writer shrink it,
// and in the jemalloc size class of the page: the column writer hands it out without another copy.
TEST_F(BinaryPlainPageTest, test_swapped_buffer_grows_before_the_next_page) {
    PageBuilderOptions options;
    options.data_page_size = 64 * 1024;
    BinaryPlainPageBuilder builder(options);
    std::vector<std::string> values;
    for (size_t i = 0; i < 2000; i++) {
        values.emplace_back(200, static_cast<char>('a' + i % 26));
    }
    std::vector<Slice> slices(values.begin(), values.end());
    // The compression buffer the builder got back after the last page.
    const void* swapped = nullptr;
    for (int page = 0; page < 3; page++) {
        const void* data = nullptr;
        int moves = 0;
        size_t added = 0;
        while (!builder.is_page_full()) {
            ASSERT_EQ(1, builder.add(reinterpret_cast<const uint8_t*>(&slices[added]), 1));
            added++;
            const void* now = builder.get_value(0).data;
            moves += (data != nullptr && now != data);
            data = now;
        }
        if (page > 0) {
            ASSERT_NE(swapped, data) << "page " << page;
            ASSERT_EQ(0, moves) << "page " << page;
            ASSERT_EQ(options.data_page_size, builder.buffer_capacity()) << "page " << page;
        }
        faststring* encoded = builder.finish();
        // The checks finish_current_page() makes before it hands out a page stored uncompressed.
        ASSERT_LT(1.0 - static_cast<double>(encoded->size()) / encoded->capacity(), 0.1) << "page " << page;
        ASSERT_FALSE(builder.shrinking_saves_a_size_class(*encoded)) << "page " << page;
        OwnedSlice owned = encoded->build();
        BinaryPlainPageDecoder<TYPE_VARCHAR> decoder(owned.slice());
        ASSERT_TRUE(decoder.init().ok());
        ASSERT_EQ(added, decoder.count());
        for (uint32_t i = 0; i < added; i++) {
            ASSERT_EQ(slices[i], decoder.string_at_index(i)) << "page " << page << " index " << i;
        }
        // What ScalarColumnWriter::finish_current_page() does with a page it stores uncompressed.
        faststring compression_buffer;
        compression_buffer.reserve(owned.slice().size * 95 / 100);
        swapped = compression_buffer.data();
        encoded->swap(compression_buffer);
        builder.reset();
    }
}

// Every value gets room for the page as finish() writes it if the page ends there, the offsets and the count
// included, unless the value fills the page and fits in the buffer as it is. So finish() does not move the buffer for
// a value of almost a 1 MB dictionary page added to a small buffer one value at a time, as a dictionary page is built,
// whether it fills the page or leaves it exactly full, nor for a last value that fills the page and does not fit in a
// swapped buffer.
TEST_F(BinaryPlainPageTest, test_page_is_not_copied_in_finish) {
    {
        PageBuilderOptions options;
        options.data_page_size = 1024 * 1024;
        BinaryPlainPageBuilder builder(options);
        std::string small(1024, 's');
        std::string large(1048000, 'l');
        ASSERT_TRUE(builder.add_slice(Slice(small)));
        ASSERT_TRUE(builder.add_slice(Slice(large)));
        ASSERT_TRUE(builder.is_page_full());
        const void* data = builder.get_value(0).data;
        faststring* encoded = builder.finish();
        ASSERT_EQ(data, static_cast<const void*>(encoded->data()));
        std::string bytes(reinterpret_cast<const char*>(encoded->data()), encoded->size());
        BinaryPlainPageDecoder<TYPE_VARCHAR> decoder((Slice(bytes)));
        ASSERT_TRUE(decoder.init().ok());
        ASSERT_EQ(2, decoder.count());
        ASSERT_EQ(Slice(small), decoder.string_at_index(0));
        ASSERT_EQ(Slice(large), decoder.string_at_index(1));
    }
    {
        // One value whose page, with its offset and the count, is exactly the 1 MB page: not past it, so not full.
        PageBuilderOptions options;
        options.data_page_size = 1024 * 1024;
        BinaryPlainPageBuilder builder(options);
        std::string value(options.data_page_size - 2 * sizeof(uint32_t), 'e');
        ASSERT_TRUE(builder.add_slice(Slice(value)));
        ASSERT_FALSE(builder.is_page_full());
        const void* data = builder.get_value(0).data;
        faststring* encoded = builder.finish();
        ASSERT_EQ(data, static_cast<const void*>(encoded->data()));
        ASSERT_EQ(options.data_page_size, encoded->size());
        std::string bytes(reinterpret_cast<const char*>(encoded->data()), encoded->size());
        BinaryPlainPageDecoder<TYPE_VARCHAR> decoder((Slice(bytes)));
        ASSERT_TRUE(decoder.init().ok());
        ASSERT_EQ(1, decoder.count());
        ASSERT_EQ(Slice(value), decoder.string_at_index(0));
    }
    {
        PageBuilderOptions options;
        options.data_page_size = 64 * 1024;
        BinaryPlainPageBuilder builder(options);
        // 320 values of 200 bytes, and one of 2048 that fills the page and takes the values past it.
        std::vector<std::string> values(320, std::string(200, 'v'));
        values.emplace_back(2048, 'w');
        std::vector<Slice> slices(values.begin(), values.end());
        for (int page = 0; page < 3; page++) {
            ASSERT_EQ(slices.size(), builder.add(reinterpret_cast<const uint8_t*>(slices.data()), slices.size()));
            ASSERT_TRUE(builder.is_page_full());
            const void* data = builder.get_value(0).data;
            faststring* encoded = builder.finish();
            ASSERT_EQ(data, static_cast<const void*>(encoded->data())) << "page " << page;
            OwnedSlice owned = encoded->build();
            BinaryPlainPageDecoder<TYPE_VARCHAR> decoder(owned.slice());
            ASSERT_TRUE(decoder.init().ok());
            ASSERT_EQ(slices.size(), decoder.count());
            ASSERT_EQ(slices.back(), decoder.string_at_index(slices.size() - 1)) << "page " << page;
            // What ScalarColumnWriter::finish_current_page() does with a page it stores uncompressed.
            faststring compression_buffer;
            compression_buffer.reserve(owned.slice().size * 95 / 100);
            encoded->swap(compression_buffer);
            builder.reset();
        }
    }
}

// Pages past the page size, kept in the same buffer as a column writer keeps it when the page compresses: 60 KB and
// a value that grows by 16 bytes a page. The buffer gets 1/16 more than the first such page needs, so the pages after it
// fit without moving it.
TEST_F(BinaryPlainPageTest, test_growing_long_pages_keep_the_buffer) {
    PageBuilderOptions options;
    options.data_page_size = 64 * 1024;
    BinaryPlainPageBuilder builder(options);
    std::string first(60 * 1024, 'f');
    const void* data = nullptr;
    for (size_t page = 0; page < 20; page++) {
        std::string second(16 * 1024 + 16 * page, 's');
        Slice pair[] = {Slice(first), Slice(second)};
        ASSERT_EQ(2, builder.add(reinterpret_cast<const uint8_t*>(pair), 2));
        ASSERT_TRUE(builder.is_page_full());
        faststring* encoded = builder.finish();
        if (page > 0) {
            ASSERT_EQ(data, static_cast<const void*>(encoded->data())) << "page " << page;
        }
        data = encoded->data();
        std::string bytes(reinterpret_cast<const char*>(encoded->data()), encoded->size());
        BinaryPlainPageDecoder<TYPE_VARCHAR> decoder((Slice(bytes)));
        ASSERT_TRUE(decoder.init().ok());
        ASSERT_EQ(2, decoder.count());
        ASSERT_EQ(Slice(second), decoder.string_at_index(1)) << "page " << page;
        builder.reset();
    }
}

// After the last page of a column writer, compressed and so kept in its buffer, reset() leaves the buffer as it is: no
// value comes. A buffer of half a page or more but less than a page grows to the page only when the next page starts.
TEST_F(BinaryPlainPageTest, test_last_page_leaves_the_buffer_alone) {
    PageBuilderOptions options;
    options.data_page_size = 64 * 1024;
    BinaryPlainPageBuilder builder(options);
    std::string value(40952, 'v');
    Slice s(value);
    ASSERT_EQ(1, builder.add((const uint8_t*)&s, 1));
    const size_t capacity = builder.finish()->capacity();
    ASSERT_GE(capacity, options.data_page_size / 2);
    ASSERT_LT(capacity, options.data_page_size);
    builder.reset();
    // An empty page: what the buffer holds after reset().
    ASSERT_EQ(capacity, builder.finish()->capacity());
    builder.reset();
    ASSERT_EQ(1, builder.add((const uint8_t*)&s, 1));
    ASSERT_EQ(options.data_page_size, builder.finish()->capacity());
}

// Growth stops at the page while the page fits in it, the size main reserves for it: a dictionary page that two long
// values leave short of full, and a data page that runs of values leave short of full past half a page, hold no more
// than the page. A full page written into a swapped buffer ends with less than a tenth of the buffer free and in the
// jemalloc size class of the page, so ScalarColumnWriter::finish_current_page() does not shrink it to fit, with another
// copy, before handing it out.
TEST_F(BinaryPlainPageTest, test_buffer_stays_near_the_page) {
    {
        PageBuilderOptions options;
        options.data_page_size = 1024 * 1024;
        BinaryPlainPageBuilder builder(options);
        std::string first(512 * 1024, 'a');
        std::string second(500 * 1024, 'b');
        ASSERT_TRUE(builder.add_slice(Slice(first)));
        ASSERT_TRUE(builder.add_slice(Slice(second)));
        ASSERT_FALSE(builder.is_page_full());
        faststring* encoded = builder.finish();
        ASSERT_LE(encoded->capacity(), options.data_page_size);
        std::string bytes(reinterpret_cast<const char*>(encoded->data()), encoded->size());
        BinaryPlainPageDecoder<TYPE_VARCHAR> decoder((Slice(bytes)));
        ASSERT_TRUE(decoder.init().ok());
        ASSERT_EQ(2, decoder.count());
        ASSERT_EQ(Slice(first), decoder.string_at_index(0));
        ASSERT_EQ(Slice(second), decoder.string_at_index(1));
    }
    {
        // 300 values of 200 bytes added one run at a time, as a nullable column adds each run of non-null values.
        PageBuilderOptions options;
        options.data_page_size = 64 * 1024;
        BinaryPlainPageBuilder builder(options);
        std::string value(200, 'r');
        Slice s(value);
        for (int i = 0; i < 300; i++) {
            ASSERT_EQ(1, builder.add(reinterpret_cast<const uint8_t*>(&s), 1));
        }
        ASSERT_FALSE(builder.is_page_full());
        ASSERT_GT(builder.buffer_capacity(), options.data_page_size / 2);
        ASSERT_LE(builder.buffer_capacity(), options.data_page_size);
        faststring* encoded = builder.finish();
        std::string bytes(reinterpret_cast<const char*>(encoded->data()), encoded->size());
        BinaryPlainPageDecoder<TYPE_VARCHAR> decoder((Slice(bytes)));
        ASSERT_TRUE(decoder.init().ok());
        ASSERT_EQ(300, decoder.count());
    }
    {
        PageBuilderOptions options;
        options.data_page_size = 64 * 1024;
        BinaryPlainPageBuilder builder(options);
        std::vector<std::string> values(8, std::string(8 * 1024, 'x'));
        std::vector<Slice> slices(values.begin(), values.end());
        for (int page = 0; page < 3; page++) {
            ASSERT_EQ(slices.size(), builder.add(reinterpret_cast<const uint8_t*>(slices.data()), slices.size()));
            ASSERT_TRUE(builder.is_page_full());
            faststring* encoded = builder.finish();
            // The checks finish_current_page() makes before it hands out a page stored uncompressed.
            ASSERT_LT(1.0 - static_cast<double>(encoded->size()) / encoded->capacity(), 0.1) << "page " << page;
            ASSERT_FALSE(builder.shrinking_saves_a_size_class(*encoded)) << "page " << page;
            OwnedSlice owned = encoded->build();
            BinaryPlainPageDecoder<TYPE_VARCHAR> decoder(owned.slice());
            ASSERT_TRUE(decoder.init().ok());
            ASSERT_EQ(slices.size(), decoder.count());
            faststring compression_buffer;
            compression_buffer.reserve(owned.slice().size * 95 / 100);
            encoded->swap(compression_buffer);
            builder.reset();
        }
    }
}

// What ScalarColumnWriter::finish_current_page() does with a page it stores uncompressed before it hands the buffer out.
static bool hand_out_uncompressed(const BinaryPlainPageBuilder& builder, faststring* page) {
    const bool shrink = 1.0 - static_cast<double>(page->size()) / page->capacity() >= 0.1 ||
                        builder.shrinking_saves_a_size_class(*page);
    if (shrink) {
        page->shrink_to_fit();
    }
    return shrink;
}

// A page past the page size gets 1/16 more than it needs, room for the next pages. Stored uncompressed, it is handed out
// in its buffer and held until the segment is written, and the memory trackers count the jemalloc size class of the
// buffer. The page of one 80 KB value, at the end of a size class, gets an 85 KB buffer that takes 96 KB, and one of
// 250 KB a 265.6 KB buffer that takes 320 KB: the column writer shrinks them to their own class, under the tenth free
// it otherwise needs. The page of 72 KB in 76.5 KB stays in its class, 80 KB, and is handed out without a copy.
TEST_F(BinaryPlainPageTest, test_uncompressed_page_is_handed_out_in_its_size_class) {
    PageBuilderOptions options;
    options.data_page_size = 64 * 1024;
    for (size_t page_bytes : {size_t(80 * 1024), size_t(72 * 1024), size_t(250 * 1024)}) {
        BinaryPlainPageBuilder builder(options);
        // One value, its offset and the count.
        std::string value(page_bytes - 2 * sizeof(uint32_t), 'v');
        Slice s(value);
        ASSERT_EQ(1, builder.add((const uint8_t*)&s, 1));
        ASSERT_TRUE(builder.is_page_full());
        faststring* encoded = builder.finish();
        ASSERT_EQ(page_bytes, encoded->size());
        ASSERT_EQ(page_bytes + page_bytes / 16, encoded->capacity()) << page_bytes;
        ASSERT_EQ(page_bytes != size_t(72 * 1024), hand_out_uncompressed(builder, encoded)) << page_bytes;
        ASSERT_EQ(je_nallocx(page_bytes, 0), je_nallocx(encoded->capacity(), 0)) << page_bytes;
        std::string bytes(reinterpret_cast<const char*>(encoded->data()), encoded->size());
        BinaryPlainPageDecoder<TYPE_VARCHAR> decoder((Slice(bytes)));
        ASSERT_TRUE(decoder.init().ok());
        ASSERT_EQ(1, decoder.count());
        ASSERT_EQ(s, decoder.string_at_index(0)) << page_bytes;
    }
}

// A page can also be handed out in a buffer larger than its own room, with less than a tenth of it free: one that a
// longer page left behind when it compressed (82 KB, then 80 KB in 87.1 KB, a 96 KB allocation), or one that doubling
// left over the last page of a column writer, which never fills (48 KB in two batches, in 49.8 KB, a 56 KB allocation).
// The column writer shrinks both to their own size class.
TEST_F(BinaryPlainPageTest, test_page_in_a_larger_buffer_is_handed_out_in_its_size_class) {
    PageBuilderOptions options;
    options.data_page_size = 64 * 1024;
    {
        BinaryPlainPageBuilder builder(options);
        std::string longer(82 * 1024 - 2 * sizeof(uint32_t), 'l');
        Slice s(longer);
        ASSERT_EQ(1, builder.add((const uint8_t*)&s, 1));
        // Compressed: the column writer keeps the buffer for the next page.
        builder.finish();
        builder.reset();
        std::string shorter(80 * 1024 - 2 * sizeof(uint32_t), 's');
        Slice t(shorter);
        ASSERT_EQ(1, builder.add((const uint8_t*)&t, 1));
        faststring* encoded = builder.finish();
        ASSERT_LT(1.0 - static_cast<double>(encoded->size()) / encoded->capacity(), 0.1);
        ASSERT_TRUE(hand_out_uncompressed(builder, encoded));
        ASSERT_EQ(je_nallocx(80 * 1024, 0), je_nallocx(encoded->capacity(), 0));
        std::string bytes(reinterpret_cast<const char*>(encoded->data()), encoded->size());
        BinaryPlainPageDecoder<TYPE_VARCHAR> decoder((Slice(bytes)));
        ASSERT_TRUE(decoder.init().ok());
        ASSERT_EQ(1, decoder.count());
        ASSERT_EQ(t, decoder.string_at_index(0));
    }
    {
        BinaryPlainPageBuilder builder(options);
        std::vector<std::string> values(240, std::string(200, 'b'));
        std::vector<Slice> slices(values.begin(), values.end());
        ASSERT_EQ(125, builder.add(reinterpret_cast<const uint8_t*>(slices.data()), 125));
        ASSERT_EQ(115, builder.add(reinterpret_cast<const uint8_t*>(slices.data() + 125), 115));
        ASSERT_FALSE(builder.is_page_full());
        faststring* encoded = builder.finish();
        ASSERT_LT(1.0 - static_cast<double>(encoded->size()) / encoded->capacity(), 0.1);
        ASSERT_TRUE(hand_out_uncompressed(builder, encoded));
        ASSERT_EQ(je_nallocx(encoded->size(), 0), je_nallocx(encoded->capacity(), 0));
        std::string bytes(reinterpret_cast<const char*>(encoded->data()), encoded->size());
        BinaryPlainPageDecoder<TYPE_VARCHAR> decoder((Slice(bytes)));
        ASSERT_TRUE(decoder.init().ok());
        ASSERT_EQ(240, decoder.count());
    }
}

// A dictionary page stays in its builder until the segment ends. Built one value at a time, as BinaryDictPageBuilder
// builds it, it grows to the page and stops there until finish(), also once it is full: the 1 MB main reserves for it.
// Whenever the values fit in the page, the trailer waits for finish(): for 512-byte values that fill the page, for one
// value of 1 MB, the longest a dictionary takes, added to an empty page, and for short values followed by one that
// takes the values to the page. Room for the trailer past the page would hold the next jemalloc size class, 1.25 MB,
// for the rest of the segment.
TEST_F(BinaryPlainPageTest, test_full_dictionary_page_stays_within_the_page) {
    PageBuilderOptions options;
    options.data_page_size = 1024 * 1024;
    std::vector<std::vector<std::string>> dictionaries(3);
    for (size_t i = 0; i < 4000; i++) {
        dictionaries[0].emplace_back(512, static_cast<char>('a' + i % 26));
    }
    dictionaries[1].emplace_back(TypeDescriptor::MAX_VARCHAR_LENGTH, 'm');
    for (size_t i = 0; i < 10; i++) {
        dictionaries[2].emplace_back(100, static_cast<char>('a' + i));
    }
    dictionaries[2].emplace_back(options.data_page_size - 10 * 100, 'z');
    for (const auto& values : dictionaries) {
        BinaryPlainPageBuilder builder(options);
        size_t added = 0;
        while (added < values.size() && builder.add_slice(Slice(values[added]))) {
            added++;
            ASSERT_LE(builder.buffer_capacity(), options.data_page_size) << "after " << added << " values";
        }
        ASSERT_TRUE(builder.is_page_full());
        ASSERT_GT(builder.buffer_capacity(), options.data_page_size / 2);
        faststring* encoded = builder.finish();
        std::string bytes(reinterpret_cast<const char*>(encoded->data()), encoded->size());
        BinaryPlainPageDecoder<TYPE_VARCHAR> decoder((Slice(bytes)));
        ASSERT_TRUE(decoder.init().ok());
        ASSERT_EQ(added, decoder.count());
        for (uint32_t i = 0; i < added; i++) {
            ASSERT_EQ(Slice(values[i]), decoder.string_at_index(i)) << "at index " << i;
        }
    }
}

TEST_F(BinaryPlainPageTest, TestGetOffsetsForZeroCopy) {
    {
        PageBuilderOptions options;
        options.data_page_size = 256 * 1024;
        BinaryPlainPageBuilder builder(options);

        OwnedSlice page = builder.finish()->build();
        BinaryPlainPageDecoder<TYPE_VARCHAR> decoder(page.slice());
        ASSERT_OK(decoder.init());

        BinaryColumn::Offsets offsets;
        decoder.get_offsets_for_zero_copy(offsets);

        ASSERT_EQ(1, offsets.size());
        EXPECT_EQ(0, offsets[0]);
        EXPECT_FALSE(offsets.is_large());
    }

    {
        PageBuilderOptions options;
        options.data_page_size = 256 * 1024;
        BinaryPlainPageBuilder builder(options);
        Slice slices[] = {
                "alpha",
                "",
                "bb",
                "ccc",
        };

        ASSERT_EQ(4, builder.add((const uint8_t*)slices, 4));
        OwnedSlice page = builder.finish()->build();
        BinaryPlainPageDecoder<TYPE_VARCHAR> decoder(page.slice());
        ASSERT_OK(decoder.init());

        BinaryColumn::Offsets offsets;
        decoder.get_offsets_for_zero_copy(offsets);

        ASSERT_EQ(5, offsets.size());
        EXPECT_FALSE(offsets.is_large());
        EXPECT_EQ(0, offsets[0]);
        EXPECT_EQ(5, offsets[1]);
        EXPECT_EQ(5, offsets[2]);
        EXPECT_EQ(7, offsets[3]);
        EXPECT_EQ(10, offsets[4]);
    }
}

TEST_F(BinaryPlainPageTest, TestNextBatchWithFilter) {
    PageBuilderOptions options;
    options.data_page_size = 256 * 1024;
    BinaryPlainPageBuilder builder(options);
    Slice slices[] = {
            "a_100", "b_200", "c_300", "d_400", "e_500",
    };

    ASSERT_EQ(5, builder.add((const uint8_t*)slices, 5));
    OwnedSlice data_with_head = builder.finish()->build();
    BinaryPlainPageDecoder<TYPE_VARCHAR> decoder(data_with_head.slice());
    ASSERT_TRUE(decoder.init().ok());

    // Case 1: Without NULLs
    {
        auto column = BinaryColumn::create();

        // Prepare filter: >= "c_300"
        std::unique_ptr<ColumnPredicate> predicate(new_column_ge_predicate(get_type_info(TYPE_VARCHAR), 0, "c_300"));
        std::vector<const ColumnPredicate*> predicates;
        predicates.push_back(predicate.get());

        SparseRange<> range(0, 5);
        std::vector<uint8_t> selection(5);
        std::vector<uint16_t> selected_idx(5);

        // reset selection
        for (int i = 0; i < 5; ++i) selection[i] = 1;

        Status st = decoder.next_batch_with_filter(column.get(), range, predicates, nullptr, selection.data(),
                                                   selected_idx.data());
        ASSERT_TRUE(st.ok()) << st.to_string();

        // Check selection
        ASSERT_EQ(0, selection[0]);
        ASSERT_EQ(0, selection[1]);
        ASSERT_EQ(1, selection[2]);
        ASSERT_EQ(1, selection[3]);
        ASSERT_EQ(1, selection[4]);

        ASSERT_EQ(3, column->size());
        ASSERT_EQ("['c_300', 'd_400', 'e_500']", column->debug_string());
    }

    // Reset decoder
    ASSERT_TRUE(decoder.seek_to_position_in_page(0).ok());

    // Case 2: Nullable destination column but the page has no NULL flags (null_data is nullptr).
    {
        auto column = ChunkFactory::column_from_field_type(TYPE_VARCHAR, true);

        std::unique_ptr<ColumnPredicate> predicate(new_column_ge_predicate(get_type_info(TYPE_VARCHAR), 0, "c_300"));
        std::vector<const ColumnPredicate*> predicates;
        predicates.push_back(predicate.get());

        SparseRange<> range(0, 5);
        std::vector<uint8_t> selection(5);
        std::vector<uint16_t> selected_idx(5);

        for (int i = 0; i < 5; ++i) selection[i] = 1;

        Status st = decoder.next_batch_with_filter(column.get(), range, predicates, nullptr, selection.data(),
                                                   selected_idx.data());
        ASSERT_TRUE(st.ok()) << st.to_string();

        ASSERT_EQ(0, selection[0]);
        ASSERT_EQ(0, selection[1]);
        ASSERT_EQ(1, selection[2]);
        ASSERT_EQ(1, selection[3]);
        ASSERT_EQ(1, selection[4]);

        ASSERT_EQ(3, column->size());
        auto nullable_col = down_cast<NullableColumn*>(column.get());
        auto binary_col = down_cast<BinaryColumn*>(nullable_col->data_column_raw_ptr());

        ASSERT_EQ("['c_300', 'd_400', 'e_500']", binary_col->debug_string());

        ASSERT_EQ(3, nullable_col->null_column_raw_ptr()->size());
        ASSERT_EQ(0, nullable_col->null_column_data()[0]);
        ASSERT_EQ(0, nullable_col->null_column_data()[1]);
        ASSERT_EQ(0, nullable_col->null_column_data()[2]);
        ASSERT_FALSE(nullable_col->has_null());
    }

    // Reset decoder
    ASSERT_TRUE(decoder.seek_to_position_in_page(0).ok());

    // Case 3: With NULLs
    {
        // Use NullableColumn with ByteColumn as data
        auto column = ChunkFactory::column_from_field_type(TYPE_VARCHAR, true);

        // Prepare filter: >= "c_300"
        std::unique_ptr<ColumnPredicate> predicate(new_column_ge_predicate(get_type_info(TYPE_VARCHAR), 0, "c_300"));
        std::vector<const ColumnPredicate*> predicates;
        predicates.push_back(predicate.get());

        SparseRange<> range(0, 5);
        std::vector<uint8_t> selection(5);
        std::vector<uint16_t> selected_idx(5);

        // reset selection
        for (int i = 0; i < 5; ++i) selection[i] = 1;

        // null_data: 0->not null, 1->null
        // Mark "c_300" (idx 2) as NULL. "e_500" (idx 4) as NULL.
        // "b_200" (idx 1) is not null but filtered out (< "c_300")
        // "a_100" (idx 0) is not null but filtered out
        // "d_400" (idx 3) is not null and kept (>= "c_300")
        uint8_t null_data[] = {0, 0, 1, 0, 1};

        Status st = decoder.next_batch_with_filter(column.get(), range, predicates, null_data, selection.data(),
                                                   selected_idx.data());
        ASSERT_TRUE(st.ok()) << st.to_string();

        // Check selection
        ASSERT_EQ(0, selection[0]);
        ASSERT_EQ(0, selection[1]);
        ASSERT_EQ(0, selection[2]);
        ASSERT_EQ(1, selection[3]);
        ASSERT_EQ(0, selection[4]);

        ASSERT_EQ(1, column->size());
        // For NullableColumn, we need to check the data values.
        auto nullable_col = down_cast<NullableColumn*>(column.get());
        auto binary_col = down_cast<BinaryColumn*>(nullable_col->data_column_raw_ptr());

        ASSERT_EQ("d_400", binary_col->immutable_data()[0]);
    }
}

// A predicate pushed down to a page may come with a sparse range (several non-adjacent sub-ranges of the same page,
// merged by ScalarColumnIterator). The null flags belong to the page and are indexed by the in-page ordinal, so the
// rows after a gap must take their own flags, not the flags of the rows that were skipped.
TEST_F(BinaryPlainPageTest, TestNextBatchWithFilterSparseRangeWithNulls) {
    PageBuilderOptions options;
    options.data_page_size = 256 * 1024;
    BinaryPlainPageBuilder builder(options);
    Slice slices[] = {
            "a_100", "b_200", "c_300", "d_400", "e_500",
    };
    ASSERT_EQ(5, builder.add((const uint8_t*)slices, 5));
    OwnedSlice data_with_head = builder.finish()->build();
    BinaryPlainPageDecoder<TYPE_VARCHAR> decoder(data_with_head.slice());
    ASSERT_TRUE(decoder.init().ok());

    auto column = ChunkFactory::column_from_field_type(TYPE_VARCHAR, true);
    std::unique_ptr<ColumnPredicate> predicate(new_column_ge_predicate(get_type_info(TYPE_VARCHAR), 0, "c_300"));
    std::vector<const ColumnPredicate*> predicates{predicate.get()};

    // read ordinal 0 and ordinals 3..4, skip 1..2
    SparseRange<> range;
    range.add(Range<>(0, 1));
    range.add(Range<>(3, 5));
    ASSERT_EQ(3, range.span_size());
    std::vector<uint8_t> selection(3, 1);
    std::vector<uint16_t> selected_idx(3);

    // page-level null flags: ordinals 1, 2 and 4 are null. Walking them linearly over the 3 rows read would take
    // {0, 1, 1} and wrongly mark "d_400" (ordinal 3) as null.
    uint8_t null_data[] = {0, 1, 1, 0, 1};

    Status st = decoder.next_batch_with_filter(column.get(), range, predicates, null_data, selection.data(),
                                               selected_idx.data());
    ASSERT_TRUE(st.ok()) << st.to_string();

    // ordinal 0 "a_100" < "c_300" -> 0; ordinal 3 "d_400" >= "c_300" and not null -> 1; ordinal 4 is null -> 0
    ASSERT_EQ(0, selection[0]);
    ASSERT_EQ(1, selection[1]);
    ASSERT_EQ(0, selection[2]);

    ASSERT_EQ(1, column->size());
    auto nullable_col = down_cast<NullableColumn*>(column.get());
    ASSERT_FALSE(nullable_col->has_null());
    auto binary_col = down_cast<BinaryColumn*>(nullable_col->data_column_raw_ptr());
    ASSERT_EQ("d_400", binary_col->immutable_data()[0]);
}

TEST_F(BinaryPlainPageTest, TestReadByRowids) {
    PageBuilderOptions options;
    options.data_page_size = 256 * 1024;
    BinaryPlainPageBuilder builder(options);

    std::vector<std::string> strings;
    strings.reserve(10);
    std::vector<Slice> slices;
    slices.reserve(10);
    for (int i = 0; i < 10; ++i) {
        strings.emplace_back("val_" + std::to_string(i));
        slices.emplace_back(strings.back());
    }

    ASSERT_EQ(10, builder.add((const uint8_t*)slices.data(), 10));
    OwnedSlice data_with_head = builder.finish()->build();
    BinaryPlainPageDecoder<TYPE_VARCHAR> decoder(data_with_head.slice());
    ASSERT_TRUE(decoder.init().ok());

    auto column = BinaryColumn::create();

    rowid_t rowids[] = {1, 3, 5, 8};
    size_t num_read = 4;

    Status st = decoder.read_by_rowids(0, rowids, &num_read, column.get());
    ASSERT_TRUE(st.ok());
    ASSERT_EQ(4, num_read);
    ASSERT_EQ("['val_1', 'val_3', 'val_5', 'val_8']", column->debug_string());
}

TEST_F(BinaryPlainPageTest, TestDictFilterSelectionLargeDictSize) {
    // Ensure dictionary-page predicate evaluation remains correct when dict_size > 65535.
    // This is required by predicate-late-materialization which evaluates predicates on DICTIONARY_PAGE.
    constexpr uint32_t kNumDictValues = 70000;

    PageBuilderOptions options;
    options.data_page_size = 2 * 1024 * 1024; // big enough for 70k small strings + offsets
    BinaryPlainPageBuilder builder(options);

    char buf[16];
    for (uint32_t i = 0; i < kNumDictValues; ++i) {
        // Fixed-width numeric part to keep lexicographic order aligned with numeric order.
        snprintf(buf, sizeof(buf), "k%06u", i);
        ASSERT_TRUE(builder.add_slice(Slice(buf)));
    }

    OwnedSlice dict_page = builder.finish()->build();
    BinaryPlainPageDecoder<TYPE_VARCHAR> decoder(dict_page.slice());
    ASSERT_TRUE(decoder.init().ok());
    ASSERT_EQ(kNumDictValues, decoder.count());

    std::unique_ptr<ColumnPredicate> predicate(new_column_ge_predicate(get_type_info(TYPE_VARCHAR), 0, "k065536"));
    std::vector<const ColumnPredicate*> predicates;
    predicates.push_back(predicate.get());

    const uint8_t* selection = nullptr;
    uint32_t dict_size = 0;
    uint32_t selected_count = 0;
    ASSERT_OK(decoder.get_dict_filter_selection(predicates, &selection, &dict_size, &selected_count));

    ASSERT_EQ(kNumDictValues, dict_size);
    ASSERT_NE(nullptr, selection);
    ASSERT_EQ(kNumDictValues - 65536, selected_count);
    ASSERT_EQ(0, selection[65535]);
    ASSERT_EQ(1, selection[65536]);
    ASSERT_EQ(1, selection[kNumDictValues - 1]);
}

// NOLINTNEXTLINE
TEST_F(BinaryPlainPageTest, test_delta_offset_roundtrip) {
    std::vector<Slice> slices;
    slices.emplace_back(""); // zero-length value -> delta 0
    slices.emplace_back("a");
    slices.emplace_back("persona,1");
    slices.emplace_back("persona,1234567");
    slices.emplace_back("bb");
    std::string longstr(300, 'z');
    slices.emplace_back(longstr);
    slices.emplace_back("tail");
    const size_t n = slices.size();

    // delta == true exercises the PLAIN_ENCODING_DELTA_OFFSET path; false is the legacy
    // absolute-offset path. Both must decode to identical values. The format is passed via the
    // builder/decoder ctor flag (the on-disk count field stays a plain element count).
    auto build_and_check = [&](bool delta) {
        PageBuilderOptions options;
        options.data_page_size = 256 * 1024;
        BinaryPlainPageBuilder builder(options, delta);
        size_t added = builder.add(reinterpret_cast<const uint8_t*>(slices.data()), n);
        ASSERT_EQ(n, added);
        OwnedSlice owned = builder.finish()->build();
        Slice page = owned.slice();

        // The trailer's count field is a plain element count regardless of delta encoding.
        uint32_t raw = decode_fixed32_le((const uint8_t*)page.data + page.size - sizeof(uint32_t));
        ASSERT_EQ(n, raw);

        BinaryPlainPageDecoder<TYPE_VARCHAR> decoder(page, delta);
        ASSERT_OK(decoder.init());
        ASSERT_EQ(n, decoder.count());

        // full scan round-trip: every value must come back byte-identical
        auto col = BinaryColumn::create();
        size_t size = 1024;
        ASSERT_OK(decoder.next_batch(&size, col.get()));
        ASSERT_EQ(n, size);
        for (size_t i = 0; i < n; i++) {
            ASSERT_EQ(slices[i], col->immutable_data()[i]);
        }

        // point seek
        auto col2 = BinaryColumn::create();
        ASSERT_OK(decoder.seek_to_position_in_page(3));
        size = 1;
        ASSERT_OK(decoder.next_batch(&size, col2.get()));
        ASSERT_EQ(1, size);
        ASSERT_EQ(slices[3], col2->immutable_data()[0]);

        // sparse range read crossing non-adjacent values
        auto col3 = BinaryColumn::create();
        ASSERT_OK(decoder.seek_to_position_in_page(0));
        SparseRange<> r;
        r.add(Range<>(0, 2));
        r.add(Range<>(5, 7));
        ASSERT_OK(decoder.next_batch(r, col3.get()));
        ASSERT_EQ(4, col3->size());
        ASSERT_EQ(slices[0], col3->immutable_data()[0]);
        ASSERT_EQ(slices[1], col3->immutable_data()[1]);
        ASSERT_EQ(slices[5], col3->immutable_data()[2]);
        ASSERT_EQ(slices[6], col3->immutable_data()[3]);
    };

    build_and_check(false); // legacy absolute offsets
    build_and_check(true);  // delta offsets must decode identically
}

// NOLINTNEXTLINE
TEST_F(BinaryPlainPageTest, test_max_value_length_is_cached_and_correct) {
    auto build_decoder = [](const std::vector<Slice>& slices, OwnedSlice* keep_alive) {
        PageBuilderOptions options;
        options.data_page_size = 256 * 1024;
        BinaryPlainPageBuilder builder(options);
        size_t count = slices.size();
        builder.add(reinterpret_cast<const uint8_t*>(slices.data()), count);
        *keep_alive = builder.finish()->build();
        return BinaryPlainPageDecoder<TYPE_VARCHAR>(keep_alive->slice());
    };

    // Longest value is "StarRocks" (9 bytes); repeated calls must be stable and equal to the
    // freshly-recomputed value (memoization must not change the answer).
    {
        std::vector<Slice> slices{"Hello", ",", "StarRocks", "ab"};
        OwnedSlice owned;
        auto decoder = build_decoder(slices, &owned);
        ASSERT_OK(decoder.init());
        EXPECT_EQ(9U, decoder.max_value_length());
        EXPECT_EQ(9U, decoder.max_value_length());
        EXPECT_EQ(9U, decoder.max_value_length());
    }

    // All-empty dictionary: max length is the legitimate value 0; the -1 "not computed" sentinel
    // must not be confused with a cached 0.
    {
        std::vector<Slice> slices{"", "", ""};
        OwnedSlice owned;
        auto decoder = build_decoder(slices, &owned);
        ASSERT_OK(decoder.init());
        EXPECT_EQ(0U, decoder.max_value_length());
        EXPECT_EQ(0U, decoder.max_value_length());
    }
}

// NOLINTNEXTLINE
TEST_F(BinaryPlainPageTest, TestNextBatchWithFilterVectorisedOffsets) {
    constexpr size_t kTotalRows = 1050;
    std::vector<std::string> raw_strings(kTotalRows);
    std::vector<Slice> slices(kTotalRows);

    for (size_t i = 0; i < kTotalRows; ++i) {
        if (i % 37 == 0) {
            raw_strings[i] = ""; // empty string
        } else if (i % 13 == 0) {
            raw_strings[i] = std::string(128 + (i % 64), static_cast<char>('A' + (i % 26))); // long string
        } else if (i % 3 == 0) {
            raw_strings[i] = std::string(1 + (i % 5), static_cast<char>('a' + (i % 26))); // short string
        } else {
            raw_strings[i] = "str_" + std::to_string(i) + "_" + std::string(i % 17, 'x'); // medium string
        }
        slices[i] = Slice(raw_strings[i]);
    }

    auto run_tests = [&](bool delta) {
        PageBuilderOptions options;
        options.data_page_size = 2 * 1024 * 1024;
        BinaryPlainPageBuilder builder(options, delta);
        size_t added = builder.add(reinterpret_cast<const uint8_t*>(slices.data()), kTotalRows);
        ASSERT_EQ(kTotalRows, added);

        OwnedSlice owned = builder.finish()->build();
        BinaryPlainPageDecoder<TYPE_VARCHAR> decoder(owned.slice(), delta);
        ASSERT_OK(decoder.init());
        ASSERT_EQ(kTotalRows, decoder.count());

        auto test_range = [&](uint32_t idx, uint32_t end) {
            ASSERT_OK(decoder.seek_to_position_in_page(idx));
            auto column = BinaryColumn::create();
            SparseRange<> range(idx, end);
            size_t count = range.span_size();
            std::vector<uint8_t> selection(count, 1);
            std::vector<uint16_t> selected_idx(count);

            std::unique_ptr<ColumnPredicate> predicate(new_column_ge_predicate(get_type_info(TYPE_VARCHAR), 0, ""));
            std::vector<const ColumnPredicate*> predicates{predicate.get()};

            Status st = decoder.next_batch_with_filter(column.get(), range, predicates, nullptr, selection.data(),
                                                       selected_idx.data());
            ASSERT_TRUE(st.ok()) << st.to_string();
            ASSERT_EQ(count, column->size());

            const auto& offsets = column->get_offset();
            ASSERT_EQ(count + 1, offsets.size());
            EXPECT_FALSE(offsets.is_large());
            EXPECT_EQ(0, offsets[0]);

            for (size_t i = 0; i < count; ++i) {
                uint32_t expected_len = raw_strings[idx + i].size();
                EXPECT_EQ(expected_len, offsets[i + 1] - offsets[i]);
                EXPECT_GE(offsets[i + 1], offsets[i]);
                if (expected_len > 0) {
                    EXPECT_GT(offsets[i + 1], offsets[i]);
                } else {
                    EXPECT_EQ(offsets[i + 1], offsets[i]);
                }
                EXPECT_EQ(slices[idx + i], column->get_slice(i));
            }
        };

        // Full scan
        test_range(0, 1024);

        // Sub-ranges
        test_range(17, 533);
        test_range(100, 101);
        test_range(500, 516);

        // Sub-range where all strings are non-empty: offsets must be strictly monotonic
        {
            ASSERT_OK(decoder.seek_to_position_in_page(500));
            auto column = BinaryColumn::create();
            SparseRange<> range(500, 516);
            size_t count = range.span_size();
            std::vector<uint8_t> selection(count, 1);
            std::vector<uint16_t> selected_idx(count);
            std::unique_ptr<ColumnPredicate> predicate(new_column_ge_predicate(get_type_info(TYPE_VARCHAR), 0, ""));
            std::vector<const ColumnPredicate*> predicates{predicate.get()};
            ASSERT_OK(decoder.next_batch_with_filter(column.get(), range, predicates, nullptr, selection.data(),
                                                     selected_idx.data()));
            const auto& offsets = column->get_offset();
            EXPECT_EQ(0, offsets[0]);
            for (size_t i = 0; i < count; ++i) {
                EXPECT_GT(offsets[i + 1], offsets[i]);
            }
        }
    };

    run_tests(false);
    run_tests(true);
}

} // namespace starrocks
