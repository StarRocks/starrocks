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

#include "storage/rowset/dict_page.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <bit>
#include <cmath>
#include <cstdint>
#include <iostream>
#include <limits>
#include <type_traits>
#include <vector>

#include "column/chunk_factory.h"
#include "column/column.h"
#include "column/column_helper.h"
#include "common/util/debug_util.h"
#include "storage/chunk_helper.h"
#include "storage/rowset/binary_plain_page.h"
#include "storage/rowset/page_decoder.h"
#include "storage/rowset/storage_page_decoder.h"
#include "storage/types.h"

namespace starrocks {

class DictPageTest : public testing::Test {
public:
    template <LogicalType Type>
    void test_encode_decode_page_template(StorageCppType<Type>* data, size_t base_size, size_t all_size) {
        using CppType = StorageCppType<Type>;
        // encode
        PageBuilderOptions options;
        // 64K
        options.data_page_size = 1024 * 1024;
        options.dict_page_size = 1024 * 1024;
        int data_num = all_size;
        std::unique_ptr<uint8_t*[]> data_handler_ptr(new uint8_t*[data_num]);
        uint8_t** data_handler = data_handler_ptr.get();
        for (int i = 0; i < data_num; i++) {
            data_handler[i] = (uint8*)&data[i];
        }
        DictPageBuilder<Type> page_builder(options);
        Status status;
        int added_count = page_builder.add(data_handler[0], data_num);
        ASSERT_EQ(data_num, added_count);
        auto s = page_builder.finish()->build();
        ASSERT_EQ(data_num, page_builder.count());
        ASSERT_FALSE(page_builder.is_page_full());

        // check first value and last value
        CppType first_value;
        status = page_builder.get_first_value(&first_value);
        ASSERT_TRUE(status.ok());
        ASSERT_EQ(data[0], first_value);
        CppType last_value;
        status = page_builder.get_last_value(&last_value);
        ASSERT_EQ(data[data_num - 1], last_value);

        // construct dict page
        OwnedSlice dict_slice = page_builder.get_dictionary_page()->build();
        Slice encoded_dict = dict_slice.slice();
        starrocks::PageFooterPB dict_footer;
        dict_footer.set_type(starrocks::DATA_PAGE);
        starrocks::DataPageFooterPB* dict_page_footer = dict_footer.mutable_data_page_footer();
        dict_page_footer->set_nullmap_size(0);
        std::unique_ptr<std::vector<uint8_t>> dict_page = nullptr;
        Status st = StoragePageDecoder::decode_page(&dict_footer, 0, starrocks::BIT_SHUFFLE, &dict_page, &encoded_dict);
        ASSERT_TRUE(st.ok());

        auto dict_page_decoder = std::make_unique<BitShufflePageDecoder<Type>>(encoded_dict);
        status = dict_page_decoder->init();
        ASSERT_TRUE(status.ok());
        ASSERT_EQ(base_size, dict_page_decoder->count());

        // decode
        Slice encoded_data = s.slice();
        PageFooterPB footer_data;
        footer_data.set_type(DATA_PAGE);
        starrocks::DataPageFooterPB* data_page_footer = footer_data.mutable_data_page_footer();
        data_page_footer->set_nullmap_size(0);
        std::unique_ptr<std::vector<uint8_t>> data_page = nullptr;
        st = StoragePageDecoder::decode_page(&footer_data, 0, starrocks::DICT_ENCODING, &data_page, &encoded_data);
        ASSERT_TRUE(st.ok());

        DictPageDecoder<Type> page_decoder(encoded_data);
        page_decoder.set_dict_decoder(dict_page_decoder.get());

        status = page_decoder.init();
        ASSERT_TRUE(status.ok());
        ASSERT_EQ(data_num, page_decoder.count());

        // check values
        auto column = ChunkFactory::column_from_field_type(Type, false);
        size_t decode_size = data_num;
        status = page_decoder.next_batch(&decode_size, column.get());
        ASSERT_TRUE(status.ok());
        ASSERT_EQ(data_num, decode_size);
        const auto values = GetStorageContainer<Type>::get_data(column);
        for (uint i = 0; i < decode_size; i++) {
            if (data[i] != values[i]) {
                if constexpr (std::is_same_v<int128_t, CppType>) {
                    FAIL() << "Fail at index " << i;
                } else {
                    FAIL() << "Fail at index " << i << " inserted=" << data[i] << " got=" << values[i];
                }
            }
        }

        column->resize(0);
        ASSERT_TRUE(data_num > 100);
        status = page_decoder.seek_to_position_in_page(100);
        ASSERT_TRUE(status.ok()) << status.to_string();
        status = page_decoder.next_batch(&decode_size, column.get());
        ASSERT_TRUE(status.ok()) << status.to_string();
        // 2000 - 100
        ASSERT_EQ(data_num - 100, decode_size);
        const auto values2 = GetStorageContainer<Type>::get_data(column);
        for (uint i = 0; i < decode_size; i++) {
            if (data[i + 100] != values2[i]) {
                if constexpr (std::is_same_v<int128_t, CppType>) {
                    FAIL() << "Fail at index " << i;
                } else {
                    FAIL() << "Fail at index " << i << " inserted=" << data[i + 100] << " got=" << values2[i];
                }
            }
        }

        ASSERT_TRUE(page_decoder.seek_to_position_in_page(0).ok());
        ASSERT_EQ(0, page_decoder.current_index());
        column = ChunkFactory::column_from_field_type(Type, false);
        SparseRange<> read_range;
        read_range.add(Range<>(0, 2));
        read_range.add(Range<>(4, 7));
        status = page_decoder.next_batch(read_range, column.get());
        ASSERT_TRUE(status.ok());
        ASSERT_EQ(5, column->size());
        ASSERT_EQ(data[0], column->get(0).get<CppType>());
        ASSERT_EQ(data[1], column->get(1).get<CppType>());
        ASSERT_EQ(data[4], column->get(2).get<CppType>());
        ASSERT_EQ(data[5], column->get(3).get<CppType>());
        ASSERT_EQ(data[6], column->get(4).get<CppType>());
    }

    // Encodes |values| of a FLOAT or DOUBLE column into one data page and the dictionary page. Checks that the
    // dictionary holds |expected_dict_size| entries, and that every value, the first value and the last value
    // read back with the bits they were written with.
    template <LogicalType Type>
    void test_float_bits_round_trip(const std::vector<StorageCppType<Type>>& values, size_t expected_dict_size) {
        using CppType = StorageCppType<Type>;
        static_assert(std::is_floating_point_v<CppType>);
        using Bits = std::conditional_t<sizeof(CppType) == sizeof(uint32_t), uint32_t, uint64_t>;

        PageBuilderOptions options;
        options.data_page_size = 1024 * 1024;
        options.dict_page_size = 1024 * 1024;
        DictPageBuilder<Type> page_builder(options);
        const auto num_values = static_cast<uint32_t>(values.size());
        ASSERT_EQ(num_values, page_builder.add(reinterpret_cast<const uint8_t*>(values.data()), num_values));
        OwnedSlice data_slice = page_builder.finish()->build();
        ASSERT_TRUE(page_builder.all_dict_encoded());

        CppType first_value;
        ASSERT_TRUE(page_builder.get_first_value(&first_value).ok());
        ASSERT_EQ(std::bit_cast<Bits>(values.front()), std::bit_cast<Bits>(first_value));
        CppType last_value;
        ASSERT_TRUE(page_builder.get_last_value(&last_value).ok());
        ASSERT_EQ(std::bit_cast<Bits>(values.back()), std::bit_cast<Bits>(last_value));

        OwnedSlice dict_slice = page_builder.get_dictionary_page()->build();
        Slice encoded_dict = dict_slice.slice();
        PageFooterPB dict_footer;
        dict_footer.set_type(DATA_PAGE);
        dict_footer.mutable_data_page_footer()->set_nullmap_size(0);
        std::unique_ptr<std::vector<uint8_t>> dict_page = nullptr;
        ASSERT_TRUE(StoragePageDecoder::decode_page(&dict_footer, 0, BIT_SHUFFLE, &dict_page, &encoded_dict).ok());
        auto dict_page_decoder = std::make_unique<BitShufflePageDecoder<Type>>(encoded_dict);
        ASSERT_TRUE(dict_page_decoder->init().ok());
        ASSERT_EQ(expected_dict_size, dict_page_decoder->count());

        Slice encoded_data = data_slice.slice();
        PageFooterPB data_footer;
        data_footer.set_type(DATA_PAGE);
        data_footer.mutable_data_page_footer()->set_nullmap_size(0);
        std::unique_ptr<std::vector<uint8_t>> data_page = nullptr;
        ASSERT_TRUE(StoragePageDecoder::decode_page(&data_footer, 0, DICT_ENCODING, &data_page, &encoded_data).ok());
        DictPageDecoder<Type> page_decoder(encoded_data);
        page_decoder.set_dict_decoder(dict_page_decoder.get());
        ASSERT_TRUE(page_decoder.init().ok());
        ASSERT_EQ(DICT_ENCODING, page_decoder.encoding_type());

        auto column = ChunkFactory::column_from_field_type(Type, false);
        size_t decode_size = values.size();
        ASSERT_TRUE(page_decoder.next_batch(&decode_size, column.get()).ok());
        ASSERT_EQ(values.size(), decode_size);
        const auto decoded = GetStorageContainer<Type>::get_data(column);
        for (size_t i = 0; i < decode_size; i++) {
            ASSERT_EQ(std::bit_cast<Bits>(values[i]), std::bit_cast<Bits>(decoded[i])) << "row " << i;
        }
    }

    // A column of |num_rows| rows that cycles through |cycle|.
    template <typename T>
    static std::vector<T> repeat_cycle(const std::vector<T>& cycle, size_t num_rows) {
        std::vector<T> values;
        values.reserve(num_rows);
        for (size_t i = 0; i < num_rows; i++) {
            values.push_back(cycle[i % cycle.size()]);
        }
        return values;
    }
};

TEST_F(DictPageTest, TestSmallDataSizeWithInt32) {
    const uint32_t size = 10000;
    std::unique_ptr<int32_t[]> ints(new int32_t[size]);
    for (int i = 0; i < 10000; i++) {
        ints.get()[i] = i;
    }
    test_encode_decode_page_template<TYPE_INT>(ints.get(), size, size);
}

TEST_F(DictPageTest, TestSameValueWithInt32) {
    const uint32_t size = 1000;
    std::unique_ptr<int32_t[]> ints(new int32_t[size]);
    for (int i = 0; i < size; i++) {
        ints.get()[i] = i;
    }
    std::unique_ptr<int32_t[]> ints_expand(new int32_t[size * 2]);
    std::memcpy(ints_expand.get(), ints.get(), size * sizeof(int32_t));
    std::memcpy(ints_expand.get() + size, ints.get(), size * sizeof(int32_t));
    test_encode_decode_page_template<TYPE_INT>(ints_expand.get(), size, size * 2);
}

TEST_F(DictPageTest, TestSmallDataSizeWithInt64_t) {
    const uint32_t size = 10000;
    std::unique_ptr<int64_t[]> ints(new int64_t[size]);
    for (int i = 0; i < size; i++) {
        ints.get()[i] = i;
    }
    test_encode_decode_page_template<TYPE_BIGINT>(ints.get(), size, size);
}

TEST_F(DictPageTest, TestSameValueWithInt64_t) {
    const uint32_t size = 1000;
    std::unique_ptr<int64_t[]> ints(new int64_t[size]);
    for (int i = 0; i < size; i++) {
        ints.get()[i] = i;
    }
    std::unique_ptr<int64_t[]> ints_expand(new int64_t[size * 2]);
    std::memcpy(ints_expand.get(), ints.get(), size * sizeof(int64_t));
    std::memcpy(ints_expand.get() + size, ints.get(), size * sizeof(int64_t));
    test_encode_decode_page_template<TYPE_BIGINT>(ints_expand.get(), size, size * 2);
}

TEST_F(DictPageTest, TestSmallDataSizeWithInt128_t) {
    const uint32_t size = 10000;
    std::unique_ptr<int128_t[]> ints(new int128_t[size]);
    for (int i = 0; i < size; i++) {
        ints.get()[i] = i;
    }
    test_encode_decode_page_template<TYPE_LARGEINT>(ints.get(), size, size);
}

TEST_F(DictPageTest, TestSameValueWithInt128_t) {
    const uint32_t size = 1000;
    std::unique_ptr<int128_t[]> ints(new int128_t[size]);
    for (int i = 0; i < size; i++) {
        ints.get()[i] = i;
    }
    std::unique_ptr<int128_t[]> ints_expand(new int128_t[size * 2]);
    std::memcpy(ints_expand.get(), ints.get(), size * sizeof(int128_t));
    std::memcpy(ints_expand.get() + size, ints.get(), size * sizeof(int128_t));
    test_encode_decode_page_template<TYPE_LARGEINT>(ints_expand.get(), size, size * 2);
}

TEST_F(DictPageTest, TestSmallDataSizeWithFloat) {
    const uint32_t size = 10000;
    std::unique_ptr<float[]> floats(new float[size]);
    int upper = 100000;
    for (int i = 0; i < size; i++) {
        float random_value = static_cast<float>(20000 + i) / (static_cast<float>(RAND_MAX / upper));
        floats.get()[i] = random_value;
    }
    test_encode_decode_page_template<TYPE_FLOAT>(floats.get(), size, size);
}

TEST_F(DictPageTest, TestSameValueWithFloat) {
    const uint32_t size = 1000;
    std::unique_ptr<float[]> floats(new float[size]);
    int upper = 100000;
    for (int i = 0; i < size; i++) {
        float random_value = static_cast<float>(20000 + i) / (static_cast<float>(RAND_MAX / upper));
        floats.get()[i] = random_value;
    }
    std::unique_ptr<float[]> floats_expand(new float[size * 2]);
    std::memcpy(floats_expand.get(), floats.get(), size * sizeof(float));
    std::memcpy(floats_expand.get() + size, floats.get(), size * sizeof(float));
    test_encode_decode_page_template<TYPE_FLOAT>(floats_expand.get(), size, size * 2);
}

TEST_F(DictPageTest, TestSmallDataSizeWithDouble) {
    const uint32_t size = 10000;
    std::unique_ptr<double[]> floats(new double[size]);
    int upper = 100000;
    for (int i = 0; i < size; i++) {
        double random_value = static_cast<double>(20000 + i) / (static_cast<double>(RAND_MAX / upper));
        floats.get()[i] = random_value;
    }
    test_encode_decode_page_template<TYPE_DOUBLE>(floats.get(), size, size);
}

TEST_F(DictPageTest, TestSameValueWithDouble) {
    const uint32_t size = 1000;
    std::unique_ptr<double[]> doubles(new double[size]);
    int upper = 100000;
    for (int i = 0; i < size; i++) {
        double random_value = static_cast<double>(20000 + i) / (static_cast<double>(RAND_MAX / upper));
        doubles.get()[i] = random_value;
    }
    std::unique_ptr<double[]> doubles_expand(new double[size * 2]);
    std::memcpy(doubles_expand.get(), doubles.get(), size * sizeof(double));
    std::memcpy(doubles_expand.get() + size, doubles.get(), size * sizeof(double));
    test_encode_decode_page_template<TYPE_DOUBLE>(doubles_expand.get(), size, size * 2);
}

// +0.0 and -0.0 are equal under IEEE-754 but are two values: each takes a dictionary entry of its own and reads
// back with its own sign. Before the dictionary compared keys by their bits, the zero that came second took the
// entry of the first one.
TEST_F(DictPageTest, TestDoubleSignedZeroPositiveFirst) {
    // first value +0.0, last value -0.0
    test_float_bits_round_trip<TYPE_DOUBLE>(repeat_cycle<double>({0.0, 1.5, -0.0}, 999), 3);
}

TEST_F(DictPageTest, TestDoubleSignedZeroNegativeFirst) {
    // first value -0.0, last value +0.0
    test_float_bits_round_trip<TYPE_DOUBLE>(repeat_cycle<double>({-0.0, 1.5, 0.0}, 999), 3);
}

// NaN != NaN under IEEE-754, but the copies of one NaN are one value: they share a dictionary entry, while NaNs
// of the other sign or with a payload take entries of their own. Every NaN reads back with its own bits.
TEST_F(DictPageTest, TestDoubleNaN) {
    const double quiet_nan = std::numeric_limits<double>::quiet_NaN();
    const double negative_nan = std::bit_cast<double>(std::bit_cast<uint64_t>(quiet_nan) | (uint64_t{1} << 63));
    const double payload_nan = std::bit_cast<double>(std::bit_cast<uint64_t>(quiet_nan) | uint64_t{0x123});
    ASSERT_TRUE(std::isnan(negative_nan));
    ASSERT_TRUE(std::isnan(payload_nan));
    // 6 bit patterns: quiet_nan, 2.5, negative_nan, payload_nan, -0.0, +0.0
    test_float_bits_round_trip<TYPE_DOUBLE>(
            repeat_cycle<double>({quiet_nan, 2.5, negative_nan, quiet_nan, payload_nan, -0.0, 0.0}, 1000), 6);
}

TEST_F(DictPageTest, TestFloatSignedZeroAndNaN) {
    const float quiet_nan = std::numeric_limits<float>::quiet_NaN();
    const float negative_nan = std::bit_cast<float>(std::bit_cast<uint32_t>(quiet_nan) | (uint32_t{1} << 31));
    ASSERT_TRUE(std::isnan(negative_nan));
    test_float_bits_round_trip<TYPE_FLOAT>(repeat_cycle<float>({0.0f, 1.5f, -0.0f}, 999), 3);
    test_float_bits_round_trip<TYPE_FLOAT>(repeat_cycle<float>({-0.0f, 1.5f, 0.0f}, 999), 3);
    // 4 bit patterns: quiet_nan, -0.0f, negative_nan, +0.0f
    test_float_bits_round_trip<TYPE_FLOAT>(repeat_cycle<float>({quiet_nan, -0.0f, negative_nan, 0.0f, quiet_nan}, 1000),
                                           4);
}

TEST_F(DictPageTest, TestSmallDataSizeWithInt16_t) {
    int lower = std::numeric_limits<int16_t>::min();
    int upper = std::numeric_limits<int16_t>::max();
    const uint32_t size = upper - lower + 1;
    std::unique_ptr<int16_t[]> ints(new int16_t[size]);
    int cur = 0;
    // Generate all int16_t numbers, we can test if dict index overflow.
    for (int i = lower; i <= upper; i++) {
        ints.get()[cur++] = i;
    }
    test_encode_decode_page_template<TYPE_SMALLINT>(ints.get(), size, size);
}

TEST_F(DictPageTest, TestSmallDataSizeWithDecimalV2) {
    const uint32_t size = 100 * 100;
    std::unique_ptr<DecimalV2Value[]> decimals(new DecimalV2Value[size]);
    for (int i = 0; i < 100; i++) {
        for (int j = 0; j < 100; j++) {
            decimals.get()[i * 100 + j] = DecimalV2Value(i, j);
        }
    }
    test_encode_decode_page_template<TYPE_DECIMALV2>(decimals.get(), size, size);
}

TEST_F(DictPageTest, TestSameValueWithDecimalV2) {
    const int F = 10;
    const int I = 100;
    const uint32_t size = F * I;
    std::unique_ptr<DecimalV2Value[]> decimals(new DecimalV2Value[size]);
    for (int i = 0; i < F; i++) {
        for (int j = 0; j < I; j++) {
            decimals.get()[i * I + j] = DecimalV2Value(i, j);
        }
    }
    std::unique_ptr<DecimalV2Value[]> decimals_expand(new DecimalV2Value[size * 2]);
    std::memcpy(decimals_expand.get(), decimals.get(), size * sizeof(DecimalV2Value));
    std::memcpy(decimals_expand.get() + size, decimals.get(), size * sizeof(DecimalV2Value));
    test_encode_decode_page_template<TYPE_DECIMALV2>(decimals.get(), size, size);
}

TEST_F(DictPageTest, TestLargeDataSize) {
    // 0.1kw 8byte data, about 8MB
    const uint32_t size = 100 * 10000;
    std::unique_ptr<int64_t[]> ints(new int64_t[size]);
    for (int i = 0; i < size; i++) {
        ints.get()[i] = i;
    }
    using CppType = StorageCppType<TYPE_BIGINT>;
    // encode
    PageBuilderOptions options;
    options.data_page_size = 1024 * 1024;
    options.dict_page_size = 1024 * 1024;
    int data_num = size;
    std::unique_ptr<uint8_t*[]> data_handler_ptr(new uint8_t*[data_num]);
    uint8_t** data_handler = data_handler_ptr.get();
    for (int i = 0; i < data_num; i++) {
        data_handler[i] = (uint8*)&ints[i];
    }
    DictPageBuilder<TYPE_BIGINT> page_builder(options);
    std::vector<OwnedSlice> results;
    std::vector<size_t> page_start_ids;
    page_start_ids.push_back(0);
    size_t data_page_count = 0;
    for (int i = 0; i < data_num;) {
        int add_num = std::min(100, data_num - i);
        add_num = page_builder.add(data_handler[i], add_num);
        i += add_num;
        if (page_builder.is_page_full()) {
            data_page_count++;
            OwnedSlice s = page_builder.finish()->build();
            results.emplace_back(std::move(s));
            page_builder.reset();
            page_start_ids.push_back(i);
        }
    }
    data_page_count++;
    ASSERT_TRUE(page_builder.count() != 0);
    OwnedSlice s = page_builder.finish()->build();
    results.emplace_back(std::move(s));
    ASSERT_EQ(data_page_count, page_start_ids.size());
    OwnedSlice dict_slice = page_builder.get_dictionary_page()->build();
    Slice encoded_dict = dict_slice.slice();
    starrocks::PageFooterPB dict_footer;
    dict_footer.set_type(starrocks::DATA_PAGE);
    starrocks::DataPageFooterPB* dict_page_footer = dict_footer.mutable_data_page_footer();
    dict_page_footer->set_nullmap_size(0);
    std::unique_ptr<std::vector<uint8_t>> dict_page = nullptr;
    Status st = StoragePageDecoder::decode_page(&dict_footer, 0, starrocks::BIT_SHUFFLE, &dict_page, &encoded_dict);
    ASSERT_TRUE(st.ok());
    auto dict_page_decoder = std::make_unique<BitShufflePageDecoder<TYPE_BIGINT>>(encoded_dict);
    st = dict_page_decoder->init();
    ASSERT_TRUE(st.ok());
    page_start_ids.push_back(data_num);
    for (int i = 0; i < page_start_ids.size() - 1; i++) {
        // decode
        Slice encoded_data = results[i].slice();
        PageFooterPB footer;
        footer.set_type(DATA_PAGE);
        DataPageFooterPB* data_page_footer = footer.mutable_data_page_footer();
        data_page_footer->set_nullmap_size(0);
        std::unique_ptr<std::vector<uint8_t>> page = nullptr;

        st = StoragePageDecoder::decode_page(&footer, 0, starrocks::DICT_ENCODING, &page, &encoded_data);
        ASSERT_TRUE(st.ok());
        DictPageDecoder<TYPE_BIGINT> page_decoder(encoded_data);
        st = page_decoder.init();
        ASSERT_TRUE(st.ok());
        page_decoder.set_dict_decoder(dict_page_decoder.get());

        // check values
        auto column = ChunkFactory::column_from_field_type(TYPE_BIGINT, false);
        size_t page_start_id = page_start_ids[i];
        size_t page_size = page_start_ids[i + 1] - page_start_id;
        size_t decode_size = page_size;
        st = page_decoder.next_batch(&decode_size, column.get());
        ASSERT_TRUE(st.ok());
        ASSERT_EQ(page_size, decode_size);
        const auto values = GetStorageContainer<TYPE_BIGINT>::get_data(column);
        for (int j = page_start_id; j < page_start_ids[i + 1]; j++) {
            if (values[j - page_start_id] != j) {
                FAIL() << "Fail at index " << i << " inserted=" << j << " got=" << values[j - page_start_id];
            }
        }
    }
}

} // namespace starrocks
