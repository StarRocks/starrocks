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
//   https://github.com/apache/incubator-doris/blob/master/be/test/olap/rowset/segment_v2/column_reader_writer_test.cpp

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

#include <gtest/gtest.h>

#include <algorithm>
<<<<<<< HEAD
#include <array>
#include <bit>
#include <cmath>
#include <cstdint>
#include <iostream>
#include <limits>
#include <list>
#include <random>
#include <type_traits>
#include <vector>

#include "base/coding.h"
#include "base/compression/block_compression.h"
#include "base/compression/zstd_dict.h"
#include "base/testutil/assert.h"
#include "base/types/decimal12.h"
#include "base/uid_util.h"
#include "base/utility/alignment.h"
#include "base/utility/defer_op.h"
#include "cache/mem_cache/page_handle.h"
=======
#include <functional>
#include <iostream>
#include <random>

>>>>>>> 5d9b39fa963... [Enhancement][RB-1554] Sum each array size page once when seeking array and map rows (#69495)
#include "column/array_column.h"
#include "column/binary_column.h"
#include "column/chunk_factory.h"
#include "column/column.h"
#include "column/column_access_path.h"
#include "column/column_helper.h"
#include "column/datum_convert.h"
#include "column/fixed_length_column.h"
<<<<<<< HEAD
#include "column/geo_column.h"
=======
>>>>>>> 5d9b39fa963... [Enhancement][RB-1554] Sum each array size page once when seeking array and map rows (#69495)
#include "column/map_column.h"
#include "column/nullable_column.h"
#include "column/runtime_type_traits.h"
#include "column/struct_column.h"
#include "column/vectorized_fwd.h"
#include "common/config_rowset_fwd.h"
#include "fs/fs_memory.h"
#include "gen_cpp/segment.pb.h"
#include "runtime/mem_pool.h"
#include "storage/chunk_helper.h"
#include "storage/lake/index_delta_group.h"
#include "storage/lake/index_delta_group_loader.h"
#include "storage/olap_common.h"
#include "storage/rowset/binary_plain_page.h"
#include "storage/rowset/bitshuffle_page.h"
#include "storage/rowset/bitshuffle_wrapper.h"
#include "storage/rowset/column_reader.h"
#include "storage/rowset/column_writer.h"
#include "storage/rowset/default_value_column_iterator.h"
#include "storage/rowset/encoding_info.h"
#include "storage/rowset/ordinal_page_index.h"
#include "storage/rowset/page_io.h"
#include "storage/rowset/parsed_page.h"
#include "storage/rowset/rle_page.h"
#include "storage/rowset/scalar_column_iterator.h"
#include "storage/rowset/segment.h"
#include "storage/rowset/storage_page_decoder.h"
#include "storage/storage_engine.h"
#include "storage/tablet_schema_helper.h"
#include "storage/types.h"
#include "storage_primitive/range.h"
#include "testutil/schema_test_helper.h"
#include "types/date_value.h"
#include "types/storage_type_traits.h"

using std::string;

namespace starrocks {

class ColumnReaderWriterTest : public testing::Test {
protected:
    void SetUp() override;

    void TearDown() override {}

    std::shared_ptr<Segment> create_dummy_segment(const std::string& fname);

    template <LogicalType type, EncodingTypePB encoding, uint32_t version>
    void test_nullable_data(const Column& src, const std::string& null_encoding = "0");

    template <LogicalType type>
    void test_read_default_value(string value, void* result);

    template <uint32_t version>
    void test_int_array(const std::string& null_encoding = "0");

    template <LogicalType type, uint32_t version>
    void test_dict_encoded_float_bits(const std::vector<RunTimeCppType<type>>& values);

    template <LogicalType type, uint32_t version>
    void test_zone_map_skips_nan();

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

    template <LogicalType type>
    MutableColumnPtr numeric_data(int null_ratio);

    MutableColumnPtr low_cardinality_strings(int null_ratio);
    MutableColumnPtr high_cardinality_strings(int null_ratio);
    MutableColumnPtr date_values(int null_ratio);
    MutableColumnPtr datetime_values(int null_ratio);

    template <LogicalType type>
    void test_numeric_types();

    std::unique_ptr<ColumnIterator> create_and_init_iterator(ColumnMetaPB& meta, Segment* segment,
                                                             const std::string& fname,
                                                             const TabletColumn* column = nullptr);

    template <LogicalType type>
    static TabletColumn make_tablet_column();

    static void flush_column_writer(ColumnWriter* writer);

    template <LogicalType type, EncodingTypePB encoding, uint32_t version>
    static ColumnWriterOptions make_writer_opts(ColumnMetaPB* meta, bool is_nullable = true, bool need_zone_map = true);

    const std::string TEST_DIR = "/column_reader_writer_test";

    MemPool _pool;
    std::shared_ptr<TabletSchema> _dummy_segment_schema;
    std::shared_ptr<MemoryFileSystem> _fs;
    OlapReaderStatistics _stats;
    std::unique_ptr<ColumnReader> _reader;
    std::unique_ptr<RandomAccessFile> _read_file;
};

std::shared_ptr<Segment> ColumnReaderWriterTest::create_dummy_segment(const std::string& fname) {
    return std::make_shared<Segment>(_fs, FileInfo{fname}, 1, _dummy_segment_schema, nullptr);
}

void ColumnReaderWriterTest::flush_column_writer(ColumnWriter* writer) {
    ASSERT_OK(writer->finish());
    ASSERT_OK(writer->write_data());
    ASSERT_OK(writer->write_ordinal_index());
    ASSERT_OK(writer->write_zone_map());
}

template <LogicalType type>
TabletColumn ColumnReaderWriterTest::make_tablet_column() {
    if constexpr (type == TYPE_VARCHAR) {
        return create_varchar_key(1, true, 128);
    } else if constexpr (type == TYPE_CHAR) {
        return create_char_key(1, true, 128);
    } else {
        return TabletColumn(STORAGE_AGGREGATE_NONE, type);
    }
}

std::unique_ptr<ColumnIterator> ColumnReaderWriterTest::create_and_init_iterator(ColumnMetaPB& meta, Segment* segment,
                                                                                 const std::string& fname,
                                                                                 const TabletColumn* column) {
    ASSIGN_OR_ABORT(_reader, ColumnReader::create(&meta, segment, column));
    ASSIGN_OR_ABORT(auto iter, _reader->new_iterator());
    ASSIGN_OR_ABORT(_read_file, _fs->new_random_access_file(fname));

    ColumnIteratorOptions iter_opts;
    iter_opts.stats = &_stats;
    iter_opts.read_file = _read_file.get();
    iter_opts.use_page_cache = true;
    EXPECT_OK(iter->init(iter_opts));

    return iter;
}

template <LogicalType type, EncodingTypePB encoding, uint32_t version>
ColumnWriterOptions ColumnReaderWriterTest::make_writer_opts(ColumnMetaPB* meta, bool is_nullable, bool need_zone_map) {
    ColumnWriterOptions writer_opts;
    writer_opts.page_format = version;
    writer_opts.meta = meta;
    writer_opts.meta->set_column_id(0);
    writer_opts.meta->set_unique_id(0);
    writer_opts.meta->set_type(type);
    writer_opts.meta->set_length((type == TYPE_CHAR || type == TYPE_VARCHAR) ? 128 : 0);
    writer_opts.meta->set_encoding(encoding);
    writer_opts.meta->set_compression(LZ4_FRAME);
    writer_opts.meta->set_is_nullable(is_nullable);
    writer_opts.need_zone_map = need_zone_map;
    return writer_opts;
}

template <LogicalType type, EncodingTypePB encoding, uint32_t version>
void ColumnReaderWriterTest::test_nullable_data(const Column& src, const std::string& null_encoding) {
    ASSERT_OK(config::set_config("null_encoding", null_encoding));

    const std::string fname = TEST_DIR + "/" + generate_uuid_string() + ".data";
    auto segment = create_dummy_segment(fname);
    TypeInfoPtr type_info = get_type_info(type);
    ColumnMetaPB meta;

    // write data
    {
        ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(fname));
        ColumnWriterOptions writer_opts = make_writer_opts<type, encoding, version>(&meta);
        TabletColumn column = make_tablet_column<type>();
        ASSIGN_OR_ABORT(auto writer, ColumnWriter::create(writer_opts, &column, wfile.get()));

        ASSERT_OK(writer->init());
        ASSERT_OK(writer->append(src));
        flush_column_writer(writer.get());
        ASSERT_OK(wfile->close());
    }
    // read and check
    {
        auto iter = create_and_init_iterator(meta, segment.get(), fname);

        // first read get data from disk
        // second read get data from page cache
        for (int i = 0; i < 2; ++i) {
            // sequence read
            {
                ASSERT_OK(iter->seek_to_first());
                MutableColumnPtr dst = ChunkFactory::column_from_field_type(type, true);
                // will do direct copy to column
                size_t rows_read = src.size();
                dst->reserve(rows_read);
                ASSERT_OK(iter->next_batch(&rows_read, dst.get()));
                ASSERT_EQ(src.size(), rows_read);
                ASSERT_EQ(dst->size(), rows_read);

                for (size_t i = 0; i < rows_read; i++) {
                    ASSERT_EQ(0, type_info->cmp(src.get(i), dst->get(i)))
                            << " row " << i << ": " << datum_to_string(type_info.get(), src.get(i)) << " vs "
                            << datum_to_string(type_info.get(), dst->get(i));
                }
            }

            {
                int num_rows = src.size();
                for (int rowid = 0; rowid < num_rows; rowid += 4025) {
                    ASSERT_OK(iter->seek_to_ordinal(rowid));

                    size_t rows_read = 1024;
                    MutableColumnPtr dst = ChunkFactory::column_from_field_type(type, true);

                    ASSERT_OK(iter->next_batch(&rows_read, dst.get()));
                    for (int i = 0; i < rows_read; ++i) {
                        ASSERT_EQ(0, type_info->cmp(src.get(rowid + i), dst->get(i)))
                                << " row " << rowid + i << ": " << datum_to_string(type_info.get(), src.get(rowid + i))
                                << " vs " << datum_to_string(type_info.get(), dst->get(i));
                    }
                }
            }

            {
                ASSERT_OK(iter->seek_to_first());

                MutableColumnPtr dst = ChunkFactory::column_from_field_type(type, true);
                SparseRange<> read_range;
                size_t write_num = src.size();
                read_range.add(Range<>(0, write_num / 3));
                read_range.add(Range<>(write_num / 2, (write_num * 2 / 3)));
                read_range.add(Range<>((write_num * 3 / 4), write_num));
                size_t read_num = read_range.span_size();

                ASSERT_OK(iter->next_batch(read_range, dst.get()));
                ASSERT_EQ(read_num, dst->size());

                size_t offset = 0;
                SparseRangeIterator<> read_iter = read_range.new_iterator();
                while (read_iter.has_more()) {
                    Range<> r = read_iter.next(read_num);
                    for (int i = 0; i < r.span_size(); ++i) {
                        ASSERT_EQ(0, type_info->cmp(src.get(r.begin() + i), dst->get(i + offset)))
                                << " row " << r.begin() + i << ": "
                                << datum_to_string(type_info.get(), src.get(r.begin() + i)) << " vs "
                                << datum_to_string(type_info.get(), dst->get(i + offset));
                    }
                    offset += r.span_size();
                }
            }
        }
    }
}

template <LogicalType type>
void ColumnReaderWriterTest::test_read_default_value(string value, void* result) {
    using Type = StorageCppType<type>;
    TypeInfoPtr type_info = get_type_info(type);
    // read and check
    {
        TabletColumn tablet_column = create_with_default_value<type>(value);
        DefaultValueColumnIterator iter(tablet_column.has_default_value(), tablet_column.default_value(),
                                        tablet_column.is_nullable(), type_info, tablet_column.length(), 100);
        ColumnIteratorOptions iter_opts;
        ASSERT_OK(iter.init(iter_opts));
        // sequence read
        {
            ASSERT_OK(iter.seek_to_first());

            auto column = ChunkFactory::column_from_field_type(type, true);

            size_t rows_read = 512;
            ASSERT_OK(iter.next_batch(&rows_read, column.get()));
            Buffer<uint8_t> buffer;
            Buffer<Slice> slices;
            if constexpr (is_object_type(type)) {
                const auto* data_column = ColumnHelper::get_data_column_by_type<type>(column.get());
                data_column->build_slices(buffer, slices);
                for (int j = 0; j < rows_read; ++j) {
                    ASSERT_EQ(value, slices[j].to_string());
                }
            } else {
                const auto values = GetStorageContainer<type>::get_data(column);
                for (int j = 0; j < rows_read; ++j) {
                    if constexpr (type == TYPE_CHAR) {
                        ASSERT_EQ(*(string*)result, values[j].to_string()) << "j:" << j;
                    } else if constexpr (type == TYPE_VARCHAR) {
                        ASSERT_EQ(value, values[j].to_string()) << "j:" << j;
                    } else {
                        ASSERT_EQ(*(Type*)result, values[j]);
                    }
                }
            }
        }

        {
            auto column = ChunkFactory::column_from_field_type(type, true);

            for (int rowid = 0; rowid < 1024; rowid += 128) {
                ASSERT_OK(iter.seek_to_ordinal(rowid));

                size_t rows_read = 512;
                ASSERT_OK(iter.next_batch(&rows_read, column.get()));

                Buffer<uint8_t> buffer;
                Buffer<Slice> slices;
                if constexpr (is_object_type(type)) {
                    const auto* data_column = ColumnHelper::get_data_column_by_type<type>(column.get());
                    data_column->build_slices(buffer, slices);
                    for (int j = 0; j < rows_read; ++j) {
                        ASSERT_EQ(value, slices[j].to_string());
                    }
                } else {
                    const auto values = GetStorageContainer<type>::get_data(column);
                    for (int j = 0; j < rows_read; ++j) {
                        if constexpr (type == TYPE_CHAR) {
                            ASSERT_EQ(*(string*)result, values[j].to_string()) << "j:" << j;
                        } else if constexpr (type == TYPE_VARCHAR) {
                            ASSERT_EQ(value, values[j].to_string());
                        } else {
                            ASSERT_EQ(*(Type*)result, values[j]);
                        }
                    }
                }
            }
        }
    }
}

template <uint32_t version>
void ColumnReaderWriterTest::test_int_array(const std::string& null_encoding) {
    ASSERT_OK(config::set_config("null_encoding", null_encoding));

    TabletColumn array_column = create_array(0, true, sizeof(Collection));
    TabletColumn int_column = create_int_value(0, STORAGE_AGGREGATE_NONE, true);
    array_column.add_sub_column(int_column);

    auto src_offsets = UInt32Column::create();
    auto src_elements = NullableColumn::create(Int32Column::create(), NullColumn::create());
    auto src_column = ArrayColumn::create(src_elements, src_offsets);

    // insert [1, 2, 3], [4, 5, 6]
    src_elements->append_datum(1);
    src_elements->append_datum(2);
    src_elements->append_datum(3);
    src_offsets->append(3);

    src_elements->append_datum(4);
    src_elements->append_datum(5);
    src_elements->append_datum(6);
    src_offsets->append(6);

    TypeInfoPtr type_info = get_type_info(array_column);
    ColumnMetaPB meta;

    const std::string fname = TEST_DIR + "/" + generate_uuid_string() + ".data";
    auto segment = create_dummy_segment(fname);
    // write data
    {
        ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(fname));

        ColumnWriterOptions writer_opts = make_writer_opts<TYPE_ARRAY, DEFAULT_ENCODING, version>(&meta, false, false);

        // init integer sub column
        ColumnMetaPB* element_meta = writer_opts.meta->add_children_columns();
        element_meta->set_column_id(0);
        element_meta->set_unique_id(0);
        element_meta->set_type(int_column.type());
        element_meta->set_length(0);
        element_meta->set_encoding(DEFAULT_ENCODING);
        element_meta->set_compression(LZ4_FRAME);
        element_meta->set_is_nullable(false);

        ASSIGN_OR_ABORT(auto writer, ColumnWriter::create(writer_opts, &array_column, wfile.get()));
        ASSERT_OK(writer->init());
        ASSERT_OK(writer->append(*src_column));
        flush_column_writer(writer.get());
        ASSERT_OK(wfile->close());
    }

    // read and check
    {
        auto iter = create_and_init_iterator(meta, segment.get(), fname);

        // sequence read
        {
            ASSERT_OK(iter->seek_to_first());

            auto dst_offsets = UInt32Column::create();
            auto dst_elements = NullableColumn::create(Int32Column::create(), NullColumn::create());
            auto dst_column = ArrayColumn::create(std::move(dst_elements), std::move(dst_offsets));
            size_t rows_read = src_column->size();
            ASSERT_OK(iter->next_batch(&rows_read, dst_column.get()));
            ASSERT_EQ(src_column->size(), rows_read);

            ASSERT_EQ("[1,2,3]", dst_column->debug_item(0));
            ASSERT_EQ("[4,5,6]", dst_column->debug_item(1));
        }

        ASSERT_EQ(2, meta.num_rows());
        ASSERT_EQ(42, _reader->total_mem_footprint());
    }
}

template <LogicalType type>
MutableColumnPtr ColumnReaderWriterTest::numeric_data(int null_ratio) {
    using CppType = StorageCppType<type>;
    auto col = ChunkFactory::column_from_field_type(type, true);
    CppType value = 0;
    size_t count = 2 * 1024 / sizeof(CppType);
    col->reserve(count);
    for (size_t i = 0; i < count; ++i) {
        (void)col->append_numbers(&value, sizeof(CppType));
        value = value + 1;
    }
    for (size_t i = 0; i < count; i += null_ratio) {
        (void)col->set_null(i);
    }
    return col;
}

MutableColumnPtr ColumnReaderWriterTest::low_cardinality_strings(int null_ratio) {
    static std::string s1(4, 'a');
    static std::string s2(4, 'b');
    size_t count = 128 * 1024 / 4;
    auto col = ChunkFactory::column_from_field_type(TYPE_VARCHAR, true);
    auto nc = down_cast<NullableColumn*>(col.get());
    nc->reserve(count);
    auto v = std::vector<Slice>{s1, s2, s1, s1, s2, s2, s1, s2, s1, s1, s2, s1, s2, s1, s1, s1};
    for (size_t i = 0; i < count; i += 16) {
        CHECK(col->append_strings(v));
    }
    CHECK_EQ(count, col->size());
    for (size_t i = 0; i < count; i += null_ratio) {
        CHECK(col->set_null(i));
    }
    return col;
}

MutableColumnPtr ColumnReaderWriterTest::high_cardinality_strings(int null_ratio) {
    std::string s1("abcdefghijklmnopqrstuvwxyz");
    std::string s2("bbcdefghijklmnopqrstuvwxyz");
    std::string s3("cbcdefghijklmnopqrstuvwxyz");
    std::string s4("dbcdefghijklmnopqrstuvwxyz");
    std::string s5("ebcdefghijklmnopqrstuvwxyz");
    std::string s6("fbcdefghijklmnopqrstuvwxyz");
    std::string s7("gbcdefghijklmnopqrstuvwxyz");
    std::string s8("hbcdefghijklmnopqrstuvwxyz");

    auto col = ChunkFactory::column_from_field_type(TYPE_VARCHAR, true);
    size_t count = (128 * 1024 / s1.size()) / 8 * 8;
    auto nc = down_cast<NullableColumn*>(col.get());
    nc->reserve(count);
    for (size_t i = 0; i < count; i += 8) {
        (void)col->append_strings(std::vector<Slice>{s1, s2, s3, s4, s5, s6, s7, s8});

        std::next_permutation(s1.begin(), s1.end());
        std::next_permutation(s2.begin(), s2.end());
        std::next_permutation(s3.begin(), s3.end());
        std::next_permutation(s4.begin(), s4.end());
        std::next_permutation(s5.begin(), s5.end());
        std::next_permutation(s6.begin(), s6.end());
        std::next_permutation(s7.begin(), s7.end());
        std::next_permutation(s8.begin(), s8.end());
    }
    CHECK_EQ(count, col->size());
    for (size_t i = 0; i < count; i += null_ratio) {
        CHECK(col->set_null(i));
    }
    return col;
}

MutableColumnPtr ColumnReaderWriterTest::date_values(int null_ratio) {
    size_t count = 4 * 1024 / sizeof(DateValue);
    auto col = ChunkFactory::column_from_field_type(TYPE_DATE, true);
    DateValue value = DateValue::create(2020, 10, 1);
    for (size_t i = 0; i < count; i++) {
        CHECK_EQ(1, col->append_numbers(&value, sizeof(value)));
        value = value.add<TimeUnit::DAY>(1);
    }
    for (size_t i = 0; i < count; i += null_ratio) {
        CHECK(col->set_null(i));
    }
    return col;
}

MutableColumnPtr ColumnReaderWriterTest::datetime_values(int null_ratio) {
    size_t count = 4 * 1024 / sizeof(TimestampValue);
    auto col = ChunkFactory::column_from_field_type(TYPE_DATETIME, true);
    TimestampValue value = TimestampValue::create(2020, 10, 1, 10, 20, 1);
    for (size_t i = 0; i < count; i++) {
        CHECK_EQ(1, col->append_numbers(&value, sizeof(value)));
        value = value.add<TimeUnit::MICROSECOND>(1);
    }
    for (size_t i = 0; i < count; i += null_ratio) {
        CHECK(col->set_null(i));
    }
    return col;
}

template <LogicalType type>
void ColumnReaderWriterTest::test_numeric_types() {
    auto col = numeric_data<type>(1);
    test_nullable_data<type, BIT_SHUFFLE, 1>(*col, "0");
    test_nullable_data<type, BIT_SHUFFLE, 2>(*col, "0");
    test_nullable_data<type, BIT_SHUFFLE, 2>(*col, "1");

    col = numeric_data<type>(4);
    test_nullable_data<type, BIT_SHUFFLE, 1>(*col, "0");
    test_nullable_data<type, BIT_SHUFFLE, 2>(*col, "0");
    test_nullable_data<type, BIT_SHUFFLE, 2>(*col, "1");

    col = numeric_data<type>(10000);
    test_nullable_data<type, BIT_SHUFFLE, 1>(*col, "0");
    test_nullable_data<type, BIT_SHUFFLE, 2>(*col, "0");
    test_nullable_data<type, BIT_SHUFFLE, 2>(*col, "1");
}

void ColumnReaderWriterTest::SetUp() {
    TabletSchemaPB schema_pb;
    SchemaTestHelper::add_column_pb(&schema_pb, "pk", "BIGINT", true);
    SchemaTestHelper::add_column_pb(&schema_pb, "v1", "SMALLINT", false);
    SchemaTestHelper::add_column_pb(&schema_pb, "v2", "INT", false);
    _dummy_segment_schema = TabletSchema::create(schema_pb);

    _fs = std::make_shared<MemoryFileSystem>();
    ASSERT_TRUE(_fs->create_dir(TEST_DIR).ok());
}

// NOLINTNEXTLINE
TEST_F(ColumnReaderWriterTest, test_int) {
    test_numeric_types<TYPE_INT>();
}

TEST_F(ColumnReaderWriterTest, bitshuffle_null_padding_does_not_affect_next_page_format) {
    const auto saved_null_encoding = config::null_encoding;
    DeferOp restore([&] { config::null_encoding = saved_null_encoding; });
    config::null_encoding = 0;

    ColumnMetaPB meta;
    auto opts = make_writer_opts<TYPE_INT, BIT_SHUFFLE, 2>(&meta, true, false);
    auto column = create_int_value(0, STORAGE_AGGREGATE_NONE, true);
    const auto fname = TEST_DIR + "/" + generate_uuid_string() + ".data";
    ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(fname));
    ASSIGN_OR_ABORT(auto writer, ColumnWriter::create(opts, &column, wfile.get()));
    ASSERT_OK(writer->init());

    auto src = NullableColumn::create(Int32Column::create(), NullColumn::create());
    ASSERT_TRUE(src->append_nulls(9));
    src->append_datum(Datum(1));
    ASSERT_OK(writer->append(*src));
    ASSERT_OK(writer->finish_current_page());
    src->reset_column();
    src->append_datum(Datum(2));
    ASSERT_OK(writer->append(*src));
    flush_column_writer(writer.get());
    ASSERT_OK(wfile->close());

    auto segment = create_dummy_segment(fname);
    auto iter = create_and_init_iterator(meta, segment.get(), fname);
    ColumnIteratorOptions page_opts;
    page_opts.stats = &_stats;
    page_opts.read_file = _read_file.get();
    page_opts.use_page_cache = false;
    for (rowid_t ordinal : {0u, 10u}) {
        ASSERT_OK(iter->seek_to_ordinal(ordinal));
        const auto* page = down_cast<ScalarColumnIterator*>(iter.get())->get_current_page();
        PageHandle handle;
        Slice body;
        PageFooterPB footer;
        ASSERT_OK(_reader->read_page(page_opts, page->page_pointer(), &handle, &body, &footer));
        const auto& data_footer = footer.data_page_footer();
        ASSERT_EQ(ordinal, data_footer.first_ordinal());
        if (ordinal == 0) {
            ASSERT_EQ(2, data_footer.format_version());
            ASSERT_EQ(BITSHUFFLE_NULL, data_footer.null_encoding());
            ASSERT_GT(data_footer.nullmap_size(), 0);
        } else {
            EXPECT_EQ(1, data_footer.format_version()) << "second page after nine NULLs out of ten rows";
        }
    }
}

namespace {
// Nullable BOOLEAN values, about 30% NULL; NULL rows store false, as the column writer does.
struct NullableBooleans {
    std::vector<uint8_t> values;
    std::vector<uint8_t> nulls;
};

NullableBooleans random_nullable_booleans(size_t rows, uint32_t seed) {
    std::mt19937 rng(seed);
    NullableBooleans r;
    r.values.resize(rows);
    r.nulls.resize(rows);
    for (size_t i = 0; i < rows; ++i) {
        r.nulls[i] = rng() % 10 < 3;
        r.values[i] = r.nulls[i] ? 0 : rng() % 2;
    }
    return r;
}

void expect_boolean_row(const NullableBooleans& src, const Column& dst, size_t dst_index, size_t row) {
    const auto& nc = down_cast<const NullableColumn&>(dst);
    ASSERT_EQ(src.nulls[row] != 0, nc.is_null(dst_index)) << "row " << row;
    if (!src.nulls[row]) {
        ASSERT_EQ(src.values[row], down_cast<const BooleanColumn*>(nc.data_column().get())->immutable_data()[dst_index])
                << "row " << row;
    }
}
} // namespace

// Segments written before RlePageBuilder capped its value count keep a nullable BOOLEAN column in one RLE page of all
// their rows, and reads decode only the blocks of null flags they touch. Check every read path against the source.
TEST_F(ColumnReaderWriterTest, read_nullable_boolean_column_in_one_page) {
    const auto saved_null_encoding = config::null_encoding;
    DeferOp restore([&] { config::null_encoding = saved_null_encoding; });
    const size_t kRows = 200003; // 25 blocks of null flags, the last one partial
    for (int null_encoding : {0, 1}) {
        config::null_encoding = null_encoding;
        auto src = random_nullable_booleans(kRows, null_encoding + 1);
        ColumnMetaPB meta;
        auto opts = make_writer_opts<TYPE_BOOLEAN, RLE, 2>(&meta, true, false);
        opts.data_page_size = 1 << 20; // room for all rows in one RLE page, as before the cap
        const auto fname = TEST_DIR + "/" + generate_uuid_string() + ".data";
        {
            ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(fname));
            TabletColumn column = make_tablet_column<TYPE_BOOLEAN>();
            ASSIGN_OR_ABORT(auto writer, ColumnWriter::create(opts, &column, wfile.get()));
            ASSERT_OK(writer->init());
            auto data = BooleanColumn::create();
            data->get_data().assign(src.values.begin(), src.values.end());
            auto nulls = NullColumn::create();
            nulls->get_data().assign(src.nulls.begin(), src.nulls.end());
            auto col = NullableColumn::create(std::move(data), std::move(nulls));
            ASSERT_OK(writer->append(*col));
            flush_column_writer(writer.get());
            ASSERT_OK(wfile->close());
        }
        auto segment = create_dummy_segment(fname);
        // ColumnReader::create takes the indexes out of the meta it gets, so each reader gets its own copy.
        std::list<ColumnMetaPB> metas;
        auto open_iterator = [&]() {
            metas.push_back(meta);
            return create_and_init_iterator(metas.back(), segment.get(), fname);
        };
        std::mt19937 rng(null_encoding + 7);

        // Point reads, as late materialization does, each from a newly opened iterator.
        for (int i = 0; i < 40; ++i) {
            auto iter = open_iterator();
            rowid_t row = rng() % kRows;
            ASSERT_OK(iter->seek_to_ordinal(row));
            ASSERT_EQ(kRows, down_cast<ScalarColumnIterator*>(iter.get())->get_current_page()->num_rows());
            auto dst = ChunkFactory::column_from_field_type(TYPE_BOOLEAN, true);
            size_t n = 1;
            ASSERT_OK(iter->next_batch(&n, dst.get()));
            ASSERT_EQ(1, n);
            expect_boolean_row(src, *dst, 0, row);
        }

        auto iter = open_iterator();
        // Rows spread over the page, read by rowid from one iterator.
        {
            std::vector<rowid_t> rowids;
            for (rowid_t r = 7; r < kRows; r += 4099) {
                rowids.push_back(r);
            }
            auto dst = ChunkFactory::column_from_field_type(TYPE_BOOLEAN, true);
            ASSERT_OK(iter->fetch_values_by_rowid(rowids.data(), rowids.size(), dst.get()));
            ASSERT_EQ(rowids.size(), dst->size());
            for (size_t i = 0; i < rowids.size(); ++i) {
                expect_boolean_row(src, *dst, i, rowids[i]);
            }
        }
        // Sparse ranges, each crossing a block boundary of the null flags.
        {
            SparseRange<> range;
            range.add(Range<>(8100, 8300));
            range.add(Range<>(90000, 106500));
            range.add(Range<>(kRows - 100, kRows));
            auto dst = ChunkFactory::column_from_field_type(TYPE_BOOLEAN, true);
            ASSERT_OK(iter->seek_to_ordinal(range.begin()));
            ASSERT_OK(iter->next_batch(range, dst.get()));
            ASSERT_EQ(range.span_size(), dst->size());
            size_t offset = 0;
            SparseRangeIterator<> range_iter = range.new_iterator();
            while (range_iter.has_more()) {
                Range<> r = range_iter.next(range.span_size());
                for (size_t i = 0; i < r.span_size(); ++i) {
                    expect_boolean_row(src, *dst, offset + i, r.begin() + i);
                }
                offset += r.span_size();
            }
        }
        // A scan of the whole page.
        {
            ASSERT_OK(iter->seek_to_first());
            auto dst = ChunkFactory::column_from_field_type(TYPE_BOOLEAN, true);
            size_t n = kRows;
            ASSERT_OK(iter->next_batch(&n, dst.get()));
            ASSERT_EQ(kRows, n);
            for (size_t i = 0; i < kRows; ++i) {
                expect_boolean_row(src, *dst, i, i);
            }
        }
        {
            ASSERT_OK(iter->seek_to_first());
            size_t null_count = 0;
            ASSERT_OK(iter->null_count(&null_count));
            ASSERT_EQ(static_cast<size_t>(std::count(src.nulls.begin(), src.nulls.end(), 1)), null_count);
        }
    }
}

// A one-page BOOLEAN column parsed directly: reads decode its null flags block by block. When the blocks don't decode
// as expected, reads return what decoding all null flags at once returns (the behavior before): an error or the same
// flags.
TEST_F(ColumnReaderWriterTest, parse_one_page_boolean_null_flags) {
    const size_t kRows = 200003;
    const size_t kBlockRows = 8192; // bitshuffle's default block size for 1-byte elements
    auto src = random_nullable_booleans(kRows, 11);
    const EncodingInfo* encoding = nullptr;
    ASSERT_OK(EncodingInfo::get(TYPE_BOOLEAN, RLE, &encoding));
    PageBuilderOptions builder_opts;
    builder_opts.data_page_size = 1 << 20;
    RlePageBuilder<TYPE_BOOLEAN> builder(builder_opts);
    ASSERT_EQ(kRows, builder.add(src.values.data(), kRows));
    faststring* data = builder.finish();
    const size_t rows_pad = ALIGN_UP(kRows, 8u);
    std::vector<uint8_t> flags(rows_pad, 0);
    memcpy(flags.data(), src.nulls.data(), kRows);
    std::vector<uint8_t> nullmap(bitshuffle::compress_lz4_bound(rows_pad, 1, 0));
    int64_t nullmap_size = bitshuffle::compress_lz4(flags.data(), nullmap.data(), rows_pad, 1, 0);
    ASSERT_GT(nullmap_size, 0);
    nullmap.resize(nullmap_size);
    // Each block of null flags is a 4-byte big-endian size and its LZ4 data.
    auto block_size = [](const std::vector<uint8_t>& nm, size_t offset) {
        return (uint32_t(nm[offset]) << 24) | (uint32_t(nm[offset + 1]) << 16) | (uint32_t(nm[offset + 2]) << 8) |
               uint32_t(nm[offset + 3]);
    };
    std::vector<size_t> block_offsets;
    for (size_t offset = 0; offset < nullmap.size(); offset += 4 + block_size(nullmap, offset)) {
        block_offsets.push_back(offset);
    }
    ASSERT_EQ((rows_pad + kBlockRows - 1) / kBlockRows, block_offsets.size());

    // Parses a page of the BOOLEANs above, or of the given data.
    auto parse = [&](const std::vector<uint8_t>& nm, std::unique_ptr<ParsedPage>* page,
                     const faststring* page_data = nullptr, const EncodingInfo* page_encoding = nullptr) {
        if (page_data == nullptr) {
            page_data = data;
            page_encoding = encoding;
        }
        DataPageFooterPB footer;
        footer.set_first_ordinal(0);
        footer.set_num_values(kRows);
        footer.set_nullmap_size(nm.size());
        footer.set_format_version(2);
        footer.set_null_encoding(BITSHUFFLE_NULL);
        auto* body = new std::vector<uint8_t>(page_data->data(), page_data->data() + page_data->size());
        body->insert(body->end(), nm.begin(), nm.end());
        Slice body_slice(body->data(), body->size());
        return parse_page(page, PageHandle(body), body_slice, footer, page_encoding, PagePointer(0, body->size()), 0);
    };
    auto read_row = [&](const std::vector<uint8_t>& nm, size_t row, Column* dst) -> Status {
        std::unique_ptr<ParsedPage> page;
        RETURN_IF_ERROR(parse(nm, &page));
        RETURN_IF_ERROR(page->seek(row));
        size_t n = 1;
        return page->read(dst, &n);
    };

    // Point reads, each from a newly parsed page, a read of the whole page, and the null count.
    std::mt19937 rng(3);
    for (int i = 0; i < 30; ++i) {
        size_t row = rng() % kRows;
        auto dst = ChunkFactory::column_from_field_type(TYPE_BOOLEAN, true);
        ASSERT_OK(read_row(nullmap, row, dst.get()));
        expect_boolean_row(src, *dst, 0, row);
    }
    {
        std::unique_ptr<ParsedPage> page;
        ASSERT_OK(parse(nullmap, &page));
        auto dst = ChunkFactory::column_from_field_type(TYPE_BOOLEAN, true);
        size_t n = kRows;
        ASSERT_OK(page->read(dst.get(), &n));
        ASSERT_EQ(kRows, n);
        for (size_t i = 0; i < kRows; ++i) {
            expect_boolean_row(src, *dst, i, i);
        }
    }
    {
        // Chunks that cross block boundaries, like a scan.
        std::unique_ptr<ParsedPage> page;
        ASSERT_OK(parse(nullmap, &page));
        auto dst = ChunkFactory::column_from_field_type(TYPE_BOOLEAN, true);
        for (size_t begin = 0; begin < kRows; begin += 5000) {
            size_t n = std::min<size_t>(5000, kRows - begin);
            ASSERT_OK(page->read(dst.get(), &n));
        }
        ASSERT_EQ(kRows, dst->size());
        for (size_t i = 0; i < kRows; ++i) {
            expect_boolean_row(src, *dst, i, i);
        }
    }
    {
        // Reads moving backward, twice: the second pass decodes blocks again until the page decodes all of them.
        std::unique_ptr<ParsedPage> page;
        ASSERT_OK(parse(nullmap, &page));
        auto dst = ChunkFactory::column_from_field_type(TYPE_BOOLEAN, true);
        std::vector<size_t> rows;
        for (size_t pass = 0; pass < 2; ++pass) {
            for (size_t b = block_offsets.size(); b-- > 0;) {
                rows.push_back(std::min(b * kBlockRows + 7 + pass, kRows - 1));
                rows.push_back(b * kBlockRows);
            }
        }
        for (size_t r : rows) {
            ASSERT_OK(page->seek(r));
            size_t n = 1;
            ASSERT_OK(page->read(dst.get(), &n));
        }
        for (size_t i = 0; i < rows.size(); ++i) {
            expect_boolean_row(src, *dst, i, rows[i]);
        }
    }
    {
        std::unique_ptr<ParsedPage> page;
        ASSERT_OK(parse(nullmap, &page));
        ASSIGN_OR_ABORT(size_t null_count, page->read_null_count());
        ASSERT_EQ(static_cast<size_t>(std::count(src.nulls.begin(), src.nulls.end(), 1)), null_count);
    }

    auto expect_like_whole_decode = [&](std::vector<uint8_t> nm, size_t row) {
        std::vector<uint8_t> whole(rows_pad);
        bool whole_ok = bitshuffle::decompress_lz4(nm.data(), whole.data(), rows_pad, 1, 0) >= 0;
        auto dst = ChunkFactory::column_from_field_type(TYPE_BOOLEAN, true);
        Status st = read_row(nm, row, dst.get());
        if (!whole_ok) {
            ASSERT_FALSE(st.ok()) << "row " << row;
            return;
        }
        ASSERT_OK(st);
        ASSERT_EQ(whole[row] != 0, dst->is_null(0)) << "row " << row;
    };
    const size_t block = 5;
    const size_t row = block * kBlockRows + 100;
    {
        // Extra bytes after the last block: the block sizes no longer add up to the size of the null flags, so the
        // page decodes all of them at once, which ignores the extra bytes.
        auto nm = nullmap;
        nm.insert(nm.end(), 4, 0);
        expect_like_whole_decode(nm, row);
    }
    {
        // A block whose LZ4 data holds only half of its rows, padded to its size: the block sizes still add up, the
        // read fails to decode the block and decodes all null flags instead.
        std::vector<uint8_t> half(bitshuffle::compress_lz4_bound(kBlockRows / 2, 1, kBlockRows / 2));
        int64_t half_size = bitshuffle::compress_lz4(flags.data() + block * kBlockRows, half.data(), kBlockRows / 2, 1,
                                                     kBlockRows / 2);
        ASSERT_GT(half_size, 4);
        size_t data_begin = block_offsets[block] + 4;
        size_t data_size = block_size(nullmap, block_offsets[block]);
        ASSERT_LE(static_cast<size_t>(half_size - 4), data_size);
        auto nm = nullmap;
        std::fill(nm.begin() + data_begin, nm.begin() + data_begin + data_size, 0);
        std::copy(half.begin() + 4, half.begin() + half_size, nm.begin() + data_begin);
        expect_like_whole_decode(nm, row);
    }

    // Null flags whose block 12 fails to decode, so that a read fails once it decodes all of them.
    const size_t bad_block = 12;
    auto bad_nm = nullmap;
    std::fill_n(bad_nm.begin() + block_offsets[bad_block] + 4, block_size(nullmap, block_offsets[bad_block]), 0xFF);
    {
        std::vector<uint8_t> whole(rows_pad);
        ASSERT_LT(bitshuffle::decompress_lz4(bad_nm.data(), whole.data(), rows_pad, 1, 0), 0);
    }
    ASSERT_EQ(25u, block_offsets.size());
    {
        // A read of the last block and then of blocks 0 to 11 decodes each block once. Reading blocks 0 to 5 again
        // decodes 6 blocks again, no more than a quarter of the 25 blocks; block 6 makes it 7, and the page decodes
        // all null flags, which fails on block 12.
        std::unique_ptr<ParsedPage> page;
        ASSERT_OK(parse(bad_nm, &page));
        auto dst = ChunkFactory::column_from_field_type(TYPE_BOOLEAN, true);
        auto read_at = [&](size_t row) -> Status {
            RETURN_IF_ERROR(page->seek(row));
            size_t n = 1;
            return page->read(dst.get(), &n);
        };
        std::vector<size_t> rows{24 * kBlockRows + 1};
        for (size_t b = 0; b < bad_block; ++b) {
            rows.push_back(b * kBlockRows + 1);
        }
        for (size_t b = 0; b < 6; ++b) {
            rows.push_back(b * kBlockRows + 2);
        }
        for (size_t r : rows) {
            ASSERT_OK(read_at(r));
        }
        for (size_t i = 0; i < rows.size(); ++i) {
            expect_boolean_row(src, *dst, i, rows[i]);
        }
        ASSERT_FALSE(read_at(6 * kBlockRows + 2).ok());
    }
    {
        // A read that fails on block 12 after decoding blocks 10 and 11 over the window of the last read, which
        // holds block 11, does not leave that window behind: reading block 11 again returns its own null flags.
        // read_by_rowids needs BIT_SHUFFLE data.
        const EncodingInfo* int_encoding = nullptr;
        ASSERT_OK(EncodingInfo::get(TYPE_INT, BIT_SHUFFLE, &int_encoding));
        BitshufflePageBuilder<TYPE_INT> int_builder(builder_opts);
        std::vector<int32_t> ints(kRows, 1);
        ASSERT_EQ(kRows, int_builder.add(reinterpret_cast<const uint8_t*>(ints.data()), kRows));
        // Reads decompress a BIT_SHUFFLE page before parsing it.
        faststring* encoded = int_builder.finish();
        Slice int_slice(encoded->data(), encoded->size());
        PageFooterPB int_footer;
        int_footer.set_type(DATA_PAGE);
        int_footer.mutable_data_page_footer()->set_nullmap_size(0);
        std::unique_ptr<std::vector<uint8_t>> decoded;
        ASSERT_OK(StoragePageDecoder::decode_page(&int_footer, 0, BIT_SHUFFLE, &decoded, &int_slice));
        faststring int_data;
        int_data.append(int_slice.data, int_slice.size);
        std::unique_ptr<ParsedPage> page;
        ASSERT_OK(parse(bad_nm, &page, &int_data, int_encoding));
        auto dst = ChunkFactory::column_from_field_type(TYPE_INT, true);
        rowid_t row = 11 * kBlockRows + 5;
        size_t n = 1;
        ASSERT_OK(page->read_by_rowids(dst.get(), &row, &n));
        ASSERT_OK(page->seek(10 * kBlockRows));
        n = 3 * kBlockRows;
        ASSERT_FALSE(page->read(dst.get(), &n).ok());
        std::vector<rowid_t> rowids;
        for (rowid_t r = 11 * kBlockRows; r < 12 * kBlockRows; ++r) {
            rowids.push_back(r);
        }
        dst = ChunkFactory::column_from_field_type(TYPE_INT, true);
        n = rowids.size();
        ASSERT_OK(page->read_by_rowids(dst.get(), rowids.data(), &n));
        ASSERT_EQ(rowids.size(), n);
        for (size_t i = 0; i < n; ++i) {
            ASSERT_EQ(src.nulls[rowids[i]] != 0, dst->is_null(i)) << "row " << rowids[i];
        }
    }
}

// NOLINTNEXTLINE
TEST_F(ColumnReaderWriterTest, test_double) {
    test_numeric_types<TYPE_DOUBLE>();
}

// NOLINTNEXTLINE
TEST_F(ColumnReaderWriterTest, test_date) {
    auto col = date_values(100);
    test_nullable_data<TYPE_DATE, BIT_SHUFFLE, 1>(*col, "0");
    test_nullable_data<TYPE_DATE, BIT_SHUFFLE, 2>(*col, "0");
    test_nullable_data<TYPE_DATE, BIT_SHUFFLE, 2>(*col, "1");
}

// NOLINTNEXTLINE
TEST_F(ColumnReaderWriterTest, test_datetime) {
    auto col = datetime_values(100);
    test_nullable_data<TYPE_DATETIME, BIT_SHUFFLE, 1>(*col, "0");
    test_nullable_data<TYPE_DATETIME, BIT_SHUFFLE, 2>(*col, "0");
    test_nullable_data<TYPE_DATETIME, BIT_SHUFFLE, 2>(*col, "1");
}

// Writes |values| as a nullable FLOAT or DOUBLE column, every 7th row null, with dictionary encoding on for
// non-string columns, so the column goes through DictColumnWriter. Checks that the writer chose dictionary
// encoding and kept it for every page, and that every non-null value reads back with the bits it was written
// with. type_info->cmp() is not used here: it takes +0.0 and -0.0 as equal.
template <LogicalType type, uint32_t version>
void ColumnReaderWriterTest::test_dict_encoded_float_bits(const std::vector<RunTimeCppType<type>>& values) {
    using CppType = RunTimeCppType<type>;
    static_assert(std::is_floating_point_v<CppType>);
    using Bits = std::conditional_t<sizeof(CppType) == sizeof(uint32_t), uint32_t, uint64_t>;

    const double old_ratio = config::dictionary_encoding_ratio_for_non_string_column;
    config::dictionary_encoding_ratio_for_non_string_column = 0.7;
    DeferOp reset_ratio([&]() { config::dictionary_encoding_ratio_for_non_string_column = old_ratio; });

    auto src = ChunkFactory::column_from_field_type(type, true);
    for (size_t i = 0; i < values.size(); i++) {
        if (i % 7 == 6) {
            src->append_nulls(1);
        } else {
            ASSERT_EQ(1u, src->append_numbers(&values[i], sizeof(CppType)));
        }
    }

    ColumnMetaPB meta;
    const std::string fname = TEST_DIR + "/" + generate_uuid_string() + ".data";
    {
        ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(fname));
        ColumnWriterOptions writer_opts = make_writer_opts<type, DEFAULT_ENCODING, version>(&meta);
        TabletColumn column(STORAGE_AGGREGATE_NONE, type);
        ASSIGN_OR_ABORT(auto writer, ColumnWriter::create(writer_opts, &column, wfile.get()));
        ASSERT_OK(writer->init());
        ASSERT_OK(writer->append(*src));
        flush_column_writer(writer.get());
        ASSERT_OK(wfile->close());
    }
    ASSERT_EQ(DICT_ENCODING, meta.encoding());
    ASSERT_TRUE(meta.all_dict_encoded());

    auto segment = create_dummy_segment(fname);
    auto iter = create_and_init_iterator(meta, segment.get(), fname);
    ASSERT_OK(iter->seek_to_first());
    auto dst = ChunkFactory::column_from_field_type(type, true);
    size_t rows_read = src->size();
    ASSERT_OK(iter->next_batch(&rows_read, dst.get()));
    ASSERT_EQ(src->size(), rows_read);
    ASSERT_EQ(src->size(), dst->size());
    const auto decoded = GetStorageContainer<type>::get_data(dst);
    for (size_t i = 0; i < values.size(); i++) {
        ASSERT_EQ(src->is_null(i), dst->is_null(i)) << "row " << i;
        if (!src->is_null(i)) {
            ASSERT_EQ(std::bit_cast<Bits>(values[i]), std::bit_cast<Bits>(decoded[i])) << "row " << i;
        }
    }
}

// +0.0 and -0.0, whichever comes first, and NaNs of either sign and with a payload keep their bits through a
// dictionary encoded DOUBLE column. A column of one repeated NaN is dictionary encoded as well: its copies take
// one dictionary entry, so they count as one value when the writer decides the encoding.
// NOLINTNEXTLINE
TEST_F(ColumnReaderWriterTest, test_dict_encoded_double_keeps_bits) {
    const double quiet_nan = std::numeric_limits<double>::quiet_NaN();
    const double negative_nan = std::bit_cast<double>(std::bit_cast<uint64_t>(quiet_nan) | (uint64_t{1} << 63));
    const double payload_nan = std::bit_cast<double>(std::bit_cast<uint64_t>(quiet_nan) | uint64_t{0x123});
    const double inf = std::numeric_limits<double>::infinity();
    ASSERT_TRUE(std::isnan(negative_nan));
    ASSERT_TRUE(std::isnan(payload_nan));

    const auto positive_zero_first =
            repeat_cycle<double>({0.0, -0.0, quiet_nan, 1.5, negative_nan, payload_nan, -2.25, inf, -inf}, 2000);
    test_dict_encoded_float_bits<TYPE_DOUBLE, 1>(positive_zero_first);
    test_dict_encoded_float_bits<TYPE_DOUBLE, 2>(positive_zero_first);

    const auto negative_zero_first =
            repeat_cycle<double>({-0.0, 0.0, payload_nan, 1.5, quiet_nan, negative_nan, -2.25, -inf, inf}, 2000);
    test_dict_encoded_float_bits<TYPE_DOUBLE, 1>(negative_zero_first);
    test_dict_encoded_float_bits<TYPE_DOUBLE, 2>(negative_zero_first);

    const std::vector<double> one_nan(2000, quiet_nan);
    test_dict_encoded_float_bits<TYPE_DOUBLE, 1>(one_nan);
    test_dict_encoded_float_bits<TYPE_DOUBLE, 2>(one_nan);
}

// NOLINTNEXTLINE
TEST_F(ColumnReaderWriterTest, test_dict_encoded_float_keeps_bits) {
    const float quiet_nan = std::numeric_limits<float>::quiet_NaN();
    const float negative_nan = std::bit_cast<float>(std::bit_cast<uint32_t>(quiet_nan) | (uint32_t{1} << 31));
    ASSERT_TRUE(std::isnan(negative_nan));

    const auto positive_zero_first = repeat_cycle<float>({0.0f, -0.0f, quiet_nan, 1.5f, negative_nan}, 2000);
    test_dict_encoded_float_bits<TYPE_FLOAT, 1>(positive_zero_first);
    test_dict_encoded_float_bits<TYPE_FLOAT, 2>(positive_zero_first);

    const auto negative_zero_first = repeat_cycle<float>({-0.0f, 0.0f, negative_nan, 1.5f, quiet_nan}, 2000);
    test_dict_encoded_float_bits<TYPE_FLOAT, 1>(negative_zero_first);
    test_dict_encoded_float_bits<TYPE_FLOAT, 2>(negative_zero_first);

    const std::vector<float> one_nan(2000, quiet_nan);
    test_dict_encoded_float_bits<TYPE_FLOAT, 1>(one_nan);
    test_dict_encoded_float_bits<TYPE_FLOAT, 2>(one_nan);
}

// The zone map of a FLOAT or DOUBLE column leaves NaN out of the minimum and maximum. ScalarColumnWriter hands the
// rows [1, NULL, 100, NaN] to the zone map as the runs [1] and [100, NaN]; std::minmax_element took the NaN as the
// maximum of the second run, NaN > 1 is false, and the column recorded the maximum 1.
template <LogicalType type, uint32_t version>
void ColumnReaderWriterTest::test_zone_map_skips_nan() {
    using CppType = RunTimeCppType<type>;
    const CppType one = 1;
    const CppType hundred = 100;
    const CppType nan = std::numeric_limits<CppType>::quiet_NaN();
    auto src = ChunkFactory::column_from_field_type(type, true);
    ASSERT_EQ(1u, src->append_numbers(&one, sizeof(CppType)));
    src->append_nulls(1);
    ASSERT_EQ(1u, src->append_numbers(&hundred, sizeof(CppType)));
    ASSERT_EQ(1u, src->append_numbers(&nan, sizeof(CppType)));

    ColumnMetaPB meta;
    const std::string fname = TEST_DIR + "/" + generate_uuid_string() + ".data";
    {
        ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(fname));
        ColumnWriterOptions writer_opts = make_writer_opts<type, BIT_SHUFFLE, version>(&meta);
        TabletColumn column(STORAGE_AGGREGATE_NONE, type);
        ASSIGN_OR_ABORT(auto writer, ColumnWriter::create(writer_opts, &column, wfile.get()));
        ASSERT_OK(writer->init());
        ASSERT_OK(writer->append(*src));
        flush_column_writer(writer.get());
        ASSERT_OK(wfile->close());
    }

    const ZoneMapPB* segment_zone_map = nullptr;
    for (const auto& index : meta.indexes()) {
        if (index.type() == ZONE_MAP_INDEX) {
            segment_zone_map = &index.zone_map_index().segment_zone_map();
        }
    }
    ASSERT_NE(nullptr, segment_zone_map);
    EXPECT_EQ("1", segment_zone_map->min());
    EXPECT_EQ("100", segment_zone_map->max());
    EXPECT_TRUE(segment_zone_map->has_null());
    EXPECT_TRUE(segment_zone_map->has_not_null());
}

// NOLINTNEXTLINE
TEST_F(ColumnReaderWriterTest, test_zone_map_skips_nan) {
    test_zone_map_skips_nan<TYPE_DOUBLE, 1>();
    test_zone_map_skips_nan<TYPE_DOUBLE, 2>();
    test_zone_map_skips_nan<TYPE_FLOAT, 1>();
    test_zone_map_skips_nan<TYPE_FLOAT, 2>();
}

TEST_F(ColumnReaderWriterTest, geo_v2_corruption_preserves_previous_page) {
    const GeoTypeDescriptor descriptor{GEO_LOGICAL_TYPE_GEOGRAPHY, GEO_EDGE_ALGORITHM_SPHERICAL, "OGC:CRS84"};
    TabletColumn column(STORAGE_AGGREGATE_NONE, TYPE_GEOGRAPHY, true, 0, 0);
    column.set_geo_descriptor(descriptor);
    std::string empty_line(1, '\1');
    put_fixed32_le(&empty_line, 2);
    put_fixed32_le(&empty_line, 0);

    PageBuilderOptions page_opts;
    BinaryPlainPageBuilder builder(page_opts);
    const Slice values[] = {Slice(""), Slice(empty_line)};
    ASSERT_EQ(2, builder.add(reinterpret_cast<const uint8_t*>(values), 2));
    const auto* plain = builder.finish();
    const BlockCompressionCodec* lz4 = nullptr;
    ASSERT_OK(get_block_compression_codec(LZ4, &lz4));
    const uint8_t flags[] = {1, 0};
    std::string compressed(lz4->max_compressed_len(sizeof(flags)), '\0');
    Slice nullmap(compressed);
    ASSERT_OK(lz4->compress(Slice(flags, sizeof(flags)), &nullmap));

    for (bool corrupt_checksum : {false, true}) {
        SCOPED_TRACE(corrupt_checksum);
        ColumnMetaPB meta;
        make_writer_opts<TYPE_GEOGRAPHY, PLAIN_ENCODING, 2>(&meta, true, false);
        meta.set_compression(NO_COMPRESSION);
        const auto fname = TEST_DIR + (corrupt_checksum ? "/geo_v2_bad_checksum" : "/geo_v2_short_trailer");
        ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(fname));
        OrdinalIndexWriter index;
        PagePointer ptr;
        for (rowid_t first : {0u, 2u}) {
            const bool short_trailer = first != 0 && !corrupt_checksum;
            const Slice payload = short_trailer ? Slice("abc") : Slice(*plain);
            const size_t null_size = short_trailer ? 0 : nullmap.size;
            PageFooterPB footer;
            footer.set_type(DATA_PAGE);
            footer.set_uncompressed_size(payload.size + null_size);
            auto* data = footer.mutable_data_page_footer();
            data->set_first_ordinal(first);
            data->set_num_values(2);
            data->set_nullmap_size(null_size);
            data->set_null_encoding(LZ4_NULL);
            data->set_format_version(2);
            ASSERT_OK(PageIO::write_page(wfile.get(), {payload, Slice(nullmap.data, null_size)}, footer, &ptr));
            index.append_entry(first, ptr);
        }
        ASSERT_OK(index.finish(wfile.get(), meta.add_indexes()));
        ASSERT_OK(wfile->close());
        if (corrupt_checksum) {
            std::string file;
            ASSERT_OK(_fs->read_file(fname, &file));
            file[ptr.offset + ptr.size - 1] ^= 1;
            WritableFileOptions replace_opts{.mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE};
            ASSIGN_OR_ABORT(auto replacement, _fs->new_writable_file(replace_opts, fname));
            ASSERT_OK(replacement->append(Slice(file)));
            ASSERT_OK(replacement->close());
        }
        auto segment = create_dummy_segment(fname);
        auto iter = create_and_init_iterator(meta, segment.get(), fname, &column);
        ASSERT_OK(iter->seek_to_first());
        auto dst = NullableColumn::create(GeoColumn::create(GeoColumnDescriptor{descriptor}), NullColumn::create());
        size_t n = 4;
        const auto status = iter->next_batch(&n, dst.get());
        ASSERT_TRUE(status.is_corruption()) << status;
        const char* message = corrupt_checksum ? "checksum mismatch" : "not enough bytes for trailer";
        EXPECT_NE(std::string_view::npos, status.message().find(message)) << status;
        ASSERT_EQ(2, dst->size());
        ASSERT_EQ(2, dst->null_column_data().size());
        EXPECT_TRUE(dst->is_null(0));
        EXPECT_FALSE(dst->is_null(1));
        EXPECT_EQ(Slice(empty_line), dst->get(1).get_slice());
    }
}

TEST_F(ColumnReaderWriterTest, test_binary) {
    auto c = low_cardinality_strings(10000);
    test_nullable_data<TYPE_VARCHAR, DICT_ENCODING, 1>(*c, "0");
    test_nullable_data<TYPE_VARCHAR, DICT_ENCODING, 2>(*c, "0");
    test_nullable_data<TYPE_VARCHAR, DICT_ENCODING, 2>(*c, "1");

    test_nullable_data<TYPE_CHAR, DICT_ENCODING, 1>(*c, "0");
    test_nullable_data<TYPE_CHAR, DICT_ENCODING, 2>(*c, "0");
    test_nullable_data<TYPE_CHAR, DICT_ENCODING, 2>(*c, "1");

    c = high_cardinality_strings(100);
    test_nullable_data<TYPE_VARCHAR, DICT_ENCODING, 1>(*c, "0");
    test_nullable_data<TYPE_VARCHAR, DICT_ENCODING, 2>(*c, "0");
    test_nullable_data<TYPE_VARCHAR, DICT_ENCODING, 2>(*c, "1");

    test_nullable_data<TYPE_CHAR, DICT_ENCODING, 1>(*c, "0");
    test_nullable_data<TYPE_CHAR, DICT_ENCODING, 2>(*c, "0");
    test_nullable_data<TYPE_CHAR, DICT_ENCODING, 2>(*c, "1");
}

// Verifies that with enable_binary_plain_delta_offset on, a high-cardinality string column
// (which speculates plain rather than dictionary encoding) is written with the
// PLAIN_ENCODING_DELTA_OFFSET column encoding and reads back identically. With the config off
// it uses the regular PLAIN_ENCODING. Exercises StringColumnWriter::speculate_string_encoding,
// the EncodingInfo traits for the new encoding, and the read-side dispatch.
// NOLINTNEXTLINE
TEST_F(ColumnReaderWriterTest, test_string_delta_offset_encoding) {
    const bool saved = config::enable_binary_plain_delta_offset;
    DeferOp restore([&]() { config::enable_binary_plain_delta_offset = saved; });

    auto src = high_cardinality_strings(100);
    auto type_info = get_type_info(TYPE_VARCHAR);

    auto run = [&](bool delta, EncodingTypePB expect_encoding) {
        config::enable_binary_plain_delta_offset = delta;

        const std::string fname = TEST_DIR + "/" + generate_uuid_string() + ".data";
        auto segment = create_dummy_segment(fname);
        ColumnMetaPB meta;
        {
            ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(fname));
            ColumnWriterOptions writer_opts = make_writer_opts<TYPE_VARCHAR, PLAIN_ENCODING, 2>(&meta);
            TabletColumn column = make_tablet_column<TYPE_VARCHAR>();
            ASSIGN_OR_ABORT(auto writer, ColumnWriter::create(writer_opts, &column, wfile.get()));
            ASSERT_OK(writer->init());
            ASSERT_OK(writer->append(*src));
            flush_column_writer(writer.get());
            ASSERT_OK(wfile->close());
        }

        // The speculated plain encoding (delta or not) is recorded in the column meta.
        EXPECT_EQ(expect_encoding, meta.encoding());

        // Read back and verify the values round-trip through the recorded encoding.
        auto iter = create_and_init_iterator(meta, segment.get(), fname);
        ASSERT_OK(iter->seek_to_first());
        MutableColumnPtr dst = ChunkFactory::column_from_field_type(TYPE_VARCHAR, true);
        size_t rows_read = src->size();
        dst->reserve(rows_read);
        ASSERT_OK(iter->next_batch(&rows_read, dst.get()));
        ASSERT_EQ(src->size(), rows_read);
        for (size_t i = 0; i < rows_read; i++) {
            ASSERT_EQ(0, type_info->cmp(src->get(i), dst->get(i))) << " mismatch at row " << i;
        }
    };

    run(false, PLAIN_ENCODING);
    run(true, PLAIN_ENCODING_DELTA_OFFSET);
}

// NOLINTNEXTLINE
TEST_F(ColumnReaderWriterTest, test_default_value) {
    std::string v_int("1");
    int32_t result = 1;
    test_read_default_value<TYPE_TINYINT>(v_int, &result);
    test_read_default_value<TYPE_SMALLINT>(v_int, &result);
    test_read_default_value<TYPE_INT>(v_int, &result);

    std::string v_bigint("9223372036854775807");
    int64_t result_bigint = std::numeric_limits<int64_t>::max();
    test_read_default_value<TYPE_BIGINT>(v_bigint, &result_bigint);
    int128_t result_largeint = std::numeric_limits<int64_t>::max();
    test_read_default_value<TYPE_LARGEINT>(v_bigint, &result_largeint);

    std::string v_float("1.00");
    float result2 = 1.00;
    test_read_default_value<TYPE_FLOAT>(v_float, &result2);

    std::string v_double("1.00");
    double result3 = 1.00;
    test_read_default_value<TYPE_DOUBLE>(v_double, &result3);

    std::string v_varchar("varchar");
    test_read_default_value<TYPE_VARCHAR>(v_varchar, &v_varchar);

    std::string v_char("char");
    test_read_default_value<TYPE_CHAR>(v_char, &v_char);

    char* c = (char*)malloc(1);
    c[0] = 0;
    std::string v_object(c, 1);
    test_read_default_value<TYPE_HLL>(v_object, &v_object);
    test_read_default_value<TYPE_OBJECT>(v_object, &v_object);
    free(c);

    std::string v_date("2019-11-12");
    uint24_t result_date(1034092);
    test_read_default_value<TYPE_DATE_V1>(v_date, &result_date);

    std::string v_datetime("2019-11-12 12:01:08");
    int64_t result_datetime = 20191112120108;
    test_read_default_value<TYPE_DATETIME_V1>(v_datetime, &result_datetime);

    std::string v_decimal("102418.000000002");
    decimal12_t decimal(102418, 2);
    test_read_default_value<TYPE_DECIMAL>(v_decimal, &decimal);
}

// test array<int>, and nullable
TEST_F(ColumnReaderWriterTest, test_array_int) {
    test_int_array<2>();
    test_int_array<2>("1");
}

// Covers ArrayColumnIterator::fetch_values_by_rowid with an offsets-only access
// path (_access_values == false): only array sizes are materialized, element
// values are never read. This locks the semantics: returned offsets must match
// the written array lengths, and the elements column stays a const default
// column sized by the sum of the fetched array sizes.
TEST_F(ColumnReaderWriterTest, test_array_fetch_by_rowid_offsets_only) {
    TabletColumn array_column = create_array(0, true, sizeof(Collection));
    TabletColumn int_column = create_int_value(0, STORAGE_AGGREGATE_NONE, true);
    array_column.add_sub_column(int_column);

    // Enough rows that the element data spans multiple 64KB pages, so scattered
    // rowids land on different pages.
    const size_t kNumRows = 20000;

    auto src_offsets = UInt32Column::create();
    auto src_elements = NullableColumn::create(Int32Column::create(), NullColumn::create());
    auto src_column = ArrayColumn::create(src_elements, src_offsets);

    // Row i holds i % 5 elements, so array lengths vary and are predictable.
    uint32_t offset = 0;
    for (size_t i = 0; i < kNumRows; ++i) {
        size_t array_size = i % 5;
        for (size_t j = 0; j < array_size; ++j) {
            src_elements->append_datum(static_cast<int32_t>(i * 10 + j));
        }
        offset += array_size;
        src_offsets->append(offset);
    }

    ColumnMetaPB meta;
    const std::string fname = TEST_DIR + "/" + generate_uuid_string() + ".data";
    auto segment = create_dummy_segment(fname);

    // write data
    {
        ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(fname));

        ColumnWriterOptions writer_opts = make_writer_opts<TYPE_ARRAY, DEFAULT_ENCODING, 2>(&meta, false, false);

        // init integer sub column
        ColumnMetaPB* element_meta = writer_opts.meta->add_children_columns();
        element_meta->set_column_id(0);
        element_meta->set_unique_id(0);
        element_meta->set_type(int_column.type());
        element_meta->set_length(0);
        element_meta->set_encoding(DEFAULT_ENCODING);
        element_meta->set_compression(LZ4_FRAME);
        element_meta->set_is_nullable(false);

        ASSIGN_OR_ABORT(auto writer, ColumnWriter::create(writer_opts, &array_column, wfile.get()));
        ASSERT_OK(writer->init());
        ASSERT_OK(writer->append(*src_column));
        flush_column_writer(writer.get());
        ASSERT_OK(wfile->close());
    }

    // read back through an offsets-only access path (root with a single OFFSET
    // child), which makes ArrayColumnIterator::init set _access_values = false.
    {
        ASSIGN_OR_ABORT(auto child_path, ColumnAccessPath::create(TAccessPathType::type::OFFSET, "offsets", 1));
        ASSIGN_OR_ABORT(auto path, ColumnAccessPath::create(TAccessPathType::type::ROOT, "root", 0));
        path->children().emplace_back(std::move(child_path));

        ASSIGN_OR_ABORT(_reader, ColumnReader::create(&meta, segment.get(), nullptr));
        ASSIGN_OR_ABORT(auto iter, _reader->new_iterator(path.get()));
        ASSIGN_OR_ABORT(_read_file, _fs->new_random_access_file(fname));

        ColumnIteratorOptions iter_opts;
        iter_opts.stats = &_stats;
        iter_opts.read_file = _read_file.get();
        iter_opts.use_page_cache = true;
        ASSERT_OK(iter->init(iter_opts));

        // scattered rowids: first row, one every 997 rows, and the last row.
        std::vector<rowid_t> rowids;
        for (size_t i = 0; i < kNumRows; i += 997) {
            rowids.push_back(i);
        }
        rowids.push_back(kNumRows - 1);

        auto dst_offsets = UInt32Column::create();
        auto dst_elements = NullableColumn::create(Int32Column::create(), NullColumn::create());
        auto dst_column = ArrayColumn::create(std::move(dst_elements), std::move(dst_offsets));
        ASSERT_OK(iter->fetch_values_by_rowid(rowids.data(), rowids.size(), dst_column.get()));
        ASSERT_EQ(rowids.size(), dst_column->size());

        // each fetched row must report the same array length as written.
        size_t expected_element_rows = 0;
        for (size_t i = 0; i < rowids.size(); ++i) {
            size_t expected_size = rowids[i] % 5;
            ASSERT_EQ(expected_size, dst_column->get_element_size(i)) << " row " << i << " rowid " << rowids[i];
            expected_element_rows += expected_size;
        }

        // element values are not read: the elements column is a const default
        // column whose row count equals the sum of the fetched array sizes.
        ASSERT_TRUE(dst_column->elements_column()->is_constant());
        ASSERT_EQ(expected_element_rows, dst_column->elements_column()->size());
    }
}

namespace {

<<<<<<< HEAD
=======
// Writer options of a page format 2 array/map column without zone map; the caller adds the child metas.
ColumnWriterOptions make_nested_writer_opts(ColumnMetaPB* meta, LogicalType type, bool is_nullable) {
    ColumnWriterOptions writer_opts;
    writer_opts.page_format = 2;
    writer_opts.meta = meta;
    meta->set_column_id(0);
    meta->set_unique_id(0);
    meta->set_type(type);
    meta->set_length(0);
    meta->set_encoding(DEFAULT_ENCODING);
    meta->set_compression(LZ4_FRAME);
    meta->set_is_nullable(is_nullable);
    writer_opts.need_zone_map = false;
    return writer_opts;
}

>>>>>>> 5d9b39fa963... [Enhancement][RB-1554] Sum each array size page once when seeking array and map rows (#69495)
// Meta of a child column of an array/map, as the column writer expects it.
ColumnMetaPB* add_child_meta(ColumnMetaPB* parent, LogicalType type, bool nullable = false) {
    ColumnMetaPB* child = parent->add_children_columns();
    child->set_column_id(0);
    child->set_unique_id(0);
    child->set_type(type);
    child->set_length(0);
    child->set_encoding(DEFAULT_ENCODING);
    child->set_compression(LZ4_FRAME);
    child->set_is_nullable(nullable);
    return child;
}

<<<<<<< HEAD
=======
void write_nested_column(FileSystem* fs, const std::string& fname, const ColumnWriterOptions& writer_opts,
                         TabletColumn* column, const Column& src) {
    ASSIGN_OR_ABORT(auto wfile, fs->new_writable_file(fname));
    ASSIGN_OR_ABORT(auto writer, ColumnWriter::create(writer_opts, column, wfile.get()));
    ASSERT_OK(writer->init());
    ASSERT_OK(writer->append(src));
    ASSERT_OK(writer->finish());
    ASSERT_OK(writer->write_data());
    ASSERT_OK(writer->write_ordinal_index());
    ASSERT_OK(wfile->close());
}

// An initialized iterator over a written column, with the reader and file it reads through.
struct ColumnScan {
    std::unique_ptr<ColumnReader> reader;
    std::unique_ptr<RandomAccessFile> read_file;
    OlapReaderStatistics stats;
    std::unique_ptr<ColumnIterator> iter;
};

void open_column_scan(FileSystem* fs, const std::string& fname, ColumnMetaPB* meta, Segment* segment,
                      bool check_dict_encoding, ColumnScan* scan) {
    ASSIGN_OR_ABORT(scan->reader, ColumnReader::create(meta, segment, nullptr));
    ASSIGN_OR_ABORT(scan->iter, scan->reader->new_iterator());
    ASSIGN_OR_ABORT(scan->read_file, fs->new_random_access_file(fname));
    ColumnIteratorOptions iter_opts;
    iter_opts.stats = &scan->stats;
    iter_opts.read_file = scan->read_file.get();
    iter_opts.use_page_cache = true;
    iter_opts.check_dict_encoding = check_dict_encoding;
    ASSERT_OK(scan->iter->init(iter_opts));
}

>>>>>>> 5d9b39fa963... [Enhancement][RB-1554] Sum each array size page once when seeking array and map rows (#69495)
MutableColumnPtr new_int_elements() {
    return NullableColumn::create(Int32Column::create(), NullColumn::create());
}

<<<<<<< HEAD
} // namespace

// CACHE SELECT only collects the IO ranges of the column. A complex iterator hands each child iterator the child's
// own column, so a nested array does not check its on-disk null flag against the nullability of an outer column.
// IO coalescing collects the same ranges with no destination column at all.
static void check_io_ranges(ColumnIterator* iter, size_t num_rows,
                            const std::function<MutableColumnPtr()>& new_column) {
    std::vector<SparseRange<>> ranges;
    ranges.emplace_back(0, num_rows);
    SparseRange<> sparse;
    sparse.add(Range<>(10, 20));
    sparse.add(Range<>(num_rows / 2, num_rows / 2 + 5));
    sparse.add(Range<>(num_rows - 3, num_rows));
    ranges.push_back(sparse);
    for (const auto& range : ranges) {
        ASSERT_OK(iter->seek_to_ordinal(range.begin()));
        auto dst = new_column();
        ASSIGN_OR_ABORT(auto with_dst, iter->get_io_range_vec(range, dst.get()));
        ASSERT_FALSE(with_dst.empty());

        ASSERT_OK(iter->seek_to_ordinal(range.begin()));
        ASSIGN_OR_ABORT(auto without_dst, iter->get_io_range_vec(range, nullptr));
        ASSERT_EQ(with_dst, without_dst);
    }
}

// A NOT NULL array<array<int>>: the inner array is nullable, the outer one is not.
TEST_F(ColumnReaderWriterTest, test_nested_array_io_ranges) {
    const size_t kNumRows = 20000;
=======
// Reads `src` back from `iter` in sparse patterns -- by rowid, many short ranges, seeks in any order -- and checks
// every row against what was written. Each pattern seeks into the pages of the array/map size column many times.
void check_sparse_reads(ColumnIterator* iter, const Column& src, const std::function<MutableColumnPtr()>& new_column) {
    const auto num_rows = static_cast<rowid_t>(src.size());
    std::mt19937 rng(20261015);
    auto check_rows = [&](const Column& dst, const std::vector<rowid_t>& rowids) {
        ASSERT_EQ(rowids.size(), dst.size());
        for (size_t i = 0; i < rowids.size(); i++) {
            ASSERT_EQ(src.debug_item(rowids[i]), dst.debug_item(i)) << "row " << i << " rowid " << rowids[i];
        }
    };

    // By rowid, from every row to about one row per size page.
    for (double ratio : {1.0, 0.5, 0.05, 0.001, 0.0001}) {
        std::bernoulli_distribution keep(ratio);
        std::vector<rowid_t> rowids;
        for (rowid_t r = 0; r + 1 < num_rows; r++) {
            if (keep(rng)) {
                rowids.push_back(r);
            }
        }
        rowids.push_back(num_rows - 1);
        auto dst = new_column();
        ASSERT_OK(iter->fetch_values_by_rowid(rowids.data(), rowids.size(), dst.get()));
        ASSERT_NO_FATAL_FAILURE(check_rows(*dst, rowids)) << "ratio " << ratio;
    }

    // By rowid with repeated rowids: each copy gets its own elements.
    {
        std::vector<rowid_t> rowids;
        for (rowid_t r = 0; r < num_rows; r += 1 + rng() % 50) {
            rowids.insert(rowids.end(), 1 + rng() % 3, r);
        }
        auto dst = new_column();
        ASSERT_OK(iter->fetch_values_by_rowid(rowids.data(), rowids.size(), dst.get()));
        ASSERT_NO_FATAL_FAILURE(check_rows(*dst, rowids));
    }

    // Many short ranges.
    {
        SparseRange<> range;
        std::vector<rowid_t> rowids;
        for (rowid_t r = 1; r < num_rows;) {
            const rowid_t end = std::min<rowid_t>(num_rows, r + 1 + rng() % 3);
            range.add(Range<>(r, end));
            for (rowid_t x = r; x < end; x++) {
                rowids.push_back(x);
            }
            r = end + 1 + rng() % 4;
        }
        auto dst = new_column();
        ASSERT_OK(iter->seek_to_ordinal(range.begin()));
        ASSERT_OK(iter->next_batch(range, dst.get()));
        ASSERT_NO_FATAL_FAILURE(check_rows(*dst, rowids));
    }

    // Backward within a page: a far row first, then nearer ones, located from the sums the first seek kept.
    {
        auto dst = new_column();
        std::vector<rowid_t> rowids;
        for (rowid_t base = 0; base + 10000 < num_rows; base += 30000) {
            for (rowid_t r : {base + 9000, base + 5000, base + 100, base, base + 9000, base + 9500}) {
                ASSERT_OK(iter->seek_to_ordinal(r));
                size_t n = 1;
                ASSERT_OK(iter->next_batch(&n, dst.get()));
                ASSERT_EQ(1u, n);
                rowids.push_back(r);
            }
        }
        ASSERT_NO_FATAL_FAILURE(check_rows(*dst, rowids));
    }

    // Seeks in any order: back and forth within a page, across pages, and back to a page sought before.
    {
        auto dst = new_column();
        std::vector<rowid_t> rowids;
        rowid_t r = 0;
        for (int i = 0; i < 3000; i++) {
            r = (i % 10 == 0) ? rng() % num_rows : (r + num_rows - 300 + rng() % 600) % num_rows;
            ASSERT_OK(iter->seek_to_ordinal(r));
            const size_t want = std::min<size_t>(2, num_rows - r);
            size_t n = want;
            ASSERT_OK(iter->next_batch(&n, dst.get()));
            ASSERT_EQ(want, n);
            for (size_t k = 0; k < n; k++) {
                rowids.push_back(r + k);
            }
        }
        ASSERT_NO_FATAL_FAILURE(check_rows(*dst, rowids));
    }
}

} // namespace

// The array size column stores lengths, so locating a row in the middle of a size page sums the page up to it; the
// sums are kept for the page and extended as later seeks go further. Every sparse read must return the written
// arrays, nullable or not, with empty arrays, across many size pages.
TEST_F(ColumnReaderWriterTest, test_array_sparse_reads) {
    const size_t kNumRows = 100000; // about 7 pages of the array size column
    for (bool nullable : {false, true}) {
        auto fs = std::make_shared<MemoryFileSystem>();
        ASSERT_OK(fs->create_dir(TEST_DIR));
        TabletColumn array_column = create_array(0, nullable, sizeof(Collection));
        TabletColumn int_column = create_int_value(0, STORAGE_AGGREGATE_NONE, true);
        array_column.add_sub_column(int_column);

        auto elements = new_int_elements();
        auto offsets = UInt32Column::create();
        offsets->append(0);
        auto nulls = NullColumn::create();
        for (size_t i = 0; i < kNumRows; i++) {
            const bool is_null = nullable && i % 11 == 3;
            for (size_t j = 0; !is_null && j < i % 7; j++) {
                elements->append_datum(static_cast<int32_t>(i * 10 + j));
            }
            offsets->append(elements->size());
            nulls->append(is_null);
        }
        ColumnPtr array = ArrayColumn::create(std::move(elements), std::move(offsets));
        ColumnPtr src = nullable ? ColumnPtr(NullableColumn::create(array, std::move(nulls))) : array;

        ColumnMetaPB meta;
        const std::string fname = TEST_DIR + "/test_array_sparse_reads.data";
        auto segment = create_dummy_segment(fs, fname);
        ColumnWriterOptions writer_opts = make_nested_writer_opts(&meta, TYPE_ARRAY, nullable);
        add_child_meta(writer_opts.meta, TYPE_INT);
        ASSERT_NO_FATAL_FAILURE(write_nested_column(fs.get(), fname, writer_opts, &array_column, *src));

        ColumnScan scan;
        ASSERT_NO_FATAL_FAILURE(open_column_scan(fs.get(), fname, &meta, segment.get(), false, &scan));
        auto new_column = [&]() -> MutableColumnPtr {
            auto dst = ArrayColumn::create(new_int_elements(), UInt32Column::create());
            if (!nullable) {
                return dst;
            }
            return NullableColumn::create(std::move(dst), NullColumn::create());
        };
        ASSERT_NO_FATAL_FAILURE(check_sparse_reads(scan.iter.get(), *src, new_column)) << "nullable " << nullable;
    }
}

// Same for array<array<int>>: both levels have their own size column.
TEST_F(ColumnReaderWriterTest, test_nested_array_sparse_reads) {
    const size_t kNumRows = 60000;
    auto fs = std::make_shared<MemoryFileSystem>();
    ASSERT_OK(fs->create_dir(TEST_DIR));
>>>>>>> 5d9b39fa963... [Enhancement][RB-1554] Sum each array size page once when seeking array and map rows (#69495)
    TabletColumn outer_column = create_array(0, false, sizeof(Collection));
    TabletColumn inner_column = create_array(1, true, sizeof(Collection));
    inner_column.add_sub_column(create_int_value(2, STORAGE_AGGREGATE_NONE, true));
    outer_column.add_sub_column(inner_column);

    auto elements = new_int_elements();
    auto inner_offsets = UInt32Column::create();
    inner_offsets->append(0);
    auto outer_offsets = UInt32Column::create();
    outer_offsets->append(0);
    for (size_t i = 0; i < kNumRows; i++) {
<<<<<<< HEAD
        for (size_t k = 0; k < i % 3; k++) {
            elements->append_datum(static_cast<int32_t>(i));
=======
        for (size_t k = 0; k < i % 4; k++) {
            for (size_t j = 0; j < (i + k) % 3; j++) {
                elements->append_datum(static_cast<int32_t>(i * 100 + k * 10 + j));
            }
>>>>>>> 5d9b39fa963... [Enhancement][RB-1554] Sum each array size page once when seeking array and map rows (#69495)
            inner_offsets->append(elements->size());
        }
        outer_offsets->append(inner_offsets->size() - 1);
    }
<<<<<<< HEAD
=======
    // Array elements are nullable columns, an inner array included.
>>>>>>> 5d9b39fa963... [Enhancement][RB-1554] Sum each array size page once when seeking array and map rows (#69495)
    ColumnPtr inner = ArrayColumn::create(std::move(elements), std::move(inner_offsets));
    ColumnPtr nullable_inner = NullableColumn::create(inner, NullColumn::create(inner->size(), 0));
    ColumnPtr src = ArrayColumn::create(nullable_inner, std::move(outer_offsets));

    ColumnMetaPB meta;
<<<<<<< HEAD
    const std::string fname = TEST_DIR + "/" + generate_uuid_string() + ".data";
    auto segment = create_dummy_segment(fname);
    {
        ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(fname));
        ColumnWriterOptions writer_opts = make_writer_opts<TYPE_ARRAY, DEFAULT_ENCODING, 2>(&meta, false, false);
        add_child_meta(add_child_meta(writer_opts.meta, TYPE_ARRAY, true), TYPE_INT);
        ASSIGN_OR_ABORT(auto writer, ColumnWriter::create(writer_opts, &outer_column, wfile.get()));
        ASSERT_OK(writer->init());
        ASSERT_OK(writer->append(*src));
        flush_column_writer(writer.get());
        ASSERT_OK(wfile->close());
    }

    auto iter = create_and_init_iterator(meta, segment.get(), fname);
=======
    const std::string fname = TEST_DIR + "/test_nested_array_sparse_reads.data";
    auto segment = create_dummy_segment(fs, fname);
    ColumnWriterOptions writer_opts = make_nested_writer_opts(&meta, TYPE_ARRAY, false);
    add_child_meta(add_child_meta(writer_opts.meta, TYPE_ARRAY, true), TYPE_INT);
    ASSERT_NO_FATAL_FAILURE(write_nested_column(fs.get(), fname, writer_opts, &outer_column, *src));

    ColumnScan scan;
    ASSERT_NO_FATAL_FAILURE(open_column_scan(fs.get(), fname, &meta, segment.get(), false, &scan));
>>>>>>> 5d9b39fa963... [Enhancement][RB-1554] Sum each array size page once when seeking array and map rows (#69495)
    auto new_column = []() -> MutableColumnPtr {
        return ArrayColumn::create(
                NullableColumn::create(ArrayColumn::create(new_int_elements(), UInt32Column::create()),
                                       NullColumn::create()),
                UInt32Column::create());
    };
<<<<<<< HEAD
    ASSERT_NO_FATAL_FAILURE(check_io_ranges(iter.get(), kNumRows, new_column));
}

// A NOT NULL struct<f1 int, f2 array<int>> whose array field is nullable.
TEST_F(ColumnReaderWriterTest, test_struct_with_array_io_ranges) {
    const size_t kNumRows = 20000;
    TabletColumn struct_column = create_struct(0, false);
    struct_column.add_sub_column(create_int_value(1, STORAGE_AGGREGATE_NONE, false));
    TabletColumn array_column = create_array(2, true, sizeof(Collection));
    array_column.add_sub_column(create_int_value(3, STORAGE_AGGREGATE_NONE, true));
    struct_column.add_sub_column(array_column);

    auto f1 = Int32Column::create();
    auto elements = new_int_elements();
    auto offsets = UInt32Column::create();
    offsets->append(0);
    for (size_t i = 0; i < kNumRows; i++) {
        f1->append(static_cast<int32_t>(i));
        for (size_t j = 0; j < i % 4; j++) {
            elements->append_datum(static_cast<int32_t>(i * 10 + j));
        }
        offsets->append(elements->size());
    }
    MutableColumns fields;
    fields.emplace_back(std::move(f1));
    fields.emplace_back(NullableColumn::create(ArrayColumn::create(std::move(elements), std::move(offsets)),
                                               NullColumn::create(kNumRows, 0)));
    ColumnPtr src = StructColumn::create(std::move(fields), std::vector<std::string>{"f1", "f2"});

    ColumnMetaPB meta;
    const std::string fname = TEST_DIR + "/" + generate_uuid_string() + ".data";
    auto segment = create_dummy_segment(fname);
    {
        ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(fname));
        ColumnWriterOptions writer_opts = make_writer_opts<TYPE_STRUCT, DEFAULT_ENCODING, 2>(&meta, false, false);
        add_child_meta(writer_opts.meta, TYPE_INT, false);
        add_child_meta(add_child_meta(writer_opts.meta, TYPE_ARRAY, true), TYPE_INT);
        ASSIGN_OR_ABORT(auto writer, ColumnWriter::create(writer_opts, &struct_column, wfile.get()));
        ASSERT_OK(writer->init());
        ASSERT_OK(writer->append(*src));
        flush_column_writer(writer.get());
        ASSERT_OK(wfile->close());
    }

    auto iter = create_and_init_iterator(meta, segment.get(), fname);
    auto new_column = []() -> MutableColumnPtr {
        MutableColumns fields;
        fields.emplace_back(Int32Column::create());
        fields.emplace_back(NullableColumn::create(ArrayColumn::create(new_int_elements(), UInt32Column::create()),
                                                   NullColumn::create()));
        return StructColumn::create(std::move(fields), std::vector<std::string>{"f1", "f2"});
    };
    ASSERT_NO_FATAL_FAILURE(check_io_ranges(iter.get(), kNumRows, new_column));
}

// A NOT NULL map<int, int>. Collecting its IO ranges without a destination column builds a scratch map column,
// whose keys and values must be nullable like any map column's.
TEST_F(ColumnReaderWriterTest, test_map_io_ranges) {
    const size_t kNumRows = 20000;
=======
    ASSERT_NO_FATAL_FAILURE(check_sparse_reads(scan.iter.get(), *src, new_column));
}

// Same for map<int, int>, whose offsets column is read the same way.
TEST_F(ColumnReaderWriterTest, test_map_sparse_reads) {
    const size_t kNumRows = 100000;
    auto fs = std::make_shared<MemoryFileSystem>();
    ASSERT_OK(fs->create_dir(TEST_DIR));
>>>>>>> 5d9b39fa963... [Enhancement][RB-1554] Sum each array size page once when seeking array and map rows (#69495)
    TabletColumn map_column = create_map(0, false);
    map_column.add_sub_column(create_int_value(1, STORAGE_AGGREGATE_NONE, true));
    map_column.add_sub_column(create_int_value(2, STORAGE_AGGREGATE_NONE, true));

    auto keys = new_int_elements();
    auto values = new_int_elements();
    auto offsets = UInt32Column::create();
    offsets->append(0);
    for (size_t i = 0; i < kNumRows; i++) {
<<<<<<< HEAD
        for (size_t k = 0; k < i % 3; k++) {
            keys->append_datum(static_cast<int32_t>(k));
            values->append_datum(static_cast<int32_t>(i));
=======
        for (size_t j = 0; j < i % 5; j++) {
            keys->append_datum(static_cast<int32_t>(j));
            values->append_datum(static_cast<int32_t>(i * 10 + j));
>>>>>>> 5d9b39fa963... [Enhancement][RB-1554] Sum each array size page once when seeking array and map rows (#69495)
        }
        offsets->append(keys->size());
    }
    ColumnPtr src = MapColumn::create(std::move(keys), std::move(values), std::move(offsets));

    ColumnMetaPB meta;
<<<<<<< HEAD
    const std::string fname = TEST_DIR + "/" + generate_uuid_string() + ".data";
    auto segment = create_dummy_segment(fname);
    {
        ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(fname));
        ColumnWriterOptions writer_opts = make_writer_opts<TYPE_MAP, DEFAULT_ENCODING, 2>(&meta, false, false);
        add_child_meta(writer_opts.meta, TYPE_INT, true);
        add_child_meta(writer_opts.meta, TYPE_INT, true);
        ASSIGN_OR_ABORT(auto writer, ColumnWriter::create(writer_opts, &map_column, wfile.get()));
        ASSERT_OK(writer->init());
        ASSERT_OK(writer->append(*src));
        flush_column_writer(writer.get());
        ASSERT_OK(wfile->close());
    }

    auto iter = create_and_init_iterator(meta, segment.get(), fname);
    auto new_column = []() -> MutableColumnPtr {
        return MapColumn::create(new_int_elements(), new_int_elements(), UInt32Column::create());
    };
    ASSERT_NO_FATAL_FAILURE(check_io_ranges(iter.get(), kNumRows, new_column));
}

// A NOT NULL map<int, array<int>> whose values are nullable arrays.
TEST_F(ColumnReaderWriterTest, test_map_with_array_value_io_ranges) {
    const size_t kNumRows = 20000;
    TabletColumn map_column = create_map(0, false);
    map_column.add_sub_column(create_int_value(1, STORAGE_AGGREGATE_NONE, true));
    TabletColumn value_column = create_array(2, true, sizeof(Collection));
    value_column.add_sub_column(create_int_value(3, STORAGE_AGGREGATE_NONE, true));
    map_column.add_sub_column(value_column);

    auto keys = new_int_elements();
    auto elements = new_int_elements();
    auto value_offsets = UInt32Column::create();
    value_offsets->append(0);
    auto offsets = UInt32Column::create();
    offsets->append(0);
    for (size_t i = 0; i < kNumRows; i++) {
        for (size_t k = 0; k < i % 3; k++) {
            keys->append_datum(static_cast<int32_t>(k));
            elements->append_datum(static_cast<int32_t>(i));
            value_offsets->append(elements->size());
        }
        offsets->append(keys->size());
    }
    ColumnPtr values = ArrayColumn::create(std::move(elements), std::move(value_offsets));
    ColumnPtr nullable_values = NullableColumn::create(values, NullColumn::create(values->size(), 0));
    ColumnPtr src = MapColumn::create(std::move(keys), nullable_values, std::move(offsets));

    ColumnMetaPB meta;
    const std::string fname = TEST_DIR + "/" + generate_uuid_string() + ".data";
    auto segment = create_dummy_segment(fname);
    {
        ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(fname));
        ColumnWriterOptions writer_opts = make_writer_opts<TYPE_MAP, DEFAULT_ENCODING, 2>(&meta, false, false);
        add_child_meta(writer_opts.meta, TYPE_INT, true);
        add_child_meta(add_child_meta(writer_opts.meta, TYPE_ARRAY, true), TYPE_INT);
        ASSIGN_OR_ABORT(auto writer, ColumnWriter::create(writer_opts, &map_column, wfile.get()));
        ASSERT_OK(writer->init());
        ASSERT_OK(writer->append(*src));
        flush_column_writer(writer.get());
        ASSERT_OK(wfile->close());
    }

    auto iter = create_and_init_iterator(meta, segment.get(), fname);
    auto new_column = []() -> MutableColumnPtr {
        return MapColumn::create(new_int_elements(),
                                 NullableColumn::create(ArrayColumn::create(new_int_elements(), UInt32Column::create()),
                                                        NullColumn::create()),
                                 UInt32Column::create());
    };
    ASSERT_NO_FATAL_FAILURE(check_io_ranges(iter.get(), kNumRows, new_column));
}

// Covers ParsedPageV2::read_by_rowids on a nullable v2 VARCHAR column: scattered, repeated
// rowids spanning several pages, NULL rows mixed in, and a destination column that already
// holds rows, so the null flags must be appended after the existing ones.
// NOLINTNEXTLINE
TEST_F(ColumnReaderWriterTest, test_nullable_varchar_fetch_by_rowid) {
    const size_t kNumRows = 20000;
    std::vector<std::string> values(kNumRows);
    auto src = ChunkFactory::column_from_field_type(TYPE_VARCHAR, true);
    for (size_t i = 0; i < kNumRows; ++i) {
        if (i % 3 == 0) {
            src->append_nulls(1);
        } else {
            values[i] = strings::Substitute("value_$0", i);
            src->append_datum(Datum(Slice(values[i])));
        }
    }

    ColumnMetaPB meta;
    const std::string fname = TEST_DIR + "/" + generate_uuid_string() + ".data";
    {
        ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(fname));
        ColumnWriterOptions writer_opts = make_writer_opts<TYPE_VARCHAR, PLAIN_ENCODING, 2>(&meta);
        TabletColumn column = create_varchar_key(1, true, 128);
        ASSIGN_OR_ABORT(auto writer, ColumnWriter::create(writer_opts, &column, wfile.get()));
        ASSERT_OK(writer->init());
        ASSERT_OK(writer->append(*src));
        flush_column_writer(writer.get());
        ASSERT_OK(wfile->close());
    }

    auto segment = create_dummy_segment(fname);
    auto iter = create_and_init_iterator(meta, segment.get(), fname);

    // Sorted rowids with duplicates: every 7th row, even ones repeated, plus the last row.
    std::vector<rowid_t> rowids;
    for (size_t i = 0; i < kNumRows; i += 7) {
        rowids.push_back(i);
        if (i % 2 == 0) {
            rowids.push_back(i);
        }
    }
    rowids.push_back(kNumRows - 1);

    auto dst = ChunkFactory::column_from_field_type(TYPE_VARCHAR, true);
    const std::string existing = "existing";
    dst->append_nulls(1);
    dst->append_datum(Datum(Slice(existing)));
    const size_t kExisting = dst->size();

    ASSERT_OK(iter->fetch_values_by_rowid(rowids.data(), rowids.size(), dst.get()));
    ASSERT_EQ(kExisting + rowids.size(), dst->size());

    auto* nullable_dst = down_cast<NullableColumn*>(dst.get());
    ASSERT_EQ(dst->size(), nullable_dst->null_column_data().size());
    ASSERT_TRUE(nullable_dst->has_null());
    EXPECT_TRUE(dst->is_null(0));
    EXPECT_FALSE(dst->is_null(1));
    EXPECT_EQ(Slice(existing), dst->get(1).get_slice());

    for (size_t i = 0; i < rowids.size(); ++i) {
        const rowid_t rowid = rowids[i];
        const size_t pos = kExisting + i;
        if (rowid % 3 == 0) {
            ASSERT_TRUE(dst->is_null(pos)) << " pos " << pos << " rowid " << rowid;
        } else {
            ASSERT_FALSE(dst->is_null(pos)) << " pos " << pos << " rowid " << rowid;
            ASSERT_EQ(Slice(values[rowid]), dst->get(pos).get_slice()) << " pos " << pos << " rowid " << rowid;
=======
    const std::string fname = TEST_DIR + "/test_map_sparse_reads.data";
    auto segment = create_dummy_segment(fs, fname);
    ColumnWriterOptions writer_opts = make_nested_writer_opts(&meta, TYPE_MAP, false);
    add_child_meta(writer_opts.meta, TYPE_INT);
    add_child_meta(writer_opts.meta, TYPE_INT);
    ASSERT_NO_FATAL_FAILURE(write_nested_column(fs.get(), fname, writer_opts, &map_column, *src));

    ColumnScan scan;
    ASSERT_NO_FATAL_FAILURE(open_column_scan(fs.get(), fname, &meta, segment.get(), false, &scan));
    auto new_column = []() -> MutableColumnPtr {
        return MapColumn::create(new_int_elements(), new_int_elements(), UInt32Column::create());
    };
    ASSERT_NO_FATAL_FAILURE(check_sparse_reads(scan.iter.get(), *src, new_column));
}

// array<varchar> of a few distinct words is dict encoded: its values and its dict codes are read by rowid, each row's
// elements located through the size page.
TEST_F(ColumnReaderWriterTest, test_array_varchar_dict_codes_sparse_reads) {
    const size_t kNumRows = 100000;
    auto fs = std::make_shared<MemoryFileSystem>();
    ASSERT_OK(fs->create_dir(TEST_DIR));
    TabletColumn array_column = create_array(0, false, sizeof(Collection));
    array_column.add_sub_column(create_varchar_key(1, true, 32));

    auto elements = NullableColumn::create(BinaryColumn::create(), NullColumn::create());
    auto offsets = UInt32Column::create();
    offsets->append(0);
    for (size_t i = 0; i < kNumRows; i++) {
        for (size_t j = 0; j < i % 6; j++) {
            const std::string word = "w" + std::to_string((i + j) % 50);
            elements->append_datum(Slice(word));
        }
        offsets->append(elements->size());
    }
    ColumnPtr src = ArrayColumn::create(std::move(elements), std::move(offsets));

    ColumnMetaPB meta;
    const std::string fname = TEST_DIR + "/test_array_varchar_dict_codes_sparse_reads.data";
    auto segment = create_dummy_segment(fs, fname);
    ColumnWriterOptions writer_opts = make_nested_writer_opts(&meta, TYPE_ARRAY, false);
    ColumnMetaPB* element_meta = add_child_meta(writer_opts.meta, TYPE_VARCHAR, true);
    element_meta->set_length(32);
    element_meta->set_encoding(DICT_ENCODING);
    ASSERT_NO_FATAL_FAILURE(write_nested_column(fs.get(), fname, writer_opts, &array_column, *src));

    // check_dict_encoding is what makes the array iterator expose its elements' dict codes.
    ColumnScan scan;
    ASSERT_NO_FATAL_FAILURE(open_column_scan(fs.get(), fname, &meta, segment.get(), true, &scan));
    ColumnIterator* iter = scan.iter.get();
    ASSERT_TRUE(iter->all_page_dict_encoded());
    auto new_column = []() -> MutableColumnPtr {
        return ArrayColumn::create(NullableColumn::create(BinaryColumn::create(), NullColumn::create()),
                                   UInt32Column::create());
    };
    ASSERT_NO_FATAL_FAILURE(check_sparse_reads(iter, *src, new_column));

    // The words of row `row` of an array column whose elements are the strings `words`.
    auto row_words = [](const ArrayColumn& array, const BinaryColumn& words, size_t row) {
        const auto& offs = array.offsets().immutable_data();
        std::string out;
        for (uint32_t k = offs[row]; k < offs[row + 1]; k++) {
            out += words.get_slice(k).to_string() + ",";
        }
        return out;
    };
    const auto& src_array = down_cast<const ArrayColumn&>(*src);
    const auto& src_words =
            down_cast<const BinaryColumn&>(*down_cast<const NullableColumn&>(src_array.elements()).data_column());
    std::mt19937 rng(7);
    // The last case repeats every rowid: each copy gets its own codes.
    for (auto [ratio, copies] : {std::pair{0.5, 1}, std::pair{0.01, 1}, std::pair{0.01, 2}}) {
        std::bernoulli_distribution keep(ratio);
        std::vector<rowid_t> rowids;
        for (rowid_t r = 0; r < kNumRows; r++) {
            if (keep(rng)) {
                rowids.insert(rowids.end(), copies, r);
            }
        }
        auto codes = ArrayColumn::create(new_int_elements(), UInt32Column::create());
        ASSERT_OK(iter->fetch_dict_codes_by_rowid(rowids.data(), rowids.size(), codes.get()));
        ASSERT_EQ(rowids.size(), codes->size());
        const ArrayColumn& codes_array = *codes;
        const auto& code_data =
                down_cast<const Int32Column&>(*down_cast<const NullableColumn&>(codes_array.elements()).data_column())
                        .immutable_data();
        auto words = BinaryColumn::create();
        ASSERT_OK(iter->decode_dict_codes(code_data.data(), code_data.size(), words.get()));
        for (size_t i = 0; i < rowids.size(); i++) {
            ASSERT_EQ(row_words(src_array, src_words, rowids[i]), row_words(codes_array, *words, i))
                    << "ratio " << ratio << " copies " << copies << " rowid " << rowids[i];
>>>>>>> 5d9b39fa963... [Enhancement][RB-1554] Sum each array size page once when seeking array and map rows (#69495)
        }
    }
}

TEST_F(ColumnReaderWriterTest, test_scalar_column_total_mem_footprint) {
    auto col = ChunkFactory::column_from_field_type(TYPE_INT, true);
    size_t count = 1024;
    col->reserve(count);
    for (int32_t i = 0; i < count; ++i) {
        (void)col->append_numbers(&i, sizeof(int32_t));
    }
    for (size_t i = 0; i < count; i += 2) {
        (void)col->set_null(i);
    }

    ColumnMetaPB meta;
    const std::string fname = strings::Substitute("$0/test_scalar_column_total_mem_footprint.data", TEST_DIR);
    auto segment = create_dummy_segment(fname);

    // write data
    {
        ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(fname));

        ColumnWriterOptions writer_opts = make_writer_opts<TYPE_INT, BIT_SHUFFLE, 2>(&meta);

        TabletColumn column(STORAGE_AGGREGATE_NONE, TYPE_INT);
        ASSIGN_OR_ABORT(auto writer, ColumnWriter::create(writer_opts, &column, wfile.get()));
        ASSERT_OK(writer->init());
        ASSERT_OK(writer->append(*col));
        flush_column_writer(writer.get());
        ASSERT_OK(wfile->close());
    }

    // read and check
    {
        // read and check
        auto res = ColumnReader::create(&meta, segment.get(), nullptr);
        ASSERT_TRUE(res.ok());
        auto reader = std::move(res).value();
        ASSERT_EQ(1024, meta.num_rows());
        ASSERT_EQ(1024 * 4 + 1024, reader->total_mem_footprint());
    }
}

namespace {

// What the value slots of NULL rows hold in a test column.
enum class NullSlotBytes { kRandom, kZero, kLastNonNull };

// Builds |num_appends| appends of |rows_per_append| rows of a nullable TYPE column: row r holds value_of(r) and is
// NULL when is_null(r). The value slot of a NULL row holds random bytes, zeros, or the value of the last non-NULL row
// before it across the appends (zeros before the first one), like a column buffer reused from an earlier chunk.
template <LogicalType TYPE, typename ValueOf, typename IsNull>
std::vector<MutableColumnPtr> make_nullable_appends(size_t num_appends, size_t rows_per_append, ValueOf value_of,
                                                    IsNull is_null, NullSlotBytes slots, uint64_t seed) {
    using CppType = RunTimeCppType<TYPE>;
    constexpr size_t kWidth = sizeof(CppType);
    std::mt19937_64 rng(seed);
    std::array<uint8_t, kWidth> last{};
    std::vector<MutableColumnPtr> appends;
    for (size_t a = 0; a < num_appends; a++) {
        auto col = ChunkFactory::column_from_field_type(TYPE, true);
        col->reserve(rows_per_append);
        for (size_t i = 0; i < rows_per_append; i++) {
            const CppType value = value_of(a * rows_per_append + i);
            CHECK_EQ(1, col->append_numbers(&value, kWidth));
        }
        auto* nullable = down_cast<NullableColumn*>(col.get());
        uint8_t* raw = down_cast<RunTimeColumnType<TYPE>*>(nullable->data_column_raw_ptr())->mutable_raw_data();
        for (size_t i = 0; i < rows_per_append; i++) {
            uint8_t* slot = raw + i * kWidth;
            if (!is_null(a * rows_per_append + i)) {
                memcpy(last.data(), slot, kWidth);
                continue;
            }
            CHECK(col->set_null(i));
            switch (slots) {
            case NullSlotBytes::kRandom:
                for (size_t b = 0; b < kWidth; b++) {
                    slot[b] = static_cast<uint8_t>(rng());
                }
                break;
            case NullSlotBytes::kZero:
                memset(slot, 0, kWidth);
                break;
            case NullSlotBytes::kLastNonNull:
                memcpy(slot, last.data(), kWidth);
                break;
            }
        }
        appends.emplace_back(std::move(col));
    }
    return appends;
}

// Writes |appends| as one column of v2 BIT_SHUFFLE pages, with ColumnWriterOptions::zero_null_slots set to |zero|, and
// returns the bytes of the file.
template <LogicalType TYPE>
std::string write_nullable_appends(MemoryFileSystem* fs, const std::string& fname,
                                   const std::vector<MutableColumnPtr>& appends, bool zero,
                                   CompressionTypePB compression, ColumnMetaPB* meta) {
    ASSIGN_OR_ABORT(auto wfile, fs->new_writable_file(fname));
    ColumnWriterOptions writer_opts;
    writer_opts.page_format = 2;
    writer_opts.meta = meta;
    meta->set_column_id(0);
    meta->set_unique_id(0);
    meta->set_type(TYPE);
    meta->set_length(0);
    meta->set_encoding(BIT_SHUFFLE);
    meta->set_compression(compression);
    meta->set_is_nullable(true);
    writer_opts.need_zone_map = true;
    writer_opts.zero_null_slots = zero;
    TabletColumn column(STORAGE_AGGREGATE_NONE, TYPE);
    ASSIGN_OR_ABORT(auto writer, ColumnWriter::create(writer_opts, &column, wfile.get()));
    CHECK(writer->init().ok());
    for (const auto& col : appends) {
        CHECK(writer->append(*col).ok());
    }
    CHECK(writer->finish().ok());
    CHECK(writer->write_data().ok());
    CHECK(writer->write_ordinal_index().ok());
    CHECK(writer->write_zone_map().ok());
    CHECK(wfile->close().ok());
    ASSIGN_OR_ABORT(auto rfile, fs->new_random_access_file(fname));
    ASSIGN_OR_ABORT(auto bytes, rfile->read_all());
    return bytes;
}

} // namespace

// A v2 page encodes the value slot of every row, NULL or not, and NullableColumn::append_nulls() leaves those slots
// uninitialized. With zero_null_slots the page must not depend on what the slots held: it is the page of the same
// rows with zeros there. Without it, high-entropy bytes there make the bitshuffle + LZ4 page much larger.
TEST_F(ColumnReaderWriterTest, test_nullable_page_ignores_null_slot_bytes) {
    // 8,192 BIGINT rows, every other one NULL: one 64 KB page.
    auto value_of = [](size_t row) { return static_cast<int64_t>(row % 1000); };
    auto is_null = [](size_t row) { return row % 2 == 0; };
    auto write = [&](NullSlotBytes slots, bool zero, CompressionTypePB compression, const std::string& name) {
        ColumnMetaPB meta;
        return write_nullable_appends<TYPE_BIGINT>(
                _fs.get(), strings::Substitute("$0/$1.data", TEST_DIR, name),
                make_nullable_appends<TYPE_BIGINT>(1, 8192, value_of, is_null, slots, 42), zero, compression, &meta);
    };

    // Byte equality is checked on uncompressed pages: the LZ4 frame codec reuses a pooled context, and the first
    // frame of a process (a fresh hash table) can come out a byte different from a later one of the same page.
    const std::string kept_zero = write(NullSlotBytes::kZero, false, NO_COMPRESSION, "kept_zero");
    const std::string zeroed_random = write(NullSlotBytes::kRandom, true, NO_COMPRESSION, "zeroed_random");
    ASSERT_TRUE(zeroed_random == kept_zero) << zeroed_random.size() << " bytes vs " << kept_zero.size();
    const std::string zeroed_last = write(NullSlotBytes::kLastNonNull, true, NO_COMPRESSION, "zeroed_last");
    ASSERT_TRUE(zeroed_last == kept_zero) << zeroed_last.size() << " bytes vs " << kept_zero.size();
    const std::string zeroed_zero = write(NullSlotBytes::kZero, true, NO_COMPRESSION, "zeroed_zero");
    ASSERT_TRUE(zeroed_zero == kept_zero) << zeroed_zero.size() << " bytes vs " << kept_zero.size();

    // Without zeroing, high-entropy bytes in the NULL slots make the bitshuffle + LZ4 page much larger.
    const uint64_t kept_random_lz4 = write(NullSlotBytes::kRandom, false, LZ4_FRAME, "kept_random_lz4").size();
    const uint64_t kept_zero_lz4 = write(NullSlotBytes::kZero, false, LZ4_FRAME, "kept_zero_lz4").size();
    ASSERT_GT(kept_random_lz4, 2 * kept_zero_lz4);
}

// The values go to the page builder a block at a time, and a page can take only part of a block or of an append. The
// zeroing must still cover every NULL row of every page, and the rows read back must equal the rows appended.
TEST_F(ColumnReaderWriterTest, test_nullable_page_zeroing_across_pages) {
    // A 64 KB page holds 8,192 BIGINT values and a block 512. Appends of 5,000 rows end a page in the middle of one;
    // appends of 4,096 rows fill a page exactly, so the next append finds it full; an append of 20,000 rows spans
    // more than two pages. The first ten rows are NULL.
    const std::vector<std::pair<size_t, size_t>> shapes = {{3, 5000}, {4, 4096}, {2, 20000}};
    auto value_of = [](size_t row) { return static_cast<int64_t>(1000000000000LL + row); };
    auto is_null = [](size_t row) { return row < 10 || row % 3 == 0; };
    for (const auto& [num_appends, rows_per_append] : shapes) {
        SCOPED_TRACE(strings::Substitute("$0 appends of $1 rows", num_appends, rows_per_append));
        const auto random_appends = make_nullable_appends<TYPE_BIGINT>(num_appends, rows_per_append, value_of, is_null,
                                                                       NullSlotBytes::kRandom, 7);
        const std::string fname = strings::Substitute("$0/across_pages_$1.data", TEST_DIR, rows_per_append);
        ColumnMetaPB meta;
        const std::string zeroed =
                write_nullable_appends<TYPE_BIGINT>(_fs.get(), fname, random_appends, true, NO_COMPRESSION, &meta);
        ColumnMetaPB zero_meta;
        const std::string kept_zero = write_nullable_appends<TYPE_BIGINT>(
                _fs.get(), fname + ".zero",
                make_nullable_appends<TYPE_BIGINT>(num_appends, rows_per_append, value_of, is_null,
                                                   NullSlotBytes::kZero, 7),
                false, NO_COMPRESSION, &zero_meta);
        ASSERT_TRUE(zeroed == kept_zero) << zeroed.size() << " bytes vs " << kept_zero.size();

        auto segment = create_dummy_segment(fname);
        auto iter = create_and_init_iterator(meta, segment.get(), fname);
        ASSERT_OK(iter->seek_to_first());
        auto dst = ChunkFactory::column_from_field_type(TYPE_BIGINT, true);
        size_t rows_read = num_appends * rows_per_append;
        dst->reserve(rows_read);
        ASSERT_OK(iter->next_batch(&rows_read, dst.get()));
        ASSERT_EQ(num_appends * rows_per_append, rows_read);
        ASSERT_GE(_reader->num_data_pages(), 2);
        TypeInfoPtr type_info = get_type_info(TYPE_BIGINT);
        for (size_t r = 0; r < rows_read; r++) {
            const Column& src = *random_appends[r / rows_per_append];
            ASSERT_EQ(0, type_info->cmp(src.get(r % rows_per_append), dst->get(r))) << "row " << r;
        }
    }
}

// The check and the copy have a loop for each value width. Each width below must come out as the same rows with zeros
// in the NULL slots, across blocks and pages, and read back unchanged.
TEST_F(ColumnReaderWriterTest, test_nullable_page_zeroing_widths) {
    auto is_null = [](size_t row) { return row < 5 || row % 3 == 0; };
    auto check = [&](auto type_tag, auto value_of) {
        constexpr LogicalType TYPE = decltype(type_tag)::value;
        SCOPED_TRACE(logical_type_to_string(TYPE));
        const size_t num_appends = 3;
        const size_t rows_per_append = 1500;
        const auto random_appends = make_nullable_appends<TYPE>(num_appends, rows_per_append, value_of, is_null,
                                                                NullSlotBytes::kRandom, 11);
        const std::string fname = strings::Substitute("$0/widths_$1.data", TEST_DIR, logical_type_to_string(TYPE));
        ColumnMetaPB meta;
        const std::string zeroed =
                write_nullable_appends<TYPE>(_fs.get(), fname, random_appends, true, NO_COMPRESSION, &meta);
        ColumnMetaPB zero_meta;
        const std::string kept_zero = write_nullable_appends<TYPE>(
                _fs.get(), fname + ".zero",
                make_nullable_appends<TYPE>(num_appends, rows_per_append, value_of, is_null, NullSlotBytes::kZero, 11),
                false, NO_COMPRESSION, &zero_meta);
        ASSERT_TRUE(zeroed == kept_zero) << zeroed.size() << " bytes vs " << kept_zero.size();

        auto segment = create_dummy_segment(fname);
        auto iter = create_and_init_iterator(meta, segment.get(), fname);
        ASSERT_OK(iter->seek_to_first());
        auto dst = ChunkFactory::column_from_field_type(TYPE, true);
        size_t rows_read = num_appends * rows_per_append;
        dst->reserve(rows_read);
        ASSERT_OK(iter->next_batch(&rows_read, dst.get()));
        ASSERT_EQ(num_appends * rows_per_append, rows_read);
        TypeInfoPtr type_info = get_type_info(TYPE);
        for (size_t r = 0; r < rows_read; r++) {
            const Column& src = *random_appends[r / rows_per_append];
            ASSERT_EQ(0, type_info->cmp(src.get(r % rows_per_append), dst->get(r))) << "row " << r;
        }
    };
    using LargeInt = RunTimeCppType<TYPE_LARGEINT>;
    check(std::integral_constant<LogicalType, TYPE_TINYINT>(),
          [](size_t row) { return static_cast<int8_t>(row % 100); });
    check(std::integral_constant<LogicalType, TYPE_SMALLINT>(), [](size_t row) { return static_cast<int16_t>(row); });
    check(std::integral_constant<LogicalType, TYPE_INT>(), [](size_t row) { return static_cast<int32_t>(row * 7); });
    check(std::integral_constant<LogicalType, TYPE_BIGINT>(),
          [](size_t row) { return static_cast<int64_t>(1000000000000LL + row); });
    check(std::integral_constant<LogicalType, TYPE_DOUBLE>(), [](size_t row) { return 1000.5 + row; });
    check(std::integral_constant<LogicalType, TYPE_DATETIME>(), [](size_t row) {
        return TimestampValue::create(2026, 11, 23, 10, 20, 1).add<TimeUnit::SECOND>(static_cast<int>(row));
    });
    check(std::integral_constant<LogicalType, TYPE_LARGEINT>(),
          [](size_t row) { return (LargeInt(1) << 100) + static_cast<LargeInt>(row); });
}

// The block check and copy, called directly for every width that has its own loop and for one that takes the generic
// loop (5 bytes), so the widths of the legacy and 256-bit types are covered without building such columns.
TEST_F(ColumnReaderWriterTest, test_zero_null_slots_of_block_widths) {
    std::mt19937_64 rng(5);
    for (size_t width : std::vector<size_t>{1, 2, 3, 4, 5, 8, 12, 16, 32}) {
        SCOPED_TRACE(width);
        const size_t count = 37;
        std::vector<uint8_t> src(count * width);
        std::vector<uint8_t> flags(count);
        for (size_t i = 0; i < count; i++) {
            flags[i] = i % 3 == 0 ? 1 : 0;
            for (size_t b = 0; b < width; b++) {
                src[i * width + b] = static_cast<uint8_t>(rng() | 1);
            }
        }
        std::vector<uint8_t> dst(count * width, 0xAB);
        ASSERT_TRUE(ScalarColumnWriter::zero_null_slots_of_block(src.data(), flags.data(), count, width, dst.data()));
        for (size_t i = 0; i < count * width; i++) {
            ASSERT_EQ(flags[i / width] != 0 ? 0 : src[i], dst[i]) << "byte " << i;
        }

        // NULL slots that already hold zero: nothing to copy, and |dst| keeps what it held.
        for (size_t i = 0; i < count; i += 3) {
            memset(src.data() + i * width, 0, width);
        }
        std::vector<uint8_t> untouched(count * width, 0xCD);
        ASSERT_FALSE(
                ScalarColumnWriter::zero_null_slots_of_block(src.data(), flags.data(), count, width, untouched.data()));
        ASSERT_TRUE(std::all_of(untouched.begin(), untouched.end(), [](uint8_t b) { return b == 0xCD; }));
    }

    ColumnWriterOptions opts;
    opts.meta = nullptr; // The constructor leaves it unset, and to_string() prints it when it is set.
    opts.zero_null_slots = true;
    ASSERT_NE(std::string::npos, opts.to_string().find("zero_null_slots=1"));
}

// The flat JSON flattener fills a sub-column with NullableColumn::append_nulls() for the rows that lack its key, which
// leaves their value slots as whatever the column's memory held. Built that way, row by row, and with bytes in those
// slots, the column must still come out as the same rows with zeros in the NULL slots.
TEST_F(ColumnReaderWriterTest, test_nullable_page_zeroing_append_nulls) {
    const size_t rows = 8192;
    auto value_of = [](size_t row) { return static_cast<int64_t>(row % 1000); };
    auto is_null = [](size_t row) { return row % 3 != 0; };
    auto col = ChunkFactory::column_from_field_type(TYPE_BIGINT, true);
    for (size_t row = 0; row < rows; row++) {
        if (is_null(row)) {
            ASSERT_TRUE(col->append_nulls(1));
        } else {
            const int64_t value = value_of(row);
            ASSERT_EQ(1u, col->append_numbers(&value, sizeof(value)));
        }
    }
    // Put bytes the memory could have held into the NULL slots. They are written here rather than read back from
    // whatever append_nulls() left, which the test cannot read: those slots hold no value.
    auto* nullable = down_cast<NullableColumn*>(col.get());
    auto* slots = reinterpret_cast<int64_t*>(
            down_cast<RunTimeColumnType<TYPE_BIGINT>*>(nullable->data_column_raw_ptr())->mutable_raw_data());
    for (size_t row = 0; row < rows; row++) {
        if (is_null(row)) {
            slots[row] = static_cast<int64_t>(0x5a5a5a5a5a5a5a5aLL ^ static_cast<int64_t>(row));
        }
    }
    std::vector<MutableColumnPtr> appends;
    appends.emplace_back(std::move(col));
    ColumnMetaPB meta;
    const std::string zeroed = write_nullable_appends<TYPE_BIGINT>(_fs.get(), TEST_DIR + "/append_nulls.data", appends,
                                                                   true, NO_COMPRESSION, &meta);
    ColumnMetaPB zero_meta;
    const std::string kept_zero = write_nullable_appends<TYPE_BIGINT>(
            _fs.get(), TEST_DIR + "/append_nulls_zero.data",
            make_nullable_appends<TYPE_BIGINT>(1, rows, value_of, is_null, NullSlotBytes::kZero, 13), false,
            NO_COMPRESSION, &zero_meta);
    ASSERT_TRUE(zeroed == kept_zero) << zeroed.size() << " bytes vs " << kept_zero.size();
}

// The two ends of what zeroing saves on a nullable BIGINT page.
// - Most: 95% of the rows NULL with high-entropy bytes in their slots and every other row the same value, so the page
//   is nearly all slot bytes, and zeroed they compress to almost nothing. Measured with the default LZ4_FRAME
//   compression.
// - Nothing: a column without NULL rows (a key every document has), or one whose NULL slots already hold zero (memory
//   fresh from the system), where the page is the same bytes either way. Compared without the outer compression:
//   the LZ4 frame codec borrows a pooled context, and the same page can come out a byte apart from a fresh one.
TEST_F(ColumnReaderWriterTest, test_nullable_page_zeroing_gain_bounds) {
    const size_t rows = 8192; // one 64 KB page
    auto constant = [](size_t) { return static_cast<int64_t>(42); };
    auto write = [&](const std::string& name, auto is_null, NullSlotBytes slots, bool zero,
                     CompressionTypePB compression) {
        ColumnMetaPB meta;
        return write_nullable_appends<TYPE_BIGINT>(
                _fs.get(), TEST_DIR + "/gain_" + name + ".data",
                make_nullable_appends<TYPE_BIGINT>(1, rows, constant, is_null, slots, 21), zero, compression, &meta);
    };

    auto mostly_null = [](size_t row) { return row % 20 != 0; };
    const size_t kept = write("most_kept", mostly_null, NullSlotBytes::kRandom, false, LZ4_FRAME).size();
    const size_t zeroed = write("most_zeroed", mostly_null, NullSlotBytes::kRandom, true, LZ4_FRAME).size();
    LOG(INFO) << "95% NULL rows with random slot bytes: " << kept << " bytes kept, " << zeroed << " bytes zeroed";
    ASSERT_GT(kept, 10 * zeroed);

    auto never_null = [](size_t) { return false; };
    ASSERT_TRUE(write("none_kept", never_null, NullSlotBytes::kRandom, false, NO_COMPRESSION) ==
                write("none_zeroed", never_null, NullSlotBytes::kRandom, true, NO_COMPRESSION));
    auto half_null = [](size_t row) { return row % 2 == 0; };
    ASSERT_TRUE(write("zero_kept", half_null, NullSlotBytes::kZero, false, NO_COMPRESSION) ==
                write("zero_zeroed", half_null, NullSlotBytes::kZero, true, NO_COMPRESSION));
}

TEST_F(ColumnReaderWriterTest, test_large_varchar_column_writer) {
    // write data
    {
        int32_t old_config = config::dictionary_speculate_min_chunk_size;
        const int TEST_N = 100;
        // Test 3 different dictionary_speculate_min_chunk_size.
        int32_t dict_chunk_sizes[3] = {TEST_N - 1, TEST_N, TEST_N + 1};
        for (int32_t dict_chunk_size : dict_chunk_sizes) {
            const std::string fname = TEST_DIR + "/" + generate_uuid_string() + ".data";
            ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(fname));
            ColumnMetaPB meta;
            ColumnWriterOptions writer_opts = make_writer_opts<TYPE_VARCHAR, PLAIN_ENCODING, 2>(&meta);
            writer_opts.meta->set_length(1024 * 1024);

            TabletColumn column(STORAGE_AGGREGATE_NONE, TYPE_VARCHAR);
            column = create_varchar_key(1, true, 1024 * 1024);
            ASSIGN_OR_ABORT(auto writer, ColumnWriter::create(writer_opts, &column, wfile.get()));
            ASSERT_OK(writer->init());
            config::dictionary_speculate_min_chunk_size = dict_chunk_size;
            auto col = ChunkFactory::column_from_field_type(TYPE_VARCHAR, true);
            config::dictionary_speculate_min_chunk_size = 4096;
            std::vector<Slice> col_slices;
            std::vector<std::string> col_strs;
            col_strs.resize(TEST_N);
            for (int i = 0; i < TEST_N; i++) {
                col_strs[i] = strings::Substitute("test_$0", i);
                col_slices.emplace_back(col_strs[i]);
            }
            col->reserve(TEST_N);
            col->append_strings(col_slices);
            ASSERT_TRUE(writer->append(*col).ok());

            flush_column_writer(writer.get());

            // close the file
            ASSERT_TRUE(wfile->close().ok());
            // read and check result
            auto segment = create_dummy_segment(fname);
            auto iter = create_and_init_iterator(meta, segment.get(), fname);
            ASSERT_TRUE(iter->seek_to_first().ok());
            MutableColumnPtr dst = ChunkFactory::column_from_field_type(TYPE_VARCHAR, true);
            dst->reserve(TEST_N);
            size_t rows_read = TEST_N;
            ASSERT_TRUE(iter->next_batch(&rows_read, dst.get()).ok());
            ASSERT_EQ(dst->size(), TEST_N);

            TypeInfoPtr type_info = get_type_info(TYPE_VARCHAR);
            for (size_t i = 0; i < TEST_N; i++) {
                ASSERT_EQ(0, type_info->cmp(col->get(i), dst->get(i)))
                        << " row " << i << ": " << datum_to_string(type_info.get(), col->get(i)) << " vs "
                        << datum_to_string(type_info.get(), dst->get(i));
            }
        }
        config::dictionary_speculate_min_chunk_size = old_config;
    }
}

// Reproduces SIGSEGV at offset 0x44 in ScalarColumnWriter::finish() when a
// VARCHAR/CHAR column writer is finalized without any append. String columns
// set need_speculate_encoding = true, so ScalarColumnWriter::init() skips
// set_encoding() and _encoding_info stays nullptr. StringColumnWriter::finish()
// only fixes that up if _buf_column != nullptr (i.e. at least one append
// happened). With no appends, _encoding_info->encoding() dereferences nullptr
// and reads _encoding at offset 0x44.
TEST_F(ColumnReaderWriterTest, test_string_writer_finish_without_append) {
    const std::string fname = TEST_DIR + "/" + generate_uuid_string() + ".data";
    ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(fname));
    ColumnMetaPB meta;
    ColumnWriterOptions writer_opts = make_writer_opts<TYPE_VARCHAR, DEFAULT_ENCODING, 2>(&meta);

    TabletColumn column = create_varchar_key(1, true, 128);
    ASSIGN_OR_ABORT(auto writer, ColumnWriter::create(writer_opts, &column, wfile.get()));
    ASSERT_OK(writer->init());

    // No writer->append(...) call here.
    ASSERT_OK(writer->finish());
}

// Reading past the end of a column must be idempotent.
//
// Before the fix this crashed with
//   Check failed: _cur_idx < _index->_num_pages (1 vs. 1)
// in OrdinalPageIndexIterator::next(). The call that consumes the last rows
// returns a SHORT batch (n < requested) and, on its way out, already steps the
// page iterator one past the last data page to detect eos. A caller that only
// stops on n == 0 -- e.g. the lake ADD INDEX bitmap builder -- then issues one
// more next_batch(), and _load_next_page() stepped the exhausted page iterator
// again, tripping the DCHECK in debug/ASAN builds.
TEST_F(ColumnReaderWriterTest, test_next_batch_after_eos_is_idempotent) {
    // 100 rows: fewer than one batch, so the very first read is short and the
    // column fits in a single data page (_num_pages == 1).
    constexpr size_t kNumRows = 100;
    constexpr size_t kBatch = 4096;

    auto src = ChunkFactory::column_from_field_type(TYPE_INT, true);
    for (size_t i = 0; i < kNumRows; ++i) {
        src->append_datum(Datum(static_cast<int32_t>(i)));
    }

    const std::string fname = TEST_DIR + "/" + generate_uuid_string() + ".data";
    auto segment = create_dummy_segment(fname);
    ColumnMetaPB meta;
    {
        ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(fname));
        ColumnWriterOptions writer_opts = make_writer_opts<TYPE_INT, DEFAULT_ENCODING, 2>(&meta);
        TabletColumn column = make_tablet_column<TYPE_INT>();
        ASSIGN_OR_ABORT(auto writer, ColumnWriter::create(writer_opts, &column, wfile.get()));
        ASSERT_OK(writer->init());
        ASSERT_OK(writer->append(*src));
        flush_column_writer(writer.get());
        ASSERT_OK(wfile->close());
    }

    auto iter = create_and_init_iterator(meta, segment.get(), fname);
    ASSERT_OK(iter->seek_to_first());

    // First read: short batch, all rows.
    auto dst = ChunkFactory::column_from_field_type(TYPE_INT, true);
    size_t n = kBatch;
    ASSERT_OK(iter->next_batch(&n, dst.get()));
    ASSERT_EQ(kNumRows, n);

    // Every subsequent read must report zero rows instead of crashing.
    for (int i = 0; i < 3; ++i) {
        dst->reset_column();
        n = kBatch;
        ASSERT_OK(iter->next_batch(&n, dst.get()));
        ASSERT_EQ(0U, n);
        ASSERT_EQ(0U, dst->size());
    }
}

// ---------------------------------------------------------------------------
// IDG read-side probe tests (covers scalar_column_iterator.cpp lines 80-99,
// the `_opts.idg_loader != nullptr` block in init() that flips
// `_has_idg_{original,ngram}_bf` so the upstream pruning gates surface the
// fast-path sidecar without a footer rewrite).
// ---------------------------------------------------------------------------

namespace {
// Stub loader: returns a caller-provided IndexDeltaGroupList (or empty),
// optionally fails. Trips a counter so we can assert single-shot probing.
class StubIdgLoader : public lake::IndexDeltaGroupLoader {
public:
    StubIdgLoader(lake::IndexDeltaGroupList list, Status load_st = Status::OK())
            : _list(std::move(list)), _load_st(std::move(load_st)) {}
    Status load(const TabletSegmentId& tsid, int64_t query_version, lake::IndexDeltaGroupList* out) override {
        ++calls;
        if (!_load_st.ok()) return _load_st;
        *out = _list;
        return Status::OK();
    }
    int calls = 0;

private:
    lake::IndexDeltaGroupList _list;
    Status _load_st;
};

// Make a ColumnIteratorOptions wired to use `idg_loader`. Only the fields
// the probe consults are populated; everything else inherits the legacy
// path's defaults.
ColumnIteratorOptions make_idg_iter_opts(RandomAccessFile* read_file, OlapReaderStatistics* stats,
                                         std::shared_ptr<lake::IndexDeltaGroupLoader> loader, int32_t col_uid) {
    ColumnIteratorOptions o;
    o.stats = stats;
    o.read_file = read_file;
    o.use_page_cache = true;
    o.idg_loader = std::move(loader);
    o.tablet_id = 1;
    o.segment_id = 0;
    o.query_version = 100;
    o.col_unique_id = col_uid;
    return o;
}
} // namespace

// Probe records NGRAMBF: has_ngram_bloom_filter_index() flips true even when
// the segment footer carries no BF metadata.
TEST_F(ColumnReaderWriterTest, idg_probe_sets_ngram_bf_flag) {
    auto col = numeric_data<TYPE_INT>(10000);
    const std::string fname = TEST_DIR + "/" + generate_uuid_string() + ".data";
    auto segment = create_dummy_segment(fname);
    ColumnMetaPB meta;
    {
        ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(fname));
        auto wopts = make_writer_opts<TYPE_INT, BIT_SHUFFLE, 2>(&meta);
        TabletColumn column = make_tablet_column<TYPE_INT>();
        ASSIGN_OR_ABORT(auto writer, ColumnWriter::create(wopts, &column, wfile.get()));
        ASSERT_OK(writer->init());
        ASSERT_OK(writer->append(*col));
        flush_column_writer(writer.get());
        ASSERT_OK(wfile->close());
    }
    ASSIGN_OR_ABORT(_reader, ColumnReader::create(&meta, segment.get(), nullptr));
    ASSIGN_OR_ABORT(auto iter_base, _reader->new_iterator());
    ASSIGN_OR_ABORT(_read_file, _fs->new_random_access_file(fname));

    lake::IndexDeltaGroupEntry e;
    e.keys.push_back({/*col_unique_id=*/0, IndexType::NGRAMBF});
    e.index_file = "ix.idx";
    auto loader = std::make_shared<StubIdgLoader>(lake::IndexDeltaGroupList{e});
    auto opts = make_idg_iter_opts(_read_file.get(), &_stats, loader, /*col_uid=*/0);

    ASSERT_OK(iter_base->init(opts));
    EXPECT_TRUE(iter_base->has_ngram_bloom_filter_index());
    EXPECT_FALSE(iter_base->has_original_bloom_filter_index());
    EXPECT_EQ(1, loader->calls); // probe is one-shot at init()
}

// Probe records original BF: has_original_bloom_filter_index() flips true.
TEST_F(ColumnReaderWriterTest, idg_probe_sets_original_bf_flag) {
    auto col = numeric_data<TYPE_INT>(10000);
    const std::string fname = TEST_DIR + "/" + generate_uuid_string() + ".data";
    auto segment = create_dummy_segment(fname);
    ColumnMetaPB meta;
    {
        ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(fname));
        auto wopts = make_writer_opts<TYPE_INT, BIT_SHUFFLE, 2>(&meta);
        TabletColumn column = make_tablet_column<TYPE_INT>();
        ASSIGN_OR_ABORT(auto writer, ColumnWriter::create(wopts, &column, wfile.get()));
        ASSERT_OK(writer->init());
        ASSERT_OK(writer->append(*col));
        flush_column_writer(writer.get());
        ASSERT_OK(wfile->close());
    }
    ASSIGN_OR_ABORT(_reader, ColumnReader::create(&meta, segment.get(), nullptr));
    ASSIGN_OR_ABORT(auto iter_base, _reader->new_iterator());
    ASSIGN_OR_ABORT(_read_file, _fs->new_random_access_file(fname));

    lake::IndexDeltaGroupEntry e;
    e.keys.push_back({/*col_unique_id=*/0, IndexType::BLOOM_FILTER});
    e.index_file = "ix.idx";
    auto loader = std::make_shared<StubIdgLoader>(lake::IndexDeltaGroupList{e});
    auto opts = make_idg_iter_opts(_read_file.get(), &_stats, loader, /*col_uid=*/0);

    ASSERT_OK(iter_base->init(opts));
    EXPECT_TRUE(iter_base->has_original_bloom_filter_index());
    EXPECT_FALSE(iter_base->has_ngram_bloom_filter_index());
}

// Probe ignores entries whose col_unique_id does not match. Both flags stay
// false.
TEST_F(ColumnReaderWriterTest, idg_probe_skips_wrong_column) {
    auto col = numeric_data<TYPE_INT>(10000);
    const std::string fname = TEST_DIR + "/" + generate_uuid_string() + ".data";
    auto segment = create_dummy_segment(fname);
    ColumnMetaPB meta;
    {
        ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(fname));
        auto wopts = make_writer_opts<TYPE_INT, BIT_SHUFFLE, 2>(&meta);
        TabletColumn column = make_tablet_column<TYPE_INT>();
        ASSIGN_OR_ABORT(auto writer, ColumnWriter::create(wopts, &column, wfile.get()));
        ASSERT_OK(writer->init());
        ASSERT_OK(writer->append(*col));
        flush_column_writer(writer.get());
        ASSERT_OK(wfile->close());
    }
    ASSIGN_OR_ABORT(_reader, ColumnReader::create(&meta, segment.get(), nullptr));
    ASSIGN_OR_ABORT(auto iter_base, _reader->new_iterator());
    ASSIGN_OR_ABORT(_read_file, _fs->new_random_access_file(fname));

    lake::IndexDeltaGroupEntry e;
    e.keys.push_back({/*col_unique_id=*/77, IndexType::NGRAMBF});
    e.index_file = "ix.idx";
    auto loader = std::make_shared<StubIdgLoader>(lake::IndexDeltaGroupList{e});
    // Iterator's column_unique_id is 0, loader entry is 77 -> no match.
    auto opts = make_idg_iter_opts(_read_file.get(), &_stats, loader, /*col_uid=*/0);

    ASSERT_OK(iter_base->init(opts));
    EXPECT_FALSE(iter_base->has_ngram_bloom_filter_index());
    EXPECT_FALSE(iter_base->has_original_bloom_filter_index());
}

// Loader returns an error: probe swallows it (init() must still succeed),
// neither flag is set.
TEST_F(ColumnReaderWriterTest, idg_probe_tolerates_loader_error) {
    auto col = numeric_data<TYPE_INT>(10000);
    const std::string fname = TEST_DIR + "/" + generate_uuid_string() + ".data";
    auto segment = create_dummy_segment(fname);
    ColumnMetaPB meta;
    {
        ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(fname));
        auto wopts = make_writer_opts<TYPE_INT, BIT_SHUFFLE, 2>(&meta);
        TabletColumn column = make_tablet_column<TYPE_INT>();
        ASSIGN_OR_ABORT(auto writer, ColumnWriter::create(wopts, &column, wfile.get()));
        ASSERT_OK(writer->init());
        ASSERT_OK(writer->append(*col));
        flush_column_writer(writer.get());
        ASSERT_OK(wfile->close());
    }
    ASSIGN_OR_ABORT(_reader, ColumnReader::create(&meta, segment.get(), nullptr));
    ASSIGN_OR_ABORT(auto iter_base, _reader->new_iterator());
    ASSIGN_OR_ABORT(_read_file, _fs->new_random_access_file(fname));

    auto loader = std::make_shared<StubIdgLoader>(lake::IndexDeltaGroupList{}, Status::IOError("simulated"));
    auto opts = make_idg_iter_opts(_read_file.get(), &_stats, loader, /*col_uid=*/0);

    ASSERT_OK(iter_base->init(opts));
    EXPECT_FALSE(iter_base->has_ngram_bloom_filter_index());
    EXPECT_FALSE(iter_base->has_original_bloom_filter_index());
}

// Negative col_unique_id (non-lake / pre-IDG path) skips the probe entirely.
// Loader is never called.
TEST_F(ColumnReaderWriterTest, idg_probe_skipped_when_col_uid_negative) {
    auto col = numeric_data<TYPE_INT>(10000);
    const std::string fname = TEST_DIR + "/" + generate_uuid_string() + ".data";
    auto segment = create_dummy_segment(fname);
    ColumnMetaPB meta;
    {
        ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(fname));
        auto wopts = make_writer_opts<TYPE_INT, BIT_SHUFFLE, 2>(&meta);
        TabletColumn column = make_tablet_column<TYPE_INT>();
        ASSIGN_OR_ABORT(auto writer, ColumnWriter::create(wopts, &column, wfile.get()));
        ASSERT_OK(writer->init());
        ASSERT_OK(writer->append(*col));
        flush_column_writer(writer.get());
        ASSERT_OK(wfile->close());
    }
    ASSIGN_OR_ABORT(_reader, ColumnReader::create(&meta, segment.get(), nullptr));
    ASSIGN_OR_ABORT(auto iter_base, _reader->new_iterator());
    ASSIGN_OR_ABORT(_read_file, _fs->new_random_access_file(fname));

    lake::IndexDeltaGroupEntry e;
    e.keys.push_back({/*col_unique_id=*/0, IndexType::NGRAMBF});
    e.index_file = "ix.idx";
    auto loader = std::make_shared<StubIdgLoader>(lake::IndexDeltaGroupList{e});
    auto opts = make_idg_iter_opts(_read_file.get(), &_stats, loader, /*col_uid=*/-1);

    ASSERT_OK(iter_base->init(opts));
    EXPECT_FALSE(iter_base->has_ngram_bloom_filter_index());
    EXPECT_EQ(0, loader->calls); // probe gated by col_unique_id >= 0
}

// End-to-end read of a column that carries a compression dictionary.
//
// This build has no writer for such a column -- that is the point of splitting the
// read support out -- so the column file is assembled here the way the writer will:
// a DICTIONARY_PAGE holding a raw sample taken from the first data page, and every
// page after it compressed against that sample. Reading it back through
// ColumnReader is what exercises the dictionary load and the per-page reference,
// and asserting every value round-trips is what proves they are right.
TEST_F(ColumnReaderWriterTest, read_column_with_compression_dictionary) {
    const std::string fname = strings::Substitute("$0/read_with_dict.data", TEST_DIR);
    const int kRowsPerPage = 400;
    const int kPages = 6;
    const int N = kRowsPerPage * kPages;

    // Rows that share a long scaffolding, so a dictionary taken from the first page
    // actually helps the ones after it.
    std::vector<std::string> values(N);
    for (int i = 0; i < N; i++) {
        values[i] = strings::Substitute(
                R"({"role":"assistant","trace":"trace_0001","parts":[{"type":"text","content":"row $0 of a )"
                R"(replayed conversation whose scaffolding repeats verbatim across every row"}]})",
                i);
    }

    const BlockCompressionCodec* codec = nullptr;
    ASSERT_OK(get_block_compression_codec(CompressionTypePB::ZSTD, &codec));

    ColumnMetaPB meta;
    meta.set_column_id(0);
    meta.set_unique_id(0);
    meta.set_type(TYPE_VARCHAR);
    meta.set_length(1024);
    meta.set_encoding(PLAIN_ENCODING);
    meta.set_compression(CompressionTypePB::ZSTD);
    meta.set_compression_level(-1);
    meta.set_is_nullable(false);
    meta.set_num_rows(N);

    {
        ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(fname));

        // Encode each group of rows into a plain page body, exactly as the writer's
        // page builder would.
        PageBuilderOptions page_opts;
        page_opts.data_page_size = 1024 * 1024; // one page per group, no early flush
        std::vector<std::string> page_bodies;
        for (int p = 0; p < kPages; p++) {
            BinaryPlainPageBuilder builder(page_opts);
            for (int i = 0; i < kRowsPerPage; i++) {
                Slice v(values[p * kRowsPerPage + i]);
                ASSERT_EQ(1u, builder.add(reinterpret_cast<const uint8_t*>(&v), 1));
            }
            faststring* body = builder.finish();
            page_bodies.emplace_back(reinterpret_cast<const char*>(body->data()), body->size());
        }

        // The dictionary is the first page's encoded values, verbatim -- raw content,
        // which is why it must never be parsed as a structured dictionary.
        const std::string& sample = page_bodies.front();
        auto cdict = compression::ZstdCDict::create(Slice(sample), -1);
        ASSERT_TRUE(cdict.ok()) << cdict.status();

        PagePointer dict_pp;
        {
            PageFooterPB footer;
            footer.set_type(DICTIONARY_PAGE);
            footer.set_uncompressed_size(sample.size());
            footer.mutable_dict_page_footer()->set_encoding(PLAIN_ENCODING);
            std::vector<Slice> body{Slice(sample)};
            ASSERT_OK(PageIO::compress_and_write_page(codec, 0.1, wfile.get(), body, footer, &dict_pp));
        }

        OrdinalIndexWriter ordinal_index;
        for (int p = 0; p < kPages; p++) {
            PageFooterPB footer;
            footer.set_type(DATA_PAGE);
            footer.set_uncompressed_size(page_bodies[p].size());
            auto* data_footer = footer.mutable_data_page_footer();
            data_footer->set_first_ordinal(p * kRowsPerPage);
            data_footer->set_num_values(kRowsPerPage);
            data_footer->set_nullmap_size(0);
            data_footer->set_format_version(2);

            // Every page but the sample is compressed against the dictionary; the
            // sample page goes out plain, and the reader has to handle both.
            std::string compressed;
            std::vector<Slice> body{Slice(page_bodies[p])};
            if (p == 0) {
                faststring plain;
                ASSERT_OK(PageIO::compress_page_body(codec, 0.1, body, &plain));
                compressed.assign(reinterpret_cast<const char*>(plain.data()), plain.size());
            } else {
                compressed.resize(codec->max_compressed_len(page_bodies[p].size()));
                Slice out(compressed);
                ASSERT_OK(codec->compress(body, &out, false, page_bodies[p].size(), nullptr, nullptr,
                                          cdict.value().get()));
                compressed.resize(out.size);
                ASSERT_LT(compressed.size(), page_bodies[p].size());
            }
            PagePointer data_pp;
            std::vector<Slice> to_write{compressed.empty() ? body[0] : Slice(compressed)};
            ASSERT_OK(PageIO::write_page(wfile.get(), to_write, footer, &data_pp));
            ordinal_index.append_entry(p * kRowsPerPage, data_pp);
        }
        ASSERT_OK(ordinal_index.finish(wfile.get(), meta.add_indexes()));
        dict_pp.to_proto(meta.mutable_zstd_compression_dict_page());
        ASSERT_OK(wfile->close());
    }

    // The dictionary page must be recorded, or the read below would be testing
    // nothing in particular.
    ASSERT_TRUE(meta.has_zstd_compression_dict_page());
    ASSERT_GT(meta.zstd_compression_dict_page().size(), 0u);

    auto segment = create_dummy_segment(fname);
    ASSIGN_OR_ABORT(auto reader, ColumnReader::create(&meta, segment.get(), nullptr));
    ASSIGN_OR_ABORT(auto iter, reader->new_iterator());
    ASSIGN_OR_ABORT(auto read_file, _fs->new_random_access_file(fname));
    ColumnIteratorOptions iter_opts;
    OlapReaderStatistics stats;
    iter_opts.stats = &stats;
    iter_opts.read_file = read_file.get();
    iter_opts.use_page_cache = false;
    ASSERT_OK(iter->init(iter_opts));

    // Scan: every value has to come back byte for byte, including the plain first
    // page and the dictionary-compressed ones after it.
    ASSERT_OK(iter->seek_to_first());
    auto dst = ChunkFactory::column_from_field_type(TYPE_VARCHAR, false);
    size_t remaining = N;
    while (remaining > 0) {
        size_t n = std::min<size_t>(128, remaining);
        ASSERT_OK(iter->next_batch(&n, dst.get()));
        ASSERT_GT(n, 0u);
        remaining -= n;
    }
    ASSERT_EQ(N, dst->size());
    for (int i = 0; i < N; i++) {
        ASSERT_EQ(values[i], dst->get(i).get_slice().to_string()) << "row " << i;
    }

    // And a seek straight into a dictionary-compressed page, which is the path a
    // point lookup takes.
    ASSERT_OK(iter->seek_to_ordinal(kRowsPerPage * 3 + 7));
    auto one = ChunkFactory::column_from_field_type(TYPE_VARCHAR, false);
    size_t one_row = 1;
    ASSERT_OK(iter->next_batch(&one_row, one.get()));
    ASSERT_EQ(1, one->size());
    ASSERT_EQ(values[kRowsPerPage * 3 + 7], one->get(0).get_slice().to_string());
}

// compression dict column-level compression dictionary: write a PLAIN ZSTD varchar column with
// use_zstd_compression, then verify (1) the compression-dict page was persisted and
// (2) every value roundtrips (exercises DDict load on read, the page-0 dict
// frame, subsequent dict pages, and any no-dict frames under I5).
TEST_F(ColumnReaderWriterTest, test_zstd_compression_dict_roundtrip) {
    // Pin the plain variant: enable_binary_plain_delta_offset defaults to true, and this case is
    // about whether the dictionary is kept, not about which offset trailer the page uses. The
    // delta-offset variant has its own case (zstd_compression_dict_works_with_delta_offset_encoding).
    const bool saved_delta_offset = config::enable_binary_plain_delta_offset;
    config::enable_binary_plain_delta_offset = false;
    DeferOp restore_delta_offset([&]() { config::enable_binary_plain_delta_offset = saved_delta_offset; });

    const std::string fname = strings::Substitute("$0/test_zstd_compression_dict_roundtrip.data", TEST_DIR);

    // Enough rows to get past the trial. The sample page plus the trial pages are
    // written plain, so a column shorter than that ends up with no dictionary at
    // all whatever the threshold says.
    const int N = 20000;
    // JSON-ish rows that share a lot of scaffolding (like starsight remain bytes)
    // so the compression dict is effective and values span multiple data pages.
    // Every value must be DISTINCT: a varchar column goes through
    // StringColumnWriter, which speculates the encoding from the data and would
    // pick DICT_ENCODING for a repeating set, and the sample-mode dictionary is
    // only built for PLAIN_ENCODING (dictionary-encoded values are already
    // deduplicated, so a compression dictionary would buy nothing).
    std::vector<std::string> strs(N);
    std::vector<Slice> slices;
    slices.reserve(N);
    for (int i = 0; i < N; i++) {
        strs[i] = strings::Substitute(
                R"({"role":"assistant","parts":[{"type":"text","content":"hello world message number $0 with )"
                R"(shared scaffolding that repeats across rows"}]})",
                i);
        slices.emplace_back(strs[i]);
    }

    auto col = ChunkFactory::column_from_field_type(TYPE_VARCHAR, true);
    col->reserve(N);
    col->append_strings(slices);

    ColumnMetaPB meta;
    {
        ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(fname));
        ColumnWriterOptions writer_opts;
        writer_opts.page_format = 2;
        writer_opts.meta = &meta;
        writer_opts.meta->set_column_id(0);
        writer_opts.meta->set_unique_id(0);
        writer_opts.meta->set_type(TYPE_VARCHAR);
        writer_opts.meta->set_length(1024 * 1024);
        writer_opts.meta->set_encoding(PLAIN_ENCODING);
        writer_opts.meta->set_compression(starrocks::ZSTD); // compression dict requires ZSTD
        // Mimic segment_writer, which stamps the table compression_level (default
        // -1), so the writer resolves the codec the same way production does rather
        // than through the proto default 0. Same stamp as the sibling
        // testZstdCompressionOnFlatJson test.
        writer_opts.meta->set_compression_level(-1);
        writer_opts.meta->set_is_nullable(true);
        writer_opts.use_zstd_compression = true; // enable compression dict
        // This test is about the write/read roundtrip, not about whether a
        // dictionary is worth keeping: on rows this short and this alike a 64KB
        // page already holds hundreds of them, so the trial would rightly decline
        // one. A negative threshold makes it keep the dictionary regardless, which
        // is what puts the dictionary path under test at all. The decision itself is
        // covered by zstd_compression_dict_{dropped,kept}_when_it_*pay* above.
        writer_opts.zstd_compression_dict_min_gain = -1.0;

        TabletColumn column = create_varchar_key(1, true, 1024 * 1024);
        ASSIGN_OR_ABORT(auto writer, ColumnWriter::create(writer_opts, &column, wfile.get()));
        ASSERT_OK(writer->init());
        ASSERT_TRUE(writer->append(*col).ok());
        ASSERT_TRUE(writer->finish().ok());
        ASSERT_TRUE(writer->write_data().ok());
        ASSERT_TRUE(writer->write_ordinal_index().ok());
        ASSERT_TRUE(wfile->close().ok());
    }

    // Assert the speculated encoding first: if it ever stops being PLAIN the
    // dictionary assertion below would fail for a reason that has nothing to do
    // with the dictionary itself.
    ASSERT_EQ(PLAIN_ENCODING, meta.encoding());

    // (1) the compression-dict page must have been persisted.
    ASSERT_TRUE(meta.has_zstd_compression_dict_page());
    ASSERT_GT(meta.zstd_compression_dict_page().size(), 0u);

    // (2) read back and verify every value roundtrips.
    {
        auto segment = create_dummy_segment(fname);
        ASSIGN_OR_ABORT(auto reader, ColumnReader::create(&meta, segment.get(), nullptr));
        // The dummy segment never takes the reader, so its total of column reader memory holds exactly the
        // changes the reader reports after it was created.
        const auto created_mem_usage = static_cast<int64_t>(reader->mem_usage());
        ASSIGN_OR_ABORT(auto iter, reader->new_iterator());
        ASSIGN_OR_ABORT(auto read_file, _fs->new_random_access_file(fname));
        ColumnIteratorOptions iter_opts;
        OlapReaderStatistics stats;
        iter_opts.stats = &stats;
        iter_opts.read_file = read_file.get();
        iter_opts.use_page_cache = true;
        ASSERT_OK(iter->init(iter_opts));
        ASSERT_OK(iter->seek_to_first());

        MutableColumnPtr dst = ChunkFactory::column_from_field_type(TYPE_VARCHAR, true);
        dst->reserve(N);
        size_t total = 0;
        while (total < static_cast<size_t>(N)) {
            size_t rows = static_cast<size_t>(N) - total;
            ASSERT_OK(iter->next_batch(&rows, dst.get()));
            if (rows == 0) break;
            total += rows;
        }
        ASSERT_EQ(static_cast<size_t>(N), dst->size());

        TypeInfoPtr type_info = get_type_info(TYPE_VARCHAR);
        for (int i = 0; i < N; i++) {
            ASSERT_EQ(0, type_info->cmp(col->get(i), dst->get(i))) << " row " << i;
        }

        // (3) the dictionary the first read loaded is reported to the segment, like the ordinal index the iterator
        // init loaded, so the segment's mem_usage() includes it without walking its column readers.
        ASSERT_TRUE(reader->_zstd_compression_ddict != nullptr);
        EXPECT_EQ(static_cast<int64_t>(reader->mem_usage()) - created_mem_usage,
                  segment->_column_readers_mem_usage.load());
    }
}

// enable_zstd_compression_dict is documented as a write-side switch that can be turned back off
// as an operational safety valve, which only holds if data already written with a dictionary stays
// readable afterwards. The read path decides from the segment (ColumnMetaPB.zstd_compression_dict_page)
// and never looks at the config; this fails the day someone gates the DDict load on it too.
TEST_F(ColumnReaderWriterTest, dict_segment_stays_readable_after_switch_is_turned_off) {
    // Rows of ~150 bytes that share a long preamble: the shape a dictionary is for. The count is
    // what makes a dictionary reachable -- one page is sampled and the next eight are the trial,
    // all nine written without it -- so the column has to run well past ten 64KB pages. 6000 rows
    // is about 14 of them. Every row carries its index, so the encoding stays PLAIN instead of
    // being speculated into DICT_ENCODING, which would skip the dictionary path entirely.
    const int N = 6000;
    const std::string fname = strings::Substitute("$0/zstd_dict_switch_off.data", TEST_DIR);

    std::vector<std::string> strs(N);
    std::vector<Slice> slices;
    slices.reserve(N);
    for (int i = 0; i < N; i++) {
        strs[i] = strings::Substitute(
                R"({"role":"assistant","trace":"trace_0001","parts":[{"type":"text","content":"row $0 of a )"
                R"(replayed conversation whose scaffolding repeats verbatim across every row"}]})",
                i);
        slices.emplace_back(strs[i]);
    }
    auto col = ChunkFactory::column_from_field_type(TYPE_VARCHAR, true);
    col->reserve(N);
    col->append_strings(slices);

    ColumnMetaPB meta;
    {
        const bool saved_switch = config::enable_zstd_compression_dict;
        config::enable_zstd_compression_dict = true;
        DeferOp restore([&]() { config::enable_zstd_compression_dict = saved_switch; });

        ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(fname));
        ColumnWriterOptions writer_opts;
        writer_opts.page_format = 2;
        writer_opts.meta = &meta;
        meta.set_column_id(0);
        meta.set_unique_id(0);
        meta.set_type(TYPE_VARCHAR);
        meta.set_length(1024 * 1024);
        meta.set_encoding(PLAIN_ENCODING);
        meta.set_compression(starrocks::ZSTD);
        meta.set_compression_level(-1);
        meta.set_is_nullable(true);
        writer_opts.use_zstd_compression = true;
        // Keep the dictionary whatever the trial measures: this test is about reading it back,
        // not about the decision, and the corpus should not have to be tuned to force one.
        writer_opts.zstd_compression_dict_min_gain = -1.0;
        TabletColumn column = create_varchar_key(1, true, 1024 * 1024);
        ASSIGN_OR_ABORT(auto writer, ColumnWriter::create(writer_opts, &column, wfile.get()));
        ASSERT_OK(writer->init());
        ASSERT_OK(writer->append(*col));
        ASSERT_OK(writer->finish());
        ASSERT_OK(writer->write_data());
        ASSERT_OK(writer->write_ordinal_index());
        ASSERT_OK(wfile->close());
    }

    // Without this the read below would prove nothing: there would be no dictionary to lose.
    ASSERT_TRUE(meta.has_zstd_compression_dict_page());
    ASSERT_GT(meta.zstd_compression_dict_page().size(), 0u);

    const bool saved_switch = config::enable_zstd_compression_dict;
    config::enable_zstd_compression_dict = false;
    DeferOp restore([&]() { config::enable_zstd_compression_dict = saved_switch; });

    auto segment = create_dummy_segment(fname);
    ASSIGN_OR_ABORT(auto reader, ColumnReader::create(&meta, segment.get(), nullptr));
    ASSIGN_OR_ABORT(auto iter, reader->new_iterator());
    ASSIGN_OR_ABORT(auto read_file, _fs->new_random_access_file(fname));
    ColumnIteratorOptions iter_opts;
    OlapReaderStatistics stats;
    iter_opts.stats = &stats;
    iter_opts.read_file = read_file.get();
    ASSERT_OK(iter->init(iter_opts));
    ASSERT_OK(iter->seek_to_first());

    MutableColumnPtr dst = ChunkFactory::column_from_field_type(TYPE_VARCHAR, true);
    dst->reserve(N);
    size_t total = 0;
    while (total < static_cast<size_t>(N)) {
        size_t rows = static_cast<size_t>(N) - total;
        ASSERT_OK(iter->next_batch(&rows, dst.get()));
        if (rows == 0) break;
        total += rows;
    }
    ASSERT_EQ(static_cast<size_t>(N), dst->size());
    TypeInfoPtr type_info = get_type_info(TYPE_VARCHAR);
    for (int i = 0; i < N; i++) {
        ASSERT_EQ(0, type_info->cmp(col->get(i), dst->get(i))) << " row " << i;
    }
}

// enable_binary_plain_delta_offset makes the string writer speculate PLAIN_ENCODING_DELTA_OFFSET for
// high-cardinality strings. That is still a plain encoding -- only the offset trailer differs -- so the
// dictionary has to be sampled and used there too; gating on PLAIN_ENCODING alone turned the whole
// feature into a silent no-op for exactly the columns it targets whenever that switch was on.
TEST_F(ColumnReaderWriterTest, zstd_compression_dict_works_with_delta_offset_encoding) {
    for (bool delta_offset : {false, true}) {
        const bool saved = config::enable_binary_plain_delta_offset;
        config::enable_binary_plain_delta_offset = delta_offset;
        DeferOp restore([&]() { config::enable_binary_plain_delta_offset = saved; });

        const int N = 6000;
        const std::string fname =
                strings::Substitute("$0/zstd_dict_delta_offset_$1.data", TEST_DIR, delta_offset ? 1 : 0);

        // Distinct rows sharing a long preamble: high cardinality (so the speculation lands on the
        // plain variant under test rather than DICT_ENCODING) and enough of them to run past the
        // sample page and the eight trial pages.
        std::vector<std::string> strs(N);
        std::vector<Slice> slices;
        slices.reserve(N);
        for (int i = 0; i < N; i++) {
            strs[i] = strings::Substitute(
                    R"({"role":"assistant","trace":"trace_0001","parts":[{"type":"text","content":"row $0 of a )"
                    R"(replayed conversation whose scaffolding repeats verbatim across every row"}]})",
                    i);
            slices.emplace_back(strs[i]);
        }
        auto col = ChunkFactory::column_from_field_type(TYPE_VARCHAR, true);
        col->reserve(N);
        col->append_strings(slices);

        ColumnMetaPB meta;
        {
            ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(fname));
            ColumnWriterOptions writer_opts;
            writer_opts.page_format = 2;
            writer_opts.meta = &meta;
            meta.set_column_id(0);
            meta.set_unique_id(0);
            meta.set_type(TYPE_VARCHAR);
            meta.set_length(1024 * 1024);
            meta.set_encoding(DEFAULT_ENCODING); // let the writer speculate
            meta.set_compression(starrocks::ZSTD);
            meta.set_compression_level(-1);
            meta.set_is_nullable(true);
            writer_opts.use_zstd_compression = true;
            // Whether it pays is covered by the dropped/kept cases; this one is about the gate.
            writer_opts.zstd_compression_dict_min_gain = -1.0;
            TabletColumn column = create_varchar_key(1, true, 1024 * 1024);
            ASSIGN_OR_ABORT(auto writer, ColumnWriter::create(writer_opts, &column, wfile.get()));
            ASSERT_OK(writer->init());
            ASSERT_OK(writer->append(*col));
            ASSERT_OK(writer->finish());
            ASSERT_OK(writer->write_data());
            ASSERT_OK(writer->write_ordinal_index());
            ASSERT_OK(wfile->close());
        }

        // The switch really did change the encoding, or this run would prove nothing.
        ASSERT_EQ(delta_offset ? PLAIN_ENCODING_DELTA_OFFSET : PLAIN_ENCODING, meta.encoding())
                << "delta_offset=" << delta_offset;
        ASSERT_TRUE(meta.has_zstd_compression_dict_page()) << "delta_offset=" << delta_offset;
        ASSERT_GT(meta.zstd_compression_dict_page().size(), 0u);

        // And the pages that referenced it read back byte for byte, with no read-side change.
        auto segment = create_dummy_segment(fname);
        ASSIGN_OR_ABORT(auto reader, ColumnReader::create(&meta, segment.get(), nullptr));
        ASSIGN_OR_ABORT(auto iter, reader->new_iterator());
        ASSIGN_OR_ABORT(auto read_file, _fs->new_random_access_file(fname));
        ColumnIteratorOptions iter_opts;
        OlapReaderStatistics stats;
        iter_opts.stats = &stats;
        iter_opts.read_file = read_file.get();
        ASSERT_OK(iter->init(iter_opts));
        ASSERT_OK(iter->seek_to_first());

        MutableColumnPtr dst = ChunkFactory::column_from_field_type(TYPE_VARCHAR, true);
        dst->reserve(N);
        size_t total = 0;
        while (total < static_cast<size_t>(N)) {
            size_t rows = static_cast<size_t>(N) - total;
            ASSERT_OK(iter->next_batch(&rows, dst.get()));
            if (rows == 0) break;
            total += rows;
        }
        ASSERT_EQ(static_cast<size_t>(N), dst->size());
        TypeInfoPtr type_info = get_type_info(TYPE_VARCHAR);
        for (int i = 0; i < N; i++) {
            ASSERT_EQ(0, type_info->cmp(col->get(i), dst->get(i))) << " row " << i;
        }
    }
}

// A dictionary that cannot pay for itself must be dropped rather than written.
// Incompressible values are the clearest case: the dictionary has nothing to
// offer, and keeping it would cost a page per column per segment plus the work
// of loading it on every read.
TEST_F(ColumnReaderWriterTest, zstd_compression_dict_dropped_when_it_does_not_pay) {
    // Pin the plain variant: enable_binary_plain_delta_offset defaults to true, and this case is
    // about whether the dictionary is kept, not about which offset trailer the page uses. The
    // delta-offset variant has its own case (zstd_compression_dict_works_with_delta_offset_encoding).
    const bool saved_delta_offset = config::enable_binary_plain_delta_offset;
    config::enable_binary_plain_delta_offset = false;
    DeferOp restore_delta_offset([&]() { config::enable_binary_plain_delta_offset = saved_delta_offset; });

    const int N = 4000;
    // Pseudo-random bytes: distinct, high-entropy, nothing to share between rows.
    std::vector<std::string> strs(N);
    std::vector<Slice> slices;
    slices.reserve(N);
    uint64_t r = 88172645463325252ULL;
    for (int i = 0; i < N; i++) {
        std::string v;
        v.reserve(512);
        for (int j = 0; j < 512; j++) {
            r ^= r << 13;
            r ^= r >> 7;
            r ^= r << 17;
            v.push_back(static_cast<char>('a' + (r % 26)));
        }
        strs[i] = std::move(v);
        slices.emplace_back(strs[i]);
    }
    auto col = ChunkFactory::column_from_field_type(TYPE_VARCHAR, true);
    col->reserve(N);
    col->append_strings(slices);

    auto write_once = [&](bool use_dict, ColumnMetaPB* meta, uint64_t* out_size) {
        const std::string fname = strings::Substitute("$0/zstd_dict_pay_$1.data", TEST_DIR, use_dict ? 1 : 0);
        {
            ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(fname));
            ColumnWriterOptions writer_opts;
            writer_opts.page_format = 2;
            writer_opts.meta = meta;
            meta->set_column_id(0);
            meta->set_unique_id(0);
            meta->set_type(TYPE_VARCHAR);
            meta->set_length(1024 * 1024);
            meta->set_encoding(PLAIN_ENCODING);
            meta->set_compression(starrocks::ZSTD);
            meta->set_compression_level(-1);
            meta->set_is_nullable(true);
            writer_opts.use_zstd_compression = use_dict;
            TabletColumn column = create_varchar_key(1, true, 1024 * 1024);
            ASSIGN_OR_ABORT(auto writer, ColumnWriter::create(writer_opts, &column, wfile.get()));
            ASSERT_OK(writer->init());
            ASSERT_OK(writer->append(*col));
            ASSERT_OK(writer->finish());
            ASSERT_OK(writer->write_data());
            ASSERT_OK(writer->write_ordinal_index());
            ASSERT_OK(wfile->close());
        }
        ASSIGN_OR_ABORT(const uint64_t size, _fs->get_file_size(fname));
        *out_size = size;
    };

    ColumnMetaPB dict_meta;
    ColumnMetaPB plain_meta;
    uint64_t with_dict = 0;
    uint64_t without_dict = 0;
    write_once(true, &dict_meta, &with_dict);
    write_once(false, &plain_meta, &without_dict);

    ASSERT_EQ(PLAIN_ENCODING, dict_meta.encoding());
    // No dictionary page, because the trial found it did not pay.
    EXPECT_FALSE(dict_meta.has_zstd_compression_dict_page());
    // And the column costs the same as if the feature had never been asked for.
    EXPECT_EQ(without_dict, with_dict);
}

// zstd_compression_dict_min_gain = 0 means "take any gain", not "take anything".
// The margin alone cannot say that: the saving it is compared against is clamped at
// zero, so at a margin of zero it is satisfied even by a dictionary that made the
// pages bigger. On data with nothing to share, the dictionary has to be dropped at
// this setting too.
TEST_F(ColumnReaderWriterTest, zstd_compression_dict_dropped_at_zero_min_gain) {
    // Pin the plain variant: enable_binary_plain_delta_offset defaults to true, and this case is
    // about whether the dictionary is kept, not about which offset trailer the page uses. The
    // delta-offset variant has its own case (zstd_compression_dict_works_with_delta_offset_encoding).
    const bool saved_delta_offset = config::enable_binary_plain_delta_offset;
    config::enable_binary_plain_delta_offset = false;
    DeferOp restore_delta_offset([&]() { config::enable_binary_plain_delta_offset = saved_delta_offset; });

    const double saved_min_gain = config::zstd_compression_dict_min_gain;
    config::zstd_compression_dict_min_gain = 0.0;
    DeferOp restore([&]() { config::zstd_compression_dict_min_gain = saved_min_gain; });

    const int N = 4000;
    // Same shape as zstd_compression_dict_dropped_when_it_does_not_pay: pseudo-random
    // bytes, distinct per row, nothing for a dictionary to carry across rows.
    std::vector<std::string> strs(N);
    std::vector<Slice> slices;
    slices.reserve(N);
    uint64_t r = 88172645463325252ULL;
    for (int i = 0; i < N; i++) {
        std::string v;
        v.reserve(512);
        for (int j = 0; j < 512; j++) {
            r ^= r << 13;
            r ^= r >> 7;
            r ^= r << 17;
            v.push_back(static_cast<char>('a' + (r % 26)));
        }
        strs[i] = std::move(v);
        slices.emplace_back(strs[i]);
    }
    auto col = ChunkFactory::column_from_field_type(TYPE_VARCHAR, true);
    col->reserve(N);
    col->append_strings(slices);

    const std::string fname = strings::Substitute("$0/zstd_dict_zero_gain.data", TEST_DIR);
    ColumnMetaPB meta;
    {
        ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(fname));
        ColumnWriterOptions writer_opts;
        writer_opts.page_format = 2;
        writer_opts.meta = &meta;
        meta.set_column_id(0);
        meta.set_unique_id(0);
        meta.set_type(TYPE_VARCHAR);
        meta.set_length(1024 * 1024);
        meta.set_encoding(PLAIN_ENCODING);
        meta.set_compression(starrocks::ZSTD);
        meta.set_compression_level(-1);
        meta.set_is_nullable(true);
        writer_opts.use_zstd_compression = true;
        TabletColumn column = create_varchar_key(1, true, 1024 * 1024);
        ASSIGN_OR_ABORT(auto writer, ColumnWriter::create(writer_opts, &column, wfile.get()));
        ASSERT_OK(writer->init());
        ASSERT_OK(writer->append(*col));
        ASSERT_OK(writer->finish());
        ASSERT_OK(writer->write_data());
        ASSERT_OK(writer->write_ordinal_index());
        ASSERT_OK(wfile->close());
    }

    ASSERT_EQ(PLAIN_ENCODING, meta.encoding());
    EXPECT_FALSE(meta.has_zstd_compression_dict_page());
}

// The other half of the same rule: on data the dictionary does help, it is kept
// and the column really does get smaller.
TEST_F(ColumnReaderWriterTest, zstd_compression_dict_kept_when_it_pays) {
    // Pin the plain variant: enable_binary_plain_delta_offset defaults to true, and this case is
    // about whether the dictionary is kept, not about which offset trailer the page uses. The
    // delta-offset variant has its own case (zstd_compression_dict_works_with_delta_offset_encoding).
    const bool saved_delta_offset = config::enable_binary_plain_delta_offset;
    config::enable_binary_plain_delta_offset = false;
    DeferOp restore_delta_offset([&]() { config::enable_binary_plain_delta_offset = saved_delta_offset; });

    // A row about the size of a page, so a page holds one of them and there is no
    // repetition inside a page for a plain codec to find. Every row opens with the
    // same long preamble, which a plain page has to spell out again and again while
    // the dictionary carries it once for the whole column. This is the shape the
    // feature exists for, and it is deliberately NOT "hundreds of near-identical
    // rows per page", where a plain page already captures the repetition by itself
    // and a dictionary is rightly turned down. Over 256 rows, or the encoding
    // speculation would pick DICT_ENCODING outright and the dictionary path would
    // never run.
    const int N = 400;
    uint64_t r = 12345678901234567ULL;
    auto next_char = [&r]() {
        r ^= r << 13;
        r ^= r >> 7;
        r ^= r << 17;
        return static_cast<char>('a' + (r % 26));
    };
    // The preamble carries no repetition of its own, so a plain page cannot shrink
    // it -- only the fact that every row repeats it can, and that is exactly what a
    // page-sized window cannot see and a dictionary can.
    std::string preamble;
    preamble.reserve(50000);
    for (int j = 0; j < 50000; j++) {
        preamble.push_back(next_char());
    }
    std::vector<std::string> strs(N);
    std::vector<Slice> slices;
    slices.reserve(N);
    for (int i = 0; i < N; i++) {
        std::string v = preamble;
        for (int j = 0; j < 12000; j++) {
            v.push_back(next_char());
        }
        strs[i] = std::move(v);
        slices.emplace_back(strs[i]);
    }
    auto col = ChunkFactory::column_from_field_type(TYPE_VARCHAR, true);
    col->reserve(N);
    col->append_strings(slices);

    auto write_once = [&](bool use_dict, ColumnMetaPB* meta, uint64_t* out_size) {
        const std::string fname = strings::Substitute("$0/zstd_dict_pays_$1.data", TEST_DIR, use_dict ? 1 : 0);
        {
            ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(fname));
            ColumnWriterOptions writer_opts;
            writer_opts.page_format = 2;
            writer_opts.meta = meta;
            meta->set_column_id(0);
            meta->set_unique_id(0);
            meta->set_type(TYPE_VARCHAR);
            meta->set_length(1024 * 1024);
            meta->set_encoding(PLAIN_ENCODING);
            meta->set_compression(starrocks::ZSTD);
            meta->set_compression_level(-1);
            meta->set_is_nullable(true);
            writer_opts.use_zstd_compression = use_dict;
            TabletColumn column = create_varchar_key(1, true, 1024 * 1024);
            ASSIGN_OR_ABORT(auto writer, ColumnWriter::create(writer_opts, &column, wfile.get()));
            ASSERT_OK(writer->init());
            ASSERT_OK(writer->append(*col));
            ASSERT_OK(writer->finish());
            ASSERT_OK(writer->write_data());
            ASSERT_OK(writer->write_ordinal_index());
            ASSERT_OK(wfile->close());
        }
        ASSIGN_OR_ABORT(const uint64_t size, _fs->get_file_size(fname));
        *out_size = size;
    };

    ColumnMetaPB dict_meta;
    ColumnMetaPB plain_meta;
    uint64_t with_dict = 0;
    uint64_t without_dict = 0;
    write_once(true, &dict_meta, &with_dict);
    write_once(false, &plain_meta, &without_dict);

    ASSERT_EQ(PLAIN_ENCODING, dict_meta.encoding());
    EXPECT_TRUE(dict_meta.has_zstd_compression_dict_page());
    EXPECT_LT(with_dict, without_dict) << "with_dict=" << with_dict << " without_dict=" << without_dict;
}

} // namespace starrocks
