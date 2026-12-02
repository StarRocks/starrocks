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
//   https://github.com/apache/incubator-doris/blob/master/be/test/olap/rowset/segment_v2/segment_test.cpp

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

#include "storage/rowset/segment.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <bit>
#include <functional>
#include <iostream>
#include <utility>

#include "base/bit/rle_encoding.h"
#include "base/coding.h"
#include "base/failpoint/fail_point.h"
#include "base/testutil/assert.h"
#include "base/testutil/sync_point.h"
#include "base/utility/defer_op.h"
#include "cache/mem_cache/page_handle.h"
#include "column/chunk_factory.h"
#include "column/datum_tuple.h"
#include "column/geo_column.h"
#include "column/nullable_column.h"
#include "common/config_exec_fwd.h"
#include "common/config_rowset_fwd.h"
#include "common/config_scan_io_fwd.h"
#include "common/logging.h"
#include "fs/fs_memory.h"
#include "gutil/strings/substitute.h"
#include "platform/key_cache.h"
#include "runtime/mem_pool.h"
#include "runtime/mem_tracker.h"
#include "storage/chunk_helper.h"
#include "storage/olap_common.h"
#include "storage/rowset/binary_plain_page.h"
#include "storage/rowset/column_iterator.h"
#include "storage/rowset/column_reader.h"
#include "storage/rowset/scalar_column_iterator.h"
#include "storage/rowset/segment_options.h"
#include "storage/rowset/segment_writer.h"
#include "storage/tablet_schema.h"
#include "storage/tablet_schema_helper.h"
#include "storage_primitive/chunk_iterator.h"
#include "storage_primitive/column_predicate_factory.h"

namespace starrocks {

using std::string;
using std::shared_ptr;

using std::vector;

using ValueGenerator = std::function<Datum(size_t rid, int cid, int block_id)>;

// 0,  1,  2,  3
// 10, 11, 12, 13
// 20, 21, 22, 23
static Datum DefaultIntGenerator(size_t rid, int cid, int block_id) {
    return {static_cast<int32_t>(rid * 10 + cid)};
}

class SegmentReaderWriterTest : public ::testing::Test {
protected:
    void SetUp() override {
        _fs = std::make_shared<MemoryFileSystem>();
        ASSERT_TRUE(_fs->create_dir(kSegmentDir).ok());
    }

    void TearDown() override {}

    void build_segment(const SegmentWriterOptions& opts, const TabletSchemaCSPtr& build_schema,
                       const TabletSchemaCSPtr& query_schema, size_t nrows, const ValueGenerator& generator,
                       shared_ptr<Segment>* res) {
        static int seg_id = 0;
        // must use unique filename for each segment, otherwise page cache kicks in and produces
        // the wrong answer (it use (filename,offset) as cache key)
        std::string filename = strings::Substitute("$0/seg_$1.dat", kSegmentDir, seg_id++);
        ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(filename));
        SegmentWriter writer(std::move(wfile), 0, build_schema, opts);
        ASSERT_OK(writer.init());

        auto schema = ChunkHelper::convert_schema(build_schema);
        auto chunk = ChunkFactory::new_chunk(schema, nrows);
        for (size_t rid = 0; rid < nrows; ++rid) {
            auto cols = chunk->columns();
            for (int cid = 0; cid < build_schema->num_columns(); ++cid) {
                int row_block_id = rid / opts.num_rows_per_block;
                cols[cid]->as_mutable_ptr()->append_datum(generator(rid, cid, row_block_id));
            }
        }
        ASSERT_OK(writer.append_chunk(*chunk));

        uint64_t file_size, index_size, footer_position;
        ASSERT_OK(writer.finalize(&file_size, &index_size, &footer_position));

        *res = *Segment::open(_fs, FileInfo{filename}, 0, query_schema);
        ASSERT_EQ(nrows, (*res)->num_rows());
    }

    const std::string kSegmentDir = "/segment_test";

    std::shared_ptr<MemoryFileSystem> _fs = nullptr;
    std::unique_ptr<MemTracker> _page_cache_mem_tracker = nullptr;
};

// The per-column page size has to survive the whole way from the table property to the
// column writer: the page is what a point lookup decompresses, and a schema that loses
// the size on the way silently writes the column at the BE default instead. Assert on
// what the segment actually contains rather than on the schema that produced it.
TEST_F(SegmentReaderWriterTest, per_column_zstd_page_size_changes_the_pages_written) {
    constexpr size_t kRows = 2000;
    constexpr size_t kValueBytes = 1024;

    auto make_schema = [](uint32_t page_size) {
        TabletSchemaPB pb;
        pb.set_keys_type(DUP_KEYS);
        pb.set_num_short_key_columns(1);
        auto* k = pb.add_column();
        k->set_unique_id(1);
        k->set_name("k");
        k->set_type("INT");
        k->set_is_key(true);
        k->set_is_nullable(false);
        k->set_length(4);
        k->set_index_length(4);
        k->set_aggregation("NONE");
        auto* v = pb.add_column();
        v->set_unique_id(2);
        v->set_name("v");
        v->set_type("VARCHAR");
        v->set_is_key(false);
        v->set_is_nullable(false);
        v->set_length(65535);
        v->set_aggregation("NONE");
        v->set_use_zstd_compression(true);
        v->set_zstd_compression_page_size(page_size);
        return TabletSchema::create(pb);
    };

    // values are unique and incompressible enough not to be dictionary-encoded, so the
    // page size is what decides how many pages the column takes.
    auto write = [&](const TabletSchemaCSPtr& schema, int32_t* value_pages) {
        static int seg_id = 0;
        std::string filename = strings::Substitute("$0/page_size_$1.dat", kSegmentDir, seg_id++);
        ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(filename));
        SegmentWriterOptions opts;
        SegmentWriter writer(std::move(wfile), 0, schema, opts);
        ASSERT_OK(writer.init());

        auto chunk_schema = ChunkHelper::convert_schema(schema);
        auto chunk = ChunkFactory::new_chunk(chunk_schema, kRows);
        for (size_t rid = 0; rid < kRows; ++rid) {
            // every value must be distinct, or the writer speculates DICT encoding and the
            // column collapses into a single data page whatever the page size is.
            std::string value(kValueBytes, ' ');
            uint64_t state = rid * 6364136223846793005ULL + 1442695040888963407ULL;
            for (size_t i = 0; i < kValueBytes; ++i) {
                state = state * 6364136223846793005ULL + 1442695040888963407ULL;
                value[i] = static_cast<char>('a' + ((state >> 33) % 26));
            }
            auto cols = chunk->columns();
            cols[0]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(rid)));
            cols[1]->as_mutable_ptr()->append_datum(Datum(Slice(value)));
        }
        ASSERT_OK(writer.append_chunk(*chunk));
        uint64_t file_size, index_size, footer_position;
        ASSERT_OK(writer.finalize(&file_size, &index_size, &footer_position));

        ASSIGN_OR_ABORT(auto segment, Segment::open(_fs, FileInfo{filename}, 0, schema));
        ASSERT_EQ(kRows, segment->num_rows());
        ASSIGN_OR_ABORT(auto iter, segment->new_column_iterator(schema->column(1), nullptr));
        ColumnIteratorOptions iter_opts;
        ASSIGN_OR_ABORT(auto rfile, _fs->new_random_access_file(filename));
        OlapReaderStatistics stats;
        iter_opts.stats = &stats;
        iter_opts.read_file = rfile.get();
        ASSERT_OK(iter->init(iter_opts));
        *value_pages = segment->column(1)->num_data_pages();
    };

    int32_t default_pages = 0;
    int32_t big_page_pages = 0;
    write(make_schema(0), &default_pages);
    write(make_schema(1024 * 1024), &big_page_pages);

    // ~2 MB of values: roughly 32 pages at the 64 KB default, a couple at 1 MB.
    ASSERT_GT(default_pages, 8);
    ASSERT_LT(big_page_pages, default_pages / 4);
}

static const GeoTypeDescriptor kGeographyStorageDescriptor{GEO_LOGICAL_TYPE_GEOGRAPHY, GEO_EDGE_ALGORITHM_SPHERICAL,
                                                           "OGC:CRS84"};
static const GeoTypeDescriptor kGeometryStorageDescriptor{GEO_LOGICAL_TYPE_GEOMETRY, GEO_EDGE_ALGORITHM_PLANAR,
                                                          "EPSG:3857", 3857};
static const GeoTypeDescriptor kCustomGeometryStorageDescriptor{GEO_LOGICAL_TYPE_GEOMETRY, GEO_EDGE_ALGORITHM_PLANAR,
                                                                "custom:LocalSurveyGrid-Moscow-2026"};
static const std::pair<const GeoTypeDescriptor*, int16_t> kGeoStorageCases[] = {
        {&kGeographyStorageDescriptor, 0},      {&kGeographyStorageDescriptor, 1},
        {&kGeometryStorageDescriptor, 0},       {&kGeometryStorageDescriptor, 1},
        {&kCustomGeometryStorageDescriptor, 0}, {&kCustomGeometryStorageDescriptor, 1},
};

TEST_F(SegmentReaderWriterTest, nullable_geo_plain_v2_scan_and_rowids) {
    constexpr size_t kPageTarget = 4096;
    // ISO WKB LINESTRING EMPTY and a linestring larger than the page target, both little-endian.
    std::string empty_line(1, '\1');
    put_fixed32_le(&empty_line, 2);
    put_fixed32_le(&empty_line, 0);
    std::string long_line(1, '\1');
    put_fixed32_le(&long_line, 2);
    put_fixed32_le(&long_line, 256);
    long_line.resize(9 + 256 * 2 * sizeof(double), '\0');
    std::string point(21, '\0'); // Big-endian POINT (1 0).
    point[4] = 1;
    point[5] = 0x3f;
    point[6] = static_cast<char>(0xf0);
    const auto saved_null_encoding = config::null_encoding;
    DeferOp restore([&] { config::null_encoding = saved_null_encoding; });
    for (const auto& [test_descriptor, null_encoding] : kGeoStorageCases) {
        const auto& descriptor = *test_descriptor;
        SCOPED_TRACE(descriptor.crs);
        SCOPED_TRACE(null_encoding);
        config::null_encoding = null_encoding;
        const auto type = descriptor.logical_type == GEO_LOGICAL_TYPE_GEOGRAPHY ? TYPE_GEOGRAPHY : TYPE_GEOMETRY;
        auto tablet = std::make_shared<TabletSchema>();
        TabletColumn key(STORAGE_AGGREGATE_NONE, TYPE_INT, false, 0, sizeof(int32_t));
        key.set_name("key");
        key.set_is_key(true);
        tablet->append_column(key);
        TabletColumn value(STORAGE_AGGREGATE_NONE, type, true, 1, 0);
        value.set_name("geo");
        value.set_geo_descriptor(descriptor);
        value.set_zstd_compression_page_size(kPageTarget);
        tablet->append_column(value);

        const auto schema = ChunkHelper::convert_schema(tablet);
        const Slice input[] = {point, point, empty_line, long_line, point};
        auto src = ChunkFactory::new_chunk(schema, std::size(input));
        auto* src_geo = down_cast<NullableColumn*>(src->get_column_raw_ptr_by_index(1));
        for (size_t i = 0; i < std::size(input); ++i) {
            src->get_column_raw_ptr_by_index(0)->append_datum(Datum(static_cast<int32_t>(i)));
            src_geo->append_datum(Datum(input[i]));
        }
        ASSERT_TRUE(src_geo->set_null(0));
        ASSERT_EQ(point, down_cast<const GeoColumn*>(src_geo->data_column_raw_ptr())->get_wkb(0).to_string());

        const auto filename = kSegmentDir + "/geo_plain_" + descriptor.crs + "_" + std::to_string(null_encoding);
        ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(filename));
        SegmentWriter writer(std::move(wfile), 0, tablet, {});
        ASSERT_OK(writer.init());
        ASSERT_OK(writer.append_chunk(*src));
        uint64_t file_size, index_size, footer_position;
        ASSERT_OK(writer.finalize(&file_size, &index_size, &footer_position));

        ASSIGN_OR_ABORT(auto rfile, _fs->new_random_access_file(filename));
        SegmentFooterPB footer;
        ASSERT_TRUE(Segment::parse_segment_footer(rfile.get(), &footer, nullptr, nullptr).ok());
        ASSERT_EQ(type, footer.columns(1).type());
        ASSERT_EQ(PLAIN_ENCODING, footer.columns(1).encoding());

        auto query_tablet = std::make_shared<TabletSchema>();
        query_tablet->append_column(key);
        value.set_geo_descriptor(descriptor);
        query_tablet->append_column(value);
        ASSIGN_OR_ABORT(auto segment, Segment::open(_fs, FileInfo{filename}, 0, query_tablet));
        OlapReaderStatistics stats;
        SegmentReadOptions opts;
        opts.fs = _fs;
        opts.stats = &stats;
        opts.chunk_size = std::size(input);
        opts.use_page_cache = false;
        const auto query_schema = ChunkHelper::convert_schema(query_tablet);
        ASSIGN_OR_ABORT(auto scan, segment->new_iterator(query_schema, opts));
        auto dst = ChunkFactory::new_chunk(query_schema, std::size(input));
        ASSERT_OK(scan->get_next(dst.get()));
        ASSERT_EQ(std::size(input), dst->num_rows());
        const auto* nullable = down_cast<const NullableColumn*>(dst->get_column_raw_ptr_by_index(1));
        const auto* geo = down_cast<const GeoColumn*>(nullable->data_column_raw_ptr());
        ASSERT_EQ(descriptor, geo->descriptor().type);
        ASSERT_EQ(dst->num_rows(), geo->size());
        ASSERT_EQ(geo->size(), nullable->null_column_data().size());
        ASSERT_TRUE(nullable->has_null());
        for (size_t i = 0; i < std::size(input); ++i) {
            EXPECT_EQ(i, dst->get_column_raw_ptr_by_index(0)->get(i).get_int32());
            EXPECT_EQ(i == 0, nullable->null_column_data()[i]);
            EXPECT_EQ(i == 0, nullable->get(i).is_null());
            EXPECT_EQ(input[i], geo->get_wkb(i));
        }

        ASSIGN_OR_ABORT(auto col, segment->new_column_iterator(query_tablet->column(1), nullptr));
        ColumnIteratorOptions col_opts;
        col_opts.stats = &stats;
        col_opts.read_file = rfile.get();
        col_opts.use_page_cache = false;
        ASSERT_OK(col->init(col_opts));
        ASSERT_EQ(2, segment->column(1)->num_data_pages());
        for (rowid_t ordinal : {0u, 4u}) {
            ASSERT_OK(col->seek_to_ordinal(ordinal));
            auto* page = down_cast<ScalarColumnIterator*>(col.get())->get_current_page();
            PageHandle handle;
            Slice body;
            PageFooterPB page_footer;
            ASSERT_OK(
                    col->get_column_reader()->read_page(col_opts, page->page_pointer(), &handle, &body, &page_footer));
            const auto& data_footer = page_footer.data_page_footer();
            ASSERT_EQ(2, data_footer.format_version());
            ASSERT_EQ(ordinal == 0, data_footer.nullmap_size() != 0);
            if (ordinal == 0) {
                ASSERT_TRUE(data_footer.has_null_encoding());
                EXPECT_EQ(null_encoding == 0 ? BITSHUFFLE_NULL : LZ4_NULL, data_footer.null_encoding());
                BinaryPlainPageDecoder<TYPE_GEOMETRY> decoder(Slice(body.data, body.size - data_footer.nullmap_size()));
                ASSERT_OK(decoder.init());
                EXPECT_EQ(Slice(point), decoder.string_at_index(0));
                EXPECT_EQ(Slice(empty_line), decoder.string_at_index(2));
            }
        }

        const auto check_selection = [&](const Column* column, const auto& selected_rowids) {
            const auto* selected_null = down_cast<const NullableColumn*>(column);
            const auto* selected_geo = down_cast<const GeoColumn*>(selected_null->data_column_raw_ptr());
            ASSERT_EQ(std::size(selected_rowids), selected_geo->size());
            ASSERT_EQ(selected_geo->size(), selected_null->null_column_data().size());
            EXPECT_EQ(descriptor, selected_geo->descriptor().type);
            for (size_t i = 0; i < std::size(selected_rowids); ++i) {
                EXPECT_EQ(input[selected_rowids[i]], selected_geo->get_wkb(i));
                EXPECT_EQ(selected_rowids[i] == 0, selected_null->null_column_data()[i]);
                EXPECT_EQ(selected_rowids[i] == 0, selected_null->get(i).is_null());
            }
        };

        const rowid_t rowids[] = {0, 2, 4};
        auto selected = nullable->clone_empty();
        ASSERT_OK(col->fetch_values_by_rowid(rowids, std::size(rowids), selected.get()));
        check_selection(selected.get(), rowids);

        // Two ranges in the first page exercise the non-contiguous append, including NULL and EMPTY.
        SparseRange<> sparse_range(0, 1);
        sparse_range.add(Range<>(2, 4));
        const rowid_t sparse_rowids[] = {0, 2, 3};
        auto sparse = nullable->clone_empty();
        ASSERT_OK(col->seek_to_first());
        ASSERT_OK(col->next_batch(sparse_range, sparse.get()));
        check_selection(sparse.get(), sparse_rowids);

#if GTEST_HAS_DEATH_TEST && !defined(NDEBUG)
        testing::FLAGS_gtest_death_test_style = "threadsafe";
        auto wrong_crs = descriptor;
        wrong_crs.crs += "-other";
        auto wrong_srid = descriptor;
        wrong_srid.srid = descriptor.srid.has_value() ? std::nullopt : std::optional<int32_t>(4326);
        for (const auto& wrong : {wrong_crs, wrong_srid}) {
            auto wrong_dst =
                    NullableColumn::create(GeoColumn::create(GeoColumnDescriptor{wrong}), NullColumn::create());
            ASSERT_OK(col->seek_to_first());
            size_t count = 2;
            EXPECT_DEATH((void)col->next_batch(SparseRange<>(0, 2), wrong_dst.get()),
                         "GEO read destination descriptor mismatch");
            EXPECT_DEATH((void)col->next_batch(&count, wrong_dst.get()), "GEO read destination descriptor mismatch");
            EXPECT_DEATH((void)col->fetch_values_by_rowid(rowids, std::size(rowids), wrong_dst.get()),
                         "GEO read destination descriptor mismatch");
        }
#endif
    }
}

TEST_F(SegmentReaderWriterTest, nullable_geo_plain_adaptive_late_materialization) {
    constexpr int32_t kV1First = 24;
    constexpr int32_t kV1Nulls = 8;
    constexpr int32_t kV1Values = 8;
    constexpr int32_t kLastV2First = kV1First + kV1Nulls + kV1Values;
    constexpr int32_t kLastV2Rows = 5;
    constexpr int32_t kRows = kLastV2First + kLastV2Rows;
    constexpr size_t kPageTarget = 4096;
    const int32_t selected_ids[] = {
            1, 3, 12, kV1First, kV1First + kV1Nulls, kLastV2First - 1, kLastV2First, kLastV2First + 2};
    const auto saved_ratio = config::late_materialization_ratio;
    DeferOp restore_ratio([&] { config::late_materialization_ratio = saved_ratio; });
    config::late_materialization_ratio = 1000;

    std::string empty_line(1, '\1');
    put_fixed32_le(&empty_line, 2); // LINESTRING
    put_fixed32_le(&empty_line, 0);
    std::string long_line(1, '\1');
    put_fixed32_le(&long_line, 2);
    constexpr uint32_t kPoints = 256;
    put_fixed32_le(&long_line, kPoints);
    for (uint32_t i = 0; i < kPoints; ++i) {
        put_fixed64_le(&long_line, std::bit_cast<uint64_t>(i / 2.0));
        put_fixed64_le(&long_line, 0);
    }
    ASSERT_GT(long_line.size(), kPageTarget);
    std::string little_point(1, '\1'); // Little-endian POINT (2 0).
    put_fixed32_le(&little_point, 1);
    put_fixed64_le(&little_point, std::bit_cast<uint64_t>(2.0));
    put_fixed64_le(&little_point, 0);
    std::string big_point(21, '\0'); // Big-endian POINT (1 0).
    big_point[4] = 1;
    big_point[5] = 0x3f;
    big_point[6] = static_cast<char>(0xf0);
    // Twenty NULLs and four values switch the first page's successor to v1.
    // A WKB value larger than the page target closes each of the first two pages.
    std::vector<uint8_t> nulls(kRows);
    std::fill_n(nulls.begin(), kV1First + kV1Nulls, 1);
    nulls[3] = nulls[10] = nulls[12] = nulls[kV1First - 1] = 0;

    std::vector<Slice> input(kRows, Slice(big_point));
    input[1] = little_point; // A SQL NULL with nonempty WKB stored in v2.
    input[3] = empty_line;
    input[12] = little_point;
    input[kV1First - 1] = long_line;
    input[kV1First + kV1Nulls] = empty_line;
    input[kLastV2First - 1] = long_line;
    input[kLastV2First + 2] = little_point;
    const auto expected_wkb = [&](rowid_t rowid) {
        return rowid >= kV1First && rowid < kLastV2First && nulls[rowid] ? Slice() : input[rowid];
    };

    const auto saved_null_encoding = config::null_encoding;
    DeferOp restore_null_encoding([&] { config::null_encoding = saved_null_encoding; });
    for (const auto& [test_descriptor, null_encoding] : kGeoStorageCases) {
        const auto& descriptor = *test_descriptor;
        SCOPED_TRACE(descriptor.crs);
        SCOPED_TRACE(null_encoding);
        config::null_encoding = null_encoding;
        const auto type = descriptor.logical_type == GEO_LOGICAL_TYPE_GEOGRAPHY ? TYPE_GEOGRAPHY : TYPE_GEOMETRY;
        auto tablet = std::make_shared<TabletSchema>();
        TabletColumn key(STORAGE_AGGREGATE_NONE, TYPE_INT, false, 0, sizeof(int32_t));
        key.set_name("id");
        key.set_is_key(true);
        tablet->append_column(key);
        TabletColumn keep(STORAGE_AGGREGATE_NONE, TYPE_INT, false, 1, sizeof(int32_t));
        keep.set_name("keep");
        tablet->append_column(keep);
        TabletColumn value(STORAGE_AGGREGATE_NONE, type, true, 2, 0);
        value.set_name("geo");
        value.set_geo_descriptor(descriptor);
        value.set_zstd_compression_page_size(kPageTarget);
        tablet->append_column(value);
        const auto schema = ChunkHelper::convert_schema(tablet);
        auto src = ChunkFactory::new_chunk(schema, kRows);
        auto* src_geo = down_cast<NullableColumn*>(src->get_column_raw_ptr_by_index(2));
        for (int32_t i = 0; i < kRows; ++i) {
            src->get_column_raw_ptr_by_index(0)->append_datum(Datum(i));
            const bool keep_row = std::binary_search(std::begin(selected_ids), std::end(selected_ids), i);
            src->get_column_raw_ptr_by_index(1)->append_datum(Datum(static_cast<int32_t>(keep_row)));
            src_geo->append_datum(Datum(input[i]));
            if (nulls[i]) {
                ASSERT_TRUE(src_geo->set_null(i));
            }
        }

        const auto filename = kSegmentDir + "/geo_late_" + descriptor.crs + "_" + std::to_string(null_encoding);
        ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(filename));
        SegmentWriter writer(std::move(wfile), 0, tablet, {});
        ASSERT_OK(writer.init());
        ASSERT_OK(writer.append_chunk(*src));
        uint64_t file_size, index_size, footer_position;
        ASSERT_OK(writer.finalize(&file_size, &index_size, &footer_position));
        ASSIGN_OR_ABORT(auto segment, Segment::open(_fs, FileInfo{filename}, 0, tablet));

        OlapReaderStatistics page_stats;
        ASSIGN_OR_ABORT(auto rfile, _fs->new_random_access_file(filename));
        ASSIGN_OR_ABORT(auto column, segment->new_column_iterator(tablet->column(2), nullptr));
        ColumnIteratorOptions col_opts;
        col_opts.read_file = rfile.get();
        col_opts.stats = &page_stats;
        col_opts.use_page_cache = false;
        ASSERT_OK(column->init(col_opts));
        ASSERT_EQ(3, segment->column(2)->num_data_pages());
        const struct {
            rowid_t first;
            size_t rows;
            uint32_t version;
            bool has_nulls;
        } pages[] = {
                {0, kV1First, 2, true},
                {kV1First, kV1Nulls + kV1Values, 1, true},
                {kLastV2First, kLastV2Rows, 2, false},
        };
        for (const auto& expect : pages) {
            ASSERT_OK(column->seek_to_ordinal(expect.first));
            auto* page = down_cast<ScalarColumnIterator*>(column.get())->get_current_page();
            ASSERT_EQ(PLAIN_ENCODING, page->encoding_type());
            PageHandle handle;
            Slice body;
            PageFooterPB footer;
            ASSERT_OK(column->get_column_reader()->read_page(col_opts, page->page_pointer(), &handle, &body, &footer));
            const auto& data = footer.data_page_footer();
            ASSERT_EQ(expect.first, data.first_ordinal());
            ASSERT_EQ(expect.rows, data.num_values());
            ASSERT_EQ(expect.version, data.format_version());
            ASSERT_EQ(expect.has_nulls, data.nullmap_size() > 0);
            if (expect.version == 1) {
                EXPECT_FALSE(page->supports_read_by_rowids());
            } else if (expect.has_nulls) {
                ASSERT_TRUE(data.has_null_encoding());
                EXPECT_EQ(null_encoding == 0 ? BITSHUFFLE_NULL : LZ4_NULL, data.null_encoding());
            }

            BinaryPlainPageDecoder<TYPE_GEOMETRY> decoder(Slice(body.data, body.size - data.nullmap_size()));
            ASSERT_OK(decoder.init());
            const auto first_stored = expect.version == 1 ? kV1First + kV1Nulls : expect.first;
            const auto stored_rows = expect.version == 1 ? kV1Values : expect.rows;
            ASSERT_EQ(stored_rows, decoder.count());
            for (size_t i = 0; i < stored_rows; ++i) {
                EXPECT_EQ(input[first_stored + i], decoder.string_at_index(i));
            }
        }

        OlapReaderStatistics full_stats;
        SegmentReadOptions options;
        options.fs = _fs;
        options.stats = &full_stats;
        options.chunk_size = kRows;
        options.use_page_cache = false;
        ASSIGN_OR_ABORT(auto full_scan, segment->new_iterator(schema, options));
        auto full = ChunkFactory::new_chunk(schema, kRows);
        ASSERT_OK(full_scan->get_next(full.get()));
        ASSERT_EQ(kRows, full->num_rows());
        const auto* full_nullable = down_cast<const NullableColumn*>(full->get_column_raw_ptr_by_index(2));
        const auto* full_geo = down_cast<const GeoColumn*>(full_nullable->data_column_raw_ptr());

        OlapReaderStatistics filtered_stats;
        options.stats = &filtered_stats;
        std::unique_ptr<ColumnPredicate> predicate(new_column_eq_predicate(get_type_info(TYPE_INT), 1, "1"));
        PredicateAndNode root;
        root.add_child(PredicateColumnNode{predicate.get()});
        options.pred_tree = PredicateTree::create(std::move(root));
        ASSIGN_OR_ABORT(auto filtered_scan, segment->new_iterator(schema, options));
        std::vector<size_t> batch_sizes;
        auto* sync_point = SyncPoint::GetInstance();
        constexpr auto kDecoderPoint = "BinaryPlainPageDecoder::read_by_rowids:geo";
        sync_point->SetCallBack(kDecoderPoint,
                                [&](void* count) { batch_sizes.push_back(*static_cast<size_t*>(count)); });
        sync_point->EnableProcessing();
        DeferOp clear_callback([&] {
            sync_point->DisableProcessing();
            sync_point->ClearCallBack(kDecoderPoint);
        });

        auto filtered = ChunkFactory::new_chunk(schema, kRows);
        ASSERT_OK(filtered_scan->get_next(filtered.get()));
        ASSERT_EQ(std::size(selected_ids), filtered->num_rows());
        ASSERT_EQ(std::size(selected_ids), filtered_stats.late_materialize_rows);
        const auto* nullable = down_cast<const NullableColumn*>(filtered->get_column_raw_ptr_by_index(2));
        const auto* geo = down_cast<const GeoColumn*>(nullable->data_column_raw_ptr());
        ASSERT_EQ(GeoColumnDescriptor{descriptor}, geo->descriptor());
        ASSERT_EQ(full_geo->descriptor(), geo->descriptor());
        ASSERT_EQ(filtered->num_rows(), geo->size());
        ASSERT_EQ(geo->size(), nullable->null_column_data().size());
        ASSERT_TRUE(nullable->has_null());
        for (size_t i = 0; i < std::size(selected_ids); ++i) {
            const auto id = selected_ids[i];
            EXPECT_EQ(id, filtered->get_column_raw_ptr_by_index(0)->get(i).get_int32());
            EXPECT_EQ(id, full->get_column_raw_ptr_by_index(0)->get(id).get_int32());
            EXPECT_EQ(1, filtered->get_column_raw_ptr_by_index(1)->get(i).get_int32());
            EXPECT_EQ(full_geo->get_wkb(id), geo->get_wkb(i));
            EXPECT_EQ(full_nullable->null_column_data()[id], nullable->null_column_data()[i]);
            EXPECT_EQ(nulls[id], nullable->null_column_data()[i]);
            EXPECT_EQ(nulls[id] != 0, nullable->get(i).is_null());
            EXPECT_EQ(expected_wkb(id), geo->get_wkb(i));
        }
        filtered->reset();
        ASSERT_TRUE(filtered_scan->get_next(filtered.get()).is_end_of_file());
        EXPECT_EQ((std::vector<size_t>{3, 2}), batch_sizes);

        // Repeat a SQL NULL and a non-NULL value within the first v2 page.
        const rowid_t lookups[][3] = {{1, 1, 3}, {10, 10, 12}};
        for (const auto& rowids : lookups) {
            SCOPED_TRACE(rowids[0]);
            batch_sizes.clear();
            auto selected = full_nullable->clone_empty();
            ASSERT_OK(column->fetch_values_by_rowid(rowids, std::size(rowids), selected.get()));
            const auto* selected_null = down_cast<const NullableColumn*>(selected.get());
            const auto* selected_geo = down_cast<const GeoColumn*>(selected_null->data_column_raw_ptr());
            ASSERT_EQ(std::size(rowids), selected_geo->size());
            ASSERT_EQ(selected_geo->size(), selected_null->null_column_data().size());
            EXPECT_EQ(full_geo->descriptor(), selected_geo->descriptor());
            for (size_t i = 0; i < std::size(rowids); ++i) {
                const auto rowid = rowids[i];
                EXPECT_EQ(full_geo->get_wkb(rowid), selected_geo->get_wkb(i));
                EXPECT_EQ(full_nullable->null_column_data()[rowid], selected_null->null_column_data()[i]);
                EXPECT_EQ(nulls[rowid] != 0, selected_null->get(i).is_null());
                EXPECT_EQ(expected_wkb(rowid), selected_geo->get_wkb(i));
            }
            EXPECT_EQ((std::vector<size_t>{std::size(rowids)}), batch_sizes);
        }
    }
}

TEST_F(SegmentReaderWriterTest, nullable_geo_plain_adaptive_page_versions) {
    constexpr size_t kPageTarget = 4096;
    constexpr rowid_t kV1First = 10;
    constexpr rowid_t kV1Nulls = 8;
    constexpr rowid_t kV1Values = 8;
    constexpr rowid_t kLast = kV1First + kV1Nulls + kV1Values;
    const auto is_null = [](rowid_t rowid) {
        return rowid < kV1First - 1 || (rowid >= kV1First && rowid < kV1First + kV1Nulls);
    };
    std::string empty_line(1, '\1');
    put_fixed32_le(&empty_line, 2);
    put_fixed32_le(&empty_line, 0);
    std::string long_line(1, '\1');
    put_fixed32_le(&long_line, 2);
    put_fixed32_le(&long_line, 256);
    long_line.resize(empty_line.size() + 256 * 2 * sizeof(double), '\0');
    std::string point(21, '\0'); // Big-endian POINT (1 0).
    point[4] = 1;
    point[5] = 0x3f;
    point[6] = static_cast<char>(0xf0);

    // The long WKB closes each of the first two pages. The non-NULL run that
    // starts with EMPTY crosses from v1 to v2 at kLast.
    // V2 keeps the slices for masked rows. V1 stores only non-NULL values.
    std::vector<Slice> expected(kLast + 1, Slice(point));
    expected[kV1First - 1] = long_line;
    std::fill_n(expected.begin() + kV1First, kV1Nulls, Slice(""));
    expected[kV1First + kV1Nulls] = empty_line;
    expected[kLast - 1] = long_line;

    const GeoTypeDescriptor descriptors[] = {
            {GEO_LOGICAL_TYPE_GEOGRAPHY, GEO_EDGE_ALGORITHM_SPHERICAL, "OGC:CRS84", std::nullopt},
            {GEO_LOGICAL_TYPE_GEOMETRY, GEO_EDGE_ALGORITHM_PLANAR, "EPSG:3857", 3857},
    };
    for (const auto& descriptor : descriptors) {
        SCOPED_TRACE(descriptor.crs);
        const auto type = descriptor.logical_type == GEO_LOGICAL_TYPE_GEOGRAPHY ? TYPE_GEOGRAPHY : TYPE_GEOMETRY;
        auto tablet = std::make_shared<TabletSchema>();
        TabletColumn key(STORAGE_AGGREGATE_NONE, TYPE_INT, false, 0, sizeof(int32_t));
        key.set_name("key");
        key.set_is_key(true);
        tablet->append_column(key);
        TabletColumn value(STORAGE_AGGREGATE_NONE, type, true, 1, 0);
        value.set_name("geo");
        value.set_geo_descriptor(descriptor);
        value.set_zstd_compression_page_size(kPageTarget);
        tablet->append_column(value);
        const auto schema = ChunkHelper::convert_schema(tablet);
        auto src = ChunkFactory::new_chunk(schema, expected.size());
        auto* src_geo = down_cast<NullableColumn*>(src->get_column_raw_ptr_by_index(1));
        std::vector<rowid_t> all_rows;
        for (rowid_t i = 0; i < expected.size(); ++i) {
            all_rows.push_back(i);
            src->get_column_raw_ptr_by_index(0)->append_datum(Datum(static_cast<int32_t>(i)));
            src_geo->append_datum(Datum(expected[i].empty() ? Slice(point) : expected[i]));
            if (is_null(i)) {
                ASSERT_TRUE(src_geo->set_null(i));
            }
        }

        const auto filename = kSegmentDir + "/geo_adaptive_" + descriptor.crs;
        ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(filename));
        SegmentWriter writer(std::move(wfile), 0, tablet, {});
        ASSERT_OK(writer.init());
        ASSERT_OK(writer.append_chunk(*src));
        uint64_t file_size, index_size, footer_position;
        ASSERT_OK(writer.finalize(&file_size, &index_size, &footer_position));

        ASSIGN_OR_ABORT(auto segment, Segment::open(_fs, FileInfo{filename}, 0, tablet));
        ASSIGN_OR_ABORT(auto rfile, _fs->new_random_access_file(filename));
        const auto* reader_descriptor = segment->column(1)->geo_descriptor();
        ASSERT_NE(nullptr, reader_descriptor);
        EXPECT_EQ(descriptor, *reader_descriptor);
        EXPECT_NE(tablet->column(1).geo_descriptor(), reader_descriptor);

        SegmentFooterPB segment_footer;
        ASSERT_TRUE(Segment::parse_segment_footer(rfile.get(), &segment_footer, nullptr, nullptr).ok());
        TabletColumn missing_descriptor(STORAGE_AGGREGATE_NONE, type, true, 1, 0);
        const TabletColumn* incomplete_schema[] = {nullptr, &missing_descriptor};
        for (const auto* column : incomplete_schema) {
            auto meta = segment_footer.columns(1);
            ASSERT_TRUE(ColumnReader::create(&meta, segment.get(), column).status().is_invalid_argument());
        }
        auto int_meta = segment_footer.columns(0);
        ASSIGN_OR_ABORT(auto int_reader, ColumnReader::create(&int_meta, segment.get(), &value));
        EXPECT_EQ(nullptr, int_reader->geo_descriptor());

        OlapReaderStatistics stats;
        ColumnIteratorOptions col_opts;
        col_opts.stats = &stats;
        col_opts.read_file = rfile.get();
        col_opts.use_page_cache = false;
        ASSIGN_OR_ABORT(auto col, segment->new_column_iterator(tablet->column(1), nullptr));
        ASSERT_OK(col->init(col_opts));
        ASSERT_EQ(3, segment->column(1)->num_data_pages());
        const rowid_t starts[] = {0, kV1First, kLast};
        const size_t counts[] = {kV1First, kV1Nulls + kV1Values, 1};
        for (size_t i = 0; i < std::size(starts); ++i) {
            ASSERT_OK(col->seek_to_ordinal(starts[i]));
            auto* page = down_cast<ScalarColumnIterator*>(col.get())->get_current_page();
            PageHandle handle;
            Slice body;
            PageFooterPB footer;
            ASSERT_OK(col->get_column_reader()->read_page(col_opts, page->page_pointer(), &handle, &body, &footer));
            const auto& data = footer.data_page_footer();
            ASSERT_EQ(i == 1 ? 1 : 2, data.format_version());
            ASSERT_EQ(starts[i], data.first_ordinal());
            ASSERT_EQ(counts[i], data.num_values());
            ASSERT_EQ(i < 2, data.nullmap_size() != 0);
            if (i == 1) {
                const size_t data_size = body.size - data.nullmap_size();
                BinaryPlainPageDecoder<TYPE_GEOMETRY> decoder(Slice(body.data, data_size));
                ASSERT_OK(decoder.init());
                ASSERT_EQ(kV1Values, decoder.count());
                RleDecoder<bool> flags(reinterpret_cast<const uint8_t*>(body.data + data_size), data.nullmap_size(), 1);
                // Read the full runs, including any flags beyond the logical row count.
                bool is_null = false;
                EXPECT_EQ(kV1Nulls, flags.GetNextRun(&is_null, data.num_values() + 1));
                EXPECT_TRUE(is_null);
                EXPECT_EQ(decoder.count(), flags.GetNextRun(&is_null, data.num_values() + 1));
                EXPECT_FALSE(is_null);
                EXPECT_EQ(0, flags.GetNextRun(&is_null, 1));
                EXPECT_EQ(Slice(empty_line), decoder.string_at_index(0));
            }
        }

        const auto check_values = [&](const Column* column, const std::vector<rowid_t>& rowids) {
            const auto* nullable = down_cast<const NullableColumn*>(column);
            const auto* geo = down_cast<const GeoColumn*>(nullable->data_column_raw_ptr());
            ASSERT_EQ(descriptor, geo->descriptor().type);
            ASSERT_EQ(rowids.size(), geo->size());
            ASSERT_EQ(geo->size(), nullable->null_column_data().size());
            for (size_t i = 0; i < rowids.size(); ++i) {
                EXPECT_EQ(expected[rowids[i]], geo->get_wkb(i)) << rowids[i];
                EXPECT_EQ(is_null(rowids[i]), nullable->null_column_data()[i]) << rowids[i];
            }
        };

        SegmentReadOptions opts;
        opts.fs = _fs;
        opts.stats = &stats;
        opts.chunk_size = expected.size();
        opts.use_page_cache = false;
        ASSIGN_OR_ABORT(auto scan, segment->new_iterator(schema, opts));
        auto dst = ChunkFactory::new_chunk(schema, expected.size());
        ASSERT_OK(scan->get_next(dst.get()));
        ASSERT_EQ(expected.size(), dst->num_rows());
        for (rowid_t row : all_rows) {
            EXPECT_EQ(row, dst->get_column_raw_ptr_by_index(0)->get(row).get_int32());
        }
        check_values(dst->get_column_raw_ptr_by_index(1), all_rows);

        const std::vector<rowid_t> rowids = {
                0, kV1First - 1, kV1First + kV1Nulls - 1, kV1First + kV1Nulls, kLast - 2, kLast - 1, kLast};
        auto selected = src_geo->clone_empty();
        ASSERT_OK(col->fetch_values_by_rowid(rowids.data(), rowids.size(), selected.get()));
        check_values(selected.get(), rowids);
    }
}

TEST_F(SegmentReaderWriterTest, estimate_segment_size) {
    size_t num_rows_per_block = 10;

    std::shared_ptr<TabletSchema> tablet_schema = TabletSchemaHelper::create_tablet_schema(
            {create_int_key_pb(1), create_int_key_pb(2), create_int_key_pb(3), create_int_value_pb(4)}, 2);
    tablet_schema->_num_rows_per_row_block = 2;

    // segment write
    std::string dname = "/segment_write_size";
    ASSERT_OK(_fs->create_dir(dname));

    SegmentWriterOptions opts;
    opts.num_rows_per_block = num_rows_per_block;

    std::string fname = dname + "/int_case";
    ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(fname));
    SegmentWriter writer(std::move(wfile), 0, tablet_schema, opts);
    ASSERT_OK(writer.init());

    // 0, 1, 2, 3
    // 10, 11, 12, 13
    // 20, 21, 22, 23
    size_t nrows = 1048576;
    auto schema = ChunkHelper::convert_schema(tablet_schema);
    auto chunk = ChunkFactory::new_chunk(schema, nrows);
    for (size_t rid = 0; rid < nrows; ++rid) {
        auto cols = chunk->columns();
        for (int cid = 0; cid < tablet_schema->num_columns(); ++cid) {
            cols[cid]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(rid * 10 + cid)));
        }
    }
    ASSERT_OK(writer.append_chunk(*chunk));

    uint32_t segment_size = writer.estimate_segment_size();
    LOG(INFO) << "estimated segment sizes=" << segment_size;

    uint64_t file_size = 0;
    uint64_t index_size;
    uint64_t footer_position;
    ASSERT_OK(writer.finalize(&file_size, &index_size, &footer_position));

    file_size = _fs->get_file_size(fname).value();
    LOG(INFO) << "segment file size=" << file_size;

    ASSERT_NE(segment_size, 0);
}

TEST_F(SegmentReaderWriterTest, TestBloomFilterIndexUniqueModel) {
    std::shared_ptr<TabletSchema> schema =
            TabletSchemaHelper::create_tablet_schema({create_int_key_pb(1), create_int_key_pb(2), create_int_key_pb(3),
                                                      create_int_value_pb(4, "REPLACE", true, "", true)});

    // for not base segment
    SegmentWriterOptions opts1;
    shared_ptr<Segment> seg1;
    build_segment(opts1, schema, schema, 100, DefaultIntGenerator, &seg1);
    ASSERT_TRUE(seg1->column(3)->has_bloom_filter_index());

    // for base segment
    SegmentWriterOptions opts2;
    shared_ptr<Segment> seg2;
    build_segment(opts2, schema, schema, 100, DefaultIntGenerator, &seg2);
    ASSERT_TRUE(seg2->column(3)->has_bloom_filter_index());
}

TEST_F(SegmentReaderWriterTest, TestHorizontalWrite) {
    std::shared_ptr<TabletSchema> tablet_schema = TabletSchemaHelper::create_tablet_schema(
            {create_int_key_pb(1), create_int_key_pb(2), create_int_value_pb(3), create_int_value_pb(4)});

    SegmentWriterOptions opts;
    opts.num_rows_per_block = 10;

    std::string file_name = kSegmentDir + "/horizontal_write_case";
    ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(file_name));

    SegmentWriter writer(std::move(wfile), 0, tablet_schema, opts);
    ASSERT_OK(writer.init());

    int32_t chunk_size = config::vector_chunk_size;
    size_t num_rows = 10000;
    auto schema = ChunkHelper::convert_schema(tablet_schema);
    auto chunk = ChunkFactory::new_chunk(schema, chunk_size);
    for (auto i = 0; i < num_rows % chunk_size; ++i) {
        chunk->reset();
        auto cols = chunk->columns();
        for (auto j = 0; j < chunk_size && i * chunk_size + j < num_rows; ++j) {
            cols[0]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i * chunk_size + j)));
            cols[1]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i * chunk_size + j + 1)));
            cols[2]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i * chunk_size + j + 2)));
            cols[3]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i * chunk_size + j + 3)));
        }
        ASSERT_OK(writer.append_chunk(*chunk));
    }

    uint64_t file_size = 0;
    uint64_t index_size;
    uint64_t footer_position;
    ASSERT_OK(writer.finalize(&file_size, &index_size, &footer_position));

    auto segment = *Segment::open(_fs, FileInfo{file_name}, 0, tablet_schema);
    ASSERT_EQ(segment->num_rows(), num_rows);

    SegmentReadOptions seg_options;
    seg_options.fs = _fs;
    OlapReaderStatistics stats;
    seg_options.stats = &stats;
    auto res = segment->new_iterator(schema, seg_options);
    ASSERT_FALSE(res.status().is_end_of_file() || !res.ok() || res.value() == nullptr);
    const auto& seg_iterator = res.value();

    size_t count = 0;
    while (true) {
        chunk->reset();
        auto st = seg_iterator->get_next(chunk.get());
        if (st.is_end_of_file()) {
            break;
        }
        ASSERT_FALSE(!st.ok());
        for (auto i = 0; i < chunk->num_rows(); ++i) {
            EXPECT_EQ(count, chunk->get(i)[0].get_int32());
            EXPECT_EQ(count + 1, chunk->get(i)[1].get_int32());
            EXPECT_EQ(count + 2, chunk->get(i)[2].get_int32());
            EXPECT_EQ(count + 3, chunk->get(i)[3].get_int32());
            ++count;
        }
    }
    EXPECT_EQ(count, num_rows);

    // Test new_column_iterator
    {
        TabletColumn column;
        column.set_unique_id(5);
        column.set_type(LogicalType::TYPE_BIGINT);
        column.set_is_nullable(false);
        auto r = segment->new_column_iterator(column, nullptr);
        ASSERT_FALSE(r.ok());
        ASSERT_TRUE(r.status().is_not_found()) << r.status();
    }
    // Test new_column_iterator_or_default
    {
        TabletColumn column;
        column.set_unique_id(5);
        column.set_type(LogicalType::TYPE_BIGINT);
        column.set_is_nullable(false);

        auto r = segment->new_column_iterator_or_default(column, nullptr);
        ASSERT_FALSE(r.ok());

        column.set_is_nullable(true);
        r = segment->new_column_iterator_or_default(column, nullptr);
        ASSERT_TRUE(r.ok()) << r.status();

        column.set_is_nullable(false);
        column.set_default_value("10");
        r = segment->new_column_iterator_or_default(column, nullptr);
        ASSERT_TRUE(r.ok()) << r.status();
    }
    // test new_dcg_segment
    {
        auto ep = KeyCache::instance().create_plain_random_encryption_meta_pair().value();
        DeltaColumnGroup dcg;
        dcg.init(1, {{1}}, {"abc0.cols"}, {ep.encryption_meta});
        auto r = segment->new_dcg_segment(dcg, 0, nullptr);
        ASSERT_FALSE(r.ok());
    }
}

// NOLINTNEXTLINE
TEST_F(SegmentReaderWriterTest, TestVerticalWrite) {
    std::shared_ptr<TabletSchema> tablet_schema = TabletSchemaHelper::create_tablet_schema(
            {create_int_key_pb(1), create_int_key_pb(2), create_int_value_pb(3), create_int_value_pb(4)});

    SegmentWriterOptions opts;
    opts.num_rows_per_block = 10;

    std::string file_name = kSegmentDir + "/vertical_write_case";
    ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(file_name));

    SegmentWriter writer(std::move(wfile), 0, tablet_schema, opts);

    int32_t chunk_size = config::vector_chunk_size;
    size_t num_rows = 10000;
    uint64_t file_size = 0;
    uint64_t index_size = 0;

    {
        // col1 col2
        std::vector<uint32_t> column_indexes{0, 1};
        ASSERT_OK(writer.init(column_indexes, true));
        auto schema = ChunkHelper::convert_schema(tablet_schema, column_indexes);
        auto chunk = ChunkFactory::new_chunk(schema, chunk_size);
        for (auto i = 0; i < num_rows % chunk_size; ++i) {
            chunk->reset();
            auto cols = chunk->columns();
            for (auto j = 0; j < chunk_size && i * chunk_size + j < num_rows; ++j) {
                cols[0]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i * chunk_size + j)));
                cols[1]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i * chunk_size + j + 1)));
            }
            ASSERT_OK(writer.append_chunk(*chunk));
        }
        ASSERT_OK(writer.finalize_columns(&index_size));
    }

    {
        // col3
        std::vector<uint32_t> column_indexes{2};
        ASSERT_OK(writer.init(column_indexes, false));
        auto schema = ChunkHelper::convert_schema(tablet_schema, column_indexes);
        auto chunk = ChunkFactory::new_chunk(schema, chunk_size);
        for (auto i = 0; i < num_rows % chunk_size; ++i) {
            chunk->reset();
            auto cols = chunk->columns();
            for (auto j = 0; j < chunk_size && i * chunk_size + j < num_rows; ++j) {
                cols[0]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i * chunk_size + j + 2)));
            }
            ASSERT_OK(writer.append_chunk(*chunk));
        }
        ASSERT_OK(writer.finalize_columns(&index_size));
    }

    {
        // col4
        std::vector<uint32_t> column_indexes{3};
        ASSERT_OK(writer.init(column_indexes, false));
        auto schema = ChunkHelper::convert_schema(tablet_schema, column_indexes);
        auto chunk = ChunkFactory::new_chunk(schema, chunk_size);
        for (auto i = 0; i < num_rows % chunk_size; ++i) {
            chunk->reset();
            auto cols = chunk->columns();
            for (auto j = 0; j < chunk_size && i * chunk_size + j < num_rows; ++j) {
                cols[0]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i * chunk_size + j + 3)));
            }
            ASSERT_OK(writer.append_chunk(*chunk));
        }
        ASSERT_OK(writer.finalize_columns(&index_size));
    }

    ASSERT_OK(writer.finalize_footer(&file_size));

    auto segment = *Segment::open(_fs, FileInfo{file_name}, 0, tablet_schema);
    ASSERT_EQ(segment->num_rows(), num_rows);

    SegmentReadOptions seg_options;
    seg_options.fs = _fs;
    OlapReaderStatistics stats;
    seg_options.stats = &stats;
    auto schema = ChunkHelper::convert_schema(tablet_schema);
    auto res = segment->new_iterator(schema, seg_options);
    ASSERT_FALSE(res.status().is_end_of_file() || !res.ok() || res.value() == nullptr);
    const auto& seg_iterator = res.value();

    size_t count = 0;
    auto chunk = ChunkFactory::new_chunk(schema, chunk_size);
    while (true) {
        chunk->reset();
        auto st = seg_iterator->get_next(chunk.get());
        if (st.is_end_of_file()) {
            break;
        }
        ASSERT_FALSE(!st.ok());
        for (auto i = 0; i < chunk->num_rows(); ++i) {
            EXPECT_EQ(count, chunk->get(i)[0].get_int32());
            EXPECT_EQ(count + 1, chunk->get(i)[1].get_int32());
            EXPECT_EQ(count + 2, chunk->get(i)[2].get_int32());
            EXPECT_EQ(count + 3, chunk->get(i)[3].get_int32());
            ++count;
        }
    }
    EXPECT_EQ(count, num_rows);
}

TEST_F(SegmentReaderWriterTest, TestReadMultipleTypesColumn) {
    std::string s1("abcdefghijklmnopqrstuvwxyz");
    std::string s2("bbcdefghijklmnopqrstuvwxyz");
    std::string s3("cbcdefghijklmnopqrstuvwxyz");
    std::string s4("dbcdefghijklmnopqrstuvwxyz");
    std::string s5("ebcdefghijklmnopqrstuvwxyz");
    std::string s6("fbcdefghijklmnopqrstuvwxyz");
    std::string s7("gbcdefghijklmnopqrstuvwxyz");
    std::string s8("hbcdefghijklmnopqrstuvwxyz");
    std::vector<Slice> data_strs{s1, s2, s3, s4, s5, s6, s7, s8};

    ColumnPB c1 = create_int_key_pb(1);
    ColumnPB c2 = create_int_key_pb(2);
    ColumnPB c3 = create_with_default_value_pb("VARCHAR", "");
    c3.set_length(65535);

    std::shared_ptr<TabletSchema> tablet_schema = TabletSchemaHelper::create_tablet_schema({c1, c2, c3});

    SegmentWriterOptions opts;
    opts.num_rows_per_block = 10;

    std::string file_name = kSegmentDir + "/read_multiple_types_column";
    ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(file_name));

    SegmentWriter writer(std::move(wfile), 0, tablet_schema, opts);

    int32_t chunk_size = config::vector_chunk_size;
    size_t num_rows = 10000;
    uint64_t file_size = 0;
    uint64_t index_size = 0;

    {
        // col1 col2
        std::vector<uint32_t> column_indexes{0, 1};
        ASSERT_OK(writer.init(column_indexes, true));
        auto schema = ChunkHelper::convert_schema(tablet_schema, column_indexes);
        auto chunk = ChunkFactory::new_chunk(schema, chunk_size);
        for (auto i = 0; i < num_rows % chunk_size; ++i) {
            chunk->reset();
            auto cols = chunk->columns();
            for (auto j = 0; j < chunk_size && i * chunk_size + j < num_rows; ++j) {
                cols[0]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i * chunk_size + j)));
                cols[1]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i * chunk_size + j + 1)));
            }
            ASSERT_OK(writer.append_chunk(*chunk));
        }
        ASSERT_OK(writer.finalize_columns(&index_size));
    }

    {
        // col3
        std::vector<uint32_t> column_indexes{2};
        ASSERT_OK(writer.init(column_indexes, false));
        auto schema = ChunkHelper::convert_schema(tablet_schema, column_indexes);
        auto chunk = ChunkFactory::new_chunk(schema, chunk_size);
        for (auto i = 0; i < num_rows % chunk_size; ++i) {
            chunk->reset();
            auto cols = chunk->columns();
            for (auto j = 0; j < chunk_size && i * chunk_size + j < num_rows; ++j) {
                cols[0]->as_mutable_ptr()->append_datum(Datum(data_strs[j % 8]));
            }
            ASSERT_OK(writer.append_chunk(*chunk));
        }
        ASSERT_OK(writer.finalize_columns(&index_size));
    }

    ASSERT_OK(writer.finalize_footer(&file_size));
    auto segment = *Segment::open(_fs, FileInfo{file_name}, 0, tablet_schema);
    ASSERT_EQ(segment->num_rows(), num_rows);

    SegmentReadOptions seg_options;
    seg_options.fs = _fs;
    OlapReaderStatistics stats;
    seg_options.stats = &stats;
    auto schema = ChunkHelper::convert_schema(tablet_schema);
    auto res = segment->new_iterator(schema, seg_options);
    ASSERT_FALSE(res.status().is_end_of_file() || !res.ok() || res.value() == nullptr);
    const auto& seg_iterator = res.value();

    size_t count = 0;
    auto chunk = ChunkFactory::new_chunk(schema, chunk_size);
    while (true) {
        chunk->reset();
        auto st = seg_iterator->get_next(chunk.get());
        if (st.is_end_of_file()) {
            break;
        }
        ASSERT_FALSE(!st.ok());
        for (auto i = 0; i < chunk->num_rows(); ++i) {
            EXPECT_EQ(count, chunk->get(i)[0].get_int32());
            EXPECT_EQ(count + 1, chunk->get(i)[1].get_int32());
            EXPECT_EQ(data_strs[i % 8].to_string(), chunk->get(i)[2].get_slice().to_string());
            ++count;
        }
    }
    EXPECT_EQ(count, num_rows);
}

TEST_F(SegmentReaderWriterTest, TestTypeConversion) {
    auto tablet_schema = std::shared_ptr<TabletSchema>{
            TabletSchemaHelper::create_tablet_schema({create_int_key_pb(0), create_int_value_pb(1)})};
    auto opts = SegmentWriterOptions{};
    opts.num_rows_per_block = 10;
    auto file_name = kSegmentDir + "/type_conversion_cast";
    ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(file_name));

    SegmentWriter writer(std::move(wfile), 0, tablet_schema, opts);
    ASSERT_OK(writer.init());

    auto chunk_size = std::max<int32_t>(10, config::vector_chunk_size);
    auto num_rows = chunk_size * 2;
    auto write_schema = ChunkHelper::convert_schema(tablet_schema);
    auto chunk = ChunkFactory::new_chunk(write_schema, chunk_size);
    for (auto i = 0; i < num_rows / chunk_size; ++i) {
        chunk->reset();
        auto cols = chunk->columns();
        for (auto j = 0; j < chunk_size; ++j) {
            cols[0]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i * chunk_size + j)));
            cols[1]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i * chunk_size + j + 1)));
        }
        ASSERT_OK(writer.append_chunk(*chunk));
    }

    auto file_size = uint64_t{0};
    auto index_size = uint64_t{0};
    auto footer_position = uint64_t{0};
    ASSERT_OK(writer.finalize(&file_size, &index_size, &footer_position));

    auto segment = *Segment::open(_fs, FileInfo{file_name}, 0, tablet_schema);
    ASSERT_EQ(segment->num_rows(), num_rows);

    auto tablet_schema_for_read = std::shared_ptr<TabletSchema>{
            TabletSchemaHelper::create_tablet_schema({create_int_key_pb(0), create_bigint_value_pb(1)})};
    auto read_schema = ChunkHelper::convert_schema(tablet_schema_for_read);
    // full scan
    {
        auto count = 0;
        auto c1_type_info = get_type_info(LogicalType::TYPE_BIGINT);
        auto stats = OlapReaderStatistics{};
        auto seg_options = SegmentReadOptions{};
        auto read_chunk = ChunkFactory::new_chunk(read_schema, chunk_size);
        seg_options.fs = _fs;
        seg_options.stats = &stats;
        seg_options.tablet_schema = tablet_schema_for_read;
        ASSIGN_OR_ABORT(auto seg_iter, segment->new_iterator(read_schema, seg_options));
        while (true) {
            read_chunk->reset();
            auto st = seg_iter->get_next(read_chunk.get());
            if (st.is_end_of_file()) {
                break;
            }
            ASSERT_OK(st);
            for (auto i = 0; i < read_chunk->num_rows(); ++i) {
                EXPECT_EQ(count, read_chunk->get(i)[0].get_int32());
                EXPECT_EQ(count + 1, read_chunk->get(i)[1].get_int64());
                ++count;
            }
        }
        EXPECT_EQ(count, num_rows);
    }
    // With predicate
    {
        auto c1_type_info = get_type_info(LogicalType::TYPE_BIGINT);
        auto predicate = new_column_eq_predicate(c1_type_info, 1, "10");
        auto guard = std::unique_ptr<ColumnPredicate>{predicate};
        auto pred_root = PredicateAndNode{};
        pred_root.add_child(PredicateColumnNode{predicate});
        auto stats = OlapReaderStatistics{};
        auto seg_options = SegmentReadOptions{};
        auto read_chunk = ChunkFactory::new_chunk(read_schema, chunk_size);
        seg_options.fs = _fs;
        seg_options.stats = &stats;
        seg_options.tablet_schema = tablet_schema_for_read;
        seg_options.pred_tree = PredicateTree::create(std::move(pred_root));
        seg_options.pred_tree_for_zone_map = seg_options.pred_tree;
        ASSIGN_OR_ABORT(auto seg_iter, segment->new_iterator(read_schema, seg_options));
        ASSERT_OK(seg_iter->get_next(read_chunk.get()));
        EXPECT_EQ(1, read_chunk->num_rows());
        EXPECT_EQ(9, read_chunk->get(0)[0].get_int32());
        EXPECT_EQ(10, read_chunk->get(0)[1].get_int64());
    }
}

// A Segment builds its column readers from the schema it was constructed with, so a column that the
// construction schema omits is unreachable even when the footer carries it: the read falls back to
// the column's default value with no error. This is why any cache shared between readers must only
// ever hold Segments built from the full tablet schema -- see the `allow_segment_cache` argument in
// lake::UpdateManager::get_column_values.
TEST_F(SegmentReaderWriterTest, TestNarrowConstructionSchemaHidesColumnPresentInFooter) {
    auto full_schema = std::shared_ptr<TabletSchema>{TabletSchemaHelper::create_tablet_schema(
            {create_int_key_pb(0), create_int_value_pb(1),
             create_int_value_pb(2, "SUM", /*is_nullable=*/true, /*default_value=*/"77")})};
    // Same file, opened through a schema that stops at column 1.
    auto narrow_schema = std::shared_ptr<TabletSchema>{
            TabletSchemaHelper::create_tablet_schema({create_int_key_pb(0), create_int_value_pb(1)})};

    SegmentWriterOptions opts;
    opts.num_rows_per_block = 10;
    constexpr size_t kNumRows = 20;

    // DefaultIntGenerator writes column c of row r as r * 10 + c, so column 2 holds 2, 12, 22 -- well
    // away from the default value the read must not fall back to.
    std::shared_ptr<Segment> narrow_segment;
    build_segment(opts, full_schema, narrow_schema, kNumRows, DefaultIntGenerator, &narrow_segment);

    ColumnIteratorOptions iter_opts;
    OlapReaderStatistics stats;
    iter_opts.stats = &stats;
    ASSIGN_OR_ABORT(auto read_file, _fs->new_random_access_file(narrow_segment->file_name()));
    iter_opts.read_file = read_file.get();
    const std::vector<rowid_t> rowids{0, 1, 2};

    auto read_column_2 = [&](Segment* segment) {
        auto read_schema = ChunkHelper::convert_schema(full_schema, std::vector<ColumnId>{2});
        auto values = ChunkFactory::column_from_field(*read_schema.field(0).get())->clone_empty();
        auto iter = segment->new_column_iterator_or_default(full_schema->column(2), nullptr);
        CHECK(iter.ok()) << iter.status();
        CHECK(iter.value()->init(iter_opts).ok());
        CHECK(iter.value()->fetch_values_by_rowid(rowids.data(), rowids.size(), values.get()).ok());
        std::vector<int32_t> out;
        for (size_t i = 0; i < values->size(); ++i) {
            out.push_back(values->get(i).get_int32());
        }
        return out;
    };

    // Column 1 is in the construction schema, so it reads through to the stored data.
    {
        auto read_schema = ChunkHelper::convert_schema(full_schema, std::vector<ColumnId>{1});
        auto values = ChunkFactory::column_from_field(*read_schema.field(0).get())->clone_empty();
        ASSIGN_OR_ABORT(auto iter, narrow_segment->new_column_iterator_or_default(full_schema->column(1), nullptr));
        ASSERT_OK(iter->init(iter_opts));
        ASSERT_OK(iter->fetch_values_by_rowid(rowids.data(), rowids.size(), values.get()));
        ASSERT_EQ(rowids.size(), values->size());
        for (size_t i = 0; i < rowids.size(); ++i) {
            EXPECT_EQ(static_cast<int32_t>(rowids[i] * 10 + 1), values->get(i).get_int32());
        }
    }

    // Column 2 is not, so the same file silently yields its default value instead of 2, 12, 22.
    EXPECT_EQ(std::vector<int32_t>({77, 77, 77}), read_column_2(narrow_segment.get()));

    // Opened through the full schema the same file returns the stored values.
    ASSIGN_OR_ABORT(auto full_segment, Segment::open(_fs, FileInfo{narrow_segment->file_name()}, 0, full_schema));
    EXPECT_EQ(std::vector<int32_t>({2, 12, 22}), read_column_2(full_segment.get()));
}

TEST_F(SegmentReaderWriterTest, TestCheckColumnUniqueIdUniqueness) {
    std::shared_ptr<TabletSchema> tablet_schema = TabletSchemaHelper::create_tablet_schema();

    SegmentWriterOptions opts;
    shared_ptr<Segment> res;

    PFailPointTriggerMode trigger_mode;
    trigger_mode.set_mode(FailPointTriggerModeType::ENABLE);
    auto fp = starrocks::failpoint::FailPointRegistry::GetInstance()->get("ingest_duplicate_column_unique_id");
    fp->setMode(trigger_mode);
    // The failpoint is process-global, so turn it back off on every exit path: left enabled, it makes
    // every later Segment::open() in the test binary fail with "Duplicate column id found in tablet
    // schema".
    DeferOp disable_fp([&]() {
        PFailPointTriggerMode disable_mode;
        disable_mode.set_mode(FailPointTriggerModeType::DISABLE);
        fp->setMode(disable_mode);
    });

    static int seg_id = 0;
    std::string filename = strings::Substitute("$0/seg_$1.dat", kSegmentDir, seg_id++);
    ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(filename));
    SegmentWriter writer(std::move(wfile), 0, tablet_schema, opts);
    ASSERT_OK(writer.init());

    auto schema = ChunkHelper::convert_schema(tablet_schema);
    auto chunk = ChunkFactory::new_chunk(schema, 100);
    for (size_t rid = 0; rid < 100; ++rid) {
        auto cols = chunk->columns();
        for (int cid = 0; cid < tablet_schema->num_columns(); ++cid) {
            int row_block_id = rid / opts.num_rows_per_block;
            cols[cid]->as_mutable_ptr()->append_datum(DefaultIntGenerator(rid, cid, row_block_id));
        }
    }
    ASSERT_OK(writer.append_chunk(*chunk));

    uint64_t file_size, index_size, footer_position;
    ASSERT_OK(writer.finalize(&file_size, &index_size, &footer_position));
    auto result = Segment::open(_fs, FileInfo{filename}, 0, tablet_schema);
    ASSERT_TRUE(!result.ok());

    const auto& st = result.status();
    EXPECT_EQ(st.code(), TStatusCode::INTERNAL_ERROR)
            << "Expected InternalError, got: " << st.code() << ", message: " << st.message();
    EXPECT_EQ(st.message(), "Duplicate column id found in tablet schema")
            << "Error message should indicate duplicate column id in tablet schema.";
}

<<<<<<< HEAD
=======
// lake_segment_footer_read_corruption reports Corruption for a footer that was read and parsed fine.
// With the heal switched off (and a memory file is no starlet file, so the drop would report
// NotSupported anyway) the open fails with the injected error; once disarmed the same segment opens.
// The drop + single re-read only works on a starlet file, so the recovery is verified on a
// shared-data cluster.
TEST_F(SegmentReaderWriterTest, TestSegmentFooterReadCorruptionFailPoint) {
    const bool old_clear_corrupted_cache_data = config::lake_clear_corrupted_cache_data;
    config::lake_clear_corrupted_cache_data = false;
    DeferOp restore([&] { config::lake_clear_corrupted_cache_data = old_clear_corrupted_cache_data; });

    std::shared_ptr<TabletSchema> tablet_schema = TabletSchemaHelper::create_tablet_schema();
    SegmentWriterOptions opts;
    static int seg_id = 0;
    std::string filename = strings::Substitute("$0/footer_fp_seg_$1.dat", kSegmentDir, seg_id++);
    ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(filename));
    SegmentWriter writer(std::move(wfile), 0, tablet_schema, opts);
    ASSERT_OK(writer.init());
    auto schema = ChunkHelper::convert_schema(tablet_schema);
    auto chunk = ChunkFactory::new_chunk(schema, 100);
    for (size_t rid = 0; rid < 100; ++rid) {
        auto cols = chunk->columns();
        for (int cid = 0; cid < tablet_schema->num_columns(); ++cid) {
            int row_block_id = rid / opts.num_rows_per_block;
            cols[cid]->as_mutable_ptr()->append_datum(DefaultIntGenerator(rid, cid, row_block_id));
        }
    }
    ASSERT_OK(writer.append_chunk(*chunk));
    uint64_t file_size, index_size, footer_position;
    ASSERT_OK(writer.finalize(&file_size, &index_size, &footer_position));

    {
        ScopedFailPointArm arm("lake_segment_footer_read_corruption");
        auto result = Segment::open(_fs, FileInfo{filename}, 0, tablet_schema);
        ASSERT_TRUE(result.status().is_corruption()) << result.status();
        EXPECT_TRUE(result.status().message().find("lake_segment_footer_read_corruption") != std::string::npos)
                << result.status();
    }
    ASSIGN_OR_ABORT(auto segment, Segment::open(_fs, FileInfo{filename}, 0, tablet_schema));
    EXPECT_EQ(100u, segment->num_rows());
}

// A predicate on a virtual column (_tablet_id_, _row_id_, ...) must not be served the bitmap index
// of an unrelated real column. cid_2_ucid in SegmentIterator::_apply_bitmap_index() deliberately
// skips virtual columns, but the resulting miss used to be looked up with operator[], which inserts
// and returns unique id 0 -- a REAL column's id, since the first column of a table gets uid 0. The
// virtual-column predicate then received that column's bitmap index while read_file stayed nullptr
// (a virtual column has no entry in _column_files), and the dictionary seek aborted the BE on
// `Check failed: 'read_file' Must be non nullptr` in PageIO.
TEST_F(SegmentReaderWriterTest, TestVirtualColumnPredicateGetsNoBitmapIndex) {
    // Column unique id 0 owns a bitmap index: exactly the id an unmatched virtual column resolved to.
    std::shared_ptr<TabletSchema> tablet_schema = TabletSchemaHelper::create_tablet_schema(
            {create_int_key_pb(0, /*is_nullable=*/false, /*is_bf_column=*/false, /*has_bitmap_index=*/true),
             create_int_value_pb(1)});

    // The row count has to clear the bitmap selectivity gate: BitmapIndexSeeker skips a bitmap index
    // unless selected * 1000 <= cardinality * config::bitmap_max_filter_ratio (default 1). With one
    // distinct value per row, 2000 rows make a single-value lookup pass that gate, so the assertion
    // below really proves the real column's index is used. (The crash this test guards against
    // happens in seek_dictionary, i.e. before that gate, and needs no particular row count.)
    constexpr int kNumRows = 2000;
    constexpr int64_t kTabletId = 776655;

    SegmentWriterOptions opts;
    opts.num_rows_per_block = 10;
    const auto file_name = kSegmentDir + "/virtual_column_bitmap_index";
    ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(file_name));
    SegmentWriter writer(std::move(wfile), 0, tablet_schema, opts);
    ASSERT_OK(writer.init());

    auto write_schema = ChunkHelper::convert_schema(tablet_schema);
    auto chunk = ChunkFactory::new_chunk(write_schema, kNumRows);
    for (int i = 0; i < kNumRows; ++i) {
        auto cols = chunk->columns();
        cols[0]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i)));
        cols[1]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i + 1)));
    }
    ASSERT_OK(writer.append_chunk(*chunk));
    uint64_t file_size = 0;
    uint64_t index_size = 0;
    uint64_t footer_position = 0;
    ASSERT_OK(writer.finalize(&file_size, &index_size, &footer_position));

    ASSIGN_OR_ABORT(auto segment, Segment::open(_fs, FileInfo{file_name}, 0, tablet_schema));
    ASSERT_EQ(kNumRows, segment->num_rows());

    ASSIGN_OR_ABORT(auto read_tablet_schema, extend_schema_by_virtual_columns(tablet_schema));
    ColumnId tablet_id_cid = 0;
    for (size_t i = 0; i < read_tablet_schema->num_columns(); ++i) {
        if (read_tablet_schema->column(i).name() == PlanNodesConstants().TABLET_ID_COLUMN_NAME) {
            tablet_id_cid = static_cast<ColumnId>(i);
        }
    }
    ASSERT_GE(tablet_id_cid, 2u) << "_tablet_id_ must be appended after the two real columns";
    auto read_schema = ChunkHelper::convert_schema(read_tablet_schema, {0, 1, tablet_id_cid});

    auto scan = [&](ColumnPredicate* predicate, int64_t* bitmap_filtered) -> StatusOr<int64_t> {
        OlapReaderStatistics stats;
        SegmentReadOptions seg_options;
        PredicateAndNode pred_root;
        pred_root.add_child(PredicateColumnNode{predicate});
        seg_options.fs = _fs;
        seg_options.stats = &stats;
        seg_options.tablet_id = kTabletId;
        seg_options.tablet_schema = read_tablet_schema;
        seg_options.pred_tree = PredicateTree::create(std::move(pred_root));
        ASSIGN_OR_RETURN(auto seg_iter, segment->new_iterator(read_schema, seg_options));
        auto read_chunk = ChunkFactory::new_chunk(read_schema, kNumRows);
        int64_t count = 0;
        while (true) {
            read_chunk->reset();
            auto st = seg_iter->get_next(read_chunk.get());
            if (st.is_end_of_file()) {
                break;
            }
            RETURN_IF_ERROR(st);
            count += read_chunk->num_rows();
        }
        *bitmap_filtered = stats.rows_bitmap_index_filtered;
        return count;
    };

    // Guard the guard: the bitmap index really is written for the real column and really is used,
    // otherwise a predicate on the virtual column could never have reached it.
    {
        auto predicate = new_column_eq_predicate(get_type_info(LogicalType::TYPE_INT), 0, "5");
        auto pred_guard = std::unique_ptr<ColumnPredicate>{predicate};
        int64_t bitmap_filtered = 0;
        ASSIGN_OR_ABORT(auto rows, scan(predicate, &bitmap_filtered));
        EXPECT_EQ(1, rows);
        EXPECT_GT(bitmap_filtered, 0) << "the real column's bitmap index was not exercised";
    }

    // This is the case that used to abort the BE. The predicate must be evaluated against the
    // virtual column's values instead of against a foreign bitmap index, and every row of the
    // segment carries the tablet id.
    {
        const auto operand = std::to_string(kTabletId);
        auto predicate = new_column_eq_predicate(get_type_info(LogicalType::TYPE_BIGINT), tablet_id_cid, operand);
        auto pred_guard = std::unique_ptr<ColumnPredicate>{predicate};
        int64_t bitmap_filtered = 0;
        ASSIGN_OR_ABORT(auto rows, scan(predicate, &bitmap_filtered));
        EXPECT_EQ(kNumRows, rows);
        EXPECT_EQ(0, bitmap_filtered) << "a virtual column must not be pruned by any bitmap index";
    }

    // ... and a tablet id that does not belong to this segment keeps no row at all.
    {
        const auto operand = std::to_string(kTabletId + 1);
        auto predicate = new_column_eq_predicate(get_type_info(LogicalType::TYPE_BIGINT), tablet_id_cid, operand);
        auto pred_guard = std::unique_ptr<ColumnPredicate>{predicate};
        int64_t bitmap_filtered = 0;
        ASSIGN_OR_ABORT(auto rows, scan(predicate, &bitmap_filtered));
        EXPECT_EQ(0, rows);
        EXPECT_EQ(0, bitmap_filtered) << "a virtual column must not be pruned by any bitmap index";
    }
}

// Sum of mem_usage() over the segment's column readers, computed by walking them, as
// Segment::_column_index_mem_usage() did before it kept a running total.
static size_t walk_column_readers_mem_usage(const Segment& segment) {
    size_t size = 0;
    for (const auto& [uid, reader] : segment._column_readers) {
        size += reader->mem_usage();
    }
    return size;
}

// Loads every index of |reader| and of its sub-column readers one at a time, and checks after each load that the
// segment's running total still equals the walk.
static void load_indexes_and_check_mem_usage(const Segment& segment, ColumnReader* reader,
                                             const IndexReadOptions& opts) {
    const std::vector<std::function<Status()>> loads{
            [&] { return reader->load_ordinal_index(opts); },
            [&] { return reader->_load_zonemap_index(opts); },
            [&] { return reader->_load_bitmap_index(opts); },
            [&] { return reader->_load_bloom_filter_index(opts); },
    };
    for (const auto& load : loads) {
        ASSERT_OK(load());
        EXPECT_EQ(walk_column_readers_mem_usage(segment), segment._column_index_mem_usage()) << reader->name();
    }
    if (reader->sub_readers() != nullptr) {
        for (const auto& sub_reader : *reader->sub_readers()) {
            load_indexes_and_check_mem_usage(segment, sub_reader.get(), opts);
        }
    }
}

// Segment::mem_usage() adds up what its column readers report instead of walking them on every call: the segment
// counts a reader once when it takes it, and the reader reports each later change of its own mem_usage(). The total
// must stay equal to the walk after the footer is opened, after a scan loads the ordinal indexes, and after every
// other kind of index loads, sub-column readers included.
TEST_F(SegmentReaderWriterTest, TestColumnReadersMemUsageFollowsIndexLoads) {
    // k: INT key with a zone map, a bloom filter and a bitmap index; v: VARCHAR; a: ARRAY<INT>, whose ordinal
    // indexes belong to its sub-column readers.
    TabletSchemaPB schema_pb;
    schema_pb.set_keys_type(DUP_KEYS);
    schema_pb.set_num_short_key_columns(1);
    schema_pb.set_num_rows_per_row_block(1024);
    *schema_pb.add_column() =
            create_int_key_pb(1, /*is_nullable=*/true, /*is_bf_column=*/true, /*has_bitmap_index=*/true);
    ColumnPB* v = schema_pb.add_column();
    v->set_unique_id(2);
    v->set_name("v");
    v->set_type("VARCHAR");
    v->set_is_key(false);
    v->set_is_nullable(true);
    v->set_length(64);
    v->set_aggregation("NONE");
    ColumnPB* a = schema_pb.add_column();
    a->set_unique_id(3);
    a->set_name("a");
    a->set_type("ARRAY");
    a->set_is_key(false);
    a->set_is_nullable(true);
    a->set_length(24);
    a->set_aggregation("NONE");
    ColumnPB* element = a->add_children_columns();
    element->set_unique_id(4);
    element->set_name("element");
    element->set_type("INT");
    element->set_is_key(false);
    element->set_is_nullable(true);
    element->set_length(4);
    element->set_aggregation("NONE");
    auto tablet_schema = TabletSchema::create(schema_pb);

    constexpr size_t kRows = 4096;
    const std::string file_name = kSegmentDir + "/column_readers_mem_usage";
    {
        ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(file_name));
        SegmentWriterOptions opts;
        SegmentWriter writer(std::move(wfile), 0, tablet_schema, opts);
        ASSERT_OK(writer.init());
        auto chunk = ChunkFactory::new_chunk(ChunkHelper::convert_schema(tablet_schema), kRows);
        auto cols = chunk->columns();
        for (size_t i = 0; i < kRows; ++i) {
            const auto row = static_cast<int32_t>(i);
            cols[0]->as_mutable_ptr()->append_datum(Datum(row));
            const std::string value = strings::Substitute("value_$0", row % 97);
            cols[1]->as_mutable_ptr()->append_datum(Datum(Slice(value)));
            cols[2]->as_mutable_ptr()->append_datum(Datum(DatumArray{Datum(row), Datum(row + 1)}));
        }
        ASSERT_OK(writer.append_chunk(*chunk));
        uint64_t file_size = 0, index_size = 0, footer_position = 0;
        ASSERT_OK(writer.finalize(&file_size, &index_size, &footer_position));
    }

    ASSIGN_OR_ABORT(auto segment, Segment::open(_fs, FileInfo{file_name}, 0, tablet_schema));
    ASSERT_EQ(kRows, segment->num_rows());
    ASSERT_EQ(3, segment->_column_readers.size());
    ASSERT_NE(nullptr, segment->column_with_uid(3)->sub_readers());

    const size_t opened = walk_column_readers_mem_usage(*segment);
    EXPECT_EQ(opened, segment->_column_index_mem_usage());
    EXPECT_EQ(segment->_basic_info_mem_usage() + segment->_loaded_key_index_mem_usage.load() + opened,
              segment->mem_usage());

    // A full scan loads the ordinal indexes through the iterator init, with the cache size updated in batch mode.
    {
        auto schema = ChunkHelper::convert_schema(tablet_schema);
        SegmentReadOptions read_opts;
        read_opts.fs = _fs;
        OlapReaderStatistics stats;
        read_opts.stats = &stats;
        ASSIGN_OR_ABORT(auto iter, segment->new_iterator(schema, read_opts));
        auto read_chunk = ChunkFactory::new_chunk(schema, 1024);
        size_t rows = 0;
        while (true) {
            read_chunk->reset();
            auto st = iter->get_next(read_chunk.get());
            if (st.is_end_of_file()) {
                break;
            }
            ASSERT_OK(st);
            rows += read_chunk->num_rows();
        }
        ASSERT_EQ(kRows, rows);
    }
    EXPECT_TRUE(segment->column_with_uid(1)->has_loaded_ordinal_index());
    EXPECT_TRUE(segment->column_with_uid(2)->has_loaded_ordinal_index());
    const size_t scanned = walk_column_readers_mem_usage(*segment);
    // Otherwise the check below would hold even if no reader reported its load.
    EXPECT_NE(opened, scanned);
    EXPECT_EQ(scanned, segment->_column_index_mem_usage());

    // Then every index the scan did not need, such as k's zone map, bitmap index and bloom filter.
    ASSIGN_OR_ABORT(auto rfile, _fs->new_random_access_file(file_name));
    OlapReaderStatistics index_stats;
    IndexReadOptions index_opts;
    index_opts.read_file = rfile.get();
    index_opts.stats = &index_stats;
    for (const auto& [uid, reader] : segment->_column_readers) {
        load_indexes_and_check_mem_usage(*segment, reader.get(), index_opts);
    }
    const auto* k = segment->column_with_uid(1);
    EXPECT_TRUE(k->has_loaded_zone_map_index());
    EXPECT_TRUE(k->_bitmap_index->loaded());
    EXPECT_TRUE(k->_bloom_filter_index->loaded());
    EXPECT_EQ(segment->_basic_info_mem_usage() + segment->_loaded_key_index_mem_usage.load() +
                      walk_column_readers_mem_usage(*segment),
              segment->mem_usage());
}

>>>>>>> 3c0be23c924... [BugFix][RB-2128] Keep a running total of a segment's column reader memory (#71703)
} // namespace starrocks
