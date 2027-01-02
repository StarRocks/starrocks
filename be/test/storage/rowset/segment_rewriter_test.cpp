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

#include "storage/rowset/segment_rewriter.h"

#include <gtest/gtest.h>

#include <functional>
#include <iostream>
<<<<<<< HEAD
=======
#include <map>
>>>>>>> 433c7acc8b9 ([BugFix][RB-2877] Read a CHAR column default without its zero padding (#75209))
#include <string>

#include "base/testutil/assert.h"
#include "column/chunk_factory.h"
#include "column/datum_tuple.h"
#include "column/fixed_length_column.h"
#include "column/json_column.h"
#include "common/config_exec_fwd.h"
#include "common/logging.h"
#include "fs/fs_factory.h"
#include "fs/fs_util.h"
#include "gen_cpp/olap_file.pb.h"
#include "platform/key_cache.h"
#include "runtime/mem_pool.h"
#include "runtime/mem_tracker.h"
#include "storage/chunk_helper.h"
#include "storage/olap_common.h"
#include "storage/rowset/column_iterator.h"
#include "storage/rowset/column_reader.h"
#include "storage/rowset/segment.h"
#include "storage/rowset/segment_file_info.h"
#include "storage/rowset/segment_options.h"
#include "storage/rowset/segment_writer.h"
#include "storage/tablet_schema.h"
#include "storage/tablet_schema_helper.h"
#include "storage_primitive/chunk_iterator.h"
#include "storage_primitive/flat_json_config.h"
#include "types/json_value.h"

namespace starrocks {

using std::string;
using std::shared_ptr;

using std::vector;

class SegmentRewriterTest : public ::testing::Test {
protected:
    void SetUp() override {
        _fs = FileSystemFactory::CreateSharedFromString("posix://").value();
        ASSERT_OK(_fs->create_dir_recursive(kSegmentDir));
    }

    void TearDown() override { ASSERT_TRUE(fs::remove_all(kSegmentDir).ok()); }

    const std::string kSegmentDir = "./segment_rewriter_test";

    std::shared_ptr<FileSystem> _fs;
};

// Direct coverage for the owned-only rewrite, pinning the two things it is easy to get wrong and
// that an end-to-end publish test reports only as a hang or a wrong row count.
//
// |owned| and the resolved columns are indexed by the rows the publish ITERATOR EMITTED, not by the
// source segment: a rowid-narrowed read starts partway in, which |emitted_rowid_base| carries, and
// the resolved columns have one entry per emitted row -- owned or not -- because the partial-update
// state resolves an old value for every row it reads and ownership only decides what enters the
// index. So the mask must be applied to BOTH halves, and source rows outside the emitted run belong
// to no one here and go too.
TEST_F(SegmentRewriterTest, rewrite_owned_only_drops_the_unowned_rows) {
    std::shared_ptr<TabletSchema> partial_tablet_schema =
            TabletSchemaHelper::create_tablet_schema({create_int_key_pb(1), create_int_value_pb(4)});
    std::shared_ptr<TabletSchema> tablet_schema = TabletSchemaHelper::create_tablet_schema(
            {create_int_key_pb(1), create_int_value_pb(3), create_int_value_pb(4)});
    // Written by the load: k (id 0) and the value at id 2. Resolved from the old rows: id 1.
    const std::vector<uint32_t> resolved_column_ids{1};

    constexpr int kSegmentRows = 40;
    constexpr uint32_t kEmittedBase = 8; // the iterator started partway into the file
    constexpr int kEmittedRows = 24;     // ... and stopped before its end

    SegmentWriterOptions opts;
    opts.num_rows_per_block = 10;
    // Encrypted, like rewrite_test: the owned-only rewrite has to unwrap the source's key and carry the
    // meta onto its output, and that is a branch a plain-file test never enters.
    auto encryption_pair = KeyCache::instance().create_plain_random_encryption_meta_pair().value();
    std::string src_name = kSegmentDir + "/owned_only_src";
    ASSIGN_OR_ABORT(auto wfile,
                    _fs->new_writable_file(WritableFileOptions{.mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE,
                                                               .encryption_info = encryption_pair.info},
                                           src_name));
    SegmentWriter writer(std::move(wfile), 0, partial_tablet_schema, opts);
    ASSERT_OK(writer.init());
    auto partial_schema = ChunkHelper::convert_schema(partial_tablet_schema);
    auto partial_chunk = ChunkFactory::new_chunk(partial_schema, kSegmentRows);
    for (int i = 0; i < kSegmentRows; ++i) {
        partial_chunk->get_column_by_index(0)->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i)));
        partial_chunk->get_column_by_index(1)->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i * 10)));
    }
    ASSERT_OK(writer.append_chunk(*partial_chunk));
    uint64_t file_size = 0;
    uint64_t index_size = 0;
    uint64_t footer_position = 0;
    ASSERT_OK(writer.finalize(&file_size, &index_size, &footer_position));

    FooterPointerPB partial_rowset_footer;
    partial_rowset_footer.set_position(footer_position);
    partial_rowset_footer.set_size(file_size - footer_position);
    FileInfo src_file_info{.path = src_name, .encryption_meta = encryption_pair.encryption_meta};

    // Own every third row of the emitted run, so ownership is scattered rather than a prefix -- the
    // shape a segment ordered by a separate sort key actually produces.
    Filter owned(kEmittedRows, 0);
    std::vector<int> expected_keys;
    for (int i = 0; i < kEmittedRows; ++i) {
        if (i % 3 == 0) {
            owned[i] = 1;
            expected_keys.push_back(static_cast<int>(kEmittedBase) + i);
        }
    }
    ASSERT_FALSE(expected_keys.empty());

    // One resolved value per EMITTED row, keyed off the source row it came from, so a mis-indexed
    // filter pairs a surviving key with another row's value and the check below catches it.
    MutableColumns resolved_columns(resolved_column_ids.size());
    for (size_t c = 0; c < resolved_column_ids.size(); ++c) {
        auto tablet_column = tablet_schema->column(resolved_column_ids[c]);
        auto column = ChunkFactory::column_from_field_type(tablet_column.type(), tablet_column.is_nullable());
        resolved_columns[c] = column->clone_empty();
        for (int i = 0; i < kEmittedRows; ++i) {
            resolved_columns[c]->append_datum(Datum(static_cast<int32_t>((kEmittedBase + i) * 100)));
        }
    }

    std::string dst_name = kSegmentDir + "/owned_only_dst";
    SegmentFileInfo dst_file_info;
    dst_file_info.path = dst_name;
    ASSERT_OK(SegmentRewriter::rewrite_partial_update_owned_only(
            src_file_info, &dst_file_info, tablet_schema, /*flat_json_config=*/nullptr, resolved_column_ids,
            resolved_columns, owned, kEmittedBase, 0, partial_rowset_footer));

    EXPECT_EQ(encryption_pair.encryption_meta, dst_file_info.encryption_meta)
            << "the output must be readable with the source's key";
    // The replacement metadata is otherwise copied from the source segment, so the rewrite has to
    // hand back its own count and sort-key fields, flagged so a zero-row output is not mistaken for
    // an unfiltered one.
    EXPECT_TRUE(dst_file_info.dropped_unowned_rows);
    EXPECT_EQ(static_cast<int64_t>(expected_keys.size()), dst_file_info.num_rows);
    EXPECT_FALSE(dst_file_info.sort_key_min.empty()) << "the kept rows' own sort-key bounds";
    EXPECT_FALSE(dst_file_info.sort_key_max.empty());
    ASSIGN_OR_ABORT(auto segment,
                    Segment::open(_fs, FileInfo{.path = dst_name, .encryption_meta = dst_file_info.encryption_meta}, 0,
                                  tablet_schema));
    ASSERT_EQ(expected_keys.size(), segment->num_rows()) << "the output must hold the owned rows and nothing else";

    SegmentReadOptions seg_options;
    seg_options.fs = _fs;
    OlapReaderStatistics stats;
    seg_options.stats = &stats;
    auto schema = ChunkHelper::convert_schema(tablet_schema);
    ASSIGN_OR_ABORT(auto seg_iterator, segment->new_iterator(schema, seg_options));
    auto chunk = ChunkFactory::new_chunk(schema, kSegmentRows);
    std::vector<int> got_keys;
    while (true) {
        chunk->reset();
        auto st = seg_iterator->get_next(chunk.get());
        if (st.is_end_of_file()) {
            break;
        }
        ASSERT_OK(st);
        for (size_t i = 0; i < chunk->num_rows(); ++i) {
            const int k = chunk->get(i)[0].get_int32();
            got_keys.push_back(k);
            // Written column carried through, resolved column paired with the SAME source row.
            EXPECT_EQ(k * 10, chunk->get(i)[2].get_int32()) << "key " << k;
            EXPECT_EQ(k * 100, chunk->get(i)[1].get_int32()) << "key " << k;
        }
    }
    seg_iterator->close();
    EXPECT_EQ(expected_keys, got_keys) << "rows must come out renumbered from zero in owned order";
}

// A CHAR value is stored zero-padded to the column's length, since a predicate looks up the padded value. The rewrite gets
// its values without the padding: it reads the written columns back from the source, and the caller resolves the others.
TEST_F(SegmentRewriterTest, rewrite_owned_only_pads_char_values) {
    auto char_column = [](int32_t id) {
        ColumnPB col;
        col.set_unique_id(id);
        col.set_name(std::to_string(id));
        col.set_type("CHAR");
        col.set_is_key(false);
        col.set_aggregation("REPLACE");
        col.set_is_nullable(true);
        col.set_length(8);
        col.set_index_length(8);
        return col;
    };
    std::shared_ptr<TabletSchema> partial_tablet_schema =
            TabletSchemaHelper::create_tablet_schema({create_int_key_pb(1), char_column(4)});
    std::shared_ptr<TabletSchema> tablet_schema =
            TabletSchemaHelper::create_tablet_schema({create_int_key_pb(1), char_column(3), char_column(4)});

    constexpr int kRows = 4;
    const std::string written("written\0", 8);
    const std::string src_name = kSegmentDir + "/pads_char_src";
    ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(src_name));
    SegmentWriter writer(std::move(wfile), 0, partial_tablet_schema, SegmentWriterOptions{});
    ASSERT_OK(writer.init());
    auto partial_chunk = ChunkFactory::new_chunk(ChunkHelper::convert_schema(partial_tablet_schema), kRows);
    for (int i = 0; i < kRows; ++i) {
        partial_chunk->get_column_by_index(0)->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i)));
        partial_chunk->get_column_by_index(1)->as_mutable_ptr()->append_datum(Datum(Slice(written)));
    }
    ASSERT_OK(writer.append_chunk(*partial_chunk));
    uint64_t file_size = 0;
    uint64_t index_size = 0;
    uint64_t footer_position = 0;
    ASSERT_OK(writer.finalize(&file_size, &index_size, &footer_position));
    FooterPointerPB partial_rowset_footer;
    partial_rowset_footer.set_position(footer_position);
    partial_rowset_footer.set_size(file_size - footer_position);

    MutableColumns resolved_columns;
    resolved_columns.emplace_back(ChunkFactory::column_from_field_type(TYPE_CHAR, true));
    for (int i = 0; i < kRows; ++i) {
        resolved_columns[0]->append_datum(Datum(Slice("old")));
    }
    const Filter owned{1, 0, 1, 0};
    SegmentFileInfo dst_file_info;
    dst_file_info.path = kSegmentDir + "/pads_char_dst";
    ASSERT_OK(SegmentRewriter::rewrite_partial_update_owned_only(
            FileInfo{.path = src_name}, &dst_file_info, tablet_schema, /*flat_json_config=*/nullptr,
            /*resolved_column_ids=*/{1}, resolved_columns, owned, /*emitted_rowid_base=*/0, 0, partial_rowset_footer));

    // The zone map holds the bytes that were stored.
    ASSIGN_OR_ABORT(auto segment, Segment::open(_fs, FileInfo{.path = dst_file_info.path}, 0, tablet_schema));
    ASSERT_EQ(2, segment->num_rows());
    const std::map<int32_t, std::string> stored{{3, std::string("old\0\0\0\0\0", 8)}, {4, written}};
    for (const auto& [unique_id, value] : stored) {
        const auto* zone_map = segment->column_with_uid(unique_id)->segment_zone_map();
        ASSERT_NE(nullptr, zone_map) << unique_id;
        EXPECT_EQ(value, zone_map->min()) << unique_id;
        EXPECT_EQ(value, zone_map->max()) << unique_id;
    }
}

// Regression: the rewrite reads its source in DEFAULT_CHUNK_SIZE chunks while |owned| covers only the
// emitted run, so a run that ends before the source's last chunk must not be sliced per chunk -- that
// reads past the mask's end, which is undefined behavior and surfaced as a crash or a permanently
// failing publish. A short source hides it by arriving in a single chunk, so this one is deliberately
// several chunks long with the run confined to the first. A sort-key == PK child produces exactly this
// shape: its tablet range resolves to a rowid interval, so the publish iterator emits a slice.
TEST_F(SegmentRewriterTest, rewrite_owned_only_reads_past_the_emitted_run) {
    std::shared_ptr<TabletSchema> partial_tablet_schema =
            TabletSchemaHelper::create_tablet_schema({create_int_key_pb(1), create_int_value_pb(4)});
    std::shared_ptr<TabletSchema> tablet_schema = TabletSchemaHelper::create_tablet_schema(
            {create_int_key_pb(1), create_int_value_pb(3), create_int_value_pb(4)});
    const std::vector<uint32_t> resolved_column_ids{1};

    constexpr int kSegmentRows = 3 * DEFAULT_CHUNK_SIZE; // the read spans several chunks
    constexpr uint32_t kEmittedBase = 100;
    constexpr int kEmittedRows = 200; // ... and the emitted run ends inside the first one

    std::string src_name = kSegmentDir + "/emitted_run_src";
    ASSIGN_OR_ABORT(
            auto wfile,
            _fs->new_writable_file(WritableFileOptions{.mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE}, src_name));
    SegmentWriter writer(std::move(wfile), 0, partial_tablet_schema, SegmentWriterOptions{});
    ASSERT_OK(writer.init());
    auto partial_schema = ChunkHelper::convert_schema(partial_tablet_schema);
    auto partial_chunk = ChunkFactory::new_chunk(partial_schema, kSegmentRows);
    for (int i = 0; i < kSegmentRows; ++i) {
        partial_chunk->get_column_by_index(0)->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i)));
        partial_chunk->get_column_by_index(1)->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i * 10)));
    }
    ASSERT_OK(writer.append_chunk(*partial_chunk));
    uint64_t file_size = 0;
    uint64_t index_size = 0;
    uint64_t footer_position = 0;
    ASSERT_OK(writer.finalize(&file_size, &index_size, &footer_position));

    FooterPointerPB partial_rowset_footer;
    partial_rowset_footer.set_position(footer_position);
    partial_rowset_footer.set_size(file_size - footer_position);
    FileInfo src_file_info{.path = src_name};

    Filter owned(kEmittedRows, 0);
    std::vector<int> expected_keys;
    for (int i = 0; i < kEmittedRows; ++i) {
        if (i % 7 == 0) {
            owned[i] = 1;
            expected_keys.push_back(static_cast<int>(kEmittedBase) + i);
        }
    }
    MutableColumns resolved_columns(resolved_column_ids.size());
    for (size_t c = 0; c < resolved_column_ids.size(); ++c) {
        auto tablet_column = tablet_schema->column(resolved_column_ids[c]);
        auto column = ChunkFactory::column_from_field_type(tablet_column.type(), tablet_column.is_nullable());
        resolved_columns[c] = column->clone_empty();
        for (int i = 0; i < kEmittedRows; ++i) {
            resolved_columns[c]->append_datum(Datum(static_cast<int32_t>((kEmittedBase + i) * 100)));
        }
    }

    std::string dst_name = kSegmentDir + "/emitted_run_dst";
    SegmentFileInfo dst_file_info;
    dst_file_info.path = dst_name;
    ASSERT_OK(SegmentRewriter::rewrite_partial_update_owned_only(
            src_file_info, &dst_file_info, tablet_schema, /*flat_json_config=*/nullptr, resolved_column_ids,
            resolved_columns, owned, kEmittedBase, 0, partial_rowset_footer));
    EXPECT_EQ(static_cast<int64_t>(expected_keys.size()), dst_file_info.num_rows);

    ASSIGN_OR_ABORT(auto segment, Segment::open(_fs, FileInfo{.path = dst_name}, 0, tablet_schema));
    ASSERT_EQ(expected_keys.size(), segment->num_rows())
            << "rows beyond the emitted run belong to no one here and must be dropped too";

    SegmentReadOptions seg_options;
    seg_options.fs = _fs;
    OlapReaderStatistics stats;
    seg_options.stats = &stats;
    auto schema = ChunkHelper::convert_schema(tablet_schema);
    ASSIGN_OR_ABORT(auto seg_iterator, segment->new_iterator(schema, seg_options));
    auto chunk = ChunkFactory::new_chunk(schema, DEFAULT_CHUNK_SIZE);
    std::vector<int> got_keys;
    while (true) {
        chunk->reset();
        auto st = seg_iterator->get_next(chunk.get());
        if (st.is_end_of_file()) {
            break;
        }
        ASSERT_OK(st);
        for (size_t i = 0; i < chunk->num_rows(); ++i) {
            const int k = chunk->get(i)[0].get_int32();
            got_keys.push_back(k);
            EXPECT_EQ(k * 10, chunk->get(i)[2].get_int32()) << "key " << k;
            EXPECT_EQ(k * 100, chunk->get(i)[1].get_int32()) << "key " << k;
        }
    }
    seg_iterator->close();
    EXPECT_EQ(expected_keys, got_keys);
}

TEST_F(SegmentRewriterTest, rewrite_test) {
    std::shared_ptr<TabletSchema> partial_tablet_schema = TabletSchemaHelper::create_tablet_schema(
            {create_int_key_pb(1), create_int_key_pb(2), create_int_value_pb(4)});

    SegmentWriterOptions opts;
    opts.num_rows_per_block = 10;

    auto encryption_pair = KeyCache::instance().create_plain_random_encryption_meta_pair().value();
    std::string file_name = kSegmentDir + "/partial_rowset";
    WritableFileOptions wopts{.mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE,
                              .encryption_info = encryption_pair.info};
    ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(wopts, file_name));

    SegmentWriter writer(std::move(wfile), 0, partial_tablet_schema, opts);
    ASSERT_OK(writer.init());

    int32_t chunk_size = config::vector_chunk_size;
    size_t num_rows = 10000;
    auto partial_schema = ChunkHelper::convert_schema(partial_tablet_schema);
    auto partial_chunk = ChunkFactory::new_chunk(partial_schema, chunk_size);

    for (auto i = 0; i < num_rows % chunk_size; ++i) {
        partial_chunk->reset();
        auto cols = partial_chunk->columns();
        for (auto j = 0; j < chunk_size && i * chunk_size + j < num_rows; ++j) {
            cols[0]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i * chunk_size + j)));
            cols[1]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i * chunk_size + j + 1)));
            cols[2]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i * chunk_size + j + 3)));
        }
        ASSERT_OK(writer.append_chunk(*partial_chunk));
    }

    uint64_t file_size = 0;
    uint64_t index_size;
    uint64_t footer_position;
    ASSERT_OK(writer.finalize(&file_size, &index_size, &footer_position));

    FooterPointerPB partial_rowset_footer;
    partial_rowset_footer.set_position(footer_position);
    partial_rowset_footer.set_size(file_size - footer_position);

    FileInfo src_file_info{.path = file_name, .encryption_meta = encryption_pair.encryption_meta};
    auto partial_segment = *Segment::open(_fs, src_file_info, 0, partial_tablet_schema);
    ASSERT_EQ(partial_segment->num_rows(), num_rows);

    std::shared_ptr<TabletSchema> tablet_schema = TabletSchemaHelper::create_tablet_schema(
            {create_int_key_pb(1), create_int_key_pb(2), create_int_value_pb(3), create_int_value_pb(4),
             create_int_value_pb(5)});
    std::string dst_file_name = kSegmentDir + "/rewrite_rowset";
    std::vector<uint32_t> read_column_ids{2, 4};
    MutableColumns write_columns(read_column_ids.size());
    for (auto i = 0; i < read_column_ids.size(); ++i) {
        const auto read_column_id = read_column_ids[i];
        auto tablet_column = tablet_schema->column(read_column_id);
        auto column = ChunkFactory::column_from_field_type(tablet_column.type(), tablet_column.is_nullable());
        write_columns[i] = column->clone_empty();
        for (auto j = 0; j < num_rows; ++j) {
            write_columns[i]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(j + read_column_ids[i])));
        }
    }

    FileInfo file_info{.path = dst_file_name};
    ASSERT_OK(SegmentRewriter::rewrite_partial_update(src_file_info, &file_info, tablet_schema,
                                                      /*flat_json_config=*/nullptr, read_column_ids, write_columns,
                                                      partial_segment->id(), partial_rowset_footer));

    auto segment = *Segment::open(_fs, FileInfo{.path = dst_file_name, .encryption_meta = file_info.encryption_meta}, 0,
                                  tablet_schema);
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
            EXPECT_EQ(count + 4, chunk->get(i)[4].get_int32());
            ++count;
        }
    }
    EXPECT_EQ(count, num_rows);
}

// Second way the copy-only path can hand back an unreadable segment, independent of encryption:
// when the source is a BUNDLED segment (one slice of a physical file shared with the other tablets of
// the same load), that copy must take the slice, not the file. Copying the whole file leaves the
// destination holding the entire bundle while the rowset metadata records only the slice's size and,
// the rewrite having unbundled the rowset, no offset. A reader that trusts the recorded size then
// looks for the footer 12 bytes before the slice length inside the bundle and fails the magic number
// check -- permanently, since compaction has to read the segment too.
TEST_F(SegmentRewriterTest, rewrite_copy_only_copies_just_the_bundled_slice) {
    std::shared_ptr<TabletSchema> tablet_schema =
            TabletSchemaHelper::create_tablet_schema({create_int_key_pb(1), create_int_value_pb(2)});
    constexpr size_t kNumRows = 100;
    // The bundle holds another tablet's slice first, so this segment starts at a non-zero offset.
    constexpr int64_t kLeadingSliceSize = 4096;

    // Write the segment on its own first: its bytes are what the bundle carries at kLeadingSliceSize,
    // and its length is the `size` the rowset metadata records for the slice.
    const std::string segment_path = kSegmentDir + "/bundled_slice";
    {
        WritableFileOptions wopts{.mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE};
        ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(wopts, segment_path));
        SegmentWriter writer(std::move(wfile), 0, tablet_schema, SegmentWriterOptions{});
        ASSERT_OK(writer.init());
        auto schema = ChunkHelper::convert_schema(tablet_schema);
        auto chunk = ChunkFactory::new_chunk(schema, kNumRows);
        auto cols = chunk->columns();
        for (size_t i = 0; i < kNumRows; ++i) {
            cols[0]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i)));
            cols[1]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i + 1)));
        }
        ASSERT_OK(writer.append_chunk(*chunk));
        uint64_t file_size = 0;
        uint64_t index_size = 0;
        uint64_t footer_position = 0;
        ASSERT_OK(writer.finalize(&file_size, &index_size, &footer_position));
    }
    ASSIGN_OR_ABORT(const uint64_t slice_size, _fs->get_file_size(segment_path));

    const std::string bundle_path = kSegmentDir + "/bundle";
    {
        WritableFileOptions wopts{.mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE};
        ASSIGN_OR_ABORT(auto bundle_file, _fs->new_writable_file(wopts, bundle_path));
        const std::string leading_slice(kLeadingSliceSize, 'x');
        ASSERT_OK(bundle_file->append(leading_slice));
        ASSERT_OK(fs::copy_append_file(segment_path, bundle_file.get()));
        ASSERT_OK(bundle_file->close());
    }

    FileInfo src{
            .path = bundle_path, .size = static_cast<int64_t>(slice_size), .bundle_file_offset = kLeadingSliceSize};
    const std::string dest_path = kSegmentDir + "/rewritten";
    FileInfo dest{.path = dest_path};
    // No unmodified column left to backfill: the copy-only path.
    std::vector<uint32_t> no_column_ids;
    MutableColumns no_columns;
    ASSERT_OK(SegmentRewriter::rewrite_partial_update(src, &dest, tablet_schema, /*flat_json_config=*/nullptr,
                                                      no_column_ids, no_columns, 0, FooterPointerPB()));

    // The destination is the slice alone, not the bundle it came out of.
    ASSERT_TRUE(dest.size.has_value());
    EXPECT_EQ(static_cast<int64_t>(slice_size), dest.size.value());
    ASSIGN_OR_ABORT(const uint64_t dest_file_size, _fs->get_file_size(dest_path));
    EXPECT_EQ(slice_size, dest_file_size);

    // ... and it is a readable segment, which is what the recorded size buys the reader.
    ASSIGN_OR_ABORT(auto segment,
                    Segment::open(_fs, FileInfo{.path = dest_path, .size = static_cast<int64_t>(slice_size)}, 0,
                                  tablet_schema));
    ASSERT_EQ(kNumRows, segment->num_rows());

    SegmentReadOptions seg_options;
    seg_options.fs = _fs;
    OlapReaderStatistics stats;
    seg_options.stats = &stats;
    auto schema = ChunkHelper::convert_schema(tablet_schema);
    ASSIGN_OR_ABORT(auto iter, segment->new_iterator(schema, seg_options));
    auto chunk = ChunkFactory::new_chunk(schema, kNumRows);
    size_t count = 0;
    while (true) {
        chunk->reset();
        auto st = iter->get_next(chunk.get());
        if (st.is_end_of_file()) {
            break;
        }
        ASSERT_OK(st);
        for (size_t i = 0; i < chunk->num_rows(); ++i) {
            EXPECT_EQ(static_cast<int32_t>(count), chunk->get(i)[0].get_int32());
            EXPECT_EQ(static_cast<int32_t>(count + 1), chunk->get(i)[1].get_int32());
            ++count;
        }
    }
    EXPECT_EQ(kNumRows, count);
}

// A partial update can reach publish with nothing left to backfill: the unmodified columns are
// resolved against the schema the metadata carries AT PUBLISH, and a DROP COLUMN landing between the
// write and its publish takes them with it. The rewrite then degenerates to copying the source
// segment out under the new name.
//
// That copy is raw bytes, so an encrypted source stays encrypted under the source's key -- and the
// destination is only readable if the key travels with it. Losing the meta here is not a silent
// downgrade to plaintext: apply_opwrite persists the empty meta over the segment's own, the reader
// opens ciphertext with no key, and its last 12 bytes fail the magic number check for good.
TEST_F(SegmentRewriterTest, rewrite_copy_only_keeps_the_source_encryption) {
    std::shared_ptr<TabletSchema> tablet_schema =
            TabletSchemaHelper::create_tablet_schema({create_int_key_pb(1), create_int_value_pb(2)});
    constexpr size_t kNumRows = 100;

    auto encryption_pair = KeyCache::instance().create_plain_random_encryption_meta_pair().value();
    const std::string src_path = kSegmentDir + "/copy_only_encrypted_src";
    ASSIGN_OR_ABORT(auto wfile,
                    _fs->new_writable_file(WritableFileOptions{.mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE,
                                                               .encryption_info = encryption_pair.info},
                                           src_path));
    SegmentWriter writer(std::move(wfile), 0, tablet_schema, SegmentWriterOptions{});
    ASSERT_OK(writer.init());
    auto schema = ChunkHelper::convert_schema(tablet_schema);
    auto src_chunk = ChunkFactory::new_chunk(schema, kNumRows);
    for (size_t i = 0; i < kNumRows; ++i) {
        src_chunk->get_column_by_index(0)->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i)));
        src_chunk->get_column_by_index(1)->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i + 1)));
    }
    ASSERT_OK(writer.append_chunk(*src_chunk));
    uint64_t file_size = 0;
    uint64_t index_size = 0;
    uint64_t footer_position = 0;
    ASSERT_OK(writer.finalize(&file_size, &index_size, &footer_position));

    FooterPointerPB partial_rowset_footer;
    partial_rowset_footer.set_position(footer_position);
    partial_rowset_footer.set_size(file_size - footer_position);

    FileInfo src{.path = src_path,
                 .size = static_cast<int64_t>(file_size),
                 .encryption_meta = encryption_pair.encryption_meta};
    const std::string dest_path = kSegmentDir + "/copy_only_encrypted_dst";
    FileInfo dest{.path = dest_path};
    // No unmodified column left to backfill: the copy-only path.
    std::vector<uint32_t> no_column_ids;
    MutableColumns no_columns;
    ASSERT_OK(SegmentRewriter::rewrite_partial_update(src, &dest, tablet_schema, /*flat_json_config=*/nullptr,
                                                      no_column_ids, no_columns, 0, partial_rowset_footer));

    EXPECT_EQ(encryption_pair.encryption_meta, dest.encryption_meta)
            << "the copy is readable only with the source's key, so the meta must travel with it";
    ASSERT_TRUE(dest.size.has_value());

    auto segment_or =
            Segment::open(_fs, FileInfo{.path = dest_path, .size = dest.size, .encryption_meta = dest.encryption_meta},
                          0, tablet_schema);
    ASSERT_TRUE(segment_or.ok()) << segment_or.status();
    auto segment = std::move(segment_or).value();
    ASSERT_EQ(kNumRows, segment->num_rows());

    SegmentReadOptions seg_options;
    seg_options.fs = _fs;
    OlapReaderStatistics stats;
    seg_options.stats = &stats;
    ASSIGN_OR_ABORT(auto iter, segment->new_iterator(schema, seg_options));
    auto chunk = ChunkFactory::new_chunk(schema, kNumRows);
    size_t count = 0;
    while (true) {
        chunk->reset();
        auto st = iter->get_next(chunk.get());
        if (st.is_end_of_file()) {
            break;
        }
        ASSERT_OK(st);
        for (size_t i = 0; i < chunk->num_rows(); ++i) {
            EXPECT_EQ(static_cast<int32_t>(count), chunk->get(i)[0].get_int32());
            EXPECT_EQ(static_cast<int32_t>(count + 1), chunk->get(i)[1].get_int32());
            ++count;
        }
    }
    EXPECT_EQ(kNumRows, count);
}

// The owned-only path decodes/re-encodes columns that copy-and-append leaves untouched.
// Start from explicitly plain JSON, then check both table choices against the real dest footer.
// No global config is changed: if the config argument is lost, at least one choice disagrees
// with the global fallback and fails, regardless of whether that fallback currently enables flat JSON.
TEST_F(SegmentRewriterTest, rewrite_owned_only_honors_table_flat_json_config) {
    ColumnPB json_pb;
    json_pb.set_unique_id(3);
    json_pb.set_name("j");
    json_pb.set_type("JSON");
    json_pb.set_is_key(false);
    json_pb.set_is_nullable(false);
    json_pb.set_aggregation("REPLACE");
    auto key_pb = create_int_key_pb(1, false);
    std::shared_ptr<TabletSchema> partial_tablet_schema = TabletSchemaHelper::create_tablet_schema({key_pb, json_pb});
    std::shared_ptr<TabletSchema> tablet_schema =
            TabletSchemaHelper::create_tablet_schema({key_pb, json_pb, create_int_value_pb(4, "REPLACE", false)});
    constexpr int kSourceRows = 8;
    constexpr uint32_t kEmittedBase = 2;
    const Filter owned{1, 0, 1, 1};
    const std::vector<int32_t> expected_keys{2, 4, 5};
    const std::vector<uint32_t> resolved_column_ids{2};

    const std::string src_name = kSegmentDir + "/json_config_src";
    ASSIGN_OR_ABORT(
            auto wfile,
            _fs->new_writable_file(WritableFileOptions{.mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE}, src_name));
    SegmentWriterOptions source_options;
    source_options.flat_json_config = std::make_shared<FlatJsonConfig>(false, 0.3, 0.3, 16);
    SegmentWriter writer(std::move(wfile), 0, partial_tablet_schema, source_options);
    ASSERT_OK(writer.init());
    auto keys = Int32Column::create();
    auto json_values = JsonColumn::create();
    for (int32_t key = 0; key < kSourceRows; ++key) {
        keys->append_datum(Datum(key));
        json_values->append(JsonValue::parse("{\"v\":" + std::to_string(key) + "}").value());
    }
    auto source_schema = std::make_shared<Schema>(ChunkHelper::convert_schema(partial_tablet_schema));
    auto source_chunk = std::make_shared<Chunk>(Columns{keys, json_values}, source_schema);
    ASSERT_OK(writer.append_chunk(*source_chunk));
    uint64_t source_size = 0;
    uint64_t index_size = 0;
    uint64_t footer_position = 0;
    ASSERT_OK(writer.finalize(&source_size, &index_size, &footer_position));
    FooterPointerPB partial_footer;
    partial_footer.set_position(footer_position);
    partial_footer.set_size(source_size - footer_position);
    FileInfo src{.path = src_name};
    ASSIGN_OR_ABORT(auto src_reader, _fs->new_random_access_file(src_name));
    SegmentFooterPB source_footer;
    ASSERT_OK(Segment::parse_segment_footer(src_reader.get(), &source_footer, nullptr, nullptr).status());
    ASSERT_EQ(2, source_footer.columns_size());
    ASSERT_FALSE(source_footer.columns(1).json_meta().is_flat());

    for (bool table_enabled : {false, true}) {
        SCOPED_TRACE(table_enabled);
        auto table_config = std::make_shared<FlatJsonConfig>(table_enabled, 0.3, 0.3, 16);
        MutableColumns resolved_columns(1);
        auto resolved = ChunkFactory::column_from_field_type(TYPE_INT, false);
        resolved_columns[0] = resolved->clone_empty();
        for (size_t i = 0; i < owned.size(); ++i) {
            resolved_columns[0]->append_datum(Datum(static_cast<int32_t>((kEmittedBase + i) * 100)));
        }
        const std::string dst_name = kSegmentDir + "/json_config_dst_" + std::to_string(table_enabled);
        SegmentFileInfo dest;
        dest.path = dst_name;
        ASSERT_OK(SegmentRewriter::rewrite_partial_update_owned_only(src, &dest, tablet_schema, table_config,
                                                                     resolved_column_ids, resolved_columns, owned,
                                                                     kEmittedBase, 0, partial_footer));
        EXPECT_TRUE(dest.dropped_unowned_rows);
        EXPECT_EQ(static_cast<int64_t>(expected_keys.size()), dest.num_rows);
        ASSIGN_OR_ABORT(auto rfile, _fs->new_random_access_file(dst_name));
        SegmentFooterPB footer;
        ASSERT_OK(Segment::parse_segment_footer(rfile.get(), &footer, nullptr, nullptr).status());
        ASSERT_EQ(3, footer.columns_size());
        EXPECT_EQ(table_enabled, footer.columns(1).json_meta().is_flat());

        ASSIGN_OR_ABORT(auto segment, Segment::open(_fs, FileInfo{.path = dst_name}, 0, tablet_schema));
        ASSERT_EQ(expected_keys.size(), segment->num_rows());
        SegmentReadOptions options;
        options.fs = _fs;
        OlapReaderStatistics stats;
        options.stats = &stats;
        auto schema = ChunkHelper::convert_schema(tablet_schema);
        ASSIGN_OR_ABORT(auto iter, segment->new_iterator(schema, options));
        auto chunk = ChunkFactory::new_chunk(schema, kSourceRows);
        std::vector<int32_t> got_keys;
        while (true) {
            chunk->reset();
            auto st = iter->get_next(chunk.get());
            if (st.is_end_of_file()) {
                break;
            }
            ASSERT_OK(st);
            for (size_t i = 0; i < chunk->num_rows(); ++i) {
                const int32_t key = chunk->get(i)[0].get_int32();
                got_keys.push_back(key);
                EXPECT_EQ(JsonValue::parse("{\"v\":" + std::to_string(key) + "}").value(),
                          *chunk->get(i)[1].get_json());
                EXPECT_EQ(key * 100, chunk->get(i)[2].get_int32());
            }
        }
        iter->close();
        EXPECT_EQ(expected_keys, got_keys);
    }
}

} // namespace starrocks
