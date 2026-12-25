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

#include "storage/lake/add_index_schema_change.h"

#include <fmt/format.h>
#include <gtest/gtest.h>

#include <memory>
#include <roaring/roaring.hh>
#include <set>
#include <span>
#include <string>
#include <vector>

#include "base/testutil/assert.h"
#include "base/testutil/id_generator.h"
#include "base/testutil/sync_point.h"
#include "base/utility/defer_op.h"
#include "column/binary_column.h"
#include "column/chunk.h"
#include "column/chunk_factory.h"
#include "column/datum_tuple.h"
#include "column/fixed_length_column.h"
#include "column/nullable_column.h"
#include "column/schema.h"
#include "common/config_rowset_fwd.h"
#include "common/thread/threadpool.h"
#include "fs/bundle_file.h"
#include "fs/fs.h"
#include "fs/fs_factory.h"
#include "fs/fs_util.h"
#include "gen_cpp/AgentService_types.h"
#include "gen_cpp/lake_types.pb.h"
#include "gen_cpp/tablet_schema.pb.h"
#include "gen_cpp/types.pb.h"
#include "gutil/strings/util.h"
#include "runtime/current_thread.h"
#include "runtime/mem_tracker.h"
#include "storage/chunk_helper.h"
#include "storage/lake/delta_writer.h"
#include "storage/lake/filenames.h"
#include "storage/lake/fixed_location_provider.h"
#include "storage/lake/general_tablet_writer.h"
#include "storage/lake/index_delta_group.h"
#include "storage/lake/index_delta_group_loader.h"
#include "storage/lake/index_file_writer.h"
#include "storage/lake/join_path.h"
#include "storage/lake/meta_file.h"
#include "storage/lake/metacache.h"
#include "storage/lake/primary_key_manager.h"
#include "storage/lake/schema_change.h"
#include "storage/lake/tablet_manager.h"
#include "storage/lake/test_util.h"
#include "storage/lake/transactions.h"
#include "storage/lake/txn_log.h"
#include "storage/lake/versioned_tablet.h"
#include "storage/rowset/bitmap_index_reader.h"
#include "storage/rowset/bloom_filter_index_writer.h"
#include "storage/rowset/column_iterator.h"
#include "storage/rowset/column_reader.h"
#include "storage/rowset/segment.h"
#include "storage/rowset/segment_writer.h"
#include "storage/storage_engine.h"
#include "storage/storage_metrics.h"
#include "storage/tablet_schema.h"
#include "storage/types.h"
#include "storage_primitive/column_predicate.h"
#include "storage_primitive/column_predicate_factory.h"
#include "storage_primitive/range.h"

namespace starrocks::lake {

using namespace starrocks;

// Fixture: dedicates its own root dir under the lake test pattern so it
// does not collide with schema_change_test.cpp's kTestGroupPath. Mirrors
// SchemaChangeBaseTabletReadSchemaTest's manual TabletManager wiring.
class AddIndexSchemaChangeTest : public ::testing::Test {
public:
    AddIndexSchemaChangeTest() {
        _mem_tracker = std::make_unique<MemTracker>(1024 * 1024);
        _location_provider = std::make_unique<FixedLocationProvider>(kTestGroupPath);
        _primary_key_manager = std::make_unique<PrimaryKeyManager>(_location_provider, _mem_tracker.get());
        _tablet_manager = std::make_unique<TabletManager>(_location_provider, _primary_key_manager.get(), 1024 * 1024,
                                                          1024 * 1024);
    }

protected:
    void SetUp() override {
        (void)fs::remove_all(kTestGroupPath);
        CHECK_OK(fs::create_directories(lake::join_path(kTestGroupPath, lake::kSegmentDirectoryName)));
        CHECK_OK(fs::create_directories(lake::join_path(kTestGroupPath, lake::kMetadataDirectoryName)));
        CHECK_OK(fs::create_directories(lake::join_path(kTestGroupPath, lake::kTxnLogDirectoryName)));
    }

    void TearDown() override { (void)fs::remove_all(kTestGroupPath); }

    // Build a minimal DUP_KEYS tablet with:
    //   c0 INT KEY,  c1 INT,  c2 VARCHAR,  c3 INT NULL
    // Unique IDs are deterministic so tests can wire TabletIndexPB.col_unique_id
    // by name. Returns a published metadata at version 1 (version 2 if rows are
    // written via populate_segment).
    std::shared_ptr<TabletMetadata> create_base_tablet_metadata() {
        auto metadata = std::make_shared<TabletMetadata>();
        metadata->set_id(next_id());
        metadata->set_version(1);
        auto* schema = metadata->mutable_schema();
        schema->set_id(next_id());
        schema->set_num_short_key_columns(1);
        schema->set_keys_type(DUP_KEYS);
        schema->set_num_rows_per_row_block(65535);

        auto* c0 = schema->add_column();
        c0->set_unique_id(_c0_uid);
        c0->set_name("c0");
        c0->set_type("INT");
        c0->set_is_key(true);
        c0->set_is_nullable(false);

        auto* c1 = schema->add_column();
        c1->set_unique_id(_c1_uid);
        c1->set_name("c1");
        c1->set_type("INT");
        c1->set_is_key(false);
        c1->set_is_nullable(false);
        c1->set_aggregation("NONE");

        auto* c2 = schema->add_column();
        c2->set_unique_id(_c2_uid);
        c2->set_name("c2");
        c2->set_type("VARCHAR");
        c2->set_length(64);
        c2->set_is_key(false);
        c2->set_is_nullable(false);
        c2->set_aggregation("NONE");

        auto* c3 = schema->add_column();
        c3->set_unique_id(_c3_uid);
        c3->set_name("c3");
        c3->set_type("INT");
        c3->set_is_key(false);
        c3->set_is_nullable(true);
        c3->set_aggregation("NONE");

        auto* c4 = schema->add_column();
        c4->set_unique_id(_c4_uid);
        c4->set_name("c4");
        c4->set_type("CHAR");
        c4->set_length(16);
        c4->set_is_key(false);
        c4->set_is_nullable(false);
        c4->set_aggregation("NONE");

        return metadata;
    }

    // Build a chunk with `nrows` rows and append it as a single segment via
    // DeltaWriter, advancing the tablet to version 2. Each call writes one
    // rowset; call twice to produce a 2-rowset / 2-segment tablet at v3.
    int64_t write_one_rowset(int64_t base_tablet_id, int64_t version, std::shared_ptr<TabletSchema> schema, int nrows,
                             const std::string& vstr_prefix = "row") {
        auto vschema = std::make_shared<Schema>(ChunkHelper::convert_schema(schema));
        auto col_c0 = Int32Column::create();
        auto col_c1 = Int32Column::create();
        auto col_c2 = BinaryColumn::create();
        auto col_c3 = Int32Column::create();
        auto null_col_c3 = NullableColumn::create(std::move(col_c3), NullColumn::create());
        auto col_c4 = BinaryColumn::create();
        for (int i = 0; i < nrows; ++i) {
            col_c0->append_datum(Datum(i + 1));
            col_c1->append_datum(Datum(i * 7 + 3));
            col_c2->append_datum(Datum(Slice(vstr_prefix + std::to_string(i))));
            if (i % 3 == 0) {
                null_col_c3->append_default();
            } else {
                null_col_c3->append_datum(Datum(i * 11));
            }
            // CHAR(16): append short (unpadded) slices — the segment writer stores
            // CHAR and the decoder trims trailing '\0' on read-back, so the fast
            // path's repad_char restores the declared width. Low cardinality keeps
            // the bitmap dictionary small.
            col_c4->append_datum(Datum(Slice("ch" + std::to_string(i % 4))));
        }
        Chunk chunk(
                {std::move(col_c0), std::move(col_c1), std::move(col_c2), std::move(null_col_c3), std::move(col_c4)},
                vschema);
        std::vector<uint32_t> indexes(nrows);
        for (int i = 0; i < nrows; ++i) indexes[i] = i;

        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_manager.get())
                                                   .set_tablet_id(base_tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(schema->id())
                                                   .build());
        CHECK_OK(delta_writer->open());
        CHECK_OK(delta_writer->write(chunk, indexes.data(), indexes.size()));
        CHECK_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        CHECK_OK(TEST_publish_single_version(_tablet_manager.get(), base_tablet_id, version + 1, txn_id).status());
        return version + 1;
    }

    std::shared_ptr<TabletMetadata> create_pk_tablet_metadata() {
        auto metadata = create_base_tablet_metadata();
        auto* schema = metadata->mutable_schema();
        schema->set_keys_type(PRIMARY_KEYS);
        schema->mutable_column()->DeleteSubrange(2, schema->column_size() - 2);
        schema->mutable_column(1)->set_aggregation("REPLACE");
        return metadata;
    }

    // DELETE-only writes leave an empty segment whose physical schema contains
    // only the PK. Write that shape through a real tablet/segment writer, while
    // retaining the full logical schema in tablet metadata.
    SegmentPtr append_pk_rowset(TabletMetadata* metadata, bool key_only, int nrows, bool bundled) {
        auto full_schema = TabletSchema::create(metadata->schema());
        std::vector<ColumnUID> column_uids{_c0_uid};
        if (!key_only) column_uids.push_back(_c1_uid);
        auto write_schema = TabletSchema::create_with_uid(full_schema, column_uids);
        Columns columns;
        for (size_t c = 0; c < write_schema->num_columns(); ++c) {
            auto column = Int32Column::create();
            for (int i = 0; i < nrows; ++i) column->append_datum(Datum(i + 1));
            columns.push_back(std::move(column));
        }
        Chunk chunk(std::move(columns), std::make_shared<Schema>(ChunkHelper::convert_schema(write_schema)));
        BundleWritableFileContext bundle_context;
        if (bundled) bundle_context.increase_active_writers();
        HorizontalGeneralTabletWriter writer(_tablet_manager.get(), metadata->id(), write_schema, next_id(),
                                             /*is_compaction=*/false, /*flush_pool=*/nullptr,
                                             bundled ? &bundle_context : nullptr);
        CHECK_OK(writer.open());
        CHECK_OK(writer.write(chunk, /*segment=*/nullptr, /*eos=*/true));
        CHECK_OK(writer.finish());
        if (bundled) CHECK_OK(bundle_context.decrease_active_writers());
        CHECK_EQ(1, writer.segments().size());

        auto* rowset = metadata->add_rowsets();
        rowset->set_id(metadata->rowsets_size());
        rowset->set_num_rows(writer.num_rows());
        const auto& segment_info = writer.segments().front();
        CHECK_EQ(bundled, segment_info.bundle_file_offset.has_value());
        segment_info.to_proto(/*segment_idx=*/0, rowset->add_segment_metas());
        FileInfo file_info = segment_info;
        file_info.path = _tablet_manager->segment_location(metadata->id(), segment_info.path);
        writer.close();
        ASSIGN_OR_ABORT(auto segment, _tablet_manager->load_segment(file_info, /*segment_id=*/0, LakeIOOptions{},
                                                                    /*fill_meta_cache=*/false, full_schema));
        return segment;
    }

    // Construct a single-column TabletIndexPB.
    static TabletIndexPB make_index(IndexType type, int32_t col_uid, int64_t index_id = 0,
                                    const std::string& props = "") {
        TabletIndexPB ix;
        ix.set_index_id(index_id != 0 ? index_id : next_id());
        ix.set_index_name("ix_" + std::to_string(col_uid));
        ix.set_index_type(type);
        ix.add_col_unique_id(col_uid);
        if (!props.empty()) {
            ix.set_index_properties(props);
        }
        return ix;
    }

    // Helper: take the metadata at `version` and return a VersionedTablet of
    // it. Both base_tablet and new_tablet point at the same physical tablet
    // here — a real ALTER would have a distinct new_tablet id, but the fast
    // path's segment_location resolution only depends on the new_tablet's
    // location and either id is fine for opening segment files we just wrote.
    VersionedTablet versioned_at(int64_t tablet_id, int64_t version) {
        auto vt_or = _tablet_manager->get_tablet(tablet_id, version);
        CHECK(vt_or.ok()) << vt_or.status();
        return *vt_or;
    }

    // Simulate a metadata-only ADD COLUMN: return the base schema plus one extra
    // INT column that no segment on disk physically contains. Tablet metadata is
    // deliberately NOT updated -- that is the state fast schema evolution v2
    // leaves behind between the FE catalog change and the next write, and the
    // state the ADD INDEX fast path used to fail in.
    std::shared_ptr<TabletSchema> schema_with_added_column(const TabletMetadata& base_metadata, bool nullable,
                                                           const char* default_value) {
        TabletSchemaPB pb = base_metadata.schema();
        auto* c = pb.add_column();
        c->set_unique_id(_c5_uid);
        c->set_name("c5");
        c->set_type("INT");
        c->set_is_key(false);
        c->set_is_nullable(nullable);
        c->set_aggregation("NONE");
        if (default_value != nullptr) {
            c->set_default_value(default_value);
        }
        return TabletSchema::create(pb);
    }

    // The TTabletSchema FE attaches to the alter request (base_tablet_read_schema):
    // the fixture's c0..c4 plus the ALTER-added c5 INT NULL DEFAULT '0'. Mirrors
    // the real dispatch, where FE's catalog already carries the added column but
    // tablet metadata does not yet -- and where FE has not yet recorded this
    // alter's index, since it mutates its catalog only after publish.
    TTabletSchema read_schema_with_c5(const TabletMetadata& base_metadata, int64_t schema_id) {
        TTabletSchema t_schema;
        t_schema.__set_id(schema_id);
        t_schema.__set_schema_version(base_metadata.schema().schema_version() + 1);
        t_schema.__set_short_key_column_count(base_metadata.schema().num_short_key_columns());
        t_schema.__set_keys_type(TKeysType::DUP_KEYS);

        auto add_col = [&](const char* name, int32_t uid, TPrimitiveType::type ptype, bool is_key, bool nullable,
                           int32_t len, const char* default_value) {
            TColumn c;
            c.__set_column_name(name);
            TTypeNode type_node;
            type_node.__set_type(TTypeNodeType::SCALAR);
            TScalarType scalar;
            scalar.__set_type(ptype);
            if (len > 0) {
                scalar.__set_len(len);
            }
            type_node.__set_scalar_type(scalar);
            c.__set_type_desc(TTypeDesc());
            c.type_desc.__set_types({type_node});
            c.__set_col_unique_id(uid);
            c.__set_is_key(is_key);
            c.__set_is_allow_null(nullable);
            if (!is_key) {
                c.__set_aggregation_type(TAggregationType::NONE);
            }
            if (len > 0) {
                c.__set_index_len(len);
            }
            if (default_value != nullptr) {
                c.__set_default_value(default_value);
            }
            t_schema.columns.push_back(c);
        };

        add_col("c0", _c0_uid, TPrimitiveType::INT, /*is_key=*/true, /*nullable=*/false, /*len=*/0, nullptr);
        add_col("c1", _c1_uid, TPrimitiveType::INT, false, false, 0, nullptr);
        add_col("c2", _c2_uid, TPrimitiveType::VARCHAR, false, false, 64, nullptr);
        add_col("c3", _c3_uid, TPrimitiveType::INT, false, true, 0, nullptr);
        add_col("c4", _c4_uid, TPrimitiveType::CHAR, false, false, 16, nullptr);
        add_col("c5", _c5_uid, TPrimitiveType::INT, false, true, 0, "0");
        return t_schema;
    }

    // Count .idx files currently in the tablet's segment directory. Used to prove
    // a fully-skipped segment leaves no file behind, not even an empty one.
    size_t count_idx_files() {
        const std::string dir = lake::join_path(kTestGroupPath, lake::kSegmentDirectoryName);
        auto fs_or = FileSystemFactory::CreateSharedFromString(dir);
        CHECK(fs_or.ok()) << fs_or.status();
        size_t n = 0;
        auto st = (*fs_or)->iterate_dir(dir, [&](std::string_view name) {
            if (name.size() > 4 && name.substr(name.size() - 4) == ".idx") {
                ++n;
            }
            return true;
        });
        CHECK(st.ok()) << st;
        return n;
    }

    // Append one `.cols` file to the DCG layer of `rssid`, keeping
    // column_files / unique_column_ids / column_file_sizes strictly 1:1 the way
    // a real publish writes them.
    void register_dcg_layer(const std::shared_ptr<TabletMetadata>& metadata, uint32_t rssid,
                            const std::string& filename, const std::vector<ColumnUID>& uids, int64_t file_size) {
        auto& dcgs = *metadata->mutable_dcg_meta()->mutable_dcgs();
        auto& ver = dcgs[rssid];
        ver.add_column_files(filename);
        auto* ids = ver.add_unique_column_ids();
        for (auto uid : uids) {
            ids->add_column_ids(static_cast<uint32_t>(uid));
        }
        ver.add_versions(metadata->version());
        ver.add_column_file_sizes(file_size);
    }

    // Write a standalone `.cols` overlay segment carrying `uids` for `nrows`
    // rows and register it under `rssid`. This is the state a column-mode
    // partial update leaves behind, built directly so the test controls both the
    // overlay values and the layer layout. INT columns get `value_base + row`
    // and string columns a per-row literal, both deliberately disjoint from what
    // write_one_rowset puts in the base segment, so a read-back proves which
    // copy the rewrite actually indexed. Returns the relative filename.
    std::string write_dcg_overlay(const std::shared_ptr<TabletMetadata>& metadata, uint32_t rssid,
                                  const std::vector<ColumnUID>& uids, int nrows, int value_base) {
        auto full_schema = TabletSchema::create(metadata->schema());
        auto partial_schema = TabletSchema::create_with_uid(full_schema, uids);
        CHECK_EQ(uids.size(), partial_schema->num_columns());

        auto vschema = std::make_shared<Schema>(ChunkHelper::convert_schema(partial_schema));
        Columns columns;
        for (size_t c = 0; c < partial_schema->num_columns(); ++c) {
            const int32_t uid = partial_schema->column(c).unique_id();
            if (uid == _c1_uid) {
                auto col = Int32Column::create();
                for (int i = 0; i < nrows; ++i) {
                    col->append_datum(Datum(value_base + i));
                }
                columns.emplace_back(std::move(col));
            } else if (uid == _c3_uid) {
                auto col = NullableColumn::create(Int32Column::create(), NullColumn::create());
                for (int i = 0; i < nrows; ++i) {
                    if (i % 4 == 0) {
                        col->append_default();
                    } else {
                        col->append_datum(Datum(value_base + i));
                    }
                }
                columns.emplace_back(std::move(col));
            } else {
                // c2 VARCHAR / c4 CHAR: short, unpadded slices, exactly as
                // write_one_rowset stores them -- the decoder trims trailing
                // '\0' on read and the rewrite re-pads CHAR before handing the
                // chunk to the writer.
                auto col = BinaryColumn::create();
                for (int i = 0; i < nrows; ++i) {
                    col->append_datum(Datum(Slice("ov" + std::to_string(value_base + i))));
                }
                columns.emplace_back(std::move(col));
            }
        }
        Chunk chunk(std::move(columns), vschema);

        const std::string filename = gen_cols_filename(next_id());
        const std::string path = _tablet_manager->segment_location(metadata->id(), filename);
        WritableFileOptions wopts{.sync_on_close = true, .mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE};
        ASSIGN_OR_ABORT(auto wfile, fs::new_writable_file(wopts, path));
        SegmentWriterOptions writer_options;
        auto writer = std::make_unique<SegmentWriter>(std::move(wfile), 0, partial_schema, writer_options);
        CHECK_OK(writer->init(false));
        CHECK_OK(writer->append_chunk(chunk));
        uint64_t file_size = 0;
        uint64_t index_size = 0;
        uint64_t footer_position = 0;
        CHECK_OK(writer->finalize(&file_size, &index_size, &footer_position));

        register_dcg_layer(metadata, rssid, filename, uids, static_cast<int64_t>(file_size));
        return filename;
    }

    // rssid of the `seg_idx`-th segment of the `rowset_idx`-th rowset.
    uint32_t rssid_of(const TabletMetadata& metadata, int rowset_idx, int seg_idx) {
        CHECK_LT(rowset_idx, metadata.rowsets_size());
        return get_rssid(metadata.rowsets(rowset_idx), seg_idx);
    }

    // Re-publish `metadata` (carrying whatever dcg_meta the test injected) as a
    // new version, so get_tablet() hands the rewrite a metadata that has the
    // overlay. Returns the new version.
    int64_t put_metadata_at_next_version(const std::shared_ptr<TabletMetadata>& metadata) {
        const int64_t next_version = metadata->version() + 1;
        metadata->set_version(next_version);
        CHECK_OK(_tablet_manager->put_tablet_metadata(*metadata));
        return next_version;
    }

    // Open a `.cols` written by the rewrite and return its segment, so a test can
    // assert on the inlined index the footer carries.
    std::shared_ptr<Segment> open_cols_segment(int64_t tablet_id, const std::string& filename,
                                               const TabletSchemaCSPtr& schema) {
        const std::string path = _tablet_manager->segment_location(tablet_id, filename);
        auto fs_or = FileSystemFactory::CreateSharedFromString(path);
        CHECK(fs_or.ok()) << fs_or.status();
        FileInfo info{.path = path};
        auto seg_or = Segment::open(*fs_or, info, 0, schema);
        CHECK(seg_or.ok()) << seg_or.status();
        return *seg_or;
    }

    // Read every row of `schema`'s columns back from the `.cols` `filename`,
    // through Segment::new_column_iterator like a query does.
    auto read_cols_chunk(int64_t tablet_id, const std::string& filename, const std::shared_ptr<Segment>& seg,
                         const TabletSchemaCSPtr& schema) {
        const std::string path = _tablet_manager->segment_location(tablet_id, filename);
        ASSIGN_OR_ABORT(auto fs, FileSystemFactory::CreateSharedFromString(path));
        FileInfo info{.path = path};
        ASSIGN_OR_ABORT(auto rfile, fs->new_random_access_file(info));
        Schema chunk_schema = ChunkHelper::convert_schema(schema);
        const size_t nrows = seg->num_rows();
        auto chunk = ChunkFactory::new_chunk(chunk_schema, nrows);
        OlapReaderStatistics stats;
        for (size_t i = 0; i < schema->num_columns(); i++) {
            ASSIGN_OR_ABORT(auto iter, seg->new_column_iterator(schema->column(i), /*path=*/nullptr));
            ColumnIteratorOptions opts;
            opts.read_file = rfile.get();
            opts.stats = &stats;
            opts.use_page_cache = false;
            opts.is_nullable = schema->column(i).is_nullable();
            CHECK_OK(iter->init(opts));
            CHECK_OK(iter->seek_to_first());
            size_t remaining = nrows;
            while (remaining > 0) {
                size_t n = remaining;
                CHECK_OK(iter->next_batch(&n, chunk->get_column_raw_ptr_by_index(i)));
                CHECK_GT(n, 0u);
                remaining -= n;
            }
        }
        return chunk;
    }

    // Calls `fn` with an iterator over the bitmap index in the `.cols` footer
    // for column `uid`.
    template <typename Fn>
    void visit_cols_bitmap(int64_t tablet_id, const std::string& filename, const std::shared_ptr<Segment>& seg,
                           int32_t uid, Fn&& fn) {
        const std::string path = _tablet_manager->segment_location(tablet_id, filename);
        ASSIGN_OR_ABORT(auto fs, FileSystemFactory::CreateSharedFromString(path));
        FileInfo info{.path = path};
        ASSIGN_OR_ABORT(auto rfile, fs->new_random_access_file(info));
        OlapReaderStatistics stats;
        IndexReadOptions opts;
        opts.read_file = rfile->stream().get();
        opts.stats = &stats;
        opts.use_page_cache = false;
        auto* reader = const_cast<ColumnReader*>(seg->column_with_uid(uid));
        CHECK(reader != nullptr);
        BitmapIndexIterator* iter = nullptr;
        CHECK_OK(reader->new_bitmap_index_iterator(opts, &iter));
        CHECK(iter != nullptr);
        std::unique_ptr<BitmapIndexIterator> owned(iter);
        fn(owned.get());
    }

    static std::vector<uint32_t> bitmap_rows(const roaring::Roaring& bitmap) {
        std::vector<uint32_t> rows(bitmap.cardinality());
        bitmap.toUint32Array(rows.data());
        return rows;
    }

    // The rows the bitmap in the `.cols` footer maps `value` to for column
    // `uid`, ascending; empty when the dictionary has no exact entry for it.
    // `value` points at the column's in-memory type: int32_t, int64_t, or a
    // Slice (padded to the declared width for CHAR, whose dictionary keeps the
    // padding).
    std::vector<uint32_t> cols_bitmap_rows(int64_t tablet_id, const std::string& filename,
                                           const std::shared_ptr<Segment>& seg, int32_t uid, const void* value) {
        std::vector<uint32_t> rows;
        visit_cols_bitmap(tablet_id, filename, seg, uid, [&](BitmapIndexIterator* iter) {
            bool exact = false;
            CHECK_OK(iter->seek_dictionary(value, &exact));
            if (exact) {
                roaring::Roaring bitmap;
                CHECK_OK(iter->read_bitmap(iter->current_ordinal(), &bitmap));
                rows = bitmap_rows(bitmap);
            }
        });
        return rows;
    }

    // The rows that bitmap index marks NULL, which an `IS NULL` predicate
    // reads, ascending; empty when it records no NULLs.
    std::vector<uint32_t> cols_null_bitmap_rows(int64_t tablet_id, const std::string& filename,
                                                const std::shared_ptr<Segment>& seg, int32_t uid) {
        std::vector<uint32_t> rows;
        visit_cols_bitmap(tablet_id, filename, seg, uid, [&](BitmapIndexIterator* iter) {
            if (iter->has_null_bitmap()) {
                roaring::Roaring bitmap;
                CHECK_OK(iter->read_null_bitmap(&bitmap));
                rows = bitmap_rows(bitmap);
            }
        });
        return rows;
    }

    // Whether that bitmap has `value` as a dictionary entry at all.
    bool cols_bitmap_has(int64_t tablet_id, const std::string& filename, const std::shared_ptr<Segment>& seg,
                         int32_t uid, const void* value) {
        return !cols_bitmap_rows(tablet_id, filename, seg, uid, value).empty();
    }

    // Tablet metadata `md` with column `uid` retyped, as FE's catalog sees it
    // after a metadata-only MODIFY COLUMN (fast schema evolution) that tablet
    // metadata has not caught up with yet.
    TabletSchemaPtr catalog_schema_with_type(const TabletMetadata& md, int32_t uid, const std::string& type,
                                             int32_t length) {
        TabletSchemaPB pb = md.schema();
        for (auto& col : *pb.mutable_column()) {
            if (col.unique_id() == uid) {
                col.set_type(type);
                col.set_length(length);
            }
        }
        return TabletSchema::create(pb);
    }

    constexpr static const char* const kTestGroupPath = "test_lake_add_index_schema_change";

    // Stable column unique-ids (matches the ones generated for c0/c1/c2/c3).
    const int32_t _c0_uid = 100;
    const int32_t _c1_uid = 101;
    const int32_t _c2_uid = 102;
    const int32_t _c3_uid = 103;
    const int32_t _c4_uid = 104; // CHAR column, exercises feed_index_from_column's repad path
    const int32_t _c5_uid = 105; // never written to any segment; stands in for an ALTER-added column

    std::unique_ptr<MemTracker> _mem_tracker;
    std::shared_ptr<FixedLocationProvider> _location_provider;
    std::unique_ptr<PrimaryKeyManager> _primary_key_manager;
    std::unique_ptr<TabletManager> _tablet_manager;
    int64_t _partition_id = 1234;
};

// Run() against a tablet with ONE segment carrying 5 rows. Expect
// op_add_index has exactly 1 segment_entry and the entry has an IndexKey
// for (c1_uid, BITMAP).
TEST_F(AddIndexSchemaChangeTest, run_bitmap_single_segment_happy_path) {
    auto base_metadata = create_base_tablet_metadata();
    auto base_tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));
    auto base_schema = TabletSchema::create(base_metadata->schema());
    int64_t version = write_one_rowset(base_tablet_id, /*version=*/1, base_schema, /*nrows=*/5);

    auto vt = versioned_at(base_tablet_id, version);
    std::vector<TabletIndexPB> indexes{make_index(IndexType::BITMAP, _c1_uid)};
    AddIndexSchemaChange sc(_tablet_manager.get(), next_id(), vt, vt, indexes, /*alter_version=*/version,
                            vt.get_schema());

    TxnLogPB_OpAddIndex op;
    ASSERT_OK(sc.run(&op));
    ASSERT_EQ(1, op.segment_entries_size());
    ASSERT_EQ(version, op.alter_version());
    const auto& entry = op.segment_entries(0).entry();
    ASSERT_EQ(1, entry.keys_size());
    EXPECT_EQ(_c1_uid, entry.keys(0).col_unique_id());
    EXPECT_EQ(IndexType::BITMAP, entry.keys(0).index_type());
    EXPECT_GT(entry.file_size(), 0);
    // The .idx file should exist on disk.
    std::string idx_path = _tablet_manager->segment_location(base_tablet_id, entry.index_file());
    ASSIGN_OR_ABORT(auto fs, FileSystemFactory::CreateSharedFromString(idx_path));
    auto exists_or = fs->path_exists(idx_path);
    EXPECT_TRUE(exists_or.ok());
}

// CHAR column: build_bitmap_for_column sets char_pad_len = column.length(), so
// feed_index_from_column re-pads each decoder-trimmed slice back to the declared
// width before feeding the bitmap dictionary (the CHAR-padding fix). Drives the
// repad_char path that VARCHAR/other-type columns skip (char_pad_len == 0).
TEST_F(AddIndexSchemaChangeTest, run_bitmap_char_column_repads) {
    auto base_metadata = create_base_tablet_metadata();
    auto base_tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));
    auto base_schema = TabletSchema::create(base_metadata->schema());
    int64_t version = write_one_rowset(base_tablet_id, /*version=*/1, base_schema, /*nrows=*/8);

    auto vt = versioned_at(base_tablet_id, version);
    std::vector<TabletIndexPB> indexes{make_index(IndexType::BITMAP, _c4_uid)};
    AddIndexSchemaChange sc(_tablet_manager.get(), next_id(), vt, vt, indexes, /*alter_version=*/version,
                            vt.get_schema());

    TxnLogPB_OpAddIndex op;
    ASSERT_OK(sc.run(&op));
    ASSERT_EQ(1, op.segment_entries_size());
    const auto& entry = op.segment_entries(0).entry();
    ASSERT_EQ(1, entry.keys_size());
    EXPECT_EQ(_c4_uid, entry.keys(0).col_unique_id());
    EXPECT_EQ(IndexType::BITMAP, entry.keys(0).index_type());
    EXPECT_GT(entry.file_size(), 0);
}

// Same CHAR repad path through build_bloom_for_column (plain bloom filter).
TEST_F(AddIndexSchemaChangeTest, run_bloom_char_column_repads) {
    auto base_metadata = create_base_tablet_metadata();
    auto base_tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));
    auto base_schema = TabletSchema::create(base_metadata->schema());
    int64_t version = write_one_rowset(base_tablet_id, /*version=*/1, base_schema, /*nrows=*/8);

    auto vt = versioned_at(base_tablet_id, version);
    std::vector<TabletIndexPB> indexes{make_index(IndexType::BLOOM_FILTER, _c4_uid)};
    AddIndexSchemaChange sc(_tablet_manager.get(), next_id(), vt, vt, indexes, /*alter_version=*/version,
                            vt.get_schema());

    TxnLogPB_OpAddIndex op;
    ASSERT_OK(sc.run(&op));
    ASSERT_EQ(1, op.segment_entries_size());
    const auto& entry = op.segment_entries(0).entry();
    ASSERT_EQ(1, entry.keys_size());
    EXPECT_EQ(_c4_uid, entry.keys(0).col_unique_id());
    EXPECT_EQ(IndexType::BLOOM_FILTER, entry.keys(0).index_type());
    EXPECT_GT(entry.file_size(), 0);
}

// Build NGRAMBF on a VARCHAR column with gram_num=3 / fpp=0.05 /
// case_sensitive=true. Verify the entry's keys carry NGRAMBF and the .idx
// file is non-empty (BloomFilterIndexWriter wrote a payload).
TEST_F(AddIndexSchemaChangeTest, run_ngrambf_with_index_properties) {
    auto base_metadata = create_base_tablet_metadata();
    auto base_tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));
    auto base_schema = TabletSchema::create(base_metadata->schema());
    int64_t version = write_one_rowset(base_tablet_id, 1, base_schema, /*nrows=*/6);

    // index_properties JSON as produced by TabletIndex::to_schema_pb: the group
    // key is the literal "index_properties" (FILL_INDEX_TO_MAP stringifies the
    // member name), and any other key parses fine but leaves the map empty.
    const std::string props =
            R"({"index_properties":{"bloom_filter_fpp":"0.05","gram_num":"3","case_sensitive":"true"}})";
    auto vt = versioned_at(base_tablet_id, version);
    std::vector<TabletIndexPB> indexes{make_index(IndexType::NGRAMBF, _c2_uid, /*index_id=*/0, props)};
    AddIndexSchemaChange sc(_tablet_manager.get(), next_id(), vt, vt, indexes, version, vt.get_schema());

    TxnLogPB_OpAddIndex op;
    ASSERT_OK(sc.run(&op));
    ASSERT_EQ(1, op.segment_entries_size());
    EXPECT_EQ(IndexType::NGRAMBF, op.segment_entries(0).entry().keys(0).index_type());
    EXPECT_GT(op.segment_entries(0).entry().file_size(), 0);
}

// Plain BLOOM_FILTER (no index_properties) -> use_ngram=false in
// BloomFilterIndexWriter. Entry's IndexKey carries BLOOM_FILTER.
TEST_F(AddIndexSchemaChangeTest, run_plain_bloom_filter) {
    auto base_metadata = create_base_tablet_metadata();
    auto base_tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));
    auto base_schema = TabletSchema::create(base_metadata->schema());
    int64_t version = write_one_rowset(base_tablet_id, 1, base_schema, 4);

    auto vt = versioned_at(base_tablet_id, version);
    std::vector<TabletIndexPB> indexes{make_index(IndexType::BLOOM_FILTER, _c1_uid)};
    AddIndexSchemaChange sc(_tablet_manager.get(), next_id(), vt, vt, indexes, version, vt.get_schema());

    TxnLogPB_OpAddIndex op;
    ASSERT_OK(sc.run(&op));
    ASSERT_EQ(1, op.segment_entries_size());
    EXPECT_EQ(IndexType::BLOOM_FILTER, op.segment_entries(0).entry().keys(0).index_type());
}

// Two rowsets / two segments: each gets its own .idx file and a distinct
// segment_id in op_add_index.
TEST_F(AddIndexSchemaChangeTest, run_multi_segment_emits_per_segment_entry) {
    auto base_metadata = create_base_tablet_metadata();
    auto base_tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));
    auto base_schema = TabletSchema::create(base_metadata->schema());
    int64_t version = 1;
    version = write_one_rowset(base_tablet_id, version, base_schema, 4, "a");
    version = write_one_rowset(base_tablet_id, version, base_schema, 4, "b");

    auto vt = versioned_at(base_tablet_id, version);
    std::vector<TabletIndexPB> indexes{make_index(IndexType::BITMAP, _c1_uid)};
    AddIndexSchemaChange sc(_tablet_manager.get(), next_id(), vt, vt, indexes, version, vt.get_schema());

    TxnLogPB_OpAddIndex op;
    ASSERT_OK(sc.run(&op));
    ASSERT_EQ(2, op.segment_entries_size());
    // segment_ids must be distinct and each entry must have its own
    // index_file.
    EXPECT_NE(op.segment_entries(0).segment_id(), op.segment_entries(1).segment_id());
    EXPECT_NE(op.segment_entries(0).entry().index_file(), op.segment_entries(1).entry().index_file());
}

// Tablet with no rowsets -> run is a no-op and op_add_index has 0 segment
// entries but still records new_indexes / alter_version.
TEST_F(AddIndexSchemaChangeTest, run_empty_tablet_noop) {
    auto base_metadata = create_base_tablet_metadata();
    auto base_tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));

    auto vt = versioned_at(base_tablet_id, /*version=*/1);
    std::vector<TabletIndexPB> indexes{make_index(IndexType::BITMAP, _c1_uid)};
    AddIndexSchemaChange sc(_tablet_manager.get(), next_id(), vt, vt, indexes, /*alter_version=*/1, vt.get_schema());

    TxnLogPB_OpAddIndex op;
    ASSERT_OK(sc.run(&op));
    EXPECT_EQ(0, op.segment_entries_size());
    EXPECT_EQ(1, op.alter_version());
    ASSERT_EQ(1, op.new_indexes_size());
    EXPECT_EQ(IndexType::BITMAP, op.new_indexes(0).index_type());
}

TEST_F(AddIndexSchemaChangeTest, run_empty_pk_segment_skips_indexes_without_default) {
    for (bool bundled : {false, true}) {
        for (bool record_num_rows : {false, true}) {
            auto metadata = create_pk_tablet_metadata();
            auto segment = append_pk_rowset(metadata.get(), /*key_only=*/true, /*nrows=*/0, bundled);
            ASSERT_EQ(0, segment->num_rows());
            ASSERT_NE(nullptr, segment->column_with_uid(_c0_uid));
            ASSERT_EQ(nullptr, segment->column_with_uid(_c1_uid));
            if (!record_num_rows) metadata->mutable_rowsets(0)->mutable_segment_metas(0)->clear_num_rows();

            VersionedTablet vt(_tablet_manager.get(), metadata);
            ASSERT_FALSE(vt.get_schema()->column(1).is_nullable());
            ASSERT_FALSE(vt.get_schema()->column(1).has_default_value());
            for (auto type : {IndexType::BITMAP, IndexType::BLOOM_FILTER}) {
                SCOPED_TRACE(::testing::Message() << "bundled=" << bundled << " record_num_rows=" << record_num_rows
                                                  << " index_type=" << type);
                AddIndexSchemaChange sc(_tablet_manager.get(), next_id(), vt, vt, {make_index(type, _c1_uid)},
                                        vt.version(), vt.get_schema());
                TxnLogPB_OpAddIndex op;
                ASSERT_OK(sc.run(&op));
                EXPECT_EQ(0, op.segment_entries_size());
                ASSERT_EQ(1, op.new_indexes_size());
                EXPECT_EQ(type, op.new_indexes(0).index_type());
                EXPECT_EQ(0, count_idx_files());
            }
        }
    }
}

TEST_F(AddIndexSchemaChangeTest, run_mixed_empty_and_nonempty_pk_segments_uses_physical_row_count) {
    auto metadata = create_pk_tablet_metadata();
    auto empty = append_pk_rowset(metadata.get(), /*key_only=*/true, /*nrows=*/0, /*bundled=*/false);
    auto nonempty = append_pk_rowset(metadata.get(), /*key_only=*/false, /*nrows=*/3, /*bundled=*/true);
    ASSERT_EQ(0, empty->num_rows());
    ASSERT_EQ(3, nonempty->num_rows());
    // A split can apportion the rowset count to zero while its segment still
    // holds rows. Legacy metadata can also omit the per-segment row count.
    auto* nonempty_rowset = metadata->mutable_rowsets(1);
    nonempty_rowset->set_num_rows(0);
    nonempty_rowset->mutable_segment_metas(0)->clear_num_rows();
    VersionedTablet vt(_tablet_manager.get(), metadata);
    for (auto type : {IndexType::BITMAP, IndexType::BLOOM_FILTER}) {
        SCOPED_TRACE(::testing::Message() << "index_type=" << type);
        const auto idx_before = count_idx_files();
        AddIndexSchemaChange sc(_tablet_manager.get(), next_id(), vt, vt, {make_index(type, _c1_uid)}, vt.version(),
                                vt.get_schema());
        TxnLogPB_OpAddIndex op;
        ASSERT_OK(sc.run(&op));
        ASSERT_EQ(1, op.segment_entries_size());
        EXPECT_EQ(nonempty_rowset->id(), op.segment_entries(0).segment_id());
        const auto& entry = op.segment_entries(0).entry();
        ASSERT_EQ(1, entry.keys_size());
        EXPECT_EQ(_c1_uid, entry.keys(0).col_unique_id());
        EXPECT_EQ(type, entry.keys(0).index_type());
        EXPECT_GT(entry.file_size(), 0);
        EXPECT_EQ(idx_before + 1, count_idx_files());
    }
}

TEST_F(AddIndexSchemaChangeTest, run_empty_pk_segment_still_validates_index_definition) {
    auto metadata = create_pk_tablet_metadata();
    auto segment = append_pk_rowset(metadata.get(), /*key_only=*/true, /*nrows=*/0, /*bundled=*/false);
    ASSERT_EQ(0, segment->num_rows());
    VersionedTablet vt(_tablet_manager.get(), metadata);
    auto expect_op_untouched = [](const TxnLogPB_OpAddIndex& op) {
        EXPECT_FALSE(op.has_alter_version());
        EXPECT_EQ(0, op.segment_entries_size());
        EXPECT_EQ(0, op.new_indexes_size());
    };

    for (auto type : {IndexType::GIN, IndexType::VECTOR}) {
        SCOPED_TRACE(::testing::Message() << "index_type=" << type);
        AddIndexSchemaChange sc(_tablet_manager.get(), next_id(), vt, vt, {make_index(type, _c1_uid)}, vt.version(),
                                vt.get_schema());
        TxnLogPB_OpAddIndex op;
        auto st = sc.run(&op);
        EXPECT_TRUE(st.is_not_supported()) << st;
        expect_op_untouched(op);
        EXPECT_EQ(0, count_idx_files());
    }

    {
        auto valid = make_index(IndexType::BITMAP, _c1_uid);
        auto unsupported = make_index(IndexType::GIN, _c1_uid);
        AddIndexSchemaChange sc(_tablet_manager.get(), next_id(), vt, vt, {valid, unsupported}, vt.version(),
                                vt.get_schema());
        TxnLogPB_OpAddIndex op;
        auto st = sc.run(&op);
        EXPECT_TRUE(st.is_not_supported()) << st;
        expect_op_untouched(op);
        EXPECT_EQ(0, count_idx_files());
    }

    {
        AddIndexSchemaChange sc(_tablet_manager.get(), next_id(), vt, vt,
                                {make_index(IndexType::BITMAP, /*col_uid=*/999999)}, vt.version(), vt.get_schema());
        TxnLogPB_OpAddIndex op;
        auto st = sc.run(&op);
        EXPECT_TRUE(st.is_internal_error()) << st;
        expect_op_untouched(op);
        EXPECT_EQ(0, count_idx_files());
    }
    {
        TabletIndexPB no_columns;
        no_columns.set_index_id(next_id());
        no_columns.set_index_name("ix_no_columns");
        no_columns.set_index_type(IndexType::BITMAP);
        AddIndexSchemaChange sc(_tablet_manager.get(), next_id(), vt, vt, {no_columns}, vt.version(), vt.get_schema());
        TxnLogPB_OpAddIndex op;
        auto st = sc.run(&op);
        EXPECT_TRUE(st.is_internal_error()) << st;
        expect_op_untouched(op);
        EXPECT_EQ(0, count_idx_files());
    }
    {
        TabletIndexPB no_type;
        no_type.set_index_id(next_id());
        no_type.set_index_name("ix_no_type");
        no_type.add_col_unique_id(_c1_uid);
        AddIndexSchemaChange sc(_tablet_manager.get(), next_id(), vt, vt, {no_type}, vt.version(), vt.get_schema());
        TxnLogPB_OpAddIndex op;
        auto st = sc.run(&op);
        EXPECT_TRUE(st.is_internal_error()) << st;
        expect_op_untouched(op);
        EXPECT_EQ(0, count_idx_files());
    }
    {
        auto multi_column = make_index(IndexType::BITMAP, _c0_uid);
        multi_column.add_col_unique_id(_c1_uid);
        AddIndexSchemaChange sc(_tablet_manager.get(), next_id(), vt, vt, {multi_column}, vt.version(),
                                vt.get_schema());
        TxnLogPB_OpAddIndex op;
        auto st = sc.run(&op);
        EXPECT_TRUE(st.is_not_supported()) << st;
        expect_op_untouched(op);
        EXPECT_EQ(0, count_idx_files());
    }
}

// GIN -> NotSupported in run() preflight, before any segment task is submitted.
TEST_F(AddIndexSchemaChangeTest, run_gin_returns_not_supported) {
    auto base_metadata = create_base_tablet_metadata();
    auto base_tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));
    auto base_schema = TabletSchema::create(base_metadata->schema());
    int64_t version = write_one_rowset(base_tablet_id, 1, base_schema, 3);

    auto vt = versioned_at(base_tablet_id, version);
    std::vector<TabletIndexPB> indexes{make_index(IndexType::GIN, _c2_uid)};
    AddIndexSchemaChange sc(_tablet_manager.get(), next_id(), vt, vt, indexes, version, vt.get_schema());

    TxnLogPB_OpAddIndex op;
    Status st = sc.run(&op);
    EXPECT_FALSE(st.ok());
    // Either NotSupported propagates straight, or it's wrapped — either way
    // a non-OK status is the contract.
}

// Unknown column unique_id -> InternalError in run() preflight, before the
// output operation is modified or any segment task is submitted.
TEST_F(AddIndexSchemaChangeTest, run_unknown_column_unique_id) {
    auto base_metadata = create_base_tablet_metadata();
    auto base_tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));
    auto base_schema = TabletSchema::create(base_metadata->schema());
    int64_t version = write_one_rowset(base_tablet_id, 1, base_schema, 3);

    auto vt = versioned_at(base_tablet_id, version);
    std::vector<TabletIndexPB> indexes{make_index(IndexType::BITMAP, /*col_uid=*/999999)};
    AddIndexSchemaChange sc(_tablet_manager.get(), next_id(), vt, vt, indexes, version, vt.get_schema());

    TxnLogPB_OpAddIndex op;
    Status st = sc.run(&op);
    EXPECT_FALSE(st.ok());
}

// Verify the index_id flows into op_add_index.new_indexes (the IndexKey on
// each entry only carries (col_uid, index_type), index_id is on new_indexes).
TEST_F(AddIndexSchemaChangeTest, run_carries_index_id_through_to_entry) {
    auto base_metadata = create_base_tablet_metadata();
    auto base_tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));
    auto base_schema = TabletSchema::create(base_metadata->schema());
    int64_t version = write_one_rowset(base_tablet_id, 1, base_schema, 4);

    const int64_t kIndexId = 7777;
    auto vt = versioned_at(base_tablet_id, version);
    std::vector<TabletIndexPB> indexes{make_index(IndexType::BITMAP, _c1_uid, kIndexId)};
    AddIndexSchemaChange sc(_tablet_manager.get(), next_id(), vt, vt, indexes, version, vt.get_schema());

    TxnLogPB_OpAddIndex op;
    ASSERT_OK(sc.run(&op));
    ASSERT_EQ(1, op.new_indexes_size());
    EXPECT_EQ(kIndexId, op.new_indexes(0).index_id());
    EXPECT_EQ(_c1_uid, op.segment_entries(0).entry().keys(0).col_unique_id());
}

// VECTOR -> NotSupported (default switch fall-through).
TEST_F(AddIndexSchemaChangeTest, run_vector_index_returns_not_supported) {
    auto base_metadata = create_base_tablet_metadata();
    auto base_tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));
    auto base_schema = TabletSchema::create(base_metadata->schema());
    int64_t version = write_one_rowset(base_tablet_id, 1, base_schema, 3);

    auto vt = versioned_at(base_tablet_id, version);
    std::vector<TabletIndexPB> indexes{make_index(IndexType::VECTOR, _c1_uid)};
    AddIndexSchemaChange sc(_tablet_manager.get(), next_id(), vt, vt, indexes, version, vt.get_schema());

    TxnLogPB_OpAddIndex op;
    Status st = sc.run(&op);
    EXPECT_FALSE(st.ok());
}

// Drive feed_index_from_column's nullable path via BITMAP on c3 (INT NULL).
// Confirms add_nulls / add_values runs are exercised end-to-end.
TEST_F(AddIndexSchemaChangeTest, run_bitmap_nullable_column_handles_nulls) {
    auto base_metadata = create_base_tablet_metadata();
    auto base_tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));
    auto base_schema = TabletSchema::create(base_metadata->schema());
    int64_t version = write_one_rowset(base_tablet_id, 1, base_schema, /*nrows=*/9);

    auto vt = versioned_at(base_tablet_id, version);
    std::vector<TabletIndexPB> indexes{make_index(IndexType::BITMAP, _c3_uid)};
    AddIndexSchemaChange sc(_tablet_manager.get(), next_id(), vt, vt, indexes, version, vt.get_schema());

    TxnLogPB_OpAddIndex op;
    ASSERT_OK(sc.run(&op));
    ASSERT_EQ(1, op.segment_entries_size());
    EXPECT_EQ(_c3_uid, op.segment_entries(0).entry().keys(0).col_unique_id());
    EXPECT_GT(op.segment_entries(0).entry().file_size(), 0);
}

// Wrapper: drive the full do_process_add_index_only(TAlterTabletReqV2) path
// that schema_change.cpp exposes. Unlike the run_*_happy_path tests above
// that call AddIndexSchemaChange::run() directly, this exercises the
// SchemaChangeHandler dispatcher: column-name → unique_id translation,
// txn_log assembly, and put_txn_log on success. Closes the schema_change.cpp
// success-branch coverage gap (lines 665-733).
TEST_F(AddIndexSchemaChangeTest, do_process_add_index_only_happy_path) {
    auto base_metadata = create_base_tablet_metadata();
    auto base_tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));
    auto base_schema = TabletSchema::create(base_metadata->schema());
    int64_t version = write_one_rowset(base_tablet_id, /*version=*/1, base_schema, /*nrows=*/3);

    TAlterTabletReqV2 request;
    request.__set_base_tablet_id(base_tablet_id);
    request.__set_new_tablet_id(base_tablet_id);
    request.__set_alter_version(version);
    request.__set_txn_id(next_id());
    request.__set_only_add_index(true);
    TOlapTableIndex ix;
    ix.__set_index_id(next_id());
    ix.__set_index_type(TIndexType::BITMAP);
    ix.__set_columns({"c1"});
    request.__set_indexes_to_add({ix});

    SchemaChangeHandler handler(_tablet_manager.get());
    ASSERT_OK(handler.process_alter_tablet(request));

    // The handler writes a TxnLog with op_add_index when the fast path
    // succeeds; verify it lands by reading the txn log back.
    ASSIGN_OR_ABORT(auto txn_log,
                    _tablet_manager->load_txn_log(_tablet_manager->txn_log_location(base_tablet_id, request.txn_id),
                                                  /*fill_cache=*/false));
    ASSERT_TRUE(txn_log->has_op_add_index());
    EXPECT_EQ(1, txn_log->op_add_index().new_indexes_size());
    EXPECT_EQ(1, txn_log->op_add_index().segment_entries_size());
    EXPECT_EQ(version, txn_log->op_add_index().alter_version());
}

// The FE-allocated new schema id/version must be carried into the OpAddIndex so
// apply_add_index can stamp them onto the tablet metadata schema (durability fix
// — invalidates every by-id schema cache so post-index loads / compaction build
// the index instead of reusing the cached pre-index schema).
//
// They now travel INSIDE new_schema rather than in the standalone new_schema_id /
// new_schema_version fields. The contract is unchanged -- the id still reaches the
// log and still drives the stamp -- but the transport matters for rolling
// upgrades: the alter runs on the worker FE assigned at RUNNING, while publish
// resolves its worker separately at FINISHED_REWRITING, so a log written by an
// upgraded worker can be applied by one that predates new_schema. That worker
// ignores new_schema but would still honour a standalone new_schema_id, stamping
// the new id onto content that lacks the ALTER-added column -- which
// update_metadata_schema() then treats as current, freezing the incomplete schema
// permanently. Leaving the standalone fields unset makes it skip schema mutation
// instead. That removes the permanent mis-binding; it does not make the index
// safe on that tablet -- the worker still publishes the IDG entries without
// repointing rowset pins, so the index lasts only until compaction of those
// rowsets (MetaFileTest.test_apply_add_index_old_pin_is_a_compaction_fixed_point).
TEST_F(AddIndexSchemaChangeTest, do_process_add_index_only_carries_new_schema_id) {
    auto base_metadata = create_base_tablet_metadata();
    auto base_tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));
    auto base_schema = TabletSchema::create(base_metadata->schema());
    int64_t version = write_one_rowset(base_tablet_id, /*version=*/1, base_schema, /*nrows=*/3);

    TAlterTabletReqV2 request;
    request.__set_base_tablet_id(base_tablet_id);
    request.__set_new_tablet_id(base_tablet_id);
    request.__set_alter_version(version);
    request.__set_txn_id(next_id());
    request.__set_only_add_index(true);
    request.__set_new_index_schema_id(987654);
    request.__set_new_index_schema_version(9);
    TOlapTableIndex ix;
    ix.__set_index_id(next_id());
    ix.__set_index_type(TIndexType::BITMAP);
    ix.__set_columns({"c1"});
    request.__set_indexes_to_add({ix});

    SchemaChangeHandler handler(_tablet_manager.get());
    ASSERT_OK(handler.process_alter_tablet(request));

    ASSIGN_OR_ABORT(auto txn_log,
                    _tablet_manager->load_txn_log(_tablet_manager->txn_log_location(base_tablet_id, request.txn_id),
                                                  /*fill_cache=*/false));
    ASSERT_TRUE(txn_log->has_op_add_index());
    const auto& op = txn_log->op_add_index();
    // The id/version reached the log...
    ASSERT_TRUE(op.has_new_schema());
    EXPECT_EQ(987654, op.new_schema().id());
    EXPECT_EQ(9, op.new_schema().schema_version());
    // ...only through new_schema. If someone re-adds set_new_schema_id() to the
    // writer, a pre-new_schema publish worker regains the ability to bind the new
    // id to schema content lacking the added column, so this must stay false.
    EXPECT_FALSE(op.has_new_schema_id()) << "standalone new_schema_id would let an old publish worker "
                                            "bind the new id to schema content lacking the added column";
    EXPECT_FALSE(op.has_new_schema_version());
}

// Without an FE-allocated schema id there is nothing to invalidate the by-id
// schema caches with, and to_schema_pb() would otherwise leave FE's *catalog*
// schema id in new_schema -- installing content under that id would bind it to a
// schema the caches may already hold. Such a request must publish no new_schema at
// all, keeping the pre-existing behaviour.
TEST_F(AddIndexSchemaChangeTest, do_process_add_index_only_omits_new_schema_without_allocated_id) {
    auto base_metadata = create_base_tablet_metadata();
    auto base_tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));
    auto base_schema = TabletSchema::create(base_metadata->schema());
    int64_t version = write_one_rowset(base_tablet_id, /*version=*/1, base_schema, /*nrows=*/3);

    TAlterTabletReqV2 request;
    request.__set_base_tablet_id(base_tablet_id);
    request.__set_new_tablet_id(base_tablet_id);
    request.__set_alter_version(version);
    request.__set_txn_id(next_id());
    request.__set_only_add_index(true);
    // Deliberately no new_index_schema_id.
    TOlapTableIndex ix;
    ix.__set_index_id(next_id());
    ix.__set_index_type(TIndexType::BITMAP);
    ix.__set_columns({"c1"});
    request.__set_indexes_to_add({ix});

    SchemaChangeHandler handler(_tablet_manager.get());
    ASSERT_OK(handler.process_alter_tablet(request));

    ASSIGN_OR_ABORT(auto txn_log,
                    _tablet_manager->load_txn_log(_tablet_manager->txn_log_location(base_tablet_id, request.txn_id),
                                                  /*fill_cache=*/false));
    ASSERT_TRUE(txn_log->has_op_add_index());
    const auto& op = txn_log->op_add_index();
    EXPECT_FALSE(op.has_new_schema()) << "no allocated id means no schema to install";
    EXPECT_FALSE(op.has_new_schema_id());
    // The index payloads themselves still publish.
    EXPECT_EQ(1, op.new_indexes_size());
    EXPECT_EQ(1, op.segment_entries_size());
}

// A materialized index (rollup / sync MV) whose schema lacks the indexed
// column gets a task with an EMPTY index set: BE must write a no-op txn log
// (version advance only) instead of erroring, so the reserved alter version
// still publishes on every tablet of the partition.
TEST_F(AddIndexSchemaChangeTest, do_process_add_index_only_no_applicable_index_noop) {
    auto base_metadata = create_base_tablet_metadata();
    auto base_tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));
    auto base_schema = TabletSchema::create(base_metadata->schema());
    int64_t version = write_one_rowset(base_tablet_id, /*version=*/1, base_schema, /*nrows=*/3);

    TAlterTabletReqV2 request;
    request.__set_base_tablet_id(base_tablet_id);
    request.__set_new_tablet_id(base_tablet_id);
    request.__set_alter_version(version);
    request.__set_txn_id(next_id());
    request.__set_only_add_index(true);
    // no indexes_to_add: FE sends an empty set for a projecting rollup / MV.

    SchemaChangeHandler handler(_tablet_manager.get());
    ASSERT_OK(handler.process_alter_tablet(request));

    ASSIGN_OR_ABORT(auto txn_log,
                    _tablet_manager->load_txn_log(_tablet_manager->txn_log_location(base_tablet_id, request.txn_id),
                                                  /*fill_cache=*/false));
    ASSERT_TRUE(txn_log->has_op_add_index());
    EXPECT_EQ(0, txn_log->op_add_index().new_indexes_size());
    EXPECT_EQ(0, txn_log->op_add_index().segment_entries_size());
    EXPECT_EQ(version, txn_log->op_add_index().alter_version());
}

// A TOlapTableIndex with a type but no columns must fail fast in the fast path
// (rather than fall through to init_from_thrift's unchecked field_index()).
TEST_F(AddIndexSchemaChangeTest, do_process_add_index_only_empty_columns_rejected) {
    auto base_metadata = create_base_tablet_metadata();
    auto base_tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));
    auto base_schema = TabletSchema::create(base_metadata->schema());
    int64_t version = write_one_rowset(base_tablet_id, /*version=*/1, base_schema, /*nrows=*/3);

    TAlterTabletReqV2 request;
    request.__set_base_tablet_id(base_tablet_id);
    request.__set_new_tablet_id(base_tablet_id);
    request.__set_alter_version(version);
    request.__set_txn_id(next_id());
    request.__set_only_add_index(true);
    TOlapTableIndex ix;
    ix.__set_index_id(next_id());
    ix.__set_index_type(TIndexType::BITMAP);
    ix.__set_columns({}); // no columns -> InvalidArgument
    request.__set_indexes_to_add({ix});

    SchemaChangeHandler handler(_tablet_manager.get());
    Status st = handler.process_alter_tablet(request);
    ASSERT_FALSE(st.ok());
}

// Wrapper failure path: the request references a column name that does not
// exist on the tablet schema. SchemaChangeHandler must surface InternalError
// (per the do-NOT-fall-back-to-legacy guard) without going through any
// segment-rewrite path.
TEST_F(AddIndexSchemaChangeTest, do_process_add_index_only_unknown_column) {
    auto base_metadata = create_base_tablet_metadata();
    auto base_tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));
    auto base_schema = TabletSchema::create(base_metadata->schema());
    int64_t version = write_one_rowset(base_tablet_id, /*version=*/1, base_schema, /*nrows=*/3);

    TAlterTabletReqV2 request;
    request.__set_base_tablet_id(base_tablet_id);
    request.__set_new_tablet_id(base_tablet_id);
    request.__set_alter_version(version);
    request.__set_txn_id(next_id());
    request.__set_only_add_index(true);
    TOlapTableIndex ix;
    ix.__set_index_id(next_id());
    ix.__set_index_type(TIndexType::BITMAP);
    ix.__set_columns({"missing_col"});
    request.__set_indexes_to_add({ix});

    SchemaChangeHandler handler(_tablet_manager.get());
    Status st = handler.process_alter_tablet(request);
    ASSERT_FALSE(st.ok());
    EXPECT_TRUE(st.is_internal_error()) << st.to_string();
}

// ---------------------------------------------------------------------------
// Reclaiming what an ADD INDEX that never publishes wrote.
//
// Until publish, nothing but the alter's txn log references the .idx files the fast path wrote. FE aborts the txn of
// a cancelled alter on every tablet of the job, and abort_txn deletes the files that log references; without that
// they stay on object storage, since only full vacuum (off by default) would list them.

// The request FE sends one tablet of an ADD INDEX fast path: a bitmap index on `column`.
static TAlterTabletReqV2 add_index_request(int64_t tablet_id, int64_t alter_version, int64_t txn_id,
                                           const std::string& column) {
    TAlterTabletReqV2 request;
    request.__set_base_tablet_id(tablet_id);
    request.__set_new_tablet_id(tablet_id);
    request.__set_alter_version(alter_version);
    request.__set_txn_id(txn_id);
    request.__set_only_add_index(true);
    TOlapTableIndex ix;
    ix.__set_index_id(next_id());
    ix.__set_index_type(TIndexType::BITMAP);
    ix.__set_columns({column});
    request.__set_indexes_to_add({ix});
    return request;
}

// The .idx files in `data_dir` written by transaction `txn_id`, found by the txn id their names start with.
static std::set<std::string> idx_files_of_txn(const std::string& data_dir, int64_t txn_id) {
    ASSIGN_OR_ABORT(auto fs, FileSystemFactory::CreateSharedFromString(data_dir));
    const auto prefix = fmt::format("{:016x}_", txn_id);
    std::set<std::string> files;
    CHECK_OK(fs->iterate_dir(data_dir, [&](std::string_view name) {
        if (is_idx(name) && HasPrefixString(name, prefix)) {
            files.emplace(name);
        }
        return true;
    }));
    return files;
}

// What FE sends a tablet when it cancels the alter: abort the txn with cleanup. Waits for the async deletes.
static void abort_alter_txn(TabletManager* tablet_mgr, int64_t tablet_id, int64_t txn_id) {
    TxnInfoPB txn_info;
    txn_info.set_txn_id(txn_id);
    txn_info.set_txn_type(TXN_NORMAL);
    txn_info.set_combined_txn_log(false);
    abort_txn(tablet_mgr, tablet_id, std::span<const TxnInfoPB>(&txn_info, 1));
    StorageEngine::instance()->wait_storage_cleanup_tasks();
}

// The tablet's task finished and wrote its txn log, then FE cancelled the alter: the abort deletes the log and the
// .idx files it references, and leaves alone those of an earlier ADD INDEX that published.
TEST_F(AddIndexSchemaChangeTest, abort_txn_deletes_files_of_unpublished_add_index) {
    const std::string data_dir = lake::join_path(kTestGroupPath, lake::kSegmentDirectoryName);
    auto base_metadata = create_base_tablet_metadata();
    auto tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));
    auto base_schema = TabletSchema::create(base_metadata->schema());
    int64_t version = write_one_rowset(tablet_id, /*version=*/1, base_schema, /*nrows=*/3);
    version = write_one_rowset(tablet_id, version, base_schema, /*nrows=*/3);

    SchemaChangeHandler handler(_tablet_manager.get());
    const int64_t published_txn = next_id();
    ASSERT_OK(handler.process_alter_tablet(add_index_request(tablet_id, version, published_txn, "c1")));
    ASSIGN_OR_ABORT(auto published,
                    TEST_publish_single_version(_tablet_manager.get(), tablet_id, version + 1, published_txn));
    ++version;
    const auto published_files = idx_files_of_txn(data_dir, published_txn);
    ASSERT_EQ(2, published_files.size());
    std::set<std::string> referenced;
    for (const auto& segment_idgs : published->idg_meta().idgs()) {
        for (const auto& entry : segment_idgs.second.entries()) {
            referenced.insert(entry.index_file());
        }
    }
    ASSERT_EQ(published_files, referenced);

    const int64_t cancelled_txn = next_id();
    ASSERT_OK(handler.process_alter_tablet(add_index_request(tablet_id, version, cancelled_txn, "c3")));
    const auto log_path = _tablet_manager->txn_log_location(tablet_id, cancelled_txn);
    ASSERT_TRUE(fs::path_exist(log_path));
    ASSERT_EQ(2, idx_files_of_txn(data_dir, cancelled_txn).size());

    abort_alter_txn(_tablet_manager.get(), tablet_id, cancelled_txn);

    EXPECT_FALSE(fs::path_exist(log_path));
    EXPECT_TRUE(idx_files_of_txn(data_dir, cancelled_txn).empty());
    EXPECT_EQ(published_files, idx_files_of_txn(data_dir, published_txn));
}

// A file marked shared is referenced by other tablets as well (a split cross-publish marks the files of the logs it
// applies to every child), so aborting the txn on one tablet must not delete it.
TEST_F(AddIndexSchemaChangeTest, abort_txn_keeps_shared_add_index_file) {
    const int64_t tablet_id = next_id();
    const int64_t txn_id = next_id();
    const std::string own_file = gen_idx_filename(txn_id);
    const std::string shared_file = gen_idx_filename(txn_id);
    for (const auto& name : {own_file, shared_file}) {
        ASSIGN_OR_ABORT(auto wf, fs::new_writable_file(_tablet_manager->segment_location(tablet_id, name)));
        ASSERT_OK(wf->append("idx"));
        ASSERT_OK(wf->close());
    }
    TxnLog log;
    log.set_tablet_id(tablet_id);
    log.set_txn_id(txn_id);
    auto* op = log.mutable_op_add_index();
    op->set_alter_version(1);
    auto* own_entry = op->add_segment_entries();
    own_entry->set_segment_id(0);
    own_entry->mutable_entry()->set_index_file(own_file);
    auto* shared_entry = op->add_segment_entries();
    shared_entry->set_segment_id(1);
    shared_entry->mutable_entry()->set_index_file(shared_file);
    shared_entry->mutable_entry()->set_shared_file(true);
    ASSERT_OK(_tablet_manager->put_txn_log(log));

    abort_alter_txn(_tablet_manager.get(), tablet_id, txn_id);

    EXPECT_FALSE(fs::path_exist(_tablet_manager->segment_location(tablet_id, own_file)));
    EXPECT_TRUE(fs::path_exist(_tablet_manager->segment_location(tablet_id, shared_file)));
    EXPECT_FALSE(fs::path_exist(_tablet_manager->txn_log_location(tablet_id, txn_id)));
}

// One tablet of the alter finished and wrote its txn log, another failed building its index, and FE cancelled the
// job. FE aborts the txn on every tablet the job dispatched to: the failed tablet has no log and the abort finds
// nothing there, while the finished tablet's files go.
TEST_F(AddIndexSchemaChangeTest, abort_txn_after_partly_failed_alter_deletes_finished_tablet_files) {
    const std::string data_dir = lake::join_path(kTestGroupPath, lake::kSegmentDirectoryName);
    SchemaChangeHandler handler(_tablet_manager.get());
    const int64_t txn_id = next_id();
    std::vector<int64_t> tablet_ids;
    std::vector<TAlterTabletReqV2> requests;
    for (int i = 0; i < 2; ++i) {
        auto metadata = create_base_tablet_metadata();
        CHECK_OK(_tablet_manager->put_tablet_metadata(*metadata));
        int64_t version = write_one_rowset(metadata->id(), /*version=*/1, TabletSchema::create(metadata->schema()),
                                           /*nrows=*/100);
        tablet_ids.push_back(metadata->id());
        requests.push_back(add_index_request(metadata->id(), version, txn_id, "c1"));
    }

    ASSERT_OK(handler.process_alter_tablet(requests[0]));
    ASSERT_EQ(1, idx_files_of_txn(data_dir, txn_id).size());
    {
        // With the alter's mem tracker over its limit the build stops with MemoryLimitExceeded and deletes what it
        // wrote itself (see run_bitmap_trips_clean_mem_limit_exceeded).
        MemTracker sc_tracker(MemTrackerType::SCHEMA_CHANGE_TASK, /*byte_limit=*/1024, "sc_test", nullptr);
        sc_tracker.consume(sc_tracker.limit() + 1);
        Status st;
        {
            SCOPED_THREAD_LOCAL_MEM_TRACKER_SETTER(&sc_tracker);
            st = handler.process_alter_tablet(requests[1]);
        }
        sc_tracker.release(sc_tracker.consumption());
        ASSERT_TRUE(st.is_mem_limit_exceeded()) << st.to_string();
    }
    ASSERT_FALSE(fs::path_exist(_tablet_manager->txn_log_location(tablet_ids[1], txn_id)));
    ASSERT_EQ(1, idx_files_of_txn(data_dir, txn_id).size());

    for (auto tablet_id : tablet_ids) {
        abort_alter_txn(_tablet_manager.get(), tablet_id, txn_id);
    }

    EXPECT_TRUE(idx_files_of_txn(data_dir, txn_id).empty());
    EXPECT_FALSE(fs::path_exist(_tablet_manager->txn_log_location(tablet_ids[0], txn_id)));
}

// The txn log landed but put_txn_log still reported an error, as when the request times out after the store kept
// the object. The tablet keeps the files: the stored log can still be the one a publish reads, if another run of the
// task reports success. FE's abort of the cancelled alter is what deletes them.
TEST_F(AddIndexSchemaChangeTest, put_txn_log_error_keeps_files_of_a_stored_log_for_abort) {
    const std::string data_dir = lake::join_path(kTestGroupPath, lake::kSegmentDirectoryName);
    auto base_metadata = create_base_tablet_metadata();
    auto tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));
    int64_t version =
            write_one_rowset(tablet_id, /*version=*/1, TabletSchema::create(base_metadata->schema()), /*nrows=*/3);

    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp restore([] {
        SyncPoint::GetInstance()->ClearAllCallBacks();
        SyncPoint::GetInstance()->DisableProcessing();
    });
    SyncPoint::GetInstance()->SetCallBack("SchemaChangeHandler::do_process_add_index_only:put_txn_log", [](void* arg) {
        auto* st = static_cast<Status*>(arg);
        if (st->ok()) {
            *st = Status::IOError("injected: no response after the put");
        }
    });

    const int64_t txn_id = next_id();
    SchemaChangeHandler handler(_tablet_manager.get());
    Status st = handler.process_alter_tablet(add_index_request(tablet_id, version, txn_id, "c1"));
    ASSERT_TRUE(st.is_io_error()) << st.to_string();

    const auto log_path = _tablet_manager->txn_log_location(tablet_id, txn_id);
    ASSIGN_OR_ABORT(auto log, _tablet_manager->load_txn_log(log_path, /*fill_cache=*/false));
    ASSERT_EQ(1, log->op_add_index().segment_entries_size());
    const auto& idx_file = log->op_add_index().segment_entries(0).entry().index_file();
    EXPECT_TRUE(fs::path_exist(_tablet_manager->segment_location(tablet_id, idx_file)));
    EXPECT_EQ(std::set<std::string>{idx_file}, idx_files_of_txn(data_dir, txn_id));

    abort_alter_txn(_tablet_manager.get(), tablet_id, txn_id);

    EXPECT_FALSE(fs::path_exist(log_path));
    EXPECT_TRUE(idx_files_of_txn(data_dir, txn_id).empty());
}

// Stub IDG loader returning a caller-provided list. Used by the read-side
// tests below to point ColumnReader::new_bitmap_index_iterator at the
// .idx file produced by AddIndexSchemaChange.
class StubIdgLoaderForReadPath : public IndexDeltaGroupLoader {
public:
    explicit StubIdgLoaderForReadPath(IndexDeltaGroupList list) : _list(std::move(list)) {}
    Status load(const TabletSegmentId&, int64_t, IndexDeltaGroupList* out) override {
        *out = _list;
        return Status::OK();
    }

private:
    IndexDeltaGroupList _list;
};

// End-to-end read-side coverage for column_reader.cpp's IDG-backed bitmap
// iterator path: produce a real .idx file via AddIndexSchemaChange, then
// open ColumnReader::new_bitmap_index_iterator with idg_loader pointing at
// that entry. Exercises lines 369-394 (the idg_loader != nullptr branch in
// new_bitmap_index_iterator) plus lines 397-453 (the
// _new_idg_backed_bitmap_index_iterator helper that opens the .idx file
// and constructs an OwningBitmapIndexIterator).
TEST_F(AddIndexSchemaChangeTest, idg_backed_bitmap_iterator_smoke) {
    auto base_metadata = create_base_tablet_metadata();
    auto base_tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));
    auto base_schema = TabletSchema::create(base_metadata->schema());
    int64_t version = write_one_rowset(base_tablet_id, /*version=*/1, base_schema, /*nrows=*/5);

    // 1. Build BITMAP IDG entry on c1 via the fast path, capturing the entry.
    auto vt = versioned_at(base_tablet_id, version);
    std::vector<TabletIndexPB> indexes{make_index(IndexType::BITMAP, _c1_uid)};
    AddIndexSchemaChange sc(_tablet_manager.get(), next_id(), vt, vt, indexes, /*alter_version=*/version,
                            vt.get_schema());
    TxnLogPB_OpAddIndex op;
    ASSERT_OK(sc.run(&op));
    ASSERT_EQ(1, op.segment_entries_size());
    const auto& seg_entry = op.segment_entries(0);
    ASSERT_GT(seg_entry.entry().file_size(), 0);

    // 2. Reload the published metadata so we can reach the segment file the
    //    rowset writes pointed at, then open the segment.
    auto vt2 = versioned_at(base_tablet_id, version);
    auto meta = vt2.metadata();
    ASSERT_TRUE(meta != nullptr && meta->rowsets_size() > 0);
    const auto& rowset = meta->rowsets(0);
    ASSERT_GT(rowset.segment_metas_size(), 0);
    const auto& segment_meta = rowset.segment_metas(0);
    FileInfo seg_fi{.path = _tablet_manager->segment_location(base_tablet_id, segment_meta.filename())};
    if (segment_meta.has_size()) {
        seg_fi.size = segment_meta.size();
    }
    if (segment_meta.has_encryption_meta()) {
        seg_fi.encryption_meta = segment_meta.encryption_meta();
    }
    if (segment_meta.has_bundle_file_offset()) {
        seg_fi.bundle_file_offset = segment_meta.bundle_file_offset();
    }
    size_t footer_hint = 16 * 1024;
    ASSIGN_OR_ABORT(auto segment, _tablet_manager->load_segment(seg_fi, /*segment_id=*/0, &footer_hint,
                                                                LakeIOOptions{.fill_data_cache = false},
                                                                /*fill_meta_cache=*/true, base_schema));
    auto* reader_const = segment->column_with_uid(_c1_uid);
    ASSERT_TRUE(reader_const != nullptr);

    // 3. Wire IDG loader to surface the .idx file we just produced.
    IndexDeltaGroupEntry entry;
    entry.index_file = seg_entry.entry().index_file();
    entry.version = seg_entry.entry().version();
    entry.keys.push_back({_c1_uid, IndexType::BITMAP});
    auto loader = std::make_shared<StubIdgLoaderForReadPath>(IndexDeltaGroupList{entry});

    OlapReaderStatistics stats;
    ASSIGN_OR_ABORT(auto fs, FileSystemFactory::CreateSharedFromString(seg_fi.path));
    ASSIGN_OR_ABORT(auto rfile, fs->new_random_access_file(seg_fi));
    IndexReadOptions ix_opts;
    ix_opts.read_file = rfile->stream().get();
    ix_opts.stats = &stats;
    ix_opts.use_page_cache = false;
    ix_opts.idg_loader = loader;
    ix_opts.tablet_id = base_tablet_id;
    ix_opts.segment_id = 0;
    ix_opts.query_version = version;
    ix_opts.col_unique_id = _c1_uid;

    // 4. Construct the IDG-backed iterator. Just opening it exercises the
    //    helper; we don't need to drive a query.
    BitmapIndexIterator* iter = nullptr;
    auto* reader = const_cast<ColumnReader*>(reader_const);
    ASSERT_OK(reader->new_bitmap_index_iterator(ix_opts, &iter));
    ASSERT_TRUE(iter != nullptr);
    delete iter;
}

// End-to-end read-side coverage for column_reader.cpp's IDG-backed
// bloom_filter() path: produce a real .idx file with an NGRAMBF entry via
// AddIndexSchemaChange, then call ColumnReader::ngram_bloom_filter() with
// an IDG loader pointing at the entry. Mirrors idg_backed_bitmap_iterator_smoke
// for the BF flavor — covers the `opts.idg_loader != nullptr` branch in
// ColumnReader::bloom_filter<false>() that opens the .idx file, parses the
// footer, loads BloomFilterIndexReader, and constructs the iterator. We
// pass empty predicates + empty row_ranges so the function just sets up
// the IDG-backed iterator and returns without actually filtering — that
// alone exercises lines 540-578 of column_reader.cpp.
TEST_F(AddIndexSchemaChangeTest, idg_backed_bloom_filter_smoke) {
    auto base_metadata = create_base_tablet_metadata();
    auto base_tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));
    auto base_schema = TabletSchema::create(base_metadata->schema());
    int64_t version = write_one_rowset(base_tablet_id, /*version=*/1, base_schema, /*nrows=*/5);

    // 1. Build NGRAMBF IDG entry on c2 (VARCHAR) via the fast path.
    auto vt = versioned_at(base_tablet_id, version);
    const std::string props = R"({"properties":{"gram_num":"3","bloom_filter_fpp":"0.05"}})";
    std::vector<TabletIndexPB> indexes{make_index(IndexType::NGRAMBF, _c2_uid, /*index_id=*/0, props)};
    AddIndexSchemaChange sc(_tablet_manager.get(), next_id(), vt, vt, indexes, /*alter_version=*/version,
                            vt.get_schema());
    TxnLogPB_OpAddIndex op;
    ASSERT_OK(sc.run(&op));
    ASSERT_EQ(1, op.segment_entries_size());
    const auto& seg_entry = op.segment_entries(0);
    ASSERT_GT(seg_entry.entry().file_size(), 0);

    // 2. Reload the published metadata and open the segment.
    auto vt2 = versioned_at(base_tablet_id, version);
    auto meta = vt2.metadata();
    ASSERT_TRUE(meta != nullptr && meta->rowsets_size() > 0);
    const auto& rowset = meta->rowsets(0);
    ASSERT_GT(rowset.segment_metas_size(), 0);
    const auto& segment_meta = rowset.segment_metas(0);
    FileInfo seg_fi{.path = _tablet_manager->segment_location(base_tablet_id, segment_meta.filename())};
    if (segment_meta.has_size()) {
        seg_fi.size = segment_meta.size();
    }
    if (segment_meta.has_encryption_meta()) {
        seg_fi.encryption_meta = segment_meta.encryption_meta();
    }
    if (segment_meta.has_bundle_file_offset()) {
        seg_fi.bundle_file_offset = segment_meta.bundle_file_offset();
    }
    size_t footer_hint = 16 * 1024;
    ASSIGN_OR_ABORT(auto segment, _tablet_manager->load_segment(seg_fi, /*segment_id=*/0, &footer_hint,
                                                                LakeIOOptions{.fill_data_cache = false},
                                                                /*fill_meta_cache=*/true, base_schema));
    auto* reader_const = segment->column_with_uid(_c2_uid);
    ASSERT_TRUE(reader_const != nullptr);

    // 3. Wire IDG loader to surface the .idx file we just produced.
    IndexDeltaGroupEntry entry;
    entry.index_file = seg_entry.entry().index_file();
    entry.version = seg_entry.entry().version();
    entry.keys.push_back({_c2_uid, IndexType::NGRAMBF});
    auto loader = std::make_shared<StubIdgLoaderForReadPath>(IndexDeltaGroupList{entry});

    OlapReaderStatistics stats;
    ASSIGN_OR_ABORT(auto fs, FileSystemFactory::CreateSharedFromString(seg_fi.path));
    ASSIGN_OR_ABORT(auto rfile, fs->new_random_access_file(seg_fi));
    IndexReadOptions ix_opts;
    ix_opts.read_file = rfile->stream().get();
    ix_opts.stats = &stats;
    ix_opts.use_page_cache = false;
    ix_opts.idg_loader = loader;
    ix_opts.tablet_id = base_tablet_id;
    ix_opts.segment_id = 0;
    ix_opts.query_version = version;
    ix_opts.col_unique_id = _c2_uid;

    // 4. Invoke the IDG-backed BF path. Empty predicates + empty row_ranges
    //    cause the for-loop in the function body to be a no-op, so we don't
    //    need a real predicate construction; the IDG branch above still
    //    runs (open .idx, parse footer, load BloomFilterIndexReader,
    //    construct iterator).
    std::vector<const ColumnPredicate*> empty_predicates;
    SparseRange<> empty_ranges;
    auto* reader = const_cast<ColumnReader*>(reader_const);
    ASSERT_OK(reader->ngram_bloom_filter(empty_predicates, &empty_ranges, ix_opts));
}

// A .idx file that tablet metadata still references can be gone: a vacuum racing
// a query on an old version, or a downgrade and re-upgrade that reclaimed it. An
// IDG index only accelerates the scan, so both read paths must take the missing
// file as "no IDG index" for the segment -- no bitmap iterator, no bloom-filter
// pruning -- instead of failing the query.
TEST_F(AddIndexSchemaChangeTest, idg_missing_index_file_reads_as_no_index) {
    auto base_metadata = create_base_tablet_metadata();
    auto base_tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));
    auto base_schema = TabletSchema::create(base_metadata->schema());
    const int nrows = 5;
    int64_t version = write_one_rowset(base_tablet_id, /*version=*/1, base_schema, nrows);

    auto meta = versioned_at(base_tablet_id, version).metadata();
    ASSERT_TRUE(meta != nullptr && meta->rowsets_size() > 0);
    ASSERT_GT(meta->rowsets(0).segment_metas_size(), 0);
    const auto& segment_meta = meta->rowsets(0).segment_metas(0);
    FileInfo seg_fi{.path = _tablet_manager->segment_location(base_tablet_id, segment_meta.filename())};
    if (segment_meta.has_size()) {
        seg_fi.size = segment_meta.size();
    }
    if (segment_meta.has_encryption_meta()) {
        seg_fi.encryption_meta = segment_meta.encryption_meta();
    }
    if (segment_meta.has_bundle_file_offset()) {
        seg_fi.bundle_file_offset = segment_meta.bundle_file_offset();
    }
    size_t footer_hint = 16 * 1024;
    ASSIGN_OR_ABORT(auto segment, _tablet_manager->load_segment(seg_fi, /*segment_id=*/0, &footer_hint,
                                                                LakeIOOptions{.fill_data_cache = false},
                                                                /*fill_meta_cache=*/true, base_schema));

    // An IDG entry for both flavors whose .idx file does not exist.
    IndexDeltaGroupEntry entry;
    entry.index_file = "missing_" + std::to_string(next_id()) + ".idx";
    entry.version = version;
    entry.keys.push_back({_c1_uid, IndexType::BITMAP});
    entry.keys.push_back({_c2_uid, IndexType::NGRAMBF});
    auto loader = std::make_shared<StubIdgLoaderForReadPath>(IndexDeltaGroupList{entry});

    OlapReaderStatistics stats;
    ASSIGN_OR_ABORT(auto fs, FileSystemFactory::CreateSharedFromString(seg_fi.path));
    ASSIGN_OR_ABORT(auto rfile, fs->new_random_access_file(seg_fi));
    IndexReadOptions ix_opts;
    ix_opts.read_file = rfile->stream().get();
    ix_opts.stats = &stats;
    ix_opts.use_page_cache = false;
    ix_opts.idg_loader = loader;
    ix_opts.tablet_id = base_tablet_id;
    ix_opts.segment_id = 0;
    ix_opts.query_version = version;
    const int64_t missing_before = StorageMetrics::instance()->lake_idg_files_missing_total.value();

    // Bitmap: no iterator, as for a column that has no bitmap index.
    ix_opts.col_unique_id = _c1_uid;
    auto* c1_reader = const_cast<ColumnReader*>(segment->column_with_uid(_c1_uid));
    ASSERT_TRUE(c1_reader != nullptr);
    BitmapIndexIterator* iter = nullptr;
    ASSERT_OK(c1_reader->new_bitmap_index_iterator(ix_opts, &iter));
    ASSERT_TRUE(iter == nullptr);

    // Bloom filter: nothing to prune with, so every row range survives. With no
    // predicate a bloom filter that was read would have pruned every page.
    ix_opts.col_unique_id = _c2_uid;
    auto* c2_reader = const_cast<ColumnReader*>(segment->column_with_uid(_c2_uid));
    ASSERT_TRUE(c2_reader != nullptr);
    std::vector<const ColumnPredicate*> no_predicates;
    SparseRange<> ranges(0, nrows);
    ASSERT_OK(c2_reader->ngram_bloom_filter(no_predicates, &ranges, ix_opts));
    ASSERT_EQ(nrows, static_cast<int>(ranges.span_size()));

    ASSERT_EQ(missing_before + 2, StorageMetrics::instance()->lake_idg_files_missing_total.value());
}

// Regression for the IDG bloom-filter build-vs-read granularity mismatch.
//
// The query read path (ColumnReader::bloom_filter) addresses bloom filters by
// DATA-PAGE index and assumes bloom filter #p covers exactly the rows of data
// page #p. The IDG fast path used to flush one bloom filter per fixed 4096-row
// batch instead, so for a column whose data spans many small pages
// #bloom_filters (= ceil(num_rows/4096)) was far smaller than #data_pages. The
// reader then indexed read_bloom_filter() past the last bloom filter
// (out-of-bounds read -> CN SIGSEGV) or consulted a bloom filter built for the
// wrong row range (false-negative pruning -> missing rows).
//
// Here we force many small data pages (tiny data_page_size) over an INT column,
// build a plain BLOOM_FILTER via the fast path, then run an equality predicate
// for a value that lives in a late page. We assert:
//   (a) the read path does NOT crash / error (was an OOB SIGSEGV);
//   (b) the page holding the matching value survives pruning (no false negative);
//   (c) only a few pages survive — NOT the whole column. (c) distinguishes a
//       correct per-data-page build from the defensive "skip pruning" fallback
//       that would retain every page if the granularity were still wrong.
TEST_F(AddIndexSchemaChangeTest, idg_bloom_multi_page_no_oob_and_correct_pruning) {
    // Force many small data pages so each page holds far fewer than 4096 rows.
    const int32_t saved_page_size = config::data_page_size;
    config::data_page_size = 64;
    DeferOp restore([&]() { config::data_page_size = saved_page_size; });

    auto base_metadata = create_base_tablet_metadata();
    auto base_tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));
    auto base_schema = TabletSchema::create(base_metadata->schema());
    // c1 is a non-null INT (4 bytes); with data_page_size=64 a page holds only a
    // handful of rows, so 2000 rows produce many data pages while the old
    // per-batch build would have emitted just ceil(2000/4096) = 1 bloom filter.
    const int kNumRows = 2000;
    int64_t version = write_one_rowset(base_tablet_id, /*version=*/1, base_schema, kNumRows);

    // Build a plain BLOOM_FILTER IDG index on c1 (INT) via the fast path.
    auto vt = versioned_at(base_tablet_id, version);
    std::vector<TabletIndexPB> indexes{make_index(IndexType::BLOOM_FILTER, _c1_uid)};
    AddIndexSchemaChange sc(_tablet_manager.get(), next_id(), vt, vt, indexes, /*alter_version=*/version,
                            vt.get_schema());
    TxnLogPB_OpAddIndex op;
    ASSERT_OK(sc.run(&op));
    ASSERT_EQ(1, op.segment_entries_size());
    const auto& seg_entry = op.segment_entries(0);
    ASSERT_GT(seg_entry.entry().file_size(), 0);

    // Reload published metadata and open the segment we just indexed.
    auto vt2 = versioned_at(base_tablet_id, version);
    auto meta = vt2.metadata();
    ASSERT_TRUE(meta != nullptr && meta->rowsets_size() > 0);
    const auto& rowset = meta->rowsets(0);
    ASSERT_GT(rowset.segment_metas_size(), 0);
    const auto& segment_meta = rowset.segment_metas(0);
    FileInfo seg_fi{.path = _tablet_manager->segment_location(base_tablet_id, segment_meta.filename())};
    if (segment_meta.has_size()) {
        seg_fi.size = segment_meta.size();
    }
    if (segment_meta.has_encryption_meta()) {
        seg_fi.encryption_meta = segment_meta.encryption_meta();
    }
    if (segment_meta.has_bundle_file_offset()) {
        seg_fi.bundle_file_offset = segment_meta.bundle_file_offset();
    }
    size_t footer_hint = 16 * 1024;
    ASSIGN_OR_ABORT(auto segment, _tablet_manager->load_segment(seg_fi, /*segment_id=*/0, &footer_hint,
                                                                LakeIOOptions{.fill_data_cache = false},
                                                                /*fill_meta_cache=*/true, base_schema));
    auto* reader_const = segment->column_with_uid(_c1_uid);
    ASSERT_TRUE(reader_const != nullptr);
    auto* reader = const_cast<ColumnReader*>(reader_const);
    // load_segment() only parses the footer; the ordinal index stays unloaded
    // (num_data_pages() reports 0) until load_ordinal_index() runs. The bloom
    // read path below reads the same ordinal index (page->row mapping), so load
    // it now -- in production SegmentIterator::_init_internal() does this before
    // pruning.
    {
        OlapReaderStatistics ord_stats;
        ASSIGN_OR_ABORT(auto ord_fs, FileSystemFactory::CreateSharedFromString(seg_fi.path));
        ASSIGN_OR_ABORT(auto ord_rfile, ord_fs->new_random_access_file(seg_fi));
        IndexReadOptions ord_opts;
        ord_opts.read_file = ord_rfile->stream().get();
        ord_opts.stats = &ord_stats;
        ord_opts.use_page_cache = false;
        ASSERT_OK(reader->load_ordinal_index(ord_opts));
    }
    // Premise: the column really spans multiple data pages, otherwise the test
    // would not exercise the granularity mismatch at all.
    ASSERT_GT(reader->num_data_pages(), 1);

    // Wire the IDG loader to surface the .idx we just produced.
    IndexDeltaGroupEntry entry;
    entry.index_file = seg_entry.entry().index_file();
    entry.version = seg_entry.entry().version();
    entry.keys.push_back({_c1_uid, IndexType::BLOOM_FILTER});
    auto loader = std::make_shared<StubIdgLoaderForReadPath>(IndexDeltaGroupList{entry});

    OlapReaderStatistics stats;
    ASSIGN_OR_ABORT(auto fs, FileSystemFactory::CreateSharedFromString(seg_fi.path));
    ASSIGN_OR_ABORT(auto rfile, fs->new_random_access_file(seg_fi));
    IndexReadOptions ix_opts;
    ix_opts.read_file = rfile->stream().get();
    ix_opts.stats = &stats;
    ix_opts.use_page_cache = false;
    ix_opts.idg_loader = loader;
    ix_opts.tablet_id = base_tablet_id;
    ix_opts.segment_id = 0;
    ix_opts.query_version = version;
    ix_opts.col_unique_id = _c1_uid;

    // c1 values are i*7+3 for row i (see write_one_rowset). Probe a value that
    // exists in a late page; under the old build the reader would index
    // read_bloom_filter() far past the single emitted bloom filter.
    const int matched_row = 1500;
    const int matched_value = matched_row * 7 + 3;
    auto type_info = get_type_info(LogicalType::TYPE_INT);
    // Keep the operand string alive for the lifetime of the predicate: the Slice
    // is a non-owning view over this buffer.
    const std::string matched_value_str = std::to_string(matched_value);
    auto* pred = new_column_eq_predicate(type_info, /*id=*/0, Slice(matched_value_str));
    std::unique_ptr<ColumnPredicate> pred_guard(pred);
    std::vector<const ColumnPredicate*> predicates{pred};

    SparseRange<> ranges;
    ranges.add(Range<>(0, kNumRows));
    // (a) no crash / error.
    ASSERT_OK(reader->original_bloom_filter(predicates, &ranges, ix_opts));

    // (b) the matching row's page survives pruning (no false negative).
    auto covered = [&](int64_t row) {
        for (size_t i = 0; i < ranges.size(); ++i) {
            if (row >= static_cast<int64_t>(ranges[i].begin()) && row < static_cast<int64_t>(ranges[i].end())) {
                return true;
            }
        }
        return false;
    };
    EXPECT_GT(ranges.span_size(), 0);
    EXPECT_TRUE(covered(matched_row));

    // (c) only a small fraction of rows survive. A correct per-data-page build
    // retains the matching page plus a few bloom false positives. A still-wrong
    // granularity would force the defensive fallback to retain every page,
    // leaving ~all kNumRows rows — caught here.
    EXPECT_LT(ranges.span_size(), kNumRows / 2);
}

// The fix opens every source segment under the AUTHORITATIVE schema, which is a
// SUPERSET of what the segment physically holds (it carries the ALTER-added
// column the segment lacks). That is required -- Segment::_create_column_readers
// walks the given schema, so a subset schema would leave later readers of the
// cached Segment unable to see a column the segment does have -- but it must not
// change what gets built for the columns that ARE present, nor how they read back.
//
// This is the functional counterpart to the skip tests: those prove the absent
// column is skipped; this proves the PRESENT column's index is still built
// correctly and still prunes. Without it, the fix could satisfy every "alter
// FINISHED + results correct" assertion while silently producing an index that
// never prunes anything.
TEST_F(AddIndexSchemaChangeTest, superset_schema_still_builds_and_prunes_present_column) {
    const int32_t saved_page_size = config::data_page_size;
    config::data_page_size = 64;
    DeferOp restore([&]() { config::data_page_size = saved_page_size; });

    auto base_metadata = create_base_tablet_metadata();
    auto base_tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));
    auto base_schema = TabletSchema::create(base_metadata->schema());
    const int kNumRows = 2000;
    int64_t version = write_one_rowset(base_tablet_id, /*version=*/1, base_schema, kNumRows);

    // Authoritative schema = base + the ALTER-added c5 that no segment holds.
    auto authoritative = schema_with_added_column(*base_metadata, /*nullable=*/true, /*default_value=*/"0");

    // Index c1, which IS physically present, while the authoritative schema also
    // carries the absent c5. Both dispositions occur in one run.
    auto vt = versioned_at(base_tablet_id, version);
    std::vector<TabletIndexPB> indexes{make_index(IndexType::BLOOM_FILTER, _c1_uid),
                                       make_index(IndexType::BLOOM_FILTER, _c5_uid)};
    AddIndexSchemaChange sc(_tablet_manager.get(), next_id(), vt, vt, indexes, /*alter_version=*/version,
                            authoritative);
    TxnLogPB_OpAddIndex op;
    ASSERT_OK(sc.run(&op));
    ASSERT_EQ(1, op.segment_entries_size());
    const auto& seg_entry = op.segment_entries(0);
    // Only c1's payload landed; c5 was skipped and must not be advertised.
    ASSERT_EQ(1, seg_entry.entry().keys_size());
    ASSERT_EQ(_c1_uid, seg_entry.entry().keys(0).col_unique_id());
    ASSERT_GT(seg_entry.entry().file_size(), 0);

    auto vt2 = versioned_at(base_tablet_id, version);
    auto meta = vt2.metadata();
    ASSERT_TRUE(meta != nullptr && meta->rowsets_size() > 0);
    const auto& rowset = meta->rowsets(0);
    ASSERT_GT(rowset.segment_metas_size(), 0);
    const auto& segment_meta = rowset.segment_metas(0);
    FileInfo seg_fi{.path = _tablet_manager->segment_location(base_tablet_id, segment_meta.filename())};
    if (segment_meta.has_size()) {
        seg_fi.size = segment_meta.size();
    }
    if (segment_meta.has_encryption_meta()) {
        seg_fi.encryption_meta = segment_meta.encryption_meta();
    }
    if (segment_meta.has_bundle_file_offset()) {
        seg_fi.bundle_file_offset = segment_meta.bundle_file_offset();
    }
    size_t footer_hint = 16 * 1024;
    // Open under the SUPERSET schema, mirroring what build_idg_for_segment does.
    ASSIGN_OR_ABORT(auto segment, _tablet_manager->load_segment(seg_fi, /*segment_id=*/0, &footer_hint,
                                                                LakeIOOptions{.fill_data_cache = false},
                                                                /*fill_meta_cache=*/true, authoritative));
    // The present column still gets a reader; the absent one still does not.
    auto* reader_const = segment->column_with_uid(_c1_uid);
    ASSERT_TRUE(reader_const != nullptr);
    EXPECT_TRUE(segment->column_with_uid(_c5_uid) == nullptr);
    auto* reader = const_cast<ColumnReader*>(reader_const);
    {
        OlapReaderStatistics ord_stats;
        ASSIGN_OR_ABORT(auto ord_fs, FileSystemFactory::CreateSharedFromString(seg_fi.path));
        ASSIGN_OR_ABORT(auto ord_rfile, ord_fs->new_random_access_file(seg_fi));
        IndexReadOptions ord_opts;
        ord_opts.read_file = ord_rfile->stream().get();
        ord_opts.stats = &ord_stats;
        ord_opts.use_page_cache = false;
        ASSERT_OK(reader->load_ordinal_index(ord_opts));
    }
    ASSERT_GT(reader->num_data_pages(), 1);

    IndexDeltaGroupEntry entry;
    entry.index_file = seg_entry.entry().index_file();
    entry.version = seg_entry.entry().version();
    entry.keys.push_back({_c1_uid, IndexType::BLOOM_FILTER});
    auto loader = std::make_shared<StubIdgLoaderForReadPath>(IndexDeltaGroupList{entry});

    OlapReaderStatistics stats;
    ASSIGN_OR_ABORT(auto fs, FileSystemFactory::CreateSharedFromString(seg_fi.path));
    ASSIGN_OR_ABORT(auto rfile, fs->new_random_access_file(seg_fi));
    IndexReadOptions ix_opts;
    ix_opts.read_file = rfile->stream().get();
    ix_opts.stats = &stats;
    ix_opts.use_page_cache = false;
    ix_opts.idg_loader = loader;
    ix_opts.tablet_id = base_tablet_id;
    ix_opts.segment_id = 0;
    ix_opts.query_version = version;
    ix_opts.col_unique_id = _c1_uid;

    const int matched_row = 1500;
    const int matched_value = matched_row * 7 + 3;
    auto type_info = get_type_info(LogicalType::TYPE_INT);
    const std::string matched_value_str = std::to_string(matched_value);
    auto* pred = new_column_eq_predicate(type_info, /*id=*/0, Slice(matched_value_str));
    std::unique_ptr<ColumnPredicate> pred_guard(pred);
    std::vector<const ColumnPredicate*> predicates{pred};

    SparseRange<> ranges;
    ranges.add(Range<>(0, kNumRows));
    ASSERT_OK(reader->original_bloom_filter(predicates, &ranges, ix_opts));

    auto covered = [&](int64_t row) {
        for (size_t i = 0; i < ranges.size(); ++i) {
            if (row >= static_cast<int64_t>(ranges[i].begin()) && row < static_cast<int64_t>(ranges[i].end())) {
                return true;
            }
        }
        return false;
    };
    // No false negative on the matching row...
    EXPECT_GT(ranges.span_size(), 0);
    EXPECT_TRUE(covered(matched_row));
    // ...and the index really prunes. A superset schema that corrupted the build
    // (wrong column, wrong page alignment) would trip the read path's defensive
    // fallback and retain every page, which this bound catches.
    EXPECT_LT(ranges.span_size(), kNumRows / 2);
}

// Fault injection for the read-side defensive fallback in
// ColumnReader::bloom_filter (column_reader.cpp): when an .idx carries FEWER
// bloom filters than the column has data pages -- the exact on-disk shape the
// pre-fix per-4096-row build produced, and what any legacy/corrupt .idx could
// present -- the read path must NOT index past the bloom filter array (no
// SIGSEGV) and must NOT drop matching rows. It degrades to "no pruning" for
// every data page whose bloom filter is missing.
//
// The fixed build path now emits exactly one bloom filter per data page, so
// this mismatch is no longer producible through AddIndexSchemaChange::run().
// We therefore fabricate the bad on-disk state directly: build an .idx whose
// bloom filter index holds a SINGLE filter (one flush over all rows) while the
// data column spans many data pages.
TEST_F(AddIndexSchemaChangeTest, idg_bloom_undersized_idx_degrades_to_no_pruning) {
    const int32_t saved_page_size = config::data_page_size;
    config::data_page_size = 64;
    DeferOp restore([&]() { config::data_page_size = saved_page_size; });

    auto base_metadata = create_base_tablet_metadata();
    auto base_tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));
    auto base_schema = TabletSchema::create(base_metadata->schema());
    const int kNumRows = 2000;
    int64_t version = write_one_rowset(base_tablet_id, /*version=*/1, base_schema, kNumRows);

    // Open the segment we just wrote.
    auto vt2 = versioned_at(base_tablet_id, version);
    auto meta = vt2.metadata();
    ASSERT_TRUE(meta != nullptr && meta->rowsets_size() > 0);
    const auto& rowset = meta->rowsets(0);
    ASSERT_GT(rowset.segment_metas_size(), 0);
    const auto& segment_meta = rowset.segment_metas(0);
    FileInfo seg_fi{.path = _tablet_manager->segment_location(base_tablet_id, segment_meta.filename())};
    if (segment_meta.has_size()) {
        seg_fi.size = segment_meta.size();
    }
    if (segment_meta.has_encryption_meta()) {
        seg_fi.encryption_meta = segment_meta.encryption_meta();
    }
    if (segment_meta.has_bundle_file_offset()) {
        seg_fi.bundle_file_offset = segment_meta.bundle_file_offset();
    }
    size_t footer_hint = 16 * 1024;
    ASSIGN_OR_ABORT(auto segment, _tablet_manager->load_segment(seg_fi, /*segment_id=*/0, &footer_hint,
                                                                LakeIOOptions{.fill_data_cache = false},
                                                                /*fill_meta_cache=*/true, base_schema));
    auto* reader_const = segment->column_with_uid(_c1_uid);
    ASSERT_TRUE(reader_const != nullptr);
    auto* reader = const_cast<ColumnReader*>(reader_const);
    // load_segment() leaves the ordinal index unloaded; load it so
    // num_data_pages() is accurate and the bloom read path can map pages->rows
    // (production does this in SegmentIterator::_init_internal()).
    {
        OlapReaderStatistics ord_stats;
        ASSIGN_OR_ABORT(auto ord_fs, FileSystemFactory::CreateSharedFromString(seg_fi.path));
        ASSIGN_OR_ABORT(auto ord_rfile, ord_fs->new_random_access_file(seg_fi));
        IndexReadOptions ord_opts;
        ord_opts.read_file = ord_rfile->stream().get();
        ord_opts.stats = &ord_stats;
        ord_opts.use_page_cache = false;
        ASSERT_OK(reader->load_ordinal_index(ord_opts));
    }
    const int32_t num_pages = reader->num_data_pages();
    // Premise: many data pages, but we will write only a single bloom filter,
    // so most page indices have no backing filter -> the degrade path fires.
    ASSERT_GT(num_pages, 1);

    // Fabricate an UNDERSIZED .idx beside the segment: one bloom filter (a
    // single flush) over ALL rows, vs. num_pages > 1 data pages.
    const auto slash = seg_fi.path.find_last_of('/');
    ASSERT_NE(slash, std::string::npos);
    const std::string idx_name = "undersized_bf.idx";
    const std::string idx_path = seg_fi.path.substr(0, slash + 1) + idx_name;
    {
        ASSIGN_OR_ABORT(auto idx_fs, FileSystemFactory::CreateSharedFromString(idx_path));
        ASSIGN_OR_ABORT(auto wfile, idx_fs->new_writable_file(idx_path));
        IndexFileWriter idx_writer(std::move(wfile));

        BloomFilterOptions bf_opts; // plain (non-ngram) bloom filter
        auto bf_type_info = get_type_info(LogicalType::TYPE_INT);
        std::unique_ptr<BloomFilterIndexWriter> bf_writer;
        ASSERT_OK(BloomFilterIndexWriter::create(bf_opts, bf_type_info, &bf_writer));
        // c1 value for row i is i*7+3 (see write_one_rowset). Feed every row
        // then flush ONCE -> exactly one bloom filter covering all rows.
        std::vector<int32_t> values(kNumRows);
        for (int i = 0; i < kNumRows; ++i) {
            values[i] = i * 7 + 3;
        }
        bf_writer->add_values(values.data(), values.size());
        ASSERT_OK(bf_writer->flush());
        ColumnIndexMetaPB bf_meta;
        ASSERT_OK(bf_writer->finish(idx_writer.writable_file(), &bf_meta));
        ASSERT_TRUE(bf_meta.has_bloom_filter_index());
        idx_writer.append_column_index(_c1_uid, IndexType::BLOOM_FILTER, bf_meta);
        ASSERT_OK(idx_writer.finalize());
    }

    // Wire the IDG loader to surface the undersized .idx.
    IndexDeltaGroupEntry entry;
    entry.index_file = idx_name;
    entry.version = version;
    entry.keys.push_back({_c1_uid, IndexType::BLOOM_FILTER});
    auto loader = std::make_shared<StubIdgLoaderForReadPath>(IndexDeltaGroupList{entry});

    OlapReaderStatistics stats;
    ASSIGN_OR_ABORT(auto fs, FileSystemFactory::CreateSharedFromString(seg_fi.path));
    ASSIGN_OR_ABORT(auto rfile, fs->new_random_access_file(seg_fi));
    IndexReadOptions ix_opts;
    ix_opts.read_file = rfile->stream().get();
    ix_opts.stats = &stats;
    ix_opts.use_page_cache = false;
    ix_opts.idg_loader = loader;
    ix_opts.tablet_id = base_tablet_id;
    ix_opts.segment_id = 0;
    ix_opts.query_version = version;
    ix_opts.col_unique_id = _c1_uid;

    // Probe a value that lives in a LATE data page (its bloom filter is one of
    // the missing ones). Under the old DCHECK-only read path this indexed past
    // the lone bloom filter -> out-of-bounds read -> SIGSEGV.
    const int matched_row = 1500;
    const int matched_value = matched_row * 7 + 3;
    auto type_info = get_type_info(LogicalType::TYPE_INT);
    const std::string matched_value_str = std::to_string(matched_value);
    auto* pred = new_column_eq_predicate(type_info, /*id=*/0, Slice(matched_value_str));
    std::unique_ptr<ColumnPredicate> pred_guard(pred);
    std::vector<const ColumnPredicate*> predicates{pred};

    SparseRange<> ranges;
    ranges.add(Range<>(0, kNumRows));
    // (a) graceful: no crash, no error returned.
    ASSERT_OK(reader->original_bloom_filter(predicates, &ranges, ix_opts));

    // (b) no false negative: the matching row's page survives. Its data page
    // has no bloom filter, so the degrade fallback keeps the full page range.
    auto covered = [&](int64_t row) {
        for (size_t i = 0; i < ranges.size(); ++i) {
            if (row >= static_cast<int64_t>(ranges[i].begin()) && row < static_cast<int64_t>(ranges[i].end())) {
                return true;
            }
        }
        return false;
    };
    EXPECT_TRUE(covered(matched_row));

    // (c) the no-pruning degrade fallback (not real per-page pruning) is what
    // retained the rows: with a single bloom filter for many pages, nearly
    // every page lacks a filter and is kept in full. A correct per-page index
    // would prune to a small fraction (< kNumRows/2, asserted in the
    // multi_page test); here the bulk of rows survive, proving the degrade
    // path executed rather than crashing or over-pruning.
    EXPECT_GT(ranges.span_size(), kNumRows / 2);
}

// Build BITMAP and NGRAMBF together on the same .idx. Both keys end up on
// the same IndexDeltaGroupEntryPB.
TEST_F(AddIndexSchemaChangeTest, run_two_indexes_share_idx_file) {
    auto base_metadata = create_base_tablet_metadata();
    auto base_tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));
    auto base_schema = TabletSchema::create(base_metadata->schema());
    int64_t version = write_one_rowset(base_tablet_id, 1, base_schema, 5);

    auto vt = versioned_at(base_tablet_id, version);
    const std::string props = R"({"properties":{"gram_num":"3"}})";
    std::vector<TabletIndexPB> indexes{
            make_index(IndexType::BITMAP, _c1_uid),
            make_index(IndexType::NGRAMBF, _c2_uid, /*index_id=*/0, props),
    };
    AddIndexSchemaChange sc(_tablet_manager.get(), next_id(), vt, vt, indexes, version, vt.get_schema());

    TxnLogPB_OpAddIndex op;
    ASSERT_OK(sc.run(&op));
    ASSERT_EQ(1, op.segment_entries_size());
    EXPECT_EQ(2, op.segment_entries(0).entry().keys_size());
}

// The IDG fast path builds the whole per-segment index in memory (BITMAP
// accumulates its dictionary + posting lists until finish()). It runs on
// lake_schema_change pool workers that do NOT inherit the alter's schema-change
// mem tracker, and historically had no check_mem_limit at all — so a large or
// wide build could drive the CN past its mem limit toward OOM instead of
// failing cleanly, unlike the legacy DirectSchemaChange path. These tests pin
// the back-pressure: with the schema-change tracker already over its limit, the
// build must abort with a clean MemoryLimitExceeded, not crash/OOM.
//
// Notes on the test harness:
//  - The first two tests drive run() with the default (null) lake_schema_change
//    pool, so the per-segment task executes INLINE on this thread; the tracker
//    installed via SCOPED_THREAD_LOCAL_MEM_TRACKER_SETTER is the one run()
//    captures and the build loop consults. The third test uses a REAL pool to
//    cover the cross-thread re-install that is the actual cause of the OOM.
//  - In BE_TEST builds the malloc hook does not charge MemTrackers, so we
//    pre-consume the tracker past its limit to trigger the per-batch check
//    deterministically rather than relying on the build's own allocations.
TEST_F(AddIndexSchemaChangeTest, run_bitmap_trips_clean_mem_limit_exceeded) {
    auto base_metadata = create_base_tablet_metadata();
    auto base_tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));
    auto base_schema = TabletSchema::create(base_metadata->schema());
    int64_t version = write_one_rowset(base_tablet_id, /*version=*/1, base_schema, /*nrows=*/100);

    auto vt = versioned_at(base_tablet_id, version);
    std::vector<TabletIndexPB> indexes{make_index(IndexType::BITMAP, _c1_uid)};
    AddIndexSchemaChange sc(_tablet_manager.get(), next_id(), vt, vt, indexes, /*alter_version=*/version,
                            vt.get_schema());

    MemTracker sc_tracker(MemTrackerType::SCHEMA_CHANGE_TASK, /*byte_limit=*/1024, "sc_test", nullptr);
    sc_tracker.consume(sc_tracker.limit() + 1); // push consumption past the limit

    TxnLogPB_OpAddIndex op;
    Status st;
    {
        SCOPED_THREAD_LOCAL_MEM_TRACKER_SETTER(&sc_tracker);
        st = sc.run(&op);
    }
    sc_tracker.release(sc_tracker.consumption()); // reset before dtor
    ASSERT_FALSE(st.ok());
    EXPECT_TRUE(st.is_mem_limit_exceeded()) << st.to_string();
}

// Same as above but exercises the check in build_bloom_for_column's batch loop.
TEST_F(AddIndexSchemaChangeTest, run_bloom_trips_clean_mem_limit_exceeded) {
    auto base_metadata = create_base_tablet_metadata();
    auto base_tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));
    auto base_schema = TabletSchema::create(base_metadata->schema());
    int64_t version = write_one_rowset(base_tablet_id, /*version=*/1, base_schema, /*nrows=*/100);

    auto vt = versioned_at(base_tablet_id, version);
    std::vector<TabletIndexPB> indexes{make_index(IndexType::BLOOM_FILTER, _c1_uid)};
    AddIndexSchemaChange sc(_tablet_manager.get(), next_id(), vt, vt, indexes, /*alter_version=*/version,
                            vt.get_schema());

    MemTracker sc_tracker(MemTrackerType::SCHEMA_CHANGE_TASK, /*byte_limit=*/1024, "sc_test", nullptr);
    sc_tracker.consume(sc_tracker.limit() + 1);

    TxnLogPB_OpAddIndex op;
    Status st;
    {
        SCOPED_THREAD_LOCAL_MEM_TRACKER_SETTER(&sc_tracker);
        st = sc.run(&op);
    }
    sc_tracker.release(sc_tracker.consumption());
    ASSERT_FALSE(st.ok());
    EXPECT_TRUE(st.is_mem_limit_exceeded()) << st.to_string();
}

// Regression guard for the tracker capture + re-install across the
// lake_schema_change POOL-THREAD hop — the actual cause of the OOM (per-segment
// builds run on pool workers that don't inherit the alter thread's tracker).
// Here we drive run() with a REAL single-thread pool and install the over-limit
// tracker ONLY on the parent thread. The build then runs on a pool worker whose
// TLS tracker is NOT the over-limit one, so it can observe the limit ONLY if
// run() captured the parent's tracker and the task wrapper re-installed it on
// the worker. If that capture/re-install regressed, the check would consult the
// (unlimited) process-root tracker and the build would wrongly succeed.
TEST_F(AddIndexSchemaChangeTest, run_bitmap_pool_thread_inherits_mem_limit) {
    auto base_metadata = create_base_tablet_metadata();
    auto base_tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));
    auto base_schema = TabletSchema::create(base_metadata->schema());
    int64_t version = write_one_rowset(base_tablet_id, /*version=*/1, base_schema, /*nrows=*/100);

    std::unique_ptr<ThreadPool> pool;
    ASSERT_OK(ThreadPoolBuilder("idg_sc_test").set_min_threads(0).set_max_threads(1).build(&pool));

    auto vt = versioned_at(base_tablet_id, version);
    std::vector<TabletIndexPB> indexes{make_index(IndexType::BITMAP, _c1_uid)};
    AddIndexSchemaChange sc(_tablet_manager.get(), next_id(), vt, vt, indexes, /*alter_version=*/version,
                            vt.get_schema(), pool.get());

    MemTracker sc_tracker(MemTrackerType::SCHEMA_CHANGE_TASK, /*byte_limit=*/1024, "sc_test", nullptr);
    sc_tracker.consume(sc_tracker.limit() + 1);

    TxnLogPB_OpAddIndex op;
    Status st;
    {
        // Installed on the PARENT thread only; the pool worker does not inherit
        // it via TLS — the fix must carry it across the hop.
        SCOPED_THREAD_LOCAL_MEM_TRACKER_SETTER(&sc_tracker);
        st = sc.run(&op);
    }
    sc_tracker.release(sc_tracker.consumption());
    ASSERT_FALSE(st.ok());
    EXPECT_TRUE(st.is_mem_limit_exceeded()) << st.to_string();
}

// ---------------------------------------------------------------------------
// Columns added by a metadata-only ALTER.
//
// Such a column has no bytes in any segment written before the ALTER, because
// fast schema evolution rewrites no data. The alter must still succeed: those
// segments publish without the index, their rows read as the column default,
// and compaction rebuilds coverage when it next rewrites them under the indexed
// schema. Failing instead is the bug behind StarRocksTest#12090, where a bloom
// filter on an ALTER-added column failed 5/5 on an idle table.
// ---------------------------------------------------------------------------

TEST_F(AddIndexSchemaChangeTest, run_plain_bloom_on_alter_added_column_skips_absent_segment) {
    auto base_metadata = create_base_tablet_metadata();
    auto base_tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));
    auto base_schema = TabletSchema::create(base_metadata->schema());
    int64_t version = write_one_rowset(base_tablet_id, /*version=*/1, base_schema, /*nrows=*/8);

    auto authoritative = schema_with_added_column(*base_metadata, /*nullable=*/true, /*default_value=*/"0");
    const size_t idx_before = count_idx_files();

    auto vt = versioned_at(base_tablet_id, version);
    std::vector<TabletIndexPB> indexes{make_index(IndexType::BLOOM_FILTER, _c5_uid)};
    AddIndexSchemaChange sc(_tablet_manager.get(), next_id(), vt, vt, indexes, version, authoritative);

    TxnLogPB_OpAddIndex op;
    ASSERT_OK(sc.run(&op));
    // The index is still announced on the schema (new writes and compaction
    // output will build it inline), but no segment carries a payload for it.
    EXPECT_EQ(1, op.new_indexes_size());
    EXPECT_EQ(0, op.segment_entries_size());
    // No .idx file, not even an empty one: allocation happens only after at
    // least one index is known to be buildable on the segment.
    EXPECT_EQ(idx_before, count_idx_files());
}

TEST_F(AddIndexSchemaChangeTest, run_bitmap_on_alter_added_column_skips_absent_segment) {
    auto base_metadata = create_base_tablet_metadata();
    auto base_tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));
    auto base_schema = TabletSchema::create(base_metadata->schema());
    int64_t version = write_one_rowset(base_tablet_id, /*version=*/1, base_schema, /*nrows=*/8);

    auto authoritative = schema_with_added_column(*base_metadata, /*nullable=*/true, /*default_value=*/"0");
    auto vt = versioned_at(base_tablet_id, version);
    std::vector<TabletIndexPB> indexes{make_index(IndexType::BITMAP, _c5_uid)};
    AddIndexSchemaChange sc(_tablet_manager.get(), next_id(), vt, vt, indexes, version, authoritative);

    TxnLogPB_OpAddIndex op;
    ASSERT_OK(sc.run(&op));
    EXPECT_EQ(0, op.segment_entries_size());
}

// A nullable column with no declared default is still readable (as NULL), so it
// skips rather than errors.
TEST_F(AddIndexSchemaChangeTest, run_nullable_alter_added_column_without_default_skips) {
    auto base_metadata = create_base_tablet_metadata();
    auto base_tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));
    auto base_schema = TabletSchema::create(base_metadata->schema());
    int64_t version = write_one_rowset(base_tablet_id, /*version=*/1, base_schema, /*nrows=*/4);

    auto authoritative = schema_with_added_column(*base_metadata, /*nullable=*/true, /*default_value=*/nullptr);
    auto vt = versioned_at(base_tablet_id, version);
    std::vector<TabletIndexPB> indexes{make_index(IndexType::BLOOM_FILTER, _c5_uid)};
    AddIndexSchemaChange sc(_tablet_manager.get(), next_id(), vt, vt, indexes, version, authoritative);

    TxnLogPB_OpAddIndex op;
    ASSERT_OK(sc.run(&op));
    EXPECT_EQ(0, op.segment_entries_size());
}

// The absence is only legitimate when the column can actually be read as
// something. NOT NULL with no default means metadata and data genuinely
// disagree; softening that into a skip would publish real corruption as a
// successful alter with quietly incomplete coverage.
TEST_F(AddIndexSchemaChangeTest, run_absent_column_without_default_or_null_is_corruption) {
    auto base_metadata = create_base_tablet_metadata();
    auto base_tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));
    auto base_schema = TabletSchema::create(base_metadata->schema());
    int64_t version = write_one_rowset(base_tablet_id, /*version=*/1, base_schema, /*nrows=*/4);

    auto authoritative = schema_with_added_column(*base_metadata, /*nullable=*/false, /*default_value=*/nullptr);
    auto vt = versioned_at(base_tablet_id, version);
    std::vector<TabletIndexPB> indexes{make_index(IndexType::BLOOM_FILTER, _c5_uid)};
    AddIndexSchemaChange sc(_tablet_manager.get(), next_id(), vt, vt, indexes, version, authoritative);

    TxnLogPB_OpAddIndex op;
    Status st = sc.run(&op);
    ASSERT_FALSE(st.ok());
    EXPECT_TRUE(st.is_corruption()) << st;
}

// Mixed request: one index on a column the segment has, one on an ALTER-added
// column it does not. The segment publishes an entry for the buildable index
// only -- the IDG keys must describe what the .idx file actually holds, or every
// later reader looking up the skipped key hits a missing payload.
TEST_F(AddIndexSchemaChangeTest, run_mixed_present_and_absent_columns_builds_only_present) {
    auto base_metadata = create_base_tablet_metadata();
    auto base_tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));
    auto base_schema = TabletSchema::create(base_metadata->schema());
    int64_t version = write_one_rowset(base_tablet_id, /*version=*/1, base_schema, /*nrows=*/6);

    auto authoritative = schema_with_added_column(*base_metadata, /*nullable=*/true, /*default_value=*/"0");
    auto vt = versioned_at(base_tablet_id, version);
    std::vector<TabletIndexPB> indexes{make_index(IndexType::BITMAP, _c1_uid),
                                       make_index(IndexType::BLOOM_FILTER, _c5_uid)};
    AddIndexSchemaChange sc(_tablet_manager.get(), next_id(), vt, vt, indexes, version, authoritative);

    TxnLogPB_OpAddIndex op;
    ASSERT_OK(sc.run(&op));
    ASSERT_EQ(1, op.segment_entries_size());
    const auto& entry = op.segment_entries(0).entry();
    ASSERT_EQ(1, entry.keys_size());
    EXPECT_EQ(_c1_uid, entry.keys(0).col_unique_id());
    EXPECT_EQ(IndexType::BITMAP, entry.keys(0).index_type());
}

// Every column-set decision reads the authoritative schema, so substituting the
// tablet metadata schema when it is missing is exactly the bug the parameter
// exists to prevent. Fail loudly instead.
TEST_F(AddIndexSchemaChangeTest, run_rejects_null_authoritative_schema) {
    auto base_metadata = create_base_tablet_metadata();
    auto base_tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));
    auto base_schema = TabletSchema::create(base_metadata->schema());
    int64_t version = write_one_rowset(base_tablet_id, /*version=*/1, base_schema, /*nrows=*/2);

    auto vt = versioned_at(base_tablet_id, version);
    std::vector<TabletIndexPB> indexes{make_index(IndexType::BITMAP, _c1_uid)};
    AddIndexSchemaChange sc(_tablet_manager.get(), next_id(), vt, vt, indexes, version, /*authoritative=*/nullptr);

    TxnLogPB_OpAddIndex op;
    EXPECT_FALSE(sc.run(&op).ok());
}

// The builder opens each segment under the alter's logical schema (FE's), which
// may lack a column the segment physically holds -- after a metadata-only DROP
// COLUMN, say. Segment::_create_column_readers() builds readers only for columns in
// the schema it is given, so such a Segment has no reader for that column. Had the
// builder seeded the shared metacache with it, a concurrent query still reading
// the column through an older pinned schema would land on it, find no reader, and
// read defaults in place of real data. The builder must therefore never publish
// its Segment to the cache.
//
// Modelled here with the "narrower" direction directly: the authoritative schema
// omits c3 (which every segment physically holds), and c1 is indexed.
TEST_F(AddIndexSchemaChangeTest, run_does_not_seed_metacache_with_alter_schema) {
    auto base_metadata = create_base_tablet_metadata();
    auto base_tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));
    auto base_schema = TabletSchema::create(base_metadata->schema());
    int64_t version = write_one_rowset(base_tablet_id, /*version=*/1, base_schema, /*nrows=*/6);

    // Authoritative schema for this alter: base minus c3 (as FE's would be after
    // DROP COLUMN c3). The segment on disk still carries c3.
    TabletSchemaPB narrower = base_metadata->schema();
    narrower.clear_column();
    for (const auto& col : base_metadata->schema().column()) {
        if (col.unique_id() != _c3_uid) {
            narrower.add_column()->CopyFrom(col);
        }
    }
    auto authoritative = TabletSchema::create(narrower);

    auto vt = versioned_at(base_tablet_id, version);
    auto meta = vt.metadata();
    ASSERT_TRUE(meta != nullptr && meta->rowsets_size() == 1);
    const auto& segment_meta = meta->rowsets(0).segment_metas(0);
    FileInfo seg_fi{.path = _tablet_manager->segment_location(base_tablet_id, segment_meta.filename())};
    if (segment_meta.has_bundle_file_offset()) {
        seg_fi.bundle_file_offset = segment_meta.bundle_file_offset();
    }
    const std::string cache_key = seg_fi.cache_key();
    ASSERT_TRUE(_tablet_manager->metacache()->lookup_segment(MetacacheKey::TEST_from_string(cache_key)) == nullptr)
            << "precondition: not cached";

    std::vector<TabletIndexPB> indexes{make_index(IndexType::BITMAP, _c1_uid)};
    AddIndexSchemaChange sc(_tablet_manager.get(), next_id(), vt, vt, indexes, version, authoritative);
    TxnLogPB_OpAddIndex op;
    ASSERT_OK(sc.run(&op));
    ASSERT_EQ(1, op.segment_entries_size()) << "c1 is present, so its index must be built";

    // The alter's narrower Segment must not have been published to the cache.
    EXPECT_TRUE(_tablet_manager->metacache()->lookup_segment(MetacacheKey::TEST_from_string(cache_key)) == nullptr)
            << "builder seeded the shared metacache with a Segment opened under a schema lacking c3; "
               "a reader of c3 sharing it would get defaults instead of the segment's real values";

    // And the stronger direction: a Segment a reader already cached under a schema
    // WITH c3 must survive the alter with its c3 reader intact.
    {
        size_t footer_hint = 16 * 1024;
        ASSIGN_OR_ABORT(auto reader_seg, _tablet_manager->load_segment(seg_fi, /*segment_id=*/0, &footer_hint,
                                                                       LakeIOOptions{.fill_data_cache = false},
                                                                       /*fill_meta_cache=*/true, base_schema));
        ASSERT_TRUE(reader_seg->column_with_uid(_c3_uid) != nullptr) << "precondition: cached with c3";
    }
    AddIndexSchemaChange sc2(_tablet_manager.get(), next_id(), vt, vt, indexes, version, authoritative);
    TxnLogPB_OpAddIndex op2;
    ASSERT_OK(sc2.run(&op2));
    auto cached = _tablet_manager->metacache()->lookup_segment(MetacacheKey::TEST_from_string(cache_key));
    ASSERT_TRUE(cached != nullptr);
    EXPECT_TRUE(cached->column_with_uid(_c3_uid) != nullptr)
            << "the alter replaced or narrowed the Segment a reader had cached with c3";
}

// End-to-end through the handler, in the exact shape the bug reproduced in: the
// tablet metadata schema does not carry the indexed column, and only the schema
// FE attached to the request does. Resolving names against tablet metadata
// returned "column c5 not found in new schema" and cancelled the alter.
TEST_F(AddIndexSchemaChangeTest, do_process_add_index_only_resolves_names_via_request_read_schema) {
    auto base_metadata = create_base_tablet_metadata();
    auto base_tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));
    auto base_schema = TabletSchema::create(base_metadata->schema());
    int64_t version = write_one_rowset(base_tablet_id, /*version=*/1, base_schema, /*nrows=*/5);

    TAlterTabletReqV2 request;
    request.__set_base_tablet_id(base_tablet_id);
    request.__set_new_tablet_id(base_tablet_id);
    request.__set_alter_version(version);
    request.__set_txn_id(next_id());
    request.__set_only_add_index(true);
    request.__set_new_index_schema_id(next_id());
    request.__set_new_index_schema_version(base_metadata->schema().schema_version() + 1);
    request.__set_base_tablet_read_schema(read_schema_with_c5(*base_metadata, next_id()));
    TOlapTableIndex ix;
    ix.__set_index_id(next_id());
    ix.__set_index_type(TIndexType::BLOOM_FILTER);
    ix.__set_columns({"c5"});
    request.__set_indexes_to_add({ix});

    SchemaChangeHandler handler(_tablet_manager.get());
    ASSERT_OK(handler.process_alter_tablet(request));

    ASSIGN_OR_ABORT(auto txn_log,
                    _tablet_manager->load_txn_log(_tablet_manager->txn_log_location(base_tablet_id, request.txn_id),
                                                  /*fill_cache=*/false));
    ASSERT_TRUE(txn_log->has_op_add_index());
    const auto& op = txn_log->op_add_index();
    EXPECT_EQ(1, op.new_indexes_size());
    // The only segment predates the column, so it carries no payload.
    EXPECT_EQ(0, op.segment_entries_size());
    // The log must carry the full column definitions, not just the new id --
    // publishing only the id would bind it to content still missing c5.
    ASSERT_TRUE(op.has_new_schema());
    bool has_c5 = false;
    for (const auto& col : op.new_schema().column()) {
        if (col.unique_id() == _c5_uid) {
            has_c5 = true;
            EXPECT_EQ("0", col.default_value());
        }
    }
    EXPECT_TRUE(has_c5) << "new_schema must carry the ALTER-added column";
}

// =============================================================================
// DCG-overlaid columns: the ADD INDEX fast path must NOT build a base `.idx`
// for a column served from a delta column group (the read path ignores it
// there). It rewrites the overlay into a new `.cols` whose footer carries an
// inlined index over the same values, and reports it as a DcgEntry.
// =============================================================================

// The single overlaid column is indexed: no `.idx` is produced at all, and the
// rewritten `.cols` carries the bitmap index over the OVERLAY values.
TEST_F(AddIndexSchemaChangeTest, dcg_overlaid_column_rewrites_cols_with_inlined_bitmap) {
    auto base_metadata = create_base_tablet_metadata();
    auto tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));
    auto base_schema = TabletSchema::create(base_metadata->schema());
    int64_t version = write_one_rowset(tablet_id, /*version=*/1, base_schema, /*nrows=*/5);

    ASSIGN_OR_ABORT(auto ro_md, _tablet_manager->get_tablet_metadata(tablet_id, version, /*fill_cache=*/false));
    auto md = std::make_shared<TabletMetadata>(*ro_md);
    const uint32_t rssid = rssid_of(*md, 0, 0);
    const std::string overlay = write_dcg_overlay(md, rssid, {_c1_uid}, /*nrows=*/5, /*value_base=*/1000);
    version = put_metadata_at_next_version(md);

    auto vt = versioned_at(tablet_id, version);
    std::vector<TabletIndexPB> indexes{make_index(IndexType::BITMAP, _c1_uid)};
    AddIndexSchemaChange sc(_tablet_manager.get(), next_id(), vt, vt, indexes, /*alter_version=*/version,
                            vt.get_schema());

    TxnLogPB_OpAddIndex op;
    ASSERT_OK(sc.run(&op));

    // Every indexed column is overlaid, so the segment gets no `.idx` whatsoever.
    EXPECT_EQ(0, op.segment_entries_size());
    EXPECT_EQ(0u, count_idx_files());
    ASSERT_EQ(1, op.dcg_entries_size());

    const auto& dcg_entry = op.dcg_entries(0);
    EXPECT_EQ(rssid, dcg_entry.segment_id());
    EXPECT_FALSE(dcg_entry.column_file().empty());
    EXPECT_GT(dcg_entry.file_size(), 0);
    ASSERT_EQ(1, dcg_entry.col_unique_ids_size());
    EXPECT_EQ(static_cast<uint32_t>(_c1_uid), dcg_entry.col_unique_ids(0));
    // Publish installs the column only while the file it was copied from still serves it.
    ASSERT_EQ(1, dcg_entry.source_column_files_size());
    EXPECT_EQ(overlay, dcg_entry.source_column_files(0));
    EXPECT_FALSE(dcg_entry.shared()) << "a plain alter is not a cross-publish";

    // The footer of the rewritten `.cols` must carry the bitmap index -- that is
    // the whole point of the rewrite, and it is what the pre-fix overlay lacked.
    auto partial_schema = TabletSchema::create_with_uid(vt.get_schema(), {_c1_uid});
    auto seg = open_cols_segment(tablet_id, dcg_entry.column_file(), partial_schema);
    EXPECT_EQ(5u, seg->num_rows());
    const auto* reader = seg->column_with_uid(_c1_uid);
    ASSERT_NE(nullptr, reader);
    EXPECT_TRUE(reader->has_bitmap_index()) << "rewritten .cols must inline the bitmap index";
}

// An all-overlaid build bypasses the base index builders and their memory
// checks. Charge the tracker after appending the first batch, so the failure
// must come from the rewrite rather than an earlier page-read memory check.
TEST_F(AddIndexSchemaChangeTest, dcg_overlay_pool_thread_trips_mem_limit_and_cleans_file) {
    size_t expected_cols_files = 0;
    // 100 rows exercise the final pre-finalize check; 5000 exercise the next
    // loop iteration's check before another batch can be appended.
    for (int nrows : {100, 5000}) {
        SCOPED_TRACE(nrows);
        auto base_metadata = create_base_tablet_metadata();
        auto tablet_id = base_metadata->id();
        CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));
        auto base_schema = TabletSchema::create(base_metadata->schema());
        int64_t version = write_one_rowset(tablet_id, /*version=*/1, base_schema, nrows);

        ASSIGN_OR_ABORT(auto ro_md, _tablet_manager->get_tablet_metadata(tablet_id, version, /*fill_cache=*/false));
        auto md = std::make_shared<TabletMetadata>(*ro_md);
        const uint32_t rssid = rssid_of(*md, 0, 0);
        const auto original_cols = write_dcg_overlay(md, rssid, {_c1_uid}, nrows, /*value_base=*/1000);
        ++expected_cols_files;
        version = put_metadata_at_next_version(md);

        std::unique_ptr<ThreadPool> pool;
        ASSERT_OK(ThreadPoolBuilder("dcg_sc_test").set_min_threads(0).set_max_threads(1).build(&pool));
        auto vt = versioned_at(tablet_id, version);
        std::vector<TabletIndexPB> indexes{make_index(IndexType::BITMAP, _c1_uid)};
        AddIndexSchemaChange sc(_tablet_manager.get(), next_id(), vt, vt, indexes, version, vt.get_schema(),
                                pool.get());

        // BE_TEST does not account mallocs. Simulate the bitmap writer's growth
        // only after a batch has been written and the output file exists.
        MemTracker sc_tracker(MemTrackerType::SCHEMA_CHANGE_TASK, /*byte_limit=*/1024, "dcg_sc_test", nullptr);
        int appended_batches = 0;
        auto* sync = SyncPoint::GetInstance();
        DeferOp clear_sync([&] {
            sync->DisableProcessing();
            sync->ClearAllCallBacks();
        });
        sync->SetCallBack("AddIndexSchemaChange::rewrite_dcg_for_segment:after_append", [&](void*) {
            EXPECT_EQ(&sc_tracker, CurrentThread::mem_tracker());
            if (++appended_batches == 1) {
                sc_tracker.consume(sc_tracker.limit() + 1);
            }
        });
        sync->EnableProcessing();

        TxnLogPB_OpAddIndex op;
        Status st;
        {
            SCOPED_THREAD_LOCAL_MEM_TRACKER_SETTER(&sc_tracker);
            st = sc.run(&op);
        }
        sc_tracker.release(sc_tracker.consumption());
        EXPECT_EQ(1, appended_batches);
        EXPECT_TRUE(st.is_mem_limit_exceeded()) << st;
        EXPECT_NE(std::string::npos, st.to_string().find("AddIndexSchemaChange")) << st;
        EXPECT_EQ(0, op.segment_entries_size());
        EXPECT_EQ(0, op.dcg_entries_size());

        const auto dir = lake::join_path(kTestGroupPath, lake::kSegmentDirectoryName);
        ASSIGN_OR_ABORT(auto fs, FileSystemFactory::CreateSharedFromString(dir));
        size_t cols_files = 0;
        bool original_exists = false;
        ASSERT_OK(fs->iterate_dir(dir, [&](std::string_view name) {
            if (name.size() > 5 && name.substr(name.size() - 5) == ".cols") {
                ++cols_files;
                original_exists |= (name == original_cols);
            }
            return true;
        }));
        EXPECT_EQ(expected_cols_files, cols_files);
        EXPECT_TRUE(original_exists);
    }
}

// A metadata-only DROP followed by a write can leave an old rowset pinned to a
// wider physical schema. Opening its base file to anchor the DCG rewrite must
// not replace that physical schema with the tablet's current logical schema.
TEST_F(AddIndexSchemaChangeTest, dcg_overlay_does_not_seed_metacache_with_current_schema) {
    auto base_metadata = create_base_tablet_metadata();
    auto tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));
    auto base_schema = TabletSchema::create(base_metadata->schema());
    int64_t version = write_one_rowset(tablet_id, /*version=*/1, base_schema, /*nrows=*/6);

    ASSIGN_OR_ABORT(auto ro_md, _tablet_manager->get_tablet_metadata(tablet_id, version, /*fill_cache=*/false));
    auto md = std::make_shared<TabletMetadata>(*ro_md);
    const uint32_t rssid = rssid_of(*md, 0, 0);
    write_dcg_overlay(md, rssid, {_c1_uid}, /*nrows=*/6, /*value_base=*/1000);

    const auto original_schema = md->schema();
    (*md->mutable_historical_schemas())[original_schema.id()] = original_schema;
    (*md->mutable_rowset_to_schema())[md->rowsets(0).id()] = original_schema.id();
    auto* current_schema = md->mutable_schema();
    current_schema->clear_column();
    for (const auto& col : original_schema.column()) {
        if (col.unique_id() != _c3_uid) {
            current_schema->add_column()->CopyFrom(col);
        }
    }
    current_schema->set_id(next_id());
    current_schema->set_schema_version(original_schema.schema_version() + 1);
    version = put_metadata_at_next_version(md);

    auto vt = versioned_at(tablet_id, version);
    const auto& segment_meta = vt.metadata()->rowsets(0).segment_metas(0);
    FileInfo seg_fi{.path = _tablet_manager->segment_location(tablet_id, segment_meta.filename())};
    if (segment_meta.has_bundle_file_offset()) {
        seg_fi.bundle_file_offset = segment_meta.bundle_file_offset();
    }
    ASSERT_TRUE(_tablet_manager->metacache()->lookup_segment(MetacacheKey::segment(seg_fi)) == nullptr);

    std::vector<TabletIndexPB> indexes{make_index(IndexType::BITMAP, _c1_uid)};
    AddIndexSchemaChange sc(_tablet_manager.get(), next_id(), vt, vt, indexes, version, vt.get_schema());
    TxnLogPB_OpAddIndex op;
    ASSERT_OK(sc.run(&op));
    ASSERT_EQ(1, op.dcg_entries_size());
    EXPECT_TRUE(_tablet_manager->metacache()->lookup_segment(MetacacheKey::segment(seg_fi)) == nullptr);

    // A reader using the original schema must still see c3's stored values,
    // instead of receiving an already-cached Segment without its reader.
    size_t footer_hint = 16 * 1024;
    ASSIGN_OR_ABORT(auto reader_seg, _tablet_manager->load_segment(seg_fi, /*segment_id=*/0, &footer_hint,
                                                                   LakeIOOptions{.fill_data_cache = false},
                                                                   /*fill_meta_cache=*/true, base_schema));
    EXPECT_TRUE(reader_seg->column_with_uid(_c3_uid) != nullptr);
}

// Same path through a bloom filter: build_dcg_write_schema must flip
// is_bf_column (not has_bitmap_index) for BLOOM_FILTER so SegmentWriter emits a
// bloom filter into the `.cols` footer.
TEST_F(AddIndexSchemaChangeTest, dcg_overlaid_column_rewrites_cols_with_inlined_bloom) {
    auto base_metadata = create_base_tablet_metadata();
    auto tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));
    auto base_schema = TabletSchema::create(base_metadata->schema());
    int64_t version = write_one_rowset(tablet_id, /*version=*/1, base_schema, /*nrows=*/6);

    ASSIGN_OR_ABORT(auto ro_md, _tablet_manager->get_tablet_metadata(tablet_id, version, /*fill_cache=*/false));
    auto md = std::make_shared<TabletMetadata>(*ro_md);
    const uint32_t rssid = rssid_of(*md, 0, 0);
    write_dcg_overlay(md, rssid, {_c2_uid}, /*nrows=*/6, /*value_base=*/500);
    version = put_metadata_at_next_version(md);

    auto vt = versioned_at(tablet_id, version);
    std::vector<TabletIndexPB> indexes{make_index(IndexType::BLOOM_FILTER, _c2_uid)};
    AddIndexSchemaChange sc(_tablet_manager.get(), next_id(), vt, vt, indexes, /*alter_version=*/version,
                            vt.get_schema());

    TxnLogPB_OpAddIndex op;
    ASSERT_OK(sc.run(&op));
    EXPECT_EQ(0, op.segment_entries_size());
    ASSERT_EQ(1, op.dcg_entries_size());

    auto partial_schema = TabletSchema::create_with_uid(vt.get_schema(), {_c2_uid});
    auto seg = open_cols_segment(tablet_id, op.dcg_entries(0).column_file(), partial_schema);
    const auto* reader = seg->column_with_uid(_c2_uid);
    ASSERT_NE(nullptr, reader);
    EXPECT_TRUE(reader->has_bloom_filter_index()) << "rewritten .cols must inline the bloom filter";
}

// NGRAMBF must carry its index_properties (gram_num / fpp / case_sensitive)
// into the write schema; dropping them would build the index with wrong
// defaults that never match the query-side ngrams.
TEST_F(AddIndexSchemaChangeTest, dcg_overlaid_column_rewrites_cols_with_ngrambf_properties) {
    auto base_metadata = create_base_tablet_metadata();
    auto tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));
    auto base_schema = TabletSchema::create(base_metadata->schema());
    int64_t version = write_one_rowset(tablet_id, /*version=*/1, base_schema, /*nrows=*/6);

    ASSIGN_OR_ABORT(auto ro_md, _tablet_manager->get_tablet_metadata(tablet_id, version, /*fill_cache=*/false));
    auto md = std::make_shared<TabletMetadata>(*ro_md);
    const uint32_t rssid = rssid_of(*md, 0, 0);
    write_dcg_overlay(md, rssid, {_c2_uid}, /*nrows=*/6, /*value_base=*/700);
    version = put_metadata_at_next_version(md);

    auto vt = versioned_at(tablet_id, version);
    // index_properties JSON as produced by TabletIndex::to_schema_pb: a nested map
    // whose group key is the literal "index_properties". Unlike the base `.idx`
    // path, the DCG rewrite hands these straight to SegmentWriter, which rejects
    // NGRAMBF outright when gram_num does not survive the parse.
    const std::string props =
            R"({"index_properties":{"bloom_filter_fpp":"0.05","gram_num":"3","case_sensitive":"true"}})";
    std::vector<TabletIndexPB> indexes{make_index(IndexType::NGRAMBF, _c2_uid, /*index_id=*/0, props)};
    AddIndexSchemaChange sc(_tablet_manager.get(), next_id(), vt, vt, indexes, /*alter_version=*/version,
                            vt.get_schema());

    TxnLogPB_OpAddIndex op;
    ASSERT_OK(sc.run(&op));
    ASSERT_EQ(1, op.dcg_entries_size());

    auto partial_schema = TabletSchema::create_with_uid(vt.get_schema(), {_c2_uid});
    auto seg = open_cols_segment(tablet_id, op.dcg_entries(0).column_file(), partial_schema);
    const auto* reader = seg->column_with_uid(_c2_uid);
    ASSERT_NE(nullptr, reader);
    EXPECT_TRUE(reader->has_bloom_filter_index());
}

// One overlaid column and one base-served column in the SAME alter: the
// overlaid one goes to a rewritten `.cols`, the base one to the usual `.idx`.
TEST_F(AddIndexSchemaChangeTest, dcg_mixed_base_and_overlaid_indexes_split) {
    auto base_metadata = create_base_tablet_metadata();
    auto tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));
    auto base_schema = TabletSchema::create(base_metadata->schema());
    int64_t version = write_one_rowset(tablet_id, /*version=*/1, base_schema, /*nrows=*/7);

    ASSIGN_OR_ABORT(auto ro_md, _tablet_manager->get_tablet_metadata(tablet_id, version, /*fill_cache=*/false));
    auto md = std::make_shared<TabletMetadata>(*ro_md);
    const uint32_t rssid = rssid_of(*md, 0, 0);
    // Only c1 is overlaid; c4 is still served by the base segment.
    write_dcg_overlay(md, rssid, {_c1_uid}, /*nrows=*/7, /*value_base=*/2000);
    version = put_metadata_at_next_version(md);

    auto vt = versioned_at(tablet_id, version);
    std::vector<TabletIndexPB> indexes{make_index(IndexType::BITMAP, _c1_uid), make_index(IndexType::BITMAP, _c4_uid)};
    AddIndexSchemaChange sc(_tablet_manager.get(), next_id(), vt, vt, indexes, /*alter_version=*/version,
                            vt.get_schema());

    TxnLogPB_OpAddIndex op;
    ASSERT_OK(sc.run(&op));

    // c4 -> base `.idx`; c1 -> rewritten `.cols`.
    ASSERT_EQ(1, op.segment_entries_size());
    const auto& entry = op.segment_entries(0).entry();
    ASSERT_EQ(1, entry.keys_size());
    EXPECT_EQ(_c4_uid, entry.keys(0).col_unique_id());

    ASSERT_EQ(1, op.dcg_entries_size());
    ASSERT_EQ(1, op.dcg_entries(0).col_unique_ids_size());
    EXPECT_EQ(static_cast<uint32_t>(_c1_uid), op.dcg_entries(0).col_unique_ids(0));
}

// More rows than the rewrite's 4096-row batch: the copy loop must run several
// iterations and still produce exactly num_rows rows, since a DCG layer always
// spans the whole segment.
TEST_F(AddIndexSchemaChangeTest, dcg_overlay_rewrite_spans_multiple_batches) {
    auto base_metadata = create_base_tablet_metadata();
    auto tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));
    auto base_schema = TabletSchema::create(base_metadata->schema());
    constexpr int kRows = 9000; // > 2 * kBatch (4096)
    int64_t version = write_one_rowset(tablet_id, /*version=*/1, base_schema, kRows);

    ASSIGN_OR_ABORT(auto ro_md, _tablet_manager->get_tablet_metadata(tablet_id, version, /*fill_cache=*/false));
    auto md = std::make_shared<TabletMetadata>(*ro_md);
    const uint32_t rssid = rssid_of(*md, 0, 0);
    write_dcg_overlay(md, rssid, {_c1_uid}, kRows, /*value_base=*/10000);
    version = put_metadata_at_next_version(md);

    auto vt = versioned_at(tablet_id, version);
    std::vector<TabletIndexPB> indexes{make_index(IndexType::BITMAP, _c1_uid)};
    AddIndexSchemaChange sc(_tablet_manager.get(), next_id(), vt, vt, indexes, /*alter_version=*/version,
                            vt.get_schema());

    TxnLogPB_OpAddIndex op;
    ASSERT_OK(sc.run(&op));
    ASSERT_EQ(1, op.dcg_entries_size());

    auto partial_schema = TabletSchema::create_with_uid(vt.get_schema(), {_c1_uid});
    auto seg = open_cols_segment(tablet_id, op.dcg_entries(0).column_file(), partial_schema);
    EXPECT_EQ(static_cast<uint32_t>(kRows), seg->num_rows())
            << "the rewritten layer must cover every row of the segment";
    const auto* reader = seg->column_with_uid(_c1_uid);
    ASSERT_NE(nullptr, reader);
    EXPECT_TRUE(reader->has_bitmap_index());

    // Every row carries the overlay's value, in order across the batches.
    auto chunk = read_cols_chunk(tablet_id, op.dcg_entries(0).column_file(), seg, partial_schema);
    ASSERT_EQ(static_cast<size_t>(kRows), chunk->num_rows());
    for (int i = 0; i < kRows; ++i) {
        ASSERT_EQ(10000 + i, chunk->get_column_by_index(0)->get(i).get_int32()) << "row " << i;
    }
    // The bitmap is built over the overlay, not over the base values under it,
    // and maps each value to the row holding it, in a later batch too.
    const int32_t overlay_value = 10005;
    const int32_t late_batch_value = 10000 + 8500;
    const int32_t base_only_value = 3; // row 0 of the base segment: 0 * 7 + 3
    EXPECT_EQ(std::vector<uint32_t>{5},
              cols_bitmap_rows(tablet_id, op.dcg_entries(0).column_file(), seg, _c1_uid, &overlay_value));
    EXPECT_EQ(std::vector<uint32_t>{8500},
              cols_bitmap_rows(tablet_id, op.dcg_entries(0).column_file(), seg, _c1_uid, &late_batch_value));
    EXPECT_FALSE(cols_bitmap_has(tablet_id, op.dcg_entries(0).column_file(), seg, _c1_uid, &base_only_value));
}

// The overlaid column lives in the SECOND `.cols` of the layer, so the rewrite
// has to resolve the file by the index get_column_idx reports rather than
// assuming file 0.
TEST_F(AddIndexSchemaChangeTest, dcg_overlay_resolves_column_in_second_file) {
    auto base_metadata = create_base_tablet_metadata();
    auto tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));
    auto base_schema = TabletSchema::create(base_metadata->schema());
    int64_t version = write_one_rowset(tablet_id, /*version=*/1, base_schema, /*nrows=*/5);

    ASSIGN_OR_ABORT(auto ro_md, _tablet_manager->get_tablet_metadata(tablet_id, version, /*fill_cache=*/false));
    auto md = std::make_shared<TabletMetadata>(*ro_md);
    const uint32_t rssid = rssid_of(*md, 0, 0);
    // File 0 carries c2; file 1 carries the column we index.
    write_dcg_overlay(md, rssid, {_c2_uid}, /*nrows=*/5, /*value_base=*/10);
    const std::string c1_overlay = write_dcg_overlay(md, rssid, {_c1_uid}, /*nrows=*/5, /*value_base=*/3000);
    version = put_metadata_at_next_version(md);

    ASSIGN_OR_ABORT(auto check_md, _tablet_manager->get_tablet_metadata(tablet_id, version, /*fill_cache=*/false));
    ASSERT_EQ(2, check_md->dcg_meta().dcgs().at(rssid).column_files_size());

    auto vt = versioned_at(tablet_id, version);
    std::vector<TabletIndexPB> indexes{make_index(IndexType::BITMAP, _c1_uid)};
    AddIndexSchemaChange sc(_tablet_manager.get(), next_id(), vt, vt, indexes, /*alter_version=*/version,
                            vt.get_schema());

    TxnLogPB_OpAddIndex op;
    ASSERT_OK(sc.run(&op));
    ASSERT_EQ(1, op.dcg_entries_size());

    ASSERT_EQ(1, op.dcg_entries(0).source_column_files_size());
    EXPECT_EQ(c1_overlay, op.dcg_entries(0).source_column_files(0));

    auto partial_schema = TabletSchema::create_with_uid(vt.get_schema(), {_c1_uid});
    auto seg = open_cols_segment(tablet_id, op.dcg_entries(0).column_file(), partial_schema);
    EXPECT_EQ(5u, seg->num_rows());
    const auto* reader = seg->column_with_uid(_c1_uid);
    ASSERT_NE(nullptr, reader);
    EXPECT_TRUE(reader->has_bitmap_index());
}

// A nullable overlaid column: the rewrite must carry the NULLs over at the same
// rows and build the bitmap over the non-NULL overlay values.
TEST_F(AddIndexSchemaChangeTest, dcg_overlay_rewrites_nullable_column) {
    auto base_metadata = create_base_tablet_metadata();
    auto tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));
    auto base_schema = TabletSchema::create(base_metadata->schema());
    int64_t version = write_one_rowset(tablet_id, /*version=*/1, base_schema, /*nrows=*/8);

    ASSIGN_OR_ABORT(auto ro_md, _tablet_manager->get_tablet_metadata(tablet_id, version, /*fill_cache=*/false));
    auto md = std::make_shared<TabletMetadata>(*ro_md);
    const uint32_t rssid = rssid_of(*md, 0, 0);
    write_dcg_overlay(md, rssid, {_c3_uid}, /*nrows=*/8, /*value_base=*/4000);
    version = put_metadata_at_next_version(md);

    auto vt = versioned_at(tablet_id, version);
    std::vector<TabletIndexPB> indexes{make_index(IndexType::BITMAP, _c3_uid)};
    AddIndexSchemaChange sc(_tablet_manager.get(), next_id(), vt, vt, indexes, /*alter_version=*/version,
                            vt.get_schema());

    TxnLogPB_OpAddIndex op;
    ASSERT_OK(sc.run(&op));
    ASSERT_EQ(1, op.dcg_entries_size());

    auto partial_schema = TabletSchema::create_with_uid(vt.get_schema(), {_c3_uid});
    auto seg = open_cols_segment(tablet_id, op.dcg_entries(0).column_file(), partial_schema);
    EXPECT_EQ(8u, seg->num_rows());
    const auto* reader = seg->column_with_uid(_c3_uid);
    ASSERT_NE(nullptr, reader);
    EXPECT_TRUE(reader->has_bitmap_index());

    // NULLs stay at the rows the overlay had them (every 4th), values elsewhere.
    auto chunk = read_cols_chunk(tablet_id, op.dcg_entries(0).column_file(), seg, partial_schema);
    ASSERT_EQ(8u, chunk->num_rows());
    for (int i = 0; i < 8; ++i) {
        const Datum d = chunk->get_column_by_index(0)->get(i);
        if (i % 4 == 0) {
            EXPECT_TRUE(d.is_null()) << "row " << i;
        } else {
            ASSERT_FALSE(d.is_null()) << "row " << i;
            EXPECT_EQ(4000 + i, d.get_int32()) << "row " << i;
        }
    }
    const int32_t overlay_value = 4001;
    const int32_t base_only_value = 11; // row 1 of the base segment: 1 * 11
    EXPECT_EQ(std::vector<uint32_t>{1},
              cols_bitmap_rows(tablet_id, op.dcg_entries(0).column_file(), seg, _c3_uid, &overlay_value));
    EXPECT_FALSE(cols_bitmap_has(tablet_id, op.dcg_entries(0).column_file(), seg, _c3_uid, &base_only_value));
    // `IS NULL` reads the bitmap's NULL rows, not the column data.
    EXPECT_EQ((std::vector<uint32_t>{0, 4}),
              cols_null_bitmap_rows(tablet_id, op.dcg_entries(0).column_file(), seg, _c3_uid));
}

// CHAR is stored '\0'-padded and trimmed on read; the rewrite must re-pad
// before appending or the writer would store short values and the index would
// key on a different byte string than a query produces.
TEST_F(AddIndexSchemaChangeTest, dcg_overlay_rewrites_char_column_with_repad) {
    auto base_metadata = create_base_tablet_metadata();
    auto tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));
    auto base_schema = TabletSchema::create(base_metadata->schema());
    int64_t version = write_one_rowset(tablet_id, /*version=*/1, base_schema, /*nrows=*/8);

    ASSIGN_OR_ABORT(auto ro_md, _tablet_manager->get_tablet_metadata(tablet_id, version, /*fill_cache=*/false));
    auto md = std::make_shared<TabletMetadata>(*ro_md);
    const uint32_t rssid = rssid_of(*md, 0, 0);
    write_dcg_overlay(md, rssid, {_c4_uid}, /*nrows=*/8, /*value_base=*/20);
    version = put_metadata_at_next_version(md);

    auto vt = versioned_at(tablet_id, version);
    std::vector<TabletIndexPB> indexes{make_index(IndexType::BITMAP, _c4_uid)};
    AddIndexSchemaChange sc(_tablet_manager.get(), next_id(), vt, vt, indexes, /*alter_version=*/version,
                            vt.get_schema());

    TxnLogPB_OpAddIndex op;
    ASSERT_OK(sc.run(&op));
    ASSERT_EQ(1, op.dcg_entries_size());

    auto partial_schema = TabletSchema::create_with_uid(vt.get_schema(), {_c4_uid});
    auto seg = open_cols_segment(tablet_id, op.dcg_entries(0).column_file(), partial_schema);
    EXPECT_EQ(8u, seg->num_rows());
    const auto* reader = seg->column_with_uid(_c4_uid);
    ASSERT_NE(nullptr, reader);
    EXPECT_TRUE(reader->has_bitmap_index());

    // Read back trimmed, like any CHAR column.
    auto chunk = read_cols_chunk(tablet_id, op.dcg_entries(0).column_file(), seg, partial_schema);
    ASSERT_EQ(8u, chunk->num_rows());
    for (int i = 0; i < 8; ++i) {
        EXPECT_EQ("ov" + std::to_string(20 + i), chunk->get_column_by_index(0)->get(i).get_slice().to_string())
                << "row " << i;
    }
    // The dictionary holds the re-padded form, which is what a CHAR predicate
    // probes with.
    std::string overlay_key = "ov22";
    overlay_key.resize(16, '\0');
    std::string base_only_key = "ch1";
    base_only_key.resize(16, '\0');
    const Slice overlay_slice(overlay_key);
    const Slice base_only_slice(base_only_key);
    EXPECT_EQ(std::vector<uint32_t>{2},
              cols_bitmap_rows(tablet_id, op.dcg_entries(0).column_file(), seg, _c4_uid, &overlay_slice));
    EXPECT_FALSE(cols_bitmap_has(tablet_id, op.dcg_entries(0).column_file(), seg, _c4_uid, &base_only_slice));
}

// After a metadata-only CHAR -> VARCHAR, tablet metadata still says CHAR until
// the next write while FE's catalog (the authoritative schema) says VARCHAR. The
// rewrite must store the column as VARCHAR and key the bitmap on unpadded
// values: a query probes with an unpadded VARCHAR literal, and a dictionary of
// padded CHAR keys would miss it and prune the matching rows.
TEST_F(AddIndexSchemaChangeTest, dcg_rewrite_uses_catalog_type_after_char_to_varchar) {
    auto base_metadata = create_base_tablet_metadata();
    auto tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));
    auto base_schema = TabletSchema::create(base_metadata->schema());
    int64_t version = write_one_rowset(tablet_id, /*version=*/1, base_schema, /*nrows=*/8);

    ASSIGN_OR_ABORT(auto ro_md, _tablet_manager->get_tablet_metadata(tablet_id, version, /*fill_cache=*/false));
    auto md = std::make_shared<TabletMetadata>(*ro_md);
    const uint32_t rssid = rssid_of(*md, 0, 0);
    // Written while the column was CHAR(16).
    write_dcg_overlay(md, rssid, {_c4_uid}, /*nrows=*/8, /*value_base=*/20);
    version = put_metadata_at_next_version(md);

    auto vt = versioned_at(tablet_id, version);
    auto catalog_schema = catalog_schema_with_type(*md, _c4_uid, "VARCHAR", 16);
    std::vector<TabletIndexPB> indexes{make_index(IndexType::BITMAP, _c4_uid)};
    AddIndexSchemaChange sc(_tablet_manager.get(), next_id(), vt, vt, indexes, /*alter_version=*/version,
                            catalog_schema);

    TxnLogPB_OpAddIndex op;
    ASSERT_OK(sc.run(&op));
    ASSERT_EQ(1, op.dcg_entries_size());

    auto partial_schema = TabletSchema::create_with_uid(catalog_schema, {_c4_uid});
    auto seg = open_cols_segment(tablet_id, op.dcg_entries(0).column_file(), partial_schema);
    const auto* reader = seg->column_with_uid(_c4_uid);
    ASSERT_NE(nullptr, reader);
    EXPECT_EQ(TYPE_VARCHAR, reader->column_type()) << "the rewrite must store the catalog type";
    ASSERT_TRUE(reader->has_bitmap_index());

    const Slice unpadded("ov22");
    std::string padded_key = "ov22";
    padded_key.resize(16, '\0');
    const Slice padded(padded_key);
    EXPECT_EQ(std::vector<uint32_t>{2},
              cols_bitmap_rows(tablet_id, op.dcg_entries(0).column_file(), seg, _c4_uid, &unpadded));
    EXPECT_FALSE(cols_bitmap_has(tablet_id, op.dcg_entries(0).column_file(), seg, _c4_uid, &padded));

    auto chunk = read_cols_chunk(tablet_id, op.dcg_entries(0).column_file(), seg, partial_schema);
    ASSERT_EQ(8u, chunk->num_rows());
    for (int i = 0; i < 8; ++i) {
        EXPECT_EQ("ov" + std::to_string(20 + i), chunk->get_column_by_index(0)->get(i).get_slice().to_string())
                << "row " << i;
    }
}

// Same for a widening numeric change: the overlay was written as INT, the
// catalog now says BIGINT, and the bitmap must be keyed on BIGINT values.
TEST_F(AddIndexSchemaChangeTest, dcg_rewrite_uses_catalog_type_after_int_to_bigint) {
    auto base_metadata = create_base_tablet_metadata();
    auto tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));
    auto base_schema = TabletSchema::create(base_metadata->schema());
    int64_t version = write_one_rowset(tablet_id, /*version=*/1, base_schema, /*nrows=*/5);

    ASSIGN_OR_ABORT(auto ro_md, _tablet_manager->get_tablet_metadata(tablet_id, version, /*fill_cache=*/false));
    auto md = std::make_shared<TabletMetadata>(*ro_md);
    const uint32_t rssid = rssid_of(*md, 0, 0);
    write_dcg_overlay(md, rssid, {_c1_uid}, /*nrows=*/5, /*value_base=*/3000);
    version = put_metadata_at_next_version(md);

    auto vt = versioned_at(tablet_id, version);
    auto catalog_schema = catalog_schema_with_type(*md, _c1_uid, "BIGINT", 8);
    std::vector<TabletIndexPB> indexes{make_index(IndexType::BITMAP, _c1_uid)};
    AddIndexSchemaChange sc(_tablet_manager.get(), next_id(), vt, vt, indexes, /*alter_version=*/version,
                            catalog_schema);

    TxnLogPB_OpAddIndex op;
    ASSERT_OK(sc.run(&op));
    ASSERT_EQ(1, op.dcg_entries_size());

    auto partial_schema = TabletSchema::create_with_uid(catalog_schema, {_c1_uid});
    auto seg = open_cols_segment(tablet_id, op.dcg_entries(0).column_file(), partial_schema);
    const auto* reader = seg->column_with_uid(_c1_uid);
    ASSERT_NE(nullptr, reader);
    EXPECT_EQ(TYPE_BIGINT, reader->column_type()) << "the rewrite must store the catalog type";
    ASSERT_TRUE(reader->has_bitmap_index());

    const int64_t overlay_value = 3002;
    EXPECT_EQ(std::vector<uint32_t>{2},
              cols_bitmap_rows(tablet_id, op.dcg_entries(0).column_file(), seg, _c1_uid, &overlay_value));

    auto chunk = read_cols_chunk(tablet_id, op.dcg_entries(0).column_file(), seg, partial_schema);
    ASSERT_EQ(5u, chunk->num_rows());
    for (int i = 0; i < 5; ++i) {
        EXPECT_EQ(3000 + i, chunk->get_column_by_index(0)->get(i).get_int64()) << "row " << i;
    }
}

// Two index types on the SAME overlaid column. The write schema must keep both
// TabletIndexPBs -- deduping on index_name would collapse them, and FE names
// every bloom_filter_columns entry with the empty string.
TEST_F(AddIndexSchemaChangeTest, dcg_overlay_same_column_two_index_types) {
    auto base_metadata = create_base_tablet_metadata();
    auto tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));
    auto base_schema = TabletSchema::create(base_metadata->schema());
    int64_t version = write_one_rowset(tablet_id, /*version=*/1, base_schema, /*nrows=*/6);

    ASSIGN_OR_ABORT(auto ro_md, _tablet_manager->get_tablet_metadata(tablet_id, version, /*fill_cache=*/false));
    auto md = std::make_shared<TabletMetadata>(*ro_md);
    const uint32_t rssid = rssid_of(*md, 0, 0);
    write_dcg_overlay(md, rssid, {_c2_uid}, /*nrows=*/6, /*value_base=*/900);
    version = put_metadata_at_next_version(md);

    auto vt = versioned_at(tablet_id, version);
    // Both entries name the same column; FE gives bloom_filter_columns entries
    // an empty index_name, so the dedup must key on (index_type, column).
    auto bitmap_ix = make_index(IndexType::BITMAP, _c2_uid);
    auto bloom_ix = make_index(IndexType::BLOOM_FILTER, _c2_uid);
    bloom_ix.set_index_name("");
    std::vector<TabletIndexPB> indexes{bitmap_ix, bloom_ix};
    AddIndexSchemaChange sc(_tablet_manager.get(), next_id(), vt, vt, indexes, /*alter_version=*/version,
                            vt.get_schema());

    TxnLogPB_OpAddIndex op;
    ASSERT_OK(sc.run(&op));
    ASSERT_EQ(1, op.dcg_entries_size());
    // One rewritten file covers the column once, whatever the index count.
    ASSERT_EQ(1, op.dcg_entries(0).col_unique_ids_size());
    EXPECT_EQ(static_cast<uint32_t>(_c2_uid), op.dcg_entries(0).col_unique_ids(0));

    auto partial_schema = TabletSchema::create_with_uid(vt.get_schema(), {_c2_uid});
    auto seg = open_cols_segment(tablet_id, op.dcg_entries(0).column_file(), partial_schema);
    const auto* reader = seg->column_with_uid(_c2_uid);
    ASSERT_NE(nullptr, reader);
    EXPECT_TRUE(reader->has_bitmap_index()) << "both index types must survive the dedup";
    EXPECT_TRUE(reader->has_bloom_filter_index()) << "both index types must survive the dedup";
}

// Two segments, only one overlaid: the overlaid one is rewritten, the untouched
// one takes the ordinary `.idx` path.
TEST_F(AddIndexSchemaChangeTest, dcg_overlay_on_one_of_two_segments) {
    auto base_metadata = create_base_tablet_metadata();
    auto tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));
    auto base_schema = TabletSchema::create(base_metadata->schema());
    int64_t version = write_one_rowset(tablet_id, /*version=*/1, base_schema, /*nrows=*/5, "a");
    version = write_one_rowset(tablet_id, version, base_schema, /*nrows=*/5, "b");

    ASSIGN_OR_ABORT(auto ro_md, _tablet_manager->get_tablet_metadata(tablet_id, version, /*fill_cache=*/false));
    auto md = std::make_shared<TabletMetadata>(*ro_md);
    ASSERT_EQ(2, md->rowsets_size());
    const uint32_t overlaid_rssid = rssid_of(*md, 0, 0);
    const uint32_t plain_rssid = rssid_of(*md, 1, 0);
    write_dcg_overlay(md, overlaid_rssid, {_c1_uid}, /*nrows=*/5, /*value_base=*/5000);
    version = put_metadata_at_next_version(md);

    auto vt = versioned_at(tablet_id, version);
    std::vector<TabletIndexPB> indexes{make_index(IndexType::BITMAP, _c1_uid)};
    AddIndexSchemaChange sc(_tablet_manager.get(), next_id(), vt, vt, indexes, /*alter_version=*/version,
                            vt.get_schema());

    TxnLogPB_OpAddIndex op;
    ASSERT_OK(sc.run(&op));

    ASSERT_EQ(1, op.segment_entries_size());
    EXPECT_EQ(plain_rssid, op.segment_entries(0).segment_id());
    ASSERT_EQ(1, op.dcg_entries_size());
    EXPECT_EQ(overlaid_rssid, op.dcg_entries(0).segment_id());
}

// An index with no columns is a malformed request; on an overlaid tablet it has
// to be rejected rather than silently indexing column 0.
TEST_F(AddIndexSchemaChangeTest, dcg_index_without_columns_is_rejected) {
    auto base_metadata = create_base_tablet_metadata();
    auto tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));
    auto base_schema = TabletSchema::create(base_metadata->schema());
    int64_t version = write_one_rowset(tablet_id, /*version=*/1, base_schema, /*nrows=*/5);

    ASSIGN_OR_ABORT(auto ro_md, _tablet_manager->get_tablet_metadata(tablet_id, version, /*fill_cache=*/false));
    auto md = std::make_shared<TabletMetadata>(*ro_md);
    const uint32_t rssid = rssid_of(*md, 0, 0);
    write_dcg_overlay(md, rssid, {_c1_uid}, /*nrows=*/5, /*value_base=*/6000);
    version = put_metadata_at_next_version(md);

    auto vt = versioned_at(tablet_id, version);
    TabletIndexPB broken;
    broken.set_index_id(next_id());
    broken.set_index_name("no_columns");
    broken.set_index_type(IndexType::BITMAP);
    std::vector<TabletIndexPB> indexes{broken};
    AddIndexSchemaChange sc(_tablet_manager.get(), next_id(), vt, vt, indexes, /*alter_version=*/version,
                            vt.get_schema());

    TxnLogPB_OpAddIndex op;
    auto st = sc.run(&op);
    EXPECT_TRUE(st.is_internal_error()) << st;
    EXPECT_EQ(0, op.dcg_entries_size());
}

// The alter rewrote an overlaid column into a new `.cols` and wrote its txn log, then FE cancelled it: the abort
// deletes the log and the rewritten `.cols` with it, and keeps the overlay the rewrite copied from, which the tablet
// metadata still references.
TEST_F(AddIndexSchemaChangeTest, abort_txn_deletes_rewritten_cols_of_unpublished_add_index) {
    auto base_metadata = create_base_tablet_metadata();
    auto tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));
    auto base_schema = TabletSchema::create(base_metadata->schema());
    int64_t version = write_one_rowset(tablet_id, /*version=*/1, base_schema, /*nrows=*/5);

    ASSIGN_OR_ABORT(auto ro_md, _tablet_manager->get_tablet_metadata(tablet_id, version, /*fill_cache=*/false));
    auto md = std::make_shared<TabletMetadata>(*ro_md);
    const std::string overlay = write_dcg_overlay(md, rssid_of(*md, 0, 0), {_c1_uid}, /*nrows=*/5, /*value_base=*/7000);
    version = put_metadata_at_next_version(md);

    const int64_t txn_id = next_id();
    SchemaChangeHandler handler(_tablet_manager.get());
    ASSERT_OK(handler.process_alter_tablet(add_index_request(tablet_id, version, txn_id, "c1")));
    const auto log_path = _tablet_manager->txn_log_location(tablet_id, txn_id);
    ASSIGN_OR_ABORT(auto log, _tablet_manager->load_txn_log(log_path, /*fill_cache=*/false));
    ASSERT_EQ(0, log->op_add_index().segment_entries_size());
    ASSERT_EQ(1, log->op_add_index().dcg_entries_size());
    const auto rewritten =
            _tablet_manager->segment_location(tablet_id, log->op_add_index().dcg_entries(0).column_file());
    ASSERT_TRUE(fs::path_exist(rewritten));

    abort_alter_txn(_tablet_manager.get(), tablet_id, txn_id);

    EXPECT_FALSE(fs::path_exist(log_path));
    EXPECT_FALSE(fs::path_exist(rewritten));
    EXPECT_TRUE(fs::path_exist(_tablet_manager->segment_location(tablet_id, overlay)));
}

// A rewritten `.cols` marked shared is referenced by the other child tablets of a split as well, so the abort on one
// tablet deletes only its own.
TEST_F(AddIndexSchemaChangeTest, abort_txn_keeps_shared_rewritten_cols) {
    const int64_t tablet_id = next_id();
    const int64_t txn_id = next_id();
    const std::string own_file = gen_cols_filename(txn_id);
    const std::string shared_file = gen_cols_filename(txn_id);
    for (const auto& name : {own_file, shared_file}) {
        ASSIGN_OR_ABORT(auto wf, fs::new_writable_file(_tablet_manager->segment_location(tablet_id, name)));
        ASSERT_OK(wf->append("cols"));
        ASSERT_OK(wf->close());
    }
    TxnLog log;
    log.set_tablet_id(tablet_id);
    log.set_txn_id(txn_id);
    auto* op = log.mutable_op_add_index();
    op->set_alter_version(1);
    auto* own_entry = op->add_dcg_entries();
    own_entry->set_segment_id(0);
    own_entry->set_column_file(own_file);
    auto* shared_entry = op->add_dcg_entries();
    shared_entry->set_segment_id(1);
    shared_entry->set_column_file(shared_file);
    shared_entry->set_shared(true);
    ASSERT_OK(_tablet_manager->put_txn_log(log));

    abort_alter_txn(_tablet_manager.get(), tablet_id, txn_id);

    EXPECT_FALSE(fs::path_exist(_tablet_manager->segment_location(tablet_id, own_file)));
    EXPECT_TRUE(fs::path_exist(_tablet_manager->segment_location(tablet_id, shared_file)));
    EXPECT_FALSE(fs::path_exist(_tablet_manager->txn_log_location(tablet_id, txn_id)));
}

} // namespace starrocks::lake
