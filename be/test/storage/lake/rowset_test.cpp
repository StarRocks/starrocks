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

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <future>
#include <new>
#include <numeric>
#include <optional>
#include <thread>
#include <unordered_set>

#include "base/testutil/assert.h"
#include "base/testutil/id_generator.h"
#include "base/testutil/sync_point.h"
#include "base/utility/defer_op.h"
#include "column/binary_column.h"
#include "column/chunk.h"
#include "column/chunk_factory.h"
#include "column/datum_tuple.h"
#include "column/fixed_length_column.h"
#include "column/schema.h"
#include "column/vectorized_fwd.h"
#include "common/config_compaction_fwd.h"
#include "common/config_ingest_fwd.h"
#include "common/config_lake_fwd.h"
#include "common/config_rowset_fwd.h"
#include "common/constexpr.h"
#include "common/logging.h"
#include "fs/fs.h"
#include "fs/fs_factory.h"
#include "runtime/runtime_state.h"
#include "storage/chunk_helper.h"
#include "storage/compaction_utils.h"
#include "storage/lake/filenames.h"
#include "storage/lake/horizontal_compaction_task.h"
#include "storage/lake/lake_delvec_loader.h"
#include "storage/lake/metacache.h"
#include "storage/lake/segment_pk_iterator.h"
#include "storage/lake/tablet_manager.h"
#include "storage/lake/tablet_writer.h"
#include "storage/lake/transactions.h"
#include "storage/lake/versioned_tablet.h"
#include "storage/lake/vertical_compaction_task.h"
#include "storage/rowset/column_reader.h"
#include "storage/rowset/options.h"
#include "storage/rowset/rowset_options.h"
#include "storage/rowset/segment_options.h"
#include "storage/sort_key_bounds.h"
#include "storage/storage_metrics.h"
#include "storage/tablet_schema.h"
#include "storage/tablet_schema_map.h"
#include "storage_primitive/column_predicate_factory.h"
#include "storage_primitive/disjunctive_predicates.h"
#include "storage_primitive/predicate_tree/predicate_tree.hpp"
#include "storage_primitive/primary_key_encoding_types.h"
#include "test_util.h"
#include "types/type_descriptor.h"

namespace starrocks::lake {

using namespace starrocks;

class LakeRowsetTest : public TestBase {
public:
    LakeRowsetTest() : TestBase(kTestDirectory) {
        _tablet_metadata = generate_simple_tablet_metadata(DUP_KEYS);
        _tablet_schema = TabletSchema::create(_tablet_metadata->schema());
        _schema = std::make_shared<Schema>(ChunkHelper::convert_schema(_tablet_schema));
    }

    void SetUp() override {
        clear_and_init_test_dir();
        CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    }

    void TearDown() override { remove_test_dir_ignore_error(); }

    void create_rowsets_for_testing() {
        std::vector<int> k0{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22};
        std::vector<int> v0{2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 22, 24, 26, 28, 30, 32, 34, 36, 38, 40, 41, 44};

        std::vector<int> k1{30, 31, 32, 33, 34, 35, 36, 37, 38, 39, 40, 41};
        std::vector<int> v1{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11};

        auto c0 = Int32Column::create();
        auto c1 = Int32Column::create();
        auto c2 = Int32Column::create();
        auto c3 = Int32Column::create();
        c0->append_numbers(k0.data(), k0.size() * sizeof(int));
        c1->append_numbers(v0.data(), v0.size() * sizeof(int));
        c2->append_numbers(k1.data(), k1.size() * sizeof(int));
        c3->append_numbers(v1.data(), v1.size() * sizeof(int));

        Chunk chunk0({std::move(c0), std::move(c1)}, _schema);
        Chunk chunk1({std::move(c2), std::move(c3)}, _schema);

        ASSIGN_OR_ABORT(auto tablet, _tablet_mgr->get_tablet(_tablet_metadata->id()));

        {
            int64_t txn_id = next_id();
            // write rowset 1 with 2 segments
            ASSIGN_OR_ABORT(auto writer, tablet.new_writer(kHorizontal, txn_id));
            ASSERT_OK(writer->open());

            // write rowset data
            // segment #1
            ASSERT_OK(writer->write(chunk0));
            ASSERT_OK(writer->write(chunk1));
            ASSERT_OK(writer->finish());

            // segment #2
            ASSERT_OK(writer->write(chunk0));
            ASSERT_OK(writer->write(chunk1));
            ASSERT_OK(writer->finish());

            // segment #3
            ASSERT_OK(writer->write(chunk0));
            ASSERT_OK(writer->write(chunk1));
            ASSERT_OK(writer->finish());

            const auto& files = writer->segments();
            ASSERT_EQ(3, files.size());

            // add rowset metadata
            auto* rowset = _tablet_metadata->add_rowsets();
            rowset->set_overlapped(true);
            rowset->set_id(1);
            rowset->set_next_compaction_offset(1);
            for (const auto& file : writer->segments()) {
                rowset->add_segment_metas()->set_filename(file.path);
            }

            writer->close();
        }

        // write tablet metadata
        _tablet_metadata->set_version(2);
        CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    }

    // Writes one rowset into _tablet_metadata whose i-th segment holds per_segment_keys[i] (ascending),
    // one chunk -> one segment, with segment_metas(i).shared() set from shared_flags[i]. Models a
    // tablet-split child whose segments have DISTINCT key ranges and therefore genuinely non-uniform
    // shared flags (segments with identical ranges would all get the same flag).
    void add_rowset_with_segment_keys(const std::vector<std::vector<int>>& per_segment_keys,
                                      const std::vector<bool>& shared_flags) {
        ASSIGN_OR_ABORT(auto tablet, _tablet_mgr->get_tablet(_tablet_metadata->id()));
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto writer, tablet.new_writer(kHorizontal, txn_id));
        ASSERT_OK(writer->open());
        for (const auto& keys : per_segment_keys) {
            auto c0 = Int32Column::create();
            auto c1 = Int32Column::create();
            for (int key : keys) {
                c0->append(key);
                c1->append(key * 2);
            }
            Chunk chunk({c0, c1}, _schema);
            ASSERT_OK(writer->write(chunk));
            ASSERT_OK(writer->finish()); // flush one segment per chunk
        }
        ASSERT_EQ(per_segment_keys.size(), writer->segments().size());

        auto* rowset = _tablet_metadata->add_rowsets();
        rowset->set_overlapped(true);
        rowset->set_id(next_id());
        size_t i = 0;
        for (const auto& file : writer->segments()) {
            auto* segment_meta = rowset->add_segment_metas();
            segment_meta->set_filename(file.path);
            segment_meta->set_shared(shared_flags[i++]);
        }
        writer->close();

        _tablet_metadata->set_version(_tablet_metadata->version() + 1);
        CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    }

protected:
    constexpr static const char* const kTestDirectory = "test_lake_rowset";

    std::shared_ptr<TabletMetadata> _tablet_metadata;
    std::shared_ptr<TabletSchema> _tablet_schema;
    std::shared_ptr<Schema> _schema;
};

// Rowset::data_size_after_deletion must never return a negative value. Before the fix,
// a reshard child could inherit an inflated num_dels (the parent's full delvec
// cardinality) while its num_rows was only its proportional share, so num_rows-num_dels
// went negative and compaction tasks consumed a nonsense (int64 cast) data-size.
TEST_F(LakeRowsetTest, test_data_size_after_deletion_clamps_negative_live_rows) {
    auto metadata = std::make_shared<TabletMetadata>();
    metadata->set_id(next_id());
    auto* schema = metadata->mutable_schema();
    schema->set_id(next_id()); // TabletSchemaMap::emplace DCHECKs id != invalid_id()
    schema->set_keys_type(DUP_KEYS);
    auto* r = metadata->add_rowsets();
    r->set_id(1);
    r->set_num_rows(3);
    r->set_data_size(300);
    r->set_num_dels(10); // pathological: deletes > rows (post-split pre-fix pattern)

    Rowset rs(_tablet_mgr.get(), metadata, 0, /*compaction_segment_limit=*/0);
    EXPECT_EQ(0, rs.data_size_after_deletion());
}

// Sanity-check: when num_dels <= num_rows the formula keeps its original arithmetic.
TEST_F(LakeRowsetTest, test_data_size_after_deletion_scales_by_live_fraction) {
    auto metadata = std::make_shared<TabletMetadata>();
    metadata->set_id(next_id());
    auto* schema = metadata->mutable_schema();
    schema->set_id(next_id()); // TabletSchemaMap::emplace DCHECKs id != invalid_id()
    schema->set_keys_type(DUP_KEYS);
    auto* r = metadata->add_rowsets();
    r->set_id(1);
    r->set_num_rows(10);
    r->set_data_size(1000);
    r->set_num_dels(4);

    Rowset rs(_tablet_mgr.get(), metadata, 0, /*compaction_segment_limit=*/0);
    EXPECT_EQ(600, rs.data_size_after_deletion());
}

// A segment written by the tablet writer records its sort key bounds in the encoded form only.
TEST_F(LakeRowsetTest, WriterStoresEncodedSortKeyBounds) {
    ASSIGN_OR_ABORT(auto tablet, _tablet_mgr->get_tablet(_tablet_metadata->id()));
    ASSIGN_OR_ABORT(auto writer, tablet.new_writer(kHorizontal, next_id()));
    ASSERT_OK(writer->open());
    auto c0 = Int32Column::create();
    auto c1 = Int32Column::create();
    for (int key : {3, 7, 11, 42}) {
        c0->append(key);
        c1->append(key * 2);
    }
    Chunk chunk({c0, c1}, _schema);
    ASSERT_OK(writer->write(chunk));
    ASSERT_OK(writer->finish());
    ASSERT_EQ(1, writer->segments().size());

    SegmentMetadataPB meta;
    writer->segments()[0].to_proto(0, &meta);
    writer->close();

    EXPECT_FALSE(meta.has_deprecated_sort_key_min());
    EXPECT_FALSE(meta.has_deprecated_sort_key_max());
    EXPECT_TRUE(meta.has_sort_key_min_encoded());
    EXPECT_TRUE(meta.has_sort_key_max_encoded());
    EXPECT_TRUE(has_segment_sort_key_bounds(meta));

    VariantTuple min, max;
    ASSERT_OK(decode_segment_sort_key_bounds(meta, &min, &max));
    ASSERT_EQ(1, min.size());
    ASSERT_EQ(1, max.size());
    EXPECT_EQ(3, min[0].value().get_int32());
    EXPECT_EQ(42, max[0].value().get_int32());
}

TEST_F(LakeRowsetTest, test_load_segments) {
    create_rowsets_for_testing();

    ASSIGN_OR_ABORT(auto tablet, _tablet_mgr->get_tablet(_tablet_metadata->id()));
    auto* cache = _tablet_mgr->metacache();

    ASSIGN_OR_ABORT(auto rowsets, tablet.get_rowsets(2));
    ASSERT_EQ(1, rowsets.size());
    auto& rowset = rowsets[0];

    // fill cache: false
    ASSIGN_OR_ABORT(auto segments1, rowset->segments(false));
    ASSERT_EQ(3, segments1.size());
    for (const auto& seg : segments1) {
        auto segment = cache->lookup_segment(MetacacheKey::TEST_from_string(seg->file_name()));
        ASSERT_TRUE(segment == nullptr);
    }

    // fill data cache: false, fill metadata cache: true
    LakeIOOptions lake_io_opts{.fill_data_cache = false, .fill_metadata_cache = true};
    ASSIGN_OR_ABORT(auto segments2, rowset->segments(lake_io_opts));
    ASSERT_EQ(3, segments2.size());
    for (const auto& seg : segments2) {
        auto segment = cache->lookup_segment(MetacacheKey::TEST_from_string(seg->file_name()));
        ASSERT_TRUE(segment != nullptr);
    }
}

// LakeIOOptions::hold_segments memoizes the loaded Segment objects on the Rowset, so every later
// pass of the same compaction task reuses those instances instead of reloading them; and because
// the held set replaces the shared metadata cache as the reuse mechanism, nothing is pushed into
// that cache. get_segments() (the flat-json compaction path) must reuse the held set too, or the
// task keeps a second full copy of every input segment and caches it after all.
TEST_F(LakeRowsetTest, test_hold_segments_reuses_and_skips_metacache) {
    create_rowsets_for_testing();

    auto* cache = _tablet_mgr->metacache();
    cache->prune();

    auto rowset =
            std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0, 0 /* compaction_segment_limit */);
    ASSERT_EQ(3, rowset->num_segments());
    ASSERT_TRUE(rowset->can_hold_segments());

    LakeIOOptions lake_io_opts{.fill_data_cache = false, .fill_metadata_cache = false, .hold_segments = true};
    ASSIGN_OR_ABORT(auto first, rowset->segments(lake_io_opts));
    ASSERT_EQ(3, first.size());
    for (const auto& seg : first) {
        EXPECT_TRUE(cache->lookup_segment(MetacacheKey::TEST_from_string(seg->file_name())) == nullptr);
    }

    // Second call: the very same Segment instances, no reload.
    ASSIGN_OR_ABORT(auto second, rowset->segments(lake_io_opts));
    ASSERT_EQ(first.size(), second.size());
    for (size_t i = 0; i < first.size(); i++) {
        EXPECT_EQ(first[i].get(), second[i].get());
    }

    // get_segments() must hand back the held set rather than loading (and caching) a second copy.
    auto via_get_segments = rowset->get_segments();
    ASSERT_EQ(first.size(), via_get_segments.size());
    for (size_t i = 0; i < first.size(); i++) {
        EXPECT_EQ(first[i].get(), via_get_segments[i].get());
    }
    for (const auto& seg : first) {
        EXPECT_TRUE(cache->lookup_segment(MetacacheKey::TEST_from_string(seg->file_name())) == nullptr);
    }
}

// A segment-range rowset (large-rowset split subtask of parallel compaction) cannot use the
// prepared-segments path, because that path derives each segment's metadata position from its index
// in the vector and this rowset's vector starts at _segment_range_start. Holding for it would pin a
// set the read path never consults -- and, since the compaction tasks turn the metadata cache off
// whenever they ask for holding, would leave every column-group pass reloading every segment from
// remote storage. hold_segments must therefore degrade to the pre-hold behavior here: no held set,
// metadata cache filled.
TEST_F(LakeRowsetTest, test_hold_segments_falls_back_for_segment_range_rowset) {
    create_rowsets_for_testing();

    auto* cache = _tablet_mgr->metacache();
    cache->prune();

    auto rowset = std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0, 1 /* segment_start */,
                                                 3 /* segment_end */);
    ASSERT_EQ(2, rowset->num_segments());
    ASSERT_FALSE(rowset->can_hold_segments());

    LakeIOOptions lake_io_opts{.fill_data_cache = false, .fill_metadata_cache = false, .hold_segments = true};
    ASSIGN_OR_ABORT(auto first, rowset->segments(lake_io_opts));
    ASSERT_EQ(2, first.size());
    // The fallback keeps filling the shared metadata cache, which is what the read pass relies on.
    for (const auto& seg : first) {
        EXPECT_TRUE(cache->lookup_segment(MetacacheKey::TEST_from_string(seg->file_name())) != nullptr);
    }
    // And the reuse still works, through the cache rather than through a held set.
    ASSIGN_OR_ABORT(auto second, rowset->segments(lake_io_opts));
    ASSERT_EQ(first.size(), second.size());
    for (size_t i = 0; i < first.size(); i++) {
        EXPECT_EQ(first[i].get(), second[i].get());
    }
}

// The pinned-bytes gauge is the only way an operator sees this memory class: it is not in the
// metadata cache, so the cache's own usage metric never reports it. What matters is that it balances
// -- the exact amount reported when a set is held is taken back whether the task releases the set
// (fallback) or simply ends (Rowset destroyed) -- otherwise the gauge drifts and becomes useless.
TEST_F(LakeRowsetTest, test_held_segment_bytes_metric_balances) {
    create_rowsets_for_testing();

    auto* gauge = &StorageMetrics::instance()->lake_compaction_held_segment_bytes;
    const int64_t before = gauge->value();
    LakeIOOptions lake_io_opts{.fill_data_cache = false, .fill_metadata_cache = false, .hold_segments = true};

    // Released explicitly, the way a task that stops holding does.
    {
        auto rowset = std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0,
                                                     0 /* compaction_segment_limit */);
        ASSIGN_OR_ABORT(auto held, rowset->segments(lake_io_opts));
        int64_t expected = 0;
        for (const auto& seg : held) {
            expected += static_cast<int64_t>(seg->mem_usage());
        }
        EXPECT_EQ(before + expected, gauge->value());
        rowset->release_held_segments();
        EXPECT_EQ(before, gauge->value());
        // Releasing twice must not take the amount back twice.
        rowset->release_held_segments();
        EXPECT_EQ(before, gauge->value());
    }
    EXPECT_EQ(before, gauge->value());

    // Never released, just destroyed with the task: the destructor must still give it back.
    {
        auto rowset = std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0,
                                                     0 /* compaction_segment_limit */);
        ASSIGN_OR_ABORT(auto held, rowset->segments(lake_io_opts));
        EXPECT_GT(gauge->value(), before);
    }
    EXPECT_EQ(before, gauge->value());
}

// Loading key and multi-page ordinal indexes changes the Segment's resident footprint after it was
// first held. Refresh both the sizing charge and the gauge, including when only the JSON memo owns
// the set after fallback, and settle the refreshed amount on release or destruction.
TEST_F(LakeRowsetTest, test_held_segment_bytes_tracks_loaded_column_indexes) {
    const int32_t saved_page_size = config::data_page_size;
    config::data_page_size = 64;
    DeferOp restore([&]() { config::data_page_size = saved_page_size; });

    std::vector<int> keys(2000);
    for (size_t i = 0; i < keys.size(); ++i) {
        keys[i] = static_cast<int>(i);
    }
    add_rowset_with_segment_keys({keys}, {false});
    _tablet_mgr->metacache()->prune();

    auto* gauge = &StorageMetrics::instance()->lake_compaction_held_segment_bytes;
    const int64_t before = gauge->value();
    const LakeIOOptions lake_io_opts{.fill_data_cache = false, .fill_metadata_cache = false, .hold_segments = true};
    for (bool keep_json_memo : {false, true}) {
        {
            auto rowset =
                    std::make_shared<Rowset>(_tablet_mgr.get(), _tablet_metadata, 0, 0 /* compaction_segment_limit */);
            ASSIGN_OR_ABORT(auto held, rowset->segments(lake_io_opts));
            ASSERT_EQ(1, held.size());
            const int64_t before_key_bytes = rowset->held_segments_bytes();
            ASSERT_GT(before_key_bytes, 0);
            EXPECT_EQ(before + before_key_bytes, gauge->value());

            if (keep_json_memo) {
                ASSIGN_OR_ABORT(auto memo, rowset->get_segments_checked());
                ASSERT_EQ(held[0], memo[0]);
                rowset->release_held_segments();
                EXPECT_EQ(before_key_bytes, rowset->held_segments_bytes());
            }

            ASSERT_OK(held[0]->load_index(lake_io_opts));
            const int64_t initial_bytes = static_cast<int64_t>(held[0]->mem_usage());
            ASSERT_GT(initial_bytes, before_key_bytes);
            EXPECT_EQ(initial_bytes, rowset->held_segments_bytes());
            EXPECT_EQ(before + initial_bytes, gauge->value());

            auto* reader = const_cast<ColumnReader*>(held[0]->column_with_uid(_tablet_schema->column(0).unique_id()));
            ASSERT_NE(nullptr, reader);
            ASSERT_EQ(0, reader->num_data_pages());
            ASSIGN_OR_ABORT(auto fs, FileSystemFactory::CreateSharedFromString(held[0]->file_name()));
            ASSIGN_OR_ABORT(auto read_file, fs->new_random_access_file(held[0]->file_info()));
            OlapReaderStatistics stats;
            IndexReadOptions index_opts;
            index_opts.read_file = read_file->stream().get();
            index_opts.stats = &stats;
            index_opts.use_page_cache = false;
            ASSERT_OK(reader->load_ordinal_index(index_opts));
            ASSERT_GT(reader->num_data_pages(), 1);

            const int64_t current_bytes = static_cast<int64_t>(held[0]->mem_usage());
            ASSERT_GT(current_bytes, initial_bytes);
            EXPECT_EQ(current_bytes, rowset->held_segments_bytes());
            EXPECT_EQ(before + current_bytes, gauge->value());

            rowset->release_held_segments();
            EXPECT_EQ(keep_json_memo ? current_bytes : 0, rowset->held_segments_bytes());
            EXPECT_EQ(before + (keep_json_memo ? current_bytes : 0), gauge->value());
        }
        EXPECT_EQ(before, gauge->value());
    }
}

// A range sibling may choose fallback while the elected loader is outside the Rowset mutex doing
// IO. The caller still needs the loaded segments, but publication must not make them task-held again.
TEST_F(LakeRowsetTest, test_hold_segments_does_not_publish_after_fallback_during_load) {
    create_rowsets_for_testing();
    _tablet_mgr->metacache()->prune();
    auto rowset = std::make_shared<Rowset>(_tablet_mgr.get(), _tablet_metadata, 0, 0 /* compaction_segment_limit */);
    auto* gauge = &StorageMetrics::instance()->lake_compaction_held_segment_bytes;
    const int64_t before = gauge->value();

    std::promise<void> load_entered;
    std::promise<void> resume_load;
    auto load_entered_future = load_entered.get_future();
    auto resume_load_future = resume_load.get_future();
    SyncPoint::GetInstance()->SetCallBack("Rowset::segments::load_for_hold", [&](void*) {
        load_entered.set_value();
        resume_load_future.wait();
    });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp clear_sync_point([]() {
        SyncPoint::GetInstance()->ClearCallBack("Rowset::segments::load_for_hold");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    const LakeIOOptions lake_io_opts{.fill_data_cache = false, .fill_metadata_cache = false, .hold_segments = true};
    auto loader = std::async(std::launch::async, [&]() { return rowset->segments(lake_io_opts); });
    load_entered_future.wait();
    rowset->release_held_segments();
    resume_load.set_value();
    auto result = loader.get();

    ASSERT_OK(result.status());
    ASSERT_EQ(3, result->size());
    for (size_t i = 0; i < result->size(); ++i) {
        ASSERT_NE(nullptr, (*result)[i]);
        EXPECT_EQ(i, (*result)[i]->id());
    }
    EXPECT_TRUE(rowset->hold_disabled());
    EXPECT_TRUE(rowset->_held_segments.empty());
    EXPECT_EQ(0, rowset->held_segments_bytes());
    EXPECT_EQ(before, gauge->value());
}

// The eligibility check and election must observe fallback under the same mutex. In the memo case,
// republishing also used to add a second gauge charge while overwriting the first recorded amount,
// leaving a permanent residual after destruction.
TEST_F(LakeRowsetTest, test_hold_segments_does_not_repin_after_fallback_before_election) {
    create_rowsets_for_testing();
    auto* gauge = &StorageMetrics::instance()->lake_compaction_held_segment_bytes;
    const int64_t before = gauge->value();
    const LakeIOOptions lake_io_opts{.fill_data_cache = false, .fill_metadata_cache = false, .hold_segments = true};

    for (bool keep_json_memo : {false, true}) {
        _tablet_mgr->metacache()->prune();
        {
            auto rowset =
                    std::make_shared<Rowset>(_tablet_mgr.get(), _tablet_metadata, 0, 0 /* compaction_segment_limit */);
            ASSIGN_OR_ABORT(auto initial, rowset->segments(lake_io_opts));
            const int64_t held_bytes = rowset->held_segments_bytes();
            ASSERT_GT(held_bytes, 0);
            if (keep_json_memo) {
                ASSIGN_OR_ABORT(auto memo, rowset->get_segments_checked());
                ASSERT_EQ(initial, memo);
            }

            std::promise<void> before_election;
            std::promise<void> resume_election;
            auto before_election_future = before_election.get_future();
            auto resume_election_future = resume_election.get_future();
            SyncPoint::GetInstance()->SetCallBack("Rowset::segments::before_hold_election", [&](void*) {
                before_election.set_value();
                resume_election_future.wait();
            });
            SyncPoint::GetInstance()->EnableProcessing();
            DeferOp clear_sync_point([]() {
                SyncPoint::GetInstance()->ClearCallBack("Rowset::segments::before_hold_election");
                SyncPoint::GetInstance()->DisableProcessing();
            });

            auto sibling = std::async(std::launch::async, [&]() { return rowset->segments(lake_io_opts); });
            before_election_future.wait();
            rowset->release_held_segments();
            resume_election.set_value();
            auto result = sibling.get();

            ASSERT_OK(result.status());
            EXPECT_EQ(initial.size(), result->size());
            EXPECT_TRUE(rowset->hold_disabled());
            EXPECT_TRUE(rowset->_held_segments.empty());
            EXPECT_EQ(keep_json_memo ? held_bytes : 0, rowset->held_segments_bytes());
            EXPECT_EQ(before + (keep_json_memo ? held_bytes : 0), gauge->value());
        }
        EXPECT_EQ(before, gauge->value());
    }
}

// The single-flight election must survive an exception unwinding out of the load: the allocator
// hook returns nullptr on a mem-tracker overrun, so operator new throws std::bad_alloc, and nothing
// on the compaction path catches it. A hand-written flag clear would be skipped by the unwind,
// leaving the election claimed with nobody to notify and every sibling subtask blocked forever.
// Here the throw is injected at the load sync point; without the guard the second call below would
// hang instead of loading.
TEST_F(LakeRowsetTest, test_hold_segments_election_released_on_exception) {
    create_rowsets_for_testing();
    _tablet_mgr->metacache()->prune();

    auto rowset =
            std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0, 0 /* compaction_segment_limit */);

    bool should_throw = true;
    SyncPoint::GetInstance()->EnableProcessing();
    SyncPoint::GetInstance()->SetCallBack("Rowset::segments::load_for_hold", [&](void*) {
        if (should_throw) {
            throw std::bad_alloc();
        }
    });
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("Rowset::segments::load_for_hold");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    LakeIOOptions lake_io_opts{.fill_data_cache = false, .fill_metadata_cache = false, .hold_segments = true};
    EXPECT_THROW((void)rowset->segments(lake_io_opts), std::bad_alloc);
    // The election was given back, so the next caller can take it rather than waiting on a flag no
    // one will ever clear.
    EXPECT_FALSE(rowset->_held_segments_loading);

    should_throw = false;
    ASSIGN_OR_ABORT(auto segments, rowset->segments(lake_io_opts));
    EXPECT_EQ(3, segments.size());
}

// Range-split parallel compaction shares one Rowset across concurrent subtasks; the held-segment
// load must be single-flight, or every subtask that misses loads and parses the complete input set
// (full remote IO plus a private copy each, with cache filling off). Elect-one semantics: N
// concurrent callers produce exactly one load, and everyone gets the same held instances. The
// elected load is held in flight long enough for every other thread to arrive, so the pre-fix
// behavior (each thread loading its own copy) would be caught as loads > 1.
TEST_F(LakeRowsetTest, test_hold_segments_single_flight) {
    create_rowsets_for_testing();
    _tablet_mgr->metacache()->prune();

    auto rowset =
            std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0, 0 /* compaction_segment_limit */);

    std::atomic<int> loads{0};
    SyncPoint::GetInstance()->EnableProcessing();
    SyncPoint::GetInstance()->SetCallBack("Rowset::segments::load_for_hold", [&](void*) {
        loads++;
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    });
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("Rowset::segments::load_for_hold");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    LakeIOOptions lake_io_opts{.fill_data_cache = false, .fill_metadata_cache = false, .hold_segments = true};
    constexpr int kThreads = 4;
    std::vector<std::vector<SegmentPtr>> results(kThreads);
    std::vector<std::thread> threads;
    threads.reserve(kThreads);
    for (int t = 0; t < kThreads; t++) {
        threads.emplace_back([&, t]() {
            auto res = rowset->segments(lake_io_opts);
            EXPECT_TRUE(res.ok());
            if (res.ok()) {
                results[t] = std::move(res).value();
            }
        });
    }
    for (auto& th : threads) {
        th.join();
    }

    EXPECT_EQ(1, loads.load());
    for (int t = 0; t < kThreads; t++) {
        ASSERT_EQ(3, results[t].size());
        for (size_t i = 0; i < results[t].size(); i++) {
            EXPECT_EQ(results[0][i].get(), results[t][i].get());
        }
    }
}

// experimental_lake_ignore_lost_segment: when a segment file is physically missing, load_segments
// must (a) fail hard when the flag is off, and (b) when the flag is on, skip the lost segment while
// keeping the result positionally aligned -- a null placeholder in the lost slot, size unchanged --
// so the PK-index callers' `size == num_segments` checks and rssid derivation keep working instead
// of hitting the CHECK/RETURN_ERROR_IF_FALSE that used to crash/fail the rebuild.
TEST_F(LakeRowsetTest, test_load_segments_ignore_lost_segment) {
    create_rowsets_for_testing();

    // Physically remove the middle segment file to simulate a lost segment.
    auto lost_seg_name = _tablet_metadata->rowsets(0).segment_metas(1).filename();
    auto lost_seg_path = _tablet_mgr->segment_location(_tablet_metadata->id(), lost_seg_name);
    // Drop any cached copy so the loader actually re-reads from the (now missing) file.
    _tablet_mgr->metacache()->prune();
    ASSERT_OK(FileSystem::Default()->delete_file(lost_seg_path));

    auto rowset =
            std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0, 0 /* compaction_segment_limit */);
    ASSERT_EQ(rowset->num_segments(), 3);

    // Flag off: a missing segment is a hard error.
    {
        config::experimental_lake_ignore_lost_segment = false;
        std::vector<SegmentPtr> segments;
        auto st = rowset->load_segments(&segments, false);
        ASSERT_FALSE(st.ok());
    }

    // Flag on: the lost segment is skipped, but its slot is preserved as a null placeholder so the
    // vector stays aligned with the segment metadata.
    {
        config::experimental_lake_ignore_lost_segment = true;
        DeferOp reset([] { config::experimental_lake_ignore_lost_segment = false; });

        std::vector<SegmentPtr> segments;
        ASSERT_OK(rowset->load_segments(&segments, false));
        ASSERT_EQ(segments.size(), static_cast<size_t>(rowset->num_segments()));
        EXPECT_NE(segments[0], nullptr);
        EXPECT_EQ(segments[1], nullptr);
        EXPECT_NE(segments[2], nullptr);

        // The delvec iterator builder (the PK rebuild path) must not crash on the null slot and must
        // keep the same positional alignment: the lost segment yields a null iterator in its own slot.
        OlapReaderStatistics stats;
        auto input_schema = ChunkHelper::convert_schema(_tablet_schema, std::vector<ColumnId>{0});
        ASSIGN_OR_ABORT(auto seg_iters,
                        rowset->get_each_segment_iterator_with_delvec(input_schema, 1, nullptr, &stats));
        ASSERT_EQ(seg_iters.size(), static_cast<size_t>(rowset->num_segments()));
        EXPECT_NE(seg_iters[0], nullptr);
        EXPECT_EQ(seg_iters[1], nullptr);
        EXPECT_NE(seg_iters[2], nullptr);

        // The non-delvec builder must keep the same alignment: the lost segment is a null placeholder.
        ASSIGN_OR_ABORT(auto plain_iters, rowset->get_each_segment_iterator(input_schema, false, &stats));
        ASSERT_EQ(plain_iters.size(), static_cast<size_t>(rowset->num_segments()));
        EXPECT_NE(plain_iters[0], nullptr);
        EXPECT_EQ(plain_iters[1], nullptr);
        EXPECT_NE(plain_iters[2], nullptr);
        for (auto& it : plain_iters) {
            if (it != nullptr) {
                it->close();
            }
        }

        // get_read_iterator_num must skip the null slot (2 live segments; overlapped, so no union).
        ASSIGN_OR_ABORT(auto iter_num, rowset->get_read_iterator_num());
        EXPECT_EQ(iter_num, 2);

        // get_non_null_segments() returns only the live segments (the lost slot is dropped), so
        // position-agnostic consumers (logical-split scan, compaction sizing) never see a null.
        auto non_null = rowset->get_non_null_segments();
        EXPECT_EQ(non_null.size(), 2);
        for (const auto& s : non_null) {
            EXPECT_NE(s, nullptr);
        }
    }
}

// The PK publish / partial-update paths wrap every slot returned by get_each_segment_iterator in a
// SegmentPKIterator, including the nullptr placeholder produced for a lost segment. SegmentPKIterator
// must tolerate a null underlying iterator: yield no rows and, crucially, not crash in close() (which
// used to call _iter->close() unconditionally).
TEST_F(LakeRowsetTest, test_segment_pk_iterator_tolerates_null_slot) {
    SegmentPKIterator it;
    ASSERT_OK(it.init(nullptr, *_schema, /*lazy_load=*/true, PrimaryKeyEncodingType::PK_ENCODING_TYPE_V1,
                      /*defer_data_load=*/true));
    EXPECT_TRUE(it.done()); // an empty slot yields no rows
    it.close();             // must not crash on the null underlying iterator
}

// Covers add_partial_compaction_segments_info's null guards: a lost segment in either the
// already-compacted range or the uncompacted range must be skipped (file-size info dropped) rather
// than crashing on the null placeholder. With next_compaction_offset=1 and compaction_segment_limit=1
// over a 3-segment rowset, segment 0 is in the already-compacted range and segment 2 in the
// uncompacted range, so losing both exercises both guards.
TEST_F(LakeRowsetTest, test_ignore_lost_segment_partial_compaction) {
    create_rowsets_for_testing();

    ASSIGN_OR_ABORT(auto tablet, _tablet_mgr->get_tablet(_tablet_metadata->id()));

    // A writer providing the "new compacted" segment for section 2 of add_partial_compaction.
    int64_t txn_id = next_id();
    ASSIGN_OR_ABORT(auto writer, tablet.new_writer(kHorizontal, txn_id));
    {
        std::vector<int> k{100, 101, 102};
        std::vector<int> v{1, 2, 3};
        auto c0 = Int32Column::create();
        auto c1 = Int32Column::create();
        c0->append_numbers(k.data(), k.size() * sizeof(int));
        c1->append_numbers(v.data(), v.size() * sizeof(int));
        Chunk chunk({std::move(c0), std::move(c1)}, _schema);
        ASSERT_OK(writer->open());
        ASSERT_OK(writer->write(chunk));
        ASSERT_OK(writer->finish());
    }

    // Lose segment 0 (already-compacted range) and segment 2 (uncompacted range).
    for (int idx : {0, 2}) {
        auto name = _tablet_metadata->rowsets(0).segment_metas(idx).filename();
        ASSERT_OK(FileSystem::Default()->delete_file(_tablet_mgr->segment_location(_tablet_metadata->id(), name)));
    }
    _tablet_mgr->metacache()->prune();

    config::experimental_lake_ignore_lost_segment = true;
    DeferOp reset([] { config::experimental_lake_ignore_lost_segment = false; });

    auto rs = std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0, 1 /* compaction_segment_limit */);
    ASSERT_TRUE(rs->partial_segments_compaction());

    TxnLogPB txn_log;
    auto op_compaction = txn_log.mutable_op_compaction();
    CompactionTaskContext context(txn_id, _tablet_metadata->id(), 456, false, false, nullptr);
    VersionedTablet vt(nullptr, _tablet_metadata);
    VerticalCompactionTask task(vt, {rs}, &context, _tablet_schema);
    // Must not crash on the lost (null) segments in the already-compacted / uncompacted ranges.
    ASSERT_OK(task.fill_compaction_segment_info(op_compaction, writer.get()));
    writer->close();
}

// Covers the null-segment skip in VerticalCompactionTask::calculate_chunk_size_for_column_group: a
// lost segment must be skipped instead of dereferencing null in column_with_uid. Uses
// compaction_segment_limit=0 so the rowset is not in partial-compaction mode (which would early-return
// before the segment loop).
TEST_F(LakeRowsetTest, test_ignore_lost_segment_vertical_chunk_size) {
    create_rowsets_for_testing();

    auto name = _tablet_metadata->rowsets(0).segment_metas(1).filename();
    ASSERT_OK(FileSystem::Default()->delete_file(_tablet_mgr->segment_location(_tablet_metadata->id(), name)));
    _tablet_mgr->metacache()->prune();

    config::experimental_lake_ignore_lost_segment = true;
    DeferOp reset([] { config::experimental_lake_ignore_lost_segment = false; });

    auto rs = std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0, 0 /* compaction_segment_limit */);
    CompactionTaskContext context(next_id(), _tablet_metadata->id(), 456, false, false, nullptr);
    VersionedTablet vt(nullptr, _tablet_metadata);
    VerticalCompactionTask task(vt, {rs}, &context, _tablet_schema);
    // Must skip the lost (null) segment instead of crashing on segment->column_with_uid.
    ASSIGN_OR_ABORT(auto chunk_size, task.calculate_chunk_size_for_column_group({0}));
    EXPECT_GT(chunk_size, 0);
}

// get_read_iterator_num() must answer from the rowset metadata when every segment in its window
// records num_rows: choose_compaction_algorithm() calls it before every compaction, and the old
// implementation parsed every input segment's footer only to throw the result away. The segment
// files are deleted before the call, so a successful count proves no segment was loaded; the
// legacy fallback is then proven engaged by stripping num_rows from one segment meta and watching
// the same call fail on the missing files.
TEST_F(LakeRowsetTest, test_get_read_iterator_num_from_metadata) {
    create_rowsets_for_testing();

    for (auto& seg_meta : *_tablet_metadata->mutable_rowsets(0)->mutable_segment_metas()) {
        seg_meta.set_num_rows(44);
    }

    // Remove the files: only a metadata-based count can still succeed.
    for (const auto& seg_meta : _tablet_metadata->rowsets(0).segment_metas()) {
        ASSERT_OK(FileSystem::Default()->delete_file(
                _tablet_mgr->segment_location(_tablet_metadata->id(), seg_meta.filename())));
    }
    _tablet_mgr->metacache()->prune();

    {
        auto rowset = std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0,
                                                     0 /* compaction_segment_limit */);
        ASSIGN_OR_ABORT(auto num, rowset->get_read_iterator_num());
        ASSERT_EQ(3, num); // overlapped rowset: one iterator per non-empty segment
    }

    // A zero-row segment contributes no iterator, exactly like the footer-based count.
    {
        _tablet_metadata->mutable_rowsets(0)->mutable_segment_metas(1)->set_num_rows(0);
        auto rowset = std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0,
                                                     0 /* compaction_segment_limit */);
        ASSIGN_OR_ABORT(auto num, rowset->get_read_iterator_num());
        ASSERT_EQ(2, num);
    }

    // Any segment without num_rows (e.g. written by cross-cluster replication) forces the legacy
    // loading path for the whole rowset -- which must now fail on the deleted files.
    {
        _tablet_metadata->mutable_rowsets(0)->mutable_segment_metas(1)->clear_num_rows();
        auto rowset = std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0,
                                                     0 /* compaction_segment_limit */);
        ASSERT_FALSE(rowset->get_read_iterator_num().ok());
    }
}

// The held input set stays resident for the whole task, so it is charged against the same
// compaction_memory_limit_per_worker the read chunks are sized from -- but only up to a point: past
// the point where holding would shrink the read chunk by more than kMaxHeldChunkShrink, the task
// stops holding and sizes from the budget left after releasing segments. Driven with synthetic inputs so the
// arithmetic (including the non-positive remainder, which get_read_chunk_size would read as "no
// memory cap") is pinned independently of what the test segments happen to measure.
TEST_F(LakeRowsetTest, test_chunk_size_charges_held_segments) {
    create_rowsets_for_testing();

    const int64_t saved_mem_limit = config::compaction_memory_limit_per_worker;
    DeferOp restore([&]() { config::compaction_memory_limit_per_worker = saved_mem_limit; });

    auto rs = std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0, 0 /* compaction_segment_limit */);
    CompactionTaskContext context(next_id(), _tablet_metadata->id(), 456, false, false, nullptr);
    VersionedTablet vt(nullptr, _tablet_metadata);
    VerticalCompactionTask task(vt, {rs}, &context, _tablet_schema);

    // Synthetic sizing inputs, so the arithmetic is exercised without depending on what the tiny
    // test segments happen to measure.
    const int64_t kLimit = 1000000;
    const int64_t kRows = 1000;
    const int64_t kFootprint = 100000;
    const size_t kSources = 10;
    const int32_t kCfgChunk = config::lake_compaction_chunk_size;
    config::compaction_memory_limit_per_worker = kLimit;

    const int32_t unheld = CompactionUtils::get_read_chunk_size(kLimit, kCfgChunk, kRows, kFootprint, kSources);

    // Half the budget held: charged against the sizing, and holding continues.
    task._hold_input_segments = true;
    const int64_t half = kLimit / 2;
    EXPECT_EQ(CompactionUtils::get_read_chunk_size(kLimit - half, kCfgChunk, kRows, kFootprint, kSources),
              task.chunk_size_with_held_segments(half, kRows, kFootprint, kSources));
    EXPECT_TRUE(task._hold_input_segments);

    // A memo can retain segments after holding is disabled; these bytes still reduce the budget.
    task._hold_input_segments = false;
    EXPECT_EQ(CompactionUtils::get_read_chunk_size(kLimit - half, kCfgChunk, kRows, kFootprint, kSources),
              task.chunk_size_with_held_segments(half, kRows, kFootprint, kSources));
    EXPECT_EQ(unheld, task.chunk_size_with_held_segments(0, kRows, kFootprint, kSources));
    EXPECT_EQ(1, task.chunk_size_with_held_segments(kLimit, kRows, kFootprint, kSources));
    EXPECT_EQ(1, task.chunk_size_with_held_segments(kLimit + 1, kRows, kFootprint, kSources));

    // Nearly the whole budget held: the read chunk would shrink by more than kMaxHeldChunkShrink,
    // so the task stops holding and sizes from the full budget instead.
    task._hold_input_segments = true;
    EXPECT_EQ(unheld, task.chunk_size_with_held_segments(kLimit - kLimit / 100, kRows, kFootprint, kSources));
    EXPECT_FALSE(task._hold_input_segments);

    // At or over budget: get_read_chunk_size() must never see the non-positive remainder (it reads
    // that as "no memory cap" and would answer with the largest chunk of all).
    task._hold_input_segments = true;
    EXPECT_EQ(unheld, task.chunk_size_with_held_segments(kLimit, kRows, kFootprint, kSources));
    EXPECT_FALSE(task._hold_input_segments);

    // A non-positive limit means "no memory cap" and must stay that way, holding or not.
    config::compaction_memory_limit_per_worker = -1;
    task._hold_input_segments = true;
    EXPECT_EQ(kCfgChunk, task.chunk_size_with_held_segments(half, kRows, kFootprint, kSources));
    EXPECT_TRUE(task._hold_input_segments);
    config::compaction_memory_limit_per_worker = 0;
    task._hold_input_segments = false;
    EXPECT_EQ(kCfgChunk, task.chunk_size_with_held_segments(half, kRows, kFootprint, kSources));
}

// When the input set does not fit the per-worker budget, holding it is worse than not holding:
// get_read_chunk_size() divides what is left by the per-row footprint, so a starved budget collapses
// the read chunk to a single row and the task crawls -- while pinning a set the metadata-cache LRU
// cannot reclaim. The task must stop holding instead: release the held sets, clear the flag (so the
// remaining passes fill the shared metadata cache again), and size the chunks from the full budget.
TEST_F(LakeRowsetTest, test_chunk_size_falls_back_when_held_segments_do_not_fit) {
    create_rowsets_for_testing();

    const int64_t saved_mem_limit = config::compaction_memory_limit_per_worker;
    const bool saved_parallel = config::enable_load_segment_parallel;
    config::enable_load_segment_parallel = false;
    DeferOp restore([&]() {
        config::compaction_memory_limit_per_worker = saved_mem_limit;
        config::enable_load_segment_parallel = saved_parallel;
    });

    auto rs = std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0, 0 /* compaction_segment_limit */);
    CompactionTaskContext context(next_id(), _tablet_metadata->id(), 456, false, false, nullptr);
    VersionedTablet vt(nullptr, _tablet_metadata);
    VerticalCompactionTask task(vt, {rs}, &context, _tablet_schema);

    int64_t held_bytes = 0;
    {
        ASSIGN_OR_ABORT(auto segments, rs->segments(false));
        for (const auto& seg : segments) {
            held_bytes += static_cast<int64_t>(seg->mem_usage());
        }
    }
    ASSERT_GT(held_bytes, 4);

    // Half the held set: whatever the implementation measures on its own instances cannot fit.
    // Both legs run at this same budget, so the sizing is comparable: falling back must produce
    // exactly the not-holding chunk size, never the starved one the subtraction would have given.
    config::compaction_memory_limit_per_worker = held_bytes / 2;

    task._hold_input_segments = false;
    ASSIGN_OR_ABORT(auto chunk_no_hold, task.calculate_chunk_size_for_column_group({0}));

    task._hold_input_segments = true;
    ASSIGN_OR_ABORT(auto chunk_hold, task.calculate_chunk_size_for_column_group({0}));

    EXPECT_EQ(chunk_no_hold, chunk_hold);
    // Flag cleared, so the remaining passes fill the shared metadata cache again; nothing pinned.
    EXPECT_FALSE(task._hold_input_segments);
    EXPECT_TRUE(rs->_held_segments.empty());
    EXPECT_TRUE(rs->_held_delvecs == nullptr);
    EXPECT_EQ(0, rs->held_segments_bytes());

    // The decision is sticky and lives on the shared Rowset, not on the task: a range-split sibling
    // whose own flag is still set must not re-elect itself and pin the set again. It gets a plain
    // cache-backed load instead.
    _tablet_mgr->metacache()->prune();
    LakeIOOptions sibling_opts{.fill_data_cache = false, .fill_metadata_cache = false, .hold_segments = true};
    ASSIGN_OR_ABORT(auto sibling_segments, rs->segments(sibling_opts));
    EXPECT_EQ(3, sibling_segments.size());
    EXPECT_TRUE(rs->_held_segments.empty());
    EXPECT_EQ(0, rs->held_segments_bytes());
    // ... and the downgrade turned the metadata cache back on for it, so the reuse mechanism the
    // fallback restores is actually in place.
    for (const auto& seg : sibling_segments) {
        EXPECT_TRUE(_tablet_mgr->metacache()->lookup_segment(MetacacheKey::TEST_from_string(seg->file_name())) !=
                    nullptr);
    }
}

// Flat-JSON inspection memoizes the held segments before later column groups may trigger a
// fallback. Releasing the holder leaves that memo alive, so every later chunk must still reserve
// its bytes even though _hold_input_segments is now false.
TEST_F(LakeRowsetTest, test_chunk_size_charges_memo_after_fallback) {
    create_rowsets_for_testing();

    const int64_t saved_mem_limit = config::compaction_memory_limit_per_worker;
    DeferOp restore([&]() { config::compaction_memory_limit_per_worker = saved_mem_limit; });

    auto rs = std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0, 0 /* compaction_segment_limit */);
    {
        LakeIOOptions opts{.fill_metadata_cache = false, .hold_segments = true};
        ASSIGN_OR_ABORT(auto segments, rs->segments(opts));
        ASSIGN_OR_ABORT(auto memo, rs->get_segments_checked());
        ASSERT_EQ(segments, memo);
    }
    const int64_t held_bytes = rs->held_segments_bytes();
    ASSERT_GT(held_bytes, 4);

    CompactionTaskContext context(next_id(), _tablet_metadata->id(), 456, false, false, nullptr);
    VersionedTablet vt(nullptr, _tablet_metadata);
    VerticalCompactionTask task(vt, {rs}, &context, _tablet_schema);
    task._hold_input_segments = true;
    config::compaction_memory_limit_per_worker = held_bytes + 1;

    // One byte left yields a one-row chunk and triggers fallback. The memo keeps the input set.
    EXPECT_EQ(1, task.chunk_size_with_held_segments(held_bytes, 1000, 1000, 1));
    EXPECT_FALSE(task._hold_input_segments);
    EXPECT_TRUE(rs->_held_segments.empty());
    EXPECT_FALSE(rs->_segments.empty());
    EXPECT_EQ(held_bytes, rs->held_segments_bytes());
    EXPECT_EQ(1, task.chunk_size_with_held_segments(rs->held_segments_bytes(), 1000, 1000, 1));

    // The disabled-holding path sizes from the actual remainder, including an exhausted budget.
    config::compaction_memory_limit_per_worker = held_bytes + 1000;
    EXPECT_EQ(CompactionUtils::get_read_chunk_size(1000, config::lake_compaction_chunk_size, 1000, 1000, 1),
              task.chunk_size_with_held_segments(rs->held_segments_bytes(), 1000, 1000, 1));
    config::compaction_memory_limit_per_worker = held_bytes;
    EXPECT_EQ(1, task.chunk_size_with_held_segments(rs->held_segments_bytes(), 1000, 1000, 1));
    config::compaction_memory_limit_per_worker = held_bytes - 1;
    EXPECT_EQ(1, task.chunk_size_with_held_segments(rs->held_segments_bytes(), 1000, 1000, 1));
}

// Every (input source, column) stream of a read pass gets its own buffer, so the configured size alone
// would let a large fan-in outgrow the per-worker budget. The buffer shrinks to share half the budget,
// bounded by kMinStreamBufferSize below and the configured size above.
TEST_F(LakeRowsetTest, test_stream_buffer_size_shares_half_the_budget) {
    const int64_t saved_mem_limit = config::compaction_memory_limit_per_worker;
    const int64_t saved_buffer = config::lake_compaction_stream_buffer_size_bytes;
    DeferOp restore([&]() {
        config::compaction_memory_limit_per_worker = saved_mem_limit;
        config::lake_compaction_stream_buffer_size_bytes = saved_buffer;
    });
    const int64_t kMin = CompactionTask::kMinStreamBufferSize;
    config::compaction_memory_limit_per_worker = 2L * 1024 * 1024 * 1024;
    config::lake_compaction_stream_buffer_size_bytes = 1024 * 1024;

    // Small fan-in: the configured size fits and is kept.
    EXPECT_EQ(1024 * 1024, CompactionTask::stream_buffer_size(100));
    // 500 sources x 5 columns: 2500 MB of buffers would not fit, half the budget is shared out.
    EXPECT_EQ(config::compaction_memory_limit_per_worker / 2 / 2500, CompactionTask::stream_buffer_size(2500));
    EXPECT_LE(2500 * CompactionTask::stream_buffer_size(2500), config::compaction_memory_limit_per_worker / 2);
    // Huge fan-in: never below the floor.
    EXPECT_EQ(kMin, CompactionTask::stream_buffer_size(1000000));
    // Nothing to size, no budget, or an already-small configured buffer: unchanged.
    EXPECT_EQ(1024 * 1024, CompactionTask::stream_buffer_size(0));
    config::compaction_memory_limit_per_worker = 0;
    EXPECT_EQ(1024 * 1024, CompactionTask::stream_buffer_size(2500));
    config::compaction_memory_limit_per_worker = 2L * 1024 * 1024 * 1024;
    config::lake_compaction_stream_buffer_size_bytes = kMin / 2;
    EXPECT_EQ(kMin / 2, CompactionTask::stream_buffer_size(1000000));
    config::lake_compaction_stream_buffer_size_bytes = -1;
    EXPECT_EQ(-1, CompactionTask::stream_buffer_size(1000000));
}

// The read buffers are allocated whatever the chunk size is, so they come off the budget before the
// chunk is sized -- but the chunk always keeps at least a quarter of it.
TEST_F(LakeRowsetTest, test_chunk_size_charges_stream_buffers) {
    create_rowsets_for_testing();

    const int64_t saved_mem_limit = config::compaction_memory_limit_per_worker;
    DeferOp restore([&]() { config::compaction_memory_limit_per_worker = saved_mem_limit; });

    auto rs = std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0, 0 /* compaction_segment_limit */);
    CompactionTaskContext context(next_id(), _tablet_metadata->id(), 456, false, false, nullptr);
    VersionedTablet vt(nullptr, _tablet_metadata);
    VerticalCompactionTask task(vt, {rs}, &context, _tablet_schema);
    task._hold_input_segments = false;

    const int64_t kLimit = 1000000;
    const int64_t kRows = 1000;
    const int64_t kFootprint = 100000;
    const size_t kSources = 10;
    const int32_t kCfgChunk = config::lake_compaction_chunk_size;
    config::compaction_memory_limit_per_worker = kLimit;

    EXPECT_EQ(CompactionUtils::get_read_chunk_size(kLimit / 2, kCfgChunk, kRows, kFootprint, kSources),
              task.chunk_size_with_held_segments(0, kRows, kFootprint, kSources, kLimit / 2));
    EXPECT_EQ(CompactionUtils::get_read_chunk_size(kLimit / 4, kCfgChunk, kRows, kFootprint, kSources),
              task.chunk_size_with_held_segments(0, kRows, kFootprint, kSources, kLimit * 2));
    // Held segments come out of what the buffers leave.
    EXPECT_EQ(CompactionUtils::get_read_chunk_size(kLimit / 2 - kLimit / 8, kCfgChunk, kRows, kFootprint, kSources),
              task.chunk_size_with_held_segments(kLimit / 8, kRows, kFootprint, kSources, kLimit / 2));
}

#ifdef USE_STAROS
TEST_F(LakeRowsetTest, compaction_prefetch_divides_budget_across_physical_segments) {
    create_rowsets_for_testing();
    auto rs = std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0, 0);
    ASSERT_EQ(3, rs->num_segments());
    CompactionTaskContext context(next_id(), _tablet_metadata->id(), 456, false, false, nullptr);
    VersionedTablet vt(nullptr, _tablet_metadata);
    VerticalCompactionTask task(vt, {rs}, &context, _tablet_schema);
    const auto saved_window = config::lake_compaction_prefetch_window_blocks;
    const auto saved_limit = config::compaction_memory_limit_per_worker;
    DeferOp restore([&] {
        config::lake_compaction_prefetch_window_blocks = saved_window;
        config::compaction_memory_limit_per_worker = saved_limit;
    });

    config::compaction_memory_limit_per_worker = 0;
    config::lake_compaction_prefetch_window_blocks = 0;
    EXPECT_EQ(0, task.prefetch_blocks_per_segment());
    // A budget smaller than the segment count still keeps one block ahead per segment.
    config::lake_compaction_prefetch_window_blocks = 1;
    EXPECT_EQ(1, task.prefetch_blocks_per_segment());
    config::lake_compaction_prefetch_window_blocks = 9;
    EXPECT_EQ(3, task.prefetch_blocks_per_segment());
    config::compaction_memory_limit_per_worker = 8LL * 6 * config::starlet_star_cache_block_size_bytes;
    EXPECT_EQ(2, task.prefetch_blocks_per_segment());
    // A memory limit below one block turns the read-ahead off.
    config::compaction_memory_limit_per_worker = 8LL * config::starlet_star_cache_block_size_bytes - 1;
    EXPECT_EQ(0, task.prefetch_blocks_per_segment());
}
#endif

// A pass over a large fan-in picks the shrunk buffer for both its own segment loads and the reader it
// feeds, and counts itself in the task stats.
TEST_F(LakeRowsetTest, test_vertical_pass_shrinks_stream_buffer) {
    create_rowsets_for_testing();

    const int64_t saved_mem_limit = config::compaction_memory_limit_per_worker;
    const int64_t saved_buffer = config::lake_compaction_stream_buffer_size_bytes;
    DeferOp restore([&]() {
        config::compaction_memory_limit_per_worker = saved_mem_limit;
        config::lake_compaction_stream_buffer_size_bytes = saved_buffer;
    });
    config::compaction_memory_limit_per_worker = 2L * 1024 * 1024 * 1024;
    config::lake_compaction_stream_buffer_size_bytes = 1024 * 1024;

    auto rs = std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0, 0 /* compaction_segment_limit */);
    CompactionTaskContext context(next_id(), _tablet_metadata->id(), 456, false, false, nullptr);
    VersionedTablet vt(nullptr, _tablet_metadata);
    VerticalCompactionTask task(vt, {rs}, &context, _tablet_schema);
    task._hold_input_segments = false;

    // A handful of sources: the configured buffer stays and nothing is counted.
    task._total_input_segs = 3;
    ASSERT_OK(task.calculate_chunk_size_for_column_group({0}).status());
    EXPECT_EQ(1024 * 1024, task._stream_buffer_size);
    EXPECT_EQ(0, context.stats->stream_buffer_shrunk_passes);

    // A backlog of 5000 sources over a one-column group cannot all have 1 MB.
    task._total_input_segs = 5000;
    ASSERT_OK(task.calculate_chunk_size_for_column_group({0}).status());
    EXPECT_EQ(CompactionTask::stream_buffer_size(5000), task._stream_buffer_size);
    EXPECT_LT(task._stream_buffer_size, 1024 * 1024);
    EXPECT_EQ(1, context.stats->stream_buffer_shrunk_passes);
}

TEST_F(LakeRowsetTest, test_segment_update_cache_size) {
    create_rowsets_for_testing();

    ASSIGN_OR_ABORT(auto tablet, _tablet_mgr->get_tablet(_tablet_metadata->id()));
    ASSIGN_OR_ABORT(auto rowsets, tablet.get_rowsets(2));
    ASSIGN_OR_ABORT(auto segments, rowsets[0]->segments(false));

    auto* cache = _tablet_mgr->metacache();

    // get the same segments from the rowset
    auto sample_segment = segments[0];
    std::string path = sample_segment->file_name();
    ASSIGN_OR_ABORT(auto fs, FileSystemFactory::CreateSharedFromString(path));
    auto schema = sample_segment->tablet_schema_share_ptr();

    // create a dummy segment with the same path to cache ahead in metacache,
    // the later segment open operation will not update the mem_usage due to instance mismatch.
    {
        // clean the cache
        cache->prune();
        //create the dummy segment and put it into metacache
        auto dummy_segment =
                std::make_shared<Segment>(fs, FileInfo{path}, sample_segment->id(), schema, _tablet_mgr.get());
        cache->cache_segment(MetacacheKey::TEST_from_string(path), dummy_segment);
        EXPECT_EQ(dummy_segment, cache->lookup_segment(MetacacheKey::TEST_from_string(path)));
        auto sz1 = cache->segment_metadata_memory_usage();

        auto mirror_segment =
                std::make_shared<Segment>(fs, FileInfo{path}, sample_segment->id(), schema, _tablet_mgr.get());
        LakeIOOptions lake_io_opts{.fill_data_cache = true};
        auto st = mirror_segment->open(nullptr, nullptr, lake_io_opts);
        EXPECT_TRUE(st.ok());
        auto sz2 = cache->segment_metadata_memory_usage();
        // no memory_usage change, because the instance in metacache is different from this mirror_segment
        EXPECT_EQ(sz1, sz2);
    }
    // create the mirror_segment without open, and put it into metacache, get the cache memory_usage,
    // open the segment (during the open, the cache size will be updated), get the cache memory_usage again.
    {
        // clean the cache
        cache->prune();
        //create the dummy segment and put it into metacache
        auto mirror_segment =
                std::make_shared<Segment>(fs, FileInfo{path}, sample_segment->id(), schema, _tablet_mgr.get());
        cache->cache_segment(MetacacheKey::TEST_from_string(path), mirror_segment);
        auto sz1 = cache->segment_metadata_memory_usage();
        auto ssz1 = mirror_segment->mem_usage();

        LakeIOOptions lake_io_opts{.fill_data_cache = true};
        auto st = mirror_segment->open(nullptr, nullptr, lake_io_opts);
        EXPECT_TRUE(st.ok());
        auto sz2 = cache->segment_metadata_memory_usage();
        auto ssz2 = mirror_segment->mem_usage();
        // mem usage updated after the segment is opened.
        EXPECT_LT(sz1, sz2);
        EXPECT_EQ(ssz2 - ssz1, sz2 - sz1);
    }
}

TEST_F(LakeRowsetTest, test_partial_compaction) {
    create_rowsets_for_testing();

    ASSIGN_OR_ABORT(auto tablet, _tablet_mgr->get_tablet(_tablet_metadata->id()));
    int64_t txn_id = next_id();
    ASSIGN_OR_ABORT(auto writer, tablet.new_writer(kHorizontal, txn_id));

    // prepare writer
    {
        std::vector<int> k1{40, 41, 42, 43, 44, 45, 46, 47, 48, 49, 50, 51};
        std::vector<int> v1{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11};

        auto c0 = Int32Column::create();
        auto c1 = Int32Column::create();
        c0->append_numbers(k1.data(), k1.size() * sizeof(int));
        c1->append_numbers(v1.data(), v1.size() * sizeof(int));
        Chunk chunk0({std::move(c0), std::move(c1)}, _schema);

        ASSERT_OK(writer->open());
        // generate segment x
        ASSERT_OK(writer->write(chunk0));
        ASSERT_OK(writer->finish());
        // generate segment y
        ASSERT_OK(writer->write(chunk0));
        ASSERT_OK(writer->finish());
        ASSERT_EQ(2, writer->segments().size());
    }

    {
        TxnLogPB txn_log;
        auto op_compaction = txn_log.mutable_op_compaction();
        EXPECT_EQ(op_compaction->output_rowset().segment_metas_size(), 0);

        auto rs = std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0, 1
                                                 /* compaction_segment_limit */);
        ASSERT_TRUE(rs->partial_segments_compaction());
        // segments in old rowset will be a b c
        // segments in new rowset will be a x y c
        // x and y should be deleted
        CompactionTaskContext context(txn_id, _tablet_metadata->id(), 456, false, false, nullptr);
        VersionedTablet vt(nullptr, _tablet_metadata);
        VerticalCompactionTask task(vt, {rs}, &context, _tablet_schema);
        EXPECT_TRUE(task.fill_compaction_segment_info(op_compaction, writer.get()).ok());
        EXPECT_EQ(op_compaction->output_rowset().segment_metas_size(), 4);
        EXPECT_EQ(op_compaction->new_segment_offset(), 1);
        EXPECT_EQ(op_compaction->new_segment_count(), 2);

        std::vector<string> files_to_delete;
        collect_files_in_log(_tablet_mgr.get(), txn_log, &files_to_delete);
        EXPECT_EQ(files_to_delete.size(), 2);
        EXPECT_TRUE(files_to_delete[0].find(writer->segments()[0].path) != std::string::npos);
        EXPECT_TRUE(files_to_delete[1].find(writer->segments()[1].path) != std::string::npos);
    }

    {
        TxnLogPB txn_log;
        auto op_compaction = txn_log.mutable_op_compaction();
        EXPECT_EQ(op_compaction->output_rowset().segment_metas_size(), 0);

        auto rs = std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0,
                                                 0 /* compaction_segment_limit */);
        ASSERT_FALSE(rs->partial_segments_compaction());
        CompactionTaskContext context(txn_id, _tablet_metadata->id(), 456, false, false, nullptr);
        VersionedTablet vt(nullptr, _tablet_metadata);
        VerticalCompactionTask task(vt, {rs}, &context, _tablet_schema);
        EXPECT_TRUE(task.fill_compaction_segment_info(op_compaction, writer.get()).ok());
        EXPECT_EQ(op_compaction->output_rowset().segment_metas_size(), 2);
        EXPECT_EQ(op_compaction->new_segment_offset(), 0);
        EXPECT_EQ(op_compaction->new_segment_count(), 2);

        std::vector<string> files_to_delete;
        collect_files_in_log(_tablet_mgr.get(), txn_log, &files_to_delete);
        EXPECT_EQ(files_to_delete.size(), 2);
        EXPECT_TRUE(files_to_delete[0].find(writer->segments()[0].path) != std::string::npos);
        EXPECT_TRUE(files_to_delete[1].find(writer->segments()[1].path) != std::string::npos);
    }
}

TEST_F(LakeRowsetTest, test_partial_compaction_sparse_segment_id_no_collision) {
    create_rowsets_for_testing();
    auto* rowset_meta = _tablet_metadata->mutable_rowsets(0);
    rowset_meta->set_next_compaction_offset(2);
    // Assign sparse, non-contiguous segment ids to the existing (named) segments to exercise the
    // sparse-segment_idx path without colliding ids. Keep the real filenames so load_segments works.
    ASSERT_EQ(3, rowset_meta->segment_metas_size());
    rowset_meta->mutable_segment_metas(0)->set_segment_idx(0);
    rowset_meta->mutable_segment_metas(1)->set_segment_idx(2);
    rowset_meta->mutable_segment_metas(2)->set_segment_idx(4);

    ASSIGN_OR_ABORT(auto tablet, _tablet_mgr->get_tablet(_tablet_metadata->id()));
    int64_t txn_id = next_id();
    ASSIGN_OR_ABORT(auto writer, tablet.new_writer(kHorizontal, txn_id));
    {
        std::vector<int> k1{40, 41, 42, 43, 44, 45, 46, 47, 48, 49, 50, 51};
        std::vector<int> v1{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11};

        auto c0 = Int32Column::create();
        auto c1 = Int32Column::create();
        c0->append_numbers(k1.data(), k1.size() * sizeof(int));
        c1->append_numbers(v1.data(), v1.size() * sizeof(int));
        Chunk chunk0({std::move(c0), std::move(c1)}, _schema);

        ASSERT_OK(writer->open());
        ASSERT_OK(writer->write(chunk0));
        ASSERT_OK(writer->finish());
        ASSERT_OK(writer->write(chunk0));
        ASSERT_OK(writer->finish());
        ASSERT_EQ(2, writer->segments().size());
    }

    TxnLogPB txn_log;
    auto* op_compaction = txn_log.mutable_op_compaction();
    auto rs = std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0, 1 /* compaction_segment_limit */);
    ASSERT_TRUE(rs->partial_segments_compaction());
    CompactionTaskContext context(txn_id, _tablet_metadata->id(), 456, false, false, nullptr);
    VersionedTablet vt(nullptr, _tablet_metadata);
    VerticalCompactionTask task(vt, {rs}, &context, _tablet_schema);
    ASSERT_OK(task.fill_compaction_segment_info(op_compaction, writer.get()));

    const auto& output_rowset = op_compaction->output_rowset();
    ASSERT_EQ(4, output_rowset.segment_metas_size());
    ASSERT_EQ(4, output_rowset.segment_metas_size());
    EXPECT_EQ(2, op_compaction->new_segment_offset());
    EXPECT_EQ(2, op_compaction->new_segment_count());

    std::unordered_set<uint32_t> segment_ids;
    for (const auto& segment_meta : output_rowset.segment_metas()) {
        segment_ids.insert(segment_meta.segment_idx());
    }
    EXPECT_EQ(static_cast<size_t>(output_rowset.segment_metas_size()), segment_ids.size());
    EXPECT_TRUE(segment_ids.contains(0));
    EXPECT_TRUE(segment_ids.contains(2));
    EXPECT_TRUE(segment_ids.contains(5));
    EXPECT_TRUE(segment_ids.contains(6));
}
namespace {

static VariantPB make_int_variant_pb(int32_t v) {
    VariantPB var;
    *var.mutable_type() = TYPE_INT_DESC.to_protobuf();
    var.set_value(std::to_string(v));
    return var;
}

static void set_tablet_range_int(TabletMetadata* tablet_meta, std::optional<int32_t> lower, bool lower_included,
                                 std::optional<int32_t> upper, bool upper_included) {
    auto* range = tablet_meta->mutable_range();
    range->Clear();
    if (lower.has_value()) {
        auto* tuple = range->mutable_lower_bound();
        *tuple->add_values() = make_int_variant_pb(lower.value());
        range->set_lower_bound_included(lower_included);
    }
    if (upper.has_value()) {
        auto* tuple = range->mutable_upper_bound();
        *tuple->add_values() = make_int_variant_pb(upper.value());
        range->set_upper_bound_included(upper_included);
    }
}

static void set_rowset_shared_segments(RowsetMetadataPB* rowset_meta, bool shared) {
    for (auto& segment_meta : *rowset_meta->mutable_segment_metas()) {
        segment_meta.set_shared(shared);
    }
}

static void set_rowset_range_int(RowsetMetadataPB* rowset_meta, std::optional<int32_t> lower, bool lower_included,
                                 std::optional<int32_t> upper, bool upper_included) {
    auto* range = rowset_meta->mutable_range();
    range->Clear();
    if (lower.has_value()) {
        auto* tuple = range->mutable_lower_bound();
        *tuple->add_values() = make_int_variant_pb(lower.value());
        range->set_lower_bound_included(lower_included);
    }
    if (upper.has_value()) {
        auto* tuple = range->mutable_upper_bound();
        *tuple->add_values() = make_int_variant_pb(upper.value());
        range->set_upper_bound_included(upper_included);
    }
}

static size_t count_rows_from_iters(const std::vector<ChunkIteratorPtr>& iters, int chunk_size = 1024) {
    size_t rows = 0;
    for (const auto& it : iters) {
        CHECK(it->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS).ok());
        CHECK(it->init_output_schema(std::unordered_set<uint32_t>()).ok());
        auto chunk = ChunkFactory::new_chunk(it->schema(), chunk_size);
        while (true) {
            chunk->reset();
            auto st = it->get_next(chunk.get());
            if (st.is_end_of_file()) {
                break;
            }
            CHECK(st.ok()) << st.to_string();
            rows += chunk->num_rows();
        }
    }
    return rows;
}

} // namespace

TEST_F(LakeRowsetTest, test_read_does_not_recreate_delvec_holder_after_fallback) {
    create_rowsets_for_testing();
    auto rowset =
            std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0, 0 /* compaction_segment_limit */);
    RowsetReadOptions rs_opts;
    OlapReaderStatistics stats;
    rs_opts.stats = &stats;
    rs_opts.tablet_schema = _tablet_schema;
    rs_opts.is_primary_keys = true;
    rs_opts.version = _tablet_metadata->version();
    rs_opts.lake_io_opts = {.fill_data_cache = true, .fill_metadata_cache = false, .hold_segments = true};
    auto input_schema = ChunkHelper::convert_schema(_tablet_schema, std::vector<ColumnId>{0});

    int reads = 0;
    std::weak_ptr<CompactionDelvecHolder> original_holder;
    SyncPoint::GetInstance()->EnableProcessing();
    SyncPoint::GetInstance()->SetCallBack("Rowset::read::seg_options", [&](void* arg) {
        auto* opts = static_cast<SegmentReadOptions*>(arg);
        auto* loader = static_cast<LakeDelvecLoader*>(opts->delvec_loader.get());
        ASSERT_NE(nullptr, loader);
        if (reads++ == 0) {
            ASSERT_NE(nullptr, loader->_holder);
            original_holder = loader->_holder;
            EXPECT_FALSE(loader->_fill_cache);
        } else {
            EXPECT_EQ(nullptr, loader->_holder);
            // Returning to normal reads must also restore the configured delvec cache behavior.
            EXPECT_TRUE(loader->_fill_cache);
            EXPECT_TRUE(opts->lake_io_opts.fill_metadata_cache);
        }
    });
    DeferOp clear_sync([&]() {
        SyncPoint::GetInstance()->ClearCallBack("Rowset::read::seg_options");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    ASSIGN_OR_ABORT(auto first_iters, rowset->read(input_schema, rs_opts));
    DeferOp close_first([&]() {
        for (auto& it : first_iters) it->close();
    });
    ASSERT_FALSE(original_holder.expired());

    // Another range subtask falls back while the first subtask's reader is still alive.
    rowset->release_held_segments();
    ASSERT_TRUE(rowset->hold_disabled());
    ASSERT_EQ(nullptr, rowset->_held_delvecs);
    ASSERT_FALSE(original_holder.expired());

    // The next sibling column group still carries its original task-local hold_segments=true.
    ASSIGN_OR_ABORT(auto next_iters, rowset->read(input_schema, rs_opts));
    DeferOp close_next([&]() {
        for (auto& it : next_iters) it->close();
    });
    EXPECT_EQ(2, reads);
    EXPECT_EQ(nullptr, rowset->_held_delvecs);
    EXPECT_FALSE(original_holder.expired());
    EXPECT_EQ(3 * (22 + 12), count_rows_from_iters(first_iters));
    EXPECT_EQ(3 * (22 + 12), count_rows_from_iters(next_iters));
}

TEST_F(LakeRowsetTest, test_tablet_range_pruning_only_for_shared_segments) {
    create_rowsets_for_testing();

    // Apply tablet range [10, 12) but do NOT mark segments as shared.
    // Because segments are not marked as shared, tablet range should NOT take effect.
    set_tablet_range_int(_tablet_metadata.get(), 10, true, 12, false);
    auto* rs_meta = _tablet_metadata->mutable_rowsets(0);
    set_rowset_shared_segments(rs_meta, false);

    auto rowset =
            std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0, 0 /* compaction_segment_limit */);
    RowsetReadOptions rs_opts;
    OlapReaderStatistics stats;
    rs_opts.stats = &stats;
    rs_opts.tablet_schema = std::make_shared<const TabletSchema>(_tablet_metadata->schema());
    auto input_schema = ChunkHelper::convert_schema(_tablet_schema, std::vector<ColumnId>{0});
    ASSIGN_OR_ABORT(auto iters, rowset->read(input_schema, rs_opts));
    ASSERT_EQ(count_rows_from_iters(iters), 3 * (22 + 12));

    // Mark all segments as shared, tablet range should prune rows.
    set_rowset_shared_segments(rs_meta, true);
    auto rowset2 =
            std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0, 0 /* compaction_segment_limit */);
    ASSIGN_OR_ABORT(auto iters2, rowset2->read(input_schema, rs_opts));
    // Now tablet range [10, 12) should prune rows: per segment keys {10, 11}, total segments = 3.
    ASSERT_EQ(count_rows_from_iters(iters2), 3 * 2);
}

// union_segments = false: a non-overlapped rowset returns one iterator per segment, in segment order, instead of a
// union of them, so that the caller's union reads the next segments ahead within the rowset too. The rows are the same.
TEST_F(LakeRowsetTest, test_non_overlapped_rowset_without_segment_union) {
    ASSERT_NO_FATAL_FAILURE(
            add_rowset_with_segment_keys({{1, 2, 3}, {10, 11}, {20, 21, 22, 23}}, {false, false, false}));
    const int rowset_index = _tablet_metadata->rowsets_size() - 1;
    _tablet_metadata->mutable_rowsets(rowset_index)->set_overlapped(false);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));

    auto read_keys = [&](bool union_segments, size_t* num_iters) {
        auto rowset = std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, rowset_index,
                                                     0 /* compaction_segment_limit */);
        RowsetReadOptions rs_opts;
        OlapReaderStatistics stats;
        rs_opts.stats = &stats;
        rs_opts.tablet_schema = std::make_shared<const TabletSchema>(_tablet_metadata->schema());
        rs_opts.union_segments = union_segments;
        auto input_schema = ChunkHelper::convert_schema(_tablet_schema, std::vector<ColumnId>{0});
        std::vector<int32_t> keys;
        auto iters_or = rowset->read(input_schema, rs_opts);
        CHECK(iters_or.ok()) << iters_or.status();
        *num_iters = iters_or.value().size();
        for (const auto& it : iters_or.value()) {
            CHECK(it->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS).ok());
            CHECK(it->init_output_schema(std::unordered_set<uint32_t>()).ok());
            auto chunk = ChunkFactory::new_chunk(it->schema(), 1024);
            while (true) {
                chunk->reset();
                auto st = it->get_next(chunk.get());
                if (st.is_end_of_file()) {
                    break;
                }
                CHECK(st.ok()) << st.to_string();
                for (size_t i = 0; i < chunk->num_rows(); ++i) {
                    keys.push_back(chunk->get(i)[0].get_int32());
                }
            }
            it->close();
        }
        return keys;
    };
    const std::vector<int32_t> expected{1, 2, 3, 10, 11, 20, 21, 22, 23};
    size_t unioned = 0;
    size_t separate = 0;
    EXPECT_EQ(expected, read_keys(true, &unioned));
    EXPECT_EQ(expected, read_keys(false, &separate));
    EXPECT_EQ(1, unioned);
    EXPECT_EQ(3, separate);
}

TEST_F(LakeRowsetTest, test_tablet_range_pruning_inclusive_exclusive) {
    create_rowsets_for_testing();
    auto* rs_meta = _tablet_metadata->mutable_rowsets(0);
    set_rowset_shared_segments(rs_meta, true);

    auto make_rowset_and_count = [&](std::optional<int32_t> lower, bool lower_inc, std::optional<int32_t> upper,
                                     bool upper_inc) -> size_t {
        set_tablet_range_int(_tablet_metadata.get(), lower, lower_inc, upper, upper_inc);
        auto rowset = std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0,
                                                     0 /* compaction_segment_limit */);
        RowsetReadOptions rs_opts;
        OlapReaderStatistics stats;
        rs_opts.stats = &stats;
        rs_opts.tablet_schema = std::make_shared<const TabletSchema>(_tablet_metadata->schema());
        auto input_schema = ChunkHelper::convert_schema(_tablet_schema, std::vector<ColumnId>{0});
        ASSIGN_OR_ABORT(auto iters, rowset->read(input_schema, rs_opts));
        return count_rows_from_iters(iters);
    };

    // Per segment keys include 10,11,12. Total segments = 3.
    // With tablet range [10, 12) (closed-open), each segment contributes keys {10, 11}.
    ASSERT_EQ(make_rowset_and_count(10, true, 12, false), 3 * 2);
}

TEST_F(LakeRowsetTest, test_rowset_range_overrides_tablet_range) {
    create_rowsets_for_testing();

    // tablet range [10, 12), rowset range [11, 13)
    set_tablet_range_int(_tablet_metadata.get(), 10, true, 12, false);
    auto* rs_meta = _tablet_metadata->mutable_rowsets(0);
    set_rowset_shared_segments(rs_meta, true);
    set_rowset_range_int(rs_meta, 11, true, 13, false);

    auto rowset =
            std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0, 0 /* compaction_segment_limit */);
    RowsetReadOptions rs_opts;
    OlapReaderStatistics stats;
    rs_opts.stats = &stats;
    rs_opts.tablet_schema = std::make_shared<const TabletSchema>(_tablet_metadata->schema());
    auto input_schema = ChunkHelper::convert_schema(_tablet_schema, std::vector<ColumnId>{0});
    ASSIGN_OR_ABORT(auto iters, rowset->read(input_schema, rs_opts));

    // If rowset range takes precedence, keep keys [11,13) => each segment contributes 11,12
    ASSERT_EQ(count_rows_from_iters(iters), 3 * 2);
}

// When a compaction task holds its inputs it also turns fill_metadata_cache off, and read() on a
// rowset that cannot hold (segment-range mode, partial compaction) skips the prepared-segments
// path. That per-read load must re-apply the segments() downgrade -- fill the shared metadata
// cache -- or such a rowset would be read with neither a held set nor a cache, reloading and
// reparsing every segment from remote storage on every column-group pass.
TEST_F(LakeRowsetTest, test_read_fills_metadata_cache_for_unholdable_rowset) {
    create_rowsets_for_testing();

    auto* cache = _tablet_mgr->metacache();
    cache->prune();

    auto rowset = std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0, 1 /* segment_start */,
                                                 3 /* segment_end */);
    ASSERT_FALSE(rowset->can_hold_segments());

    RowsetReadOptions rs_opts;
    OlapReaderStatistics stats;
    rs_opts.stats = &stats;
    rs_opts.tablet_schema = std::make_shared<const TabletSchema>(_tablet_metadata->schema());
    rs_opts.lake_io_opts = {.fill_data_cache = false, .fill_metadata_cache = false, .hold_segments = true};
    auto input_schema = ChunkHelper::convert_schema(_tablet_schema, std::vector<ColumnId>{0});
    ASSIGN_OR_ABORT(auto iters, rowset->read(input_schema, rs_opts));
    ASSERT_EQ(count_rows_from_iters(iters), 2 * (22 + 12));

    // The read went through the per-read load path with the downgrade applied: segments cached.
    const auto& rs_meta = _tablet_metadata->rowsets(0);
    for (int i = 1; i < 3; i++) {
        EXPECT_TRUE(cache->lookup_segment(MetacacheKey::TEST_from_string(_tablet_mgr->segment_location(
                            _tablet_metadata->id(), rs_meta.segment_metas(i).filename()))) != nullptr);
    }
}

// The compaction read path hands its delvec loader the metadata this Rowset was built from, so a
// primary-key read does not re-fetch the tablet metadata once per segment: on the hold_segments leg
// the loader runs with fill_cache off, so nothing would ever repopulate a cold or crowded metacache
// and every miss would be a remote read of the same metadata file.
TEST_F(LakeRowsetTest, test_delvec_loader_reuses_rowset_metadata) {
    create_rowsets_for_testing();

    auto rowset =
            std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0, 0 /* compaction_segment_limit */);

    RowsetReadOptions rs_opts;
    OlapReaderStatistics stats;
    rs_opts.stats = &stats;
    rs_opts.tablet_schema = std::make_shared<const TabletSchema>(_tablet_metadata->schema());
    rs_opts.is_primary_keys = true;
    rs_opts.version = _tablet_metadata->version();
    rs_opts.lake_io_opts = {.fill_data_cache = false, .fill_metadata_cache = false, .hold_segments = true};

    SegmentReadOptions seg_options;
    ASSERT_OK(rowset->init_segment_read_options(rs_opts, rs_opts.lake_io_opts, DisjunctivePredicates{}, &stats,
                                                &seg_options));
    auto* loader = static_cast<LakeDelvecLoader*>(seg_options.delvec_loader.get());
    ASSERT_TRUE(loader != nullptr);
    // -fno-access-control lets the test pin the wiring directly: the loader must reuse this
    // Rowset's metadata instance and carry the task-scoped delvec holder.
    EXPECT_EQ(_tablet_metadata.get(), loader->_cached_metadata.get());
    EXPECT_TRUE(loader->_holder != nullptr);
}

// Regression: after a metadata-only trailing sort-key add (N -> N+1), a reshard that runs later
// stamps a per-rowset range in the CURRENT (N+1) sort key onto an old rowset that still carries its
// archived (N) schema. get_seek_range must decode that range with THIS rowset's own (archived) schema
// -- so the SeekRange's positional field ids align with the rowset's segments -- and project the wider
// bound onto the leading N sort-key columns using the added columns' defaults (from the current schema);
// otherwise the read fails with an arity mismatch ("expected N, actual N+1").
TEST_F(LakeRowsetTest, test_rowset_range_larger_arity_decodes_with_rowset_schema_prefix) {
    auto add_int_col = [](TabletSchemaPB* s, int uid, const std::string& name, bool is_key, bool nullable) {
        auto* c = s->add_column();
        c->set_unique_id(uid);
        c->set_name(name);
        c->set_type("INT");
        c->set_is_nullable(nullable);
        c->set_is_key(is_key);
        if (!is_key) {
            c->set_aggregation("NONE");
        }
    };

    auto metadata = std::make_shared<TabletMetadata>();
    metadata->set_id(next_id());
    metadata->set_version(1);
    metadata->set_next_rowset_id(1);

    // Current schema: 2 sort keys (k1, k2) + value v; k2 is the trailing added key.
    auto* schema = metadata->mutable_schema();
    schema->set_id(200);
    schema->set_keys_type(DUP_KEYS);
    schema->set_num_short_key_columns(1);
    schema->set_num_rows_per_row_block(65535);
    add_int_col(schema, 1, "k1", true, false);
    add_int_col(schema, 2, "k2", true, true);
    add_int_col(schema, 3, "v", false, true);
    schema->add_sort_key_idxes(0);
    schema->add_sort_key_idxes(1);

    // Archived pre-add schema: 1 sort key (k1) + value v.
    constexpr int64_t kArchivedId = 100;
    auto& archived = (*metadata->mutable_historical_schemas())[kArchivedId];
    archived.set_id(kArchivedId);
    archived.set_keys_type(DUP_KEYS);
    archived.set_num_short_key_columns(1);
    archived.set_num_rows_per_row_block(65535);
    add_int_col(&archived, 1, "k1", true, false);
    add_int_col(&archived, 3, "v", false, true);
    archived.add_sort_key_idxes(0);

    // One rowset mapped to the archived (arity-1) schema, carrying a current-arity (2-value) range.
    auto* rs = metadata->add_rowsets();
    rs->set_id(10);
    rs->set_overlapped(false);
    rs->set_num_rows(0);
    rs->set_data_size(0);
    (*metadata->mutable_rowset_to_schema())[10] = kArchivedId;
    {
        auto* range = rs->mutable_range();
        auto* lo = range->mutable_lower_bound();
        *lo->add_values() = make_int_variant_pb(1);
        *lo->add_values() = make_int_variant_pb(10);
        range->set_lower_bound_included(true);
        auto* hi = range->mutable_upper_bound();
        *hi->add_values() = make_int_variant_pb(100);
        *hi->add_values() = make_int_variant_pb(20);
        range->set_upper_bound_included(false);
    }

    auto rowset = std::make_shared<lake::Rowset>(_tablet_mgr.get(), metadata, 0, 0 /* compaction_segment_limit */);
    // Without the fix this returns an arity-mismatch error (archived arity-1 schema vs arity-2 range).
    // With it, get_seek_range decodes the leading value with the archived schema (positions aligned) and
    // projects the arity-2 bound onto that one column using k2's default. k2 is nullable-no-default, so
    // D(k2)=NULL < the non-NULL trailing values (10/20): an old row (p, NULL) is excluded from the lower
    // bound and included under the upper.
    ASSIGN_OR_ABORT(auto seek_range, rowset->get_seek_range());
    ASSERT_TRUE(seek_range.has_value());
    EXPECT_EQ(1u, seek_range->lower().columns());
    EXPECT_FALSE(seek_range->inclusive_lower());
    EXPECT_TRUE(seek_range->inclusive_upper());
}

// Regression: chained metadata-only adds interleaved with reshard can leave a per-rowset range at an
// arity (2) between the rowset's archived schema (1) and the current tablet schema (3). get_seek_range
// must decode it with THIS rowset's own (archived) schema prefix -- so positions align with the rowset's
// segments -- NOT the current schema (whose column positions differ once a key is inserted before value
// columns). It uses the leading (rowset sort-key arity) values and drops the rest.
TEST_F(LakeRowsetTest, test_rowset_range_decodes_with_rowset_schema_not_current) {
    auto add_int_col = [](TabletSchemaPB* s, int uid, const std::string& name, bool is_key, bool nullable) {
        auto* c = s->add_column();
        c->set_unique_id(uid);
        c->set_name(name);
        c->set_type("INT");
        c->set_is_nullable(nullable);
        c->set_is_key(is_key);
        if (!is_key) {
            c->set_aggregation("NONE");
        }
    };

    auto metadata = std::make_shared<TabletMetadata>();
    metadata->set_id(next_id());
    metadata->set_version(1);
    metadata->set_next_rowset_id(1);

    // Current schema: 3 sort keys (k1, k2, k3) + value v -- two trailing adds beyond the original k1.
    auto* schema = metadata->mutable_schema();
    schema->set_id(300);
    schema->set_keys_type(DUP_KEYS);
    schema->set_num_short_key_columns(1);
    schema->set_num_rows_per_row_block(65535);
    add_int_col(schema, 1, "k1", true, false);
    add_int_col(schema, 2, "k2", true, false);
    add_int_col(schema, 3, "k3", true, true);
    add_int_col(schema, 4, "v", false, true);
    schema->mutable_column(1)->set_default_value("0"); // k2 added with a const default
    schema->add_sort_key_idxes(0);
    schema->add_sort_key_idxes(1);
    schema->add_sort_key_idxes(2);

    // Archived original schema: 1 sort key (k1) + value v.
    constexpr int64_t kArchivedId = 100;
    auto& archived = (*metadata->mutable_historical_schemas())[kArchivedId];
    archived.set_id(kArchivedId);
    archived.set_keys_type(DUP_KEYS);
    archived.set_num_short_key_columns(1);
    archived.set_num_rows_per_row_block(65535);
    add_int_col(&archived, 1, "k1", true, false);
    add_int_col(&archived, 4, "v", false, true);
    archived.add_sort_key_idxes(0);

    // A rowset mapped to the archived (arity-1) schema, carrying an INTERMEDIATE-arity (2-value) range
    // as a reshard between the two adds would stamp.
    auto* rs = metadata->add_rowsets();
    rs->set_id(10);
    rs->set_overlapped(false);
    rs->set_num_rows(0);
    rs->set_data_size(0);
    (*metadata->mutable_rowset_to_schema())[10] = kArchivedId;
    {
        auto* range = rs->mutable_range();
        auto* lo = range->mutable_lower_bound();
        *lo->add_values() = make_int_variant_pb(1);
        *lo->add_values() = make_int_variant_pb(10);
        range->set_lower_bound_included(true);
        auto* hi = range->mutable_upper_bound();
        *hi->add_values() = make_int_variant_pb(100);
        *hi->add_values() = make_int_variant_pb(20);
        range->set_upper_bound_included(false);
    }

    auto rowset = std::make_shared<lake::Rowset>(_tablet_mgr.get(), metadata, 0, 0 /* compaction_segment_limit */);
    // Decodes the leading value with the rowset's archived schema (arity 1) -- positions aligned with the
    // segment -- and projects the arity-2 bound onto that column using k2's const default D=0 (from the
    // current schema). D=0 < the trailing values (10/20), so lower drops to exclusive and upper to
    // inclusive. The current (arity-3) schema is used only for the projection defaults, never for positions.
    ASSIGN_OR_ABORT(auto seek_range, rowset->get_seek_range());
    ASSERT_TRUE(seek_range.has_value());
    EXPECT_EQ(1u, seek_range->lower().columns());
    EXPECT_FALSE(seek_range->inclusive_lower());
    EXPECT_TRUE(seek_range->inclusive_upper());
}

// After a metadata-only trailing sort-key add on a range-distributed tablet, old rowsets keep their archived (arity-1)
// schema while the tablet range is in the current (arity-2) sort key, so every read of them decodes a wider bound and
// needs the current schema. The Rowsets of one get_rowsets() call must look that schema up in GlobalTabletSchemaMap
// once in all, not once per rowset or per read: the map picks its lock by schema id, so every tablet of the table
// shares the lock, and each lookup compares the unique ids of all columns. A conflicting cache entry makes every
// lookup build a new TabletSchema, so the rowsets share one current schema only if it was looked up once.
TEST_F(LakeRowsetTest, test_seek_range_looks_up_current_schema_once) {
    auto add_int_col = [](TabletSchemaPB* s, int uid, const std::string& name, bool is_key, bool nullable) {
        auto* c = s->add_column();
        c->set_unique_id(uid);
        c->set_name(name);
        c->set_type("INT");
        c->set_is_nullable(nullable);
        c->set_is_key(is_key);
        if (!is_key) {
            c->set_aggregation("NONE");
        }
    };

    auto metadata = std::make_shared<TabletMetadata>();
    metadata->set_id(next_id());
    metadata->set_version(1);
    metadata->set_next_rowset_id(1);

    // Current schema: sort key (k1, k2), k2 the trailing added key (nullable, no default) + value v.
    auto* schema = metadata->mutable_schema();
    schema->set_id(next_id());
    schema->set_keys_type(DUP_KEYS);
    schema->set_num_short_key_columns(1);
    schema->set_num_rows_per_row_block(65535);
    add_int_col(schema, 1, "k1", true, false);
    add_int_col(schema, 2, "k2", true, true);
    add_int_col(schema, 3, "v", false, true);
    schema->add_sort_key_idxes(0);
    schema->add_sort_key_idxes(1);

    // Archived pre-add schema: sort key (k1) + value v.
    const int64_t archived_id = next_id();
    auto& archived = (*metadata->mutable_historical_schemas())[archived_id];
    archived.set_id(archived_id);
    archived.set_keys_type(DUP_KEYS);
    archived.set_num_short_key_columns(1);
    archived.set_num_rows_per_row_block(65535);
    add_int_col(&archived, 1, "k1", true, false);
    add_int_col(&archived, 3, "v", false, true);
    archived.add_sort_key_idxes(0);

    // Three old rowsets without a range of their own, so reads use the tablet range.
    for (uint32_t id = 10; id < 13; ++id) {
        auto* rs = metadata->add_rowsets();
        rs->set_id(id);
        rs->set_overlapped(false);
        rs->set_num_rows(0);
        rs->set_data_size(0);
        (*metadata->mutable_rowset_to_schema())[id] = archived_id;
    }
    {
        auto* range = metadata->mutable_range();
        auto* lo = range->mutable_lower_bound();
        *lo->add_values() = make_int_variant_pb(1);
        *lo->add_values() = make_int_variant_pb(10);
        range->set_lower_bound_included(true);
        auto* hi = range->mutable_upper_bound();
        *hi->add_values() = make_int_variant_pb(100);
        *hi->add_values() = make_int_variant_pb(20);
        range->set_upper_bound_included(false);
    }

    // Same id as the current schema, another unique id for k2. While it is alive, GlobalTabletSchemaMap keeps this
    // entry, and every lookup of the current schema builds a new TabletSchema.
    auto conflicting_pb = metadata->schema();
    conflicting_pb.mutable_column(1)->set_unique_id(5);
    auto [conflicting, inserted] = GlobalTabletSchemaMap::Instance()->emplace(conflicting_pb);
    ASSERT_TRUE(inserted);
    auto lookup_1 = GlobalTabletSchemaMap::Instance()->emplace(metadata->schema()).first;
    auto lookup_2 = GlobalTabletSchemaMap::Instance()->emplace(metadata->schema()).first;
    ASSERT_NE(lookup_1.get(), lookup_2.get());

    std::atomic<int> lookups{0};
    SyncPoint::GetInstance()->SetCallBack("CurrentTabletSchemaHolder::get::lookup", [&](void*) { lookups++; });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("CurrentTabletSchemaHolder::get::enter");
        SyncPoint::GetInstance()->ClearCallBack("CurrentTabletSchemaHolder::get::lookup");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    // The bound projected onto k1 with D(k2)=NULL, which is below the trailing values 10/20: lower exclusive,
    // upper inclusive (as in test_rowset_range_larger_arity_decodes_with_rowset_schema_prefix).
    auto is_projected_range = [](const StatusOr<std::optional<SeekRange>>& seek_range) {
        return seek_range.ok() && seek_range->has_value() && (*seek_range)->lower().columns() == 1 &&
               !(*seek_range)->inclusive_lower() && (*seek_range)->inclusive_upper();
    };

    RowsetReadOptions rs_opts;
    OlapReaderStatistics stats;
    rs_opts.stats = &stats;
    rs_opts.tablet_schema = TabletSchema::create(metadata->schema());
    auto input_schema = ChunkHelper::convert_schema(rs_opts.tablet_schema, std::vector<ColumnId>{0});

    auto rowsets = Rowset::get_rowsets(_tablet_mgr.get(), metadata);
    ASSERT_EQ(3, rowsets.size());
    for (const auto& rowset : rowsets) {
        for (int i = 0; i < 2; i++) {
            EXPECT_TRUE(is_projected_range(rowset->get_seek_range()));
        }
        // Rowset::read() decodes the same range. It fails without the current schema, so success shows it was used.
        ASSIGN_OR_ABORT(auto iters, rowset->read(input_schema, rs_opts));
        EXPECT_TRUE(iters.empty()); // the rowset has no segments
    }
    EXPECT_EQ(1, lookups.load());
    // -fno-access-control: all three Rowsets hold the one schema that lookup returned. It was built from the tablet's
    // schema, not taken from the conflicting entry.
    const TabletSchema* current = rowsets[0]->_current_tablet_schema->get().get();
    ASSERT_NE(nullptr, current);
    for (const auto& rowset : rowsets) {
        EXPECT_EQ(current, rowset->_current_tablet_schema->get().get());
    }
    EXPECT_NE(conflicting.get(), current);
    EXPECT_EQ(metadata->schema().id(), current->id());
    EXPECT_EQ(2, current->column(1).unique_id());
    EXPECT_EQ(1, lookups.load());

    // A Rowset built on its own has a holder of its own: its first wider decode is a lookup more, and returns
    // another object.
    auto standalone = std::make_shared<lake::Rowset>(_tablet_mgr.get(), metadata, 0, 0 /* compaction_segment_limit */);
    EXPECT_TRUE(is_projected_range(standalone->get_seek_range()));
    EXPECT_EQ(2, lookups.load());
    EXPECT_NE(current, standalone->_current_tablet_schema->get().get());

    // Split readers share Rowsets: concurrent first reads of the Rowsets of a new get_rowsets() call still look the
    // schema up once. The lookup waits until every reader has entered the shared holder, so all of them call it while
    // the first one is still initializing it.
    constexpr int kReaders = 8;
    auto shared_rowsets = Rowset::get_rowsets(_tablet_mgr.get(), metadata);
    const CurrentTabletSchemaHolder* shared_holder = shared_rowsets[0]->_current_tablet_schema.get();
    ASSERT_NE(nullptr, shared_holder);
    for (const auto& rowset : shared_rowsets) {
        ASSERT_EQ(shared_holder, rowset->_current_tablet_schema.get());
    }
    lookups = 0;
    std::atomic<int> entered{0};
    std::atomic<bool> all_entered_during_lookup{false};
    SyncPoint::GetInstance()->SetCallBack("CurrentTabletSchemaHolder::get::enter", [&](void* holder) {
        if (holder == shared_holder) {
            entered++;
        }
    });
    SyncPoint::GetInstance()->SetCallBack("CurrentTabletSchemaHolder::get::lookup", [&](void*) {
        lookups++;
        auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
        while (entered.load() < kReaders && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        all_entered_during_lookup = entered.load() == kReaders;
    });
    std::atomic<int> wrong_ranges{0};
    std::vector<std::thread> readers;
    for (int i = 0; i < kReaders; i++) {
        readers.emplace_back([&, i]() {
            if (!is_projected_range(shared_rowsets[i % shared_rowsets.size()]->get_seek_range())) {
                wrong_ranges++;
            }
        });
    }
    for (auto& reader : readers) {
        reader.join();
    }
    // The callbacks refer to locals of this block; drop them before they go away.
    SyncPoint::GetInstance()->ClearCallBack("CurrentTabletSchemaHolder::get::enter");
    SyncPoint::GetInstance()->ClearCallBack("CurrentTabletSchemaHolder::get::lookup");
    EXPECT_TRUE(all_entered_during_lookup.load());
    EXPECT_EQ(0, wrong_ranges.load());
    EXPECT_EQ(1, lookups.load());
}

// A rowset written with the current sort key decodes the tablet range exactly, which never reads the current
// schema, so its reads must not look the current schema up at all: neither through the holder nor in
// GlobalTabletSchemaMap directly.
TEST_F(LakeRowsetTest, test_seek_range_exact_arity_skips_current_schema_lookup) {
    create_rowsets_for_testing();
    set_tablet_range_int(_tablet_metadata.get(), 10, true, 12, false);
    set_rowset_shared_segments(_tablet_metadata->mutable_rowsets(0), true);

    std::atomic<int> lookups{0};
    std::atomic<int> map_lookups{0};
    SyncPoint::GetInstance()->SetCallBack("CurrentTabletSchemaHolder::get::lookup", [&](void*) { lookups++; });
    // Runs for every lookup that finds the schema id in the map.
    SyncPoint::GetInstance()->SetCallBack("TabletSchemaMap::emplace:check_unique_id", [&](void*) { map_lookups++; });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("CurrentTabletSchemaHolder::get::lookup");
        SyncPoint::GetInstance()->ClearCallBack("TabletSchemaMap::emplace:check_unique_id");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    auto rowset =
            std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0, 0 /* compaction_segment_limit */);
    // The constructor looked the rowset schema up, and the Rowset now holds that schema, which is the current one: a
    // lookup of the current schema while decoding would find it in the map and be counted.
    map_lookups = 0;
    for (int i = 0; i < 2; i++) {
        ASSIGN_OR_ABORT(auto seek_range, rowset->get_seek_range(nullptr));
        ASSERT_TRUE(seek_range.has_value());
    }
    EXPECT_EQ(0, map_lookups.load());

    RowsetReadOptions rs_opts;
    OlapReaderStatistics stats;
    rs_opts.stats = &stats;
    rs_opts.tablet_schema = std::make_shared<const TabletSchema>(_tablet_metadata->schema());
    auto input_schema = ChunkHelper::convert_schema(_tablet_schema, std::vector<ColumnId>{0});
    for (int i = 0; i < 2; i++) {
        ASSIGN_OR_ABORT(auto iters, rowset->read(input_schema, rs_opts));
        // The tablet range [10, 12) still prunes: each of the 3 segments keeps keys {10, 11}.
        EXPECT_EQ(3 * 2, count_rows_from_iters(iters));
    }
    EXPECT_EQ(0, lookups.load());
}

// get_seek_range() returns before it needs the current schema when neither a rowset nor its tablet has a range (every
// hash-distributed tablet), so no Rowset of such a rowset may allocate a CurrentTabletSchemaHolder, however it is
// built. A Rowset that can decode a range has one, and the Rowsets of one get_rowsets() call share it.
TEST_F(LakeRowsetTest, test_current_schema_holder_only_where_a_range_can_be_decoded) {
    create_rowsets_for_testing();
    // Rowsets 1 and 2 reuse rowset 0's segments, so that one get_rowsets() call can build Rowsets with and without a
    // range. They are added before any Rowset exists, since a Rowset points into the metadata's rowset list.
    for (uint32_t id = 2; id <= 3; ++id) {
        auto* rowset = _tablet_metadata->add_rowsets();
        rowset->CopyFrom(_tablet_metadata->rowsets(0));
        rowset->set_id(id);
    }
    ASSERT_FALSE(_tablet_metadata->has_range());

    // [0, 3): get_rowsets(); then, for each rowset i, the standalone Rowset at 3 + 2 * i and the segment-range Rowset
    // at 4 + 2 * i.
    auto build_all = [&]() {
        std::vector<RowsetPtr> rowsets = Rowset::get_rowsets(_tablet_mgr.get(), _tablet_metadata);
        for (int i = 0; i < 3; ++i) {
            rowsets.emplace_back(std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, i,
                                                                0 /* compaction_segment_limit */));
            rowsets.emplace_back(std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, i,
                                                                0 /* segment_start */, 1 /* segment_end */));
        }
        return rowsets;
    };

    // No range anywhere: no holder, and no seek range to decode.
    {
        auto rowsets = build_all();
        ASSERT_EQ(9, rowsets.size());
        for (const auto& rowset : rowsets) {
            EXPECT_EQ(nullptr, rowset->_current_tablet_schema);
            ASSIGN_OR_ABORT(auto seek_range, rowset->get_seek_range(nullptr));
            EXPECT_FALSE(seek_range.has_value());
        }
    }

    // Only rowset 1 has a range: only its Rowsets have a holder. get_rowsets() creates the holder at rowset 1, and
    // rowset 2, built after it, drops it.
    set_rowset_range_int(_tablet_metadata->mutable_rowsets(1), 10, true, 12, false);
    {
        auto rowsets = build_all();
        for (int i = 0; i < 3; ++i) {
            SCOPED_TRACE(i);
            EXPECT_EQ(i == 1, rowsets[i]->_current_tablet_schema != nullptr);
            EXPECT_EQ(i == 1, rowsets[3 + 2 * i]->_current_tablet_schema != nullptr);
            EXPECT_EQ(i == 1, rowsets[4 + 2 * i]->_current_tablet_schema != nullptr);
        }
        ASSIGN_OR_ABORT(auto seek_range, rowsets[1]->get_seek_range(nullptr));
        EXPECT_TRUE(seek_range.has_value());
    }

    // The tablet has a range: every Rowset has a holder, and the Rowsets of one get_rowsets() call share it.
    _tablet_metadata->mutable_rowsets(1)->clear_range();
    set_tablet_range_int(_tablet_metadata.get(), 10, true, 12, false);
    {
        auto rowsets = build_all();
        for (const auto& rowset : rowsets) {
            EXPECT_NE(nullptr, rowset->_current_tablet_schema);
        }
        EXPECT_EQ(rowsets[0]->_current_tablet_schema, rowsets[1]->_current_tablet_schema);
        EXPECT_EQ(rowsets[0]->_current_tablet_schema, rowsets[2]->_current_tablet_schema);
        EXPECT_NE(rowsets[0]->_current_tablet_schema, rowsets[3]->_current_tablet_schema);
    }

    // A primary-key tablet whose sort key is not the primary key: get_seek_range() reads it without a seek range, so
    // even with the tablet range no Rowset has a holder. A new schema id keeps the map from returning the cached
    // duplicate-key schema, whose column unique ids are the same.
    auto* pk_schema = _tablet_metadata->mutable_schema();
    pk_schema->set_id(next_id());
    pk_schema->set_keys_type(PRIMARY_KEYS);
    pk_schema->clear_sort_key_idxes();
    pk_schema->add_sort_key_idxes(1);
    {
        auto rowsets = build_all();
        for (const auto& rowset : rowsets) {
            ASSERT_TRUE(rowset->tablet_schema()->has_separate_sort_key());
            EXPECT_EQ(nullptr, rowset->_current_tablet_schema);
            ASSIGN_OR_ABORT(auto seek_range, rowset->get_seek_range(nullptr));
            EXPECT_FALSE(seek_range.has_value());
        }
    }
}

TEST_F(LakeRowsetTest, test_tablet_range_pb_invalid_bounds) {
    create_rowsets_for_testing();
    auto* rs_meta = _tablet_metadata->mutable_rowsets(0);
    set_rowset_shared_segments(rs_meta, true);

    RowsetReadOptions rs_opts;
    OlapReaderStatistics stats;
    rs_opts.stats = &stats;
    rs_opts.tablet_schema = std::make_shared<const TabletSchema>(_tablet_metadata->schema());
    auto input_schema = ChunkHelper::convert_schema(_tablet_schema, std::vector<ColumnId>{0});

    // 1) Missing type.
    {
        auto* range = _tablet_metadata->mutable_range();
        range->Clear();
        auto* lb = range->mutable_lower_bound();
        auto* v = lb->add_values();
        v->set_value("10");
        auto rowset = std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0,
                                                     0 /* compaction_segment_limit */);
        auto res = rowset->read(input_schema, rs_opts);
        ASSERT_FALSE(res.ok());
        ASSERT_TRUE(res.status().is_corruption());
    }

    // 2) Missing value.
    {
        auto* range = _tablet_metadata->mutable_range();
        range->Clear();
        auto* lb = range->mutable_lower_bound();
        auto* v = lb->add_values();
        *v->mutable_type() = TYPE_INT_DESC.to_protobuf();
        auto rowset = std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0,
                                                     0 /* compaction_segment_limit */);
        auto res = rowset->read(input_schema, rs_opts);
        ASSERT_FALSE(res.ok());
        ASSERT_TRUE(res.status().is_corruption());
    }

    // 3) Tuple size exceeds sort key size.
    {
        auto* range = _tablet_metadata->mutable_range();
        range->Clear();
        auto* lb = range->mutable_lower_bound();
        *lb->add_values() = make_int_variant_pb(1);
        *lb->add_values() = make_int_variant_pb(2); // sort key size is 1 in this test schema
        auto rowset = std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0,
                                                     0 /* compaction_segment_limit */);
        auto res = rowset->read(input_schema, rs_opts);
        ASSERT_FALSE(res.ok());
        ASSERT_TRUE(res.status().is_corruption());
    }
}

TEST_F(LakeRowsetTest, test_tablet_range_missing_does_not_prune) {
    create_rowsets_for_testing();
    auto* rs_meta = _tablet_metadata->mutable_rowsets(0);
    set_rowset_shared_segments(rs_meta, true);
    _tablet_metadata->clear_range();

    auto rowset =
            std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0, 0 /* compaction_segment_limit */);
    RowsetReadOptions rs_opts;
    OlapReaderStatistics stats;
    rs_opts.stats = &stats;
    rs_opts.tablet_schema = std::make_shared<const TabletSchema>(_tablet_metadata->schema());
    auto input_schema = ChunkHelper::convert_schema(_tablet_schema, std::vector<ColumnId>{0});
    ASSIGN_OR_ABORT(auto iters, rowset->read(input_schema, rs_opts));
    ASSERT_EQ(count_rows_from_iters(iters), 3 * (22 + 12));
}

TEST_F(LakeRowsetTest, test_tablet_range_multi_column_range_pruning) {
    // Rebuild a tablet with two key columns so that TabletRangePB carries
    // a multi-column range and Rowset / SegmentIterator must honor it.
    _tablet_metadata = generate_simple_tablet_metadata(PRIMARY_KEYS);
    _tablet_metadata->set_id(next_id());
    _tablet_metadata->set_version(1);
    _tablet_metadata->mutable_schema()->set_id(next_id());

    auto* schema_pb = _tablet_metadata->mutable_schema();
    schema_pb->clear_column();

    // Key columns: (c0 INT, c1 INT), plus one non-key column.
    {
        auto* c0 = schema_pb->add_column();
        c0->set_unique_id(next_id());
        c0->set_name("c0");
        c0->set_type("INT");
        c0->set_is_key(true);
        c0->set_is_nullable(false);
    }
    {
        auto* c1 = schema_pb->add_column();
        c1->set_unique_id(next_id());
        c1->set_name("c1");
        c1->set_type("INT");
        c1->set_is_key(true);
        c1->set_is_nullable(false);
    }
    {
        auto* c2 = schema_pb->add_column();
        c2->set_unique_id(next_id());
        c2->set_name("v");
        c2->set_type("INT");
        c2->set_is_key(false);
        c2->set_is_nullable(false);
    }
    schema_pb->set_num_short_key_columns(2);

    CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    ASSIGN_OR_ABORT(auto tablet, _tablet_mgr->get_tablet(_tablet_metadata->id()));

    int64_t txn_id = next_id();
    ASSIGN_OR_ABORT(auto writer, tablet.new_writer(kHorizontal, txn_id));
    ASSERT_OK(writer->open());

    auto tablet_schema = TabletSchema::create(_tablet_metadata->schema());
    auto schema = std::make_shared<Schema>(ChunkHelper::convert_schema(tablet_schema));
    auto c0 = Int32Column::create();
    auto c1 = Int32Column::create();
    auto v = Int32Column::create();

    // Insert a small grid of (c0, c1) pairs:
    //   (0,0), (0,1), (0,2),
    //   (1,0), (1,1), (1,2),
    //   (2,0), (2,1), (2,2)
    for (int k0 = 0; k0 < 3; ++k0) {
        for (int k1 = 0; k1 < 3; ++k1) {
            c0->append(k0);
            c1->append(k1);
            v->append(k0 * 10 + k1);
        }
    }

    Chunk chunk({c0, c1, v}, schema);
    ASSERT_OK(writer->write(chunk));
    ASSERT_OK(writer->finish());
    auto files = writer->segments();
    writer->close();

    // Build rowset metadata for the written segment.
    _tablet_metadata->set_version(2);
    auto* rowset = _tablet_metadata->add_rowsets();
    rowset->set_overlapped(true);
    rowset->set_id(1);
    for (auto& file : files) {
        rowset->add_segment_metas()->set_filename(std::move(file.path));
    }
    set_rowset_shared_segments(rowset, true);

    // Set tablet range: [ (1,1), (2,2) ) (closed-open).
    auto* range = _tablet_metadata->mutable_range();
    range->Clear();
    {
        auto* lb = range->mutable_lower_bound();
        *lb->add_values() = make_int_variant_pb(1);
        *lb->add_values() = make_int_variant_pb(1);
        range->set_lower_bound_included(true);
    }
    {
        auto* ub = range->mutable_upper_bound();
        *ub->add_values() = make_int_variant_pb(2);
        *ub->add_values() = make_int_variant_pb(2);
        range->set_upper_bound_included(false);
    }

    auto rowset_obj =
            std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0, 0 /* compaction_segment_limit */);
    RowsetReadOptions rs_opts;
    OlapReaderStatistics stats;
    rs_opts.stats = &stats;
    rs_opts.tablet_schema = std::make_shared<const TabletSchema>(_tablet_metadata->schema());

    // Read both key columns so that we can assert the effective key range.
    auto input_schema = ChunkHelper::convert_schema(tablet_schema, std::vector<ColumnId>{0, 1});
    ASSIGN_OR_ABORT(auto iters, rowset_obj->read(input_schema, rs_opts));

    size_t rows = 0;
    for (const auto& it : iters) {
        ASSERT_OK(it->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS));
        ASSERT_OK(it->init_output_schema(std::unordered_set<uint32_t>()));
        auto out_chunk = ChunkFactory::new_chunk(it->schema(), 16);
        while (true) {
            out_chunk->reset();
            auto st = it->get_next(out_chunk.get());
            if (st.is_end_of_file()) {
                break;
            }
            ASSERT_OK(st);
            auto kc0 = down_cast<const Int32Column*>(out_chunk->get_column_raw_ptr_by_index(0));
            auto kc1 = down_cast<const Int32Column*>(out_chunk->get_column_raw_ptr_by_index(1));
            for (int i = 0; i < out_chunk->num_rows(); ++i) {
                int v0 = kc0->get_data()[i];
                int v1 = kc1->get_data()[i];
                ASSERT_GE(v0, 1);
                ASSERT_LE(v0, 2);
                if (v0 == 1) {
                    ASSERT_GE(v1, 1);
                }
                if (v0 == 2) {
                    ASSERT_LE(v1, 2);
                }
            }
            rows += out_chunk->num_rows();
        }
    }

    // The valid pairs within [ (1,1), (2,2) ) are:
    //   (1,1), (1,2), (2,0), (2,1) => 4 rows.
    ASSERT_EQ(rows, 4);
}

TEST_F(LakeRowsetTest, test_tablet_range_char_type_parsed_as_varchar) {
    // Build a new tablet whose sort key column type is CHAR so that Rowset::_get_tablet_range() will
    // take the TYPE_CHAR parsing branch.
    auto tablet_meta = generate_simple_tablet_metadata(DUP_KEYS);
    tablet_meta->set_id(next_id());
    tablet_meta->set_version(1);
    tablet_meta->mutable_schema()->set_id(next_id());

    auto* schema_pb = tablet_meta->mutable_schema();
    ASSERT_GE(schema_pb->column_size(), 1);
    auto* c0 = schema_pb->mutable_column(0);
    c0->set_type("CHAR");
    c0->set_length(20);
    c0->set_index_length(20);

    CHECK_OK(_tablet_mgr->put_tablet_metadata(*tablet_meta));
    ASSIGN_OR_ABORT(auto tablet, _tablet_mgr->get_tablet(tablet_meta->id()));

    int64_t txn_id = next_id();
    ASSIGN_OR_ABORT(auto writer, tablet.new_writer(kHorizontal, txn_id));
    ASSERT_OK(writer->open());

    auto tablet_schema = TabletSchema::create(tablet_meta->schema());
    auto schema = std::make_shared<Schema>(ChunkHelper::convert_schema(tablet_schema));
    auto col0 = BinaryColumn::create();
    auto col1 = Int32Column::create();
    std::vector<std::string> keys = {"aa", "bb", "cc", "dd"};
    for (int i = 0; i < keys.size(); i++) {
        col0->append(Slice(keys[i]));
        col1->append(i);
    }
    Chunk chunk({std::move(col0), std::move(col1)}, schema);
    ASSERT_OK(writer->write(chunk));
    ASSERT_OK(writer->finish());
    auto files = writer->segments();
    writer->close();

    // Build rowset metadata for the written segment.
    tablet_meta->set_version(2);
    auto* rowset = tablet_meta->add_rowsets();
    rowset->set_overlapped(true);
    rowset->set_id(1);
    for (auto& file : files) {
        rowset->add_segment_metas()->set_filename(std::move(file.path));
    }
    set_rowset_shared_segments(rowset, true);

    // Set tablet range: [bb, cc) (closed-open) with VariantPB type = CHAR.
    auto* range = tablet_meta->mutable_range();
    range->Clear();
    {
        auto* lb = range->mutable_lower_bound();
        auto* v = lb->add_values();
        TypeDescriptor td = TypeDescriptor::create_char_type(20);
        *v->mutable_type() = td.to_protobuf();
        v->set_value("bb");
        range->set_lower_bound_included(true);
    }
    {
        auto* ub = range->mutable_upper_bound();
        auto* v = ub->add_values();
        TypeDescriptor td = TypeDescriptor::create_char_type(20);
        *v->mutable_type() = td.to_protobuf();
        v->set_value("cc");
        range->set_upper_bound_included(false);
    }

    auto rowset_obj =
            std::make_shared<lake::Rowset>(_tablet_mgr.get(), tablet_meta, 0, 0 /* compaction_segment_limit */);
    RowsetReadOptions rs_opts;
    OlapReaderStatistics stats;
    rs_opts.stats = &stats;
    rs_opts.tablet_schema = std::make_shared<const TabletSchema>(tablet_meta->schema());
    auto input_schema = ChunkHelper::convert_schema(tablet_schema, std::vector<ColumnId>{0});
    ASSIGN_OR_ABORT(auto iters, rowset_obj->read(input_schema, rs_opts));
    // Keys are {"aa","bb","cc","dd"}, with [bb, cc) we only keep "bb".
    ASSERT_EQ(count_rows_from_iters(iters), 1);
}

TEST_F(LakeRowsetTest, test_get_each_segment_iterator_respects_tablet_range) {
    create_rowsets_for_testing();
    auto* rs_meta = _tablet_metadata->mutable_rowsets(0);
    set_rowset_shared_segments(rs_meta, true);

    // Apply tablet range [10, 12) and verify per-segment iterators see only keys in range.
    set_tablet_range_int(_tablet_metadata.get(), 10, true, 12, false);

    auto rowset =
            std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0, 0 /* compaction_segment_limit */);
    OlapReaderStatistics stats;
    auto input_schema = ChunkHelper::convert_schema(_tablet_schema, std::vector<ColumnId>{0});
    ASSIGN_OR_ABORT(auto seg_iters, rowset->get_each_segment_iterator(input_schema, false /*file_data_cache*/, &stats));

    // Each of the 3 segments contributes keys 10, 11.
    ASSERT_EQ(count_rows_from_iters(seg_iters), 3 * 2);
}

TEST_F(LakeRowsetTest, test_get_each_segment_iterator_with_delvec_respects_tablet_range) {
    create_rowsets_for_testing();
    auto* rs_meta = _tablet_metadata->mutable_rowsets(0);
    set_rowset_shared_segments(rs_meta, true);

    // Apply tablet range [10, 12) and verify delvec-aware per-segment iterators
    // see only keys in range.
    set_tablet_range_int(_tablet_metadata.get(), 10, true, 12, false);

    auto rowset =
            std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0, 0 /* compaction_segment_limit */);
    OlapReaderStatistics stats;
    auto input_schema = ChunkHelper::convert_schema(_tablet_schema, std::vector<ColumnId>{0});
    ASSIGN_OR_ABORT(auto seg_iters, rowset->get_each_segment_iterator_with_delvec(input_schema, 1, nullptr, &stats));

    ASSERT_EQ(count_rows_from_iters(seg_iters), 3 * 2);
}

// Primary key apply passes pk_vector_chunk_size to get_each_segment_iterator: a positive chunk size caps the rows
// of every get_next(), and 0 keeps the SegmentReadOptions default.
TEST_F(LakeRowsetTest, test_get_each_segment_iterator_chunk_size) {
    create_rowsets_for_testing();
    auto rowset =
            std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0, 0 /* compaction_segment_limit */);
    auto input_schema = ChunkHelper::convert_schema(_tablet_schema, std::vector<ColumnId>{0});
    // Row counts of every get_next() over all segments, in order.
    auto read_batches = [&](size_t chunk_size, std::vector<size_t>* batches) {
        OlapReaderStatistics stats;
        ASSIGN_OR_ABORT(auto iters, rowset->get_each_segment_iterator(input_schema, false, &stats, chunk_size));
        ASSERT_EQ(3u, iters.size());
        for (auto& it : iters) {
            ASSERT_NE(nullptr, it);
            ASSERT_OK(it->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS));
            ASSERT_OK(it->init_output_schema(std::unordered_set<uint32_t>()));
            auto chunk = ChunkFactory::new_chunk(it->schema(), DEFAULT_CHUNK_SIZE);
            while (true) {
                chunk->reset();
                auto st = it->get_next(chunk.get());
                if (st.is_end_of_file()) {
                    break;
                }
                ASSERT_OK(st);
                batches->push_back(chunk->num_rows());
            }
            it->close();
        }
    };

    // Each of the 3 segments holds 22 + 12 = 34 rows, one batch apiece by default.
    std::vector<size_t> default_batches;
    read_batches(0, &default_batches);
    EXPECT_EQ((std::vector<size_t>{34, 34, 34}), default_batches);

    std::vector<size_t> small_batches;
    read_batches(16, &small_batches);
    EXPECT_GE(small_batches.size(), 3u * 3);
    EXPECT_EQ(3u * 34, std::accumulate(small_batches.begin(), small_batches.end(), size_t{0}));
    for (size_t rows : small_batches) {
        EXPECT_LE(rows, 16u);
    }
}

TEST_F(LakeRowsetTest, test_zero_row_segment_positional_iterator_contracts) {
    ASSIGN_OR_ABORT(auto tablet, _tablet_mgr->get_tablet(_tablet_metadata->id()));
    int64_t txn_id = next_id();
    ASSIGN_OR_ABORT(auto writer, tablet.new_writer(kHorizontal, txn_id));
    ASSERT_OK(writer->open());

    auto empty_c0 = Int32Column::create();
    auto empty_c1 = Int32Column::create();
    Chunk empty_chunk({std::move(empty_c0), std::move(empty_c1)}, _schema);
    ASSERT_OK(writer->write(empty_chunk));
    ASSERT_OK(writer->finish());

    std::vector<int> keys{1, 2, 3};
    std::vector<int> values{10, 20, 30};
    auto c0 = Int32Column::create();
    auto c1 = Int32Column::create();
    c0->append_numbers(keys.data(), keys.size() * sizeof(int));
    c1->append_numbers(values.data(), values.size() * sizeof(int));
    Chunk data_chunk({std::move(c0), std::move(c1)}, _schema);
    ASSERT_OK(writer->write(data_chunk));
    ASSERT_OK(writer->finish());
    ASSERT_EQ(2, writer->segments().size());

    auto* rowset_meta = _tablet_metadata->add_rowsets();
    rowset_meta->set_overlapped(true);
    rowset_meta->set_id(next_id());
    rowset_meta->set_num_rows(keys.size());
    for (size_t i = 0; i < writer->segments().size(); ++i) {
        auto* segment_meta = rowset_meta->add_segment_metas();
        segment_meta->set_filename(writer->segments()[i].path);
        segment_meta->set_num_rows(i == 0 ? 0 : keys.size());
        segment_meta->set_segment_idx(i);
        segment_meta->set_shared(true);
    }
    set_tablet_range_int(_tablet_metadata.get(), 1, true, 4, false);
    writer->close();
    _tablet_metadata->set_version(_tablet_metadata->version() + 1);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));

    auto rowset = std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0, 0);
    OlapReaderStatistics stats;
    auto input_schema = ChunkHelper::convert_schema(_tablet_schema, std::vector<ColumnId>{0, 1});

    ASSIGN_OR_ABORT(auto plain_iters, rowset->get_each_segment_iterator(input_schema, false, &stats));
    ASSERT_EQ(plain_iters.size(), 2);
    ASSERT_NE(plain_iters[0], nullptr);
    ASSERT_NE(plain_iters[1], nullptr);
    ASSERT_OK(plain_iters[0]->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS));
    ASSERT_OK(plain_iters[0]->init_output_schema(std::unordered_set<uint32_t>()));
    auto empty_result = ChunkFactory::new_chunk(plain_iters[0]->schema(), 1024);
    EXPECT_TRUE(plain_iters[0]->get_next(empty_result.get()).is_end_of_file());
    EXPECT_EQ(count_rows_from_iters({plain_iters[1]}), keys.size());

    ASSIGN_OR_ABORT(auto delvec_iters, rowset->get_each_segment_iterator_with_delvec(input_schema, 1, nullptr, &stats));
    ASSERT_EQ(delvec_iters.size(), 2);
    EXPECT_EQ(delvec_iters[0], nullptr);
    ASSERT_NE(delvec_iters[1], nullptr);
    EXPECT_EQ(count_rows_from_iters({delvec_iters[1]}), keys.size());

    // The schema-bound overload (flexible partial update reads the reserved-uid __cset__ column through it)
    // plain-read contract: the zero-row segment's slot is a non-null EMPTY iterator, not the EndOfFile
    // hole callers take to mean "this tablet owns no rows of the segment". The sibling segment still
    // yields its rows through the shared tablet range.
    ASSIGN_OR_ABORT(auto schema_iters,
                    rowset->get_each_segment_iterator_with_schema(input_schema, _tablet_schema, false, &stats));
    ASSERT_EQ(schema_iters.size(), 2);
    ASSERT_NE(schema_iters[0], nullptr);
    ASSERT_NE(schema_iters[1], nullptr);
    ASSERT_OK(schema_iters[0]->init_encoded_schema(EMPTY_GLOBAL_DICTMAPS));
    ASSERT_OK(schema_iters[0]->init_output_schema(std::unordered_set<uint32_t>()));
    auto schema_empty_result = ChunkFactory::new_chunk(schema_iters[0]->schema(), 1024);
    EXPECT_TRUE(schema_iters[0]->get_next(schema_empty_result.get()).is_end_of_file());
    EXPECT_EQ(count_rows_from_iters({schema_iters[1]}), keys.size());

    for (auto& iter : plain_iters) {
        iter->close();
    }
    delvec_iters[1]->close();
    for (auto& iter : schema_iters) {
        iter->close();
    }
}

// Test class for segment metadata filter and parallel load with skip_segment_idxs
class LakeRowsetSegmentMetadataFilterTest : public TestBase {
public:
    LakeRowsetSegmentMetadataFilterTest() : TestBase(kTestDirectory) {
        // Create a tablet schema with one INT sort key column
        TabletSchemaPB schema_pb;
        schema_pb.set_keys_type(DUP_KEYS);
        schema_pb.set_num_short_key_columns(1);
        schema_pb.set_id(next_id());

        auto* c0 = schema_pb.add_column();
        c0->set_unique_id(next_id());
        c0->set_name("c0");
        c0->set_type("INT");
        c0->set_is_key(true);
        c0->set_is_nullable(false);

        auto* c1 = schema_pb.add_column();
        c1->set_unique_id(next_id());
        c1->set_name("c1");
        c1->set_type("INT");
        c1->set_is_key(false);
        c1->set_is_nullable(false);
        c1->set_aggregation("NONE");

        // Set sort key column index
        schema_pb.add_sort_key_idxes(0);

        _tablet_metadata = std::make_shared<TabletMetadata>();
        _tablet_metadata->set_id(next_id());
        _tablet_metadata->set_version(1);
        _tablet_metadata->set_cumulative_point(0);
        _tablet_metadata->set_next_rowset_id(1);
        *_tablet_metadata->mutable_schema() = schema_pb;

        _tablet_schema = TabletSchema::create(_tablet_metadata->schema());
        _schema = std::make_shared<Schema>(ChunkHelper::convert_schema(_tablet_schema));
    }

    void SetUp() override {
        clear_and_init_test_dir();
        CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    }

    void TearDown() override { remove_test_dir_ignore_error(); }

    // Create rowsets with segment_metas for testing
    // Creates 3 segments with sort key ranges: [0,10], [20,30], [40,50]
    void create_rowsets_with_segment_metas() {
        ASSIGN_OR_ABORT(auto tablet, _tablet_mgr->get_tablet(_tablet_metadata->id()));
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto writer, tablet.new_writer(kHorizontal, txn_id));
        ASSERT_OK(writer->open());

        // Segment 0: keys [0, 10]
        {
            auto c0 = Int32Column::create();
            auto c1 = Int32Column::create();
            for (int i = 0; i <= 10; i++) {
                c0->append(i);
                c1->append(i * 2);
            }
            Chunk chunk({c0, c1}, _schema);
            ASSERT_OK(writer->write(chunk));
            ASSERT_OK(writer->finish());
        }

        // Segment 1: keys [20, 30]
        {
            auto c0 = Int32Column::create();
            auto c1 = Int32Column::create();
            for (int i = 20; i <= 30; i++) {
                c0->append(i);
                c1->append(i * 2);
            }
            Chunk chunk({c0, c1}, _schema);
            ASSERT_OK(writer->write(chunk));
            ASSERT_OK(writer->finish());
        }

        // Segment 2: keys [40, 50]
        {
            auto c0 = Int32Column::create();
            auto c1 = Int32Column::create();
            for (int i = 40; i <= 50; i++) {
                c0->append(i);
                c1->append(i * 2);
            }
            Chunk chunk({c0, c1}, _schema);
            ASSERT_OK(writer->write(chunk));
            ASSERT_OK(writer->finish());
        }

        const auto& files = writer->segments();
        ASSERT_EQ(3, files.size());

        // Build rowset metadata with segment_metas
        auto* rowset = _tablet_metadata->add_rowsets();
        rowset->set_overlapped(false);
        rowset->set_id(1);
        rowset->set_num_rows(33); // 11 + 11 + 11

        // Add segment_metas with sort_key_min/max
        // Segment 0: [0, 10]
        {
            auto* segment_meta = rowset->add_segment_metas();
            segment_meta->set_filename(files[0].path);
            auto* min_tuple = segment_meta->mutable_deprecated_sort_key_min();
            auto* min_var = min_tuple->add_values();
            *min_var->mutable_type() = TYPE_INT_DESC.to_protobuf();
            min_var->set_value("0");

            auto* max_tuple = segment_meta->mutable_deprecated_sort_key_max();
            auto* max_var = max_tuple->add_values();
            *max_var->mutable_type() = TYPE_INT_DESC.to_protobuf();
            max_var->set_value("10");

            segment_meta->set_num_rows(11);
        }

        // Segment 1: [20, 30]
        {
            auto* segment_meta = rowset->add_segment_metas();
            segment_meta->set_filename(files[1].path);
            auto* min_tuple = segment_meta->mutable_deprecated_sort_key_min();
            auto* min_var = min_tuple->add_values();
            *min_var->mutable_type() = TYPE_INT_DESC.to_protobuf();
            min_var->set_value("20");

            auto* max_tuple = segment_meta->mutable_deprecated_sort_key_max();
            auto* max_var = max_tuple->add_values();
            *max_var->mutable_type() = TYPE_INT_DESC.to_protobuf();
            max_var->set_value("30");

            segment_meta->set_num_rows(11);
        }

        // Segment 2: [40, 50]
        {
            auto* segment_meta = rowset->add_segment_metas();
            segment_meta->set_filename(files[2].path);
            auto* min_tuple = segment_meta->mutable_deprecated_sort_key_min();
            auto* min_var = min_tuple->add_values();
            *min_var->mutable_type() = TYPE_INT_DESC.to_protobuf();
            min_var->set_value("40");

            auto* max_tuple = segment_meta->mutable_deprecated_sort_key_max();
            auto* max_var = max_tuple->add_values();
            *max_var->mutable_type() = TYPE_INT_DESC.to_protobuf();
            max_var->set_value("50");

            segment_meta->set_num_rows(11);
        }

        writer->close();

        _tablet_metadata->set_version(2);
        CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    }

protected:
    constexpr static const char* const kTestDirectory = "test_lake_rowset_segment_metadata_filter";

    std::shared_ptr<TabletMetadata> _tablet_metadata;
    std::shared_ptr<TabletSchema> _tablet_schema;
    std::shared_ptr<Schema> _schema;
};

// Test: Segment metadata filter skips segments based on predicate
TEST_F(LakeRowsetSegmentMetadataFilterTest, test_segment_metadata_filter_skips_segments) {
    create_rowsets_with_segment_metas();

    // Ensure metadata filter is enabled
    ConfigResetGuard<bool> guard(&config::enable_lake_segment_metadata_filter, true);

    auto rowset =
            std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0, 0 /* compaction_segment_limit */);

    RowsetReadOptions rs_opts;
    OlapReaderStatistics stats;
    rs_opts.stats = &stats;
    rs_opts.tablet_schema = _tablet_schema;

    // Create predicate: c0 = 25 (only matches segment 1 with range [20, 30])
    std::unique_ptr<ColumnPredicate> pred(new_column_eq_predicate(get_type_info(TYPE_INT), 0, "25"));
    PredicateAndNode root;
    root.add_child(PredicateColumnNode(pred.get()));
    rs_opts.pred_tree_for_zone_map = PredicateTree::create(std::move(root));

    auto input_schema = ChunkHelper::convert_schema(_tablet_schema, std::vector<ColumnId>{0});
    ASSIGN_OR_ABORT(auto iters, rowset->read(input_schema, rs_opts));

    // Verify stats: 2 segments should be filtered (segment 0 and segment 2)
    ASSERT_EQ(stats.segments_metadata_filtered, 2);
    // Filtered rows = 11 (segment 0) + 11 (segment 2) = 22
    ASSERT_EQ(stats.segment_metadata_filtered, 22);
    // Only 1 segment should be read
    ASSERT_EQ(stats.segments_read_count, 1);
    ASSERT_EQ(stats.phy_segments_count, 1);
}

// Test: Segment metadata filter disabled by config
TEST_F(LakeRowsetSegmentMetadataFilterTest, test_segment_metadata_filter_disabled) {
    create_rowsets_with_segment_metas();

    // Disable metadata filter
    ConfigResetGuard<bool> guard(&config::enable_lake_segment_metadata_filter, false);

    auto rowset =
            std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0, 0 /* compaction_segment_limit */);

    RowsetReadOptions rs_opts;
    OlapReaderStatistics stats;
    rs_opts.stats = &stats;
    rs_opts.tablet_schema = _tablet_schema;

    // Create predicate: c0 = 25
    std::unique_ptr<ColumnPredicate> pred(new_column_eq_predicate(get_type_info(TYPE_INT), 0, "25"));
    PredicateAndNode root;
    root.add_child(PredicateColumnNode(pred.get()));
    rs_opts.pred_tree_for_zone_map = PredicateTree::create(std::move(root));

    auto input_schema = ChunkHelper::convert_schema(_tablet_schema, std::vector<ColumnId>{0});
    ASSIGN_OR_ABORT(auto iters, rowset->read(input_schema, rs_opts));

    // No segments should be filtered when config is disabled
    ASSERT_EQ(stats.segments_metadata_filtered, 0);
    ASSERT_EQ(stats.segment_metadata_filtered, 0);
    // All 3 segments should be read
    ASSERT_EQ(stats.segments_read_count, 3);
    ASSERT_EQ(stats.phy_segments_count, 3);
}

// Test: load_segments with skip_segment_idxs in serial mode
TEST_F(LakeRowsetSegmentMetadataFilterTest, test_load_segments_with_skip_segment_idxs) {
    create_rowsets_with_segment_metas();

    // Disable parallel load to test serial mode
    ConfigResetGuard<bool> guard(&config::enable_load_segment_parallel, false);

    auto rowset =
            std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0, 0 /* compaction_segment_limit */);

    std::vector<lake::Rowset::LoadedSegment> segments;
    SegmentReadOptions seg_options;
    seg_options.lake_io_opts.fill_data_cache = false;
    seg_options.lake_io_opts.fill_metadata_cache = false;

    // Skip segment 1
    std::unordered_set<int> skip_segment_idxs = {1};

    ASSERT_OK(rowset->load_segments(&segments, seg_options, nullptr, &skip_segment_idxs));

    // Should have 3 entries (including nullptr placeholder)
    ASSERT_EQ(segments.size(), 3);

    // Segment 0 should be loaded
    ASSERT_NE(segments[0].segment, nullptr);
    // Segment 1 should be skipped (nullptr)
    ASSERT_EQ(segments[1].segment, nullptr);
    // Segment 2 should be loaded
    ASSERT_NE(segments[2].segment, nullptr);
    // Each loaded slot must record its true metadata position.
    EXPECT_EQ(segments[0].segment_meta_pos, 0);
    EXPECT_EQ(segments[1].segment_meta_pos, 1);
    EXPECT_EQ(segments[2].segment_meta_pos, 2);
}

// Test: load_segments with skip_segment_idxs in parallel mode with index mapping
TEST_F(LakeRowsetSegmentMetadataFilterTest, test_load_segments_parallel_with_skip_segment_idxs) {
    create_rowsets_with_segment_metas();

    // Enable parallel load to test parallel mode with index mapping
    ConfigResetGuard<bool> guard(&config::enable_load_segment_parallel, true);

    auto rowset =
            std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0, 0 /* compaction_segment_limit */);

    std::vector<lake::Rowset::LoadedSegment> segments;
    SegmentReadOptions seg_options;
    seg_options.lake_io_opts.fill_data_cache = false;
    seg_options.lake_io_opts.fill_metadata_cache = false;

    // Skip segment 1
    std::unordered_set<int> skip_segment_idxs = {1};

    ASSERT_OK(rowset->load_segments(&segments, seg_options, nullptr, &skip_segment_idxs));

    // Should have 3 entries with correct index mapping
    ASSERT_EQ(segments.size(), 3);

    // Segment 0 should be loaded at index 0
    ASSERT_NE(segments[0].segment, nullptr);
    // Segment 1 should be skipped (nullptr) at index 1
    ASSERT_EQ(segments[1].segment, nullptr);
    // Segment 2 should be loaded at index 2
    ASSERT_NE(segments[2].segment, nullptr);
    // Index mapping must keep each slot aligned to its metadata position.
    EXPECT_EQ(segments[0].segment_meta_pos, 0);
    EXPECT_EQ(segments[2].segment_meta_pos, 2);
}

// ================================================================================
// Tests for Rowset segment range mode (large rowset split compaction)
// ================================================================================

TEST_F(LakeRowsetTest, test_segment_range_mode_basic) {
    create_rowsets_for_testing();

    // Create a rowset with segment range [0, 2) out of 3 segments
    auto rowset = std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0, 0 /* segment_start */,
                                                 2 /* segment_end */);

    EXPECT_TRUE(rowset->is_segment_range_mode());
    EXPECT_EQ(0, rowset->segment_range_start());
    EXPECT_EQ(2, rowset->segment_range_end());
    EXPECT_EQ(2, rowset->num_segments()); // Only 2 segments in range
}

TEST_F(LakeRowsetTest, test_segment_range_mode_middle_range) {
    create_rowsets_for_testing();

    // Create a rowset with segment range [1, 3) out of 3 segments
    auto rowset = std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0, 1 /* segment_start */,
                                                 3 /* segment_end */);

    EXPECT_TRUE(rowset->is_segment_range_mode());
    EXPECT_EQ(1, rowset->segment_range_start());
    EXPECT_EQ(3, rowset->segment_range_end());
    EXPECT_EQ(2, rowset->num_segments());
}

TEST_F(LakeRowsetTest, test_segment_range_mode_single_segment) {
    create_rowsets_for_testing();

    // Create a rowset with segment range [1, 2) - single segment
    auto rowset = std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0, 1 /* segment_start */,
                                                 2 /* segment_end */);

    EXPECT_TRUE(rowset->is_segment_range_mode());
    EXPECT_EQ(1, rowset->segment_range_start());
    EXPECT_EQ(2, rowset->segment_range_end());
    EXPECT_EQ(1, rowset->num_segments());
}

TEST_F(LakeRowsetTest, test_segment_range_mode_load_segments) {
    create_rowsets_for_testing();

    // Create rowset with segment range [0, 2) out of 3 segments
    auto rowset = std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0, 0 /* segment_start */,
                                                 2 /* segment_end */);

    // Load segments with fill_data_cache = false
    ASSIGN_OR_ABORT(auto segments, rowset->segments(false));
    ASSERT_EQ(2, segments.size()); // Only 2 segments loaded
}

TEST_F(LakeRowsetTest, test_segment_range_mode_vs_normal_mode) {
    create_rowsets_for_testing();

    // Normal mode: all 3 segments
    auto normal_rowset =
            std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0, 0 /* compaction_segment_limit */);
    EXPECT_FALSE(normal_rowset->is_segment_range_mode());
    EXPECT_EQ(3, normal_rowset->num_segments());

    // Segment range mode: 2 segments [0, 2)
    auto range_rowset = std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0, 0 /* segment_start */,
                                                       2 /* segment_end */);
    EXPECT_TRUE(range_rowset->is_segment_range_mode());
    EXPECT_EQ(2, range_rowset->num_segments());

    // Compaction segment limit mode: 1 segment
    auto limit_rowset =
            std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0, 1 /* compaction_segment_limit */);
    EXPECT_FALSE(limit_rowset->is_segment_range_mode());
    EXPECT_TRUE(limit_rowset->partial_segments_compaction());
    EXPECT_EQ(1, limit_rowset->num_segments());
}

TEST_F(LakeRowsetTest, test_segment_range_mode_segment_ids) {
    create_rowsets_for_testing();

    // Create rowset with segment range [1, 3) - segments 1 and 2
    auto rowset = std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0, 1 /* segment_start */,
                                                 3 /* segment_end */);

    ASSIGN_OR_ABORT(auto segments, rowset->segments(false));
    ASSERT_EQ(2, segments.size());

    // Verify segment IDs are correctly set (should be 1 and 2, not 0 and 1)
    // The segment ID is stored in the segment's metadata
    EXPECT_EQ(1, segments[0]->id());
    EXPECT_EQ(2, segments[1]->id());
}

// A segment-range rowset (one subtask of a large rowset split) loads only its own segments, so the footprint its read
// chunk is sized from is theirs, and the rows must be theirs too: the rowset's num_rows() counts every segment, and
// made a row look as many times smaller as the rowset has more segments than the subtask reads -- the chunk that many
// times larger than compaction_memory_limit_per_worker allows.
TEST_F(LakeRowsetTest, test_segment_range_mode_chunk_size_counts_its_own_rows) {
    // Four segments of different sizes. A subtask of the split gets at least two of them; this one reads [1, 3).
    const std::vector<int> segment_rows{10, 20, 4, 26};
    std::vector<std::vector<int>> keys(segment_rows.size());
    int next_key = 0;
    for (size_t i = 0; i < segment_rows.size(); ++i) {
        for (int r = 0; r < segment_rows[i]; ++r) {
            keys[i].push_back(next_key++);
        }
    }
    add_rowset_with_segment_keys(keys, std::vector<bool>(segment_rows.size(), false));
    const int index = _tablet_metadata->rowsets_size() - 1;
    const int64_t total_rows = std::accumulate(segment_rows.begin(), segment_rows.end(), int64_t{0});
    const int64_t slice_rows = segment_rows[1] + segment_rows[2];
    // The rowset's num_rows() counts all four segments.
    _tablet_metadata->mutable_rowsets(index)->set_num_rows(total_rows);
    // Segments 1 and 2 as a rowset of their own, with their own rows; and the same with the rows of all four.
    auto pair_metadata = std::make_shared<TabletMetadata>(*_tablet_metadata);
    auto* pair_meta = pair_metadata->mutable_rowsets(index);
    pair_meta->clear_segment_metas();
    for (int i = 1; i < 3; ++i) {
        pair_meta->add_segment_metas()->CopyFrom(_tablet_metadata->rowsets(index).segment_metas(i));
    }
    pair_meta->set_num_rows(slice_rows);
    auto overcounted_metadata = std::make_shared<TabletMetadata>(*pair_metadata);
    overcounted_metadata->mutable_rowsets(index)->set_num_rows(total_rows);

    auto slice = std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, index, 1 /* segment_start */,
                                                3 /* segment_end */);
    auto pair_rowset =
            std::make_shared<lake::Rowset>(_tablet_mgr.get(), pair_metadata, index, 0 /* compaction_segment_limit */);
    auto overcounted_rowset = std::make_shared<lake::Rowset>(_tablet_mgr.get(), overcounted_metadata, index,
                                                             0 /* compaction_segment_limit */);
    // Two overlapping sources each: the subtask and the rowset of the same two segments merge them the same way.
    ASSERT_EQ(2, slice->num_segments());
    ASSERT_EQ(2, pair_rowset->num_segments());

    const int64_t saved_mem_limit = config::compaction_memory_limit_per_worker;
    DeferOp restore([&]() { config::compaction_memory_limit_per_worker = saved_mem_limit; });
    // Small enough that every chunk below is sized from memory, under the lake_compaction_chunk_size cap.
    config::compaction_memory_limit_per_worker = 16 * 1024;

    auto vertical_chunk_size = [&](const TabletMetadataPtr& metadata, const RowsetPtr& rowset) -> int32_t {
        CompactionTaskContext context(next_id(), metadata->id(), 456, false, false, nullptr);
        VersionedTablet vt(nullptr, metadata);
        VerticalCompactionTask task(vt, {rowset}, &context, _tablet_schema);
        task._hold_input_segments = false;
        // What execute() sets before the first pass.
        task._total_num_rows = rowset->num_rows();
        task._total_input_segs = rowset->is_overlapped() ? rowset->num_segments() : 1;
        auto chunk_size = task.calculate_chunk_size_for_column_group({0, 1});
        EXPECT_TRUE(chunk_size.ok()) << chunk_size.status();
        return chunk_size.ok() ? chunk_size.value() : -1;
    };
    auto horizontal_chunk_size = [&](const TabletMetadataPtr& metadata, const RowsetPtr& rowset) -> int32_t {
        CompactionTaskContext context(next_id(), metadata->id(), 456, false, false, nullptr);
        VersionedTablet vt(nullptr, metadata);
        HorizontalCompactionTask task(vt, {rowset}, &context, _tablet_schema);
        task._hold_input_segments = false;
        auto chunk_size = task.calculate_chunk_size();
        EXPECT_TRUE(chunk_size.ok()) << chunk_size.status();
        return chunk_size.ok() ? chunk_size.value() : -1;
    };

    const int32_t vertical = vertical_chunk_size(pair_metadata, pair_rowset);
    // Sized from memory, and from the rows: more rows over the same bytes give a larger chunk.
    EXPECT_LT(vertical, config::lake_compaction_chunk_size);
    EXPECT_GT(vertical_chunk_size(overcounted_metadata, overcounted_rowset), vertical);
    // The subtask reads the same two segments, so it gets the same chunk, not the one its rowset's rows would give.
    EXPECT_EQ(vertical, vertical_chunk_size(_tablet_metadata, slice));

    const int32_t horizontal = horizontal_chunk_size(pair_metadata, pair_rowset);
    EXPECT_LT(horizontal, config::lake_compaction_chunk_size);
    EXPECT_GT(horizontal_chunk_size(overcounted_metadata, overcounted_rowset), horizontal);
    EXPECT_EQ(horizontal, horizontal_chunk_size(_tablet_metadata, slice));

    // The rows themselves: the subtask counts both of its segments, a rowset read whole keeps counting num_rows().
    ASSIGN_OR_ABORT(auto slice_segments, slice->segments(false));
    EXPECT_EQ(slice_rows, CompactionTask::num_rows_for_chunk_size(*slice, slice_segments));
    ASSIGN_OR_ABORT(auto overcounted_segments, overcounted_rowset->segments(false));
    EXPECT_EQ(total_rows, CompactionTask::num_rows_for_chunk_size(*overcounted_rowset, overcounted_segments));
}

// Regression test for the segment-range "shared() flag" mis-index bug.
//
// Real scenario: a tablet split stamps a PER-SEGMENT `shared` flag on each rowset segment
// (tablet_splitter.cpp). A segment provably contained in the child's key range is private
// (shared=false); a segment that straddles the split boundary keeps shared=true, and at read time
// the child's tablet range MUST be applied to it to drop rows that belong to a sibling tablet
// sharing the same physical file. Non-uniform flags therefore go hand-in-hand with DISTINCT
// per-segment key ranges -- segments with identical ranges would all get the same flag.
//
// A parallel split-compaction sub-task compacts a segment sub-range [start, end): it builds a
// segment-range Rowset (5-arg ctor, as tablet_parallel_compaction_manager::execute_subtask_segment_range
// does) and reads it via Rowset::read (as lake TabletReader::get_segment_iterators does). load_segments
// packs the loaded segments from position 0, so loaded position 0 is metadata segment `start`; the
// buggy gate indexes segment_metas(0) by the loaded position, reading the WRONG segment's flag when
// start > 0.
//
// Child owns key range [100, 200). seg0/seg2 are contained -> private; seg1 straddles 200 (keys >=200
// belong to a sibling) -> shared. Reading sub-range [1,2) loads seg1 at loaded position 0:
//   correct: seg1 is shared -> range applies -> keeps {150,170,190} = 3 rows;
//   bug: reads seg0.shared()==false -> range skipped -> all 6 rows, leaking 210/230/250.
// (The opposite mis-read -- applying the range to a private segment -- is benign on real data: a
//  private segment is provably contained, so it has no out-of-range rows for the range to drop.)
TEST_F(LakeRowsetTest, test_read_range_mode_uses_true_segment_shared_flag) {
    add_rowset_with_segment_keys({{100, 120, 140, 160, 180},      // seg0: contained in [100,200) -> private
                                  {150, 170, 190, 210, 230, 250}, // seg1: straddles 200 -> shared
                                  {110, 130, 150, 170, 190}},     // seg2: contained -> private
                                 {false, true, false});
    set_tablet_range_int(_tablet_metadata.get(), 100, true, 200, false); // child tablet key range [100,200)

    RowsetReadOptions rs_opts;
    OlapReaderStatistics stats;
    rs_opts.stats = &stats;
    rs_opts.tablet_schema = std::make_shared<const TabletSchema>(_tablet_metadata->schema());
    auto input_schema = ChunkHelper::convert_schema(_tablet_schema, std::vector<ColumnId>{0});

    // Segment-range Rowset over [1, 2): metadata segment 1, the shared boundary-straddling segment.
    auto rowset = std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0, 1 /* segment_start */,
                                                 2 /* segment_end */);
    ASSIGN_OR_ABORT(auto iters, rowset->read(input_schema, rs_opts));
    EXPECT_EQ(3, count_rows_from_iters(iters))
            << "segment 1 is shared and straddles the child range; the tablet range must filter its "
               "foreign keys (>=200). The bug reads segment 0's private flag, skips the range, and "
               "leaks 210/230/250 into the output.";
}

// Control: the SAME realistic rowset read in normal (full-rowset) mode, where loaded position ==
// metadata position, must be correct on both buggy and fixed code -- proving the defect is specific
// to segment-range mode.
TEST_F(LakeRowsetTest, test_read_full_mode_non_uniform_shared_flags_control) {
    add_rowset_with_segment_keys({{100, 120, 140, 160, 180},      // seg0: contained -> private (5 rows)
                                  {150, 170, 190, 210, 230, 250}, // seg1: straddles 200 -> shared (3 in range)
                                  {110, 130, 150, 170, 190}},     // seg2: contained -> private (5 rows)
                                 {false, true, false});
    set_tablet_range_int(_tablet_metadata.get(), 100, true, 200, false);

    auto rowset =
            std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0, 0 /* compaction_segment_limit */);
    RowsetReadOptions rs_opts;
    OlapReaderStatistics stats;
    rs_opts.stats = &stats;
    rs_opts.tablet_schema = std::make_shared<const TabletSchema>(_tablet_metadata->schema());
    auto input_schema = ChunkHelper::convert_schema(_tablet_schema, std::vector<ColumnId>{0});
    ASSIGN_OR_ABORT(auto iters, rowset->read(input_schema, rs_opts));
    // seg0 private -> no range -> 5 rows; seg1 shared -> range [100,200) -> {150,170,190} = 3 rows;
    // seg2 private -> no range -> 5 rows. Total = 13.
    EXPECT_EQ(5 + 3 + 5, count_rows_from_iters(iters));
}

// Verify that DeferOp in load_segments waits for all parallel tasks
// before returning on error, preventing use-after-free of captured |this|.
TEST_F(LakeRowsetTest, test_parallel_load_error_waits_all_futures) {
    create_rowsets_for_testing();

    ConfigResetGuard<bool> guard(&config::enable_load_segment_parallel, true);

    std::atomic<int> total_hits{0};

    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([] {
        SyncPoint::GetInstance()->ClearAllCallBacks();
        SyncPoint::GetInstance()->ClearTrace();
        SyncPoint::GetInstance()->DisableProcessing();
    });

    // First call injects error; subsequent calls succeed normally.
    // total_hits >= 2 proves DeferOp waited for all tasks before returning.
    SyncPoint::GetInstance()->SetCallBack("Rowset::load_segments::parallel_load", [&](void* arg) {
        if (total_hits.fetch_add(1) == 0) {
            *static_cast<Status*>(arg) = Status::IOError("injected");
        }
    });

    // Create rowset after config is set (Rowset captures _parallel_load in constructor)
    auto rowset =
            std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0, 0 /* compaction_segment_limit */);

    RowsetReadOptions rs_opts;
    OlapReaderStatistics stats;
    rs_opts.stats = &stats;
    rs_opts.tablet_schema = _tablet_schema;
    auto input_schema = ChunkHelper::convert_schema(_tablet_schema, std::vector<ColumnId>{0});
    auto rs = rowset->read(input_schema, rs_opts);
    ASSERT_FALSE(rs.ok());
    ASSERT_GE(total_hits.load(), 2);
}

// A query scan that is cancelled while it opens a rowset stops before the next segment instead of
// loading every remaining footer, and releases the segments it had already loaded.
TEST_F(LakeRowsetTest, test_read_stops_loading_segments_after_cancel) {
    create_rowsets_for_testing();
    ConfigResetGuard<bool> guard(&config::enable_load_segment_parallel, false);
    auto* cache = _tablet_mgr->metacache();
    cache->prune();

    RuntimeState state;
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([] {
        SyncPoint::GetInstance()->ClearAllCallBacks();
        SyncPoint::GetInstance()->DisableProcessing();
    });
    int loaded = 0;
    SyncPoint::GetInstance()->SetCallBack("Rowset::load_segments::serial_loaded", [&](void*) {
        ++loaded;
        state.set_is_cancelled(true);
    });

    auto rowset = std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0, 0);
    RowsetReadOptions rs_opts;
    OlapReaderStatistics stats;
    rs_opts.stats = &stats;
    rs_opts.tablet_schema = _tablet_schema;
    rs_opts.runtime_state = &state;
    rs_opts.lake_io_opts.fill_metadata_cache = true;
    auto input_schema = ChunkHelper::convert_schema(_tablet_schema, std::vector<ColumnId>{0});
    auto res = rowset->read(input_schema, rs_opts);
    ASSERT_TRUE(res.status().is_cancelled()) << res.status();
    ASSERT_EQ(1, loaded);

    const auto& rs_meta = _tablet_metadata->rowsets(0);
    auto segment_path = [&](int i) {
        return _tablet_mgr->segment_location(_tablet_metadata->id(), rs_meta.segment_metas(i).filename());
    };
    auto first = cache->lookup_segment(MetacacheKey::TEST_from_string(segment_path(0)));
    ASSERT_NE(nullptr, first);
    EXPECT_EQ(nullptr, cache->lookup_segment(MetacacheKey::TEST_from_string(segment_path(1))));
    EXPECT_EQ(nullptr, cache->lookup_segment(MetacacheKey::TEST_from_string(segment_path(2))));
    // Nothing but the cache and this test holds the segment that was loaded before the cancel.
    cache->prune();
    EXPECT_EQ(1, first.use_count());
}

// A cancel that lands during the last segment's IO is caught before the iterators, and so the delete
// vector loads, are created.
TEST_F(LakeRowsetTest, test_read_stops_creating_iterators_after_cancel) {
    create_rowsets_for_testing();
    ConfigResetGuard<bool> guard(&config::enable_load_segment_parallel, false);

    RuntimeState state;
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([] {
        SyncPoint::GetInstance()->ClearAllCallBacks();
        SyncPoint::GetInstance()->DisableProcessing();
    });
    int loaded = 0;
    SyncPoint::GetInstance()->SetCallBack("Rowset::load_segments::serial_loaded", [&](void*) {
        if (++loaded == 3) {
            state.set_is_cancelled(true);
        }
    });

    auto rowset = std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0, 0);
    RowsetReadOptions rs_opts;
    OlapReaderStatistics stats;
    rs_opts.stats = &stats;
    rs_opts.tablet_schema = _tablet_schema;
    rs_opts.runtime_state = &state;
    auto input_schema = ChunkHelper::convert_schema(_tablet_schema, std::vector<ColumnId>{0});
    auto res = rowset->read(input_schema, rs_opts);
    ASSERT_TRUE(res.status().is_cancelled()) << res.status();
    ASSERT_EQ(3, loaded);
    EXPECT_EQ(0, stats.segments_read_count);
}

// Queued parallel load tasks see the cancel and skip their IO; the read still waits for all of them.
TEST_F(LakeRowsetTest, test_parallel_load_stops_after_cancel) {
    create_rowsets_for_testing();
    ConfigResetGuard<bool> guard(&config::enable_load_segment_parallel, true);

    RuntimeState state;
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([] {
        SyncPoint::GetInstance()->ClearAllCallBacks();
        SyncPoint::GetInstance()->DisableProcessing();
    });
    std::atomic<int> started{0};
    SyncPoint::GetInstance()->SetCallBack("Rowset::load_segments::parallel_load", [&](void*) {
        started.fetch_add(1);
        state.set_is_cancelled(true);
    });

    // Rowset captures _parallel_load in its constructor.
    auto rowset = std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0, 0);
    RowsetReadOptions rs_opts;
    OlapReaderStatistics stats;
    rs_opts.stats = &stats;
    rs_opts.tablet_schema = _tablet_schema;
    rs_opts.runtime_state = &state;
    auto input_schema = ChunkHelper::convert_schema(_tablet_schema, std::vector<ColumnId>{0});
    auto res = rowset->read(input_schema, rs_opts);
    ASSERT_TRUE(res.status().is_cancelled()) << res.status();
    ASSERT_GE(started.load(), 1);
    ASSERT_LE(started.load(), 3);
}

// segments() is the prepared-split load path; it honors the flag, and loads normally without one.
TEST_F(LakeRowsetTest, test_segments_stops_after_cancel) {
    create_rowsets_for_testing();
    ConfigResetGuard<bool> guard(&config::enable_load_segment_parallel, false);
    auto* cache = _tablet_mgr->metacache();
    cache->prune();

    auto rowset = std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0, 0);
    LakeIOOptions lake_io_opts{.fill_data_cache = false, .fill_metadata_cache = true};
    std::atomic<bool> cancelled{true};
    auto res = rowset->segments(lake_io_opts, nullptr, &cancelled);
    ASSERT_TRUE(res.status().is_cancelled()) << res.status();
    const auto& rs_meta = _tablet_metadata->rowsets(0);
    for (int i = 0; i < 3; i++) {
        EXPECT_EQ(nullptr, cache->lookup_segment(MetacacheKey::TEST_from_string(_tablet_mgr->segment_location(
                                   _tablet_metadata->id(), rs_meta.segment_metas(i).filename()))));
    }

    cancelled.store(false);
    ASSIGN_OR_ABORT(auto segments, rowset->segments(lake_io_opts, nullptr, &cancelled));
    ASSERT_EQ(3, segments.size());
}

// segments() returns a rowset's segments in metadata order, also when the parallel load runs a refused submit at once,
// ahead of the earlier segments still queued: a caller indexes them by metadata position.
TEST_F(LakeRowsetTest, test_segments_keep_metadata_order_after_refused_submit) {
    create_rowsets_for_testing();
    ConfigResetGuard<bool> guard(&config::enable_load_segment_parallel, true);
    _tablet_mgr->metacache()->prune();
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([] {
        SyncPoint::GetInstance()->ClearAllCallBacks();
        SyncPoint::GetInstance()->DisableProcessing();
    });
    int submits = 0;
    SyncPoint::GetInstance()->SetCallBack("Rowset::load_segments::submit", [&](void* arg) {
        if (++submits == 2) {
            *static_cast<Status*>(arg) = Status::ServiceUnavailable("injected submit refusal");
        }
    });

    // Rowset captures _parallel_load in its constructor.
    auto rowset = std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0, 0);
    LakeIOOptions lake_io_opts{.fill_data_cache = false, .fill_metadata_cache = false};
    ASSIGN_OR_ABORT(auto segments, rowset->segments(lake_io_opts));
    ASSERT_EQ(3, submits);
    const auto& rs_meta = _tablet_metadata->rowsets(0);
    ASSERT_EQ(rs_meta.segment_metas_size(), segments.size());
    for (int i = 0; i < rs_meta.segment_metas_size(); i++) {
        ASSERT_NE(nullptr, segments[i]);
        EXPECT_EQ(_tablet_mgr->segment_location(_tablet_metadata->id(), rs_meta.segment_metas(i).filename()),
                  segments[i]->file_name());
    }
}

// A query that is not cancelled reads exactly what it read before.
TEST_F(LakeRowsetTest, test_read_with_runtime_state_not_cancelled) {
    create_rowsets_for_testing();
    RuntimeState state;
    auto rowset = std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0, 0);
    RowsetReadOptions rs_opts;
    OlapReaderStatistics stats;
    rs_opts.stats = &stats;
    rs_opts.tablet_schema = _tablet_schema;
    rs_opts.runtime_state = &state;
    auto input_schema = ChunkHelper::convert_schema(_tablet_schema, std::vector<ColumnId>{0});
    ASSIGN_OR_ABORT(auto iters, rowset->read(input_schema, rs_opts));
    ASSERT_EQ(count_rows_from_iters(iters), 3 * (22 + 12));
}

// Test: collect_files_in_log collects .vi files for op_write abort
TEST_F(LakeRowsetTest, test_collect_files_in_log_op_write_vi_files) {
    TxnLogPB txn_log;
    txn_log.set_tablet_id(_tablet_metadata->id());
    txn_log.set_txn_id(next_id());

    auto* op_write = txn_log.mutable_op_write();
    op_write->add_dels_meta()->set_name("del1.del");

    // seg1 has two vector indexes, seg2 has one
    auto* meta_seg1 = op_write->mutable_rowset()->add_segment_metas();
    meta_seg1->set_filename("seg1.dat");
    meta_seg1->add_vector_index_ids(100);
    meta_seg1->add_vector_index_ids(200);
    meta_seg1->set_segment_vector_index_uid(_tablet_metadata->id());
    auto* meta_seg2 = op_write->mutable_rowset()->add_segment_metas();
    meta_seg2->set_filename("seg2.dat");
    meta_seg2->add_vector_index_ids(100);
    meta_seg2->set_segment_vector_index_uid(_tablet_metadata->id());

    std::vector<std::string> files_to_delete;
    collect_files_in_log(_tablet_mgr.get(), txn_log, &files_to_delete);

    // Expected: 2 segments + 1 del + 3 vi files = 6
    EXPECT_EQ(files_to_delete.size(), 6);

    // Check .vi files are included
    auto contains = [&](const std::string& substr) {
        return std::any_of(files_to_delete.begin(), files_to_delete.end(),
                           [&](const std::string& f) { return f.find(substr) != std::string::npos; });
    };
    EXPECT_TRUE(contains("seg1.dat"));
    EXPECT_TRUE(contains("seg2.dat"));
    EXPECT_TRUE(contains("del1.del"));
    EXPECT_TRUE(contains(gen_vector_index_filename("seg1.dat", _tablet_metadata->id(), 100)));
    EXPECT_TRUE(contains(gen_vector_index_filename("seg1.dat", _tablet_metadata->id(), 200)));
    EXPECT_TRUE(contains(gen_vector_index_filename("seg2.dat", _tablet_metadata->id(), 100)));
}

// Test: collect_files_in_log collects .vi files only for new segments in op_compaction abort
TEST_F(LakeRowsetTest, test_collect_files_in_log_op_compaction_vi_files) {
    TxnLogPB txn_log;
    txn_log.set_tablet_id(_tablet_metadata->id());
    txn_log.set_txn_id(next_id());

    auto* op_compaction = txn_log.mutable_op_compaction();
    auto* output_rowset = op_compaction->mutable_output_rowset();
    // Partial compaction: segments [reused_a, new_x, new_y, reused_b]
    op_compaction->set_new_segment_offset(1);
    op_compaction->set_new_segment_count(2);

    // All segments have vi tracking via segment_metas
    auto* meta_a = output_rowset->add_segment_metas();
    meta_a->set_filename("reused_a.dat");
    meta_a->add_vector_index_ids(100);
    meta_a->set_segment_vector_index_uid(_tablet_metadata->id());
    auto* meta_x = output_rowset->add_segment_metas();
    meta_x->set_filename("new_x.dat");
    meta_x->add_vector_index_ids(100);
    meta_x->add_vector_index_ids(200);
    meta_x->set_segment_vector_index_uid(_tablet_metadata->id());
    auto* meta_y = output_rowset->add_segment_metas();
    meta_y->set_filename("new_y.dat");
    meta_y->add_vector_index_ids(100);
    meta_y->set_segment_vector_index_uid(_tablet_metadata->id());
    auto* meta_b = output_rowset->add_segment_metas();
    meta_b->set_filename("reused_b.dat");
    meta_b->add_vector_index_ids(100);
    meta_b->set_segment_vector_index_uid(_tablet_metadata->id());

    std::vector<std::string> files_to_delete;
    collect_files_in_log(_tablet_mgr.get(), txn_log, &files_to_delete);

    // Should only delete new segments and their vi files:
    // new_x.dat, new_y.dat, new_x_100.vi, new_x_200.vi, new_y_100.vi = 5
    EXPECT_EQ(files_to_delete.size(), 5);

    auto contains = [&](const std::string& substr) {
        return std::any_of(files_to_delete.begin(), files_to_delete.end(),
                           [&](const std::string& f) { return f.find(substr) != std::string::npos; });
    };
    // New segments and their vi files should be collected
    EXPECT_TRUE(contains("new_x.dat"));
    EXPECT_TRUE(contains("new_y.dat"));
    EXPECT_TRUE(contains(gen_vector_index_filename("new_x.dat", _tablet_metadata->id(), 100)));
    EXPECT_TRUE(contains(gen_vector_index_filename("new_x.dat", _tablet_metadata->id(), 200)));
    EXPECT_TRUE(contains(gen_vector_index_filename("new_y.dat", _tablet_metadata->id(), 100)));

    // Reused segments and their vi files must NOT be collected
    EXPECT_FALSE(contains("reused_a.dat"));
    EXPECT_FALSE(contains("reused_b.dat"));
    EXPECT_FALSE(contains(gen_vector_index_filename("reused_a.dat", _tablet_metadata->id(), 100)));
    EXPECT_FALSE(contains(gen_vector_index_filename("reused_b.dat", _tablet_metadata->id(), 100)));
}

// Test: collect_files_in_log collects .vi files for op_schema_change abort
TEST_F(LakeRowsetTest, test_collect_files_in_log_op_schema_change_vi_files) {
    TxnLogPB txn_log;
    txn_log.set_tablet_id(_tablet_metadata->id());
    txn_log.set_txn_id(next_id());

    auto* op_sc = txn_log.mutable_op_schema_change();
    op_sc->set_linked_segment(false);
    auto* rowset = op_sc->add_rowsets();

    auto* meta_sc1 = rowset->add_segment_metas();
    meta_sc1->set_filename("sc_seg1.dat");
    meta_sc1->add_vector_index_ids(300);
    meta_sc1->set_segment_vector_index_uid(_tablet_metadata->id());
    auto* meta_sc2 = rowset->add_segment_metas();
    meta_sc2->set_filename("sc_seg2.dat");
    meta_sc2->add_vector_index_ids(300);
    meta_sc2->add_vector_index_ids(400);
    meta_sc2->set_segment_vector_index_uid(_tablet_metadata->id());

    std::vector<std::string> files_to_delete;
    collect_files_in_log(_tablet_mgr.get(), txn_log, &files_to_delete);

    // 2 segments + 3 vi files = 5
    EXPECT_EQ(files_to_delete.size(), 5);

    auto contains = [&](const std::string& substr) {
        return std::any_of(files_to_delete.begin(), files_to_delete.end(),
                           [&](const std::string& f) { return f.find(substr) != std::string::npos; });
    };
    EXPECT_TRUE(contains("sc_seg1.dat"));
    EXPECT_TRUE(contains("sc_seg2.dat"));
    EXPECT_TRUE(contains(gen_vector_index_filename("sc_seg1.dat", _tablet_metadata->id(), 300)));
    EXPECT_TRUE(contains(gen_vector_index_filename("sc_seg2.dat", _tablet_metadata->id(), 300)));
    EXPECT_TRUE(contains(gen_vector_index_filename("sc_seg2.dat", _tablet_metadata->id(), 400)));
}

// Test: collect_files_in_log collects .vi files for op_replication abort
TEST_F(LakeRowsetTest, test_collect_files_in_log_op_replication_vi_files) {
    TxnLogPB txn_log;
    txn_log.set_tablet_id(_tablet_metadata->id());
    txn_log.set_txn_id(next_id());

    auto* op_repl = txn_log.mutable_op_replication();
    auto* op_write = op_repl->add_op_writes();
    op_write->add_dels_meta()->set_name("repl_del1.del");

    auto* meta_repl = op_write->mutable_rowset()->add_segment_metas();
    meta_repl->set_filename("repl_seg1.dat");
    meta_repl->add_vector_index_ids(500);
    meta_repl->set_segment_vector_index_uid(_tablet_metadata->id());

    std::vector<std::string> files_to_delete;
    collect_files_in_log(_tablet_mgr.get(), txn_log, &files_to_delete);

    // 1 segment + 1 del + 1 vi file = 3
    EXPECT_EQ(files_to_delete.size(), 3);

    auto contains = [&](const std::string& substr) {
        return std::any_of(files_to_delete.begin(), files_to_delete.end(),
                           [&](const std::string& f) { return f.find(substr) != std::string::npos; });
    };
    EXPECT_TRUE(contains("repl_seg1.dat"));
    EXPECT_TRUE(contains("repl_del1.del"));
    EXPECT_TRUE(contains(gen_vector_index_filename("repl_seg1.dat", _tablet_metadata->id(), 500)));
}

// Test: collect_files_in_log handles empty vector_index_ids gracefully
TEST_F(LakeRowsetTest, test_collect_files_in_log_no_vi_files) {
    TxnLogPB txn_log;
    txn_log.set_tablet_id(_tablet_metadata->id());
    txn_log.set_txn_id(next_id());

    auto* op_write = txn_log.mutable_op_write();
    op_write->mutable_rowset()->add_segment_metas()->set_filename("seg_no_vi.dat");
    // No vector_index_ids in segment_metas

    std::vector<std::string> files_to_delete;
    collect_files_in_log(_tablet_mgr.get(), txn_log, &files_to_delete);

    // Only the segment file, no vi files
    EXPECT_EQ(files_to_delete.size(), 1);
    EXPECT_TRUE(files_to_delete[0].find("seg_no_vi.dat") != std::string::npos);
}

// Test: collect_files_in_log honours the `i < segment_metas_size()` defensive
// guard when segment_metas is partially populated. This can happen during
// rolling upgrade or for rowsets that pre-date precise-vacuum tracking — the
// loop must not walk past the end of the segment_metas array.
TEST_F(LakeRowsetTest, test_collect_files_in_log_partial_segment_metas) {
    TxnLogPB txn_log;
    txn_log.set_tablet_id(_tablet_metadata->id());
    txn_log.set_txn_id(next_id());

    auto* op_write = txn_log.mutable_op_write();

    // Only seg_a has vector_index_ids; seg_b and seg_c do not (e.g., pre-VI rowset).
    auto* meta_a = op_write->mutable_rowset()->add_segment_metas();
    meta_a->set_filename("seg_a.dat");
    meta_a->add_vector_index_ids(100);
    meta_a->add_vector_index_ids(200);
    meta_a->set_segment_vector_index_uid(_tablet_metadata->id());
    op_write->mutable_rowset()->add_segment_metas()->set_filename("seg_b.dat");
    op_write->mutable_rowset()->add_segment_metas()->set_filename("seg_c.dat");

    std::vector<std::string> files_to_delete;
    collect_files_in_log(_tablet_mgr.get(), txn_log, &files_to_delete);

    // 3 segments + 2 vi files (only seg_a has VI tracking) = 5
    EXPECT_EQ(files_to_delete.size(), 5);

    auto contains = [&](const std::string& substr) {
        return std::any_of(files_to_delete.begin(), files_to_delete.end(),
                           [&](const std::string& f) { return f.find(substr) != std::string::npos; });
    };
    EXPECT_TRUE(contains("seg_a.dat"));
    EXPECT_TRUE(contains("seg_b.dat"));
    EXPECT_TRUE(contains("seg_c.dat"));
    EXPECT_TRUE(contains(gen_vector_index_filename("seg_a.dat", _tablet_metadata->id(), 100)));
    EXPECT_TRUE(contains(gen_vector_index_filename("seg_a.dat", _tablet_metadata->id(), 200)));
    // No phantom .vi entries fabricated for seg_b / seg_c which lack metas.
    EXPECT_FALSE(contains("seg_b.dat_"));
    EXPECT_FALSE(contains("seg_c.dat_"));
}

// Test: collect_files_in_log for op_compaction with new_segment_offset / count
// pointing past the segment_metas array. The combined `idx < segments.size()
// && cnt < new_segment_count && idx < segment_metas_size()` guard must not crash
// or fabricate VI filenames for indices without a corresponding segment_meta.
TEST_F(LakeRowsetTest, test_collect_files_in_log_op_compaction_partial_segment_metas) {
    TxnLogPB txn_log;
    txn_log.set_tablet_id(_tablet_metadata->id());
    txn_log.set_txn_id(next_id());

    auto* op_compaction = txn_log.mutable_op_compaction();
    auto* output_rowset = op_compaction->mutable_output_rowset();
    op_compaction->set_new_segment_offset(1);
    op_compaction->set_new_segment_count(2);

    // Only reused.dat has vector_index_ids. new_a.dat and new_b.dat have
    // segment_metas with no vector_index_ids. The op_compaction loop iterates
    // idx=1 (new_a) and idx=2 (new_b) — no .vi filenames should be emitted for
    // either.
    auto* meta_reused = output_rowset->add_segment_metas();
    meta_reused->set_filename("reused.dat");
    meta_reused->add_vector_index_ids(100);
    meta_reused->set_segment_vector_index_uid(_tablet_metadata->id());
    output_rowset->add_segment_metas()->set_filename("new_a.dat");
    output_rowset->add_segment_metas()->set_filename("new_b.dat");

    std::vector<std::string> files_to_delete;
    collect_files_in_log(_tablet_mgr.get(), txn_log, &files_to_delete);

    // Only the two new segments (reused is not part of new_segment_count window).
    // No .vi entries since the new segments don't have segment_metas.
    EXPECT_EQ(files_to_delete.size(), 2);

    auto contains = [&](const std::string& substr) {
        return std::any_of(files_to_delete.begin(), files_to_delete.end(),
                           [&](const std::string& f) { return f.find(substr) != std::string::npos; });
    };
    EXPECT_TRUE(contains("new_a.dat"));
    EXPECT_TRUE(contains("new_b.dat"));
    EXPECT_FALSE(contains("reused.dat"));
    // The one segment_meta entry sits at index 0; the new-segment window starts
    // at idx=1 and never reads segment_metas(0), so no spurious .vi paths.
    EXPECT_FALSE(contains(gen_vector_index_filename("reused.dat", _tablet_metadata->id(), 100)));
}

// Regression: the lake read-options propagation chain must carry has_predicate_above_iterator
// from RowsetReadOptions into SegmentReadOptions. Before the fix, Rowset::read copied ~28 option
// fields but skipped this one, so a shared-data ANN scan with an above-iterator residual saw the
// default (false) and could not apply the configured top-k underfill fallback policy. The non-lake
// Rowset path already copies it (storage/rowset/rowset.cpp).
TEST_F(LakeRowsetTest, test_propagate_has_predicate_above_iterator) {
    create_rowsets_for_testing();

    auto rowset =
            std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0, 0 /* compaction_segment_limit */);
    RowsetReadOptions rs_opts;
    OlapReaderStatistics stats;
    rs_opts.stats = &stats;
    rs_opts.tablet_schema = std::make_shared<const TabletSchema>(_tablet_metadata->schema());
    rs_opts.has_predicate_above_iterator = true;
    auto input_schema = ChunkHelper::convert_schema(_tablet_schema, std::vector<ColumnId>{0});

    bool seen = false;
    bool propagated = false;
    SyncPoint::GetInstance()->EnableProcessing();
    SyncPoint::GetInstance()->SetCallBack("Rowset::read::seg_options", [&](void* arg) {
        auto* seg_options = static_cast<SegmentReadOptions*>(arg);
        seen = true;
        propagated = seg_options->has_predicate_above_iterator;
    });
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("Rowset::read::seg_options");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    ASSIGN_OR_ABORT(auto iters, rowset->read(input_schema, rs_opts));
    ASSERT_TRUE(seen);
    EXPECT_TRUE(propagated);
}

namespace {

// Build a DUP_KEYS schema over two INT columns c0,c1. `num_key_columns` sets the sort-key
// arity (when the PB's sort_key_idxes is empty, TabletSchema falls the sort key back to the
// key columns): 1 -> sort key (c0); 2 -> sort key (c0,c1). The column unique_ids are passed
// in so the archived and current schemas keep the same column identity across the
// metadata-only change.
static TabletSchemaPB make_two_int_dup_schema(int64_t schema_id, int32_t schema_version, int num_key_columns,
                                              int64_t c0_uid, int64_t c1_uid) {
    TabletSchemaPB schema_pb;
    schema_pb.set_keys_type(DUP_KEYS);
    schema_pb.set_id(schema_id);
    schema_pb.set_schema_version(schema_version);
    schema_pb.set_num_short_key_columns(1);
    schema_pb.set_num_rows_per_row_block(65535);
    const int64_t uids[2] = {c0_uid, c1_uid};
    for (int i = 0; i < 2; i++) {
        auto* c = schema_pb.add_column();
        c->set_unique_id(uids[i]);
        c->set_name("c" + std::to_string(i));
        c->set_type("INT");
        c->set_is_nullable(false);
        const bool is_key = i < num_key_columns;
        c->set_is_key(is_key);
        if (!is_key) {
            c->set_aggregation("NONE");
        }
    }
    return schema_pb;
}

// Build the current schema after a metadata-only trailing key ADD: [c0 key, c_new key(const default),
// c1 value] with sort key (c0, c_new). c_new is a brand-new column not physically present in the old
// segment, so its rows read as `cnew_default`; c1 keeps its unique_id and shifts one position right.
static TabletSchemaPB make_trailing_key_add_schema(int64_t schema_id, int32_t schema_version, int64_t c0_uid,
                                                   int64_t cnew_uid, int64_t c1_uid, const std::string& cnew_default) {
    TabletSchemaPB schema_pb;
    schema_pb.set_keys_type(DUP_KEYS);
    schema_pb.set_id(schema_id);
    schema_pb.set_schema_version(schema_version);
    schema_pb.set_num_short_key_columns(1);
    schema_pb.set_num_rows_per_row_block(65535);
    auto* c0 = schema_pb.add_column();
    c0->set_unique_id(c0_uid);
    c0->set_name("c0");
    c0->set_type("INT");
    c0->set_is_nullable(false);
    c0->set_is_key(true);
    auto* cnew = schema_pb.add_column();
    cnew->set_unique_id(cnew_uid);
    cnew->set_name("c_new");
    cnew->set_type("INT");
    cnew->set_is_nullable(false);
    cnew->set_is_key(true);
    cnew->set_default_value(cnew_default);
    auto* c1 = schema_pb.add_column();
    c1->set_unique_id(c1_uid);
    c1->set_name("c1");
    c1->set_type("INT");
    c1->set_is_nullable(false);
    c1->set_is_key(false);
    c1->set_aggregation("NONE");
    schema_pb.add_sort_key_idxes(0);
    schema_pb.add_sort_key_idxes(1);
    return schema_pb;
}

// Set a two-column INT tablet range [ (lo0,lo1), (hi0,hi1) ) (closed-open).
static void set_tablet_range_two_int(TabletMetadata* tablet_meta, int32_t lo0, int32_t lo1, int32_t hi0, int32_t hi1) {
    auto* range = tablet_meta->mutable_range();
    range->Clear();
    auto* lb = range->mutable_lower_bound();
    *lb->add_values() = make_int_variant_pb(lo0);
    *lb->add_values() = make_int_variant_pb(lo1);
    range->set_lower_bound_included(true);
    auto* ub = range->mutable_upper_bound();
    *ub->add_values() = make_int_variant_pb(hi0);
    *ub->add_values() = make_int_variant_pb(hi1);
    range->set_upper_bound_included(false);
}

// Write one rowset (a single segment) with rows {(10,100),(20,100),(30,100),(40,100),(50,100)}
// under `write_metadata`'s current schema. c0 is distinct and c1 is constant, so the row order
// is identical whether the segment is sorted by (c0) or (c0,c1); the two-column boundary is
// unambiguous. Appends the rowset (id=1, num_rows=5) to `metadata` but does not persist it.
static void write_single_segment_rowset(TabletManager* tablet_mgr, TabletMetadata* metadata,
                                        const std::shared_ptr<Schema>& write_schema) {
    ASSIGN_OR_ABORT(auto tablet, tablet_mgr->get_tablet(metadata->id()));
    int64_t write_txn = next_id();
    ASSIGN_OR_ABORT(auto writer, tablet.new_writer(kHorizontal, write_txn));
    ASSERT_OK(writer->open());
    auto c0 = Int32Column::create();
    auto c1 = Int32Column::create();
    for (int k : {10, 20, 30, 40, 50}) {
        c0->append(k);
        c1->append(100);
    }
    Chunk chunk({c0, c1}, write_schema);
    ASSERT_OK(writer->write(chunk));
    ASSERT_OK(writer->finish());
    ASSERT_EQ(1, writer->segments().size());

    auto* rowset_meta = metadata->add_rowsets();
    rowset_meta->set_overlapped(false);
    rowset_meta->set_id(1);
    rowset_meta->set_num_rows(5);
    for (const auto& file : writer->segments()) {
        rowset_meta->add_segment_metas()->set_filename(file.path);
    }
    writer->close();
}

} // namespace

// Trailing sort-key ADD (N -> N+1): an old rowset archived under the previous N-sort-key schema must
// stay readable after a metadata-only change that appends a BRAND-NEW trailing sort-key column. The
// added column is not physically present in the old segment, so its rows read as the column default; a
// later reshard stamps a per-rowset/tablet range in the (N+1)-value sort key onto the old rowset.
// Rowset::get_seek_range() must decode that wider range with the rowset's own (archived) schema for
// positional alignment, and PROJECT the trailing bound value against the added column's default to fix
// each bound's inclusivity -- not merely truncate it. The boundary here (trailing 5 on the lower bound,
// -5 on the upper) is chosen so correct projection and naive truncation disagree on the count: with
// default D=0, the lower's 0<5 excludes the c0==20 rows and the upper's 0>-5 excludes the c0==40 rows,
// leaving only c0==30 (1 row); truncation to [20,40) would keep {20,30} (2 rows). Segments are marked
// shared() so Rowset::read installs the tablet seek range (applied only to shared segments).
TEST_F(LakeRowsetTest, test_seek_range_trailing_key_add_projects_and_compacts) {
    const int64_t c0_uid = next_id();
    const int64_t c1_uid = next_id();
    const int64_t cnew_uid = next_id();
    const int64_t archived_schema_id = next_id();
    const int64_t current_schema_id = next_id();

    // The physical rowset is written under the archived 1-sort-key schema (c0 key, c1 value).
    auto metadata = std::make_shared<TabletMetadata>();
    metadata->set_id(next_id());
    metadata->set_version(1);
    metadata->set_cumulative_point(0);
    metadata->set_next_rowset_id(2);
    *metadata->mutable_schema() =
            make_two_int_dup_schema(archived_schema_id, /*schema_version=*/1, /*num_key_columns=*/1, c0_uid, c1_uid);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*metadata));

    auto archived_schema = TabletSchema::create(metadata->schema());
    auto write_schema = std::make_shared<Schema>(ChunkHelper::convert_schema(archived_schema));
    write_single_segment_rowset(_tablet_mgr.get(), metadata.get(), write_schema);

    // Apply the metadata-only trailing key add: archive the old schema, install the current schema
    // [c0 key, c_new key(default 0), c1 value] with sort key (c0, c_new), map the old rowset to the
    // archived schema, stamp a 2-value tablet range as a later reshard would, and mark segments shared.
    metadata->mutable_historical_schemas()->insert({archived_schema_id, metadata->schema()});
    *metadata->mutable_schema() = make_trailing_key_add_schema(current_schema_id, /*schema_version=*/2, c0_uid,
                                                               cnew_uid, c1_uid, /*cnew_default=*/"0");
    metadata->mutable_rowset_to_schema()->insert({1, archived_schema_id});
    set_tablet_range_two_int(metadata.get(), 20, 5, 40, -5); // [ (20,5), (40,-5) )
    set_rowset_shared_segments(metadata->mutable_rowsets(0), true);
    metadata->set_version(2);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*metadata));

    auto current_schema = TabletSchema::create(metadata->schema());
    auto input_schema = ChunkHelper::convert_schema(current_schema, std::vector<ColumnId>{0});

    // BEFORE the fix, get_seek_range decodes the 2-value fallback range with the archived 1-sort-key
    // schema and read() fails with Status::Corruption. AFTER the fix it projects to c0 in (20, 40)
    // (both boundaries exclusive), leaving only c0==30.
    {
        OlapReaderStatistics stats;
        RowsetReadOptions rs_opts;
        rs_opts.stats = &stats;
        rs_opts.tablet_schema = std::make_shared<const TabletSchema>(metadata->schema());
        auto rowset = std::make_shared<lake::Rowset>(_tablet_mgr.get(), metadata, 0, 0 /* compaction_segment_limit */);
        auto read_res = rowset->read(input_schema, rs_opts);
        ASSERT_TRUE(read_res.ok()) << "get_seek_range must project the wider tablet range onto the rowset's "
                                      "archived sort key, not corrupt on arity mismatch: "
                                   << read_res.status();
        EXPECT_EQ(1, count_rows_from_iters(read_res.value()));
    }

    // Force a compaction of the archived rowset. The compaction reads the shared segment through
    // get_seek_range (so it also exercises the projection) and, because the segment is shared, applies
    // the tablet range while merging, yielding a private output rowset with the single in-range row.
    int64_t compact_txn = next_id();
    auto input_rowset =
            std::make_shared<lake::Rowset>(_tablet_mgr.get(), metadata, 0, 0 /* compaction_segment_limit */);
    auto ctx = std::make_unique<CompactionTaskContext>(compact_txn, metadata->id(), metadata->version(),
                                                       /*force_base_compaction=*/false,
                                                       /*skip_write_txnlog=*/false, nullptr);
    ASSIGN_OR_ABORT(auto task, _tablet_mgr->compact(ctx.get(), {input_rowset}));
    ASSERT_OK(task->execute(CompactionTask::kNoCancelFn));
    ASSIGN_OR_ABORT(auto new_metadata, publish_single_version(metadata->id(), metadata->version() + 1, compact_txn));

    ASSERT_EQ(1, new_metadata->rowsets_size());
    OlapReaderStatistics stats2;
    RowsetReadOptions rs_opts2;
    rs_opts2.stats = &stats2;
    rs_opts2.tablet_schema = std::make_shared<const TabletSchema>(new_metadata->schema());
    auto compacted =
            std::make_shared<lake::Rowset>(_tablet_mgr.get(), new_metadata, 0, 0 /* compaction_segment_limit */);
    ASSIGN_OR_ABORT(auto iters2, compacted->read(input_schema, rs_opts2));
    EXPECT_EQ(1, count_rows_from_iters(iters2));
}

// Regression: when the sort-key arity is unchanged, decoding the tablet fallback range with the
// current schema is identical to decoding it with the rowset's (same-arity) archived schema. An
// old rowset mapped to a same-arity historical schema still prunes correctly, with no behavior
// change relative to before the fix.
TEST_F(LakeRowsetTest, test_seek_range_same_arity_historical_schema_unchanged) {
    const int64_t c0_uid = next_id();
    const int64_t c1_uid = next_id();
    const int64_t archived_schema_id = next_id();
    const int64_t current_schema_id = next_id();

    auto metadata = std::make_shared<TabletMetadata>();
    metadata->set_id(next_id());
    metadata->set_version(1);
    metadata->set_cumulative_point(0);
    metadata->set_next_rowset_id(2);
    *metadata->mutable_schema() =
            make_two_int_dup_schema(archived_schema_id, /*schema_version=*/1, /*num_key_columns=*/1, c0_uid, c1_uid);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*metadata));

    auto archived_schema = TabletSchema::create(metadata->schema());
    auto write_schema = std::make_shared<Schema>(ChunkHelper::convert_schema(archived_schema));
    write_single_segment_rowset(_tablet_mgr.get(), metadata.get(), write_schema);

    // Keep the same 1-sort-key arity as the "current" schema (only the schema id/version change),
    // and map the rowset to the archived (same-arity) schema. Use a single-value tablet range.
    metadata->mutable_historical_schemas()->insert({archived_schema_id, metadata->schema()});
    *metadata->mutable_schema() =
            make_two_int_dup_schema(current_schema_id, /*schema_version=*/2, /*num_key_columns=*/1, c0_uid, c1_uid);
    metadata->mutable_rowset_to_schema()->insert({1, archived_schema_id});
    set_tablet_range_int(metadata.get(), 20, true, 40, false); // [20, 40)
    set_rowset_shared_segments(metadata->mutable_rowsets(0), true);
    metadata->set_version(2);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*metadata));

    auto current_schema = TabletSchema::create(metadata->schema());
    auto input_schema = ChunkHelper::convert_schema(current_schema, std::vector<ColumnId>{0});
    OlapReaderStatistics stats;
    RowsetReadOptions rs_opts;
    rs_opts.stats = &stats;
    rs_opts.tablet_schema = std::make_shared<const TabletSchema>(metadata->schema());
    auto rowset = std::make_shared<lake::Rowset>(_tablet_mgr.get(), metadata, 0, 0 /* compaction_segment_limit */);
    ASSIGN_OR_ABORT(auto iters, rowset->read(input_schema, rs_opts));
    // Range [20, 40) keeps 20 and 30 => 2 rows, identical whether decoded with the archived or the
    // current schema.
    EXPECT_EQ(2, count_rows_from_iters(iters));
}

// The checked memo is shared with ordinary physical split planning. A query prepass must
// populate that same memo with its cache policy and account for the actual footer reads.
TEST_F(LakeRowsetTest, test_checked_segments_preserves_query_options_stats_and_memo) {
    create_rowsets_for_testing();
    _tablet_mgr->prune_metacache();
    auto rowset = std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0, 0);
    LakeIOOptions opts{.fill_data_cache = false, .fill_metadata_cache = false};
    OlapReaderStatistics stats;
    std::atomic<bool> cancelled{false};
    ASSIGN_OR_ABORT(auto segments, rowset->get_segments_checked(opts, &stats, &cancelled));
    ASSERT_EQ(3, segments.size());
    EXPECT_EQ(3, stats.segments_opened);
    EXPECT_GT(stats.io_ns, 0);
    for (const auto& sm : _tablet_metadata->rowsets(0).segment_metas()) {
        EXPECT_EQ(nullptr, _tablet_mgr->metacache()->lookup_segment(MetacacheKey::segment(FileInfo{
                                   .path = _tablet_mgr->segment_location(_tablet_metadata->id(), sm.filename())})));
    }
    ASSIGN_OR_ABORT(auto planned_segments, rowset->get_segments_checked());
    EXPECT_EQ(segments, planned_segments);
    OlapReaderStatistics reused;
    ASSIGN_OR_ABORT(auto repeated, rowset->get_segments_checked(opts, &reused, &cancelled));
    EXPECT_EQ(segments, repeated);
    EXPECT_EQ(0, reused.segments_opened);
    EXPECT_EQ(0, reused.io_count);
}

TEST_F(LakeRowsetTest, test_checked_segments_cancels_cold_and_prewarmed_memo) {
    create_rowsets_for_testing();
    _tablet_mgr->prune_metacache();
    auto rowset = std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0, 0);
    LakeIOOptions opts{.fill_data_cache = false, .fill_metadata_cache = false};
    OlapReaderStatistics stats;
    std::atomic<bool> cancelled{true};
    auto cold = rowset->get_segments_checked(opts, &stats, &cancelled);
    ASSERT_TRUE(cold.status().is_cancelled()) << cold.status();
    EXPECT_EQ(0, stats.segments_opened);
    cancelled.store(false);
    ASSIGN_OR_ABORT(auto segments, rowset->get_segments_checked(opts, &stats, &cancelled));
    ASSERT_EQ(3, segments.size());
    cancelled.store(true);
    auto warm = rowset->get_segments_checked(opts, &stats, &cancelled);
    EXPECT_TRUE(warm.status().is_cancelled()) << warm.status();
    ASSIGN_OR_ABORT(auto legacy, rowset->get_segments_checked());
    EXPECT_EQ(segments, legacy);
}

TEST_F(LakeRowsetTest, test_checked_segments_cancel_during_final_footer_does_not_publish_memo) {
    create_rowsets_for_testing();
    ConfigResetGuard<bool> guard(&config::enable_load_segment_parallel, false);
    _tablet_mgr->prune_metacache();
    auto rowset = std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0, 0);
    std::atomic<bool> cancelled{false};
    int loaded = 0;
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp cleanup([] {
        SyncPoint::GetInstance()->ClearAllCallBacks();
        SyncPoint::GetInstance()->DisableProcessing();
    });
    SyncPoint::GetInstance()->SetCallBack("Rowset::load_segments::serial_loaded", [&](void*) {
        if (++loaded == 3) cancelled.store(true);
    });
    LakeIOOptions opts{.fill_data_cache = false, .fill_metadata_cache = false};
    OlapReaderStatistics stats;
    auto result = rowset->get_segments_checked(opts, &stats, &cancelled);
    EXPECT_TRUE(result.status().is_cancelled()) << result.status();
    EXPECT_EQ(3, stats.segments_opened);
    EXPECT_FALSE(rowset->_segments_loaded);
    cancelled.store(false);
    ASSIGN_OR_ABORT(auto retried, rowset->get_segments_checked(opts, &stats, &cancelled));
    EXPECT_EQ(3, retried.size());
    EXPECT_EQ(6, stats.segments_opened);
}

TEST_F(LakeRowsetTest, test_checked_segments_cancel_after_first_footer_stops_fanout) {
    create_rowsets_for_testing();
    ConfigResetGuard<bool> guard(&config::enable_load_segment_parallel, false);
    _tablet_mgr->prune_metacache();
    auto rowset = std::make_shared<lake::Rowset>(_tablet_mgr.get(), _tablet_metadata, 0, 0);
    std::atomic<bool> cancelled{false};
    int loaded = 0;
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp cleanup([] {
        SyncPoint::GetInstance()->ClearAllCallBacks();
        SyncPoint::GetInstance()->DisableProcessing();
    });
    SyncPoint::GetInstance()->SetCallBack("Rowset::load_segments::serial_loaded", [&](void*) {
        ++loaded;
        cancelled.store(true);
    });
    LakeIOOptions opts{.fill_data_cache = false, .fill_metadata_cache = false};
    OlapReaderStatistics stats;
    auto result = rowset->get_segments_checked(opts, &stats, &cancelled);
    ASSERT_TRUE(result.status().is_cancelled()) << result.status();
    EXPECT_EQ(1, loaded);
    EXPECT_EQ(1, stats.segments_opened);
    EXPECT_FALSE(rowset->_segments_loaded);
    SyncPoint::GetInstance()->ClearCallBack("Rowset::load_segments::serial_loaded");
    cancelled.store(false);
    ASSIGN_OR_ABORT(auto retried, rowset->get_segments_checked(opts, &stats, &cancelled));
    EXPECT_EQ(3, retried.size());
    EXPECT_EQ(4, stats.segments_opened);
}

// get_rowsets() looks each schema up in GlobalTabletSchemaMap once, not once per rowset: the map takes one lock per
// schema id, which every tablet of a table shares, so per-rowset lookups made scans of tablets with many rowsets
// queue up on it. A conflicting cache entry for each schema makes every lookup build a new TabletSchema,
// so rowsets share one schema object only if it was looked up once.
TEST_F(LakeRowsetTest, test_get_rowsets_looks_up_each_schema_once) {
    auto init_schema = [](TabletSchemaPB* schema, int64_t schema_id) {
        schema->set_id(schema_id);
        schema->set_keys_type(DUP_KEYS);
        schema->set_num_short_key_columns(1);
        schema->set_num_rows_per_row_block(65535);
        auto* k = schema->add_column();
        k->set_unique_id(1);
        k->set_name("k");
        k->set_type("INT");
        k->set_is_key(true);
        k->set_is_nullable(false);
        auto* v = schema->add_column();
        v->set_unique_id(2);
        v->set_name("v");
        v->set_type("INT");
        v->set_is_key(false);
        v->set_is_nullable(true);
        v->set_aggregation("NONE");
    };

    auto metadata = std::make_shared<TabletMetadata>();
    metadata->set_id(next_id());
    metadata->set_version(1);
    metadata->set_next_rowset_id(5);
    init_schema(metadata->mutable_schema(), next_id());
    const int64_t archived_id = next_id();
    auto& archived_pb = (*metadata->mutable_historical_schemas())[archived_id];
    init_schema(&archived_pb, archived_id);
    archived_pb.mutable_column(1)->set_unique_id(4);
    for (uint32_t id = 1; id <= 4; ++id) {
        auto* rowset = metadata->add_rowsets();
        rowset->set_id(id);
        rowset->set_overlapped(false);
        rowset->set_num_rows(0);
        rowset->set_data_size(0);
    }
    // Rowsets 1 and 3 were written with the tablet schema, rowsets 2 and 4 with the archived one.
    (*metadata->mutable_rowset_to_schema())[2] = archived_id;
    (*metadata->mutable_rowset_to_schema())[4] = archived_id;

    auto conflicting_pb = metadata->schema();
    conflicting_pb.mutable_column(1)->set_unique_id(3);
    auto [conflicting, inserted] = GlobalTabletSchemaMap::Instance()->emplace(conflicting_pb);
    ASSERT_TRUE(inserted);
    auto conflicting_archived_pb = archived_pb;
    conflicting_archived_pb.mutable_column(1)->set_unique_id(5);
    auto [conflicting_archived, archived_inserted] =
            GlobalTabletSchemaMap::Instance()->emplace(conflicting_archived_pb);
    ASSERT_TRUE(archived_inserted);
    auto lookup_1 = GlobalTabletSchemaMap::Instance()->emplace(metadata->schema()).first;
    auto lookup_2 = GlobalTabletSchemaMap::Instance()->emplace(metadata->schema()).first;
    ASSERT_NE(lookup_1.get(), lookup_2.get());

    auto rowsets = Rowset::get_rowsets(_tablet_mgr.get(), metadata);
    ASSERT_EQ(4, rowsets.size());
    auto current = rowsets[0]->tablet_schema();
    auto archived = rowsets[1]->tablet_schema();
    EXPECT_EQ(metadata->schema().id(), current->id());
    EXPECT_EQ(2, current->column(1).unique_id());
    EXPECT_EQ(archived_id, archived->id());
    EXPECT_EQ(4, archived->column(1).unique_id());
    EXPECT_EQ(current.get(), rowsets[2]->tablet_schema().get());
    EXPECT_EQ(archived.get(), rowsets[3]->tablet_schema().get());
}

} // namespace starrocks::lake
