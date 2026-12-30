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

#include "storage/lake/vector_index_build_task.h"

#include <gtest/gtest.h>

#include "base/failpoint/fail_point.h"
#include "base/testutil/assert.h"
#include "base/testutil/sync_point.h"
#include "base/utility/defer_op.h"
#include "column/array_column.h"
#include "column/chunk.h"
#include "column/chunk_factory.h"
#include "column/fixed_length_column.h"
#include "column/nullable_column.h"
#include "fs/fs_util.h"
#include "gutil/casts.h"
#include "gutil/walltime.h"
#include "storage/chunk_helper.h"
#include "storage/index/index_descriptor.h"
#include "storage/index/vector/vector_index_file_footer.h"
#include "storage/lake/filenames.h"
#include "storage/lake/join_path.h"
#include "storage/lake/test_util.h"
#include "storage/rowset/segment_writer.h"

namespace starrocks::lake {

class VectorIndexBuildTaskTest : public TestBase {
public:
    VectorIndexBuildTaskTest() : TestBase("vector_index_build_task_test_" + std::to_string(GetCurrentTimeMicros())) {
        clear_and_init_test_dir();
    }

protected:
    static constexpr int64_t kTabletId = 10001;
    static constexpr int64_t kIndexId = 100;
    static constexpr int32_t kVectorColUniqueId = 2;
    uint32_t _next_rowset_id = 1;

    TabletSchemaPB create_schema_pb() {
        TabletSchemaPB schema_pb;
        schema_pb.set_keys_type(DUP_KEYS);
        schema_pb.set_num_short_key_columns(1);

        // key column: int32
        auto c0 = schema_pb.add_column();
        c0->set_unique_id(1);
        c0->set_name("pk");
        c0->set_type("INT");
        c0->set_is_key(true);
        c0->set_is_nullable(false);

        // value column: array<float> (vector column)
        auto c1 = schema_pb.add_column();
        c1->set_unique_id(kVectorColUniqueId);
        c1->set_name("vector");
        c1->set_type("ARRAY");
        c1->set_is_key(false);
        // Vector index requires the ARRAY column itself to be non-nullable;
        // ArrayColumnWriter DCHECKs this on the sync write path and the
        // tenann builder down_casts to ArrayColumn (not NullableColumn).
        c1->set_is_nullable(false);

        auto* child = c1->add_children_columns();
        child->set_unique_id(3);
        child->set_name("element");
        child->set_type("FLOAT");
        // Element must be nullable: tenann reads per-element null bits to
        // skip null vectors during build.
        child->set_is_nullable(true);

        // Add vector index
        auto* idx = schema_pb.add_table_indices();
        idx->set_index_id(kIndexId);
        idx->set_index_name("vec_idx");
        idx->set_index_type(IndexType::VECTOR);
        idx->add_col_unique_id(kVectorColUniqueId);
        // Properties are stored as a nested JSON string in index_properties
        std::string props_json = R"({
            "common_properties": {
                "index_type": "hnsw",
                "dim": "3",
                "is_vector_normed": "false",
                "metric_type": "l2_distance",
                "index_build_mode": "async"
            },
            "index_properties": {
                "efconstruction": "40",
                "m": "16"
            }
        })";
        idx->set_index_properties(props_json);

        return schema_pb;
    }

    // Write a segment file with pk + array<float> columns, return segment filename
    StatusOr<std::string> write_segment(const TabletSchemaCSPtr& tablet_schema, int64_t txn_id, int num_rows) {
        auto seg_name = gen_segment_filename(txn_id);
        auto seg_path = _tablet_mgr->segment_location(kTabletId, seg_name);

        SegmentWriterOptions opts;
        opts.is_compaction = false;
        // defer_vector_index_build = true: simulate async mode (no .vi generation)
        opts.defer_vector_index_build = true;

        // Fill vector_index_file_paths so metadata is populated
        std::string vi_name = gen_vector_index_filename(seg_name, kTabletId, kIndexId);
        std::string vi_path = _tablet_mgr->segment_location(kTabletId, vi_name);
        opts.vector_index_file_paths[kIndexId] = vi_path;

        ASSIGN_OR_RETURN(auto wfile, fs::new_writable_file(seg_path));
        auto writer = std::make_unique<SegmentWriter>(std::move(wfile), 0, tablet_schema, opts);
        RETURN_IF_ERROR(writer->init());

        // Build chunk with schema attached (required by SegmentWriter)
        auto schema = ChunkHelper::convert_schema(tablet_schema);
        auto chunk = ChunkFactory::new_chunk(schema, num_rows);

        for (int i = 0; i < num_rows; ++i) {
            // pk column
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Datum(static_cast<int32_t>(i)));
            // array<float> column: build a DatumArray with 3 floats
            DatumArray arr;
            arr.emplace_back(static_cast<float>(i) + 0.1f);
            arr.emplace_back(static_cast<float>(i) + 0.2f);
            arr.emplace_back(static_cast<float>(i) + 0.3f);
            chunk->get_column_raw_ptr_by_index(1)->append_datum(Datum(arr));
        }

        RETURN_IF_ERROR(writer->append_chunk(*chunk));

        uint64_t seg_size = 0, idx_size = 0, footer_pos = 0;
        RETURN_IF_ERROR(writer->finalize(&seg_size, &idx_size, &footer_pos));
        return seg_name;
    }

    // Create tablet metadata with rowsets referencing written segments
    void create_metadata(const TabletSchemaPB& schema_pb, int64_t version,
                         const std::vector<std::pair<int64_t, std::string>>& rowset_infos, // {version, seg_name}
                         int64_t built_version = 0) {
        auto metadata = std::make_shared<TabletMetadataPB>();
        metadata->set_id(kTabletId);
        metadata->set_version(version);
        *metadata->mutable_schema() = schema_pb;

        for (const auto& [rv, seg_name] : rowset_infos) {
            auto* rowset = metadata->add_rowsets();
            rowset->set_id(_next_rowset_id++);
            rowset->set_num_rows(10);
            rowset->set_data_size(1024);
            rowset->set_overlapped(false);
            rowset->set_version(rv);

            // Populate filename and vector_index_ids in segment_metas
            auto* segment_meta = rowset->add_segment_metas();
            segment_meta->set_filename(seg_name);
            segment_meta->add_vector_index_ids(kIndexId);
            segment_meta->set_segment_vector_index_uid(kTabletId);
        }

        if (built_version > 0) {
            metadata->set_vector_index_built_version(built_version);
        }

        CHECK_OK(_tablet_mgr->put_tablet_metadata(metadata));
    }
};

// Test basic build: one rowset with one segment, no built_version set
TEST_F(VectorIndexBuildTaskTest, test_basic_build) {
    auto schema_pb = create_schema_pb();
    auto tablet_schema = TabletSchema::create(schema_pb);

    ASSIGN_OR_ABORT(auto seg_name, write_segment(tablet_schema, 1001, 10));

    // Create metadata at version 2 with one rowset at version 2
    create_metadata(schema_pb, 2, {{2, seg_name}});

    // Verify .vi does NOT exist before build
    std::string vi_name = gen_vector_index_filename(seg_name, kTabletId, kIndexId);
    std::string vi_path = _tablet_mgr->segment_location(kTabletId, vi_name);
    ASSERT_FALSE(fs::path_exist(vi_path));

    // Execute build
    BuildVectorIndexRequest request;
    request.set_tablet_id(kTabletId);
    request.set_version(2);
    BuildVectorIndexResponse response;

    VectorIndexBuildTask task(_tablet_mgr.get());
    ASSERT_OK(task.execute(request, &response));
    ASSERT_EQ(response.new_built_version(), 2);

    // Verify .vi file now exists
    ASSERT_TRUE(fs::path_exist(vi_path));
}

// Test that already-built rowsets are skipped based on built_version watermark
TEST_F(VectorIndexBuildTaskTest, test_skip_built_rowsets) {
    auto schema_pb = create_schema_pb();
    auto tablet_schema = TabletSchema::create(schema_pb);

    ASSIGN_OR_ABORT(auto seg1, write_segment(tablet_schema, 1001, 10));
    ASSIGN_OR_ABORT(auto seg2, write_segment(tablet_schema, 1002, 10));

    // built_version=2 means rowset at version 2 is already built
    create_metadata(schema_pb, 3, {{2, seg1}, {3, seg2}}, /*built_version=*/2);

    BuildVectorIndexRequest request;
    request.set_tablet_id(kTabletId);
    request.set_version(3);
    BuildVectorIndexResponse response;

    VectorIndexBuildTask task(_tablet_mgr.get());
    ASSERT_OK(task.execute(request, &response));
    ASSERT_EQ(response.new_built_version(), 3);

    // Only seg2's .vi should be built, seg1 was skipped
    std::string vi1 = _tablet_mgr->segment_location(kTabletId, gen_vector_index_filename(seg1, kTabletId, kIndexId));
    std::string vi2 = _tablet_mgr->segment_location(kTabletId, gen_vector_index_filename(seg2, kTabletId, kIndexId));
    ASSERT_FALSE(fs::path_exist(vi1));
    ASSERT_TRUE(fs::path_exist(vi2));
}

// Test batch limiting: only max_rowsets_per_batch rowsets are processed
TEST_F(VectorIndexBuildTaskTest, test_batch_limit) {
    auto schema_pb = create_schema_pb();
    auto tablet_schema = TabletSchema::create(schema_pb);

    ASSIGN_OR_ABORT(auto seg1, write_segment(tablet_schema, 1001, 10));
    ASSIGN_OR_ABORT(auto seg2, write_segment(tablet_schema, 1002, 10));
    ASSIGN_OR_ABORT(auto seg3, write_segment(tablet_schema, 1003, 10));

    create_metadata(schema_pb, 4, {{2, seg1}, {3, seg2}, {4, seg3}});

    BuildVectorIndexRequest request;
    request.set_tablet_id(kTabletId);
    request.set_version(4);
    request.set_max_rowsets_per_batch(2); // Only process 2 of 3 rowsets
    BuildVectorIndexResponse response;

    VectorIndexBuildTask task(_tablet_mgr.get());
    ASSERT_OK(task.execute(request, &response));

    // Should have processed rowsets at version 2 and 3 (sorted by version, first 2)
    ASSERT_EQ(response.new_built_version(), 3);

    std::string vi1 = _tablet_mgr->segment_location(kTabletId, gen_vector_index_filename(seg1, kTabletId, kIndexId));
    std::string vi2 = _tablet_mgr->segment_location(kTabletId, gen_vector_index_filename(seg2, kTabletId, kIndexId));
    std::string vi3 = _tablet_mgr->segment_location(kTabletId, gen_vector_index_filename(seg3, kTabletId, kIndexId));
    ASSERT_TRUE(fs::path_exist(vi1));
    ASSERT_TRUE(fs::path_exist(vi2));
    ASSERT_FALSE(fs::path_exist(vi3)); // Not processed yet
}

// Merge can place several rowsets at the SAME version on one tablet (distinct
// sibling-exclusive rowsets copied verbatim keep their source version). The build
// task must (a) build every one of them across cycles even when a version has more
// rowsets than the batch limit, and (b) never advance the watermark past a version
// whose rowsets are not all built (which would permanently exclude the unbuilt ones).
// 3 rowsets at version 2 + 1 at version 3, batch_limit=2 forces multiple cycles: the
// old code advanced the watermark to 2 after cycle 1 and left the 3rd v2 .vi forever
// unbuilt while still reaching the target version.
TEST_F(VectorIndexBuildTaskTest, test_duplicate_versions_build_all_and_advance_watermark) {
    auto schema_pb = create_schema_pb();
    auto tablet_schema = TabletSchema::create(schema_pb);

    ASSIGN_OR_ABORT(auto segA, write_segment(tablet_schema, 1001, 10));
    ASSIGN_OR_ABORT(auto segB, write_segment(tablet_schema, 1002, 10));
    ASSIGN_OR_ABORT(auto segC, write_segment(tablet_schema, 1003, 10));
    ASSIGN_OR_ABORT(auto segD, write_segment(tablet_schema, 1004, 10));

    create_metadata(schema_pb, 4, {{2, segA}, {2, segB}, {2, segC}, {3, segD}}, /*built_version=*/0);

    int64_t bv = 0;
    for (int cycle = 0; cycle < 6; ++cycle) { // must converge in a few cycles, not loop forever
        BuildVectorIndexRequest request;
        request.set_tablet_id(kTabletId);
        request.set_version(4);
        request.set_built_version(bv);
        request.set_max_rowsets_per_batch(2);
        BuildVectorIndexResponse response;

        VectorIndexBuildTask task(_tablet_mgr.get());
        ASSERT_OK(task.execute(request, &response));
        int64_t next = response.new_built_version();
        ASSERT_GE(next, bv); // never regress
        bv = next;
    }

    ASSERT_EQ(bv, 4); // reached _target_version once every version group is fully built
    for (const auto& seg : {segA, segB, segC, segD}) {
        std::string vi = _tablet_mgr->segment_location(kTabletId, gen_vector_index_filename(seg, kTabletId, kIndexId));
        EXPECT_TRUE(fs::path_exist(vi)) << seg;
    }
}

// Test that FE-provided built_version in request skips already-built rowsets
// A single version group with MORE rowsets than the batch limit must be built entirely in ONE
// cycle. The built-version watermark can advance only once the whole group is done, so splitting
// the group across cycles would make no progress and re-probe its already-built members with an
// fs::path_exist (object-store HEAD) every cycle -- an O(k^2/batch) amplification. Group-atomic
// budgeting builds the whole group and advances past it at once. 4 rowsets at version 2 with
// batch_limit=2: one execute() must build all 4 and reach built_version 2.
TEST_F(VectorIndexBuildTaskTest, test_oversized_version_group_builds_in_one_cycle) {
    auto schema_pb = create_schema_pb();
    auto tablet_schema = TabletSchema::create(schema_pb);

    ASSIGN_OR_ABORT(auto segA, write_segment(tablet_schema, 1001, 10));
    ASSIGN_OR_ABORT(auto segB, write_segment(tablet_schema, 1002, 10));
    ASSIGN_OR_ABORT(auto segC, write_segment(tablet_schema, 1003, 10));
    ASSIGN_OR_ABORT(auto segD, write_segment(tablet_schema, 1004, 10));

    create_metadata(schema_pb, 2, {{2, segA}, {2, segB}, {2, segC}, {2, segD}}, /*built_version=*/0);

    BuildVectorIndexRequest request;
    request.set_tablet_id(kTabletId);
    request.set_version(2);
    request.set_built_version(0);
    request.set_max_rowsets_per_batch(2); // group (4) is twice the batch limit
    BuildVectorIndexResponse response;

    VectorIndexBuildTask task(_tablet_mgr.get());
    ASSERT_OK(task.execute(request, &response));

    // One cycle builds the entire oversized group and advances the watermark past it.
    ASSERT_EQ(response.new_built_version(), 2);
    for (const auto& seg : {segA, segB, segC, segD}) {
        std::string vi = _tablet_mgr->segment_location(kTabletId, gen_vector_index_filename(seg, kTabletId, kIndexId));
        EXPECT_TRUE(fs::path_exist(vi)) << seg;
    }
}

TEST_F(VectorIndexBuildTaskTest, test_request_built_version) {
    auto schema_pb = create_schema_pb();
    auto tablet_schema = TabletSchema::create(schema_pb);

    ASSIGN_OR_ABORT(auto seg1, write_segment(tablet_schema, 1001, 10));
    ASSIGN_OR_ABORT(auto seg2, write_segment(tablet_schema, 1002, 10));

    // Metadata has built_version=0, but FE knows built_version=2 from previous build
    create_metadata(schema_pb, 3, {{2, seg1}, {3, seg2}}, /*built_version=*/0);

    BuildVectorIndexRequest request;
    request.set_tablet_id(kTabletId);
    request.set_version(3);
    request.set_built_version(2); // FE passes its in-memory built_version
    BuildVectorIndexResponse response;

    VectorIndexBuildTask task(_tablet_mgr.get());
    ASSERT_OK(task.execute(request, &response));
    ASSERT_EQ(response.new_built_version(), 3);

    // Only seg2 should be built; seg1 skipped via request built_version
    std::string vi1 = _tablet_mgr->segment_location(kTabletId, gen_vector_index_filename(seg1, kTabletId, kIndexId));
    std::string vi2 = _tablet_mgr->segment_location(kTabletId, gen_vector_index_filename(seg2, kTabletId, kIndexId));
    ASSERT_FALSE(fs::path_exist(vi1));
    ASSERT_TRUE(fs::path_exist(vi2));
}

// Test that existing .vi files are skipped on partial retry
TEST_F(VectorIndexBuildTaskTest, test_skip_existing_vi_files) {
    auto schema_pb = create_schema_pb();
    auto tablet_schema = TabletSchema::create(schema_pb);

    ASSIGN_OR_ABORT(auto seg_name, write_segment(tablet_schema, 1001, 10));

    create_metadata(schema_pb, 2, {{2, seg_name}});

    // Pre-create a complete .vi -- content and a footer that matches it -- to simulate a previous partial build
    // success
    std::string vi_name = gen_vector_index_filename(seg_name, kTabletId, kIndexId);
    std::string vi_path = _tablet_mgr->segment_location(kTabletId, vi_name);
    const std::string committed = "dummy" + VectorIndexFileFooter{.content_length = 5}.encode();
    ASSIGN_OR_ABORT(auto wf, fs::new_writable_file(vi_path));
    ASSERT_OK(wf->append(committed));
    ASSERT_OK(wf->close());

    BuildVectorIndexRequest request;
    request.set_tablet_id(kTabletId);
    request.set_version(2);
    BuildVectorIndexResponse response;

    VectorIndexBuildTask task(_tablet_mgr.get());
    ASSERT_OK(task.execute(request, &response));
    ASSERT_EQ(response.new_built_version(), 2);

    // The file is unchanged (skipped, not overwritten)
    ASSIGN_OR_ABORT(auto rf, fs::new_random_access_file(vi_path));
    ASSIGN_OR_ABORT(auto content, rf->read_all());
    ASSERT_EQ(content, committed);
}

// Test with no rowsets needing build (all below watermark)
TEST_F(VectorIndexBuildTaskTest, test_nothing_to_build) {
    auto schema_pb = create_schema_pb();
    auto tablet_schema = TabletSchema::create(schema_pb);

    ASSIGN_OR_ABORT(auto seg_name, write_segment(tablet_schema, 1001, 10));

    // built_version=5, rowset version=2 -> nothing to build
    create_metadata(schema_pb, 5, {{2, seg_name}}, /*built_version=*/5);

    BuildVectorIndexRequest request;
    request.set_tablet_id(kTabletId);
    request.set_version(5);
    BuildVectorIndexResponse response;

    VectorIndexBuildTask task(_tablet_mgr.get());
    ASSERT_OK(task.execute(request, &response));
    ASSERT_EQ(response.new_built_version(), 5);
}

// Test with rowsets that have no vector_index_ids in segment_metas (should be skipped)
TEST_F(VectorIndexBuildTaskTest, test_skip_rowsets_without_vector_indexes) {
    auto schema_pb = create_schema_pb();
    auto tablet_schema = TabletSchema::create(schema_pb);

    ASSIGN_OR_ABORT(auto seg_name, write_segment(tablet_schema, 1001, 10));

    // Create metadata with a rowset that has NO vector_index_ids in segment_metas
    auto metadata = std::make_shared<TabletMetadataPB>();
    metadata->set_id(kTabletId);
    metadata->set_version(2);
    *metadata->mutable_schema() = schema_pb;

    auto* rowset = metadata->add_rowsets();
    rowset->set_id(_next_rowset_id++);
    rowset->add_segment_metas()->set_filename(seg_name);
    rowset->set_num_rows(10);
    rowset->set_data_size(1024);
    rowset->set_version(2);
    // Note: NOT setting vector_index_ids in segment_metas

    CHECK_OK(_tablet_mgr->put_tablet_metadata(metadata));

    BuildVectorIndexRequest request;
    request.set_tablet_id(kTabletId);
    request.set_version(2);
    BuildVectorIndexResponse response;

    VectorIndexBuildTask task(_tablet_mgr.get());
    ASSERT_OK(task.execute(request, &response));
    // No vi rowsets to build, watermark advances through the no-vi rowset
    ASSERT_EQ(response.new_built_version(), 2);
}

// Reusing the same task instance across two prepare()/execute() calls must reset
// _work_items / _rowset_versions / _built_version / _target_version, otherwise the
// second run would see stale state from the first.
TEST_F(VectorIndexBuildTaskTest, test_prepare_reuse_resets_state) {
    auto schema_pb = create_schema_pb();
    auto tablet_schema = TabletSchema::create(schema_pb);

    // First metadata: target version 2, one rowset at v=2.
    ASSIGN_OR_ABORT(auto seg1, write_segment(tablet_schema, 1001, 10));
    create_metadata(schema_pb, 2, {{2, seg1}});

    BuildVectorIndexRequest req1;
    req1.set_tablet_id(kTabletId);
    req1.set_version(2);
    BuildVectorIndexResponse resp1;

    VectorIndexBuildTask task(_tablet_mgr.get());
    ASSERT_OK(task.execute(req1, &resp1));
    ASSERT_EQ(2, resp1.new_built_version());
    EXPECT_EQ(1u, task.work_count());

    // Second metadata: target version 3, two rowsets at v=2 and v=3.
    // built_version supplied via request = 2, so only v=3 should produce work items.
    ASSIGN_OR_ABORT(auto seg2, write_segment(tablet_schema, 1002, 10));
    create_metadata(schema_pb, 3, {{2, seg1}, {3, seg2}}, /*built_version=*/2);

    BuildVectorIndexRequest req2;
    req2.set_tablet_id(kTabletId);
    req2.set_version(3);
    BuildVectorIndexResponse resp2;

    ASSERT_OK(task.execute(req2, &resp2));
    ASSERT_EQ(3, resp2.new_built_version());
    // Only 1 fresh work item from v=3; if state hadn't been reset, work_count would
    // accumulate the v=2 entry from the first run too.
    EXPECT_EQ(1u, task.work_count());
}

// Build with one healthy rowset (v=2) and one whose segment file is broken (v=3).
// Watermark must advance through v=2 (fully built) and stop at v=3 (failed segment),
// exercising compute_built_version's failed_versions branch.
TEST_F(VectorIndexBuildTaskTest, test_partial_failure_watermark_stops_at_failed_version) {
    auto schema_pb = create_schema_pb();
    auto tablet_schema = TabletSchema::create(schema_pb);

    ASSIGN_OR_ABORT(auto seg_ok, write_segment(tablet_schema, 1001, 10));

    // Manufacture a non-existent segment name for v=3 so build_segment fails to open
    // it. We still populate vector_index_ids for that segment so prepare() schedules
    // a build attempt and compute_built_version can see the failed version.
    auto seg_bad = gen_segment_filename(2002);

    auto metadata = std::make_shared<TabletMetadataPB>();
    metadata->set_id(kTabletId);
    metadata->set_version(3);
    *metadata->mutable_schema() = schema_pb;
    {
        auto* rs = metadata->add_rowsets();
        rs->set_id(_next_rowset_id++);
        rs->set_num_rows(10);
        rs->set_data_size(1024);
        rs->set_version(2);
        auto* segment_meta = rs->add_segment_metas();
        segment_meta->set_filename(seg_ok);
        segment_meta->add_vector_index_ids(kIndexId);
        segment_meta->set_segment_vector_index_uid(kTabletId);
    }
    {
        auto* rs = metadata->add_rowsets();
        rs->set_id(_next_rowset_id++);
        rs->set_num_rows(10);
        rs->set_data_size(1024);
        rs->set_version(3);
        auto* segment_meta = rs->add_segment_metas();
        segment_meta->set_filename(seg_bad);
        segment_meta->add_vector_index_ids(kIndexId);
        segment_meta->set_segment_vector_index_uid(kTabletId);
    }
    CHECK_OK(_tablet_mgr->put_tablet_metadata(metadata));

    BuildVectorIndexRequest request;
    request.set_tablet_id(kTabletId);
    request.set_version(3);
    BuildVectorIndexResponse response;
    VectorIndexBuildTask task(_tablet_mgr.get());
    // execute() returns OK from the orchestration layer regardless of per-segment
    // failure; progress is conveyed only via new_built_version.
    ASSERT_OK(task.execute(request, &response));
    ASSERT_TRUE(response.has_new_built_version());
    EXPECT_EQ(2, response.new_built_version()) << "watermark should advance through v=2 and pause at v=3";

    // v=2's .vi was actually built; v=3's was not.
    EXPECT_TRUE(fs::path_exist(
            _tablet_mgr->segment_location(kTabletId, gen_vector_index_filename(seg_ok, kTabletId, kIndexId))));
    EXPECT_FALSE(fs::path_exist(
            _tablet_mgr->segment_location(kTabletId, gen_vector_index_filename(seg_bad, kTabletId, kIndexId))));
}

// Persist segment_size and segment_encryption_metas on the rowset and verify they
// flow through prepare() into the FileInfo handed to build_segment. This exercises
// the optional fields in vector_index_build_task.cpp::prepare() that were previously
// uncovered.
TEST_F(VectorIndexBuildTaskTest, test_prepare_carries_segment_size_and_encryption) {
    auto schema_pb = create_schema_pb();
    auto tablet_schema = TabletSchema::create(schema_pb);
    ASSIGN_OR_ABORT(auto seg_name, write_segment(tablet_schema, 1001, 10));

    auto metadata = std::make_shared<TabletMetadataPB>();
    metadata->set_id(kTabletId);
    metadata->set_version(2);
    *metadata->mutable_schema() = schema_pb;
    auto* rowset = metadata->add_rowsets();
    rowset->set_id(_next_rowset_id++);
    rowset->set_num_rows(10);
    rowset->set_version(2);
    auto* segment_meta = rowset->add_segment_metas();
    segment_meta->set_filename(seg_name);
    segment_meta->set_size(2048);          // exercises has_size branch
    segment_meta->set_encryption_meta(""); // exercises has_encryption_meta branch (empty meta is fine)
    segment_meta->add_vector_index_ids(kIndexId);
    segment_meta->set_segment_vector_index_uid(kTabletId);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(metadata));

    BuildVectorIndexRequest request;
    request.set_tablet_id(kTabletId);
    request.set_version(2);
    BuildVectorIndexResponse response;
    VectorIndexBuildTask task(_tablet_mgr.get());
    ASSERT_OK(task.execute(request, &response));
    ASSERT_EQ(response.new_built_version(), 2);

    std::string vi_path =
            _tablet_mgr->segment_location(kTabletId, gen_vector_index_filename(seg_name, kTabletId, kIndexId));
    EXPECT_TRUE(fs::path_exist(vi_path));
}

#ifdef WITH_TENANN
// These rely on the TenANN builder: the failpoint is registered there, and it opens the .vi with truncate.

// Arms a failpoint (by default `vector_index_build_failed`) for its lifetime.
class ArmBuildFailure {
public:
    explicit ArmBuildFailure(const std::string& name = "vector_index_build_failed")
            : _fp(failpoint::FailPointRegistry::GetInstance()->get(name)) {
        CHECK(_fp != nullptr);
        set(FailPointTriggerModeType::ENABLE);
    }
    ~ArmBuildFailure() { set(FailPointTriggerModeType::DISABLE); }

private:
    void set(FailPointTriggerModeType type) {
        PFailPointTriggerMode mode;
        mode.set_mode(type);
        _fp->setMode(mode);
    }
    failpoint::FailPoint* _fp;
};

static VectorIndexFileState vi_file_state(const std::string& vi_path) {
    auto file = fs::new_random_access_file(vi_path);
    CHECK(file.ok()) << file.status();
    auto size = (*file)->get_size();
    CHECK(size.ok()) << size.status();
    auto state = check_vector_index_file(file->get(), *size);
    CHECK(state.ok()) << state.status();
    return *state;
}

// StarRocksTest#12734: a build that fails after its .vi writer is opened must not leave the .vi behind, or readers
// and the next cycle would take it for a built index. The next cycle then builds it.
TEST_F(VectorIndexBuildTaskTest, test_failed_build_leaves_no_vi_and_next_cycle_builds_it) {
    auto schema_pb = create_schema_pb();
    auto tablet_schema = TabletSchema::create(schema_pb);
    ASSIGN_OR_ABORT(auto seg_name, write_segment(tablet_schema, 1001, 10));
    create_metadata(schema_pb, 2, {{2, seg_name}});
    std::string vi_path =
            _tablet_mgr->segment_location(kTabletId, gen_vector_index_filename(seg_name, kTabletId, kIndexId));

    BuildVectorIndexRequest request;
    request.set_tablet_id(kTabletId);
    request.set_version(2);
    {
        ArmBuildFailure arm;
        BuildVectorIndexResponse response;
        VectorIndexBuildTask task(_tablet_mgr.get());
        ASSERT_OK(task.execute(request, &response));
        EXPECT_EQ(0, response.new_built_version());
        EXPECT_FALSE(fs::path_exist(vi_path)) << "a failed build left its .vi behind";
    }

    BuildVectorIndexResponse response;
    VectorIndexBuildTask task(_tablet_mgr.get());
    ASSERT_OK(task.execute(request, &response));
    EXPECT_EQ(2, response.new_built_version());
    EXPECT_EQ(VectorIndexFileState::kComplete, vi_file_state(vi_path));
}

// An empty .vi -- what an interrupted build leaves when its cleanup also fails -- is built again, not skipped.
TEST_F(VectorIndexBuildTaskTest, test_empty_vi_is_rebuilt) {
    auto schema_pb = create_schema_pb();
    auto tablet_schema = TabletSchema::create(schema_pb);
    ASSIGN_OR_ABORT(auto seg_name, write_segment(tablet_schema, 1001, 10));
    create_metadata(schema_pb, 2, {{2, seg_name}});
    std::string vi_path =
            _tablet_mgr->segment_location(kTabletId, gen_vector_index_filename(seg_name, kTabletId, kIndexId));
    ASSIGN_OR_ABORT(auto wf, fs::new_writable_file(vi_path));
    ASSERT_OK(wf->close());

    BuildVectorIndexRequest request;
    request.set_tablet_id(kTabletId);
    request.set_version(2);
    BuildVectorIndexResponse response;
    VectorIndexBuildTask task(_tablet_mgr.get());
    ASSERT_OK(task.execute(request, &response));
    EXPECT_EQ(2, response.new_built_version());
    ASSIGN_OR_ABORT(auto size, FileSystem::Default()->get_file_size(vi_path));
    EXPECT_GT(size, 0);
}

// A split sibling sharing the segment's .vi can commit a complete index before this failed build cleans up; the cleanup
// must leave that one in place.
TEST_F(VectorIndexBuildTaskTest, test_failed_build_keeps_a_sibling_committed_vi) {
    auto schema_pb = create_schema_pb();
    auto tablet_schema = TabletSchema::create(schema_pb);
    ASSIGN_OR_ABORT(auto seg_name, write_segment(tablet_schema, 1001, 10));
    create_metadata(schema_pb, 2, {{2, seg_name}});
    std::string vi_path =
            _tablet_mgr->segment_location(kTabletId, gen_vector_index_filename(seg_name, kTabletId, kIndexId));

    SyncPoint::GetInstance()->SetCallBack("VectorIndexBuildTask::remove_unfinished_vector_index", [&](void*) {
        ASSIGN_OR_ABORT(auto wf, fs::new_writable_file({.mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE}, vi_path));
        ASSERT_OK(wf->append("sibling"));
        ASSERT_OK(wf->close());
    });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp clear_sync_point([] {
        SyncPoint::GetInstance()->DisableProcessing();
        SyncPoint::GetInstance()->ClearCallBack("VectorIndexBuildTask::remove_unfinished_vector_index");
    });

    ArmBuildFailure arm;
    BuildVectorIndexRequest request;
    request.set_tablet_id(kTabletId);
    request.set_version(2);
    BuildVectorIndexResponse response;
    VectorIndexBuildTask task(_tablet_mgr.get());
    ASSERT_OK(task.execute(request, &response));
    EXPECT_EQ(0, response.new_built_version());
    auto rf = fs::new_random_access_file(vi_path);
    ASSERT_TRUE(rf.ok()) << "the sibling's .vi was removed: " << rf.status();
    ASSIGN_OR_ABORT(auto content, (*rf)->read_all());
    EXPECT_EQ("sibling", content);
}

// A build that fails only at close has written the whole index; what it committed is a complete .vi -- possibly a
// split sibling's of the same size -- and must stay.
TEST_F(VectorIndexBuildTaskTest, test_close_failure_keeps_a_complete_vi) {
    auto schema_pb = create_schema_pb();
    auto tablet_schema = TabletSchema::create(schema_pb);
    ASSIGN_OR_ABORT(auto seg_name, write_segment(tablet_schema, 1001, 10));
    create_metadata(schema_pb, 2, {{2, seg_name}});
    std::string vi_path =
            _tablet_mgr->segment_location(kTabletId, gen_vector_index_filename(seg_name, kTabletId, kIndexId));

    BuildVectorIndexRequest request;
    request.set_tablet_id(kTabletId);
    request.set_version(2);
    {
        ArmBuildFailure arm("vector_index_file_close_failed");
        BuildVectorIndexResponse response;
        VectorIndexBuildTask task(_tablet_mgr.get());
        ASSERT_OK(task.execute(request, &response));
        EXPECT_EQ(0, response.new_built_version());
    }
    auto size = FileSystem::Default()->get_file_size(vi_path);
    ASSERT_TRUE(size.ok()) << "the complete .vi was removed: " << size.status();
    EXPECT_GT(*size, 0);

    BuildVectorIndexResponse response;
    VectorIndexBuildTask task(_tablet_mgr.get());
    ASSERT_OK(task.execute(request, &response));
    EXPECT_EQ(2, response.new_built_version());
}
// A .vi whose footer does not match its size is incomplete and is built again.
TEST_F(VectorIndexBuildTaskTest, test_vi_with_mismatched_footer_is_rebuilt) {
    auto schema_pb = create_schema_pb();
    auto tablet_schema = TabletSchema::create(schema_pb);
    ASSIGN_OR_ABORT(auto seg_name, write_segment(tablet_schema, 1001, 10));
    create_metadata(schema_pb, 2, {{2, seg_name}});
    std::string vi_path =
            _tablet_mgr->segment_location(kTabletId, gen_vector_index_filename(seg_name, kTabletId, kIndexId));
    ASSIGN_OR_ABORT(auto wf, fs::new_writable_file(vi_path));
    ASSERT_OK(wf->append("abc"));
    ASSERT_OK(wf->append(VectorIndexFileFooter{.content_length = 100}.encode()));
    ASSERT_OK(wf->close());
    ASSERT_EQ(VectorIndexFileState::kIncomplete, vi_file_state(vi_path));

    BuildVectorIndexRequest request;
    request.set_tablet_id(kTabletId);
    request.set_version(2);
    BuildVectorIndexResponse response;
    VectorIndexBuildTask task(_tablet_mgr.get());
    ASSERT_OK(task.execute(request, &response));
    EXPECT_EQ(2, response.new_built_version());
    EXPECT_EQ(VectorIndexFileState::kComplete, vi_file_state(vi_path));
}

// A .vi without a footer above the watermark -- cut short by a process that died while writing it, or written by an
// earlier version -- is built again, as is one too short for an index; the mark of an empty index is not.
TEST_F(VectorIndexBuildTaskTest, test_vi_without_footer_is_rebuilt_unless_empty_mark) {
    auto schema_pb = create_schema_pb();
    auto tablet_schema = TabletSchema::create(schema_pb);
    ASSIGN_OR_ABORT(auto seg_name, write_segment(tablet_schema, 1001, 10));
    create_metadata(schema_pb, 2, {{2, seg_name}});
    std::string vi_path =
            _tablet_mgr->segment_location(kTabletId, gen_vector_index_filename(seg_name, kTabletId, kIndexId));
    BuildVectorIndexRequest request;
    request.set_tablet_id(kTabletId);
    request.set_version(2);
    auto write_vi = [&](const std::string& bytes) {
        ASSIGN_OR_ABORT(auto wf, fs::new_writable_file({.mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE}, vi_path));
        ASSERT_OK(wf->append(bytes));
        ASSERT_OK(wf->close());
    };
    auto read_vi = [&] {
        auto rf = fs::new_random_access_file(vi_path);
        CHECK(rf.ok()) << rf.status();
        auto content = (*rf)->read_all();
        CHECK(content.ok()) << content.status();
        return *content;
    };

    write_vi(std::string(VectorIndexFileFooter::kSize * 2, 'x'));
    {
        BuildVectorIndexResponse response;
        VectorIndexBuildTask task(_tablet_mgr.get());
        ASSERT_OK(task.execute(request, &response));
        EXPECT_EQ(2, response.new_built_version());
    }
    EXPECT_EQ(VectorIndexFileState::kComplete, vi_file_state(vi_path));

    write_vi(IndexDescriptor::mark_word.substr(0, 6));
    ASSERT_EQ(VectorIndexFileState::kIncomplete, vi_file_state(vi_path));
    {
        BuildVectorIndexResponse response;
        VectorIndexBuildTask task(_tablet_mgr.get());
        ASSERT_OK(task.execute(request, &response));
        EXPECT_EQ(2, response.new_built_version());
    }
    EXPECT_EQ(VectorIndexFileState::kComplete, vi_file_state(vi_path));

    write_vi(IndexDescriptor::mark_word);
    ASSERT_EQ(VectorIndexFileState::kEmptyMark, vi_file_state(vi_path));
    {
        BuildVectorIndexResponse response;
        VectorIndexBuildTask task(_tablet_mgr.get());
        ASSERT_OK(task.execute(request, &response));
        EXPECT_EQ(2, response.new_built_version());
    }
    EXPECT_EQ(IndexDescriptor::mark_word, read_vi());
}
#endif // WITH_TENANN

} // namespace starrocks::lake
