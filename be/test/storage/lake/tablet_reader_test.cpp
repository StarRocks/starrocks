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

#include "storage/lake/tablet_reader.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <filesystem>
#include <functional>
#include <future>
#include <iomanip>
#include <map>
#include <mutex>
#include <numeric>
#include <random>
#include <set>
#include <thread>
#include <tuple>
#include <utility>

#include "base/testutil/assert.h"
#include "base/testutil/id_generator.h"
#include "base/testutil/scoped_updater.h"
#include "base/testutil/sync_point.h"
#include "base/utility/defer_op.h"
#include "cache/datacache.h"
#include "cache/mem_cache/lrucache_engine.h"
#include "cache/mem_cache/page_cache.h"
#include "column/array_column.h"
#include "column/binary_column.h"
#include "column/chunk.h"
#include "column/chunk_factory.h"
#include "column/datum_tuple.h"
#include "column/fixed_length_column.h"
#include "column/nullable_column.h"
#include "column/schema.h"
#include "column/vectorized_fwd.h"
#include "common/config_ingest_fwd.h"
#include "common/config_lake_fwd.h"
#include "common/config_rowset_fwd.h"
#include "common/config_scan_io_fwd.h"
#include "common/config_staros_worker_fwd.h"
#include "common/logging.h"
#include "common/thread/threadpool.h"
#include "exec/pipeline/scan/morsel.h"
#include "fs/fs_factory.h"
#include "fs/fs_util.h"
#include "fs/remote_read_context.h"
#include "gen_cpp/InternalService_types.h"
#include "io/seekable_input_stream.h"
#include "platform/key_cache.h"
#include "runtime/current_thread.h"
#include "runtime/mem_tracker.h"
#include "runtime/runtime_env.h"
#include "runtime/runtime_state.h"
#include "storage/chunk_helper.h"
#include "storage/lake/add_index_schema_change.h"
#include "storage/lake/index_file_reader.h"
#include "storage/lake/metacache.h"
#include "storage/lake/rowset.h"
#include "storage/lake/tablet.h"
#include "storage/lake/tablet_manager.h"
#include "storage/lake/tablet_writer.h"
#include "storage/lake/versioned_tablet.h"
#include "storage/query/split_scan_morsel.h"
#include "storage/rowset/column_reader.h"
#include "storage/rowset/rowid_range_option.h"
#include "storage/rowset/rowset_options.h"
#include "storage/rowset/segment.h"
#include "storage/rowset/segment_options.h"
#include "storage/rowset/short_key_range_option.h"
#include "storage/seek_range.h"
#include "storage/storage_metrics.h"
#include "storage/tablet_schema.h"
#include "storage_primitive/column_predicate_factory.h"
#include "storage_primitive/predicate_tree/predicate_tree.hpp"
#include "storage_primitive/rowid_types.h"
#include "test_util.h"
#include "types/type_descriptor.h"

namespace starrocks::lake {

using namespace starrocks;

class LakeDuplicateTabletReaderTest : public TestBase {
public:
    LakeDuplicateTabletReaderTest() : TestBase(kTestDirectory) {
        _tablet_metadata = generate_simple_tablet_metadata(DUP_KEYS);
        _tablet_schema = TabletSchema::create(_tablet_metadata->schema());
        _schema = std::make_shared<Schema>(ChunkHelper::convert_schema(_tablet_schema));
    }

    void SetUp() override {
        clear_and_init_test_dir();
        CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    }

    void TearDown() override {
        remove_test_dir_ignore_error();
        Segment::toggle_batch_update_cache_mode(true);
    }

protected:
    constexpr static const char* const kTestDirectory = "test_duplicate_lake_tablet_reader";

    std::shared_ptr<TabletMetadata> _tablet_metadata;
    std::shared_ptr<TabletSchema> _tablet_schema;
    std::shared_ptr<Schema> _schema;
};

TEST_F(LakeDuplicateTabletReaderTest, test_read_success) {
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

    const int segment_rows = chunk0.num_rows() + chunk1.num_rows();

    VersionedTablet tablet(_tablet_mgr.get(), _tablet_metadata);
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

        const auto& files = writer->segments();
        ASSERT_EQ(2, files.size());

        // add rowset metadata
        auto* rowset = _tablet_metadata->add_rowsets();
        rowset->set_overlapped(true);
        rowset->set_id(1);
        for (const auto& file : writer->segments()) {
            auto* segment_meta = rowset->add_segment_metas();
            segment_meta->set_filename(file.path);
            segment_meta->set_size(file.size.value());
        }

        writer->close();
    }

    // write tablet metadata
    _tablet_metadata->set_version(2);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    int invocation_counter = 0;
    SyncPoint::GetInstance()->EnableProcessing();
    SyncPoint::GetInstance()->SetCallBack("lake::TabletManager::update_segment_cache_size",
                                          [&](void* arg) { ++invocation_counter; });
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("lake::TabletManager::update_segment_cache_size");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    ASSERT_EQ(0, invocation_counter);

    // test reader
    auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema);
    ASSERT_OK(reader->prepare());
    TabletReaderParams params;
    ASSERT_OK(reader->open(params));

    auto read_chunk_ptr = ChunkFactory::new_chunk(*_schema, 1024);
    for (int j = 0; j < 2; ++j) {
        read_chunk_ptr->reset();
        ASSERT_OK(reader->get_next(read_chunk_ptr.get()));
        ASSERT_EQ(segment_rows, read_chunk_ptr->num_rows());
        for (int i = 0, sz = k0.size(); i < sz; i++) {
            EXPECT_EQ(k0[i], read_chunk_ptr->get(i)[0].get_int32());
            EXPECT_EQ(v0[i], read_chunk_ptr->get(i)[1].get_int32());
        }
        for (int i = 0, sz = k1.size(); i < sz; i++) {
            EXPECT_EQ(k1[i], read_chunk_ptr->get(k0.size() + i)[0].get_int32());
            EXPECT_EQ(v1[i], read_chunk_ptr->get(k0.size() + i)[1].get_int32());
        }
    }
    // With the fix: 2 segments, 2 calls per segment: 1 for _open, 1 for initializing column iterators
    // total = 2 segments × (1 segment open + 1 column init) = 4 calls
    // Without the fix: there would be 6 invocations: 2 segment opens and 2 column inits per segment.
    // total = 2 segments × (1 segment open + 2 column inits) = 6 calls
    ASSERT_EQ(4, invocation_counter);

    read_chunk_ptr->reset();
    ASSERT_TRUE(reader->get_next(read_chunk_ptr.get()).is_end_of_file());

    reader->close();
}

// The remote read scheduler waits of a prepared tablet's segment opens reach the scan's waits, which the profile
// reports; the prepared-tablet breakdown has no fields of its own for them.
TEST_F(LakeDuplicateTabletReaderTest, test_prepare_stats_keep_remote_io_waits) {
    auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema);
    OlapReaderStatistics prepare_stats;
    prepare_stats.io_ns_remote = 5;
    prepare_stats.remote_io_queue_wait_ns = 100;
    prepare_stats.remote_io_fill_wait_ns = 200;
    prepare_stats.remote_io_fill_joins = 2;
    reader->record_tablet_prepare_stats(prepare_stats);
    reader->record_tablet_prepare_stats(prepare_stats);
    const auto& stats = reader->stats();
    EXPECT_EQ(10, stats.lake_prepared_tablet_io_remote_ns);
    EXPECT_EQ(200, stats.remote_io_queue_wait_ns);
    EXPECT_EQ(400, stats.remote_io_fill_wait_ns);
    EXPECT_EQ(4, stats.remote_io_fill_joins);
}

// With the remote I/O scheduler enabled, a query scan that fills the cache builds a read-ahead window for its segment
// readers. A file that cannot warm the cache (a local file here) turns the window off at its first warm-up, and the
// scan reads exactly what it reads without the scheduler; reads without a query context build no window at all.
TEST_F(LakeDuplicateTabletReaderTest, test_read_ahead_window_falls_back_when_file_cannot_warm) {
    constexpr int kRows = 20000;
    std::vector<int> k(kRows);
    std::vector<int> v(kRows);
    for (int i = 0; i < kRows; ++i) {
        k[i] = i;
        v[i] = i * 3;
    }
    auto c0 = Int32Column::create();
    auto c1 = Int32Column::create();
    c0->append_numbers(k.data(), k.size() * sizeof(int));
    c1->append_numbers(v.data(), v.size() * sizeof(int));
    Chunk chunk({std::move(c0), std::move(c1)}, _schema);

    VersionedTablet tablet(_tablet_mgr.get(), _tablet_metadata);
    {
        ASSIGN_OR_ABORT(auto writer, tablet.new_writer(kHorizontal, next_id()));
        ASSERT_OK(writer->open());
        ASSERT_OK(writer->write(chunk));
        ASSERT_OK(writer->finish());
        auto* rowset = _tablet_metadata->add_rowsets();
        rowset->set_overlapped(false);
        rowset->set_id(1);
        for (const auto& file : writer->segments()) {
            auto* segment_meta = rowset->add_segment_metas();
            segment_meta->set_filename(file.path);
            segment_meta->set_size(file.size.value());
        }
        writer->close();
    }
    _tablet_metadata->set_version(2);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));

    auto read_all = [&](const RemoteReadContext& remote_read, std::vector<std::pair<int, int>>* rows,
                        OlapReaderStatistics* stats) {
        auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema);
        ASSERT_OK(reader->prepare());
        TabletReaderParams params;
        params.reader_type = ReaderType::READER_QUERY;
        params.lake_io_opts.fill_data_cache = true;
        params.lake_io_opts.remote_read = remote_read;
        ASSERT_OK(reader->open(params));
        auto read_chunk = ChunkFactory::new_chunk(*_schema, 1024);
        while (true) {
            read_chunk->reset();
            auto st = reader->get_next(read_chunk.get());
            if (st.is_end_of_file()) break;
            ASSERT_OK(st);
            for (size_t i = 0; i < read_chunk->num_rows(); ++i) {
                rows->emplace_back(read_chunk->get(i)[0].get_int32(), read_chunk->get(i)[1].get_int32());
            }
        }
        reader->close();
        *stats = reader->stats();
    };

    const auto query = RemoteReadContext::for_query(1, 1, 0, 42);
    std::vector<std::pair<int, int>> expected;
    OlapReaderStatistics off_stats;
    read_all(query, &expected, &off_stats);
    ASSERT_EQ(kRows, expected.size());

    g_remote_io_scheduler_enabled.store(true);
    DeferOp restore([] { g_remote_io_scheduler_enabled.store(false); });
    // As during a rejected dynamic update of it: the scans must not coalesce while the scheduler runs.
    SCOPED_UPDATE(bool, config::io_coalesce_lake_read_enable, true);
    for (const auto& remote_read : {query, RemoteReadContext{}}) {
        std::vector<std::pair<int, int>> rows;
        OlapReaderStatistics stats;
        read_all(remote_read, &rows, &stats);
        EXPECT_EQ(expected, rows);
        // Nothing was warmed: the local file cannot, and an unattributed read does not read ahead.
        EXPECT_EQ(0, stats.remote_prefetch_ranges);
        EXPECT_EQ(0, stats.remote_prefetch_blocks);
        EXPECT_GE(stats.segment_first_chunks, 1);
    }
}

// Regression test for issue #75203: a transient object-storage failure while a physical-split scan
// lazily loads a lake rowset's segments used to leave PhysicalSplitMorselQueue's range iterator
// uninitialized; a successful retry inside the same loop then dereferenced a null _range in
// SparseRangeIterator::has_more() -> SIGSEGV @0x0.
//
// We reproduce the exact non-idempotency window with a SyncPoint that fails the FIRST segment-load
// attempt and succeeds afterward, then drive PhysicalSplitMorselQueue::try_get(). With the fix
// (Rowset::get_segments_checked() primed in _init_segment), the failure surfaces as its real,
// retryable Status instead of crashing, and repeated try_get() calls stay crash-free.
TEST_F(LakeDuplicateTabletReaderTest, test_issue_75203_physical_split_transient_segment_load) {
    // 1. Write one rowset with one segment that has rows.
    std::vector<int> k{1, 2, 3, 4, 5, 6, 7, 8, 9, 10};
    std::vector<int> v{10, 20, 30, 40, 50, 60, 70, 80, 90, 100};
    auto c0 = Int32Column::create();
    auto c1 = Int32Column::create();
    c0->append_numbers(k.data(), k.size() * sizeof(int));
    c1->append_numbers(v.data(), v.size() * sizeof(int));
    Chunk chunk({std::move(c0), std::move(c1)}, _schema);

    VersionedTablet tablet(_tablet_mgr.get(), _tablet_metadata);
    {
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto writer, tablet.new_writer(kHorizontal, txn_id));
        ASSERT_OK(writer->open());
        ASSERT_OK(writer->write(chunk));
        ASSERT_OK(writer->finish());
        auto* rowset_meta = _tablet_metadata->add_rowsets();
        rowset_meta->set_overlapped(false);
        rowset_meta->set_id(1);
        for (const auto& file : writer->segments()) {
            auto* seg = rowset_meta->add_segment_metas();
            seg->set_filename(file.path);
            seg->set_size(file.size.value());
        }
        writer->close();
    }
    _tablet_metadata->set_version(2);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));

    // 2. Enable parallel segment load so the injectable sync point fires.
    auto old_parallel = config::enable_load_segment_parallel;
    config::enable_load_segment_parallel = true;
    DeferOp restore_cfg([&]() { config::enable_load_segment_parallel = old_parallel; });

    // 3. Fail the FIRST segment-load attempt, succeed after: the #75203 non-idempotency window.
    std::atomic<int> load_calls{0};
    SyncPoint::GetInstance()->EnableProcessing();
    SyncPoint::GetInstance()->SetCallBack("Rowset::load_segments::parallel_load", [&](void* arg) {
        if (load_calls.fetch_add(1) == 0) {
            *reinterpret_cast<Status*>(arg) = Status::IOError("injected transient segment load failure (#75203)");
        }
    });
    DeferOp clear_sp([]() {
        SyncPoint::GetInstance()->ClearCallBack("Rowset::load_segments::parallel_load");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    // 4. Fresh lake rowsets (empty _segments, so the first checked load actually hits object storage).
    auto rowsets = Rowset::get_rowsets(_tablet_mgr.get(), _tablet_metadata);
    ASSERT_FALSE(rowsets.empty());

    // 5. Build a PhysicalSplitMorselQueue over the tablet + rowset (physical split; small
    //    splitted_scan_rows forces the split walk).
    TScanRange scan_range;
    TInternalScanRange internal_scan_range;
    internal_scan_range.tablet_id = _tablet_metadata->id();
    internal_scan_range.version = "2";
    internal_scan_range.partition_id = 1;
    scan_range.__set_internal_scan_range(internal_scan_range);

    pipeline::Morsels morsels;
    morsels.emplace_back(std::make_unique<pipeline::ScanMorsel>(1, scan_range));
    pipeline::PhysicalSplitMorselQueue queue(std::move(morsels), 1, 1);

    auto lake_tablet = std::make_shared<Tablet>(_tablet_mgr.get(), _tablet_metadata->id());
    std::vector<BaseTabletSharedPtr> tablets{lake_tablet};
    queue.set_tablets(tablets);

    std::vector<std::vector<BaseRowsetSharedPtr>> tablet_rowsets;
    tablet_rowsets.push_back({rowsets[0]});
    queue.set_tablet_rowsets(tablet_rowsets);
    queue.set_tablet_schema(_tablet_schema);

    // 6. Without the fix this crashes (@0x0) in has_more(); with the fix the transient failure
    //    surfaces as its real Status from try_get(), no crash.
    auto result = queue.try_get();
    ASSERT_FALSE(result.ok());
    EXPECT_NE(result.status().to_string().find("injected"), std::string::npos) << result.status().to_string();

    // The crash repetition ends: a second call also does not crash (queue is exhausted).
    auto again = queue.try_get();
    ASSERT_TRUE(again.ok());
    ASSERT_EQ(again.value(), nullptr);
}

class LakeAggregateTabletReaderTest : public TestBase {
public:
    LakeAggregateTabletReaderTest() : TestBase(kTestDirectory) {
        _tablet_metadata = generate_simple_tablet_metadata(AGG_KEYS);
        _tablet_metadata->mutable_schema()->mutable_column(1)->set_aggregation("SUM");
        _tablet_schema = TabletSchema::create(_tablet_metadata->schema());
        _schema = std::make_shared<Schema>(ChunkHelper::convert_schema(_tablet_schema));
    }

    void SetUp() override {
        clear_and_init_test_dir();
        CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    }

    void TearDown() override { remove_test_dir_ignore_error(); }

protected:
    constexpr static const char* const kTestDirectory = "test_aggregate_lake_tablet_reader";

    std::shared_ptr<TabletMetadata> _tablet_metadata;
    std::shared_ptr<TabletSchema> _tablet_schema;
    std::shared_ptr<Schema> _schema;
};

TEST_F(LakeAggregateTabletReaderTest, test_read_success) {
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

    const int segment_rows = chunk0.num_rows() + chunk1.num_rows();

    VersionedTablet tablet(_tablet_mgr.get(), _tablet_metadata);

    {
        // write rowset 1 with 2 segments
        int64_t txn_id = next_id();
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

        const auto& files = writer->segments();
        ASSERT_EQ(2, files.size());

        // add rowset metadata
        auto* rowset = _tablet_metadata->add_rowsets();
        rowset->set_overlapped(true);
        rowset->set_id(1);
        for (const auto& file : writer->segments()) {
            auto* segment_meta = rowset->add_segment_metas();
            segment_meta->set_filename(file.path);
            segment_meta->set_size(file.size.value());
        }

        writer->close();
    }

    {
        // write rowset 2 with 1 segment
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto writer, tablet.new_writer(kHorizontal, txn_id));
        ASSERT_OK(writer->open());

        // write rowset data
        // segment #1
        ASSERT_OK(writer->write(chunk0));
        ASSERT_OK(writer->write(chunk1));
        ASSERT_OK(writer->finish());

        const auto& files = writer->segments();
        ASSERT_EQ(1, files.size());

        // add rowset metadata
        auto* rowset = _tablet_metadata->add_rowsets();
        rowset->set_overlapped(false);
        rowset->set_id(2);
        for (const auto& file : writer->segments()) {
            auto* segment_meta = rowset->add_segment_metas();
            segment_meta->set_filename(file.path);
            segment_meta->set_size(file.size.value());
        }

        writer->close();
    }

    // write tablet metadata
    _tablet_metadata->set_version(3);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));

    // test reader
    auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema);
    ASSERT_OK(reader->prepare());
    TabletReaderParams params;
    ASSERT_OK(reader->open(params));

    auto read_chunk_ptr = ChunkFactory::new_chunk(*_schema, 1024);
    ASSERT_OK(reader->get_next(read_chunk_ptr.get()));
    ASSERT_EQ(segment_rows, read_chunk_ptr->num_rows());
    for (int i = 0, sz = k0.size(); i < sz; i++) {
        EXPECT_EQ(k0[i], read_chunk_ptr->get(i)[0].get_int32());
        EXPECT_EQ(v0[i] * 3, read_chunk_ptr->get(i)[1].get_int32());
    }
    for (int i = 0, sz = k1.size(); i < sz; i++) {
        EXPECT_EQ(k1[i], read_chunk_ptr->get(k0.size() + i)[0].get_int32());
        EXPECT_EQ(v1[i] * 3, read_chunk_ptr->get(k0.size() + i)[1].get_int32());
    }

    read_chunk_ptr->reset();
    ASSERT_TRUE(reader->get_next(read_chunk_ptr.get()).is_end_of_file());

    reader->close();
}

class LakeDuplicateTabletReaderWithDeleteTest : public TestBase {
public:
    LakeDuplicateTabletReaderWithDeleteTest() : TestBase(kTestDirectory) {
        _tablet_metadata = generate_simple_tablet_metadata(DUP_KEYS);
        _tablet_schema = TabletSchema::create(_tablet_metadata->schema());
        _schema = std::make_shared<Schema>(ChunkHelper::convert_schema(_tablet_schema));
    }

    void SetUp() override {
        clear_and_init_test_dir();
        CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    }

    void TearDown() override { remove_test_dir_ignore_error(); }

protected:
    constexpr static const char* const kTestDirectory = "test_duplicate_lake_tablet_reader_with_delete";

    std::shared_ptr<TabletMetadata> _tablet_metadata;
    std::shared_ptr<TabletSchema> _tablet_schema;
    std::shared_ptr<Schema> _schema;
};

TEST_F(LakeDuplicateTabletReaderWithDeleteTest, test_read_success) {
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

    const int segment_rows = chunk0.num_rows() + chunk1.num_rows();

    VersionedTablet tablet(_tablet_mgr.get(), _tablet_metadata);

    {
        // write rowset 1 with 2 segments
        int64_t txn_id = next_id();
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

        const auto& files = writer->segments();
        ASSERT_EQ(2, files.size());

        // add rowset metadata
        auto* rowset = _tablet_metadata->add_rowsets();
        rowset->set_overlapped(true);
        rowset->set_id(1);
        for (const auto& file : writer->segments()) {
            auto* segment_meta = rowset->add_segment_metas();
            segment_meta->set_filename(file.path);
            segment_meta->set_size(file.size.value());
        }

        writer->close();
    }

    { // Add empty delete_predicate, won't affect anything
        auto* rowset = _tablet_metadata->add_rowsets();
        rowset->set_overlapped(false);
        rowset->set_num_rows(0);
        rowset->set_data_size(0);

        auto* empty_delete_predicate = rowset->mutable_delete_predicate();
        empty_delete_predicate->set_version(-1);
    }

    {
        auto* rowset = _tablet_metadata->add_rowsets();
        rowset->set_overlapped(false);
        rowset->set_num_rows(0);
        rowset->set_data_size(0);

        auto* delete_predicate = rowset->mutable_delete_predicate();
        delete_predicate->set_version(-1);
        // delete c0 (21, 22, 30)
        auto* binary_predicate = delete_predicate->add_binary_predicates();
        binary_predicate->set_column_name("c0");
        binary_predicate->set_op("<=");
        binary_predicate->set_value("30");
        auto* in_predicate = delete_predicate->add_in_predicates();
        in_predicate->set_column_name("c1");
        in_predicate->set_is_not_in(false);
        in_predicate->add_values("41");
        in_predicate->add_values("44");
        in_predicate->add_values("0");
        in_predicate->add_values("1");

        // This is to simulate the bug where a delete predicate references a non-existent column.
        auto* invalid_binary_predicate = delete_predicate->add_binary_predicates();
        invalid_binary_predicate->set_column_name("c0c"); // column name doesn't exist
        invalid_binary_predicate->set_op("=");
        invalid_binary_predicate->set_value("30");
    }

    // write tablet metadata
    _tablet_metadata->set_version(3);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));

    bool original_ignore_config_val = config::lake_tablet_ignore_invalid_delete_predicate;
    config::lake_tablet_ignore_invalid_delete_predicate = false;

    { // test reader open failed due to invalid delete_predicate
        auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema);
        ASSERT_OK(reader->prepare());
        TabletReaderParams params;
        auto st = reader->open(params);
        EXPECT_FALSE(st.ok());
        EXPECT_TRUE(st.is_unknown()) << st;
        EXPECT_EQ("unknown column c0c", st.message());
    }

    config::lake_tablet_ignore_invalid_delete_predicate = true;

    // test reader
    auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema);
    ASSERT_OK(reader->prepare());
    TabletReaderParams params;
    ASSERT_OK(reader->open(params));

    auto read_chunk_ptr = ChunkFactory::new_chunk(*_schema, 1024);
    for (int j = 0; j < 2; ++j) {
        read_chunk_ptr->reset();
        ASSERT_OK(reader->get_next(read_chunk_ptr.get()));
        ASSERT_EQ(segment_rows - 3, read_chunk_ptr->num_rows());
        int chunk_index = 0;
        int sz0 = k0.size() - 2;
        for (int i = 0; i < sz0; i++) {
            EXPECT_EQ(k0[i], read_chunk_ptr->get(chunk_index)[0].get_int32());
            EXPECT_EQ(v0[i], read_chunk_ptr->get(chunk_index)[1].get_int32());
            ++chunk_index;
        }
        int sz1 = k1.size() - 1;
        for (int i = 0; i < sz1; i++) {
            EXPECT_EQ(k1[i + 1], read_chunk_ptr->get(chunk_index)[0].get_int32());
            EXPECT_EQ(v1[i + 1], read_chunk_ptr->get(chunk_index)[1].get_int32());
            ++chunk_index;
        }
    }

    read_chunk_ptr->reset();
    ASSERT_TRUE(reader->get_next(read_chunk_ptr.get()).is_end_of_file());

    reader->close();

    config::lake_tablet_ignore_invalid_delete_predicate = original_ignore_config_val;
}

class LakeDuplicateTabletReaderWithDeleteNotInOneValueTest : public TestBase {
public:
    LakeDuplicateTabletReaderWithDeleteNotInOneValueTest() : TestBase(kTestDirectory) {
        _tablet_metadata = generate_simple_tablet_metadata(DUP_KEYS);
        _tablet_schema = TabletSchema::create(_tablet_metadata->schema());
        _schema = std::make_shared<Schema>(ChunkHelper::convert_schema(_tablet_schema));
    }

    void SetUp() override {
        clear_and_init_test_dir();
        CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    }

    void TearDown() override { remove_test_dir_ignore_error(); }

protected:
    constexpr static const char* const kTestDirectory = "test_duplicate_lake_tablet_reader_with_delete_not_in_one";

    std::shared_ptr<TabletMetadata> _tablet_metadata;
    std::shared_ptr<TabletSchema> _tablet_schema;
    std::shared_ptr<Schema> _schema;
};

TEST_F(LakeDuplicateTabletReaderWithDeleteNotInOneValueTest, test_read_success) {
    std::vector<int> k0{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22};
    std::vector<int> v0{2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 22, 24, 26, 28, 30, 32, 34, 36, 38, 40, 41, 44};

    auto c0 = Int32Column::create();
    auto c1 = Int32Column::create();
    c0->append_numbers(k0.data(), k0.size() * sizeof(int));
    c1->append_numbers(v0.data(), v0.size() * sizeof(int));

    Chunk chunk0({std::move(c0), std::move(c1)}, _schema);

    VersionedTablet tablet(_tablet_mgr.get(), _tablet_metadata);
    {
        // write rowset 1 with 1 segments
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto writer, tablet.new_writer(kHorizontal, txn_id));
        ASSERT_OK(writer->open());

        // write rowset data
        ASSERT_OK(writer->write(chunk0));
        ASSERT_OK(writer->finish());

        const auto& files = writer->segments();
        ASSERT_EQ(1, files.size());

        // add rowset metadata
        auto* rowset = _tablet_metadata->add_rowsets();
        rowset->set_overlapped(true);
        rowset->set_id(1);
        for (const auto& file : writer->segments()) {
            auto* segment_meta = rowset->add_segment_metas();
            segment_meta->set_filename(file.path);
            segment_meta->set_size(file.size.value());
        }

        writer->close();
    }

    {
        auto* rowset = _tablet_metadata->add_rowsets();
        rowset->set_overlapped(false);
        rowset->set_num_rows(0);
        rowset->set_data_size(0);

        auto* delete_predicate = rowset->mutable_delete_predicate();
        delete_predicate->set_version(-1);
        // delete c0 not in (10)
        auto* in_predicate = delete_predicate->add_in_predicates();
        in_predicate->set_column_name("c0");
        in_predicate->set_is_not_in(true);
        in_predicate->add_values("10");
    }

    // write tablet metadata
    _tablet_metadata->set_version(3);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));

    // test reader
    auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema);
    ASSERT_OK(reader->prepare());
    TabletReaderParams params;
    ASSERT_OK(reader->open(params));

    auto read_chunk_ptr = ChunkFactory::new_chunk(*_schema, 1024);
    ASSERT_OK(reader->get_next(read_chunk_ptr.get()));
    ASSERT_EQ(1, read_chunk_ptr->num_rows());
    EXPECT_EQ(10, read_chunk_ptr->get(0)[0].get_int32());
    EXPECT_EQ(20, read_chunk_ptr->get(0)[1].get_int32());

    read_chunk_ptr->reset();
    ASSERT_TRUE(reader->get_next(read_chunk_ptr.get()).is_end_of_file());

    reader->close();
}

class LakeTabletReaderSpit : public TestBase {
public:
    LakeTabletReaderSpit() : TestBase(kTestDirectory) {
        _tablet_metadata = generate_simple_tablet_metadata(DUP_KEYS);
        _tablet_schema = TabletSchema::create(_tablet_metadata->schema());
        _schema = std::make_shared<Schema>(ChunkHelper::convert_schema(_tablet_schema));
    }

    void SetUp() override {
        clear_and_init_test_dir();
        CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    }

    void TearDown() override { remove_test_dir_ignore_error(); }

    TabletReaderParams generate_tablet_reader_params(TScanRange* scan_range) {
        TabletReaderParams params;
        params.splitted_scan_rows = 4;
        params.scan_dop = 4;
        params.plan_node_id = 1;
        params.start_key = std::vector<OlapTuple>();
        params.end_key = std::vector<OlapTuple>();
        params.scan_range = scan_range;
        return params;
    }

protected:
    void write_two_rowsets_with_three_segments() {
        std::vector<int> keys{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22};
        std::vector<int> vals{2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 22, 24, 26, 28, 30, 32, 34, 36, 38, 40, 42, 44};
        auto c0 = Int32Column::create();
        auto c1 = Int32Column::create();
        c0->append_numbers(keys.data(), keys.size() * sizeof(int));
        c1->append_numbers(vals.data(), vals.size() * sizeof(int));
        Chunk chunk({std::move(c0), std::move(c1)}, _schema);
        VersionedTablet tablet(_tablet_mgr.get(), _tablet_metadata);

        for (int rowset_index = 0; rowset_index < 2; ++rowset_index) {
            const int num_segments = 2 - rowset_index;
            ASSIGN_OR_ABORT(auto writer, tablet.new_writer(kHorizontal, next_id()));
            ASSERT_OK(writer->open());
            for (int segment_index = 0; segment_index < num_segments; ++segment_index) {
                ASSERT_OK(writer->write(chunk));
                ASSERT_OK(writer->finish());
            }
            ASSERT_EQ(num_segments, writer->segments().size());

            auto* rowset = _tablet_metadata->add_rowsets();
            rowset->set_overlapped(num_segments > 1);
            rowset->set_id(rowset_index + 1);
            rowset->set_num_rows(num_segments * chunk.num_rows());
            for (const auto& file : writer->segments()) {
                auto* segment_meta = rowset->add_segment_metas();
                segment_meta->set_filename(file.path);
                segment_meta->set_size(file.size.value());
            }
            writer->close();
        }
        _tablet_metadata->set_version(3);
        ASSERT_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    }

    // lake_scan_warm_index: checks the warmed ranges of a bundled (and optionally encrypted) segment.
    void check_warm_ranges_of_bundled_segment(bool encrypted);
    void write_single_segment(Chunk& chunk);
    void check_gin_equality_warm(bool tokenized);

    constexpr static const char* const kTestDirectory = "test_tablet_reader_split";

    std::shared_ptr<TabletMetadata> _tablet_metadata;
    std::shared_ptr<TabletSchema> _tablet_schema;
    std::shared_ptr<Schema> _schema;
    std::shared_ptr<TScanRange> _scan_range;
};

TEST_F(LakeTabletReaderSpit, test_reader_split) {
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

    VersionedTablet tablet(_tablet_mgr.get(), _tablet_metadata);

    {
        // write rowset 1 with 2 segments
        int64_t txn_id = next_id();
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

        const auto& files = writer->segments();
        ASSERT_EQ(2, files.size());

        // add rowset metadata
        auto* rowset = _tablet_metadata->add_rowsets();
        rowset->set_overlapped(true);
        rowset->set_id(1);
        rowset->set_num_rows(2 * (chunk0.num_rows() + chunk1.num_rows()));
        for (const auto& file : writer->segments()) {
            auto* segment_meta = rowset->add_segment_metas();
            segment_meta->set_filename(file.path);
            segment_meta->set_size(file.size.value());
        }

        writer->close();
    }

    {
        // write rowset 2 with 1 segment
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto writer, tablet.new_writer(kHorizontal, txn_id));
        ASSERT_OK(writer->open());

        // write rowset data
        // segment #1
        ASSERT_OK(writer->write(chunk0));
        ASSERT_OK(writer->write(chunk1));
        ASSERT_OK(writer->finish());

        const auto& files = writer->segments();
        ASSERT_EQ(1, files.size());

        // add rowset metadata
        auto* rowset = _tablet_metadata->add_rowsets();
        rowset->set_overlapped(false);
        rowset->set_id(2);
        rowset->set_num_rows(chunk0.num_rows() + chunk1.num_rows());
        for (const auto& file : writer->segments()) {
            auto* segment_meta = rowset->add_segment_metas();
            segment_meta->set_filename(file.path);
            segment_meta->set_size(file.size.value());
        }

        writer->close();
    }

    // write tablet metadata
    _tablet_metadata->set_version(3);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));

    {
        auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema, true, true);

        // construct scan_range
        TInternalScanRange internal_scan_range;
        internal_scan_range.__set_tablet_id(_tablet_metadata->id());
        internal_scan_range.__set_version(std::to_string(_tablet_metadata->version()));
        TScanRange scan_range;
        scan_range.__set_internal_scan_range(internal_scan_range);
        auto params = generate_tablet_reader_params(&scan_range);

        ASSERT_OK(reader->prepare());
        ASSERT_OK(reader->open(params));

        std::vector<pipeline::ScanSplitContextPtr> split_tasks;
        reader->get_split_tasks(&split_tasks);
        ASSERT_GT(split_tasks.size(), 0);

        reader->close();
    }

    {
        // test read data
        auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema, false, false);

        // construct scan_range
        TInternalScanRange internal_scan_range;
        internal_scan_range.__set_tablet_id(_tablet_metadata->id());
        internal_scan_range.__set_version(std::to_string(_tablet_metadata->version()));
        TScanRange scan_range;
        scan_range.__set_internal_scan_range(internal_scan_range);
        auto params = generate_tablet_reader_params(&scan_range);

        // construct rowid_range_option
        auto rowid_range_option = std::make_shared<RowidRangeOption>();
        Rowset rowset(_tablet_mgr.get(), _tablet_metadata, 1, 0 /* compaction_segment_limit */);
        auto segment = rowset.get_segments().back();
        auto sparse_range = std::make_shared<SparseRange<rowid_t>>(1, 21);
        rowid_range_option->add(&rowset, segment.get(), sparse_range, true);
        params.rowid_range_option = rowid_range_option;

        ASSERT_OK(reader->prepare());
        ASSERT_OK(reader->open(params));

        auto read_chunk_ptr = ChunkFactory::new_chunk(*_schema, 1024);
        read_chunk_ptr->reset();
        ASSERT_OK(reader->get_next(read_chunk_ptr.get()));
        ASSERT_EQ(20, read_chunk_ptr->num_rows());

        read_chunk_ptr->reset();
        ASSERT_TRUE(reader->get_next(read_chunk_ptr.get()).is_end_of_file());

        reader->close();
    }
}

class DISABLED_LakeLoadSegmentParallelTest : public TestBase {
public:
    DISABLED_LakeLoadSegmentParallelTest() : TestBase(kTestDirectory) {
        _tablet_metadata = std::make_shared<TabletMetadata>();
        _tablet_metadata->set_id(next_id());
        _tablet_metadata->set_version(1);
        //
        //  | column | type | KEY | NULL |
        //  +--------+------+-----+------+
        //  |   c0   |  INT | YES |  NO  |
        //  |   c1   |  INT | NO  |  NO  |
        auto schema = _tablet_metadata->mutable_schema();
        schema->set_id(next_id());
        schema->set_num_short_key_columns(1);
        schema->set_keys_type(DUP_KEYS);
        schema->set_num_rows_per_row_block(65535);
        auto c0 = schema->add_column();
        {
            c0->set_unique_id(next_id());
            c0->set_name("c0");
            c0->set_type("INT");
            c0->set_is_key(true);
            c0->set_is_nullable(false);
        }
        auto c1 = schema->add_column();
        {
            c1->set_unique_id(next_id());
            c1->set_name("c1");
            c1->set_type("INT");
            c1->set_is_key(false);
            c1->set_is_nullable(false);
        }

        _tablet_schema = TabletSchema::create(*schema);
        _schema = std::make_shared<Schema>(ChunkHelper::convert_schema(_tablet_schema));
    }

    void SetUp() override {
        clear_and_init_test_dir();
        CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    }

    void TearDown() override { remove_test_dir_ignore_error(); }

protected:
    constexpr static const char* const kTestDirectory = "test_lake_load_segment_parallel_test";

    std::shared_ptr<TabletMetadata> _tablet_metadata;
    std::shared_ptr<TabletSchema> _tablet_schema;
    std::shared_ptr<Schema> _schema;
};

TEST_F(DISABLED_LakeLoadSegmentParallelTest, test_normal) {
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

    const int segment_rows = chunk0.num_rows() + chunk1.num_rows();

    VersionedTablet tablet(_tablet_mgr.get(), _tablet_metadata);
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

        const auto& files = writer->segments();
        ASSERT_EQ(2, files.size());

        // add rowset metadata
        auto* rowset = _tablet_metadata->add_rowsets();
        rowset->set_overlapped(true);
        rowset->set_id(1);
        for (const auto& file : writer->segments()) {
            auto* segment_meta = rowset->add_segment_metas();
            segment_meta->set_filename(file.path);
            segment_meta->set_size(file.size.value());
        }

        writer->close();
    }

    // write tablet metadata
    _tablet_metadata->set_version(2);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));

    // test reader
    config::enable_load_segment_parallel = true;
    auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema);
    ASSERT_OK(reader->prepare());
    TabletReaderParams params;
    ASSERT_OK(reader->open(params));

    auto read_chunk_ptr = ChunkFactory::new_chunk(*_schema, 1024);
    for (int j = 0; j < 2; ++j) {
        read_chunk_ptr->reset();
        ASSERT_OK(reader->get_next(read_chunk_ptr.get()));
        ASSERT_EQ(segment_rows, read_chunk_ptr->num_rows());
        for (int i = 0, sz = k0.size(); i < sz; i++) {
            EXPECT_EQ(k0[i], read_chunk_ptr->get(i)[0].get_int32());
            EXPECT_EQ(v0[i], read_chunk_ptr->get(i)[1].get_int32());
        }
        for (int i = 0, sz = k1.size(); i < sz; i++) {
            EXPECT_EQ(k1[i], read_chunk_ptr->get(k0.size() + i)[0].get_int32());
            EXPECT_EQ(v1[i], read_chunk_ptr->get(k0.size() + i)[1].get_int32());
        }
    }

    read_chunk_ptr->reset();
    ASSERT_TRUE(reader->get_next(read_chunk_ptr.get()).is_end_of_file());

    reader->close();
}

class LakeDuplicateTablet10kColumnReaderTest : public TestBase {
public:
    LakeDuplicateTablet10kColumnReaderTest() : TestBase(kTestDirectory) {
        _tablet_metadata = generate_simple_tablet_metadata(DUP_KEYS, kColumnSize);
        _tablet_schema = TabletSchema::create(_tablet_metadata->schema());
        _schema = std::make_shared<Schema>(ChunkHelper::convert_schema(_tablet_schema));
    }

    void SetUp() override {
        clear_and_init_test_dir();
        CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    }

    void TearDown() override {
        remove_test_dir_ignore_error();
        Segment::toggle_batch_update_cache_mode(true);
    }

    void test_10k_column_read_perf_body(bool enable_batch_update, size_t* time_costs);

    StatusOr<std::pair<size_t, size_t>> testOneRoundGetColumnInit(const Chunk& chunk, size_t num_rows,
                                                                  size_t num_columns);

protected:
    constexpr static const char* const kTestDirectory = "test_duplicate_lake_tablet_reader_10k";
    constexpr static const size_t kColumnSize = 10000;

    std::shared_ptr<TabletMetadata> _tablet_metadata;
    std::shared_ptr<TabletSchema> _tablet_schema;
    std::shared_ptr<Schema> _schema;
};

static Chunk generate_chunk(SchemaPtr schema, size_t num_rows, size_t num_columns) {
    Columns columns;
    columns.reserve(num_columns);
    for (int i = 0; i < num_columns; ++i) {
        auto col = Int32Column::create();
        std::vector<int> col_v;
        col_v.reserve(num_rows);
        for (int j = 0; j < num_rows; ++j) {
            col_v.emplace_back(i * 1000 + j);
        }
        col->append_numbers(col_v.data(), col_v.size() * sizeof(int));
        columns.push_back(std::move(col));
    }
    return Chunk(std::move(columns), schema);
}

void LakeDuplicateTablet10kColumnReaderTest::test_10k_column_read_perf_body(bool enable_batch_update,
                                                                            size_t* time_costs) {
    Segment::toggle_batch_update_cache_mode(enable_batch_update);

    auto chunk = generate_chunk(_schema, 100, kColumnSize);
    const int segment_rows = chunk.num_rows();

    VersionedTablet tablet(_tablet_mgr.get(), _tablet_metadata);
    // clear historic rowsets
    _tablet_metadata->clear_rowsets();
    {
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto writer, tablet.new_writer(kHorizontal, txn_id));
        ASSERT_OK(writer->open());
        ASSERT_OK(writer->write(chunk));
        ASSERT_OK(writer->finish());

        const auto& files = writer->segments();
        ASSERT_EQ(1, files.size());
        auto* rowset = _tablet_metadata->add_rowsets();
        rowset->set_overlapped(true);
        rowset->set_id(1);
        for (const auto& file : writer->segments()) {
            auto* segment_meta = rowset->add_segment_metas();
            segment_meta->set_filename(file.path);
            segment_meta->set_size(file.size.value());
        }
        writer->close();
    }

    // write tablet metadata
    _tablet_metadata->set_version(2);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    int invocation_counter = 0;
    SyncPoint::GetInstance()->EnableProcessing();
    SyncPoint::GetInstance()->SetCallBack("lake::TabletManager::update_segment_cache_size",
                                          [&](void* arg) { ++invocation_counter; });
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("lake::TabletManager::update_segment_cache_size");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    ASSERT_EQ(0, invocation_counter);

    auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema);
    ASSERT_OK(reader->prepare());
    TabletReaderParams params;
    ASSERT_OK(reader->open(params));

    auto read_chunk_ptr = ChunkFactory::new_chunk(*_schema, 1024);
    read_chunk_ptr->reset();
    ASSERT_OK(reader->get_next(read_chunk_ptr.get()));
    ASSERT_EQ(segment_rows, read_chunk_ptr->num_rows());
    LOG(INFO) << "[BatchUpdateMode=" << enable_batch_update
              << "] Segment init time cost: " << reader->stats().segment_init_ns << "ns";
    if (time_costs != nullptr) {
        *time_costs = reader->stats().segment_init_ns;
    }
    if (enable_batch_update) {
        ASSERT_EQ(2, invocation_counter); // 1 segment open + 1 batch update
    } else {
        ASSERT_EQ(1 + kColumnSize, invocation_counter);
    }

    read_chunk_ptr->reset();
    ASSERT_TRUE(reader->get_next(read_chunk_ptr.get()).is_end_of_file());
    reader->close();
}

// Perf comparison details (columns=10000): batch=false, time_costs=1334756936ns; batch=true, time_costs=32745137ns. Perf diff times: 40.8x
TEST_F(LakeDuplicateTablet10kColumnReaderTest, test_10k_column_read_perf) {
    size_t time_costs_false = 0;
    size_t time_costs_true = 0;
    test_10k_column_read_perf_body(false, &time_costs_false);
    test_10k_column_read_perf_body(true, &time_costs_true);
    LOG(WARNING) << "Perf comparison details (columns=" << kColumnSize
                 << "): batch=false, time_costs=" << time_costs_false
                 << "ns; batch=true, time_costs=" << time_costs_true << "ns. Perf diff times: " << std::setprecision(3)
                 << (double)time_costs_false / time_costs_true << "x";
}

StatusOr<std::pair<size_t, size_t>> LakeDuplicateTablet10kColumnReaderTest::testOneRoundGetColumnInit(
        const Chunk& chunk, size_t num_rows, size_t num_columns) {
    const int segment_rows = chunk.num_rows();
    VersionedTablet tablet(_tablet_mgr.get(), _tablet_metadata);
    // clear all historic rowsets
    _tablet_metadata->clear_rowsets();
    {
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto writer, tablet.new_writer(kHorizontal, txn_id));
        RETURN_IF_ERROR(writer->open());
        RETURN_IF_ERROR(writer->write(chunk));
        RETURN_IF_ERROR(writer->finish());
        const auto& files = writer->segments();
        EXPECT_EQ(1, files.size());
        auto* rowset = _tablet_metadata->add_rowsets();
        rowset->set_overlapped(true);
        rowset->set_id(1);
        for (const auto& file : writer->segments()) {
            auto* segment_meta = rowset->add_segment_metas();
            segment_meta->set_filename(file.path);
            segment_meta->set_size(file.size.value());
        }
        writer->close();
    }

    _tablet_metadata->set_version(next_id());
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    int invocation_counter = 0;
    SyncPoint::GetInstance()->EnableProcessing();
    SyncPoint::GetInstance()->SetCallBack("lake::TabletManager::update_segment_cache_size",
                                          [&](void* arg) { ++invocation_counter; });
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("lake::TabletManager::update_segment_cache_size");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    EXPECT_EQ(0, invocation_counter);
    auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema);
    RETURN_IF_ERROR(reader->prepare());
    TabletReaderParams params;
    RETURN_IF_ERROR(reader->open(params));

    auto read_chunk_ptr = ChunkFactory::new_chunk(*_schema, 1024);
    read_chunk_ptr->reset();
    RETURN_IF_ERROR(reader->get_next(read_chunk_ptr.get()));
    EXPECT_EQ(segment_rows, read_chunk_ptr->num_rows());
    read_chunk_ptr->reset();
    EXPECT_TRUE(reader->get_next(read_chunk_ptr.get()).is_end_of_file());
    reader->close();
    return std::make_pair(reader->stats().segment_init_ns, invocation_counter);
}

// Perf comparison details(Columns=5000): batch=false, time_costs=268474431ns; batch=true, time_costs=13515903ns. Perf diff times: 19.9x
// This case takes time, disable it by default.
TEST_F(LakeDuplicateTablet10kColumnReaderTest, DISABLED_test_bench_5kcolumn_init) {
    constexpr size_t num_columns = 5000;
    constexpr size_t num_rows = 100;
    constexpr size_t round = 10;
    _tablet_metadata = generate_simple_tablet_metadata(DUP_KEYS, num_columns);
    _tablet_schema = TabletSchema::create(_tablet_metadata->schema());
    _schema = std::make_shared<Schema>(ChunkHelper::convert_schema(_tablet_schema));
    auto chunk = generate_chunk(_schema, num_rows, num_columns);

    size_t total_time_ns_false = 0;
    Segment::toggle_batch_update_cache_mode(false);
    {
        size_t total_invocations = 0;
        for (int i = 0; i < round; ++i) {
            auto result = testOneRoundGetColumnInit(chunk, num_rows, num_columns);
            ASSERT_OK(result.status());
            auto [time_cost, invocation_counter] = result.value();
            total_time_ns_false += time_cost;
            total_invocations += invocation_counter;
        }
        LOG(INFO) << "[BatchUpdateMode=false] Done running " << round
                  << " round, average time cost: " << total_time_ns_false / round
                  << "ns, average update cache invocation: " << total_invocations / round;
    }
    size_t total_time_ns_true = 0;
    Segment::toggle_batch_update_cache_mode(true);
    {
        size_t total_invocations = 0;
        for (int i = 0; i < round; ++i) {
            auto result = testOneRoundGetColumnInit(chunk, num_rows, num_columns);
            ASSERT_OK(result.status());
            auto [time_cost, invocation_counter] = result.value();
            total_time_ns_true += time_cost;
            total_invocations += invocation_counter;
        }
        LOG(INFO) << "[BatchUpdateMode=true] Done running " << round
                  << " round, average time cost: " << total_time_ns_true / round
                  << "ns, average update cache invocation: " << total_invocations / round;
    }
    LOG(WARNING) << "Perf comparison details(Columns=" << num_columns
                 << "): batch=false, time_costs=" << total_time_ns_false / round
                 << "ns; batch=true, time_costs=" << total_time_ns_true / round
                 << "ns. Perf diff times: " << std::setprecision(3) << (double)total_time_ns_false / total_time_ns_true
                 << "x";
}

// Test case for issue: PhysicalSplitMorselQueue crashes when tablet has no rowsets
// This test verifies that TabletReader::open correctly handles empty rowsets
// when need_split is true, preventing SIGSEGV in PhysicalSplitMorselQueue::_cur_rowset
TEST_F(LakeDuplicateTabletReaderTest, test_read_empty_tablet_with_split) {
    // Create a tablet metadata without any rowsets (empty tablet)
    // Do not add any rowsets to _tablet_metadata

    // write tablet metadata (version 2, but no rowsets)
    _tablet_metadata->set_version(2);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));

    // test reader with need_split = true
    auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema,
                                                 /*need_split=*/true, /*could_split_physically=*/true);
    ASSERT_OK(reader->prepare());

    TabletReaderParams params;
    params.splitted_scan_rows = 16384; // Set a non-zero value
    // This should not crash even with need_split=true and empty rowsets
    ASSERT_OK(reader->open(params));

    auto read_chunk_ptr = ChunkFactory::new_chunk(*_schema, 1024);
    read_chunk_ptr->reset();
    // Should return end of file immediately for empty tablet
    ASSERT_TRUE(reader->get_next(read_chunk_ptr.get()).is_end_of_file());

    reader->close();
}

// Verify that DeferOp in get_segment_iterators waits for all parallel tasks
// before returning on error, preventing use-after-free of captured references.
TEST_F(LakeDuplicateTabletReaderTest, test_parallel_read_error_waits_all_futures) {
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

    VersionedTablet tablet(_tablet_mgr.get(), _tablet_metadata);

    // Write rowset 1
    {
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto writer, tablet.new_writer(kHorizontal, txn_id));
        ASSERT_OK(writer->open());
        ASSERT_OK(writer->write(chunk0));
        ASSERT_OK(writer->write(chunk1));
        ASSERT_OK(writer->finish());

        auto* rowset = _tablet_metadata->add_rowsets();
        rowset->set_overlapped(false);
        rowset->set_id(1);
        for (const auto& file : writer->segments()) {
            auto* segment_meta = rowset->add_segment_metas();
            segment_meta->set_filename(file.path);
            segment_meta->set_size(file.size.value());
        }
        writer->close();
    }

    // Write rowset 2
    {
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto writer, tablet.new_writer(kHorizontal, txn_id));
        ASSERT_OK(writer->open());
        ASSERT_OK(writer->write(chunk0));
        ASSERT_OK(writer->write(chunk1));
        ASSERT_OK(writer->finish());

        auto* rowset = _tablet_metadata->add_rowsets();
        rowset->set_overlapped(false);
        rowset->set_id(2);
        for (const auto& file : writer->segments()) {
            auto* segment_meta = rowset->add_segment_metas();
            segment_meta->set_filename(file.path);
            segment_meta->set_size(file.size.value());
        }
        writer->close();
    }

    _tablet_metadata->set_version(3);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));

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
    SyncPoint::GetInstance()->SetCallBack("TabletReader::get_segment_iterators::parallel_read", [&](void* arg) {
        if (total_hits.fetch_add(1) == 0) {
            *static_cast<Status*>(arg) = Status::IOError("injected");
        }
    });

    auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema);
    ASSERT_OK(reader->prepare());
    TabletReaderParams params;
    auto st = reader->open(params);
    ASSERT_FALSE(st.ok());
    ASSERT_GE(total_hits.load(), 2);
    // The injected error precedes rowset->read(), so only the other task reads a segment.
    // Its successful read must still be included after the error path waits for it.
    EXPECT_EQ(2, reader->stats().rowsets_read_count);
    EXPECT_EQ(1, reader->stats().segments_read_count);
    EXPECT_EQ(1, reader->stats().phy_segments_count);
}

// The segment readers read ahead only in StarOS builds (see SegmentIterator::_read_ahead_blocks()).
#ifdef USE_STAROS
// A local file system whose files accept cache warm-ups, as starlet's do, so that segment readers build real read-ahead
// windows on local segment files. A warm-up only returns a handle; the reads go to the local file as before.
class WarmableFileSystem final : public FileSystem {
public:
    explicit WarmableFileSystem(std::shared_ptr<FileSystem> fs) : _fs(std::move(fs)) {}

    std::atomic<int64_t> warms{0};
    // Blocks each warm-up reports it queued for a fetch: 0 as when the files are cached.
    std::atomic<size_t> submitted{1};
    // The next segment reader that opens a file whose name ends with this fails to open it, once.
    std::string fail_once;

    StatusOr<std::unique_ptr<RandomAccessFile>> new_random_access_file(const RandomAccessFileOptions& opts,
                                                                       const std::string& fname) override {
        if (opts.remote_read_retainable && !fail_once.empty() && fname.ends_with(fail_once)) {
            fail_once.clear();
            return Status::IOError("injected");
        }
        ASSIGN_OR_RETURN(auto file, _fs->new_random_access_file(opts, fname));
        std::shared_ptr<io::SeekableInputStream> stream =
                std::make_shared<WarmableStream>(std::move(file), &warms, &submitted);
        return std::make_unique<RandomAccessFile>(std::move(stream), fname);
    }
    Type type() const override { return _fs->type(); }
    StatusOr<std::unique_ptr<SequentialFile>> new_sequential_file(const SequentialFileOptions& opts,
                                                                  const std::string& fname) override {
        return _fs->new_sequential_file(opts, fname);
    }
    StatusOr<std::unique_ptr<WritableFile>> new_writable_file(const WritableFileOptions& opts,
                                                              const std::string& fname) override {
        return _fs->new_writable_file(opts, fname);
    }
    StatusOr<std::unique_ptr<WritableFile>> new_writable_file(const std::string& fname) override {
        return _fs->new_writable_file(fname);
    }
    Status path_exists(const std::string& fname) override { return _fs->path_exists(fname); }
    Status get_children(const std::string& dir, std::vector<std::string>* result) override {
        return _fs->get_children(dir, result);
    }
    Status iterate_dir(const std::string& dir, const std::function<bool(std::string_view)>& cb) override {
        return _fs->iterate_dir(dir, cb);
    }
    Status iterate_dir2(const std::string& dir, const std::function<bool(DirEntry)>& cb) override {
        return _fs->iterate_dir2(dir, cb);
    }
    Status delete_file(const std::string& fname) override { return _fs->delete_file(fname); }
    Status create_dir(const std::string& dirname) override { return _fs->create_dir(dirname); }
    Status create_dir_if_missing(const std::string& dirname, bool* created) override {
        return _fs->create_dir_if_missing(dirname, created);
    }
    Status create_dir_recursive(const std::string& dirname) override { return _fs->create_dir_recursive(dirname); }
    Status delete_dir(const std::string& dirname) override { return _fs->delete_dir(dirname); }
    Status delete_dir_recursive(const std::string& dirname) override { return _fs->delete_dir_recursive(dirname); }
    Status sync_dir(const std::string& dirname) override { return _fs->sync_dir(dirname); }
    StatusOr<bool> is_directory(const std::string& path) override { return _fs->is_directory(path); }
    Status canonicalize(const std::string& path, std::string* result) override {
        return _fs->canonicalize(path, result);
    }
    StatusOr<uint64_t> get_file_size(const std::string& fname) override { return _fs->get_file_size(fname); }
    StatusOr<uint64_t> get_file_modified_time(const std::string& fname) override {
        return _fs->get_file_modified_time(fname);
    }
    Status rename_file(const std::string& src, const std::string& target) override {
        return _fs->rename_file(src, target);
    }
    Status link_file(const std::string& old_path, const std::string& new_path) override {
        return _fs->link_file(old_path, new_path);
    }

private:
    class Handle final : public io::CacheWarmHandle {
    public:
        explicit Handle(size_t submitted) : _submitted(submitted) {}
        size_t submitted_blocks() const override { return _submitted; }
        size_t pending_blocks() const override { return 0; }

    private:
        const size_t _submitted;
    };
    class WarmableStream final : public io::SeekableInputStreamWrapper {
    public:
        WarmableStream(std::unique_ptr<RandomAccessFile> file, std::atomic<int64_t>* warms,
                       const std::atomic<size_t>* submitted)
                : io::SeekableInputStreamWrapper(file.get(), kDontTakeOwnership),
                  _file(std::move(file)),
                  _warms(warms),
                  _submitted(submitted) {}
        StatusOr<std::shared_ptr<io::CacheWarmHandle>> warm_cache_async(int64_t, size_t, bool) override {
            _warms->fetch_add(1);
            return std::make_shared<Handle>(_submitted->load());
        }

    private:
        std::unique_ptr<RandomAccessFile> _file;
        std::atomic<int64_t>* _warms;
        const std::atomic<size_t>* _submitted;
    };

    std::shared_ptr<FileSystem> _fs;
};

// Real read-ahead windows: with files that can warm the cache, a non-split query scan of one rowset of three segments
// starts the read-ahead of the two segments after the first while it reads the first, and reports them in
// SegmentReadAheadStarted. Nothing starts early with lake_scan_read_ahead_segments = 0 or without the scheduler, and
// the rows are the same in every case.
TEST_F(LakeDuplicateTabletReaderTest, test_read_ahead_starts_segment_windows) {
    VersionedTablet tablet(_tablet_mgr.get(), _tablet_metadata);
    std::vector<std::pair<int, int>> expected;
    {
        ASSIGN_OR_ABORT(auto writer, tablet.new_writer(kHorizontal, next_id()));
        ASSERT_OK(writer->open());
        for (int s = 0; s < 3; s++) {
            std::vector<int> k(20000);
            std::vector<int> v(20000);
            for (int i = 0; i < 20000; i++) {
                k[i] = s * 20000 + i;
                v[i] = k[i] * 3;
                expected.emplace_back(k[i], v[i]);
            }
            auto c0 = Int32Column::create();
            auto c1 = Int32Column::create();
            c0->append_numbers(k.data(), k.size() * sizeof(int));
            c1->append_numbers(v.data(), v.size() * sizeof(int));
            ASSERT_OK(writer->write(Chunk({std::move(c0), std::move(c1)}, _schema)));
            ASSERT_OK(writer->finish());
        }
        auto* rowset = _tablet_metadata->add_rowsets();
        rowset->set_overlapped(false);
        rowset->set_id(1);
        for (const auto& file : writer->segments()) {
            auto* segment_meta = rowset->add_segment_metas();
            segment_meta->set_filename(file.path);
            segment_meta->set_size(file.size.value());
        }
        ASSERT_EQ(3, rowset->segment_metas_size());
        writer->close();
    }
    _tablet_metadata->set_version(2);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));

    ASSIGN_OR_ABORT(auto local_fs, FileSystemFactory::CreateSharedFromString(kTestDirectory));
    auto fs = std::make_shared<WarmableFileSystem>(local_fs);
    const bool scheduler_was_enabled = remote_io_scheduler_enabled();
    DeferOp restore([&] { g_remote_io_scheduler_enabled.store(scheduler_was_enabled); });
    ConfigResetGuard<int32_t> window_guard(&config::remote_prefetch_window_blocks, 128);

    auto scan = [&](bool scheduler, int32_t segments_ahead, OlapReaderStatistics* stats,
                    ColumnPredicate* pred = nullptr, bool use_page_cache = false) {
        g_remote_io_scheduler_enabled.store(scheduler);
        ConfigResetGuard<int32_t> ahead_guard(&config::lake_scan_read_ahead_segments, segments_ahead);
        auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema);
        CHECK_OK(reader->prepare());
        TabletReaderParams params;
        params.reader_type = ReaderType::READER_QUERY;
        params.lake_io_opts.fill_data_cache = true;
        params.lake_io_opts.fs = fs;
        params.lake_io_opts.remote_read = RemoteReadContext::for_query(1, 1, 0, 42);
        params.use_page_cache = use_page_cache;
        if (pred != nullptr) {
            PredicateAndNode root;
            root.add_child(PredicateColumnNode(pred));
            params.pred_tree = PredicateTree::create(std::move(root));
        }
        CHECK_OK(reader->open(params));
        std::vector<std::pair<int, int>> rows;
        auto chunk = ChunkFactory::new_chunk(*_schema, 4096);
        while (true) {
            chunk->reset();
            Status st = reader->get_next(chunk.get());
            if (st.is_end_of_file()) {
                break;
            }
            CHECK_OK(st);
            for (size_t i = 0; i < chunk->num_rows(); i++) {
                rows.emplace_back(chunk->get(i)[0].get_int32(), chunk->get(i)[1].get_int32());
            }
        }
        reader->close();
        *stats = reader->stats();
        return rows;
    };

    // A segment started early builds its chunks only when its turn comes, so the started ones hold none meanwhile.
    int started_early = 0;
    int started_with_chunks = 0;
    auto* sync = SyncPoint::GetInstance();
    sync->SetCallBack("SegmentIterator::start_read_ahead::initialized", [&](void* arg) {
        started_early++;
        started_with_chunks += *static_cast<bool*>(arg) ? 1 : 0;
    });
    sync->EnableProcessing();
    OlapReaderStatistics stats;
    EXPECT_EQ(expected, scan(true, 16, &stats));
    sync->DisableProcessing();
    sync->ClearCallBack("SegmentIterator::start_read_ahead::initialized");
    // The first segment reads ahead at its own turn; the two after it start while it is read.
    EXPECT_EQ(2, stats.segment_read_ahead_started);
    EXPECT_EQ(2, started_early);
    EXPECT_EQ(0, started_with_chunks);
    EXPECT_GT(fs->warms.load(), 0);
    EXPECT_EQ(0, stats.remote_prefetch_idle_windows);

    // With the files cached, each segment fills its window once and asks for nothing more, and none starts early.
    const int64_t uncached_warms = fs->warms.load();
    fs->submitted = 0;
    EXPECT_EQ(expected, scan(true, 16, &stats));
    EXPECT_EQ(0, stats.segment_read_ahead_started);
    EXPECT_EQ(3, stats.remote_prefetch_idle_windows);
    EXPECT_LE(fs->warms.load() - uncached_warms, uncached_warms);

    // A predicate every row passes: each segment reads its first chunk with late materialization, then switches
    // context, which rebuilds the window of a segment that reads ahead. An idle window is kept: one per segment.
    std::unique_ptr<ColumnPredicate> all_rows(new_column_ge_predicate(get_type_info(TYPE_INT), 1, "0"));
    EXPECT_EQ(expected, scan(true, 16, &stats, all_rows.get()));
    EXPECT_GT(stats.late_materialize_rows, 0);
    EXPECT_LT(stats.late_materialize_rows, static_cast<int64_t>(expected.size()));
    EXPECT_EQ(3, stats.remote_prefetch_idle_windows);
    EXPECT_EQ(0, stats.segment_read_ahead_started);
    fs->submitted = 1;

    // Runs `check` with a page cache of its own (standard UT initialization leaves the global one unavailable).
    auto with_page_cache = [&](const std::function<void()>& check) {
        auto previous_page_cache = DataCache::GetInstance()->page_cache_ptr();
        auto engine = std::make_shared<LRUCacheEngine>();
        ASSERT_OK(engine->init(MemCacheOptions{.mem_space_size = 64 * 1024 * 1024}));
        DataCache::GetInstance()->set_page_cache(std::make_shared<StoragePageCache>(engine.get()));
        DeferOp restore_page_cache([&] { DataCache::GetInstance()->set_page_cache(previous_page_cache); });
        check();
    };

    // The same switch on files that are not cached, reading through a page cache: the switch reads the pages at the
    // reader's position into the page cache before it rebuilds the window, which must not take the segment as cached.
    with_page_cache([&] {
        EXPECT_EQ(expected, scan(true, 16, &stats, all_rows.get(), true /* use_page_cache */));
        EXPECT_GT(stats.late_materialize_rows, 0);
        EXPECT_LT(stats.late_materialize_rows, static_cast<int64_t>(expected.size()));
        EXPECT_EQ(0, stats.remote_prefetch_idle_windows);
        EXPECT_EQ(2, stats.segment_read_ahead_started);
    });

    // A reader whose predicate column has its first page in the page cache, read there by another reader, while the
    // column it reads late needs a fetch: the segment is not taken as cached.
    with_page_cache([&] {
        // Reads the first page of v in the first segment (the others hold no 1) and, no row passing, nothing of k.
        std::unique_ptr<ColumnPredicate> no_row(new_column_eq_predicate(get_type_info(TYPE_INT), 1, "1"));
        EXPECT_TRUE(scan(true, 16, &stats, no_row.get(), true /* use_page_cache */).empty());
        EXPECT_EQ(expected, scan(true, 16, &stats, all_rows.get(), true /* use_page_cache */));
        EXPECT_EQ(0, stats.remote_prefetch_idle_windows);
        EXPECT_EQ(2, stats.segment_read_ahead_started);
    });

    // Each segment still reads ahead at its own turn.
    int64_t warms = fs->warms.load();
    EXPECT_EQ(expected, scan(true, 0, &stats));
    EXPECT_EQ(0, stats.segment_read_ahead_started);
    EXPECT_GT(fs->warms.load(), warms);

    warms = fs->warms.load();
    EXPECT_EQ(expected, scan(false, 16, &stats));
    EXPECT_EQ(0, stats.segment_read_ahead_started);
    EXPECT_EQ(warms, fs->warms.load());
}

// A segment reader that fails to initialize while it is started early is not initialized again when its turn comes,
// which could read with what the failed initialization left behind: its read returns the error, as it does when the
// reader is initialized at its turn.
TEST_F(LakeDuplicateTabletReaderTest, test_read_ahead_keeps_init_error) {
    VersionedTablet tablet(_tablet_mgr.get(), _tablet_metadata);
    std::string last_segment;
    {
        ASSIGN_OR_ABORT(auto writer, tablet.new_writer(kHorizontal, next_id()));
        ASSERT_OK(writer->open());
        for (int s = 0; s < 3; s++) {
            std::vector<int> k(20000);
            std::iota(k.begin(), k.end(), s * 20000);
            auto c0 = Int32Column::create();
            auto c1 = Int32Column::create();
            c0->append_numbers(k.data(), k.size() * sizeof(int));
            c1->append_numbers(k.data(), k.size() * sizeof(int));
            ASSERT_OK(writer->write(Chunk({std::move(c0), std::move(c1)}, _schema)));
            ASSERT_OK(writer->finish());
        }
        auto* rowset = _tablet_metadata->add_rowsets();
        rowset->set_overlapped(false);
        rowset->set_id(1);
        for (const auto& file : writer->segments()) {
            auto* segment_meta = rowset->add_segment_metas();
            segment_meta->set_filename(file.path);
            segment_meta->set_size(file.size.value());
            last_segment = file.path;
        }
        writer->close();
    }
    _tablet_metadata->set_version(2);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));

    ASSIGN_OR_ABORT(auto local_fs, FileSystemFactory::CreateSharedFromString(kTestDirectory));
    auto fs = std::make_shared<WarmableFileSystem>(local_fs);
    const bool scheduler_was_enabled = remote_io_scheduler_enabled();
    DeferOp restore([&] { g_remote_io_scheduler_enabled.store(scheduler_was_enabled); });
    g_remote_io_scheduler_enabled.store(true);
    ConfigResetGuard<int32_t> window_guard(&config::remote_prefetch_window_blocks, 128);

    // Reads the whole tablet with the last segment's file failing to open once; returns the first error.
    auto scan = [&](int32_t segments_ahead, int64_t* rows, OlapReaderStatistics* stats) {
        ConfigResetGuard<int32_t> ahead_guard(&config::lake_scan_read_ahead_segments, segments_ahead);
        fs->fail_once = last_segment;
        auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema);
        CHECK_OK(reader->prepare());
        TabletReaderParams params;
        params.reader_type = ReaderType::READER_QUERY;
        params.lake_io_opts.fill_data_cache = true;
        params.lake_io_opts.fs = fs;
        params.lake_io_opts.remote_read = RemoteReadContext::for_query(1, 1, 0, 42);
        CHECK_OK(reader->open(params));
        auto chunk = ChunkFactory::new_chunk(*_schema, 4096);
        *rows = 0;
        Status st;
        while (true) {
            chunk->reset();
            st = reader->get_next(chunk.get());
            if (!st.ok()) {
                break;
            }
            *rows += chunk->num_rows();
        }
        reader->close();
        *stats = reader->stats();
        return st;
    };

    int64_t rows = 0;
    OlapReaderStatistics stats;
    // Started early: the failed start stops the read-ahead, and the reader's turn returns the error.
    Status st = scan(16, &rows, &stats);
    EXPECT_TRUE(st.is_io_error()) << st;
    EXPECT_EQ(1, stats.segment_read_ahead_started);
    EXPECT_EQ(40000, rows);
    // Initialized at its turn: the same error.
    st = scan(0, &rows, &stats);
    EXPECT_TRUE(st.is_io_error()) << st;
    EXPECT_EQ(0, stats.segment_read_ahead_started);
    EXPECT_EQ(40000, rows);
}

// A non-split query scan reads ahead across the segments of a rowset, not only across rowsets. While the remote I/O
// scheduler runs, every rowset hands each of its segments to the union of the tablet, which gets the next segment
// ready (SegmentIterator::start_read_ahead initializes it) while it reads the current one. A local segment has no
// read-ahead window, so the union starts only the first segment ahead and then reads on as usual.
TEST_F(LakeDuplicateTabletReaderTest, test_read_ahead_across_segments_of_a_rowset) {
    VersionedTablet tablet(_tablet_mgr.get(), _tablet_metadata);
    std::vector<int> expected;
    // Writes a rowset whose segments do not overlap, 10 keys each from |first_key| up.
    auto write_rowset = [&](uint32_t id, int segments, int first_key) {
        ASSIGN_OR_ABORT(auto writer, tablet.new_writer(kHorizontal, next_id()));
        ASSERT_OK(writer->open());
        for (int i = 0; i < segments; i++) {
            std::vector<int> k(10);
            std::iota(k.begin(), k.end(), first_key + 10 * i);
            expected.insert(expected.end(), k.begin(), k.end());
            auto c0 = Int32Column::create();
            auto c1 = Int32Column::create();
            c0->append_numbers(k.data(), k.size() * sizeof(int));
            c1->append_numbers(k.data(), k.size() * sizeof(int));
            ASSERT_OK(writer->write(Chunk({std::move(c0), std::move(c1)}, _schema)));
            ASSERT_OK(writer->finish());
        }
        auto* rowset = _tablet_metadata->add_rowsets();
        rowset->set_overlapped(false);
        rowset->set_id(id);
        for (const auto& file : writer->segments()) {
            auto* segment_meta = rowset->add_segment_metas();
            segment_meta->set_filename(file.path);
            segment_meta->set_size(file.size.value());
        }
        ASSERT_EQ(segments, rowset->segment_metas_size());
        writer->close();
        _tablet_metadata->set_version(_tablet_metadata->version() + 1);
        CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    };

    const bool scheduler_was_enabled = remote_io_scheduler_enabled();
    DeferOp restore([&] { g_remote_io_scheduler_enabled.store(scheduler_was_enabled); });
    ConfigResetGuard<int32_t> segments_guard(&config::lake_scan_read_ahead_segments, 16);
    ConfigResetGuard<int32_t> window_guard(&config::remote_prefetch_window_blocks, 128);

    // Reads the tablet as a query that fills the cache (or not, |fill_cache|), returning the keys and setting
    // |early_inits| to the segment readers initialized by the first chunk beyond the one it is read from.
    int64_t started = -1;
    auto scan = [&](bool scheduler, bool asc, int64_t* early_inits, bool fill_cache = true) {
        g_remote_io_scheduler_enabled.store(scheduler);
        auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema);
        reader->set_is_asc_hint(asc);
        CHECK_OK(reader->prepare());
        TabletReaderParams params;
        params.reader_type = ReaderType::READER_QUERY;
        params.lake_io_opts.fill_data_cache = fill_cache;
        params.lake_io_opts.remote_read = RemoteReadContext::for_query(1, 1, 0, 42);
        CHECK_OK(reader->open(params));
        std::vector<int> keys;
        auto chunk = ChunkFactory::new_chunk(*_schema, 1024);
        auto& inits = StorageMetrics::instance()->segment_read_total;
        const int64_t inits_before = inits.value();
        for (bool first = true;; first = false) {
            chunk->reset();
            Status st = reader->get_next(chunk.get());
            if (st.is_end_of_file()) {
                break;
            }
            CHECK_OK(st);
            if (first) {
                *early_inits = inits.value() - inits_before - 1;
            }
            for (size_t i = 0; i < chunk->num_rows(); i++) {
                keys.push_back(chunk->get(i)[0].get_int32());
            }
        }
        reader->close();
        started = reader->stats().segment_read_ahead_started;
        return keys;
    };

    for (int rowsets = 1; rowsets <= 2; rowsets++) {
        // One compacted rowset of three segments, then a second rowset of two.
        if (rowsets == 1) {
            write_rowset(1, 3, 0);
        } else {
            write_rowset(2, 2, 100);
        }
        int64_t early_inits = -1;
        EXPECT_EQ(expected, scan(true, true, &early_inits)) << rowsets;
        EXPECT_EQ(1, early_inits) << rowsets;
        // Local files cannot warm: the first warm-up of the segment started early disables its window, so it does not
        // count as started and the segments after it are not prepared early.
        EXPECT_EQ(0, started) << rowsets;
        // A scan that does not fill the cache has no read-ahead windows, so nothing is prepared early either.
        EXPECT_EQ(expected, scan(true, true, &early_inits, false)) << rowsets;
        EXPECT_EQ(0, early_inits) << rowsets;
        EXPECT_EQ(expected, scan(false, true, &early_inits)) << rowsets;
        EXPECT_EQ(0, early_inits) << rowsets;
        // A descending scan does not read ahead, and keeps its order of the rowsets.
        scan(true, false, &early_inits);
        EXPECT_EQ(0, early_inits) << rowsets;
        {
            ConfigResetGuard<int32_t> off(&config::lake_scan_read_ahead_segments, 0);
            EXPECT_EQ(expected, scan(true, true, &early_inits)) << rowsets;
            EXPECT_EQ(0, early_inits) << rowsets;
        }
    }
}

// A compaction reader reads ahead by its own budget (LakeIOOptions::compaction_prefetch_blocks), not by the query
// window: with no budget it warms nothing even though remote_prefetch_window_blocks is set, with one it warms its input
// segment files, and it returns the same rows either way.
TEST_F(LakeDuplicateTabletReaderTest, test_compaction_reads_ahead_by_its_budget) {
    VersionedTablet tablet(_tablet_mgr.get(), _tablet_metadata);
    std::vector<std::pair<int, int>> expected;
    {
        ASSIGN_OR_ABORT(auto writer, tablet.new_writer(kHorizontal, next_id()));
        ASSERT_OK(writer->open());
        for (int s = 0; s < 3; s++) {
            std::vector<int> k(20000);
            std::vector<int> v(20000);
            for (int i = 0; i < 20000; i++) {
                k[i] = s * 20000 + i;
                v[i] = k[i] * 3;
                expected.emplace_back(k[i], v[i]);
            }
            auto c0 = Int32Column::create();
            auto c1 = Int32Column::create();
            c0->append_numbers(k.data(), k.size() * sizeof(int));
            c1->append_numbers(v.data(), v.size() * sizeof(int));
            ASSERT_OK(writer->write(Chunk({std::move(c0), std::move(c1)}, _schema)));
            ASSERT_OK(writer->finish());
        }
        auto* rowset = _tablet_metadata->add_rowsets();
        rowset->set_overlapped(false);
        rowset->set_id(1);
        for (const auto& file : writer->segments()) {
            auto* segment_meta = rowset->add_segment_metas();
            segment_meta->set_filename(file.path);
            segment_meta->set_size(file.size.value());
        }
        ASSERT_EQ(3, rowset->segment_metas_size());
        writer->close();
    }
    _tablet_metadata->set_version(2);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));

    ASSIGN_OR_ABORT(auto local_fs, FileSystemFactory::CreateSharedFromString(kTestDirectory));
    auto fs = std::make_shared<WarmableFileSystem>(local_fs);
    const bool scheduler_was_enabled = remote_io_scheduler_enabled();
    DeferOp restore([&] { g_remote_io_scheduler_enabled.store(scheduler_was_enabled); });
    g_remote_io_scheduler_enabled.store(true);
    ConfigResetGuard<int32_t> window_guard(&config::remote_prefetch_window_blocks, 128);

    auto compact_read = [&](int32_t prefetch_blocks) {
        auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema);
        CHECK_OK(reader->prepare());
        TabletReaderParams params;
        params.reader_type = ReaderType::READER_CUMULATIVE_COMPACTION;
        params.lake_io_opts.fill_data_cache = true;
        params.lake_io_opts.fs = fs;
        params.lake_io_opts.remote_read =
                RemoteReadContext::for_background(RemoteReadContext::Workload::COMPACTION, 42);
        params.lake_io_opts.compaction_prefetch_blocks = prefetch_blocks;
        CHECK_OK(reader->open(params));
        std::vector<std::pair<int, int>> rows;
        auto chunk = ChunkFactory::new_chunk(*_schema, 4096);
        while (true) {
            chunk->reset();
            Status st = reader->get_next(chunk.get());
            if (st.is_end_of_file()) {
                break;
            }
            CHECK_OK(st);
            for (size_t i = 0; i < chunk->num_rows(); i++) {
                rows.emplace_back(chunk->get(i)[0].get_int32(), chunk->get(i)[1].get_int32());
            }
        }
        reader->close();
        return rows;
    };

    EXPECT_EQ(expected, compact_read(0));
    EXPECT_EQ(0, fs->warms.load());

    EXPECT_EQ(expected, compact_read(4));
    EXPECT_GT(fs->warms.load(), 0);
}
#endif // USE_STAROS

// Regression: TabletReaderParams::has_predicate_above_iterator must reach SegmentReadOptions
// through the lake reader path (TabletReader::get_segment_iterators builds RowsetReadOptions,
// Rowset::read builds SegmentReadOptions). Before the fix, lake/tablet_reader.cpp dropped the
// flag when copying params into RowsetReadOptions, so the whole chain delivered the default
// (false) to SegmentIterator and could not apply the configured top-k underfill fallback policy.
TEST_F(LakeDuplicateTabletReaderTest, test_propagate_has_predicate_above_iterator) {
    std::vector<int> k0{1, 2, 3, 4, 5};
    std::vector<int> v0{2, 4, 6, 8, 10};
    auto c0 = Int32Column::create();
    auto c1 = Int32Column::create();
    c0->append_numbers(k0.data(), k0.size() * sizeof(int));
    c1->append_numbers(v0.data(), v0.size() * sizeof(int));
    Chunk chunk0({std::move(c0), std::move(c1)}, _schema);

    VersionedTablet tablet(_tablet_mgr.get(), _tablet_metadata);
    {
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto writer, tablet.new_writer(kHorizontal, txn_id));
        ASSERT_OK(writer->open());
        ASSERT_OK(writer->write(chunk0));
        ASSERT_OK(writer->finish());

        auto* rowset = _tablet_metadata->add_rowsets();
        rowset->set_overlapped(false);
        rowset->set_id(1);
        for (const auto& file : writer->segments()) {
            auto* segment_meta = rowset->add_segment_metas();
            segment_meta->set_filename(file.path);
            segment_meta->set_size(file.size.value());
        }
        writer->close();
    }
    _tablet_metadata->set_version(2);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));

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

    auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema);
    ASSERT_OK(reader->prepare());
    TabletReaderParams params;
    params.has_predicate_above_iterator = true;
    ASSERT_OK(reader->open(params));

    auto read_chunk_ptr = ChunkFactory::new_chunk(*_schema, 1024);
    (void)reader->get_next(read_chunk_ptr.get());
    reader->close();

    ASSERT_TRUE(seen);
    EXPECT_TRUE(propagated);
}

// Drives the lake prepared-physical-split SEED path: with enable_prepared_physical_split_scan set,
// TabletReader::open runs build_prepared_tablet_read_state -> build_initial_coarse_split_tasks, and
// get_split_tasks returns INITIAL_COARSE seed tasks carrying the shared prepared read state -- rather
// than the force-split PhysicalSplitMorselQueue path taken when the flag is off.
TEST_F(LakeTabletReaderSpit, test_prepared_physical_split_seed) {
    std::vector<int> keys{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22};
    std::vector<int> vals{2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 22, 24, 26, 28, 30, 32, 34, 36, 38, 40, 42, 44};
    auto make_chunk = [&]() {
        auto c0 = Int32Column::create();
        auto c1 = Int32Column::create();
        c0->append_numbers(keys.data(), keys.size() * sizeof(int));
        c1->append_numbers(vals.data(), vals.size() * sizeof(int));
        return Chunk({std::move(c0), std::move(c1)}, _schema);
    };

    VersionedTablet tablet(_tablet_mgr.get(), _tablet_metadata);
    {
        int64_t txn_id = next_id();
        ASSIGN_OR_ABORT(auto writer, tablet.new_writer(kHorizontal, txn_id));
        ASSERT_OK(writer->open());
        // Several segments so the tablet has well above splitted_scan_rows * lake_tablet_rows_splitted_ratio
        // rows and the split heuristic allows splitting.
        for (int i = 0; i < 4; i++) {
            auto chunk = make_chunk();
            ASSERT_OK(writer->write(chunk));
            ASSERT_OK(writer->finish());
        }
        auto* rowset = _tablet_metadata->add_rowsets();
        rowset->set_overlapped(true);
        rowset->set_id(1);
        rowset->set_num_rows(4 * keys.size());
        for (const auto& file : writer->segments()) {
            auto* segment_meta = rowset->add_segment_metas();
            segment_meta->set_filename(file.path);
            segment_meta->set_size(file.size.value());
        }
        writer->close();
    }
    _tablet_metadata->set_version(2);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));

    auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema, /*need_split=*/true,
                                                 /*could_split_physically=*/true);
    TInternalScanRange internal_scan_range;
    internal_scan_range.__set_tablet_id(_tablet_metadata->id());
    internal_scan_range.__set_version(std::to_string(_tablet_metadata->version()));
    TScanRange scan_range;
    scan_range.__set_internal_scan_range(internal_scan_range);
    auto params = generate_tablet_reader_params(&scan_range);
    params.enable_prepared_physical_split_scan = true; // take the prepared-split seed path

    ASSERT_OK(reader->prepare());
    ASSERT_OK(reader->open(params));

    // Profile counters: the seed builds prepared state for the single rowset. The per-segment prune
    // counters (lake_prepared_segments / scan_rows) are bumped later when a child refines, not on the
    // seed -- see the end-to-end test -- so they stay 0 here.
    EXPECT_EQ(1, reader->stats().lake_prepared_rowsets);
    EXPECT_EQ(0, reader->stats().lake_prepared_segments);

    std::vector<pipeline::ScanSplitContextPtr> split_tasks;
    reader->get_split_tasks(&split_tasks);
    ASSERT_GT(split_tasks.size(), 0);

    for (auto& task : split_tasks) {
        auto* ctx = dynamic_cast<pipeline::LakeSplitContext*>(task.get());
        ASSERT_NE(nullptr, ctx) << "prepared-split seed must produce LakeSplitContext tasks";
        EXPECT_EQ(pipeline::LakeSplitContext::RowidRangeSource::INITIAL_COARSE, ctx->rowid_range_source);
        EXPECT_NE(nullptr, ctx->prepared_tablet_read_state)
                << "seed task must carry the shared prepared tablet read state";
    }
    reader->close();
}

// A cancelled query stops opening the tablet: a scan over many segments returns Status::Cancelled
// right after the segment being loaded when the cancel arrives, on every open path a query takes.
class LakeTabletReaderCancelTest : public TestBase {
public:
    LakeTabletReaderCancelTest() : TestBase(kTestDirectory) {
        _tablet_metadata = generate_simple_tablet_metadata(DUP_KEYS);
        _tablet_schema = TabletSchema::create(_tablet_metadata->schema());
        _schema = std::make_shared<Schema>(ChunkHelper::convert_schema(_tablet_schema));
    }

protected:
    void SetUp() override {
        clear_and_init_test_dir();
        CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
        // Rowset 1 holds two segments, rowset 2 one; 22 rows each.
        std::vector<int> keys(22);
        std::iota(keys.begin(), keys.end(), 1);
        auto c0 = Int32Column::create();
        auto c1 = Int32Column::create();
        c0->append_numbers(keys.data(), keys.size() * sizeof(int));
        c1->append_numbers(keys.data(), keys.size() * sizeof(int));
        Chunk chunk({std::move(c0), std::move(c1)}, _schema);
        VersionedTablet tablet(_tablet_mgr.get(), _tablet_metadata);
        for (int rowset_index = 0; rowset_index < 2; ++rowset_index) {
            const int num_segments = 2 - rowset_index;
            ASSIGN_OR_ABORT(auto writer, tablet.new_writer(kHorizontal, next_id()));
            ASSERT_OK(writer->open());
            for (int segment_index = 0; segment_index < num_segments; ++segment_index) {
                ASSERT_OK(writer->write(chunk));
                ASSERT_OK(writer->finish());
            }
            auto* rowset = _tablet_metadata->add_rowsets();
            rowset->set_overlapped(num_segments > 1);
            rowset->set_id(rowset_index + 1);
            rowset->set_num_rows(num_segments * chunk.num_rows());
            for (const auto& file : writer->segments()) {
                auto* segment_meta = rowset->add_segment_metas();
                segment_meta->set_filename(file.path);
                segment_meta->set_size(file.size.value());
            }
            writer->close();
        }
        _tablet_metadata->set_version(2);
        ASSERT_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
        _internal_scan_range.__set_tablet_id(_tablet_metadata->id());
        _internal_scan_range.__set_version(std::to_string(_tablet_metadata->version()));
        _scan_range.__set_internal_scan_range(_internal_scan_range);
        SyncPoint::GetInstance()->EnableProcessing();
    }

    void TearDown() override {
        SyncPoint::GetInstance()->ClearAllCallBacks();
        SyncPoint::GetInstance()->DisableProcessing();
        remove_test_dir_ignore_error();
    }

    // Cancels |_state| once the |n|-th segment has been loaded serially.
    void cancel_after_serial_loads(int n) {
        SyncPoint::GetInstance()->SetCallBack("Rowset::load_segments::serial_loaded", [this, n](void*) {
            if (++_loaded == n) {
                _state.set_is_cancelled(true);
            }
        });
    }

    Status open(bool need_split, bool prepared_split) {
        auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema, need_split,
                                                     /*could_split_physically=*/need_split);
        TabletReaderParams params;
        params.splitted_scan_rows = 4;
        params.scan_dop = 4;
        params.plan_node_id = 1;
        params.scan_range = &_scan_range;
        params.runtime_state = &_state;
        params.enable_prepared_physical_split_scan = prepared_split;
        RETURN_IF_ERROR(reader->prepare());
        auto st = reader->open(params);
        reader->close();
        return st;
    }

    constexpr static const char* const kTestDirectory = "test_lake_tablet_reader_cancel";

    std::shared_ptr<TabletMetadata> _tablet_metadata;
    std::shared_ptr<TabletSchema> _tablet_schema;
    std::shared_ptr<Schema> _schema;
    TInternalScanRange _internal_scan_range;
    TScanRange _scan_range;
    RuntimeState _state;
    int _loaded = 0;
};

TEST_F(LakeTabletReaderCancelTest, test_open_not_cancelled) {
    ConfigResetGuard<bool> guard(&config::enable_load_segment_parallel, false);
    ASSERT_OK(open(false, false));
    ASSERT_OK(open(true, false));
    ASSERT_OK(open(true, true));
}

TEST_F(LakeTabletReaderCancelTest, test_open_already_cancelled) {
    ConfigResetGuard<bool> guard(&config::enable_load_segment_parallel, false);
    cancel_after_serial_loads(-1);
    _state.set_is_cancelled(true);
    for (auto [need_split, prepared] : {std::pair{false, false}, {true, false}, {true, true}}) {
        auto st = open(need_split, prepared);
        ASSERT_TRUE(st.is_cancelled()) << st;
    }
    ASSERT_EQ(0, _loaded);
}

TEST_F(LakeTabletReaderCancelTest, test_open_cancelled_while_loading_segments) {
    ConfigResetGuard<bool> guard(&config::enable_load_segment_parallel, false);
    cancel_after_serial_loads(1);
    auto st = open(false, false);
    ASSERT_TRUE(st.is_cancelled()) << st;
    // Rowset 1 has two segments: the second one is not loaded, nor is rowset 2.
    ASSERT_EQ(1, _loaded);
}

TEST_F(LakeTabletReaderCancelTest, test_prepared_split_cancelled_while_loading_segments) {
    ConfigResetGuard<bool> guard(&config::enable_load_segment_parallel, false);
    cancel_after_serial_loads(1);
    auto st = open(true, true);
    ASSERT_TRUE(st.is_cancelled()) << st;
    ASSERT_EQ(1, _loaded);
}

TEST_F(LakeTabletReaderCancelTest, test_physical_split_cancelled_while_loading_segments) {
    ConfigResetGuard<bool> guard(&config::enable_load_segment_parallel, false);
    cancel_after_serial_loads(1);
    auto st = open(true, false);
    ASSERT_TRUE(st.is_cancelled()) << st;
    // The morsel queue loads a whole rowset per split, so the split loop stops before rowset 2.
    ASSERT_EQ(2, _loaded);
}

TEST_F(LakeTabletReaderCancelTest, test_parallel_open_cancelled_while_loading_segments) {
    ConfigResetGuard<bool> guard(&config::enable_load_segment_parallel, true);
    std::atomic<int> started{0};
    SyncPoint::GetInstance()->SetCallBack("Rowset::load_segments::parallel_load", [&](void*) {
        started.fetch_add(1);
        _state.set_is_cancelled(true);
    });
    auto st = open(false, false);
    ASSERT_TRUE(st.is_cancelled()) << st;
    ASSERT_GE(started.load(), 1);
    ASSERT_LE(started.load(), 3);
}

// subtract_sparse_ranges is the core range math behind the REFINED coverage set
// (pruned - already-allocated-coarse). Exercise each branch: empty / exact-cover / superset-cover /
// left-cut / right-cut / hole / disjoint / rhs-spanning-two-lhs / multiple-cuts.
TEST(SubtractSparseRangesTest, CoversAllBranches) {
    auto mk = [](std::initializer_list<std::pair<rowid_t, rowid_t>> parts) {
        SparseRange<> r;
        for (const auto& p : parts) {
            r.add(Range<>(p.first, p.second));
        }
        return r;
    };
    auto to_vec = [](const SparseRange<>& r) {
        std::vector<std::pair<rowid_t, rowid_t>> v;
        for (size_t i = 0; i < r.size(); ++i) {
            v.emplace_back(r[i].begin(), r[i].end());
        }
        return v;
    };
    using V = std::vector<std::pair<rowid_t, rowid_t>>;

    EXPECT_EQ((V{{0, 10}}), to_vec(subtract_sparse_ranges(mk({{0, 10}}), mk({}))));               // rhs empty
    EXPECT_TRUE(to_vec(subtract_sparse_ranges(mk({{0, 10}}), mk({{0, 10}}))).empty());            // exact cover
    EXPECT_TRUE(to_vec(subtract_sparse_ranges(mk({{2, 8}}), mk({{0, 10}}))).empty());             // superset cover
    EXPECT_EQ((V{{5, 10}}), to_vec(subtract_sparse_ranges(mk({{0, 10}}), mk({{0, 5}}))));         // left cut
    EXPECT_EQ((V{{0, 5}}), to_vec(subtract_sparse_ranges(mk({{0, 10}}), mk({{5, 10}}))));         // right cut
    EXPECT_EQ((V{{0, 3}, {7, 10}}), to_vec(subtract_sparse_ranges(mk({{0, 10}}), mk({{3, 7}})))); // hole in the middle
    EXPECT_EQ((V{{0, 10}}), to_vec(subtract_sparse_ranges(mk({{0, 10}}), mk({{20, 30}}))));       // disjoint
    EXPECT_EQ((V{{0, 2}, {18, 20}}),
              to_vec(subtract_sparse_ranges(mk({{0, 5}, {15, 20}}), mk({{2, 18}})))); // rhs spans 2 lhs ranges
    EXPECT_EQ((V{{0, 2}, {4, 6}, {8, 10}}),
              to_vec(subtract_sparse_ranges(mk({{0, 10}}), mk({{2, 4}, {6, 8}})))); // multiple cuts in one lhs
}

// PreparedSegmentReadState is the cross-child shared cache. Verify the publish / clear / disable
// truth table for both caches, and that the disabled flag is sticky: once a runtime-filter arrival
// disables the cache, a later re-publish must NOT silently re-enable it.
TEST(PreparedReadStateCacheTest, CacheStateMachine) {
    PreparedSegmentReadState s;
    EXPECT_FALSE(s.has_pruned_scan_range());
    EXPECT_FALSE(s.has_rowid_bounds_cache());

    // publish -> visible; clear -> hidden; re-publish after clear -> visible again.
    s.publish_pruned_scan_range(std::make_shared<SparseRange<>>(0, 10));
    EXPECT_TRUE(s.has_pruned_scan_range());
    s.clear_pruned_scan_range();
    EXPECT_FALSE(s.has_pruned_scan_range());
    s.publish_pruned_scan_range(std::make_shared<SparseRange<>>(0, 5));
    EXPECT_TRUE(s.has_pruned_scan_range());

    std::vector<std::optional<Range<rowid_t>>> bounds{Range<rowid_t>(0, 5)};
    s.publish_rowid_bounds_cache(std::move(bounds), Range<rowid_t>(0, 5));
    EXPECT_TRUE(s.has_rowid_bounds_cache());

    // disable_runtime_filter_dependent_cache disables BOTH caches and stays disabled after re-publish.
    s.disable_runtime_filter_dependent_cache();
    EXPECT_FALSE(s.has_pruned_scan_range());
    EXPECT_FALSE(s.has_rowid_bounds_cache());
    s.publish_pruned_scan_range(std::make_shared<SparseRange<>>(0, 3));
    EXPECT_FALSE(s.has_pruned_scan_range()) << "disabled cache must stay disabled after re-publish";
}

// Build a 1-rowset, 4-segment DUP_KEYS tablet (22 rows/segment) on |tablet|; returns rows/segment.
static int build_split_test_tablet(VersionedTablet& tablet, const std::shared_ptr<Schema>& schema,
                                   const std::shared_ptr<TabletMetadata>& metadata, const std::vector<int>& keys,
                                   const std::vector<int>& vals) {
    auto make_chunk = [&]() {
        auto c0 = Int32Column::create();
        auto c1 = Int32Column::create();
        c0->append_numbers(keys.data(), keys.size() * sizeof(int));
        c1->append_numbers(vals.data(), vals.size() * sizeof(int));
        return Chunk({std::move(c0), std::move(c1)}, schema);
    };
    int64_t txn_id = next_id();
    auto writer_or = tablet.new_writer(kHorizontal, txn_id);
    CHECK(writer_or.ok());
    auto writer = std::move(writer_or.value());
    CHECK_OK(writer->open());
    for (int i = 0; i < 4; i++) {
        auto chunk = make_chunk();
        CHECK_OK(writer->write(chunk));
        CHECK_OK(writer->finish());
    }
    auto* rowset = metadata->add_rowsets();
    rowset->set_overlapped(true);
    rowset->set_id(1);
    rowset->set_num_rows(4 * keys.size());
    for (const auto& file : writer->segments()) {
        auto* segment_meta = rowset->add_segment_metas();
        segment_meta->set_filename(file.path);
        segment_meta->set_size(file.size.value());
    }
    writer->close();
    return static_cast<int>(keys.size());
}

// Gate OFF (default): the seed reader must NOT take the prepared-split path -- it falls back to the
// regular PhysicalSplitMorselQueue, so every split task is a REGULAR one with no prepared state.
TEST_F(LakeTabletReaderSpit, test_prepared_physical_split_gate_off) {
    std::vector<int> keys{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22};
    std::vector<int> vals{2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 22, 24, 26, 28, 30, 32, 34, 36, 38, 40, 42, 44};
    VersionedTablet tablet(_tablet_mgr.get(), _tablet_metadata);
    build_split_test_tablet(tablet, _schema, _tablet_metadata, keys, vals);
    _tablet_metadata->set_version(2);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));

    auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema,
                                                 /*need_split=*/true, /*could_split_physically=*/true);
    TInternalScanRange internal_scan_range;
    internal_scan_range.__set_tablet_id(_tablet_metadata->id());
    internal_scan_range.__set_version(std::to_string(_tablet_metadata->version()));
    TScanRange scan_range;
    scan_range.__set_internal_scan_range(internal_scan_range);
    auto params = generate_tablet_reader_params(&scan_range);
    // enable_prepared_physical_split_scan left at its default (false).

    ASSERT_OK(reader->prepare());
    ASSERT_OK(reader->open(params));

    std::vector<pipeline::ScanSplitContextPtr> split_tasks;
    reader->get_split_tasks(&split_tasks);
    ASSERT_GT(split_tasks.size(), 0);
    for (auto& task : split_tasks) {
        auto* ctx = dynamic_cast<pipeline::LakeSplitContext*>(task.get());
        ASSERT_NE(nullptr, ctx);
        EXPECT_EQ(pipeline::LakeSplitContext::RowidRangeSource::REGULAR, ctx->rowid_range_source);
        EXPECT_EQ(nullptr, ctx->prepared_tablet_read_state) << "gate off must not build prepared state";
        EXPECT_FALSE(ctx->is_prepared_physical_split());
    }
    // Gate off must leave every prepared-split profile counter untouched.
    EXPECT_EQ(0, reader->stats().lake_prepared_rowsets);
    EXPECT_EQ(0, reader->stats().lake_prepared_segments);
    reader->close();
}

// End-to-end correctness contract: the INITIAL_COARSE seed children (which read their coarse range
// and refine) plus the REFINED children they append must together reproduce EXACTLY the full-scan
// result -- no missing rows, no duplicates. This drives refine_initial_coarse_split_and_append_refined_tasks,
// subtract_sparse_ranges, get_segment_iterators / read_prepared_segment and the shared prepared state,
// mimicking how LakeDataSource (a follow-up PR) drives them.
TEST_F(LakeTabletReaderSpit, test_prepared_physical_split_end_to_end_equivalence) {
    std::vector<int> keys{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22};
    std::vector<int> vals{2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 22, 24, 26, 28, 30, 32, 34, 36, 38, 40, 42, 44};
    VersionedTablet tablet(_tablet_mgr.get(), _tablet_metadata);
    const int rows_per_segment = build_split_test_tablet(tablet, _schema, _tablet_metadata, keys, vals);
    _tablet_metadata->set_version(2);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));

    using Row = std::pair<int, int>;
    auto collect = [&](TabletReader* r, std::multiset<Row>* out) {
        auto chunk = ChunkFactory::new_chunk(*_schema, 1024);
        while (true) {
            chunk->reset();
            auto st = r->get_next(chunk.get());
            if (st.is_end_of_file()) {
                break;
            }
            ASSERT_OK(st);
            for (size_t i = 0; i < chunk->num_rows(); ++i) {
                out->emplace(chunk->get(i)[0].get_int32(), chunk->get(i)[1].get_int32());
            }
        }
    };

    // Baseline: a plain, non-split full scan.
    std::multiset<Row> expected;
    {
        auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema);
        ASSERT_OK(reader->prepare());
        TabletReaderParams params;
        ASSERT_OK(reader->open(params));
        collect(reader.get(), &expected);
        reader->close();
    }
    ASSERT_EQ(static_cast<size_t>(4 * rows_per_segment), expected.size());

    TInternalScanRange internal_scan_range;
    internal_scan_range.__set_tablet_id(_tablet_metadata->id());
    internal_scan_range.__set_version(std::to_string(_tablet_metadata->version()));
    TScanRange scan_range;
    scan_range.__set_internal_scan_range(internal_scan_range);

    // Seed: produces INITIAL_COARSE tasks carrying the shared prepared state.
    std::vector<pipeline::ScanSplitContextPtr> queue;
    {
        auto seed = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema,
                                                   /*need_split=*/true, /*could_split_physically=*/true);
        auto params = generate_tablet_reader_params(&scan_range);
        params.enable_prepared_physical_split_scan = true;
        ASSERT_OK(seed->prepare());
        ASSERT_OK(seed->open(params));
        seed->get_split_tasks(&queue);
        // The seed stands for the whole tablet, so it alone counts the tablet's single rowset.
        EXPECT_EQ(1, seed->stats().phy_rowsets_count);
        EXPECT_EQ(0, seed->stats().segments_read_count);
        seed->close();
    }
    ASSERT_GT(queue.size(), 0u);

    // Drive the children the way the connector does: an INITIAL_COARSE child reads its coarse range and
    // refines (appending REFINED tasks); a REFINED child just reads its range.
    std::multiset<Row> actual;
    int64_t refined_segments = 0;
    int64_t refined_scan_rows = 0;
    int64_t segments_read = 0;
    int64_t phy_segments = 0;
    int64_t phy_rowsets = 0;
    int guard = 0;
    for (size_t head = 0; head < queue.size(); ++head) {
        ASSERT_LT(guard++, 10000) << "runaway split loop";
        auto* ctx = dynamic_cast<pipeline::LakeSplitContext*>(queue[head].get());
        ASSERT_NE(nullptr, ctx);
        ASSERT_TRUE(ctx->is_prepared_physical_split());
        const bool is_initial = ctx->rowid_range_source == pipeline::LakeSplitContext::RowidRangeSource::INITIAL_COARSE;

        auto child = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema,
                                                    /*need_split=*/false, /*could_split_physically=*/true);
        auto params = generate_tablet_reader_params(&scan_range);
        params.rowid_range_option = ctx->rowid_range;
        params.prepared_tablet_read_state = ctx->prepared_tablet_read_state;
        params.prepared_segment_read_state = ctx->prepared_segment_read_state;
        params.prepared_rowset_index = ctx->rowset_index;
        params.prepared_segment_index = ctx->segment_index;
        params.refine_initial_coarse_split_and_append_refined_tasks = is_initial;

        ASSERT_OK(child->prepare());
        ASSERT_OK(child->open(params));
        collect(child.get(), &actual);
        // Only the INITIAL_COARSE children refine; each bumps the per-segment prune counters once for the
        // single segment it owns. Accumulate across children to confirm the counters track refine.
        refined_segments += child->stats().lake_prepared_segments;
        refined_scan_rows += child->stats().lake_prepared_scan_rows;
        segments_read += child->stats().segments_read_count;
        phy_segments += child->stats().phy_segments_count;
        phy_rowsets += child->stats().phy_rowsets_count;

        std::vector<pipeline::ScanSplitContextPtr> refined;
        child->get_split_tasks(&refined);
        for (auto& t : refined) {
            queue.emplace_back(std::move(t));
        }
        child->close();
    }

    EXPECT_EQ(expected, actual) << "prepared-split children must reproduce the full scan exactly";

    // Each of the 4 segments is refined exactly once; with no predicates the pruned range keeps every row,
    // so the per-segment scan-row counter sums to the full row count.
    EXPECT_EQ(4, refined_segments);
    EXPECT_EQ(static_cast<int64_t>(expected.size()), refined_scan_rows);
    // Every child opens its segment, but each of the 4 segments is counted once as a physical segment.
    EXPECT_GT(queue.size(), 4u);
    EXPECT_GT(segments_read, 4);
    EXPECT_EQ(4, phy_segments);
    EXPECT_EQ(0, phy_rowsets);
}

TEST_F(LakeTabletReaderSpit, test_prepared_split_seed_statistics_and_eager_coarse_reads) {
    ConfigResetGuard<bool> metadata_filter(&config::enable_lake_segment_metadata_filter, false);
    std::vector<int> keys(22);
    std::vector<int> vals(22);
    for (int i = 0; i < 22; ++i) {
        keys[i] = i + 1;
        vals[i] = (i + 1) * 2;
    }
    auto c0 = Int32Column::create();
    auto c1 = Int32Column::create();
    c0->append_numbers(keys.data(), keys.size() * sizeof(int));
    c1->append_numbers(vals.data(), vals.size() * sizeof(int));
    Chunk chunk({std::move(c0), std::move(c1)}, _schema);
    VersionedTablet tablet(_tablet_mgr.get(), _tablet_metadata);
    ASSIGN_OR_ABORT(auto writer, tablet.new_writer(kHorizontal, next_id()));
    ASSERT_OK(writer->open());
    ASSERT_OK(writer->write(chunk));
    ASSERT_OK(writer->finish());
    ASSERT_EQ(1u, writer->segments().size());
    auto* rowset_meta = _tablet_metadata->add_rowsets();
    rowset_meta->set_id(1);
    rowset_meta->set_num_rows(chunk.num_rows());
    auto* segment_meta = rowset_meta->add_segment_metas();
    segment_meta->set_filename(writer->segments()[0].path);
    segment_meta->set_size(writer->segments()[0].size.value());
    writer->close();
    _tablet_metadata->set_version(2);
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));

    TInternalScanRange internal_scan_range;
    internal_scan_range.__set_tablet_id(_tablet_metadata->id());
    internal_scan_range.__set_version(std::to_string(_tablet_metadata->version()));
    TScanRange scan_range;
    scan_range.__set_internal_scan_range(internal_scan_range);

    auto collect = [&](TabletReader* reader, std::multiset<int>* result) {
        auto out = ChunkFactory::new_chunk(*_schema, 1024);
        while (true) {
            out->reset();
            auto st = reader->get_next(out.get());
            if (st.is_end_of_file()) break;
            ASSERT_OK(st);
            for (size_t i = 0; i < out->num_rows(); ++i) {
                result->insert(out->get(i)[0].get_int32());
            }
        }
    };

    for (int mode = 0; mode < 5; ++mode) {
        SCOPED_TRACE(mode);
        // 0: seed is cut away, sibling survives. 1: seed survives. 2: the
        // non-key predicate removes the entire segment. 3: seed is cut away
        // without a coarse sibling. 4: coarse siblings cover all surviving rows,
        // leaving no refined tasks. In every nonempty case the seed owns statistics.
        std::unique_ptr<ColumnPredicate> pred;
        auto make_params = [&] {
            auto params = generate_tablet_reader_params(&scan_range);
            if (mode == 0 || mode == 3 || mode == 4) {
                params.range = TabletReaderParams::RangeStartOperation::GE;
                params.end_range = TabletReaderParams::RangeEndOperation::LE;
                params.start_key = {OlapTuple({"5"})};
                params.end_key = {OlapTuple({"22"})};
            } else if (mode == 2) {
                PredicateAndNode root;
                root.add_child(PredicateColumnNode(pred.get()));
                params.pred_tree = PredicateTree::create(std::move(root));
            }
            return params;
        };
        if (mode == 2) {
            pred.reset(new_column_eq_predicate(get_type_info(TYPE_INT), 1, "999"));
        }

        std::multiset<int> expected;
        auto baseline = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema);
        ASSERT_OK(baseline->prepare());
        ASSERT_OK(baseline->open(make_params()));
        collect(baseline.get(), &expected);
        baseline->close();

        auto planner = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema,
                                                      /*need_split=*/true, /*could_split_physically=*/true);
        auto planner_params = make_params();
        planner_params.enable_prepared_physical_split_scan = true;
        ASSERT_OK(planner->prepare());
        {
            // Mode 2 checks that refinement drops the whole segment, so the planner must not drop it by its segment
            // zone map first, which would leave the segment without a split.
            ConfigResetGuard<bool> segment_zone_map(&config::enable_index_segment_level_zonemap_filter, mode != 2);
            ASSERT_OK(planner->open(planner_params));
        }
        std::vector<pipeline::ScanSplitContextPtr> tasks;
        planner->get_split_tasks(&tasks);
        ASSERT_EQ(1u, tasks.size());
        auto* seed_ctx = down_cast<pipeline::LakeSplitContext*>(tasks[0].get());
        const auto& state = seed_ctx->prepared_segment_read_state;
        const auto& rowset = seed_ctx->prepared_tablet_read_state->rowsets[0];
        const auto& segment = seed_ctx->prepared_tablet_read_state->rowset_segments[0][0];

        // Model coarse siblings already issued by LakePreparedPhysicalSplitMorselQueue.
        std::vector<RowidRangeOptionPtr> sibling_options;
        if (mode != 3) {
            std::lock_guard<std::mutex> guard(state->coarse_range_lock);
            for (int i = 0; i < (mode == 4 ? 2 : 1); ++i) {
                SparseRange<> sibling_range;
                state->coarse_scan_range_iter.next_range(i == 0 ? 4 : 22, &sibling_range);
                state->allocated_coarse_ranges |= sibling_range;
                ASSERT_GT(sibling_range.span_size(), 0);
                auto option = std::make_shared<RowidRangeOption>();
                option->add(rowset.get(), segment.get(), std::make_shared<SparseRange<>>(sibling_range), false);
                sibling_options.push_back(std::move(option));
            }
        }

        auto open_child = [&](const RowidRangeOptionPtr& range, bool refine, std::shared_ptr<TabletReader>* child) {
            *child = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema,
                                                    /*need_split=*/false, /*could_split_physically=*/true);
            auto params = make_params();
            params.rowid_range_option = range;
            // Match LakeDataSource: early coarse siblings scan independently until
            // the seed has published reusable bounds, while refined children reuse them.
            if (refine || state->has_rowid_bounds_cache()) {
                params.prepared_tablet_read_state = seed_ctx->prepared_tablet_read_state;
                params.prepared_segment_read_state = state;
                params.prepared_rowset_index = 0;
                params.prepared_segment_index = 0;
            }
            params.refine_initial_coarse_split_and_append_refined_tasks = refine;
            RETURN_IF_ERROR((*child)->prepare());
            return (*child)->open(params);
        };

        std::shared_ptr<TabletReader> seed_child;
        std::vector<std::shared_ptr<TabletReader>> siblings(sibling_options.size());
        std::vector<std::multiset<int>> sibling_results(siblings.size());
        const bool scan_siblings_early = mode == 0 || mode == 2 || mode == 4;
        if (scan_siblings_early) {
            // Pause seed page pruning. Spare coarse siblings must open and read to EOF
            // before it resumes, including when all surviving rows are already allocated.
            std::promise<void> seed_started;
            auto seed_started_future = seed_started.get_future();
            std::promise<void> resume_seed;
            auto resume_seed_future = resume_seed.get_future();
            auto* sync_point = SyncPoint::GetInstance();
            sync_point->SetCallBack("TabletReader::refine_initial_coarse_split::before_pruning", [&](void*) {
                seed_started.set_value();
                resume_seed_future.wait();
            });
            sync_point->EnableProcessing();
            DeferOp clear_sync_point([&] {
                sync_point->ClearAllCallBacks();
                sync_point->DisableProcessing();
            });
            auto seed_open = std::async(std::launch::async,
                                        [&] { return open_child(seed_ctx->rowid_range, true, &seed_child); });
            EXPECT_EQ(std::future_status::ready, seed_started_future.wait_for(std::chrono::seconds(5)));
            std::vector<std::future<Status>> sibling_scans;
            for (size_t i = 0; i < siblings.size(); ++i) {
                sibling_scans.emplace_back(std::async(std::launch::async, [&, i]() -> Status {
                    RETURN_IF_ERROR(open_child(sibling_options[i], false, &siblings[i]));
                    collect(siblings[i].get(), &sibling_results[i]);
                    return Status::OK();
                }));
            }
            for (auto& scan : sibling_scans) {
                EXPECT_EQ(std::future_status::ready, scan.wait_for(std::chrono::seconds(5)));
            }
            // Release the seed before fatal assertions, so a regressed waiter cannot
            // deadlock the test while its async future is destroyed.
            resume_seed.set_value();
            ASSERT_OK(seed_open.get());
            for (auto& scan : sibling_scans) {
                ASSERT_OK(scan.get());
            }
        } else {
            ASSERT_OK(open_child(seed_ctx->rowid_range, true, &seed_child));
            for (size_t i = 0; i < siblings.size(); ++i) {
                ASSERT_OK(open_child(sibling_options[i], false, &siblings[i]));
                collect(siblings[i].get(), &sibling_results[i]);
            }
        }

        std::multiset<int> actual;
        collect(seed_child.get(), &actual);
        int64_t phy_segments = seed_child->stats().phy_segments_count;
        int64_t key_range_filtered = seed_child->stats().rows_key_range_filtered;
        for (size_t i = 0; i < siblings.size(); ++i) {
            actual.insert(sibling_results[i].begin(), sibling_results[i].end());
            phy_segments += siblings[i]->stats().phy_segments_count;
            key_range_filtered += siblings[i]->stats().rows_key_range_filtered;
            EXPECT_EQ(0, siblings[i]->stats().phy_segments_count);
        }
        std::vector<pipeline::ScanSplitContextPtr> refined;
        seed_child->get_split_tasks(&refined);
        for (const auto& task : refined) {
            auto* ctx = down_cast<pipeline::LakeSplitContext*>(task.get());
            std::shared_ptr<TabletReader> child;
            ASSERT_OK(open_child(ctx->rowid_range, false, &child));
            collect(child.get(), &actual);
            phy_segments += child->stats().phy_segments_count;
            key_range_filtered += child->stats().rows_key_range_filtered;
            EXPECT_EQ(0, child->stats().phy_segments_count);
            child->close();
        }
        EXPECT_EQ(expected, actual);
        EXPECT_EQ(mode == 2 ? 0 : 1, phy_segments);
        EXPECT_EQ(mode == 2 ? 0 : 1, seed_child->stats().phy_segments_count);
        if (mode != 1) {
            // An empty seed accounts for statistics only. Preparation reads are reported
            // separately; no read iterator or additional column I/O is needed here.
            const auto& stats = seed_child->stats();
            EXPECT_EQ(0, stats.segments_read_count);
            EXPECT_EQ(0, stats.lake_reusable_segment_iter_created);
            EXPECT_EQ(0, stats.segment_init_ns);
            EXPECT_EQ(0, stats.column_iterator_init_ns);
            EXPECT_EQ(0, stats.io_count);
            EXPECT_EQ(0, stats.compressed_bytes_read);
        }
        if (mode != 2) {
            EXPECT_EQ(baseline->stats().rows_key_range_filtered, key_range_filtered);
        }
        if (mode == 3) {
            EXPECT_FALSE(refined.empty());
        } else if (mode == 4) {
            EXPECT_TRUE(refined.empty());
        }
        seed_child->close();
        for (auto& sibling : siblings) sibling->close();
        planner->close();
    }
}

// A split tablet opens its segments once per split child: SegmentsReadCount / RowsetsReadCount count those
// opens, while PhySegmentsCount / PhyRowsetsCount must still match the unsplit scan.
TEST_F(LakeTabletReaderSpit, test_split_counts_reads_and_phy_segments) {
    constexpr int64_t kNumRowsets = 2;
    constexpr int64_t kNumSegments = 3;
    ASSERT_NO_FATAL_FAILURE(write_two_rowsets_with_three_segments());

    TInternalScanRange internal_scan_range;
    internal_scan_range.__set_tablet_id(_tablet_metadata->id());
    internal_scan_range.__set_version(std::to_string(_tablet_metadata->version()));
    TScanRange scan_range;
    scan_range.__set_internal_scan_range(internal_scan_range);

    {
        auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema);
        ASSERT_OK(reader->prepare());
        ASSERT_OK(reader->open(TabletReaderParams{}));
        EXPECT_EQ(kNumRowsets, reader->stats().rowsets_read_count);
        EXPECT_EQ(kNumSegments, reader->stats().segments_read_count);
        EXPECT_EQ(kNumRowsets, reader->stats().phy_rowsets_count);
        EXPECT_EQ(kNumSegments, reader->stats().phy_segments_count);
        reader->close();
    }

    auto get_split_tasks = [&](bool physical, std::vector<pipeline::ScanSplitContextPtr>* split_tasks) {
        auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema,
                                                     /*need_split=*/true, physical);
        auto params = generate_tablet_reader_params(&scan_range);
        ASSERT_OK(reader->prepare());
        ASSERT_OK(reader->open(params));
        reader->get_split_tasks(split_tasks);
        // The planning reader stands for the whole tablet and opens no segment itself.
        EXPECT_EQ(kNumRowsets, reader->stats().phy_rowsets_count);
        EXPECT_EQ(0, reader->stats().rowsets_read_count);
        EXPECT_EQ(0, reader->stats().segments_read_count);
        reader->close();
    };
    auto read_split = [&](bool physical, const RowidRangeOptionPtr& rowid_range,
                          const ShortKeyRangesOptionPtr& short_key_ranges, OlapReaderStatistics* total) {
        auto child = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema,
                                                    /*need_split=*/false, physical);
        auto params = generate_tablet_reader_params(&scan_range);
        params.rowid_range_option = rowid_range;
        params.short_key_ranges_option = short_key_ranges;
        ASSERT_OK(child->prepare());
        ASSERT_OK(child->open(params));
        total->rowsets_read_count += child->stats().rowsets_read_count;
        total->segments_read_count += child->stats().segments_read_count;
        total->phy_rowsets_count += child->stats().phy_rowsets_count;
        total->phy_segments_count += child->stats().phy_segments_count;
        child->close();
    };

    // Physical split: several children per segment, each opening only the segments its rowid range covers.
    {
        std::vector<pipeline::ScanSplitContextPtr> split_tasks;
        get_split_tasks(/*physical=*/true, &split_tasks);
        ASSERT_GT(split_tasks.size(), static_cast<size_t>(kNumSegments));
        OlapReaderStatistics total;
        for (const auto& task : split_tasks) {
            auto* ctx = down_cast<pipeline::LakeSplitContext*>(task.get());
            read_split(/*physical=*/true, ctx->rowid_range, nullptr, &total);
        }
        EXPECT_GE(total.rowsets_read_count, static_cast<int64_t>(split_tasks.size()));
        EXPECT_GE(total.segments_read_count, static_cast<int64_t>(split_tasks.size()));
        EXPECT_EQ(0, total.phy_rowsets_count);
        EXPECT_EQ(kNumSegments, total.phy_segments_count);
    }

    // Logical split: every child opens every segment. These segments share one short key, so the queue
    // hands out a single split; a copy that is not the tablet's first split stands in for its siblings.
    {
        std::vector<pipeline::ScanSplitContextPtr> split_tasks;
        get_split_tasks(/*physical=*/false, &split_tasks);
        ASSERT_GE(split_tasks.size(), 1u);
        OlapReaderStatistics total;
        for (const auto& task : split_tasks) {
            auto* ctx = down_cast<pipeline::LakeSplitContext*>(task.get());
            ASSERT_NE(nullptr, ctx->short_key_range);
            read_split(/*physical=*/false, nullptr, ctx->short_key_range, &total);
        }
        auto* first = down_cast<pipeline::LakeSplitContext*>(split_tasks.front().get());
        auto sibling_ranges = first->short_key_range->short_key_ranges;
        auto sibling = std::make_shared<ShortKeyRangesOption>(std::move(sibling_ranges),
                                                              /*is_first_split_of_tablet=*/false);
        read_split(/*physical=*/false, nullptr, sibling, &total);
        const auto num_children = static_cast<int64_t>(split_tasks.size() + 1);
        EXPECT_EQ(kNumRowsets * num_children, total.rowsets_read_count);
        EXPECT_EQ(kNumSegments * num_children, total.segments_read_count);
        EXPECT_EQ(0, total.phy_rowsets_count);
        EXPECT_EQ(kNumSegments, total.phy_segments_count);
    }
}

// The prepared split reads the segment files before it scans: the tablet prepare opens every segment and
// loads the short key indexes to build the coarse splits, and the seed resolves the key range on the key
// columns. Those reads must reach the lake_prepared_tablet_* and lake_prepared_seed_* statistics.
TEST_F(LakeTabletReaderSpit, test_prepared_physical_split_reports_prepare_reads) {
    constexpr int64_t kNumSegments = 3;
    write_two_rowsets_with_three_segments();
    for (bool parallel_load : {false, true}) {
        SCOPED_TRACE(parallel_load);
        ConfigResetGuard<bool> guard(&config::enable_load_segment_parallel, parallel_load);
        // Close what the writes left open, so that the first prepare has to read every footer.
        _tablet_mgr->metacache()->prune();

        TInternalScanRange internal_scan_range;
        internal_scan_range.__set_tablet_id(_tablet_metadata->id());
        internal_scan_range.__set_version(std::to_string(_tablet_metadata->version()));
        TScanRange scan_range;
        scan_range.__set_internal_scan_range(internal_scan_range);
        auto make_params = [&]() {
            auto params = generate_tablet_reader_params(&scan_range);
            params.enable_prepared_physical_split_scan = true;
            // Keep the opened segments for the second prepare below.
            params.lake_io_opts.fill_metadata_cache = true;
            // Each seed must read its key pages even after the serial case populated the page cache.
            params.lake_io_opts.use_page_cache = false;
            // A key range makes the prepare load the short key indexes and the seed resolve the range.
            params.range = TabletReaderParams::RangeStartOperation::GE;
            params.end_range = TabletReaderParams::RangeEndOperation::LE;
            params.start_key = {OlapTuple({"1"})};
            params.end_key = {OlapTuple({"100"})};
            return params;
        };

        std::vector<pipeline::ScanSplitContextPtr> split_tasks;
        {
            auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema,
                                                         /*need_split=*/true, /*could_split_physically=*/true);
            ASSERT_OK(reader->prepare());
            ASSERT_OK(reader->open(make_params()));
            const auto& stats = reader->stats();
            EXPECT_GT(stats.lake_prepared_tablet_prepare_ns, 0);
            EXPECT_GT(stats.lake_prepared_tablet_segment_open_ns, 0);
            EXPECT_LE(stats.lake_prepared_tablet_segment_open_ns, stats.lake_prepared_tablet_prepare_ns);
            EXPECT_EQ(kNumSegments, stats.lake_prepared_tablet_segments);
            EXPECT_EQ(kNumSegments, stats.lake_prepared_tablet_segments_opened);
            EXPECT_GT(stats.lake_prepared_tablet_io_ns, 0);
            // The local file system has no remote reads to report.
            EXPECT_EQ(0, stats.lake_prepared_tablet_io_count);
            EXPECT_EQ(0, stats.lake_prepared_tablet_io_remote_ns);
            EXPECT_EQ(0, stats.lake_prepared_tablet_io_count_remote);
            EXPECT_EQ(0, stats.lake_prepared_tablet_bytes_read_remote);
            reader->get_split_tasks(&split_tasks);
            reader->close();
        }
        ASSERT_FALSE(split_tasks.empty());

        // The segments are open now: the next prepare finds every one of them and reads no footer.
        {
            auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema,
                                                         /*need_split=*/true, /*could_split_physically=*/true);
            ASSERT_OK(reader->prepare());
            ASSERT_OK(reader->open(make_params()));
            EXPECT_EQ(kNumSegments, reader->stats().lake_prepared_tablet_segments);
            EXPECT_EQ(0, reader->stats().lake_prepared_tablet_segments_opened);
            EXPECT_EQ(0, reader->stats().lake_prepared_tablet_io_ns);
            EXPECT_EQ(0, reader->stats().lake_prepared_tablet_io_count);
            reader->close();
        }

        // The seed of the first segment resolves the key range by reading its key column.
        auto* ctx = down_cast<pipeline::LakeSplitContext*>(split_tasks.front().get());
        ASSERT_EQ(pipeline::LakeSplitContext::RowidRangeSource::INITIAL_COARSE, ctx->rowid_range_source);
        auto seed = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema,
                                                   /*need_split=*/false, /*could_split_physically=*/true);
        auto params = make_params();
        params.rowid_range_option = ctx->rowid_range;
        params.prepared_tablet_read_state = ctx->prepared_tablet_read_state;
        params.prepared_segment_read_state = ctx->prepared_segment_read_state;
        params.prepared_rowset_index = ctx->rowset_index;
        params.prepared_segment_index = ctx->segment_index;
        params.refine_initial_coarse_split_and_append_refined_tasks = true;
        ASSERT_OK(seed->prepare());
        ASSERT_OK(seed->open(params));
        EXPECT_GT(seed->stats().lake_prepared_seed_ns, 0);
        EXPECT_GT(seed->stats().lake_prepared_seed_io_ns, 0);
        EXPECT_LE(seed->stats().lake_prepared_seed_io_ns, seed->stats().lake_prepared_seed_ns);
        EXPECT_EQ(0, seed->stats().lake_prepared_seed_io_remote_ns);
        EXPECT_EQ(0, seed->stats().lake_prepared_seed_io_count_remote);
        EXPECT_EQ(0, seed->stats().lake_prepared_seed_bytes_read_remote);
        seed->close();
    }
}

TEST_F(LakeTabletReaderSpit, test_failed_tablet_preparation_preserves_reads) {
    ASSERT_NO_FATAL_FAILURE(write_two_rowsets_with_three_segments());
    ConfigResetGuard<bool> ignore_lost(&config::experimental_lake_ignore_lost_segment, false);
    TInternalScanRange internal_scan_range;
    internal_scan_range.__set_tablet_id(_tablet_metadata->id());
    internal_scan_range.__set_version(std::to_string(_tablet_metadata->version()));
    TScanRange scan_range;
    scan_range.__set_internal_scan_range(internal_scan_range);

    for (bool parallel_load : {false, true}) {
        ConfigResetGuard<bool> parallel(&config::enable_load_segment_parallel, parallel_load);
        for (bool missing_segment : {true, false}) {
            SCOPED_TRACE(::testing::Message() << "parallel=" << parallel_load << " missing=" << missing_segment);
            _tablet_mgr->metacache()->prune();
            auto metadata = std::make_shared<TabletMetadata>(*_tablet_metadata);
            auto params = generate_tablet_reader_params(&scan_range);
            params.enable_prepared_physical_split_scan = true;
            params.lake_io_opts.use_page_cache = false;
            if (missing_segment) {
                // Serial: read one footer before the error. Parallel: the first future fails,
                // but the second task still reads a footer and must be accounted for when joined.
                int missing_idx = parallel_load ? 0 : 1;
                metadata->mutable_rowsets(0)->mutable_segment_metas(missing_idx)->set_filename("missing_segment.dat");
            } else {
                // All three footers are read before coarse-split preparation validates the range.
                // An upper bound without its inclusion flag is rejected by get_seek_range().
                metadata->mutable_rowsets(0)->mutable_range()->mutable_upper_bound();
            }
            auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), metadata, *_schema,
                                                         /*need_split=*/true, /*could_split_physically=*/true);
            ASSERT_OK(reader->prepare());
            auto status = reader->open(params);
            ASSERT_FALSE(status.ok());
            if (missing_segment) {
                EXPECT_TRUE(status.is_not_found()) << status;
            } else {
                EXPECT_TRUE(status.is_corruption()) << status;
                EXPECT_NE(std::string::npos, status.to_string().find("upper_bound_included is required"));
            }
            const auto& stats = reader->stats();
            // A segment-load error reaches only the first (two-segment) rowset. A coarse-range
            // error happens after both rowsets (three segments) have been loaded successfully.
            EXPECT_EQ(missing_segment ? 2 : 3, stats.lake_prepared_tablet_segments);
            EXPECT_EQ(missing_segment ? 1 : 3, stats.lake_prepared_tablet_segments_opened);
            EXPECT_GE(stats.lake_prepared_tablet_segments, stats.lake_prepared_tablet_segments_opened);
            EXPECT_GT(stats.lake_prepared_tablet_io_ns, 0);
            EXPECT_GT(stats.lake_prepared_tablet_prepare_ns, 0);
            EXPECT_GT(stats.lake_prepared_tablet_segment_open_ns, 0);
            reader->close();
        }
    }
}

TEST_F(LakeTabletReaderSpit, test_failed_seed_preparation_preserves_reads) {
    ASSERT_NO_FATAL_FAILURE(write_two_rowsets_with_three_segments());
    TInternalScanRange internal_scan_range;
    internal_scan_range.__set_tablet_id(_tablet_metadata->id());
    internal_scan_range.__set_version(std::to_string(_tablet_metadata->version()));
    TScanRange scan_range;
    scan_range.__set_internal_scan_range(internal_scan_range);
    auto params = generate_tablet_reader_params(&scan_range);
    params.enable_prepared_physical_split_scan = true;
    params.lake_io_opts.use_page_cache = false;
    params.range = TabletReaderParams::RangeStartOperation::GE;
    params.end_range = TabletReaderParams::RangeEndOperation::LE;
    params.start_key = {OlapTuple({"1"})};
    params.end_key = {OlapTuple({"100"})};
    auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema,
                                                 /*need_split=*/true, /*could_split_physically=*/true);
    ASSERT_OK(reader->prepare());
    ASSERT_OK(reader->open(params));
    std::vector<pipeline::ScanSplitContextPtr> split_tasks;
    reader->get_split_tasks(&split_tasks);
    ASSERT_FALSE(split_tasks.empty());
    auto* ctx = down_cast<pipeline::LakeSplitContext*>(split_tasks.front().get());
    params.rowid_range_option = ctx->rowid_range;
    params.prepared_tablet_read_state = ctx->prepared_tablet_read_state;
    params.prepared_segment_read_state = ctx->prepared_segment_read_state;
    params.prepared_rowset_index = ctx->rowset_index;
    params.prepared_segment_index = ctx->segment_index;
    params.refine_initial_coarse_split_and_append_refined_tasks = true;
    // Sampling validation fails after the seed has resolved the key range by reading key pages.
    params.sample_options.__set_enable_sampling(true);
    params.sample_options.__set_probability_percent(0);
    auto seed = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema,
                                               /*need_split=*/false, /*could_split_physically=*/true);
    ASSERT_OK(seed->prepare());
    auto status = seed->open(params);
    ASSERT_TRUE(status.is_invalid_argument()) << status;
    EXPECT_NE(std::string::npos, status.to_string().find("probability_percent must > 0"));
    EXPECT_GT(seed->stats().lake_prepared_seed_ns, 0);
    EXPECT_GT(seed->stats().lake_prepared_seed_io_ns, 0);
    // Preserve the coarse-allocation error handling as well as the statistics.
    EXPECT_TRUE(ctx->prepared_segment_read_state->coarse_split_allocation_closed);
    EXPECT_EQ(nullptr, ctx->prepared_segment_read_state->pruned_scan_range);
    seed->close();
    reader->close();
}

TEST_F(LakeTabletReaderSpit, test_parallel_rowset_stats_survive_iterator_reads) {
    ASSERT_NO_FATAL_FAILURE(write_two_rowsets_with_three_segments());
    ConfigResetGuard<bool> parallel_guard(&config::enable_load_segment_parallel, true);

    auto* rowset_pool = RuntimeEnv::GetInstance()->load_rowset_thread_pool();
    const int old_max_threads = rowset_pool->max_threads();
    ASSERT_OK(rowset_pool->update_max_threads(std::max(2, old_max_threads)));
    DeferOp restore_pool([&]() { CHECK_OK(rowset_pool->update_max_threads(old_max_threads)); });

    std::atomic<int> entered{0};
    std::atomic<int> active{0};
    std::atomic<bool> overlapped{false};
    auto* sync_point = SyncPoint::GetInstance();
    sync_point->EnableProcessing();
    DeferOp clear_sync_point([&]() {
        sync_point->ClearAllCallBacks();
        sync_point->DisableProcessing();
    });
    sync_point->SetCallBack("TabletReader::get_segment_iterators::parallel_read", [&](void*) {
        if (active.fetch_add(1) + 1 == 2) {
            overlapped.store(true);
        }
        entered.fetch_add(1);
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (entered.load() < 2 && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::yield();
        }
        active.fetch_sub(1);
    });
    sync_point->SetCallBack("Rowset::read::seg_options", [](void* arg) {
        auto* stats = static_cast<SegmentReadOptions*>(arg)->stats;
        stats->sample_build_histogram_count++;
        stats->flat_json_hits["parallel-test"]++;
        stats->remote_prefetch_ranges += 3;
        stats->remote_prefetch_blocks += 2;
        stats->remote_prefetch_rejected_blocks += 1;
    });

    auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema);
    ASSERT_OK(reader->prepare());
    ASSERT_OK(reader->open(TabletReaderParams{}));
    ASSERT_TRUE(overlapped.load());
    EXPECT_EQ(2, reader->stats().rowsets_read_count);
    EXPECT_EQ(3, reader->stats().segments_read_count);
    EXPECT_EQ(2, reader->stats().phy_rowsets_count);
    EXPECT_EQ(3, reader->stats().phy_segments_count);
    EXPECT_EQ(2, reader->stats().sample_build_histogram_count);
    EXPECT_EQ(2, reader->stats().flat_json_hits.at("parallel-test"));

    auto chunk = ChunkFactory::new_chunk(*_schema, 1024);
    int64_t total_rows = 0;
    while (true) {
        chunk->reset();
        auto st = reader->get_next(chunk.get());
        if (st.is_end_of_file()) {
            break;
        }
        ASSERT_OK(st);
        total_rows += chunk->num_rows();
    }
    EXPECT_EQ(66, total_rows);
    EXPECT_EQ(66, reader->stats().raw_rows_read);
    EXPECT_EQ(reader->stats().raw_rows_read, reader->realtime_stats().raw_rows_read);
    EXPECT_EQ(reader->stats().raw_rows_read, reader->compaction_stats().raw_rows_read);
    EXPECT_EQ(reader->stats().compressed_bytes_read, reader->compaction_stats().compressed_bytes_read);
    // Compaction reports the prefetch of every rowset reader while the reader is still open.
    EXPECT_EQ(6, reader->compaction_stats().remote_prefetch_ranges);
    EXPECT_EQ(4, reader->compaction_stats().remote_prefetch_blocks);
    EXPECT_EQ(2, reader->compaction_stats().remote_prefetch_rejected_blocks);
    EXPECT_TRUE(reader->compaction_stats().flat_json_hits.empty());

    // Profile reporting for a reused reader resets every private accumulator while its old
    // iterators are still alive. The next open must not report the first scan twice.
    reader->reset_stats();
    EXPECT_EQ(0, reader->stats().phy_segments_count);
    EXPECT_EQ(0, reader->stats().raw_rows_read);
    ASSERT_OK(reader->open(TabletReaderParams{}));
    EXPECT_EQ(3, reader->stats().phy_segments_count);
    EXPECT_EQ(2, reader->stats().sample_build_histogram_count);
    EXPECT_EQ(2, reader->stats().flat_json_hits.at("parallel-test"));
    reader->close();
    EXPECT_EQ(3, reader->stats().phy_segments_count);
}

TEST_F(LakeTabletReaderSpit, test_parallel_rowset_submit_failure_keeps_stats) {
    ASSERT_NO_FATAL_FAILURE(write_two_rowsets_with_three_segments());
    ConfigResetGuard<bool> parallel_guard(&config::enable_load_segment_parallel, true);

    std::atomic<int> submits{0};
    auto* sync_point = SyncPoint::GetInstance();
    sync_point->EnableProcessing();
    DeferOp clear_sync_point([&]() {
        sync_point->ClearAllCallBacks();
        sync_point->DisableProcessing();
    });
    sync_point->SetCallBack("TabletReader::get_segment_iterators::submit", [&](void* arg) {
        if (submits.fetch_add(1) == 1) {
            *static_cast<Status*>(arg) = Status::ServiceUnavailable("injected rowset submission failure");
        }
    });
    sync_point->SetCallBack("Rowset::read::seg_options", [](void* arg) {
        static_cast<SegmentReadOptions*>(arg)->stats->sample_build_histogram_count++;
    });

    auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema);
    ASSERT_OK(reader->prepare());
    ASSERT_OK(reader->open(TabletReaderParams{}));
    EXPECT_EQ(2, submits.load());
    EXPECT_EQ(2, reader->stats().rowsets_read_count);
    EXPECT_EQ(3, reader->stats().segments_read_count);
    EXPECT_EQ(3, reader->stats().phy_segments_count);
    EXPECT_EQ(2, reader->stats().sample_build_histogram_count);

    auto chunk = ChunkFactory::new_chunk(*_schema, 1024);
    int64_t total_rows = 0;
    while (true) {
        chunk->reset();
        auto st = reader->get_next(chunk.get());
        if (st.is_end_of_file()) {
            break;
        }
        ASSERT_OK(st);
        total_rows += chunk->num_rows();
    }
    EXPECT_EQ(66, total_rows);
    EXPECT_EQ(66, reader->stats().raw_rows_read);
    reader->close();
}

// parse_seek_range() is parsed once and cached in _cached_seek_ranges, then reused on every subsequent
// init_rowset_read_options (a reader's per-split reopens re-run it). Prove the second call reuses the
// cache instead of re-parsing: open() populates the cache, then we overwrite it with a size-1 sentinel;
// a reused cache yields the size-1 sentinel, while a re-parse of these (empty-key) params would yield an
// empty range list and overwrite the sentinel.
TEST_F(LakeTabletReaderSpit, test_seek_range_cached_across_reopen) {
    std::vector<int> keys{1, 2, 3, 4, 5, 6, 7, 8, 9, 10};
    std::vector<int> vals{2, 4, 6, 8, 10, 12, 14, 16, 18, 20};
    VersionedTablet tablet(_tablet_mgr.get(), _tablet_metadata);
    build_split_test_tablet(tablet, _schema, _tablet_metadata, keys, vals);
    _tablet_metadata->set_version(2);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));

    TInternalScanRange internal_scan_range;
    internal_scan_range.__set_tablet_id(_tablet_metadata->id());
    internal_scan_range.__set_version(std::to_string(_tablet_metadata->version()));
    TScanRange scan_range;
    scan_range.__set_internal_scan_range(internal_scan_range);

    auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema);
    ASSERT_OK(reader->prepare());
    auto params = generate_tablet_reader_params(&scan_range);

    // open() runs init_rowset_read_options once, which parses the seek range and engages the cache.
    ASSERT_FALSE(reader->_cached_seek_ranges.has_value());
    ASSERT_OK(reader->open(params));
    ASSERT_TRUE(reader->_cached_seek_ranges.has_value());

    // Overwrite the cache with a size-1 sentinel; the reader is fully set up now, so a second
    // init_rowset_read_options is safe. A reused cache yields size 1; a re-parse of the empty-key params
    // would yield size 0 and overwrite the sentinel.
    reader->_cached_seek_ranges = std::vector<SeekRange>(1);
    RowsetReadOptions opts;
    ASSERT_OK(reader->init_rowset_read_options(params, &opts));
    EXPECT_EQ(1u, opts.ranges.size()) << "init_rowset_read_options re-parsed instead of reusing the cache";
    ASSERT_TRUE(reader->_cached_seek_ranges.has_value());
    EXPECT_EQ(1u, reader->_cached_seek_ranges->size());

    reader->close();
}

TEST(LakeDeletePredicateColumnIdsTest, CollectsAllThreePredicateKinds) {
    auto metadata = generate_simple_tablet_metadata(DUP_KEYS, 4);
    auto schema = TabletSchema::create(metadata->schema());

    // c1 via a binary predicate, c2 via IS NULL, c3 via IN: the reader evaluates all three kinds.
    auto* binary_pred = metadata->add_rowsets()->mutable_delete_predicate()->add_binary_predicates();
    binary_pred->set_column_name("c1");
    binary_pred->set_op("=");
    binary_pred->set_value("1");

    auto* is_null_pred = metadata->add_rowsets()->mutable_delete_predicate()->add_is_null_predicates();
    is_null_pred->set_column_name("c2");
    is_null_pred->set_is_not_null(false);

    auto* in_pred = metadata->add_rowsets()->mutable_delete_predicate()->add_in_predicates();
    in_pred->set_column_name("c3");
    in_pred->set_is_not_in(false);
    in_pred->add_values("7");

    // A rowset without a delete predicate contributes nothing.
    metadata->add_rowsets();

    std::set<ColumnId> cids;
    ASSERT_OK(delete_predicate_column_ids(*metadata, *schema, &cids));
    ASSERT_EQ((std::set<ColumnId>{1, 2, 3}), cids);
}

TEST(LakeDeletePredicateColumnIdsTest, KeepsNonKeyColumnsAndIgnoresUnknownOnes) {
    // Unlike the shared-nothing reader, the lake reader filters neither by key column nor by version.
    auto metadata = generate_simple_tablet_metadata(AGG_KEYS, 2);
    auto schema = TabletSchema::create(metadata->schema());

    auto* pred = metadata->add_rowsets()->mutable_delete_predicate();
    auto* binary_pred = pred->add_binary_predicates();
    binary_pred->set_column_name("c1");
    binary_pred->set_op("=");
    binary_pred->set_value("1");
    auto* missing = pred->add_binary_predicates();
    missing->set_column_name("nosuchcol");
    missing->set_op("=");
    missing->set_value("1");

    std::set<ColumnId> cids;
    ASSERT_OK(delete_predicate_column_ids(*metadata, *schema, &cids));
    ASSERT_EQ((std::set<ColumnId>{1}), cids);
}

// lake_scan_parallel_segment_open acts only for query scans while the remote I/O scheduler is enabled. Sets both
// for the scope of one case and restores them. lake_scan_warm_index is turned off, so that these cases see parallel
// open alone: index warming also opens the segments up front.
class ParallelSegmentOpenScope {
public:
    ParallelSegmentOpenScope(bool scheduler, bool parallel_open)
            : _old_scheduler(g_remote_io_scheduler_enabled.exchange(scheduler)),
              _open_guard(&config::lake_scan_parallel_segment_open, parallel_open),
              _warm_guard(&config::lake_scan_warm_index, false) {}
    ~ParallelSegmentOpenScope() { g_remote_io_scheduler_enabled.store(_old_scheduler); }

private:
    const bool _old_scheduler;
    ConfigResetGuard<bool> _open_guard;
    ConfigResetGuard<bool> _warm_guard;
};

// Plans a prepared physical split; returns its (rowset, segment, rows) splits.
using PreparedSplit = std::tuple<size_t, size_t, int64_t>;

TEST_F(LakeTabletReaderSpit, test_parallel_segment_open_prepared_split_switches) {
    ASSERT_NO_FATAL_FAILURE(write_two_rowsets_with_three_segments());
    TInternalScanRange internal_scan_range;
    internal_scan_range.__set_tablet_id(_tablet_metadata->id());
    internal_scan_range.__set_version(std::to_string(_tablet_metadata->version()));
    TScanRange scan_range;
    scan_range.__set_internal_scan_range(internal_scan_range);
    ConfigResetGuard<bool> parallel_guard(&config::enable_load_segment_parallel, false);
    auto* sync = SyncPoint::GetInstance();
    sync->EnableProcessing();
    DeferOp cleanup([&] {
        sync->ClearAllCallBacks();
        sync->DisableProcessing();
    });
    std::atomic<int> segment_tasks{0};
    sync->SetCallBack("TabletReader::open_segment_task", [&](void*) { ++segment_tasks; });

    auto prepare = [&](bool scheduler, bool parallel_open, std::vector<PreparedSplit>* splits,
                       OlapReaderStatistics* stats) {
        ParallelSegmentOpenScope scope(scheduler, parallel_open);
        segment_tasks = 0;
        _tablet_mgr->metacache()->prune();
        auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema,
                                                     /*need_split=*/true, /*could_split_physically=*/true);
        auto params = generate_tablet_reader_params(&scan_range);
        params.enable_prepared_physical_split_scan = true;
        params.range = TabletReaderParams::RangeStartOperation::GE;
        params.end_range = TabletReaderParams::RangeEndOperation::LE;
        params.start_key = {OlapTuple({"1"})};
        params.end_key = {OlapTuple({"100"})};
        ASSERT_OK(reader->prepare());
        ASSERT_OK(reader->open(params));
        std::vector<pipeline::ScanSplitContextPtr> split_tasks;
        reader->get_split_tasks(&split_tasks);
        for (const auto& task : split_tasks) {
            auto* ctx = down_cast<pipeline::LakeSplitContext*>(task.get());
            EXPECT_EQ(nullptr, ctx->classic_tablet_read_state);
            int64_t rows = 0;
            for (const auto& [rowset_id, segment_ranges] : ctx->rowid_range->rowid_range_per_segment_per_rowset) {
                for (const auto& [segment_id, split] : segment_ranges) {
                    rows += split.row_id_range->span_size();
                }
            }
            splits->emplace_back(ctx->rowset_index, ctx->segment_index, rows);
        }
        *stats = reader->stats();
        reader->close();
    };

    // The scheduler off, or the switch off: the rowsets open one after another, without segment tasks.
    std::vector<PreparedSplit> expected;
    OlapReaderStatistics off_stats;
    prepare(false, true, &expected, &off_stats);
    ASSERT_FALSE(expected.empty());
    EXPECT_EQ(0, segment_tasks.load());
    EXPECT_EQ(3, off_stats.lake_prepared_tablet_segments_opened);

    std::vector<PreparedSplit> switch_off;
    OlapReaderStatistics switch_off_stats;
    prepare(true, false, &switch_off, &switch_off_stats);
    EXPECT_EQ(expected, switch_off);
    EXPECT_EQ(0, segment_tasks.load());

    // Both on: one task per segment, the same splits in the same order.
    std::vector<PreparedSplit> opened;
    OlapReaderStatistics open_stats;
    prepare(true, true, &opened, &open_stats);
    EXPECT_EQ(expected, opened);
    EXPECT_EQ(3, segment_tasks.load());
    EXPECT_EQ(3, open_stats.lake_prepared_tablet_segments);
    EXPECT_EQ(3, open_stats.lake_prepared_tablet_segments_opened);
    EXPECT_EQ(0, open_stats.lake_prepared_tablet_cached_segments);
    // The footer reads of the tasks are added up. The local file system reports their time but no remote reads.
    EXPECT_GT(open_stats.lake_prepared_tablet_io_ns, 0);
    EXPECT_EQ(0, open_stats.lake_prepared_tablet_io_count);
}

// A CLASSIC physical split plans on the segments the parallel open put in metadata order, and its splits read those
// very objects after the planner and the metadata cache have dropped theirs. Ranges and rows equal the old path's.
TEST_F(LakeTabletReaderSpit, test_classic_parallel_open_preserves_ranges_rows_and_shared_lifetime) {
    ASSERT_NO_FATAL_FAILURE(write_two_rowsets_with_three_segments());
    TInternalScanRange internal;
    internal.__set_tablet_id(_tablet_metadata->id());
    internal.__set_version(std::to_string(_tablet_metadata->version()));
    TScanRange scan;
    scan.__set_internal_scan_range(internal);
    using Coverage = std::vector<std::tuple<std::string, uint64_t, std::string>>;
    using Rows = std::multiset<std::pair<int32_t, int32_t>>;
    auto run = [&](bool scheduler, bool parallel_open, bool general_parallel, Coverage* coverage, Rows* rows,
                   OlapReaderStatistics* stats) {
        ParallelSegmentOpenScope scope(scheduler, parallel_open);
        ConfigResetGuard<bool> parallel_guard(&config::enable_load_segment_parallel, general_parallel);
        const bool expect_shared = scheduler && parallel_open;
        _tablet_mgr->metacache()->prune();
        auto params = generate_tablet_reader_params(&scan);
        params.range = TabletReaderParams::RangeStartOperation::GE;
        params.end_range = TabletReaderParams::RangeEndOperation::LE;
        params.start_key = {OlapTuple({"1"})};
        params.end_key = {OlapTuple({"100"})};
        params.lake_io_opts.fill_metadata_cache = false;
        auto planner = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema,
                                                      /*need_split=*/true, /*could_split_physically=*/true);
        ASSERT_OK(planner->prepare());
        ASSERT_OK(planner->open(params));
        std::vector<pipeline::ScanSplitContextPtr> tasks;
        planner->get_split_tasks(&tasks);
        ASSERT_FALSE(tasks.empty());
        *stats = planner->stats();
        planner->close();
        planner.reset();
        _tablet_mgr->metacache()->prune();
        for (const auto& task : tasks) {
            const auto* ctx = down_cast<const pipeline::LakeSplitContext*>(task.get());
            EXPECT_FALSE(ctx->is_prepared_physical_split());
            EXPECT_EQ(nullptr, ctx->prepared_tablet_read_state);
            ASSERT_EQ(expect_shared, ctx->classic_tablet_read_state != nullptr);
            if (expect_shared) {
                // The splitter planned on these exact objects, in metadata order.
                const auto& state = *ctx->classic_tablet_read_state;
                for (size_t i = 0; i < state.rowsets.size(); ++i) {
                    auto planned = state.rowsets[i]->get_segments();
                    ASSERT_EQ(planned.size(), state.rowset_segments[i].size());
                    for (size_t j = 0; j < planned.size(); ++j) {
                        EXPECT_EQ(planned[j], state.rowset_segments[i][j]);
                        EXPECT_EQ(state.rowsets[i]->metadata().segment_metas(j).filename(),
                                  std::filesystem::path(planned[j]->file_name()).filename().string());
                    }
                }
            }
            for (const auto& [rowset_id, segments] : ctx->rowid_range->rowid_range_per_segment_per_rowset) {
                for (const auto& [segment_id, split] : segments) {
                    coverage->emplace_back(rowset_id.to_string(), segment_id, split.row_id_range->to_string());
                }
            }
            auto child_params = params;
            child_params.rowid_range_option = ctx->rowid_range;
            child_params.classic_tablet_read_state = ctx->classic_tablet_read_state;
            auto child = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema);
            ASSERT_OK(child->prepare());
            ASSERT_OK(child->open(child_params));
            auto chunk = ChunkFactory::new_chunk(*_schema, 1024);
            while (true) {
                chunk->reset();
                auto status = child->get_next(chunk.get());
                if (status.is_end_of_file()) break;
                ASSERT_OK(status);
                for (size_t i = 0; i < chunk->num_rows(); ++i) {
                    rows->emplace(chunk->get(i)[0].get_int32(), chunk->get(i)[1].get_int32());
                }
            }
            child->close();
        }
        std::sort(coverage->begin(), coverage->end());
        RuntimeEnv::GetInstance()->load_segment_thread_pool()->wait();
    };
    Coverage expected_ranges;
    Rows expected_rows;
    OlapReaderStatistics off;
    run(false, true, false, &expected_ranges, &expected_rows, &off);
    ASSERT_FALSE(expected_rows.empty());
    EXPECT_EQ(0, off.lake_prepared_tablet_prepare_ns);
    // The switch on with and without the general parallel load, and off under the scheduler.
    for (const auto& [parallel_open, general_parallel] :
         {std::pair{true, false}, std::pair{true, true}, std::pair{false, false}}) {
        Coverage ranges;
        Rows rows;
        OlapReaderStatistics stats;
        run(true, parallel_open, general_parallel, &ranges, &rows, &stats);
        EXPECT_EQ(expected_ranges, ranges);
        EXPECT_EQ(expected_rows, rows);
        if (parallel_open) {
            EXPECT_EQ(3, stats.lake_prepared_tablet_segments);
            EXPECT_EQ(3, stats.lake_prepared_tablet_segments_opened);
            EXPECT_GT(stats.lake_prepared_tablet_prepare_ns, 0);
        } else {
            EXPECT_EQ(0, stats.lake_prepared_tablet_prepare_ns);
        }
    }
}

// Only a cache entry whose footer is open, under the bundle-aware key and with this rowset's schema, is taken; the
// lookup never waits for another reader's unfinished open, and the caller keeps the object after the cache drops it.
TEST_F(LakeTabletReaderSpit, test_lookup_opened_segment_cache_identity_and_lifetime) {
    ASSERT_NO_FATAL_FAILURE(write_two_rowsets_with_three_segments());
    auto rowsets = Rowset::get_rowsets(_tablet_mgr.get(), _tablet_metadata);
    auto* cache = _tablet_mgr->metacache();
    cache->prune();
    LakeIOOptions opts{.fill_metadata_cache = true};
    EXPECT_EQ(nullptr, rowsets[0]->lookup_opened_segment_at(0, opts));
    ASSIGN_OR_ABORT(auto segment, rowsets[0]->load_segment_at(0, opts, nullptr));
    ASSERT_TRUE(segment->has_opened());
    EXPECT_EQ(segment, rowsets[0]->lookup_opened_segment_at(0, opts));

    // An entry still opening is not taken.
    const auto info = segment->file_info();
    ASSIGN_OR_ABORT(auto fs, FileSystemFactory::CreateSharedFromString(info.path));
    auto unfinished =
            std::make_shared<Segment>(fs, info, segment->id(), rowsets[0]->tablet_schema(), _tablet_mgr.get());
    cache->erase(MetacacheKey::segment(info));
    cache->cache_segment(MetacacheKey::segment(info), unfinished);
    EXPECT_FALSE(unfinished->has_opened());
    EXPECT_EQ(nullptr, rowsets[0]->lookup_opened_segment_at(0, opts));
    ASSERT_OK(unfinished->open(nullptr, nullptr, opts));
    auto retained = rowsets[0]->lookup_opened_segment_at(0, opts);
    EXPECT_EQ(unfinished, retained);
    cache->prune();
    EXPECT_TRUE(retained->has_opened());
    EXPECT_GT(retained->num_rows(), 0);

    // An entry opened with another schema is not taken.
    auto other_schema_pb = _tablet_metadata->schema();
    other_schema_pb.set_schema_version(other_schema_pb.schema_version() + 1);
    auto other_schema = TabletSchema::create(other_schema_pb);
    auto other = std::make_shared<Segment>(fs, info, segment->id(), other_schema, _tablet_mgr.get());
    ASSERT_OK(other->open(nullptr, nullptr, opts));
    cache->cache_segment(MetacacheKey::segment(info), other);
    EXPECT_EQ(nullptr, rowsets[0]->lookup_opened_segment_at(0, opts));
    cache->erase(MetacacheKey::segment(info));

    // Different slices of a bundle never share a Segment, even with an identical path.
    cache->cache_segment(MetacacheKey::segment(info), retained);
    auto* meta = _tablet_metadata->mutable_rowsets(0)->mutable_segment_metas(0);
    meta->set_bundle_file_offset(info.bundle_file_offset.value_or(0) + 1024);
    EXPECT_EQ(nullptr, rowsets[0]->lookup_opened_segment_at(0, opts));
    meta->clear_bundle_file_offset();
    EXPECT_EQ(retained, rowsets[0]->lookup_opened_segment_at(0, opts));
    // A held read loads its segments by its own rules.
    LakeIOOptions held_opts{.hold_segments = true};
    EXPECT_EQ(nullptr, rowsets[0]->lookup_opened_segment_at(0, held_opts));
}

// Cold, hot and mixed metadata caches: only an opened cache hit skips its task, and the splits are the same.
TEST_F(LakeTabletReaderSpit, test_parallel_segment_open_cold_hot_and_mixed_cache) {
    ASSERT_NO_FATAL_FAILURE(write_two_rowsets_with_three_segments());
    TInternalScanRange internal;
    internal.__set_tablet_id(_tablet_metadata->id());
    internal.__set_version(std::to_string(_tablet_metadata->version()));
    TScanRange scan;
    scan.__set_internal_scan_range(internal);
    ConfigResetGuard<bool> parallel_guard(&config::enable_load_segment_parallel, false);
    ParallelSegmentOpenScope scope(true, true);
    auto* sync = SyncPoint::GetInstance();
    sync->EnableProcessing();
    DeferOp cleanup([&] {
        sync->ClearAllCallBacks();
        sync->DisableProcessing();
    });
    std::atomic<int> segment_tasks{0};
    sync->SetCallBack("TabletReader::open_segment_task", [&](void*) { ++segment_tasks; });
    auto run = [&](int expected_cached, int expected_tasks, std::vector<std::string>* coverage) {
        segment_tasks = 0;
        auto params = generate_tablet_reader_params(&scan);
        params.lake_io_opts.fill_metadata_cache = true;
        auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema,
                                                     /*need_split=*/true, /*could_split_physically=*/true);
        ASSERT_OK(reader->prepare());
        ASSERT_OK(reader->open(params));
        EXPECT_EQ(expected_tasks, segment_tasks.load());
        EXPECT_EQ(expected_cached, reader->stats().lake_prepared_tablet_cached_segments);
        EXPECT_EQ(expected_tasks, reader->stats().lake_prepared_tablet_segments_opened);
        OlapReaderStatistics merged;
        merged.merge_from(reader->stats());
        EXPECT_EQ(expected_cached, merged.lake_prepared_tablet_cached_segments);
        std::vector<pipeline::ScanSplitContextPtr> tasks;
        reader->get_split_tasks(&tasks);
        for (const auto& task : tasks) {
            const auto* ctx = down_cast<const pipeline::LakeSplitContext*>(task.get());
            for (const auto& [rowset_id, segments] : ctx->rowid_range->rowid_range_per_segment_per_rowset) {
                for (const auto& [segment_id, split] : segments) {
                    coverage->emplace_back(split.row_id_range->to_string());
                }
            }
        }
        reader->close();
    };
    _tablet_mgr->metacache()->prune();
    std::vector<std::string> cold, hot, mixed;
    run(0, 3, &cold);
    run(3, 0, &hot);
    auto rowsets = Rowset::get_rowsets(_tablet_mgr.get(), _tablet_metadata);
    auto cached = rowsets[0]->lookup_opened_segment_at(0, LakeIOOptions{});
    ASSERT_NE(nullptr, cached);
    _tablet_mgr->metacache()->erase(MetacacheKey::segment(cached->file_info()));
    run(2, 1, &mixed);
    EXPECT_EQ(cold, hot);
    EXPECT_EQ(cold, mixed);
}

// A task the pool refuses runs on the opening thread; the segments stay in metadata order.
TEST_F(LakeTabletReaderSpit, test_parallel_segment_open_submit_failure_runs_inline) {
    ASSERT_NO_FATAL_FAILURE(write_two_rowsets_with_three_segments());
    TInternalScanRange internal;
    internal.__set_tablet_id(_tablet_metadata->id());
    internal.__set_version(std::to_string(_tablet_metadata->version()));
    TScanRange scan;
    scan.__set_internal_scan_range(internal);
    ConfigResetGuard<bool> parallel_guard(&config::enable_load_segment_parallel, false);
    ParallelSegmentOpenScope scope(true, true);
    auto* sync = SyncPoint::GetInstance();
    sync->EnableProcessing();
    DeferOp cleanup([&] {
        sync->ClearAllCallBacks();
        sync->DisableProcessing();
    });
    int submits = 0;
    sync->SetCallBack("TabletReader::open_segments_in_parallel::submit", [&](void* arg) {
        // Refuse every other submission, the first one included.
        if (submits++ % 2 == 0) {
            *static_cast<Status*>(arg) = Status::ServiceUnavailable("injected submit failure");
        }
    });
    _tablet_mgr->metacache()->prune();
    auto params = generate_tablet_reader_params(&scan);
    params.enable_prepared_physical_split_scan = true;
    auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema,
                                                 /*need_split=*/true, /*could_split_physically=*/true);
    ASSERT_OK(reader->prepare());
    ASSERT_OK(reader->open(params));
    EXPECT_EQ(3, submits);
    EXPECT_EQ(3, reader->stats().lake_prepared_tablet_segments_opened);
    std::vector<pipeline::ScanSplitContextPtr> tasks;
    reader->get_split_tasks(&tasks);
    ASSERT_FALSE(tasks.empty());
    const auto& state = *down_cast<const pipeline::LakeSplitContext*>(tasks.front().get())->prepared_tablet_read_state;
    for (size_t i = 0; i < state.rowsets.size(); ++i) {
        ASSERT_EQ(state.rowsets[i]->num_segments(), state.rowset_segments[i].size());
        for (size_t j = 0; j < state.rowset_segments[i].size(); ++j) {
            ASSERT_NE(nullptr, state.rowset_segments[i][j]);
            EXPECT_EQ(state.rowsets[i]->metadata().segment_metas(j).filename(),
                      std::filesystem::path(state.rowset_segments[i][j]->file_name()).filename().string());
        }
    }
    reader->close();
}

// A failed task fails the open with its own cause, but only once every submitted task has finished.
// The pool tasks run with the scan's memory tracker: segment opens on the load segment pool and rowset iterator
// construction on the load rowset pool, neither of which inherits the caller's thread-local tracker by itself.
TEST_F(LakeTabletReaderSpit, test_parallel_tasks_charge_the_caller_tracker) {
    ASSERT_NO_FATAL_FAILURE(write_two_rowsets_with_three_segments());
    TInternalScanRange internal;
    internal.__set_tablet_id(_tablet_metadata->id());
    internal.__set_version(std::to_string(_tablet_metadata->version()));
    TScanRange scan;
    scan.__set_internal_scan_range(internal);
    ConfigResetGuard<bool> parallel_guard(&config::enable_load_segment_parallel, false);
    ParallelSegmentOpenScope scope(true, true);
    auto* sync = SyncPoint::GetInstance();
    sync->EnableProcessing();
    DeferOp cleanup([&] {
        sync->ClearAllCallBacks();
        sync->DisableProcessing();
    });
    std::mutex mu;
    std::vector<MemTracker*> segment_task_trackers;
    std::vector<MemTracker*> rowset_task_trackers;
    sync->SetCallBack("TabletReader::open_segment_task", [&](void*) {
        std::lock_guard<std::mutex> l(mu);
        segment_task_trackers.push_back(CurrentThread::mem_tracker());
    });
    sync->SetCallBack("TabletReader::get_segment_iterators::parallel_read", [&](void*) {
        std::lock_guard<std::mutex> l(mu);
        rowset_task_trackers.push_back(CurrentThread::mem_tracker());
    });
    auto tracker = std::make_unique<MemTracker>(-1, "c3_scan_tracker");
    SCOPED_THREAD_LOCAL_MEM_TRACKER_SETTER(tracker.get());
    _tablet_mgr->metacache()->prune();

    // Prepared physical split: the segments open on the load segment pool.
    auto params = generate_tablet_reader_params(&scan);
    params.enable_prepared_physical_split_scan = true;
    auto planner = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema,
                                                  /*need_split=*/true, /*could_split_physically=*/true);
    ASSERT_OK(planner->prepare());
    ASSERT_OK(planner->open(params));
    planner->close();

    // Unsplit query read: the rowsets build their iterators on the load rowset pool.
    auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema);
    ASSERT_OK(reader->prepare());
    TabletReaderParams read_params;
    ASSERT_OK(reader->open(read_params));
    reader->close();

    ASSERT_EQ(3, segment_task_trackers.size());
    ASSERT_EQ(2, rowset_task_trackers.size());
    for (auto* t : segment_task_trackers) EXPECT_EQ(tracker.get(), t);
    for (auto* t : rowset_task_trackers) EXPECT_EQ(tracker.get(), t);
}

// A failed parallel open of a CLASSIC split falls back to an unsplit read, as a failed split does, once every task has
// finished; the unsplit read returns every row.
TEST_F(LakeTabletReaderSpit, test_classic_parallel_open_error_falls_back_to_unsplit) {
    ASSERT_NO_FATAL_FAILURE(write_two_rowsets_with_three_segments());
    TInternalScanRange internal;
    internal.__set_tablet_id(_tablet_metadata->id());
    internal.__set_version(std::to_string(_tablet_metadata->version()));
    TScanRange scan;
    scan.__set_internal_scan_range(internal);
    ConfigResetGuard<bool> parallel_guard(&config::enable_load_segment_parallel, false);
    ParallelSegmentOpenScope scope(true, true);
    auto* sync = SyncPoint::GetInstance();
    sync->EnableProcessing();
    DeferOp cleanup([&] {
        sync->ClearAllCallBacks();
        sync->DisableProcessing();
    });
    std::atomic<int> started{0};
    std::atomic<int> finished{0};
    sync->SetCallBack("TabletReader::open_segment_task", [&](void* arg) {
        if (started.fetch_add(1) == 0) {
            *static_cast<Status*>(arg) = Status::IOError("injected footer read failure");
        }
        finished.fetch_add(1);
    });
    _tablet_mgr->metacache()->prune();
    auto params = generate_tablet_reader_params(&scan);
    auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema,
                                                 /*need_split=*/true, /*could_split_physically=*/true);
    ASSERT_OK(reader->prepare());
    ASSERT_OK(reader->open(params));
    EXPECT_EQ(3, started.load());
    EXPECT_EQ(started.load(), finished.load());
    std::vector<pipeline::ScanSplitContextPtr> tasks;
    reader->get_split_tasks(&tasks);
    EXPECT_TRUE(tasks.empty());
    auto chunk = ChunkFactory::new_chunk(*_schema, 1024);
    int64_t rows = 0;
    while (true) {
        chunk->reset();
        auto st = reader->get_next(chunk.get());
        if (st.is_end_of_file()) break;
        ASSERT_OK(st);
        rows += chunk->num_rows();
    }
    EXPECT_EQ(3 * 22, rows);
    reader->close();
}

// The parallel open makes the memory check Rowset::load_segments() makes: before any task is admitted, and in each task
// before its IO.
TEST_F(LakeTabletReaderSpit, test_parallel_segment_open_checks_mem_limit) {
    ASSERT_NO_FATAL_FAILURE(write_two_rowsets_with_three_segments());
    TInternalScanRange internal;
    internal.__set_tablet_id(_tablet_metadata->id());
    internal.__set_version(std::to_string(_tablet_metadata->version()));
    TScanRange scan;
    scan.__set_internal_scan_range(internal);
    ConfigResetGuard<bool> parallel_guard(&config::enable_load_segment_parallel, false);
    ParallelSegmentOpenScope scope(true, true);
    auto* sync = SyncPoint::GetInstance();
    sync->EnableProcessing();
    DeferOp cleanup([&] {
        sync->ClearAllCallBacks();
        sync->DisableProcessing();
    });
    std::atomic<int> started{0};
    sync->SetCallBack("TabletReader::open_segment_task", [&](void*) { started.fetch_add(1); });
    for (const int fail_from : {0, 1}) {
        // fail_from 0: over the limit at admission; 1: over the limit once the tasks run.
        std::atomic<int> checks{0};
        sync->SetCallBack("TabletReader::open_segments_in_parallel::check_mem_limit", [&](void* arg) {
            if (checks.fetch_add(1) >= fail_from) {
                *static_cast<Status*>(arg) = Status::MemoryLimitExceeded("injected memory limit");
            }
        });
        started = 0;
        _tablet_mgr->metacache()->prune();
        auto params = generate_tablet_reader_params(&scan);
        params.enable_prepared_physical_split_scan = true;
        auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema,
                                                     /*need_split=*/true, /*could_split_physically=*/true);
        ASSERT_OK(reader->prepare());
        auto st = reader->open(params);
        EXPECT_TRUE(st.is_mem_limit_exceeded()) << fail_from << ": " << st;
        EXPECT_EQ(fail_from == 0 ? 1 : 4, checks.load()) << fail_from;
        EXPECT_EQ(0, started.load()) << fail_from;
        reader->close();
    }
}

// The non-split reader that opens its segments for index warming on this thread, without parallel open, makes the same
// memory check: once before any segment is opened, and before each open.
TEST_F(LakeTabletReaderSpit, test_index_warm_inline_open_checks_mem_limit) {
    ASSERT_NO_FATAL_FAILURE(write_two_rowsets_with_three_segments());
    ConfigResetGuard<bool> parallel_guard(&config::enable_load_segment_parallel, false);
    ConfigResetGuard<bool> open_guard(&config::lake_scan_parallel_segment_open, false);
    ConfigResetGuard<bool> warm_guard(&config::lake_scan_warm_index, true);
    const bool old_scheduler = g_remote_io_scheduler_enabled.exchange(true);
    auto* sync = SyncPoint::GetInstance();
    sync->EnableProcessing();
    DeferOp cleanup([&] {
        sync->ClearAllCallBacks();
        sync->DisableProcessing();
        g_remote_io_scheduler_enabled.store(old_scheduler);
    });
    int started = 0;
    sync->SetCallBack("TabletReader::open_segment_task", [&](void*) { ++started; });
    for (const int fail_from : {0, 1, 2}) {
        // fail_from 0: over the limit before any open; 1: before the first open; 2: after the first open.
        int checks = 0;
        sync->SetCallBack("TabletReader::open_segments_in_parallel::check_mem_limit", [&](void* arg) {
            if (checks++ >= fail_from) {
                *static_cast<Status*>(arg) = Status::MemoryLimitExceeded("injected memory limit");
            }
        });
        started = 0;
        _tablet_mgr->metacache()->prune();
        auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema);
        ASSERT_OK(reader->prepare());
        TabletReaderParams params;
        params.reader_type = READER_QUERY;
        auto st = reader->open(params);
        EXPECT_TRUE(st.is_mem_limit_exceeded()) << fail_from << ": " << st;
        EXPECT_EQ(fail_from + 1, checks) << fail_from;
        EXPECT_EQ(std::max(0, fail_from - 1), started) << fail_from;
        reader->close();
    }
}

TEST_F(LakeTabletReaderSpit, test_parallel_segment_open_error_waits_all_tasks) {
    ASSERT_NO_FATAL_FAILURE(write_two_rowsets_with_three_segments());
    TInternalScanRange internal;
    internal.__set_tablet_id(_tablet_metadata->id());
    internal.__set_version(std::to_string(_tablet_metadata->version()));
    TScanRange scan;
    scan.__set_internal_scan_range(internal);
    ConfigResetGuard<bool> parallel_guard(&config::enable_load_segment_parallel, false);
    ParallelSegmentOpenScope scope(true, true);
    auto* sync = SyncPoint::GetInstance();
    sync->EnableProcessing();
    DeferOp cleanup([&] {
        sync->ClearAllCallBacks();
        sync->DisableProcessing();
    });
    std::atomic<int> started{0};
    std::atomic<int> finished{0};
    sync->SetCallBack("TabletReader::open_segment_task", [&](void* arg) {
        if (started.fetch_add(1) == 0) {
            *static_cast<Status*>(arg) = Status::IOError("injected footer read failure");
        } else {
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
        finished.fetch_add(1);
    });
    _tablet_mgr->metacache()->prune();
    auto params = generate_tablet_reader_params(&scan);
    params.enable_prepared_physical_split_scan = true;
    auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema,
                                                 /*need_split=*/true, /*could_split_physically=*/true);
    ASSERT_OK(reader->prepare());
    auto st = reader->open(params);
    ASSERT_TRUE(st.is_io_error()) << st;
    EXPECT_NE(std::string::npos, st.message().find("injected footer read failure")) << st;
    EXPECT_EQ(3, started.load());
    EXPECT_EQ(started.load(), finished.load());
    reader->close();
}

TEST_F(LakeTabletReaderCancelTest, test_parallel_segment_open_cancelled) {
    ConfigResetGuard<bool> guard(&config::enable_load_segment_parallel, false);
    ParallelSegmentOpenScope scope(true, true);
    std::atomic<int> started{0};
    SyncPoint::GetInstance()->SetCallBack("TabletReader::open_segment_task", [&](void*) {
        started.fetch_add(1);
        _state.set_is_cancelled(true);
    });
    _tablet_mgr->metacache()->prune();
    auto st = open(true, true);
    ASSERT_TRUE(st.is_cancelled()) << st;
    ASSERT_GE(started.load(), 1);
    ASSERT_LE(started.load(), 3);

    // Already cancelled: no task starts its IO.
    started = 0;
    for (auto [need_split, prepared] : {std::pair{true, false}, {true, true}}) {
        st = open(need_split, prepared);
        ASSERT_TRUE(st.is_cancelled()) << st;
    }
    ASSERT_EQ(0, started.load());
}

// A cancel stops the submission: the task submitted before it skips its IO, and no other task is submitted.
TEST_F(LakeTabletReaderCancelTest, test_parallel_segment_open_cancel_stops_submission) {
    ConfigResetGuard<bool> guard(&config::enable_load_segment_parallel, false);
    ParallelSegmentOpenScope scope(true, true);
    std::atomic<int> submits{0};
    std::atomic<int> started{0};
    SyncPoint::GetInstance()->SetCallBack("TabletReader::open_segments_in_parallel::submit", [&](void*) {
        submits.fetch_add(1);
        _state.set_is_cancelled(true);
    });
    SyncPoint::GetInstance()->SetCallBack("TabletReader::open_segment_task", [&](void*) { started.fetch_add(1); });
    _tablet_mgr->metacache()->prune();
    auto st = open(true, true);
    ASSERT_TRUE(st.is_cancelled()) << st;
    EXPECT_EQ(1, submits.load());
    EXPECT_EQ(0, started.load());
}

// Iterators are built in rowset order whatever order the parallel rowset reads finish in, so the key models that
// merge keep the newer rowset's precedence. A refused submission makes rowset 2 build inline while rowset 1 is a
// pending task.
class LakeParallelRowsetReadOrderTest : public TestBase, public testing::WithParamInterface<KeysType> {
public:
    LakeParallelRowsetReadOrderTest() : TestBase(kTestDirectory) {
        _tablet_metadata = generate_simple_tablet_metadata(GetParam());
        if (GetParam() == AGG_KEYS) {
            _tablet_metadata->mutable_schema()->mutable_column(1)->set_aggregation("SUM");
        }
        _tablet_schema = TabletSchema::create(_tablet_metadata->schema());
        _schema = std::make_shared<Schema>(ChunkHelper::convert_schema(_tablet_schema));
    }

    void SetUp() override {
        clear_and_init_test_dir();
        CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
        // The same keys in both rowsets: value 1 in rowset 1, value 2 in rowset 2.
        VersionedTablet tablet(_tablet_mgr.get(), _tablet_metadata);
        for (int rowset_index = 0; rowset_index < 2; ++rowset_index) {
            std::vector<int> keys(kRows);
            std::iota(keys.begin(), keys.end(), 1);
            std::vector<int> vals(kRows, rowset_index + 1);
            auto c0 = Int32Column::create();
            auto c1 = Int32Column::create();
            c0->append_numbers(keys.data(), keys.size() * sizeof(int));
            c1->append_numbers(vals.data(), vals.size() * sizeof(int));
            Chunk chunk({std::move(c0), std::move(c1)}, _schema);
            ASSIGN_OR_ABORT(auto writer, tablet.new_writer(kHorizontal, next_id()));
            ASSERT_OK(writer->open());
            ASSERT_OK(writer->write(chunk));
            ASSERT_OK(writer->finish());
            auto* rowset = _tablet_metadata->add_rowsets();
            rowset->set_overlapped(false);
            rowset->set_id(rowset_index + 1);
            rowset->set_num_rows(kRows);
            for (const auto& file : writer->segments()) {
                auto* segment_meta = rowset->add_segment_metas();
                segment_meta->set_filename(file.path);
                segment_meta->set_size(file.size.value());
            }
            writer->close();
        }
        _tablet_metadata->set_version(3);
        ASSERT_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    }

    void TearDown() override { remove_test_dir_ignore_error(); }

protected:
    // Reads the tablet unsplit; returns key -> values.
    // |general_parallel| is enable_load_segment_parallel, which takes the same parallel path without the scheduler.
    std::map<int32_t, std::vector<int32_t>> read(bool scheduler, bool refuse_second_rowset,
                                                 bool general_parallel = false) {
        ConfigResetGuard<bool> parallel_guard(&config::enable_load_segment_parallel, general_parallel);
        ParallelSegmentOpenScope scope(scheduler, true);
        auto* sync = SyncPoint::GetInstance();
        sync->EnableProcessing();
        DeferOp cleanup([&] {
            sync->ClearAllCallBacks();
            sync->DisableProcessing();
        });
        std::atomic<int> submits{0};
        sync->SetCallBack("TabletReader::get_segment_iterators::submit", [&](void* arg) {
            if (submits.fetch_add(1) == 1 && refuse_second_rowset) {
                *static_cast<Status*>(arg) = Status::ServiceUnavailable("injected submit failure");
            }
        });
        // Rowset 1's task finishes after rowset 2 has been built inline.
        sync->SetCallBack("TabletReader::get_segment_iterators::parallel_read",
                          [&](void*) { std::this_thread::sleep_for(std::chrono::milliseconds(50)); });
        std::map<int32_t, std::vector<int32_t>> result;
        auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema);
        CHECK_OK(reader->prepare());
        TabletReaderParams params;
        CHECK_OK(reader->open(params));
        EXPECT_EQ(scheduler || general_parallel ? 2 : 0, submits.load());
        auto chunk = ChunkFactory::new_chunk(*_schema, 1024);
        while (true) {
            chunk->reset();
            auto st = reader->get_next(chunk.get());
            if (st.is_end_of_file()) break;
            CHECK_OK(st);
            for (size_t i = 0; i < chunk->num_rows(); ++i) {
                result[chunk->get(i)[0].get_int32()].push_back(chunk->get(i)[1].get_int32());
            }
        }
        reader->close();
        return result;
    }

    constexpr static int kRows = 16;
    constexpr static const char* const kTestDirectory = "test_lake_parallel_rowset_read_order";

    std::shared_ptr<TabletMetadata> _tablet_metadata;
    std::shared_ptr<TabletSchema> _tablet_schema;
    std::shared_ptr<Schema> _schema;
};

TEST_P(LakeParallelRowsetReadOrderTest, test_results_keep_rowset_order) {
    const auto expected = read(/*scheduler=*/false, /*refuse_second_rowset=*/false);
    ASSERT_EQ(kRows, expected.size());
    for (const auto& [key, values] : expected) {
        switch (GetParam()) {
        case DUP_KEYS:
            EXPECT_EQ((std::vector<int32_t>{1, 2}), values) << key;
            break;
        case AGG_KEYS:
            EXPECT_EQ((std::vector<int32_t>{3}), values) << key;
            break;
        default:
            EXPECT_EQ((std::vector<int32_t>{2}), values) << key;
            break;
        }
    }
    EXPECT_EQ(expected, read(/*scheduler=*/true, /*refuse_second_rowset=*/false));
    EXPECT_EQ(expected, read(/*scheduler=*/true, /*refuse_second_rowset=*/true));
}

// The pre-existing enable_load_segment_parallel path, scheduler off: a rowset whose submission is refused is built
// inline, and its iterators still follow those of the earlier rowset still pending on the pool.
TEST_P(LakeParallelRowsetReadOrderTest, test_general_parallel_submit_failure_keeps_rowset_order) {
    const auto expected = read(/*scheduler=*/false, /*refuse_second_rowset=*/false);
    ASSERT_EQ(kRows, expected.size());
    EXPECT_EQ(expected, read(/*scheduler=*/false, /*refuse_second_rowset=*/false, /*general_parallel=*/true));
    EXPECT_EQ(expected, read(/*scheduler=*/false, /*refuse_second_rowset=*/true, /*general_parallel=*/true));
}

INSTANTIATE_TEST_SUITE_P(LakeParallelRowsetReadOrder, LakeParallelRowsetReadOrderTest,
                         testing::Values(DUP_KEYS, AGG_KEYS, UNIQUE_KEYS));

// lake_scan_warm_index: a fake asynchronous cache fill. Local files do not support warm_cache_async(), so the tests
// install one of these through the sync point; the reads themselves stay real.
class FakeIndexWarmHandle final : public io::CacheWarmHandle {
public:
    size_t submitted_blocks() const override { return 2; }
    size_t pending_blocks() const override { return 2; }
};
using IndexWarmCall = std::tuple<int64_t, size_t, StatusOr<std::shared_ptr<io::CacheWarmHandle>>*>;

// The index root pages a ColumnReader keeps from the footer point at the indexes the segment has, and stay set
// after the indexes are loaded (which releases the index metas).
TEST_F(LakeTabletReaderSpit, test_column_reader_keeps_index_root_pages) {
    write_two_rowsets_with_three_segments();
    _tablet_mgr->metacache()->prune();
    auto rowsets = Rowset::get_rowsets(_tablet_mgr.get(), _tablet_metadata);
    ASSERT_FALSE(rowsets.empty());
    ASSIGN_OR_ABORT(auto segments, rowsets[0]->segments(false));
    ASSERT_FALSE(segments.empty());
    const auto& segment = segments[0];
    EXPECT_GT(segment->short_key_index_page().size, 0);
    for (size_t i = 0; i < segment->num_columns(); ++i) {
        const ColumnReader* reader = segment->column(i);
        ASSERT_NE(nullptr, reader);
        const auto roots = reader->index_root_pages();
        EXPECT_GT(roots.ordinal.size, 0);
        EXPECT_GT(roots.zone_map.size, 0);
        EXPECT_FALSE(reader->has_loaded_ordinal_index());
        ASSIGN_OR_ABORT(auto file, segment->new_segment_read_file());
        OlapReaderStatistics stats;
        IndexReadOptions opts;
        opts.read_file = file->stream().get();
        opts.stats = &stats;
        opts.use_page_cache = false;
        ASSERT_OK(const_cast<ColumnReader*>(reader)->load_ordinal_index(opts));
        EXPECT_TRUE(reader->has_loaded_ordinal_index());
        EXPECT_EQ(roots.ordinal.offset, reader->index_root_pages().ordinal.offset);
        EXPECT_EQ(roots.ordinal.size, reader->index_root_pages().ordinal.size);
        EXPECT_EQ(roots.zone_map.offset, reader->index_root_pages().zone_map.offset);
    }
}

// The bitmap index roots of a predicate column are warmed with its other index roots. In this small segment each root
// is the only data page of its column, which the load of the index does not read, so the roots are still warmed once
// the segment has loaded the bitmap index.
TEST_F(LakeTabletReaderSpit, test_index_warm_includes_bitmap_index_roots) {
    _tablet_metadata->mutable_schema()->mutable_column(1)->set_has_bitmap_index(true);
    _tablet_schema = TabletSchema::create(_tablet_metadata->schema());
    write_two_rowsets_with_three_segments();
    // Keep only rowset 2, whose single segment all the warm calls below belong to.
    _tablet_metadata->mutable_rowsets()->DeleteSubrange(0, 1);
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));

    ConfigResetGuard<bool> warm_guard(&config::lake_scan_warm_index, true);
    ConfigResetGuard<bool> open_guard(&config::lake_scan_parallel_segment_open, false);
    const bool old_scheduler = g_remote_io_scheduler_enabled.exchange(true);
    auto* sync = SyncPoint::GetInstance();
    sync->EnableProcessing();
    DeferOp cleanup([&] {
        sync->ClearAllCallBacks();
        sync->DisableProcessing();
        g_remote_io_scheduler_enabled.store(old_scheduler);
    });
    std::vector<std::pair<int64_t, size_t>> ranges;
    sync->SetCallBack("TabletReader::warm_prepared_indexes::warm", [&](void* arg) {
        auto* call = static_cast<IndexWarmCall*>(arg);
        ranges.emplace_back(std::get<0>(*call), std::get<1>(*call));
        *std::get<2>(*call) = std::make_shared<FakeIndexWarmHandle>();
    });
    std::unique_ptr<ColumnPredicate> pred(new_column_eq_predicate(get_type_info(TYPE_INT), 1, "16"));
    auto read = [&]() {
        ranges.clear();
        auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema);
        EXPECT_OK(reader->prepare());
        TabletReaderParams params;
        params.reader_type = READER_QUERY;
        PredicateAndNode root;
        root.add_child(PredicateColumnNode(pred.get()));
        params.pred_tree = PredicateTree::create(std::move(root));
        EXPECT_OK(reader->open(params));
        auto chunk = ChunkFactory::new_chunk(*_schema, 1024);
        std::vector<int32_t> keys;
        while (true) {
            chunk->reset();
            auto st = reader->get_next(chunk.get());
            if (st.is_end_of_file()) break;
            EXPECT_OK(st);
            if (!st.ok()) break;
            for (size_t i = 0; i < chunk->num_rows(); ++i) {
                keys.push_back(chunk->get(i)[0].get_int32());
            }
        }
        EXPECT_EQ(std::vector<int32_t>{8}, keys); // c1 = 16 is the row with key 8
        auto stats = reader->stats();
        reader->close();
        return stats;
    };
    auto covered = [&](const PagePointer& page) {
        for (const auto& [offset, length] : ranges) {
            if (offset <= static_cast<int64_t>(page.offset) &&
                static_cast<int64_t>(page.offset + page.size) <= offset + static_cast<int64_t>(length)) {
                return true;
            }
        }
        return false;
    };

    _tablet_mgr->metacache()->prune();
    const auto cold = read();
    EXPECT_EQ(1, cold.lake_prepared_tablet_warm_index_segments);

    // A cached segment whose bitmap index is loaded: the next scan still warms its bitmap roots, which are data pages.
    _tablet_mgr->metacache()->prune();
    auto rowsets = Rowset::get_rowsets(_tablet_mgr.get(), _tablet_metadata);
    ASSERT_EQ(1, rowsets.size());
    ASSIGN_OR_ABORT(auto segments, rowsets[0]->segments(true));
    ASSERT_EQ(1, segments.size());
    auto* column = const_cast<ColumnReader*>(segments[0]->column(1));
    const auto roots = column->index_root_pages();
    ASSERT_GT(roots.bitmap_dict_value.size, 0);
    ASSERT_GT(roots.bitmap_ordinal.size, 0);
    EXPECT_TRUE(covered(roots.bitmap_dict_value));
    EXPECT_TRUE(covered(roots.bitmap_ordinal));
    ASSIGN_OR_ABORT(auto file, segments[0]->new_segment_read_file());
    OlapReaderStatistics load_stats;
    IndexReadOptions opts;
    opts.read_file = file->stream().get();
    opts.stats = &load_stats;
    BitmapIndexIterator* raw = nullptr;
    ASSERT_OK(column->new_bitmap_index_iterator(opts, &raw));
    std::unique_ptr<BitmapIndexIterator> iter(raw);
    ASSERT_TRUE(column->has_loaded_bitmap_index());
    EXPECT_TRUE(roots.bitmap_dict_value_root_is_data);
    EXPECT_TRUE(roots.bitmap_ordinal_root_is_data);
    const auto warm = read();
    EXPECT_EQ(cold.lake_prepared_tablet_warm_index_skipped, warm.lake_prepared_tablet_warm_index_skipped);
    EXPECT_TRUE(covered(roots.bitmap_dict_value));
    EXPECT_TRUE(covered(roots.bitmap_ordinal));
}

void LakeTabletReaderSpit::write_single_segment(Chunk& chunk) {
    VersionedTablet tablet(_tablet_mgr.get(), _tablet_metadata);
    ASSIGN_OR_ABORT(auto writer, tablet.new_writer(kHorizontal, next_id()));
    ASSERT_OK(writer->open());
    ASSERT_OK(writer->write(chunk));
    ASSERT_OK(writer->finish());
    ASSERT_EQ(1, writer->segments().size());
    auto* rowset = _tablet_metadata->add_rowsets();
    rowset->set_overlapped(false);
    rowset->set_id(1);
    rowset->set_num_rows(chunk.num_rows());
    auto* segment_meta = rowset->add_segment_metas();
    segment_meta->set_filename(writer->segments()[0].path);
    segment_meta->set_size(writer->segments()[0].size.value());
    writer->close();
    _tablet_metadata->set_version(2);
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
}

#ifdef USE_STAROS
TEST_F(LakeTabletReaderSpit, test_index_warm_defers_gin_when_bloom_filter_can_prune) {
    check_gin_equality_warm(/*tokenized=*/false);
}

TEST_F(LakeTabletReaderSpit, test_equality_skips_tokenized_gin) {
    check_gin_equality_warm(/*tokenized=*/true);
}

void LakeTabletReaderSpit::check_gin_equality_warm(bool tokenized) {
    auto* schema = _tablet_metadata->mutable_schema();
    schema->mutable_column(0)->set_is_bf_column(true);
    auto* c1 = schema->mutable_column(1);
    c1->set_type("VARCHAR");
    c1->set_length(64);
    auto* index = schema->add_table_indices();
    index->set_index_id(100);
    index->set_index_name("gin_c1");
    index->set_index_type(GIN);
    index->add_col_unique_id(c1->unique_id());
    index->set_index_properties(
            tokenized ? R"({"common_properties":{"imp_lib":"builtin"},"index_properties":{"parser":"english"}})"
                      : R"({"common_properties":{"imp_lib":"builtin"}})");
    _tablet_schema = TabletSchema::create(*schema);
    _schema = std::make_shared<Schema>(ChunkHelper::convert_schema(_tablet_schema));
    auto keys = Int32Column::create();
    auto strings = BinaryColumn::create();
    for (int i = 0; i < 4; ++i) {
        keys->append(2 * i);
        // Equality must exclude the row where "hello" is only one token of a longer value.
        strings->append(Slice(i == 1 ? "hello" : "hello world"));
    }
    Chunk chunk({std::move(keys), std::move(strings)}, _schema);
    ASSERT_NO_FATAL_FAILURE(write_single_segment(chunk));
    auto rowsets = Rowset::get_rowsets(_tablet_mgr.get(), _tablet_metadata);
    ASSIGN_OR_ABORT(auto segments, rowsets.at(0)->segments(true));
    ASSERT_EQ(1, segments.size());
    ASSERT_GT(segments[0]->column(0)->index_root_pages().bloom_filter.size, 0);
    const auto gin = segments[0]->column(1)->index_root_pages().gin_dict_value;
    ASSERT_GT(gin.size, 0);

    // Isolate individual pages even in this tiny segment.
    ConfigResetGuard<int32_t> block_guard(&config::starlet_star_cache_block_size_bytes, 1);
    ConfigResetGuard<bool> warm_guard(&config::lake_scan_warm_index, true);
    ConfigResetGuard<bool> bloom_guard(&config::enable_index_bloom_filter, true);
    const bool old_scheduler = g_remote_io_scheduler_enabled.exchange(true);
    auto* sync = SyncPoint::GetInstance();
    sync->EnableProcessing();
    DeferOp cleanup([&] {
        sync->ClearAllCallBacks();
        sync->DisableProcessing();
        g_remote_io_scheduler_enabled.store(old_scheduler);
    });
    bool warmed = false;
    sync->SetCallBack("TabletReader::warm_prepared_indexes::warm", [&](void* arg) {
        auto& [offset, length, handle] = *static_cast<IndexWarmCall*>(arg);
        warmed |= offset <= static_cast<int64_t>(gin.offset) && gin.offset + gin.size <= offset + length;
        *handle = std::make_shared<FakeIndexWarmHandle>();
    });
    std::unique_ptr<ColumnPredicate> term(new_column_eq_predicate(get_type_info(TYPE_VARCHAR), 1, "hello"));
    std::unique_ptr<ColumnPredicate> key(new_column_eq_predicate(get_type_info(TYPE_INT), 0, "2"));
    auto check = [&](bool with_key, bool expect_warm) {
        warmed = false;
        auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema);
        ASSERT_OK(reader->prepare());
        TabletReaderParams params;
        params.reader_type = READER_QUERY;
        params.enable_gin_filter = true;
        PredicateAndNode root;
        root.add_child(PredicateColumnNode(term.get()));
        if (with_key) {
            root.add_child(PredicateColumnNode(key.get()));
        }
        params.pred_tree = PredicateTree::create(std::move(root));
        ASSERT_OK(reader->open(params));
        EXPECT_EQ(expect_warm, warmed);
        auto out = ChunkFactory::new_chunk(*_schema, 1024);
        ASSERT_OK(reader->get_next(out.get()));
        ASSERT_EQ(1, out->num_rows());
        EXPECT_EQ(2, out->get(0)[0].get_int32());
        out->reset();
        EXPECT_TRUE(reader->get_next(out.get()).is_end_of_file());
        EXPECT_EQ(!tokenized, segments[0]->column(1)->has_loaded_inverted_index());
        reader->close();
    };
    check(true, false);
    check(false, !tokenized);
    config::enable_index_bloom_filter = false;
    check(true, !tokenized);
}
#endif

// A bitmap index or bloom filter added by ADD INDEX through the IDG fast path lives in a .idx file, and the segment
// footer has no roots for it: the warm starts filling the tail of the .idx file, where its footer is, then reads that
// footer and warms the index roots it points to, for the indexes a predicate can use. A missing .idx file is skipped,
// and the scan reads as before.
TEST_F(LakeTabletReaderSpit, test_index_warm_includes_idg_index_roots) {
    write_two_rowsets_with_three_segments();
    // Keep only rowset 2, whose single segment the .idx file below belongs to.
    _tablet_metadata->mutable_rowsets()->DeleteSubrange(0, 1);
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));

    // ADD INDEX on c1, which has no bitmap index or bloom filter in the segment footer.
    const int32_t c1_uid = _tablet_schema->column(1).unique_id();
    ASSERT_FALSE(_tablet_schema->column(1).has_bitmap_index());
    ASSIGN_OR_ABORT(auto vt, _tablet_mgr->get_tablet(_tablet_metadata->id(), _tablet_metadata->version()));
    std::vector<TabletIndexPB> indexes;
    for (IndexType type : {IndexType::BITMAP, IndexType::BLOOM_FILTER}) {
        auto& index = indexes.emplace_back();
        index.set_index_id(next_id());
        index.set_index_name("ix_c1_" + std::to_string(type));
        index.set_index_type(type);
        index.add_col_unique_id(c1_uid);
    }
    AddIndexSchemaChange sc(_tablet_mgr.get(), next_id(), vt, vt, indexes, _tablet_metadata->version(),
                            vt.get_schema());
    TxnLogPB_OpAddIndex op;
    ASSERT_OK(sc.run(&op));
    ASSERT_EQ(1, op.segment_entries_size());
    const auto& entry = op.segment_entries(0).entry();
    ASSERT_GT(entry.file_size(), 0);
    (*_tablet_metadata->mutable_idg_meta()->mutable_idgs())[op.segment_entries(0).segment_id()].add_entries()->CopyFrom(
            entry);
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));

    // Where the index roots are in the .idx file.
    ASSERT_EQ(2, entry.keys_size());
    const std::string idx_path = _tablet_mgr->segment_location(_tablet_metadata->id(), entry.index_file());
    ASSIGN_OR_ABORT(auto idx_fs, FileSystemFactory::CreateSharedFromString(idx_path));
    ColumnReader::IndexRootPages roots;
    PagePointer bloom_filter_root;
    {
        ASSIGN_OR_ABORT(auto idx_file, idx_fs->new_random_access_file(idx_path));
        IndexFileReader idx_reader;
        ASSERT_OK(idx_reader.init(idx_file.get()));
        const ColumnIndexMetaPB* bitmap = idx_reader.find(c1_uid, IndexType::BITMAP);
        ASSERT_NE(nullptr, bitmap);
        ColumnReader::set_bitmap_index_root_pages(bitmap->bitmap_index(), &roots);
        const ColumnIndexMetaPB* bloom_filter = idx_reader.find(c1_uid, IndexType::BLOOM_FILTER);
        ASSERT_NE(nullptr, bloom_filter);
        bloom_filter_root =
                PagePointer(bloom_filter->bloom_filter_index().bloom_filter().ordinal_index_meta().root_page());
    }
    ASSERT_GT(roots.bitmap_dict_value.size, 0);
    ASSERT_GT(roots.bitmap_ordinal.size, 0);
    ASSERT_GT(bloom_filter_root.size, 0);

    ConfigResetGuard<bool> warm_guard(&config::lake_scan_warm_index, true);
    ConfigResetGuard<bool> open_guard(&config::lake_scan_parallel_segment_open, false);
    const bool old_scheduler = g_remote_io_scheduler_enabled.exchange(true);
    auto* sync = SyncPoint::GetInstance();
    sync->EnableProcessing();
    DeferOp cleanup([&] {
        sync->ClearAllCallBacks();
        sync->DisableProcessing();
        g_remote_io_scheduler_enabled.store(old_scheduler);
    });
    // The local file system cannot warm: the calls below succeed instead.
    sync->SetCallBack("TabletReader::warm_prepared_indexes::warm", [&](void* arg) {
        *std::get<2>(*static_cast<IndexWarmCall*>(arg)) = std::make_shared<FakeIndexWarmHandle>();
    });
    std::vector<std::pair<int64_t, size_t>> idx_ranges;
    sync->SetCallBack("TabletReader::warm_prepared_indexes::warm_idx", [&](void* arg) {
        auto* call = static_cast<IndexWarmCall*>(arg);
        idx_ranges.emplace_back(std::get<0>(*call), std::get<1>(*call));
        *std::get<2>(*call) = std::make_shared<FakeIndexWarmHandle>();
    });
    auto read = [&](ColumnPredicate* raw_pred, int64_t expected_rows) {
        idx_ranges.clear();
        std::unique_ptr<ColumnPredicate> pred(raw_pred);
        auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema);
        EXPECT_OK(reader->prepare());
        TabletReaderParams params;
        params.reader_type = READER_QUERY;
        PredicateAndNode root;
        root.add_child(PredicateColumnNode(pred.get()));
        params.pred_tree = PredicateTree::create(std::move(root));
        EXPECT_OK(reader->open(params));
        auto chunk = ChunkFactory::new_chunk(*_schema, 1024);
        int64_t rows = 0;
        while (true) {
            chunk->reset();
            auto st = reader->get_next(chunk.get());
            if (st.is_end_of_file()) break;
            EXPECT_OK(st);
            rows += chunk->num_rows();
        }
        EXPECT_EQ(expected_rows, rows);
        auto stats = reader->stats();
        reader->close();
        return stats;
    };
    auto covered = [&](const PagePointer& page) {
        for (const auto& [offset, length] : idx_ranges) {
            if (offset <= static_cast<int64_t>(page.offset) &&
                static_cast<int64_t>(page.offset + page.size) <= offset + static_cast<int64_t>(length)) {
                return true;
            }
        }
        return false;
    };
    auto covers_tail = [&]() {
        return !idx_ranges.empty() &&
               idx_ranges.front().first + static_cast<int64_t>(idx_ranges.front().second) == entry.file_size();
    };

    // c1 = 16 matches only the row with key 8.
    _tablet_mgr->metacache()->prune();
    auto eq = [] { return new_column_eq_predicate(get_type_info(TYPE_INT), 1, "16"); };
    auto stats = read(eq(), 1);
    EXPECT_TRUE(covers_tail());
    EXPECT_TRUE(covered(roots.bitmap_dict_value));
    EXPECT_TRUE(covered(roots.bitmap_ordinal));
    if (roots.bitmap_dict_ordinal.size > 0) {
        EXPECT_TRUE(covered(roots.bitmap_dict_ordinal));
    }
    EXPECT_TRUE(covered(bloom_filter_root));
    EXPECT_EQ(1, stats.lake_prepared_tablet_warm_index_segments);
    EXPECT_GE(stats.lake_prepared_tablet_warm_index_ranges, static_cast<int64_t>(idx_ranges.size()));

    // Not a predicate column: its .idx file is not touched.
    _tablet_mgr->metacache()->prune();
    read(new_column_eq_predicate(get_type_info(TYPE_INT), 0, "4"), 1);
    EXPECT_TRUE(idx_ranges.empty());

    // A predicate that can use neither index: the scan does not open the .idx file, so it is not warmed.
    _tablet_mgr->metacache()->prune();
    read(new_column_ne_predicate(get_type_info(TYPE_INT), 1, "16"), _tablet_metadata->rowsets(0).num_rows() - 1);
    EXPECT_TRUE(idx_ranges.empty());

    // Bitmap index and bloom filter filtering off: neither is warmed.
    {
        ConfigResetGuard<bool> bitmap_guard(&config::enable_index_bitmap_filter, false);
        ConfigResetGuard<bool> bloom_filter_guard(&config::enable_index_bloom_filter, false);
        _tablet_mgr->metacache()->prune();
        read(eq(), 1);
        EXPECT_TRUE(idx_ranges.empty());
    }

    // A missing .idx file (vacuumed under an old version) is not warmed, and the scan still finds the row. The local
    // file system fails the open; a remote one fails the footer read.
    ASSERT_OK(idx_fs->delete_file(idx_path));
    _tablet_mgr->metacache()->prune();
    read(eq(), 1);
    EXPECT_TRUE(idx_ranges.empty());
}

// Concurrent readers of the index roots while other threads load the indexes see the same, stable values.
TEST_F(LakeTabletReaderSpit, test_index_root_pages_stable_while_loading) {
    write_two_rowsets_with_three_segments();
    _tablet_mgr->metacache()->prune();
    auto rowsets = Rowset::get_rowsets(_tablet_mgr.get(), _tablet_metadata);
    ASSIGN_OR_ABORT(auto segments, rowsets[0]->segments(false));
    const auto& segment = segments[0];
    std::vector<ColumnReader::IndexRootPages> expected;
    for (size_t i = 0; i < segment->num_columns(); ++i) {
        expected.push_back(segment->column(i)->index_root_pages());
    }
    std::atomic<bool> stop{false};
    std::atomic<int> mismatches{0};
    std::vector<std::thread> observers;
    for (int t = 0; t < 4; ++t) {
        observers.emplace_back([&] {
            while (!stop.load()) {
                for (size_t i = 0; i < segment->num_columns(); ++i) {
                    const auto& roots = segment->column(i)->index_root_pages();
                    if (roots.ordinal.offset != expected[i].ordinal.offset ||
                        roots.zone_map.offset != expected[i].zone_map.offset ||
                        roots.ordinal_root_is_data != expected[i].ordinal_root_is_data) {
                        ++mismatches;
                    }
                    (void)segment->column(i)->has_loaded_ordinal_index();
                    (void)segment->column(i)->has_loaded_zone_map_index();
                }
            }
        });
    }
    std::vector<std::thread> loaders;
    for (int t = 0; t < 4; ++t) {
        loaders.emplace_back([&] {
            ASSIGN_OR_ABORT(auto file, segment->new_segment_read_file());
            OlapReaderStatistics stats;
            IndexReadOptions opts;
            opts.read_file = file->stream().get();
            opts.stats = &stats;
            opts.use_page_cache = false;
            for (size_t i = 0; i < segment->num_columns(); ++i) {
                auto* column = const_cast<ColumnReader*>(segment->column(i));
                EXPECT_OK(column->load_ordinal_index(opts));
                EXPECT_TRUE(column->get_raw_zone_map(opts).ok());
            }
        });
    }
    for (auto& t : loaders) t.join();
    stop.store(true);
    for (auto& t : observers) t.join();
    EXPECT_EQ(0, mismatches.load());
    for (size_t i = 0; i < segment->num_columns(); ++i) {
        EXPECT_TRUE(segment->column(i)->has_loaded_ordinal_index());
        EXPECT_TRUE(segment->column(i)->has_loaded_zone_map_index());
    }
}

// A prepared physical split warms the index pages of every segment it opened, whether or not the segments were
// opened in parallel; the handles live as long as the prepared state (the split tasks and the reader), and a
// warm that fails or is refused leaves the splits and their rows unchanged.
TEST_F(LakeTabletReaderSpit, test_prepared_split_index_warm_gates_and_lifetime) {
    constexpr int64_t kNumSegments = 3;
    write_two_rowsets_with_three_segments();

    TInternalScanRange internal_scan_range;
    internal_scan_range.__set_tablet_id(_tablet_metadata->id());
    internal_scan_range.__set_version(std::to_string(_tablet_metadata->version()));
    TScanRange scan_range;
    scan_range.__set_internal_scan_range(internal_scan_range);

    auto* sync_point = SyncPoint::GetInstance();
    sync_point->EnableProcessing();
    const bool old_scheduler = g_remote_io_scheduler_enabled.load();
    DeferOp cleanup([&] {
        sync_point->ClearAllCallBacks();
        sync_point->DisableProcessing();
        g_remote_io_scheduler_enabled.store(old_scheduler);
    });

    enum class WarmResult { kHandle, kNotSupported, kError };
    using Split = std::tuple<size_t, size_t, int64_t>;
    auto run = [&](bool warm, bool scheduler, bool parallel_open, WarmResult result, std::vector<Split>* splits) {
        ConfigResetGuard<bool> warm_guard(&config::lake_scan_warm_index, warm);
        ConfigResetGuard<bool> open_guard(&config::lake_scan_parallel_segment_open, parallel_open);
        g_remote_io_scheduler_enabled.store(scheduler);
        _tablet_mgr->metacache()->prune();
        int warm_calls = 0;
        std::vector<std::weak_ptr<io::CacheWarmHandle>> handles;
        sync_point->SetCallBack("TabletReader::warm_prepared_indexes::warm", [&](void* arg) {
            ++warm_calls;
            auto* call = static_cast<IndexWarmCall*>(arg);
            switch (result) {
            case WarmResult::kHandle: {
                std::shared_ptr<io::CacheWarmHandle> handle = std::make_shared<FakeIndexWarmHandle>();
                handles.emplace_back(handle);
                *std::get<2>(*call) = std::move(handle);
                break;
            }
            case WarmResult::kNotSupported:
                *std::get<2>(*call) = Status::NotSupported("warm_cache_async");
                break;
            case WarmResult::kError:
                *std::get<2>(*call) = Status::IOError("injected warm failure");
                break;
            }
        });
        auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema,
                                                     /*need_split=*/true, /*could_split_physically=*/true);
        auto params = generate_tablet_reader_params(&scan_range);
        params.reader_type = READER_QUERY;
        params.enable_prepared_physical_split_scan = true;
        params.range = TabletReaderParams::RangeStartOperation::GE;
        params.end_range = TabletReaderParams::RangeEndOperation::LE;
        params.start_key = {OlapTuple({"1"})};
        params.end_key = {OlapTuple({"100"})};
        ASSERT_OK(reader->prepare());
        ASSERT_OK(reader->open(params));
        std::vector<pipeline::ScanSplitContextPtr> split_tasks;
        reader->get_split_tasks(&split_tasks);
        for (const auto& task : split_tasks) {
            auto* ctx = down_cast<pipeline::LakeSplitContext*>(task.get());
            int64_t rows = 0;
            for (const auto& [rowset_id, segment_ranges] : ctx->rowid_range->rowid_range_per_segment_per_rowset) {
                for (const auto& [segment_id, split] : segment_ranges) {
                    rows += split.row_id_range->span_size();
                }
            }
            splits->emplace_back(ctx->rowset_index, ctx->segment_index, rows);
        }
        const bool enabled = warm && scheduler;
        const auto& stats = reader->stats();
        if (!enabled) {
            EXPECT_EQ(0, warm_calls);
        } else if (result == WarmResult::kHandle) {
            EXPECT_GE(warm_calls, kNumSegments);
        } else {
            // A stream that cannot warm stops after its first range: one call per segment.
            EXPECT_EQ(kNumSegments, warm_calls);
        }
        EXPECT_EQ(enabled && result == WarmResult::kHandle ? kNumSegments : 0,
                  stats.lake_prepared_tablet_warm_index_segments);
        EXPECT_EQ(static_cast<int64_t>(handles.size()), stats.lake_prepared_tablet_warm_index_ranges);
        EXPECT_EQ(static_cast<int64_t>(2 * handles.size()), stats.lake_prepared_tablet_warm_index_blocks);
        OlapReaderStatistics merged;
        merged.merge_from(stats);
        EXPECT_EQ(stats.lake_prepared_tablet_warm_index_ranges, merged.lake_prepared_tablet_warm_index_ranges);
        EXPECT_EQ(stats.lake_prepared_tablet_warm_index_blocks, merged.lake_prepared_tablet_warm_index_blocks);
        // The split tasks share the prepared state: closing the reader alone keeps the fills.
        reader->close();
        for (const auto& handle : handles) EXPECT_FALSE(handle.expired());
        split_tasks.clear();
        reader.reset();
        for (const auto& handle : handles) EXPECT_TRUE(handle.expired());
        sync_point->ClearAllCallBacks();
    };

    std::vector<Split> expected;
    run(false, true, true, WarmResult::kHandle, &expected);
    ASSERT_FALSE(expected.empty());
    for (bool parallel_open : {true, false}) {
        for (auto result : {WarmResult::kHandle, WarmResult::kNotSupported, WarmResult::kError}) {
            std::vector<Split> splits;
            run(true, true, parallel_open, result, &splits);
            EXPECT_EQ(expected, splits);
        }
    }
    std::vector<Split> scheduler_off;
    run(true, false, true, WarmResult::kHandle, &scheduler_off);
    EXPECT_EQ(expected, scheduler_off);
}

// A CLASSIC physical split warms the segments the splitter plans on, with or without parallel segment open; the
// splits and their child readers share those segments and the warm handles, which outlive the planner and are
// released with the last split. The rows are those of the scan without warming.
TEST_F(LakeTabletReaderSpit, test_classic_split_index_warm_shared_lifetime) {
    write_two_rowsets_with_three_segments();
    TInternalScanRange internal;
    internal.__set_tablet_id(_tablet_metadata->id());
    internal.__set_version(std::to_string(_tablet_metadata->version()));
    TScanRange scan;
    scan.__set_internal_scan_range(internal);
    auto* sync_point = SyncPoint::GetInstance();
    sync_point->EnableProcessing();
    const bool old_scheduler = g_remote_io_scheduler_enabled.load();
    DeferOp cleanup([&] {
        sync_point->ClearAllCallBacks();
        sync_point->DisableProcessing();
        g_remote_io_scheduler_enabled.store(old_scheduler);
    });
    using Rows = std::multiset<std::pair<int32_t, int32_t>>;
    auto run = [&](bool scheduler, bool parallel_open, bool warm, Rows* rows) {
        ConfigResetGuard<bool> warm_guard(&config::lake_scan_warm_index, warm);
        ConfigResetGuard<bool> open_guard(&config::lake_scan_parallel_segment_open, parallel_open);
        g_remote_io_scheduler_enabled.store(scheduler);
        _tablet_mgr->metacache()->prune();
        std::vector<std::weak_ptr<io::CacheWarmHandle>> handles;
        sync_point->SetCallBack("TabletReader::warm_prepared_indexes::warm", [&](void* arg) {
            std::shared_ptr<io::CacheWarmHandle> handle = std::make_shared<FakeIndexWarmHandle>();
            handles.emplace_back(handle);
            *std::get<2>(*static_cast<IndexWarmCall*>(arg)) = std::move(handle);
        });
        auto params = generate_tablet_reader_params(&scan);
        params.reader_type = READER_QUERY;
        params.range = TabletReaderParams::RangeStartOperation::GE;
        params.end_range = TabletReaderParams::RangeEndOperation::LE;
        params.start_key = {OlapTuple({"1"})};
        params.end_key = {OlapTuple({"100"})};
        auto planner = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema,
                                                      /*need_split=*/true, /*could_split_physically=*/true);
        ASSERT_OK(planner->prepare());
        ASSERT_OK(planner->open(params));
        std::vector<pipeline::ScanSplitContextPtr> tasks;
        planner->get_split_tasks(&tasks);
        ASSERT_FALSE(tasks.empty());
        const bool enabled = scheduler && warm;
        EXPECT_EQ(enabled ? 3 : 0, planner->stats().lake_prepared_tablet_warm_index_segments);
        EXPECT_EQ(static_cast<int64_t>(handles.size()), planner->stats().lake_prepared_tablet_warm_index_ranges);
        EXPECT_EQ(enabled, !handles.empty());
        planner->close();
        planner.reset();
        for (const auto& handle : handles) EXPECT_FALSE(handle.expired()); // the splits hold the state
        for (const auto& task : tasks) {
            const auto* ctx = down_cast<const pipeline::LakeSplitContext*>(task.get());
            EXPECT_EQ(scheduler && (parallel_open || warm), ctx->classic_tablet_read_state != nullptr);
            if (enabled) {
                ASSERT_NE(nullptr, ctx->classic_tablet_read_state);
                EXPECT_EQ(handles.size(), ctx->classic_tablet_read_state->index_warm_handles.size());
            }
            auto child_params = params;
            child_params.rowid_range_option = ctx->rowid_range;
            child_params.classic_tablet_read_state = ctx->classic_tablet_read_state;
            auto child = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema);
            ASSERT_OK(child->prepare());
            ASSERT_OK(child->open(child_params));
            // A child reader of a split reads the shared segments and does not warm again.
            EXPECT_EQ(0, child->stats().lake_prepared_tablet_warm_index_segments);
            auto chunk = ChunkFactory::new_chunk(*_schema, 1024);
            while (true) {
                chunk->reset();
                auto status = child->get_next(chunk.get());
                if (status.is_end_of_file()) break;
                ASSERT_OK(status);
                for (size_t i = 0; i < chunk->num_rows(); ++i) {
                    rows->emplace(chunk->get(i)[0].get_int32(), chunk->get(i)[1].get_int32());
                }
            }
            child->close();
        }
        // Any split still alive keeps the shared state, and with it the handles.
        tasks.resize(1);
        for (const auto& handle : handles) EXPECT_FALSE(handle.expired());
        tasks.clear();
        for (const auto& handle : handles) EXPECT_TRUE(handle.expired());
        RuntimeEnv::GetInstance()->load_segment_thread_pool()->wait();
        sync_point->ClearAllCallBacks();
    };
    Rows expected;
    run(false, true, true, &expected);
    ASSERT_FALSE(expected.empty());
    for (const auto& [parallel_open, warm] :
         {std::pair{false, true}, std::pair{true, true}, std::pair{true, false}, std::pair{false, false}}) {
        Rows rows;
        run(true, parallel_open, warm, &rows);
        EXPECT_EQ(expected, rows);
    }
}

// A scan that fails or is cancelled after it warmed gives up the warm handles with the last owner of their state: a
// non-split reader when it is closed or destroyed, a CLASSIC split planner at once when no split was handed out. A
// dropped handle is a released warm interest, whose queued fills no reader waits for are withdrawn.
TEST_F(LakeTabletReaderSpit, test_index_warm_handles_released_on_cancel_and_error) {
    write_two_rowsets_with_three_segments();
    TInternalScanRange internal;
    internal.__set_tablet_id(_tablet_metadata->id());
    internal.__set_version(std::to_string(_tablet_metadata->version()));
    TScanRange scan;
    scan.__set_internal_scan_range(internal);
    ConfigResetGuard<bool> warm_guard(&config::lake_scan_warm_index, true);
    ConfigResetGuard<bool> open_guard(&config::lake_scan_parallel_segment_open, false);
    auto* sync_point = SyncPoint::GetInstance();
    sync_point->EnableProcessing();
    const bool old_scheduler = g_remote_io_scheduler_enabled.exchange(true);
    DeferOp cleanup([&] {
        sync_point->ClearAllCallBacks();
        sync_point->DisableProcessing();
        g_remote_io_scheduler_enabled.store(old_scheduler);
    });
    std::vector<std::weak_ptr<io::CacheWarmHandle>> handles;
    RuntimeState state;
    bool cancel_on_warm = false;
    auto reset = [&] {
        sync_point->ClearAllCallBacks();
        handles.clear();
        state.set_is_cancelled(false);
        _tablet_mgr->metacache()->prune();
        sync_point->SetCallBack("TabletReader::warm_prepared_indexes::warm", [&](void* arg) {
            std::shared_ptr<io::CacheWarmHandle> handle = std::make_shared<FakeIndexWarmHandle>();
            handles.emplace_back(handle);
            *std::get<2>(*static_cast<IndexWarmCall*>(arg)) = std::move(handle);
            if (cancel_on_warm) state.set_is_cancelled(true);
        });
    };
    auto all_expired = [&] {
        return std::all_of(handles.begin(), handles.end(), [](const auto& h) { return h.expired(); });
    };
    auto none_expired = [&] {
        return std::none_of(handles.begin(), handles.end(), [](const auto& h) { return h.expired(); });
    };

    // Non-split, an iterator build fails after the warming: the reader keeps the handles until it is destroyed,
    // even without close().
    {
        reset();
        ConfigResetGuard<bool> parallel_guard(&config::enable_load_segment_parallel, true);
        sync_point->SetCallBack("TabletReader::get_segment_iterators::parallel_read", [](void* arg) {
            *static_cast<Status*>(arg) = Status::IOError("injected rowset read failure");
        });
        auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema);
        ASSERT_OK(reader->prepare());
        TabletReaderParams params;
        params.reader_type = READER_QUERY;
        auto st = reader->open(params);
        ASSERT_TRUE(st.is_io_error()) << st;
        ASSERT_FALSE(handles.empty());
        EXPECT_TRUE(none_expired());
        reader.reset();
        EXPECT_TRUE(all_expired());
    }

    // Non-split, cancelled during the warming: open() stops before building the iterators; close() releases.
    {
        cancel_on_warm = true;
        reset();
        auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema);
        ASSERT_OK(reader->prepare());
        TabletReaderParams params;
        params.reader_type = READER_QUERY;
        params.runtime_state = &state;
        auto st = reader->open(params);
        ASSERT_TRUE(st.is_cancelled()) << st;
        // The warming stops at the cancel: no range after the first is submitted.
        ASSERT_EQ(1, handles.size());
        EXPECT_TRUE(none_expired());
        reader->close();
        EXPECT_TRUE(all_expired());
    }

    // CLASSIC split, cancelled during the warming: the splitter stops before handing out any split, so nothing
    // else holds the state and the handles are gone when open() returns, while the planner is still alive.
    {
        cancel_on_warm = true;
        reset();
        auto planner = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema,
                                                      /*need_split=*/true, /*could_split_physically=*/true);
        ASSERT_OK(planner->prepare());
        auto params = generate_tablet_reader_params(&scan);
        params.reader_type = READER_QUERY;
        params.runtime_state = &state;
        auto st = planner->open(params);
        ASSERT_TRUE(st.is_cancelled()) << st;
        std::vector<pipeline::ScanSplitContextPtr> tasks;
        planner->get_split_tasks(&tasks);
        EXPECT_TRUE(tasks.empty());
        ASSERT_EQ(1, handles.size());
        EXPECT_TRUE(all_expired());
        planner->close();
    }
    cancel_on_warm = false;
}

// Cold, hot and mixed metadata caches return the same rows. Only a tablet whose segments were all open in the cache
// before the scan builds its rowset iterators inline; a mixed cache and an explicit enable_load_segment_parallel keep
// the rowset tasks.
TEST_F(LakeTabletReaderSpit, test_cached_prepare_skips_tasks_and_preserves_rows_and_stats) {
    constexpr int64_t rows_per_segment = 22;
    ASSERT_NO_FATAL_FAILURE(write_two_rowsets_with_three_segments());
    ConfigResetGuard<bool> parallel_guard(&config::enable_load_segment_parallel, false);
    ConfigResetGuard<bool> open_guard(&config::lake_scan_parallel_segment_open, true);
    ConfigResetGuard<bool> warm_guard(&config::lake_scan_warm_index, true);
    const bool old_scheduler = g_remote_io_scheduler_enabled.exchange(true);
    auto* sync = SyncPoint::GetInstance();
    sync->EnableProcessing();
    DeferOp cleanup([&] {
        sync->ClearAllCallBacks();
        sync->DisableProcessing();
        g_remote_io_scheduler_enabled.store(old_scheduler);
    });
    std::atomic<int> segment_tasks{0};
    std::atomic<int> rowset_tasks{0};
    sync->SetCallBack("TabletReader::open_segment_task", [&](void*) { ++segment_tasks; });
    sync->SetCallBack("TabletReader::get_segment_iterators::submit", [&](void*) { ++rowset_tasks; });
    auto run = [&](int cached_segments, int inline_rowsets, int open_tasks, int read_tasks) {
        segment_tasks = 0;
        rowset_tasks = 0;
        TabletReaderParams params;
        params.range = TabletReaderParams::RangeStartOperation::GE;
        params.end_range = TabletReaderParams::RangeEndOperation::LE;
        params.start_key = {OlapTuple({"1"})};
        params.end_key = {OlapTuple({"100"})};
        auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema);
        ASSERT_OK(reader->prepare());
        ASSERT_OK(reader->open(params));
        EXPECT_EQ(open_tasks, segment_tasks.load());
        EXPECT_EQ(read_tasks, rowset_tasks.load());
        EXPECT_EQ(cached_segments, reader->stats().lake_prepared_tablet_cached_segments);
        EXPECT_EQ(inline_rowsets, reader->stats().lake_prepared_tablet_inline_rowsets);
        EXPECT_EQ(3, reader->stats().segments_read_count);
        auto chunk = ChunkFactory::new_chunk(*_schema, 1024);
        int64_t rows = 0;
        while (true) {
            chunk->reset();
            auto st = reader->get_next(chunk.get());
            if (st.is_end_of_file()) break;
            ASSERT_OK(st);
            rows += chunk->num_rows();
        }
        EXPECT_EQ(3 * rows_per_segment, rows);
        EXPECT_EQ(rows, reader->stats().raw_rows_read);
        OlapReaderStatistics merged;
        merged.merge_from(reader->stats());
        EXPECT_EQ(cached_segments, merged.lake_prepared_tablet_cached_segments);
        EXPECT_EQ(inline_rowsets, merged.lake_prepared_tablet_inline_rowsets);
        EXPECT_EQ(reader->stats().lake_prepared_tablet_warm_index_skipped,
                  merged.lake_prepared_tablet_warm_index_skipped);
        reader->close();
    };
    _tablet_mgr->metacache()->prune();
    run(0, 0, 3, 2);
    run(3, 2, 0, 0);
    auto rowsets = Rowset::get_rowsets(_tablet_mgr.get(), _tablet_metadata);
    auto cached = rowsets[0]->lookup_opened_segment_at(0, {});
    ASSERT_NE(nullptr, cached);
    _tablet_mgr->metacache()->erase(MetacacheKey::segment(cached->file_info()));
    run(2, 0, 1, 2); // mixed cache keeps the original rowset ordering/policy
    // An explicit general parallel-load setting retains its original policy even on cache hits.
    config::enable_load_segment_parallel = true;
    run(3, 0, 0, 2);
}

// A CLASSIC split reads the segments its shared state opened. When every one of them was open in the metadata cache
// before the state opened them, the split builds its rowset iterators inline; a cold or mixed cache and an explicit
// enable_load_segment_parallel keep the rowset tasks. Every path reads the same rows.
TEST_F(LakeTabletReaderSpit, test_classic_split_builds_cached_rowsets_inline) {
    ASSERT_NO_FATAL_FAILURE(write_two_rowsets_with_three_segments());
    TInternalScanRange internal;
    internal.__set_tablet_id(_tablet_metadata->id());
    internal.__set_version(std::to_string(_tablet_metadata->version()));
    TScanRange scan;
    scan.__set_internal_scan_range(internal);
    ConfigResetGuard<bool> parallel_guard(&config::enable_load_segment_parallel, false);
    ParallelSegmentOpenScope scope(true, true);
    auto* sync = SyncPoint::GetInstance();
    sync->EnableProcessing();
    DeferOp cleanup([&] {
        sync->ClearAllCallBacks();
        sync->DisableProcessing();
    });
    std::atomic<int> rowset_tasks{0};
    sync->SetCallBack("TabletReader::get_segment_iterators::submit", [&](void*) { ++rowset_tasks; });
    using Rows = std::multiset<std::pair<int32_t, int32_t>>;
    // Plans the CLASSIC splits and reads them all. With |expect_inline| every rowset a split reads is built inline,
    // otherwise none is.
    auto run = [&](const std::vector<bool>& expected_cached, bool expect_inline, Rows* rows) {
        rowset_tasks = 0;
        auto params = generate_tablet_reader_params(&scan);
        params.range = TabletReaderParams::RangeStartOperation::GE;
        params.end_range = TabletReaderParams::RangeEndOperation::LE;
        params.start_key = {OlapTuple({"1"})};
        params.end_key = {OlapTuple({"100"})};
        params.lake_io_opts.fill_metadata_cache = true;
        auto planner = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema,
                                                      /*need_split=*/true, /*could_split_physically=*/true);
        CHECK_OK(planner->prepare());
        CHECK_OK(planner->open(params));
        std::vector<pipeline::ScanSplitContextPtr> tasks;
        planner->get_split_tasks(&tasks);
        EXPECT_FALSE(tasks.empty());
        planner->close();
        int64_t inline_rowsets = 0;
        int64_t rowsets_read = 0;
        for (const auto& task : tasks) {
            const auto* ctx = down_cast<const pipeline::LakeSplitContext*>(task.get());
            EXPECT_NE(nullptr, ctx->classic_tablet_read_state);
            if (ctx->classic_tablet_read_state == nullptr) {
                continue;
            }
            EXPECT_EQ(expected_cached, ctx->classic_tablet_read_state->cached_rowsets);
            auto child_params = params;
            child_params.rowid_range_option = ctx->rowid_range;
            child_params.classic_tablet_read_state = ctx->classic_tablet_read_state;
            auto child = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema);
            CHECK_OK(child->prepare());
            CHECK_OK(child->open(child_params));
            auto chunk = ChunkFactory::new_chunk(*_schema, 1024);
            while (true) {
                chunk->reset();
                auto st = child->get_next(chunk.get());
                if (st.is_end_of_file()) break;
                CHECK_OK(st);
                for (size_t i = 0; i < chunk->num_rows(); ++i) {
                    rows->emplace(chunk->get(i)[0].get_int32(), chunk->get(i)[1].get_int32());
                }
            }
            inline_rowsets += child->stats().lake_prepared_tablet_inline_rowsets;
            rowsets_read += child->stats().rowsets_read_count;
            child->close();
        }
        EXPECT_GT(rowsets_read, 0);
        // A rowset a split reads is built either inline or as a task.
        EXPECT_EQ(rowsets_read, inline_rowsets + rowset_tasks.load());
        EXPECT_EQ(expect_inline ? rowsets_read : 0, inline_rowsets);
        RuntimeEnv::GetInstance()->load_segment_thread_pool()->wait();
    };
    Rows cold, hot, mixed, general;
    _tablet_mgr->metacache()->prune();
    run({false, false}, false, &cold); // Nothing cached: tasks.
    run({true, true}, true, &hot);     // Cached by the read above: inline.
    auto rowsets = Rowset::get_rowsets(_tablet_mgr.get(), _tablet_metadata);
    auto cached = rowsets[0]->lookup_opened_segment_at(0, {});
    ASSERT_NE(nullptr, cached);
    _tablet_mgr->metacache()->erase(MetacacheKey::segment(cached->file_info()));
    run({false, true}, false, &mixed); // One rowset not all cached: tasks for every rowset.
    // An explicit general parallel load keeps its tasks even on cache hits.
    config::enable_load_segment_parallel = true;
    run({true, true}, false, &general);
    ASSERT_FALSE(cold.empty());
    EXPECT_EQ(cold, hot);
    EXPECT_EQ(cold, mixed);
    EXPECT_EQ(cold, general);
}

// Sets the sort key (c0) bounds of a segment, as the writer records them for the segment metadata filter.
static void set_sort_key_bounds(SegmentMetadataPB* meta, const std::string& min, const std::string& max) {
    TypeDescriptor td(TYPE_INT);
    auto* min_var = meta->mutable_deprecated_sort_key_min()->add_values();
    *min_var->mutable_type() = td.to_protobuf();
    min_var->set_value(min);
    auto* max_var = meta->mutable_deprecated_sort_key_max()->add_values();
    *max_var->mutable_type() = td.to_protobuf();
    max_var->set_value(max);
}

// A segment the segment metadata filter excludes is neither opened nor warmed by a non-split scan that opens its
// segments in parallel, as Rowset::read does not read it; a segment the filter cannot judge is opened and warmed as
// before. The rows are those of the same scan without index warming, where Rowset::read alone applies the filter.
TEST_F(LakeTabletReaderSpit, test_index_warm_skips_segments_excluded_by_metadata) {
    write_two_rowsets_with_three_segments();
    // Sort key bounds: rowset 1 segment 0 [1, 41], rowset 1 segment 1 [100, 200], rowset 2 segment 0 none.
    set_sort_key_bounds(_tablet_metadata->mutable_rowsets(0)->mutable_segment_metas(0), "1", "41");
    set_sort_key_bounds(_tablet_metadata->mutable_rowsets(0)->mutable_segment_metas(1), "100", "200");
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));

    auto* sync_point = SyncPoint::GetInstance();
    sync_point->EnableProcessing();
    const bool old_scheduler = g_remote_io_scheduler_enabled.exchange(true);
    DeferOp cleanup([&] {
        sync_point->ClearAllCallBacks();
        sync_point->DisableProcessing();
        g_remote_io_scheduler_enabled.store(old_scheduler);
    });
    ConfigResetGuard<bool> open_guard(&config::lake_scan_parallel_segment_open, true);
    sync_point->SetCallBack("TabletReader::warm_prepared_indexes::warm", [](void* arg) {
        *std::get<2>(*static_cast<IndexWarmCall*>(arg)) =
                std::shared_ptr<io::CacheWarmHandle>(std::make_shared<FakeIndexWarmHandle>());
    });
    std::atomic<int> open_tasks{0};
    sync_point->SetCallBack("TabletReader::open_segment_task", [&](void*) { ++open_tasks; });
    std::map<std::pair<ColumnId, bool>, std::multiset<std::pair<int32_t, int32_t>>> baseline;

    // Returns {opened segments, warmed segments, pruned segments, segments the read skipped by metadata}.
    auto run = [&](bool warm, bool metadata_filter, ColumnId pred_cid) {
        open_tasks = 0;
        ConfigResetGuard<bool> warm_guard(&config::lake_scan_warm_index, warm);
        ConfigResetGuard<bool> filter_guard(&config::enable_lake_segment_metadata_filter, metadata_filter);
        _tablet_mgr->metacache()->prune();
        std::unique_ptr<ColumnPredicate> pred(new_column_eq_predicate(get_type_info(TYPE_INT), pred_cid, "5"));
        TabletReaderParams params;
        params.reader_type = READER_QUERY;
        PredicateAndNode root;
        root.add_child(PredicateColumnNode(pred.get()));
        params.pred_tree = PredicateTree::create(std::move(root));
        auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema,
                                                     /*need_split=*/false, /*could_split_physically=*/false);
        CHECK_OK(reader->prepare());
        CHECK_OK(reader->open(params));
        auto chunk = ChunkFactory::new_chunk(*_schema, 1024);
        std::multiset<std::pair<int32_t, int32_t>> rows;
        while (true) {
            chunk->reset();
            auto st = reader->get_next(chunk.get());
            if (st.is_end_of_file()) break;
            CHECK_OK(st);
            for (size_t i = 0; i < chunk->num_rows(); ++i) {
                rows.emplace(chunk->get(i)[0].get_int32(), chunk->get(i)[1].get_int32());
            }
        }
        const auto key = std::make_pair(pred_cid, metadata_filter);
        if (!warm) {
            baseline[key] = rows;
        } else {
            EXPECT_TRUE(baseline.contains(key));
            EXPECT_EQ(baseline[key], rows);
        }
        OlapReaderStatistics merged;
        merged.merge_from(reader->stats());
        EXPECT_EQ(reader->stats().lake_prepared_tablet_warm_index_pruned_segments,
                  merged.lake_prepared_tablet_warm_index_pruned_segments);
        auto result =
                std::make_tuple(int64_t{open_tasks.load()}, reader->stats().lake_prepared_tablet_warm_index_segments,
                                reader->stats().lake_prepared_tablet_warm_index_pruned_segments,
                                reader->stats().segments_metadata_filtered);
        reader->close();
        return result;
    };
    using R = std::tuple<int64_t, int64_t, int64_t, int64_t>;
    // Without warming nothing is opened up front; the read skips the excluded segment by itself.
    EXPECT_EQ(R(0, 0, 0, 1), run(false, true, 0));
    EXPECT_EQ(R(0, 0, 0, 0), run(false, true, 1));
    EXPECT_EQ(R(0, 0, 0, 0), run(false, false, 0));
    // c0 = 5 excludes [100, 200] only: it is not opened; the segment without bounds cannot be judged and is kept.
    EXPECT_EQ(R(2, 2, 1, 1), run(true, true, 0));
    // A predicate on a column other than the leading sort key cannot exclude a segment.
    EXPECT_EQ(R(3, 3, 0, 0), run(true, true, 1));
    // With the segment metadata filter off, neither the read nor the open skips a segment.
    EXPECT_EQ(R(3, 3, 0, 0), run(true, false, 0));
    // Without parallel open the segments are opened one after another, and the excluded one is not opened either.
    config::lake_scan_parallel_segment_open = false;
    EXPECT_EQ(R(2, 2, 1, 1), run(true, true, 0));
    // enable_load_segment_parallel opens them on the pool. A submit the pool refuses opens its segment at once, ahead
    // of the earlier ones still queued, and every segment still keeps its metadata slot: the rows do not change.
    ConfigResetGuard<bool> load_parallel_guard(&config::enable_load_segment_parallel, true);
    int submits = 0;
    sync_point->SetCallBack("TabletReader::open_segments_in_parallel::submit", [&](void* arg) {
        if (++submits == 2) {
            *static_cast<Status*>(arg) = Status::ServiceUnavailable("injected submit refusal");
        }
    });
    EXPECT_EQ(R(2, 2, 1, 1), run(true, true, 0));
    EXPECT_EQ(2, submits);
}

// A segment whose segment-level zone maps exclude it is not warmed: its iterator is never built, so the scan reads
// none of its index pages. Here the segments have no sort key bounds, so the segment metadata filter keeps them all,
// and the zone maps alone decide, for a key and for a value column alike. The rows are those of the scan without
// warming.
TEST_F(LakeTabletReaderSpit, test_index_warm_skips_segments_excluded_by_zone_map) {
    // One rowset of three segments holding keys [1, 22], [101, 122] and [201, 222], c1 = 2 * c0.
    {
        VersionedTablet tablet(_tablet_mgr.get(), _tablet_metadata);
        ASSIGN_OR_ABORT(auto writer, tablet.new_writer(kHorizontal, next_id()));
        ASSERT_OK(writer->open());
        for (int base : {0, 100, 200}) {
            auto c0 = Int32Column::create();
            auto c1 = Int32Column::create();
            for (int i = 1; i <= 22; ++i) {
                c0->append(base + i);
                c1->append(2 * (base + i));
            }
            Chunk chunk({std::move(c0), std::move(c1)}, _schema);
            ASSERT_OK(writer->write(chunk));
            ASSERT_OK(writer->finish());
        }
        ASSERT_EQ(3u, writer->segments().size());
        auto* rowset = _tablet_metadata->add_rowsets();
        rowset->set_overlapped(false);
        rowset->set_id(1);
        rowset->set_num_rows(66);
        for (const auto& file : writer->segments()) {
            auto* segment_meta = rowset->add_segment_metas();
            segment_meta->set_filename(file.path);
            segment_meta->set_size(file.size.value());
        }
        writer->close();
        _tablet_metadata->set_version(2);
        ASSERT_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    }

    auto* sync_point = SyncPoint::GetInstance();
    sync_point->EnableProcessing();
    const bool old_scheduler = g_remote_io_scheduler_enabled.exchange(true);
    DeferOp cleanup([&] {
        sync_point->ClearAllCallBacks();
        sync_point->DisableProcessing();
        g_remote_io_scheduler_enabled.store(old_scheduler);
    });
    sync_point->SetCallBack("TabletReader::warm_prepared_indexes::warm", [](void* arg) {
        *std::get<2>(*static_cast<IndexWarmCall*>(arg)) =
                std::shared_ptr<io::CacheWarmHandle>(std::make_shared<FakeIndexWarmHandle>());
    });

    using Rows = std::multiset<std::pair<int32_t, int32_t>>;
    // Returns {warmed segments, segments not warmed by their zone maps, rows}.
    auto run = [&](bool warm, ColumnId cid, const std::string& value) {
        ConfigResetGuard<bool> warm_guard(&config::lake_scan_warm_index, warm);
        _tablet_mgr->metacache()->prune();
        std::unique_ptr<ColumnPredicate> pred(new_column_eq_predicate(get_type_info(TYPE_INT), cid, value));
        TabletReaderParams params;
        params.reader_type = READER_QUERY;
        PredicateAndNode root;
        root.add_child(PredicateColumnNode(pred.get()));
        params.pred_tree = PredicateTree::create(std::move(root));
        auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema,
                                                     /*need_split=*/false, /*could_split_physically=*/false);
        CHECK_OK(reader->prepare());
        CHECK_OK(reader->open(params));
        auto chunk = ChunkFactory::new_chunk(*_schema, 1024);
        Rows rows;
        while (true) {
            chunk->reset();
            auto st = reader->get_next(chunk.get());
            if (st.is_end_of_file()) break;
            CHECK_OK(st);
            for (size_t i = 0; i < chunk->num_rows(); ++i) {
                rows.emplace(chunk->get(i)[0].get_int32(), chunk->get(i)[1].get_int32());
            }
        }
        OlapReaderStatistics merged;
        merged.merge_from(reader->stats());
        EXPECT_EQ(reader->stats().lake_prepared_tablet_warm_index_zone_map_pruned_segments,
                  merged.lake_prepared_tablet_warm_index_zone_map_pruned_segments);
        EXPECT_EQ(0, reader->stats().lake_prepared_tablet_warm_index_pruned_segments);
        auto result = std::make_tuple(reader->stats().lake_prepared_tablet_warm_index_segments,
                                      reader->stats().lake_prepared_tablet_warm_index_zone_map_pruned_segments, rows);
        reader->close();
        return result;
    };
    using R = std::tuple<int64_t, int64_t, Rows>;
    for (bool zone_map_filter : {true, false}) {
        SCOPED_TRACE(zone_map_filter);
        ConfigResetGuard<bool> filter_guard(&config::enable_index_segment_level_zonemap_filter, zone_map_filter);
        // A key column (c0 = 105) and a value column (c1 = 410): one segment each may hold the value.
        const int64_t warmed = zone_map_filter ? 1 : 3;
        const int64_t pruned = zone_map_filter ? 2 : 0;
        EXPECT_EQ(R(0, 0, Rows{{105, 210}}), run(false, 0, "105"));
        EXPECT_EQ(R(warmed, pruned, Rows{{105, 210}}), run(true, 0, "105"));
        EXPECT_EQ(R(0, 0, Rows{{205, 410}}), run(false, 1, "410"));
        EXPECT_EQ(R(warmed, pruned, Rows{{205, 410}}), run(true, 1, "410"));
        // A value no segment holds: nothing is warmed and nothing is read.
        EXPECT_EQ(R(zone_map_filter ? 0 : 3, zone_map_filter ? 3 : 0, Rows{}), run(true, 0, "50"));
    }

    // The prepared physical split gives no split to a segment its zone map excludes, so it does not load the short
    // key index warming skipped. Returns {segments with a split, rows the zone maps filtered}.
    TInternalScanRange internal_scan_range;
    internal_scan_range.__set_tablet_id(_tablet_metadata->id());
    internal_scan_range.__set_version(std::to_string(_tablet_metadata->version()));
    TScanRange scan_range;
    scan_range.__set_internal_scan_range(internal_scan_range);
    auto split = [&](ColumnId cid, const std::string& value) {
        ConfigResetGuard<bool> warm_guard(&config::lake_scan_warm_index, true);
        _tablet_mgr->metacache()->prune();
        std::unique_ptr<ColumnPredicate> pred(new_column_eq_predicate(get_type_info(TYPE_INT), cid, value));
        auto params = generate_tablet_reader_params(&scan_range);
        params.reader_type = READER_QUERY;
        params.enable_prepared_physical_split_scan = true;
        PredicateAndNode root;
        root.add_child(PredicateColumnNode(pred.get()));
        params.pred_tree = PredicateTree::create(std::move(root));
        auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema,
                                                     /*need_split=*/true, /*could_split_physically=*/true);
        CHECK_OK(reader->prepare());
        CHECK_OK(reader->open(params));
        std::vector<pipeline::ScanSplitContextPtr> split_tasks;
        reader->get_split_tasks(&split_tasks);
        std::set<size_t> segments;
        for (const auto& task : split_tasks) {
            segments.insert(down_cast<pipeline::LakeSplitContext*>(task.get())->segment_index);
        }
        auto result = std::make_pair(segments, reader->stats().segment_stats_filtered);
        reader->close();
        return result;
    };
    using S = std::pair<std::set<size_t>, int64_t>;
    {
        ConfigResetGuard<bool> filter_guard(&config::enable_index_segment_level_zonemap_filter, true);
        EXPECT_EQ(S({1}, 44), split(0, "105"));
        EXPECT_EQ(S({2}, 44), split(1, "410"));
    }
    {
        ConfigResetGuard<bool> filter_guard(&config::enable_index_segment_level_zonemap_filter, false);
        EXPECT_EQ(S({0, 1, 2}, 0), split(0, "105"));
    }
}

// A segment the segment metadata filter excludes leaves a nullptr slot that the cached-rowset inline path ignores:
// once the other segments are cached, both rowsets still build their iterators inline, with the same rows. The
// excluded segment is not counted as a cached segment.
TEST_F(LakeTabletReaderSpit, test_cached_inline_ignores_segments_excluded_by_metadata) {
    write_two_rowsets_with_three_segments();
    // Rowset 1 segment 1 claims [100, 200] and is excluded by c0 = 5; the other two segments cannot be excluded.
    set_sort_key_bounds(_tablet_metadata->mutable_rowsets(0)->mutable_segment_metas(0), "1", "41");
    set_sort_key_bounds(_tablet_metadata->mutable_rowsets(0)->mutable_segment_metas(1), "100", "200");
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    ConfigResetGuard<bool> parallel_guard(&config::enable_load_segment_parallel, false);
    ConfigResetGuard<bool> open_guard(&config::lake_scan_parallel_segment_open, true);
    ConfigResetGuard<bool> warm_guard(&config::lake_scan_warm_index, true);
    ConfigResetGuard<bool> filter_guard(&config::enable_lake_segment_metadata_filter, true);
    const bool old_scheduler = g_remote_io_scheduler_enabled.exchange(true);
    auto* sync = SyncPoint::GetInstance();
    sync->EnableProcessing();
    DeferOp cleanup([&] {
        sync->ClearAllCallBacks();
        sync->DisableProcessing();
        g_remote_io_scheduler_enabled.store(old_scheduler);
    });
    std::atomic<int> segment_tasks{0};
    std::atomic<int> rowset_tasks{0};
    sync->SetCallBack("TabletReader::open_segment_task", [&](void*) { ++segment_tasks; });
    sync->SetCallBack("TabletReader::get_segment_iterators::submit", [&](void*) { ++rowset_tasks; });
    auto run = [&](int cached_segments, int inline_rowsets, int open_tasks, int read_tasks) {
        segment_tasks = 0;
        rowset_tasks = 0;
        std::unique_ptr<ColumnPredicate> pred(new_column_eq_predicate(get_type_info(TYPE_INT), 0, "5"));
        TabletReaderParams params;
        params.reader_type = READER_QUERY;
        PredicateAndNode root;
        root.add_child(PredicateColumnNode(pred.get()));
        params.pred_tree = PredicateTree::create(std::move(root));
        auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema,
                                                     /*need_split=*/false, /*could_split_physically=*/false);
        ASSERT_OK(reader->prepare());
        ASSERT_OK(reader->open(params));
        EXPECT_EQ(open_tasks, segment_tasks.load());
        EXPECT_EQ(read_tasks, rowset_tasks.load());
        EXPECT_EQ(cached_segments, reader->stats().lake_prepared_tablet_cached_segments);
        EXPECT_EQ(inline_rowsets, reader->stats().lake_prepared_tablet_inline_rowsets);
        // Counted once, by the open; the warming sees an empty slot.
        EXPECT_EQ(1, reader->stats().lake_prepared_tablet_warm_index_pruned_segments);
        EXPECT_EQ(1, reader->stats().segments_metadata_filtered);
        EXPECT_EQ(2, reader->stats().segments_read_count);
        auto chunk = ChunkFactory::new_chunk(*_schema, 1024);
        int64_t rows = 0;
        while (true) {
            chunk->reset();
            auto st = reader->get_next(chunk.get());
            if (st.is_end_of_file()) break;
            ASSERT_OK(st);
            for (size_t i = 0; i < chunk->num_rows(); ++i) {
                EXPECT_EQ(5, chunk->get(i)[0].get_int32());
            }
            rows += chunk->num_rows();
        }
        // c0 = 5 occurs once per segment, in the two segments that are read.
        EXPECT_EQ(2, rows);
        reader->close();
    };
    _tablet_mgr->metacache()->prune();
    run(0, 0, 2, 2); // cold: the excluded segment is not opened
    run(2, 2, 0, 0); // hot: the nullptr slot does not keep rowset 1 off the inline path
}

// A physical split plan, CLASSIC or PREPARED, does not open a segment the segment metadata filter excludes, nor load
// its short key index; a logical split plan opens and indexes the segments as before. The rows are those of the
// unsplit scan.
TEST_F(LakeTabletReaderSpit, test_split_skips_segments_excluded_by_metadata) {
    // One rowset of three segments holding keys [1, 22], [101, 122] and [201, 222], c1 = 2 * c0, with their sort key
    // bounds in the metadata.
    std::vector<std::string> segment_names;
    {
        VersionedTablet tablet(_tablet_mgr.get(), _tablet_metadata);
        ASSIGN_OR_ABORT(auto writer, tablet.new_writer(kHorizontal, next_id()));
        ASSERT_OK(writer->open());
        for (int base : {0, 100, 200}) {
            std::vector<int> keys;
            std::vector<int> vals;
            for (int i = 1; i <= 22; ++i) {
                keys.push_back(base + i);
                vals.push_back(2 * (base + i));
            }
            auto c0 = Int32Column::create();
            auto c1 = Int32Column::create();
            c0->append_numbers(keys.data(), keys.size() * sizeof(int));
            c1->append_numbers(vals.data(), vals.size() * sizeof(int));
            Chunk chunk({std::move(c0), std::move(c1)}, _schema);
            ASSERT_OK(writer->write(chunk));
            ASSERT_OK(writer->finish());
        }
        ASSERT_EQ(3u, writer->segments().size());
        auto* rowset = _tablet_metadata->add_rowsets();
        rowset->set_overlapped(false);
        rowset->set_id(1);
        rowset->set_num_rows(66);
        for (const auto& file : writer->segments()) {
            const int base = 100 * static_cast<int>(segment_names.size());
            auto* segment_meta = rowset->add_segment_metas();
            segment_meta->set_filename(file.path);
            segment_meta->set_size(file.size.value());
            set_sort_key_bounds(segment_meta, std::to_string(base + 1), std::to_string(base + 22));
            segment_names.push_back(std::filesystem::path(file.path).filename().string());
        }
        writer->close();
        _tablet_metadata->set_version(2);
        ASSERT_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    }

    // The segments whose footers are read, and those whose short key indexes are loaded, by position.
    std::mutex mutex;
    std::set<int> opened;
    std::set<int> indexed;
    auto position_of = [&](const std::string& path) {
        const auto name = std::filesystem::path(path).filename().string();
        return static_cast<int>(std::find(segment_names.begin(), segment_names.end(), name) - segment_names.begin());
    };
    auto* sync = SyncPoint::GetInstance();
    sync->EnableProcessing();
    DeferOp cleanup([&] {
        sync->ClearAllCallBacks();
        sync->DisableProcessing();
    });
    sync->SetCallBack("Segment::_open:footer_file_options", [&](void* arg) {
        auto* path_and_opts = static_cast<std::pair<const std::string*, const RandomAccessFileOptions*>*>(arg);
        std::lock_guard<std::mutex> l(mutex);
        opened.insert(position_of(*path_and_opts->first));
    });
    sync->SetCallBack("Segment::_load_index", [&](void* arg) {
        std::lock_guard<std::mutex> l(mutex);
        indexed.insert(position_of(*static_cast<std::string*>(arg)));
    });

    TInternalScanRange internal_scan_range;
    internal_scan_range.__set_tablet_id(_tablet_metadata->id());
    internal_scan_range.__set_version(std::to_string(_tablet_metadata->version()));
    TScanRange scan_range;
    scan_range.__set_internal_scan_range(internal_scan_range);

    using Row = std::pair<int32_t, int32_t>;
    auto collect = [&](TabletReader* reader, std::multiset<Row>* rows) {
        auto chunk = ChunkFactory::new_chunk(*_schema, 1024);
        while (true) {
            chunk->reset();
            auto st = reader->get_next(chunk.get());
            if (st.is_end_of_file()) break;
            ASSERT_OK(st);
            for (size_t i = 0; i < chunk->num_rows(); ++i) {
                rows->emplace(chunk->get(i)[0].get_int32(), chunk->get(i)[1].get_int32());
            }
        }
    };

    enum class Mode { CLASSIC, CLASSIC_PARALLEL_OPEN, PREPARED, LOGICAL };
    struct Result {
        std::set<int> opened;
        std::set<int> indexed;
        int64_t metadata_pruned = 0;
        // The planner's own SegmentsMetadataFiltered.
        int64_t planner_metadata_filtered = 0;
        std::multiset<Row> rows;
    };
    auto run = [&](Mode mode, ColumnId cid, const std::string& value, Result* result) {
        const bool parallel_open = mode == Mode::CLASSIC_PARALLEL_OPEN;
        ParallelSegmentOpenScope scope(/*scheduler=*/parallel_open, parallel_open);
        std::unique_ptr<ColumnPredicate> pred(new_column_eq_predicate(get_type_info(TYPE_INT), cid, value));
        auto make_params = [&] {
            auto params = generate_tablet_reader_params(&scan_range);
            params.reader_type = READER_QUERY;
            // A key range, so that a split plan resolves it with the short key index of each segment it keeps.
            params.range = TabletReaderParams::RangeStartOperation::GE;
            params.end_range = TabletReaderParams::RangeEndOperation::LE;
            params.start_key = {OlapTuple({"1"})};
            params.end_key = {OlapTuple({"1000"})};
            PredicateAndNode root;
            root.add_child(PredicateColumnNode(pred.get()));
            params.pred_tree = PredicateTree::create(std::move(root));
            return params;
        };

        _tablet_mgr->metacache()->prune();
        opened.clear();
        indexed.clear();
        const bool physical = mode != Mode::LOGICAL;
        auto planner = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema,
                                                      /*need_split=*/true, physical);
        auto planner_params = make_params();
        planner_params.enable_prepared_physical_split_scan = mode == Mode::PREPARED;
        ASSERT_OK(planner->prepare());
        ASSERT_OK(planner->open(planner_params));
        std::vector<pipeline::ScanSplitContextPtr> tasks;
        planner->get_split_tasks(&tasks);
        ASSERT_FALSE(tasks.empty());
        RuntimeEnv::GetInstance()->load_segment_thread_pool()->wait();
        {
            std::lock_guard<std::mutex> l(mutex);
            result->opened = opened;
            result->indexed = indexed;
        }
        result->metadata_pruned = planner->stats().lake_prepared_tablet_warm_index_pruned_segments;
        result->planner_metadata_filtered = planner->stats().segments_metadata_filtered;
        planner->close();

        // Read every split, and the splits a prepared seed appends, the way the connector does.
        for (size_t head = 0; head < tasks.size(); ++head) {
            ASSERT_LT(head, 10000u) << "runaway split loop";
            auto* ctx = down_cast<pipeline::LakeSplitContext*>(tasks[head].get());
            auto params = make_params();
            const bool is_initial =
                    ctx->rowid_range_source == pipeline::LakeSplitContext::RowidRangeSource::INITIAL_COARSE;
            if (mode == Mode::PREPARED) {
                ASSERT_TRUE(ctx->is_prepared_physical_split());
                params.prepared_tablet_read_state = ctx->prepared_tablet_read_state;
                params.prepared_segment_read_state = ctx->prepared_segment_read_state;
                params.prepared_rowset_index = ctx->rowset_index;
                params.prepared_segment_index = ctx->segment_index;
                params.refine_initial_coarse_split_and_append_refined_tasks = is_initial;
            }
            params.rowid_range_option = ctx->rowid_range;
            params.short_key_ranges_option = ctx->short_key_range;
            params.classic_tablet_read_state = ctx->classic_tablet_read_state;
            auto child = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema,
                                                        /*need_split=*/false, physical);
            ASSERT_OK(child->prepare());
            ASSERT_OK(child->open(params));
            collect(child.get(), &result->rows);
            std::vector<pipeline::ScanSplitContextPtr> refined;
            child->get_split_tasks(&refined);
            for (auto& task : refined) {
                tasks.emplace_back(std::move(task));
            }
            child->close();
        }
        RuntimeEnv::GetInstance()->load_segment_thread_pool()->wait();
    };

    for (auto mode : {Mode::CLASSIC, Mode::CLASSIC_PARALLEL_OPEN, Mode::PREPARED, Mode::LOGICAL}) {
        SCOPED_TRACE(static_cast<int>(mode));
        const bool physical = mode != Mode::LOGICAL;
        {
            // c0 = 105, on the leading sort key: the segment metadata filter excludes segments 0 and 2, so a physical
            // split plan opens and indexes segment 1 only. A logical split plan opens and indexes all of them.
            Result result;
            ASSERT_NO_FATAL_FAILURE(run(mode, 0, "105", &result));
            EXPECT_EQ((std::multiset<Row>{{105, 210}}), result.rows);
            EXPECT_EQ((physical ? std::set<int>{1} : std::set<int>{0, 1, 2}), result.opened);
            EXPECT_EQ((physical ? std::set<int>{1} : std::set<int>{0, 1, 2}), result.indexed);
            EXPECT_EQ(physical ? 2 : 0, result.metadata_pruned);
            // A prepared split reads only its own segment, so the planner reports the segments it did not open.
            // A CLASSIC split reads whole rowsets and reports them itself.
            EXPECT_EQ(mode == Mode::PREPARED ? 2 : 0, result.planner_metadata_filtered);
        }
        {
            // c1 = 410, on a column the metadata has no bounds of: nothing is excluded. A prepared split still gives
            // no split to, and so does not index, the segments their zone maps exclude.
            Result result;
            ASSERT_NO_FATAL_FAILURE(run(mode, 1, "410", &result));
            EXPECT_EQ((std::multiset<Row>{{205, 410}}), result.rows);
            EXPECT_EQ((std::set<int>{0, 1, 2}), result.opened);
            EXPECT_EQ((mode == Mode::PREPARED ? std::set<int>{2} : std::set<int>{0, 1, 2}), result.indexed);
            EXPECT_EQ(0, result.metadata_pruned);
            EXPECT_EQ(0, result.planner_metadata_filtered);
        }
        {
            // The segment metadata filter off: the split plan opens every segment, as before, and indexes every
            // segment but those a prepared split excludes by zone map.
            ConfigResetGuard<bool> filter_guard(&config::enable_lake_segment_metadata_filter, false);
            Result result;
            ASSERT_NO_FATAL_FAILURE(run(mode, 0, "105", &result));
            EXPECT_EQ((std::multiset<Row>{{105, 210}}), result.rows);
            EXPECT_EQ((std::set<int>{0, 1, 2}), result.opened);
            EXPECT_EQ((mode == Mode::PREPARED ? std::set<int>{1} : std::set<int>{0, 1, 2}), result.indexed);
            EXPECT_EQ(0, result.metadata_pruned);
        }
    }
}

// The non-split query reader opens its segments once, warms all of them before it builds any iterator, reuses
// those segments, and keeps the warm handles until it closes. Only query readers warm, and only with the remote I/O
// scheduler on; parallel segment open does not matter.
TEST_F(LakeTabletReaderSpit, test_nosplit_index_warm_gates_and_lifetime) {
    constexpr int64_t kRowsPerSegment = 22;
    write_two_rowsets_with_three_segments();
    auto* sync_point = SyncPoint::GetInstance();
    sync_point->EnableProcessing();
    const bool old_scheduler = g_remote_io_scheduler_enabled.load();
    DeferOp cleanup([&] {
        sync_point->ClearAllCallBacks();
        sync_point->DisableProcessing();
        g_remote_io_scheduler_enabled.store(old_scheduler);
    });
    auto run = [&](bool warm, bool scheduler, ReaderType type, bool parallel, bool supported) {
        ConfigResetGuard<bool> warm_guard(&config::lake_scan_warm_index, warm);
        ConfigResetGuard<bool> open_guard(&config::lake_scan_parallel_segment_open, parallel);
        ConfigResetGuard<bool> parallel_guard(&config::enable_load_segment_parallel, parallel);
        g_remote_io_scheduler_enabled.store(scheduler);
        _tablet_mgr->metacache()->prune();
        int warm_calls = 0;
        std::vector<std::weak_ptr<io::CacheWarmHandle>> handles;
        sync_point->SetCallBack("TabletReader::warm_prepared_indexes::warm", [&](void* arg) {
            ++warm_calls;
            if (supported) {
                std::shared_ptr<io::CacheWarmHandle> handle = std::make_shared<FakeIndexWarmHandle>();
                handles.emplace_back(handle);
                *std::get<2>(*static_cast<IndexWarmCall*>(arg)) = std::move(handle);
            }
        });
        const bool enabled = warm && scheduler && type == READER_QUERY;
        sync_point->SetCallBack("Rowset::read::seg_options", [&](void*) {
            // All three segments must have been warmed before even the first rowset iterator is built.
            if (enabled) EXPECT_GE(warm_calls, 3);
        });
        auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema,
                                                     /*need_split=*/false, /*could_split_physically=*/false);
        TabletReaderParams params;
        params.reader_type = type;
        ASSERT_OK(reader->prepare());
        ASSERT_OK(reader->open(params));
        EXPECT_EQ(enabled && supported ? 3 : 0, reader->stats().lake_prepared_tablet_warm_index_segments);
        EXPECT_EQ(static_cast<int64_t>(2 * handles.size()), reader->stats().lake_prepared_tablet_warm_index_blocks);
        if (enabled) {
            EXPECT_GE(warm_calls, 3);
        } else {
            EXPECT_EQ(0, warm_calls);
        }
        auto chunk = ChunkFactory::new_chunk(*_schema, 1024);
        int64_t rows = 0;
        while (true) {
            chunk->reset();
            auto st = reader->get_next(chunk.get());
            if (st.is_end_of_file()) break;
            ASSERT_OK(st);
            rows += chunk->num_rows();
        }
        EXPECT_EQ(3 * kRowsPerSegment, rows);
        for (const auto& handle : handles) EXPECT_FALSE(handle.expired());
        reader->close();
        for (const auto& handle : handles) EXPECT_TRUE(handle.expired());
        sync_point->ClearAllCallBacks();
    };
    run(true, true, READER_QUERY, true, true);
    run(true, true, READER_QUERY, false, true);
    run(false, true, READER_QUERY, true, true);
    run(true, false, READER_QUERY, true, true);
    run(true, true, READER_CUMULATIVE_COMPACTION, true, true);
    run(true, true, READER_BYPASS_QUERY, true, true);
    run(true, true, READER_QUERY, true, false); // a refused warm falls back to ordinary reads
}

TEST_F(LakeTabletReaderSpit, test_index_warm_respects_scan_cache_policy) {
    ASSERT_NO_FATAL_FAILURE(write_two_rowsets_with_three_segments());
    TInternalScanRange internal;
    internal.__set_tablet_id(_tablet_metadata->id());
    internal.__set_version(std::to_string(_tablet_metadata->version()));
    TScanRange scan;
    scan.__set_internal_scan_range(internal);

    ConfigResetGuard<bool> warm_guard(&config::lake_scan_warm_index, true);
    ConfigResetGuard<bool> open_guard(&config::lake_scan_parallel_segment_open, false);
    ConfigResetGuard<bool> parallel_guard(&config::enable_load_segment_parallel, false);
    const bool old_scheduler = g_remote_io_scheduler_enabled.exchange(true);
    auto* sync = SyncPoint::GetInstance();
    sync->EnableProcessing();
    DeferOp cleanup([&] {
        sync->ClearAllCallBacks();
        sync->DisableProcessing();
        g_remote_io_scheduler_enabled.store(old_scheduler);
    });
    int warm_calls = 0;
    int eager_open_calls = 0;
    sync->SetCallBack("TabletReader::warm_prepared_indexes::warm", [&](void*) { ++warm_calls; });
    sync->SetCallBack("TabletReader::open_segment_task", [&](void*) { ++eager_open_calls; });

    auto run = [&](const LakeIOOptions& policy, bool split, bool prepared) {
        SCOPED_TRACE(::testing::Message() << "split=" << split << " prepared=" << prepared);
        _tablet_mgr->metacache()->prune();
        warm_calls = 0;
        eager_open_calls = 0;
        auto params = generate_tablet_reader_params(&scan);
        params.reader_type = READER_QUERY;
        params.lake_io_opts = policy;
        params.enable_prepared_physical_split_scan = prepared;
        params.range = TabletReaderParams::RangeStartOperation::GE;
        params.end_range = TabletReaderParams::RangeEndOperation::LE;
        params.start_key = {OlapTuple({"1"})};
        params.end_key = {OlapTuple({"100"})};
        TabletReader reader(_tablet_mgr.get(), _tablet_metadata, *_schema, split, split);
        ASSERT_OK(reader.prepare());
        ASSERT_OK(reader.open(params));
        EXPECT_EQ(0, warm_calls);
        EXPECT_EQ(0, reader.stats().lake_prepared_tablet_warm_index_ranges);
        if (split) {
            std::vector<pipeline::ScanSplitContextPtr> tasks;
            reader.get_split_tasks(&tasks);
            ASSERT_FALSE(tasks.empty());
            if (!prepared) {
                for (const auto& task : tasks) {
                    const auto* ctx = down_cast<const pipeline::LakeSplitContext*>(task.get());
                    EXPECT_EQ(nullptr, ctx->classic_tablet_read_state);
                }
            }
        } else {
            EXPECT_EQ(0, eager_open_calls);
        }
        reader.close();
    };
    for (const auto& [name, policy] : {std::pair{"no cache fill", LakeIOOptions{.fill_data_cache = false}},
                                       std::pair{"skip disk cache", LakeIOOptions{.skip_disk_cache = true}},
                                       std::pair{"cache file only", LakeIOOptions{.cache_file_only = true}}}) {
        SCOPED_TRACE(name);
        ASSERT_NO_FATAL_FAILURE(run(policy, /*split=*/false, /*prepared=*/false));
        ASSERT_NO_FATAL_FAILURE(run(policy, /*split=*/true, /*prepared=*/false));
        ASSERT_NO_FATAL_FAILURE(run(policy, /*split=*/true, /*prepared=*/true));
    }
}

// Ordinal metadata for a one-page column may be loaded without reading that data page, so the warm path still
// visits it; a loaded short key index is skipped. A bloom filter root is warmed even when its reader is loaded,
// because the loaded reader holds only its ordinal index, not the filter pages.
TEST_F(LakeTabletReaderSpit, test_loaded_indexes_preserve_root_data_page_warming) {
    write_two_rowsets_with_three_segments();
    ConfigResetGuard<bool> parallel_guard(&config::enable_load_segment_parallel, false);
    ConfigResetGuard<bool> open_guard(&config::lake_scan_parallel_segment_open, false);
    ConfigResetGuard<bool> warm_guard(&config::lake_scan_warm_index, true);
    const bool old_scheduler = g_remote_io_scheduler_enabled.exchange(true);
    auto* sync = SyncPoint::GetInstance();
    sync->EnableProcessing();
    DeferOp cleanup([&] {
        sync->ClearAllCallBacks();
        sync->DisableProcessing();
        g_remote_io_scheduler_enabled.store(old_scheduler);
    });
    _tablet_mgr->metacache()->prune();
    auto rowsets = Rowset::get_rowsets(_tablet_mgr.get(), _tablet_metadata);
    for (const auto& rowset : rowsets) {
        ASSIGN_OR_ABORT(auto segments, rowset->segments(true));
        for (const auto& segment : segments) {
            ASSERT_OK(segment->load_index());
            ASSERT_TRUE(segment->has_loaded_index());
            ASSIGN_OR_ABORT(auto file, segment->new_segment_read_file());
            OlapReaderStatistics stats;
            IndexReadOptions opts;
            opts.read_file = file->stream().get();
            opts.stats = &stats;
            for (size_t cid = 0; cid < segment->num_columns(); ++cid) {
                auto* column = const_cast<ColumnReader*>(segment->column(cid));
                ASSERT_OK(column->load_ordinal_index(opts));
                EXPECT_TRUE(column->has_loaded_ordinal_index());
                EXPECT_TRUE(column->index_root_pages().ordinal_root_is_data);
            }
        }
    }
    std::atomic<int> warm_calls{0};
    sync->SetCallBack("TabletReader::warm_prepared_indexes::warm", [&](void*) { ++warm_calls; });
    auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema);
    ASSERT_OK(reader->prepare());
    TabletReaderParams params;
    params.reader_type = READER_QUERY;
    ASSERT_OK(reader->open(params));
    EXPECT_EQ(3, reader->stats().lake_prepared_tablet_warm_index_skipped); // the short key indexes
    EXPECT_GE(warm_calls.load(), 3); // the one-page ordinal roots (their data pages) are still warmed
    reader->close();
}

// A bundled segment starts at an offset in its bundle file. The warmed ranges are block-aligned in the bundle file
// (the cache's coordinates), clipped to the segment, and passed to the segment's own file relative to the segment,
// which applies the bundle offset and, for an encrypted segment, its decryption.
// Registered in LakeTabletReaderSpit, not in a suite of their own: the test directory is per suite, and the suites of a
// test binary may run in parallel processes.
TEST_F(LakeTabletReaderSpit, test_index_warm_ranges_of_bundled_segment) {
    check_warm_ranges_of_bundled_segment(false);
}

TEST_F(LakeTabletReaderSpit, test_index_warm_ranges_of_encrypted_bundled_segment) {
    check_warm_ranges_of_bundled_segment(true);
}

void LakeTabletReaderSpit::check_warm_ranges_of_bundled_segment(bool encrypted) {
    // An encrypted bundle file is encrypted as a whole, at its physical offsets: the bundle is written through one
    // encrypting writer and every segment in it carries that file's encryption meta.
    WritableFileOptions bundle_opts;
    std::string bundle_encryption_meta;
    if (encrypted) {
        EncryptionKeyPB pb;
        pb.set_id(EncryptionKey::DEFAULT_MASTER_KYE_ID);
        pb.set_type(EncryptionKeyTypePB::NORMAL_KEY);
        pb.set_algorithm(EncryptionAlgorithmPB::AES_128);
        pb.set_plain_key("0000000000000000");
        std::unique_ptr<EncryptionKey> root_encryption_key = EncryptionKey::create_from_pb(pb).value();
        ASSIGN_OR_ABORT(auto encryption_key, root_encryption_key->generate_key());
        encryption_key->set_id(2);
        KeyCache::instance().add_key(root_encryption_key);
        KeyCache::instance().add_key(encryption_key);
        ASSIGN_OR_ABORT(auto pair, KeyCache::instance().create_encryption_meta_pair_using_current_kek());
        bundle_opts.encryption_info = pair.info;
        bundle_encryption_meta = std::move(pair.encryption_meta);
    }
    write_two_rowsets_with_three_segments();
    constexpr int64_t kBundleOffset = 777;
#ifdef USE_STAROS
    constexpr int64_t kBlockSize = 256;
#else
    constexpr int64_t kBlockSize = 1 << 20; // the fixed block size the warm uses outside StarOS builds
#endif
    // Keep only rowset 2 and rewrite its single segment as if it sat at kBundleOffset of a bundle file.
    _tablet_metadata->mutable_rowsets()->DeleteSubrange(0, 1);
    auto* segment_meta = _tablet_metadata->mutable_rowsets(0)->mutable_segment_metas(0);
    const auto old_path = _tablet_mgr->segment_location(_tablet_metadata->id(), segment_meta->filename());
    ASSIGN_OR_ABORT(auto old_file, fs::new_random_access_file(old_path));
    ASSIGN_OR_ABORT(auto content, old_file->read_all());
    const std::string bundle_name = "bundle_" + segment_meta->filename();
    {
        ASSIGN_OR_ABORT(auto out, fs::new_writable_file(bundle_opts, _tablet_mgr->segment_location(
                                                                             _tablet_metadata->id(), bundle_name)));
        ASSERT_OK(out->append(std::string(kBundleOffset, '\0')));
        ASSERT_OK(out->append(content));
        ASSERT_OK(out->append(std::string(kBlockSize, '\0'))); // the next bundled object
        ASSERT_OK(out->close());
    }
    const auto segment_size = static_cast<int64_t>(content.size());
    ASSERT_FALSE(segment_meta->has_encryption_meta());
    if (encrypted) {
        segment_meta->set_encryption_meta(bundle_encryption_meta);
    }
    segment_meta->set_filename(bundle_name);
    segment_meta->set_bundle_file_offset(kBundleOffset);
    segment_meta->set_size(segment_size);
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));

#ifdef USE_STAROS
    ConfigResetGuard<int32_t> block_guard(&config::starlet_star_cache_block_size_bytes, kBlockSize);
#endif
    ConfigResetGuard<bool> warm_guard(&config::lake_scan_warm_index, true);
    ConfigResetGuard<bool> open_guard(&config::lake_scan_parallel_segment_open, false);
    const bool old_scheduler = g_remote_io_scheduler_enabled.exchange(true);
    auto* sync = SyncPoint::GetInstance();
    sync->EnableProcessing();
    DeferOp cleanup([&] {
        sync->ClearAllCallBacks();
        sync->DisableProcessing();
        g_remote_io_scheduler_enabled.store(old_scheduler);
    });
    _tablet_mgr->metacache()->prune();
    std::vector<std::pair<int64_t, size_t>> ranges;
    std::vector<std::weak_ptr<io::CacheWarmHandle>> handles;
    sync->SetCallBack("TabletReader::warm_prepared_indexes::warm", [&](void* arg) {
        auto* call = static_cast<IndexWarmCall*>(arg);
        ranges.emplace_back(std::get<0>(*call), std::get<1>(*call));
        std::shared_ptr<io::CacheWarmHandle> handle = std::make_shared<FakeIndexWarmHandle>();
        handles.emplace_back(handle);
        *std::get<2>(*call) = std::move(handle);
    });
    auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema);
    ASSERT_OK(reader->prepare());
    TabletReaderParams params;
    params.reader_type = READER_QUERY;
    ASSERT_OK(reader->open(params));
    ASSERT_FALSE(ranges.empty());
    EXPECT_EQ(1, reader->stats().lake_prepared_tablet_warm_index_segments);
    int64_t previous_end = -1;
    for (const auto& [offset, length] : ranges) {
        const int64_t physical_begin = kBundleOffset + offset;
        const int64_t physical_end = physical_begin + static_cast<int64_t>(length);
        EXPECT_GE(offset, 0);
        EXPECT_GT(length, 0);
        EXPECT_LE(physical_end, kBundleOffset + segment_size); // never past the segment into the next object
        EXPECT_TRUE(physical_begin == kBundleOffset || physical_begin % kBlockSize == 0) << physical_begin;
        EXPECT_TRUE(physical_end == kBundleOffset + segment_size || physical_end % kBlockSize == 0) << physical_end;
        EXPECT_GT(physical_begin, previous_end); // sorted and merged
        previous_end = physical_end;
    }
    // The rows are unchanged.
    auto chunk = ChunkFactory::new_chunk(*_schema, 1024);
    int64_t rows = 0;
    while (true) {
        chunk->reset();
        auto st = reader->get_next(chunk.get());
        if (st.is_end_of_file()) break;
        ASSERT_OK(st);
        rows += chunk->num_rows();
    }
    EXPECT_EQ(22, rows);
    reader->close();
    for (const auto& handle : handles) EXPECT_TRUE(handle.expired());
}

// The dictionary page of a read column whose data pages are all dictionary-encoded is warmed with the index roots. It
// is written before the column's data pages, so in a column larger than a cache block it is in another block than the
// ordinal index root, and the column iterator reads it when it opens.
TEST_F(LakeTabletReaderSpit, test_index_warm_includes_dict_pages) {
    auto* c1 = _tablet_metadata->mutable_schema()->mutable_column(1);
    c1->set_type("VARCHAR");
    c1->set_length(64);
    _tablet_schema = TabletSchema::create(_tablet_metadata->schema());
    _schema = std::make_shared<Schema>(ChunkHelper::convert_schema(_tablet_schema));

    // 16 distinct values in random order: dictionary-encoded, over several data pages.
    constexpr int kRows = 100000;
    std::mt19937 rng(20261210);
    std::vector<std::string> values;
    for (int i = 0; i < 16; ++i) {
        values.push_back("value-" + std::to_string(i));
    }
    auto keys = Int32Column::create();
    auto strings = BinaryColumn::create();
    for (int i = 0; i < kRows; ++i) {
        keys->append(i);
        strings->append(Slice(values[rng() % values.size()]));
    }
    Chunk chunk({std::move(keys), std::move(strings)}, _schema);
    ASSERT_NO_FATAL_FAILURE(write_single_segment(chunk));

    constexpr int32_t kBlockSize = 4096;
#ifdef USE_STAROS
    ConfigResetGuard<int32_t> block_guard(&config::starlet_star_cache_block_size_bytes, kBlockSize);
#endif
    ConfigResetGuard<bool> warm_guard(&config::lake_scan_warm_index, true);
    ConfigResetGuard<bool> open_guard(&config::lake_scan_parallel_segment_open, false);
    const bool old_scheduler = g_remote_io_scheduler_enabled.exchange(true);
    auto* sync = SyncPoint::GetInstance();
    sync->EnableProcessing();
    DeferOp cleanup([&] {
        sync->ClearAllCallBacks();
        sync->DisableProcessing();
        g_remote_io_scheduler_enabled.store(old_scheduler);
    });
    std::vector<std::pair<int64_t, size_t>> ranges;
    sync->SetCallBack("TabletReader::warm_prepared_indexes::warm", [&](void* arg) {
        auto* call = static_cast<IndexWarmCall*>(arg);
        ranges.emplace_back(std::get<0>(*call), std::get<1>(*call));
        *std::get<2>(*call) = std::make_shared<FakeIndexWarmHandle>();
    });

    _tablet_mgr->metacache()->prune();
    std::unique_ptr<ColumnPredicate> pred(new_column_lt_predicate(get_type_info(TYPE_INT), 0, "10"));
    auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), _tablet_metadata, *_schema);
    ASSERT_OK(reader->prepare());
    TabletReaderParams params;
    params.reader_type = READER_QUERY;
    PredicateAndNode root;
    root.add_child(PredicateColumnNode(pred.get()));
    params.pred_tree = PredicateTree::create(std::move(root));
    ASSERT_OK(reader->open(params));
    auto out = ChunkFactory::new_chunk(*_schema, 1024);
    int64_t rows = 0;
    while (true) {
        out->reset();
        auto st = reader->get_next(out.get());
        if (st.is_end_of_file()) break;
        ASSERT_OK(st);
        rows += out->num_rows();
    }
    EXPECT_EQ(10, rows);
    reader->close();
    EXPECT_EQ(1, reader->stats().lake_prepared_tablet_warm_index_segments);

    auto rowsets = Rowset::get_rowsets(_tablet_mgr.get(), _tablet_metadata);
    ASSERT_EQ(1, rowsets.size());
    ASSIGN_OR_ABORT(auto segments, rowsets[0]->segments(false));
    ASSERT_EQ(1, segments.size());
    const ColumnReader* column = segments[0]->column(1);
    ASSERT_TRUE(column->all_dict_encoded());
    const PagePointer dict = column->get_dict_page_pointer();
    ASSERT_GT(dict.size, 0);
#ifdef USE_STAROS
    // Otherwise the block of the ordinal index root would cover it anyway.
    ASSERT_NE(dict.offset / kBlockSize, column->index_root_pages().ordinal.offset / kBlockSize);
#endif
    EXPECT_TRUE(std::any_of(ranges.begin(), ranges.end(), [&](const auto& range) {
        return range.first <= static_cast<int64_t>(dict.offset) &&
               static_cast<int64_t>(dict.offset + dict.size) <= range.first + static_cast<int64_t>(range.second);
    }));
}

// The row lookups of a global late materialization warm the data pages that hold the looked-up rows of every read
// column, and the dictionary pages of the dict-encoded ones, but not the pages of the other rows.
TEST_F(LakeTabletReaderSpit, test_warm_column_row_pages) {
    auto* c1 = _tablet_metadata->mutable_schema()->mutable_column(1);
    c1->set_type("VARCHAR");
    c1->set_length(64);
    _tablet_schema = TabletSchema::create(_tablet_metadata->schema());
    _schema = std::make_shared<Schema>(ChunkHelper::convert_schema(_tablet_schema));

    // 16 distinct values in random order: dictionary-encoded, over several data pages.
    constexpr int kRows = 100000;
    std::mt19937 rng(20261211);
    std::vector<std::string> values;
    for (int i = 0; i < 16; ++i) {
        values.push_back("value-" + std::to_string(i));
    }
    auto keys = Int32Column::create();
    auto strings = BinaryColumn::create();
    for (int i = 0; i < kRows; ++i) {
        keys->append(i);
        strings->append(Slice(values[rng() % values.size()]));
    }
    Chunk chunk({std::move(keys), std::move(strings)}, _schema);
    VersionedTablet tablet(_tablet_mgr.get(), _tablet_metadata);
    ASSIGN_OR_ABORT(auto writer, tablet.new_writer(kHorizontal, next_id()));
    ASSERT_OK(writer->open());
    ASSERT_OK(writer->write(chunk));
    ASSERT_OK(writer->finish());
    ASSERT_EQ(1, writer->segments().size());
    auto* rowset = _tablet_metadata->add_rowsets();
    rowset->set_overlapped(false);
    rowset->set_id(1);
    rowset->set_num_rows(kRows);
    auto* segment_meta = rowset->add_segment_metas();
    segment_meta->set_filename(writer->segments()[0].path);
    segment_meta->set_size(writer->segments()[0].size.value());
    writer->close();
    _tablet_metadata->set_version(2);
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));

#ifdef USE_STAROS
    ConfigResetGuard<int32_t> block_guard(&config::starlet_star_cache_block_size_bytes, 4096);
#endif
    ConfigResetGuard<bool> warm_guard(&config::lake_scan_warm_index, true);
    const bool old_scheduler = g_remote_io_scheduler_enabled.exchange(true);
    auto* sync = SyncPoint::GetInstance();
    sync->EnableProcessing();
    DeferOp cleanup([&] {
        sync->ClearAllCallBacks();
        sync->DisableProcessing();
        g_remote_io_scheduler_enabled.store(old_scheduler);
    });
    std::vector<std::pair<int64_t, size_t>> ranges;
    sync->SetCallBack("lake::warm_column_row_pages::warm", [&](void* arg) {
        auto* call = static_cast<IndexWarmCall*>(arg);
        ranges.emplace_back(std::get<0>(*call), std::get<1>(*call));
        *std::get<2>(*call) = std::make_shared<FakeIndexWarmHandle>();
    });

    _tablet_mgr->metacache()->prune();
    auto rowsets = Rowset::get_rowsets(_tablet_mgr.get(), _tablet_metadata);
    ASSERT_EQ(1, rowsets.size());
    ASSIGN_OR_ABORT(auto segments, rowsets[0]->segments(false));
    ASSERT_EQ(1, segments.size());
    const auto& segment = segments[0];

    constexpr rowid_t kFirst = 60000;
    SparseRange<> rows(kFirst, kFirst + 10);
    LakeIOOptions io_opts;
    std::vector<std::shared_ptr<io::CacheWarmHandle>> handles;
    warm_column_row_pages(segment, *_tablet_schema, {0, 1}, rows, io_opts, &handles);
    ASSERT_FALSE(ranges.empty());
    EXPECT_EQ(ranges.size(), handles.size());
    auto covered = [&](const PagePointer& pp) {
        return std::any_of(ranges.begin(), ranges.end(), [&](const auto& range) {
            return range.first <= static_cast<int64_t>(pp.offset) &&
                   static_cast<int64_t>(pp.offset + pp.size) <= range.first + static_cast<int64_t>(range.second);
        });
    };
    auto* column = const_cast<ColumnReader*>(segment->column(1));
    ASSERT_TRUE(column->all_dict_encoded());
    const PagePointer dict = column->get_dict_page_pointer();
    ASSERT_GT(dict.size, 0);
    EXPECT_TRUE(covered(dict));
    for (ColumnId cid : {0, 1}) {
        auto* reader = const_cast<ColumnReader*>(segment->column(cid));
        OrdinalPageIndexIterator it;
        ASSERT_OK(reader->seek_at_or_before(kFirst, &it));
        ASSERT_TRUE(it.valid());
        ASSERT_GT(it.first_ordinal(), 0) << "the rows must not be in the first page";
        EXPECT_TRUE(covered(it.page())) << cid;
        // The first data page holds none of the rows and is not warmed.
        ASSERT_OK(reader->seek_at_or_before(0, &it));
        EXPECT_FALSE(covered(it.page())) << cid;
    }

    // Nothing is warmed while lake_scan_warm_index is off.
    ranges.clear();
    handles.clear();
    config::lake_scan_warm_index = false;
    warm_column_row_pages(segment, *_tablet_schema, {0, 1}, rows, io_opts, &handles);
    EXPECT_TRUE(ranges.empty());
    EXPECT_TRUE(handles.empty());
}

// The top-level reader of an ARRAY column has no ordinal index of its own: warm_column_row_pages skips it instead of
// seeking it, and still warms the pages of the other read columns.
TEST_F(LakeTabletReaderSpit, test_warm_column_row_pages_skips_array_column) {
    auto* c1 = _tablet_metadata->mutable_schema()->mutable_column(1);
    c1->set_type("ARRAY");
    c1->set_is_nullable(false);
    auto* element = c1->add_children_columns();
    element->set_unique_id(next_id());
    element->set_name("element");
    element->set_type("INT");
    element->set_is_nullable(true);
    _tablet_schema = TabletSchema::create(_tablet_metadata->schema());
    _schema = std::make_shared<Schema>(ChunkHelper::convert_schema(_tablet_schema));

    constexpr int kRows = 10000;
    auto keys = Int32Column::create();
    auto elements = Int32Column::create();
    auto element_nulls = NullColumn::create();
    auto offsets = UInt32Column::create();
    offsets->append(0);
    for (int i = 0; i < kRows; ++i) {
        keys->append(i);
        elements->append(i);
        element_nulls->append(0);
        offsets->append(static_cast<uint32_t>(elements->size()));
    }
    auto arrays = ArrayColumn::create(NullableColumn::create(std::move(elements), std::move(element_nulls)),
                                      std::move(offsets));
    Chunk chunk({std::move(keys), std::move(arrays)}, _schema);
    VersionedTablet tablet(_tablet_mgr.get(), _tablet_metadata);
    ASSIGN_OR_ABORT(auto writer, tablet.new_writer(kHorizontal, next_id()));
    ASSERT_OK(writer->open());
    ASSERT_OK(writer->write(chunk));
    ASSERT_OK(writer->finish());
    ASSERT_EQ(1, writer->segments().size());
    auto* rowset = _tablet_metadata->add_rowsets();
    rowset->set_overlapped(false);
    rowset->set_id(1);
    rowset->set_num_rows(kRows);
    auto* segment_meta = rowset->add_segment_metas();
    segment_meta->set_filename(writer->segments()[0].path);
    segment_meta->set_size(writer->segments()[0].size.value());
    writer->close();
    _tablet_metadata->set_version(2);
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));

    ConfigResetGuard<bool> warm_guard(&config::lake_scan_warm_index, true);
    const bool old_scheduler = g_remote_io_scheduler_enabled.exchange(true);
    auto* sync = SyncPoint::GetInstance();
    sync->EnableProcessing();
    DeferOp cleanup([&] {
        sync->ClearAllCallBacks();
        sync->DisableProcessing();
        g_remote_io_scheduler_enabled.store(old_scheduler);
    });
    std::vector<std::pair<int64_t, size_t>> ranges;
    sync->SetCallBack("lake::warm_column_row_pages::warm", [&](void* arg) {
        auto* call = static_cast<IndexWarmCall*>(arg);
        ranges.emplace_back(std::get<0>(*call), std::get<1>(*call));
        *std::get<2>(*call) = std::make_shared<FakeIndexWarmHandle>();
    });

    _tablet_mgr->metacache()->prune();
    auto rowsets = Rowset::get_rowsets(_tablet_mgr.get(), _tablet_metadata);
    ASSERT_EQ(1, rowsets.size());
    ASSIGN_OR_ABORT(auto segments, rowsets[0]->segments(false));
    ASSERT_EQ(1, segments.size());
    ASSERT_EQ(0, segments[0]->column(1)->num_data_pages());

    std::vector<std::shared_ptr<io::CacheWarmHandle>> handles;
    warm_column_row_pages(segments[0], *_tablet_schema, {0, 1}, SparseRange<>(100, 110), LakeIOOptions(), &handles);
    // Column 0's page is still warmed.
    ASSERT_FALSE(ranges.empty());
    auto* key_reader = const_cast<ColumnReader*>(segments[0]->column(0));
    OrdinalPageIndexIterator it;
    ASSERT_OK(key_reader->seek_at_or_before(100, &it));
    const PagePointer page = it.page();
    EXPECT_TRUE(std::any_of(ranges.begin(), ranges.end(), [&](const auto& range) {
        return range.first <= static_cast<int64_t>(page.offset) &&
               static_cast<int64_t>(page.offset + page.size) <= range.first + static_cast<int64_t>(range.second);
    }));
}

} // namespace starrocks::lake
