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

#include <algorithm>
#include <memory>
#include <numeric>
#include <random>
#include <set>
#include <string_view>
#include <tuple>
#include <vector>

#include "base/testutil/assert.h"
#include "base/testutil/id_generator.h"
#include "base/testutil/sync_point.h"
#include "base/utility/defer_op.h"
#include "column/array_column.h"
#include "column/chunk.h"
#include "column/chunk_factory.h"
#include "column/datum_tuple.h"
#include "column/fixed_length_column.h"
#include "column/json_column.h"
#include "column/nullable_column.h"
#include "column/schema.h"
#include "common/config_compaction_fwd.h"
#include "common/config_ingest_fwd.h"
#include "common/config_json_flat_fwd.h"
#include "common/config_lake_fwd.h"
#include "common/config_storage_fwd.h"
#include "common/logging.h"
#include "fs/fs_util.h"
#include "storage/chunk_helper.h"
#include "storage/flat_json_metrics.h"
#include "storage/geo_compaction_test_data.h"
#include "storage/lake/compaction_test_utils.h"
#include "storage/lake/delta_writer.h"
#include "storage/lake/filenames.h"
#include "storage/lake/horizontal_compaction_task.h"
#include "storage/lake/rowset.h"
#include "storage/lake/tablet_manager.h"
#include "storage/lake/tablet_reader.h"
#include "storage/lake/tablet_write_log_manager.h"
#include "storage/lake/txn_log.h"
#include "storage/lake/vertical_compaction_task.h"
#include "storage/rowset/segment_options.h"
#include "storage/storage_engine.h"
#include "storage/tablet_schema.h"
#include "test_util.h"
#include "testutil/init_test_env.h"
#include "types/json_value.h"

namespace starrocks::lake {

using namespace starrocks;

class LakeCompactionTest : public TestBase, testing::WithParamInterface<CompactionParam> {
public:
    LakeCompactionTest(std::string test_dir) : TestBase(test_dir) {}

    void check_task(CompactionTaskPtr& task) {
        if (GetParam().algorithm == HORIZONTAL_COMPACTION) {
            ASSERT_TRUE(dynamic_cast<HorizontalCompactionTask*>(task.get()) != nullptr);
        } else {
            ASSERT_EQ(GetParam().algorithm, VERTICAL_COMPACTION);
            ASSERT_TRUE(dynamic_cast<VerticalCompactionTask*>(task.get()) != nullptr);
        }
    }

protected:
    void check_native_geo_compaction(KeysType keys_type);

    void SetUp() override {
        config::enable_size_tiered_compaction_strategy = GetParam().enable_size_tiered_compaction_strategy;
        config::vertical_compaction_max_columns_per_group = GetParam().vertical_compaction_max_columns_per_group;
        config::min_cumulative_compaction_num_singleton_deltas = 1;
        clear_and_init_test_dir();
    }

    void TearDown() override {
        remove_test_dir_ignore_error();
        config::enable_size_tiered_compaction_strategy = _enable_size_tiered_compaction_strategy;
        config::vertical_compaction_max_columns_per_group = _vertical_compaction_max_columns_per_group;
        config::min_cumulative_compaction_num_singleton_deltas = _min_cumulative_compaction_num_singleton_deltas;
    }

    RuntimeProfile _dummy_runtime_profile{"dummy"};

private:
    bool _enable_size_tiered_compaction_strategy = config::enable_size_tiered_compaction_strategy;
    int64_t _vertical_compaction_max_columns_per_group = config::vertical_compaction_max_columns_per_group;
    int64_t _min_cumulative_compaction_num_singleton_deltas = config::min_cumulative_compaction_num_singleton_deltas;
};

class LakeDuplicateKeyCompactionTest : public LakeCompactionTest {
public:
    LakeDuplicateKeyCompactionTest() : LakeCompactionTest(kTestDirectory) {
        _tablet_metadata = generate_simple_tablet_metadata(DUP_KEYS);
        _tablet_schema = TabletSchema::create(_tablet_metadata->schema());
        _schema = std::make_shared<Schema>(ChunkHelper::convert_schema(_tablet_schema));
    }

protected:
    constexpr static const char* const kTestDirectory = "test_lake_compaction_task";
    constexpr static const int kChunkSize = 12;

    void SetUp() override {
        LakeCompactionTest::SetUp();
        CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    }

    Chunk generate_data(int64_t chunk_size) {
        std::vector<int> v0(chunk_size);
        std::vector<int> v1(chunk_size);
        for (int i = 0; i < chunk_size; i++) {
            v0[i] = i;
        }
        auto rng = std::default_random_engine{};
        std::shuffle(v0.begin(), v0.end(), rng);
        for (int i = 0; i < chunk_size; i++) {
            v1[i] = v0[i] * 3;
        }

        auto c0 = Int32Column::create();
        auto c1 = Int32Column::create();
        c0->append_numbers(v0.data(), v0.size() * sizeof(int));
        c1->append_numbers(v1.data(), v1.size() * sizeof(int));
        return Chunk({std::move(c0), std::move(c1)}, _schema);
    }

    int64_t read(int64_t version) {
        ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(_tablet_metadata->id(), version));
        auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), metadata, *_schema);
        CHECK_OK(reader->prepare());
        CHECK_OK(reader->open(TabletReaderParams()));
        auto chunk = ChunkFactory::new_chunk(*_schema, 128);
        int64_t ret = 0;
        while (true) {
            auto st = reader->get_next(chunk.get());
            if (st.is_end_of_file()) {
                break;
            }
            CHECK_OK(st);
            ret += chunk->num_rows();
            chunk->reset();
        }
        return ret;
    }

    std::shared_ptr<TabletMetadata> _tablet_metadata;
    std::shared_ptr<TabletSchema> _tablet_schema;
    std::shared_ptr<Schema> _schema;
    int64_t _partition_id = next_id();
};

void LakeCompactionTest::check_native_geo_compaction(KeysType keys_type) {
    GeoCompactionTestData data;
    const bool unique = keys_type == UNIQUE_KEYS;
    auto metadata = generate_simple_tablet_metadata(keys_type, 0);
    ASSERT_NO_FATAL_FAILURE(data.init(metadata->mutable_schema(), keys_type));
    auto schema = TabletSchema::create(metadata->schema());
    auto chunk_schema = ChunkHelper::convert_schema(schema);
    const auto saved_columns = config::vertical_compaction_max_columns_per_group;
    DeferOp restore_columns([&] { config::vertical_compaction_max_columns_per_group = saved_columns; });
    if (GetParam().algorithm == HORIZONTAL_COMPACTION) {
        config::vertical_compaction_max_columns_per_group = chunk_schema.num_fields();
    }
    const auto tablet_id = metadata->id();
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(*metadata));
    int64_t version = metadata->version();
    std::array<uint32_t, GeoCompactionTestData::kMaxUniqueChunkRows> indexes{};
    std::iota(indexes.begin(), indexes.end(), 0);
    const auto partition_id = next_id();
    // Keep each flush as a separate segment. Load spill merges these batches before publish.
    const bool saved_load_spill = config::enable_load_spill;
    DeferOp restore_load_spill([&] { config::enable_load_spill = saved_load_spill; });
    config::enable_load_spill = false;
    for (int rowset = 0; rowset < data.kRowsets; ++rowset) {
        const auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto writer, DeltaWriterBuilder()
                                             .set_tablet_manager(_tablet_mgr.get())
                                             .set_tablet_id(tablet_id)
                                             .set_txn_id(txn_id)
                                             .set_partition_id(partition_id)
                                             .set_schema_id(schema->id())
                                             .set_mem_tracker(_mem_tracker.get())
                                             .set_profile(&_dummy_runtime_profile)
                                             .build());
        ASSERT_OK(writer->open());
        for (int segment = 0; segment < data.kSegmentsPerRowset; ++segment) {
            if (unique) {
                for (const auto& chunk : data.make_unique_chunks(chunk_schema, rowset, segment)) {
                    ASSERT_OK(writer->write(*chunk, indexes.data(), chunk->num_rows()));
                }
            } else {
                auto chunk = data.make_chunk(chunk_schema, rowset, segment);
                ASSERT_OK(writer->write(*chunk, indexes.data(), chunk->num_rows()));
            }
            ASSERT_OK(writer->flush());
        }
        ASSERT_OK(writer->finish_with_txnlog());
        writer->close();
        ASSERT_OK(publish_single_version(tablet_id, ++version, txn_id).status());
    }

    // Archive the input schema without changing any column.
    const bool saved_alter_struct = config::lake_enable_alter_struct;
    DeferOp restore_config([&] { config::lake_enable_alter_struct = saved_alter_struct; });
    config::lake_enable_alter_struct = true;
    TxnLogPB alter;
    alter.set_tablet_id(tablet_id);
    alter.set_txn_id(next_id());
    auto* current_schema = alter.mutable_op_alter_metadata()->add_metadata_update_infos()->mutable_tablet_schema();
    current_schema->CopyFrom(metadata->schema());
    current_schema->set_id(next_id());
    current_schema->set_schema_version(metadata->schema().schema_version() + 1);
    ASSERT_OK(_tablet_mgr->put_txn_log(alter));
    ASSIGN_OR_ABORT(auto before, publish_single_version(tablet_id, ++version, alter.txn_id()));
    ASSERT_EQ(data.kRowsets, before->rowsets_size());
    std::set<std::string> input_segments;
    for (const auto& rowset : before->rowsets()) {
        ASSERT_EQ(data.kSegmentsPerRowset, rowset.segment_metas_size());
        ASSERT_EQ(schema->id(), before->rowset_to_schema().at(rowset.id()));
        for (const auto& segment : rowset.segment_metas()) {
            input_segments.insert(segment.filename());
        }
    }

    if (unique) {
        for (bool skip : {false, true}) {
            TabletReader reader(_tablet_mgr.get(), before, chunk_schema);
            ASSERT_OK(reader.prepare());
            TabletReaderParams params;
            params.chunk_size = 3; // An equal-key group spans several reader chunks.
            params.skip_aggregation = skip;
            ASSERT_OK(reader.open(params));
            ASSERT_NO_FATAL_FAILURE(data.check_unique_rows(&reader, chunk_schema, skip));
        }
    }
    const auto txn_id = next_id();
    CompactionTaskContext context(txn_id, tablet_id, version, false, false, nullptr);
    ASSIGN_OR_ABORT(auto task, _tablet_mgr->compact(&context));
    ASSERT_NO_FATAL_FAILURE(check_task(task));
    ASSERT_OK(task->execute(CompactionTask::kNoCancelFn));
    ASSIGN_OR_ABORT(auto log, _tablet_mgr->get_txn_log(tablet_id, txn_id));
    ASSERT_TRUE(log->has_op_compaction());
    const auto& op = log->op_compaction();
    ASSERT_EQ(before->rowsets_size(), op.input_rowsets_size());
    for (int i = 0; i < op.input_rowsets_size(); ++i) {
        ASSERT_EQ(before->rowsets(i).id(), op.input_rowsets(i));
    }
    ASSERT_EQ(unique ? data.kUniqueRows : data.kRows, op.output_rowset().num_rows());
    ASSERT_GT(op.output_rowset().segment_metas_size(), 0);
    for (const auto& segment : op.output_rowset().segment_metas()) {
        ASSERT_EQ(0, input_segments.count(segment.filename()));
    }

    ASSERT_OK(publish_single_version(tablet_id, ++version, txn_id).status());
    TabletManager reopened(_tablet_mgr->location_provider(), 0, 0);
    ASSIGN_OR_ABORT(auto after, reopened.get_tablet_metadata(tablet_id, version, false));
    ASSERT_EQ(version, after->version());
    ASSERT_EQ(keys_type, after->schema().keys_type());
    ASSERT_EQ(1, after->rowsets_size());
    const auto& output = after->rowsets(0);
    ASSERT_EQ(before->next_rowset_id(), output.id());
    ASSERT_EQ(version, output.version());
    ASSERT_EQ(op.output_rowset().segment_metas_size(), output.segment_metas_size());
    for (int i = 0; i < output.segment_metas_size(); ++i) {
        ASSERT_EQ(op.output_rowset().segment_metas(i).filename(), output.segment_metas(i).filename());
    }
    ASSERT_EQ(1, after->rowset_to_schema().size());
    ASSERT_EQ(schema->id(), after->rowset_to_schema().at(output.id()));
    const auto persisted_schema = TabletSchema::create(after->historical_schemas().at(schema->id()));
    auto persisted_chunk_schema = ChunkHelper::convert_schema(persisted_schema);
    TabletReader reader(&reopened, after, persisted_chunk_schema);
    ASSERT_OK(reader.prepare());
    TabletReaderParams params;
    params.lake_io_opts.fill_data_cache = false;
    params.lake_io_opts.fill_metadata_cache = false;
    ASSERT_OK(reader.open(params));
    if (unique) {
        ASSERT_EQ(keys_type, persisted_schema->keys_type());
        ASSERT_NO_FATAL_FAILURE(data.check_unique_rows(&reader, persisted_chunk_schema));
    } else {
        ASSERT_NO_FATAL_FAILURE(data.check_rows(&reader, persisted_chunk_schema));
    }
}

TEST_P(LakeDuplicateKeyCompactionTest, native_geo_compaction) {
    ASSERT_NO_FATAL_FAILURE(check_native_geo_compaction(DUP_KEYS));
}

TEST_P(LakeDuplicateKeyCompactionTest, test1) {
    // Prepare data for writing
    auto chunk0 = generate_data(kChunkSize);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) {
        indexes[i] = i;
    }

    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    for (int i = 0; i < 3; i++) {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // Publish version
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }
    ASSERT_EQ(kChunkSize * 3, read(version));

    auto txn_id = next_id();
    auto task_context = std::make_unique<CompactionTaskContext>(txn_id, tablet_id, version, false, false, nullptr);
    ASSIGN_OR_ABORT(auto task, _tablet_mgr->compact(task_context.get()));
    check_task(task);
    ASSERT_OK(task->execute(CompactionTask::kNoCancelFn));
    EXPECT_EQ(100, task_context->progress.value());
    ASSERT_OK(publish_single_version(_tablet_metadata->id(), version + 1, txn_id).status());
    version++;
    ASSERT_EQ(kChunkSize * 3, read(version));

    ASSIGN_OR_ABORT(auto new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    if (GetParam().enable_size_tiered_compaction_strategy) {
        ASSERT_EQ(0, new_tablet_metadata->cumulative_point());
    } else {
        ASSERT_EQ(1, new_tablet_metadata->cumulative_point());
    }
    ASSERT_EQ(1, new_tablet_metadata->rowsets_size());
}

// A compaction whose input rowsets were all replaced before it publishes, as a full replication from a shared-nothing
// cluster does, publishes as a no-op and its output files are deleted.
TEST_P(LakeDuplicateKeyCompactionTest, test_publish_compaction_with_replaced_inputs) {
    auto chunk0 = generate_data(kChunkSize);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) {
        indexes[i] = i;
    }

    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    for (int i = 0; i < 3; i++) {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }
    ASSIGN_OR_ABORT(auto input_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));

    // Two compactions over the same inputs. The first one replaces them.
    auto txn_id1 = next_id();
    auto txn_id2 = next_id();
    for (auto txn_id : {txn_id1, txn_id2}) {
        auto task_context = std::make_unique<CompactionTaskContext>(txn_id, tablet_id, version, false, false, nullptr);
        ASSIGN_OR_ABORT(auto task, _tablet_mgr->compact(task_context.get()));
        ASSERT_OK(task->execute(CompactionTask::kNoCancelFn));
    }
    ASSIGN_OR_ABORT(auto metadata1, publish_single_version(tablet_id, version + 1, txn_id1));
    version++;
    ASSERT_EQ(1, metadata1->rowsets_size());

    ASSIGN_OR_ABORT(auto txn_log2, _tablet_mgr->get_txn_log(tablet_id, txn_id2));
    ASSIGN_OR_ABORT(auto metadata2, publish_single_version(tablet_id, version + 1, txn_id2));
    version++;
    ASSERT_EQ(1, metadata2->rowsets_size());
    ASSERT_EQ(metadata1->rowsets(0).id(), metadata2->rowsets(0).id());
    ASSERT_EQ(metadata1->cumulative_point(), metadata2->cumulative_point());
    ASSERT_EQ(kChunkSize * 3, read(version));

    // So does a parallel compaction over the same inputs.
    auto txn_id3 = next_id();
    auto txn_log3 = std::make_shared<TxnLog>();
    txn_log3->set_tablet_id(tablet_id);
    txn_log3->set_txn_id(txn_id3);
    auto* subtask = txn_log3->mutable_op_parallel_compaction()->add_subtask_compactions();
    for (const auto& rowset : input_metadata->rowsets()) {
        subtask->add_input_rowsets(rowset.id());
    }
    subtask->mutable_output_rowset()->add_segment_metas()->set_filename(gen_segment_filename(txn_id3));
    auto output3 = _tablet_mgr->segment_location(tablet_id, subtask->output_rowset().segment_metas(0).filename());
    {
        ASSIGN_OR_ABORT(auto file, fs::new_writable_file(output3));
        ASSERT_OK(file->append("x"));
        ASSERT_OK(file->close());
    }
    ASSERT_OK(_tablet_mgr->put_txn_log(txn_log3));
    ASSIGN_OR_ABORT(auto metadata3, publish_single_version(tablet_id, version + 1, txn_id3));
    version++;
    ASSERT_EQ(1, metadata3->rowsets_size());
    ASSERT_EQ(metadata1->rowsets(0).id(), metadata3->rowsets(0).id());
    ASSERT_EQ(metadata1->cumulative_point(), metadata3->cumulative_point());
    ASSERT_EQ(kChunkSize * 3, read(version));

    // A parallel compaction with one subtask over live inputs is not dropped: it fails as before and keeps its outputs.
    auto txn_id4 = next_id();
    auto txn_log4 = std::make_shared<TxnLog>();
    txn_log4->set_tablet_id(tablet_id);
    txn_log4->set_txn_id(txn_id4);
    std::vector<std::string> outputs4;
    for (const auto* metadata : {input_metadata.get(), metadata3.get()}) {
        auto* subtask4 = txn_log4->mutable_op_parallel_compaction()->add_subtask_compactions();
        for (const auto& rowset : metadata->rowsets()) {
            subtask4->add_input_rowsets(rowset.id());
        }
        subtask4->mutable_output_rowset()->add_segment_metas()->set_filename(gen_segment_filename(txn_id4));
        outputs4.push_back(
                _tablet_mgr->segment_location(tablet_id, subtask4->output_rowset().segment_metas(0).filename()));
        ASSIGN_OR_ABORT(auto file, fs::new_writable_file(outputs4.back()));
        ASSERT_OK(file->append("x"));
        ASSERT_OK(file->close());
    }
    ASSERT_OK(_tablet_mgr->put_txn_log(txn_log4));
    ASSERT_FALSE(publish_single_version(tablet_id, version + 1, txn_id4).ok());

    // With no rowset left, a compaction over the consumed inputs publishes as a no-op too.
    auto txn_id5 = next_id();
    auto txn_id6 = next_id();
    for (auto txn_id : {txn_id5, txn_id6}) {
        auto txn_log = std::make_shared<TxnLog>();
        txn_log->set_tablet_id(tablet_id);
        txn_log->set_txn_id(txn_id);
        txn_log->mutable_op_compaction()->add_input_rowsets(metadata3->rowsets(0).id());
        ASSERT_OK(_tablet_mgr->put_txn_log(txn_log));
    }
    ASSIGN_OR_ABORT(auto metadata5, publish_single_version(tablet_id, version + 1, txn_id5));
    version++;
    ASSERT_EQ(0, metadata5->rowsets_size());
    ASSIGN_OR_ABORT(auto metadata6, publish_single_version(tablet_id, version + 1, txn_id6));
    version++;
    ASSERT_EQ(0, metadata6->rowsets_size());

    StorageEngine::instance()->wait_storage_cleanup_tasks();
    for (const auto& segment : txn_log2->op_compaction().output_rowset().segment_metas()) {
        EXPECT_FALSE(fs::path_exist(_tablet_mgr->segment_location(tablet_id, segment.filename())));
    }
    EXPECT_FALSE(fs::path_exist(output3));
    for (const auto& path : outputs4) {
        EXPECT_TRUE(fs::path_exist(path)) << path;
    }
}

// Pins the cache-fill flags that reach SegmentReadOptions from the compaction read path:
//  - fill_data_cache must follow the per-algorithm config, not a hardcoded value;
//  - with hold_segments on (the default), neither algorithm may fill the shared metadata cache:
//    the task reuses the Segment objects held on the Rowset instance, and its inputs are deleted
//    right after compaction, so filling would only evict neighbors' entries;
//  - with the hold_segments kill switch off, horizontal compaction must keep fill_metadata_cache
//    on, so the read pass reuses the segments already opened by calculate_chunk_size() instead of
//    re-reading every footer (covered by test_compaction_read_cache_options_no_hold below).
// The two data-cache configs are deliberately set to opposite values so that a hardcoded flag on
// either side would fail here rather than accidentally match the expectation.
TEST_P(LakeDuplicateKeyCompactionTest, test_compaction_read_cache_options) {
    auto chunk0 = generate_data(kChunkSize);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) {
        indexes[i] = i;
    }

    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    for (int i = 0; i < 3; i++) {
        auto write_txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(write_txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, write_txn_id).status());
        version++;
    }

    const bool horizontal = GetParam().algorithm == HORIZONTAL_COMPACTION;
    const bool saved_horizontal_fill = config::lake_enable_horizontal_compaction_fill_data_cache;
    const bool saved_vertical_fill = config::lake_enable_vertical_compaction_fill_data_cache;
    const bool saved_hold = config::lake_compaction_hold_input_segments;
    config::lake_enable_horizontal_compaction_fill_data_cache = true;
    config::lake_enable_vertical_compaction_fill_data_cache = false;
    config::lake_compaction_hold_input_segments = true;
    DeferOp restore_config([&]() {
        config::lake_enable_horizontal_compaction_fill_data_cache = saved_horizontal_fill;
        config::lake_enable_vertical_compaction_fill_data_cache = saved_vertical_fill;
        config::lake_compaction_hold_input_segments = saved_hold;
    });

    bool seen = false;
    bool fill_data_cache = !horizontal;
    bool fill_metadata_cache = true;
    SyncPoint::GetInstance()->EnableProcessing();
    SyncPoint::GetInstance()->SetCallBack("Rowset::read::seg_options", [&](void* arg) {
        auto* seg_options = static_cast<SegmentReadOptions*>(arg);
        seen = true;
        fill_data_cache = seg_options->lake_io_opts.fill_data_cache;
        fill_metadata_cache = seg_options->lake_io_opts.fill_metadata_cache;
    });
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("Rowset::read::seg_options");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    auto txn_id = next_id();
    auto task_context = std::make_unique<CompactionTaskContext>(txn_id, tablet_id, version, false, false, nullptr);
    ASSIGN_OR_ABORT(auto task, _tablet_mgr->compact(task_context.get()));
    check_task(task);
    ASSERT_OK(task->execute(CompactionTask::kNoCancelFn));

    ASSERT_TRUE(seen);
    EXPECT_EQ(horizontal, fill_data_cache);
    EXPECT_FALSE(fill_metadata_cache);
}

// The kill-switch leg of the contract pinned above: with hold_segments off, the task depends on
// the shared metadata cache again, so horizontal compaction must fill it (cross-phase reuse) and
// vertical must not (its reader path never did).
TEST_P(LakeDuplicateKeyCompactionTest, test_compaction_read_cache_options_no_hold) {
    auto chunk0 = generate_data(kChunkSize);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) {
        indexes[i] = i;
    }

    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    for (int i = 0; i < 3; i++) {
        auto write_txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(write_txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, write_txn_id).status());
        version++;
    }

    const bool horizontal = GetParam().algorithm == HORIZONTAL_COMPACTION;
    const bool saved_horizontal_fill = config::lake_enable_horizontal_compaction_fill_data_cache;
    const bool saved_vertical_fill = config::lake_enable_vertical_compaction_fill_data_cache;
    const bool saved_hold = config::lake_compaction_hold_input_segments;
    config::lake_enable_horizontal_compaction_fill_data_cache = true;
    config::lake_enable_vertical_compaction_fill_data_cache = false;
    config::lake_compaction_hold_input_segments = false;
    DeferOp restore_config([&]() {
        config::lake_enable_horizontal_compaction_fill_data_cache = saved_horizontal_fill;
        config::lake_enable_vertical_compaction_fill_data_cache = saved_vertical_fill;
        config::lake_compaction_hold_input_segments = saved_hold;
    });

    bool seen = false;
    bool fill_data_cache = !horizontal;
    bool fill_metadata_cache = !horizontal;
    SyncPoint::GetInstance()->EnableProcessing();
    SyncPoint::GetInstance()->SetCallBack("Rowset::read::seg_options", [&](void* arg) {
        auto* seg_options = static_cast<SegmentReadOptions*>(arg);
        seen = true;
        fill_data_cache = seg_options->lake_io_opts.fill_data_cache;
        fill_metadata_cache = seg_options->lake_io_opts.fill_metadata_cache;
    });
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("Rowset::read::seg_options");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    auto txn_id = next_id();
    auto task_context = std::make_unique<CompactionTaskContext>(txn_id, tablet_id, version, false, false, nullptr);
    ASSIGN_OR_ABORT(auto task, _tablet_mgr->compact(task_context.get()));
    check_task(task);
    ASSERT_OK(task->execute(CompactionTask::kNoCancelFn));

    ASSERT_TRUE(seen);
    EXPECT_EQ(horizontal, fill_data_cache);
    EXPECT_EQ(horizontal, fill_metadata_cache);
}

TEST_P(LakeDuplicateKeyCompactionTest, test_skip_write_txnlog) {
    // Prepare data for writing
    auto chunk0 = generate_data(kChunkSize);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) {
        indexes[i] = i;
    }

    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    for (int i = 0; i < 3; i++) {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // Publish version
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }
    ASSERT_EQ(kChunkSize * 3, read(version));

    auto txn_id = next_id();
    auto task_context = std::make_unique<CompactionTaskContext>(txn_id, tablet_id, version, false, true, nullptr);
    ASSIGN_OR_ABORT(auto task, _tablet_mgr->compact(task_context.get()));
    check_task(task);
    ASSERT_OK(task->execute(CompactionTask::kNoCancelFn));
    EXPECT_EQ(100, task_context->progress.value());
    EXPECT_TRUE(task_context->skip_write_txnlog);
    EXPECT_TRUE(task_context->txn_log != nullptr);
}

// The table's enable_tablet_write_log property, carried by CompactRequest onto the task context, makes the task record
// its compaction in be_tablet_write_log while config::enable_tablet_write_log is off. A task without it records nothing.
TEST_P(LakeDuplicateKeyCompactionTest, test_tablet_write_log_enabled_by_request) {
    ConfigResetGuard<bool> guard(&config::enable_tablet_write_log, false);
    auto chunk0 = generate_data(kChunkSize);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) {
        indexes[i] = i;
    }

    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    for (int i = 0; i < 3; i++) {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }

    const int64_t table_id = 102;
    for (bool enable : {false, true}) {
        auto txn_id = next_id();
        auto task_context = std::make_unique<CompactionTaskContext>(txn_id, tablet_id, version, false, true, nullptr,
                                                                    table_id, _partition_id);
        task_context->enable_tablet_write_log = enable;
        ASSIGN_OR_ABORT(auto task, _tablet_mgr->compact(task_context.get()));
        check_task(task);
        ASSERT_OK(task->execute(CompactionTask::kNoCancelFn));

        std::vector<TabletWriteLogEntry> records;
        for (auto& entry : TabletWriteLogManager::instance()->get_logs(-1, -1, tablet_id)) {
            if (entry.txn_id == txn_id) {
                records.push_back(std::move(entry));
            }
        }
        if (!enable) {
            EXPECT_TRUE(records.empty());
            continue;
        }
        ASSERT_EQ(1, records.size());
        EXPECT_EQ(LogType::COMPACTION, records[0].log_type);
        EXPECT_EQ(table_id, records[0].table_id);
        EXPECT_EQ(_partition_id, records[0].partition_id);
        EXPECT_EQ(kChunkSize * 3, records[0].input_rows);
        EXPECT_EQ(kChunkSize * 3, records[0].output_rows);
        EXPECT_EQ(GetParam().algorithm == VERTICAL_COMPACTION ? "vertical" : "horizontal", records[0].compaction_type);
    }
}

INSTANTIATE_TEST_SUITE_P(LakeDuplicateKeyCompactionTest, LakeDuplicateKeyCompactionTest,
                         ::testing::Values(CompactionParam{.algorithm = HORIZONTAL_COMPACTION,
                                                           .enable_size_tiered_compaction_strategy = true},
                                           CompactionParam{.algorithm = HORIZONTAL_COMPACTION,
                                                           .enable_size_tiered_compaction_strategy = false},
                                           CompactionParam{.algorithm = VERTICAL_COMPACTION,
                                                           .vertical_compaction_max_columns_per_group = 1,
                                                           .enable_size_tiered_compaction_strategy = true},
                                           CompactionParam{.algorithm = VERTICAL_COMPACTION,
                                                           .vertical_compaction_max_columns_per_group = 1,
                                                           .enable_size_tiered_compaction_strategy = false}),
                         to_string_param_name);

TEST_P(LakeDuplicateKeyCompactionTest, test_empty_tablet) {
    auto version = 1;
    ASSERT_EQ(0, read(version));

    auto txn_id = next_id();
    auto tablet_id = _tablet_metadata->id();
    auto task_context = std::make_unique<CompactionTaskContext>(txn_id, tablet_id, version, false, false, nullptr);
    ASSIGN_OR_ABORT(auto task, _tablet_mgr->compact(task_context.get()));
    ASSERT_OK(task->execute(CompactionTask::kNoCancelFn));
    EXPECT_EQ(100, task_context->progress.value());
    ASSERT_OK(publish_single_version(_tablet_metadata->id(), version + 1, txn_id).status());
    version++;
    ASSERT_EQ(0, read(version));
}

// Regression test for SIGFPE in compaction when rowset metadata reports
// num_rows=0 but the underlying physical segments still contain readable
// rows. This simulates the state after an online tablet split where sub-tablet
// metadata inherits zeroed stats while the shared physical segments remain
// populated. Before the fix, the divide-by-zero in progress.update triggered
// a crash; after the fix, the guards skip the progress update and compaction
// completes normally.
TEST_P(LakeDuplicateKeyCompactionTest, test_zero_num_rows_no_crash) {
    auto chunk0 = generate_data(kChunkSize);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) {
        indexes[i] = i;
    }

    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    for (int i = 0; i < 3; i++) {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }
    ASSERT_EQ(kChunkSize * 3, read(version));

    // Simulate post-split metadata inconsistency: zero the per-rowset stats
    // while leaving the physical segments intact.
    {
        ASSIGN_OR_ABORT(auto tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
        auto mutated = std::make_shared<TabletMetadata>(*tablet_metadata);
        for (auto& rowset : *mutated->mutable_rowsets()) {
            rowset.set_num_rows(0);
            rowset.set_data_size(0);
        }
        mutated->set_version(version + 1);
        CHECK_OK(_tablet_mgr->put_tablet_metadata(*mutated));
        version++;
    }

    auto txn_id = next_id();
    auto task_context = std::make_unique<CompactionTaskContext>(txn_id, tablet_id, version, false, false, nullptr);
    ASSIGN_OR_ABORT(auto task, _tablet_mgr->compact(task_context.get()));
    check_task(task);
    ASSERT_OK(task->execute(CompactionTask::kNoCancelFn));
    EXPECT_EQ(100, task_context->progress.value());
}

// Exercise the parallel prefill with three INT columns and an ARRAY column, in single-column
// vertical passes and in one horizontal pass. The rows read back must be exactly the rows loaded.
class LakeWideDuplicateKeyCompactionTest : public LakeCompactionTest {
public:
    LakeWideDuplicateKeyCompactionTest() : LakeCompactionTest(kTestDirectory) {
        _tablet_metadata = generate_simple_tablet_metadata(DUP_KEYS);
        auto* schema = _tablet_metadata->mutable_schema();
        auto* c2 = schema->add_column();
        c2->set_unique_id(next_id());
        c2->set_name("c2");
        c2->set_type("INT");
        c2->set_is_nullable(false);
        c2->set_is_key(false);
        c2->set_aggregation("NONE");
        auto* c3 = schema->add_column();
        c3->set_unique_id(next_id());
        c3->set_name("c3");
        c3->set_type("ARRAY");
        c3->set_is_nullable(true);
        c3->set_is_key(false);
        c3->set_aggregation("NONE");
        auto* element = c3->add_children_columns();
        element->set_unique_id(next_id());
        element->set_name("element");
        element->set_type("INT");
        element->set_is_nullable(true);
        _tablet_schema = TabletSchema::create(_tablet_metadata->schema());
        _schema = std::make_shared<Schema>(ChunkHelper::convert_schema(_tablet_schema));
    }

protected:
    constexpr static const char* const kTestDirectory = "test_lake_wide_compaction_task";
    constexpr static const int kChunkSize = 12;

    void SetUp() override {
        LakeCompactionTest::SetUp();
        CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    }

    // c0, c1, c2 and the elements of c3 in order.
    using Row = std::tuple<int32_t, int32_t, int32_t, std::vector<int32_t>>;

    // c0 = a permutation of [0, n), the same keys in every rowset, so equal keys from different
    // rowsets meet in the merge. The values carry the rowset: c1 = 3 * c0 + 1000 * rowset,
    // c2 = 5 * c0 + 1000 * rowset, c3 = [c0, c0 + 1, rowset]. A value paired with another key, or
    // with the same key from another rowset, or array elements out of order, make a row that was
    // never loaded. The rows are also appended to `loaded`.
    Chunk generate_data(int n, int rowset, std::vector<Row>* loaded) {
        std::vector<int> v0(n);
        for (int i = 0; i < n; i++) {
            v0[i] = i;
        }
        std::shuffle(v0.begin(), v0.end(), std::default_random_engine{});
        auto c0 = Int32Column::create();
        auto c1 = Int32Column::create();
        auto c2 = Int32Column::create();
        auto elements = Int32Column::create();
        auto element_nulls = NullColumn::create();
        auto offsets = UInt32Column::create();
        auto array_nulls = NullColumn::create();
        offsets->append(0);
        for (int i = 0; i < n; i++) {
            const int32_t key = v0[i];
            const int32_t v1 = key * 3 + 1000 * rowset;
            const int32_t v2 = key * 5 + 1000 * rowset;
            const std::vector<int32_t> v3{key, key + 1, rowset};
            c0->append(key);
            c1->append(v1);
            c2->append(v2);
            for (int32_t e : v3) {
                elements->append(e);
                element_nulls->append(0);
            }
            offsets->append(static_cast<uint32_t>(elements->size()));
            array_nulls->append(0);
            loaded->emplace_back(key, v1, v2, v3);
        }
        auto array = ArrayColumn::create(NullableColumn::create(std::move(elements), std::move(element_nulls)),
                                         std::move(offsets));
        auto c3 = NullableColumn::create(std::move(array), std::move(array_nulls));
        return Chunk({std::move(c0), std::move(c1), std::move(c2), std::move(c3)}, _schema);
    }

    // Every row of `version`, sorted.
    std::vector<Row> read(int64_t version) {
        ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(_tablet_metadata->id(), version));
        auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), metadata, *_schema);
        CHECK_OK(reader->prepare());
        CHECK_OK(reader->open(TabletReaderParams()));
        auto chunk = ChunkFactory::new_chunk(*_schema, 128);
        std::vector<Row> rows;
        while (true) {
            auto st = reader->get_next(chunk.get());
            if (st.is_end_of_file()) {
                break;
            }
            CHECK_OK(st);
            for (size_t i = 0; i < chunk->num_rows(); i++) {
                std::vector<int32_t> v3;
                const auto array_datum = chunk->get_column_by_index(3)->get(i);
                for (const auto& e : array_datum.get_array()) {
                    v3.push_back(e.get_int32());
                }
                rows.emplace_back(chunk->get_column_by_index(0)->get(i).get_int32(),
                                  chunk->get_column_by_index(1)->get(i).get_int32(),
                                  chunk->get_column_by_index(2)->get(i).get_int32(), std::move(v3));
            }
            chunk->reset();
        }
        std::sort(rows.begin(), rows.end());
        return rows;
    }

    std::shared_ptr<TabletMetadata> _tablet_metadata;
    std::shared_ptr<TabletSchema> _tablet_schema;
    std::shared_ptr<Schema> _schema;
    int64_t _partition_id = next_id();
};

TEST_P(LakeWideDuplicateKeyCompactionTest, test_parallel_prefill) {
    const bool saved_prefill = config::enable_compaction_parallel_merge_init;
    config::enable_compaction_parallel_merge_init = true;
    DeferOp restore_config([&]() { config::enable_compaction_parallel_merge_init = saved_prefill; });

    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) {
        indexes[i] = i;
    }

    std::vector<Row> loaded;
    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    for (int i = 0; i < 3; i++) {
        auto chunk = generate_data(kChunkSize, i, &loaded);
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }
    std::sort(loaded.begin(), loaded.end());
    EXPECT_EQ(loaded, read(version));

    auto txn_id = next_id();
    auto task_context = std::make_unique<CompactionTaskContext>(txn_id, tablet_id, version, false, false, nullptr);
    ASSIGN_OR_ABORT(auto task, _tablet_mgr->compact(task_context.get()));
    check_task(task);
    ASSERT_OK(task->execute(CompactionTask::kNoCancelFn));
    EXPECT_EQ(100, task_context->progress.value());
    ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
    version++;
    EXPECT_EQ(loaded, read(version));

    ASSIGN_OR_ABORT(auto new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    ASSERT_EQ(1, new_tablet_metadata->rowsets_size());
}

INSTANTIATE_TEST_SUITE_P(LakeWideDuplicateKeyCompactionTest, LakeWideDuplicateKeyCompactionTest,
                         ::testing::Values(CompactionParam{.algorithm = HORIZONTAL_COMPACTION,
                                                           .enable_size_tiered_compaction_strategy = true},
                                           CompactionParam{.algorithm = VERTICAL_COMPACTION,
                                                           .vertical_compaction_max_columns_per_group = 1,
                                                           .enable_size_tiered_compaction_strategy = true}),
                         to_string_param_name);

class LakeDuplicateKeyOverlapSegmentsCompactionTest : public LakeCompactionTest {
public:
    LakeDuplicateKeyOverlapSegmentsCompactionTest() : LakeCompactionTest(kTestDirectory) {
        _tablet_metadata = generate_simple_tablet_metadata(DUP_KEYS);
        _tablet_schema = TabletSchema::create(_tablet_metadata->schema());
        _schema = std::make_shared<Schema>(ChunkHelper::convert_schema(_tablet_schema));
    }

protected:
    constexpr static const char* const kTestDirectory = "test_lake_compaction_task_duplicate_overlap_segments";
    constexpr static const int kChunkSize = 12;

    void SetUp() override {
        LakeCompactionTest::SetUp();
        CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    }

    Chunk generate_data(int64_t chunk_size) {
        std::vector<int> v0(chunk_size);
        std::vector<int> v1(chunk_size);
        for (int i = 0; i < chunk_size; i++) {
            v0[i] = i;
        }
        auto rng = std::default_random_engine{};
        std::shuffle(v0.begin(), v0.end(), rng);
        for (int i = 0; i < chunk_size; i++) {
            v1[i] = v0[i] * 3;
        }

        auto c0 = Int32Column::create();
        auto c1 = Int32Column::create();
        c0->append_numbers(v0.data(), v0.size() * sizeof(int));
        c1->append_numbers(v1.data(), v1.size() * sizeof(int));
        return Chunk({std::move(c0), std::move(c1)}, _schema);
    }

    int64_t read(int64_t version) {
        ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(_tablet_metadata->id(), version));
        auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), metadata, *_schema);
        CHECK_OK(reader->prepare());
        CHECK_OK(reader->open(TabletReaderParams()));
        auto chunk = ChunkFactory::new_chunk(*_schema, 128);
        int64_t ret = 0;
        while (true) {
            auto st = reader->get_next(chunk.get());
            if (st.is_end_of_file()) {
                break;
            }
            CHECK_OK(st);
            ret += chunk->num_rows();
            chunk->reset();
        }
        return ret;
    }

    std::shared_ptr<TabletMetadata> _tablet_metadata;
    std::shared_ptr<TabletSchema> _tablet_schema;
    std::shared_ptr<Schema> _schema;
    int64_t _partition_id = next_id();
};

TEST_P(LakeDuplicateKeyOverlapSegmentsCompactionTest, test) {
    // Prepare data for writing
    auto chunk0 = generate_data(kChunkSize);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) {
        indexes[i] = i;
    }

    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    for (int i = 0; i < 3; i++) {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        for (int j = 0; j < i + 1; ++j) {
            ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
            ASSERT_OK(delta_writer->flush());
        }
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // Publish version
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }
    ASSERT_EQ(kChunkSize * 6, read(version));

    // Cancelled compaction task
    {
        auto txn_id = next_id();
        auto task_context = std::make_unique<CompactionTaskContext>(txn_id, tablet_id, version, false, false, nullptr);
        ASSIGN_OR_ABORT(auto task, _tablet_mgr->compact(task_context.get()));
        check_task(task);
        auto st = task->execute(CompactionTask::kCancelledFn);
        EXPECT_EQ(0, task_context->progress.value());
        EXPECT_TRUE(st.is_aborted()) << st;
    }
    // Completed compaction task without error
    {
        auto txn_id = next_id();
        auto task_context = std::make_unique<CompactionTaskContext>(txn_id, tablet_id, version, false, false, nullptr);
        ASSIGN_OR_ABORT(auto task, _tablet_mgr->compact(task_context.get()));
        check_task(task);
        ASSERT_OK(task->execute(CompactionTask::kNoCancelFn));
        EXPECT_EQ(100, task_context->progress.value());
        ASSERT_OK(publish_single_version(_tablet_metadata->id(), version + 1, txn_id).status());
        version++;
        ASSERT_EQ(kChunkSize * 6, read(version));
    }

    // check metadata
    ASSIGN_OR_ABORT(auto new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    if (GetParam().enable_size_tiered_compaction_strategy) {
        ASSERT_EQ(0, new_tablet_metadata->cumulative_point());
    } else {
        ASSERT_EQ(1, new_tablet_metadata->cumulative_point());
    }
    ASSERT_EQ(1, new_tablet_metadata->rowsets_size());
    ASSERT_EQ(1, new_tablet_metadata->rowsets(0).segment_metas_size());

    // check data
    ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(_tablet_metadata->id(), version));
    auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), metadata, *_schema);
    CHECK_OK(reader->prepare());
    CHECK_OK(reader->open(TabletReaderParams()));
    auto chunk = ChunkFactory::new_chunk(*_schema, 128);
    auto st = reader->get_next(chunk.get());
    ASSERT_FALSE(st.is_end_of_file());
    ASSERT_EQ(kChunkSize * 6, chunk->num_rows());
    for (int i = 0; i < chunk->num_rows(); ++i) {
        auto row = chunk->get(i);
        ASSERT_EQ(i / 6, row.get(0).get_int32());
        ASSERT_EQ(i / 6 * 3, row.get(1).get_int32());
    }
    chunk->reset();
    st = reader->get_next(chunk.get());
    ASSERT_TRUE(st.is_end_of_file());
}

INSTANTIATE_TEST_SUITE_P(LakeDuplicateKeyOverlapSegmentsCompactionTest, LakeDuplicateKeyOverlapSegmentsCompactionTest,
                         ::testing::Values(CompactionParam{.algorithm = HORIZONTAL_COMPACTION,
                                                           .enable_size_tiered_compaction_strategy = true},
                                           CompactionParam{.algorithm = HORIZONTAL_COMPACTION,
                                                           .enable_size_tiered_compaction_strategy = false},
                                           CompactionParam{.algorithm = VERTICAL_COMPACTION,
                                                           .vertical_compaction_max_columns_per_group = 1,
                                                           .enable_size_tiered_compaction_strategy = true},
                                           CompactionParam{.algorithm = VERTICAL_COMPACTION,
                                                           .vertical_compaction_max_columns_per_group = 1,
                                                           .enable_size_tiered_compaction_strategy = false}),
                         to_string_param_name);

class LakeUniqueKeyCompactionTest : public LakeCompactionTest {
public:
    LakeUniqueKeyCompactionTest() : LakeCompactionTest(kTestDirectory) {
        _tablet_metadata = generate_simple_tablet_metadata(UNIQUE_KEYS);
        _tablet_schema = TabletSchema::create(_tablet_metadata->schema());
        _schema = std::make_shared<Schema>(ChunkHelper::convert_schema(_tablet_schema));
    }

protected:
    constexpr static const char* const kTestDirectory = "test_lake_compaction_task_unique";
    constexpr static const int kChunkSize = 12;

    void SetUp() override {
        LakeCompactionTest::SetUp();
        CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    }

    Chunk generate_data(int64_t chunk_size) {
        std::vector<int> v0(chunk_size);
        std::vector<int> v1(chunk_size);
        for (int i = 0; i < chunk_size; i++) {
            v0[i] = i;
        }
        auto rng = std::default_random_engine{};
        std::shuffle(v0.begin(), v0.end(), rng);
        for (int i = 0; i < chunk_size; i++) {
            v1[i] = v0[i] * 3;
        }

        auto c0 = Int32Column::create();
        auto c1 = Int32Column::create();
        c0->append_numbers(v0.data(), v0.size() * sizeof(int));
        c1->append_numbers(v1.data(), v1.size() * sizeof(int));
        return Chunk({std::move(c0), std::move(c1)}, _schema);
    }

    int64_t read(int64_t version) {
        ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(_tablet_metadata->id(), version));
        auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), metadata, *_schema);
        CHECK_OK(reader->prepare());
        CHECK_OK(reader->open(TabletReaderParams()));
        auto chunk = ChunkFactory::new_chunk(*_schema, 128);
        int64_t ret = 0;
        while (true) {
            auto st = reader->get_next(chunk.get());
            if (st.is_end_of_file()) {
                break;
            }
            CHECK_OK(st);
            ret += chunk->num_rows();
            chunk->reset();
        }
        return ret;
    }

    std::shared_ptr<TabletMetadata> _tablet_metadata;
    std::shared_ptr<TabletSchema> _tablet_schema;
    std::shared_ptr<Schema> _schema;
    int64_t _partition_id = next_id();
};

TEST_P(LakeUniqueKeyCompactionTest, native_geo_unique_key_compaction) {
    ASSERT_NO_FATAL_FAILURE(check_native_geo_compaction(UNIQUE_KEYS));
}

TEST_P(LakeUniqueKeyCompactionTest, test1) {
    // Prepare data for writing
    auto chunk0 = generate_data(kChunkSize);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) {
        indexes[i] = i;
    }

    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    for (int i = 0; i < 3; i++) {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // Publish version
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }
    ASSERT_EQ(kChunkSize, read(version));

    auto txn_id = next_id();
    auto task_context = std::make_unique<CompactionTaskContext>(txn_id, tablet_id, version, false, false, nullptr);
    ASSIGN_OR_ABORT(auto task, _tablet_mgr->compact(task_context.get()));
    check_task(task);
    ASSERT_OK(task->execute(CompactionTask::kNoCancelFn));
    EXPECT_EQ(100, task_context->progress.value());
    ASSERT_OK(publish_single_version(_tablet_metadata->id(), version + 1, txn_id).status());
    version++;
    ASSERT_EQ(kChunkSize, read(version));

    ASSIGN_OR_ABORT(auto new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    if (GetParam().enable_size_tiered_compaction_strategy) {
        ASSERT_EQ(0, new_tablet_metadata->cumulative_point());
    } else {
        ASSERT_EQ(1, new_tablet_metadata->cumulative_point());
    }
    ASSERT_EQ(1, new_tablet_metadata->rowsets_size());
}

INSTANTIATE_TEST_SUITE_P(LakeUniqueKeyCompactionTest, LakeUniqueKeyCompactionTest,
                         ::testing::Values(CompactionParam{.algorithm = HORIZONTAL_COMPACTION,
                                                           .enable_size_tiered_compaction_strategy = true},
                                           CompactionParam{.algorithm = HORIZONTAL_COMPACTION,
                                                           .enable_size_tiered_compaction_strategy = false},
                                           CompactionParam{.algorithm = VERTICAL_COMPACTION,
                                                           .vertical_compaction_max_columns_per_group = 1,
                                                           .enable_size_tiered_compaction_strategy = true},
                                           CompactionParam{.algorithm = VERTICAL_COMPACTION,
                                                           .vertical_compaction_max_columns_per_group = 1,
                                                           .enable_size_tiered_compaction_strategy = false}),
                         to_string_param_name);

class LakeUniqueKeyCompactionWithDeleteTest : public LakeCompactionTest {
public:
    LakeUniqueKeyCompactionWithDeleteTest() : LakeCompactionTest(kTestDirectory) {
        _tablet_metadata = generate_simple_tablet_metadata(UNIQUE_KEYS);
        _tablet_schema = TabletSchema::create(_tablet_metadata->schema());
        _schema = std::make_shared<Schema>(ChunkHelper::convert_schema(_tablet_schema));
    }

protected:
    constexpr static const char* const kTestDirectory = "test_lake_compaction_task_unique_with_delete";
    constexpr static const int kChunkSize = 12;

    void SetUp() override {
        LakeCompactionTest::SetUp();
        CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    }

    Chunk generate_data(int64_t chunk_size) {
        std::vector<int> v0(chunk_size);
        std::vector<int> v1(chunk_size);
        for (int i = 0; i < chunk_size; i++) {
            v0[i] = i;
        }
        auto rng = std::default_random_engine{};
        std::shuffle(v0.begin(), v0.end(), rng);
        for (int i = 0; i < chunk_size; i++) {
            v1[i] = v0[i] * 3;
        }

        auto c0 = Int32Column::create();
        auto c1 = Int32Column::create();
        c0->append_numbers(v0.data(), v0.size() * sizeof(int));
        c1->append_numbers(v1.data(), v1.size() * sizeof(int));
        return Chunk({std::move(c0), std::move(c1)}, _schema);
    }

    int64_t read(int64_t version) {
        ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(_tablet_metadata->id(), version));
        auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), metadata, *_schema);
        CHECK_OK(reader->prepare());
        CHECK_OK(reader->open(TabletReaderParams()));
        auto chunk = ChunkFactory::new_chunk(*_schema, 128);
        int64_t ret = 0;
        while (true) {
            auto st = reader->get_next(chunk.get());
            if (st.is_end_of_file()) {
                break;
            }
            CHECK_OK(st);
            ret += chunk->num_rows();
            chunk->reset();
        }
        return ret;
    }

    std::shared_ptr<TabletMetadata> _tablet_metadata;
    std::shared_ptr<TabletSchema> _tablet_schema;
    std::shared_ptr<Schema> _schema;
    int64_t _partition_id = next_id();
};

TEST_P(LakeUniqueKeyCompactionWithDeleteTest, test_base_compaction_with_delete) {
    // Prepare data for writing
    auto chunk0 = generate_data(kChunkSize);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) {
        indexes[i] = i;
    }

    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    for (int i = 0; i < 3; i++) {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        // Publish version
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }
    ASSERT_EQ(kChunkSize, read(version));

    // add delete rowset version
    {
        ASSIGN_OR_ABORT(auto tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
        auto new_delete_metadata = std::make_shared<TabletMetadata>(*tablet_metadata);
        auto* rowset = new_delete_metadata->add_rowsets();
        rowset->set_overlapped(false);
        rowset->set_num_rows(0);
        rowset->set_data_size(0);

        auto* delete_predicate = rowset->mutable_delete_predicate();
        delete_predicate->set_version(-1);
        // delete c0 < 4
        auto* binary_predicate = delete_predicate->add_binary_predicates();
        binary_predicate->set_column_name("c0");
        binary_predicate->set_op("<");
        binary_predicate->set_value("4");

        new_delete_metadata->set_version(version + 1);
        new_delete_metadata->set_cumulative_point(new_delete_metadata->rowsets_size());
        CHECK_OK(_tablet_mgr->put_tablet_metadata(*new_delete_metadata));

        version++;
    }

    auto txn_id = next_id();
    auto task_context = std::make_unique<CompactionTaskContext>(txn_id, tablet_id, version, false, false, nullptr);
    ASSIGN_OR_ABORT(auto task, _tablet_mgr->compact(task_context.get()));
    check_task(task);
    ASSERT_OK(task->execute(CompactionTask::kNoCancelFn));
    EXPECT_EQ(100, task_context->progress.value());
    ASSERT_OK(publish_single_version(_tablet_metadata->id(), version + 1, txn_id).status());
    version++;
    ASSERT_EQ(kChunkSize - 4, read(version));

    ASSIGN_OR_ABORT(auto new_tablet_metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    if (GetParam().enable_size_tiered_compaction_strategy) {
        ASSERT_EQ(0, new_tablet_metadata->cumulative_point());
    } else {
        ASSERT_EQ(1, new_tablet_metadata->cumulative_point());
    }
    ASSERT_EQ(1, new_tablet_metadata->rowsets_size());
}

INSTANTIATE_TEST_SUITE_P(LakeUniqueKeyCompactionWithDeleteTest, LakeUniqueKeyCompactionWithDeleteTest,
                         ::testing::Values(CompactionParam{.algorithm = HORIZONTAL_COMPACTION,
                                                           .enable_size_tiered_compaction_strategy = true},
                                           CompactionParam{.algorithm = HORIZONTAL_COMPACTION,
                                                           .enable_size_tiered_compaction_strategy = false},
                                           CompactionParam{.algorithm = VERTICAL_COMPACTION,
                                                           .vertical_compaction_max_columns_per_group = 1,
                                                           .enable_size_tiered_compaction_strategy = true},
                                           CompactionParam{.algorithm = VERTICAL_COMPACTION,
                                                           .vertical_compaction_max_columns_per_group = 1,
                                                           .enable_size_tiered_compaction_strategy = false}),
                         to_string_param_name);

// A vertical compaction reads its column groups in turn. A JSON column in a later group than another JSON column
// must still be read through a flat layout, so its flat JSON compactor can stream like the first one's.
class LakeFlatJsonColumnsInGroupsCompactionTest : public TestBase {
public:
    LakeFlatJsonColumnsInGroupsCompactionTest() : TestBase(kTestDirectory) {}

protected:
    constexpr static const char* const kTestDirectory = "test_lake_flat_json_columns_in_groups";
    constexpr static int kRowsPerLoad = 3000;

    void SetUp() override {
        config::enable_size_tiered_compaction_strategy = true;
        config::min_cumulative_compaction_num_singleton_deltas = 1;
        // One column per group: c1 and c3 are read by different passes.
        config::vertical_compaction_max_columns_per_group = 1;
        config::enable_json_flat = true;
        clear_and_init_test_dir();
        // | c0 INT key | c1 JSON | c2 INT | c3 JSON |
        _tablet_metadata = std::make_shared<TabletMetadata>();
        _tablet_metadata->set_id(next_id());
        _tablet_metadata->set_version(1);
        _tablet_metadata->set_cumulative_point(0);
        _tablet_metadata->set_next_rowset_id(1);
        auto schema = _tablet_metadata->mutable_schema();
        schema->set_keys_type(DUP_KEYS);
        schema->set_id(next_id());
        schema->set_num_short_key_columns(1);
        schema->set_num_rows_per_row_block(65535);
        const std::vector<std::pair<std::string, std::string>> columns = {
                {"c0", "INT"}, {"c1", "JSON"}, {"c2", "INT"}, {"c3", "JSON"}};
        for (size_t i = 0; i < columns.size(); i++) {
            auto c = schema->add_column();
            c->set_unique_id(next_id());
            c->set_name(columns[i].first);
            c->set_type(columns[i].second);
            c->set_is_key(i == 0);
            c->set_is_nullable(false);
            if (i > 0) {
                c->set_aggregation("NONE");
            }
        }
        _tablet_schema = TabletSchema::create(*schema);
        _schema = std::make_shared<Schema>(ChunkHelper::convert_schema(_tablet_schema));
        CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    }

    void TearDown() override {
        config::enable_json_flat = _enable_json_flat;
        config::compaction_memory_limit_per_worker = _compaction_memory_limit_per_worker;
        config::vertical_compaction_max_columns_per_group = _vertical_compaction_max_columns_per_group;
        config::enable_size_tiered_compaction_strategy = _enable_size_tiered_compaction_strategy;
        config::min_cumulative_compaction_num_singleton_deltas = _min_cumulative_compaction_num_singleton_deltas;
        remove_test_dir_ignore_error();
    }

    static std::string json_of(int column, int key) {
        return fmt::format(R"({{"k{}": {}, "s": "v_{}", "d": {}}})", column, key, key % 97, key * 1.5);
    }

    void load(int first, int64_t* version) {
        auto c0 = Int32Column::create();
        auto c1 = JsonColumn::create();
        auto c2 = Int32Column::create();
        auto c3 = JsonColumn::create();
        for (int i = 0; i < kRowsPerLoad; i++) {
            const int key = first + i;
            c0->append(key);
            ASSIGN_OR_ABORT(auto j1, JsonValue::parse(json_of(1, key)));
            c1->append(&j1);
            c2->append(key * 2);
            ASSIGN_OR_ABORT(auto j3, JsonValue::parse(json_of(3, key)));
            c3->append(&j3);
        }
        Columns cols;
        cols.emplace_back(std::move(c0));
        cols.emplace_back(std::move(c1));
        cols.emplace_back(std::move(c2));
        cols.emplace_back(std::move(c3));
        Chunk chunk(std::move(cols), _schema);
        std::vector<uint32_t> indexes(kRowsPerLoad);
        std::iota(indexes.begin(), indexes.end(), 0);
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(_tablet_metadata->id())
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(_tablet_metadata->id(), *version + 1, txn_id).status());
        (*version)++;
    }

    std::shared_ptr<TabletMetadata> _tablet_metadata;
    std::shared_ptr<TabletSchema> _tablet_schema;
    std::shared_ptr<Schema> _schema;
    int64_t _partition_id = next_id();
    RuntimeProfile _dummy_runtime_profile{"dummy"};

private:
    bool _enable_json_flat = config::enable_json_flat;
    int64_t _compaction_memory_limit_per_worker = config::compaction_memory_limit_per_worker;
    int64_t _vertical_compaction_max_columns_per_group = config::vertical_compaction_max_columns_per_group;
    bool _enable_size_tiered_compaction_strategy = config::enable_size_tiered_compaction_strategy;
    int64_t _min_cumulative_compaction_num_singleton_deltas = config::min_cumulative_compaction_num_singleton_deltas;
};

TEST_F(LakeFlatJsonColumnsInGroupsCompactionTest, test_every_json_column_streams) {
    int64_t version = 1;
    for (int i = 0; i < 3; i++) {
        load(i * kRowsPerLoad, &version);
    }

    // A small budget makes a flat JSON compactor that can stream start streaming within its first chunks.
    config::compaction_memory_limit_per_worker = 1024 * 1024;
    const int64_t streamed_before = FlatJsonMetrics::instance()->flat_json_compaction_streaming_total.value();
    auto txn_id = next_id();
    auto task_context =
            std::make_unique<CompactionTaskContext>(txn_id, _tablet_metadata->id(), version, false, false, nullptr);
    ASSIGN_OR_ABORT(auto task, _tablet_mgr->compact(task_context.get()));
    ASSERT_TRUE(dynamic_cast<VerticalCompactionTask*>(task.get()) != nullptr);
    ASSERT_OK(task->execute(CompactionTask::kNoCancelFn));
    ASSERT_OK(publish_single_version(_tablet_metadata->id(), version + 1, txn_id).status());
    version++;
    // Both JSON columns streamed, not only the one in the first group that holds a JSON column.
    EXPECT_EQ(streamed_before + 2, FlatJsonMetrics::instance()->flat_json_compaction_streaming_total.value());

    ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(_tablet_metadata->id(), version));
    ASSERT_EQ(1, metadata->rowsets_size());
    auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), metadata, *_schema);
    ASSERT_OK(reader->prepare());
    ASSERT_OK(reader->open(TabletReaderParams()));
    std::vector<bool> seen(3 * kRowsPerLoad, false);
    auto chunk = ChunkFactory::new_chunk(*_schema, 1024);
    while (true) {
        auto st = reader->get_next(chunk.get());
        if (st.is_end_of_file()) {
            break;
        }
        ASSERT_OK(st);
        for (size_t i = 0; i < chunk->num_rows(); i++) {
            const int key = chunk->get_column_by_index(0)->get(i).get_int32();
            ASSERT_FALSE(seen[key]) << key;
            seen[key] = true;
            ASSERT_EQ(key * 2, chunk->get_column_by_index(2)->get(i).get_int32());
            for (int column : {1, 3}) {
                ASSIGN_OR_ABORT(auto want, JsonValue::parse(json_of(column, key)));
                ASSERT_EQ(want.to_string_uncheck(),
                          chunk->get_column_by_index(column)->get(i).get_json()->to_string_uncheck())
                        << "c" << column << " key " << key;
            }
        }
        chunk->reset();
    }
    EXPECT_EQ(3 * kRowsPerLoad, std::count(seen.begin(), seen.end(), true));
}

// A fast DROP COLUMN leaves the rowsets written before it on their own schema, so each of their segments has one
// column reader more than the compaction output schema has columns. Horizontal compaction sizes its read chunk from
// the readers of the output columns and must not index the output schema by the segment's reader count, which reads
// past the end of the output columns (a DCHECK failure in debug and ASAN builds).
class LakeCompactionAfterFastDropColumnTest : public TestBase {
public:
    LakeCompactionAfterFastDropColumnTest() : TestBase(kTestDirectory) {}

protected:
    constexpr static const char* const kTestDirectory = "test_lake_compaction_after_fast_drop_column";
    constexpr static int kRowsPerLoad = 12;

    void SetUp() override {
        // Two columns are left after the drop and at most five go in one group: horizontal compaction.
        config::vertical_compaction_max_columns_per_group = 5;
        clear_and_init_test_dir();
    }

    void TearDown() override {
        config::vertical_compaction_max_columns_per_group = _vertical_compaction_max_columns_per_group;
        remove_test_dir_ignore_error();
    }

    // What every load writes into column |name| of the row whose key is |key|.
    static int value_of(std::string_view name, int key) {
        if (name == "c1") {
            return key * 3;
        }
        if (name == "c2") {
            return key * 5;
        }
        return key;
    }

    // Loads the keys [first, first + kRowsPerLoad) into the columns of |schema| and publishes the next version.
    void load(int64_t tablet_id, const TabletSchemaCSPtr& schema, int first, int64_t* version) {
        Columns columns;
        for (const auto& column : schema->columns()) {
            auto data = Int32Column::create();
            for (int key = first; key < first + kRowsPerLoad; key++) {
                data->append(value_of(column.name(), key));
            }
            columns.emplace_back(std::move(data));
        }
        Chunk chunk(std::move(columns), std::make_shared<Schema>(ChunkHelper::convert_schema(schema)));
        std::vector<uint32_t> indexes(kRowsPerLoad);
        std::iota(indexes.begin(), indexes.end(), 0);
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(schema->id())
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, *version + 1, txn_id).status());
        (*version)++;
    }

    // Reads |version| through |schema| and checks that it holds each key of [0, num_rows) once, with every column at
    // the value the loads wrote.
    void check_rows(int64_t tablet_id, int64_t version, const TabletSchemaCSPtr& schema, int num_rows) {
        ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
        auto read_schema = ChunkHelper::convert_schema(schema);
        auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), metadata, read_schema);
        ASSERT_OK(reader->prepare());
        ASSERT_OK(reader->open(TabletReaderParams()));
        auto chunk = ChunkFactory::new_chunk(read_schema, 128);
        std::vector<bool> seen(num_rows, false);
        while (true) {
            auto st = reader->get_next(chunk.get());
            if (st.is_end_of_file()) {
                break;
            }
            ASSERT_OK(st);
            ASSERT_EQ(schema->num_columns(), chunk->num_columns());
            for (size_t row = 0; row < chunk->num_rows(); row++) {
                const int key = chunk->get_column_by_index(0)->get(row).get_int32();
                ASSERT_TRUE(key >= 0 && key < num_rows) << key;
                ASSERT_FALSE(seen[key]) << key;
                seen[key] = true;
                for (size_t col = 1; col < schema->num_columns(); col++) {
                    const auto name = schema->column(col).name();
                    ASSERT_EQ(value_of(name, key), chunk->get_column_by_index(col)->get(row).get_int32())
                            << name << " key " << key;
                }
            }
            chunk->reset();
        }
        EXPECT_EQ(num_rows, std::count(seen.begin(), seen.end(), true));
    }

    void test_horizontal_compaction(KeysType keys_type);

    int64_t _partition_id = next_id();
    RuntimeProfile _dummy_runtime_profile{"dummy"};

private:
    int64_t _vertical_compaction_max_columns_per_group = config::vertical_compaction_max_columns_per_group;
};

void LakeCompactionAfterFastDropColumnTest::test_horizontal_compaction(KeysType keys_type) {
    // | c0 INT key | c1 INT | c2 INT |
    auto metadata = std::make_shared<TabletMetadata>();
    metadata->set_id(next_id());
    metadata->set_version(1);
    metadata->set_cumulative_point(0);
    metadata->set_next_rowset_id(1);
    if (keys_type == PRIMARY_KEYS) {
        metadata->set_enable_persistent_index(true);
        metadata->set_persistent_index_type(PersistentIndexTypePB::CLOUD_NATIVE);
    }
    auto* schema_pb = metadata->mutable_schema();
    schema_pb->set_keys_type(keys_type);
    schema_pb->set_id(next_id());
    schema_pb->set_num_short_key_columns(1);
    schema_pb->set_num_rows_per_row_block(65535);
    for (int i = 0; i < 3; i++) {
        auto* c = schema_pb->add_column();
        c->set_unique_id(next_id());
        c->set_name("c" + std::to_string(i));
        c->set_type("INT");
        c->set_is_key(i == 0);
        c->set_is_nullable(false);
        if (i > 0) {
            c->set_aggregation(keys_type == DUP_KEYS ? "NONE" : "REPLACE");
        }
    }
    const int64_t tablet_id = metadata->id();
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(*metadata));
    auto old_schema = TabletSchema::create(*schema_pb);
    int64_t version = 1;
    ASSERT_NO_FATAL_FAILURE(load(tablet_id, old_schema, 0, &version));
    ASSERT_NO_FATAL_FAILURE(load(tablet_id, old_schema, kRowsPerLoad, &version));

    // Fast DROP COLUMN c1: a metadata-only alter, which keeps both rowsets on the old schema.
    TabletSchemaPB new_schema_pb = *schema_pb;
    new_schema_pb.clear_column();
    for (const auto& column : schema_pb->column()) {
        if (column.name() != "c1") {
            new_schema_pb.add_column()->CopyFrom(column);
        }
    }
    new_schema_pb.set_id(next_id());
    new_schema_pb.set_schema_version(schema_pb->schema_version() + 1);
    ASSERT_OK(_tablet_mgr->create_schema_file(tablet_id, new_schema_pb));
    TxnLogPB alter_log;
    alter_log.set_tablet_id(tablet_id);
    alter_log.set_txn_id(next_id());
    alter_log.mutable_op_alter_metadata()->add_metadata_update_infos()->mutable_tablet_schema()->CopyFrom(
            new_schema_pb);
    ASSERT_OK(_tablet_mgr->put_txn_log(alter_log));
    ASSERT_OK(publish_single_version(tablet_id, version + 1, alter_log.txn_id()).status());
    version++;
    auto new_schema = TabletSchema::create(new_schema_pb);
    // A duplicate key compaction writes the newest schema among its inputs, so one input is loaded after the drop. A
    // primary key compaction writes the current schema whatever its inputs are.
    ASSERT_NO_FATAL_FAILURE(load(tablet_id, new_schema, 2 * kRowsPerLoad, &version));
    ASSERT_NO_FATAL_FAILURE(check_rows(tablet_id, version, new_schema, 3 * kRowsPerLoad));

    ASSIGN_OR_ABORT(auto before, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    ASSERT_EQ(3, before->rowsets_size());
    const uint32_t old_rowset_id = before->rowsets(0).id();
    ASSERT_EQ(1, before->rowset_to_schema().count(old_rowset_id));
    ASSERT_EQ(old_schema->id(), before->rowset_to_schema().at(old_rowset_id));
    {
        // The segment of a rowset loaded before the drop has a reader for each of the three old columns, one more
        // than the output schema has columns.
        auto rowsets = Rowset::get_rowsets(_tablet_mgr.get(), before);
        ASSIGN_OR_ABORT(auto old_segments, rowsets[0]->segments(false));
        ASSERT_EQ(1, old_segments.size());
        ASSERT_EQ(3, old_segments[0]->num_columns());
    }

    auto txn_id = next_id();
    auto context = std::make_unique<CompactionTaskContext>(txn_id, tablet_id, version, false, false, nullptr);
    ASSIGN_OR_ABORT(auto task, _tablet_mgr->compact(context.get(), Rowset::get_rowsets(_tablet_mgr.get(), before)));
    ASSERT_TRUE(dynamic_cast<HorizontalCompactionTask*>(task.get()) != nullptr);
    ASSERT_OK(task->execute(CompactionTask::kNoCancelFn));
    ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
    version++;

    ASSIGN_OR_ABORT(auto after, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    ASSERT_EQ(1, after->rowsets_size());
    const uint32_t output_rowset_id = after->rowsets(0).id();
    ASSERT_EQ(1, after->rowset_to_schema().count(output_rowset_id));
    ASSERT_EQ(new_schema->id(), after->rowset_to_schema().at(output_rowset_id));
    ASSERT_NO_FATAL_FAILURE(check_rows(tablet_id, version, new_schema, 3 * kRowsPerLoad));
}

TEST_F(LakeCompactionAfterFastDropColumnTest, test_duplicate_key_horizontal_compaction) {
    test_horizontal_compaction(DUP_KEYS);
}

TEST_F(LakeCompactionAfterFastDropColumnTest, test_primary_key_horizontal_compaction) {
    test_horizontal_compaction(PRIMARY_KEYS);
}

} // namespace starrocks::lake

int main(int argc, char** argv) {
    starrocks::init_test_env(argc, argv);
}
