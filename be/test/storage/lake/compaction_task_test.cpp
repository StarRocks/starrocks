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

#include <memory>
#include <numeric>
#include <random>

#include "column/chunk.h"
#include "column/datum_tuple.h"
#include "column/fixed_length_column.h"
#include "column/json_column.h"
#include "column/schema.h"
#include "common/config.h"
#include "common/logging.h"
#include "fs/fs_util.h"
#include "runtime/exec_env.h"
#include "storage/chunk_helper.h"
#include "storage/lake/compaction_test_utils.h"
#include "storage/lake/delta_writer.h"
#include "storage/lake/filenames.h"
#include "storage/lake/horizontal_compaction_task.h"
#include "storage/lake/tablet_manager.h"
#include "storage/lake/tablet_reader.h"
#include "storage/lake/vertical_compaction_task.h"
#include "storage/tablet_schema.h"
#include "test_util.h"
#include "testutil/assert.h"
#include "testutil/id_generator.h"
#include "testutil/init_test_env.h"
#include "util/json.h"
#include "util/starrocks_metrics.h"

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
        auto chunk = ChunkHelper::new_chunk(*_schema, 128);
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

    ExecEnv::GetInstance()->delete_file_thread_pool()->wait();
    for (const auto& segment : txn_log2->op_compaction().output_rowset().segment_metas()) {
        EXPECT_FALSE(fs::path_exist(_tablet_mgr->segment_location(tablet_id, segment.filename())));
    }
    EXPECT_FALSE(fs::path_exist(output3));
    for (const auto& path : outputs4) {
        EXPECT_TRUE(fs::path_exist(path)) << path;
    }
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

// https://github.com/StarRocks/starrocks/issues/85561: vertical compaction replays the source order recorded in the
// key column group pass as indexes into the rowset iterators of every later pass, so every pass must build them in
// the same order. The reader reads the rowsets one at a time, never on load_rowset_thread_pool, whose refused
// submissions used to reorder them.
TEST_P(LakeDuplicateKeyCompactionTest, test_one_row_rowsets_keep_rows_intact) {
    // Three one-row rowsets, in this order. The key pass merges them as [B, C, A].
    const std::vector<int> keys{30, 10, 20};
    auto version = 1;
    auto tablet_id = _tablet_metadata->id();
    for (int key : keys) {
        auto c0 = Int32Column::create();
        auto c1 = Int32Column::create();
        c0->append(key);
        c1->append(key * 10);
        Chunk chunk({std::move(c0), std::move(c1)}, _schema);
        uint32_t index = 0;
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
        ASSERT_OK(delta_writer->write(chunk, &index, 1));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
        version++;
    }

    auto* rowset_pool = ExecEnv::GetInstance()->load_rowset_thread_pool();
    // A task counts as active while it runs, and as executed before it stops counting as active, so reading the
    // active count first never misses a task.
    auto rowset_pool_tasks = [rowset_pool]() {
        const int64_t active = rowset_pool->active_threads();
        return active + rowset_pool->total_executed_tasks();
    };
    const int64_t rowset_pool_tasks_before = rowset_pool_tasks();

    auto txn_id = next_id();
    auto task_context = std::make_unique<CompactionTaskContext>(txn_id, tablet_id, version, false, false, nullptr);
    ASSIGN_OR_ABORT(auto task, _tablet_mgr->compact(task_context.get()));
    check_task(task);
    ASSERT_OK(task->execute(CompactionTask::kNoCancelFn));
    EXPECT_EQ(rowset_pool_tasks_before, rowset_pool_tasks());
    ASSERT_OK(publish_single_version(tablet_id, version + 1, txn_id).status());
    version++;

    ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(tablet_id, version));
    ASSERT_EQ(1, metadata->rowsets_size());
    auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), metadata, *_schema);
    ASSERT_OK(reader->prepare());
    ASSERT_OK(reader->open(TabletReaderParams()));
    auto chunk = ChunkHelper::new_chunk(*_schema, 128);
    std::vector<std::pair<int, int>> rows;
    while (true) {
        chunk->reset();
        auto st = reader->get_next(chunk.get());
        if (st.is_end_of_file()) {
            break;
        }
        ASSERT_OK(st);
        for (size_t i = 0; i < chunk->num_rows(); ++i) {
            rows.emplace_back(chunk->get(i)[0].get_int32(), chunk->get(i)[1].get_int32());
        }
    }
    const std::vector<std::pair<int, int>> expected{{10, 100}, {20, 200}, {30, 300}};
    EXPECT_EQ(expected, rows);
}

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
        auto chunk = ChunkHelper::new_chunk(*_schema, 128);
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
    auto chunk = ChunkHelper::new_chunk(*_schema, 128);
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
        auto chunk = ChunkHelper::new_chunk(*_schema, 128);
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
        auto chunk = ChunkHelper::new_chunk(*_schema, 128);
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
    const int64_t streamed_before = StarRocksMetrics::instance()->flat_json_compaction_streaming_total.value();
    auto txn_id = next_id();
    auto task_context =
            std::make_unique<CompactionTaskContext>(txn_id, _tablet_metadata->id(), version, false, false, nullptr);
    ASSIGN_OR_ABORT(auto task, _tablet_mgr->compact(task_context.get()));
    ASSERT_TRUE(dynamic_cast<VerticalCompactionTask*>(task.get()) != nullptr);
    ASSERT_OK(task->execute(CompactionTask::kNoCancelFn));
    ASSERT_OK(publish_single_version(_tablet_metadata->id(), version + 1, txn_id).status());
    version++;
    // Both JSON columns streamed, not only the one in the first group that holds a JSON column.
    EXPECT_EQ(streamed_before + 2, StarRocksMetrics::instance()->flat_json_compaction_streaming_total.value());

    ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(_tablet_metadata->id(), version));
    ASSERT_EQ(1, metadata->rowsets_size());
    auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), metadata, *_schema);
    ASSERT_OK(reader->prepare());
    ASSERT_OK(reader->open(TabletReaderParams()));
    std::vector<bool> seen(3 * kRowsPerLoad, false);
    auto chunk = ChunkHelper::new_chunk(*_schema, 1024);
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

} // namespace starrocks::lake

int main(int argc, char** argv) {
    starrocks::init_test_env(argc, argv);
}
