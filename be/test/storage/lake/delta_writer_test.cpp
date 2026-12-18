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

#include "storage/lake/delta_writer.h"

#include <gtest/gtest.h>

#include <atomic>
#include <random>
#include <thread>

#include "base/testutil/assert.h"
#include "base/testutil/id_generator.h"
#include "base/testutil/sync_point.h"
#include "base/utility/defer_op.h"
#include "column/chunk.h"
#include "column/chunk_factory.h"
#include "column/datum_tuple.h"
#include "column/fixed_length_column.h"
#include "column/json_column.h"
#include "column/schema.h"
#include "common/config_ingest_fwd.h"
#include "common/config_json_flat_fwd.h"
#include "common/config_storage_fwd.h"
#include "common/logging.h"
#include "fs/bundle_file.h"
#include "fs/fs_factory.h"
#include "fs/fs_util.h"
#include "gutil/strings/substitute.h"
#include "runtime/mem_tracker.h"
#include "storage/chunk_helper.h"
#include "storage/lake/fixed_location_provider.h"
#include "storage/lake/join_path.h"
#include "storage/lake/lake_proto_normalizer.h"
#include "storage/lake/metacache.h"
#include "storage/lake/multi_node_write_txn_log.h"
#include "storage/lake/tablet_manager.h"
#include "storage/lake/tablet_reader.h"
#include "storage/lake/tablet_write_log_manager.h"
#include "storage/lake/tablet_writer.h"
#include "storage/lake/txn_log.h"
#include "storage/lake/versioned_tablet.h"
#include "storage/rowset/column_reader.h"
#include "storage/rowset/segment.h"
#include "storage/rowset/segment_options.h"
#include "storage/tablet_schema.h"
#include "test_util.h"
#include "types/json_value.h"

namespace starrocks::lake {

using namespace starrocks;

class LakeDeltaWriterTest : public TestBase {
public:
    LakeDeltaWriterTest() : TestBase(kTestDirectory) {
        _tablet_metadata = generate_simple_tablet_metadata(DUP_KEYS);
        _tablet_schema = TabletSchema::create(_tablet_metadata->schema());
        _schema = std::make_shared<Schema>(ChunkHelper::convert_schema(_tablet_schema));
    }

protected:
    void SetUp() override {
        clear_and_init_test_dir();
        CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    }

    void TearDown() override { remove_test_dir_ignore_error(); }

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

    constexpr static const char* const kTestDirectory = "test_lake_delta_writer";

    std::shared_ptr<TabletMetadata> _tablet_metadata;
    std::shared_ptr<TabletSchema> _tablet_schema;
    std::shared_ptr<Schema> _schema;
    int64_t _partition_id = 456;
    RuntimeProfile _dummy_runtime_profile{"dummy"};
};

TEST_F(LakeDeltaWriterTest, test_build) {
    {
        auto res = DeltaWriterBuilder().build();
        ASSERT_TRUE(!res.ok());
        ASSERT_EQ("tablet_manager not set", res.status().message());
    }
    {
        auto res = DeltaWriterBuilder().set_tablet_manager(_tablet_mgr.get()).build();
        ASSERT_TRUE(!res.ok());
        ASSERT_EQ("tablet_id not set", res.status().message());
    }
    {
        auto res = DeltaWriterBuilder().set_tablet_manager(_tablet_mgr.get()).set_tablet_id(10).build();
        ASSERT_TRUE(!res.ok());
        ASSERT_EQ("txn_id not set", res.status().message());
    }
    {
        auto res = DeltaWriterBuilder().set_tablet_manager(_tablet_mgr.get()).set_tablet_id(10).set_txn_id(11).build();
        ASSERT_TRUE(!res.ok());
        ASSERT_EQ("mem_tracker not set", res.status().message());
    }
    {
        auto res = DeltaWriterBuilder()
                           .set_tablet_manager(_tablet_mgr.get())
                           .set_tablet_id(10)
                           .set_txn_id(11)
                           .set_mem_tracker(_mem_tracker.get())
                           .set_max_buffer_size(-1)
                           .build();
        ASSERT_TRUE(!res.ok());
        ASSERT_EQ("invalid max_buffer_size: -1", res.status().message());
    }
    {
        auto res = DeltaWriterBuilder()
                           .set_tablet_manager(_tablet_mgr.get())
                           .set_tablet_id(10)
                           .set_txn_id(11)
                           .set_mem_tracker(_mem_tracker.get())
                           .set_miss_auto_increment_column(true)
                           .build();
        ASSERT_TRUE(!res.ok());
        ASSERT_EQ("must set table_id when miss_auto_increment_column is true", res.status().message());
    }
    {
        auto res = DeltaWriterBuilder()
                           .set_tablet_manager(_tablet_mgr.get())
                           .set_tablet_id(10)
                           .set_txn_id(11)
                           .set_mem_tracker(_mem_tracker.get())
                           .set_miss_auto_increment_column(true)
                           .set_table_id(8)
                           .build();
        ASSERT_TRUE(!res.ok());
        ASSERT_EQ("schema_id not set", res.status().message());
    }
}

TEST_F(LakeDeltaWriterTest, test_open) {
    // Invalid tablet id
    {
        auto txn_id = next_id();
        auto tablet_id = -1;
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
        delta_writer->close();
    }
}

TEST_F(LakeDeltaWriterTest, test_write_with_load_id) {
    // Prepare data for writing
    static const int kChunkSize = 128;
    auto chunk0 = generate_data(kChunkSize);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) {
        indexes[i] = i;
    }

    // Create and open DeltaWriter
    auto txn_id = next_id();
    auto tablet_id = _tablet_metadata->id();
    PUniqueId load_id;
    load_id.set_hi(0);
    load_id.set_lo(0);
    ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                               .set_tablet_manager(_tablet_mgr.get())
                                               .set_tablet_id(tablet_id)
                                               .set_txn_id(txn_id)
                                               .set_partition_id(_partition_id)
                                               .set_mem_tracker(_mem_tracker.get())
                                               .set_schema_id(_tablet_schema->id())
                                               .set_immutable_tablet_size(1)
                                               .set_profile(&_dummy_runtime_profile)
                                               .set_load_id(load_id)
                                               .set_is_multi_statements_txn(true) // Enable multi-statements transaction
                                               .build());
    ASSERT_OK(delta_writer->open());

    // Write and flush
    ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
    ASSERT_OK(delta_writer->flush_async());
    // Write
    ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
    // finish
    ASSERT_OK(delta_writer->finish_with_txnlog());
    // close
    delta_writer->close();

    // Check TxnLog
    ASSIGN_OR_ABORT(auto txnlog, _tablet_mgr->get_txn_log(tablet_id, txn_id, load_id));
    ASSERT_EQ(tablet_id, txnlog->tablet_id());
    ASSERT_EQ(txn_id, txnlog->txn_id());
    ASSERT_EQ(load_id.hi(), txnlog->load_id().hi());
    ASSERT_EQ(load_id.lo(), txnlog->load_id().lo());
    ASSERT_TRUE(txnlog->has_op_write());
    ASSERT_FALSE(txnlog->has_op_compaction());
    ASSERT_FALSE(txnlog->has_op_schema_change());
    ASSERT_TRUE(txnlog->op_write().has_rowset());
    ASSERT_EQ(1, txnlog->op_write().rowset().segment_metas_size());
    ASSERT_FALSE(txnlog->op_write().rowset().overlapped());
    ASSERT_EQ(2 * kChunkSize, txnlog->op_write().rowset().num_rows());
    ASSERT_GT(txnlog->op_write().rowset().data_size(), 0);

    // Check segment file
    ASSIGN_OR_ABORT(auto fs, FileSystemFactory::CreateSharedFromString(kTestDirectory));
    auto path0 = _tablet_mgr->segment_location(tablet_id, txnlog->op_write().rowset().segment_metas(0).filename());

    ASSIGN_OR_ABORT(auto seg0, Segment::open(fs, FileInfo{path0}, 0, _tablet_schema));

    OlapReaderStatistics statistics;
    SegmentReadOptions opts;
    opts.fs = fs;
    opts.tablet_id = tablet_id;
    opts.stats = &statistics;
    opts.chunk_size = 1024;

    auto check_segment = [&](const SegmentSharedPtr& segment) {
        ASSIGN_OR_ABORT(auto seg_iter, segment->new_iterator(*_schema, opts));
        auto read_chunk_ptr = ChunkFactory::new_chunk(*_schema, 1024);
        ASSERT_OK(seg_iter->get_next(read_chunk_ptr.get()));
        ASSERT_EQ(kChunkSize * 2, read_chunk_ptr->num_rows());
        for (int i = 0; i < kChunkSize * 2; i += 2) {
            EXPECT_EQ(i / 2, read_chunk_ptr->get(i)[0].get_int32());
            EXPECT_EQ((i / 2) * 3, read_chunk_ptr->get(i)[1].get_int32());
        }
        read_chunk_ptr->reset();
        ASSERT_TRUE(seg_iter->get_next(read_chunk_ptr.get()).is_end_of_file());
        seg_iter->close();
    };

    check_segment(seg0);
}

TEST_F(LakeDeltaWriterTest, test_write) {
    // Prepare data for writing
    static const int kChunkSize = 128;
    auto chunk0 = generate_data(kChunkSize);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) {
        indexes[i] = i;
    }

    // Create and open DeltaWriter
    auto txn_id = next_id();
    auto tablet_id = _tablet_metadata->id();
    const int64_t db_id = 100;
    const int64_t table_id = 101;
    ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                               .set_tablet_manager(_tablet_mgr.get())
                                               .set_tablet_id(tablet_id)
                                               .set_txn_id(txn_id)
                                               .set_db_id(db_id)
                                               .set_table_id(table_id)
                                               .set_partition_id(_partition_id)
                                               .set_mem_tracker(_mem_tracker.get())
                                               .set_schema_id(_tablet_schema->id())
                                               .set_immutable_tablet_size(1)
                                               .set_profile(&_dummy_runtime_profile)
                                               .build());
    ASSERT_OK(delta_writer->open());

    // Write and flush
    ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
    ASSERT_OK(delta_writer->flush_async());
    // Write
    ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
    // finish
    ASSERT_OK(delta_writer->finish_with_txnlog());
    // close
    delta_writer->close();

    // Check TxnLog
    ASSIGN_OR_ABORT(auto tablet, _tablet_mgr->get_tablet(tablet_id));
    ASSIGN_OR_ABORT(auto txnlog, tablet.get_txn_log(txn_id));
    ASSERT_EQ(tablet_id, txnlog->tablet_id());
    ASSERT_EQ(txn_id, txnlog->txn_id());
    ASSERT_TRUE(txnlog->has_op_write());
    ASSERT_FALSE(txnlog->has_op_compaction());
    ASSERT_FALSE(txnlog->has_op_schema_change());
    ASSERT_TRUE(txnlog->op_write().has_rowset());
    ASSERT_EQ(1, txnlog->op_write().rowset().segment_metas_size());
    ASSERT_FALSE(txnlog->op_write().rowset().overlapped());
    ASSERT_EQ(2 * kChunkSize, txnlog->op_write().rowset().num_rows());
    ASSERT_GT(txnlog->op_write().rowset().data_size(), 0);
    ASSERT_TRUE(txnlog->op_write().has_schema_key());
    ASSERT_EQ(txnlog->op_write().schema_key().db_id(), db_id);
    ASSERT_EQ(txnlog->op_write().schema_key().table_id(), table_id);
    ASSERT_EQ(txnlog->op_write().schema_key().schema_id(), _tablet_schema->id());

    // Check segment file
    ASSIGN_OR_ABORT(auto fs, FileSystemFactory::CreateSharedFromString(kTestDirectory));
    auto path0 = _tablet_mgr->segment_location(tablet_id, txnlog->op_write().rowset().segment_metas(0).filename());

    ASSIGN_OR_ABORT(auto seg0, Segment::open(fs, FileInfo{path0}, 0, _tablet_schema));

    OlapReaderStatistics statistics;
    SegmentReadOptions opts;
    opts.fs = fs;
    opts.tablet_id = tablet_id;
    opts.stats = &statistics;
    opts.chunk_size = 1024;

    auto check_segment = [&](const SegmentSharedPtr& segment) {
        ASSIGN_OR_ABORT(auto seg_iter, segment->new_iterator(*_schema, opts));
        auto read_chunk_ptr = ChunkFactory::new_chunk(*_schema, 1024);
        ASSERT_OK(seg_iter->get_next(read_chunk_ptr.get()));
        ASSERT_EQ(kChunkSize * 2, read_chunk_ptr->num_rows());
        for (int i = 0; i < kChunkSize * 2; i += 2) {
            EXPECT_EQ(i / 2, read_chunk_ptr->get(i)[0].get_int32());
            EXPECT_EQ((i / 2) * 3, read_chunk_ptr->get(i)[1].get_int32());
        }
        read_chunk_ptr->reset();
        ASSERT_TRUE(seg_iter->get_next(read_chunk_ptr.get()).is_end_of_file());
        seg_iter->close();
    };

    check_segment(seg0);
}

TEST_F(LakeDeltaWriterTest, test_close) {
    // Prepare data for writing
    static const int kChunkSize = 128;
    auto chunk0 = generate_data(kChunkSize);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) {
        indexes[i] = i;
    }

    // Create and open DeltaWriter
    auto txn_id = next_id();
    auto tablet_id = _tablet_metadata->id();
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

    // write()
    ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
    // close() without finish()
    delta_writer->close();

    // TxnLog should not exist
    ASSIGN_OR_ABORT(auto tablet, _tablet_mgr->get_tablet(tablet_id));
    ASSERT_TRUE(tablet.get_txn_log(txn_id).status().is_not_found());

    // Segment file should not exist
    ASSIGN_OR_ABORT(auto fs, FileSystemFactory::CreateSharedFromString(kTestDirectory));
    ASSERT_OK(fs->iterate_dir(join_path(kTestDirectory, kMetadataDirectoryName), [&](std::string_view name) {
        EXPECT_TRUE(is_tablet_metadata(name)) << name;
        return true;
    }));
}

// The load's slots cover one column fewer than the write schema: the plan was made before a fast ADD COLUMN and the
// write schema after it. Every write must fail with the mismatch, not only the first: a memtable left behind by the
// first failure would take the next write, and its flush would read the column no slot fills.
TEST_F(LakeDeltaWriterTest, test_write_with_slots_missing_a_schema_column) {
    static const int kChunkSize = 16;
    auto c0 = Int32Column::create();
    auto c1 = Int32Column::create();
    std::vector<uint32_t> indexes(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) {
        c0->append(i);
        c1->append(i * 3);
        indexes[i] = i;
    }
    Chunk chunk(Columns{std::move(c0), std::move(c1)}, Chunk::SlotHashMap{{0, 0}, {1, 1}});
    // The tablet schema has c0 and c1; the load has a slot for c0 only.
    std::vector<SlotDescriptor> slots;
    slots.emplace_back(0, "c0", TypeDescriptor{LogicalType::TYPE_INT});
    std::vector<SlotDescriptor*> slot_pointers{&slots[0]};

    auto txn_id = next_id();
    auto tablet_id = _tablet_metadata->id();
    ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                               .set_tablet_manager(_tablet_mgr.get())
                                               .set_tablet_id(tablet_id)
                                               .set_txn_id(txn_id)
                                               .set_partition_id(_partition_id)
                                               .set_mem_tracker(_mem_tracker.get())
                                               .set_schema_id(_tablet_schema->id())
                                               .set_slot_descriptors(&slot_pointers)
                                               .set_profile(&_dummy_runtime_profile)
                                               .build());
    ASSERT_OK(delta_writer->open());
    for (int i = 0; i < 2; i++) {
        auto st = delta_writer->write(chunk, indexes.data(), indexes.size());
        ASSERT_TRUE(st.is_internal_error()) << "write " << i << ": " << st;
        ASSERT_NE(std::string::npos, st.message().find("the load carries 1 columns but its write schema has 2")) << st;
    }
    delta_writer->close();
}

TEST_F(LakeDeltaWriterTest, test_finish_without_write_txn_log) {
    // Prepare data for writing
    static const int kChunkSize = 1;
    auto chunk0 = generate_data(kChunkSize);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) {
        indexes[i] = i;
    }

    // Create and open DeltaWriter
    auto txn_id = next_id();
    auto tablet_id = _tablet_metadata->id();
    const int64_t db_id = 101;
    const int64_t table_id = 102;
    ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                               .set_tablet_manager(_tablet_mgr.get())
                                               .set_tablet_id(tablet_id)
                                               .set_txn_id(txn_id)
                                               .set_db_id(db_id)
                                               .set_table_id(table_id)
                                               .set_partition_id(_partition_id)
                                               .set_mem_tracker(_mem_tracker.get())
                                               .set_schema_id(_tablet_schema->id())
                                               .set_profile(&_dummy_runtime_profile)
                                               .build());
    ASSERT_OK(delta_writer->open());

    // write()
    ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
    auto finish_result = delta_writer->finish_with_txnlog(DeltaWriterFinishMode::kDontWriteTxnLog);
    ASSERT_OK(finish_result.status());
    auto txn_log = finish_result.value();
    ASSERT_TRUE(txn_log->has_op_write());
    ASSERT_TRUE(txn_log->op_write().has_schema_key());
    ASSERT_EQ(txn_log->op_write().schema_key().db_id(), db_id);
    ASSERT_EQ(txn_log->op_write().schema_key().table_id(), table_id);
    ASSERT_EQ(txn_log->op_write().schema_key().schema_id(), _tablet_schema->id());

    delta_writer->close();

    // TxnLog should not exist
    auto txn_log_path = _tablet_mgr->txn_log_location(tablet_id, txn_id);
    ASSERT_TRUE(FileSystem::Default()->path_exists(txn_log_path).is_not_found());

    // Segment file should exist
    int segment_files = 0;
    ASSIGN_OR_ABORT(auto fs, FileSystemFactory::CreateSharedFromString(kTestDirectory));
    ASSERT_OK(fs->iterate_dir(join_path(kTestDirectory, kSegmentDirectoryName), [&](std::string_view name) {
        segment_files += is_segment(name);
        return true;
    }));
    ASSERT_EQ(1, segment_files) << segment_files;
}

// The table's enable_tablet_write_log property, carried by the load request, makes the writer record its write in
// be_tablet_write_log while config::enable_tablet_write_log is off. A writer without it records nothing.
TEST_F(LakeDeltaWriterTest, test_tablet_write_log_enabled_by_load_request) {
    ConfigResetGuard<bool> guard(&config::enable_tablet_write_log, false);
    static const int kChunkSize = 16;
    auto chunk0 = generate_data(kChunkSize);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) {
        indexes[i] = i;
    }

    auto tablet_id = _tablet_metadata->id();
    const int64_t table_id = 102;
    for (bool enable : {false, true}) {
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_table_id(table_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .set_enable_tablet_write_log(enable)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();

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
        EXPECT_EQ(LogType::LOAD, records[0].log_type);
        EXPECT_EQ(table_id, records[0].table_id);
        EXPECT_EQ(_partition_id, records[0].partition_id);
        EXPECT_EQ(kChunkSize, records[0].input_rows);
        EXPECT_EQ(kChunkSize, records[0].output_rows);
        EXPECT_EQ(1, records[0].output_segments);
    }
}

TEST_F(LakeDeltaWriterTest, test_empty_write) {
    auto txn_id = next_id();
    auto tablet_id = _tablet_metadata->id();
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
    ASSERT_OK(delta_writer->finish_with_txnlog());
    delta_writer->close();

    // Check TxnLog
    ASSIGN_OR_ABORT(auto tablet, _tablet_mgr->get_tablet(tablet_id));
    ASSIGN_OR_ABORT(auto txnlog, tablet.get_txn_log(txn_id));
    ASSERT_EQ(tablet_id, txnlog->tablet_id());
    ASSERT_EQ(txn_id, txnlog->txn_id());
    ASSERT_TRUE(txnlog->has_op_write());
    ASSERT_FALSE(txnlog->has_op_compaction());
    ASSERT_FALSE(txnlog->has_op_schema_change());
    ASSERT_TRUE(txnlog->op_write().has_rowset());
    ASSERT_EQ(0, txnlog->op_write().rowset().segment_metas_size());
    ASSERT_FALSE(txnlog->op_write().rowset().overlapped());
    ASSERT_EQ(0, txnlog->op_write().rowset().num_rows());
    ASSERT_EQ(0, txnlog->op_write().rowset().data_size());
}

// The load request carries the table's flat_json.* settings (PTabletWriterOpenRequest.lake_tablet_params
// .flat_json_config -> DeltaWriterBuilder::set_flat_json_config). They decide the shape of the JSON
// column even when this node holds no cached metadata for the tablet, which is every first write under
// light_weight_tablet_creation, and win over whatever the cache holds. A request without them (a table
// that sets none, or a sender that predates the field) falls back to the cache as loads always did.
TEST_F(LakeDeltaWriterTest, test_flat_json_config_from_load_request) {
    ASSERT_TRUE(config::enable_json_flat) << "test assumes the be.conf default";

    // c0 INT key, c1 JSON value
    auto metadata = generate_simple_tablet_metadata(DUP_KEYS);
    metadata->mutable_schema()->mutable_column(1)->set_type("JSON");
    auto tablet_schema = TabletSchema::create(metadata->schema());
    auto schema = std::make_shared<Schema>(ChunkHelper::convert_schema(tablet_schema));
    const int64_t tablet_id = metadata->id();
    const size_t json_uid = tablet_schema->column(1).unique_id();
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(*metadata));

    // Rows whose JSON values share the same two keys: the shape the flattener does extract.
    auto generate_json_data = [&](int64_t chunk_size) {
        auto c0 = Int32Column::create();
        auto c1 = JsonColumn::create();
        for (int i = 0; i < chunk_size; i++) {
            c0->append(i);
            auto json = JsonValue::parse(strings::Substitute(R"({"a": $0, "b": $1})", i, i * 3));
            CHECK(json.ok());
            c1->append(&json.value());
        }
        return Chunk({std::move(c0), std::move(c1)}, schema);
    };

    // Writes one segment and reports whether its JSON column was written flat.
    auto write_and_check_flat = [&](std::shared_ptr<FlatJsonConfig> load_config, bool cold) -> bool {
        if (cold) {
            // No metadata of this tablet is cached: the state of a light-weight tablet before its
            // first publish.
            _tablet_mgr->metacache()->prune();
            CHECK(_tablet_mgr->get_latest_cached_tablet_metadata(tablet_id) == nullptr);
        }
        static const int kChunkSize = 256;
        auto chunk = generate_json_data(kChunkSize);
        auto indexes = std::vector<uint32_t>(kChunkSize);
        for (int i = 0; i < kChunkSize; i++) {
            indexes[i] = i;
        }
        auto txn_id = next_id();
        auto builder = DeltaWriterBuilder();
        builder.set_tablet_manager(_tablet_mgr.get())
                .set_tablet_id(tablet_id)
                .set_txn_id(txn_id)
                .set_db_id(100)
                .set_table_id(101)
                .set_partition_id(_partition_id)
                .set_mem_tracker(_mem_tracker.get())
                .set_schema_id(tablet_schema->id())
                .set_profile(&_dummy_runtime_profile)
                .set_flat_json_config(std::move(load_config));
        auto delta_writer = builder.build().value();
        CHECK_OK(delta_writer->open());
        CHECK_OK(delta_writer->write(chunk, indexes.data(), indexes.size()));
        CHECK_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();

        auto txnlog = _tablet_mgr->get_txn_log(tablet_id, txn_id).value();
        CHECK_EQ(1, txnlog->op_write().rowset().segment_metas_size());
        auto fs = FileSystemFactory::CreateSharedFromString(kTestDirectory).value();
        auto path = _tablet_mgr->segment_location(tablet_id, txnlog->op_write().rowset().segment_metas(0).filename());
        auto segment = Segment::open(fs, FileInfo{path}, 0, tablet_schema).value();
        const ColumnReader* reader = segment->column_with_uid(json_uid);
        CHECK(reader != nullptr);
        return reader->is_flat_json();
    };

    // 1. Cold write without a config from the load: the pre-existing fallback to the be.conf globals.
    EXPECT_TRUE(write_and_check_flat(nullptr, /*cold=*/true));

    // 2. Cold write, the load says the table disabled flat JSON: the segment must not be flattened.
    auto disabled = std::make_shared<FlatJsonConfig>(false, config::json_flat_null_factor,
                                                     config::json_flat_sparsity_factor, config::json_flat_column_max);
    EXPECT_FALSE(write_and_check_flat(disabled, /*cold=*/true));

    // 3. Cached metadata says flat JSON is enabled, the load says disabled: the load wins.
    metadata->mutable_flat_json_config()->set_flat_json_enable(true);
    metadata->mutable_flat_json_config()->set_flat_json_null_factor(config::json_flat_null_factor);
    metadata->mutable_flat_json_config()->set_flat_json_sparsity_factor(config::json_flat_sparsity_factor);
    metadata->mutable_flat_json_config()->set_flat_json_max_column_max(config::json_flat_column_max);
    metadata->set_version(2);
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(*metadata));
    ASSERT_TRUE(_tablet_mgr->get_latest_cached_tablet_metadata(tablet_id) != nullptr);
    EXPECT_FALSE(write_and_check_flat(disabled, /*cold=*/false));

    // 4. No load config while the cached metadata says disabled: the request of an FE or sender CN
    //    that predates the field during a rolling upgrade. The writer keeps the table's setting from
    //    the warm cache instead of switching to the be.conf globals.
    metadata->mutable_flat_json_config()->set_flat_json_enable(false);
    metadata->set_version(3);
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(*metadata));
    ASSERT_TRUE(_tablet_mgr->get_latest_cached_tablet_metadata(tablet_id) != nullptr);
    EXPECT_FALSE(write_and_check_flat(nullptr, /*cold=*/false));

    // 5. No load config and the cached metadata carries none either: a table that sets no flat_json.*
    //    property follows the be.conf globals on a warm node just as on a cold one.
    metadata->clear_flat_json_config();
    metadata->set_version(4);
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(*metadata));
    ASSERT_TRUE(_tablet_mgr->get_latest_cached_tablet_metadata(tablet_id) != nullptr);
    EXPECT_TRUE(write_and_check_flat(nullptr, /*cold=*/false));
}

// Writers that compaction, schema change and spark load create through a VersionedTablet take the
// table's flat_json.* settings from the metadata the tablet is pinned to, not from the cache.
TEST_F(LakeDeltaWriterTest, test_versioned_tablet_writer_takes_flat_json_config_from_metadata) {
    auto metadata = generate_simple_tablet_metadata(DUP_KEYS);
    metadata->mutable_schema()->mutable_column(1)->set_type("JSON");
    const int64_t tablet_id = metadata->id();

    // Version 1: the table sets no flat_json.* property -> the writer carries no config.
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(*metadata));
    _tablet_mgr->metacache()->prune();
    {
        ASSIGN_OR_ABORT(auto tablet, _tablet_mgr->get_tablet(tablet_id, 1));
        ASSIGN_OR_ABORT(auto writer, tablet.new_writer(kHorizontal, next_id()));
        EXPECT_TRUE(writer->flat_json_config() == nullptr);
    }

    // Version 2: flat JSON disabled on the table -> the writer carries exactly that config, even
    // though nothing of this tablet is cached.
    metadata->set_version(2);
    metadata->mutable_flat_json_config()->set_flat_json_enable(false);
    metadata->mutable_flat_json_config()->set_flat_json_null_factor(0.25);
    metadata->mutable_flat_json_config()->set_flat_json_sparsity_factor(0.75);
    metadata->mutable_flat_json_config()->set_flat_json_max_column_max(12);
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(*metadata));
    _tablet_mgr->metacache()->prune();
    {
        ASSIGN_OR_ABORT(auto tablet, _tablet_mgr->get_tablet(tablet_id, 2));
        ASSIGN_OR_ABORT(auto writer, tablet.new_writer(kHorizontal, next_id()));
        ASSERT_TRUE(writer->flat_json_config() != nullptr);
        EXPECT_FALSE(writer->flat_json_config()->is_flat_json_enabled());
        EXPECT_DOUBLE_EQ(0.25, writer->flat_json_config()->get_flat_json_null_factor());
        EXPECT_DOUBLE_EQ(0.75, writer->flat_json_config()->get_flat_json_sparsity_factor());
        EXPECT_EQ(12, writer->flat_json_config()->get_flat_json_max_column_max());
        // A clone keeps it.
        ASSIGN_OR_ABORT(auto cloned, writer->clone());
        ASSERT_TRUE(cloned->flat_json_config() != nullptr);
        EXPECT_FALSE(cloned->flat_json_config()->is_flat_json_enabled());
        cloned->close();
    }
}

TEST_F(LakeDeltaWriterTest, test_negative_txn_id) {
    auto tablet_id = _tablet_metadata->id();
    ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                               .set_tablet_manager(_tablet_mgr.get())
                                               .set_tablet_id(tablet_id)
                                               .set_txn_id(-1)
                                               .set_partition_id(_partition_id)
                                               .set_mem_tracker(_mem_tracker.get())
                                               .set_schema_id(_tablet_schema->id())
                                               .set_profile(&_dummy_runtime_profile)
                                               .build());
    ASSERT_OK(delta_writer->open());
    ASSERT_ERROR(delta_writer->finish_with_txnlog());
    delta_writer->close();
}

TEST_F(LakeDeltaWriterTest, test_memory_limit_unreached) {
    // Prepare data for writing
    static const int kChunkSize = 128;
    auto chunk0 = generate_data(kChunkSize);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) {
        indexes[i] = i;
    }

    // Create and open DeltaWriter
    auto txn_id = next_id();
    auto tablet_id = _tablet_metadata->id();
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

    // Write three times
    ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
    ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
    ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
    // finish
    ASSERT_OK(delta_writer->finish_with_txnlog());
    // close
    delta_writer->close();

    // Check TxnLog: there should only one segment file
    ASSIGN_OR_ABORT(auto tablet, _tablet_mgr->get_tablet(tablet_id));
    ASSIGN_OR_ABORT(auto txnlog, tablet.get_txn_log(txn_id));
    ASSERT_EQ(tablet_id, txnlog->tablet_id());
    ASSERT_EQ(txn_id, txnlog->txn_id());
    ASSERT_TRUE(txnlog->has_op_write());
    ASSERT_FALSE(txnlog->has_op_compaction());
    ASSERT_FALSE(txnlog->has_op_schema_change());
    ASSERT_TRUE(txnlog->op_write().has_rowset());
    ASSERT_EQ(1, txnlog->op_write().rowset().segment_metas_size());
    ASSERT_FALSE(txnlog->op_write().rowset().overlapped());
    ASSERT_EQ(3 * kChunkSize, txnlog->op_write().rowset().num_rows());
    ASSERT_GT(txnlog->op_write().rowset().data_size(), 0);
}

TEST_F(LakeDeltaWriterTest, test_reached_memory_limit) {
    // Prepare data for writing
    static const int kChunkSize = 128;
    auto chunk0 = generate_data(kChunkSize);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) {
        indexes[i] = i;
    }

    // Change the memory limit to a very small value
    _mem_tracker->set_limit(1);
    DeferOp defer([&]() { _mem_tracker->set_limit(-1); });

    // Create and open DeltaWriter
    auto txn_id = next_id();
    auto tablet_id = _tablet_metadata->id();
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

    // Write tree times
    _mem_tracker->consume(10);
    ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
    ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
    ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
    // finish
    ASSERT_OK(delta_writer->finish_with_txnlog());
    // close
    delta_writer->close();

    // Check TxnLog: there should be three segment files
    ASSIGN_OR_ABORT(auto tablet, _tablet_mgr->get_tablet(tablet_id));
    ASSIGN_OR_ABORT(auto txnlog, tablet.get_txn_log(txn_id));
    ASSERT_EQ(tablet_id, txnlog->tablet_id());
    ASSERT_EQ(txn_id, txnlog->txn_id());
    ASSERT_EQ(_partition_id, txnlog->partition_id());
    ASSERT_TRUE(txnlog->has_op_write());
    ASSERT_FALSE(txnlog->has_op_compaction());
    ASSERT_FALSE(txnlog->has_op_schema_change());
    ASSERT_TRUE(txnlog->op_write().has_rowset());
    ASSERT_EQ(1, txnlog->op_write().rowset().segment_metas_size());
    ASSERT_FALSE(txnlog->op_write().rowset().overlapped());
    ASSERT_EQ(3 * kChunkSize, txnlog->op_write().rowset().num_rows());
    ASSERT_GT(txnlog->op_write().rowset().data_size(), 0);
}

TEST_F(LakeDeltaWriterTest, test_reached_parent_memory_limit) {
    // Prepare data for writing
    static const int kChunkSize = 128;
    auto chunk0 = generate_data(kChunkSize);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) {
        indexes[i] = i;
    }

    // Change the memory limit to a very small value
    _parent_tracker->set_limit(1);
    DeferOp defer([&]() { _parent_tracker->set_limit(-1); });

    // Create and open DeltaWriter
    auto txn_id = next_id();
    auto tablet_id = _tablet_metadata->id();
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

    // Write tree times
    _parent_tracker->consume(10);
    ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
    ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
    ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
    // finish
    ASSERT_OK(delta_writer->finish_with_txnlog());
    // close
    delta_writer->close();

    // Check TxnLog: there should be three segment files
    ASSIGN_OR_ABORT(auto tablet, _tablet_mgr->get_tablet(tablet_id));
    ASSIGN_OR_ABORT(auto txnlog, tablet.get_txn_log(txn_id));
    ASSERT_EQ(tablet_id, txnlog->tablet_id());
    ASSERT_EQ(txn_id, txnlog->txn_id());
    ASSERT_TRUE(txnlog->has_op_write());
    ASSERT_FALSE(txnlog->has_op_compaction());
    ASSERT_FALSE(txnlog->has_op_schema_change());
    ASSERT_TRUE(txnlog->op_write().has_rowset());
    ASSERT_EQ(1, txnlog->op_write().rowset().segment_metas_size());
    ASSERT_FALSE(txnlog->op_write().rowset().overlapped());
    ASSERT_EQ(3 * kChunkSize, txnlog->op_write().rowset().num_rows());
    ASSERT_GT(txnlog->op_write().rowset().data_size(), 0);
}

TEST_F(LakeDeltaWriterTest, test_memtable_full) {
    // Prepare data for writing
    static const int kChunkSize = 128;
    auto chunk0 = generate_data(kChunkSize);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) {
        indexes[i] = i;
    }

    // Change the memtable capacity to a very small value
    auto backup = config::write_buffer_size;
    config::write_buffer_size = 1;
    DeferOp defer([&]() { config::write_buffer_size = backup; });

    // Create and open DeltaWriter
    auto txn_id = next_id();
    auto tablet_id = _tablet_metadata->id();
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

    // Write three times
    ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
    ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
    ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
    // finish
    ASSERT_OK(delta_writer->finish_with_txnlog());
    // close
    delta_writer->close();

    // Check TxnLog: there should be three segment files
    ASSIGN_OR_ABORT(auto tablet, _tablet_mgr->get_tablet(tablet_id));
    ASSIGN_OR_ABORT(auto txnlog, tablet.get_txn_log(txn_id));
    ASSERT_EQ(tablet_id, txnlog->tablet_id());
    ASSERT_EQ(txn_id, txnlog->txn_id());
    ASSERT_TRUE(txnlog->has_op_write());
    ASSERT_FALSE(txnlog->has_op_compaction());
    ASSERT_FALSE(txnlog->has_op_schema_change());
    ASSERT_TRUE(txnlog->op_write().has_rowset());
    ASSERT_EQ(1, txnlog->op_write().rowset().segment_metas_size());
    ASSERT_FALSE(txnlog->op_write().rowset().overlapped());
    ASSERT_EQ(3 * kChunkSize, txnlog->op_write().rowset().num_rows());
    ASSERT_GT(txnlog->op_write().rowset().data_size(), 0);
}

TEST_F(LakeDeltaWriterTest, test_write_oom) {
    // Prepare data for writing
    static const int kChunkSize = 128;
    auto chunk0 = generate_data(kChunkSize);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) {
        indexes[i] = i;
    }

    // Create and open DeltaWriter
    auto txn_id = next_id();
    auto tablet_id = _tablet_metadata->id();
    int64_t old_limit = RuntimeEnv::GetInstance()->load_mem_tracker()->limit();
    RuntimeEnv::GetInstance()->load_mem_tracker()->set_limit(1);
    RuntimeEnv::GetInstance()->load_mem_tracker()->consume(100);
    ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                               .set_tablet_manager(_tablet_mgr.get())
                                               .set_tablet_id(tablet_id)
                                               .set_txn_id(txn_id)
                                               .set_partition_id(_partition_id)
                                               .set_mem_tracker(_mem_tracker.get())
                                               .set_schema_id(_tablet_schema->id())
                                               .set_profile(&_dummy_runtime_profile)
                                               .set_immutable_tablet_size(1)
                                               .build());
    ASSERT_OK(delta_writer->open());
    // Write and flush
    ASSERT_ERROR(delta_writer->write(chunk0, indexes.data(), indexes.size()));
    RuntimeEnv::GetInstance()->load_mem_tracker()->release(100);
    RuntimeEnv::GetInstance()->load_mem_tracker()->set_limit(old_limit);
}

// Test parallel memtable finalize feature
// When enable_parallel_memtable_finalize is true, the finalize operation
// is moved from write thread to flush thread for better parallelism
TEST_F(LakeDeltaWriterTest, test_parallel_memtable_finalize_enabled) {
    // Prepare data for writing
    static const int kChunkSize = 128;
    auto chunk0 = generate_data(kChunkSize);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) {
        indexes[i] = i;
    }

    // Enable parallel memtable finalize
    auto backup = config::enable_parallel_memtable_finalize;
    config::enable_parallel_memtable_finalize = true;
    DeferOp defer([&]() { config::enable_parallel_memtable_finalize = backup; });

    // Create and open DeltaWriter
    auto txn_id = next_id();
    auto tablet_id = _tablet_metadata->id();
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

    // Write multiple times
    ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
    ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
    ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));

    // Finish
    ASSERT_OK(delta_writer->finish_with_txnlog());
    delta_writer->close();

    // Check TxnLog
    ASSIGN_OR_ABORT(auto tablet, _tablet_mgr->get_tablet(tablet_id));
    ASSIGN_OR_ABORT(auto txnlog, tablet.get_txn_log(txn_id));
    ASSERT_EQ(tablet_id, txnlog->tablet_id());
    ASSERT_EQ(txn_id, txnlog->txn_id());
    ASSERT_TRUE(txnlog->has_op_write());
    ASSERT_EQ(3 * kChunkSize, txnlog->op_write().rowset().num_rows());
}

// Test parallel memtable finalize feature disabled
TEST_F(LakeDeltaWriterTest, test_parallel_memtable_finalize_disabled) {
    // Prepare data for writing
    static const int kChunkSize = 128;
    auto chunk0 = generate_data(kChunkSize);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) {
        indexes[i] = i;
    }

    // Disable parallel memtable finalize
    auto backup = config::enable_parallel_memtable_finalize;
    config::enable_parallel_memtable_finalize = false;
    DeferOp defer([&]() { config::enable_parallel_memtable_finalize = backup; });

    // Create and open DeltaWriter
    auto txn_id = next_id();
    auto tablet_id = _tablet_metadata->id();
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

    // Write multiple times
    ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
    ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
    ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));

    // Finish
    ASSERT_OK(delta_writer->finish_with_txnlog());
    delta_writer->close();

    // Check TxnLog
    ASSIGN_OR_ABORT(auto tablet, _tablet_mgr->get_tablet(tablet_id));
    ASSIGN_OR_ABORT(auto txnlog, tablet.get_txn_log(txn_id));
    ASSERT_EQ(tablet_id, txnlog->tablet_id());
    ASSERT_EQ(txn_id, txnlog->txn_id());
    ASSERT_TRUE(txnlog->has_op_write());
    ASSERT_EQ(3 * kChunkSize, txnlog->op_write().rowset().num_rows());
}

// Test parallel memtable finalize with memtable full trigger
// When memtable is full, async flush is triggered without waiting
TEST_F(LakeDeltaWriterTest, test_parallel_finalize_with_memtable_full) {
    // Prepare data for writing
    static const int kChunkSize = 128;
    auto chunk0 = generate_data(kChunkSize);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) {
        indexes[i] = i;
    }

    // Enable parallel memtable finalize and set small buffer size
    auto backup_parallel = config::enable_parallel_memtable_finalize;
    auto backup_buffer = config::write_buffer_size;
    config::enable_parallel_memtable_finalize = true;
    config::write_buffer_size = 1; // Very small to trigger memtable full
    DeferOp defer([&]() {
        config::enable_parallel_memtable_finalize = backup_parallel;
        config::write_buffer_size = backup_buffer;
    });

    // Create and open DeltaWriter
    auto txn_id = next_id();
    auto tablet_id = _tablet_metadata->id();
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

    // Write multiple times - each write should trigger memtable full
    ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
    ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
    ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));

    // Finish
    ASSERT_OK(delta_writer->finish_with_txnlog());
    delta_writer->close();

    // Check TxnLog - should have data from all writes
    ASSIGN_OR_ABORT(auto tablet, _tablet_mgr->get_tablet(tablet_id));
    ASSIGN_OR_ABORT(auto txnlog, tablet.get_txn_log(txn_id));
    ASSERT_EQ(tablet_id, txnlog->tablet_id());
    ASSERT_EQ(txn_id, txnlog->txn_id());
    ASSERT_TRUE(txnlog->has_op_write());
    ASSERT_EQ(3 * kChunkSize, txnlog->op_write().rowset().num_rows());
}

// Test parallel finalize with memory limit exceeded
// When memory limit is exceeded, flush_async + wait_for_flush_token is used
TEST_F(LakeDeltaWriterTest, test_parallel_finalize_with_memory_limit) {
    // Prepare data for writing
    static const int kChunkSize = 128;
    auto chunk0 = generate_data(kChunkSize);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) {
        indexes[i] = i;
    }

    // Enable parallel memtable finalize
    auto backup = config::enable_parallel_memtable_finalize;
    config::enable_parallel_memtable_finalize = true;
    DeferOp defer_config([&]() { config::enable_parallel_memtable_finalize = backup; });

    // Set very small memory limit to trigger memory-based flush
    _mem_tracker->set_limit(1);
    DeferOp defer_limit([&]() { _mem_tracker->set_limit(-1); });

    // Create and open DeltaWriter
    auto txn_id = next_id();
    auto tablet_id = _tablet_metadata->id();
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

    // Consume memory to exceed limit
    _mem_tracker->consume(10);

    // Write multiple times - should trigger memory-based flush with wait_for_flush_token
    ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
    ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
    ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));

    // Finish
    ASSERT_OK(delta_writer->finish_with_txnlog());
    delta_writer->close();

    // Check TxnLog
    ASSIGN_OR_ABORT(auto tablet, _tablet_mgr->get_tablet(tablet_id));
    ASSIGN_OR_ABORT(auto txnlog, tablet.get_txn_log(txn_id));
    ASSERT_EQ(tablet_id, txnlog->tablet_id());
    ASSERT_EQ(txn_id, txnlog->txn_id());
    ASSERT_TRUE(txnlog->has_op_write());
    // Data should be correctly written despite memory pressure
    ASSERT_EQ(3 * kChunkSize, txnlog->op_write().rowset().num_rows());
}

// Test fast cancel functionality: after cancel() is called,
// subsequent write() and flush() operations should fail immediately.
TEST_F(LakeDeltaWriterTest, test_fast_cancel) {
    // Prepare data for writing
    static const int kChunkSize = 128;
    auto chunk0 = generate_data(kChunkSize);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) {
        indexes[i] = i;
    }

    // Create and open DeltaWriter
    auto txn_id = next_id();
    auto tablet_id = _tablet_metadata->id();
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

    // First write should succeed
    ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));

    // Cancel the writer with a specific error status
    delta_writer->cancel(Status::Cancelled("transaction aborted"));

    // Subsequent write should fail with the cancel status
    auto write_st = delta_writer->write(chunk0, indexes.data(), indexes.size());
    ASSERT_TRUE(write_st.is_cancelled());
    ASSERT_TRUE(write_st.message().find("transaction aborted") != std::string::npos);

    // Subsequent flush should also fail with the cancel status
    auto flush_st = delta_writer->flush();
    ASSERT_TRUE(flush_st.is_cancelled());

    // Close should still work
    delta_writer->close();
}

// Test fast cancel in finish path: after cancel() is called, finish_with_txnlog()
// should fail immediately with cancelled status.
TEST_F(LakeDeltaWriterTest, test_finish_after_cancel) {
    static const int kChunkSize = 128;
    auto chunk0 = generate_data(kChunkSize);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) {
        indexes[i] = i;
    }

    auto txn_id = next_id();
    auto tablet_id = _tablet_metadata->id();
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

    delta_writer->cancel(Status::Cancelled("txn aborted before finish"));

    auto res = delta_writer->finish_with_txnlog();
    ASSERT_TRUE(res.status().is_cancelled());
    ASSERT_TRUE(res.status().message().find("txn aborted before finish") != std::string::npos);

    delta_writer->close();
}

// Test that cancel() with OK status is a no-op
TEST_F(LakeDeltaWriterTest, test_cancel_with_ok_status) {
    // Prepare data for writing
    static const int kChunkSize = 128;
    auto chunk0 = generate_data(kChunkSize);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) {
        indexes[i] = i;
    }

    // Create and open DeltaWriter
    auto txn_id = next_id();
    auto tablet_id = _tablet_metadata->id();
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

    // Cancel with OK status should be a no-op
    delta_writer->cancel(Status::OK());

    // Write should still succeed
    ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));

    // Finish and close
    ASSERT_OK(delta_writer->finish_with_txnlog());
    delta_writer->close();
}

// Test that multiple cancel() calls only use the first error status
TEST_F(LakeDeltaWriterTest, test_multiple_cancel) {
    // Prepare data for writing
    static const int kChunkSize = 128;
    auto chunk0 = generate_data(kChunkSize);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) {
        indexes[i] = i;
    }

    // Create and open DeltaWriter
    auto txn_id = next_id();
    auto tablet_id = _tablet_metadata->id();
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

    // First cancel with a specific status
    delta_writer->cancel(Status::Cancelled("first cancel"));

    // Second cancel with a different status should be ignored
    delta_writer->cancel(Status::InternalError("second cancel"));

    // Write should fail with the first cancel status
    auto write_st = delta_writer->write(chunk0, indexes.data(), indexes.size());
    ASSERT_TRUE(write_st.is_cancelled());
    ASSERT_TRUE(write_st.message().find("first cancel") != std::string::npos);

    delta_writer->close();
}

// Test that cancel() and close() can be called concurrently without crashing.
// This verifies the fix for the race condition where cancel() accesses _flush_token
// while close() resets it, now both are protected by _cancel_lock.
TEST_F(LakeDeltaWriterTest, test_concurrent_cancel_and_close) {
    // Prepare data for writing
    static const int kChunkSize = 128;
    auto chunk0 = generate_data(kChunkSize);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) {
        indexes[i] = i;
    }

    // Create and open DeltaWriter
    auto txn_id = next_id();
    auto tablet_id = _tablet_metadata->id();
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

    // Write some data to create _flush_token
    ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));

    // Call cancel() and close() concurrently - should not crash, deadlock, or ASAN error
    auto t1 = std::thread([&]() { delta_writer->cancel(Status::Cancelled("concurrent cancel")); });
    auto t2 = std::thread([&]() { delta_writer->close(); });
    t1.join();
    t2.join();
}

// Test that concurrent cancel() and write() work correctly with shared_mutex.
// cancel() uses unique_lock while write() uses shared_lock, so concurrent writes
// should not block each other, but cancel should properly synchronize.
TEST_F(LakeDeltaWriterTest, test_concurrent_cancel_and_write) {
    // Prepare data for writing
    static const int kChunkSize = 128;
    auto chunk0 = generate_data(kChunkSize);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) {
        indexes[i] = i;
    }

    // Create and open DeltaWriter
    auto txn_id = next_id();
    auto tablet_id = _tablet_metadata->id();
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

    std::atomic<bool> cancel_called{false};
    std::atomic<int> write_count{0};

    // Start a writer thread
    auto writer_thread = std::thread([&]() {
        for (int i = 0; i < 100; i++) {
            auto st = delta_writer->write(chunk0, indexes.data(), indexes.size());
            write_count.fetch_add(1);
            if (!st.ok()) {
                // After cancel, all writes should fail with cancelled status
                ASSERT_TRUE(st.is_cancelled()) << st;
                break;
            }
        }
    });

    // Start a cancel thread that cancels after a short delay
    auto cancel_thread = std::thread([&]() {
        // Wait until some writes have happened
        while (write_count.load() < 5) {
            std::this_thread::yield();
        }
        delta_writer->cancel(Status::Cancelled("concurrent cancel during write"));
        cancel_called.store(true);
    });

    writer_thread.join();
    cancel_thread.join();

    ASSERT_TRUE(cancel_called.load());

    delta_writer->close();
}

// Multi-node write: two compute nodes write one tablet in one transaction, each through its own bundle
// file. The node with a small share writes it as one bundled slice at end of stream; the node whose share
// fills memtables flushes mid-load and writes standalone segments. The sender folds the two logs into one,
// which must save, publish and read back every row.
TEST_F(LakeDeltaWriterTest, test_multi_node_write_with_a_bundled_and_a_standalone_writer) {
    static const int kChunkSize = 128;
    auto chunk0 = generate_data(kChunkSize);
    auto indexes = std::vector<uint32_t>(kChunkSize);
    for (int i = 0; i < kChunkSize; i++) {
        indexes[i] = i;
    }
    // Without load spill every full memtable is flushed straight into its own standalone segment.
    auto backup = config::enable_load_spill;
    config::enable_load_spill = false;
    DeferOp defer([&]() { config::enable_load_spill = backup; });

    const auto txn_id = next_id();
    const auto tablet_id = _tablet_metadata->id();
    auto write_share = [&](BundleWritableFileContext* bundle_context, int64_t max_buffer_size, int chunks) {
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .set_bundle_writable_file_context(bundle_context)
                                                   .set_multi_node_write(true)
                                                   .set_max_buffer_size(max_buffer_size)
                                                   .build());
        CHECK_OK(delta_writer->open());
        for (int i = 0; i < chunks; i++) {
            CHECK_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
        }
        ASSIGN_OR_ABORT(auto txn_log, delta_writer->finish_with_txnlog(DeltaWriterFinishMode::kDontWriteTxnLog));
        delta_writer->close();
        return TxnLogPB(*txn_log);
    };
    // Each node opens its own bundle file. 0 keeps the default memtable size; 1 byte fills it on every write.
    BundleWritableFileContext small_node_bundle;
    BundleWritableFileContext large_node_bundle;
    auto small_share = write_share(&small_node_bundle, 0, 1);
    auto large_share = write_share(&large_node_bundle, 1, 3);

    ASSERT_EQ(1, small_share.op_write().rowset().segment_metas_size());
    ASSERT_TRUE(small_share.op_write().rowset().segment_metas(0).has_bundle_file_offset());
    ASSERT_EQ(3, large_share.op_write().rowset().segment_metas_size());
    for (const auto& segment_meta : large_share.op_write().rowset().segment_metas()) {
        ASSERT_FALSE(segment_meta.has_bundle_file_offset());
    }

    // What TabletSinkSender does with the logs the writing nodes hand back.
    normalize_txn_log_after_load(&small_share);
    normalize_txn_log_after_load(&large_share);
    ASSERT_OK(merge_multi_node_write_txn_log(&small_share, &large_share));
    // put_txn_log runs before-save, which refused this log as a mix of bundled and standalone segments.
    ASSERT_OK(_tablet_mgr->put_txn_log(small_share));
    ASSERT_OK(publish_single_version(tablet_id, 2, txn_id).status());

    ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(tablet_id, 2));
    ASSERT_EQ(1, metadata->rowsets_size());
    ASSERT_EQ(4, metadata->rowsets(0).segment_metas_size());
    auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), metadata, *_schema);
    ASSERT_OK(reader->prepare());
    ASSERT_OK(reader->open(TabletReaderParams()));
    int64_t rows = 0;
    int64_t sum_c0 = 0;
    int64_t sum_c1 = 0;
    while (true) {
        auto chunk = ChunkFactory::new_chunk(*_schema, 128);
        auto st = reader->get_next(chunk.get());
        if (st.is_end_of_file()) {
            break;
        }
        ASSERT_OK(st);
        for (size_t i = 0; i < chunk->num_rows(); i++) {
            sum_c0 += chunk->get(i)[0].get_int32();
            sum_c1 += chunk->get(i)[1].get_int32();
        }
        rows += chunk->num_rows();
    }
    // Four copies of 0..127 in c0, and c1 = 3 * c0.
    EXPECT_EQ(4 * kChunkSize, rows);
    EXPECT_EQ(4 * (kChunkSize - 1) * kChunkSize / 2, sum_c0);
    EXPECT_EQ(3 * sum_c0, sum_c1);
}

} // namespace starrocks::lake
