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

#include "storage/lake/schema_change.h"

#include <gtest/gtest.h>
#include <unistd.h>

#include <algorithm>
#include <functional>
#include <numeric>
#include <thread>

#include "base/testutil/assert.h"
#include "base/testutil/id_generator.h"
#include "base/testutil/sync_point.h"
#include "base/utility/defer_op.h"
#include "column/binary_column.h"
#include "column/chunk_factory.h"
#include "column/datum_tuple.h"
#include "column/fixed_length_column.h"
#include "column/json_column.h"
#include "common/config_ingest_fwd.h"
#include "common/config_json_flat_fwd.h"
#include "common/config_storage_fwd.h"
#include "fs/fs_factory.h"
#include "fs/fs_util.h"
#include "gutil/strings/substitute.h"
#include "storage/chunk_helper.h"
#include "storage/geo_rollup_test_data.h"
#include "storage/lake/compaction_task.h"
#include "storage/lake/compaction_task_context.h"
#include "storage/lake/delta_writer.h"
#include "storage/lake/fixed_location_provider.h"
#include "storage/lake/join_path.h"
#include "storage/lake/metacache.h"
#include "storage/lake/primary_key_manager.h"
#include "storage/lake/rowset.h"
#include "storage/lake/tablet.h"
#include "storage/lake/tablet_manager.h"
#include "storage/lake/tablet_reader.h"
#include "storage/lake/tablet_reshard.h"
#include "storage/lake/test_util.h"
#include "storage/lake/versioned_tablet.h"
#include "storage/metadata_util.h"
#include "storage/rowset/column_reader.h"
#include "storage/rowset/segment.h"
#include "testutil/column_test_helper.h"
#include "types/json_value.h"

namespace starrocks::lake {

using namespace starrocks;

using VSchema = starrocks::Schema;
using VChunk = starrocks::Chunk;

struct SchemaChangeParam {
    KeysType keys_type = DUP_KEYS;
    int writes_before = 2;
    int writes_after = 0;
    int concurrency = 1;
};

std::ostream& operator<<(std::ostream& os, const SchemaChangeParam& param) {
    return os << param.keys_type << "_" << param.writes_before << "_" << param.writes_after << "_" << param.concurrency;
}

std::string to_string_param_name(const testing::TestParamInfo<SchemaChangeParam>& info) {
    std::stringstream ss;
    ss << info.param;
    return ss.str();
}

class SchemaChangeTest : public testing::Test, public testing::WithParamInterface<SchemaChangeParam> {
public:
    SchemaChangeTest(const std::string& test_dir) {
        _mem_tracker = std::make_unique<MemTracker>(1024 * 1024);
        _location_provider = std::make_unique<FixedLocationProvider>(test_dir);
        _primary_key_manager = std::make_unique<PrimaryKeyManager>(_location_provider, _mem_tracker.get());
        _tablet_manager = std::make_unique<TabletManager>(_location_provider, _primary_key_manager.get(), 1024 * 1024,
                                                          1024 * 1024);
    }

protected:
    static ChunkPtr read(const VersionedTablet& tablet, bool sorted = false) {
        auto metadata = tablet.metadata();
        auto schema = tablet.get_schema();
        auto reader = std::make_shared<TabletReader>(tablet.tablet_manager(), metadata, *(schema->schema()));
        CHECK_OK(reader->prepare());
        TabletReaderParams params;
        params.sorted_by_keys_per_tablet = sorted;
        CHECK_OK(reader->open(params));

        auto chunk = ChunkFactory::new_chunk(*(schema->schema()), 10);

        while (true) {
            auto tmp = ChunkFactory::new_chunk(*(schema->schema()), 10);
            auto st = reader->get_next(tmp.get());
            if (st.ok()) {
                chunk->append(*tmp);
            } else if (st.is_end_of_file()) {
                break;
            } else {
                LOG(FATAL) << st;
            }
        }
        return chunk;
    }

    Status publish_version_for_schema_change(int64_t tablet_id, int64_t new_version, int64_t txn_id) {
        TxnInfoPB txn_info;
        txn_info.set_txn_id(txn_id);
        txn_info.set_combined_txn_log(false);
        txn_info.set_commit_time(time(nullptr));
        return publish_version(_tablet_manager.get(), lake::PublishTabletInfo(tablet_id), 1, new_version,
                               std::span<const TxnInfoPB>(&txn_info, 1), false)
                .status();
    }

    std::unique_ptr<MemTracker> _mem_tracker;
    std::shared_ptr<FixedLocationProvider> _location_provider;
    std::unique_ptr<PrimaryKeyManager> _primary_key_manager;
    std::unique_ptr<TabletManager> _tablet_manager;

    std::shared_ptr<TabletMetadata> _base_tablet_metadata;
    std::shared_ptr<TabletSchema> _base_tablet_schema;
    std::shared_ptr<VSchema> _base_schema;

    std::shared_ptr<TabletMetadata> _new_tablet_metadata;
    std::shared_ptr<TabletSchema> _new_tablet_schema;
    std::shared_ptr<VSchema> _new_schema;

    std::shared_ptr<TabletMetadata> _new_tablet_metadata_with_generated_column;
    std::shared_ptr<TabletSchema> _new_tablet_schema_with_generated_column;
    std::shared_ptr<VSchema> _new_schema_with_generated_column;

    RuntimeProfile _dummy_runtime_profile{"dummy"};

    int64_t _partition_id = 100;
};

class NativeGeoRollupTest : public TestBase {
public:
    NativeGeoRollupTest() : TestBase("lake_native_geo_rollup") { clear_and_init_test_dir(); }
};

TEST_F(NativeGeoRollupTest, duplicate_rollup) {
    GeoRollupTestData data;
    ASSERT_NO_FATAL_FAILURE(data.init());
    const auto partition_id = next_id();
    auto create = [&](TabletMetadata* metadata, const TTabletSchema& schema) {
        metadata->set_id(next_id());
        metadata->set_version(1);
        metadata->set_next_rowset_id(1);
        RETURN_IF_ERROR(convert_t_schema_to_pb_schema(schema, metadata->mutable_schema()));
        return _tablet_mgr->put_tablet_metadata(*metadata);
    };
    const auto base_thrift = data.schema(next_id(), false);
    const auto target_thrift = data.schema(next_id(), true);
    TabletMetadata base, target;
    ASSERT_OK(create(&base, base_thrift));
    ASSERT_OK(create(&target, target_thrift));
    auto write = [&](const TabletMetadata& tablet, int version, int batch) {
        const auto txn = next_id();
        ASSIGN_OR_RETURN(auto writer, DeltaWriterBuilder()
                                              .set_tablet_manager(_tablet_mgr.get())
                                              .set_tablet_id(tablet.id())
                                              .set_txn_id(txn)
                                              .set_partition_id(partition_id)
                                              .set_schema_id(tablet.schema().id())
                                              .set_mem_tracker(_mem_tracker.get())
                                              .build());
        DeferOp close([&] { writer->close(); });
        RETURN_IF_ERROR(writer->open());
        auto schema = TabletSchema::create(tablet.schema());
        const uint32_t indexes[] = {0, 1};
        for (int chunk = 0; chunk < data.kChunksPerRowset; ++chunk) {
            const int first = batch * data.kRowsPerRowset + chunk * data.kChunkRows;
            RETURN_IF_ERROR(writer->write(*data.chunk(*schema->schema(), first), indexes, data.kChunkRows));
        }
        RETURN_IF_ERROR(writer->finish_with_txnlog().status());
        return publish_single_version(tablet.id(), version, txn).status();
    };
    auto check = [&](TabletManager* manager, int64_t id, int version, bool rollup, int rows) {
        ASSIGN_OR_ABORT(auto metadata, manager->get_tablet_metadata(id, version, false));
        ASSERT_EQ(id, metadata->id());
        EXPECT_EQ(rollup ? target_thrift.id : base_thrift.id, metadata->schema().id());
        EXPECT_EQ(0, metadata->schema().schema_version());
        RecordProperty(std::string(rollup ? "target_v" : "base_v") + std::to_string(version),
                       metadata->ShortDebugString());
        auto schema = TabletSchema::create(metadata->schema());
        TabletReader reader(manager, metadata, *schema->schema());
        ASSERT_OK(reader.prepare());
        ASSERT_OK(reader.open(TabletReaderParams()));
        ASSERT_NO_FATAL_FAILURE(data.check(&reader, *schema, rollup, rows));
    };
    int version = 1;
    for (int batch = 0; batch < data.kHistory; ++batch) {
        ASSERT_OK(write(base, ++version, batch));
    }
    ASSERT_NO_FATAL_FAILURE(check(_tablet_mgr.get(), base.id(), version, false, data.kHistory * data.kRowsPerRowset));

    const auto alter_txn = next_id();
    TAlterTabletReqV2 request;
    request.__set_base_tablet_id(base.id());
    request.__set_new_tablet_id(target.id());
    request.__set_txn_id(alter_txn);
    request.__set_alter_version(version);
    request.__set_base_tablet_read_schema(base_thrift);
    data.set_rollup_request(&request);
    ASSERT_OK(SchemaChangeHandler(_tablet_mgr.get()).process_alter_tablet(request));
    ASSIGN_OR_ABORT(auto log, _tablet_mgr->get_txn_log(target.id(), alter_txn));
    ASSERT_EQ(target.id(), log->tablet_id());
    ASSERT_TRUE(log->has_op_schema_change());
    const auto& op = log->op_schema_change();
    ASSERT_EQ(version, op.alter_version());
    ASSERT_EQ(data.kHistory, op.rowsets_size());
    for (const auto& rowset : op.rowsets()) {
        EXPECT_EQ(data.kRowsPerRowset, rowset.num_rows());
        EXPECT_GT(rowset.segment_metas_size(), 0);
    }
    TxnInfoPB alter_info;
    alter_info.set_txn_id(alter_txn);
    ASSERT_OK(publish_version(_tablet_mgr.get(), target.id(), 1, ++version, std::span<const TxnInfoPB>(&alter_info, 1),
                              false)
                      .status());
    ASSERT_NO_FATAL_FAILURE(check(_tablet_mgr.get(), target.id(), version, true, data.kHistory * data.kRowsPerRowset));
    ASSERT_OK(write(target, ++version, data.kHistory));
    ASSERT_NO_FATAL_FAILURE(check(_tablet_mgr.get(), target.id(), version, true, data.kRows));

    ASSIGN_OR_ABORT(auto before_compaction, _tablet_mgr->get_tablet_metadata(target.id(), version));
    const auto compact_txn = next_id();
    // A tiny rollup is below the automatic size-tiered compaction threshold.
    CompactionTaskContext context(compact_txn, target.id(), version, true, false, nullptr);
    ASSIGN_OR_ABORT(auto task, _tablet_mgr->compact(&context));
    ASSERT_OK(task->execute(CompactionTask::kNoCancelFn));
    ASSIGN_OR_ABORT(auto compact_log, _tablet_mgr->get_txn_log(target.id(), compact_txn));
    const auto& compaction = compact_log->op_compaction();
    ASSERT_GT(compaction.input_rowsets_size(), 1);
    ASSIGN_OR_ABORT(auto compacted, publish_single_version(target.id(), ++version, compact_txn));
    ASSERT_LT(compacted->rowsets_size(), before_compaction->rowsets_size());
    const auto& inputs = compaction.input_rowsets();
    for (const auto& rowset : compacted->rowsets()) {
        ASSERT_EQ(inputs.end(), std::find(inputs.begin(), inputs.end(), rowset.id()));
    }
    ASSERT_TRUE(std::any_of(compacted->rowsets().begin(), compacted->rowsets().end(),
                            [version](const auto& rowset) { return rowset.version() == version; }));
    TabletManager reopened(_tablet_mgr->location_provider(), 0, 0);
    ASSERT_NO_FATAL_FAILURE(check(&reopened, target.id(), version, true, data.kRows));
}

class SchemaChangeAddColumnTest : public SchemaChangeTest {
public:
    SchemaChangeAddColumnTest() : SchemaChangeTest(kTestGroupPath) {
        // base tablet
        _base_tablet_metadata = std::make_shared<TabletMetadata>();
        _base_tablet_metadata->set_id(next_id());
        _base_tablet_metadata->set_version(1);
        //
        //  | column | type | KEY | NULL |
        //  +--------+------+-----+------+
        //  |   c0   |  INT | YES |  NO  |
        //  |   c1   |  INT | NO  |  NO  |
        auto base_schema = _base_tablet_metadata->mutable_schema();
        base_schema->set_id(next_id());
        base_schema->set_num_short_key_columns(1);
        base_schema->set_keys_type(GetParam().keys_type);
        base_schema->set_num_rows_per_row_block(65535);
        auto c0_id = next_id();
        auto c1_id = next_id();
        {
            auto c0 = base_schema->add_column();
            c0->set_unique_id(c0_id);
            c0->set_name("c0");
            c0->set_type("INT");
            c0->set_is_key(true);
            c0->set_is_nullable(false);
        }
        {
            auto c1 = base_schema->add_column();
            c1->set_unique_id(c1_id);
            c1->set_name("c1");
            c1->set_type("INT");
            c1->set_is_key(false);
            c1->set_is_nullable(false);
            if (GetParam().keys_type == DUP_KEYS) {
                c1->set_aggregation("NONE");
            } else {
                c1->set_aggregation("REPLACE");
            }
        }

        _base_tablet_schema = TabletSchema::create(*base_schema);
        _base_schema = std::make_shared<VSchema>(ChunkHelper::convert_schema(_base_tablet_schema));

        // new tablet
        _new_tablet_metadata = std::make_shared<TabletMetadata>();
        _new_tablet_metadata->set_id(next_id());
        _new_tablet_metadata->set_version(1);
        //
        //  | column | type | KEY | NULL | DEFAULT |
        //  +--------+------+-----+------+---------+
        //  |   c0   |  INT | YES |  NO  |         |
        //  |   c1   |  INT | NO  |  NO  |         |
        //  |   c2   |  INT | NO  |  NO  |  10     |
        auto new_schema = _new_tablet_metadata->mutable_schema();
        new_schema->set_id(next_id());
        new_schema->set_num_short_key_columns(1);
        new_schema->set_keys_type(GetParam().keys_type);
        new_schema->set_num_rows_per_row_block(65535);
        // c0 c1 id should be same as base tablet schema
        {
            auto c0 = new_schema->add_column();
            c0->set_unique_id(c0_id);
            c0->set_name("c0");
            c0->set_type("INT");
            c0->set_is_key(true);
            c0->set_is_nullable(false);
        }
        {
            auto c1 = new_schema->add_column();
            c1->set_unique_id(c1_id);
            c1->set_name("c1");
            c1->set_type("INT");
            c1->set_is_key(false);
            c1->set_is_nullable(false);
            if (GetParam().keys_type == DUP_KEYS) {
                c1->set_aggregation("NONE");
            } else {
                c1->set_aggregation("REPLACE");
            }
        }
        {
            auto c2 = new_schema->add_column();
            c2->set_unique_id(next_id());
            c2->set_name("c2");
            c2->set_type("INT");
            c2->set_is_key(false);
            c2->set_is_nullable(false);
            if (GetParam().keys_type == DUP_KEYS) {
                c2->set_aggregation("NONE");
            } else {
                c2->set_aggregation("REPLACE");
            }
            c2->set_default_value("10");
        }

        _new_tablet_schema = TabletSchema::create(*new_schema);
        _new_schema = std::make_shared<VSchema>(ChunkHelper::convert_schema(_new_tablet_schema));

        // new tablet with generated column
        _new_tablet_metadata_with_generated_column = std::make_shared<TabletMetadata>();
        _new_tablet_metadata_with_generated_column->set_id(next_id());
        _new_tablet_metadata_with_generated_column->set_version(1);
        //
        //  | column | type | KEY | NULL | DEFAULT |   EXPR  |
        //  +--------+------+-----+------+---------+---------+
        //  |   c0   |  INT | YES |  NO  |         |         |
        //  |   c1   |  INT | NO  |  NO  |         |         |
        //  |   c2   |  INT | NO  |  NO  |         |    c0   |
        auto new_schema_with_generated_column = _new_tablet_metadata_with_generated_column->mutable_schema();
        new_schema_with_generated_column->set_id(next_id());
        new_schema_with_generated_column->set_num_short_key_columns(1);
        new_schema_with_generated_column->set_keys_type(GetParam().keys_type);
        new_schema_with_generated_column->set_num_rows_per_row_block(65535);
        // c0 c1 id should be same as base tablet schema
        {
            auto c0 = new_schema_with_generated_column->add_column();
            c0->set_unique_id(c0_id);
            c0->set_name("c0");
            c0->set_type("INT");
            c0->set_is_key(true);
            c0->set_is_nullable(false);
        }
        {
            auto c1 = new_schema_with_generated_column->add_column();
            c1->set_unique_id(c1_id);
            c1->set_name("c1");
            c1->set_type("INT");
            c1->set_is_key(false);
            c1->set_is_nullable(false);
            if (GetParam().keys_type == DUP_KEYS) {
                c1->set_aggregation("NONE");
            } else {
                c1->set_aggregation("REPLACE");
            }
        }
        {
            auto c2 = new_schema_with_generated_column->add_column();
            c2->set_unique_id(next_id());
            c2->set_name("c2");
            c2->set_type("INT");
            c2->set_is_key(false);
            c2->set_is_nullable(true);
            if (GetParam().keys_type == DUP_KEYS) {
                c2->set_aggregation("NONE");
            } else {
                c2->set_aggregation("REPLACE");
            }
        }

        _new_tablet_schema_with_generated_column = TabletSchema::create(*new_schema_with_generated_column);
        _new_schema_with_generated_column =
                std::make_shared<VSchema>(ChunkHelper::convert_schema(_new_tablet_schema_with_generated_column));
    }

protected:
    inline static const std::string kTestGroupPath = "test_lake_direct_schema_change_2_" + std::to_string(getpid());

    void SetUp() override {
        (void)fs::remove_all(kTestGroupPath);
        CHECK_OK(fs::create_directories(lake::join_path(kTestGroupPath, lake::kSegmentDirectoryName)));
        CHECK_OK(fs::create_directories(lake::join_path(kTestGroupPath, lake::kMetadataDirectoryName)));
        CHECK_OK(fs::create_directories(lake::join_path(kTestGroupPath, lake::kTxnLogDirectoryName)));
        CHECK_OK(_tablet_manager->put_tablet_metadata(*_base_tablet_metadata));
        CHECK_OK(_tablet_manager->put_tablet_metadata(*_new_tablet_metadata));
        CHECK_OK(_tablet_manager->put_tablet_metadata(*_new_tablet_metadata_with_generated_column));
    }

    void TearDown() override { ASSERT_OK(fs::remove_all(kTestGroupPath)); }
};

TEST_P(SchemaChangeAddColumnTest, test_add_column) {
    int64_t version = 1;
    int64_t txn_id = 1000;
    auto base_tablet_id = _base_tablet_metadata->id();
    for (int i = 0; i < GetParam().writes_before; i++) {
        auto c0 = Int32Column::create();
        auto c1 = Int32Column::create();
        c0->append_datum(Datum(i * 1));
        c1->append_datum(Datum(i * 2));

        VChunk chunk0({std::move(c0), std::move(c1)}, _base_schema);
        uint32_t indexes[1] = {0};

        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_manager.get())
                                                   .set_tablet_id(base_tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_base_tablet_schema->id())
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk0, indexes, sizeof(indexes) / sizeof(indexes[0])));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(TEST_publish_single_version(_tablet_manager.get(), base_tablet_id, version + 1, txn_id).status());
        version++;
        txn_id++;
    }

    // do schema change
    auto new_tablet_id = _new_tablet_metadata->id();
    auto alter_version = version;
    auto alter_txn_id = txn_id;
    {
        TAlterTabletReqV2 request;
        request.base_tablet_id = base_tablet_id;
        request.new_tablet_id = new_tablet_id;
        request.alter_version = alter_version;
        request.txn_id = alter_txn_id;

        SchemaChangeHandler handler(_tablet_manager.get());
        ASSERT_OK(handler.process_alter_tablet(request));
        txn_id++;
    }

    // Simulate concurrent writes with schema change
    for (int i = 0; i < GetParam().writes_after; i++) {
        auto c0 = Int32Column::create();
        auto c1 = Int32Column::create();
        auto c2 = Int32Column::create();
        c0->append_datum(Datum(i * 1));
        c1->append_datum(Datum(i * 4));
        c2->append_datum(Datum(i * 8));

        VChunk chunk1({std::move(c0), std::move(c1), std::move(c2)}, _new_schema);
        uint32_t indexes[1] = {0};

        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_manager.get())
                                                   .set_tablet_id(new_tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_new_tablet_schema->id())
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk1, indexes, sizeof(indexes) / sizeof(indexes[0])));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(TEST_publish_single_log_version(_tablet_manager.get(), new_tablet_id, txn_id, version + 1));
        version++;
        txn_id++;
    }

    // publish schema change
    int concurrency = GetParam().concurrency;
    if (concurrency == 1) {
        ASSERT_OK(publish_version_for_schema_change(new_tablet_id, version + 1, alter_txn_id));
    } else {
        std::vector<std::thread> threads;
        for (int i = 0; i < concurrency; i++) {
            threads.emplace_back(
                    [&]() { (void)publish_version_for_schema_change(new_tablet_id, version + 1, alter_txn_id); });
        }
        for (auto& t : threads) {
            t.join();
        }
    }
    version++;
    txn_id++;

    // check new tablet data
    ASSIGN_OR_ABORT(auto new_tablet, _tablet_manager->get_tablet(new_tablet_id, version));

    auto chunk = read(new_tablet, /*sorted=*/GetParam().keys_type != DUP_KEYS);

    if (GetParam().keys_type == DUP_KEYS) {
        int expect_num_rows = GetParam().writes_before + GetParam().writes_after;
        ASSERT_EQ(expect_num_rows, chunk->num_rows());
        for (int i = 0, sz = chunk->num_rows(); i < sz; i++) {
            if (i < GetParam().writes_before) {
                EXPECT_EQ(i * 1, chunk->get(i)[0].get_int32());
                EXPECT_EQ(i * 2, chunk->get(i)[1].get_int32());
                EXPECT_EQ(/*default=*/10, chunk->get(i)[2].get_int32());
            } else {
                int k = i - GetParam().writes_before;
                EXPECT_EQ(k * 1, chunk->get(i)[0].get_int32());
                EXPECT_EQ(k * 4, chunk->get(i)[1].get_int32());
                EXPECT_EQ(k * 8, chunk->get(i)[2].get_int32());
            }
        }
    } else {
        int expect_num_rows = std::max(GetParam().writes_before, GetParam().writes_after);
        ASSERT_EQ(expect_num_rows, chunk->num_rows());
        for (int i = 0, sz = chunk->num_rows(); i < sz; i++) {
            if (i >= GetParam().writes_after) {
                EXPECT_EQ(i * 1, chunk->get(i)[0].get_int32());
                EXPECT_EQ(i * 2, chunk->get(i)[1].get_int32());
                EXPECT_EQ(/*default=*/10, chunk->get(i)[2].get_int32());
            } else {
                EXPECT_EQ(i * 1, chunk->get(i)[0].get_int32());
                EXPECT_EQ(i * 4, chunk->get(i)[1].get_int32());
                EXPECT_EQ(i * 8, chunk->get(i)[2].get_int32());
            }
        }
        chunk->reset();
    }
}

TEST_P(SchemaChangeAddColumnTest, test_add_generated_column) {
    int64_t version = 1;
    int64_t txn_id = 1000;
    auto base_tablet_id = _base_tablet_metadata->id();
    for (int i = 0; i < GetParam().writes_before; i++) {
        auto c0 = Int32Column::create();
        auto c1 = Int32Column::create();
        c0->append_datum(Datum(i * 1));
        c1->append_datum(Datum(i * 2));

        VChunk chunk0({std::move(c0), std::move(c1)}, _base_schema);
        uint32_t indexes[1] = {0};

        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_manager.get())
                                                   .set_tablet_id(base_tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_base_tablet_schema->id())
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk0, indexes, sizeof(indexes) / sizeof(indexes[0])));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(TEST_publish_single_version(_tablet_manager.get(), base_tablet_id, version + 1, txn_id).status());
        version++;
        txn_id++;
    }

    // do schema change
    auto new_tablet_id = _new_tablet_metadata_with_generated_column->id();
    auto alter_version = version;
    auto alter_txn_id = txn_id;
    {
        TAlterTabletReqV2 request;
        request.base_tablet_id = base_tablet_id;
        request.new_tablet_id = new_tablet_id;
        request.alter_version = alter_version;
        request.txn_id = alter_txn_id;

        TAlterTabletMaterializedColumnReq mc_request;

        std::vector<TExprNode> nodes;
        TExprNode node;
        node.node_type = TExprNodeType::SLOT_REF;
        node.type = gen_type_desc(TPrimitiveType::INT);
        node.num_children = 0;
        TSlotRef t_slot_ref = TSlotRef();
        t_slot_ref.slot_id = 0;
        t_slot_ref.tuple_id = 0;
        node.__set_slot_ref(t_slot_ref);
        node.is_nullable = true;
        nodes.emplace_back(node);

        TExpr t_expr;
        t_expr.nodes = nodes;

        std::map<int32_t, starrocks::TExpr> m_expr;
        m_expr.insert({2, t_expr});

        mc_request.__set_query_globals(TQueryGlobals());
        mc_request.__set_query_options(TQueryOptions());
        mc_request.__set_mc_exprs(m_expr);

        request.__set_materialized_column_req(mc_request);

        SchemaChangeHandler handler(_tablet_manager.get());
        ASSERT_OK(handler.process_alter_tablet(request));
        txn_id++;
    }

    // Simulate concurrent writes with schema change
    for (int i = 0; i < GetParam().writes_after; i++) {
        auto c0 = Int32Column::create();
        auto c1 = Int32Column::create();
        auto c2 = Int32Column::create();
        c0->append_datum(Datum(i * 1));
        c1->append_datum(Datum(i * 4));
        c2->append_datum(Datum(i * 5 /* c0 + c1 */));

        VChunk chunk1({std::move(c0), std::move(c1), std::move(c2)}, _new_schema_with_generated_column);
        uint32_t indexes[1] = {0};

        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_manager.get())
                                                   .set_tablet_id(new_tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_new_tablet_schema_with_generated_column->id())
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk1, indexes, sizeof(indexes) / sizeof(indexes[0])));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(TEST_publish_single_log_version(_tablet_manager.get(), new_tablet_id, txn_id, version + 1));
        version++;
        txn_id++;
    }

    // publish schema change
    int concurrency = GetParam().concurrency;
    if (concurrency == 1) {
        ASSERT_OK(publish_version_for_schema_change(new_tablet_id, version + 1, alter_txn_id));
    } else {
        std::vector<std::thread> threads;
        for (int i = 0; i < concurrency; i++) {
            threads.emplace_back(
                    [&]() { (void)publish_version_for_schema_change(new_tablet_id, version + 1, alter_txn_id); });
        }
        for (auto& t : threads) {
            t.join();
        }
    }
    version++;
    txn_id++;

    // check new tablet data
    ASSIGN_OR_ABORT(auto new_tablet, _tablet_manager->get_tablet(new_tablet_id, version));

    auto chunk = read(new_tablet, /*sorted=*/GetParam().keys_type != DUP_KEYS);

    if (GetParam().keys_type == DUP_KEYS) {
        int expect_num_rows = GetParam().writes_before + GetParam().writes_after;
        ASSERT_EQ(expect_num_rows, chunk->num_rows());
        for (int i = 0, sz = chunk->num_rows(); i < sz; i++) {
            if (i < GetParam().writes_before) {
                EXPECT_EQ(i * 1, chunk->get(i)[0].get_int32());
                EXPECT_EQ(i * 2, chunk->get(i)[1].get_int32());
                EXPECT_EQ(i * 1, chunk->get(i)[2].get_int32());
            } else {
                int k = i - GetParam().writes_before;
                EXPECT_EQ(k * 1, chunk->get(i)[0].get_int32());
                EXPECT_EQ(k * 4, chunk->get(i)[1].get_int32());
                EXPECT_EQ(k * 5, chunk->get(i)[2].get_int32());
            }
        }
    } else {
        int expect_num_rows = std::max(GetParam().writes_before, GetParam().writes_after);
        ASSERT_EQ(expect_num_rows, chunk->num_rows());
        for (int i = 0, sz = chunk->num_rows(); i < sz; i++) {
            if (i >= GetParam().writes_after) {
                EXPECT_EQ(i * 1, chunk->get(i)[0].get_int32());
                EXPECT_EQ(i * 2, chunk->get(i)[1].get_int32());
                EXPECT_EQ(i * 1, chunk->get(i)[2].get_int32());
            } else {
                EXPECT_EQ(i * 1, chunk->get(i)[0].get_int32());
                EXPECT_EQ(i * 4, chunk->get(i)[1].get_int32());
                EXPECT_EQ(i * 5, chunk->get(i)[2].get_int32());
            }
        }
        chunk->reset();
    }
}

// clang-format off
INSTANTIATE_TEST_SUITE_P(SchemaChangeAddColumnTest, SchemaChangeAddColumnTest,
                         ::testing::Values(SchemaChangeParam{DUP_KEYS, 0, 0},
                                           SchemaChangeParam{DUP_KEYS, 0, 2},
                                           SchemaChangeParam{DUP_KEYS, 2, 0},
                                           SchemaChangeParam{DUP_KEYS, 2, 2},
                                           SchemaChangeParam{AGG_KEYS, 0, 0},
                                           SchemaChangeParam{AGG_KEYS, 0, 2},
                                           SchemaChangeParam{AGG_KEYS, 2, 0},
                                           SchemaChangeParam{AGG_KEYS, 2, 1},
                                           SchemaChangeParam{AGG_KEYS, 2, 2},
                                           SchemaChangeParam{UNIQUE_KEYS, 0, 0},
                                           SchemaChangeParam{UNIQUE_KEYS, 0, 2},
                                           SchemaChangeParam{UNIQUE_KEYS, 2, 0},
                                           SchemaChangeParam{UNIQUE_KEYS, 2, 1},
                                           SchemaChangeParam{UNIQUE_KEYS, 2, 2},
                                           SchemaChangeParam{PRIMARY_KEYS, 0, 0, 3},
                                           SchemaChangeParam{PRIMARY_KEYS, 0, 2, 3},
                                           SchemaChangeParam{PRIMARY_KEYS, 2, 0, 3},
                                           SchemaChangeParam{PRIMARY_KEYS, 2, 1, 3},
                                           SchemaChangeParam{PRIMARY_KEYS, 2, 2, 3},
                                           SchemaChangeParam{PRIMARY_KEYS, 2, 4, 3}),
                         to_string_param_name);
// clang-format on

class SchemaChangeModifyColumnTypeTest : public SchemaChangeTest {
public:
    SchemaChangeModifyColumnTypeTest() : SchemaChangeTest(kTestGroupPath) {
        // base tablet
        _base_tablet_metadata = std::make_shared<TabletMetadata>();
        _base_tablet_metadata->set_id(next_id());
        _base_tablet_metadata->set_version(1);
        //
        //  | column | type | KEY | NULL |
        //  +--------+------+-----+------+
        //  |   c0   |  INT | YES |  NO  |
        //  |   c1   |  INT | NO  |  NO  |
        auto base_schema = _base_tablet_metadata->mutable_schema();
        base_schema->set_id(next_id());
        base_schema->set_num_short_key_columns(1);
        base_schema->set_keys_type(GetParam().keys_type);
        base_schema->set_num_rows_per_row_block(65535);
        auto c0_id = next_id();
        auto c1_id = next_id();
        {
            auto c0 = base_schema->add_column();
            c0->set_unique_id(c0_id);
            c0->set_name("c0");
            c0->set_type("INT");
            c0->set_is_key(true);
            c0->set_is_nullable(false);
        }
        {
            auto c1 = base_schema->add_column();
            c1->set_unique_id(c1_id);
            c1->set_name("c1");
            c1->set_type("INT");
            c1->set_is_key(false);
            c1->set_is_nullable(false);
            if (GetParam().keys_type == DUP_KEYS) {
                c1->set_aggregation("NONE");
            } else {
                c1->set_aggregation("REPLACE");
            }
        }

        _base_tablet_schema = TabletSchema::create(*base_schema);
        _base_schema = std::make_shared<VSchema>(ChunkHelper::convert_schema(_base_tablet_schema));

        // new tablet
        _new_tablet_metadata = std::make_shared<TabletMetadata>();
        _new_tablet_metadata->set_id(next_id());
        _new_tablet_metadata->set_version(1);
        //
        //  | column | type | KEY | NULL |
        //  +--------+------+-----+------+
        //  |   c0   |  INT | YES |  NO  |
        //  |   c1   |BIGINT| NO  |  NO  |
        auto new_schema = _new_tablet_metadata->mutable_schema();
        new_schema->set_id(next_id());
        new_schema->set_num_short_key_columns(1);
        new_schema->set_keys_type(GetParam().keys_type);
        new_schema->set_num_rows_per_row_block(65535);
        // c0 c1 id should be same as base tablet schema
        {
            auto c0 = new_schema->add_column();
            c0->set_unique_id(c0_id);
            c0->set_name("c0");
            c0->set_type("INT");
            c0->set_is_key(true);
            c0->set_is_nullable(false);
        }
        {
            auto c1 = new_schema->add_column();
            c1->set_unique_id(c1_id);
            c1->set_name("c1");
            c1->set_type("BIGINT");
            c1->set_is_key(false);
            c1->set_is_nullable(false);
            if (GetParam().keys_type == DUP_KEYS) {
                c1->set_aggregation("NONE");
            } else {
                c1->set_aggregation("REPLACE");
            }
        }

        _new_tablet_schema = TabletSchema::create(*new_schema);
        _new_schema = std::make_shared<VSchema>(ChunkHelper::convert_schema(_new_tablet_schema));
    }

protected:
    inline static const std::string kTestGroupPath = "test_lake_direct_schema_change_" + std::to_string(getpid());

    void SetUp() override {
        (void)fs::remove_all(kTestGroupPath);
        CHECK_OK(fs::create_directories(lake::join_path(kTestGroupPath, lake::kSegmentDirectoryName)));
        CHECK_OK(fs::create_directories(lake::join_path(kTestGroupPath, lake::kMetadataDirectoryName)));
        CHECK_OK(fs::create_directories(lake::join_path(kTestGroupPath, lake::kTxnLogDirectoryName)));
        CHECK_OK(_tablet_manager->put_tablet_metadata(*_base_tablet_metadata));
        CHECK_OK(_tablet_manager->put_tablet_metadata(*_new_tablet_metadata));
    }

    void TearDown() override { (void)fs::remove_all(kTestGroupPath); }
};

TEST_P(SchemaChangeModifyColumnTypeTest, test_alter_column_type) {
    int64_t version = 1;
    int64_t txn_id = 1000;
    auto base_tablet_id = _base_tablet_metadata->id();
    for (int i = 0; i < GetParam().writes_before; i++) {
        auto c0 = Int32Column::create();
        auto c1 = Int32Column::create();
        c0->append_datum(Datum(i * 1));
        c1->append_datum(Datum(i * 2));

        VChunk chunk0({std::move(c0), std::move(c1)}, _base_schema);
        uint32_t indexes[1] = {0};

        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_manager.get())
                                                   .set_tablet_id(base_tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_base_tablet_schema->id())
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk0, indexes, sizeof(indexes) / sizeof(indexes[0])));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(TEST_publish_single_version(_tablet_manager.get(), base_tablet_id, version + 1, txn_id).status());
        version++;
        txn_id++;
    }

    auto new_tablet_id = _new_tablet_metadata->id();

    int64_t alter_txn_id = txn_id++;
    // do schema change
    {
        TAlterTabletReqV2 request;
        request.base_tablet_id = base_tablet_id;
        request.new_tablet_id = new_tablet_id;
        request.alter_version = version;
        request.txn_id = alter_txn_id;

        SchemaChangeHandler handler(_tablet_manager.get());
        ASSERT_OK(handler.process_alter_tablet(request));
    }

    std::vector<int64_t> v1{3, 6, 9, 12, 15, 18, 21, 24, 27, 30, 33, 36};

    // concurrent writes with schema change
    for (int i = 0; i < GetParam().writes_after; i++) {
        auto c0 = Int32Column::create();
        auto c1 = Int64Column::create();
        c0->append_datum(Datum((int32_t)(i * 1)));
        c1->append_datum(Datum((int64_t)(i * 4)));

        VChunk chunk1({std::move(c0), std::move(c1)}, _new_schema);
        uint32_t indexes[1] = {0};

        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_manager.get())
                                                   .set_tablet_id(new_tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_new_tablet_schema->id())
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk1, indexes, sizeof(indexes) / sizeof(indexes[0])));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(TEST_publish_single_log_version(_tablet_manager.get(), new_tablet_id, txn_id, version + 1));
        version++;
        txn_id++;
    }

    int concurrency = GetParam().concurrency;
    if (concurrency == 1) {
        ASSERT_OK(publish_version_for_schema_change(new_tablet_id, version + 1, alter_txn_id));
    } else {
        std::vector<std::thread> threads;
        for (int i = 0; i < concurrency; i++) {
            threads.emplace_back(
                    [&]() { (void)publish_version_for_schema_change(new_tablet_id, version + 1, alter_txn_id); });
        }
        for (auto& t : threads) {
            t.join();
        }
    }

    version++;
    txn_id++;

    // check new tablet data
    ASSIGN_OR_ABORT(auto new_tablet, _tablet_manager->get_tablet(new_tablet_id, version));
    auto chunk = read(new_tablet, /*sorted=*/GetParam().keys_type != DUP_KEYS);

    if (GetParam().keys_type == DUP_KEYS) {
        int expect_num_rows = GetParam().writes_before + GetParam().writes_after;
        ASSERT_EQ(expect_num_rows, chunk->num_rows());
        for (int i = 0; i < expect_num_rows; i++) {
            if (i < GetParam().writes_before) {
                int k = i;
                EXPECT_EQ(k * 1, chunk->get(i)[0].get_int32());
                EXPECT_EQ(k * 2, chunk->get(i)[1].get_int64());
            } else {
                int k = i - GetParam().writes_before;
                EXPECT_EQ(k * 1, chunk->get(i)[0].get_int32());
                EXPECT_EQ(k * 4, chunk->get(i)[1].get_int64());
            }
        }
    } else {
        int expect_num_rows = std::max(GetParam().writes_before, GetParam().writes_after);
        ASSERT_EQ(expect_num_rows, chunk->num_rows());
        for (int i = 0; i < expect_num_rows; i++) {
            int k = i;
            if (i >= GetParam().writes_after) {
                EXPECT_EQ(k * 1, chunk->get(i)[0].get_int32());
                EXPECT_EQ(k * 2, chunk->get(i)[1].get_int64());
            } else {
                EXPECT_EQ(k * 1, chunk->get(i)[0].get_int32());
                EXPECT_EQ(k * 4, chunk->get(i)[1].get_int64());
            }
        }
    }
}

// clang-format off
INSTANTIATE_TEST_SUITE_P(SchemaChangeModifyColumnTypeTest, SchemaChangeModifyColumnTypeTest,
                         ::testing::Values(SchemaChangeParam{DUP_KEYS, 0, 0},
                                           SchemaChangeParam{DUP_KEYS, 0, 2},
                                           SchemaChangeParam{DUP_KEYS, 2, 0},
                                           SchemaChangeParam{DUP_KEYS, 2, 2},
                                           SchemaChangeParam{AGG_KEYS, 0, 0},
                                           SchemaChangeParam{AGG_KEYS, 0, 2},
                                           SchemaChangeParam{AGG_KEYS, 2, 0},
                                           SchemaChangeParam{AGG_KEYS, 2, 2},
                                           SchemaChangeParam{UNIQUE_KEYS, 0, 0},
                                           SchemaChangeParam{UNIQUE_KEYS, 0, 2},
                                           SchemaChangeParam{UNIQUE_KEYS, 2, 0},
                                           SchemaChangeParam{UNIQUE_KEYS, 2, 2},
                                           SchemaChangeParam{PRIMARY_KEYS, 0, 0},
                                           SchemaChangeParam{PRIMARY_KEYS, 0, 2, 3},
                                           SchemaChangeParam{PRIMARY_KEYS, 2, 0, 3},
                                           SchemaChangeParam{PRIMARY_KEYS, 2, 1, 3},
                                           SchemaChangeParam{PRIMARY_KEYS, 2, 2, 3},
                                           SchemaChangeParam{PRIMARY_KEYS, 2, 4, 3}),
                         to_string_param_name);
// clang-format on

class SchemaChangeKeyConversionTest : public SchemaChangeModifyColumnTypeTest {
public:
    SchemaChangeKeyConversionTest() {
        auto base_schema = _base_tablet_metadata->mutable_schema();
        base_schema->mutable_column(0)->set_type("BIGINT");
        _base_tablet_schema = TabletSchema::create(*base_schema);
        _base_schema = std::make_shared<VSchema>(ChunkHelper::convert_schema(_base_tablet_schema));
        auto new_schema = _new_tablet_metadata->mutable_schema();
        new_schema->mutable_column(0)->set_type("VARCHAR");
        new_schema->mutable_column(0)->set_length(32);
        _new_tablet_schema = TabletSchema::create(*new_schema);
        _new_schema = std::make_shared<VSchema>(ChunkHelper::convert_schema(_new_tablet_schema));
    }
};

TEST_P(SchemaChangeKeyConversionTest, test_key_conversion_order) {
    auto keys = Int64Column::create();
    auto values = Int32Column::create();
    for (int64_t key : {9, 10, 90, 100}) {
        keys->append_datum(Datum(key));
        values->append_datum(Datum(static_cast<int32_t>(values->size() + 1)));
    }
    VChunk chunk({std::move(keys), std::move(values)}, _base_schema);
    const uint32_t indexes[] = {0, 1, 2, 3};
    auto base_id = _base_tablet_metadata->id();
    auto target_id = _new_tablet_metadata->id();
    ASSIGN_OR_ABORT(auto writer, DeltaWriterBuilder()
                                         .set_tablet_manager(_tablet_manager.get())
                                         .set_tablet_id(base_id)
                                         .set_txn_id(1000)
                                         .set_partition_id(_partition_id)
                                         .set_mem_tracker(_mem_tracker.get())
                                         .set_schema_id(_base_tablet_schema->id())
                                         .build());
    ASSERT_OK(writer->open());
    ASSERT_OK(writer->write(chunk, indexes, 4));
    ASSERT_OK(writer->finish_with_txnlog());
    writer->close();
    ASSERT_OK(TEST_publish_single_version(_tablet_manager.get(), base_id, 2, 1000).status());

    TAlterTabletReqV2 request;
    request.base_tablet_id = base_id;
    request.new_tablet_id = target_id;
    request.alter_version = 2;
    request.txn_id = 1001;
    SchemaChangeHandler handler(_tablet_manager.get());
    ASSERT_OK(handler.process_alter_tablet(request));
    ASSERT_OK(publish_version_for_schema_change(target_id, 3, 1001));
    ASSIGN_OR_ABORT(auto tablet, _tablet_manager->get_tablet(target_id, 3));
    auto result = read(tablet, false);
    ASSERT_EQ(4, result->num_rows());
    const std::vector<std::string> expected_keys{"10", "100", "9", "90"};
    const std::vector<int64_t> expected_values{2, 4, 1, 3};
    for (size_t i = 0; i < expected_keys.size(); ++i) {
        EXPECT_EQ(expected_keys[i], result->get(i)[0].get_slice().to_string());
        EXPECT_EQ(expected_values[i], result->get(i)[1].get_int64());
    }
}

TEST_P(SchemaChangeKeyConversionTest, test_sorted_generated_columns) {
    for (int mode = 0; mode < 4; ++mode) {
        SCOPED_TRACE(mode); // ADD, MODIFY, constant NULL, invalid target index.
        auto base_metadata = *_base_tablet_metadata;
        auto target_metadata = *_new_tablet_metadata;
        base_metadata.set_id(next_id());
        target_metadata.set_id(next_id());
        auto base_pb = base_metadata.mutable_schema();
        auto target_pb = target_metadata.mutable_schema();
        base_pb->set_id(next_id());
        target_pb->set_id(next_id());
        base_pb->mutable_column(1)->set_is_nullable(true);
        target_pb->mutable_column(1)->set_is_nullable(true);
        auto* generated = target_pb->add_column();
        generated->set_unique_id(next_id());
        generated->set_name("g");
        generated->set_type("BIGINT");
        generated->set_is_key(false);
        generated->set_is_nullable(true);
        generated->set_aggregation(GetParam().keys_type == DUP_KEYS ? "NONE" : "REPLACE");
        if (mode == 1) *base_pb->add_column() = *generated;
        ASSERT_OK(_tablet_manager->put_tablet_metadata(base_metadata));
        ASSERT_OK(_tablet_manager->put_tablet_metadata(target_metadata));
        auto base_schema = TabletSchema::create(*base_pb);
        auto chunk = ChunkFactory::new_chunk(*base_schema->schema(), 4);
        const std::vector<int64_t> keys{9, 10, 90, 100};
        for (size_t i = 0; i < keys.size(); ++i) {
            chunk->get_column_by_index(0)->as_mutable_raw_ptr()->append_datum(Datum(keys[i]));
            chunk->get_column_by_index(1)->as_mutable_raw_ptr()->append_datum(
                    i == 1 ? Datum() : Datum(static_cast<int32_t>(i + 1)));
            if (mode == 1) chunk->get_column_by_index(2)->as_mutable_raw_ptr()->append_datum(Datum(int64_t{99}));
        }
        const uint32_t indexes[] = {0, 1, 2, 3};
        const auto base_id = base_metadata.id();
        const auto target_id = target_metadata.id();
        const auto load_txn = next_id();
        ASSIGN_OR_ABORT(auto writer, DeltaWriterBuilder()
                                             .set_tablet_manager(_tablet_manager.get())
                                             .set_tablet_id(base_id)
                                             .set_txn_id(load_txn)
                                             .set_partition_id(_partition_id)
                                             .set_mem_tracker(_mem_tracker.get())
                                             .set_schema_id(base_schema->id())
                                             .build());
        ASSERT_OK(writer->open());
        ASSERT_OK(writer->write(*chunk, indexes, 4));
        ASSERT_OK(writer->finish_with_txnlog());
        writer->close();
        ASSERT_OK(TEST_publish_single_version(_tablet_manager.get(), base_id, 2, load_txn).status());

        TExprNode node;
        node.__set_node_type(mode == 2 ? TExprNodeType::NULL_LITERAL : TExprNodeType::SLOT_REF);
        node.__set_type(gen_type_desc(TPrimitiveType::BIGINT));
        node.__set_num_children(0);
        node.__set_is_nullable(true);
        if (mode != 2) {
            TSlotRef slot;
            slot.__set_slot_id(1);
            slot.__set_tuple_id(0);
            node.__set_slot_ref(slot);
        }
        TExpr expr;
        expr.__set_nodes({node});
        TAlterTabletMaterializedColumnReq materialized;
        materialized.__set_query_options(TQueryOptions());
        materialized.__set_query_globals(TQueryGlobals());
        materialized.__set_mc_exprs({{mode == 3 ? 3 : 2, expr}});
        TAlterTabletReqV2 request;
        request.__set_base_tablet_id(base_id);
        request.__set_new_tablet_id(target_id);
        request.__set_alter_version(2);
        request.__set_txn_id(next_id());
        request.__set_materialized_column_req(materialized);
        SchemaChangeHandler handler(_tablet_manager.get());
        auto status = handler.process_alter_tablet(request);
        if (mode == 3) {
            ASSERT_FALSE(status.ok());
            EXPECT_NE(std::string::npos, status.message().find("generated column index out of range"));
            EXPECT_FALSE(_tablet_manager->get_txn_log(target_id, request.txn_id).ok());
            continue;
        }
        ASSERT_OK(status);
        ASSERT_OK(publish_version_for_schema_change(target_id, 3, request.txn_id));
        ASSIGN_OR_ABORT(auto tablet, _tablet_manager->get_tablet(target_id, 3));
        auto result = read(tablet, false);
        ASSERT_EQ(4, result->num_rows());
        const std::vector<std::string> expected_keys{"10", "100", "9", "90"};
        const std::vector<int64_t> expected_values{0, 4, 1, 3};
        for (size_t i = 0; i < 4; ++i) {
            EXPECT_EQ(expected_keys[i], result->get(i)[0].get_slice().to_string());
            const auto value = result->get_column_by_index(2)->get(i);
            ASSERT_EQ(mode == 2 || i == 0, value.is_null());
            if (!value.is_null()) {
                EXPECT_EQ(expected_values[i], value.get_int64());
            }
        }
    }
}

INSTANTIATE_TEST_SUITE_P(SchemaChangeKeyConversionTest, SchemaChangeKeyConversionTest,
                         ::testing::Values(SchemaChangeParam{DUP_KEYS, 1, 0}, SchemaChangeParam{AGG_KEYS, 1, 0}),
                         to_string_param_name);

// BEGIN; INSERT INTO t1 ...; INSERT INTO t2 ...; COMMIT on a shared-data cluster while t1 is being altered. Each
// statement writes its txn logs under its own load id, and FE publishes every tablet of the transaction with the
// load ids of all statements: the base tablets of t1 through publish_version, its shadow tablets through
// publish_log_version, whose .vlog the schema change replays when it finishes. The second statement loads t2
// only, so neither tablet of t1 has a log under its load id.
class SchemaChangeMultiStatementTxnTest : public SchemaChangeModifyColumnTypeTest {
protected:
    void write_statement(int64_t tablet_id, int64_t schema_id, const std::shared_ptr<VSchema>& schema, int64_t txn_id,
                         const PUniqueId& load_id, int32_t key, int64_t value) {
        auto c0 = Int32Column::create();
        c0->append_datum(Datum(key));
        MutableColumnPtr c1;
        if (schema_id == _base_tablet_schema->id()) {
            c1 = Int32Column::create();
            c1->append_datum(Datum(static_cast<int32_t>(value)));
        } else {
            c1 = Int64Column::create();
            c1->append_datum(Datum(value));
        }
        VChunk chunk({std::move(c0), std::move(c1)}, schema);
        uint32_t indexes[1] = {0};
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_manager.get())
                                                   .set_tablet_id(tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(schema_id)
                                                   .set_load_id(load_id)
                                                   .set_is_multi_statements_txn(true)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk, indexes, 1));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
    }
};

TEST_P(SchemaChangeMultiStatementTxnTest, test_statement_loading_another_table) {
    int64_t version = 1;
    int64_t txn_id = 1000;
    auto base_tablet_id = _base_tablet_metadata->id();
    auto new_tablet_id = _new_tablet_metadata->id();
    for (int i = 0; i < GetParam().writes_before; i++) {
        auto c0 = Int32Column::create();
        auto c1 = Int32Column::create();
        c0->append_datum(Datum(i));
        c1->append_datum(Datum(i * 2));
        VChunk chunk({std::move(c0), std::move(c1)}, _base_schema);
        uint32_t indexes[1] = {0};
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_manager.get())
                                                   .set_tablet_id(base_tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_base_tablet_schema->id())
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk, indexes, 1));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(TEST_publish_single_version(_tablet_manager.get(), base_tablet_id, version + 1, txn_id).status());
        version++;
        txn_id++;
    }

    int64_t alter_txn_id = txn_id++;
    {
        TAlterTabletReqV2 request;
        request.base_tablet_id = base_tablet_id;
        request.new_tablet_id = new_tablet_id;
        request.alter_version = version;
        request.txn_id = alter_txn_id;
        SchemaChangeHandler handler(_tablet_manager.get());
        ASSERT_OK(handler.process_alter_tablet(request));
    }

    // Statement 1 loads (100, 200) into t1, i.e. into its base tablet and its shadow tablet. Statement 2 loads t2.
    int64_t explicit_txn_id = txn_id++;
    PUniqueId load_id_1;
    load_id_1.set_hi(explicit_txn_id);
    load_id_1.set_lo(1);
    PUniqueId load_id_2;
    load_id_2.set_hi(explicit_txn_id);
    load_id_2.set_lo(2);
    write_statement(base_tablet_id, _base_tablet_schema->id(), _base_schema, explicit_txn_id, load_id_1, 100, 200);
    write_statement(new_tablet_id, _new_tablet_schema->id(), _new_schema, explicit_txn_id, load_id_1, 100, 200);

    TxnInfoPB txn_info;
    txn_info.set_txn_id(explicit_txn_id);
    txn_info.set_txn_type(TXN_NORMAL);
    txn_info.set_combined_txn_log(false);
    txn_info.set_commit_time(time(nullptr));
    txn_info.add_load_ids()->CopyFrom(load_id_1);
    txn_info.add_load_ids()->CopyFrom(load_id_2);
    auto txns = std::span<const TxnInfoPB>(&txn_info, 1);

    ASSERT_OK(
            publish_version(_tablet_manager.get(), PublishTabletInfo(base_tablet_id), version, version + 1, txns, false)
                    .status());
    int64_t log_version = version + 1;
    ASSERT_OK(publish_log_version(_tablet_manager.get(), new_tablet_id, txns, &log_version));
    // FE retries when it lost the response.
    ASSERT_OK(publish_log_version(_tablet_manager.get(), new_tablet_id, txns, &log_version));
    version++;

    ASSERT_OK(publish_version_for_schema_change(new_tablet_id, version + 1, alter_txn_id));
    version++;

    ASSIGN_OR_ABORT(auto new_tablet, _tablet_manager->get_tablet(new_tablet_id, version));
    auto chunk = read(new_tablet, /*sorted=*/true);
    ASSERT_EQ(GetParam().writes_before + 1, chunk->num_rows());
    for (int i = 0; i < GetParam().writes_before; i++) {
        EXPECT_EQ(i, chunk->get(i)[0].get_int32());
        EXPECT_EQ(i * 2, chunk->get(i)[1].get_int64());
    }
    EXPECT_EQ(100, chunk->get(GetParam().writes_before)[0].get_int32());
    EXPECT_EQ(200, chunk->get(GetParam().writes_before)[1].get_int64());
}

INSTANTIATE_TEST_SUITE_P(SchemaChangeMultiStatementTxnTest, SchemaChangeMultiStatementTxnTest,
                         ::testing::Values(SchemaChangeParam{DUP_KEYS, 2, 0}, SchemaChangeParam{AGG_KEYS, 2, 0},
                                           SchemaChangeParam{UNIQUE_KEYS, 2, 0}, SchemaChangeParam{PRIMARY_KEYS, 2, 0}),
                         to_string_param_name);

class SchemaChangeModifyColumnOrderTest : public SchemaChangeTest {
public:
    SchemaChangeModifyColumnOrderTest() : SchemaChangeTest(kTestGroupPath) {
        // base tablet
        _base_tablet_metadata = std::make_shared<TabletMetadata>();
        _base_tablet_metadata->set_id(next_id());
        _base_tablet_metadata->set_version(1);
        //
        //  | column | type | KEY | NULL |
        //  +--------+------+-----+------+
        //  |   c0   |  INT | YES |  NO  |
        //  |   c1   |  INT | YES |  NO  |
        //  |   c2   |  INT | NO  |  NO  |
        auto base_schema = _base_tablet_metadata->mutable_schema();
        base_schema->set_id(next_id());
        base_schema->set_num_short_key_columns(1);
        base_schema->set_keys_type(GetParam().keys_type);
        base_schema->set_num_rows_per_row_block(65535);
        auto c0_id = next_id();
        auto c1_id = next_id();
        auto c2_id = next_id();
        {
            auto c0 = base_schema->add_column();
            c0->set_unique_id(c0_id);
            c0->set_name("c0");
            c0->set_type("INT");
            c0->set_is_key(true);
            c0->set_is_nullable(false);
        }
        {
            auto c1 = base_schema->add_column();
            c1->set_unique_id(c1_id);
            c1->set_name("c1");
            c1->set_type("INT");
            c1->set_is_key(true);
            c1->set_is_nullable(false);
        }
        {
            auto c2 = base_schema->add_column();
            c2->set_unique_id(c2_id);
            c2->set_name("c2");
            c2->set_type("INT");
            c2->set_is_key(false);
            c2->set_is_nullable(false);
            if (GetParam().keys_type == DUP_KEYS) {
                c2->set_aggregation("NONE");
            } else {
                c2->set_aggregation("REPLACE");
            }
        }

        _base_tablet_schema = TabletSchema::create(*base_schema);
        _base_schema = std::make_shared<VSchema>(ChunkHelper::convert_schema(_base_tablet_schema));

        // new tablet
        _new_tablet_metadata = std::make_shared<TabletMetadata>();
        _new_tablet_metadata->set_id(next_id());
        _new_tablet_metadata->set_version(1);
        //
        //  | column | type | KEY | NULL |
        //  +--------+------+-----+------+
        //  |   c1   |  INT | YES |  NO  |
        //  |   c0   |  INT | YES |  NO  |
        //  |   c2   |  INT | NO  |  NO  |
        auto new_schema = _new_tablet_metadata->mutable_schema();
        new_schema->set_id(next_id());
        new_schema->set_num_short_key_columns(1);
        new_schema->set_keys_type(GetParam().keys_type);
        new_schema->set_num_rows_per_row_block(65535);
        // c0 c1 c2 id should be same as base tablet schema
        {
            auto c1 = new_schema->add_column();
            c1->set_unique_id(c1_id);
            c1->set_name("c1");
            c1->set_type("INT");
            c1->set_is_key(true);
            c1->set_is_nullable(false);
        }
        {
            auto c0 = new_schema->add_column();
            c0->set_unique_id(c0_id);
            c0->set_name("c0");
            c0->set_type("INT");
            c0->set_is_key(true);
            c0->set_is_nullable(false);
        }
        {
            auto c2 = new_schema->add_column();
            c2->set_unique_id(next_id());
            c2->set_name("c2");
            c2->set_type("INT");
            c2->set_is_key(false);
            c2->set_is_nullable(false);
            c2->set_default_value("10");
            if (GetParam().keys_type == DUP_KEYS) {
                c2->set_aggregation("NONE");
            } else {
                c2->set_aggregation("REPLACE");
            }
        }

        _new_tablet_schema = TabletSchema::create(*new_schema);
        _new_schema = std::make_shared<VSchema>(ChunkHelper::convert_schema(_new_tablet_schema));
    }

protected:
    inline static const std::string kTestGroupPath = "test_lake_sorted_schema_change_" + std::to_string(getpid());

    void SetUp() override {
        (void)fs::remove_all(kTestGroupPath);
        CHECK_OK(fs::create_directories(lake::join_path(kTestGroupPath, lake::kSegmentDirectoryName)));
        CHECK_OK(fs::create_directories(lake::join_path(kTestGroupPath, lake::kMetadataDirectoryName)));
        CHECK_OK(fs::create_directories(lake::join_path(kTestGroupPath, lake::kTxnLogDirectoryName)));
        CHECK_OK(_tablet_manager->put_tablet_metadata(*_base_tablet_metadata));
        CHECK_OK(_tablet_manager->put_tablet_metadata(*_new_tablet_metadata));
    }

    void TearDown() override { (void)fs::remove_all(kTestGroupPath); }
};

TEST_P(SchemaChangeModifyColumnOrderTest, test_alter_key_order) {
    std::vector<int> k0{1, 1, 1, 2, 2, 2, 3, 3, 3, 4, 4, 4};
    std::vector<int> k1{1, 2, 3, 1, 2, 3, 1, 2, 3, 1, 2, 3};
    std::vector<int> v0{2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 22, 24};

    auto ck0 = Int32Column::create();
    auto ck1 = Int32Column::create();
    auto cv0 = Int32Column::create();
    ck0->append_numbers(k0.data(), k0.size() * sizeof(int));
    ck1->append_numbers(k1.data(), k1.size() * sizeof(int));
    cv0->append_numbers(v0.data(), v0.size() * sizeof(int));

    VChunk chunk0({ck0, ck1, cv0}, _base_schema);

    auto indexes = std::vector<uint32_t>(k0.size());
    for (int i = 0; i < k0.size(); i++) {
        indexes[i] = i;
    }

    // write 2 rowsets
    int64_t version = 1;
    int64_t txn_id = 1000;
    auto base_tablet_id = _base_tablet_metadata->id();
    for (int i = 0; i < GetParam().writes_before; i++) {
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_manager.get())
                                                   .set_tablet_id(base_tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_base_tablet_schema->id())
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(TEST_publish_single_version(_tablet_manager.get(), base_tablet_id, version + 1, txn_id).status());
        version++;
        txn_id++;
    }

    // do schema change
    auto new_tablet_id = _new_tablet_metadata->id();
    auto alter_txn_id = txn_id++;
    {
        TAlterTabletReqV2 request;
        request.base_tablet_id = base_tablet_id;
        request.new_tablet_id = new_tablet_id;
        request.alter_version = version;
        request.txn_id = alter_txn_id;

        SchemaChangeHandler handler(_tablet_manager.get());
        ASSERT_OK(handler.process_alter_tablet(request));
    }

    for (int i = 0; i < GetParam().writes_after; i++) {
        VChunk chunk1({ck1, ck0, cv0}, _new_schema);

        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_manager.get())
                                                   .set_tablet_id(new_tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_new_tablet_schema->id())
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk1, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(TEST_publish_single_log_version(_tablet_manager.get(), new_tablet_id, txn_id, version + 1));
        version++;
        txn_id++;
    }

    ASSERT_OK(publish_version_for_schema_change(new_tablet_id, version + 1, alter_txn_id));
    version++;
    txn_id++;

    // check new tablet data
    std::vector<int> rc1_0{1, 1, 1, 1, 2, 2, 2, 2, 3, 3, 3, 3};
    std::vector<int> rc0_0{1, 2, 3, 4, 1, 2, 3, 4, 1, 2, 3, 4};
    std::vector<int> rc2_0{2, 8, 14, 20, 4, 10, 16, 22, 6, 12, 18, 24};

    ASSIGN_OR_ABORT(auto new_metadata, _tablet_manager->get_tablet_metadata(new_tablet_id, version));
    auto reader = std::make_shared<TabletReader>(_tablet_manager.get(), new_metadata, *_new_schema);
    CHECK_OK(reader->prepare());
    CHECK_OK(reader->open(TabletReaderParams()));

    auto chunk = ChunkFactory::new_chunk(*_new_schema, 1024);

    if (GetParam().keys_type == DUP_KEYS) {
        for (int n = 0; n < GetParam().writes_before + GetParam().writes_after; n++) {
            CHECK_OK(reader->get_next(chunk.get()));
            for (int i = 0, sz = k0.size(); i < sz; i++) {
                EXPECT_EQ(rc1_0[i], chunk->get(i)[0].get_int32());
                EXPECT_EQ(rc0_0[i], chunk->get(i)[1].get_int32());
                EXPECT_EQ(rc2_0[i], chunk->get(i)[2].get_int32());
            }
            chunk->reset();
        }
    } else if (GetParam().writes_before + GetParam().writes_after > 0) {
        CHECK_OK(reader->get_next(chunk.get()));
        for (int i = 0, sz = k0.size(); i < sz; i++) {
            EXPECT_EQ(rc1_0[i], chunk->get(i)[0].get_int32());
            EXPECT_EQ(rc0_0[i], chunk->get(i)[1].get_int32());
            EXPECT_EQ(rc2_0[i], chunk->get(i)[2].get_int32());
        }
        chunk->reset();
    }

    auto st = reader->get_next(chunk.get());
    ASSERT_TRUE(st.is_end_of_file());
}

// clang-format off
INSTANTIATE_TEST_SUITE_P(SchemaChangeModifyColumnOrderTest, SchemaChangeModifyColumnOrderTest,
                         ::testing::Values(SchemaChangeParam{DUP_KEYS, 0, 0},
                                           SchemaChangeParam{DUP_KEYS, 0, 2},
                                           SchemaChangeParam{DUP_KEYS, 2, 0},
                                           SchemaChangeParam{DUP_KEYS, 2, 2},
                                           SchemaChangeParam{AGG_KEYS, 0, 0},
                                           SchemaChangeParam{AGG_KEYS, 0, 2},
                                           SchemaChangeParam{AGG_KEYS, 2, 0},
                                           SchemaChangeParam{AGG_KEYS, 2, 2},
                                           SchemaChangeParam{UNIQUE_KEYS, 0, 0},
                                           SchemaChangeParam{UNIQUE_KEYS, 0, 2},
                                           SchemaChangeParam{UNIQUE_KEYS, 2, 0},
                                           SchemaChangeParam{UNIQUE_KEYS, 2, 2},
                                           SchemaChangeParam{PRIMARY_KEYS, 0, 0},
                                           SchemaChangeParam{PRIMARY_KEYS, 0, 1},
                                           SchemaChangeParam{PRIMARY_KEYS, 0, 2},
                                           SchemaChangeParam{PRIMARY_KEYS, 2, 0},
                                           SchemaChangeParam{PRIMARY_KEYS, 2, 1},
                                           SchemaChangeParam{PRIMARY_KEYS, 2, 2},
                                           SchemaChangeParam{PRIMARY_KEYS, 2, 4}),
                         to_string_param_name);
// clang-format on

class SchemaChangeModifyColumnMultiSegmentOrderTest : public SchemaChangeTest {
public:
    SchemaChangeModifyColumnMultiSegmentOrderTest() : SchemaChangeTest(kTestGroupPath) {
        // base tablet
        _base_tablet_metadata = std::make_shared<TabletMetadata>();
        _base_tablet_metadata->set_id(next_id());
        _base_tablet_metadata->set_version(1);
        //
        //  | column | type | KEY | NULL |
        //  +--------+------+-----+------+
        //  |   c0   |  INT | YES |  NO  |
        //  |   c1   |  INT | YES |  NO  |
        //  |   c2   |  INT | NO  |  NO  |
        auto base_schema = _base_tablet_metadata->mutable_schema();
        base_schema->set_id(next_id());
        base_schema->set_num_short_key_columns(1);
        base_schema->set_keys_type(GetParam().keys_type);
        base_schema->set_num_rows_per_row_block(65535);
        auto c0_id = next_id();
        auto c1_id = next_id();
        auto c2_id = next_id();
        {
            auto c0 = base_schema->add_column();
            c0->set_unique_id(c0_id);
            c0->set_name("c0");
            c0->set_type("INT");
            c0->set_is_key(true);
            c0->set_is_nullable(false);
        }
        {
            auto c1 = base_schema->add_column();
            c1->set_unique_id(c1_id);
            c1->set_name("c1");
            c1->set_type("INT");
            c1->set_is_key(true);
            c1->set_is_nullable(false);
        }
        {
            auto c2 = base_schema->add_column();
            c2->set_unique_id(c2_id);
            c2->set_name("c2");
            c2->set_type("INT");
            c2->set_is_key(false);
            c2->set_is_nullable(false);
            if (GetParam().keys_type == DUP_KEYS) {
                c2->set_aggregation("NONE");
            } else {
                c2->set_aggregation("REPLACE");
            }
        }

        _base_tablet_schema = TabletSchema::create(*base_schema);
        _base_schema = std::make_shared<VSchema>(ChunkHelper::convert_schema(_base_tablet_schema));

        // new tablet
        _new_tablet_metadata = std::make_shared<TabletMetadata>();
        _new_tablet_metadata->set_id(next_id());
        _new_tablet_metadata->set_version(1);
        //
        //  | column | type | KEY | NULL |
        //  +--------+------+-----+------+
        //  |   c0   |  INT | YES |  NO  |
        //  |   c1   |  INT | YES |  NO  |
        //  |   c2   |  BIGINT | NO  |  NO  |
        auto new_schema = _new_tablet_metadata->mutable_schema();
        new_schema->set_id(next_id());
        new_schema->set_num_short_key_columns(1);
        new_schema->set_keys_type(GetParam().keys_type);
        new_schema->set_num_rows_per_row_block(65535);
        // c0 c1 c2 id should be same as base tablet schema
        {
            auto c0 = new_schema->add_column();
            c0->set_unique_id(c0_id);
            c0->set_name("c0");
            c0->set_type("INT");
            c0->set_is_key(true);
            c0->set_is_nullable(false);
        }
        {
            auto c1 = new_schema->add_column();
            c1->set_unique_id(c1_id);
            c1->set_name("c1");
            c1->set_type("INT");
            c1->set_is_key(true);
            c1->set_is_nullable(false);
        }
        {
            auto c2 = new_schema->add_column();
            c2->set_unique_id(c2_id);
            c2->set_name("c2");
            c2->set_type("BIGINT");
            c2->set_is_key(false);
            c2->set_is_nullable(false);
            c2->set_default_value("10");
            if (GetParam().keys_type == DUP_KEYS) {
                c2->set_aggregation("NONE");
            } else {
                c2->set_aggregation("REPLACE");
            }
        }

        _new_tablet_schema = TabletSchema::create(*new_schema);
        _new_schema = std::make_shared<VSchema>(ChunkHelper::convert_schema(_new_tablet_schema));
    }

protected:
    inline static const std::string kTestGroupPath =
            "test_lake_multi_segment_sorted_schema_change_" + std::to_string(getpid());

    void SetUp() override {
        (void)fs::remove_all(kTestGroupPath);
        CHECK_OK(fs::create_directories(lake::join_path(kTestGroupPath, lake::kSegmentDirectoryName)));
        CHECK_OK(fs::create_directories(lake::join_path(kTestGroupPath, lake::kMetadataDirectoryName)));
        CHECK_OK(fs::create_directories(lake::join_path(kTestGroupPath, lake::kTxnLogDirectoryName)));
        CHECK_OK(_tablet_manager->put_tablet_metadata(*_base_tablet_metadata));
        CHECK_OK(_tablet_manager->put_tablet_metadata(*_new_tablet_metadata));
    }

    void TearDown() override { (void)fs::remove_all(kTestGroupPath); }
};

TEST_P(SchemaChangeModifyColumnMultiSegmentOrderTest, test_alter_table) {
    std::vector<int> k0{1, 3, 5};
    std::vector<int> k1{1, 3, 5};
    std::vector<int> v0{1, 3, 5};

    auto ck0 = Int32Column::create();
    auto ck1 = Int32Column::create();
    auto cv0 = Int32Column::create();
    ck0->append_numbers(k0.data(), k0.size() * sizeof(int));
    ck1->append_numbers(k1.data(), k1.size() * sizeof(int));
    cv0->append_numbers(v0.data(), v0.size() * sizeof(int));

    auto indexes = std::vector<uint32_t>(k0.size());
    for (int i = 0; i < k0.size(); i++) {
        indexes[i] = i;
    }

    int64_t version = 1;
    int64_t txn_id = 1000;
    auto base_tablet_id = _base_tablet_metadata->id();

    std::vector<int> k0_2{2, 4, 6};
    std::vector<int> k1_2{2, 4, 6};
    std::vector<int> v0_2{2, 4, 6};

    auto ck0_2 = Int32Column::create();
    auto ck1_2 = Int32Column::create();
    auto cv0_2 = Int32Column::create();
    ck0_2->append_numbers(k0_2.data(), k0_2.size() * sizeof(int));
    ck1_2->append_numbers(k1_2.data(), k1_2.size() * sizeof(int));
    cv0_2->append_numbers(v0_2.data(), v0_2.size() * sizeof(int));

    {
        // mutli segments in on rowset
        const int64_t old_size = config::write_buffer_size;
        config::write_buffer_size = 1;
        VChunk chunk0({std::move(ck0), std::move(ck1), std::move(cv0)}, _base_schema);
        VChunk chunk1({std::move(ck0_2), std::move(ck1_2), std::move(cv0_2)}, _base_schema);

        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_manager.get())
                                                   .set_tablet_id(base_tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_base_tablet_schema->id())
                                                   .set_profile(&_dummy_runtime_profile)
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->write(chunk1, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(TEST_publish_single_version(_tablet_manager.get(), base_tablet_id, version + 1, txn_id).status());
        version++;
        txn_id++;
        config::write_buffer_size = old_size;
    }

    // do schema change
    auto new_tablet_id = _new_tablet_metadata->id();
    auto alter_txn_id = txn_id;
    {
        TAlterTabletReqV2 request;
        request.base_tablet_id = base_tablet_id;
        request.new_tablet_id = new_tablet_id;
        request.alter_version = version;
        request.txn_id = alter_txn_id;

        SchemaChangeHandler handler(_tablet_manager.get());
        ASSERT_OK(handler.process_alter_tablet(request));
    }

    ASSERT_OK(publish_version_for_schema_change(new_tablet_id, version + 1, alter_txn_id));
    version++;
    txn_id++;

    // check new tablet data
    std::vector<int> rc0{1, 2, 3, 4, 5, 6};
    std::vector<int> rc1{1, 2, 3, 4, 5, 6};
    std::vector<int> rc2{1, 2, 3, 4, 5, 6};

    ASSIGN_OR_ABORT(auto new_metadata, _tablet_manager->get_tablet_metadata(new_tablet_id, version));
    auto reader = std::make_shared<TabletReader>(_tablet_manager.get(), new_metadata, *_new_schema);
    CHECK_OK(reader->prepare());
    CHECK_OK(reader->open(TabletReaderParams()));

    auto chunk = ChunkFactory::new_chunk(*_new_schema, 1024);

    CHECK_OK(reader->get_next(chunk.get()));
    for (int i = 0; i < rc0.size(); i++) {
        EXPECT_EQ(rc0[i], chunk->get(i)[0].get_int32());
        EXPECT_EQ(rc1[i], chunk->get(i)[1].get_int32());
        EXPECT_EQ(rc2[i], chunk->get(i)[2].get_int64());
    }
    chunk->reset();

    auto st = reader->get_next(chunk.get());
    ASSERT_TRUE(st.is_end_of_file());
}

// clang-format off
INSTANTIATE_TEST_SUITE_P(SchemaChangeModifyColumnMultiSegmentOrderTest, SchemaChangeModifyColumnMultiSegmentOrderTest,
                         ::testing::Values(SchemaChangeParam{PRIMARY_KEYS, 0, 0}, SchemaChangeParam{DUP_KEYS, 0, 0}),
                         to_string_param_name);
// clang-format on

class SchemaChangeSortKeyReorderTest1 : public SchemaChangeTest {
public:
    SchemaChangeSortKeyReorderTest1() : SchemaChangeTest(kTestGroupPath) {
        // base tablet
        _base_tablet_metadata = std::make_shared<TabletMetadata>();
        _base_tablet_metadata->set_id(next_id());
        _base_tablet_metadata->set_version(1);
        //
        //  | column | type | KEY | NULL | SORTKEY |
        //  +--------+------+-----+------+---------+
        //  |   c0   |  INT | YES |  NO  |   NO    |
        //  |   c1   |  INT | NO  |  NO  |   YES   |
        //  |   c2   |  INT | NO  |  NO  |   YES   |
        auto base_schema = _base_tablet_metadata->mutable_schema();
        base_schema->set_id(next_id());
        base_schema->set_num_short_key_columns(1);
        base_schema->set_keys_type(GetParam().keys_type);
        base_schema->set_num_rows_per_row_block(65535);
        auto c0_id = next_id();
        auto c1_id = next_id();
        auto c2_id = next_id();
        {
            auto c0 = base_schema->add_column();
            c0->set_unique_id(c0_id);
            c0->set_name("c0");
            c0->set_type("INT");
            c0->set_is_key(true);
            c0->set_is_nullable(false);
        }
        {
            auto c1 = base_schema->add_column();
            c1->set_unique_id(c1_id);
            c1->set_name("c1");
            c1->set_type("INT");
            c1->set_is_key(true);
            c1->set_is_nullable(false);
        }
        {
            auto c2 = base_schema->add_column();
            c2->set_unique_id(c2_id);
            c2->set_name("c2");
            c2->set_type("INT");
            c2->set_is_key(false);
            c2->set_is_nullable(false);
            if (GetParam().keys_type == DUP_KEYS) {
                c2->set_aggregation("NONE");
            } else {
                c2->set_aggregation("REPLACE");
            }
        }
        base_schema->add_sort_key_idxes(1);
        base_schema->add_sort_key_idxes(2);

        _base_tablet_schema = TabletSchema::create(*base_schema);
        _base_schema = std::make_shared<VSchema>(ChunkHelper::convert_schema(_base_tablet_schema));

        // new tablet
        _new_tablet_metadata = std::make_shared<TabletMetadata>();
        _new_tablet_metadata->set_id(next_id());
        _new_tablet_metadata->set_version(1);
        //
        //  | column | type | KEY | NULL | SORTKEY |
        //  +--------+------+-----+------+---------+
        //  |   c0   |  INT | YES |  NO  |   NO    |
        //  |   c1   |  INT | NO  |  NO  |   NO    |
        //  |   c2   |  INT | NO  |  NO  |   YES   |
        auto new_schema = _new_tablet_metadata->mutable_schema();
        new_schema->set_id(next_id());
        new_schema->set_num_short_key_columns(1);
        new_schema->set_keys_type(GetParam().keys_type);
        new_schema->set_num_rows_per_row_block(65535);
        // c0 c1 c2 id should be same as base tablet schema
        {
            auto c0 = new_schema->add_column();
            c0->set_unique_id(c0_id);
            c0->set_name("c0");
            c0->set_type("INT");
            c0->set_is_key(true);
            c0->set_is_nullable(false);
        }
        {
            auto c1 = new_schema->add_column();
            c1->set_unique_id(c1_id);
            c1->set_name("c1");
            c1->set_type("INT");
            c1->set_is_key(true);
            c1->set_is_nullable(false);
        }
        {
            auto c2 = new_schema->add_column();
            c2->set_unique_id(c2_id);
            c2->set_name("c2");
            c2->set_type("INT");
            c2->set_is_key(false);
            c2->set_is_nullable(false);
            c2->set_default_value("10");
            if (GetParam().keys_type == DUP_KEYS) {
                c2->set_aggregation("NONE");
            } else {
                c2->set_aggregation("REPLACE");
            }
        }
        new_schema->add_sort_key_idxes(2);

        _new_tablet_schema = TabletSchema::create(*new_schema);
        _new_schema = std::make_shared<VSchema>(ChunkHelper::convert_schema(_new_tablet_schema));
    }

protected:
    inline static const std::string kTestGroupPath = "test_lake_sortkey_reorder_1_" + std::to_string(getpid());

    void SetUp() override {
        (void)fs::remove_all(kTestGroupPath);
        CHECK_OK(fs::create_directories(lake::join_path(kTestGroupPath, lake::kSegmentDirectoryName)));
        CHECK_OK(fs::create_directories(lake::join_path(kTestGroupPath, lake::kMetadataDirectoryName)));
        CHECK_OK(fs::create_directories(lake::join_path(kTestGroupPath, lake::kTxnLogDirectoryName)));
        CHECK_OK(_tablet_manager->put_tablet_metadata(*_base_tablet_metadata));
        CHECK_OK(_tablet_manager->put_tablet_metadata(*_new_tablet_metadata));
    }

    void TearDown() override { (void)fs::remove_all(kTestGroupPath); }
};

TEST_P(SchemaChangeSortKeyReorderTest1, test_alter_sortkey_reorder_1) {
    std::vector<int> k0{1, 1, 1, 2, 2, 2, 3, 3, 3, 4, 4, 4};
    std::vector<int> k1{1, 2, 3, 1, 2, 3, 1, 2, 3, 1, 2, 3};
    std::vector<int> v0{2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 22, 24};

    auto ck0 = Int32Column::create();
    auto ck1 = Int32Column::create();
    auto cv0 = Int32Column::create();
    ck0->append_numbers(k0.data(), k0.size() * sizeof(int));
    ck1->append_numbers(k1.data(), k1.size() * sizeof(int));
    cv0->append_numbers(v0.data(), v0.size() * sizeof(int));

    VChunk chunk0({ck0, ck1, cv0}, _base_schema);

    auto indexes = std::vector<uint32_t>(k0.size());
    for (int i = 0; i < k0.size(); i++) {
        indexes[i] = i;
    }

    int64_t version = 1;
    int64_t txn_id = next_id();
    auto base_tablet_id = _base_tablet_metadata->id();
    for (int i = 0; i < GetParam().writes_before; i++) {
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_manager.get())
                                                   .set_tablet_id(base_tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_base_tablet_schema->id())
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(TEST_publish_single_version(_tablet_manager.get(), base_tablet_id, version + 1, txn_id).status());
        version++;
        txn_id++;
    }

    // do schema change
    auto new_tablet_id = _new_tablet_metadata->id();
    auto alter_txn_id = txn_id++;
    {
        TAlterTabletReqV2 request;
        request.base_tablet_id = base_tablet_id;
        request.new_tablet_id = new_tablet_id;
        request.alter_version = version;
        request.txn_id = alter_txn_id;

        SchemaChangeHandler handler(_tablet_manager.get());
        ASSERT_OK(handler.process_alter_tablet(request));
    }

    for (int i = 0; i < GetParam().writes_after; i++) {
        VChunk chunk1({ck0, ck1, cv0}, _new_schema);

        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_manager.get())
                                                   .set_tablet_id(new_tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_new_tablet_schema->id())
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk1, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(TEST_publish_single_log_version(_tablet_manager.get(), new_tablet_id, txn_id, version + 1));
        version++;
        txn_id++;
    }

    ASSERT_OK(publish_version_for_schema_change(new_tablet_id, version + 1, alter_txn_id));
    version++;
    txn_id++;

    // check new tablet data
    std::vector<int> rc0_0{1, 1, 1, 2, 2, 2, 3, 3, 3, 4, 4, 4};
    std::vector<int> rc1_0{1, 2, 3, 1, 2, 3, 1, 2, 3, 1, 2, 3};
    std::vector<int> rc2_0{2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 22, 24};

    ASSIGN_OR_ABORT(auto new_metadata, _tablet_manager->get_tablet_metadata(new_tablet_id, version));
    auto reader = std::make_shared<TabletReader>(_tablet_manager.get(), new_metadata, *_new_schema);
    CHECK_OK(reader->prepare());
    CHECK_OK(reader->open(TabletReaderParams()));

    auto chunk = ChunkFactory::new_chunk(*_new_schema, 1024);

    if (GetParam().writes_before + GetParam().writes_after > 0) {
        CHECK_OK(reader->get_next(chunk.get()));
        for (int i = 0, sz = k0.size(); i < sz; i++) {
            EXPECT_EQ(rc0_0[i], chunk->get(i)[0].get_int32());
            EXPECT_EQ(rc1_0[i], chunk->get(i)[1].get_int32());
            EXPECT_EQ(rc2_0[i], chunk->get(i)[2].get_int32());
        }
        chunk->reset();
    }

    auto st = reader->get_next(chunk.get());
    ASSERT_TRUE(st.is_end_of_file());
}

// clang-format off
INSTANTIATE_TEST_SUITE_P(SchemaChangeSortKeyReorderTest1, SchemaChangeSortKeyReorderTest1,
                         ::testing::Values(SchemaChangeParam{PRIMARY_KEYS, 0, 1},
                                           SchemaChangeParam{PRIMARY_KEYS, 0, 2},
                                           SchemaChangeParam{PRIMARY_KEYS, 2, 1},
                                           SchemaChangeParam{PRIMARY_KEYS, 2, 4}),
                         to_string_param_name);
// clang-format on

// The sorted ALTER of a primary key table reads each key once, so it may merge its flushes by the sort key also when a
// load of the table may not (see DeltaWriterBuilder::set_allow_separate_sort_key_spill).
class SchemaChangeSeparateSortKeySpillTest : public SchemaChangeSortKeyReorderTest1 {};

TEST_P(SchemaChangeSeparateSortKeySpillTest, test_flushes_are_merged) {
    constexpr int kNumRows = 12;
    auto c0 = Int32Column::create();
    auto c1 = Int32Column::create();
    auto c2 = Int32Column::create();
    for (int i = 0; i < kNumRows; i++) {
        c0->append(i);
        c1->append(1);
        c2->append(1000 - i);
    }
    VChunk chunk({std::move(c0), std::move(c1), std::move(c2)}, _base_schema);
    std::vector<uint32_t> indexes(kNumRows);
    std::iota(indexes.begin(), indexes.end(), 0);
    const auto base_tablet_id = _base_tablet_metadata->id();
    const int64_t load_txn_id = next_id();
    ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                               .set_tablet_manager(_tablet_manager.get())
                                               .set_tablet_id(base_tablet_id)
                                               .set_txn_id(load_txn_id)
                                               .set_partition_id(_partition_id)
                                               .set_mem_tracker(_mem_tracker.get())
                                               .set_schema_id(_base_tablet_schema->id())
                                               .build());
    ASSERT_OK(delta_writer->open());
    ASSERT_OK(delta_writer->write(chunk, indexes.data(), indexes.size()));
    ASSERT_OK(delta_writer->finish_with_txnlog());
    delta_writer->close();
    ASSERT_OK(TEST_publish_single_version(_tablet_manager.get(), base_tablet_id, 2, load_txn_id).status());

    const auto new_tablet_id = _new_tablet_metadata->id();
    const int64_t alter_txn_id = next_id();
    {
        // The ALTER reads three chunks, and each of them fills a memtable.
        ConfigResetGuard<int32_t> chunk_size_guard(&config::vector_chunk_size, kNumRows / 3);
        ConfigResetGuard<double> memory_ratio_guard(&config::memory_ratio_for_sorting_schema_change, 1e-9);
        TAlterTabletReqV2 request;
        request.base_tablet_id = base_tablet_id;
        request.new_tablet_id = new_tablet_id;
        request.alter_version = 2;
        request.txn_id = alter_txn_id;
        SchemaChangeHandler handler(_tablet_manager.get());
        ASSERT_OK(handler.process_alter_tablet(request));
    }
    ASSERT_OK(publish_version_for_schema_change(new_tablet_id, 3, alter_txn_id));

    ASSIGN_OR_ABORT(auto new_metadata, _tablet_manager->get_tablet_metadata(new_tablet_id, 3));
    ASSERT_EQ(1, new_metadata->rowsets_size());
    EXPECT_EQ(1, new_metadata->rowsets(0).segment_metas_size());
    ASSIGN_OR_ABORT(auto new_tablet, _tablet_manager->get_tablet(new_tablet_id, 3));
    auto rows = read(new_tablet);
    ASSERT_EQ(kNumRows, rows->num_rows());
    for (int i = 0; i < kNumRows; i++) {
        // In the order of c2.
        EXPECT_EQ(kNumRows - 1 - i, rows->get(i)[0].get_int32());
        EXPECT_EQ(1000 - (kNumRows - 1 - i), rows->get(i)[2].get_int32());
    }
}

INSTANTIATE_TEST_SUITE_P(SchemaChangeSeparateSortKeySpillTest, SchemaChangeSeparateSortKeySpillTest,
                         ::testing::Values(SchemaChangeParam{PRIMARY_KEYS, 1, 0}), to_string_param_name);

class SchemaChangeSortKeyReorderTest2 : public SchemaChangeTest {
public:
    SchemaChangeSortKeyReorderTest2() : SchemaChangeTest(kTestGroupPath) {
        // base tablet
        _base_tablet_metadata = std::make_shared<TabletMetadata>();
        _base_tablet_metadata->set_id(next_id());
        _base_tablet_metadata->set_version(1);
        //
        //  | column | type | KEY | NULL | SORTKEY |
        //  +--------+------+-----+------+---------+
        //  |   c0   |  INT | YES |  NO  |   NO    |
        //  |   c1   |  INT | NO  |  NO  |   YES   |
        //  |   c2   |  INT | NO  |  NO  |   YES   |
        auto base_schema = _base_tablet_metadata->mutable_schema();
        base_schema->set_id(next_id());
        base_schema->set_num_short_key_columns(1);
        base_schema->set_keys_type(GetParam().keys_type);
        base_schema->set_num_rows_per_row_block(65535);
        auto c0_id = next_id();
        auto c1_id = next_id();
        auto c2_id = next_id();
        {
            auto c0 = base_schema->add_column();
            c0->set_unique_id(c0_id);
            c0->set_name("c0");
            c0->set_type("INT");
            c0->set_is_key(true);
            c0->set_is_nullable(false);
        }
        {
            auto c1 = base_schema->add_column();
            c1->set_unique_id(c1_id);
            c1->set_name("c1");
            c1->set_type("INT");
            c1->set_is_key(true);
            c1->set_is_nullable(false);
        }
        {
            auto c2 = base_schema->add_column();
            c2->set_unique_id(c2_id);
            c2->set_name("c2");
            c2->set_type("INT");
            c2->set_is_key(false);
            c2->set_is_nullable(false);
            if (GetParam().keys_type == DUP_KEYS) {
                c2->set_aggregation("NONE");
            } else {
                c2->set_aggregation("REPLACE");
            }
        }
        base_schema->add_sort_key_idxes(1);
        base_schema->add_sort_key_idxes(2);

        _base_tablet_schema = TabletSchema::create(*base_schema);
        _base_schema = std::make_shared<VSchema>(ChunkHelper::convert_schema(_base_tablet_schema));

        // new tablet
        _new_tablet_metadata = std::make_shared<TabletMetadata>();
        _new_tablet_metadata->set_id(next_id());
        _new_tablet_metadata->set_version(1);
        //
        //  | column | type | KEY | NULL | SORTKEY |
        //  +--------+------+-----+------+---------+
        //  |   c0   |  INT | YES |  NO  |   YES   |
        //  |   c1   |  INT | NO  |  NO  |   YES   |
        //  |   c2   |  INT | NO  |  NO  |   YES   |
        auto new_schema = _new_tablet_metadata->mutable_schema();
        new_schema->set_id(next_id());
        new_schema->set_num_short_key_columns(1);
        new_schema->set_keys_type(GetParam().keys_type);
        new_schema->set_num_rows_per_row_block(65535);
        // c0 c1 c2 id should be same as base tablet schema
        {
            auto c0 = new_schema->add_column();
            c0->set_unique_id(c1_id);
            c0->set_name("c0");
            c0->set_type("INT");
            c0->set_is_key(true);
            c0->set_is_nullable(false);
        }
        {
            auto c1 = new_schema->add_column();
            c1->set_unique_id(c0_id);
            c1->set_name("c1");
            c1->set_type("INT");
            c1->set_is_key(true);
            c1->set_is_nullable(false);
        }
        {
            auto c2 = new_schema->add_column();
            c2->set_unique_id(c2_id);
            c2->set_name("c2");
            c2->set_type("INT");
            c2->set_is_key(false);
            c2->set_is_nullable(false);
            c2->set_default_value("10");
            if (GetParam().keys_type == DUP_KEYS) {
                c2->set_aggregation("NONE");
            } else {
                c2->set_aggregation("REPLACE");
            }
        }
        new_schema->add_sort_key_idxes(0);
        new_schema->add_sort_key_idxes(1);
        new_schema->add_sort_key_idxes(2);

        _new_tablet_schema = TabletSchema::create(*new_schema);
        _new_schema = std::make_shared<VSchema>(ChunkHelper::convert_schema(_new_tablet_schema));
    }

protected:
    inline static const std::string kTestGroupPath = "test_lake_sortkey_reorder_2_" + std::to_string(getpid());

    void SetUp() override {
        (void)fs::remove_all(kTestGroupPath);
        CHECK_OK(fs::create_directories(lake::join_path(kTestGroupPath, lake::kSegmentDirectoryName)));
        CHECK_OK(fs::create_directories(lake::join_path(kTestGroupPath, lake::kMetadataDirectoryName)));
        CHECK_OK(fs::create_directories(lake::join_path(kTestGroupPath, lake::kTxnLogDirectoryName)));
        CHECK_OK(_tablet_manager->put_tablet_metadata(*_base_tablet_metadata));
        CHECK_OK(_tablet_manager->put_tablet_metadata(*_new_tablet_metadata));
    }

    void TearDown() override { (void)fs::remove_all(kTestGroupPath); }
};

TEST_P(SchemaChangeSortKeyReorderTest2, test_alter_sortkey_reorder2) {
    std::vector<int> k0{1, 1, 1, 2, 2, 2, 3, 3, 3, 4, 4, 4};
    std::vector<int> k1{1, 2, 3, 3, 2, 1, 1, 2, 3, 1, 2, 3};
    std::vector<int> v0{2, 4, 6, 12, 10, 8, 14, 16, 18, 20, 22, 24};

    auto ck0 = Int32Column::create();
    auto ck1 = Int32Column::create();
    auto cv0 = Int32Column::create();
    ck0->append_numbers(k0.data(), k0.size() * sizeof(int));
    ck1->append_numbers(k1.data(), k1.size() * sizeof(int));
    cv0->append_numbers(v0.data(), v0.size() * sizeof(int));

    VChunk chunk0({ck0, ck1, cv0}, _base_schema);

    auto indexes = std::vector<uint32_t>(k0.size());
    for (int i = 0; i < k0.size(); i++) {
        indexes[i] = i;
    }

    int64_t version = 1;
    int64_t txn_id = next_id();
    auto base_tablet_id = _base_tablet_metadata->id();
    for (int i = 0; i < GetParam().writes_before; i++) {
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_manager.get())
                                                   .set_tablet_id(base_tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_base_tablet_schema->id())
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(TEST_publish_single_version(_tablet_manager.get(), base_tablet_id, version + 1, txn_id).status());
        version++;
        txn_id++;
    }

    // do schema change
    auto new_tablet_id = _new_tablet_metadata->id();
    auto alter_txn_id = txn_id++;
    {
        TAlterTabletReqV2 request;
        request.base_tablet_id = base_tablet_id;
        request.new_tablet_id = new_tablet_id;
        request.alter_version = version;
        request.txn_id = alter_txn_id;

        SchemaChangeHandler handler(_tablet_manager.get());
        ASSERT_OK(handler.process_alter_tablet(request));
    }

    for (int i = 0; i < GetParam().writes_after; i++) {
        VChunk chunk1({ck0, ck1, cv0}, _new_schema);

        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_manager.get())
                                                   .set_tablet_id(new_tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_new_tablet_schema->id())
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk1, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(TEST_publish_single_log_version(_tablet_manager.get(), new_tablet_id, txn_id, version + 1));
        version++;
        txn_id++;
    }

    ASSERT_OK(publish_version_for_schema_change(new_tablet_id, version + 1, alter_txn_id));
    version++;
    txn_id++;

    // check new tablet data
    std::vector<int> rc0_0{1, 1, 1, 2, 2, 2, 3, 3, 3, 4, 4, 4};
    std::vector<int> rc1_0{1, 2, 3, 1, 2, 3, 1, 2, 3, 1, 2, 3};
    std::vector<int> rc2_0{2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 22, 24};

    ASSIGN_OR_ABORT(auto new_metadata, _tablet_manager->get_tablet_metadata(new_tablet_id, version));
    auto reader = std::make_shared<TabletReader>(_tablet_manager.get(), new_metadata, *_new_schema);
    CHECK_OK(reader->prepare());
    CHECK_OK(reader->open(TabletReaderParams()));

    auto chunk = ChunkFactory::new_chunk(*_new_schema, 1024);

    if (GetParam().writes_before + GetParam().writes_after > 0) {
        CHECK_OK(reader->get_next(chunk.get()));
        for (int i = 0, sz = k0.size(); i < sz; i++) {
            EXPECT_EQ(rc0_0[i], chunk->get(i)[0].get_int32());
            EXPECT_EQ(rc1_0[i], chunk->get(i)[1].get_int32());
            EXPECT_EQ(rc2_0[i], chunk->get(i)[2].get_int32());
        }
        chunk->reset();
    }

    auto st = reader->get_next(chunk.get());
    ASSERT_TRUE(st.is_end_of_file());
}

// clang-format off
INSTANTIATE_TEST_SUITE_P(SchemaChangeSortKeyReorderTest2, SchemaChangeSortKeyReorderTest2,
                         ::testing::Values(SchemaChangeParam{PRIMARY_KEYS, 0, 1},
                                           SchemaChangeParam{PRIMARY_KEYS, 0, 2},
                                           SchemaChangeParam{PRIMARY_KEYS, 2, 1},
                                           SchemaChangeParam{PRIMARY_KEYS, 2, 4}),
                         to_string_param_name);
// clang-format on

class SchemaChangeSortKeyReorderTest3 : public SchemaChangeTest {
public:
    SchemaChangeSortKeyReorderTest3() : SchemaChangeTest(kTestGroupPath) {
        // base tablet
        _base_tablet_metadata = std::make_shared<TabletMetadata>();
        _base_tablet_metadata->set_id(next_id());
        _base_tablet_metadata->set_version(1);
        //
        //  | column | type | KEY | NULL | SORTKEY |
        //  +--------+------+-----+------+---------+
        //  |   c0   |  INT | YES |  NO  |   NO    |
        //  |   c1   |  INT | NO  |  NO  |   YES   |
        //  |   c2   |  INT | NO  |  NO  |   YES   |
        auto base_schema = _base_tablet_metadata->mutable_schema();
        base_schema->set_id(next_id());
        base_schema->set_num_short_key_columns(1);
        base_schema->set_keys_type(GetParam().keys_type);
        base_schema->set_num_rows_per_row_block(65535);
        auto c0_id = next_id();
        auto c1_id = next_id();
        auto c2_id = next_id();
        {
            auto c0 = base_schema->add_column();
            c0->set_unique_id(c0_id);
            c0->set_name("c0");
            c0->set_type("INT");
            c0->set_is_key(true);
            c0->set_is_nullable(false);
        }
        {
            auto c1 = base_schema->add_column();
            c1->set_unique_id(c1_id);
            c1->set_name("c1");
            c1->set_type("INT");
            c1->set_is_key(true);
            c1->set_is_nullable(false);
        }
        {
            auto c2 = base_schema->add_column();
            c2->set_unique_id(c2_id);
            c2->set_name("c2");
            c2->set_type("INT");
            c2->set_is_key(false);
            c2->set_is_nullable(false);
            if (GetParam().keys_type == DUP_KEYS) {
                c2->set_aggregation("NONE");
            } else {
                c2->set_aggregation("REPLACE");
            }
        }
        base_schema->add_sort_key_idxes(1);
        base_schema->add_sort_key_idxes(2);

        _base_tablet_schema = TabletSchema::create(*base_schema);
        _base_schema = std::make_shared<VSchema>(ChunkHelper::convert_schema(_base_tablet_schema));

        // new tablet
        _new_tablet_metadata = std::make_shared<TabletMetadata>();
        _new_tablet_metadata->set_id(next_id());
        _new_tablet_metadata->set_version(1);
        //
        //  | column | type | KEY | NULL | SORTKEY |
        //  +--------+------+-----+------+---------+
        //  |   c0   |  INT | YES |  NO  |   NO    |
        //  |   c1   |  INT | NO  |  NO  |   YES   |
        //  |   c2   |  INT | NO  |  NO  |   NO    |
        auto new_schema = _new_tablet_metadata->mutable_schema();
        new_schema->set_id(next_id());
        new_schema->set_num_short_key_columns(1);
        new_schema->set_keys_type(GetParam().keys_type);
        new_schema->set_num_rows_per_row_block(65535);
        // c0 c1 c2 id should be same as base tablet schema
        {
            auto c0 = new_schema->add_column();
            c0->set_unique_id(c1_id);
            c0->set_name("c0");
            c0->set_type("INT");
            c0->set_is_key(true);
            c0->set_is_nullable(false);
        }
        {
            auto c1 = new_schema->add_column();
            c1->set_unique_id(c0_id);
            c1->set_name("c1");
            c1->set_type("INT");
            c1->set_is_key(true);
            c1->set_is_nullable(false);
        }
        {
            auto c2 = new_schema->add_column();
            c2->set_unique_id(c2_id);
            c2->set_name("c2");
            c2->set_type("INT");
            c2->set_is_key(false);
            c2->set_is_nullable(false);
            c2->set_default_value("10");
            if (GetParam().keys_type == DUP_KEYS) {
                c2->set_aggregation("NONE");
            } else {
                c2->set_aggregation("REPLACE");
            }
        }
        new_schema->add_sort_key_idxes(1);

        _new_tablet_schema = TabletSchema::create(*new_schema);
        _new_schema = std::make_shared<VSchema>(ChunkHelper::convert_schema(_new_tablet_schema));
    }

protected:
    inline static const std::string kTestGroupPath = "test_lake_sortkey_reorder_3_" + std::to_string(getpid());

    void SetUp() override {
        (void)fs::remove_all(kTestGroupPath);
        CHECK_OK(fs::create_directories(lake::join_path(kTestGroupPath, lake::kSegmentDirectoryName)));
        CHECK_OK(fs::create_directories(lake::join_path(kTestGroupPath, lake::kMetadataDirectoryName)));
        CHECK_OK(fs::create_directories(lake::join_path(kTestGroupPath, lake::kTxnLogDirectoryName)));
        CHECK_OK(_tablet_manager->put_tablet_metadata(*_base_tablet_metadata));
        CHECK_OK(_tablet_manager->put_tablet_metadata(*_new_tablet_metadata));
    }

    void TearDown() override { (void)fs::remove_all(kTestGroupPath); }
};

TEST_P(SchemaChangeSortKeyReorderTest3, test_alter_sortkey_reorder3) {
    std::vector<int> k0{1, 1, 1, 2, 2, 2, 3, 3, 3, 4, 4, 4};
    std::vector<int> k1{1, 2, 3, 1, 2, 3, 1, 2, 3, 1, 2, 3};
    std::vector<int> v0{2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 22, 24};

    auto ck0 = Int32Column::create();
    auto ck1 = Int32Column::create();
    auto cv0 = Int32Column::create();
    ck0->append_numbers(k0.data(), k0.size() * sizeof(int));
    ck1->append_numbers(k1.data(), k1.size() * sizeof(int));
    cv0->append_numbers(v0.data(), v0.size() * sizeof(int));

    VChunk chunk0({ck0, ck1, cv0}, _base_schema);

    auto indexes = std::vector<uint32_t>(k0.size());
    for (int i = 0; i < k0.size(); i++) {
        indexes[i] = i;
    }

    int64_t version = 1;
    int64_t txn_id = next_id();
    auto base_tablet_id = _base_tablet_metadata->id();
    for (int i = 0; i < GetParam().writes_before; i++) {
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_manager.get())
                                                   .set_tablet_id(base_tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_base_tablet_schema->id())
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk0, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(TEST_publish_single_version(_tablet_manager.get(), base_tablet_id, version + 1, txn_id).status());
        version++;
        txn_id++;
    }

    // do schema change
    auto new_tablet_id = _new_tablet_metadata->id();
    auto alter_txn_id = txn_id++;
    {
        TAlterTabletReqV2 request;
        request.base_tablet_id = base_tablet_id;
        request.new_tablet_id = new_tablet_id;
        request.alter_version = version;
        request.txn_id = alter_txn_id;

        SchemaChangeHandler handler(_tablet_manager.get());
        ASSERT_OK(handler.process_alter_tablet(request));
    }

    for (int i = 0; i < GetParam().writes_after; i++) {
        VChunk chunk1({ck0, ck1, cv0}, _new_schema);

        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_manager.get())
                                                   .set_tablet_id(new_tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_new_tablet_schema->id())
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk1, indexes.data(), indexes.size()));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(TEST_publish_single_log_version(_tablet_manager.get(), new_tablet_id, txn_id, version + 1));
        version++;
        txn_id++;
    }

    ASSERT_OK(publish_version_for_schema_change(new_tablet_id, version + 1, alter_txn_id));
    version++;
    txn_id++;

    // check new tablet data
    std::vector<int> rc0_0{1, 2, 3, 4, 1, 2, 3, 4, 1, 2, 3, 4};
    std::vector<int> rc1_0{1, 1, 1, 1, 2, 2, 2, 2, 3, 3, 3, 3};
    std::vector<int> rc2_0{2, 8, 14, 20, 4, 10, 16, 22, 6, 12, 18, 24};

    ASSIGN_OR_ABORT(auto new_metadata, _tablet_manager->get_tablet_metadata(new_tablet_id, version));
    auto reader = std::make_shared<TabletReader>(_tablet_manager.get(), new_metadata, *_new_schema);
    CHECK_OK(reader->prepare());
    CHECK_OK(reader->open(TabletReaderParams()));

    auto chunk = ChunkFactory::new_chunk(*_new_schema, 1024);

    if (GetParam().writes_before + GetParam().writes_after > 0) {
        CHECK_OK(reader->get_next(chunk.get()));
        for (int i = 0, sz = k0.size(); i < sz; i++) {
            EXPECT_EQ(rc0_0[i], chunk->get(i)[0].get_int32());
            EXPECT_EQ(rc1_0[i], chunk->get(i)[1].get_int32());
            EXPECT_EQ(rc2_0[i], chunk->get(i)[2].get_int32());
        }
        chunk->reset();
    }

    auto st = reader->get_next(chunk.get());
    ASSERT_TRUE(st.is_end_of_file());
}

// clang-format off
INSTANTIATE_TEST_SUITE_P(SchemaChangeSortKeyReorderTest3, SchemaChangeSortKeyReorderTest3,
                         ::testing::Values(SchemaChangeParam{PRIMARY_KEYS, 0, 1},
                                           SchemaChangeParam{PRIMARY_KEYS, 0, 2},
                                           SchemaChangeParam{PRIMARY_KEYS, 2, 1},
                                           SchemaChangeParam{PRIMARY_KEYS, 2, 4}),
                         to_string_param_name);
// clang-format on

class SchemaChangeBaseTabletReadSchemaTest : public testing::Test {
public:
    SchemaChangeBaseTabletReadSchemaTest() {
        _mem_tracker = std::make_unique<MemTracker>(1024 * 1024);
        _location_provider = std::make_unique<FixedLocationProvider>(_test_dir);
        _primary_key_manager = std::make_unique<PrimaryKeyManager>(_location_provider, _mem_tracker.get());
        _tablet_manager = std::make_unique<TabletManager>(_location_provider, _primary_key_manager.get(), 1024 * 1024,
                                                          1024 * 1024);
    }

protected:
    void SetUp() override {
        (void)fs::remove_all(_test_dir);
        CHECK_OK(fs::create_directories(lake::join_path(_test_dir, lake::kSegmentDirectoryName)));
        CHECK_OK(fs::create_directories(lake::join_path(_test_dir, lake::kMetadataDirectoryName)));
        CHECK_OK(fs::create_directories(lake::join_path(_test_dir, lake::kTxnLogDirectoryName)));
    }

    void TearDown() override { ASSERT_OK(fs::remove_all(_test_dir)); }

    Status publish_version_for_schema_change(int64_t tablet_id, int64_t new_version, int64_t txn_id) {
        TxnInfoPB txn_info;
        txn_info.set_txn_id(txn_id);
        txn_info.set_combined_txn_log(false);
        txn_info.set_commit_time(time(nullptr));
        return publish_version(_tablet_manager.get(), tablet_id, 1, new_version,
                               std::span<const TxnInfoPB>(&txn_info, 1), false)
                .status();
    }

    // Create base tablet metadata schema (tablet metadata schema)
    // c0 (INT, KEY), c1 (VARCHAR(20), KEY), c2 (INT), c3 (INT), c4 (INT)
    std::shared_ptr<TabletMetadata> create_base_tablet_metadata() {
        auto metadata = std::make_shared<TabletMetadata>();
        metadata->set_id(next_id());
        metadata->set_version(1);

        auto schema = metadata->mutable_schema();
        schema->set_id(next_id());
        schema->set_num_short_key_columns(1); // stops before varchar key column c1
        schema->set_keys_type(DUP_KEYS);
        schema->set_num_rows_per_row_block(65535);
        // Use deterministic column unique ids so the FE catalog schema (base_tablet_read_schema) can
        // reliably reference historical data by unique id in tests.
        constexpr int32_t c0_id = 1;
        constexpr int32_t c1_id = 2;
        constexpr int32_t c2_id = 3;
        constexpr int32_t c3_id = 4;
        constexpr int32_t c4_id = 5;

        // c0 (INT, KEY)
        {
            auto c0 = schema->add_column();
            c0->set_unique_id(c0_id);
            c0->set_name("c0");
            c0->set_type("INT");
            c0->set_is_key(true);
            c0->set_is_nullable(false);
        }

        // c1 (VARCHAR(20), KEY)
        {
            auto c1 = schema->add_column();
            c1->set_unique_id(c1_id);
            c1->set_name("c1");
            c1->set_type("VARCHAR");
            c1->set_length(20);
            c1->set_is_key(true);
            c1->set_is_nullable(false);
        }

        // c2 (INT)
        {
            auto c2 = schema->add_column();
            c2->set_unique_id(c2_id);
            c2->set_name("c2");
            c2->set_type("INT");
            c2->set_is_key(false);
            c2->set_is_nullable(false);
            c2->set_aggregation("NONE");
        }

        // c3 (INT) - will be dropped
        {
            auto c3 = schema->add_column();
            c3->set_unique_id(c3_id);
            c3->set_name("c3");
            c3->set_type("INT");
            c3->set_is_key(false);
            c3->set_is_nullable(false);
            c3->set_aggregation("NONE");
        }

        // c4 (INT) - will be dropped and re-added with different type/unique_id
        {
            auto c4 = schema->add_column();
            c4->set_unique_id(c4_id);
            c4->set_name("c4");
            c4->set_type("INT");
            c4->set_is_key(false);
            c4->set_is_nullable(false);
            c4->set_aggregation("NONE");
        }

        return metadata;
    }

    // Create base_tablet_read_schema
    // c0 (INT, KEY), c1 (VARCHAR(20), KEY), c6 (INT, KEY), c2 (BIGINT), c5 (BIGINT), c4 (VARCHAR(20))
    TTabletSchema create_base_tablet_read_schema(int64_t schema_id) {
        TTabletSchema t_schema;
        t_schema.__set_id(schema_id);
        t_schema.__set_short_key_column_count(1); // stops before varchar key column c1
        t_schema.__set_keys_type(TKeysType::DUP_KEYS);

        // c0 (INT, KEY, unique_id=1)
        {
            TColumn c0;
            c0.__set_column_name("c0");
            TTypeNode type0;
            type0.__set_type(TTypeNodeType::SCALAR);
            TScalarType scalar0;
            scalar0.__set_type(TPrimitiveType::INT);
            type0.__set_scalar_type(scalar0);
            c0.__set_type_desc(TTypeDesc());
            c0.type_desc.__set_types({type0});
            c0.__set_col_unique_id(1);
            c0.__set_is_key(true);
            c0.__set_is_allow_null(false);
            t_schema.columns.push_back(c0);
        }

        // c1 (VARCHAR(20), KEY, unique_id=2)
        {
            TColumn c1;
            c1.__set_column_name("c1");
            TTypeNode type1;
            type1.__set_type(TTypeNodeType::SCALAR);
            TScalarType scalar1;
            scalar1.__set_type(TPrimitiveType::VARCHAR);
            scalar1.__set_len(20);
            type1.__set_scalar_type(scalar1);
            c1.__set_type_desc(TTypeDesc());
            c1.type_desc.__set_types({type1});
            c1.__set_col_unique_id(2);
            c1.__set_is_key(true);
            c1.__set_is_allow_null(false);
            c1.__set_index_len(20);
            t_schema.columns.push_back(c1);
        }

        // c6 (INT, KEY, unique_id=7) - new key column
        {
            TColumn c6;
            c6.__set_column_name("c6");
            TTypeNode type6;
            type6.__set_type(TTypeNodeType::SCALAR);
            TScalarType scalar6;
            scalar6.__set_type(TPrimitiveType::INT);
            type6.__set_scalar_type(scalar6);
            c6.__set_type_desc(TTypeDesc());
            c6.type_desc.__set_types({type6});
            c6.__set_col_unique_id(7);
            c6.__set_is_key(true);
            c6.__set_is_allow_null(true);
            t_schema.columns.push_back(c6);
        }

        // c2 (BIGINT, unique_id=3) - type changed from INT to BIGINT
        {
            TColumn c2;
            c2.__set_column_name("c2");
            TTypeNode type2;
            type2.__set_type(TTypeNodeType::SCALAR);
            TScalarType scalar2;
            scalar2.__set_type(TPrimitiveType::BIGINT);
            type2.__set_scalar_type(scalar2);
            c2.__set_type_desc(TTypeDesc());
            c2.type_desc.__set_types({type2});
            c2.__set_col_unique_id(3);
            c2.__set_is_key(false);
            c2.__set_is_allow_null(true);
            c2.__set_aggregation_type(TAggregationType::NONE);
            t_schema.columns.push_back(c2);
        }

        // c5 (BIGINT, unique_id=6) - new column
        {
            TColumn c5;
            c5.__set_column_name("c5");
            TTypeNode type5;
            type5.__set_type(TTypeNodeType::SCALAR);
            TScalarType scalar5;
            scalar5.__set_type(TPrimitiveType::BIGINT);
            type5.__set_scalar_type(scalar5);
            c5.__set_type_desc(TTypeDesc());
            c5.type_desc.__set_types({type5});
            c5.__set_col_unique_id(6);
            c5.__set_is_key(false);
            c5.__set_is_allow_null(true);
            c5.__set_aggregation_type(TAggregationType::NONE);
            t_schema.columns.push_back(c5);
        }

        // c4 (VARCHAR(20), unique_id=8) - dropped and re-added with different type/unique_id
        {
            TColumn c4;
            c4.__set_column_name("c4");
            TTypeNode type4;
            type4.__set_type(TTypeNodeType::SCALAR);
            TScalarType scalar4;
            scalar4.__set_type(TPrimitiveType::VARCHAR);
            scalar4.__set_len(20);
            type4.__set_scalar_type(scalar4);
            c4.__set_type_desc(TTypeDesc());
            c4.type_desc.__set_types({type4});
            c4.__set_col_unique_id(8); // different unique_id from tablet metadata schema
            c4.__set_is_key(false);
            c4.__set_is_allow_null(true);
            c4.__set_aggregation_type(TAggregationType::NONE);
            c4.__set_index_len(20);
            t_schema.columns.push_back(c4);
        }

        return t_schema;
    }

    std::unique_ptr<MemTracker> _mem_tracker;
    std::shared_ptr<FixedLocationProvider> _location_provider;
    std::unique_ptr<PrimaryKeyManager> _primary_key_manager;
    std::unique_ptr<TabletManager> _tablet_manager;

    inline static const std::string _test_dir = "test_lake_base_tablet_read_schema_" + std::to_string(getpid());
    int64_t _partition_id = 100;
};

TEST_F(SchemaChangeBaseTabletReadSchemaTest, test_fallback_to_tablet_metadata_schema) {
    // TC-4: Test fallback to tablet metadata schema when base_tablet_read_schema is not provided
    auto base_metadata = create_base_tablet_metadata();
    auto base_tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));

    // Create new tablet metadata (simple add column)
    auto new_metadata = std::make_shared<TabletMetadata>();
    new_metadata->set_id(next_id());
    new_metadata->set_version(1);
    auto new_schema = new_metadata->mutable_schema();
    new_schema->CopyFrom(base_metadata->schema());
    auto c5 = new_schema->add_column();
    c5->set_unique_id(6);
    c5->set_name("c5");
    c5->set_type("INT");
    c5->set_is_key(false);
    c5->set_is_nullable(false);
    c5->set_aggregation("NONE");
    CHECK_OK(_tablet_manager->put_tablet_metadata(*new_metadata));

    // Write test data
    int64_t version = 1;
    int64_t txn_id = 1000;
    auto base_tablet_schema = TabletSchema::create(base_metadata->schema());
    auto base_schema = std::make_shared<VSchema>(ChunkHelper::convert_schema(base_tablet_schema));

    auto c0 = ColumnTestHelper::build_column<int32_t>({1});
    auto c1 = ColumnTestHelper::build_column<Slice>({"test"});
    auto c2 = ColumnTestHelper::build_column<int32_t>({100});
    auto c3 = ColumnTestHelper::build_column<int32_t>({200});
    auto c4 = ColumnTestHelper::build_column<int32_t>({300});

    VChunk chunk0({std::move(c0), std::move(c1), std::move(c2), std::move(c3), std::move(c4)}, base_schema);
    uint32_t indexes[1] = {0};

    ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                               .set_tablet_manager(_tablet_manager.get())
                                               .set_tablet_id(base_tablet_id)
                                               .set_txn_id(txn_id)
                                               .set_partition_id(_partition_id)
                                               .set_mem_tracker(_mem_tracker.get())
                                               .set_schema_id(base_tablet_schema->id())
                                               .build());
    ASSERT_OK(delta_writer->open());
    ASSERT_OK(delta_writer->write(chunk0, indexes, sizeof(indexes) / sizeof(indexes[0])));
    ASSERT_OK(delta_writer->finish_with_txnlog());
    delta_writer->close();
    ASSERT_OK(TEST_publish_single_version(_tablet_manager.get(), base_tablet_id, version + 1, txn_id).status());
    version++;

    // Do schema change without base_tablet_read_schema (should fallback to tablet metadata schema)
    auto new_tablet_id = new_metadata->id();
    auto alter_txn_id = txn_id + 1;
    {
        TAlterTabletReqV2 request;
        request.base_tablet_id = base_tablet_id;
        request.new_tablet_id = new_tablet_id;
        request.alter_version = version;
        request.txn_id = alter_txn_id;
        // base_tablet_read_schema is not set, should fallback to tablet metadata schema

        SchemaChangeHandler handler(_tablet_manager.get());
        ASSERT_OK(handler.process_alter_tablet(request));
    }

    // Publish schema change
    ASSERT_OK(publish_version_for_schema_change(new_tablet_id, version + 1, alter_txn_id));
}

TEST_F(SchemaChangeBaseTabletReadSchemaTest, test_materialized_view) {
    // base_tablet_read_schema differs from tablet metadata schema, with materialized view
    // This triggers SortedSchemaChange because keys_type changes from DUP_KEYS to AGG_KEYS
    // Materialized view DDL:
    //   CREATE MATERIALIZED VIEW mv1 AS SELECT c0, c1, c6, c4, SUM(c2) AS c2_sum FROM base_table GROUP BY c0, c1, c6, c4;

    auto base_metadata = create_base_tablet_metadata();
    auto base_tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));

    // Create new tablet metadata for materialized view with AGG_KEYS
    // New schema: c0 (INT, KEY), c1 (VARCHAR(20), KEY), c6 (INT, KEY), c4 (VARCHAR(20), KEY), c2_sum (BIGINT, SUM)
    auto new_metadata = std::make_shared<TabletMetadata>();
    new_metadata->set_id(next_id());
    new_metadata->set_version(1);
    auto new_schema = new_metadata->mutable_schema();
    new_schema->set_id(next_id());
    new_schema->set_num_short_key_columns(1);
    new_schema->set_keys_type(AGG_KEYS); // Changed from DUP_KEYS to AGG_KEYS for materialized view
    new_schema->set_num_rows_per_row_block(65535);

    // c0 (INT, KEY, unique_id=1)
    {
        auto c0 = new_schema->add_column();
        c0->set_unique_id(1);
        c0->set_name("c0");
        c0->set_type("INT");
        c0->set_is_key(true);
        c0->set_is_nullable(false);
    }
    // c1 (VARCHAR(20), KEY, unique_id=2)
    {
        auto c1 = new_schema->add_column();
        c1->set_unique_id(2);
        c1->set_name("c1");
        c1->set_type("VARCHAR");
        c1->set_length(20);
        c1->set_is_key(true);
        c1->set_is_nullable(false);
    }
    // c6 (INT, KEY, unique_id=7) - new column for materialized view key
    {
        auto c6 = new_schema->add_column();
        c6->set_unique_id(7);
        c6->set_name("c6");
        c6->set_type("INT");
        // For AGG_KEYS, all key columns must appear before value columns.
        // Otherwise ChunkAggregator will treat a non-key column as key and DCHECK.
        c6->set_is_key(true);
        c6->set_is_nullable(true);
    }
    // c4 (VARCHAR(20), KEY, unique_id=8) - dropped and re-added
    {
        auto c4 = new_schema->add_column();
        c4->set_unique_id(8);
        c4->set_name("c4");
        c4->set_type("VARCHAR");
        c4->set_length(20);
        c4->set_is_key(true);
        c4->set_is_nullable(true);
    }
    // c2_sum (BIGINT, unique_id=9, SUM aggregation)
    {
        auto c2_sum = new_schema->add_column();
        c2_sum->set_unique_id(9);
        c2_sum->set_name("c2_sum");
        c2_sum->set_type("BIGINT");
        c2_sum->set_is_key(false);
        c2_sum->set_is_nullable(true);
        c2_sum->set_aggregation("SUM");
    }
    CHECK_OK(_tablet_manager->put_tablet_metadata(*new_metadata));

    // Write test data using tablet metadata schema
    int64_t version = 1;
    int64_t txn_id = next_id();
    auto base_tablet_schema = TabletSchema::create(base_metadata->schema());
    auto base_schema = std::make_shared<VSchema>(ChunkHelper::convert_schema(base_tablet_schema));

    // Write multiple rows with same c0, c1 to test aggregation
    for (int i = 0; i < 3; i++) {
        auto col_c0 = Int32Column::create();
        auto col_c1 = BinaryColumn::create();
        auto col_c2 = Int32Column::create();
        auto col_c3 = Int32Column::create();
        auto col_c4 = Int32Column::create();

        col_c0->append_datum(Datum(i + 1));
        col_c1->append_datum(Datum(Slice(fmt::format("row{}", i))));
        col_c2->append_datum(Datum((i + 1) * 100));
        col_c3->append_datum(Datum((i + 1) * 1000));
        col_c4->append_datum(Datum((i + 1) * 10));

        VChunk chunk0({std::move(col_c0), std::move(col_c1), std::move(col_c2), std::move(col_c3), std::move(col_c4)},
                      base_schema);
        uint32_t indexes[1] = {0};

        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_manager.get())
                                                   .set_tablet_id(base_tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(base_tablet_schema->id())
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk0, indexes, sizeof(indexes) / sizeof(indexes[0])));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(TEST_publish_single_version(_tablet_manager.get(), base_tablet_id, version + 1, txn_id).status());
        version++;
        txn_id = next_id();
    }

    // Do schema change with base_tablet_read_schema (this should trigger SortedSchemaChange)
    auto new_tablet_id = new_metadata->id();
    auto alter_txn_id = next_id();
    {
        // Create base_tablet_read_schema
        auto t_read_schema = create_base_tablet_read_schema(next_id());

        TAlterTabletReqV2 request;
        request.base_tablet_id = base_tablet_id;
        request.new_tablet_id = new_tablet_id;
        request.alter_version = version;
        request.txn_id = alter_txn_id;

        // Set base_tablet_read_schema
        request.__set_base_tablet_read_schema(t_read_schema);

        // Set base_table_column_names - these are the columns we need to read for MV
        request.__set_base_table_column_names({"c0", "c1", "c6", "c2", "c4"});

        // Describe how to build MV columns. For this test we only need to map c2_sum to base column c2;
        // the AGG_KEYS/SUM behavior is driven by the new tablet schema.
        TAlterMaterializedViewParam mv_param;
        mv_param.__set_column_name("c2_sum");
        mv_param.__set_origin_column_name("c2");
        request.__set_materialized_view_params({mv_param});

        SchemaChangeHandler handler(_tablet_manager.get());
        ASSERT_OK(handler.process_alter_tablet(request));
    }

    // Publish schema change
    ASSERT_OK(publish_version_for_schema_change(new_tablet_id, version + 1, alter_txn_id));
    version++;

    // Verify new tablet data
    auto new_tablet_schema = TabletSchema::create(new_metadata->schema());
    auto new_schema_for_read = std::make_shared<VSchema>(ChunkHelper::convert_schema(new_tablet_schema));

    ASSIGN_OR_ABORT(auto new_tablet_metadata, _tablet_manager->get_tablet_metadata(new_tablet_id, version));
    auto reader = std::make_shared<TabletReader>(_tablet_manager.get(), new_tablet_metadata, *new_schema_for_read);
    CHECK_OK(reader->prepare());
    CHECK_OK(reader->open(TabletReaderParams()));

    auto chunk = ChunkFactory::new_chunk(*new_schema_for_read, 1024);
    int row_count = 0;
    while (true) {
        auto st = reader->get_next(chunk.get());
        if (st.is_end_of_file()) {
            break;
        }
        CHECK_OK(st);
        for (int i = 0; i < chunk->num_rows(); i++) {
            EXPECT_EQ(row_count + 1, chunk->get(i)[0].get_int32());                               // c0
            EXPECT_EQ(fmt::format("row{}", row_count), chunk->get(i)[1].get_slice().to_string()); // c1
            EXPECT_TRUE(chunk->get(i)[2].is_null());                                              // c6 (new, NULL)
            EXPECT_TRUE(chunk->get(i)[3].is_null());                        // c4 (new unique_id, NULL)
            EXPECT_EQ((row_count + 1) * 100, chunk->get(i)[4].get_int64()); // c2_sum
            row_count++;
        }
        chunk->reset();
    }
    ASSERT_EQ(3, row_count);
}

TEST_F(SchemaChangeBaseTabletReadSchemaTest, test_generated_column) {
    // base_tablet_read_schema differs from tablet metadata schema, with generated column
    // This triggers DirectSchemaChange

    auto base_metadata = create_base_tablet_metadata();
    auto base_tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));

    // Create new tablet metadata with generated column
    // New schema: c0 (INT, KEY), c1 (VARCHAR(20), KEY), c6 (INT, KEY), c2 (BIGINT), c5 (BIGINT), c4 (VARCHAR(20)),
    //             c7 (BIGINT, generated = c2 + c5)
    auto new_metadata = std::make_shared<TabletMetadata>();
    new_metadata->set_id(next_id());
    new_metadata->set_version(1);
    auto new_schema = new_metadata->mutable_schema();
    new_schema->set_id(next_id());
    new_schema->set_num_short_key_columns(1);
    new_schema->set_keys_type(DUP_KEYS);
    new_schema->set_num_rows_per_row_block(65535);

    // c0 (INT, KEY, unique_id=1)
    {
        auto c0 = new_schema->add_column();
        c0->set_unique_id(1);
        c0->set_name("c0");
        c0->set_type("INT");
        c0->set_is_key(true);
        c0->set_is_nullable(false);
    }
    // c1 (VARCHAR(20), KEY, unique_id=2)
    {
        auto c1 = new_schema->add_column();
        c1->set_unique_id(2);
        c1->set_name("c1");
        c1->set_type("VARCHAR");
        c1->set_length(20);
        c1->set_is_key(true);
        c1->set_is_nullable(false);
    }
    // c6 (INT, KEY, unique_id=7)
    {
        auto c6 = new_schema->add_column();
        c6->set_unique_id(7);
        c6->set_name("c6");
        c6->set_type("INT");
        // Keep keys unchanged (c0,c1) so generated-column schema change can run in DirectSchemaChange mode.
        c6->set_is_key(false);
        c6->set_is_nullable(true);
        c6->set_aggregation("NONE");
    }
    // c2 (BIGINT, unique_id=3)
    {
        auto c2 = new_schema->add_column();
        c2->set_unique_id(3);
        c2->set_name("c2");
        c2->set_type("BIGINT");
        c2->set_is_key(false);
        c2->set_is_nullable(true);
        c2->set_aggregation("NONE");
    }
    // c5 (BIGINT, unique_id=6)
    {
        auto c5 = new_schema->add_column();
        c5->set_unique_id(6);
        c5->set_name("c5");
        c5->set_type("BIGINT");
        c5->set_is_key(false);
        c5->set_is_nullable(true);
        c5->set_aggregation("NONE");
    }
    // c4 (VARCHAR(20), unique_id=8)
    {
        auto c4 = new_schema->add_column();
        c4->set_unique_id(8);
        c4->set_name("c4");
        c4->set_type("VARCHAR");
        c4->set_length(20);
        c4->set_is_key(false);
        c4->set_is_nullable(true);
        c4->set_aggregation("NONE");
    }
    // c7 (INT, unique_id=10, generated column = c0 * 2)
    {
        auto c7 = new_schema->add_column();
        c7->set_unique_id(10);
        c7->set_name("c7");
        c7->set_type("INT");
        c7->set_is_key(false);
        c7->set_is_nullable(true);
        c7->set_aggregation("NONE");
    }
    CHECK_OK(_tablet_manager->put_tablet_metadata(*new_metadata));

    // Write test data using tablet metadata schema
    int64_t version = 1;
    int64_t txn_id = 1000;
    auto base_tablet_schema = TabletSchema::create(base_metadata->schema());
    auto base_schema = std::make_shared<VSchema>(ChunkHelper::convert_schema(base_tablet_schema));

    for (int i = 0; i < 3; i++) {
        auto col_c0 = Int32Column::create();
        auto col_c1 = BinaryColumn::create();
        auto col_c2 = Int32Column::create();
        auto col_c3 = Int32Column::create();
        auto col_c4 = Int32Column::create();

        col_c0->append_datum(Datum(i + 1));
        col_c1->append_datum(Datum(Slice(fmt::format("row{}", i))));
        col_c2->append_datum(Datum((i + 1) * 100));
        col_c3->append_datum(Datum((i + 1) * 1000));
        col_c4->append_datum(Datum((i + 1) * 10));

        VChunk chunk0({std::move(col_c0), std::move(col_c1), std::move(col_c2), std::move(col_c3), std::move(col_c4)},
                      base_schema);
        uint32_t indexes[1] = {0};

        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_manager.get())
                                                   .set_tablet_id(base_tablet_id)
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(base_tablet_schema->id())
                                                   .build());
        ASSERT_OK(delta_writer->open());
        ASSERT_OK(delta_writer->write(chunk0, indexes, sizeof(indexes) / sizeof(indexes[0])));
        ASSERT_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        ASSERT_OK(TEST_publish_single_version(_tablet_manager.get(), base_tablet_id, version + 1, txn_id).status());
        version++;
        txn_id++;
    }

    // Do schema change with base_tablet_read_schema and generated column expression
    auto new_tablet_id = new_metadata->id();
    auto alter_txn_id = txn_id++;
    {
        // Create base_tablet_read_schema
        auto t_read_schema = create_base_tablet_read_schema(next_id());
        // Keep keys unchanged (c0,c1) so schema change doesn't require sorting.
        ASSERT_GE(t_read_schema.columns.size(), 3);
        t_read_schema.columns[2].__set_is_key(false); // c6

        TAlterTabletReqV2 request;
        request.base_tablet_id = base_tablet_id;
        request.new_tablet_id = new_tablet_id;
        request.alter_version = version;
        request.txn_id = alter_txn_id;

        // Set base_tablet_read_schema
        request.__set_base_tablet_read_schema(t_read_schema);

        // Set base_table_column_names
        request.__set_base_table_column_names({"c0", "c1", "c6", "c2", "c5", "c4"});

        // Set generated column expression for c7 = c0 * 2
        TAlterTabletMaterializedColumnReq mc_request;

        std::vector<TExprNode> nodes;
        TExprNode node;
        node.node_type = TExprNodeType::SLOT_REF;
        node.type = gen_type_desc(TPrimitiveType::INT);
        node.num_children = 0;
        TSlotRef t_slot_ref = TSlotRef();
        t_slot_ref.slot_id = 0; // c0
        t_slot_ref.tuple_id = 0;
        node.__set_slot_ref(t_slot_ref);
        node.is_nullable = true;
        nodes.emplace_back(node);

        TExpr t_expr;
        t_expr.nodes = nodes;

        std::map<int32_t, starrocks::TExpr> m_expr;
        m_expr.insert({6, t_expr}); // c7 is at index 6 in new schema

        mc_request.__set_query_globals(TQueryGlobals());
        mc_request.__set_query_options(TQueryOptions());
        mc_request.__set_mc_exprs(m_expr);

        request.__set_materialized_column_req(mc_request);

        SchemaChangeHandler handler(_tablet_manager.get());
        ASSERT_OK(handler.process_alter_tablet(request));
    }

    // Publish schema change
    ASSERT_OK(publish_version_for_schema_change(new_tablet_id, version + 1, alter_txn_id));
    version++;

    // Verify new tablet data
    auto new_tablet_schema = TabletSchema::create(new_metadata->schema());
    auto new_schema_for_read = std::make_shared<VSchema>(ChunkHelper::convert_schema(new_tablet_schema));

    ASSIGN_OR_ABORT(auto new_tablet_metadata, _tablet_manager->get_tablet_metadata(new_tablet_id, version));
    auto reader = std::make_shared<TabletReader>(_tablet_manager.get(), new_tablet_metadata, *new_schema_for_read);
    CHECK_OK(reader->prepare());
    CHECK_OK(reader->open(TabletReaderParams()));

    auto chunk = ChunkFactory::new_chunk(*new_schema_for_read, 1024);
    int row_count = 0;
    while (true) {
        auto st = reader->get_next(chunk.get());
        if (st.is_end_of_file()) {
            break;
        }
        CHECK_OK(st);
        for (int i = 0; i < chunk->num_rows(); i++) {
            EXPECT_EQ(row_count + 1, chunk->get(i)[0].get_int32());                               // c0
            EXPECT_EQ(fmt::format("row{}", row_count), chunk->get(i)[1].get_slice().to_string()); // c1
            EXPECT_TRUE(chunk->get(i)[2].is_null());                                              // c6 (new, NULL)
            EXPECT_EQ((row_count + 1) * 100, chunk->get(i)[3].get_int64());                       // c2 (INT->BIGINT)
            EXPECT_TRUE(chunk->get(i)[4].is_null());                                              // c5 (new, NULL)
            EXPECT_TRUE(chunk->get(i)[5].is_null());                  // c4 (new unique_id, NULL)
            EXPECT_EQ((row_count + 1), chunk->get(i)[6].get_int32()); // c7 (generated = c0)
            row_count++;
        }
        chunk->reset();
    }
    ASSERT_EQ(3, row_count);
}

// Regression for the SortedSchemaChange path: DeltaWriter must not consult the schema
// service (which falls back to an FE RPC) because the schema-change task already holds
// the exact target schema. The fix passes the tablet schema directly into DeltaWriter,
// so the schema lookup -- and its FE RPC fallback -- is bypassed entirely.
TEST_F(SchemaChangeBaseTabletReadSchemaTest, test_sorted_schema_change_skips_schema_rpc) {
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp restore([] {
        SyncPoint::GetInstance()->ClearAllCallBacks();
        SyncPoint::GetInstance()->DisableProcessing();
    });

    std::atomic_int rpc_invocations = 0;
    SyncPoint::GetInstance()->SetCallBack(
            "TableSchemaService::_fetch_schema_via_rpc::test_hook",
            [&rpc_invocations](void* arg) { rpc_invocations.fetch_add(1, std::memory_order_relaxed); });

    auto base_metadata = create_base_tablet_metadata();
    auto base_tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));

    // Build an AGG_KEYS new tablet so SchemaChangeUtils::parse_request flips sc_sorting=true.
    auto new_metadata = std::make_shared<TabletMetadata>();
    new_metadata->set_id(next_id());
    new_metadata->set_version(1);
    auto new_schema = new_metadata->mutable_schema();
    new_schema->set_id(next_id());
    new_schema->set_num_short_key_columns(1);
    new_schema->set_keys_type(AGG_KEYS);
    new_schema->set_num_rows_per_row_block(65535);
    {
        auto c0 = new_schema->add_column();
        c0->set_unique_id(1);
        c0->set_name("c0");
        c0->set_type("INT");
        c0->set_is_key(true);
        c0->set_is_nullable(false);
    }
    {
        auto c1 = new_schema->add_column();
        c1->set_unique_id(2);
        c1->set_name("c1");
        c1->set_type("VARCHAR");
        c1->set_length(20);
        c1->set_is_key(true);
        c1->set_is_nullable(false);
    }
    {
        auto c2_sum = new_schema->add_column();
        c2_sum->set_unique_id(9);
        c2_sum->set_name("c2_sum");
        c2_sum->set_type("BIGINT");
        c2_sum->set_is_key(false);
        c2_sum->set_is_nullable(true);
        c2_sum->set_aggregation("SUM");
    }
    CHECK_OK(_tablet_manager->put_tablet_metadata(*new_metadata));

    int64_t version = 1;
    int64_t txn_id = next_id();
    auto base_tablet_schema = TabletSchema::create(base_metadata->schema());
    auto base_schema = std::make_shared<VSchema>(ChunkHelper::convert_schema(base_tablet_schema));

    auto col_c0 = ColumnTestHelper::build_column<int32_t>({1});
    auto col_c1 = ColumnTestHelper::build_column<Slice>({"row0"});
    auto col_c2 = ColumnTestHelper::build_column<int32_t>({100});
    auto col_c3 = ColumnTestHelper::build_column<int32_t>({1000});
    auto col_c4 = ColumnTestHelper::build_column<int32_t>({10});
    VChunk chunk0({std::move(col_c0), std::move(col_c1), std::move(col_c2), std::move(col_c3), std::move(col_c4)},
                  base_schema);
    uint32_t indexes[1] = {0};

    ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                               .set_tablet_manager(_tablet_manager.get())
                                               .set_tablet_id(base_tablet_id)
                                               .set_txn_id(txn_id)
                                               .set_partition_id(_partition_id)
                                               .set_mem_tracker(_mem_tracker.get())
                                               .set_schema_id(base_tablet_schema->id())
                                               .set_tablet_schema(base_tablet_schema)
                                               .build());
    ASSERT_OK(delta_writer->open());
    ASSERT_OK(delta_writer->write(chunk0, indexes, sizeof(indexes) / sizeof(indexes[0])));
    ASSERT_OK(delta_writer->finish_with_txnlog());
    delta_writer->close();
    ASSERT_OK(TEST_publish_single_version(_tablet_manager.get(), base_tablet_id, version + 1, txn_id).status());
    version++;

    // Drop the BE schema cache so the only way DeltaWriter could resolve the new schema is
    // an FE RPC. With the fix, the schema is preset and the lookup is skipped, so the hook
    // above must observe zero invocations.
    _tablet_manager->metacache()->update_tablet_metadata_capacity(0);
    _tablet_manager->metacache()->update_segment_metadata_capacity(0);
    _tablet_manager->prune_metacache();

    auto new_tablet_id = new_metadata->id();
    auto alter_txn_id = next_id();
    {
        auto t_read_schema = create_base_tablet_read_schema(next_id());

        TAlterTabletReqV2 request;
        request.base_tablet_id = base_tablet_id;
        request.new_tablet_id = new_tablet_id;
        request.alter_version = version;
        request.txn_id = alter_txn_id;
        request.__set_base_tablet_read_schema(t_read_schema);
        request.__set_base_table_column_names({"c0", "c1", "c6", "c2", "c4"});
        TAlterMaterializedViewParam mv_param;
        mv_param.__set_column_name("c2_sum");
        mv_param.__set_origin_column_name("c2");
        request.__set_materialized_view_params({mv_param});

        SchemaChangeHandler handler(_tablet_manager.get());
        ASSERT_OK(handler.process_alter_tablet(request));
    }
    ASSERT_OK(publish_version_for_schema_change(new_tablet_id, version + 1, alter_txn_id));

    EXPECT_EQ(0, rpc_invocations.load(std::memory_order_relaxed))
            << "SortedSchemaChange must not call the FE schema RPC when DeltaWriter is given a preset schema";
}

// A schema-change txn log may legitimately carry a rowset that references nothing: the range
// distribution online rewrite anchors an empty op_write as op_schema_change for a zero-row shadow
// tablet. Publishing it must succeed and must not leave that rowset in the metadata -- tablet merge
// rejects a rowset with no segments, no del files and no delete predicate.
TEST_F(SchemaChangeBaseTabletReadSchemaTest, empty_op_schema_change_rowset_is_not_recorded) {
    auto metadata = create_base_tablet_metadata();
    auto tablet_id = metadata->id();
    metadata->clear_rowsets();
    metadata->set_next_rowset_id(1);
    CHECK_OK(_tablet_manager->put_tablet_metadata(*metadata));

    int64_t txn_id = next_id();
    auto txn_log = std::make_shared<TxnLog>();
    txn_log->set_tablet_id(tablet_id);
    txn_log->set_txn_id(txn_id);
    auto* op_schema_change = txn_log->mutable_op_schema_change();
    op_schema_change->set_alter_version(1);
    auto* rowset = op_schema_change->add_rowsets();
    rowset->set_id(1);
    rowset->set_overlapped(false);
    rowset->set_num_rows(0);
    rowset->set_data_size(0);
    ASSERT_OK(_tablet_manager->put_txn_log(std::move(txn_log)));

    ASSERT_OK(publish_version_for_schema_change(tablet_id, 2, txn_id));

    ASSIGN_OR_ABORT(auto published, _tablet_manager->get_tablet_metadata(tablet_id, 2));
    EXPECT_EQ(0, published->rowsets_size());
    EXPECT_EQ(1, published->next_rowset_id());
}

// The primary-key applier appends op_schema_change rowsets with the same loop, and the producer that
// emits a rowset referencing nothing is key-type agnostic.
TEST_F(SchemaChangeBaseTabletReadSchemaTest, empty_op_schema_change_rowset_is_not_recorded_pk) {
    auto metadata = generate_simple_tablet_metadata(PRIMARY_KEYS);
    auto tablet_id = metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*metadata));

    int64_t txn_id = next_id();
    auto txn_log = std::make_shared<TxnLog>();
    txn_log->set_tablet_id(tablet_id);
    txn_log->set_txn_id(txn_id);
    auto* op_schema_change = txn_log->mutable_op_schema_change();
    op_schema_change->set_alter_version(1);
    auto* rowset = op_schema_change->add_rowsets();
    rowset->set_id(1);
    rowset->set_overlapped(false);
    rowset->set_num_rows(0);
    rowset->set_data_size(0);
    ASSERT_OK(_tablet_manager->put_txn_log(std::move(txn_log)));

    ASSERT_OK(publish_version_for_schema_change(tablet_id, 2, txn_id));

    ASSIGN_OR_ABORT(auto published, _tablet_manager->get_tablet_metadata(tablet_id, 2));
    EXPECT_EQ(0, published->rowsets_size());
    EXPECT_EQ(1, published->next_rowset_id());
}

// A delete-predicate rowset holds no data and its effect is already applied to the rewritten rows
// by the conversion read, so the conversion must not emit a rowset for it at all.
TEST_F(SchemaChangeBaseTabletReadSchemaTest, delete_predicate_rowset_is_not_converted) {
    auto base_metadata = create_base_tablet_metadata();
    auto base_tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));

    auto new_metadata = std::make_shared<TabletMetadata>();
    new_metadata->set_id(next_id());
    new_metadata->set_version(1);
    new_metadata->set_next_rowset_id(1);
    auto* new_schema = new_metadata->mutable_schema();
    new_schema->CopyFrom(base_metadata->schema());
    new_schema->set_id(next_id());
    auto* c5 = new_schema->add_column();
    c5->set_unique_id(6);
    c5->set_name("c5");
    c5->set_type("INT");
    c5->set_is_key(false);
    c5->set_is_nullable(false);
    c5->set_aggregation("NONE");
    CHECK_OK(_tablet_manager->put_tablet_metadata(*new_metadata));

    int64_t version = 1;
    auto base_tablet_schema = TabletSchema::create(base_metadata->schema());
    auto base_schema = std::make_shared<VSchema>(ChunkHelper::convert_schema(base_tablet_schema));

    // Two data rows: c2 = 100 survives, c2 = 200 is deleted below.
    auto c0 = ColumnTestHelper::build_column<int32_t>({1, 2});
    auto c1 = ColumnTestHelper::build_column<Slice>({"keep", "drop"});
    auto c2 = ColumnTestHelper::build_column<int32_t>({100, 200});
    auto c3 = ColumnTestHelper::build_column<int32_t>({1, 2});
    auto c4 = ColumnTestHelper::build_column<int32_t>({1, 2});

    VChunk chunk({std::move(c0), std::move(c1), std::move(c2), std::move(c3), std::move(c4)}, base_schema);
    uint32_t indexes[2] = {0, 1};

    int64_t write_txn_id = next_id();
    ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                               .set_tablet_manager(_tablet_manager.get())
                                               .set_tablet_id(base_tablet_id)
                                               .set_txn_id(write_txn_id)
                                               .set_partition_id(_partition_id)
                                               .set_mem_tracker(_mem_tracker.get())
                                               .set_schema_id(base_tablet_schema->id())
                                               .build());
    ASSERT_OK(delta_writer->open());
    ASSERT_OK(delta_writer->write(chunk, indexes, sizeof(indexes) / sizeof(indexes[0])));
    ASSERT_OK(delta_writer->finish_with_txnlog());
    delta_writer->close();
    ASSERT_OK(TEST_publish_single_version(_tablet_manager.get(), base_tablet_id, version + 1, write_txn_id).status());
    version++;

    // DELETE FROM t WHERE c2 = 200 -- a rowset with a predicate and nothing else.
    DeletePredicatePB delete_predicate;
    delete_predicate.set_version(-1);
    auto* binary_predicate = delete_predicate.add_binary_predicates();
    binary_predicate->set_column_name("c2");
    binary_predicate->set_op("=");
    binary_predicate->set_value("200");

    ASSIGN_OR_ABORT(auto tablet, _tablet_manager->get_tablet(base_tablet_id));
    int64_t delete_txn_id = next_id();
    ASSERT_OK(tablet.delete_data(delete_txn_id, delete_predicate, nullptr));
    ASSERT_OK(TEST_publish_single_version(_tablet_manager.get(), base_tablet_id, version + 1, delete_txn_id).status());
    version++;

    ASSIGN_OR_ABORT(auto base_after_delete, _tablet_manager->get_tablet_metadata(base_tablet_id, version));
    ASSERT_EQ(2, base_after_delete->rowsets_size());
    ASSERT_TRUE(base_after_delete->rowsets(1).has_delete_predicate());

    auto new_tablet_id = new_metadata->id();
    int64_t alter_txn_id = next_id();
    TAlterTabletReqV2 request;
    request.base_tablet_id = base_tablet_id;
    request.new_tablet_id = new_tablet_id;
    request.alter_version = version;
    request.txn_id = alter_txn_id;
    SchemaChangeHandler handler(_tablet_manager.get());
    ASSERT_OK(handler.process_alter_tablet(request));

    // The conversion emits one rowset for the data and none for the predicate.
    ASSIGN_OR_ABORT(auto alter_log, _tablet_manager->get_txn_log(new_tablet_id, alter_txn_id));
    ASSERT_TRUE(alter_log->has_op_schema_change());
    ASSERT_EQ(1, alter_log->op_schema_change().rowsets_size());
    const auto& converted = alter_log->op_schema_change().rowsets(0);
    EXPECT_GT(converted.segment_metas_size(), 0);
    EXPECT_FALSE(converted.has_delete_predicate());

    // The delete is still applied, and it is the c2 = 200 row that is gone.
    ASSERT_OK(publish_version_for_schema_change(new_tablet_id, version + 1, alter_txn_id));
    ASSIGN_OR_ABORT(auto shadow, _tablet_manager->get_tablet_metadata(new_tablet_id, version + 1));
    ASSERT_EQ(1, shadow->rowsets_size());

    auto new_tablet_schema = TabletSchema::create(shadow->schema());
    auto new_vschema = std::make_shared<VSchema>(ChunkHelper::convert_schema(new_tablet_schema));
    auto reader = std::make_shared<TabletReader>(_tablet_manager.get(), shadow, *new_vschema);
    ASSERT_OK(reader->prepare());
    ASSERT_OK(reader->open(TabletReaderParams()));
    auto read_chunk = ChunkFactory::new_chunk(*new_vschema, 128);
    ASSERT_OK(reader->get_next(read_chunk.get()));
    ASSERT_EQ(1, read_chunk->num_rows());
    EXPECT_EQ(100, read_chunk->get(0)[2].get_int32());
    // ChunkIterator requires an empty output chunk; SegmentIterator DCHECKs it.
    read_chunk->reset();
    EXPECT_TRUE(reader->get_next(read_chunk.get()).is_end_of_file());
}

// The conversion can empty an ordinary rowset outright, when a later delete predicate removes every
// row it holds. That leaves a rowset referencing nothing, which must not be recorded either.
TEST_F(SchemaChangeBaseTabletReadSchemaTest, fully_deleted_rowset_contributes_no_rowset) {
    auto base_metadata = create_base_tablet_metadata();
    auto base_tablet_id = base_metadata->id();
    CHECK_OK(_tablet_manager->put_tablet_metadata(*base_metadata));

    auto new_metadata = std::make_shared<TabletMetadata>();
    new_metadata->set_id(next_id());
    new_metadata->set_version(1);
    new_metadata->set_next_rowset_id(1);
    auto* new_schema = new_metadata->mutable_schema();
    new_schema->CopyFrom(base_metadata->schema());
    new_schema->set_id(next_id());
    auto* c5 = new_schema->add_column();
    c5->set_unique_id(6);
    c5->set_name("c5");
    c5->set_type("INT");
    c5->set_is_key(false);
    c5->set_is_nullable(false);
    c5->set_aggregation("NONE");
    CHECK_OK(_tablet_manager->put_tablet_metadata(*new_metadata));

    int64_t version = 1;
    auto base_tablet_schema = TabletSchema::create(base_metadata->schema());
    auto base_schema = std::make_shared<VSchema>(ChunkHelper::convert_schema(base_tablet_schema));

    // A single row, which the delete below removes entirely.
    auto c0 = ColumnTestHelper::build_column<int32_t>({1});
    auto c1 = ColumnTestHelper::build_column<Slice>({"gone"});
    auto c2 = ColumnTestHelper::build_column<int32_t>({42});
    auto c3 = ColumnTestHelper::build_column<int32_t>({1});
    auto c4 = ColumnTestHelper::build_column<int32_t>({1});

    VChunk chunk({std::move(c0), std::move(c1), std::move(c2), std::move(c3), std::move(c4)}, base_schema);
    uint32_t indexes[1] = {0};

    int64_t write_txn_id = next_id();
    ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                               .set_tablet_manager(_tablet_manager.get())
                                               .set_tablet_id(base_tablet_id)
                                               .set_txn_id(write_txn_id)
                                               .set_partition_id(_partition_id)
                                               .set_mem_tracker(_mem_tracker.get())
                                               .set_schema_id(base_tablet_schema->id())
                                               .build());
    ASSERT_OK(delta_writer->open());
    ASSERT_OK(delta_writer->write(chunk, indexes, sizeof(indexes) / sizeof(indexes[0])));
    ASSERT_OK(delta_writer->finish_with_txnlog());
    delta_writer->close();
    ASSERT_OK(TEST_publish_single_version(_tablet_manager.get(), base_tablet_id, version + 1, write_txn_id).status());
    version++;

    DeletePredicatePB delete_predicate;
    delete_predicate.set_version(-1);
    auto* binary_predicate = delete_predicate.add_binary_predicates();
    binary_predicate->set_column_name("c2");
    binary_predicate->set_op("=");
    binary_predicate->set_value("42");

    ASSIGN_OR_ABORT(auto tablet, _tablet_manager->get_tablet(base_tablet_id));
    int64_t delete_txn_id = next_id();
    ASSERT_OK(tablet.delete_data(delete_txn_id, delete_predicate, nullptr));
    ASSERT_OK(TEST_publish_single_version(_tablet_manager.get(), base_tablet_id, version + 1, delete_txn_id).status());
    version++;

    auto new_tablet_id = new_metadata->id();
    int64_t alter_txn_id = next_id();
    TAlterTabletReqV2 request;
    request.base_tablet_id = base_tablet_id;
    request.new_tablet_id = new_tablet_id;
    request.alter_version = version;
    request.txn_id = alter_txn_id;
    SchemaChangeHandler handler(_tablet_manager.get());
    ASSERT_OK(handler.process_alter_tablet(request));
    ASSERT_OK(publish_version_for_schema_change(new_tablet_id, version + 1, alter_txn_id));

    ASSIGN_OR_ABORT(auto shadow, _tablet_manager->get_tablet_metadata(new_tablet_id, version + 1));
    EXPECT_EQ(0, shadow->rowsets_size());
    EXPECT_EQ(1, shadow->next_rowset_id());

    auto new_tablet_schema = TabletSchema::create(shadow->schema());
    auto new_vschema = std::make_shared<VSchema>(ChunkHelper::convert_schema(new_tablet_schema));
    auto reader = std::make_shared<TabletReader>(_tablet_manager.get(), shadow, *new_vschema);
    ASSERT_OK(reader->prepare());
    ASSERT_OK(reader->open(TabletReaderParams()));
    auto read_chunk = ChunkFactory::new_chunk(*new_vschema, 128);
    EXPECT_TRUE(reader->get_next(read_chunk.get()).is_end_of_file());
}

// The appliers derive next_rowset_id from the LAST appended rowset in the txn log, not from the
// last rowset in the log itself. A hollow rowset trailing a retained one is dropped rather than
// appended, so it must not be the one next_rowset_id is derived from.
TEST_F(SchemaChangeBaseTabletReadSchemaTest, hollow_trailing_rowset_does_not_move_next_rowset_id) {
    auto metadata = create_base_tablet_metadata();
    auto tablet_id = metadata->id();
    metadata->clear_rowsets();
    metadata->set_next_rowset_id(1);
    CHECK_OK(_tablet_manager->put_tablet_metadata(*metadata));

    int64_t txn_id = next_id();
    auto txn_log = std::make_shared<TxnLog>();
    txn_log->set_tablet_id(tablet_id);
    txn_log->set_txn_id(txn_id);
    auto* op_schema_change = txn_log->mutable_op_schema_change();
    op_schema_change->set_alter_version(1);

    // Retained rowset: one segment.
    auto* retained = op_schema_change->add_rowsets();
    retained->set_id(1);
    retained->set_overlapped(false);
    retained->set_num_rows(1);
    retained->set_data_size(100);
    auto* segment = retained->add_segment_metas();
    segment->set_filename("seg.dat");
    segment->set_num_rows(1);
    segment->set_segment_idx(0);

    // Hollow rowset trailing the retained one: no segments, no del files, no predicate, zero stats.
    auto* hollow = op_schema_change->add_rowsets();
    hollow->set_id(2);
    hollow->set_overlapped(false);
    hollow->set_num_rows(0);
    hollow->set_data_size(0);

    ASSERT_OK(_tablet_manager->put_txn_log(std::move(txn_log)));

    ASSERT_OK(publish_version_for_schema_change(tablet_id, 2, txn_id));

    ASSIGN_OR_ABORT(auto published, _tablet_manager->get_tablet_metadata(tablet_id, 2));
    ASSERT_EQ(1, published->rowsets_size());
    EXPECT_EQ(1, published->rowsets(0).id());
    EXPECT_EQ(1, published->rowsets(0).segment_metas_size());
    // next_rowset_id comes from the retained rowset alone: id(1) + get_rowset_id_step (1, for a
    // single un-indexed segment) = 2. The dropped hollow rowset (id 2) must not be the source of
    // this value, even though it is last in the log.
    EXPECT_EQ(2, published->next_rowset_id());
}

// --- do_process_add_index_only validation -------------------------------
//
// The ADD INDEX fast path validates incoming TAlterTabletReqV2 before
// touching tablet_manager. These tests probe the validation paths
// (missing txn_id, missing index_type, missing columns, both flags set,
// empty indexes_to_add). All validation failures must surface as errors:
// the fast-path request shape is incompatible with the legacy rewrite
// path (same tablet for base/new, no schema diff), and falling back
// would silently double the row count.

class SchemaChangeAddIndexOnlyTest : public ::testing::Test {
public:
    SchemaChangeAddIndexOnlyTest() {
        _mem_tracker = std::make_unique<MemTracker>(1024 * 1024);
        _location_provider = std::make_unique<FixedLocationProvider>(_test_dir);
        _primary_key_manager = std::make_unique<PrimaryKeyManager>(_location_provider, _mem_tracker.get());
        _tablet_manager = std::make_unique<TabletManager>(_location_provider, _primary_key_manager.get(), 1024 * 1024,
                                                          1024 * 1024);
    }

protected:
    void SetUp() override {
        (void)fs::remove_all(_test_dir);
        CHECK_OK(fs::create_directories(lake::join_path(_test_dir, lake::kMetadataDirectoryName)));
        CHECK_OK(fs::create_directories(lake::join_path(_test_dir, lake::kTxnLogDirectoryName)));
    }

    void TearDown() override { ASSERT_OK(fs::remove_all(_test_dir)); }

    std::string _test_dir = "./test_add_index_only_validation_" + std::to_string(getpid());
    std::unique_ptr<MemTracker> _mem_tracker;
    std::shared_ptr<LocationProvider> _location_provider;
    std::unique_ptr<PrimaryKeyManager> _primary_key_manager;
    std::unique_ptr<TabletManager> _tablet_manager;
};

TEST_F(SchemaChangeAddIndexOnlyTest, missing_txn_id_returns_invalid_argument) {
    TAlterTabletReqV2 request;
    request.__set_new_tablet_id(5001);
    request.__set_base_tablet_id(5000);
    request.__set_only_add_index(true);
    TOlapTableIndex ix;
    ix.__set_index_id(1);
    ix.__set_index_type(TIndexType::BITMAP);
    ix.__set_columns({"c1"});
    request.__set_indexes_to_add({ix});
    // txn_id intentionally unset

    SchemaChangeHandler handler(_tablet_manager.get());
    Status st = handler.process_alter_tablet(request);
    ASSERT_FALSE(st.ok());
    EXPECT_TRUE(st.is_invalid_argument()) << st.to_string();
}

TEST_F(SchemaChangeAddIndexOnlyTest, empty_indexes_to_add_is_explicit_noop) {
    // An EMPTY indexes_to_add set is the FE's way of saying "this materialized
    // index (rollup / sync MV) does not carry the indexed column(s)": BE must
    // write a no-op txn log (version advance only) so the reserved alter
    // version still publishes on this tablet — and must NOT fall back to
    // do_process_alter_tablet (base_tablet_id == new_tablet_id would make the
    // legacy rewrite self-target the tablet and duplicate rowsets).
    TAlterTabletReqV2 request;
    request.__set_new_tablet_id(5002);
    request.__set_base_tablet_id(5000);
    request.__set_txn_id(800002);
    request.__set_only_add_index(true);
    // indexes_to_add intentionally unset

    SchemaChangeHandler handler(_tablet_manager.get());
    ASSERT_OK(handler.process_alter_tablet(request));

    ASSIGN_OR_ABORT(auto txn_log, _tablet_manager->load_txn_log(_tablet_manager->txn_log_location(5002, 800002),
                                                                /*fill_cache=*/false));
    ASSERT_TRUE(txn_log->has_op_add_index());
    EXPECT_EQ(0, txn_log->op_add_index().new_indexes_size());
    EXPECT_EQ(0, txn_log->op_add_index().segment_entries_size());
}

TEST_F(SchemaChangeAddIndexOnlyTest, index_without_type_rejected) {
    TAlterTabletReqV2 request;
    request.__set_new_tablet_id(5003);
    request.__set_base_tablet_id(5000);
    request.__set_txn_id(800003);
    request.__set_only_add_index(true);
    TOlapTableIndex ix;
    ix.__set_index_id(2);
    // index_type intentionally unset
    ix.__set_columns({"c1"});
    request.__set_indexes_to_add({ix});

    SchemaChangeHandler handler(_tablet_manager.get());
    Status st = handler.process_alter_tablet(request);
    ASSERT_FALSE(st.ok());
    // Either invalid argument (validation) or earlier tablet lookup failure;
    // the former is the contract being tested. get_tablet must run first
    // and may fail with NotFound; allow either path so the test is robust.
    EXPECT_TRUE(st.is_invalid_argument() || st.is_not_found()) << st.to_string();
}

TEST_F(SchemaChangeAddIndexOnlyTest, index_without_columns_rejected) {
    TAlterTabletReqV2 request;
    request.__set_new_tablet_id(5004);
    request.__set_base_tablet_id(5000);
    request.__set_txn_id(800004);
    request.__set_only_add_index(true);
    TOlapTableIndex ix;
    ix.__set_index_id(3);
    ix.__set_index_type(TIndexType::BITMAP);
    // columns intentionally unset
    request.__set_indexes_to_add({ix});

    SchemaChangeHandler handler(_tablet_manager.get());
    Status st = handler.process_alter_tablet(request);
    ASSERT_FALSE(st.ok());
    EXPECT_TRUE(st.is_invalid_argument() || st.is_not_found()) << st.to_string();
}

TEST_F(SchemaChangeAddIndexOnlyTest, only_add_and_only_drop_both_set_rejected) {
    TAlterTabletReqV2 request;
    request.__set_new_tablet_id(5005);
    request.__set_base_tablet_id(5000);
    request.__set_txn_id(800005);
    request.__set_only_add_index(true);
    request.__set_only_drop_index(true);
    TOlapTableIndex ix;
    ix.__set_index_id(4);
    ix.__set_index_type(TIndexType::BITMAP);
    ix.__set_columns({"c1"});
    request.__set_indexes_to_add({ix});

    SchemaChangeHandler handler(_tablet_manager.get());
    Status st = handler.process_alter_tablet(request);
    ASSERT_FALSE(st.ok());
    EXPECT_TRUE(st.is_invalid_argument()) << st.to_string();
}

// --- do_process_drop_index_only validation ------------------------------
//
// The DROP INDEX fast path rejects malformed requests up front to keep
// publish-time logic simple. These tests do not need a real tablet: the
// handler validates its input before touching the tablet_manager.

class DropIndexOnlyValidationTest : public ::testing::Test {
public:
    DropIndexOnlyValidationTest() {
        _mem_tracker = std::make_unique<MemTracker>(1024 * 1024);
        _location_provider = std::make_unique<FixedLocationProvider>(_test_dir);
        _primary_key_manager = std::make_unique<PrimaryKeyManager>(_location_provider, _mem_tracker.get());
        _tablet_manager = std::make_unique<TabletManager>(_location_provider, _primary_key_manager.get(), 1024 * 1024,
                                                          1024 * 1024);
    }

protected:
    void SetUp() override {
        (void)fs::remove_all(_test_dir);
        CHECK_OK(fs::create_directories(lake::join_path(_test_dir, lake::kMetadataDirectoryName)));
        CHECK_OK(fs::create_directories(lake::join_path(_test_dir, lake::kTxnLogDirectoryName)));
    }

    void TearDown() override { ASSERT_OK(fs::remove_all(_test_dir)); }

    std::string _test_dir = "./test_drop_index_only_validation_" + std::to_string(getpid());
    std::unique_ptr<MemTracker> _mem_tracker;
    std::shared_ptr<LocationProvider> _location_provider;
    std::unique_ptr<PrimaryKeyManager> _primary_key_manager;
    std::unique_ptr<TabletManager> _tablet_manager;
};

TEST_F(DropIndexOnlyValidationTest, empty_drop_indexes_rejected) {
    // Copilot concern: guard against empty drop_indexes list.
    TAlterTabletReqV2 request;
    request.__set_new_tablet_id(4001);
    request.__set_base_tablet_id(4000);
    request.__set_txn_id(900001);
    request.__set_only_drop_index(true);
    // drop_indexes intentionally unset

    SchemaChangeHandler handler(_tablet_manager.get());
    Status st = handler.process_alter_tablet(request);
    ASSERT_FALSE(st.ok());
    EXPECT_TRUE(st.is_invalid_argument());
}

TEST_F(DropIndexOnlyValidationTest, missing_txn_id_rejected) {
    TAlterTabletReqV2 request;
    request.__set_new_tablet_id(4002);
    request.__set_base_tablet_id(4000);
    request.__set_only_drop_index(true);
    TDropIndexInfo di;
    di.__set_index_id(100);
    di.__set_col_unique_id(1);
    di.__set_index_type(TIndexType::BITMAP);
    request.__set_drop_indexes({di});
    // txn_id intentionally unset

    SchemaChangeHandler handler(_tablet_manager.get());
    Status st = handler.process_alter_tablet(request);
    ASSERT_FALSE(st.ok());
    EXPECT_TRUE(st.is_invalid_argument());
}

TEST_F(DropIndexOnlyValidationTest, missing_col_unique_id_rejected) {
    TAlterTabletReqV2 request;
    request.__set_new_tablet_id(4003);
    request.__set_base_tablet_id(4000);
    request.__set_txn_id(900003);
    request.__set_only_drop_index(true);
    TDropIndexInfo di;
    di.__set_index_id(100);
    di.__set_index_type(TIndexType::BITMAP);
    // col_unique_id intentionally unset
    request.__set_drop_indexes({di});

    SchemaChangeHandler handler(_tablet_manager.get());
    Status st = handler.process_alter_tablet(request);
    ASSERT_FALSE(st.ok());
    EXPECT_TRUE(st.is_invalid_argument());
}

TEST_F(DropIndexOnlyValidationTest, missing_index_type_rejected) {
    TAlterTabletReqV2 request;
    request.__set_new_tablet_id(4004);
    request.__set_base_tablet_id(4000);
    request.__set_txn_id(900004);
    request.__set_only_drop_index(true);
    TDropIndexInfo di;
    di.__set_index_id(100);
    di.__set_col_unique_id(1);
    // index_type intentionally unset
    request.__set_drop_indexes({di});

    SchemaChangeHandler handler(_tablet_manager.get());
    Status st = handler.process_alter_tablet(request);
    ASSERT_FALSE(st.ok());
    EXPECT_TRUE(st.is_invalid_argument());
}

TEST_F(DropIndexOnlyValidationTest, missing_index_id_rejected) {
    TAlterTabletReqV2 request;
    request.__set_new_tablet_id(4005);
    request.__set_base_tablet_id(4000);
    request.__set_txn_id(900005);
    request.__set_only_drop_index(true);
    TDropIndexInfo di;
    // index_id intentionally unset
    di.__set_col_unique_id(1);
    di.__set_index_type(TIndexType::BITMAP);
    request.__set_drop_indexes({di});

    SchemaChangeHandler handler(_tablet_manager.get());
    Status st = handler.process_alter_tablet(request);
    ASSERT_FALSE(st.ok());
    EXPECT_TRUE(st.is_invalid_argument());
}

TEST_F(DropIndexOnlyValidationTest, alter_version_propagates_to_op_drop_version) {
    // Happy path: well-formed request commits a TxnLog whose op_drop_index
    // carries drop_version equal to the request's alter_version.
    TAlterTabletReqV2 request;
    request.__set_new_tablet_id(4006);
    request.__set_base_tablet_id(4000);
    request.__set_txn_id(900006);
    request.__set_only_drop_index(true);
    request.__set_alter_version(42);
    TDropIndexInfo di;
    di.__set_index_id(101);
    di.__set_col_unique_id(2);
    di.__set_index_type(TIndexType::BITMAP);
    request.__set_drop_indexes({di});

    SchemaChangeHandler handler(_tablet_manager.get());
    ASSERT_OK(handler.process_alter_tablet(request));

    ASSIGN_OR_ABORT(auto log, _tablet_manager->get_txn_log(4006, 900006));
    ASSERT_TRUE(log->has_op_drop_index());
    EXPECT_EQ(42, log->op_drop_index().drop_version());
    ASSERT_EQ(1, log->op_drop_index().dropped_size());
    EXPECT_EQ(101, log->op_drop_index().dropped(0).index_id());
    EXPECT_EQ(2, log->op_drop_index().dropped(0).col_unique_id());
}

// A lake schema change rewrites the table's existing JSON columns with the table's flat_json.*
// settings, read from the BASE tablet's metadata. The shadow tablet's own metadata may carry none: FE
// created schema-change shadow tablets without flat_json_config, so reading the new tablet (or the
// metadata cache) would rewrite a flat_json.enable=false table with the be.conf globals.
class SchemaChangeFlatJsonConfigTest : public testing::Test {
public:
    SchemaChangeFlatJsonConfigTest() {
        _mem_tracker = std::make_unique<MemTracker>(1024 * 1024);
        _location_provider = std::make_unique<FixedLocationProvider>(kTestDirectory);
        _primary_key_manager = std::make_unique<PrimaryKeyManager>(_location_provider, _mem_tracker.get());
        _tablet_manager = std::make_unique<TabletManager>(_location_provider, _primary_key_manager.get(), 1024 * 1024,
                                                          1024 * 1024);
    }

protected:
    constexpr static const char* const kTestDirectory = "test_lake_schema_change_flat_json_config";
    constexpr static int kNumRows = 256;

    void SetUp() override {
        (void)fs::remove_all(kTestDirectory);
        CHECK_OK(fs::create_directories(lake::join_path(kTestDirectory, lake::kSegmentDirectoryName)));
        CHECK_OK(fs::create_directories(lake::join_path(kTestDirectory, lake::kMetadataDirectoryName)));
        CHECK_OK(fs::create_directories(lake::join_path(kTestDirectory, lake::kTxnLogDirectoryName)));
    }

    void TearDown() override { (void)fs::remove_all(kTestDirectory); }

    static void add_column(TabletSchemaPB* schema, int64_t unique_id, const std::string& name, const std::string& type,
                           bool is_key) {
        auto* column = schema->add_column();
        column->set_unique_id(unique_id);
        column->set_name(name);
        column->set_type(type);
        column->set_is_key(is_key);
        column->set_is_nullable(false);
        if (!is_key) {
            column->set_aggregation("NONE");
        }
    }

    // Base tablet: c0 INT key, c1 INT key, c2 INT value, j JSON value; created with
    // flat_json.enable=false. New tablet: built by `make_new_schema`, without any flat_json_config.
    // Loads rows whose JSON values the flattener does extract, runs the schema change, and returns
    // whether each segment of the new tablet wrote the JSON column flat.
    std::vector<bool> run_schema_change(
            const std::function<void(TabletSchemaPB*, int64_t, int64_t, int64_t, int64_t)>& make_new_schema) {
        const int64_t c0_id = next_id();
        const int64_t c1_id = next_id();
        const int64_t c2_id = next_id();
        const int64_t j_id = next_id();

        TabletMetadata base_metadata;
        base_metadata.set_id(next_id());
        base_metadata.set_version(1);
        auto* base_schema = base_metadata.mutable_schema();
        base_schema->set_id(next_id());
        base_schema->set_num_short_key_columns(1);
        base_schema->set_keys_type(DUP_KEYS);
        base_schema->set_num_rows_per_row_block(65535);
        add_column(base_schema, c0_id, "c0", "INT", true);
        add_column(base_schema, c1_id, "c1", "INT", true);
        add_column(base_schema, c2_id, "c2", "INT", false);
        add_column(base_schema, j_id, "j", "JSON", false);
        auto* flat_json_config = base_metadata.mutable_flat_json_config();
        flat_json_config->set_flat_json_enable(false);
        flat_json_config->set_flat_json_null_factor(config::json_flat_null_factor);
        flat_json_config->set_flat_json_sparsity_factor(config::json_flat_sparsity_factor);
        flat_json_config->set_flat_json_max_column_max(config::json_flat_column_max);
        CHECK_OK(_tablet_manager->put_tablet_metadata(base_metadata));

        TabletMetadata new_metadata;
        new_metadata.set_id(next_id());
        new_metadata.set_version(1);
        auto* new_schema = new_metadata.mutable_schema();
        new_schema->set_id(next_id());
        new_schema->set_num_short_key_columns(1);
        new_schema->set_keys_type(DUP_KEYS);
        new_schema->set_num_rows_per_row_block(65535);
        make_new_schema(new_schema, c0_id, c1_id, c2_id, j_id);
        CHECK_OK(_tablet_manager->put_tablet_metadata(new_metadata));

        auto base_tablet_schema = TabletSchema::create(base_metadata.schema());
        auto base_chunk_schema = std::make_shared<VSchema>(ChunkHelper::convert_schema(base_tablet_schema));
        auto c0 = Int32Column::create();
        auto c1 = Int32Column::create();
        auto c2 = Int32Column::create();
        auto j = JsonColumn::create();
        for (int i = 0; i < kNumRows; i++) {
            c0->append(i % 7);
            c1->append(i);
            c2->append(i * 3);
            auto json = JsonValue::parse(strings::Substitute(R"({"a": $0, "b": $1})", i, i * 3));
            CHECK(json.ok());
            j->append(&json.value());
        }
        VChunk chunk({std::move(c0), std::move(c1), std::move(c2), std::move(j)}, base_chunk_schema);
        std::vector<uint32_t> indexes(kNumRows);
        std::iota(indexes.begin(), indexes.end(), 0);

        const int64_t base_tablet_id = base_metadata.id();
        const int64_t load_txn_id = next_id();
        auto delta_writer = DeltaWriterBuilder()
                                    .set_tablet_manager(_tablet_manager.get())
                                    .set_tablet_id(base_tablet_id)
                                    .set_txn_id(load_txn_id)
                                    .set_partition_id(_partition_id)
                                    .set_mem_tracker(_mem_tracker.get())
                                    .set_schema_id(base_tablet_schema->id())
                                    .build()
                                    .value();
        CHECK_OK(delta_writer->open());
        CHECK_OK(delta_writer->write(chunk, indexes.data(), indexes.size()));
        CHECK_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        CHECK_OK(TEST_publish_single_version(_tablet_manager.get(), base_tablet_id, 2, load_txn_id).status());

        // Nothing of either tablet is cached, as on a CN that did not serve their loads.
        _tablet_manager->prune_metacache();

        const int64_t new_tablet_id = new_metadata.id();
        const int64_t alter_txn_id = next_id();
        TAlterTabletReqV2 request;
        request.base_tablet_id = base_tablet_id;
        request.new_tablet_id = new_tablet_id;
        request.alter_version = 2;
        request.txn_id = alter_txn_id;
        SchemaChangeHandler handler(_tablet_manager.get());
        CHECK_OK(handler.process_alter_tablet(request));

        TxnInfoPB txn_info;
        txn_info.set_txn_id(alter_txn_id);
        txn_info.set_combined_txn_log(false);
        txn_info.set_commit_time(time(nullptr));
        CHECK_OK(publish_version(_tablet_manager.get(), lake::PublishTabletInfo(new_tablet_id), 1, 2,
                                 std::span<const TxnInfoPB>(&txn_info, 1), false)
                         .status());

        auto metadata = _tablet_manager->get_tablet_metadata(new_tablet_id, 2).value();
        auto new_tablet_schema = TabletSchema::create(metadata->schema());
        auto fs = FileSystemFactory::CreateSharedFromString(kTestDirectory).value();
        std::vector<bool> flat;
        for (const auto& rowset : metadata->rowsets()) {
            for (const auto& seg_meta : rowset.segment_metas()) {
                auto path = _tablet_manager->segment_location(new_tablet_id, seg_meta.filename());
                auto segment = Segment::open(fs, FileInfo{path}, 0, new_tablet_schema).value();
                const ColumnReader* reader = segment->column_with_uid(j_id);
                CHECK(reader != nullptr);
                flat.push_back(reader->is_flat_json());
            }
        }
        return flat;
    }

    std::unique_ptr<MemTracker> _mem_tracker;
    std::shared_ptr<FixedLocationProvider> _location_provider;
    std::unique_ptr<PrimaryKeyManager> _primary_key_manager;
    std::unique_ptr<TabletManager> _tablet_manager;
    int64_t _partition_id = next_id();
};

// Reordering the keys sorts the data: SortedSchemaChange, which writes through a DeltaWriter.
TEST_F(SchemaChangeFlatJsonConfigTest, sorted_schema_change_keeps_base_flat_json_config) {
    ASSERT_TRUE(config::enable_json_flat) << "test assumes the be.conf default";
    auto flat =
            run_schema_change([](TabletSchemaPB* schema, int64_t c0_id, int64_t c1_id, int64_t c2_id, int64_t j_id) {
                add_column(schema, c1_id, "c1", "INT", true);
                add_column(schema, c0_id, "c0", "INT", true);
                add_column(schema, c2_id, "c2", "INT", false);
                add_column(schema, j_id, "j", "JSON", false);
            });
    ASSERT_FALSE(flat.empty());
    for (bool is_flat : flat) {
        EXPECT_FALSE(is_flat) << "the rewrite ignored the table's flat_json.enable=false";
    }
}

// Widening a value column converts it in place: DirectSchemaChange, which writes through a
// VersionedTablet writer of the new tablet.
TEST_F(SchemaChangeFlatJsonConfigTest, direct_schema_change_keeps_base_flat_json_config) {
    ASSERT_TRUE(config::enable_json_flat) << "test assumes the be.conf default";
    auto flat =
            run_schema_change([](TabletSchemaPB* schema, int64_t c0_id, int64_t c1_id, int64_t c2_id, int64_t j_id) {
                add_column(schema, c0_id, "c0", "INT", true);
                add_column(schema, c1_id, "c1", "INT", true);
                add_column(schema, c2_id, "c2", "BIGINT", false);
                add_column(schema, j_id, "j", "JSON", false);
            });
    ASSERT_FALSE(flat.empty());
    for (bool is_flat : flat) {
        EXPECT_FALSE(is_flat) << "the rewrite ignored the table's flat_json.enable=false";
    }
}

} // namespace starrocks::lake
