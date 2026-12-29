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

#include "storage/replication_txn_manager.h"

#include <gtest/gtest.h>

#include <set>
#include <vector>

#include "base/testutil/assert.h"
#include "base/uuid/uuid_generator.h"
#include "column/chunk_factory.h"
#include "common/config_storage_fwd.h"
#include "common/storage_define.h"
#include "common/system/master_info.h"
#include "fs/fs.h"
#include "fs/fs_util.h"
#include "gen_cpp/AgentService_types.h"
#include "storage/chunk_helper.h"
#include "storage/data_dir.h"
#include "storage/rowset/rowset_factory.h"
#include "storage/rowset/rowset_options.h"
#include "storage/rowset/rowset_writer.h"
#include "storage/rowset/rowset_writer_context.h"
#include "storage/rowset/segment.h"
#include "storage/snapshot_manager.h"
#include "storage/tablet_manager.h"
#include "testutil/exprs_test_helper.h"
#include "testutil/local_snapshot_client.h"

namespace starrocks {

class ReplicationTxnManagerTest : public testing::TestWithParam<TKeysType::type> {
public:
    ReplicationTxnManagerTest() = default;
    ~ReplicationTxnManagerTest() override = default;
    void SetUp() override {
        // The private manager still writes transaction files in the store owned by the engine.
        ASSERT_FALSE(StorageEngine::instance()->replication_txn_manager()->has_txn(_transaction_id));
        for (auto* store : StorageEngine::instance()->get_stores()) {
            auto path = store->get_replication_path() + "/" + std::to_string(_transaction_id);
            ASSERT_FALSE(fs::path_exist(path)) << path;
            _txn_dirs.push_back(path);
        }
        ASSERT_EQ(nullptr, StorageEngine::instance()->tablet_manager()->get_tablet(_tablet_id, false));
        ASSERT_EQ(nullptr, StorageEngine::instance()->tablet_manager()->get_tablet(_src_tablet_id, false));
        if (GetParam() != TKeysType::type::PRIMARY_KEYS) {
            create_tablet(_tablet_id, _version, _schema_hash);
            create_tablet(_src_tablet_id, _src_version, _schema_hash);
        } else {
            auto tablet = create_tablet(_tablet_id, 1, _schema_hash);
            auto src_tablet = create_tablet(_src_tablet_id, 1, _schema_hash);

            std::vector<int64_t> keys{0, 1, 2, 3, 4, 5, 6, 7, 8, 9};
            for (int i = 2; i <= _version; i++) {
                ASSERT_TRUE(tablet->rowset_commit(i, create_rowset(tablet, keys)).ok());
            }
            for (int i = 2; i <= _src_version; i++) {
                ASSERT_TRUE(src_tablet->rowset_commit(i, create_rowset(src_tablet, keys)).ok());
            }
        }
    }

    void TearDown() override {
        if (_manager.has_txn(_transaction_id)) {
            _manager.clear_txn(_transaction_id);
        }
        EXPECT_FALSE(_manager.has_txn(_transaction_id));
        for (const auto& path : _txn_dirs) {
            EXPECT_FALSE(fs::path_exist(path)) << path;
        }
        for (const auto& path : _snapshot_paths) {
            if (fs::path_exist(path)) {
                EXPECT_OK(SnapshotManager::instance()->release_snapshot(path));
                EXPECT_FALSE(fs::path_exist(path));
            }
        }
        auto* manager = StorageEngine::instance()->tablet_manager();
        for (auto id : _created_tablets) {
            auto status = manager->drop_tablet(id, kDeleteFiles);
            EXPECT_TRUE(status.ok()) << status;
            if (status.ok()) {
                status = manager->delete_shutdown_tablet(id);
                EXPECT_TRUE(status.ok()) << status;
            }
        }
        // The storage root and its spill directory belong to the test environment.
        EXPECT_TRUE(fs::path_exist(config::storage_root_path));
    }

    Status remote_snapshot(const TRemoteSnapshotRequest& request, TSnapshotInfo* info) {
        auto status = _manager.remote_snapshot(request, info);
        if (status.ok() && !info->snapshot_path.empty()) {
            _snapshot_paths.insert(info->snapshot_path);
        }
        return status;
    }

    TabletSharedPtr create_tablet(int64_t tablet_id, int64_t version, int32_t schema_hash,
                                  bool multi_column_key = false) {
        TCreateTabletReq request;
        request.tablet_id = tablet_id;
        request.__set_version(version);
        request.__set_version_hash(0);
        request.tablet_schema.__set_id(GetParam() + 1);
        request.tablet_schema.schema_hash = schema_hash;
        request.tablet_schema.short_key_column_count = 1;
        request.tablet_schema.keys_type = GetParam();
        request.tablet_schema.storage_type = TStorageType::COLUMN;

        if (multi_column_key) {
            TColumn pk1;
            pk1.column_name = "pk1_bigint";
            pk1.__set_is_key(true);
            pk1.__set_type_desc(ExprsTestHelper::BigIntTTypeDesc);
            request.tablet_schema.columns.push_back(pk1);
            TColumn pk2;
            pk2.column_name = "pk2_varchar";
            pk2.__set_is_key(true);
            pk2.__set_type_desc(ExprsTestHelper::create_scalar_type_desc(TPrimitiveType::VARCHAR, 128));
            pk2.__set_index_len(0);
            request.tablet_schema.columns.push_back(pk2);
            TColumn pk3;
            pk3.column_name = "pk3_int";
            pk3.__set_is_key(true);
            pk3.__set_type_desc(ExprsTestHelper::IntTTypeDesc);
            request.tablet_schema.columns.push_back(pk3);
        } else {
            TColumn k1;
            k1.column_name = "pk";
            k1.__set_is_key(true);
            k1.__set_type_desc(ExprsTestHelper::BigIntTTypeDesc);
            request.tablet_schema.columns.push_back(k1);
        }

        TColumn k2;
        k2.column_name = "v1";
        k2.__set_is_key(false);
        k2.__set_type_desc(ExprsTestHelper::SmallIntTTypeDesc);
        request.tablet_schema.columns.push_back(k2);

        TColumn k3;
        k3.column_name = "v2";
        k3.__set_is_key(false);
        k3.__set_type_desc(ExprsTestHelper::IntTTypeDesc);
        request.tablet_schema.columns.push_back(k3);
        auto st = StorageEngine::instance()->create_tablet(request);
        CHECK(st.ok()) << st.to_string();
        _created_tablets.push_back(tablet_id);
        return StorageEngine::instance()->tablet_manager()->get_tablet(tablet_id, false);
    }

    RowsetSharedPtr create_rowset(const TabletSharedPtr& tablet, const vector<int64_t>& keys,
                                  Column* one_delete = nullptr, bool empty = false, bool has_merge_condition = false) {
        RowsetWriterContext writer_context;
        RowsetId rowset_id = StorageEngine::instance()->next_rowset_id();
        writer_context.rowset_id = rowset_id;
        writer_context.tablet_id = tablet->tablet_id();
        writer_context.tablet_schema_hash = tablet->schema_hash();
        writer_context.partition_id = 0;
        writer_context.rowset_path_prefix = tablet->schema_hash_path();
        writer_context.rowset_state = COMMITTED;
        writer_context.tablet_schema = tablet->thread_safe_get_tablet_schema();
        writer_context.version.first = 0;
        writer_context.version.second = 0;
        writer_context.segments_overlap = NONOVERLAPPING;
        if (has_merge_condition) {
            writer_context.merge_condition = "v2";
        }
        std::unique_ptr<RowsetWriter> writer;
        EXPECT_TRUE(RowsetFactory::create_rowset_writer(writer_context, &writer).ok());
        if (empty) {
            return *writer->build();
        }
        auto schema = ChunkHelper::convert_schema(tablet->thread_safe_get_tablet_schema());
        auto chunk = ChunkFactory::new_chunk(schema, keys.size());
        auto cols = chunk->columns();
        for (int64_t key : keys) {
            if (schema.num_key_fields() == 1) {
                cols[0]->as_mutable_ptr()->append_datum(Datum(key));
            } else {
                cols[0]->as_mutable_ptr()->append_datum(Datum(key));
                string v = fmt::to_string(key * 234234342345);
                cols[1]->as_mutable_ptr()->append_datum(Datum(Slice(v)));
                cols[2]->as_mutable_ptr()->append_datum(Datum((int32_t)key));
            }
            int vcol_start = schema.num_key_fields();
            cols[vcol_start]->as_mutable_ptr()->append_datum(Datum((int16_t)(key % 100 + 1)));
            if (cols[vcol_start + 1]->is_binary()) {
                string v = fmt::to_string(key % 1000 + 2);
                cols[vcol_start + 1]->as_mutable_ptr()->append_datum(Datum(Slice(v)));
            } else {
                cols[vcol_start + 1]->as_mutable_ptr()->append_datum(Datum((int32_t)(key % 1000 + 2)));
            }
        }
        if (one_delete == nullptr && !keys.empty()) {
            CHECK_OK(writer->flush_chunk(*chunk));
        } else if (one_delete == nullptr) {
            CHECK_OK(writer->flush());
        } else if (one_delete != nullptr) {
            CHECK_OK(writer->flush_chunk_with_deletes(*chunk, *one_delete));
        }
        return *writer->build();
    }

protected:
    int64_t _transaction_id = 200;
    int64_t _table_id = 20001;
    int64_t _partition_id = 20002;
    int64_t _tablet_id = 20003;
    int64_t _src_tablet_id = 20004;
    int32_t _schema_hash = 368169781;
    int64_t _version = 2;
    int64_t _src_version = 10;
    std::vector<int64_t> _created_tablets;
    ReplicationTxnManager _manager{local_snapshot_client_for_test()};
    std::vector<std::string> _txn_dirs;
    std::set<std::string> _snapshot_paths;
};

TEST_P(ReplicationTxnManagerTest, test_remote_snapshot_no_missing_versions) {
    TRemoteSnapshotRequest remote_snapshot_request;
    remote_snapshot_request.__set_transaction_id(_transaction_id);
    remote_snapshot_request.__set_table_id(_table_id);
    remote_snapshot_request.__set_partition_id(_partition_id);
    remote_snapshot_request.__set_tablet_id(_tablet_id);
    remote_snapshot_request.__set_tablet_type(TTabletType::TABLET_TYPE_DISK);
    remote_snapshot_request.__set_schema_hash(_schema_hash);
    remote_snapshot_request.__set_visible_version(_version);
    remote_snapshot_request.__set_src_token(get_master_token());
    remote_snapshot_request.__set_src_tablet_id(_src_tablet_id);
    remote_snapshot_request.__set_src_tablet_type(TTabletType::TABLET_TYPE_DISK);
    remote_snapshot_request.__set_src_schema_hash(_schema_hash);
    remote_snapshot_request.__set_src_visible_version(_version);
    remote_snapshot_request.__set_src_backends({local_snapshot_backend_for_test()});

    TSnapshotInfo remote_snapshot_info;
    Status status = remote_snapshot(remote_snapshot_request, &remote_snapshot_info);
    EXPECT_FALSE(status.ok()) << status;

    _manager.clear_txn(_transaction_id);

    _manager.clear_expired_snapshots();
}

TEST_P(ReplicationTxnManagerTest, test_remote_snapshot_no_versions) {
    TRemoteSnapshotRequest remote_snapshot_request;
    remote_snapshot_request.__set_transaction_id(_transaction_id);
    remote_snapshot_request.__set_table_id(_table_id);
    remote_snapshot_request.__set_partition_id(_partition_id);
    remote_snapshot_request.__set_tablet_id(_tablet_id);
    remote_snapshot_request.__set_tablet_type(TTabletType::TABLET_TYPE_DISK);
    remote_snapshot_request.__set_schema_hash(_schema_hash);
    remote_snapshot_request.__set_visible_version(_version);
    remote_snapshot_request.__set_src_token(get_master_token());
    remote_snapshot_request.__set_src_tablet_id(_src_tablet_id);
    remote_snapshot_request.__set_src_tablet_type(TTabletType::TABLET_TYPE_DISK);
    remote_snapshot_request.__set_src_schema_hash(_schema_hash);
    remote_snapshot_request.__set_src_visible_version(_src_version + 1);
    remote_snapshot_request.__set_src_backends({local_snapshot_backend_for_test()});

    TSnapshotInfo remote_snapshot_info;
    Status status = remote_snapshot(remote_snapshot_request, &remote_snapshot_info);
    EXPECT_FALSE(status.ok()) << status;

    _manager.clear_txn(_transaction_id);

    _manager.clear_expired_snapshots();
}

TEST_P(ReplicationTxnManagerTest, test_replicate_snapshot_failed) {
    TRemoteSnapshotRequest remote_snapshot_request;
    remote_snapshot_request.__set_transaction_id(_transaction_id);
    remote_snapshot_request.__set_table_id(_table_id);
    remote_snapshot_request.__set_partition_id(_partition_id);
    remote_snapshot_request.__set_tablet_id(_tablet_id);
    remote_snapshot_request.__set_tablet_type(TTabletType::TABLET_TYPE_DISK);
    remote_snapshot_request.__set_schema_hash(_schema_hash);
    remote_snapshot_request.__set_visible_version(_version);
    remote_snapshot_request.__set_src_token(get_master_token());
    remote_snapshot_request.__set_src_tablet_id(_src_tablet_id);
    remote_snapshot_request.__set_src_tablet_type(TTabletType::TABLET_TYPE_DISK);
    remote_snapshot_request.__set_src_schema_hash(_schema_hash);
    remote_snapshot_request.__set_src_visible_version(_src_version);
    remote_snapshot_request.__set_src_backends({local_snapshot_backend_for_test()});

    TSnapshotInfo remote_snapshot_info;
    Status status = remote_snapshot(remote_snapshot_request, &remote_snapshot_info);
    EXPECT_TRUE(status.ok()) << status;

    status = remote_snapshot(remote_snapshot_request, &remote_snapshot_info);
    EXPECT_TRUE(status.ok()) << status;

    TReplicateSnapshotRequest replicate_snapshot_request;
    replicate_snapshot_request.__set_transaction_id(_transaction_id);
    replicate_snapshot_request.__set_table_id(_table_id);
    replicate_snapshot_request.__set_partition_id(_partition_id);
    replicate_snapshot_request.__set_tablet_id(_tablet_id);
    replicate_snapshot_request.__set_tablet_type(TTabletType::TABLET_TYPE_DISK);
    replicate_snapshot_request.__set_schema_hash(_schema_hash);
    replicate_snapshot_request.__set_visible_version(_version);
    replicate_snapshot_request.__set_src_token(get_master_token());
    replicate_snapshot_request.__set_src_tablet_id(_src_tablet_id);
    replicate_snapshot_request.__set_src_tablet_type(TTabletType::TABLET_TYPE_DISK);
    replicate_snapshot_request.__set_src_schema_hash(_schema_hash + 1);
    replicate_snapshot_request.__set_src_visible_version(_src_version);
    replicate_snapshot_request.__set_src_snapshot_infos({remote_snapshot_info});

    status = _manager.replicate_snapshot(replicate_snapshot_request);
    EXPECT_FALSE(status.ok()) << status;

    _manager.clear_txn(_transaction_id);

    _manager.clear_expired_snapshots();
}

TEST_P(ReplicationTxnManagerTest, test_publish_failed) {
    TRemoteSnapshotRequest remote_snapshot_request;
    remote_snapshot_request.__set_transaction_id(_transaction_id);
    remote_snapshot_request.__set_table_id(_table_id);
    remote_snapshot_request.__set_partition_id(_partition_id);
    remote_snapshot_request.__set_tablet_id(_tablet_id);
    remote_snapshot_request.__set_tablet_type(TTabletType::TABLET_TYPE_DISK);
    remote_snapshot_request.__set_schema_hash(_schema_hash);
    remote_snapshot_request.__set_visible_version(_version);
    remote_snapshot_request.__set_src_token(get_master_token());
    remote_snapshot_request.__set_src_tablet_id(_src_tablet_id);
    remote_snapshot_request.__set_src_tablet_type(TTabletType::TABLET_TYPE_DISK);
    remote_snapshot_request.__set_src_schema_hash(_schema_hash);
    remote_snapshot_request.__set_src_visible_version(_src_version);
    remote_snapshot_request.__set_src_backends({local_snapshot_backend_for_test()});

    TSnapshotInfo remote_snapshot_info;
    Status status = remote_snapshot(remote_snapshot_request, &remote_snapshot_info);
    EXPECT_TRUE(status.ok()) << status;

    TabletSharedPtr tablet_ptr = StorageEngine::instance()->tablet_manager()->get_tablet(_tablet_id);
    EXPECT_TRUE(tablet_ptr != nullptr);

    status = _manager.publish_txn(_transaction_id, _partition_id, tablet_ptr, _src_version);
    EXPECT_TRUE(!status.ok()) << status;

    _manager.clear_txn(_transaction_id);

    _manager.clear_expired_snapshots();
}

TEST_P(ReplicationTxnManagerTest, test_run_normal) {
    TRemoteSnapshotRequest remote_snapshot_request;
    remote_snapshot_request.__set_transaction_id(_transaction_id);
    remote_snapshot_request.__set_table_id(_table_id);
    remote_snapshot_request.__set_partition_id(_partition_id);
    remote_snapshot_request.__set_tablet_id(_tablet_id);
    remote_snapshot_request.__set_tablet_type(TTabletType::TABLET_TYPE_DISK);
    remote_snapshot_request.__set_schema_hash(_schema_hash);
    remote_snapshot_request.__set_visible_version(_version);
    remote_snapshot_request.__set_src_token(get_master_token());
    remote_snapshot_request.__set_src_tablet_id(_src_tablet_id);
    remote_snapshot_request.__set_src_tablet_type(TTabletType::TABLET_TYPE_DISK);
    remote_snapshot_request.__set_src_schema_hash(_schema_hash);
    remote_snapshot_request.__set_src_visible_version(_src_version);
    remote_snapshot_request.__set_src_backends({local_snapshot_backend_for_test()});

    TSnapshotInfo remote_snapshot_info;
    Status status = remote_snapshot(remote_snapshot_request, &remote_snapshot_info);
    EXPECT_TRUE(status.ok()) << status;

    TReplicateSnapshotRequest replicate_snapshot_request;
    replicate_snapshot_request.__set_transaction_id(_transaction_id);
    replicate_snapshot_request.__set_table_id(_table_id);
    replicate_snapshot_request.__set_partition_id(_partition_id);
    replicate_snapshot_request.__set_tablet_id(_tablet_id);
    replicate_snapshot_request.__set_tablet_type(TTabletType::TABLET_TYPE_DISK);
    replicate_snapshot_request.__set_schema_hash(_schema_hash);
    replicate_snapshot_request.__set_visible_version(_version);
    replicate_snapshot_request.__set_src_token(get_master_token());
    replicate_snapshot_request.__set_src_tablet_id(_src_tablet_id);
    replicate_snapshot_request.__set_src_tablet_type(TTabletType::TABLET_TYPE_DISK);
    replicate_snapshot_request.__set_src_schema_hash(_schema_hash);
    replicate_snapshot_request.__set_src_visible_version(_src_version);
    replicate_snapshot_request.__set_src_snapshot_infos({remote_snapshot_info});

    status = _manager.replicate_snapshot(replicate_snapshot_request);
    EXPECT_TRUE(status.ok()) << status;

    status = _manager.replicate_snapshot(replicate_snapshot_request);
    EXPECT_TRUE(status.ok()) << status;

    TabletSharedPtr tablet_ptr = StorageEngine::instance()->tablet_manager()->get_tablet(_tablet_id);
    EXPECT_TRUE(tablet_ptr != nullptr);

    status = _manager.publish_txn(_transaction_id, _partition_id, tablet_ptr, _src_version);
    EXPECT_TRUE(status.ok()) << status;

    status = _manager.publish_txn(_transaction_id, _partition_id, tablet_ptr, _src_version);
    EXPECT_TRUE(status.ok()) << status;

    EXPECT_EQ(_src_version, tablet_ptr->max_version().second);

    _manager.clear_txn(_transaction_id);

    _manager.clear_expired_snapshots();
}

INSTANTIATE_TEST_SUITE_P(ReplicationTxnManagerTest, ReplicationTxnManagerTest,
                         testing::Values(TKeysType::type::AGG_KEYS, TKeysType::type::PRIMARY_KEYS));

} // namespace starrocks
