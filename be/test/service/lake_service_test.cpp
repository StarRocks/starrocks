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

#include "service/service_be/lake_service.h"

#include <brpc/controller.h>
#include <brpc/server.h>
#include <butil/endpoint.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "base/bthreads/util.h"
#include "base/concurrency/await.h"
#include "base/concurrency/countdown_latch.h"
#include "base/testutil/assert.h"
#include "base/testutil/id_generator.h"
#include "base/testutil/sync_point.h"
#include "base/utility/defer_op.h"
#include "column/array_column.h"
#include "column/chunk.h"
#include "column/chunk_factory.h"
#include "column/fixed_length_column.h"
#include "column/nullable_column.h"
#include "common/config_lake_fwd.h"
#include "common/thread/threadpool.h"
#include "data_workflows/load/tablet_writer/load_channel_mgr.h"
#include "exec/exec_env.h"
#include "fs/fs_util.h"
#include "gutil/strings/util.h"
#include "gutil/walltime.h"
#include "platform/platform_env.h"
#include "runtime/runtime_env.h"
#include "service/brpc_service_test_util.h"
#include "storage/chunk_helper.h"
#include "storage/del_vector.h"
#include "storage/lake/compaction_result_manager.h"
#include "storage/lake/filenames.h"
#include "storage/lake/fixed_location_provider.h"
#include "storage/lake/join_path.h"
#include "storage/lake/lake_compaction_manager.h"
#include "storage/lake/meta_file.h"
#include "storage/lake/metacache.h"
#include "storage/lake/schema_change.h"
#include "storage/lake/scoped_local_disk_cache.h"
#include "storage/lake/tablet_manager.h"
#include "storage/lake/tablet_metadata.h"
#include "storage/lake/tablet_reshard_helper.h"
#include "storage/lake/test_util.h"
#include "storage/lake/txn_log.h"
#include "storage/protobuf_file.h"
#include "storage/rowset/segment_writer.h"
#include "storage/storage_env.h"
#include "storage/variant_tuple.h"

namespace starrocks {

class MockLakeServiceImpl : public starrocks::LakeService {
public:
    MOCK_METHOD4(publish_version, void(::google::protobuf::RpcController*, const ::starrocks::PublishVersionRequest*,
                                       ::starrocks::PublishVersionResponse*, ::google::protobuf::Closure* done));
    MOCK_METHOD4(compact, void(::google::protobuf::RpcController*, const ::starrocks::CompactRequest*,
                               ::starrocks::CompactResponse*, ::google::protobuf::Closure* done));
};
using ::testing::_;
using ::testing::Invoke;
using ::testing::Return;

class LakeServiceTest : public testing::Test {
public:
    LakeServiceTest()
            : _tablet_id(next_id()),
              _partition_id(next_id()),
              _location_provider(std::make_shared<lake::FixedLocationProvider>(kRootLocation)),
              _tablet_mgr(StorageEnv::GetInstance()->lake_tablet_manager()),
              _load_channel_mgr(std::make_unique<LoadChannelMgr>(_tablet_mgr,
                                                                 RuntimeEnv::GetInstance()->diagnose_daemon(),
                                                                 PlatformEnv::GetInstance()->brpc_stub_cache())),
              _lake_service(ExecEnv::GetInstance(), StorageEnv::GetInstance()->lake_tablet_manager(),
                            _load_channel_mgr.get()) {
        CHECK_OK(_load_channel_mgr->init(RuntimeEnv::GetInstance()->load_mem_tracker()));
        _backup_location_provider = _tablet_mgr->TEST_set_location_provider(_location_provider);
        FileSystem::Default()->create_dir_recursive(lake::join_path(kRootLocation, lake::kSegmentDirectoryName));
        FileSystem::Default()->create_dir_recursive(lake::join_path(kRootLocation, lake::kMetadataDirectoryName));
        FileSystem::Default()->create_dir_recursive(lake::join_path(kRootLocation, lake::kTxnLogDirectoryName));
    }

    ~LakeServiceTest() override {
        _load_channel_mgr->close();
        CHECK_OK(fs::remove_all(kRootLocation));
        (void)_tablet_mgr->TEST_set_location_provider(_backup_location_provider);
    }

    void create_tablet() {
        auto metadata = lake::generate_simple_tablet_metadata(DUP_KEYS);
        _tablet_id = metadata->id();
        auto* tablet_mgr = StorageEnv::GetInstance()->lake_tablet_manager();
        ASSERT_TRUE(tablet_mgr != nullptr);
        ASSERT_OK(tablet_mgr->put_tablet_metadata(metadata));
    }

    void SetUp() override { create_tablet(); }

    void TearDown() override {}

protected:
    // Return the new generated segment file name
    std::string generate_segment_file(int64_t txn_id) {
        auto seg_name = lake::gen_segment_filename(txn_id);
        auto seg_path = _tablet_mgr->segment_location(_tablet_id, seg_name);
        ASSIGN_OR_ABORT(auto f, fs::new_writable_file(seg_path));
        CHECK_OK(f->append(seg_path));
        CHECK_OK(f->close());
        return seg_name;
    }

    std::string generate_sst_file(int64_t txn_id) {
        auto sst_name = lake::gen_sst_filename(txn_id);
        auto sst_path = _tablet_mgr->sst_location(_tablet_id, sst_name);
        ASSIGN_OR_ABORT(auto f, fs::new_writable_file(sst_path));
        CHECK_OK(f->append(sst_path));
        CHECK_OK(f->close());
        return sst_name;
    }

    std::string generate_segment_file_for_tablet(int64_t tablet_id, int64_t txn_id) {
        auto seg_name = lake::gen_segment_filename(txn_id);
        auto seg_path = _tablet_mgr->segment_location(tablet_id, seg_name);
        ASSIGN_OR_ABORT(auto f, fs::new_writable_file(seg_path));
        CHECK_OK(f->append(seg_path));
        CHECK_OK(f->close());
        return seg_name;
    }

    TuplePB generate_sort_key(int value) {
        DatumVariant variant(get_type_info(LogicalType::TYPE_INT), Datum(value));
        VariantTuple tuple;
        tuple.append(variant);
        TuplePB tuplePB;
        tuple.to_proto(&tuplePB);
        return tuplePB;
    }

    void create_tablet_metadata_with_range(int64_t tablet_id, int64_t version, int lower_key, int upper_key) {
        auto metadata = lake::generate_simple_tablet_metadata(DUP_KEYS);
        metadata->set_id(tablet_id);
        metadata->set_version(version);
        metadata->set_next_rowset_id(2);

        auto* rowset = metadata->add_rowsets();
        rowset->set_id(1);
        rowset->set_overlapped(false);
        rowset->set_num_rows(10);
        rowset->set_data_size(100);
        // Production rowset producers mint a uid; emulate that here so the
        // strict-uid invariant in tablet_merger holds when MERGE later runs.
        lake::tablet_reshard_helper::ensure_rowset_uid(rowset);
        auto* segment_meta = rowset->add_segment_metas();
        segment_meta->set_filename("seg_" + std::to_string(tablet_id) + "_0");
        segment_meta->set_size(100);
        segment_meta->mutable_deprecated_sort_key_min()->CopyFrom(generate_sort_key(lower_key));
        segment_meta->mutable_deprecated_sort_key_max()->CopyFrom(generate_sort_key(upper_key - 1));
        segment_meta->set_num_rows(10);
        segment_meta->set_segment_idx(0);

        auto* range = metadata->mutable_range();
        range->mutable_lower_bound()->CopyFrom(generate_sort_key(lower_key));
        range->set_lower_bound_included(true);
        range->mutable_upper_bound()->CopyFrom(generate_sort_key(upper_key));
        range->set_upper_bound_included(false);

        ASSERT_OK(_tablet_mgr->put_tablet_metadata(metadata));
    }

    // Publishes one op_write onto a range tablet created by create_tablet_metadata_with_range.
    // |shared| controls whether the written segment carries the shared flag. Mirrors the
    // range-tablet branch of test_publish_returns_tablet_stats.
    void publish_range_tablet_segment(int64_t range_tablet_id, bool shared, PublishVersionResponse* response) {
        auto seg_name = lake::gen_segment_filename(next_id());
        auto seg_path = _tablet_mgr->segment_location(range_tablet_id, seg_name);
        {
            ASSIGN_OR_ABORT(auto f, fs::new_writable_file(seg_path));
            CHECK_OK(f->append("dummy"));
            CHECK_OK(f->close());
        }

        auto txn_id = next_id();
        TxnLog log;
        log.set_tablet_id(range_tablet_id);
        log.set_partition_id(_partition_id);
        log.set_txn_id(txn_id);
        auto* rowset = log.mutable_op_write()->mutable_rowset();
        auto* segment_meta = rowset->add_segment_metas();
        segment_meta->set_filename(seg_name);
        segment_meta->set_size(512);
        segment_meta->set_num_rows(10);
        segment_meta->set_shared(shared);
        rowset->set_data_size(512);
        rowset->set_num_rows(10);
        ASSERT_OK(_tablet_mgr->put_txn_log(log));

        PublishVersionRequest request;
        request.set_base_version(1);
        request.set_new_version(2);
        request.add_tablet_ids(range_tablet_id);
        request.add_txn_ids(txn_id);

        _lake_service.publish_version(nullptr, &request, response, nullptr);
    }

    void create_pk_tablet_with_delvec_range(int64_t tablet_id, int64_t version, int lower_key, int upper_key) {
        auto metadata = lake::generate_simple_tablet_metadata(PRIMARY_KEYS);
        metadata->set_id(tablet_id);
        metadata->set_version(version);
        metadata->set_next_rowset_id(2);

        auto* rowset = metadata->add_rowsets();
        rowset->set_id(1);
        rowset->set_overlapped(false);
        rowset->set_num_rows(10);
        rowset->set_data_size(100);
        rowset->set_num_dels(3);
        // Production rowset producers mint a uid; emulate that here so the
        // strict-uid invariant in tablet_merger holds when MERGE later runs.
        lake::tablet_reshard_helper::ensure_rowset_uid(rowset);
        auto* segment_meta = rowset->add_segment_metas();
        segment_meta->set_filename("seg_" + std::to_string(tablet_id) + "_0");
        segment_meta->set_size(100);
        segment_meta->mutable_deprecated_sort_key_min()->CopyFrom(generate_sort_key(lower_key));
        segment_meta->mutable_deprecated_sort_key_max()->CopyFrom(generate_sort_key(upper_key - 1));
        segment_meta->set_num_rows(10);
        segment_meta->set_segment_idx(0);

        auto* range = metadata->mutable_range();
        range->mutable_lower_bound()->CopyFrom(generate_sort_key(lower_key));
        range->set_lower_bound_included(true);
        range->mutable_upper_bound()->CopyFrom(generate_sort_key(upper_key));
        range->set_upper_bound_included(false);

        _tablet_id = metadata->id();
        auto tablet = std::make_shared<lake::Tablet>(_tablet_mgr, _tablet_id);
        lake::MetaFileBuilder builder(*tablet, metadata);

        DelVector dv;
        dv.set_empty();
        std::shared_ptr<DelVector> ndv;
        std::vector<uint32_t> del_ids;
        del_ids.reserve(3);
        for (uint32_t i = 0; i < 3; ++i) {
            del_ids.push_back(i);
        }
        dv.add_dels_as_new_version(del_ids, metadata->version(), &ndv);
        builder.append_delvec(ndv, rowset->id());

        ASSERT_OK(builder.finalize(next_id()));
    }

    TxnLog generate_write_txn_log(int num_segments, int64_t num_rows, int64_t data_size) {
        auto txn_id = next_id();
        TxnLog log;
        log.set_tablet_id(_tablet_id);
        log.set_partition_id(_partition_id);
        log.set_txn_id(txn_id);
        int sort_key = 0;
        for (int i = 0; i < num_segments; i++) {
            auto* segment_meta = log.mutable_op_write()->mutable_rowset()->add_segment_metas();
            segment_meta->set_filename(generate_segment_file(txn_id));
            segment_meta->set_size(1024);
            segment_meta->mutable_deprecated_sort_key_min()->CopyFrom(generate_sort_key(sort_key));
            sort_key += 100;
            segment_meta->mutable_deprecated_sort_key_max()->CopyFrom(generate_sort_key(sort_key));
            segment_meta->set_num_rows(100);
            segment_meta->set_segment_idx(i);
        }
        auto* rowset = log.mutable_op_write()->mutable_rowset();
        rowset->set_data_size(data_size);
        rowset->set_num_rows(num_rows);
        rowset->set_overlapped(num_segments > 1);
        lake::tablet_reshard_helper::ensure_rowset_uid(rowset);
        return log;
    }

    TxnLog generate_write_txn_log_with_segments(const std::vector<int>& min_keys, const std::vector<int>& max_keys,
                                                const std::vector<int64_t>& segment_num_rows,
                                                const std::vector<int64_t>& segment_sizes) {
        CHECK_EQ(min_keys.size(), max_keys.size());
        CHECK_EQ(min_keys.size(), segment_num_rows.size());
        CHECK_EQ(min_keys.size(), segment_sizes.size());

        auto txn_id = next_id();
        TxnLog log;
        log.set_tablet_id(_tablet_id);
        log.set_partition_id(_partition_id);
        log.set_txn_id(txn_id);

        int64_t total_rows = 0;
        int64_t total_size = 0;
        for (size_t i = 0; i < min_keys.size(); ++i) {
            auto* segment_meta = log.mutable_op_write()->mutable_rowset()->add_segment_metas();
            segment_meta->set_filename(generate_segment_file(txn_id));
            segment_meta->set_size(segment_sizes[i]);
            segment_meta->mutable_deprecated_sort_key_min()->CopyFrom(generate_sort_key(min_keys[i]));
            segment_meta->mutable_deprecated_sort_key_max()->CopyFrom(generate_sort_key(max_keys[i]));
            segment_meta->set_num_rows(segment_num_rows[i]);
            segment_meta->set_segment_idx(i);
            total_rows += segment_num_rows[i];
            total_size += segment_sizes[i];
        }
        auto* rowset = log.mutable_op_write()->mutable_rowset();
        rowset->set_data_size(total_size);
        rowset->set_num_rows(total_rows);
        rowset->set_overlapped(min_keys.size() > 1);
        lake::tablet_reshard_helper::ensure_rowset_uid(rowset);
        return log;
    }

    void run_aggregate_compact(::google::protobuf::RpcController* cntl, const AggregateCompactRequest* request,
                               CompactResponse* response) {
        CountDownLatch latch(1);
        auto cb = ::google::protobuf::NewCallback(&latch, &CountDownLatch::count_down);
        _lake_service.aggregate_compact(cntl, request, response, cb);
        latch.wait();
    }

    void init_server_with_mock(MockLakeServiceImpl* mock_service, brpc::Server* server, int* port_out) {
        brpc::ServerOptions options;
        options.num_threads = 1;
        ASSERT_EQ(server->AddService(mock_service, brpc::SERVER_DOESNT_OWN_SERVICE), 0);
        ASSERT_EQ(server->Start(0, &options), 0);
        butil::EndPoint server_addr = server->listen_address();
        *port_out = server_addr.port;
    }

    AggregatePublishVersionRequest build_default_agg_request(int port) {
        AggregatePublishVersionRequest request;
        auto* compute_node = request.add_compute_nodes();
        compute_node->set_host("127.0.0.1");
        compute_node->set_brpc_port(port);
        auto* publish_req = request.add_publish_reqs();
        publish_req->set_timeout_ms(5000);
        return request;
    }

    void expect_invalid_split_count(bool is_reshard_txn, int split_count) {
        std::atomic<int> submit_count = 0;
        SyncPoint::GetInstance()->SetCallBack("ThreadPool::do_submit:1",
                                              [&submit_count](void*) { submit_count.fetch_add(1); });
        SyncPoint::GetInstance()->EnableProcessing();
        DeferOp defer([]() {
            SyncPoint::GetInstance()->ClearCallBack("ThreadPool::do_submit:1");
            SyncPoint::GetInstance()->DisableProcessing();
        });

        brpc::Controller cntl;
        PublishVersionRequest request;
        PublishVersionResponse response;
        request.set_base_version(1);
        request.set_new_version(2);
        if (is_reshard_txn) {
            auto* txn_info = request.add_txn_infos();
            txn_info->set_txn_id(next_id());
            txn_info->set_txn_type(TXN_TABLET_RESHARD);
        } else {
            request.add_txn_ids(next_id());
            request.add_tablet_ids(_tablet_id);
        }
        auto* splitting = request.add_resharding_tablet_infos()->mutable_splitting_tablet_info();
        splitting->set_old_tablet_id(_tablet_id);
        for (int i = 0; i < split_count; ++i) {
            splitting->add_new_tablet_ids(next_id());
        }

        _lake_service.publish_version(&cntl, &request, &response, nullptr);

        EXPECT_TRUE(cntl.Failed());
        EXPECT_EQ(
                fmt::format("splitting tablet {} requires at least 2 new tablet ids, got {}", _tablet_id, split_count),
                cntl.ErrorText());
        EXPECT_EQ(0, submit_count.load());
    }

    void build_schemas_and_metadata(TabletSchemaPB* schema_pb1, TabletSchemaPB* schema_pb2, TabletSchemaPB* schema_pb3,
                                    starrocks::TabletMetadataPB* metadata1, starrocks::TabletMetadataPB* metadata2) {
        // schema 1
        schema_pb1->set_id(10);
        schema_pb1->set_num_short_key_columns(1);
        schema_pb1->set_keys_type(DUP_KEYS);
        schema_pb1->set_num_rows_per_row_block(65535);
        auto c0 = schema_pb1->add_column();
        c0->set_unique_id(0);
        c0->set_name("c0");
        c0->set_type("INT");
        c0->set_is_key(true);
        c0->set_is_nullable(false);

        // schema 2
        schema_pb2->set_id(11);
        schema_pb2->set_num_short_key_columns(1);
        schema_pb2->set_keys_type(DUP_KEYS);
        schema_pb2->set_num_rows_per_row_block(65535);
        auto c1 = schema_pb2->add_column();
        c1->set_unique_id(1);
        c1->set_name("c1");
        c1->set_type("INT");
        c1->set_is_key(false);
        c1->set_is_nullable(false);

        // schema 3
        if (schema_pb3 != nullptr) {
            schema_pb3->set_id(12);
            schema_pb3->set_num_short_key_columns(1);
            schema_pb3->set_keys_type(DUP_KEYS);
            schema_pb3->set_num_rows_per_row_block(65535);
            auto c2 = schema_pb3->add_column();
            c2->set_unique_id(2);
            c2->set_name("c2");
            c2->set_type("INT");
            c2->set_is_key(false);
            c2->set_is_nullable(false);
        }

        // metadata 1
        metadata1->set_id(1);
        metadata1->set_version(2);
        metadata1->mutable_schema()->CopyFrom(*schema_pb1);
        auto& item1 = (*metadata1->mutable_historical_schemas())[10];
        item1.CopyFrom(*schema_pb1);
        auto& item2 = (*metadata1->mutable_historical_schemas())[11];
        item2.CopyFrom(*schema_pb2);
        (*metadata1->mutable_rowset_to_schema())[3] = 11;

        // metadata 2
        if (metadata2 != nullptr) {
            metadata2->set_id(2);
            metadata2->set_version(2);
            metadata2->mutable_schema()->CopyFrom(*schema_pb1);
            auto& item1_b = (*metadata1->mutable_historical_schemas())[10];
            item1_b.CopyFrom(*schema_pb1);
            if (schema_pb3 != nullptr) {
                auto& item2_b = (*metadata1->mutable_historical_schemas())[12];
                item2_b.CopyFrom(*schema_pb3);
            }
        }
    }

    constexpr static const char* const kRootLocation = "./lake_service_test";
    int64_t _tablet_id;
    int64_t _partition_id;
    std::shared_ptr<lake::LocationProvider> _location_provider;
    lake::TabletManager* _tablet_mgr;
    std::shared_ptr<lake::LocationProvider> _backup_location_provider;
    std::unique_ptr<LoadChannelMgr> _load_channel_mgr;
    LakeServiceImpl _lake_service;
};

TEST_F(LakeServiceTest, test_publish_version_rejects_normal_split_count_zero) {
    expect_invalid_split_count(false, 0);
}

TEST_F(LakeServiceTest, test_publish_version_rejects_reshard_split_count_zero) {
    expect_invalid_split_count(true, 0);
}

TEST_F(LakeServiceTest, test_publish_version_rejects_reshard_split_count_one) {
    expect_invalid_split_count(true, 1);
}

TEST_F(LakeServiceTest, test_publish_version_rejects_normal_split_count_one) {
    expect_invalid_split_count(false, 1);
}

TEST_F(LakeServiceTest, test_publish_reshard_unchanged_tablet) {
    ASSIGN_OR_ABORT(auto original, _tablet_mgr->get_tablet_metadata(_tablet_id, 1));
    auto base = std::make_shared<TabletMetadataPB>(*original);
    auto* rowset = base->add_rowsets();
    rowset->set_id(1);
    rowset->set_num_rows(17);
    rowset->set_data_size(29);
    rowset->add_segment_metas()->set_filename("unchanged.dat");
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(base));

    // A CN can hold only the indexes left unchanged by a split or merge on another CN.
    // No txnlog exists for these tablets; they must retain their data at the new version.
    for (bool aggregate : {false, true}) {
        PublishVersionRequest request;
        request.set_base_version(1);
        request.set_new_version(2);
        request.set_enable_aggregate_publish(aggregate);
        request.add_tablet_ids(_tablet_id);
        auto* txn = request.add_txn_infos();
        txn->set_txn_id(next_id());
        txn->set_txn_type(TXN_TABLET_RESHARD);
        txn->set_gtid(12345);

        for (int attempt = 0; attempt < 2; ++attempt) {
            brpc::Controller cntl;
            PublishVersionResponse response;
            _lake_service.publish_version(&cntl, &request, &response, nullptr);
            ASSERT_FALSE(cntl.Failed()) << cntl.ErrorText();
            ASSERT_EQ(0, response.status().status_code());
            ASSERT_EQ(0, response.failed_tablets_size());
            EXPECT_EQ(0, response.tablet_ranges_size());
            EXPECT_EQ(aggregate ? 1 : 0, response.tablet_metas_size());
            TabletMetadataPB metadata;
            if (aggregate) {
                metadata.CopyFrom(response.tablet_metas().at(_tablet_id));
            } else {
                ASSIGN_OR_ABORT(auto persisted, _tablet_mgr->get_tablet_metadata(_tablet_id, 2));
                metadata.CopyFrom(*persisted);
            }
            EXPECT_EQ(_tablet_id, metadata.id());
            EXPECT_EQ(2, metadata.version());
            EXPECT_EQ(12345, metadata.gtid());
            EXPECT_EQ(base->schema().SerializeAsString(), metadata.schema().SerializeAsString());
            ASSERT_EQ(1, metadata.rowsets_size());
            EXPECT_EQ(1, metadata.rowsets(0).id());
            EXPECT_EQ(17, metadata.rowsets(0).num_rows());
            EXPECT_EQ(29, metadata.rowsets(0).data_size());
            ASSERT_EQ(1, metadata.rowsets(0).segment_metas_size());
            EXPECT_EQ("unchanged.dat", metadata.rowsets(0).segment_metas(0).filename());
        }
    }
    ASSIGN_OR_ABORT(auto unchanged, _tablet_mgr->get_tablet_metadata(_tablet_id, 1));
    EXPECT_EQ(base->SerializeAsString(), unchanged->SerializeAsString());
}

TEST_F(LakeServiceTest, test_publish_reshard_rejects_empty_tablets) {
    brpc::Controller cntl;
    PublishVersionRequest request;
    PublishVersionResponse response;
    request.set_base_version(1);
    request.set_new_version(2);
    auto* txn = request.add_txn_infos();
    txn->set_txn_id(next_id());
    txn->set_txn_type(TXN_TABLET_RESHARD);
    _lake_service.publish_version(&cntl, &request, &response, nullptr);
    EXPECT_TRUE(cntl.Failed());
    EXPECT_FALSE(_tablet_mgr->get_tablet_metadata(_tablet_id, 2).ok());
}

TEST_F(LakeServiceTest, test_publish_version_missing_tablet_ids) {
    brpc::Controller cntl;
    PublishVersionRequest request;
    PublishVersionResponse response;
    request.set_base_version(1);
    request.set_new_version(2);
    request.add_txn_ids(1000);
    _lake_service.publish_version(&cntl, &request, &response, nullptr);
    ASSERT_TRUE(cntl.Failed());
    ASSERT_EQ("neither tablet_ids nor resharding_tablet_infos is set, one of them must be set", cntl.ErrorText());
}

TEST_F(LakeServiceTest, test_publish_version_missing_txn_ids) {
    brpc::Controller cntl;
    PublishVersionRequest request;
    PublishVersionResponse response;
    request.set_base_version(1);
    request.set_new_version(2);
    request.add_tablet_ids(_tablet_id);
    _lake_service.publish_version(&cntl, &request, &response, nullptr);
    ASSERT_TRUE(cntl.Failed());
    ASSERT_EQ("neither txn_ids nor txn_infos is set, one of them must be set", cntl.ErrorText());
}

TEST_F(LakeServiceTest, test_publish_version_missing_base_version) {
    brpc::Controller cntl;
    PublishVersionRequest request;
    PublishVersionResponse response;
    request.set_new_version(2);
    request.add_tablet_ids(_tablet_id);
    request.add_txn_ids(1000);
    _lake_service.publish_version(&cntl, &request, &response, nullptr);
    ASSERT_TRUE(cntl.Failed());
    ASSERT_EQ("missing base version", cntl.ErrorText());
}

TEST_F(LakeServiceTest, test_publish_version_missing_new_version) {
    brpc::Controller cntl;
    PublishVersionRequest request;
    PublishVersionResponse response;
    request.set_base_version(1);
    request.add_tablet_ids(_tablet_id);
    request.add_txn_ids(1000);
    _lake_service.publish_version(&cntl, &request, &response, nullptr);
    ASSERT_TRUE(cntl.Failed());
    ASSERT_EQ("missing new version", cntl.ErrorText());
}

TEST_F(LakeServiceTest, test_publish_version_thread_pool_full) {
    SyncPoint::GetInstance()->SetCallBack("ThreadPool::do_submit:1", [](void* arg) { *(int64_t*)arg = 0; });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("ThreadPool::do_submit:1");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    brpc::Controller cntl;
    PublishVersionRequest request;
    PublishVersionResponse response;
    request.set_base_version(1);
    request.set_new_version(2);
    request.add_tablet_ids(_tablet_id);
    request.add_txn_ids(1000);
    _lake_service.publish_version(&cntl, &request, &response, nullptr);
    ASSERT_FALSE(cntl.Failed()) << cntl.ErrorText();
    ASSERT_EQ(1, response.failed_tablets_size());
    ASSERT_EQ(_tablet_id, response.failed_tablets(0));
}

// A task that starts after the request deadline fails its tablet with TimedOut instead of publishing.
TEST_F(LakeServiceTest, test_publish_version_task_starts_after_deadline) {
    // Fires inside the task, before the deadline check.
    SyncPoint::GetInstance()->SetCallBack("LakeServiceImpl::publish_version:before_publish",
                                          [](void*) { std::this_thread::sleep_for(std::chrono::milliseconds(200)); });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("LakeServiceImpl::publish_version:before_publish");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    brpc::Controller cntl;
    PublishVersionRequest request;
    PublishVersionResponse response;
    request.set_base_version(1);
    request.set_new_version(2);
    request.add_tablet_ids(_tablet_id);
    request.add_txn_ids(1000);
    request.set_timeout_ms(100);
    _lake_service.publish_version(&cntl, &request, &response, nullptr);
    ASSERT_FALSE(cntl.Failed()) << cntl.ErrorText();
    ASSERT_EQ(1, response.failed_tablets_size());
    ASSERT_EQ(_tablet_id, response.failed_tablets(0));
    ASSERT_EQ(TStatusCode::TIMEOUT, response.status().status_code()) << response.status().error_msgs(0);
    ASSERT_TRUE(MatchPattern(response.status().error_msgs(0), "reached deadline=*/timeout=100"))
            << response.status().error_msgs(0);
}

TEST_F(LakeServiceTest, test_publish_version_for_write) {
    std::vector<TxnLog> logs;
    // Empty TxnLog
    logs.emplace_back(generate_write_txn_log(0, 0, 0));
    ASSERT_OK(_tablet_mgr->put_txn_log(logs.back()));

    // TxnLog with 2 segments
    logs.emplace_back(generate_write_txn_log(2, 101, 4096));
    ASSERT_OK(_tablet_mgr->put_txn_log(logs.back()));

    // Publish version request for the first transaction
    PublishVersionRequest publish_request_1000;
    publish_request_1000.set_base_version(1);
    publish_request_1000.set_new_version(2);
    publish_request_1000.add_tablet_ids(_tablet_id);
    publish_request_1000.add_txn_ids(logs[0].txn_id());

    // Publish txn failed: get base tablet metadata failed
    {
        _tablet_mgr->prune_metacache();

        TEST_ENABLE_ERROR_POINT("TabletManager::load_tablet_metadata",
                                Status::IOError("injected get tablet metadata error"));

        SyncPoint::GetInstance()->EnableProcessing();

        DeferOp defer([]() {
            TEST_DISABLE_ERROR_POINT("TabletManager::load_tablet_metadata");
            SyncPoint::GetInstance()->DisableProcessing();
        });

        PublishVersionResponse response;
        _lake_service.publish_version(nullptr, &publish_request_1000, &response, nullptr);
        ASSERT_EQ(1, response.failed_tablets_size());
        ASSERT_EQ(_tablet_id, response.failed_tablets(0));
        EXPECT_TRUE(MatchPattern(response.status().error_msgs(0), "injected get tablet metadata error"))
                << response.status().error_msgs(0);
    }
    // Publish failed: get txn log failed
    {
        TEST_ENABLE_ERROR_POINT("TabletManager::load_txn_log", Status::IOError("injected get txn log error"));

        SyncPoint::GetInstance()->EnableProcessing();

        DeferOp defer([]() {
            TEST_DISABLE_ERROR_POINT("TabletManager::load_txn_log");
            SyncPoint::GetInstance()->DisableProcessing();
        });

        PublishVersionResponse response;
        _lake_service.publish_version(nullptr, &publish_request_1000, &response, nullptr);
        ASSERT_EQ(1, response.failed_tablets_size());
        ASSERT_EQ(_tablet_id, response.failed_tablets(0));
        EXPECT_TRUE(MatchPattern(response.status().error_msgs(0), "injected get txn log error"))
                << response.status().error_msgs(0);
    }
    // Publish txn success
    {
        PublishVersionResponse response;
        _lake_service.publish_version(nullptr, &publish_request_1000, &response, nullptr);
        ASSERT_EQ(0, response.failed_tablets_size());
        EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
    }

    // publish version request for the second transaction
    PublishVersionRequest publish_request_1;
    publish_request_1.set_base_version(2);
    publish_request_1.set_new_version(3);
    publish_request_1.add_tablet_ids(_tablet_id);
    publish_request_1.add_txn_ids(logs[1].txn_id());
    publish_request_1.set_commit_time(987654321);

    // Publish txn put tablet metadata failed
    {
        TEST_ENABLE_ERROR_POINT("TabletManager::put_tablet_metadata",
                                Status::IOError("injected put tablet metadata error"));

        SyncPoint::GetInstance()->EnableProcessing();

        DeferOp defer([]() {
            TEST_DISABLE_ERROR_POINT("TabletManager::put_tablet_metadata");
            SyncPoint::GetInstance()->DisableProcessing();
        });

        PublishVersionResponse response;
        _lake_service.publish_version(nullptr, &publish_request_1, &response, nullptr);
        ASSERT_EQ(1, response.failed_tablets_size());
        ASSERT_EQ(_tablet_id, response.failed_tablets(0));
        EXPECT_TRUE(MatchPattern(response.status().error_msgs(0), "injected put tablet metadata error"))
                << response.status().error_msgs(0);
    }

    // Publish txn success
    {
        PublishVersionResponse response;
        _lake_service.publish_version(nullptr, &publish_request_1, &response, nullptr);
        ASSERT_EQ(0, response.failed_tablets_size());
        EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
    }
    ASSIGN_OR_ABORT(auto tablet, _tablet_mgr->get_tablet(_tablet_id));
    {
        ASSIGN_OR_ABORT(auto metadata, tablet.get_metadata(3));
        ASSERT_EQ(3, metadata->version());
        ASSERT_EQ(_tablet_id, metadata->id());
        ASSERT_EQ(3, metadata->next_rowset_id());
        ASSERT_EQ(1, metadata->rowsets_size());
        ASSERT_EQ(1, metadata->rowsets(0).id());
        ASSERT_EQ(2, metadata->rowsets(0).segment_metas_size());
        ASSERT_TRUE(metadata->rowsets(0).overlapped());
        ASSERT_EQ(logs[1].op_write().rowset().num_rows(), metadata->rowsets(0).num_rows());
        ASSERT_EQ(logs[1].op_write().rowset().data_size(), metadata->rowsets(0).data_size());
        ASSERT_EQ(logs[1].op_write().rowset().segment_metas(0).filename(),
                  metadata->rowsets(0).segment_metas(0).filename());
        ASSERT_EQ(logs[1].op_write().rowset().segment_metas(1).filename(),
                  metadata->rowsets(0).segment_metas(1).filename());
        EXPECT_EQ(987654321, metadata->commit_time());
    }
    StorageEngine::instance()->wait_storage_cleanup_tasks();
    // TxnLog`s should have been deleted
    ASSERT_TRUE(tablet.get_txn_log(logs[0].txn_id()).status().is_not_found());
    ASSERT_TRUE(tablet.get_txn_log(logs[1].txn_id()).status().is_not_found());

    // Send publish version request again.
    for (int i = 0; i < 2; i++) {
        if (i == 1) {
            _tablet_mgr->prune_metacache();
        }
        PublishVersionRequest request;
        PublishVersionResponse response;
        request.set_base_version(2);
        request.set_new_version(3);
        request.add_tablet_ids(_tablet_id);
        request.add_txn_ids(logs[1].txn_id());
        _lake_service.publish_version(nullptr, &request, &response, nullptr);
        ASSERT_EQ(0, response.failed_tablets_size());
        ASSERT_EQ(1, response.compaction_scores_size());
    }
    // Send publish version request again with an non-exist tablet
    {
        PublishVersionRequest request;
        PublishVersionResponse response;
        request.set_base_version(2);
        request.set_new_version(3);
        request.add_tablet_ids(_tablet_id);
        request.add_tablet_ids(9999);
        request.add_txn_ids(logs[1].txn_id());
        _lake_service.publish_version(nullptr, &request, &response, nullptr);
        ASSERT_EQ(1, response.failed_tablets_size());
        ASSERT_EQ(9999, response.failed_tablets(0));
        ASSERT_EQ(1, response.compaction_scores_size());
        ASSERT_TRUE(response.compaction_scores().contains(_tablet_id));
    }
    // Send publish version request again with an non-exist txnlog
    {
        PublishVersionRequest request;
        PublishVersionResponse response;
        request.set_base_version(3);
        request.set_new_version(4);
        request.add_tablet_ids(_tablet_id);
        request.add_txn_ids(1111);
        _lake_service.publish_version(nullptr, &request, &response, nullptr);
        ASSERT_EQ(1, response.failed_tablets_size());
        ASSERT_EQ(_tablet_id, response.failed_tablets(0));
        ASSERT_EQ(0, response.compaction_scores_size());
    }
    // Delete old version metadata then send publish version again
    ASSERT_OK(tablet.delete_metadata(1));
    ASSERT_OK(tablet.delete_metadata(2));
    {
        PublishVersionRequest request;
        PublishVersionResponse response;
        request.set_base_version(2);
        request.set_new_version(3);
        request.add_tablet_ids(_tablet_id);
        request.add_txn_ids(logs[1].txn_id());
        _lake_service.publish_version(nullptr, &request, &response, nullptr);
        ASSERT_EQ(0, response.failed_tablets_size());
        ASSERT_TRUE(response.compaction_scores().contains(_tablet_id));
    }

    // Empty TxnLog
    {
        logs.emplace_back(generate_write_txn_log(0, 0, 0));
        ASSERT_OK(_tablet_mgr->put_txn_log(logs.back()));
    }
    // Publish txn
    {
        PublishVersionRequest request;
        PublishVersionResponse response;
        request.set_base_version(3);
        request.set_new_version(4);
        request.add_tablet_ids(_tablet_id);
        request.add_txn_ids(logs[2].txn_id());
        request.set_commit_time(0);
        _lake_service.publish_version(nullptr, &request, &response, nullptr);
        ASSERT_EQ(0, response.failed_tablets_size());

        ASSIGN_OR_ABORT(auto metadata, tablet.get_metadata(4));
        EXPECT_EQ(0, metadata->commit_time());
    }
}

// Shadow-rewrite publish through the RPC path: shadow tablets now travel in the request's ordinary
// tablet_ids, and the publish is keyed on a single TxnInfoPB whose txn_type == TXN_SHADOW_REWRITE and
// whose shadow_rewrite_alter_version carries the watershed W. This exercises the TXN_SHADOW_REWRITE
// branch in publish_version that anchors the historical rewrite as an op_schema_change@W during the
// flip publish, including the W == 1 skip-load (empty partition) path.
#ifdef WITH_STARCACHE
// A bundled publish request keeps a tablet's result as its partial_meta only when the result may never reach the
// bundle: here, a retry. A later retry that finds neither the metacache entry nor the txn log answers from it.
TEST_F(LakeServiceTest, test_publish_version_keeps_partial_meta_for_retry) {
    const bool old_enable = config::lake_enable_publish_partial_meta;
    config::lake_enable_publish_partial_meta = true;
    DeferOp restore([&]() { config::lake_enable_publish_partial_meta = old_enable; });
    lake::ScopedLocalDiskCache local_disk_cache(std::string(kRootLocation) + "_partial_meta_cache");

    auto txn_log = generate_write_txn_log(2, 101, 4096);
    ASSERT_OK(_tablet_mgr->put_txn_log(txn_log));
    PublishVersionRequest request;
    request.set_base_version(1);
    request.set_new_version(2);
    request.add_tablet_ids(_tablet_id);
    request.add_txn_ids(txn_log.txn_id());
    request.set_enable_aggregate_publish(true);

    // A first attempt that finishes in time keeps nothing.
    {
        PublishVersionResponse response;
        _lake_service.publish_version(nullptr, &request, &response, nullptr);
        ASSERT_EQ(0, response.failed_tablets_size()) << response.status().DebugString();
        EXPECT_TRUE(_tablet_mgr->get_partial_tablet_metadata(_tablet_id, 2, 0).status().is_not_found());
    }
    request.set_is_retry_publish(true);
    // A retry after the metacache lost the version applies again and keeps the result.
    {
        _tablet_mgr->prune_metacache();
        PublishVersionResponse response;
        _lake_service.publish_version(nullptr, &request, &response, nullptr);
        ASSERT_EQ(0, response.failed_tablets_size()) << response.status().DebugString();
        ASSIGN_OR_ABORT(auto partial, _tablet_mgr->get_partial_tablet_metadata(_tablet_id, 2, 0));
        EXPECT_EQ(2, partial->version());
    }
    // The next retry answers from it, without the txn log.
    {
        ASSERT_OK(fs::delete_file(_tablet_mgr->txn_log_location(_tablet_id, txn_log.txn_id())));
        _tablet_mgr->prune_metacache();
        PublishVersionResponse response;
        _lake_service.publish_version(nullptr, &request, &response, nullptr);
        ASSERT_EQ(0, response.failed_tablets_size()) << response.status().DebugString();
        ASSERT_EQ(1, response.tablet_metas().count(_tablet_id));
        EXPECT_EQ(2, response.tablet_metas().at(_tablet_id).version());
    }
}
#endif

TEST_F(LakeServiceTest, test_publish_version_shadow_rewrite) {
    // Each shadow tablet is freshly created at version 1; W (alter_version) is the base partition's
    // watershed, independent of the shadow tablet's base_version and always < new_version.
    auto fresh_tablet = [&]() {
        auto meta = lake::generate_simple_tablet_metadata(DUP_KEYS);
        CHECK_OK(_tablet_mgr->put_tablet_metadata(meta));
        return meta->id();
    };
    auto shadow_request = [&](int64_t tablet_id, int64_t new_version, int64_t alter_version) {
        PublishVersionRequest req;
        req.set_base_version(1);
        req.set_new_version(new_version);
        req.add_tablet_ids(tablet_id);
        auto* txn = req.add_txn_infos();
        txn->set_txn_id(next_id());
        txn->set_txn_type(TXN_SHADOW_REWRITE);
        txn->set_shadow_rewrite_alter_version(alter_version);
        return req;
    };

    // (a) W == 1: empty base at watershed -> BE skips the source load (no 404) and synthesizes an empty
    //     op_schema_change@1; the tablet advances 1 -> 2 with no rowsets.
    {
        int64_t t = fresh_tablet();
        auto request = shadow_request(t, /*new=*/2, /*alter_version=*/1);
        PublishVersionResponse response;
        _lake_service.publish_version(nullptr, &request, &response, nullptr);
        ASSERT_EQ(0, response.failed_tablets_size());
        EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
        ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(t, 2));
        EXPECT_EQ(2, metadata->version());
        EXPECT_EQ(0, metadata->rowsets_size());
    }
    // (b) W > 1, source load fails with a non-not-found error -> the tablet fails to publish.
    {
        int64_t t = fresh_tablet();
        auto request = shadow_request(t, /*new=*/3, /*alter_version=*/2);
        TEST_ENABLE_ERROR_POINT("TabletManager::load_txn_log", Status::IOError("injected shadow source load error"));
        SyncPoint::GetInstance()->EnableProcessing();
        DeferOp defer([]() {
            TEST_DISABLE_ERROR_POINT("TabletManager::load_txn_log");
            SyncPoint::GetInstance()->DisableProcessing();
        });
        PublishVersionResponse response;
        _lake_service.publish_version(nullptr, &request, &response, nullptr);
        ASSERT_EQ(1, response.failed_tablets_size());
        ASSERT_EQ(t, response.failed_tablets(0));
        EXPECT_TRUE(MatchPattern(response.status().error_msgs(0), "injected shadow source load error"))
                << response.status().error_msgs(0);
    }
    // (c) W > 1, no source op_write present and the target version unpublished -> a non-empty partition's
    //     shadow tablet always has an op_write, so a missing one means the source was lost. The load's
    //     not-found propagates and the publish FAILS (so it retries) rather than synthesizing an empty
    //     op_schema_change@W -- which would silently drop the partition's data by advancing the version.
    {
        int64_t t = fresh_tablet();
        auto request = shadow_request(t, /*new=*/3, /*alter_version=*/2);
        PublishVersionResponse response;
        _lake_service.publish_version(nullptr, &request, &response, nullptr);
        ASSERT_EQ(1, response.failed_tablets_size());
        ASSERT_EQ(t, response.failed_tablets(0));
        EXPECT_NE(0, response.status().status_code()) << "lost source must fail the publish";
        // Crucially, the version did NOT advance with an empty log (no silent data drop).
        EXPECT_TRUE(_tablet_mgr->get_tablet_metadata(t, 3).status().is_not_found());
    }
    // (d) Invalid request: missing alter_version (defaults to 0) -> InvalidArgument (failed tablet).
    {
        int64_t t = fresh_tablet();
        PublishVersionRequest request;
        request.set_base_version(1);
        request.set_new_version(2);
        request.add_tablet_ids(t);
        auto* txn = request.add_txn_infos();
        txn->set_txn_id(next_id());
        txn->set_txn_type(TXN_SHADOW_REWRITE); // shadow_rewrite_alter_version intentionally unset (=> 0)
        PublishVersionResponse response;
        _lake_service.publish_version(nullptr, &request, &response, nullptr);
        ASSERT_EQ(1, response.failed_tablets_size());
        ASSERT_EQ(t, response.failed_tablets(0));
    }
}

// Verifies the publish-time async VI dispatch gate: only async-mode tables
// (index_build_mode = "async") generate vector_index_build_infos in the publish
// response. Sync-mode tables build VI inline during write/compaction, so the FE
// scheduler should not be involved.
TEST_F(LakeServiceTest, test_publish_version_vector_index_dispatch_gate) {
    auto make_vi_metadata = [&](bool async_mode) {
        auto metadata = lake::generate_simple_tablet_metadata(DUP_KEYS);
        auto* schema = metadata->mutable_schema();
        auto* idx = schema->add_table_indices();
        idx->set_index_id(next_id());
        idx->set_index_type(VECTOR);
        idx->add_col_unique_id(schema->column(1).unique_id());
        std::string props_json = R"({"common_properties": {"index_type": "hnsw")";
        if (async_mode) {
            props_json += R"(, "index_build_mode": "async")";
        }
        props_json += "}}";
        idx->set_index_properties(props_json);
        return metadata;
    };

    auto sync_metadata = make_vi_metadata(false);
    auto async_metadata = make_vi_metadata(true);
    auto sync_tablet_id = sync_metadata->id();
    auto async_tablet_id = async_metadata->id();
    auto sync_index_id = sync_metadata->schema().table_indices(0).index_id();
    auto async_index_id = async_metadata->schema().table_indices(0).index_id();
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(sync_metadata));
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(async_metadata));

    auto build_vi_txn_log = [&](int64_t tablet_id, int64_t index_id) {
        auto txn_id = next_id();
        TxnLog log;
        log.set_tablet_id(tablet_id);
        log.set_partition_id(_partition_id);
        log.set_txn_id(txn_id);
        auto* segment_meta = log.mutable_op_write()->mutable_rowset()->add_segment_metas();
        segment_meta->set_filename(generate_segment_file_for_tablet(tablet_id, txn_id));
        segment_meta->set_size(1024);
        segment_meta->set_num_rows(100);
        segment_meta->add_vector_index_ids(index_id);
        log.mutable_op_write()->mutable_rowset()->set_data_size(1024);
        log.mutable_op_write()->mutable_rowset()->set_num_rows(100);
        log.mutable_op_write()->mutable_rowset()->set_overlapped(false);
        return log;
    };

    auto sync_log = build_vi_txn_log(sync_tablet_id, sync_index_id);
    auto async_log = build_vi_txn_log(async_tablet_id, async_index_id);
    ASSERT_OK(_tablet_mgr->put_txn_log(sync_log));
    ASSERT_OK(_tablet_mgr->put_txn_log(async_log));

    // Sync-mode table: response should NOT contain vector_index_build_infos.
    {
        PublishVersionRequest request;
        request.set_base_version(1);
        request.set_new_version(2);
        request.add_tablet_ids(sync_tablet_id);
        request.add_txn_ids(sync_log.txn_id());
        PublishVersionResponse response;
        _lake_service.publish_version(nullptr, &request, &response, nullptr);
        ASSERT_EQ(0, response.failed_tablets_size());
        EXPECT_EQ(0, response.vector_index_build_infos_size())
                << "sync-mode tablet must not appear in vector_index_build_infos";
    }

    // Async-mode table: response should contain one vector_index_build_infos entry
    // pointing at this tablet/version.
    {
        PublishVersionRequest request;
        request.set_base_version(1);
        request.set_new_version(2);
        request.add_tablet_ids(async_tablet_id);
        request.add_txn_ids(async_log.txn_id());
        PublishVersionResponse response;
        _lake_service.publish_version(nullptr, &request, &response, nullptr);
        ASSERT_EQ(0, response.failed_tablets_size());
        ASSERT_EQ(1, response.vector_index_build_infos_size())
                << "async-mode tablet with new vector_index_ids must be reported";
        EXPECT_EQ(async_tablet_id, response.vector_index_build_infos(0).tablet_id());
        EXPECT_EQ(2, response.vector_index_build_infos(0).version());
        EXPECT_TRUE(response.vector_index_build_infos(0).build_needed())
                << "a new rowset carrying vector_index_ids needs a real .vi build";
    }
}

// Async-mode table whose new rowset has no vector_index_ids (segment under threshold, or a
// bundle segment) is still reported on every version-advancing publish, tagged
// build_needed=false so the FE advances built_version directly without dispatching a CN build.
TEST_F(LakeServiceTest, test_publish_version_async_table_no_vi_ids_reports_no_build) {
    auto metadata = lake::generate_simple_tablet_metadata(DUP_KEYS);
    auto* schema = metadata->mutable_schema();
    auto* idx = schema->add_table_indices();
    idx->set_index_id(next_id());
    idx->set_index_type(VECTOR);
    idx->add_col_unique_id(schema->column(1).unique_id());
    idx->set_index_properties(R"({"common_properties": {"index_type": "hnsw", "index_build_mode": "async"}})");
    auto tablet_id = metadata->id();
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(metadata));

    auto txn_id = next_id();
    TxnLog log;
    log.set_tablet_id(tablet_id);
    log.set_partition_id(_partition_id);
    log.set_txn_id(txn_id);
    auto* segment_meta = log.mutable_op_write()->mutable_rowset()->add_segment_metas();
    segment_meta->set_filename(generate_segment_file_for_tablet(tablet_id, txn_id));
    segment_meta->set_size(1024);
    segment_meta->set_num_rows(100);
    // intentionally do NOT add vector_index_ids: simulates async + below-threshold
    log.mutable_op_write()->mutable_rowset()->set_data_size(1024);
    log.mutable_op_write()->mutable_rowset()->set_num_rows(100);
    log.mutable_op_write()->mutable_rowset()->set_overlapped(false);
    ASSERT_OK(_tablet_mgr->put_txn_log(log));

    PublishVersionRequest request;
    request.set_base_version(1);
    request.set_new_version(2);
    request.add_tablet_ids(tablet_id);
    request.add_txn_ids(txn_id);
    PublishVersionResponse response;
    _lake_service.publish_version(nullptr, &request, &response, nullptr);
    ASSERT_EQ(0, response.failed_tablets_size());
    ASSERT_EQ(1, response.vector_index_build_infos_size())
            << "async-mode tablet must be reported on every version advance for frontier tracking";
    EXPECT_EQ(tablet_id, response.vector_index_build_infos(0).tablet_id());
    EXPECT_EQ(2, response.vector_index_build_infos(0).version());
    EXPECT_FALSE(response.vector_index_build_infos(0).build_needed())
            << "no vector_index_ids -> nothing to build this version -> build_needed=false";
}

TEST_F(LakeServiceTest, test_publish_version_for_write_batch) {
    // Empty TxnLog
    {
        TxnLog txnlog;
        txnlog.set_tablet_id(_tablet_id);
        txnlog.set_txn_id(1002);
        txnlog.mutable_op_write()->mutable_rowset()->set_num_rows(0);
        txnlog.mutable_op_write()->mutable_rowset()->set_data_size(0);
        txnlog.mutable_op_write()->mutable_rowset()->set_overlapped(false);
        ASSERT_OK(_tablet_mgr->put_txn_log(txnlog));
    }
    // TxnLog with 2 segments
    {
        TxnLog txnlog;
        txnlog.set_tablet_id(_tablet_id);
        txnlog.set_txn_id(1003);
        txnlog.mutable_op_write()->mutable_rowset()->set_overlapped(true);
        txnlog.mutable_op_write()->mutable_rowset()->set_num_rows(101);
        txnlog.mutable_op_write()->mutable_rowset()->set_data_size(4096);
        txnlog.mutable_op_write()->mutable_rowset()->add_segment_metas()->set_filename("1.dat");
        txnlog.mutable_op_write()->mutable_rowset()->add_segment_metas()->set_filename("2.dat");
        ASSERT_OK(_tablet_mgr->put_txn_log(txnlog));
    }

    // Publish txn 1002 and txn 1003
    {
        PublishVersionRequest request;
        PublishVersionResponse response;
        request.set_base_version(1);
        request.set_new_version(3);
        request.add_tablet_ids(_tablet_id);
        request.add_txn_ids(1002);
        request.add_txn_ids(1003);
        _lake_service.publish_version(nullptr, &request, &response, nullptr);
        ASSERT_EQ(0, response.failed_tablets_size());
    }

    ASSIGN_OR_ABORT(auto tablet, _tablet_mgr->get_tablet(_tablet_id));
    ASSIGN_OR_ABORT(auto metadata, tablet.get_metadata(3));
    ASSERT_EQ(3, metadata->version());
    ASSERT_EQ(_tablet_id, metadata->id());
    ASSERT_EQ(3, metadata->next_rowset_id());
    ASSERT_EQ(1, metadata->rowsets_size());
    ASSERT_EQ(1, metadata->rowsets(0).id());
    ASSERT_EQ(2, metadata->rowsets(0).segment_metas_size());
    ASSERT_TRUE(metadata->rowsets(0).overlapped());
    ASSERT_EQ(101, metadata->rowsets(0).num_rows());
    ASSERT_EQ(4096, metadata->rowsets(0).data_size());
    ASSERT_EQ("1.dat", metadata->rowsets(0).segment_metas(0).filename());
    ASSERT_EQ("2.dat", metadata->rowsets(0).segment_metas(1).filename());

    StorageEngine::instance()->wait_storage_cleanup_tasks();
    // TxnLog should't have been deleted
    ASSERT_TRUE(tablet.get_txn_log(1002).status().ok());
    ASSERT_TRUE(tablet.get_txn_log(1003).status().ok());

    // Send publish version request again.
    {
        PublishVersionRequest request;
        PublishVersionResponse response;
        request.set_base_version(2);
        request.set_new_version(3);
        request.add_tablet_ids(_tablet_id);
        request.add_txn_ids(1003);
        _lake_service.publish_version(nullptr, &request, &response, nullptr);
        ASSERT_EQ(0, response.failed_tablets_size());
        ASSERT_EQ(1, response.compaction_scores_size());
    }
    // Send publish version request again with an non-exist tablet
    {
        PublishVersionRequest request;
        PublishVersionResponse response;
        request.set_base_version(2);
        request.set_new_version(3);
        request.add_tablet_ids(_tablet_id);
        request.add_tablet_ids(9999);
        request.add_txn_ids(1003);
        _lake_service.publish_version(nullptr, &request, &response, nullptr);
        ASSERT_EQ(1, response.failed_tablets_size());
        ASSERT_EQ(9999, response.failed_tablets(0));
        ASSERT_EQ(1, response.compaction_scores_size());
        ASSERT_TRUE(response.compaction_scores().contains(_tablet_id));
    }
    // Send publish version request again with an non-exist txnlog
    {
        PublishVersionRequest request;
        PublishVersionResponse response;
        request.set_base_version(3);
        request.set_new_version(4);
        request.add_tablet_ids(_tablet_id);
        request.add_txn_ids(1111);
        _lake_service.publish_version(nullptr, &request, &response, nullptr);
        ASSERT_EQ(1, response.failed_tablets_size());
        ASSERT_EQ(_tablet_id, response.failed_tablets(0));
        ASSERT_EQ(0, response.compaction_scores_size());
    }
    // Delete old version metadata then send publish version again
    ASSERT_OK(tablet.delete_metadata(1));
    {
        PublishVersionRequest request;
        PublishVersionResponse response;
        request.set_base_version(1);
        request.set_new_version(3);
        request.add_tablet_ids(_tablet_id);
        request.add_txn_ids(1002);
        request.add_txn_ids(1003);
        _lake_service.publish_version(nullptr, &request, &response, nullptr);
        ASSERT_EQ(0, response.failed_tablets_size());
        ASSERT_TRUE(response.compaction_scores().contains(_tablet_id));
    }
}

TEST_F(LakeServiceTest, test_publish_version_transform_single_to_batch) {
    std::vector<TxnLog> logs;
    // Empty TxnLog
    logs.emplace_back(generate_write_txn_log(0, 0, 0));
    ASSERT_OK(_tablet_mgr->put_txn_log(logs.back()));

    // Empty TxnLog
    logs.emplace_back(generate_write_txn_log(0, 0, 0));
    ASSERT_OK(_tablet_mgr->put_txn_log(logs.back()));

    // TxnLog with 2 segments
    logs.emplace_back(generate_write_txn_log(2, 101, 4096));
    ASSERT_OK(_tablet_mgr->put_txn_log(logs.back()));

    // Publish version request for the first transaction
    PublishVersionRequest publish_request_1000;
    publish_request_1000.set_base_version(1);
    publish_request_1000.set_new_version(2);
    publish_request_1000.add_tablet_ids(_tablet_id);
    publish_request_1000.add_txn_ids(logs[0].txn_id());

    ASSIGN_OR_ABORT(auto tablet, _tablet_mgr->get_tablet(_tablet_id));

    // Publish txn single
    {
        PublishVersionResponse response;
        _lake_service.publish_version(nullptr, &publish_request_1000, &response, nullptr);
        ASSERT_EQ(0, response.failed_tablets_size());

        StorageEngine::instance()->wait_storage_cleanup_tasks();
        // TxnLog should have been deleted
        ASSERT_TRUE(tablet.get_txn_log(logs[0].txn_id()).status().is_not_found());
    }

    // Publish version request for the two transactions
    PublishVersionRequest publish_request_1001;
    publish_request_1001.set_base_version(1);
    publish_request_1001.set_new_version(4);
    publish_request_1001.add_tablet_ids(_tablet_id);
    publish_request_1001.add_txn_ids(logs[0].txn_id());
    publish_request_1001.add_txn_ids(logs[1].txn_id());
    publish_request_1001.add_txn_ids(logs[2].txn_id());

    // publish txn batch with previous txns which have been published
    {
        PublishVersionResponse response;
        _lake_service.publish_version(nullptr, &publish_request_1001, &response, nullptr);
        ASSERT_EQ(0, response.failed_tablets_size());

        StorageEngine::instance()->wait_storage_cleanup_tasks();
        // TxnLog of logs[0] should have been deleted
        ASSERT_TRUE(tablet.get_txn_log(logs[0].txn_id()).status().is_not_found());
        // the other txn_logs should't have been deleted
        ASSERT_TRUE(tablet.get_txn_log(logs[1].txn_id()).status().ok());
        ASSERT_TRUE(tablet.get_txn_log(logs[2].txn_id()).status().ok());

        ASSIGN_OR_ABORT(auto metadata, tablet.get_metadata(4));
        ASSERT_EQ(4, metadata->version());
        ASSERT_EQ(_tablet_id, metadata->id());
        ASSERT_EQ(3, metadata->next_rowset_id());
        ASSERT_EQ(1, metadata->rowsets_size());
        ASSERT_EQ(1, metadata->rowsets(0).id());
        ASSERT_EQ(2, metadata->rowsets(0).segment_metas_size());
        ASSERT_TRUE(metadata->rowsets(0).overlapped());
        ASSERT_EQ(101, metadata->rowsets(0).num_rows());
        ASSERT_EQ(4096, metadata->rowsets(0).data_size());

        // middle tablet meta should't exist
        ASSERT_FALSE(tablet.get_metadata(3).status().ok());
    }
}

TEST_F(LakeServiceTest, test_publish_version_transform_batch_to_single) {
    std::vector<TxnLog> logs;
    // Empty TxnLog
    logs.emplace_back(generate_write_txn_log(0, 0, 0));
    ASSERT_OK(_tablet_mgr->put_txn_log(logs.back()));

    // TxnLog with 2 segments
    logs.emplace_back(generate_write_txn_log(2, 101, 4096));
    ASSERT_OK(_tablet_mgr->put_txn_log(logs.back()));

    // Publish version request
    PublishVersionRequest publish_request_1000;
    publish_request_1000.set_base_version(1);
    publish_request_1000.set_new_version(3);
    publish_request_1000.add_tablet_ids(_tablet_id);
    publish_request_1000.add_txn_ids(logs[0].txn_id());
    publish_request_1000.add_txn_ids(logs[1].txn_id());

    ASSIGN_OR_ABORT(auto tablet, _tablet_mgr->get_tablet(_tablet_id));

    // Publish txn batch
    {
        PublishVersionResponse response;
        _lake_service.publish_version(nullptr, &publish_request_1000, &response, nullptr);
        ASSERT_EQ(0, response.failed_tablets_size());

        StorageEngine::instance()->wait_storage_cleanup_tasks();
        // TxnLog should't have been deleted
        ASSERT_TRUE(tablet.get_txn_log(logs[0].txn_id()).status().ok());
        ASSERT_TRUE(tablet.get_txn_log(logs[1].txn_id()).status().ok());

        ASSIGN_OR_ABORT(auto metadata, tablet.get_metadata(3));
        ASSERT_EQ(3, metadata->version());
        ASSERT_EQ(_tablet_id, metadata->id());
        ASSERT_EQ(101, metadata->rowsets(0).num_rows());
        ASSERT_EQ(4096, metadata->rowsets(0).data_size());
    }

    // Publish single
    PublishVersionRequest publish_request_1001;
    publish_request_1001.set_base_version(1);
    publish_request_1001.set_new_version(2);
    publish_request_1001.add_tablet_ids(_tablet_id);
    publish_request_1001.add_txn_ids(logs[0].txn_id());

    // publish first txn
    {
        PublishVersionResponse response;
        _lake_service.publish_version(nullptr, &publish_request_1001, &response, nullptr);
        ASSERT_EQ(0, response.failed_tablets_size());

        StorageEngine::instance()->wait_storage_cleanup_tasks();
        // TxnLog of logs[0] should have been deleted
        ASSERT_TRUE(tablet.get_txn_log(logs[0].txn_id()).status().is_not_found());
        // TxnLog of logs[1] should't have been deleted
        ASSERT_TRUE(tablet.get_txn_log(logs[1].txn_id()).status().ok());

        ASSIGN_OR_ABORT(auto metadata, tablet.get_metadata(2));
        ASSERT_EQ(2, metadata->version());
        ASSERT_EQ(_tablet_id, metadata->id());
        ASSERT_EQ(0, metadata->rowsets_size());
    }

    // Publish single
    PublishVersionRequest publish_request_1002;
    publish_request_1002.set_base_version(2);
    publish_request_1002.set_new_version(3);
    publish_request_1002.add_tablet_ids(_tablet_id);
    publish_request_1002.add_txn_ids(logs[1].txn_id());

    // publish second txn
    {
        _tablet_mgr->metacache()->prune();

        PublishVersionResponse response;
        _lake_service.publish_version(nullptr, &publish_request_1002, &response, nullptr);
        ASSERT_EQ(0, response.failed_tablets_size());

        StorageEngine::instance()->wait_storage_cleanup_tasks();
        // TxnLog of logs[1] should have been deleted
        ASSERT_TRUE(tablet.get_txn_log(logs[1].txn_id()).status().is_not_found());

        ASSIGN_OR_ABORT(auto metadata, tablet.get_metadata(3));
        ASSERT_EQ(3, metadata->version());
        ASSERT_EQ(_tablet_id, metadata->id());
        ASSERT_EQ(101, metadata->rowsets(0).num_rows());
        ASSERT_EQ(4096, metadata->rowsets(0).data_size());
    }
}

TEST_F(LakeServiceTest, test_publish_splitting_tablet) {
    {
        auto txn_log = generate_write_txn_log(2, 100, 100);
        ASSERT_OK(_tablet_mgr->put_txn_log(txn_log));

        PublishVersionRequest publish_request;
        publish_request.set_base_version(1);
        publish_request.set_new_version(2);
        publish_request.add_tablet_ids(_tablet_id);
        publish_request.add_txn_ids(txn_log.txn_id());

        {
            SyncPoint::GetInstance()->SetCallBack("ThreadPool::do_submit:1", [](void* arg) { *(int64_t*)arg = 0; });
            SyncPoint::GetInstance()->EnableProcessing();
            DeferOp defer([]() {
                SyncPoint::GetInstance()->ClearCallBack("ThreadPool::do_submit:1");
                SyncPoint::GetInstance()->DisableProcessing();
            });

            PublishVersionResponse response;
            _lake_service.publish_version(nullptr, &publish_request, &response, nullptr);
            ASSERT_EQ(1, response.failed_tablets_size());
            EXPECT_NE(0, response.status().status_code()) << response.status().error_msgs(0);
        }

        {
            class MockRunnable : public Runnable {
            public:
                MockRunnable() {}
                virtual ~MockRunnable() override {}
                virtual void run() override {}
                virtual void cancel() override {}
            };

            SyncPoint::GetInstance()->SetCallBack("ThreadPool::do_submit:replace_task", [](void* arg) {
                auto ptr = (*(std::shared_ptr<Runnable>*)arg);
                ptr->cancel();
                (*(std::shared_ptr<Runnable>*)arg) = std::make_shared<MockRunnable>();
            });
            SyncPoint::GetInstance()->EnableProcessing();
            DeferOp defer([]() {
                SyncPoint::GetInstance()->ClearCallBack("ThreadPool::do_submit:replace_task");
                SyncPoint::GetInstance()->DisableProcessing();
            });

            PublishVersionResponse response;
            _lake_service.publish_version(nullptr, &publish_request, &response, nullptr);
            ASSERT_EQ(1, response.failed_tablets_size());
            EXPECT_NE(0, response.status().status_code()) << response.status().error_msgs(0);
        }

        {
            PublishVersionResponse response;
            _lake_service.publish_version(nullptr, &publish_request, &response, nullptr);
            ASSERT_EQ(0, response.failed_tablets_size());
            EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
            ASSERT_EQ(0, response.tablet_metas_size());
            ASSERT_EQ(0, response.tablet_ranges_size());
        }

        {
            publish_request.set_enable_aggregate_publish(true);
            PublishVersionResponse response;
            _lake_service.publish_version(nullptr, &publish_request, &response, nullptr);
            ASSERT_EQ(0, response.failed_tablets_size());
            EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
            ASSERT_EQ(1, response.tablet_metas_size());
            ASSERT_EQ(0, response.tablet_ranges_size());
        }
    }

    ReshardingTabletInfoPB resharding_tablet_info;
    auto* splitting_tablet_info = resharding_tablet_info.mutable_splitting_tablet_info();
    splitting_tablet_info->set_old_tablet_id(_tablet_id);
    splitting_tablet_info->add_new_tablet_ids(next_id());
    splitting_tablet_info->add_new_tablet_ids(next_id());

    // Test tablet reshard transaction
    {
        PublishVersionRequest publish_request;
        publish_request.set_base_version(2);
        publish_request.set_new_version(3);

        auto* txn_info = publish_request.add_txn_infos();
        txn_info->set_txn_id(next_id());
        txn_info->set_txn_type(TXN_TABLET_RESHARD);
        txn_info->set_combined_txn_log(false);
        txn_info->set_commit_time(12345);
        txn_info->set_force_publish(false);

        publish_request.add_resharding_tablet_infos()->CopyFrom(resharding_tablet_info);

        {
            PublishVersionResponse response;
            _lake_service.publish_version(nullptr, &publish_request, &response, nullptr);
            ASSERT_EQ(0, response.failed_tablets_size());
            EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
            ASSERT_EQ(0, response.tablet_metas_size());
            ASSERT_EQ(2, response.tablet_ranges_size());
        }

        {
            publish_request.set_enable_aggregate_publish(true);
            PublishVersionResponse response;
            _lake_service.publish_version(nullptr, &publish_request, &response, nullptr);
            ASSERT_EQ(0, response.failed_tablets_size());
            EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
            ASSERT_EQ(3, response.tablet_metas_size());
            ASSERT_EQ(2, response.tablet_ranges_size());
        }
    }

    // Test cross publish
    {
        auto txn_log = generate_write_txn_log(1, 100, 100);
        ASSERT_OK(_tablet_mgr->put_txn_log(txn_log));

        PublishVersionRequest publish_request;
        publish_request.set_base_version(3);
        publish_request.set_new_version(4);
        publish_request.add_txn_ids(txn_log.txn_id());
        publish_request.add_resharding_tablet_infos()->CopyFrom(resharding_tablet_info);

        {
            PublishVersionResponse response;
            _lake_service.publish_version(nullptr, &publish_request, &response, nullptr);
            ASSERT_EQ(0, response.failed_tablets_size());
            EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
            ASSERT_EQ(0, response.tablet_metas_size());
            ASSERT_EQ(0, response.tablet_ranges_size());
        }

        {
            publish_request.set_enable_aggregate_publish(true);
            PublishVersionResponse response;
            _lake_service.publish_version(nullptr, &publish_request, &response, nullptr);
            ASSERT_EQ(0, response.failed_tablets_size());
            EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
            ASSERT_EQ(2, response.tablet_metas_size());
            ASSERT_EQ(0, response.tablet_ranges_size());
        }
    }
}

TEST_F(LakeServiceTest, test_publish_splitting_tablet_clears_inherited_garbage) {
    auto txn_log = generate_write_txn_log(2, 100, 100);
    ASSERT_OK(_tablet_mgr->put_txn_log(txn_log));

    PublishVersionRequest publish_request;
    publish_request.set_base_version(1);
    publish_request.set_new_version(2);
    publish_request.add_tablet_ids(_tablet_id);
    publish_request.add_txn_ids(txn_log.txn_id());

    PublishVersionResponse response;
    _lake_service.publish_version(nullptr, &publish_request, &response, nullptr);
    ASSERT_EQ(0, response.status().status_code());

    ASSIGN_OR_ABORT(auto base_metadata, _tablet_mgr->get_tablet_metadata(_tablet_id, 2));
    ASSERT_GT(base_metadata->rowsets_size(), 0);
    auto dirty_metadata = std::make_shared<TabletMetadataPB>(*base_metadata);
    dirty_metadata->add_compaction_inputs()->CopyFrom(base_metadata->rowsets(0));
    auto* orphan_file = dirty_metadata->add_orphan_files();
    orphan_file->set_name("split_orphan.dat");
    orphan_file->set_size(1);
    dirty_metadata->set_prev_garbage_version(1);
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(dirty_metadata));

    ReshardingTabletInfoPB resharding_tablet_info;
    auto* splitting_tablet_info = resharding_tablet_info.mutable_splitting_tablet_info();
    splitting_tablet_info->set_old_tablet_id(_tablet_id);
    std::vector<int64_t> new_tablet_ids{next_id(), next_id()};
    for (auto new_tablet_id : new_tablet_ids) {
        splitting_tablet_info->add_new_tablet_ids(new_tablet_id);
    }

    PublishVersionRequest reshard_request;
    reshard_request.set_base_version(2);
    reshard_request.set_new_version(3);
    auto* txn_info = reshard_request.add_txn_infos();
    txn_info->set_txn_id(next_id());
    txn_info->set_txn_type(TXN_TABLET_RESHARD);
    txn_info->set_combined_txn_log(false);
    txn_info->set_commit_time(12345);
    txn_info->set_force_publish(false);
    reshard_request.add_resharding_tablet_infos()->CopyFrom(resharding_tablet_info);

    PublishVersionResponse reshard_response;
    _lake_service.publish_version(nullptr, &reshard_request, &reshard_response, nullptr);
    ASSERT_EQ(0, reshard_response.status().status_code());

    for (auto new_tablet_id : new_tablet_ids) {
        ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(new_tablet_id, 3));
        EXPECT_EQ(0, metadata->compaction_inputs_size());
        EXPECT_EQ(0, metadata->orphan_files_size());
        EXPECT_FALSE(metadata->has_prev_garbage_version());
    }
}

TEST_F(LakeServiceTest, test_splitting_tablet_split_count_three_with_tail_stats) {
    auto txn_log = generate_write_txn_log_with_segments({0, 100, 200, 300}, {100, 200, 300, 400}, {34, 34, 34, 1},
                                                        {100, 100, 100, 10});
    ASSERT_OK(_tablet_mgr->put_txn_log(txn_log));

    PublishVersionRequest publish_request;
    publish_request.set_base_version(1);
    publish_request.set_new_version(2);
    publish_request.add_tablet_ids(_tablet_id);
    publish_request.add_txn_ids(txn_log.txn_id());

    PublishVersionResponse response;
    _lake_service.publish_version(nullptr, &publish_request, &response, nullptr);
    ASSERT_EQ(0, response.status().status_code());

    ReshardingTabletInfoPB resharding_tablet_info;
    auto* splitting_tablet_info = resharding_tablet_info.mutable_splitting_tablet_info();
    splitting_tablet_info->set_old_tablet_id(_tablet_id);
    std::vector<int64_t> new_tablet_ids{next_id(), next_id(), next_id()};
    for (auto new_tablet_id : new_tablet_ids) {
        splitting_tablet_info->add_new_tablet_ids(new_tablet_id);
    }

    PublishVersionRequest reshard_request;
    reshard_request.set_base_version(2);
    reshard_request.set_new_version(3);
    auto* txn_info = reshard_request.add_txn_infos();
    txn_info->set_txn_id(next_id());
    txn_info->set_txn_type(TXN_TABLET_RESHARD);
    txn_info->set_combined_txn_log(false);
    txn_info->set_commit_time(12345);
    txn_info->set_force_publish(false);
    reshard_request.add_resharding_tablet_infos()->CopyFrom(resharding_tablet_info);

    PublishVersionResponse reshard_response;
    _lake_service.publish_version(nullptr, &reshard_request, &reshard_response, nullptr);
    ASSERT_EQ(0, reshard_response.status().status_code());
    ASSERT_EQ(3, reshard_response.tablet_ranges_size());

    int64_t total_rows = 0;
    int64_t total_size = 0;
    for (auto new_tablet_id : new_tablet_ids) {
        ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(new_tablet_id, 3));
        ASSERT_EQ(1, metadata->rowsets_size());
        EXPECT_GT(metadata->rowsets(0).num_rows(), 0);
        EXPECT_GT(metadata->rowsets(0).data_size(), 0);
        total_rows += metadata->rowsets(0).num_rows();
        total_size += metadata->rowsets(0).data_size();
    }
    EXPECT_EQ(103, total_rows);
    EXPECT_EQ(310, total_size);
}

TEST_F(LakeServiceTest, test_splitting_tablet_split_count_three_with_final_acc_stats) {
    auto txn_log = generate_write_txn_log_with_segments({0, 100, 200}, {100, 200, 300}, {34, 34, 32}, {100, 100, 320});
    ASSERT_OK(_tablet_mgr->put_txn_log(txn_log));

    PublishVersionRequest publish_request;
    publish_request.set_base_version(1);
    publish_request.set_new_version(2);
    publish_request.add_tablet_ids(_tablet_id);
    publish_request.add_txn_ids(txn_log.txn_id());

    PublishVersionResponse response;
    _lake_service.publish_version(nullptr, &publish_request, &response, nullptr);
    ASSERT_EQ(0, response.status().status_code());

    ReshardingTabletInfoPB resharding_tablet_info;
    auto* splitting_tablet_info = resharding_tablet_info.mutable_splitting_tablet_info();
    splitting_tablet_info->set_old_tablet_id(_tablet_id);
    std::vector<int64_t> new_tablet_ids{next_id(), next_id(), next_id()};
    for (auto new_tablet_id : new_tablet_ids) {
        splitting_tablet_info->add_new_tablet_ids(new_tablet_id);
    }

    PublishVersionRequest reshard_request;
    reshard_request.set_base_version(2);
    reshard_request.set_new_version(3);
    auto* txn_info = reshard_request.add_txn_infos();
    txn_info->set_txn_id(next_id());
    txn_info->set_txn_type(TXN_TABLET_RESHARD);
    txn_info->set_combined_txn_log(false);
    txn_info->set_commit_time(12345);
    txn_info->set_force_publish(false);
    reshard_request.add_resharding_tablet_infos()->CopyFrom(resharding_tablet_info);

    PublishVersionResponse reshard_response;
    _lake_service.publish_version(nullptr, &reshard_request, &reshard_response, nullptr);
    ASSERT_EQ(0, reshard_response.status().status_code());
    ASSERT_EQ(3, reshard_response.tablet_ranges_size());

    int64_t total_rows = 0;
    int64_t total_size = 0;
    for (auto new_tablet_id : new_tablet_ids) {
        ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(new_tablet_id, 3));
        ASSERT_EQ(1, metadata->rowsets_size());
        EXPECT_GT(metadata->rowsets(0).num_rows(), 0);
        EXPECT_GT(metadata->rowsets(0).data_size(), 0);
        total_rows += metadata->rowsets(0).num_rows();
        total_size += metadata->rowsets(0).data_size();
    }
    EXPECT_EQ(100, total_rows);
    EXPECT_EQ(520, total_size);
}

TEST_F(LakeServiceTest, test_splitting_tablet_pk_with_delvec_stats) {
    auto metadata = lake::generate_simple_tablet_metadata(PRIMARY_KEYS);
    metadata->set_id(next_id());
    metadata->set_version(2);
    metadata->set_next_rowset_id(3);

    auto* rowset = metadata->add_rowsets();
    rowset->set_id(1);
    rowset->set_overlapped(false);
    rowset->set_num_rows(150);
    rowset->set_data_size(1500);
    rowset->set_num_dels(50);
    lake::tablet_reshard_helper::ensure_rowset_uid(rowset);

    auto* segment_meta0 = rowset->add_segment_metas();
    segment_meta0->set_filename("seg_0");
    segment_meta0->set_size(1000);
    segment_meta0->mutable_deprecated_sort_key_min()->CopyFrom(generate_sort_key(0));
    segment_meta0->mutable_deprecated_sort_key_max()->CopyFrom(generate_sort_key(50));
    segment_meta0->set_num_rows(100);
    segment_meta0->set_segment_idx(0);

    auto* segment_meta1 = rowset->add_segment_metas();
    segment_meta1->set_filename("seg_1");
    segment_meta1->set_size(500);
    segment_meta1->mutable_deprecated_sort_key_min()->CopyFrom(generate_sort_key(100));
    segment_meta1->mutable_deprecated_sort_key_max()->CopyFrom(generate_sort_key(150));
    segment_meta1->set_num_rows(50);
    segment_meta1->set_segment_idx(1);

    _tablet_id = metadata->id();
    auto tablet = std::make_shared<lake::Tablet>(_tablet_mgr, _tablet_id);
    lake::MetaFileBuilder builder(*tablet, metadata);

    DelVector dv0;
    dv0.set_empty();
    std::shared_ptr<DelVector> ndv0;
    std::vector<uint32_t> del_ids0;
    del_ids0.reserve(40);
    for (uint32_t i = 0; i < 40; ++i) {
        del_ids0.push_back(i);
    }
    dv0.add_dels_as_new_version(del_ids0, metadata->version(), &ndv0);
    builder.append_delvec(ndv0, rowset->id());

    DelVector dv1;
    dv1.set_empty();
    std::shared_ptr<DelVector> ndv1;
    std::vector<uint32_t> del_ids1;
    del_ids1.reserve(10);
    for (uint32_t i = 0; i < 10; ++i) {
        del_ids1.push_back(i);
    }
    dv1.add_dels_as_new_version(del_ids1, metadata->version(), &ndv1);
    builder.append_delvec(ndv1, rowset->id() + 1);

    ASSERT_OK(builder.finalize(next_id()));
    ASSIGN_OR_ABORT(auto persisted_metadata, _tablet_mgr->get_tablet_metadata(_tablet_id, metadata->version()));
    ASSERT_TRUE(persisted_metadata->rowsets(0).has_num_dels());
    ASSERT_EQ(50, persisted_metadata->rowsets(0).num_dels());

    ReshardingTabletInfoPB resharding_tablet_info;
    auto* splitting_tablet_info = resharding_tablet_info.mutable_splitting_tablet_info();
    splitting_tablet_info->set_old_tablet_id(_tablet_id);
    std::vector<int64_t> new_tablet_ids{next_id(), next_id()};
    for (auto new_tablet_id : new_tablet_ids) {
        splitting_tablet_info->add_new_tablet_ids(new_tablet_id);
    }

    PublishVersionRequest reshard_request;
    reshard_request.set_base_version(metadata->version());
    reshard_request.set_new_version(metadata->version() + 1);
    auto* txn_info = reshard_request.add_txn_infos();
    txn_info->set_txn_id(next_id());
    txn_info->set_txn_type(TXN_TABLET_RESHARD);
    txn_info->set_combined_txn_log(false);
    txn_info->set_commit_time(12345);
    txn_info->set_force_publish(false);
    reshard_request.add_resharding_tablet_infos()->CopyFrom(resharding_tablet_info);

    PublishVersionResponse reshard_response;
    _lake_service.publish_version(nullptr, &reshard_request, &reshard_response, nullptr);
    ASSERT_EQ(0, reshard_response.status().status_code());
    ASSERT_EQ(2, reshard_response.tablet_ranges_size());

    int64_t total_rows = 0;
    int64_t total_size = 0;
    int64_t total_num_dels = 0;
    for (auto new_tablet_id : new_tablet_ids) {
        ASSIGN_OR_ABORT(auto new_metadata, _tablet_mgr->get_tablet_metadata(new_tablet_id, metadata->version() + 1));
        ASSERT_EQ(1, new_metadata->rowsets_size());
        const auto& child_rowset = new_metadata->rowsets(0);
        EXPECT_GT(child_rowset.num_rows(), 0);
        EXPECT_GT(child_rowset.data_size(), 0);
        EXPECT_TRUE(child_rowset.has_num_dels()) << "split must write num_dels on PK children";
        EXPECT_LE(child_rowset.num_dels(), child_rowset.num_rows());
        total_rows += child_rowset.num_rows();
        total_size += child_rowset.data_size();
        total_num_dels += child_rowset.num_dels();
    }
    EXPECT_EQ(150, total_rows);
    EXPECT_EQ(1500, total_size);
    // Parent had 40 deletes on seg_0 and 10 on seg_1 = 50 total. Current publish materializes
    // that rowset-level anchor, and the largest-remainder allocator must conserve the sum.
    EXPECT_EQ(50, total_num_dels);
}

TEST_F(LakeServiceTest, test_splitting_tablet_split_count_too_large_fallback) {
    auto txn_log = generate_write_txn_log_with_segments({0}, {100}, {100}, {100});
    ASSERT_OK(_tablet_mgr->put_txn_log(txn_log));

    PublishVersionRequest publish_request;
    publish_request.set_base_version(1);
    publish_request.set_new_version(2);
    publish_request.add_tablet_ids(_tablet_id);
    publish_request.add_txn_ids(txn_log.txn_id());

    PublishVersionResponse response;
    _lake_service.publish_version(nullptr, &publish_request, &response, nullptr);
    ASSERT_EQ(0, response.status().status_code());

    ASSIGN_OR_ABORT(auto base_metadata, _tablet_mgr->get_tablet_metadata(_tablet_id, 2));
    ASSERT_GT(base_metadata->rowsets_size(), 0);
    auto dirty_metadata = std::make_shared<TabletMetadataPB>(*base_metadata);
    dirty_metadata->add_compaction_inputs()->CopyFrom(base_metadata->rowsets(0));
    auto* orphan_file = dirty_metadata->add_orphan_files();
    orphan_file->set_name("split_fallback_orphan.dat");
    orphan_file->set_size(1);
    dirty_metadata->set_prev_garbage_version(1);
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(dirty_metadata));

    ReshardingTabletInfoPB resharding_tablet_info;
    auto* splitting_tablet_info = resharding_tablet_info.mutable_splitting_tablet_info();
    splitting_tablet_info->set_old_tablet_id(_tablet_id);
    std::vector<int64_t> new_tablet_ids{next_id(), next_id(), next_id()};
    for (auto new_tablet_id : new_tablet_ids) {
        splitting_tablet_info->add_new_tablet_ids(new_tablet_id);
    }

    PublishVersionRequest reshard_request;
    reshard_request.set_base_version(2);
    reshard_request.set_new_version(3);
    auto* txn_info = reshard_request.add_txn_infos();
    txn_info->set_txn_id(next_id());
    txn_info->set_txn_type(TXN_TABLET_RESHARD);
    txn_info->set_combined_txn_log(false);
    txn_info->set_commit_time(12345);
    txn_info->set_force_publish(false);
    reshard_request.add_resharding_tablet_infos()->CopyFrom(resharding_tablet_info);

    PublishVersionResponse reshard_response;
    _lake_service.publish_version(nullptr, &reshard_request, &reshard_response, nullptr);
    ASSERT_EQ(0, reshard_response.status().status_code());
    ASSERT_EQ(1, reshard_response.tablet_ranges_size());

    ASSIGN_OR_ABORT(auto metadata_first, _tablet_mgr->get_tablet_metadata(new_tablet_ids.front(), 3));
    EXPECT_EQ(new_tablet_ids.front(), metadata_first->id());
    EXPECT_EQ(0, metadata_first->compaction_inputs_size());
    EXPECT_EQ(0, metadata_first->orphan_files_size());
    EXPECT_FALSE(metadata_first->has_prev_garbage_version());
    auto metadata_second = _tablet_mgr->get_tablet_metadata(new_tablet_ids[1], 3);
    EXPECT_TRUE(metadata_second.status().is_not_found());
    auto metadata_third = _tablet_mgr->get_tablet_metadata(new_tablet_ids[2], 3);
    EXPECT_TRUE(metadata_third.status().is_not_found());
}

TEST_F(LakeServiceTest, test_publish_merging_tablet) {
    const int64_t old_tablet_id_1 = _tablet_id;
    const int64_t old_tablet_id_2 = next_id();
    const int64_t new_tablet_id = next_id();

    create_tablet_metadata_with_range(old_tablet_id_1, 2, 0, 50);
    create_tablet_metadata_with_range(old_tablet_id_2, 2, 50, 100);

    ReshardingTabletInfoPB resharding_tablet_info;
    auto* merging_tablet_info = resharding_tablet_info.mutable_merging_tablet_info();
    merging_tablet_info->add_old_tablet_ids(old_tablet_id_1);
    merging_tablet_info->add_old_tablet_ids(old_tablet_id_2);
    merging_tablet_info->set_new_tablet_id(new_tablet_id);

    {
        PublishVersionRequest publish_request;
        publish_request.set_base_version(2);
        publish_request.set_new_version(3);

        auto* txn_info = publish_request.add_txn_infos();
        txn_info->set_txn_id(next_id());
        txn_info->set_txn_type(TXN_TABLET_RESHARD);
        txn_info->set_combined_txn_log(false);
        txn_info->set_commit_time(12345);
        txn_info->set_force_publish(false);

        publish_request.add_resharding_tablet_infos()->CopyFrom(resharding_tablet_info);

        {
            SyncPoint::GetInstance()->SetCallBack("ThreadPool::do_submit:1", [](void* arg) { *(int64_t*)arg = 0; });
            SyncPoint::GetInstance()->EnableProcessing();
            DeferOp defer([]() {
                SyncPoint::GetInstance()->ClearCallBack("ThreadPool::do_submit:1");
                SyncPoint::GetInstance()->DisableProcessing();
            });

            PublishVersionResponse response;
            _lake_service.publish_version(nullptr, &publish_request, &response, nullptr);
            ASSERT_EQ(2, response.failed_tablets_size());
            EXPECT_NE(0, response.status().status_code()) << response.status().error_msgs(0);
        }

        {
            class MockRunnable : public Runnable {
            public:
                MockRunnable() {}
                virtual ~MockRunnable() override {}
                virtual void run() override {}
                virtual void cancel() override {}
            };

            SyncPoint::GetInstance()->SetCallBack("ThreadPool::do_submit:replace_task", [](void* arg) {
                auto ptr = (*(std::shared_ptr<Runnable>*)arg);
                ptr->cancel();
                (*(std::shared_ptr<Runnable>*)arg) = std::make_shared<MockRunnable>();
            });
            SyncPoint::GetInstance()->EnableProcessing();
            DeferOp defer([]() {
                SyncPoint::GetInstance()->ClearCallBack("ThreadPool::do_submit:replace_task");
                SyncPoint::GetInstance()->DisableProcessing();
            });

            PublishVersionResponse response;
            _lake_service.publish_version(nullptr, &publish_request, &response, nullptr);
            ASSERT_EQ(2, response.failed_tablets_size());
            EXPECT_NE(0, response.status().status_code()) << response.status().error_msgs(0);
        }

        {
            PublishVersionResponse response;
            _lake_service.publish_version(nullptr, &publish_request, &response, nullptr);
            ASSERT_EQ(0, response.failed_tablets_size());
            EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
            ASSERT_EQ(1, response.tablet_ranges_size());
            ASSERT_EQ(0, response.tablet_metas_size());

            ASSIGN_OR_ABORT(auto old_metadata_1, _tablet_mgr->get_tablet_metadata(old_tablet_id_1, 3));
            ASSERT_EQ(3, old_metadata_1->version());
            ASSERT_EQ(old_metadata_1->rowsets(0).segment_metas_size(), old_metadata_1->rowsets(0).segment_metas_size());
            EXPECT_TRUE(old_metadata_1->rowsets(0).segment_metas(0).shared());
            ASSIGN_OR_ABORT(auto old_metadata_2, _tablet_mgr->get_tablet_metadata(old_tablet_id_2, 3));
            ASSERT_EQ(3, old_metadata_2->version());
            ASSERT_EQ(old_metadata_2->rowsets(0).segment_metas_size(), old_metadata_2->rowsets(0).segment_metas_size());
            EXPECT_TRUE(old_metadata_2->rowsets(0).segment_metas(0).shared());
            ASSIGN_OR_ABORT(auto new_metadata, _tablet_mgr->get_tablet_metadata(new_tablet_id, 3));
            ASSERT_EQ(new_tablet_id, new_metadata->id());
            ASSERT_EQ(2, new_metadata->rowsets_size());
            ASSERT_EQ(3, new_metadata->next_rowset_id());
            ASSERT_TRUE(new_metadata->has_range());
            ASSERT_TRUE(new_metadata->range().has_lower_bound());
            ASSERT_TRUE(new_metadata->range().has_upper_bound());
            EXPECT_EQ(new_metadata->range().lower_bound().SerializeAsString(),
                      generate_sort_key(0).SerializeAsString());
            EXPECT_EQ(new_metadata->range().upper_bound().SerializeAsString(),
                      generate_sort_key(100).SerializeAsString());
            ASSERT_TRUE(new_metadata->rowsets(0).has_range());
            ASSERT_TRUE(new_metadata->rowsets(1).has_range());
            std::set<std::string> actual_ranges;
            for (const auto& rowset : new_metadata->rowsets()) {
                actual_ranges.insert(rowset.range().SerializeAsString());
            }
            EXPECT_EQ((std::set<std::string>{old_metadata_1->range().SerializeAsString(),
                                             old_metadata_2->range().SerializeAsString()}),
                      actual_ranges);
        }

        {
            publish_request.set_enable_aggregate_publish(true);
            PublishVersionResponse response;
            _lake_service.publish_version(nullptr, &publish_request, &response, nullptr);
            ASSERT_EQ(0, response.failed_tablets_size());
            EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
            ASSERT_EQ(3, response.tablet_metas_size());
            ASSERT_EQ(1, response.tablet_ranges_size());
        }
    }

    // Test cross publish
    {
        PublishVersionRequest publish_request;
        publish_request.set_base_version(3);
        publish_request.set_new_version(4);
        int64_t txn_id = next_id();

        TxnLog log1;
        log1.set_tablet_id(old_tablet_id_1);
        log1.set_partition_id(_partition_id);
        log1.set_txn_id(txn_id);
        auto* seg_meta1 = log1.mutable_op_write()->mutable_rowset()->add_segment_metas();
        seg_meta1->set_filename(generate_segment_file_for_tablet(old_tablet_id_1, txn_id));
        seg_meta1->set_size(1024);
        seg_meta1->mutable_deprecated_sort_key_min()->CopyFrom(generate_sort_key(0));
        seg_meta1->mutable_deprecated_sort_key_max()->CopyFrom(generate_sort_key(10));
        seg_meta1->set_num_rows(10);
        seg_meta1->set_segment_idx(0);
        auto* rowset1 = log1.mutable_op_write()->mutable_rowset();
        rowset1->set_data_size(100);
        rowset1->set_num_rows(10);
        rowset1->set_overlapped(false);
        lake::tablet_reshard_helper::ensure_rowset_uid(rowset1);
        ASSERT_OK(_tablet_mgr->put_txn_log(log1));

        TxnLog log2;
        log2.set_tablet_id(old_tablet_id_2);
        log2.set_partition_id(_partition_id);
        log2.set_txn_id(txn_id);
        auto* seg_meta2 = log2.mutable_op_write()->mutable_rowset()->add_segment_metas();
        seg_meta2->set_filename(generate_segment_file_for_tablet(old_tablet_id_2, txn_id));
        seg_meta2->set_size(1024);
        seg_meta2->mutable_deprecated_sort_key_min()->CopyFrom(generate_sort_key(50));
        seg_meta2->mutable_deprecated_sort_key_max()->CopyFrom(generate_sort_key(60));
        seg_meta2->set_num_rows(10);
        seg_meta2->set_segment_idx(0);
        auto* rowset2 = log2.mutable_op_write()->mutable_rowset();
        rowset2->set_data_size(100);
        rowset2->set_num_rows(10);
        rowset2->set_overlapped(false);
        lake::tablet_reshard_helper::ensure_rowset_uid(rowset2);
        ASSERT_OK(_tablet_mgr->put_txn_log(log2));

        publish_request.add_txn_ids(txn_id);
        publish_request.add_rebuild_pindex_tablet_ids(old_tablet_id_1);
        publish_request.add_resharding_tablet_infos()->CopyFrom(resharding_tablet_info);

        {
            std::atomic<bool> saw_rebuild_pindex{false};
            std::atomic<int> inspected_txn_size{0};
            SyncPoint::GetInstance()->SetCallBack("LakeServiceImpl::publish_version:before_publish", [&](void* arg) {
                auto* txns = static_cast<std::vector<TxnInfoPB>*>(arg);
                if (txns == nullptr || txns->empty()) {
                    return;
                }
                inspected_txn_size.store(txns->size(), std::memory_order_relaxed);
                saw_rebuild_pindex.store((*txns)[0].rebuild_pindex(), std::memory_order_relaxed);
            });
            SyncPoint::GetInstance()->EnableProcessing();
            DeferOp defer([]() {
                SyncPoint::GetInstance()->ClearCallBack("LakeServiceImpl::publish_version:before_publish");
                SyncPoint::GetInstance()->DisableProcessing();
            });

            PublishVersionResponse response;
            _lake_service.publish_version(nullptr, &publish_request, &response, nullptr);
            ASSERT_EQ(0, response.failed_tablets_size());
            EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
            ASSERT_EQ(1, inspected_txn_size.load(std::memory_order_relaxed));
            EXPECT_TRUE(saw_rebuild_pindex.load(std::memory_order_relaxed));

            StorageEngine::instance()->wait_storage_cleanup_tasks();
            EXPECT_FALSE(fs::path_exist(_tablet_mgr->txn_log_location(old_tablet_id_1, txn_id)));
            EXPECT_FALSE(fs::path_exist(_tablet_mgr->txn_log_location(old_tablet_id_2, txn_id)));
        }

        {
            publish_request.set_enable_aggregate_publish(true);
            PublishVersionResponse response;
            _lake_service.publish_version(nullptr, &publish_request, &response, nullptr);
            ASSERT_EQ(0, response.failed_tablets_size());
            EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
        }
    }
}

TEST_F(LakeServiceTest, test_publish_merging_tablet_pk_delvec_merge) {
    const int64_t old_tablet_id_1 = next_id();
    const int64_t old_tablet_id_2 = next_id();
    const int64_t new_tablet_id = next_id();

    create_pk_tablet_with_delvec_range(old_tablet_id_1, 2, 0, 50);
    create_pk_tablet_with_delvec_range(old_tablet_id_2, 2, 50, 100);

    ReshardingTabletInfoPB resharding_tablet_info;
    auto* merging_tablet_info = resharding_tablet_info.mutable_merging_tablet_info();
    merging_tablet_info->add_old_tablet_ids(old_tablet_id_1);
    merging_tablet_info->add_old_tablet_ids(old_tablet_id_2);
    merging_tablet_info->set_new_tablet_id(new_tablet_id);

    PublishVersionRequest publish_request;
    publish_request.set_base_version(2);
    publish_request.set_new_version(3);
    auto* txn_info = publish_request.add_txn_infos();
    txn_info->set_txn_id(next_id());
    txn_info->set_txn_type(TXN_TABLET_RESHARD);
    txn_info->set_combined_txn_log(false);
    txn_info->set_commit_time(12345);
    txn_info->set_force_publish(false);
    publish_request.add_resharding_tablet_infos()->CopyFrom(resharding_tablet_info);

    PublishVersionResponse response;
    _lake_service.publish_version(nullptr, &publish_request, &response, nullptr);
    ASSERT_EQ(0, response.failed_tablets_size());
    EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);

    ASSIGN_OR_ABORT(auto old_meta_1, _tablet_mgr->get_tablet_metadata(old_tablet_id_1, 2));
    ASSIGN_OR_ABORT(auto old_meta_2, _tablet_mgr->get_tablet_metadata(old_tablet_id_2, 2));

    uint64_t old_size_sum = 0;
    for (const auto& [_, file] : old_meta_1->delvec_meta().version_to_file()) {
        old_size_sum += file.size();
    }
    for (const auto& [_, file] : old_meta_2->delvec_meta().version_to_file()) {
        old_size_sum += file.size();
    }

    ASSIGN_OR_ABORT(auto new_meta, _tablet_mgr->get_tablet_metadata(new_tablet_id, 3));
    ASSERT_EQ(1, new_meta->delvec_meta().version_to_file_size());
    ASSERT_EQ(2, new_meta->delvec_meta().delvecs_size());
    auto iter = new_meta->delvec_meta().version_to_file().find(3);
    ASSERT_TRUE(iter != new_meta->delvec_meta().version_to_file().end());
    EXPECT_EQ(old_size_sum, iter->second.size());

    for (const auto& [_, page] : new_meta->delvec_meta().delvecs()) {
        EXPECT_EQ(3, page.version());
        EXPECT_LE(page.offset() + page.size(), iter->second.size());
    }
}

TEST_F(LakeServiceTest, test_publish_identical_tablet) {
    {
        auto txn_log = generate_write_txn_log(1, 100, 100);
        ASSERT_OK(_tablet_mgr->put_txn_log(txn_log));

        PublishVersionRequest publish_request;
        publish_request.set_base_version(1);
        publish_request.set_new_version(2);
        publish_request.add_tablet_ids(_tablet_id);
        publish_request.add_txn_ids(txn_log.txn_id());

        {
            PublishVersionResponse response;
            _lake_service.publish_version(nullptr, &publish_request, &response, nullptr);
            ASSERT_EQ(0, response.failed_tablets_size());
            EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
            ASSERT_EQ(0, response.tablet_metas_size());
            ASSERT_EQ(0, response.tablet_ranges_size());
        }

        {
            publish_request.set_enable_aggregate_publish(true);
            PublishVersionResponse response;
            _lake_service.publish_version(nullptr, &publish_request, &response, nullptr);
            ASSERT_EQ(0, response.failed_tablets_size());
            EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
            ASSERT_EQ(1, response.tablet_metas_size());
            ASSERT_EQ(0, response.tablet_ranges_size());
        }
    }

    ReshardingTabletInfoPB resharding_tablet_info;
    auto* identical_tablet_info = resharding_tablet_info.mutable_identical_tablet_info();
    identical_tablet_info->set_old_tablet_id(_tablet_id);
    identical_tablet_info->set_new_tablet_id(next_id());

    {
        PublishVersionRequest publish_request;
        publish_request.set_base_version(2);
        publish_request.set_new_version(3);

        auto* txn_info = publish_request.add_txn_infos();
        txn_info->set_txn_id(next_id());
        txn_info->set_txn_type(TXN_TABLET_RESHARD);
        txn_info->set_combined_txn_log(false);
        txn_info->set_commit_time(12345);
        txn_info->set_force_publish(false);

        publish_request.add_resharding_tablet_infos()->CopyFrom(resharding_tablet_info);

        {
            SyncPoint::GetInstance()->SetCallBack("ThreadPool::do_submit:1", [](void* arg) { *(int64_t*)arg = 0; });
            SyncPoint::GetInstance()->EnableProcessing();
            DeferOp defer([]() {
                SyncPoint::GetInstance()->ClearCallBack("ThreadPool::do_submit:1");
                SyncPoint::GetInstance()->DisableProcessing();
            });

            PublishVersionResponse response;
            _lake_service.publish_version(nullptr, &publish_request, &response, nullptr);
            ASSERT_EQ(1, response.failed_tablets_size());
            EXPECT_NE(0, response.status().status_code()) << response.status().error_msgs(0);
        }

        {
            class MockRunnable : public Runnable {
            public:
                MockRunnable() {}
                virtual ~MockRunnable() override {}
                virtual void run() override {}
                virtual void cancel() override {}
            };

            SyncPoint::GetInstance()->SetCallBack("ThreadPool::do_submit:replace_task", [](void* arg) {
                auto ptr = (*(std::shared_ptr<Runnable>*)arg);
                ptr->cancel();
                (*(std::shared_ptr<Runnable>*)arg) = std::make_shared<MockRunnable>();
            });
            SyncPoint::GetInstance()->EnableProcessing();
            DeferOp defer([]() {
                SyncPoint::GetInstance()->ClearCallBack("ThreadPool::do_submit:replace_task");
                SyncPoint::GetInstance()->DisableProcessing();
            });

            PublishVersionResponse response;
            _lake_service.publish_version(nullptr, &publish_request, &response, nullptr);
            ASSERT_EQ(1, response.failed_tablets_size());
            EXPECT_NE(0, response.status().status_code()) << response.status().error_msgs(0);
        }

        {
            PublishVersionResponse response;
            _lake_service.publish_version(nullptr, &publish_request, &response, nullptr);
            ASSERT_EQ(0, response.failed_tablets_size());
            EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
            ASSERT_EQ(0, response.tablet_metas_size());
            ASSERT_EQ(0, response.tablet_ranges_size());
        }

        {
            publish_request.set_enable_aggregate_publish(true);
            PublishVersionResponse response;
            _lake_service.publish_version(nullptr, &publish_request, &response, nullptr);
            ASSERT_EQ(0, response.failed_tablets_size());
            EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
            ASSERT_EQ(2, response.tablet_metas_size());
            ASSERT_EQ(0, response.tablet_ranges_size());
        }
    }

    // Test cross publish
    {
        auto txn_log = generate_write_txn_log(1, 100, 100);
        ASSERT_OK(_tablet_mgr->put_txn_log(txn_log));

        PublishVersionRequest publish_request;
        publish_request.set_base_version(3);
        publish_request.set_new_version(4);
        publish_request.add_txn_ids(txn_log.txn_id());
        publish_request.add_resharding_tablet_infos()->CopyFrom(resharding_tablet_info);

        {
            PublishVersionResponse response;
            _lake_service.publish_version(nullptr, &publish_request, &response, nullptr);
            ASSERT_EQ(0, response.failed_tablets_size());
            EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
            ASSERT_EQ(0, response.tablet_metas_size());
            ASSERT_EQ(0, response.tablet_ranges_size());

            StorageEngine::instance()->wait_storage_cleanup_tasks();
            EXPECT_FALSE(fs::path_exist(_tablet_mgr->txn_log_location(_tablet_id, txn_log.txn_id())));
        }

        {
            publish_request.set_enable_aggregate_publish(true);
            PublishVersionResponse response;
            _lake_service.publish_version(nullptr, &publish_request, &response, nullptr);
            ASSERT_EQ(0, response.failed_tablets_size());
            EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
            ASSERT_EQ(1, response.tablet_metas_size());
            ASSERT_EQ(0, response.tablet_ranges_size());
        }
    }
}

TEST_F(LakeServiceTest, test_publish_identical_tablet_clears_inherited_garbage) {
    auto txn_log = generate_write_txn_log(1, 100, 100);
    ASSERT_OK(_tablet_mgr->put_txn_log(txn_log));

    PublishVersionRequest publish_request;
    publish_request.set_base_version(1);
    publish_request.set_new_version(2);
    publish_request.add_tablet_ids(_tablet_id);
    publish_request.add_txn_ids(txn_log.txn_id());

    PublishVersionResponse response;
    _lake_service.publish_version(nullptr, &publish_request, &response, nullptr);
    ASSERT_EQ(0, response.status().status_code());

    ASSIGN_OR_ABORT(auto base_metadata, _tablet_mgr->get_tablet_metadata(_tablet_id, 2));
    ASSERT_GT(base_metadata->rowsets_size(), 0);
    auto dirty_metadata = std::make_shared<TabletMetadataPB>(*base_metadata);
    dirty_metadata->add_compaction_inputs()->CopyFrom(base_metadata->rowsets(0));
    auto* orphan_file = dirty_metadata->add_orphan_files();
    orphan_file->set_name("identical_orphan.dat");
    orphan_file->set_size(1);
    dirty_metadata->set_prev_garbage_version(1);
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(dirty_metadata));

    ReshardingTabletInfoPB resharding_tablet_info;
    auto* identical_tablet_info = resharding_tablet_info.mutable_identical_tablet_info();
    identical_tablet_info->set_old_tablet_id(_tablet_id);
    const int64_t new_tablet_id = next_id();
    identical_tablet_info->set_new_tablet_id(new_tablet_id);

    PublishVersionRequest reshard_request;
    reshard_request.set_base_version(2);
    reshard_request.set_new_version(3);
    auto* txn_info = reshard_request.add_txn_infos();
    txn_info->set_txn_id(next_id());
    txn_info->set_txn_type(TXN_TABLET_RESHARD);
    txn_info->set_combined_txn_log(false);
    txn_info->set_commit_time(12345);
    txn_info->set_force_publish(false);
    reshard_request.add_resharding_tablet_infos()->CopyFrom(resharding_tablet_info);

    PublishVersionResponse reshard_response;
    _lake_service.publish_version(nullptr, &reshard_request, &reshard_response, nullptr);
    ASSERT_EQ(0, reshard_response.status().status_code());

    ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(new_tablet_id, 3));
    EXPECT_EQ(0, metadata->compaction_inputs_size());
    EXPECT_EQ(0, metadata->orphan_files_size());
    EXPECT_FALSE(metadata->has_prev_garbage_version());
}

TEST_F(LakeServiceTest, test_abort) {
    std::vector<TxnLog> logs;

    // Empty TxnLog
    {
        auto txn_id = next_id();
        TxnLog log;
        log.set_tablet_id(_tablet_id);
        log.set_txn_id(txn_id);
        ASSERT_OK(_tablet_mgr->put_txn_log(log));

        logs.emplace_back(log);
    }

    // Write txn log
    {
        auto txn_id = next_id();
        TxnLog log;
        log.set_tablet_id(_tablet_id);
        log.set_txn_id(txn_id);
        log.mutable_op_write()->mutable_rowset()->add_segment_metas()->set_filename(generate_segment_file(txn_id));
        log.mutable_op_write()->mutable_rowset()->add_segment_metas()->set_filename(generate_segment_file(txn_id));
        log.mutable_op_write()->mutable_rowset()->set_data_size(4096);
        log.mutable_op_write()->mutable_rowset()->set_num_rows(101);
        log.mutable_op_write()->mutable_rowset()->set_overlapped(true);
        log.mutable_op_write()->add_ssts()->set_name(generate_sst_file(txn_id));
        log.mutable_op_write()->add_ssts(); // a segment without a pre-built sstable
        ASSERT_OK(_tablet_mgr->put_txn_log(log));

        logs.emplace_back(log);
    }
    // Compaction txn log
    {
        auto txn_id = next_id();
        TxnLog log;
        log.set_tablet_id(_tablet_id);
        log.set_txn_id(txn_id);
        log.mutable_op_compaction()->mutable_output_rowset()->set_overlapped(false);
        log.mutable_op_compaction()->mutable_output_rowset()->set_num_rows(101);
        log.mutable_op_compaction()->mutable_output_rowset()->set_data_size(4096);
        log.mutable_op_compaction()->mutable_output_rowset()->add_segment_metas()->set_filename(
                generate_segment_file(txn_id));
        log.mutable_op_compaction()->mutable_output_rowset()->add_segment_metas()->set_filename(
                generate_segment_file(txn_id));
        log.mutable_op_compaction()->set_new_segment_offset(0);
        log.mutable_op_compaction()->set_new_segment_count(2);
        log.mutable_op_compaction()->add_ssts()->set_name(generate_sst_file(txn_id));
        log.mutable_op_compaction()->add_ssts()->set_name(generate_sst_file(txn_id));
        ASSERT_OK(_tablet_mgr->put_txn_log(log));

        logs.emplace_back(log);
    }
    // Schema change txn log
    {
        auto txn_id = next_id();
        TxnLog log;
        log.set_tablet_id(_tablet_id);
        log.set_txn_id(txn_id);
        log.mutable_op_schema_change()->add_rowsets()->add_segment_metas()->set_filename(generate_segment_file(txn_id));
        log.mutable_op_schema_change()->add_rowsets()->add_segment_metas()->set_filename(generate_segment_file(txn_id));
        ASSERT_OK(_tablet_mgr->put_txn_log(log));

        logs.emplace_back(log);
    }

    AbortTxnRequest request;
    request.add_tablet_ids(_tablet_id);
    request.set_skip_cleanup(false);
    for (auto&& log : logs) {
        request.add_txn_ids(log.txn_id());
    }

    {
        TEST_ENABLE_ERROR_POINT("TabletManager::load_txn_log", Status::IOError("injected get txn log error"));
        SyncPoint::GetInstance()->EnableProcessing();

        DeferOp defer([]() {
            TEST_DISABLE_ERROR_POINT("TabletManager::load_txn_log");
            SyncPoint::GetInstance()->DisableProcessing();
        });

        AbortTxnResponse response;
        _lake_service.abort_txn(nullptr, &request, &response, nullptr);
    }
    {
        AbortTxnResponse response;
        _lake_service.abort_txn(nullptr, &request, &response, nullptr);
    }

    StorageEngine::instance()->wait_storage_cleanup_tasks();

    // TxnLog`s and segments should have been deleted
    for (auto&& log : logs) {
        for (auto&& s : log.op_write().rowset().segment_metas()) {
            EXPECT_FALSE(fs::path_exist(_tablet_mgr->segment_location(_tablet_id, s.filename())));
        }
        for (auto&& s : log.op_compaction().output_rowset().segment_metas()) {
            EXPECT_FALSE(fs::path_exist(_tablet_mgr->segment_location(_tablet_id, s.filename())));
        }
        for (auto&& f : log.op_write().ssts()) {
            if (!f.name().empty()) {
                EXPECT_FALSE(fs::path_exist(_tablet_mgr->sst_location(_tablet_id, f.name())));
            }
        }
        for (auto&& f : log.op_compaction().ssts()) {
            EXPECT_FALSE(fs::path_exist(_tablet_mgr->sst_location(_tablet_id, f.name())));
        }
        for (auto&& r : log.op_schema_change().rowsets()) {
            for (auto&& s : r.segment_metas()) {
                EXPECT_FALSE(fs::path_exist(_tablet_mgr->segment_location(_tablet_id, s.filename())));
            }
        }
        EXPECT_FALSE(fs::path_exist(_tablet_mgr->txn_log_location(_tablet_id, log.txn_id())));
    }

    // Send AbortTxn request again
    {
        AbortTxnResponse response;
        _lake_service.abort_txn(nullptr, &request, &response, nullptr);
    }
    // Thread pool is full
    {
        SyncPoint::GetInstance()->SetCallBack("ThreadPool::do_submit:1", [](void* arg) { *(int64_t*)arg = 0; });
        SyncPoint::GetInstance()->EnableProcessing();

        DeferOp defer([]() {
            SyncPoint::GetInstance()->ClearCallBack("ThreadPool::do_submit:1");
            SyncPoint::GetInstance()->DisableProcessing();
        });

        AbortTxnResponse response;
        _lake_service.abort_txn(nullptr, &request, &response, nullptr);
    }
}

TEST_F(LakeServiceTest, test_delete_tablet) {
    brpc::Controller cntl;
    DeleteTabletRequest request;
    DeleteTabletResponse response;
    request.add_tablet_ids(_tablet_id);
    _lake_service.delete_tablet(&cntl, &request, &response, nullptr);
    ASSERT_FALSE(cntl.Failed()) << cntl.ErrorText();
    ASSERT_EQ(0, response.failed_tablets_size());
    EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
}

TEST_F(LakeServiceTest, test_drop_tablet_cache) {
    // normal path
    {
        DropTabletCacheRequest request;
        DropTabletCacheResponse response;
        auto* tablet = request.add_tablets();
        tablet->set_tablet_id(_tablet_id);
        tablet->set_version(3);
        brpc::Controller cntl;
        CountDownLatch latch(1);
        auto done = brpc::NewCallback(&latch, &CountDownLatch::count_down);
        _lake_service.drop_tablet_cache(&cntl, &request, &response, done);
        latch.wait();
        ASSERT_FALSE(cntl.Failed()) << cntl.ErrorText();
        EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
    }

    // missing tablets
    {
        brpc::Controller cntl;
        DropTabletCacheRequest request;
        DropTabletCacheResponse response;
        _lake_service.drop_tablet_cache(&cntl, &request, &response, nullptr);
        ASSERT_TRUE(cntl.Failed());
        ASSERT_EQ("missing tablets", cntl.ErrorText());
    }

    // thread pool is null
    {
        SyncPoint::GetInstance()->SetCallBack("LakeServiceImpl::drop_tablet_cache:thread_pool",
                                              [](void* arg) { *(ThreadPool**)arg = nullptr; });
        SyncPoint::GetInstance()->EnableProcessing();
        DeferOp defer([]() {
            SyncPoint::GetInstance()->ClearCallBack("LakeServiceImpl::drop_tablet_cache:thread_pool");
            SyncPoint::GetInstance()->DisableProcessing();
        });

        brpc::Controller cntl;
        DropTabletCacheRequest request;
        DropTabletCacheResponse response;
        auto* tablet = request.add_tablets();
        tablet->set_tablet_id(_tablet_id);
        tablet->set_version(3);
        _lake_service.drop_tablet_cache(&cntl, &request, &response, nullptr);
        ASSERT_TRUE(cntl.Failed());
        ASSERT_EQ("no thread pool to run task", cntl.ErrorText());
    }
}

// At most two requests are on the pool at a time, and one of its threads stays free for drop_table and delete_tablet.
// A request over the limit takes neither a thread nor a queue slot, and runs once a request on the pool has finished.
// A request with only tablets at version 1 has nothing to drop and does not wait at all. A request that does not get
// its turn within its wait gives up without running a task.
TEST_F(LakeServiceTest, test_drop_tablet_cache_limits_requests_on_pool) {
    struct PoolCase {
        int max_threads;
        int max_requests;
    };
    for (const auto& pool_case : {PoolCase{4, 2}, PoolCase{2, 1}}) {
        SCOPED_TRACE(pool_case.max_threads);
        // Declared before the pool, whose workers use them until it is destroyed.
        std::atomic<int> task_runs{0};
        std::atomic<int> waits_for_pool{0};
        std::atomic<bool> released{false};
        std::atomic<bool> other_work_ran{false};
        // Long enough for the request over the limit to get its turn; shortened for the request that is to give up.
        std::atomic<int64_t> max_wait_ms{5 * 60 * 1000};
        std::unique_ptr<ThreadPool> pool;
        ASSERT_OK(ThreadPoolBuilder("drop_cache_limit_test")
                          .set_min_threads(0)
                          .set_max_threads(pool_case.max_threads)
                          .set_max_queue_size(8)
                          .build(&pool));
        auto* raw_pool = pool.get();

        SyncPoint::GetInstance()->SetCallBack("LakeServiceImpl::drop_tablet_cache:thread_pool",
                                              [&](void* arg) { *(ThreadPool**)arg = raw_pool; });
        SyncPoint::GetInstance()->SetCallBack("LakeServiceImpl::drop_tablet_cache:task_run", [&](void*) {
            task_runs++;
            while (!released.load()) {
                std::this_thread::sleep_for(std::chrono::milliseconds(10));
            }
        });
        SyncPoint::GetInstance()->SetCallBack("LakeServiceImpl::drop_tablet_cache:wait_for_pool",
                                              [&](void*) { waits_for_pool++; });
        SyncPoint::GetInstance()->SetCallBack("LakeServiceImpl::drop_tablet_cache:max_wait_ms",
                                              [&](void* arg) { *(int64_t*)arg = max_wait_ms.load(); });
        SyncPoint::GetInstance()->EnableProcessing();
        DeferOp defer([&]() {
            released = true;
            SyncPoint::GetInstance()->ClearCallBack("LakeServiceImpl::drop_tablet_cache:thread_pool");
            SyncPoint::GetInstance()->ClearCallBack("LakeServiceImpl::drop_tablet_cache:task_run");
            SyncPoint::GetInstance()->ClearCallBack("LakeServiceImpl::drop_tablet_cache:wait_for_pool");
            SyncPoint::GetInstance()->ClearCallBack("LakeServiceImpl::drop_tablet_cache:max_wait_ms");
            SyncPoint::GetInstance()->DisableProcessing();
        });

        auto drop_cache = [&](int64_t tablet_id, int64_t version, DropTabletCacheResponse* response) {
            DropTabletCacheRequest request;
            auto* tablet = request.add_tablets();
            tablet->set_tablet_id(tablet_id);
            tablet->set_version(version);
            brpc::Controller cntl;
            _lake_service.drop_tablet_cache(&cntl, &request, response, nullptr);
            EXPECT_FALSE(cntl.Failed()) << cntl.ErrorText();
        };

        std::vector<DropTabletCacheResponse> responses(pool_case.max_requests + 1);
        DropTabletCacheResponse empty_response;
        std::atomic<bool> empty_returned{false};
        DropTabletCacheResponse timed_out_response;
        std::atomic<bool> timed_out_returned{false};
        std::vector<bthread_t> requests;
        // Runs on every path, so that a failed wait does not leave a bthread behind that uses this stack.
        auto join_all = [&]() {
            released = true;
            for (auto tid : requests) {
                bthread_join(tid, nullptr);
            }
            requests.clear();
        };
        DeferOp defer_join(join_all);
        constexpr int64_t kWaitTimeoutUs = 30 * 1000 * 1000;

        for (int i = 0; i < pool_case.max_requests; i++) {
            ASSIGN_OR_ABORT(auto tid,
                            bthreads::start_bthread([&, i]() { drop_cache(_tablet_id + i, 3, &responses[i]); }));
            requests.push_back(tid);
        }
        ASSERT_TRUE(
                Awaitility().timeout(kWaitTimeoutUs).until([&] { return task_runs.load() == pool_case.max_requests; }));

        // The request over the limit waits for its turn. The requests are sent from bthreads so that a broken limit
        // fails the waits below instead of blocking the thread that lets the running requests finish.
        ASSIGN_OR_ABORT(auto over_limit, bthreads::start_bthread([&]() {
                            drop_cache(_tablet_id + pool_case.max_requests, 3, &responses.back());
                        }));
        requests.push_back(over_limit);
        ASSERT_TRUE(Awaitility().timeout(kWaitTimeoutUs).until([&] { return waits_for_pool.load() > 0; }))
                << "task_runs=" << task_runs.load();
        EXPECT_EQ(pool_case.max_requests, task_runs.load());

        // The free thread serves the other work of the pool.
        ASSERT_OK(raw_pool->submit_func([&]() { other_work_ran = true; }));
        ASSERT_TRUE(Awaitility().timeout(kWaitTimeoutUs).until([&] { return other_work_ran.load(); }));

        // A request whose tablets are all at version 1 answers at once, without a task.
        ASSIGN_OR_ABORT(auto empty, bthreads::start_bthread([&]() {
                            drop_cache(_tablet_id + pool_case.max_requests + 1, 1, &empty_response);
                            empty_returned = true;
                        }));
        requests.push_back(empty);
        ASSERT_TRUE(Awaitility().timeout(kWaitTimeoutUs).until([&] { return empty_returned.load(); }));
        EXPECT_EQ(0, empty_response.status().status_code());
        EXPECT_EQ(pool_case.max_requests, task_runs.load());

        // A request that does not get its turn within its wait gives up and leaves the files to the cache's own
        // eviction.
        max_wait_ms = 100;
        ASSIGN_OR_ABORT(auto timed_out, bthreads::start_bthread([&]() {
                            drop_cache(_tablet_id + pool_case.max_requests + 2, 3, &timed_out_response);
                            timed_out_returned = true;
                        }));
        requests.push_back(timed_out);
        ASSERT_TRUE(Awaitility().timeout(kWaitTimeoutUs).until([&] { return timed_out_returned.load(); }));
        EXPECT_TRUE(Status(timed_out_response.status()).is_time_out()) << timed_out_response.status().DebugString();
        EXPECT_EQ(pool_case.max_requests, task_runs.load());

        join_all();
        EXPECT_EQ(pool_case.max_requests + 1, task_runs.load());
        for (const auto& response : responses) {
            EXPECT_EQ(0, response.status().status_code());
        }
    }
}

TEST_F(LakeServiceTest, test_delete_txn_log) {
    // missing tablet_ids
    {
        brpc::Controller cntl;
        DeleteTxnLogRequest request;
        DeleteTxnLogResponse response;
        _lake_service.delete_txn_log(&cntl, &request, &response, nullptr);
        ASSERT_TRUE(cntl.Failed());
        ASSERT_EQ("missing tablet_ids", cntl.ErrorText());
    }

    // missing txn_ids
    {
        brpc::Controller cntl;
        DeleteTxnLogRequest request;
        DeleteTxnLogResponse response;
        request.add_tablet_ids(_tablet_id);
        _lake_service.delete_txn_log(&cntl, &request, &response, nullptr);
        ASSERT_TRUE(cntl.Failed());
        ASSERT_EQ("neither txn_ids nor txn_infos is set, one of them must be set", cntl.ErrorText());
    }

    // test normal
    {
        std::vector<TxnLog> logs;

        // TxnLog with 2 segments
        logs.emplace_back(generate_write_txn_log(2, 101, 4096));
        ASSERT_OK(_tablet_mgr->put_txn_log(logs.back()));

        brpc::Controller cntl;
        DeleteTxnLogRequest request;
        DeleteTxnLogResponse response;
        request.add_tablet_ids(_tablet_id);
        request.add_txn_ids(logs.back().txn_id());
        _lake_service.delete_txn_log(&cntl, &request, &response, nullptr);
        ASSERT_FALSE(cntl.Failed()) << cntl.ErrorText();
        StorageEngine::instance()->wait_storage_cleanup_tasks();
        auto path = _tablet_mgr->txn_log_location(_tablet_id, logs.back().txn_id());
        ASSERT_EQ(TStatusCode::NOT_FOUND, FileSystem::Default()->path_exists(path).code());
    }
    // test delete txn log with new API
    {
        std::vector<TxnLog> logs;

        logs.emplace_back(generate_write_txn_log(2, 101, 4096));
        ASSERT_OK(_tablet_mgr->put_txn_log(logs.back()));

        brpc::Controller cntl;
        DeleteTxnLogRequest request;
        DeleteTxnLogResponse response;
        request.add_tablet_ids(_tablet_id);
        auto info = request.add_txn_infos();
        info->set_txn_id(logs.back().txn_id());
        info->set_combined_txn_log(false);
        _lake_service.delete_txn_log(&cntl, &request, &response, nullptr);
        ASSERT_FALSE(cntl.Failed()) << cntl.ErrorText();
        StorageEngine::instance()->wait_storage_cleanup_tasks();
        auto path = _tablet_mgr->txn_log_location(_tablet_id, logs.back().txn_id());
        ASSERT_EQ(TStatusCode::NOT_FOUND, FileSystem::Default()->path_exists(path).code());
    }
    // test delete combined txn log
    {
        CombinedTxnLogPB combined_txn_log_pb;
        combined_txn_log_pb.add_txn_logs()->CopyFrom(generate_write_txn_log(2, 101, 4096));
        ASSERT_OK(_tablet_mgr->put_combined_txn_log(combined_txn_log_pb));
        auto txn_id = combined_txn_log_pb.txn_logs(0).txn_id();

        brpc::Controller cntl;
        DeleteTxnLogRequest request;
        DeleteTxnLogResponse response;
        request.add_tablet_ids(_tablet_id);
        auto info = request.add_txn_infos();
        info->set_txn_id(txn_id);
        info->set_combined_txn_log(true);
        _lake_service.delete_txn_log(&cntl, &request, &response, nullptr);
        ASSERT_FALSE(cntl.Failed()) << cntl.ErrorText();
        StorageEngine::instance()->wait_storage_cleanup_tasks();
        auto log_path = _tablet_mgr->combined_txn_log_location(_tablet_id, txn_id);
        ASSERT_TRUE(FileSystem::Default()->path_exists(log_path).is_not_found());
    }
}

TEST_F(LakeServiceTest, test_delete_tablet_dir_not_exit) {
    ASSERT_OK(fs::remove_all(kRootLocation));
    brpc::Controller cntl;
    DeleteTabletRequest request;
    DeleteTabletResponse response;
    request.add_tablet_ids(_tablet_id);
    _lake_service.delete_tablet(&cntl, &request, &response, nullptr);
    ASSERT_FALSE(cntl.Failed()) << cntl.ErrorText();
    ASSERT_EQ(0, response.failed_tablets_size());
    EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
    // restore test directory
    ASSERT_OK(fs::create_directories(kRootLocation));
}

TEST_F(LakeServiceTest, test_compact) {
    auto compact = [this](::google::protobuf::RpcController* cntl, const CompactRequest* request,
                          CompactResponse* response) {
        CountDownLatch latch(1);
        auto cb = ::google::protobuf::NewCallback(&latch, &CountDownLatch::count_down);
        _lake_service.compact(cntl, request, response, cb);
        latch.wait();
    };

    auto txn_id = next_id();
    // missing tablet_ids
    {
        brpc::Controller cntl;
        CompactRequest request;
        CompactResponse response;
        // request.add_tablet_ids(_tablet_id);
        request.set_txn_id(txn_id);
        request.set_version(1);
        compact(&cntl, &request, &response);
        ASSERT_TRUE(cntl.Failed());
        ASSERT_EQ("missing tablet_ids", cntl.ErrorText());
    }
    // missing txn_id
    {
        brpc::Controller cntl;
        CompactRequest request;
        CompactResponse response;
        request.add_tablet_ids(_tablet_id);
        //request.set_txn_id(txn_id);
        request.set_version(1);
        compact(&cntl, &request, &response);
        ASSERT_TRUE(cntl.Failed());
        ASSERT_EQ("missing txn_id", cntl.ErrorText());
    }
    // missing version
    {
        brpc::Controller cntl;
        CompactRequest request;
        CompactResponse response;
        request.add_tablet_ids(_tablet_id);
        request.set_txn_id(txn_id);
        //request.set_version(1);
        compact(&cntl, &request, &response);
        ASSERT_TRUE(cntl.Failed());
        ASSERT_EQ("missing version", cntl.ErrorText());
    }
    // tablet not exist
    {
        brpc::Controller cntl;
        CompactRequest request;
        CompactResponse response;
        request.add_tablet_ids(_tablet_id + 1);
        request.set_txn_id(txn_id);
        request.set_version(1);
        compact(&cntl, &request, &response);
        ASSERT_FALSE(cntl.Failed());
        ASSERT_EQ(1, response.failed_tablets_size());
        ASSERT_EQ(_tablet_id + 1, response.failed_tablets(0));
    }
    // compact
    {
        brpc::Controller cntl;
        CompactRequest request;
        CompactResponse response;
        request.add_tablet_ids(_tablet_id);
        request.set_txn_id(txn_id);
        request.set_version(1);
        compact(&cntl, &request, &response);
        ASSERT_FALSE(cntl.Failed());
        ASSERT_EQ(0, response.failed_tablets_size());
    }
    // publish version
    {
        brpc::Controller cntl;
        PublishVersionRequest request;
        PublishVersionResponse response;
        request.add_tablet_ids(_tablet_id);
        request.add_txn_ids(txn_id);
        request.set_base_version(1);
        request.set_new_version(2);
        _lake_service.publish_version(&cntl, &request, &response, nullptr);
        ASSERT_FALSE(cntl.Failed());
        ASSERT_EQ(0, response.failed_tablets_size());
        ASSERT_TRUE(response.compaction_scores().contains(_tablet_id));
    }
}

TEST_F(LakeServiceTest, test_aggregate_compact_failed) {
    auto txn_id = next_id();

    // empty requests
    {
        brpc::Controller cntl;
        AggregateCompactRequest agg_request;
        CompactResponse response;
        run_aggregate_compact(&cntl, &agg_request, &response);
        ASSERT_TRUE(cntl.Failed());
        ASSERT_EQ("empty requests", cntl.ErrorText());
    }

    // compute nodes size not equal to requests size
    {
        brpc::Controller cntl;
        AggregateCompactRequest agg_request;
        CompactRequest request;
        CompactResponse response;
        request.add_tablet_ids(_tablet_id);
        request.set_txn_id(txn_id);
        request.set_version(1);
        agg_request.add_requests()->CopyFrom(request);
        run_aggregate_compact(&cntl, &agg_request, &response);
        ASSERT_TRUE(cntl.Failed());
        ASSERT_EQ("compute nodes size not equal to requests size", cntl.ErrorText());
    }

    // compute node missing host/port
    {
        brpc::Controller cntl;
        AggregateCompactRequest agg_request;
        CompactRequest request;
        ComputeNodePB cn;
        cn.set_id(1);
        CompactResponse response;
        request.add_tablet_ids(_tablet_id);
        request.set_txn_id(txn_id);
        request.set_version(1);
        agg_request.add_requests()->CopyFrom(request);
        agg_request.add_compute_nodes()->CopyFrom(cn);
        run_aggregate_compact(&cntl, &agg_request, &response);
        ASSERT_EQ("compute node missing host/port", response.status().error_msgs(0));
    }

    // get stub failed
    {
        brpc::Controller cntl;
        AggregateCompactRequest agg_request;
        CompactRequest request;
        ComputeNodePB cn;
        cn.set_id(1);
        cn.set_host("invalid.host");
        cn.set_brpc_port(123);
        CompactResponse response;
        request.add_tablet_ids(_tablet_id);
        request.set_txn_id(txn_id);
        request.set_version(1);
        agg_request.add_requests()->CopyFrom(request);
        agg_request.add_compute_nodes()->CopyFrom(cn);
        run_aggregate_compact(&cntl, &agg_request, &response);
        ASSERT_TRUE(response.status().status_code() != 0);
    }
}

TEST_F(LakeServiceTest, test_aggregate_compact_success) {
    brpc::ServerOptions options;
    options.num_threads = 1;
    brpc::Server server;
    MockLakeServiceImpl mock_service;
    ASSERT_EQ(server.AddService(&mock_service, brpc::SERVER_DOESNT_OWN_SERVICE), 0);
    ASSERT_EQ(server.Start(0, &options), 0);

    butil::EndPoint server_addr = server.listen_address();
    const int port = server_addr.port;
    EXPECT_CALL(mock_service, compact(_, _, _, _))
            .WillRepeatedly(Invoke([&](::google::protobuf::RpcController*, const CompactRequest*, CompactResponse* resp,
                                       ::google::protobuf::Closure* done) {
                TxnLogPB txnlog;
                txnlog.set_tablet_id(100);
                txnlog.set_txn_id(100);
                resp->add_txn_logs()->CopyFrom(txnlog);
                TxnLogPB txnlog2;
                txnlog2.set_tablet_id(101);
                txnlog2.set_txn_id(100);
                resp->add_txn_logs()->CopyFrom(txnlog2);
                resp->add_compact_stats();
                resp->mutable_status()->set_status_code(0);
                done->Run();
            }));

    auto txn_id = next_id();

    // compact success - single cn
    {
        brpc::Controller cntl;
        AggregateCompactRequest agg_request;
        CompactRequest request;
        ComputeNodePB cn;
        cn.set_host("127.0.0.1");
        cn.set_brpc_port(port);
        cn.set_id(1);
        CompactResponse response;
        request.add_tablet_ids(_tablet_id);
        request.set_txn_id(txn_id);
        request.set_version(1);
        request.set_timeout_ms(3000);
        agg_request.add_requests()->CopyFrom(request);
        agg_request.add_compute_nodes()->CopyFrom(cn);
        agg_request.set_partition_id(99);
        run_aggregate_compact(&cntl, &agg_request, &response);
        ASSERT_FALSE(cntl.Failed());
        ASSERT_EQ(0, response.failed_tablets_size());
    }

    // compact success - 3 cn
    {
        brpc::Controller cntl;
        AggregateCompactRequest agg_request;
        for (int i = 1; i <= 3; i++) {
            CompactRequest request;
            ComputeNodePB cn;
            cn.set_host("127.0.0." + std::to_string(i));
            cn.set_brpc_port(port);
            cn.set_id(i);
            request.add_tablet_ids(_tablet_id);
            request.set_txn_id(txn_id);
            request.set_version(1);
            request.set_timeout_ms(3000);
            agg_request.add_requests()->CopyFrom(request);
            agg_request.add_compute_nodes()->CopyFrom(cn);
            agg_request.set_partition_id(99);
        }
        CompactResponse response;
        run_aggregate_compact(&cntl, &agg_request, &response);
        ASSERT_FALSE(cntl.Failed());
        ASSERT_EQ(0, response.failed_tablets_size());
    }

    server.Stop(0);
    server.Join();
}

// Layer C (aggregate-compaction receive): an OLD compaction worker sends an op_compaction output rowset
// whose segment_metas is SPARSE (1 entry, no filename) with the real segment names only in the legacy
// deprecated_segments array. put_combined_txn_log must run normalize_*_after_load on each received log so
// segment_metas is extended/back-filled before its no-extend before-save persists it. Without Layer C the
// before-save would back-fill only the single segment_metas slot and drop "s1.dat".
TEST_F(LakeServiceTest, test_aggregate_compact_sparse_legacy_segments_preserved) {
    brpc::Server server;
    MockLakeServiceImpl mock_service;
    int port = 0;
    init_server_with_mock(&mock_service, &server, &port);

    EXPECT_CALL(mock_service, compact(_, _, _, _))
            .WillRepeatedly(Invoke([&](::google::protobuf::RpcController*, const CompactRequest*, CompactResponse* resp,
                                       ::google::protobuf::Closure* done) {
                TxnLogPB txnlog;
                txnlog.set_tablet_id(100);
                txnlog.set_txn_id(100);
                auto* rs = txnlog.mutable_op_compaction()->mutable_output_rowset();
                rs->add_segment_metas()->set_num_rows(10); // ONE segment_metas, NO filename
                rs->add_deprecated_segments("s0.dat");     // TWO real segment names
                rs->add_deprecated_segments("s1.dat");
                resp->add_txn_logs()->CopyFrom(txnlog);
                resp->add_compact_stats();
                resp->mutable_status()->set_status_code(0);
                done->Run();
            }));

    auto txn_id = next_id();
    {
        brpc::Controller cntl;
        AggregateCompactRequest agg_request;
        CompactRequest request;
        ComputeNodePB cn;
        cn.set_host("127.0.0.1");
        cn.set_brpc_port(port);
        cn.set_id(1);
        CompactResponse response;
        request.add_tablet_ids(_tablet_id);
        request.set_txn_id(txn_id);
        request.set_version(1);
        request.set_timeout_ms(3000);
        agg_request.add_requests()->CopyFrom(request);
        agg_request.add_compute_nodes()->CopyFrom(cn);
        agg_request.set_partition_id(99);
        run_aggregate_compact(&cntl, &agg_request, &response);
        ASSERT_FALSE(cntl.Failed());
        ASSERT_EQ(0, response.failed_tablets_size());
        ASSERT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
    }

    // Load back the persisted combined txn log. put_combined_txn_log picks the anchor via
    // pick_local_anchor_tablet_id over the txn-log tablet ids and uses logs.txn_logs(0).txn_id().
    auto anchor_tablet_id = _tablet_mgr->pick_local_anchor_tablet_id({100});
    int64_t persisted_txn_id = 100;
    auto path = _tablet_mgr->combined_txn_log_location(anchor_tablet_id, persisted_txn_id);
    ASSIGN_OR_ABORT(auto combined_log, _tablet_mgr->get_combined_txn_log(path, false));
    ASSERT_EQ(1, combined_log->txn_logs_size());
    const auto& out_rs = combined_log->txn_logs(0).op_compaction().output_rowset();
    // After-load extended segment_metas to 2 and back-filled both names from deprecated_segments; both
    // survived the round-trip through the no-extend before-save in put_combined_txn_log.
    ASSERT_EQ(2, out_rs.segment_metas_size());
    EXPECT_EQ("s0.dat", out_rs.segment_metas(0).filename());
    EXPECT_EQ("s1.dat", out_rs.segment_metas(1).filename());

    server.Stop(0);
    server.Join();
}

// Layer B/C (aggregate-compaction dual-write on disk): a NEW worker sends a CANONICAL op_compaction
// output rowset (segment_metas carries filename, no legacy arrays). collect_txnlogs after-load +
// put_combined_txn_log before-save must rebuild the deprecated legacy arrays so a BE rolled back below
// this version can still read the persisted combined txn log. Inspect the raw on-disk bytes (a normalized
// load would clear deprecated_segments), so read with ProtobufFileWithHeader to bypass normalization.
TEST_F(LakeServiceTest, test_aggregate_compact_persisted_log_is_dual_written) {
    brpc::Server server;
    MockLakeServiceImpl mock_service;
    int port = 0;
    init_server_with_mock(&mock_service, &server, &port);

    EXPECT_CALL(mock_service, compact(_, _, _, _))
            .WillRepeatedly(Invoke([&](::google::protobuf::RpcController*, const CompactRequest*, CompactResponse* resp,
                                       ::google::protobuf::Closure* done) {
                TxnLogPB txnlog;
                txnlog.set_tablet_id(100);
                txnlog.set_txn_id(100);
                auto* rs = txnlog.mutable_op_compaction()->mutable_output_rowset();
                auto* seg = rs->add_segment_metas(); // CANONICAL: filename set, no deprecated_segments
                seg->set_filename("c0.dat");
                seg->set_num_rows(10);
                resp->add_txn_logs()->CopyFrom(txnlog);
                resp->add_compact_stats();
                resp->mutable_status()->set_status_code(0);
                done->Run();
            }));

    auto txn_id = next_id();
    {
        brpc::Controller cntl;
        AggregateCompactRequest agg_request;
        CompactRequest request;
        ComputeNodePB cn;
        cn.set_host("127.0.0.1");
        cn.set_brpc_port(port);
        cn.set_id(1);
        CompactResponse response;
        request.add_tablet_ids(_tablet_id);
        request.set_txn_id(txn_id);
        request.set_version(1);
        request.set_timeout_ms(3000);
        agg_request.add_requests()->CopyFrom(request);
        agg_request.add_compute_nodes()->CopyFrom(cn);
        agg_request.set_partition_id(99);
        run_aggregate_compact(&cntl, &agg_request, &response);
        ASSERT_FALSE(cntl.Failed());
        ASSERT_EQ(0, response.failed_tablets_size());
        ASSERT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
    }

    auto anchor_tablet_id = _tablet_mgr->pick_local_anchor_tablet_id({100});
    int64_t persisted_txn_id = 100;
    auto path = _tablet_mgr->combined_txn_log_location(anchor_tablet_id, persisted_txn_id);
    // Read the raw persisted bytes without normalization (load_combined_txn_log/get_combined_txn_log run
    // after-load, which clears the legacy arrays). This mirrors how save_lake_protobuf wrote the file.
    CombinedTxnLogPB on_disk;
    ProtobufFileWithHeader file(path, LAKE_META_HEADER_MAGIC_NUMBER, /*allow_plain_protobuf_fallback=*/true);
    ASSERT_OK(file.load(&on_disk, /*fill_cache=*/false));
    ASSERT_EQ(1, on_disk.txn_logs_size());
    const auto& out_rs = on_disk.txn_logs(0).op_compaction().output_rowset();
    // The structured segment_metas is preserved, and the dual-write rebuilt the legacy array from it.
    ASSERT_EQ(1, out_rs.segment_metas_size());
    EXPECT_EQ("c0.dat", out_rs.segment_metas(0).filename());
    ASSERT_EQ(1, out_rs.deprecated_segments_size());
    EXPECT_EQ("c0.dat", out_rs.deprecated_segments(0));

    server.Stop(0);
    server.Join();
}

// Layer B (aggregate-publish payload dual-write): the worker runs normalize_*_before_save on the
// metadata it returns over RPC (response->tablet_metas) so an OLD aggregator persists old-readable
// bytes. After a real write + single-node aggregate publish that yields a segment-bearing rowset, the
// returned tablet_metas rowset must carry a NON-EMPTY deprecated_segments rebuilt from segment_metas.
TEST_F(LakeServiceTest, test_aggregate_publish_payload_is_dual_written) {
    auto txn_log = generate_write_txn_log(1, 100, 100);
    ASSERT_OK(_tablet_mgr->put_txn_log(txn_log));

    PublishVersionRequest publish_request;
    publish_request.set_base_version(1);
    publish_request.set_new_version(2);
    publish_request.add_tablet_ids(_tablet_id);
    publish_request.add_txn_ids(txn_log.txn_id());
    publish_request.set_enable_aggregate_publish(true);

    PublishVersionResponse response;
    _lake_service.publish_version(nullptr, &publish_request, &response, nullptr);
    ASSERT_EQ(0, response.failed_tablets_size());
    EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
    ASSERT_EQ(1, response.tablet_metas_size());
    ASSERT_TRUE(response.tablet_metas().contains(_tablet_id));

    const auto& meta = response.tablet_metas().at(_tablet_id);
    ASSERT_EQ(1, meta.rowsets_size());
    const auto& rs = meta.rowsets(0);
    ASSERT_EQ(1, rs.segment_metas_size());
    // Layer B dual-write rebuilt the legacy array from segment_metas in the RPC payload.
    ASSERT_EQ(1, rs.deprecated_segments_size());
    EXPECT_EQ(rs.segment_metas(0).filename(), rs.deprecated_segments(0));
    EXPECT_FALSE(rs.deprecated_segments(0).empty());
}

// Layer B failure path: when the metadata to dual-write into the aggregate-publish RPC payload cannot be
// normalized, publish must report the tablet failed and surface a non-OK status rather than ship
// un-dual-written bytes. We make normalize fail deterministically with a rowset whose bundle_file_offset
// state is mixed (seg0 bundled, seg1 standalone) -- before-save Corruptions on that. The log is written
// RAW (bypassing put_txn_log, whose own before-save would reject the mixed state) so it reaches publish.
TEST_F(LakeServiceTest, test_aggregate_publish_payload_dual_write_failure_is_reported) {
    auto txn_id = next_id();
    TxnLog log;
    log.set_tablet_id(_tablet_id);
    log.set_partition_id(_partition_id);
    log.set_txn_id(txn_id);
    auto* rowset = log.mutable_op_write()->mutable_rowset();
    auto* s0 = rowset->add_segment_metas();
    s0->set_filename(generate_segment_file(txn_id));
    s0->set_size(1024);
    s0->set_num_rows(100);
    s0->set_bundle_file_offset(0); // bundled
    auto* s1 = rowset->add_segment_metas();
    s1->set_filename(generate_segment_file(txn_id));
    s1->set_size(1024);
    s1->set_num_rows(100); // NO bundle_file_offset -> mixed bundled/standalone rowset
    rowset->set_num_rows(200);
    rowset->set_data_size(2048);
    rowset->set_overlapped(true);

    auto path = _tablet_mgr->txn_log_location(_tablet_id, txn_id);
    ProtobufFileWithHeader file(path, LAKE_META_HEADER_MAGIC_NUMBER);
    ASSERT_OK(file.save(log));

    PublishVersionRequest publish_request;
    publish_request.set_base_version(1);
    publish_request.set_new_version(2);
    publish_request.add_tablet_ids(_tablet_id);
    publish_request.add_txn_ids(txn_id);
    publish_request.set_enable_aggregate_publish(true);

    PublishVersionResponse response;
    _lake_service.publish_version(nullptr, &publish_request, &response, nullptr);

    EXPECT_NE(0, response.status().status_code()); // normalize Corruption surfaced
    EXPECT_EQ(1, response.failed_tablets_size());  // the affected tablet reported failed
    EXPECT_EQ(0, response.tablet_metas_size());    // no un-dual-written payload shipped
}

TEST_F(LakeServiceTest, test_aggregate_compact_with_error) {
    brpc::Server server;
    MockLakeServiceImpl mock_service;
    int port = 0;
    init_server_with_mock(&mock_service, &server, &port);

    EXPECT_CALL(mock_service, compact(_, _, _, _))
            .WillRepeatedly(Invoke([&](::google::protobuf::RpcController*, const CompactRequest*, CompactResponse* resp,
                                       ::google::protobuf::Closure* done) {
                resp->mutable_status()->set_status_code(TStatusCode::INTERNAL_ERROR);
                resp->mutable_status()->add_error_msgs("injected error");
                done->Run();
            }));

    auto txn_id = next_id();
    brpc::Controller cntl;
    AggregateCompactRequest agg_request;
    CompactRequest request;
    ComputeNodePB cn;
    cn.set_host("127.0.0.1");
    cn.set_brpc_port(port);
    cn.set_id(1);
    CompactResponse response;
    request.add_tablet_ids(_tablet_id);
    request.set_txn_id(txn_id);
    request.set_version(1);
    request.set_timeout_ms(3000);
    agg_request.add_requests()->CopyFrom(request);
    agg_request.add_compute_nodes()->CopyFrom(cn);

    run_aggregate_compact(&cntl, &agg_request, &response);

    ASSERT_FALSE(cntl.Failed());
    ASSERT_EQ(TStatusCode::INTERNAL_ERROR, response.status().status_code());
    ASSERT_EQ(1, response.status().error_msgs_size());
    ASSERT_EQ("injected error", response.status().error_msgs(0));

    server.Stop(0);
    server.Join();
}

TEST_F(LakeServiceTest, test_drop_table) {
    ASSERT_OK(FileSystem::Default()->path_exists(kRootLocation));
    DropTableRequest request;
    DropTableResponse response;

    brpc::Controller cntl;
    _lake_service.drop_table(&cntl, &request, &response, nullptr);
    ASSERT_TRUE(cntl.Failed());
    ASSERT_EQ("missing tablet_id", cntl.ErrorText());

    cntl.Reset();
    request.set_tablet_id(_tablet_id);
    _lake_service.drop_table(&cntl, &request, &response, nullptr);
    ASSERT_FALSE(cntl.Failed());
    ASSERT_TRUE(response.has_status());
    ASSERT_EQ(0, response.status().status_code());

    auto st = FileSystem::Default()->path_exists(kRootLocation);
    ASSERT_TRUE(st.is_not_found()) << st;

    _lake_service.drop_table(&cntl, &request, &response, nullptr);
    ASSERT_FALSE(cntl.Failed());
    ASSERT_TRUE(response.has_status());
    ASSERT_EQ(0, response.status().status_code());
}

TEST_F(LakeServiceTest, test_publish_log_version) {
    auto txn_id = next_id();
    {
        TxnLog txnlog;
        txnlog.set_tablet_id(_tablet_id);
        txnlog.set_txn_id(txn_id);
        txnlog.mutable_op_write()->mutable_rowset()->set_overlapped(true);
        txnlog.mutable_op_write()->mutable_rowset()->set_num_rows(101);
        txnlog.mutable_op_write()->mutable_rowset()->set_data_size(4096);
        txnlog.mutable_op_write()->mutable_rowset()->add_segment_metas()->set_filename("1.dat");
        txnlog.mutable_op_write()->mutable_rowset()->add_segment_metas()->set_filename("2.dat");
        ASSERT_OK(_tablet_mgr->put_txn_log(txnlog));
    }
    {
        PublishLogVersionRequest request;
        PublishLogVersionResponse response;
        brpc::Controller cntl;
        _lake_service.publish_log_version(&cntl, &request, &response, nullptr);
        ASSERT_TRUE(cntl.Failed());
        ASSERT_EQ("missing tablet_ids", cntl.ErrorText());
    }
    {
        PublishLogVersionRequest request;
        PublishLogVersionResponse response;
        request.add_tablet_ids(_tablet_id);
        brpc::Controller cntl;
        _lake_service.publish_log_version(&cntl, &request, &response, nullptr);
        ASSERT_TRUE(cntl.Failed());
        ASSERT_EQ("missing txn_id and txn_info", cntl.ErrorText());
    }
    {
        PublishLogVersionRequest request;
        PublishLogVersionResponse response;
        request.add_tablet_ids(_tablet_id);
        request.set_txn_id(txn_id);
        brpc::Controller cntl;
        _lake_service.publish_log_version(&cntl, &request, &response, nullptr);
        ASSERT_TRUE(cntl.Failed());
        ASSERT_EQ("missing version", cntl.ErrorText());
    }
    for (auto inject_error : {Status::InternalError("injected"), Status::NotFound("injected")}) {
        std::cerr << "Injected error: " << inject_error << '\n';
        TEST_ENABLE_ERROR_POINT("fs::copy_file", inject_error);
        SyncPoint::GetInstance()->EnableProcessing();
        DeferOp defer([]() {
            TEST_DISABLE_ERROR_POINT("fs::copy_file");
            SyncPoint::GetInstance()->DisableProcessing();
        });

        PublishLogVersionRequest request;
        PublishLogVersionResponse response;
        request.add_tablet_ids(_tablet_id);
        request.set_txn_id(txn_id);
        request.set_version(10);
        brpc::Controller cntl;
        _lake_service.publish_log_version(&cntl, &request, &response, nullptr);
        ASSERT_FALSE(cntl.Failed());
        ASSERT_EQ(1, response.failed_tablets_size());
        ASSERT_EQ(_tablet_id, response.failed_tablets(0));

        StorageEngine::instance()->wait_storage_cleanup_tasks();
        EXPECT_TRUE(fs::path_exist(_tablet_mgr->txn_log_location(_tablet_id, txn_id)));
        EXPECT_FALSE(fs::path_exist(_tablet_mgr->txn_vlog_location(_tablet_id, 10)));
    }
    {
        PublishLogVersionRequest request;
        PublishLogVersionResponse response;
        request.add_tablet_ids(_tablet_id);
        request.set_txn_id(txn_id);
        request.set_version(10);
        brpc::Controller cntl;
        _lake_service.publish_log_version(&cntl, &request, &response, nullptr);
        ASSERT_FALSE(cntl.Failed());
        ASSERT_EQ(0, response.failed_tablets_size());

        StorageEngine::instance()->wait_storage_cleanup_tasks();
        EXPECT_FALSE(fs::path_exist(_tablet_mgr->txn_log_location(_tablet_id, txn_id)));
        EXPECT_TRUE(fs::path_exist(_tablet_mgr->txn_vlog_location(_tablet_id, 10)));
    }
    // duplicate request
    {
        PublishLogVersionRequest request;
        PublishLogVersionResponse response;
        request.add_tablet_ids(_tablet_id);
        request.set_txn_id(txn_id);
        request.set_version(10);
        brpc::Controller cntl;
        _lake_service.publish_log_version(&cntl, &request, &response, nullptr);
        ASSERT_FALSE(cntl.Failed());
        ASSERT_EQ(0, response.failed_tablets_size());

        StorageEngine::instance()->wait_storage_cleanup_tasks();
        EXPECT_TRUE(fs::path_exist(_tablet_mgr->txn_vlog_location(_tablet_id, 10)));
    }
    // Publish combined txn log
    {
        auto partition_id = next_id();
        txn_id = next_id();
        std::vector<int64_t> tablet_ids{next_id(), next_id(), next_id()};
        CombinedTxnLogPB combined_txn_log;
        for (auto tablet_id : tablet_ids) {
            auto* log = combined_txn_log.add_txn_logs();
            log->set_partition_id(partition_id);
            log->set_tablet_id(tablet_id);
            log->set_txn_id(txn_id);
            log->mutable_op_write()->mutable_rowset()->set_overlapped(true);
            log->mutable_op_write()->mutable_rowset()->set_num_rows(0);
            log->mutable_op_write()->mutable_rowset()->set_data_size(0);
        }
        ASSERT_OK(_tablet_mgr->put_combined_txn_log(combined_txn_log));

        int64_t version = 12;
        PublishLogVersionRequest request;
        PublishLogVersionResponse response;
        for (auto tablet_id : tablet_ids) {
            request.add_tablet_ids(tablet_id);
        }
        request.set_version(version);
        auto* txn_info = request.mutable_txn_info();
        txn_info->set_txn_id(txn_id);
        txn_info->set_combined_txn_log(true);
        txn_info->set_txn_type(TXN_NORMAL);
        txn_info->set_commit_time(::time(nullptr));
        brpc::Controller cntl;
        _lake_service.publish_log_version(&cntl, &request, &response, nullptr);
        ASSERT_FALSE(cntl.Failed());
        ASSERT_EQ(0, response.failed_tablets_size());

        StorageEngine::instance()->wait_storage_cleanup_tasks();
        for (auto tablet_id : tablet_ids) {
            EXPECT_TRUE(fs::path_exist(_tablet_mgr->combined_txn_log_location(tablet_id, txn_id)));
            EXPECT_TRUE(fs::path_exist(_tablet_mgr->txn_vlog_location(tablet_id, version)));
        }
    }
}

// Regression coverage for the schema-change deadlock caused by
// publish_log_version ignoring TxnInfoPB.load_ids: when an explicit
// (BEGIN; INSERT; COMMIT;) transaction lands on a shadow tablet during
// alter, each statement persists its .log at the 4-segment path that
// encodes load_id. publish_log_version must follow load_ids to find them,
// preserve the per-statement logs in one .vlog, and clean up the
// sources -- otherwise FE retries forever and the alter never finishes.
TEST_F(LakeServiceTest, test_publish_log_version_with_load_ids) {
    lake::ConfigResetGuard group_write_guard(&config::lake_enable_txn_vlog_group, true);
    auto txn_id = next_id();
    PUniqueId load_id_1;
    load_id_1.set_hi(0x1111111111111111LL);
    load_id_1.set_lo(0x2222222222222222LL);
    PUniqueId load_id_2;
    load_id_2.set_hi(0x3333333333333333LL);
    load_id_2.set_lo(0x4444444444444444LL);

    // Two per-statement .log files for the same (tablet, txn) pair, routed to
    // the 4-segment path via the load_id-aware put_txn_log overload.
    {
        TxnLog log;
        log.set_tablet_id(_tablet_id);
        log.set_txn_id(txn_id);
        log.mutable_load_id()->CopyFrom(load_id_1);
        log.mutable_op_write()->mutable_rowset()->set_overlapped(false);
        log.mutable_op_write()->mutable_rowset()->set_num_rows(11);
        log.mutable_op_write()->mutable_rowset()->set_data_size(110);
        log.mutable_op_write()->mutable_rowset()->add_segment_metas()->set_filename("stmt1_seg1.dat");
        log.mutable_op_write()->mutable_rowset()->add_segment_metas()->set_filename("stmt1_seg2.dat");
        ASSERT_OK(_tablet_mgr->put_txn_log(log));
    }
    {
        TxnLog log;
        log.set_tablet_id(_tablet_id);
        log.set_txn_id(txn_id);
        log.mutable_load_id()->CopyFrom(load_id_2);
        log.mutable_op_write()->mutable_rowset()->set_overlapped(false);
        log.mutable_op_write()->mutable_rowset()->set_num_rows(22);
        log.mutable_op_write()->mutable_rowset()->set_data_size(220);
        log.mutable_op_write()->mutable_rowset()->add_segment_metas()->set_filename("stmt2_seg1.dat");
        ASSERT_OK(_tablet_mgr->put_txn_log(log));
    }

    // Sanity: the source files live at the 4-segment path, NOT the 2-segment one.
    EXPECT_TRUE(fs::path_exist(_tablet_mgr->txn_log_location(_tablet_id, txn_id, load_id_1)));
    EXPECT_TRUE(fs::path_exist(_tablet_mgr->txn_log_location(_tablet_id, txn_id, load_id_2)));
    EXPECT_FALSE(fs::path_exist(_tablet_mgr->txn_log_location(_tablet_id, txn_id)));

    const int64_t version = 20;
    {
        PublishLogVersionRequest request;
        PublishLogVersionResponse response;
        request.add_tablet_ids(_tablet_id);
        request.set_version(version);
        auto* txn_info = request.mutable_txn_info();
        txn_info->set_txn_id(txn_id);
        txn_info->set_combined_txn_log(false);
        txn_info->set_txn_type(TXN_NORMAL);
        txn_info->set_commit_time(::time(nullptr));
        txn_info->add_load_ids()->CopyFrom(load_id_1);
        txn_info->add_load_ids()->CopyFrom(load_id_2);

        brpc::Controller cntl;
        _lake_service.publish_log_version(&cntl, &request, &response, nullptr);
        ASSERT_FALSE(cntl.Failed()) << cntl.ErrorText();
        ASSERT_EQ(0, response.failed_tablets_size());
    }

    StorageEngine::instance()->wait_storage_cleanup_tasks();

    // The materialized .vlog must retain both statements in their original order, in the group file.
    EXPECT_TRUE(fs::path_exist(_tablet_mgr->txn_vlog_group_location(_tablet_id, version)));
    EXPECT_FALSE(fs::path_exist(_tablet_mgr->txn_vlog_location(_tablet_id, version)));
    EXPECT_FALSE(fs::path_exist(_tablet_mgr->txn_log_location(_tablet_id, txn_id, load_id_1)));
    EXPECT_FALSE(fs::path_exist(_tablet_mgr->txn_log_location(_tablet_id, txn_id, load_id_2)));

    _tablet_mgr->prune_metacache();
    ASSIGN_OR_ABORT(auto vlogs, _tablet_mgr->get_txn_vlog_group(_tablet_id, version));
    ASSERT_EQ(2, vlogs.size());
    for (const auto& vlog : vlogs) {
        ASSERT_EQ(_tablet_id, vlog->tablet_id());
        ASSERT_EQ(txn_id, vlog->txn_id());
        ASSERT_TRUE(vlog->has_load_id());
        ASSERT_TRUE(vlog->has_op_write());
        ASSERT_TRUE(vlog->op_write().has_rowset());
    }
    EXPECT_EQ(load_id_1.SerializeAsString(), vlogs[0]->load_id().SerializeAsString());
    EXPECT_EQ(load_id_2.SerializeAsString(), vlogs[1]->load_id().SerializeAsString());
    const auto& first_rowset = vlogs[0]->op_write().rowset();
    const auto& second_rowset = vlogs[1]->op_write().rowset();
    EXPECT_EQ(11, first_rowset.num_rows());
    EXPECT_EQ(110, first_rowset.data_size());
    ASSERT_EQ(2, first_rowset.segment_metas_size());
    EXPECT_EQ("stmt1_seg1.dat", first_rowset.segment_metas(0).filename());
    EXPECT_EQ("stmt1_seg2.dat", first_rowset.segment_metas(1).filename());
    EXPECT_FALSE(first_rowset.overlapped());
    EXPECT_EQ(22, second_rowset.num_rows());
    EXPECT_EQ(220, second_rowset.data_size());
    ASSERT_EQ(1, second_rowset.segment_metas_size());
    EXPECT_EQ("stmt2_seg1.dat", second_rowset.segment_metas(0).filename());
    EXPECT_FALSE(second_rowset.overlapped());

    // Replaying the same request after the sources have been deleted should be a
    // no-op (FE retries should not see spurious failures).
    {
        PublishLogVersionRequest request;
        PublishLogVersionResponse response;
        request.add_tablet_ids(_tablet_id);
        request.set_version(version);
        auto* txn_info = request.mutable_txn_info();
        txn_info->set_txn_id(txn_id);
        txn_info->set_combined_txn_log(false);
        txn_info->set_txn_type(TXN_NORMAL);
        txn_info->set_commit_time(::time(nullptr));
        txn_info->add_load_ids()->CopyFrom(load_id_1);
        txn_info->add_load_ids()->CopyFrom(load_id_2);

        brpc::Controller cntl;
        _lake_service.publish_log_version(&cntl, &request, &response, nullptr);
        ASSERT_FALSE(cntl.Failed()) << cntl.ErrorText();
        ASSERT_EQ(0, response.failed_tablets_size());
    }

    // Calling for a fresh version where no source .log files ever existed
    // should report failure cleanly (NotFound surfaced to FE).
    {
        PublishLogVersionRequest request;
        PublishLogVersionResponse response;
        request.add_tablet_ids(_tablet_id);
        request.set_version(version + 1);
        auto* txn_info = request.mutable_txn_info();
        txn_info->set_txn_id(next_id());
        txn_info->set_combined_txn_log(false);
        txn_info->set_txn_type(TXN_NORMAL);
        txn_info->set_commit_time(::time(nullptr));
        txn_info->add_load_ids()->CopyFrom(load_id_1);

        brpc::Controller cntl;
        _lake_service.publish_log_version(&cntl, &request, &response, nullptr);
        ASSERT_FALSE(cntl.Failed());
        ASSERT_EQ(1, response.failed_tablets_size());
        ASSERT_EQ(_tablet_id, response.failed_tablets(0));
    }
}

// load_ids lists every statement of a multi-statement transaction, but a statement writes txn logs only for the
// tablets it loads. In BEGIN; INSERT INTO t1 ...; INSERT INTO t2 ...; COMMIT while t1 is being altered, the shadow
// tablets of t1 have no log of the second statement, and FE still sends both load ids. publish_log_version must
// build the .vlog from the logs it finds, must not rebuild an existing .vlog from the logs a previous attempt left
// behind, and must fail a tablet that has no log at all.
TEST_F(LakeServiceTest, test_publish_log_version_with_load_ids_partial) {
    lake::ConfigResetGuard group_write_guard(&config::lake_enable_txn_vlog_group, false);
    PUniqueId load_id_1;
    load_id_1.set_hi(0x5555555555555551LL);
    load_id_1.set_lo(0x6666666666666661LL);
    PUniqueId load_id_2;
    load_id_2.set_hi(0x5555555555555552LL);
    load_id_2.set_lo(0x6666666666666662LL);

    auto put_statement_log = [&](int64_t txn_id, const PUniqueId& load_id, int64_t num_rows, const std::string& file) {
        TxnLog log;
        log.set_tablet_id(_tablet_id);
        log.set_txn_id(txn_id);
        log.mutable_load_id()->CopyFrom(load_id);
        log.mutable_op_write()->mutable_rowset()->set_num_rows(num_rows);
        log.mutable_op_write()->mutable_rowset()->set_data_size(num_rows * 10);
        log.mutable_op_write()->mutable_rowset()->add_segment_metas()->set_filename(file);
        ASSERT_OK(_tablet_mgr->put_txn_log(log));
    };
    // Publishes the log version of a transaction whose statements are load_id_1 and load_id_2, and returns the
    // number of failed tablets.
    auto publish = [&](int64_t txn_id, int64_t version) {
        PublishLogVersionRequest request;
        PublishLogVersionResponse response;
        request.add_tablet_ids(_tablet_id);
        request.set_version(version);
        auto* txn_info = request.mutable_txn_info();
        txn_info->set_txn_id(txn_id);
        txn_info->set_combined_txn_log(false);
        txn_info->set_txn_type(TXN_NORMAL);
        txn_info->set_commit_time(::time(nullptr));
        txn_info->add_load_ids()->CopyFrom(load_id_1);
        txn_info->add_load_ids()->CopyFrom(load_id_2);

        brpc::Controller cntl;
        _lake_service.publish_log_version(&cntl, &request, &response, nullptr);
        EXPECT_FALSE(cntl.Failed()) << cntl.ErrorText();
        StorageEngine::instance()->wait_storage_cleanup_tasks();
        return response.failed_tablets_size();
    };
    // Group writes are off in this test, so the version log is the legacy single-log file.
    auto read_vlog = [&](int64_t version) {
        _tablet_mgr->prune_metacache();
        return _tablet_mgr->get_txn_vlog(_tablet_mgr->txn_vlog_location(_tablet_id, version), false);
    };

    // Only the first statement loaded this tablet: the .vlog holds its log, and the source log is deleted.
    {
        auto txn_id = next_id();
        const int64_t version = 30;
        put_statement_log(txn_id, load_id_1, 7, "stmt1.dat");
        ASSERT_EQ(0, publish(txn_id, version));
        EXPECT_FALSE(fs::path_exist(_tablet_mgr->txn_log_location(_tablet_id, txn_id, load_id_1)));
        ASSIGN_OR_ABORT(auto vlog, read_vlog(version));
        EXPECT_EQ(txn_id, vlog->txn_id());
        EXPECT_FALSE(vlog->has_load_id());
        EXPECT_EQ(7, vlog->op_write().rowset().num_rows());
        ASSERT_EQ(1, vlog->op_write().rowset().segment_metas_size());
        EXPECT_EQ("stmt1.dat", vlog->op_write().rowset().segment_metas(0).filename());

        // FE retries when it lost the response; the .vlog stays.
        ASSERT_EQ(0, publish(txn_id, version));
        ASSIGN_OR_ABORT(auto vlog_after_retry, read_vlog(version));
        EXPECT_EQ(7, vlog_after_retry->op_write().rowset().num_rows());
    }

    // Both statements loaded this tablet and a previous attempt wrote the .vlog, but deleted only the log of the
    // second statement before FE retried: the retry keeps the .vlog instead of rebuilding it from the first
    // statement alone, and deletes the leftover log.
    {
        auto txn_id = next_id();
        const int64_t version = 31;
        put_statement_log(txn_id, load_id_1, 7, "stmt1.dat");
        auto vlog = std::make_shared<TxnLog>();
        vlog->set_tablet_id(_tablet_id);
        vlog->set_txn_id(txn_id);
        vlog->mutable_op_write()->mutable_rowset()->set_num_rows(18);
        vlog->mutable_op_write()->mutable_rowset()->add_segment_metas()->set_filename("stmt1.dat");
        vlog->mutable_op_write()->mutable_rowset()->add_segment_metas()->set_filename("stmt2.dat");
        ASSERT_OK(_tablet_mgr->put_txn_vlog(vlog, version));

        ASSERT_EQ(0, publish(txn_id, version));
        EXPECT_FALSE(fs::path_exist(_tablet_mgr->txn_log_location(_tablet_id, txn_id, load_id_1)));
        ASSIGN_OR_ABORT(auto vlog_after_retry, read_vlog(version));
        EXPECT_EQ(18, vlog_after_retry->op_write().rowset().num_rows());
        EXPECT_EQ(2, vlog_after_retry->op_write().rowset().segment_metas_size());
    }

    // No statement left a log for this tablet and there is no .vlog: the tablet fails and no .vlog is written.
    {
        auto txn_id = next_id();
        const int64_t version = 32;
        ASSERT_EQ(1, publish(txn_id, version));
        EXPECT_FALSE(fs::path_exist(_tablet_mgr->txn_vlog_location(_tablet_id, version)));
        EXPECT_FALSE(fs::path_exist(_tablet_mgr->txn_vlog_group_location(_tablet_id, version)));
    }
}

// The legacy writer, still the default until group writes are enabled, merges the per-load_id
// source logs into one TxnLogPB. MergeFrom on the merged op_write must accumulate every parallel
// repeated field (segments / segment_size / segment_encryption_metas / dels / del_encryption_metas)
// and sum the scalar accumulators across all sources. A regression here would silently strip dels
// or encryption metadata from the materialized .vlog, leaving later reads unable to decrypt segments
// or apply tombstones. The merged log spans every statement, so it carries no load_id, and drops
// the statement-local delete offsets that would otherwise point into the wrong segments.
TEST_F(LakeServiceTest, test_publish_log_version_merge_repeated_fields) {
    lake::ConfigResetGuard group_write_guard(&config::lake_enable_txn_vlog_group, false);
    auto txn_id = next_id();
    PUniqueId load_id_1;
    load_id_1.set_hi(0xCAFE000000000001LL);
    load_id_1.set_lo(0xBABE000000000001LL);
    PUniqueId load_id_2;
    load_id_2.set_hi(0xCAFE000000000002LL);
    load_id_2.set_lo(0xBABE000000000002LL);

    {
        TxnLog log;
        log.set_tablet_id(_tablet_id);
        log.set_txn_id(txn_id);
        log.mutable_load_id()->CopyFrom(load_id_1);
        auto* op_write = log.mutable_op_write();
        auto* rs = op_write->mutable_rowset();
        {
            auto* sm = rs->add_segment_metas();
            sm->set_filename("a1.dat");
            sm->set_size(100);
            sm->set_encryption_meta("enc_a1");
        }
        {
            auto* sm = rs->add_segment_metas();
            sm->set_filename("a2.dat");
            sm->set_size(200);
            sm->set_encryption_meta("enc_a2");
        }
        rs->set_num_rows(10);
        rs->set_data_size(300);
        rs->set_num_dels(2);
        op_write->add_del_op_offsets(1);
        op_write->add_del_op_offsets(1);
        {
            auto* d = op_write->add_dels_meta();
            d->set_name("del_a1");
            d->set_encryption_meta("denc_a1");
        }
        {
            auto* d = op_write->add_dels_meta();
            d->set_name("del_a2");
            d->set_encryption_meta("denc_a2");
        }
        ASSERT_OK(_tablet_mgr->put_txn_log(log));
    }
    {
        TxnLog log;
        log.set_tablet_id(_tablet_id);
        log.set_txn_id(txn_id);
        log.mutable_load_id()->CopyFrom(load_id_2);
        auto* op_write = log.mutable_op_write();
        auto* rs = op_write->mutable_rowset();
        {
            auto* sm = rs->add_segment_metas();
            sm->set_filename("b1.dat");
            sm->set_size(500);
            sm->set_encryption_meta("enc_b1");
        }
        rs->set_num_rows(20);
        rs->set_data_size(500);
        rs->set_num_dels(3);
        op_write->add_del_op_offsets(0);
        {
            auto* d = op_write->add_dels_meta();
            d->set_name("del_b1");
            d->set_encryption_meta("denc_b1");
        }
        ASSERT_OK(_tablet_mgr->put_txn_log(log));
    }

    const int64_t version = 40;
    {
        PublishLogVersionRequest request;
        PublishLogVersionResponse response;
        request.add_tablet_ids(_tablet_id);
        request.set_version(version);
        auto* txn_info = request.mutable_txn_info();
        txn_info->set_txn_id(txn_id);
        txn_info->set_combined_txn_log(false);
        txn_info->set_txn_type(TXN_NORMAL);
        txn_info->set_commit_time(::time(nullptr));
        txn_info->add_load_ids()->CopyFrom(load_id_1);
        txn_info->add_load_ids()->CopyFrom(load_id_2);

        brpc::Controller cntl;
        _lake_service.publish_log_version(&cntl, &request, &response, nullptr);
        ASSERT_FALSE(cntl.Failed()) << cntl.ErrorText();
        ASSERT_EQ(0, response.failed_tablets_size());
    }

    StorageEngine::instance()->wait_storage_cleanup_tasks();
    EXPECT_FALSE(fs::path_exist(_tablet_mgr->txn_log_location(_tablet_id, txn_id, load_id_1)));
    EXPECT_FALSE(fs::path_exist(_tablet_mgr->txn_log_location(_tablet_id, txn_id, load_id_2)));
    _tablet_mgr->prune_metacache();

    ASSIGN_OR_ABORT(auto vlog, _tablet_mgr->get_txn_vlog(_tablet_mgr->txn_vlog_location(_tablet_id, version), false));
    EXPECT_EQ(_tablet_id, vlog->tablet_id());
    EXPECT_EQ(txn_id, vlog->txn_id());
    EXPECT_FALSE(vlog->has_load_id());
    ASSERT_TRUE(vlog->has_op_write());
    const auto& ow = vlog->op_write();
    ASSERT_TRUE(ow.has_rowset());
    const auto& rs = ow.rowset();

    // Scalar accumulators are summed across both sources, not left as the
    // last log's value (which is what protobuf MergeFrom would leave behind).
    EXPECT_EQ(30, rs.num_rows());
    EXPECT_EQ(800, rs.data_size());
    EXPECT_EQ(5, rs.num_dels());
    EXPECT_TRUE(rs.overlapped());

    // Repeated parallel arrays inside rowset are appended in source order.
    ASSERT_EQ(3, rs.segment_metas_size());
    EXPECT_EQ("a1.dat", rs.segment_metas(0).filename());
    EXPECT_EQ("a2.dat", rs.segment_metas(1).filename());
    EXPECT_EQ("b1.dat", rs.segment_metas(2).filename());
    EXPECT_EQ(100u, rs.segment_metas(0).size());
    EXPECT_EQ(200u, rs.segment_metas(1).size());
    EXPECT_EQ(500u, rs.segment_metas(2).size());
    EXPECT_EQ("enc_a1", rs.segment_metas(0).encryption_meta());
    EXPECT_EQ("enc_a2", rs.segment_metas(1).encryption_meta());
    EXPECT_EQ("enc_b1", rs.segment_metas(2).encryption_meta());

    // dels / del_encryption_metas live directly on op_write (not on rowset)
    // and must also accumulate, otherwise tombstones from later statements
    // would be silently dropped from the materialized .vlog.
    ASSERT_EQ(3, ow.dels_meta_size());
    EXPECT_EQ("del_a1", ow.dels_meta(0).name());
    EXPECT_EQ("del_a2", ow.dels_meta(1).name());
    EXPECT_EQ("del_b1", ow.dels_meta(2).name());
    EXPECT_EQ("denc_a1", ow.dels_meta(0).encryption_meta());
    EXPECT_EQ("denc_a2", ow.dels_meta(1).encryption_meta());
    EXPECT_EQ("denc_b1", ow.dels_meta(2).encryption_meta());
    EXPECT_EQ(0, ow.del_op_offsets_size());
}

// Per-statement metadata must stay intact: txn_meta and rewrite entries describe only their own
// segments, and delete ordering offsets live in statement-local segment space. Encryption metadata
// and scalar counters must survive materialization along with those boundaries.
TEST_F(LakeServiceTest, test_publish_log_version_preserves_statement_metadata) {
    lake::ConfigResetGuard group_write_guard(&config::lake_enable_txn_vlog_group, true);
    auto txn_id = next_id();
    PUniqueId load_id_1;
    load_id_1.set_hi(0xCAFE000000000001LL);
    load_id_1.set_lo(0xBABE000000000001LL);
    PUniqueId load_id_2;
    load_id_2.set_hi(0xCAFE000000000002LL);
    load_id_2.set_lo(0xBABE000000000002LL);

    {
        TxnLog log;
        log.set_tablet_id(_tablet_id);
        log.set_txn_id(txn_id);
        log.mutable_load_id()->CopyFrom(load_id_1);
        auto* op_write = log.mutable_op_write();
        auto* rs = op_write->mutable_rowset();
        {
            auto* sm = rs->add_segment_metas();
            sm->set_filename("a1.dat");
            sm->set_segment_idx(0);
            sm->set_size(100);
            sm->set_encryption_meta("enc_a1");
        }
        {
            auto* sm = rs->add_segment_metas();
            sm->set_filename("a2.dat");
            sm->set_segment_idx(1);
            sm->set_size(200);
            sm->set_encryption_meta("enc_a2");
        }
        rs->set_num_rows(10);
        rs->set_data_size(300);
        rs->set_num_dels(2);
        op_write->mutable_txn_meta()->add_partial_update_column_unique_ids(1);
        op_write->add_rewrite_segments_meta()->set_name("rewrite_a1.dat");
        op_write->add_rewrite_segments_meta()->set_name("rewrite_a2.dat");
        op_write->add_del_op_offsets(1);
        op_write->add_del_op_offsets(1);
        {
            auto* d = op_write->add_dels_meta();
            d->set_name("del_a1");
            d->set_encryption_meta("denc_a1");
        }
        {
            auto* d = op_write->add_dels_meta();
            d->set_name("del_a2");
            d->set_encryption_meta("denc_a2");
        }
        ASSERT_OK(_tablet_mgr->put_txn_log(log));
    }
    {
        TxnLog log;
        log.set_tablet_id(_tablet_id);
        log.set_txn_id(txn_id);
        log.mutable_load_id()->CopyFrom(load_id_2);
        auto* op_write = log.mutable_op_write();
        auto* rs = op_write->mutable_rowset();
        {
            auto* sm = rs->add_segment_metas();
            sm->set_filename("b1.dat");
            sm->set_segment_idx(0);
            sm->set_size(500);
            sm->set_encryption_meta("enc_b1");
        }
        rs->set_num_rows(20);
        rs->set_data_size(500);
        rs->set_num_dels(3);
        op_write->add_del_op_offsets(0);
        {
            auto* d = op_write->add_dels_meta();
            d->set_name("del_b1");
            d->set_encryption_meta("denc_b1");
        }
        ASSERT_OK(_tablet_mgr->put_txn_log(log));
    }

    const int64_t version = 40;
    {
        PublishLogVersionRequest request;
        PublishLogVersionResponse response;
        request.add_tablet_ids(_tablet_id);
        request.set_version(version);
        auto* txn_info = request.mutable_txn_info();
        txn_info->set_txn_id(txn_id);
        txn_info->set_combined_txn_log(false);
        txn_info->set_txn_type(TXN_NORMAL);
        txn_info->set_commit_time(::time(nullptr));
        txn_info->add_load_ids()->CopyFrom(load_id_1);
        txn_info->add_load_ids()->CopyFrom(load_id_2);

        brpc::Controller cntl;
        _lake_service.publish_log_version(&cntl, &request, &response, nullptr);
        ASSERT_FALSE(cntl.Failed()) << cntl.ErrorText();
        ASSERT_EQ(0, response.failed_tablets_size());
    }

    StorageEngine::instance()->wait_storage_cleanup_tasks();
    _tablet_mgr->prune_metacache();

    ASSIGN_OR_ABORT(auto vlogs, _tablet_mgr->get_txn_vlog_group(_tablet_id, version));
    ASSERT_EQ(2, vlogs.size());
    ASSERT_TRUE(vlogs[0]->has_op_write());
    ASSERT_TRUE(vlogs[1]->has_op_write());
    const auto& first = vlogs[0]->op_write();
    const auto& second = vlogs[1]->op_write();
    const auto& first_rs = first.rowset();
    const auto& second_rs = second.rowset();

    EXPECT_EQ(10, first_rs.num_rows());
    EXPECT_EQ(300, first_rs.data_size());
    EXPECT_EQ(2, first_rs.num_dels());
    EXPECT_EQ(20, second_rs.num_rows());
    EXPECT_EQ(500, second_rs.data_size());
    EXPECT_EQ(3, second_rs.num_dels());
    ASSERT_EQ(2, first_rs.segment_metas_size());
    ASSERT_EQ(1, second_rs.segment_metas_size());
    EXPECT_EQ("a1.dat", first_rs.segment_metas(0).filename());
    EXPECT_EQ("a2.dat", first_rs.segment_metas(1).filename());
    EXPECT_EQ("b1.dat", second_rs.segment_metas(0).filename());
    EXPECT_EQ(100, first_rs.segment_metas(0).size());
    EXPECT_EQ(200, first_rs.segment_metas(1).size());
    EXPECT_EQ(500, second_rs.segment_metas(0).size());
    EXPECT_EQ("enc_a1", first_rs.segment_metas(0).encryption_meta());
    EXPECT_EQ("enc_a2", first_rs.segment_metas(1).encryption_meta());
    EXPECT_EQ("enc_b1", second_rs.segment_metas(0).encryption_meta());
    EXPECT_EQ(0, first_rs.segment_metas(0).segment_idx());
    EXPECT_EQ(1, first_rs.segment_metas(1).segment_idx());
    EXPECT_EQ(0, second_rs.segment_metas(0).segment_idx());

    ASSERT_TRUE(first.has_txn_meta());
    ASSERT_EQ(1, first.txn_meta().partial_update_column_unique_ids_size());
    EXPECT_EQ(1, first.txn_meta().partial_update_column_unique_ids(0));
    ASSERT_EQ(2, first.rewrite_segments_meta_size());
    EXPECT_EQ("rewrite_a1.dat", first.rewrite_segments_meta(0).name());
    EXPECT_EQ("rewrite_a2.dat", first.rewrite_segments_meta(1).name());
    EXPECT_FALSE(second.has_txn_meta());
    EXPECT_EQ(0, second.rewrite_segments_meta_size());

    ASSERT_EQ(2, first.dels_meta_size());
    ASSERT_EQ(1, second.dels_meta_size());
    EXPECT_EQ("del_a1", first.dels_meta(0).name());
    EXPECT_EQ("del_a2", first.dels_meta(1).name());
    EXPECT_EQ("del_b1", second.dels_meta(0).name());
    EXPECT_EQ("denc_a1", first.dels_meta(0).encryption_meta());
    EXPECT_EQ("denc_a2", first.dels_meta(1).encryption_meta());
    EXPECT_EQ("denc_b1", second.dels_meta(0).encryption_meta());
    ASSERT_EQ(2, first.del_op_offsets_size());
    EXPECT_EQ(1, first.del_op_offsets(0));
    EXPECT_EQ(1, first.del_op_offsets(1));
    ASSERT_EQ(1, second.del_op_offsets_size());
    EXPECT_EQ(0, second.del_op_offsets(0));
}

// abort_txn shares the same load_ids anti-pattern as publish_log_version:
// without walking the 4-segment paths it silently leaks the per-statement
// .log files plus every segment they reference into shared storage.
TEST_F(LakeServiceTest, test_abort_with_load_ids) {
    auto txn_id = next_id();
    PUniqueId load_id_1;
    load_id_1.set_hi(0xAAAA000000000001LL);
    load_id_1.set_lo(0xBBBB000000000001LL);
    PUniqueId load_id_2;
    load_id_2.set_hi(0xAAAA000000000002LL);
    load_id_2.set_lo(0xBBBB000000000002LL);

    std::string seg_a = generate_segment_file(txn_id);
    std::string seg_b = generate_segment_file(txn_id);
    std::string seg_c = generate_segment_file(txn_id);

    {
        TxnLog log;
        log.set_tablet_id(_tablet_id);
        log.set_txn_id(txn_id);
        log.mutable_load_id()->CopyFrom(load_id_1);
        log.mutable_op_write()->mutable_rowset()->add_segment_metas()->set_filename(seg_a);
        log.mutable_op_write()->mutable_rowset()->add_segment_metas()->set_filename(seg_b);
        log.mutable_op_write()->mutable_rowset()->set_data_size(4096);
        log.mutable_op_write()->mutable_rowset()->set_num_rows(101);
        ASSERT_OK(_tablet_mgr->put_txn_log(log));
    }
    {
        TxnLog log;
        log.set_tablet_id(_tablet_id);
        log.set_txn_id(txn_id);
        log.mutable_load_id()->CopyFrom(load_id_2);
        log.mutable_op_write()->mutable_rowset()->add_segment_metas()->set_filename(seg_c);
        log.mutable_op_write()->mutable_rowset()->set_data_size(2048);
        log.mutable_op_write()->mutable_rowset()->set_num_rows(50);
        ASSERT_OK(_tablet_mgr->put_txn_log(log));
    }

    EXPECT_TRUE(fs::path_exist(_tablet_mgr->segment_location(_tablet_id, seg_a)));
    EXPECT_TRUE(fs::path_exist(_tablet_mgr->segment_location(_tablet_id, seg_b)));
    EXPECT_TRUE(fs::path_exist(_tablet_mgr->segment_location(_tablet_id, seg_c)));
    EXPECT_TRUE(fs::path_exist(_tablet_mgr->txn_log_location(_tablet_id, txn_id, load_id_1)));
    EXPECT_TRUE(fs::path_exist(_tablet_mgr->txn_log_location(_tablet_id, txn_id, load_id_2)));

    AbortTxnRequest request;
    request.add_tablet_ids(_tablet_id);
    request.set_skip_cleanup(false);
    auto* txn_info = request.add_txn_infos();
    txn_info->set_txn_id(txn_id);
    txn_info->set_combined_txn_log(false);
    txn_info->set_txn_type(TXN_NORMAL);
    txn_info->set_commit_time(::time(nullptr));
    txn_info->add_load_ids()->CopyFrom(load_id_1);
    txn_info->add_load_ids()->CopyFrom(load_id_2);

    AbortTxnResponse response;
    _lake_service.abort_txn(nullptr, &request, &response, nullptr);

    StorageEngine::instance()->wait_storage_cleanup_tasks();

    // Every per-load_id .log file and every segment they referenced must be
    // gone -- nothing should be left in shared storage from this txn.
    EXPECT_FALSE(fs::path_exist(_tablet_mgr->txn_log_location(_tablet_id, txn_id, load_id_1)));
    EXPECT_FALSE(fs::path_exist(_tablet_mgr->txn_log_location(_tablet_id, txn_id, load_id_2)));
    EXPECT_FALSE(fs::path_exist(_tablet_mgr->segment_location(_tablet_id, seg_a)));
    EXPECT_FALSE(fs::path_exist(_tablet_mgr->segment_location(_tablet_id, seg_b)));
    EXPECT_FALSE(fs::path_exist(_tablet_mgr->segment_location(_tablet_id, seg_c)));
}

TEST_F(LakeServiceTest, test_publish_log_version_batch) {
    {
        TxnLog txnlog;
        txnlog.set_tablet_id(_tablet_id);
        txnlog.set_txn_id(1001);
        txnlog.mutable_op_write()->mutable_rowset()->set_overlapped(true);
        txnlog.mutable_op_write()->mutable_rowset()->set_num_rows(101);
        txnlog.mutable_op_write()->mutable_rowset()->set_data_size(4096);
        txnlog.mutable_op_write()->mutable_rowset()->add_segment_metas()->set_filename("1.dat");
        txnlog.mutable_op_write()->mutable_rowset()->add_segment_metas()->set_filename("2.dat");
        ASSERT_OK(_tablet_mgr->put_txn_log(txnlog));

        TxnLog txnlog2;
        txnlog2.set_tablet_id(_tablet_id);
        txnlog2.set_txn_id(1002);
        txnlog2.mutable_op_write()->mutable_rowset()->set_overlapped(true);
        txnlog2.mutable_op_write()->mutable_rowset()->set_num_rows(101);
        txnlog2.mutable_op_write()->mutable_rowset()->set_data_size(4096);
        txnlog2.mutable_op_write()->mutable_rowset()->add_segment_metas()->set_filename("3.dat");
        txnlog2.mutable_op_write()->mutable_rowset()->add_segment_metas()->set_filename("4.dat");
        ASSERT_OK(_tablet_mgr->put_txn_log(txnlog2));
    }
    {
        PublishLogVersionBatchRequest request;
        PublishLogVersionResponse response;
        brpc::Controller cntl;
        _lake_service.publish_log_version_batch(&cntl, &request, &response, nullptr);
        ASSERT_TRUE(cntl.Failed());
        ASSERT_EQ("missing tablet_ids", cntl.ErrorText());
    }
    {
        PublishLogVersionBatchRequest request;
        PublishLogVersionResponse response;
        request.add_tablet_ids(_tablet_id);
        brpc::Controller cntl;
        _lake_service.publish_log_version_batch(&cntl, &request, &response, nullptr);
        ASSERT_TRUE(cntl.Failed());
        ASSERT_EQ("neither txn_ids nor txn_infos is set, one of them must be set", cntl.ErrorText());
    }
    {
        PublishLogVersionBatchRequest request;
        PublishLogVersionResponse response;
        request.add_tablet_ids(_tablet_id);
        request.add_txn_ids(1001);
        brpc::Controller cntl;
        _lake_service.publish_log_version_batch(&cntl, &request, &response, nullptr);
        ASSERT_TRUE(cntl.Failed());
        ASSERT_EQ("missing versions", cntl.ErrorText());
    }
    {
        PublishLogVersionBatchRequest request;
        PublishLogVersionResponse response;
        request.add_tablet_ids(_tablet_id);
        request.add_txn_ids(1001);
        request.add_txn_ids(1002);
        request.add_versions(10);
        request.add_versions(11);
        brpc::Controller cntl;
        _lake_service.publish_log_version_batch(&cntl, &request, &response, nullptr);
        ASSERT_FALSE(cntl.Failed());
        ASSERT_EQ(0, response.failed_tablets_size());
        StorageEngine::instance()->wait_storage_cleanup_tasks();

        _tablet_mgr->prune_metacache();
        ASSERT_TRUE(_tablet_mgr->get_txn_log(_tablet_id, 1001).status().is_not_found())
                << _tablet_mgr->get_txn_log(_tablet_id, 1001).status();
        ASSERT_TRUE(_tablet_mgr->get_txn_log(_tablet_id, 1002).status().is_not_found())
                << _tablet_mgr->get_txn_log(_tablet_id, 1002).status();

        ASSIGN_OR_ABORT(auto txn_log, _tablet_mgr->get_txn_vlog(_tablet_mgr->txn_vlog_location(_tablet_id, 10), false));
        ASSERT_EQ(_tablet_id, txn_log->tablet_id());
        ASSERT_EQ(1001, txn_log->txn_id());

        ASSIGN_OR_ABORT(auto txn_log2,
                        _tablet_mgr->get_txn_vlog(_tablet_mgr->txn_vlog_location(_tablet_id, 11), false));
        ASSERT_EQ(_tablet_id, txn_log2->tablet_id());
        ASSERT_EQ(1002, txn_log2->txn_id());
    }
    // duplicate request
    {
        PublishLogVersionBatchRequest request;
        PublishLogVersionResponse response;
        request.add_tablet_ids(_tablet_id);
        request.add_txn_ids(1001);
        request.add_txn_ids(1002);
        request.add_versions(10);
        request.add_versions(11);
        brpc::Controller cntl;
        _lake_service.publish_log_version_batch(&cntl, &request, &response, nullptr);
        ASSERT_FALSE(cntl.Failed());
        ASSERT_EQ(0, response.failed_tablets_size());
        StorageEngine::instance()->wait_storage_cleanup_tasks();

        _tablet_mgr->prune_metacache();
        ASSERT_TRUE(_tablet_mgr->get_txn_log(_tablet_id, 1001).status().is_not_found())
                << _tablet_mgr->get_txn_log(_tablet_id, 1001).status();

        ASSIGN_OR_ABORT(auto txn_log, _tablet_mgr->get_txn_vlog(_tablet_mgr->txn_vlog_location(_tablet_id, 10), false));
        ASSERT_EQ(_tablet_id, txn_log->tablet_id());
        ASSERT_EQ(1001, txn_log->txn_id());

        ASSERT_TRUE(_tablet_mgr->get_txn_log(_tablet_id, 1002).status().is_not_found())
                << _tablet_mgr->get_txn_log(_tablet_id, 1002).status();

        ASSIGN_OR_ABORT(auto txn_log2,
                        _tablet_mgr->get_txn_vlog(_tablet_mgr->txn_vlog_location(_tablet_id, 11), false));
        ASSERT_EQ(_tablet_id, txn_log2->tablet_id());
        ASSERT_EQ(1002, txn_log2->txn_id());
    }

    // not existing txnId
    {
        PublishLogVersionBatchRequest request;
        PublishLogVersionResponse response;
        request.add_tablet_ids(_tablet_id);
        request.add_txn_ids(1111);
        brpc::Controller cntl;
        _lake_service.publish_log_version_batch(&cntl, &request, &response, nullptr);
        ASSERT_TRUE(cntl.Failed());
    }
    // Publish combined txn log
    {
        auto partition_id = next_id();
        std::vector<int64_t> txn_ids{next_id(), next_id(), next_id()};
        std::vector<int64_t> tablet_ids{next_id(), next_id(), next_id()};
        // prepare combined logs
        for (auto txn_id : txn_ids) {
            CombinedTxnLogPB combined_txn_log;
            for (auto tablet_id : tablet_ids) {
                auto* log = combined_txn_log.add_txn_logs();
                log->set_partition_id(partition_id);
                log->set_tablet_id(tablet_id);
                log->set_txn_id(txn_id);
                log->mutable_op_write()->mutable_rowset()->set_overlapped(true);
                log->mutable_op_write()->mutable_rowset()->set_num_rows(0);
                log->mutable_op_write()->mutable_rowset()->set_data_size(0);
            }
            ASSERT_OK(_tablet_mgr->put_combined_txn_log(combined_txn_log));
        }

        std::vector<int64_t> versions = {12, 13, 14};
        PublishLogVersionBatchRequest request;
        PublishLogVersionResponse response;
        for (auto tablet_id : tablet_ids) {
            request.add_tablet_ids(tablet_id);
        }
        for (auto version : versions) {
            request.add_versions(version);
        }
        for (auto txn_id : txn_ids) {
            auto* txn_info = request.add_txn_infos();
            txn_info->set_txn_id(txn_id);
            txn_info->set_combined_txn_log(true);
            txn_info->set_txn_type(TXN_NORMAL);
            txn_info->set_commit_time(::time(nullptr));
        }
        brpc::Controller cntl;
        _lake_service.publish_log_version_batch(&cntl, &request, &response, nullptr);
        ASSERT_FALSE(cntl.Failed());
        ASSERT_EQ(0, response.failed_tablets_size());

        StorageEngine::instance()->wait_storage_cleanup_tasks();
        for (auto txn_id : txn_ids) {
            for (auto tablet_id : tablet_ids) {
                EXPECT_TRUE(fs::path_exist(_tablet_mgr->combined_txn_log_location(tablet_id, txn_id)));
                for (auto version : versions) {
                    EXPECT_TRUE(fs::path_exist(_tablet_mgr->txn_vlog_location(tablet_id, version)));
                }
            }
        }
    }
}

// publish_log_version_batch must dispatch each TxnInfoPB's branch
// independently: load_ids txns preserve statements from the 4-segment path while
// non-load_ids txns keep using the legacy 2-segment copy_file path. A
// regression in either branch selection would either deadlock alter for
// multi-statement txns or break ordinary single-statement loads in the
// same batch.
TEST_F(LakeServiceTest, test_publish_log_version_batch_with_load_ids) {
    lake::ConfigResetGuard group_write_guard(&config::lake_enable_txn_vlog_group, true);
    auto txn_with_loads = next_id();
    auto txn_no_loads = next_id();
    PUniqueId load_id_1;
    load_id_1.set_hi(0xFADE000000000001LL);
    load_id_1.set_lo(0xCEDE000000000001LL);
    PUniqueId load_id_2;
    load_id_2.set_hi(0xFADE000000000002LL);
    load_id_2.set_lo(0xCEDE000000000002LL);

    // Multi-statement txn -> two 4-segment .log files for the same (tablet, txn).
    {
        TxnLog log;
        log.set_tablet_id(_tablet_id);
        log.set_txn_id(txn_with_loads);
        log.mutable_load_id()->CopyFrom(load_id_1);
        log.mutable_op_write()->mutable_rowset()->set_num_rows(3);
        log.mutable_op_write()->mutable_rowset()->set_data_size(30);
        log.mutable_op_write()->mutable_rowset()->add_segment_metas()->set_filename("batch_a.dat");
        ASSERT_OK(_tablet_mgr->put_txn_log(log));
    }
    {
        TxnLog log;
        log.set_tablet_id(_tablet_id);
        log.set_txn_id(txn_with_loads);
        log.mutable_load_id()->CopyFrom(load_id_2);
        log.mutable_op_write()->mutable_rowset()->set_num_rows(5);
        log.mutable_op_write()->mutable_rowset()->set_data_size(50);
        log.mutable_op_write()->mutable_rowset()->add_segment_metas()->set_filename("batch_b.dat");
        ASSERT_OK(_tablet_mgr->put_txn_log(log));
    }
    // Single-statement txn -> one 2-segment .log file (no load_id set).
    {
        TxnLog log;
        log.set_tablet_id(_tablet_id);
        log.set_txn_id(txn_no_loads);
        log.mutable_op_write()->mutable_rowset()->set_num_rows(7);
        log.mutable_op_write()->mutable_rowset()->set_data_size(70);
        log.mutable_op_write()->mutable_rowset()->add_segment_metas()->set_filename("batch_c.dat");
        ASSERT_OK(_tablet_mgr->put_txn_log(log));
    }

    EXPECT_TRUE(fs::path_exist(_tablet_mgr->txn_log_location(_tablet_id, txn_with_loads, load_id_1)));
    EXPECT_TRUE(fs::path_exist(_tablet_mgr->txn_log_location(_tablet_id, txn_with_loads, load_id_2)));
    EXPECT_TRUE(fs::path_exist(_tablet_mgr->txn_log_location(_tablet_id, txn_no_loads)));

    const int64_t version_a = 50;
    const int64_t version_b = 51;
    {
        PublishLogVersionBatchRequest request;
        PublishLogVersionResponse response;
        request.add_tablet_ids(_tablet_id);
        request.add_versions(version_a);
        request.add_versions(version_b);

        auto* info_a = request.add_txn_infos();
        info_a->set_txn_id(txn_with_loads);
        info_a->set_combined_txn_log(false);
        info_a->set_txn_type(TXN_NORMAL);
        info_a->set_commit_time(::time(nullptr));
        info_a->add_load_ids()->CopyFrom(load_id_1);
        info_a->add_load_ids()->CopyFrom(load_id_2);

        auto* info_b = request.add_txn_infos();
        info_b->set_txn_id(txn_no_loads);
        info_b->set_combined_txn_log(false);
        info_b->set_txn_type(TXN_NORMAL);
        info_b->set_commit_time(::time(nullptr));

        brpc::Controller cntl;
        _lake_service.publish_log_version_batch(&cntl, &request, &response, nullptr);
        ASSERT_FALSE(cntl.Failed()) << cntl.ErrorText();
        ASSERT_EQ(0, response.failed_tablets_size());
    }

    StorageEngine::instance()->wait_storage_cleanup_tasks();

    // Both .vlogs land; every source .log -- 4-segment for the multi-statement
    // txn, 2-segment for the single one -- is cleaned up by its own branch.
    EXPECT_TRUE(fs::path_exist(_tablet_mgr->txn_vlog_group_location(_tablet_id, version_a)));
    EXPECT_TRUE(fs::path_exist(_tablet_mgr->txn_vlog_location(_tablet_id, version_b)));
    EXPECT_FALSE(fs::path_exist(_tablet_mgr->txn_log_location(_tablet_id, txn_with_loads, load_id_1)));
    EXPECT_FALSE(fs::path_exist(_tablet_mgr->txn_log_location(_tablet_id, txn_with_loads, load_id_2)));
    EXPECT_FALSE(fs::path_exist(_tablet_mgr->txn_log_location(_tablet_id, txn_no_loads)));

    _tablet_mgr->prune_metacache();

    // load_ids txn: both statements retain their own counters and segments.
    ASSIGN_OR_ABORT(auto vlogs_a, _tablet_mgr->get_txn_vlog_group(_tablet_id, version_a));
    ASSERT_EQ(2, vlogs_a.size());
    EXPECT_EQ(load_id_1.SerializeAsString(), vlogs_a[0]->load_id().SerializeAsString());
    EXPECT_EQ(load_id_2.SerializeAsString(), vlogs_a[1]->load_id().SerializeAsString());
    ASSERT_TRUE(vlogs_a[0]->has_op_write());
    ASSERT_TRUE(vlogs_a[1]->has_op_write());
    const auto& first_rs = vlogs_a[0]->op_write().rowset();
    const auto& second_rs = vlogs_a[1]->op_write().rowset();
    EXPECT_EQ(3, first_rs.num_rows());
    EXPECT_EQ(30, first_rs.data_size());
    ASSERT_EQ(1, first_rs.segment_metas_size());
    EXPECT_EQ("batch_a.dat", first_rs.segment_metas(0).filename());
    EXPECT_EQ(5, second_rs.num_rows());
    EXPECT_EQ(50, second_rs.data_size());
    ASSERT_EQ(1, second_rs.segment_metas_size());
    EXPECT_EQ("batch_b.dat", second_rs.segment_metas(0).filename());

    // Non-load_ids txn: straight copy of the source TxnLog, no merge involved.
    ASSIGN_OR_ABORT(auto vlog_b,
                    _tablet_mgr->get_txn_vlog(_tablet_mgr->txn_vlog_location(_tablet_id, version_b), false));
    ASSERT_TRUE(vlog_b->has_op_write());
    ASSERT_TRUE(vlog_b->op_write().has_rowset());
    EXPECT_EQ(7, vlog_b->op_write().rowset().num_rows());
    EXPECT_EQ(70, vlog_b->op_write().rowset().data_size());
    ASSERT_EQ(1, vlog_b->op_write().rowset().segment_metas_size());
    EXPECT_EQ("batch_c.dat", vlog_b->op_write().rowset().segment_metas(0).filename());
}

TEST_F(LakeServiceTest, test_publish_version_empty_txn_log) {
    // Publish EMPTY_TXN_LOG
    {
        PublishVersionRequest request;
        PublishVersionResponse response;
        request.set_base_version(1);
        request.set_new_version(2);
        request.add_tablet_ids(_tablet_id);
        request.add_txn_ids(-1);
        _lake_service.publish_version(nullptr, &request, &response, nullptr);
        ASSERT_EQ(0, response.failed_tablets_size());
    }

    ASSIGN_OR_ABORT(auto tablet, _tablet_mgr->get_tablet(_tablet_id));
    ASSIGN_OR_ABORT(auto metadata, tablet.get_metadata(2));
    ASSERT_EQ(2, metadata->version());
    ASSERT_EQ(_tablet_id, metadata->id());
}

TEST_F(LakeServiceTest, test_publish_version_for_schema_change) {
    // write 1 rowset when schema change
    {
        TxnLog txnlog;
        txnlog.set_tablet_id(_tablet_id);
        txnlog.set_txn_id(1000);
        txnlog.mutable_op_write()->mutable_rowset()->set_overlapped(false);
        txnlog.mutable_op_write()->mutable_rowset()->set_num_rows(4);
        txnlog.mutable_op_write()->mutable_rowset()->set_data_size(14);
        txnlog.mutable_op_write()->mutable_rowset()->add_segment_metas()->set_filename("4.dat");
        txnlog.mutable_op_write()->mutable_rowset()->add_segment_metas()->set_filename("5.dat");
        txnlog.mutable_op_write()->mutable_rowset()->add_segment_metas()->set_filename("6.dat");
        ASSERT_OK(_tablet_mgr->put_txn_log(txnlog));

        PublishLogVersionRequest request;
        PublishLogVersionResponse response;
        request.add_tablet_ids(_tablet_id);
        request.set_txn_id(1000);
        request.set_version(4);
        brpc::Controller cntl;
        _lake_service.publish_log_version(&cntl, &request, &response, nullptr);
        ASSERT_FALSE(cntl.Failed());
        ASSERT_EQ(0, response.failed_tablets_size());
    }

    // schema change with 2 rowsets
    {
        TxnLog txnlog;
        txnlog.set_tablet_id(_tablet_id);
        txnlog.set_txn_id(1001);
        auto op_schema_change = txnlog.mutable_op_schema_change();
        op_schema_change->set_alter_version(3);
        auto rowset0 = op_schema_change->add_rowsets();
        rowset0->set_id(1);
        rowset0->set_overlapped(true);
        rowset0->set_num_rows(2);
        rowset0->set_data_size(12);
        rowset0->add_segment_metas()->set_filename("1.dat");
        rowset0->add_segment_metas()->set_filename("2.dat");
        auto rowset1 = op_schema_change->add_rowsets();
        rowset1->set_id(3);
        rowset1->set_overlapped(false);
        rowset1->set_num_rows(3);
        rowset1->set_data_size(13);
        rowset1->add_segment_metas()->set_filename("3.dat");
        ASSERT_OK(_tablet_mgr->put_txn_log(txnlog));
    }

    PublishVersionRequest request;
    request.set_base_version(1);
    request.set_new_version(5);
    request.add_tablet_ids(_tablet_id);
    request.add_txn_ids(1001);

    // fail to get txn vlog
    {
        TEST_ENABLE_ERROR_POINT("TabletManager::get_txn_vlog", Status::InternalError("injected internal error"));
        SyncPoint::GetInstance()->EnableProcessing();
        DeferOp defer([]() {
            TEST_DISABLE_ERROR_POINT("TabletManager::get_txn_vlog");
            SyncPoint::GetInstance()->DisableProcessing();
        });

        PublishVersionResponse response;
        brpc::Controller cntl;
        _lake_service.publish_version(&cntl, &request, &response, nullptr);
        ASSERT_FALSE(cntl.Failed());
        ASSERT_EQ(1, response.failed_tablets_size());
        ASSERT_EQ(_tablet_id, response.failed_tablets(0));
    }
    // txn vlog does not exit
    {
        TEST_ENABLE_ERROR_POINT("TabletManager::get_txn_vlog", Status::NotFound("injected not found"));
        SyncPoint::GetInstance()->EnableProcessing();
        DeferOp defer([]() {
            TEST_DISABLE_ERROR_POINT("TabletManager::get_txn_vlog");
            SyncPoint::GetInstance()->DisableProcessing();
        });

        PublishVersionResponse response;
        brpc::Controller cntl;
        _lake_service.publish_version(&cntl, &request, &response, nullptr);
        ASSERT_FALSE(cntl.Failed());
        ASSERT_EQ(1, response.failed_tablets_size());
        ASSERT_EQ(_tablet_id, response.failed_tablets(0));
    }
    // apply schema change log failed
    {
        TEST_ENABLE_ERROR_POINT("NonPrimaryKeyTxnLogApplier::apply_schema_change_log",
                                Status::InternalError("injected apply error"));
        SyncPoint::GetInstance()->EnableProcessing();
        DeferOp defer([]() {
            TEST_DISABLE_ERROR_POINT("NonPrimaryKeyTxnLogApplier::apply_schema_change_log");
            SyncPoint::GetInstance()->DisableProcessing();
        });

        PublishVersionResponse response;
        brpc::Controller cntl;
        _lake_service.publish_version(&cntl, &request, &response, nullptr);
        ASSERT_FALSE(cntl.Failed());
        ASSERT_EQ(1, response.failed_tablets_size());
        ASSERT_EQ(_tablet_id, response.failed_tablets(0));
    }
    // apply write log failed
    {
        TEST_ENABLE_ERROR_POINT("NonPrimaryKeyTxnLogApplier::apply_write_log",
                                Status::InternalError("injected apply error"));
        SyncPoint::GetInstance()->EnableProcessing();
        DeferOp defer([]() {
            TEST_DISABLE_ERROR_POINT("NonPrimaryKeyTxnLogApplier::apply_write_log");
            SyncPoint::GetInstance()->DisableProcessing();
        });

        PublishVersionResponse response;
        brpc::Controller cntl;
        _lake_service.publish_version(&cntl, &request, &response, nullptr);
        ASSERT_FALSE(cntl.Failed());
        ASSERT_EQ(1, response.failed_tablets_size());
        ASSERT_EQ(_tablet_id, response.failed_tablets(0));
    }
    // apply success
    {
        PublishVersionResponse response;
        brpc::Controller cntl;
        _lake_service.publish_version(&cntl, &request, &response, nullptr);
        ASSERT_FALSE(cntl.Failed());
        ASSERT_EQ(0, response.failed_tablets_size());
        ASSERT_TRUE(response.compaction_scores().contains(_tablet_id));
    }
    _tablet_mgr->prune_metacache();
    // publish again
    {
        PublishVersionResponse response;
        brpc::Controller cntl;
        _lake_service.publish_version(&cntl, &request, &response, nullptr);
        ASSERT_FALSE(cntl.Failed());
        ASSERT_EQ(0, response.failed_tablets_size());
        ASSERT_TRUE(response.compaction_scores().contains(_tablet_id));
    }
    ASSIGN_OR_ABORT(auto tablet, _tablet_mgr->get_tablet(_tablet_id));
    ASSIGN_OR_ABORT(auto metadata, tablet.get_metadata(5));
    ASSERT_EQ(5, metadata->version());
    ASSERT_EQ(3, metadata->rowsets().size());
    const auto& rowset0 = metadata->rowsets(0);
    ASSERT_TRUE(rowset0.overlapped());
    ASSERT_EQ(2, rowset0.num_rows());
    ASSERT_EQ(12, rowset0.data_size());
    ASSERT_EQ(2, rowset0.segment_metas_size());
    const auto& rowset1 = metadata->rowsets(1);
    ASSERT_FALSE(rowset1.overlapped());
    ASSERT_EQ(3, rowset1.num_rows());
    ASSERT_EQ(13, rowset1.data_size());
    ASSERT_EQ(1, rowset1.segment_metas_size());
    const auto& rowset2 = metadata->rowsets(2);
    ASSERT_FALSE(rowset2.overlapped());
    ASSERT_EQ(4, rowset2.num_rows());
    ASSERT_EQ(14, rowset2.data_size());
    ASSERT_EQ(3, rowset2.segment_metas_size());

    StorageEngine::instance()->wait_storage_cleanup_tasks();
    EXPECT_FALSE(fs::path_exist(_tablet_mgr->txn_log_location(_tablet_id, 1000)));
    EXPECT_FALSE(fs::path_exist(_tablet_mgr->txn_log_location(_tablet_id, 1001)));
    EXPECT_FALSE(fs::path_exist(_tablet_mgr->txn_vlog_location(_tablet_id, 4)));
}

TEST_F(LakeServiceTest, test_abort_compaction) {
    SyncPoint::GetInstance()->EnableProcessing();
    SyncPoint::GetInstance()->LoadDependency(
            {{"CompactionScheduler::compact:return", "LakeServiceImpl::abort_compaction:enter"},
             {"LakeServiceImpl::abort_compaction:aborted", "CompactionScheduler::do_compaction:before_execute_task"}});

    DeferOp defer([]() { SyncPoint::GetInstance()->DisableProcessing(); });

    auto txn_id = next_id();

    auto compaction_thread = std::thread([&]() {
        brpc::Controller cntl;
        CompactRequest request;
        CompactResponse response;
        request.add_tablet_ids(_tablet_id);
        request.set_txn_id(txn_id);
        request.set_version(1);
        CountDownLatch latch(1);
        auto cb = ::google::protobuf::NewCallback(&latch, &CountDownLatch::count_down);
        _lake_service.compact(&cntl, &request, &response, cb);
        latch.wait();
        ASSERT_FALSE(cntl.Failed());
        ASSERT_EQ(1, response.failed_tablets_size());
        ASSERT_EQ(TStatusCode::ABORTED, response.status().status_code());
    });

    {
        brpc::Controller cntl;
        AbortCompactionRequest request;
        AbortCompactionResponse response;
        request.set_txn_id(txn_id);
        _lake_service.abort_compaction(&cntl, &request, &response, nullptr);
        ASSERT_EQ(TStatusCode::OK, response.status().status_code());
    }

    compaction_thread.join();

    {
        brpc::Controller cntl;
        AbortCompactionRequest request;
        AbortCompactionResponse response;
        request.set_txn_id(txn_id);
        _lake_service.abort_compaction(&cntl, &request, &response, nullptr);
        ASSERT_EQ(TStatusCode::NOT_FOUND, response.status().status_code());
    }
}

// https://github.com/StarRocks/starrocks/issues/28244
TEST_F(LakeServiceTest, test_publish_version_issue28244) {
    {
        TxnLog txnlog;
        txnlog.set_tablet_id(_tablet_id);
        txnlog.set_txn_id(102301);
        txnlog.mutable_op_write()->mutable_rowset()->set_overlapped(true);
        txnlog.mutable_op_write()->mutable_rowset()->set_num_rows(101);
        txnlog.mutable_op_write()->mutable_rowset()->set_data_size(4096);
        txnlog.mutable_op_write()->mutable_rowset()->add_segment_metas()->set_filename("xxxxx.dat");
        ASSERT_OK(_tablet_mgr->put_txn_log(txnlog));
    }

    SyncPoint::GetInstance()->SetCallBack("publish_version:delete_txn_log",
                                          [](void* st) { *(Status*)st = Status::InternalError("injected"); });
    SyncPoint::GetInstance()->LoadDependency(
            {{"LakeServiceImpl::publish_version:return", "publish_version:delete_txn_log"}});
    SyncPoint::GetInstance()->EnableProcessing();

    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("publish_version:delete_txn_log");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    {
        PublishVersionRequest request;
        PublishVersionResponse response;
        request.set_base_version(1);
        request.set_new_version(2);
        request.add_tablet_ids(_tablet_id);
        request.add_txn_ids(102301);
        _lake_service.publish_version(nullptr, &request, &response, nullptr);
        ASSERT_EQ(0, response.failed_tablets_size());
    }

    StorageEngine::instance()->wait_storage_cleanup_tasks();
    ASSERT_TRUE(_tablet_mgr->get_txn_log(_tablet_id, 102301).status().is_not_found());
}

TEST_F(LakeServiceTest, test_get_tablet_stats) {
    TabletStatRequest request;
    TabletStatResponse response;
    auto* info = request.add_tablet_infos();
    info->set_tablet_id(_tablet_id);
    info->set_version(1);

    // Prune metadata cache before getting tablet stats
    _tablet_mgr->metacache()->prune();

    _lake_service.get_tablet_stats(nullptr, &request, &response, nullptr);
    ASSERT_EQ(1, response.tablet_stats_size());
    ASSERT_EQ(_tablet_id, response.tablet_stats(0).tablet_id());
    ASSERT_EQ(0, response.tablet_stats(0).num_rows());
    ASSERT_EQ(0, response.tablet_stats(0).data_size());

    // Write some data into the tablet, num_rows = 1024, data_size=65536
    size_t expected_num_rows = 1024;
    size_t expected_data_size = 65536;
    auto txn_log = generate_write_txn_log(2, expected_num_rows, expected_data_size);
    ASSERT_OK(_tablet_mgr->put_txn_log(txn_log));

    { // Publish version request
        PublishVersionRequest request;
        request.set_base_version(1);
        request.set_new_version(3);
        request.add_tablet_ids(_tablet_id);
        request.add_txn_ids(txn_log.txn_id());
        ASSIGN_OR_ABORT(auto tablet, _tablet_mgr->get_tablet(_tablet_id));
        // Publish txn batch
        PublishVersionResponse response;
        _lake_service.publish_version(nullptr, &request, &response, nullptr);
        ASSERT_EQ(0, response.failed_tablets_size());
    }

    // Prune the metacache so we can verify that get_tablet_stats() itself does not refill it.
    // publish_version() above may have cached v3 metadata.
    _tablet_mgr->metacache()->prune();

    { // get the tablet stat again
        TabletStatRequest request;
        TabletStatResponse response;
        auto* info = request.add_tablet_infos();
        info->set_tablet_id(_tablet_id);
        info->set_version(3);
        _lake_service.get_tablet_stats(nullptr, &request, &response, nullptr);
        EXPECT_EQ(1, response.tablet_stats_size());
        EXPECT_EQ(_tablet_id, response.tablet_stats(0).tablet_id());
        EXPECT_EQ(expected_num_rows, response.tablet_stats(0).num_rows());
        EXPECT_EQ(expected_data_size, response.tablet_stats(0).data_size());
    }

    // get_tablet_stats() should not fill the metadata cache (fill_cache=false) to avoid polluting
    // the precious LRU metacache with stat-collection workloads.
    auto cache_key_v1 = _tablet_mgr->tablet_metadata_location(_tablet_id, 1);
    auto cache_key_v3 = _tablet_mgr->tablet_metadata_location(_tablet_id, 3);
    ASSERT_TRUE(_tablet_mgr->metacache()->lookup_tablet_metadata(
                        starrocks::lake::MetacacheKey::tablet_metadata(cache_key_v1)) == nullptr);
    ASSERT_TRUE(_tablet_mgr->metacache()->lookup_tablet_metadata(
                        starrocks::lake::MetacacheKey::tablet_metadata(cache_key_v3)) == nullptr);

    // test timeout
    response.clear_tablet_stats();
    request.set_timeout_ms(5);

    SyncPoint::GetInstance()->SetCallBack("LakeServiceImpl::get_tablet_stats:before_submit",
                                          [](void*) { std::this_thread::sleep_for(std::chrono::milliseconds(10)); });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([&]() {
        SyncPoint::GetInstance()->ClearCallBack("LakeServiceImpl::get_tablet_stats:before_submit");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    _lake_service.get_tablet_stats(nullptr, &request, &response, nullptr);
    ASSERT_EQ(0, response.tablet_stats_size());
}

TEST_F(LakeServiceTest, test_get_tablet_stats_reports_shared_files) {
    // Publish a version whose single rowset carries one shared segment.
    ASSERT_OK(_tablet_mgr->put_tablet_metadata([&] {
        auto metadata = std::make_shared<TabletMetadataPB>();
        metadata->set_id(_tablet_id);
        metadata->set_version(3);
        auto* rowset = metadata->add_rowsets();
        rowset->set_id(1);
        rowset->set_num_rows(10);
        rowset->set_data_size(100);
        auto* segment = rowset->add_segment_metas();
        segment->set_filename("shared_seg.dat");
        segment->set_shared(true);
        return metadata;
    }()));

    TabletStatRequest request;
    TabletStatResponse response;
    auto* info = request.add_tablet_infos();
    info->set_tablet_id(_tablet_id);
    info->set_version(3);

    _tablet_mgr->metacache()->prune();
    _lake_service.get_tablet_stats(nullptr, &request, &response, nullptr);

    ASSERT_EQ(1, response.tablet_stats_size());
    ASSERT_TRUE(response.tablet_stats(0).has_has_shared_files());
    EXPECT_TRUE(response.tablet_stats(0).has_shared_files());
}

TEST_F(LakeServiceTest, test_get_tablet_stats_reports_no_shared_files) {
    ASSERT_OK(_tablet_mgr->put_tablet_metadata([&] {
        auto metadata = std::make_shared<TabletMetadataPB>();
        metadata->set_id(_tablet_id);
        metadata->set_version(4);
        auto* rowset = metadata->add_rowsets();
        rowset->set_id(1);
        rowset->set_num_rows(10);
        rowset->set_data_size(100);
        auto* segment = rowset->add_segment_metas();
        segment->set_filename("private_seg.dat");
        segment->set_shared(false);
        return metadata;
    }()));

    TabletStatRequest request;
    TabletStatResponse response;
    auto* info = request.add_tablet_infos();
    info->set_tablet_id(_tablet_id);
    info->set_version(4);

    _tablet_mgr->metacache()->prune();
    _lake_service.get_tablet_stats(nullptr, &request, &response, nullptr);

    ASSERT_EQ(1, response.tablet_stats_size());
    ASSERT_TRUE(response.tablet_stats(0).has_has_shared_files());
    EXPECT_FALSE(response.tablet_stats(0).has_shared_files());
}

TEST_F(LakeServiceTest, test_get_tablet_stats_null_thread_pool) {
    SyncPoint::GetInstance()->SetCallBack("LakeServiceImpl::get_tablet_stats:thread_pool",
                                          [](void* arg) { *static_cast<ThreadPool**>(arg) = nullptr; });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("LakeServiceImpl::get_tablet_stats:thread_pool");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    brpc::Controller cntl;
    TabletStatRequest request;
    TabletStatResponse response;
    auto* info = request.add_tablet_infos();
    info->set_tablet_id(_tablet_id);
    info->set_version(1);
    _lake_service.get_tablet_stats(&cntl, &request, &response, nullptr);
    ASSERT_TRUE(cntl.Failed());
    ASSERT_EQ("lake metadata fetch thread pool is null", cntl.ErrorText());
}

// Verify that DUP_KEYS tablet stats are computed correctly without involving
// get_rowset_num_deletes() (which is only meaningful for PK tablets).
TEST_F(LakeServiceTest, test_get_tablet_stats_dup_keys_no_delvec) {
    // Create a DUP_KEYS tablet (the default fixture tablet type)
    size_t expected_num_rows = 500;
    size_t expected_data_size = 8192;
    auto txn_log = generate_write_txn_log(1, expected_num_rows, expected_data_size);
    ASSERT_OK(_tablet_mgr->put_txn_log(txn_log));

    { // Publish version
        PublishVersionRequest req;
        req.set_base_version(1);
        req.set_new_version(2);
        req.add_tablet_ids(_tablet_id);
        req.add_txn_ids(txn_log.txn_id());
        PublishVersionResponse resp;
        _lake_service.publish_version(nullptr, &req, &resp, nullptr);
        ASSERT_EQ(0, resp.failed_tablets_size());
    }

    TabletStatRequest request;
    TabletStatResponse response;
    auto* info = request.add_tablet_infos();
    info->set_tablet_id(_tablet_id);
    info->set_version(2);

    _tablet_mgr->metacache()->prune();
    _lake_service.get_tablet_stats(nullptr, &request, &response, nullptr);
    ASSERT_EQ(1, response.tablet_stats_size());
    EXPECT_EQ(_tablet_id, response.tablet_stats(0).tablet_id());
    // For DUP_KEYS tablets num_dels in rowset metadata is always 0, so num_rows == expected
    EXPECT_EQ(expected_num_rows, response.tablet_stats(0).num_rows());
    EXPECT_EQ(expected_data_size, response.tablet_stats(0).data_size());
}

// Verify that in approximate mode (default), num_dels from rowset metadata is used for PK tablets
// instead of calling get_rowset_num_deletes() which reads delete vectors from object storage.
TEST_F(LakeServiceTest, test_get_tablet_stats_pk_approximate_mode) {
    // Re-create the test tablet as a PRIMARY_KEYS tablet
    auto pk_metadata = lake::generate_simple_tablet_metadata(PRIMARY_KEYS);
    int64_t pk_tablet_id = pk_metadata->id();
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(pk_metadata));

    // Simulate a rowset with num_rows=100 and num_dels=20 (80 live rows)
    auto txn_id = next_id();
    TxnLog txn_log;
    txn_log.set_tablet_id(pk_tablet_id);
    txn_log.set_partition_id(_partition_id);
    txn_log.set_txn_id(txn_id);
    auto* rowset = txn_log.mutable_op_write()->mutable_rowset();
    rowset->set_num_rows(100);
    rowset->set_data_size(4096);
    rowset->set_num_dels(20); // 20 rows deleted but not yet compacted
    ASSERT_OK(_tablet_mgr->put_txn_log(txn_log));

    { // Publish version
        PublishVersionRequest req;
        req.set_base_version(1);
        req.set_new_version(2);
        req.add_tablet_ids(pk_tablet_id);
        req.add_txn_ids(txn_id);
        PublishVersionResponse resp;
        _lake_service.publish_version(nullptr, &req, &resp, nullptr);
        ASSERT_EQ(0, resp.failed_tablets_size());
    }

    // Force approximate mode for this case, independent of global default value.
    bool old_value = config::lake_enable_accurate_pk_row_count;
    config::lake_enable_accurate_pk_row_count = false;
    DeferOp restore_config([old_value] { config::lake_enable_accurate_pk_row_count = old_value; });

    TabletStatRequest request;
    TabletStatResponse response;
    auto* info = request.add_tablet_infos();
    info->set_tablet_id(pk_tablet_id);
    info->set_version(2);

    _tablet_mgr->metacache()->prune();
    _lake_service.get_tablet_stats(nullptr, &request, &response, nullptr);
    ASSERT_EQ(1, response.tablet_stats_size());
    EXPECT_EQ(pk_tablet_id, response.tablet_stats(0).tablet_id());
    // Approximate mode: num_rows - num_dels = 100 - 20 = 80
    EXPECT_EQ(80, response.tablet_stats(0).num_rows());
}

// Verify that in accurate mode, get_rowset_num_deletes() is used for PK tablets
// to get precise row counts by reading delete vectors from object storage.
TEST_F(LakeServiceTest, test_get_tablet_stats_pk_accurate_mode) {
    // Re-create the test tablet as a PRIMARY_KEYS tablet
    auto pk_metadata = lake::generate_simple_tablet_metadata(PRIMARY_KEYS);
    int64_t pk_tablet_id = pk_metadata->id();
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(pk_metadata));

    // Simulate a rowset with num_rows=200 and num_dels=50
    auto txn_id = next_id();
    TxnLog txn_log;
    txn_log.set_tablet_id(pk_tablet_id);
    txn_log.set_partition_id(_partition_id);
    txn_log.set_txn_id(txn_id);
    auto* rowset = txn_log.mutable_op_write()->mutable_rowset();
    rowset->set_num_rows(200);
    rowset->set_data_size(8192);
    rowset->set_num_dels(50);
    ASSERT_OK(_tablet_mgr->put_txn_log(txn_log));

    { // Publish version
        PublishVersionRequest req;
        req.set_base_version(1);
        req.set_new_version(2);
        req.add_tablet_ids(pk_tablet_id);
        req.add_txn_ids(txn_id);
        PublishVersionResponse resp;
        _lake_service.publish_version(nullptr, &req, &resp, nullptr);
        ASSERT_EQ(0, resp.failed_tablets_size());
    }

    // Enable accurate mode
    bool old_value = config::lake_enable_accurate_pk_row_count;
    config::lake_enable_accurate_pk_row_count = true;
    DeferOp restore_config([old_value] { config::lake_enable_accurate_pk_row_count = old_value; });

    TabletStatRequest request;
    TabletStatResponse response;
    auto* info = request.add_tablet_infos();
    info->set_tablet_id(pk_tablet_id);
    info->set_version(2);

    _tablet_mgr->metacache()->prune();
    _lake_service.get_tablet_stats(nullptr, &request, &response, nullptr);
    ASSERT_EQ(1, response.tablet_stats_size());
    EXPECT_EQ(pk_tablet_id, response.tablet_stats(0).tablet_id());
    // In accurate mode, get_rowset_num_deletes() reads actual delete vectors.
    // Without actual delete vectors written, no deletes should be deducted.
    EXPECT_EQ(200, response.tablet_stats(0).num_rows());
    EXPECT_EQ(8192, response.tablet_stats(0).data_size());
}

// Verify that tablet stat collection logs a slow warning when elapsed time exceeds
// the configured threshold (lake_tablet_stat_slow_log_ms).
TEST_F(LakeServiceTest, test_get_tablet_stats_slow_log) {
    // Set a very low threshold so that even a fast task triggers the slow log
    int64_t old_threshold = config::lake_tablet_stat_slow_log_ms;
    config::lake_tablet_stat_slow_log_ms = 0; // 0 ms: any task should be logged as slow
    DeferOp restore_config([old_threshold] { config::lake_tablet_stat_slow_log_ms = old_threshold; });
    std::atomic<bool> slow_log_triggered = false;
    SyncPoint::GetInstance()->SetCallBack("LakeServiceImpl::get_tablet_stats:slow_log",
                                          [&](void* /*arg*/) { slow_log_triggered.store(true); });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp clear_sync_point([&]() {
        SyncPoint::GetInstance()->ClearCallBack("LakeServiceImpl::get_tablet_stats:slow_log");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    TabletStatRequest request;
    TabletStatResponse response;
    auto* info = request.add_tablet_infos();
    info->set_tablet_id(_tablet_id);
    info->set_version(1);

    _tablet_mgr->metacache()->prune();
    _lake_service.get_tablet_stats(nullptr, &request, &response, nullptr);
    ASSERT_EQ(1, response.tablet_stats_size());
    ASSERT_TRUE(slow_log_triggered.load());
    EXPECT_EQ(_tablet_id, response.tablet_stats(0).tablet_id());
    EXPECT_EQ(0, response.tablet_stats(0).num_rows());
    EXPECT_EQ(0, response.tablet_stats(0).data_size());
}

// Verify that get_tablet_stats() does NOT fill the metadata cache (fill_cache=false) so that
// stat-collection workloads do not evict hot metadata entries from the precious LRU metacache.
TEST_F(LakeServiceTest, test_get_tablet_stats_does_not_pollute_metacache) {
    _tablet_mgr->metacache()->prune();

    TabletStatRequest request;
    TabletStatResponse response;
    auto* info = request.add_tablet_infos();
    info->set_tablet_id(_tablet_id);
    info->set_version(1);

    _lake_service.get_tablet_stats(nullptr, &request, &response, nullptr);
    ASSERT_EQ(1, response.tablet_stats_size());
    EXPECT_EQ(_tablet_id, response.tablet_stats(0).tablet_id());

    // Metadata must NOT be in the metacache after a stat request
    auto cache_key = _tablet_mgr->tablet_metadata_location(_tablet_id, 1);
    ASSERT_TRUE(_tablet_mgr->metacache()->lookup_tablet_metadata(
                        starrocks::lake::MetacacheKey::tablet_metadata(cache_key)) == nullptr)
            << "get_tablet_stats should not fill the metacache (fill_cache=false)";
}

TEST_F(LakeServiceTest, test_drop_table_no_thread_pool) {
    ASSERT_OK(FileSystem::Default()->path_exists(kRootLocation));

    SyncPoint::GetInstance()->SetCallBack("AgentServer::Impl::get_thread_pool:1",
                                          [](void* arg) { *(ThreadPool**)arg = nullptr; });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("AgentServer::Impl::get_thread_pool:1");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    DropTableRequest request;
    DropTableResponse response;
    request.set_tablet_id(_tablet_id);
    brpc::Controller cntl;
    _lake_service.drop_table(&cntl, &request, &response, nullptr);
    ASSERT_TRUE(cntl.Failed());
    ASSERT_EQ("no thread pool to run task", cntl.ErrorText());
}

TEST_F(LakeServiceTest, test_drop_table_duplicate_request) {
    ASSERT_OK(FileSystem::Default()->path_exists(kRootLocation));
    SyncPoint::GetInstance()->LoadDependency(
            {{"LakeService::drop_table:duplicate_path_id", "LakeService::drop_table:task_run"}});
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([]() { SyncPoint::GetInstance()->DisableProcessing(); });

    auto path = "/path/for/test/drop/table";

    bthread_t tids[2];
    Status result_status[2];
    for (int i = 0; i < 2; i++) {
        ASSIGN_OR_ABORT(tids[i], bthreads::start_bthread([&, id = i]() {
                            DropTableRequest request;
                            DropTableResponse response;
                            request.set_tablet_id(100);
                            request.set_path(path);
                            brpc::Controller cntl;
                            _lake_service.drop_table(&cntl, &request, &response, nullptr);
                            result_status[id] = Status(response.status());
                        }));
    }
    bthread_join(tids[0], nullptr);
    bthread_join(tids[1], nullptr);
    if (result_status[0].ok()) {
        ASSERT_TRUE(result_status[1].is_already_exist()) << result_status[1];
    } else if (result_status[1].ok()) {
        ASSERT_TRUE(result_status[0].is_already_exist()) << result_status[0];
    } else {
        FAIL() << "All tasks failed. " << result_status[0] << " : " << result_status[1];
    }
}

TEST_F(LakeServiceTest, test_delete_tablet_no_thread_pool) {
    SyncPoint::GetInstance()->SetCallBack("AgentServer::Impl::get_thread_pool:1",
                                          [](void* arg) { *(ThreadPool**)arg = nullptr; });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("AgentServer::Impl::get_thread_pool:1");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    brpc::Controller cntl;
    DeleteTabletRequest request;
    DeleteTabletResponse response;
    request.add_tablet_ids(_tablet_id);
    _lake_service.delete_tablet(&cntl, &request, &response, nullptr);
    ASSERT_TRUE(cntl.Failed());
    ASSERT_EQ("no thread pool to run task", cntl.ErrorText());
}

TEST_F(LakeServiceTest, test_vacuum_null_thread_pool) {
    SyncPoint::GetInstance()->SetCallBack("AgentServer::Impl::get_thread_pool:1",
                                          [](void* arg) { *(ThreadPool**)arg = nullptr; });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("AgentServer::Impl::get_thread_pool:1");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    brpc::Controller cntl;
    VacuumRequest request;
    VacuumResponse response;
    request.add_tablet_ids(_tablet_id);
    request.set_partition_id(next_id());
    _lake_service.vacuum(&cntl, &request, &response, nullptr);
    ASSERT_EQ("vacuum thread pool is null", cntl.ErrorText());
}

TEST_F(LakeServiceTest, test_vacuum_thread_pool_full) {
    SyncPoint::GetInstance()->SetCallBack("ThreadPool::do_submit:1", [](void* arg) { *(int64_t*)arg = 0; });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("ThreadPool::do_submit:1");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    brpc::Controller cntl;
    VacuumRequest request;
    VacuumResponse response;
    request.add_tablet_ids(_tablet_id);
    request.set_partition_id(next_id());
    _lake_service.vacuum(&cntl, &request, &response, nullptr);
    EXPECT_FALSE(cntl.Failed());
    EXPECT_EQ(TStatusCode::SERVICE_UNAVAILABLE, response.status().status_code()) << response.status().status_code();
}

TEST_F(LakeServiceTest, test_vacuum_full_null_thread_pool) {
    SyncPoint::GetInstance()->SetCallBack("AgentServer::Impl::get_thread_pool:1",
                                          [](void* arg) { *(ThreadPool**)arg = nullptr; });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("AgentServer::Impl::get_thread_pool:1");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    brpc::Controller cntl;
    VacuumFullRequest request;
    VacuumFullResponse response;
    request.set_tablet_id(_tablet_id);
    _lake_service.vacuum_full(&cntl, &request, &response, nullptr);
    ASSERT_EQ("full vacuum thread pool is null", cntl.ErrorText());
}

TEST_F(LakeServiceTest, test_vacuum_full_thread_pool_full) {
    SyncPoint::GetInstance()->SetCallBack("ThreadPool::do_submit:1", [](void* arg) { *(int64_t*)arg = 0; });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("ThreadPool::do_submit:1");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    brpc::Controller cntl;
    VacuumFullRequest request;
    VacuumFullResponse response;
    request.set_tablet_id(_tablet_id);
    _lake_service.vacuum_full(&cntl, &request, &response, nullptr);
    EXPECT_FALSE(cntl.Failed()) << cntl.ErrorText();
    EXPECT_EQ(TStatusCode::SERVICE_UNAVAILABLE, response.status().status_code()) << response.status().status_code();
}

TEST_F(LakeServiceTest, test_duplicated_vacuum_request) {
    SyncPoint::GetInstance()->LoadDependency({{"LakeServiceImpl::vacuum:1", "LakeServiceImpl::vacuum:2"}});
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([]() { SyncPoint::GetInstance()->DisableProcessing(); });

    auto duplicate = false;
    auto partition_id = next_id();

    auto t = std::thread([&]() {
        brpc::Controller cntl;
        VacuumRequest request;
        VacuumResponse response;
        request.add_tablet_ids(_tablet_id);
        request.set_partition_id(partition_id);
        _lake_service.vacuum(&cntl, &request, &response, nullptr);
        if (cntl.ErrorText() == fmt::format("duplicated vacuum request of partition {}", partition_id)) {
            duplicate = true;
        }
    });

    {
        brpc::Controller cntl;
        VacuumRequest request;
        VacuumResponse response;
        request.add_tablet_ids(_tablet_id);
        request.set_partition_id(partition_id);
        _lake_service.vacuum(&cntl, &request, &response, nullptr);
        if (cntl.ErrorText() == fmt::format("duplicated vacuum request of partition {}", partition_id)) {
            duplicate = true;
        }
    }

    t.join();

    ASSERT_TRUE(duplicate);
}

TEST_F(LakeServiceTest, test_vacuum_task_deadline_exceeded) {
    // Make every deadline check observe a clock far past the deadline. The callback only
    // fires when the handler threads a positive deadline into the vacuum task, so this also
    // guards against regressions where the handler stops passing the deadline down.
    SyncPoint::GetInstance()->SetCallBack("vacuum:check_deadline",
                                          [](void* arg) { *(int64_t*)arg = int64_t{1} << 62; });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("vacuum:check_deadline");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    {
        // A request carrying timeout_ms aborts with TIMEOUT once the deadline passes.
        brpc::Controller cntl;
        VacuumRequest request;
        VacuumResponse response;
        request.add_tablet_ids(_tablet_id);
        request.set_partition_id(next_id());
        request.set_min_retain_version(1);
        request.set_grace_timestamp(::time(nullptr));
        request.set_timeout_ms(60 * 60 * 1000L);
        _lake_service.vacuum(&cntl, &request, &response, nullptr);
        EXPECT_FALSE(cntl.Failed()) << cntl.ErrorText();
        ASSERT_EQ(TStatusCode::TIMEOUT, response.status().status_code()) << response.status().status_code();
    }

    {
        // A request without timeout_ms (older FE versions) carries no deadline: even with the
        // mocked clock the task runs to completion as before.
        brpc::Controller cntl;
        VacuumRequest request;
        VacuumResponse response;
        request.add_tablet_ids(_tablet_id);
        request.set_partition_id(next_id());
        request.set_min_retain_version(1);
        request.set_grace_timestamp(::time(nullptr));
        _lake_service.vacuum(&cntl, &request, &response, nullptr);
        EXPECT_FALSE(cntl.Failed()) << cntl.ErrorText();
        ASSERT_EQ(0, response.status().status_code()) << response.status().status_code();
    }

    {
        // Setting lake_vacuum_enable_task_timeout to false disables the deadline: a request
        // carrying timeout_ms still runs to completion.
        bool old_value = config::lake_vacuum_enable_task_timeout;
        config::lake_vacuum_enable_task_timeout = false;
        DeferOp restore_config([old_value] { config::lake_vacuum_enable_task_timeout = old_value; });
        brpc::Controller cntl;
        VacuumRequest request;
        VacuumResponse response;
        request.add_tablet_ids(_tablet_id);
        request.set_partition_id(next_id());
        request.set_min_retain_version(1);
        request.set_grace_timestamp(::time(nullptr));
        request.set_timeout_ms(60 * 60 * 1000L);
        _lake_service.vacuum(&cntl, &request, &response, nullptr);
        EXPECT_FALSE(cntl.Failed()) << cntl.ErrorText();
        ASSERT_EQ(0, response.status().status_code()) << response.status().status_code();
    }
}

TEST_F(LakeServiceTest, test_lock_and_unlock_tablet_metadata) {
    {
        LockTabletMetadataRequest request;
        LockTabletMetadataResponse response;
        request.set_tablet_id(10);
        request.set_version(5);
        brpc::Controller cntl;
        _lake_service.lock_tablet_metadata(&cntl, &request, &response, nullptr);
        ASSERT_TRUE(cntl.Failed());
    }
    {
        UnlockTabletMetadataRequest request;
        UnlockTabletMetadataResponse response;
        request.set_tablet_id(10);
        request.set_version(13);
        request.set_expire_time(10000);
        brpc::Controller cntl;
        _lake_service.unlock_tablet_metadata(&cntl, &request, &response, nullptr);
        ASSERT_TRUE(cntl.Failed());
    }
}

TEST_F(LakeServiceTest, test_abort_txn2) {
    ASSIGN_OR_ABORT(auto tablet, _tablet_mgr->get_tablet(_tablet_id));
    ASSIGN_OR_ABORT(auto metadata, tablet.get_metadata(1));

    auto load_mgr = _load_channel_mgr.get();
    auto db_id = next_id();
    auto table_id = next_id();
    auto partition_id = next_id();
    auto index_id = metadata->schema().id();
    auto txn_id = next_id();
    PUniqueId load_id;
    load_id.set_hi(next_id());
    load_id.set_lo(next_id());
    // Open load channel
    {
        PTabletWriterOpenRequest request;
        PTabletWriterOpenResult response;
        request.set_is_lake_tablet(true);
        request.mutable_id()->CopyFrom(load_id);
        request.set_table_id(table_id);
        request.set_index_id(index_id);
        request.set_txn_id(txn_id);
        request.set_num_senders(1);
        request.set_need_gen_rollup(false);
        request.set_load_channel_timeout_s(10000000);
        request.set_is_vectorized(true);
        request.set_table_id(next_id());
        request.mutable_schema()->set_db_id(db_id);
        request.mutable_schema()->set_table_id(table_id);
        request.mutable_schema()->set_version(1);
        auto index = request.mutable_schema()->add_indexes();
        index->set_id(index_id);
        index->set_schema_hash(0);
        index->set_schema_id(metadata->schema().id());
        for (int i = 0, sz = metadata->schema().column_size(); i < sz; i++) {
            const auto& column = metadata->schema().column(i);
            auto slot = request.mutable_schema()->add_slot_descs();
            slot->set_id(i);
            slot->set_byte_offset(i * sizeof(int) /*unused*/);
            slot->set_col_name(column.name() /*unused*/);
            slot->set_slot_idx(i);
            slot->set_is_materialized(true);
            ASSERT_EQ("INT", column.type());
            slot->mutable_slot_type()->add_types()->mutable_scalar_type()->set_type(TYPE_INT);

            index->add_columns(metadata->schema().column(i).name());
        }
        request.mutable_schema()->mutable_tuple_desc()->set_id(1);
        request.mutable_schema()->mutable_tuple_desc()->set_byte_size(8 /*unused*/);
        request.mutable_schema()->mutable_tuple_desc()->set_num_null_bytes(0 /*unused*/);
        request.mutable_schema()->mutable_tuple_desc()->set_table_id(10 /*unused*/);

        auto ptablet = request.add_tablets();
        ptablet->set_partition_id(partition_id);
        ptablet->set_tablet_id(metadata->id());

        MockClosure closure;
        load_mgr->open(nullptr, request, &response, &closure);
        ASSERT_TRUE(Awaitility().timeout(60 * 1000 * 1000).until([&] { return closure.has_run(); }));
        ASSERT_EQ(TStatusCode::OK, response.status().status_code()) << response.status().error_msgs(0);
    }

    auto tablet_schema = TabletSchema::create(metadata->schema());
    auto schema = std::make_shared<Schema>(ChunkHelper::convert_schema(tablet_schema));

    auto generate_data = [=](int64_t chunk_size) -> Chunk {
        std::vector<int> v0(chunk_size);
        std::vector<int> v1(chunk_size);
        std::iota(v0.begin(), v0.end(), 0);
        auto c0 = Int32Column::create();
        auto c1 = Int32Column::create();
        c0->append_numbers(v0.data(), v0.size() * sizeof(int));
        c1->append_numbers(v1.data(), v1.size() * sizeof(int));
        Chunk chunk({std::move(c0), std::move(c1)}, schema);
        chunk.set_slot_id_to_index(0, 0);
        chunk.set_slot_id_to_index(1, 1);
        return chunk;
    };

    auto do_write = [&]() {
        auto chunk_size = 10;
        auto chunk = generate_data(chunk_size);
        bool cancelled = false;
        for (int64_t i = 0; i < 1000; i++) {
            PTabletWriterAddChunkRequest add_chunk_request;
            PTabletWriterAddBatchResult add_chunk_response;
            add_chunk_request.mutable_id()->CopyFrom(load_id);
            add_chunk_request.set_index_id(index_id);
            add_chunk_request.set_sender_id(0);
            add_chunk_request.set_eos(false);
            add_chunk_request.set_packet_seq(i);
            add_chunk_request.set_timeout_ms(60000);

            for (int j = 0; j < chunk_size; j++) {
                add_chunk_request.add_tablet_ids(_tablet_id);
                add_chunk_request.add_partition_ids(partition_id);
            }

            ASSIGN_OR_ABORT(auto chunk_pb, serde::ProtobufChunkSerde::serialize(chunk));
            add_chunk_request.mutable_chunk()->Swap(&chunk_pb);

            load_mgr->add_chunk(add_chunk_request, &add_chunk_response);
            if (add_chunk_response.status().status_code() != TStatusCode::OK) {
                cancelled = MatchPattern(add_chunk_response.status().error_msgs(0),
                                         "*was aborted at *, reason: transaction aborted via LakeService rpc");
                ASSERT_TRUE(cancelled) << add_chunk_response.status();
                break;
            } else {
                std::this_thread::sleep_for(std::chrono::milliseconds(100));
            }
        }
        ASSERT_TRUE(cancelled);
    };

    auto t1 = std::thread(do_write);

    std::this_thread::sleep_for(std::chrono::seconds(2));
    {
        AbortTxnRequest request;
        AbortTxnResponse response;
        request.add_tablet_ids(_tablet_id);
        request.add_txn_ids(txn_id);
        request.set_skip_cleanup(false);
        _lake_service.abort_txn(nullptr, &request, &response, nullptr);
    }

    t1.join();
}

TEST_F(LakeServiceTest, test_abort3) {
    auto txn_id = next_id();
    TxnLog log;
    log.set_tablet_id(_tablet_id);
    log.set_txn_id(txn_id);
    ASSERT_OK(_tablet_mgr->put_txn_log(log));

    AbortTxnRequest request;
    AbortTxnResponse response;
    request.add_tablet_ids(_tablet_id);
    request.set_skip_cleanup(true);
    request.add_txn_ids(log.txn_id());

    _lake_service.abort_txn(nullptr, &request, &response, nullptr);

    StorageEngine::instance()->wait_storage_cleanup_tasks();

    EXPECT_TRUE(fs::path_exist(_tablet_mgr->txn_log_location(_tablet_id, log.txn_id())));
}

TEST_F(LakeServiceTest, test_drop_table_thread_pool_full) {
    SyncPoint::GetInstance()->SetCallBack("ThreadPool::do_submit:1", [](void* arg) { *(int64_t*)arg = 0; });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("ThreadPool::do_submit:1");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    DropTableRequest request;
    DropTableResponse response;
    request.set_tablet_id(_tablet_id);
    brpc::Controller cntl;
    _lake_service.drop_table(&cntl, &request, &response, nullptr);
    ASSERT_FALSE(cntl.Failed());
    ASSERT_TRUE(response.has_status());
    ASSERT_EQ(TStatusCode::SERVICE_UNAVAILABLE, response.status().status_code());
}

TEST_F(LakeServiceTest, test_drop_table_no_permission) {
    SyncPoint::GetInstance()->SetCallBack("PosixFileSystem::delete_dir",
                                          [](void* arg) { *(Status*)arg = Status::IOError("Permission denied"); });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("PosixFileSystem::delete_dir");
        SyncPoint::GetInstance()->DisableProcessing();
    });
    DropTableRequest request;
    DropTableResponse response;
    request.set_tablet_id(_tablet_id);
    brpc::Controller cntl;
    _lake_service.drop_table(&cntl, &request, &response, nullptr);
    ASSERT_FALSE(cntl.Failed());
    ASSERT_EQ(TStatusCode::IO_ERROR, response.status().status_code());
    ASSERT_EQ(1, response.status().error_msgs_size());
    ASSERT_TRUE(MatchPattern(response.status().error_msgs(0), "*Permission denied*"));
}

static TTabletSchema gen_tablet_schema_thrift() {
    TTabletSchema schema;
    schema.__set_id(next_id());
    schema.__set_keys_type(TKeysType::DUP_KEYS);
    schema.__set_schema_hash(0);
    schema.__set_schema_version(2);
    schema.__set_short_key_column_count(1);
    schema.__set_storage_type(TStorageType::COLUMN);
    {
        auto& col = schema.columns.emplace_back();
        col.__set_column_name("c0");
        col.__set_is_key(true);
        col.__set_aggregation_type(TAggregationType::NONE);
        col.__set_col_unique_id(0);
        col.__set_is_allow_null(true);
        col.__set_type_desc(gen_type_desc(TPrimitiveType::BIGINT));
    }
    {
        auto& col = schema.columns.emplace_back();
        col.__set_column_name("d2");
        col.__set_is_key(false);
        col.__set_aggregation_type(TAggregationType::NONE);
        col.__set_col_unique_id(3);
        col.__set_is_allow_null(true);
        col.__set_type_desc(gen_type_desc(TPrimitiveType::DOUBLE));
    }
    return schema;
}

TEST_F(LakeServiceTest, test_publish_version_for_fast_schema_evolution) {
    int64_t alter_txn_id = next_id();
    auto new_schema = gen_tablet_schema_thrift();
    // 1. write txn log for schema evolution
    {
        TUpdateTabletMetaInfoReq req;
        req.__set_tablet_type(TTabletType::TABLET_TYPE_LAKE);
        req.__set_txn_id(alter_txn_id);

        auto& update = req.tabletMetaInfos.emplace_back();
        update.__set_tablet_id(_tablet_id);
        update.__set_create_schema_file(true);
        update.__set_tablet_schema(new_schema);

        lake::SchemaChangeHandler handler(_tablet_mgr);
        ASSERT_OK(handler.process_update_tablet_meta(req));
    }
    // 2. publish version for schema evolution
    {
        brpc::Controller cntl;
        PublishVersionRequest req;
        PublishVersionResponse resp;
        req.set_base_version(1);
        req.set_new_version(2);
        req.add_tablet_ids(_tablet_id);
        req.add_txn_ids(alter_txn_id);
        req.set_commit_time(::time(nullptr));
        _lake_service.publish_version(&cntl, &req, &resp, nullptr);
        ASSERT_FALSE(cntl.Failed()) << cntl.ErrorText();
        ASSERT_EQ(0, resp.status().status_code());
    }
    // 3. verify the new schema
    {
        auto compare_column = [](const TColumn& col1, const TabletColumn& col2) {
            EXPECT_EQ(col1.column_name, col2.name());
            EXPECT_EQ(col1.col_unique_id, col2.unique_id());
            EXPECT_EQ(col1.is_allow_null, col2.is_nullable());
            EXPECT_EQ(col1.is_key, col2.is_key());
            auto t1 = thrift_to_type(col1.type_desc.types[0].scalar_type.type);
            EXPECT_EQ(t1, col2.type());
        };
        ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(_tablet_id, 2));
        auto& schema = metadata->schema();
        EXPECT_EQ(new_schema.id, schema.id());
        EXPECT_EQ(new_schema.columns.size(), schema.column_size());
        EXPECT_EQ(new_schema.short_key_column_count, schema.num_short_key_columns());
        compare_column(new_schema.columns[0], schema.column(0));
        compare_column(new_schema.columns[1], schema.column(1));
    }
}

TEST_F(LakeServiceTest, test_publish_version_with_combined_log) {
    // Put empty CombinedTxnLog should return error
    {
        auto combined_log = CombinedTxnLogPB();
        ASSERT_FALSE(_tablet_mgr->put_combined_txn_log(combined_log).ok());
    }

    auto do_test = [&](int64_t txn_id, TStatusCode::type expect_code) {
        PublishVersionRequest publish_request;
        publish_request.set_base_version(1);
        publish_request.set_new_version(2);
        publish_request.add_tablet_ids(_tablet_id);
        auto info = publish_request.add_txn_infos();
        info->set_txn_id(txn_id);
        info->set_combined_txn_log(true);
        info->set_commit_time(987654321);
        info->set_txn_type(TXN_NORMAL);
        PublishVersionResponse response;
        _lake_service.publish_version(nullptr, &publish_request, &response, nullptr);
        EXPECT_EQ(expect_code, response.status().status_code());
    };

    // combined log does not exist
    { do_test(next_id(), TStatusCode::NOT_FOUND); }
    // CombinedTxnLog does not contain the target txn log
    {
        auto txn_log = generate_write_txn_log(2, 101, 4096);
        txn_log.set_tablet_id(_tablet_id + 1);
        auto combined_log = CombinedTxnLogPB();
        combined_log.add_txn_logs()->CopyFrom(txn_log);
        ASSERT_OK(_tablet_mgr->put_combined_txn_log(combined_log));

        do_test(txn_log.txn_id(), TStatusCode::INTERNAL_ERROR);
    }
    // Publish txn success
    {
        auto txn_log = std::make_shared<TxnLogPB>(generate_write_txn_log(2, 101, 4096));
        auto txn_id = txn_log->txn_id();
        auto combined_log = CombinedTxnLogPB();
        combined_log.add_txn_logs()->CopyFrom(*txn_log);

        _tablet_mgr->metacache()->cache_txn_log(
                starrocks::lake::MetacacheKey::txn_log(_tablet_mgr->txn_log_location(_tablet_id, txn_id)), txn_log);

        ASSERT_OK(_tablet_mgr->put_combined_txn_log(combined_log));

        do_test(txn_id, TStatusCode::OK);
        StorageEngine::instance()->wait_storage_cleanup_tasks();

        // CombinedTxnLogPB should still exist
        auto path = _tablet_mgr->combined_txn_log_location(_tablet_id, txn_id);
        ASSERT_OK(FileSystem::Default()->path_exists(path));

        _tablet_mgr->metacache()->erase(
                starrocks::lake::MetacacheKey::TEST_from_string(_tablet_mgr->txn_log_location(_tablet_id, txn_id)));
        // publish again without txn log cache
        do_test(txn_id, TStatusCode::OK);

        // publish again without txn log cache and combined txn log cache
        _tablet_mgr->metacache()->erase(
                starrocks::lake::MetacacheKey::TEST_from_string(_tablet_mgr->txn_log_location(_tablet_id, txn_id)));
        _tablet_mgr->metacache()->erase(starrocks::lake::MetacacheKey::TEST_from_string(
                _tablet_mgr->combined_txn_log_location(_tablet_id, txn_id)));
        do_test(txn_id, TStatusCode::OK);
    }
}

TEST_F(LakeServiceTest, test_publish_version_with_txn_info) {
    std::vector<TxnLog> logs;
    // TxnLog with 2 segments
    logs.emplace_back(generate_write_txn_log(2, 101, 4096));
    ASSERT_OK(_tablet_mgr->put_txn_log(logs.back()));

    // publish version
    {
        PublishVersionRequest request;
        request.set_base_version(1);
        request.set_new_version(2);
        request.add_tablet_ids(_tablet_id);
        auto info = request.add_txn_infos();
        info->set_txn_id(logs[0].txn_id());
        info->set_txn_type(TXN_NORMAL);
        info->set_combined_txn_log(false);
        info->set_commit_time(987654321);

        PublishVersionResponse response;
        _lake_service.publish_version(nullptr, &request, &response, nullptr);
        ASSERT_EQ(0, response.failed_tablets_size());
        EXPECT_EQ(0, response.status().status_code()) << response.status().error_msgs(0);
    }
    ASSIGN_OR_ABORT(auto tablet, _tablet_mgr->get_tablet(_tablet_id));
    {
        ASSIGN_OR_ABORT(auto metadata, tablet.get_metadata(2));
        ASSERT_EQ(2, metadata->version());
        ASSERT_EQ(_tablet_id, metadata->id());
        ASSERT_EQ(3, metadata->next_rowset_id());
        ASSERT_EQ(1, metadata->rowsets_size());
        ASSERT_EQ(1, metadata->rowsets(0).id());
        ASSERT_EQ(2, metadata->rowsets(0).segment_metas_size());
        ASSERT_TRUE(metadata->rowsets(0).overlapped());
        ASSERT_EQ(logs[0].op_write().rowset().num_rows(), metadata->rowsets(0).num_rows());
        ASSERT_EQ(logs[0].op_write().rowset().data_size(), metadata->rowsets(0).data_size());
        ASSERT_EQ(logs[0].op_write().rowset().segment_metas(0).filename(),
                  metadata->rowsets(0).segment_metas(0).filename());
        ASSERT_EQ(logs[0].op_write().rowset().segment_metas(1).filename(),
                  metadata->rowsets(0).segment_metas(1).filename());
        EXPECT_EQ(987654321, metadata->commit_time());
    }
    StorageEngine::instance()->wait_storage_cleanup_tasks();
    // TxnLog`s should have been deleted
    ASSERT_TRUE(tablet.get_txn_log(logs[0].txn_id()).status().is_not_found());
}

TEST_F(LakeServiceTest, test_abort_with_combined_txn_log) {
    auto txn_id = next_id();
    auto combined_log = std::make_shared<CombinedTxnLogPB>();
    for (int i = 0; i < 3; i++) {
        TxnLog log;
        log.set_tablet_id(_tablet_id);
        log.set_txn_id(txn_id);
        log.set_partition_id(_partition_id);
        log.mutable_op_write()->mutable_rowset()->add_segment_metas()->set_filename(generate_segment_file(txn_id));
        log.mutable_op_write()->mutable_rowset()->set_data_size(4096);
        log.mutable_op_write()->mutable_rowset()->set_num_rows(101);
        log.mutable_op_write()->mutable_rowset()->set_overlapped(true);
        combined_log->add_txn_logs()->CopyFrom(log);
    }
    _tablet_mgr->put_combined_txn_log(*combined_log);

    AbortTxnRequest request;
    request.add_tablet_ids(_tablet_id);
    request.set_skip_cleanup(false);
    auto info = request.add_txn_infos();
    info->set_txn_id(txn_id);
    info->set_combined_txn_log(true);
    info->set_txn_type(TXN_NORMAL);

    {
        TEST_ENABLE_ERROR_POINT("TabletManager::get_combined_txn_log", Status::IOError("injected error"));
        SyncPoint::GetInstance()->EnableProcessing();

        DeferOp defer([]() {
            TEST_DISABLE_ERROR_POINT("TabletManager::load_txn_log");
            SyncPoint::GetInstance()->DisableProcessing();
        });

        AbortTxnResponse response;
        _lake_service.abort_txn(nullptr, &request, &response, nullptr);
        StorageEngine::instance()->wait_storage_cleanup_tasks();

        for (auto&& log : combined_log->txn_logs()) {
            for (auto&& s : log.op_write().rowset().segment_metas()) {
                EXPECT_TRUE(fs::path_exist(_tablet_mgr->segment_location(_tablet_id, s.filename())));
            }
        }
        EXPECT_TRUE(fs::path_exist(_tablet_mgr->combined_txn_log_location(_tablet_id, txn_id)));
    }
    {
        AbortTxnResponse response;
        _lake_service.abort_txn(nullptr, &request, &response, nullptr);

        StorageEngine::instance()->wait_storage_cleanup_tasks();

        // TxnLog`s and segments should have been deleted
        for (auto&& log : combined_log->txn_logs()) {
            for (auto&& s : log.op_write().rowset().segment_metas()) {
                EXPECT_FALSE(fs::path_exist(_tablet_mgr->segment_location(_tablet_id, s.filename())));
            }
        }
        EXPECT_FALSE(fs::path_exist(_tablet_mgr->combined_txn_log_location(_tablet_id, txn_id)));
    }
}

TEST_F(LakeServiceTest, test_delete_data_ok) {
    // delete the data from a tablet, but the tablet is not found from TabletManager
    DeleteDataRequest request;
    request.add_tablet_ids(_tablet_id);
    request.set_txn_id(12345);
    request.mutable_delete_predicate()->set_version(1);

    DeleteDataResponse response;
    _tablet_mgr->prune_metacache();
    _lake_service.delete_data(nullptr, &request, &response, nullptr);

    EXPECT_EQ(0L, response.failed_tablets().size());
}

TEST_F(LakeServiceTest, test_aggregate_publish_version_normal) {
    brpc::Server server;
    MockLakeServiceImpl mock_service;
    int port = 0;
    init_server_with_mock(&mock_service, &server, &port);

    auto request = build_default_agg_request(port);

    TabletSchemaPB schema_pb1;
    TabletSchemaPB schema_pb2;
    TabletSchemaPB schema_pb3;
    starrocks::TabletMetadataPB metadata1;
    starrocks::TabletMetadataPB metadata2;
    build_schemas_and_metadata(&schema_pb1, &schema_pb2, &schema_pb3, &metadata1, &metadata2);

    EXPECT_CALL(mock_service, publish_version(_, _, _, _))
            .WillOnce(Invoke([&](::google::protobuf::RpcController*, const PublishVersionRequest*,
                                 PublishVersionResponse* resp, ::google::protobuf::Closure* done) {
                resp->mutable_status()->set_status_code(0);
                auto& item1 = (*resp->mutable_tablet_metas())[1];
                item1.CopyFrom(metadata1);
                auto& item2 = (*resp->mutable_tablet_metas())[2];
                item2.CopyFrom(metadata2);
                done->Run();
            }));

    PublishVersionResponse response;
    brpc::Controller cntl;
    google::protobuf::Closure* done = brpc::NewCallback([]() {});
    _lake_service.aggregate_publish_version(&cntl, &request, &response, done);

    EXPECT_EQ(response.status().status_code(), 0);
    auto res = _tablet_mgr->get_single_tablet_metadata(1, 2);
    ASSERT_TRUE(res.ok());
    ASSERT_EQ(res.value()->id(), 1);
    TabletMetadataPtr metadata3 = std::move(res).value();
    ASSERT_EQ(metadata3->schema().id(), 10);
    ASSERT_EQ(metadata3->historical_schemas_size(), 2);
    auto res2 = _tablet_mgr->get_single_tablet_metadata(2, 2);
    ASSERT_TRUE(res2.ok());
    ASSERT_EQ(res2.value()->id(), 2);

    server.Stop(0);
    server.Join();
}

TEST_F(LakeServiceTest, test_aggregate_publish_version_failed) {
    brpc::Server server;
    MockLakeServiceImpl mock_service;
    int port = 0;
    init_server_with_mock(&mock_service, &server, &port);

    auto request = build_default_agg_request(port);

    TabletSchemaPB schema_pb1;
    TabletSchemaPB schema_pb2;
    starrocks::TabletMetadataPB metadata1;
    build_schemas_and_metadata(&schema_pb1, &schema_pb2, /*schema_pb3=*/nullptr, &metadata1, /*metadata2=*/nullptr);

    EXPECT_CALL(mock_service, publish_version(_, _, _, _))
            .WillOnce(Invoke([&](::google::protobuf::RpcController*, const PublishVersionRequest*,
                                 PublishVersionResponse* resp, ::google::protobuf::Closure* done) {
                resp->mutable_status()->set_status_code(1);
                auto& item1 = (*resp->mutable_tablet_metas())[1];
                item1.CopyFrom(metadata1);
                done->Run();
            }));

    PublishVersionResponse response;
    brpc::Controller cntl;
    google::protobuf::Closure* done = brpc::NewCallback([]() {});
    _lake_service.aggregate_publish_version(&cntl, &request, &response, done);

    EXPECT_EQ(response.status().status_code(), 6);

    server.Stop(0);
    server.Join();
}

// Reproduces the shape of the incident this guard exists for: a sub-worker answers OK but its
// response is short one tablet_meta. Before the coverage check the aggregator happily truncate-wrote
// a bundle missing that tablet, FE saw OK and advanced the visible version, and the tablet's metadata
// at that version was gone for good. Now the write is refused and the publish fails, so FE retries.
TEST_F(LakeServiceTest, test_aggregate_publish_version_incomplete_tablet_metas) {
    brpc::Server server;
    MockLakeServiceImpl mock_service;
    int port = 0;
    init_server_with_mock(&mock_service, &server, &port);

    constexpr int64_t kTabletId1 = 9001;
    constexpr int64_t kTabletId2 = 9002;
    // A version no other case in this fixture writes: TearDown() keeps the test dir, so a bundle
    // left by an earlier case at the same path would mask the "nothing was written" assertion.
    constexpr int64_t kVersion = 77;

    auto request = build_default_agg_request(port);
    request.mutable_publish_reqs(0)->add_tablet_ids(kTabletId1);
    request.mutable_publish_reqs(0)->add_tablet_ids(kTabletId2);

    TabletSchemaPB schema_pb;
    schema_pb.set_id(10);
    schema_pb.set_num_short_key_columns(1);
    schema_pb.set_keys_type(DUP_KEYS);
    schema_pb.set_num_rows_per_row_block(65535);
    auto c0 = schema_pb.add_column();
    c0->set_unique_id(0);
    c0->set_name("c0");
    c0->set_type("INT");
    c0->set_is_key(true);
    c0->set_is_nullable(false);

    starrocks::TabletMetadataPB metadata1;
    metadata1.set_id(kTabletId1);
    metadata1.set_version(kVersion);
    metadata1.mutable_schema()->CopyFrom(schema_pb);

    // Only kTabletId1 comes back; kTabletId2 is silently absent while the status stays OK.
    EXPECT_CALL(mock_service, publish_version(_, _, _, _))
            .WillOnce(Invoke([&](::google::protobuf::RpcController*, const PublishVersionRequest*,
                                 PublishVersionResponse* resp, ::google::protobuf::Closure* done) {
                resp->mutable_status()->set_status_code(0);
                (*resp->mutable_tablet_metas())[kTabletId1].CopyFrom(metadata1);
                done->Run();
            }));

    PublishVersionResponse response;
    brpc::Controller cntl;
    google::protobuf::Closure* done = brpc::NewCallback([]() {});
    _lake_service.aggregate_publish_version(&cntl, &request, &response, done);

    EXPECT_NE(response.status().status_code(), 0);
    // Nothing was written, so even the tablet that did come back has no metadata at this version.
    EXPECT_FALSE(_tablet_mgr->get_single_tablet_metadata(kTabletId1, kVersion).ok());

    server.Stop(0);
    server.Join();
}

// A reshard rewrites the partition's tablet set, so "the bundle must hold exactly the requested
// tablet_ids" does not apply and the coverage check is skipped. Pinned here so the skip is not
// silently lost: a split publish whose bundle holds ids other than the requested one must still go
// through.
TEST_F(LakeServiceTest, test_aggregate_publish_version_skips_coverage_check_for_reshard) {
    brpc::Server server;
    MockLakeServiceImpl mock_service;
    int port = 0;
    init_server_with_mock(&mock_service, &server, &port);

    constexpr int64_t kOldTabletId = 9101;
    constexpr int64_t kNewTabletId1 = 9102;
    constexpr int64_t kNewTabletId2 = 9103;
    constexpr int64_t kVersion = 78;

    auto request = build_default_agg_request(port);
    auto* publish_req = request.mutable_publish_reqs(0);
    publish_req->add_tablet_ids(kOldTabletId);
    auto* splitting = publish_req->add_resharding_tablet_infos()->mutable_splitting_tablet_info();
    splitting->set_old_tablet_id(kOldTabletId);
    splitting->add_new_tablet_ids(kNewTabletId1);
    splitting->add_new_tablet_ids(kNewTabletId2);

    TabletSchemaPB schema_pb;
    schema_pb.set_id(10);
    schema_pb.set_num_short_key_columns(1);
    schema_pb.set_keys_type(DUP_KEYS);
    schema_pb.set_num_rows_per_row_block(65535);
    auto c0 = schema_pb.add_column();
    c0->set_unique_id(0);
    c0->set_name("c0");
    c0->set_type("INT");
    c0->set_is_key(true);
    c0->set_is_nullable(false);

    // Only the split-off tablets come back; the requested kOldTabletId does not. Under the coverage
    // check this would be rejected, which is exactly why reshard must be exempt.
    EXPECT_CALL(mock_service, publish_version(_, _, _, _))
            .WillOnce(Invoke([&](::google::protobuf::RpcController*, const PublishVersionRequest*,
                                 PublishVersionResponse* resp, ::google::protobuf::Closure* done) {
                resp->mutable_status()->set_status_code(0);
                for (int64_t tablet_id : {kNewTabletId1, kNewTabletId2}) {
                    auto& meta = (*resp->mutable_tablet_metas())[tablet_id];
                    meta.set_id(tablet_id);
                    meta.set_version(kVersion);
                    meta.mutable_schema()->CopyFrom(schema_pb);
                }
                done->Run();
            }));

    PublishVersionResponse response;
    brpc::Controller cntl;
    google::protobuf::Closure* done = brpc::NewCallback([]() {});
    _lake_service.aggregate_publish_version(&cntl, &request, &response, done);

    EXPECT_EQ(response.status().status_code(), 0);
    EXPECT_TRUE(_tablet_mgr->get_single_tablet_metadata(kNewTabletId1, kVersion).ok());
    EXPECT_TRUE(_tablet_mgr->get_single_tablet_metadata(kNewTabletId2, kVersion).ok());

    server.Stop(0);
    server.Join();
}

TEST_F(LakeServiceTest, test_task_cleared_in_thread_pool_queue) {
    class MockRunnable : public Runnable {
    public:
        MockRunnable() {}
        virtual ~MockRunnable() override {}
        virtual void run() override {}
        virtual void cancel() override {}
    };

    SyncPoint::GetInstance()->SetCallBack("ThreadPool::do_submit:replace_task", [](void* arg) {
        auto ptr = (*(std::shared_ptr<Runnable>*)arg);
        ptr->cancel();
        (*(std::shared_ptr<Runnable>*)arg) = std::make_shared<MockRunnable>();
    });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("ThreadPool::do_submit:replace_task");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    {
        brpc::Controller cntl;
        PublishVersionRequest request;
        PublishVersionResponse response;
        request.set_base_version(1);
        request.set_new_version(2);
        request.add_tablet_ids(_tablet_id);
        request.add_txn_ids(1000);
        _lake_service.publish_version(&cntl, &request, &response, nullptr);
        ASSERT_EQ(1, response.failed_tablets_size());
        ASSERT_EQ(_tablet_id, response.failed_tablets(0));
        ASSERT_TRUE(MatchPattern(response.status().error_msgs(0), "*has been cancelled*"));
    }

    // The resharding task's text must not name a split when it publishes a merge.
    {
        auto other_tablet_id = next_id();
        PublishVersionRequest request;
        PublishVersionResponse response;
        request.set_base_version(1);
        request.set_new_version(2);
        auto* txn_info = request.add_txn_infos();
        txn_info->set_txn_id(next_id());
        txn_info->set_txn_type(TXN_TABLET_RESHARD);
        auto* merging = request.add_resharding_tablet_infos()->mutable_merging_tablet_info();
        merging->add_old_tablet_ids(_tablet_id);
        merging->add_old_tablet_ids(other_tablet_id);
        merging->set_new_tablet_id(next_id());
        _lake_service.publish_version(nullptr, &request, &response, nullptr);
        ASSERT_EQ(2, response.failed_tablets_size());
        ASSERT_EQ(_tablet_id, response.failed_tablets(0));
        ASSERT_EQ(other_tablet_id, response.failed_tablets(1));
        ASSERT_TRUE(
                MatchPattern(response.status().error_msgs(0), "*publish resharding tablet task has been cancelled*"))
                << response.status().error_msgs(0);
    }

    {
        auto txn_id = next_id();
        PublishLogVersionRequest request;
        PublishLogVersionResponse response;
        request.add_tablet_ids(_tablet_id);
        request.set_txn_id(txn_id);
        request.set_version(10);
        brpc::Controller cntl;
        _lake_service.publish_log_version(&cntl, &request, &response, nullptr);
        ASSERT_EQ(1, response.failed_tablets_size());
        ASSERT_EQ(_tablet_id, response.failed_tablets(0));
    }

    {
        AbortTxnRequest request;
        request.add_tablet_ids(_tablet_id);
        request.set_skip_cleanup(false);
        request.add_txn_ids(next_id());
        AbortTxnResponse response;
        _lake_service.abort_txn(nullptr, &request, &response, nullptr);
    }

    {
        brpc::Controller cntl;
        DeleteTabletRequest request;
        DeleteTabletResponse response;
        request.add_tablet_ids(_tablet_id);
        _lake_service.delete_tablet(&cntl, &request, &response, nullptr);
        ASSERT_FALSE(cntl.Failed()) << cntl.ErrorText();
        ASSERT_EQ(1, response.failed_tablets_size());
        ASSERT_EQ(_tablet_id, response.failed_tablets(0));
        ASSERT_TRUE(MatchPattern(response.status().error_msgs(0), "*has been cancelled*"));
    }

    {
        std::vector<TxnLog> logs;

        // TxnLog with 2 segments
        logs.emplace_back(generate_write_txn_log(2, 101, 4096));
        ASSERT_OK(_tablet_mgr->put_txn_log(logs.back()));

        brpc::Controller cntl;
        DeleteTxnLogRequest request;
        DeleteTxnLogResponse response;
        request.add_tablet_ids(_tablet_id);
        request.add_txn_ids(logs.back().txn_id());
        _lake_service.delete_txn_log(&cntl, &request, &response, nullptr);
        ASSERT_TRUE(MatchPattern(response.status().error_msgs(0), "*has been cancelled*"));
    }

    {
        ASSERT_OK(FileSystem::Default()->path_exists(kRootLocation));
        DropTableRequest request;
        DropTableResponse response;

        brpc::Controller cntl;
        request.set_tablet_id(_tablet_id);
        _lake_service.drop_table(&cntl, &request, &response, nullptr);
        ASSERT_TRUE(response.has_status());
        ASSERT_TRUE(MatchPattern(response.status().error_msgs(0), "*has been cancelled*"));
    }

    {
        DeleteDataRequest request;
        request.add_tablet_ids(_tablet_id);
        request.set_txn_id(12345);
        request.mutable_delete_predicate()->set_version(1);

        DeleteDataResponse response;
        _lake_service.delete_data(nullptr, &request, &response, nullptr);
        ASSERT_EQ(1, response.failed_tablets_size());
        ASSERT_EQ(_tablet_id, response.failed_tablets(0));
    }

    {
        TabletStatRequest request;
        TabletStatResponse response;
        auto* info = request.add_tablet_infos();
        info->set_tablet_id(_tablet_id);
        info->set_version(1);

        // Prune metadata cache before getting tablet stats
        _tablet_mgr->metacache()->prune();

        _lake_service.get_tablet_stats(nullptr, &request, &response, nullptr);
        ASSERT_EQ(0, response.tablet_stats_size());
    }

    {
        brpc::Controller cntl;
        VacuumRequest request;
        VacuumResponse response;
        request.add_tablet_ids(_tablet_id);
        request.set_partition_id(next_id());
        _lake_service.vacuum(&cntl, &request, &response, nullptr);
    }
}

TEST_F(LakeServiceTest, test_get_tablet_metadatas) {
    // Helper to check if a specific version exists in metadata_entries
    auto has_version = [](const ::starrocks::TabletResult& tablet_result, int64_t version_to_find) {
        for (const auto& entry : tablet_result.metadata_entries()) {
            if (entry.metadata().version() == version_to_find) {
                return true;
            }
        }
        return false;
    };

    // Helper to get metadata entry for a specific version
    auto get_metadata_entry = [](const ::starrocks::TabletResult& tablet_result,
                                 int64_t version_to_find) -> const TabletMetadataEntry* {
        for (const auto& entry : tablet_result.metadata_entries()) {
            if (entry.metadata().version() == version_to_find) {
                return &entry;
            }
        }
        return nullptr;
    };

    // 0. setup: create tablet with version 1, 2, 3, 4
    auto publish_version = [&](int64_t base_version, int64_t new_version) {
        auto txn_log = generate_write_txn_log(1, 10 * new_version, 100 * new_version);
        CHECK_OK(_tablet_mgr->put_txn_log(txn_log));

        PublishVersionRequest request;
        PublishVersionResponse response;
        request.set_base_version(base_version);
        request.set_new_version(new_version);
        request.add_tablet_ids(_tablet_id);
        request.add_txn_ids(txn_log.txn_id());
        _lake_service.publish_version(nullptr, &request, &response, nullptr);
        CHECK_EQ(0, response.failed_tablets_size());
        CHECK_EQ(0, response.status().status_code());
    };

    publish_version(1, 2);
    publish_version(2, 3);
    publish_version(3, 4);

    // 1. check request
    // 1.1 missing request fields
    {
        brpc::Controller cntl;
        GetTabletMetadatasRequest request;
        GetTabletMetadatasResponse response;
        _lake_service.get_tablet_metadatas(&cntl, &request, &response, nullptr);
        ASSERT_FALSE(cntl.Failed());
        ASSERT_EQ(TStatusCode::INVALID_ARGUMENT, response.status().status_code());
        ASSERT_TRUE(MatchPattern(response.status().error_msgs(0), "missing tablet_ids"));
    }

    {
        brpc::Controller cntl;
        GetTabletMetadatasRequest request;
        GetTabletMetadatasResponse response;
        request.add_tablet_ids(_tablet_id);
        _lake_service.get_tablet_metadatas(&cntl, &request, &response, nullptr);
        ASSERT_FALSE(cntl.Failed());
        ASSERT_EQ(TStatusCode::INVALID_ARGUMENT, response.status().status_code());
        ASSERT_TRUE(MatchPattern(response.status().error_msgs(0), "missing max_version"));
    }

    {
        brpc::Controller cntl;
        GetTabletMetadatasRequest request;
        GetTabletMetadatasResponse response;
        request.add_tablet_ids(_tablet_id);
        request.set_max_version(3);
        _lake_service.get_tablet_metadatas(&cntl, &request, &response, nullptr);
        ASSERT_FALSE(cntl.Failed());
        ASSERT_EQ(TStatusCode::INVALID_ARGUMENT, response.status().status_code());
        ASSERT_TRUE(MatchPattern(response.status().error_msgs(0), "missing min_version"));
    }

    // 1.2 max_version < min_version
    {
        brpc::Controller cntl;
        GetTabletMetadatasRequest request;
        GetTabletMetadatasResponse response;
        request.add_tablet_ids(_tablet_id);
        request.set_max_version(3);
        request.set_min_version(4);
        _lake_service.get_tablet_metadatas(&cntl, &request, &response, nullptr);
        ASSERT_FALSE(cntl.Failed());
        ASSERT_EQ(TStatusCode::INVALID_ARGUMENT, response.status().status_code());
        ASSERT_TRUE(MatchPattern(response.status().error_msgs(0), "max_version should be >= min_version"));
    }

    // 2. thread pool is null
    {
        SyncPoint::GetInstance()->SetCallBack("LakeServiceImpl::get_tablet_metadatas:thread_pool",
                                              [](void* arg) { *static_cast<ThreadPool**>(arg) = nullptr; });
        SyncPoint::GetInstance()->EnableProcessing();
        DeferOp defer([]() {
            SyncPoint::GetInstance()->ClearCallBack("LakeServiceImpl::get_tablet_metadatas:thread_pool");
            SyncPoint::GetInstance()->DisableProcessing();
        });

        brpc::Controller cntl;
        GetTabletMetadatasRequest request;
        GetTabletMetadatasResponse response;
        request.add_tablet_ids(_tablet_id);
        request.set_max_version(10);
        request.set_min_version(1);
        _lake_service.get_tablet_metadatas(&cntl, &request, &response, nullptr);
        ASSERT_FALSE(cntl.Failed());
        ASSERT_EQ(TStatusCode::SERVICE_UNAVAILABLE, response.status().status_code());
        ASSERT_TRUE(MatchPattern(response.status().error_msgs(0), "lake metadata fetch thread pool is null"));
    }

    // 3. success case
    // 3.1 normal case
    {
        GetTabletMetadatasRequest request;
        GetTabletMetadatasResponse response;
        brpc::Controller cntl;

        request.add_tablet_ids(_tablet_id);
        request.set_max_version(3);
        request.set_min_version(2);

        _lake_service.get_tablet_metadatas(&cntl, &request, &response, nullptr);

        ASSERT_FALSE(cntl.Failed()) << cntl.ErrorText();
        ASSERT_EQ(0, response.status().status_code());
        ASSERT_EQ(response.tablet_results_size(), 1);
        const auto& tablet_result = response.tablet_results(0);
        ASSERT_EQ(tablet_result.tablet_id(), _tablet_id);
        ASSERT_EQ(tablet_result.metadata_entries_size(), 2);
        ASSERT_TRUE(has_version(tablet_result, 2));
        ASSERT_TRUE(has_version(tablet_result, 3));
        auto* entry2 = get_metadata_entry(tablet_result, 2);
        ASSERT_TRUE(entry2 != nullptr);
        ASSERT_EQ(entry2->metadata().version(), 2);
        auto* entry3 = get_metadata_entry(tablet_result, 3);
        ASSERT_TRUE(entry3 != nullptr);
        ASSERT_EQ(entry3->metadata().version(), 3);
    }

    // 3.2 tablet not found
    {
        GetTabletMetadatasRequest request;
        GetTabletMetadatasResponse response;
        brpc::Controller cntl;

        int64_t non_existent_tablet_id = -1;
        request.add_tablet_ids(non_existent_tablet_id);
        request.set_max_version(2);
        request.set_min_version(1);

        _lake_service.get_tablet_metadatas(&cntl, &request, &response, nullptr);

        ASSERT_FALSE(cntl.Failed());
        // rpc-level status should be OK
        ASSERT_EQ(0, response.status().status_code());
        ASSERT_EQ(response.tablet_results_size(), 1);
        const auto& tablet_result = response.tablet_results(0);
        ASSERT_EQ(tablet_result.tablet_id(), non_existent_tablet_id);
        ASSERT_EQ(TStatusCode::NOT_FOUND, tablet_result.status().status_code());
        ASSERT_TRUE(MatchPattern(tablet_result.status().error_msgs(0),
                                 "tablet -1 metadata not found in version range [1, 2]"));
    }

    // 3.3 some versions not found
    {
        GetTabletMetadatasRequest request;
        GetTabletMetadatasResponse response;
        brpc::Controller cntl;

        request.add_tablet_ids(_tablet_id);
        // version 5 does not exist
        request.set_max_version(5);
        request.set_min_version(3);

        _lake_service.get_tablet_metadatas(&cntl, &request, &response, nullptr);

        ASSERT_FALSE(cntl.Failed());
        // rpc-level status should be OK
        ASSERT_EQ(0, response.status().status_code());
        ASSERT_EQ(response.tablet_results_size(), 1);
        const auto& tablet_result = response.tablet_results(0);
        ASSERT_EQ(tablet_result.tablet_id(), _tablet_id);
        ASSERT_EQ(TStatusCode::OK, tablet_result.status().status_code());

        // should find version 3 and 4
        ASSERT_EQ(tablet_result.metadata_entries_size(), 2);
        ASSERT_TRUE(has_version(tablet_result, 3));
        ASSERT_TRUE(has_version(tablet_result, 4));
    }

    // 4. failed case
    // 4.1 get tablet metadata failed
    {
        TEST_ENABLE_ERROR_POINT("TabletManager::get_tablet_metadata",
                                Status::IOError("injected get tablet metadata error"));
        SyncPoint::GetInstance()->EnableProcessing();
        DeferOp defer([]() {
            TEST_DISABLE_ERROR_POINT("TabletManager::get_tablet_metadata");
            SyncPoint::GetInstance()->DisableProcessing();
        });

        GetTabletMetadatasRequest request;
        GetTabletMetadatasResponse response;
        brpc::Controller cntl;

        request.add_tablet_ids(_tablet_id);
        request.set_max_version(3);
        request.set_min_version(2);

        _lake_service.get_tablet_metadatas(&cntl, &request, &response, nullptr);
        ASSERT_FALSE(cntl.Failed());
        // rpc-level status should be OK even if one tablet fails
        ASSERT_EQ(0, response.status().status_code());
        ASSERT_EQ(response.tablet_results_size(), 1);
        const auto& tablet_result = response.tablet_results(0);
        ASSERT_EQ(tablet_result.tablet_id(), _tablet_id);
        ASSERT_EQ(TStatusCode::IO_ERROR, tablet_result.status().status_code());
        ASSERT_TRUE(MatchPattern(tablet_result.status().error_msgs(0), "injected get tablet metadata error"));
    }

    // 4.2 thread pool is full
    {
        SyncPoint::GetInstance()->SetCallBack("ThreadPool::do_submit:1", [](void* arg) { *(int64_t*)arg = 0; });
        SyncPoint::GetInstance()->EnableProcessing();
        DeferOp defer([]() {
            SyncPoint::GetInstance()->ClearCallBack("ThreadPool::do_submit:1");
            SyncPoint::GetInstance()->DisableProcessing();
        });

        brpc::Controller cntl;
        GetTabletMetadatasRequest request;
        GetTabletMetadatasResponse response;
        request.add_tablet_ids(_tablet_id);
        request.set_max_version(10);
        request.set_min_version(1);
        _lake_service.get_tablet_metadatas(&cntl, &request, &response, nullptr);
        ASSERT_FALSE(cntl.Failed());
        // rpc-level status should be OK even if one tablet fails
        ASSERT_EQ(0, response.status().status_code());
        ASSERT_EQ(response.tablet_results_size(), 1);
        const auto& tablet_result = response.tablet_results(0);
        ASSERT_EQ(tablet_result.tablet_id(), _tablet_id);
        ASSERT_EQ(TStatusCode::SERVICE_UNAVAILABLE, tablet_result.status().status_code());
    }

    // 4.3 task cancelled
    {
        class MockRunnable : public Runnable {
        public:
            MockRunnable() {}
            virtual ~MockRunnable() override {}
            virtual void run() override {}
            virtual void cancel() override {}
        };

        SyncPoint::GetInstance()->SetCallBack("ThreadPool::do_submit:replace_task", [](void* arg) {
            auto ptr = (*(std::shared_ptr<Runnable>*)arg);
            ptr->cancel();
            (*(std::shared_ptr<Runnable>*)arg) = std::make_shared<MockRunnable>();
        });
        SyncPoint::GetInstance()->EnableProcessing();
        DeferOp defer([]() {
            SyncPoint::GetInstance()->ClearCallBack("ThreadPool::do_submit:replace_task");
            SyncPoint::GetInstance()->DisableProcessing();
        });

        brpc::Controller cntl;
        GetTabletMetadatasRequest request;
        GetTabletMetadatasResponse response;
        request.add_tablet_ids(_tablet_id);
        request.set_max_version(10);
        request.set_min_version(1);
        _lake_service.get_tablet_metadatas(&cntl, &request, &response, nullptr);
        ASSERT_FALSE(cntl.Failed());
        // rpc-level status should be OK even if one tablet fails
        ASSERT_EQ(0, response.status().status_code());
        ASSERT_EQ(response.tablet_results_size(), 1);
        const auto& tablet_result = response.tablet_results(0);
        ASSERT_EQ(tablet_result.tablet_id(), _tablet_id);
        ASSERT_EQ(TStatusCode::CANCELLED, tablet_result.status().status_code());
        ASSERT_TRUE(
                MatchPattern(tablet_result.status().error_msgs(0), "*get tablet metadatas task has been cancelled*"));
    }

    // 5. check missing files
    {
        // 5.1 no missing files for version 4
        brpc::Controller cntl;
        GetTabletMetadatasRequest request;
        GetTabletMetadatasResponse response;

        request.add_tablet_ids(_tablet_id);
        request.set_min_version(4);
        request.set_max_version(4);
        request.set_check_missing_files(true);
        _lake_service.get_tablet_metadatas(&cntl, &request, &response, nullptr);
        ASSERT_FALSE(cntl.Failed()) << cntl.ErrorText();
        ASSERT_EQ(TStatusCode::OK, response.status().status_code());
        ASSERT_EQ(1, response.tablet_results_size());
        ASSERT_EQ(_tablet_id, response.tablet_results(0).tablet_id());
        ASSERT_EQ(1, response.tablet_results(0).metadata_entries_size());
        const auto& entry = response.tablet_results(0).metadata_entries(0);
        ASSERT_EQ(0, entry.missing_files_size());
        const auto& metadata = entry.metadata();
        ASSERT_EQ(3, metadata.rowsets_size());
        ASSERT_EQ(1, metadata.rowsets(0).segment_metas_size());
        std::string seg_name = metadata.rowsets(0).segment_metas(0).filename();

        response.Clear();
        request.Clear();

        // 5.2 missing segment files for version 4
        // delete one segment file from version 4
        ASSERT_OK(fs::remove(_tablet_mgr->segment_location(_tablet_id, seg_name)));
        request.add_tablet_ids(_tablet_id);
        request.set_min_version(4);
        request.set_max_version(4);
        request.set_check_missing_files(true);
        _lake_service.get_tablet_metadatas(&cntl, &request, &response, nullptr);
        ASSERT_FALSE(cntl.Failed()) << cntl.ErrorText();
        ASSERT_EQ(TStatusCode::OK, response.status().status_code());
        ASSERT_EQ(1, response.tablet_results_size());
        ASSERT_EQ(_tablet_id, response.tablet_results(0).tablet_id());
        ASSERT_EQ(1, response.tablet_results(0).metadata_entries_size());
        ASSERT_EQ(1, response.tablet_results(0).metadata_entries(0).missing_files_size());
        ASSERT_EQ(seg_name, response.tablet_results(0).metadata_entries(0).missing_files(0));
    }
}

TEST_F(LakeServiceTest, test_check_missing_files_across_versions) {
    // Validates that missing files are correctly reported across multiple versions
    // when check_missing_files is enabled, including files shared between versions
    // and files unique to a single version.

    auto publish_version = [&](int64_t base_version, int64_t new_version) {
        auto txn_log = generate_write_txn_log(1, 10 * new_version, 100 * new_version);
        CHECK_OK(_tablet_mgr->put_txn_log(txn_log));

        PublishVersionRequest request;
        PublishVersionResponse response;
        request.set_base_version(base_version);
        request.set_new_version(new_version);
        request.add_tablet_ids(_tablet_id);
        request.add_txn_ids(txn_log.txn_id());
        _lake_service.publish_version(nullptr, &request, &response, nullptr);
        CHECK_EQ(0, response.failed_tablets_size());
        CHECK_EQ(0, response.status().status_code());
    };

    publish_version(1, 2);
    publish_version(2, 3);
    publish_version(3, 4);

    // 1. All files exist: check across versions 2-4, no missing files expected
    {
        brpc::Controller cntl;
        GetTabletMetadatasRequest request;
        GetTabletMetadatasResponse response;

        request.add_tablet_ids(_tablet_id);
        request.set_min_version(2);
        request.set_max_version(4);
        request.set_check_missing_files(true);
        _lake_service.get_tablet_metadatas(&cntl, &request, &response, nullptr);

        ASSERT_FALSE(cntl.Failed()) << cntl.ErrorText();
        ASSERT_EQ(TStatusCode::OK, response.status().status_code());
        ASSERT_EQ(1, response.tablet_results_size());
        const auto& tablet_result = response.tablet_results(0);
        ASSERT_EQ(TStatusCode::OK, tablet_result.status().status_code());
        ASSERT_EQ(3, tablet_result.metadata_entries_size());

        for (const auto& entry : tablet_result.metadata_entries()) {
            ASSERT_EQ(0, entry.missing_files_size())
                    << "version " << entry.metadata().version() << " should have no missing files";
        }
    }

    // 2. Delete a segment that is shared across versions 2, 3, 4
    //    (the segment added in version 2 appears in all subsequent versions)
    {
        // First, get version 4 metadata to find the segment from version 2
        brpc::Controller cntl;
        GetTabletMetadatasRequest request;
        GetTabletMetadatasResponse response;

        request.add_tablet_ids(_tablet_id);
        request.set_min_version(4);
        request.set_max_version(4);
        _lake_service.get_tablet_metadatas(&cntl, &request, &response, nullptr);
        ASSERT_FALSE(cntl.Failed());
        ASSERT_EQ(1, response.tablet_results_size());
        ASSERT_EQ(1, response.tablet_results(0).metadata_entries_size());
        const auto& metadata = response.tablet_results(0).metadata_entries(0).metadata();
        // Version 4 should have 3 rowsets (from version 2, 3, 4)
        ASSERT_EQ(3, metadata.rowsets_size());

        // Delete the segment from the first rowset (added in version 2)
        std::string shared_seg = metadata.rowsets(0).segment_metas(0).filename();
        ASSERT_OK(fs::remove(_tablet_mgr->segment_location(_tablet_id, shared_seg)));

        // Now check missing files across versions 2-4
        response.Clear();
        request.Clear();
        cntl.Reset();

        request.add_tablet_ids(_tablet_id);
        request.set_min_version(2);
        request.set_max_version(4);
        request.set_check_missing_files(true);
        _lake_service.get_tablet_metadatas(&cntl, &request, &response, nullptr);

        ASSERT_FALSE(cntl.Failed()) << cntl.ErrorText();
        ASSERT_EQ(TStatusCode::OK, response.status().status_code());
        ASSERT_EQ(1, response.tablet_results_size());
        const auto& tablet_result = response.tablet_results(0);
        ASSERT_EQ(TStatusCode::OK, tablet_result.status().status_code());
        ASSERT_EQ(3, tablet_result.metadata_entries_size());

        // The deleted segment is shared across versions 2, 3, 4.
        // Version 4 is checked first (max_version), should detect the missing file via fs check.
        // Versions 3 and 2 should detect the same missing file via the cache (no extra fs check).
        for (const auto& entry : tablet_result.metadata_entries()) {
            bool found_missing = false;
            for (int j = 0; j < entry.missing_files_size(); j++) {
                if (entry.missing_files(j) == shared_seg) {
                    found_missing = true;
                    break;
                }
            }
            ASSERT_TRUE(found_missing) << "version " << entry.metadata().version() << " should report " << shared_seg
                                       << " as missing";
        }
    }

    // 3. Delete a segment only present in version 4 (not shared with lower versions)
    {
        // Get version 4 metadata to find the segment unique to version 4
        brpc::Controller cntl;
        GetTabletMetadatasRequest request;
        GetTabletMetadatasResponse response;

        request.add_tablet_ids(_tablet_id);
        request.set_min_version(4);
        request.set_max_version(4);
        _lake_service.get_tablet_metadatas(&cntl, &request, &response, nullptr);
        ASSERT_FALSE(cntl.Failed());
        const auto& metadata = response.tablet_results(0).metadata_entries(0).metadata();
        ASSERT_EQ(3, metadata.rowsets_size());

        // The last rowset's segment is unique to version 4
        std::string unique_seg = metadata.rowsets(2).segment_metas(0).filename();
        ASSERT_OK(fs::remove(_tablet_mgr->segment_location(_tablet_id, unique_seg)));

        // Check missing files across versions 2-4
        response.Clear();
        request.Clear();
        cntl.Reset();

        request.add_tablet_ids(_tablet_id);
        request.set_min_version(2);
        request.set_max_version(4);
        request.set_check_missing_files(true);
        _lake_service.get_tablet_metadatas(&cntl, &request, &response, nullptr);

        ASSERT_FALSE(cntl.Failed()) << cntl.ErrorText();
        ASSERT_EQ(1, response.tablet_results_size());
        const auto& tablet_result = response.tablet_results(0);
        ASSERT_EQ(3, tablet_result.metadata_entries_size());

        // Only version 4 should report unique_seg as missing
        for (const auto& entry : tablet_result.metadata_entries()) {
            bool has_unique_seg_missing = false;
            for (int j = 0; j < entry.missing_files_size(); j++) {
                if (entry.missing_files(j) == unique_seg) {
                    has_unique_seg_missing = true;
                    break;
                }
            }
            if (entry.metadata().version() == 4) {
                ASSERT_TRUE(has_unique_seg_missing) << "version 4 should report " << unique_seg << " as missing";
            } else {
                ASSERT_FALSE(has_unique_seg_missing) << "version " << entry.metadata().version()
                                                     << " should NOT report " << unique_seg << " as missing";
            }
        }
    }
}

// The non-bundling repair path receives tablet metadata over RPC and persists it via put_tablet_metadata.
// An old BE's metadata can be legacy-shaped (sparse segment_metas without filename; real names only in
// deprecated_segments). repair must after-load it on entry, or the no-extend before-save would refuse it
// (fail-closed) / drop the tail segment name. Verify all segment names survive a non-bundling repair.
TEST_F(LakeServiceTest, test_repair_non_bundling_preserves_legacy_segment_filenames) {
    brpc::Controller cntl;
    RepairTabletMetadataRequest request;
    RepairTabletMetadataResponse response;

    TabletMetadataPB metadata_to_repair;
    auto tablet_id = next_id();
    metadata_to_repair.set_id(tablet_id);
    metadata_to_repair.set_version(100);
    metadata_to_repair.mutable_schema()->set_id(next_id());
    metadata_to_repair.mutable_schema()->set_keys_type(DUP_KEYS);
    metadata_to_repair.mutable_schema()->set_num_short_key_columns(1);
    metadata_to_repair.mutable_schema()->set_num_rows_per_row_block(65535);
    // Legacy-shaped rowset: only 1 segment_metas (no filename), 2 real names in deprecated_segments.
    auto* rs = metadata_to_repair.add_rowsets();
    rs->set_id(1);
    rs->add_segment_metas()->set_num_rows(10);
    rs->add_deprecated_segments("s0.dat");
    rs->add_deprecated_segments("s1.dat");

    request.add_tablet_metadatas()->CopyFrom(metadata_to_repair);
    request.set_enable_file_bundling(false);

    _lake_service.repair_tablet_metadata(&cntl, &request, &response, nullptr);
    ASSERT_FALSE(cntl.Failed()) << cntl.ErrorText();
    ASSERT_EQ(TStatusCode::OK, response.status().status_code()) << response.status().error_msgs(0);
    ASSERT_EQ(1, response.tablet_repair_statuses_size());
    ASSERT_EQ(TStatusCode::OK, response.tablet_repair_statuses(0).status().status_code());

    ASSIGN_OR_ABORT(auto tablet_read, _tablet_mgr->get_tablet(tablet_id));
    ASSIGN_OR_ABORT(auto got, tablet_read.get_metadata(100));
    ASSERT_EQ(1, got->rowsets_size());
    ASSERT_EQ(2, got->rowsets(0).segment_metas_size());
    EXPECT_EQ("s0.dat", got->rowsets(0).segment_metas(0).filename());
    EXPECT_EQ("s1.dat", got->rowsets(0).segment_metas(1).filename());
}

TEST_F(LakeServiceTest, test_repair_tablet_metadata) {
    // 1. check request
    // 1.1 missing tablet_metadatas
    {
        brpc::Controller cntl;
        RepairTabletMetadataRequest request;
        RepairTabletMetadataResponse response;
        _lake_service.repair_tablet_metadata(&cntl, &request, &response, nullptr);
        ASSERT_FALSE(cntl.Failed());
        ASSERT_EQ(TStatusCode::INVALID_ARGUMENT, response.status().status_code());
        ASSERT_TRUE(MatchPattern(response.status().error_msgs(0), "missing tablet_metadatas"));
    }

    // 1.2 tablet metadatas with different versions
    {
        brpc::Controller cntl;
        RepairTabletMetadataRequest request;
        RepairTabletMetadataResponse response;

        TabletMetadataPB metadata1;
        metadata1.set_id(next_id());
        metadata1.set_version(1);
        request.add_tablet_metadatas()->CopyFrom(metadata1);

        TabletMetadataPB metadata2;
        metadata2.set_id(next_id());
        metadata2.set_version(2);
        request.add_tablet_metadatas()->CopyFrom(metadata2);

        _lake_service.repair_tablet_metadata(&cntl, &request, &response, nullptr);
        ASSERT_FALSE(cntl.Failed());
        ASSERT_EQ(TStatusCode::INVALID_ARGUMENT, response.status().status_code());
        ASSERT_TRUE(MatchPattern(response.status().error_msgs(0), "tablet metadatas should have the same version"));
    }

    // 1.3 invalid version (version <= 0)
    {
        brpc::Controller cntl;
        RepairTabletMetadataRequest request;
        RepairTabletMetadataResponse response;

        TabletMetadataPB metadata;
        metadata.set_id(next_id());
        metadata.set_version(0);
        request.add_tablet_metadatas()->CopyFrom(metadata);

        _lake_service.repair_tablet_metadata(&cntl, &request, &response, nullptr);
        ASSERT_FALSE(cntl.Failed());
        ASSERT_EQ(TStatusCode::INVALID_ARGUMENT, response.status().status_code());
        ASSERT_TRUE(MatchPattern(response.status().error_msgs(0), "invalid version: 0"));
    }

    // 1.4 duplicated tablet id
    {
        brpc::Controller cntl;
        RepairTabletMetadataRequest request;
        RepairTabletMetadataResponse response;

        int64_t duplicated_tablet_id = next_id();
        TabletMetadataPB metadata1;
        metadata1.set_id(duplicated_tablet_id);
        metadata1.set_version(100);
        request.add_tablet_metadatas()->CopyFrom(metadata1);

        TabletMetadataPB metadata2;
        metadata2.set_id(duplicated_tablet_id);
        metadata2.set_version(100);
        request.add_tablet_metadatas()->CopyFrom(metadata2);

        _lake_service.repair_tablet_metadata(&cntl, &request, &response, nullptr);
        ASSERT_FALSE(cntl.Failed());
        ASSERT_EQ(TStatusCode::INVALID_ARGUMENT, response.status().status_code());
        ASSERT_TRUE(MatchPattern(response.status().error_msgs(0),
                                 fmt::format("duplicated tablet id: {}", duplicated_tablet_id)));
    }

    // 2. thread pool is null
    {
        SyncPoint::GetInstance()->SetCallBack("AgentServer::Impl::get_thread_pool:1",
                                              [](void* arg) { *(ThreadPool**)arg = nullptr; });
        SyncPoint::GetInstance()->EnableProcessing();
        DeferOp defer([]() {
            SyncPoint::GetInstance()->ClearCallBack("AgentServer::Impl::get_thread_pool:1");
            SyncPoint::GetInstance()->DisableProcessing();
        });

        brpc::Controller cntl;
        RepairTabletMetadataRequest request;
        RepairTabletMetadataResponse response;

        TabletMetadataPB metadata_to_repair;
        metadata_to_repair.set_id(next_id());
        metadata_to_repair.set_version(100);
        request.add_tablet_metadatas()->CopyFrom(metadata_to_repair);

        _lake_service.repair_tablet_metadata(&cntl, &request, &response, nullptr);
        ASSERT_FALSE(cntl.Failed());
        ASSERT_EQ(TStatusCode::SERVICE_UNAVAILABLE, response.status().status_code());
        ASSERT_TRUE(MatchPattern(response.status().error_msgs(0), "publish version thread pool is null"));
    }

    // 3. successful repair of non-bundling tablet metadata
    {
        brpc::Controller cntl;
        RepairTabletMetadataRequest request;
        RepairTabletMetadataResponse response;

        TabletMetadataPB metadata_to_repair;
        metadata_to_repair.set_id(next_id());
        metadata_to_repair.set_version(100);
        metadata_to_repair.mutable_schema()->set_id(200);
        metadata_to_repair.mutable_schema()->set_keys_type(DUP_KEYS);
        metadata_to_repair.mutable_schema()->set_num_short_key_columns(1);
        metadata_to_repair.mutable_schema()->set_num_rows_per_row_block(65535);
        metadata_to_repair.add_rowsets()->set_id(1);

        request.add_tablet_metadatas()->CopyFrom(metadata_to_repair);
        request.set_enable_file_bundling(false);

        _lake_service.repair_tablet_metadata(&cntl, &request, &response, nullptr);
        ASSERT_FALSE(cntl.Failed()) << cntl.ErrorText();
        ASSERT_EQ(TStatusCode::OK, response.status().status_code()) << response.status().error_msgs(0);
        ASSERT_EQ(1, response.tablet_repair_statuses_size());
        ASSERT_EQ(metadata_to_repair.id(), response.tablet_repair_statuses(0).tablet_id());
        ASSERT_EQ(TStatusCode::OK, response.tablet_repair_statuses(0).status().status_code());

        // verify the metadata was put
        ASSIGN_OR_ABORT(auto tablet_read, _tablet_mgr->get_tablet(metadata_to_repair.id()));
        ASSIGN_OR_ABORT(auto retrieved_metadata, tablet_read.get_metadata(metadata_to_repair.version()));
        ASSERT_EQ(metadata_to_repair.id(), retrieved_metadata->id());
        ASSERT_EQ(metadata_to_repair.version(), retrieved_metadata->version());
        ASSERT_EQ(metadata_to_repair.schema().id(), retrieved_metadata->schema().id());
        ASSERT_EQ(1, retrieved_metadata->rowsets_size());
        ASSERT_EQ(1, retrieved_metadata->rowsets(0).id());
    }

    // 4. successful repair of bundling tablet metadata
    {
        brpc::Controller cntl;
        RepairTabletMetadataRequest request;
        RepairTabletMetadataResponse response;

        TabletMetadataPB metadata_to_repair_1;
        int64_t tablet_id_1 = next_id();
        int64_t version_1 = 200;
        metadata_to_repair_1.set_id(tablet_id_1);
        metadata_to_repair_1.set_version(version_1);
        metadata_to_repair_1.mutable_schema()->set_id(300);
        metadata_to_repair_1.mutable_schema()->set_keys_type(DUP_KEYS);
        metadata_to_repair_1.mutable_schema()->set_num_short_key_columns(1);
        metadata_to_repair_1.mutable_schema()->set_num_rows_per_row_block(65535);
        metadata_to_repair_1.add_rowsets()->set_id(1);

        TabletMetadataPB metadata_to_repair_2;
        int64_t tablet_id_2 = next_id();
        // same version for bundling
        int64_t version_2 = 200;
        metadata_to_repair_2.set_id(tablet_id_2);
        metadata_to_repair_2.set_version(version_2);
        metadata_to_repair_2.mutable_schema()->set_id(301);
        metadata_to_repair_2.mutable_schema()->set_keys_type(DUP_KEYS);
        metadata_to_repair_2.mutable_schema()->set_num_short_key_columns(1);
        metadata_to_repair_2.mutable_schema()->set_num_rows_per_row_block(65535);
        metadata_to_repair_2.add_rowsets()->set_id(2);

        request.add_tablet_metadatas()->CopyFrom(metadata_to_repair_1);
        request.add_tablet_metadatas()->CopyFrom(metadata_to_repair_2);
        request.set_enable_file_bundling(true);
        request.set_write_bundling_file(true);

        _lake_service.repair_tablet_metadata(&cntl, &request, &response, nullptr);
        ASSERT_FALSE(cntl.Failed()) << cntl.ErrorText();
        ASSERT_EQ(TStatusCode::OK, response.status().status_code()) << response.status().error_msgs(0);
        ASSERT_EQ(1, response.tablet_repair_statuses_size());
        ASSERT_EQ(0, response.tablet_repair_statuses(0).tablet_id());
        ASSERT_EQ(TStatusCode::OK, response.tablet_repair_statuses(0).status().status_code());

        // verify metadata 1 was put
        ASSIGN_OR_ABORT(auto tablet_read_1, _tablet_mgr->get_tablet(tablet_id_1));
        ASSIGN_OR_ABORT(auto retrieved_metadata_1, tablet_read_1.get_metadata(version_1));
        ASSERT_EQ(metadata_to_repair_1.id(), retrieved_metadata_1->id());
        ASSERT_EQ(metadata_to_repair_1.version(), retrieved_metadata_1->version());
        ASSERT_EQ(metadata_to_repair_1.schema().id(), retrieved_metadata_1->schema().id());
        ASSERT_EQ(1, retrieved_metadata_1->rowsets_size());
        ASSERT_EQ(1, retrieved_metadata_1->rowsets(0).id());

        // verify metadata 2 was put
        ASSIGN_OR_ABORT(auto tablet_read_2, _tablet_mgr->get_tablet(tablet_id_2));
        ASSIGN_OR_ABORT(auto retrieved_metadata_2, tablet_read_2.get_metadata(version_2));
        ASSERT_EQ(metadata_to_repair_2.id(), retrieved_metadata_2->id());
        ASSERT_EQ(metadata_to_repair_2.version(), retrieved_metadata_2->version());
        ASSERT_EQ(metadata_to_repair_2.schema().id(), retrieved_metadata_2->schema().id());
        ASSERT_EQ(1, retrieved_metadata_2->rowsets_size());
        ASSERT_EQ(2, retrieved_metadata_2->rowsets(0).id());
    }

    // 7. failed case
    // 7.1 put_tablet_metadata fail (non-bundling)
    {
        TEST_ENABLE_ERROR_POINT("TabletManager::put_tablet_metadata",
                                Status::IOError("injected put tablet metadata error"));
        SyncPoint::GetInstance()->EnableProcessing();
        DeferOp defer([]() {
            TEST_DISABLE_ERROR_POINT("TabletManager::put_tablet_metadata");
            SyncPoint::GetInstance()->DisableProcessing();
        });

        brpc::Controller cntl;
        RepairTabletMetadataRequest request;
        RepairTabletMetadataResponse response;

        TabletMetadataPB metadata_to_repair;
        metadata_to_repair.set_id(next_id());
        metadata_to_repair.set_version(101);
        request.add_tablet_metadatas()->CopyFrom(metadata_to_repair);
        request.set_enable_file_bundling(false);

        _lake_service.repair_tablet_metadata(&cntl, &request, &response, nullptr);
        ASSERT_FALSE(cntl.Failed());
        ASSERT_EQ(TStatusCode::OK, response.status().status_code());
        ASSERT_EQ(1, response.tablet_repair_statuses_size());
        ASSERT_EQ(metadata_to_repair.id(), response.tablet_repair_statuses(0).tablet_id());
        ASSERT_EQ(TStatusCode::IO_ERROR, response.tablet_repair_statuses(0).status().status_code());
        ASSERT_TRUE(MatchPattern(response.tablet_repair_statuses(0).status().error_msgs(0),
                                 "injected put tablet metadata error"));
    }

    // 7.2 put_bundle_tablet_metadata fail (bundling)
    {
        TEST_ENABLE_ERROR_POINT("TabletManager::put_bundle_tablet_metadata",
                                Status::IOError("injected put bundle tablet metadata error"));
        SyncPoint::GetInstance()->EnableProcessing();
        DeferOp defer([]() {
            TEST_DISABLE_ERROR_POINT("TabletManager::put_bundle_tablet_metadata");
            SyncPoint::GetInstance()->DisableProcessing();
        });

        brpc::Controller cntl;
        RepairTabletMetadataRequest request;
        RepairTabletMetadataResponse response;

        TabletMetadataPB metadata_to_repair;
        metadata_to_repair.set_id(next_id());
        metadata_to_repair.set_version(100);
        request.add_tablet_metadatas()->CopyFrom(metadata_to_repair);
        request.set_enable_file_bundling(true);
        request.set_write_bundling_file(true);

        _lake_service.repair_tablet_metadata(&cntl, &request, &response, nullptr);
        ASSERT_FALSE(cntl.Failed());
        ASSERT_EQ(TStatusCode::OK, response.status().status_code());
        ASSERT_EQ(1, response.tablet_repair_statuses_size());
        ASSERT_EQ(0, response.tablet_repair_statuses(0).tablet_id());
        ASSERT_EQ(TStatusCode::IO_ERROR, response.tablet_repair_statuses(0).status().status_code());
        ASSERT_TRUE(MatchPattern(response.tablet_repair_statuses(0).status().error_msgs(0),
                                 "injected put bundle tablet metadata error"));
    }

    // 7.3 task cancelled
    {
        class MockRunnable : public Runnable {
        public:
            MockRunnable() {}
            virtual ~MockRunnable() override {}
            virtual void run() override {}
            virtual void cancel() override {}
        };

        SyncPoint::GetInstance()->SetCallBack("ThreadPool::do_submit:replace_task", [](void* arg) {
            auto ptr = (*(std::shared_ptr<Runnable>*)arg);
            ptr->cancel();
            (*(std::shared_ptr<Runnable>*)arg) = std::make_shared<MockRunnable>();
        });
        SyncPoint::GetInstance()->EnableProcessing();
        DeferOp defer([]() {
            SyncPoint::GetInstance()->ClearCallBack("ThreadPool::do_submit:replace_task");
            SyncPoint::GetInstance()->DisableProcessing();
        });

        {
            // test bundling cancelled
            brpc::Controller cntl;
            RepairTabletMetadataRequest request;
            RepairTabletMetadataResponse response;

            TabletMetadataPB metadata_to_repair;
            metadata_to_repair.set_id(next_id());
            metadata_to_repair.set_version(100);
            request.add_tablet_metadatas()->CopyFrom(metadata_to_repair);
            request.set_enable_file_bundling(true);
            request.set_write_bundling_file(true);

            _lake_service.repair_tablet_metadata(&cntl, &request, &response, nullptr);
            ASSERT_FALSE(cntl.Failed());
            ASSERT_EQ(TStatusCode::OK, response.status().status_code());
            ASSERT_EQ(1, response.tablet_repair_statuses_size());
            ASSERT_EQ(0, response.tablet_repair_statuses(0).tablet_id());
            ASSERT_EQ(TStatusCode::CANCELLED, response.tablet_repair_statuses(0).status().status_code());
            ASSERT_TRUE(MatchPattern(response.tablet_repair_statuses(0).status().error_msgs(0),
                                     "*repair bundling tablet metadata task has been cancelled*"));
        }

        {
            // test non-bundling cancelled
            brpc::Controller cntl;
            RepairTabletMetadataRequest request;
            RepairTabletMetadataResponse response;

            TabletMetadataPB metadata_to_repair;
            metadata_to_repair.set_id(next_id());
            metadata_to_repair.set_version(100);
            request.add_tablet_metadatas()->CopyFrom(metadata_to_repair);
            request.set_enable_file_bundling(false);

            _lake_service.repair_tablet_metadata(&cntl, &request, &response, nullptr);
            ASSERT_FALSE(cntl.Failed());
            ASSERT_EQ(0, response.status().status_code());
            ASSERT_EQ(1, response.tablet_repair_statuses_size());
            ASSERT_EQ(metadata_to_repair.id(), response.tablet_repair_statuses(0).tablet_id());
            ASSERT_EQ(TStatusCode::CANCELLED, response.tablet_repair_statuses(0).status().status_code());
            ASSERT_TRUE(MatchPattern(response.tablet_repair_statuses(0).status().error_msgs(0),
                                     "*repair tablet metadata task has been cancelled*"));
        }
    }
}

// Test cases for get_txn_ids_string function
// This function extracts txn_ids from PublishVersionRequest, supporting both new and old FE versions
TEST_F(LakeServiceTest, test_get_txn_ids_string_with_txn_infos) {
    // Test case 1: txn_infos has data (new FE version)
    {
        PublishVersionRequest request;
        auto* txn_info1 = request.add_txn_infos();
        txn_info1->set_txn_id(12345);
        auto* txn_info2 = request.add_txn_infos();
        txn_info2->set_txn_id(67890);

        std::string result = get_txn_ids_string(&request);
        EXPECT_EQ("12345,67890", result);
    }

    // Test case 2: single txn_info
    {
        PublishVersionRequest request;
        auto* txn_info = request.add_txn_infos();
        txn_info->set_txn_id(99999);

        std::string result = get_txn_ids_string(&request);
        EXPECT_EQ("99999", result);
    }
}

TEST_F(LakeServiceTest, test_get_txn_ids_string_with_txn_ids) {
    // Test case 3: txn_ids has data (old FE version, txn_infos is empty)
    {
        PublishVersionRequest request;
        request.add_txn_ids(11111);
        request.add_txn_ids(22222);
        request.add_txn_ids(33333);

        std::string result = get_txn_ids_string(&request);
        EXPECT_EQ("11111,22222,33333", result);
    }

    // Test case 4: single txn_id
    {
        PublishVersionRequest request;
        request.add_txn_ids(44444);

        std::string result = get_txn_ids_string(&request);
        EXPECT_EQ("44444", result);
    }
}

TEST_F(LakeServiceTest, test_get_txn_ids_string_empty) {
    // Test case 5: both txn_infos and txn_ids are empty
    {
        PublishVersionRequest request;

        std::string result = get_txn_ids_string(&request);
        EXPECT_EQ("", result);
    }
}

TEST_F(LakeServiceTest, test_get_txn_ids_string_priority) {
    // Test case 6: both txn_infos and txn_ids have data, txn_infos takes priority
    {
        PublishVersionRequest request;
        // Add txn_ids (old way)
        request.add_txn_ids(11111);
        request.add_txn_ids(22222);
        // Add txn_infos (new way) - should take priority
        auto* txn_info = request.add_txn_infos();
        txn_info->set_txn_id(99999);

        std::string result = get_txn_ids_string(&request);
        // Should use txn_infos since it has data
        EXPECT_EQ("99999", result);
    }
}

// ==================== build_vector_index RPC ====================

class LakeServiceVectorIndexBuildTest : public lake::TestBase {
public:
    LakeServiceVectorIndexBuildTest()
            : lake::TestBase("lake_service_vector_index_build_test_" + std::to_string(GetCurrentTimeMicros())) {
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

        auto c0 = schema_pb.add_column();
        c0->set_unique_id(1);
        c0->set_name("pk");
        c0->set_type("INT");
        c0->set_is_key(true);
        c0->set_is_nullable(false);

        auto c1 = schema_pb.add_column();
        c1->set_unique_id(kVectorColUniqueId);
        c1->set_name("vector");
        c1->set_type("ARRAY");
        c1->set_is_key(false);
        c1->set_is_nullable(false);

        auto* child = c1->add_children_columns();
        child->set_unique_id(3);
        child->set_name("element");
        child->set_type("FLOAT");
        child->set_is_nullable(true);

        auto* idx = schema_pb.add_table_indices();
        idx->set_index_id(kIndexId);
        idx->set_index_name("vec_idx");
        idx->set_index_type(IndexType::VECTOR);
        idx->add_col_unique_id(kVectorColUniqueId);
        idx->set_index_properties(R"({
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
        })");

        return schema_pb;
    }

    StatusOr<std::string> write_segment(const TabletSchemaCSPtr& tablet_schema, int64_t txn_id, int num_rows) {
        auto seg_name = lake::gen_segment_filename(txn_id);
        auto seg_path = _tablet_mgr->segment_location(kTabletId, seg_name);

        SegmentWriterOptions opts;
        opts.is_compaction = false;
        opts.defer_vector_index_build = true;

        auto vi_name = lake::gen_vector_index_filename(seg_name, kTabletId, kIndexId);
        opts.vector_index_file_paths[kIndexId] = _tablet_mgr->segment_location(kTabletId, vi_name);

        ASSIGN_OR_RETURN(auto wfile, fs::new_writable_file(seg_path));
        auto writer = std::make_unique<SegmentWriter>(std::move(wfile), 0, tablet_schema, opts);
        RETURN_IF_ERROR(writer->init());

        auto schema = ChunkHelper::convert_schema(tablet_schema);
        auto chunk = ChunkFactory::new_chunk(schema, num_rows);
        for (int i = 0; i < num_rows; ++i) {
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Datum(static_cast<int32_t>(i)));
            DatumArray arr;
            arr.emplace_back(static_cast<float>(i) + 0.1f);
            arr.emplace_back(static_cast<float>(i) + 0.2f);
            arr.emplace_back(static_cast<float>(i) + 0.3f);
            chunk->get_column_raw_ptr_by_index(1)->append_datum(Datum(arr));
        }

        uint64_t seg_size = 0;
        uint64_t idx_size = 0;
        uint64_t footer_pos = 0;
        RETURN_IF_ERROR(writer->append_chunk(*chunk));
        RETURN_IF_ERROR(writer->finalize(&seg_size, &idx_size, &footer_pos));
        return seg_name;
    }

    void create_metadata(const TabletSchemaPB& schema_pb, int64_t version,
                         const std::vector<std::pair<int64_t, std::string>>& rowset_infos) {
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
            auto* segment_meta = rowset->add_segment_metas();
            segment_meta->set_filename(seg_name);
            segment_meta->add_vector_index_ids(kIndexId);
            // Record the .vi owner as the write path does; it names the built .vi file.
            segment_meta->set_segment_vector_index_uid(kTabletId);
        }

        CHECK_OK(_tablet_mgr->put_tablet_metadata(metadata));
    }
};

// Drives the end-to-end LakeServiceImpl::build_vector_index RPC: schema with vector
// index -> segment written in defer mode -> metadata records vector_index_ids -> call
// the RPC and verify the .vi file lands on disk with the watermark advanced. This
// exercises the parallel latch.wait() / thread_pool->submit path in lake_service.cpp
// that the task-level tests cannot reach.
TEST_F(LakeServiceVectorIndexBuildTest, test_build_vector_index_full_path) {
    auto schema_pb = create_schema_pb();
    auto tablet_schema = TabletSchema::create(schema_pb);
    ASSIGN_OR_ABORT(auto seg_name, write_segment(tablet_schema, 1001, 10));
    create_metadata(schema_pb, 2, {{2, seg_name}});

    LakeServiceImpl service(ExecEnv::GetInstance(), _tablet_mgr.get(), nullptr);

    BuildVectorIndexRequest request;
    request.set_tablet_id(kTabletId);
    request.set_version(2);
    BuildVectorIndexResponse response;
    brpc::Controller cntl;
    service.build_vector_index(&cntl, &request, &response, nullptr);

    ASSERT_FALSE(cntl.Failed()) << cntl.ErrorText();
    ASSERT_TRUE(response.has_status());
    EXPECT_EQ(0, response.status().status_code());
    ASSERT_TRUE(response.has_new_built_version());
    EXPECT_EQ(2, response.new_built_version());

    auto vi_path =
            _tablet_mgr->segment_location(kTabletId, lake::gen_vector_index_filename(seg_name, kTabletId, kIndexId));
    EXPECT_TRUE(fs::path_exist(vi_path)) << "deferred .vi should have been built by the RPC";
}

// Same RPC end-to-end path but with one good rowset (v=2) and one whose segment is
// broken (v=3). Watermark must advance to v=2 and pause at v=3, exercising the
// parallel worker error reporting + compute_built_version partial-progress path.
TEST_F(LakeServiceVectorIndexBuildTest, test_build_vector_index_partial_failure) {
    auto schema_pb = create_schema_pb();
    auto tablet_schema = TabletSchema::create(schema_pb);

    ASSIGN_OR_ABORT(auto seg_ok, write_segment(tablet_schema, 1001, 10));
    auto seg_bad = lake::gen_segment_filename(2002);

    create_metadata(schema_pb, 3, {{2, seg_ok}, {3, seg_bad}});

    LakeServiceImpl service(ExecEnv::GetInstance(), _tablet_mgr.get(), nullptr);
    BuildVectorIndexRequest request;
    request.set_tablet_id(kTabletId);
    request.set_version(3);
    BuildVectorIndexResponse response;
    brpc::Controller cntl;
    service.build_vector_index(&cntl, &request, &response, nullptr);

    ASSERT_FALSE(cntl.Failed()) << cntl.ErrorText();
    EXPECT_EQ(0, response.status().status_code());
    ASSERT_TRUE(response.has_new_built_version());
    EXPECT_EQ(2, response.new_built_version());

    EXPECT_TRUE(fs::path_exist(
            _tablet_mgr->segment_location(kTabletId, lake::gen_vector_index_filename(seg_ok, kTabletId, kIndexId))));
    EXPECT_FALSE(fs::path_exist(
            _tablet_mgr->segment_location(kTabletId, lake::gen_vector_index_filename(seg_bad, kTabletId, kIndexId))));
}

TEST_F(LakeServiceTest, test_build_vector_index_missing_tablet_id) {
    BuildVectorIndexRequest request;
    BuildVectorIndexResponse response;
    brpc::Controller cntl;
    _lake_service.build_vector_index(&cntl, &request, &response, nullptr);
    ASSERT_TRUE(cntl.Failed());
    ASSERT_EQ("missing tablet_id", cntl.ErrorText());
}

TEST_F(LakeServiceTest, test_build_vector_index_missing_version) {
    BuildVectorIndexRequest request;
    request.set_tablet_id(_tablet_id);
    BuildVectorIndexResponse response;
    brpc::Controller cntl;
    _lake_service.build_vector_index(&cntl, &request, &response, nullptr);
    ASSERT_TRUE(cntl.Failed());
    ASSERT_EQ("missing version", cntl.ErrorText());
}

// Tablet metadata exists at version 1 (created in SetUp) but has no rowsets and
// no vector_index_built_version. Calling with target version=1 should advance
// the watermark via the _target_version fallback (no work needed).
TEST_F(LakeServiceTest, test_build_vector_index_no_work_advances_watermark) {
    BuildVectorIndexRequest request;
    request.set_tablet_id(_tablet_id);
    request.set_version(1);
    BuildVectorIndexResponse response;
    brpc::Controller cntl;
    _lake_service.build_vector_index(&cntl, &request, &response, nullptr);
    ASSERT_FALSE(cntl.Failed()) << cntl.ErrorText();
    ASSERT_TRUE(response.has_status());
    ASSERT_EQ(0, response.status().status_code());
    // No rowsets above _built_version (=0), so compute_built_version walks an empty
    // _rowset_versions and falls back to the request's target version.
    ASSERT_TRUE(response.has_new_built_version());
    EXPECT_EQ(1, response.new_built_version());
}

// Tablet metadata is missing at the requested version → RPC reports a NotFound
// (or similar) status without advancing the watermark.
TEST_F(LakeServiceTest, test_build_vector_index_metadata_not_found) {
    BuildVectorIndexRequest request;
    request.set_tablet_id(_tablet_id);
    request.set_version(99999); // version that has no metadata
    BuildVectorIndexResponse response;
    brpc::Controller cntl;
    _lake_service.build_vector_index(&cntl, &request, &response, nullptr);
    // RPC always returns OK at the controller level (status only conveys orchestration);
    // build_task.prepare() fails to load the metadata and the failure is reflected in
    // response.status.
    ASSERT_FALSE(cntl.Failed()) << cntl.ErrorText();
    ASSERT_TRUE(response.has_status());
    EXPECT_NE(0, response.status().status_code());
    EXPECT_FALSE(response.has_new_built_version());
}

// Honors a non-default max_rowsets_per_batch by passing it through to the build task.
// With no rowsets to build, the watermark should still advance to the request's target
// version regardless of batch size.
TEST_F(LakeServiceTest, test_build_vector_index_custom_batch_limit) {
    BuildVectorIndexRequest request;
    request.set_tablet_id(_tablet_id);
    request.set_version(1);
    request.set_max_rowsets_per_batch(3);
    BuildVectorIndexResponse response;
    brpc::Controller cntl;
    _lake_service.build_vector_index(&cntl, &request, &response, nullptr);
    ASSERT_FALSE(cntl.Failed()) << cntl.ErrorText();
    ASSERT_TRUE(response.has_status());
    EXPECT_EQ(0, response.status().status_code());
    ASSERT_TRUE(response.has_new_built_version());
    EXPECT_EQ(1, response.new_built_version());
}

// FE-supplied built_version above metadata's vector_index_built_version is honored as
// the floor; with no new rowsets above it, the watermark advances to target version.
TEST_F(LakeServiceTest, test_build_vector_index_request_built_version_floor) {
    BuildVectorIndexRequest request;
    request.set_tablet_id(_tablet_id);
    request.set_version(1);
    request.set_built_version(0); // explicit zero, same as default
    BuildVectorIndexResponse response;
    brpc::Controller cntl;
    _lake_service.build_vector_index(&cntl, &request, &response, nullptr);
    ASSERT_FALSE(cntl.Failed()) << cntl.ErrorText();
    ASSERT_EQ(0, response.status().status_code());
    EXPECT_EQ(1, response.new_built_version());
}

// ===== Autonomous compaction COLLECT_AND_PUBLISH path =====
// These tests drive LakeServiceImpl::compact_collect_and_publish against the
// real lake fixture (real TabletManager + real CompactionResultManager from
// ExecEnv) so we cover the request validation, the result-mgr load/merge/
// delete loop, and the response.status_code = 0 final write. The BE Coverage
// Report previously flagged this method at 1.96% (1/51 lines).

TEST_F(LakeServiceTest, test_compact_collect_and_publish_missing_visible_version) {
    brpc::Controller cntl;
    CompactRequest request;
    CompactResponse response;
    request.add_tablet_ids(_tablet_id);
    request.set_txn_id(next_id());
    request.set_new_version(2);
    // visible_version intentionally missing
    _lake_service.compact_collect_and_publish(&cntl, &request, &response, nullptr);
    ASSERT_TRUE(cntl.Failed());
    ASSERT_NE(std::string::npos, cntl.ErrorText().find("visible_version"));
}

TEST_F(LakeServiceTest, test_compact_collect_and_publish_missing_new_version) {
    brpc::Controller cntl;
    CompactRequest request;
    CompactResponse response;
    request.add_tablet_ids(_tablet_id);
    request.set_txn_id(next_id());
    request.set_visible_version(1);
    // new_version intentionally missing
    _lake_service.compact_collect_and_publish(&cntl, &request, &response, nullptr);
    ASSERT_TRUE(cntl.Failed());
    ASSERT_NE(std::string::npos, cntl.ErrorText().find("visible_version"));
}

TEST_F(LakeServiceTest, test_compact_collect_and_publish_missing_txn_id) {
    brpc::Controller cntl;
    CompactRequest request;
    CompactResponse response;
    request.add_tablet_ids(_tablet_id);
    request.set_visible_version(1);
    request.set_new_version(2);
    // txn_id intentionally missing
    _lake_service.compact_collect_and_publish(&cntl, &request, &response, nullptr);
    ASSERT_TRUE(cntl.Failed());
    ASSERT_EQ("missing txn_id", cntl.ErrorText());
}

TEST_F(LakeServiceTest, test_compact_collect_and_publish_no_local_results) {
    // result_mgr has nothing for _tablet_id -> the tablet is counted as
    // "without_compaction"; no put_txn_log call, response succeeds with
    // status_code = 0 (so the FE-side Future<CompactResponse> does NOT see
    // a null payload). No failed_tablets entries.
    brpc::Controller cntl;
    CompactRequest request;
    CompactResponse response;
    int64_t fresh_tablet = next_id();
    request.add_tablet_ids(fresh_tablet);
    request.set_txn_id(next_id());
    request.set_visible_version(1);
    request.set_new_version(2);
    _lake_service.compact_collect_and_publish(&cntl, &request, &response, nullptr);
    ASSERT_FALSE(cntl.Failed());
    ASSERT_EQ(0, response.failed_tablets_size());
    ASSERT_TRUE(response.has_status());
    ASSERT_EQ(0, response.status().status_code());
}

// Only a publish enqueues a tablet for autonomous compaction, so an idle tablet whose compaction failed or was skipped
// gets no other chance: a collect that finds no result for a tablet enqueues it, also when its metadata is not cached.
TEST_F(LakeServiceTest, test_compact_collect_and_publish_enqueues_tablets_without_results) {
    auto* mgr = lake::LakeCompactionManager::instance();
    mgr->stop();
    mgr->start(_tablet_mgr, nullptr);
    const bool saved_enabled = config::enable_lake_autonomous_compaction;
    const double saved_threshold = config::lake_autonomous_compaction_score_threshold;
    config::enable_lake_autonomous_compaction = true;
    config::lake_autonomous_compaction_score_threshold = 0;
    std::atomic<int> dispatched{0};
    SyncPoint::GetInstance()->SetCallBack("LakeCompactionManager::try_dispatch_one_locked:compact", [&](void* arg) {
        *static_cast<bool*>(arg) = true;
        dispatched.fetch_add(1);
    });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp restore([&] {
        SyncPoint::GetInstance()->DisableProcessing();
        SyncPoint::GetInstance()->ClearAllCallBacks();
        config::enable_lake_autonomous_compaction = saved_enabled;
        config::lake_autonomous_compaction_score_threshold = saved_threshold;
        mgr->stop();
        mgr->start(_tablet_mgr, StorageEnv::GetInstance()->lake_compaction_result_manager());
    });

    auto collect = [&] {
        brpc::Controller cntl;
        CompactRequest request;
        CompactResponse response;
        request.add_tablet_ids(_tablet_id);
        request.set_txn_id(next_id());
        request.set_visible_version(1);
        request.set_new_version(2);
        _lake_service.compact_collect_and_publish(&cntl, &request, &response, nullptr);
        ASSERT_FALSE(cntl.Failed());
        ASSERT_EQ(0, response.compact_stats_size());
    };
    auto wait_dispatched = [&](int n) {
        for (int i = 0; i < 500 && dispatched.load() < n; i++) {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        return dispatched.load();
    };

    collect();
    EXPECT_EQ(1, wait_dispatched(1));
    mgr->notify_task_finished(_tablet_id, {});

    // As after a CN restart: the collect reads the metadata itself.
    _tablet_mgr->erase_latest_cached_tablet_metadata(_tablet_id);
    collect();
    EXPECT_EQ(2, wait_dispatched(2));
    mgr->notify_task_finished(_tablet_id, {});
}

TEST_F(LakeServiceTest, test_compact_collect_and_publish_with_local_results) {
    // Seed a CompactionResultPB for _tablet_id at base_version=1, then call
    // compact_collect_and_publish with visible_version=1 / new_version=2.
    // After the call:
    //   - put_txn_log must have produced a TxnLog (merge_results_to_txn_log path),
    //   - local result file must be deleted (delete_results path),
    //   - response.status_code must be 0,
    //   - no failed_tablets.
    auto* result_mgr = StorageEnv::GetInstance()->lake_compaction_result_manager();
    ASSERT_NE(nullptr, result_mgr);

    int64_t base_version = 1;
    int64_t txn_id = next_id();

    starrocks::CompactionResultPB seed;
    seed.set_tablet_id(_tablet_id);
    seed.set_base_version(base_version);
    seed.set_result_id(result_mgr->next_result_id(_tablet_id));
    seed.set_finish_time_ms(time(nullptr) * 1000);
    auto* op = seed.mutable_op_compaction();
    op->set_compact_version(base_version);
    op->add_input_rowsets(1);
    ASSERT_OK(result_mgr->append_result(seed));
    // Sanity: the result is now tracked.
    ASSERT_EQ(1u, result_mgr->list_results_for_tablet(_tablet_id).size());

    brpc::Controller cntl;
    CompactRequest request;
    CompactResponse response;
    request.add_tablet_ids(_tablet_id);
    request.set_txn_id(txn_id);
    request.set_visible_version(base_version);
    request.set_new_version(base_version + 1);
    _lake_service.compact_collect_and_publish(&cntl, &request, &response, nullptr);
    ASSERT_FALSE(cntl.Failed());
    ASSERT_EQ(0, response.failed_tablets_size());
    ASSERT_TRUE(response.has_status());
    ASSERT_EQ(0, response.status().status_code());
    // The local result must be deleted now that the TxnLog is the canonical record.
    EXPECT_EQ(0u, result_mgr->list_results_for_tablet(_tablet_id).size());
}

TEST_F(LakeServiceTest, test_compact_collect_and_publish_via_compact_dispatch) {
    // The public compact() entry point must dispatch COLLECT_AND_PUBLISH mode
    // straight through to compact_collect_and_publish (line 1421 in lake_service.cpp).
    // We verify the dispatch by setting mode and observing that the validation
    // applied is the COLLECT_AND_PUBLISH one (requires visible_version), not the
    // EXECUTE one (requires version).
    brpc::Controller cntl;
    CompactRequest request;
    CompactResponse response;
    request.add_tablet_ids(_tablet_id);
    request.set_txn_id(next_id());
    request.set_mode(starrocks::CompactionMode::COLLECT_AND_PUBLISH);
    // visible_version intentionally missing — COLLECT_AND_PUBLISH path must reject.
    CountDownLatch latch(1);
    auto* cb = ::google::protobuf::NewCallback(&latch, &CountDownLatch::count_down);
    _lake_service.compact(&cntl, &request, &response, cb);
    latch.wait();
    ASSERT_TRUE(cntl.Failed());
    ASSERT_NE(std::string::npos, cntl.ErrorText().find("visible_version"));
}

// Puts version 2 of _tablet_id holding rowsets with the given ids, in this order.
static void put_version_2_with_rowsets(lake::TabletManager* tablet_mgr, int64_t tablet_id,
                                       const std::vector<uint32_t>& rowset_ids) {
    auto base = tablet_mgr->get_tablet_metadata(tablet_id, 1);
    ASSERT_OK(base.status());
    auto metadata = std::make_shared<TabletMetadataPB>(*base.value());
    metadata->set_version(2);
    for (uint32_t id : rowset_ids) {
        auto* rowset = metadata->add_rowsets();
        rowset->set_id(id);
        rowset->set_num_rows(1);
        metadata->set_next_rowset_id(std::max<uint32_t>(metadata->next_rowset_id(), id + 1));
    }
    ASSERT_OK(tablet_mgr->put_tablet_metadata(metadata));
}

static int64_t seed_local_result(lake::CompactionResultManager* result_mgr, int64_t tablet_id, int64_t base_version,
                                 const std::vector<uint32_t>& input_rowsets) {
    CompactionResultPB result;
    result.set_tablet_id(tablet_id);
    result.set_base_version(base_version);
    result.set_result_id(result_mgr->next_result_id(tablet_id));
    result.set_finish_time_ms(time(nullptr) * 1000);
    auto* op = result.mutable_op_compaction();
    op->set_compact_version(base_version);
    for (uint32_t id : input_rowsets) {
        op->add_input_rowsets(id);
    }
    CHECK_OK(result_mgr->append_result(result));
    return result.result_id();
}

// Two disjoint, adjacent results become one op_parallel_compaction txn log, are reported in compact_stats for FE,
// and their inputs stay out of new picks until the publish.
TEST_F(LakeServiceTest, test_compact_collect_and_publish_merges_results) {
    auto* result_mgr = StorageEnv::GetInstance()->lake_compaction_result_manager();
    ASSERT_NE(nullptr, result_mgr);
    put_version_2_with_rowsets(_tablet_mgr, _tablet_id, {1, 2, 3, 4});
    seed_local_result(result_mgr, _tablet_id, 2, {1, 2});
    seed_local_result(result_mgr, _tablet_id, 2, {3, 4});

    brpc::Controller cntl;
    CompactRequest request;
    CompactResponse response;
    int64_t txn_id = next_id();
    request.add_tablet_ids(_tablet_id);
    request.set_txn_id(txn_id);
    request.set_visible_version(2);
    request.set_new_version(3);
    _lake_service.compact_collect_and_publish(&cntl, &request, &response, nullptr);
    ASSERT_FALSE(cntl.Failed());
    ASSERT_EQ(0, response.failed_tablets_size());
    ASSERT_EQ(1, response.compact_stats_size());
    EXPECT_EQ(_tablet_id, response.compact_stats(0).tablet_id());
    EXPECT_EQ(2, response.compact_stats(0).sub_task_count());

    auto txn_log = _tablet_mgr->get_txn_log(_tablet_mgr->txn_log_location(_tablet_id, txn_id), false);
    ASSERT_OK(txn_log.status());
    ASSERT_TRUE(txn_log.value()->has_op_parallel_compaction());
    EXPECT_EQ(2, txn_log.value()->op_parallel_compaction().subtask_compactions_size());
    EXPECT_TRUE(result_mgr->list_results_for_tablet(_tablet_id).empty());
    auto version_2 = _tablet_mgr->get_tablet_metadata(_tablet_id, 2);
    ASSERT_OK(version_2.status());
    EXPECT_EQ((std::unordered_set<uint32_t>{1, 2, 3, 4}), result_mgr->excluded_inputs(_tablet_id, *version_2.value()));
}

// A result over rowsets that are no longer adjacent, or that overlap an earlier result, can never be applied to a
// duplicate key tablet: the collect drops it instead of wedging the publish.
TEST_F(LakeServiceTest, test_compact_collect_and_publish_drops_unapplicable_results) {
    auto* result_mgr = StorageEnv::GetInstance()->lake_compaction_result_manager();
    ASSERT_NE(nullptr, result_mgr);
    put_version_2_with_rowsets(_tablet_mgr, _tablet_id, {1, 2, 3, 4});
    seed_local_result(result_mgr, _tablet_id, 2, {1, 2});
    seed_local_result(result_mgr, _tablet_id, 2, {2, 3}); // overlaps the first
    seed_local_result(result_mgr, _tablet_id, 2, {3, 5}); // rowset 5 is gone
    seed_local_result(result_mgr, _tablet_id, 2, {3, 4});
    seed_local_result(result_mgr, _tablet_id, 2, {1, 4}); // not adjacent, and overlaps

    brpc::Controller cntl;
    CompactRequest request;
    CompactResponse response;
    int64_t txn_id = next_id();
    request.add_tablet_ids(_tablet_id);
    request.set_txn_id(txn_id);
    request.set_visible_version(2);
    request.set_new_version(3);
    _lake_service.compact_collect_and_publish(&cntl, &request, &response, nullptr);
    ASSERT_FALSE(cntl.Failed());
    ASSERT_EQ(1, response.compact_stats_size());
    EXPECT_EQ(2, response.compact_stats(0).sub_task_count());
    auto txn_log = _tablet_mgr->get_txn_log(_tablet_mgr->txn_log_location(_tablet_id, txn_id), false);
    ASSERT_OK(txn_log.status());
    const auto& op = txn_log.value()->op_parallel_compaction();
    ASSERT_EQ(2, op.subtask_compactions_size());
    EXPECT_EQ(1u, op.subtask_compactions(0).input_rowsets(0));
    EXPECT_EQ(3u, op.subtask_compactions(1).input_rowsets(0));
    EXPECT_TRUE(result_mgr->list_results_for_tablet(_tablet_id).empty());
}

// In the file bundling flow the aggregator writes one combined txn log for the partition. Publish fails a tablet
// that the combined log has no entry for, so every requested tablet gets one: an empty compaction when it has
// nothing to apply.
TEST_F(LakeServiceTest, test_compact_collect_and_publish_returns_a_log_for_every_tablet) {
    auto* result_mgr = StorageEnv::GetInstance()->lake_compaction_result_manager();
    ASSERT_NE(nullptr, result_mgr);
    put_version_2_with_rowsets(_tablet_mgr, _tablet_id, {1, 2});
    seed_local_result(result_mgr, _tablet_id, 2, {1, 2});
    int64_t idle_tablet = next_id();

    brpc::Controller cntl;
    CompactRequest request;
    CompactResponse response;
    int64_t txn_id = next_id();
    request.add_tablet_ids(_tablet_id);
    request.add_tablet_ids(idle_tablet);
    request.set_txn_id(txn_id);
    request.set_visible_version(2);
    request.set_new_version(3);
    request.set_skip_write_txnlog(true);
    _lake_service.compact_collect_and_publish(&cntl, &request, &response, nullptr);
    ASSERT_FALSE(cntl.Failed());
    ASSERT_EQ(0, response.status().status_code());
    ASSERT_EQ(2, response.txn_logs_size());
    EXPECT_EQ(_tablet_id, response.txn_logs(0).tablet_id());
    ASSERT_TRUE(response.txn_logs(0).has_op_compaction());
    EXPECT_EQ(2, response.txn_logs(0).op_compaction().input_rowsets_size());
    EXPECT_EQ(idle_tablet, response.txn_logs(1).tablet_id());
    EXPECT_EQ(txn_id, response.txn_logs(1).txn_id());
    ASSERT_TRUE(response.txn_logs(1).has_op_compaction());
    EXPECT_EQ(0, response.txn_logs(1).op_compaction().input_rowsets_size());
    // Only the tablet with a merged result counts for FE.
    ASSERT_EQ(1, response.compact_stats_size());
    EXPECT_EQ(_tablet_id, response.compact_stats(0).tablet_id());
    // Nothing went to object storage: the aggregator writes the combined log.
    EXPECT_TRUE(
            _tablet_mgr->get_txn_log(_tablet_mgr->txn_log_location(_tablet_id, txn_id), false).status().is_not_found());
}

// Without the metadata of the visible version no result can be checked: they stay for the next collect, and the
// tablet is reported failed, which FE publishes as a no-op.
TEST_F(LakeServiceTest, test_compact_collect_and_publish_keeps_results_without_metadata) {
    auto* result_mgr = StorageEnv::GetInstance()->lake_compaction_result_manager();
    ASSERT_NE(nullptr, result_mgr);
    seed_local_result(result_mgr, _tablet_id, 1, {1});

    brpc::Controller cntl;
    CompactRequest request;
    CompactResponse response;
    request.add_tablet_ids(_tablet_id);
    request.set_txn_id(next_id());
    request.set_visible_version(5); // no such version
    request.set_new_version(6);
    _lake_service.compact_collect_and_publish(&cntl, &request, &response, nullptr);
    ASSERT_FALSE(cntl.Failed());
    ASSERT_EQ(1, response.failed_tablets_size());
    EXPECT_EQ(_tablet_id, response.failed_tablets(0));
    EXPECT_EQ(0, response.compact_stats_size());
    EXPECT_EQ(1u, result_mgr->list_results_for_tablet(_tablet_id).size());
}

// FE aborts the txn of a collect, e.g. because its commit failed: the inputs of the results the collect took may be
// compacted again at once.
TEST_F(LakeServiceTest, test_abort_txn_releases_collected_inputs) {
    auto* result_mgr = StorageEnv::GetInstance()->lake_compaction_result_manager();
    ASSERT_NE(nullptr, result_mgr);
    put_version_2_with_rowsets(_tablet_mgr, _tablet_id, {1, 2, 3});
    seed_local_result(result_mgr, _tablet_id, 2, {1, 2});

    int64_t txn_id = next_id();
    {
        brpc::Controller cntl;
        CompactRequest request;
        CompactResponse response;
        request.add_tablet_ids(_tablet_id);
        request.set_txn_id(txn_id);
        request.set_visible_version(2);
        request.set_new_version(3);
        _lake_service.compact_collect_and_publish(&cntl, &request, &response, nullptr);
        ASSERT_FALSE(cntl.Failed());
        ASSERT_EQ(1, response.compact_stats_size());
    }
    ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(_tablet_id, 2));
    EXPECT_EQ((std::unordered_set<uint32_t>{1, 2}), result_mgr->excluded_inputs(_tablet_id, *metadata));

    AbortTxnRequest request;
    request.add_tablet_ids(_tablet_id);
    request.add_txn_ids(txn_id);
    request.set_skip_cleanup(false);
    AbortTxnResponse response;
    _lake_service.abort_txn(nullptr, &request, &response, nullptr);
    EXPECT_TRUE(result_mgr->excluded_inputs(_tablet_id, *metadata).empty());
}

TEST_F(LakeServiceTest, test_compute_tablet_stats) {
    TabletMetadataPB meta;
    meta.mutable_schema()->set_keys_type(PRIMARY_KEYS);
    auto* r1 = meta.add_rowsets();
    r1->set_num_rows(100);
    r1->set_data_size(1000);
    r1->set_num_dels(30);
    // Old PK rowset without num_dels: must NOT read delvec, dels treated as 0.
    auto* r2 = meta.add_rowsets();
    r2->set_num_rows(50);
    r2->set_data_size(500);
    // delvec file sizes add to data_size.
    (*meta.mutable_delvec_meta()->mutable_version_to_file())[1].set_size(7);

    int64_t num_rows = -1;
    int64_t data_size = -1;
    starrocks::compute_tablet_stats(meta, &num_rows, &data_size);
    EXPECT_EQ(num_rows, (100 - 30) + 50); // 120 live rows
    EXPECT_EQ(data_size, 1000 + 500 + 7); // 1507
}

// Verifies the has_range() gate for tablet_stats in publish_version response:
// - A non-range tablet produces no tablet_stats entry.
// - A range-distribution tablet (metadata has_range() == true) produces a
//   tablet_stats entry with data_size > 0.
TEST_F(LakeServiceTest, test_publish_returns_tablet_stats) {
    // --- First load (base_version==1) of a non-range tablet: stats are reported via tablet_stats,
    //     and the live-row count is also mirrored into deprecated_tablet_row_nums for old-FE compat. ---
    {
        TxnLog log = generate_write_txn_log(2, 101, 4096);
        ASSERT_OK(_tablet_mgr->put_txn_log(log));

        PublishVersionRequest request;
        request.set_base_version(1);
        request.set_new_version(2);
        request.add_tablet_ids(_tablet_id);
        request.add_txn_ids(log.txn_id());

        PublishVersionResponse response;
        _lake_service.publish_version(nullptr, &request, &response, nullptr);

        ASSERT_EQ(0, response.failed_tablets_size()) << response.status().error_msgs(0);
        auto it = response.tablet_stats().find(_tablet_id);
        ASSERT_NE(it, response.tablet_stats().end()) << "first-load tablet must report stats via tablet_stats";
        EXPECT_EQ(101, it->second.num_rows()) << "first-load row count must flow through tablet_stats";
        // Mirrored into the legacy field (same live-row count) so an old FE during a BE-before-FE
        // rolling upgrade still collects first-load statistics.
        ASSERT_EQ(1, response.deprecated_tablet_row_nums().count(_tablet_id))
                << "first-load row count must be mirrored into deprecated_tablet_row_nums for old FEs";
        EXPECT_EQ(101, response.deprecated_tablet_row_nums().at(_tablet_id));
    }

    // --- Non-first-load (base_version>1) of a non-range tablet: must NOT appear in tablet_stats. ---
    {
        TxnLog log = generate_write_txn_log(1, 50, 2048);
        ASSERT_OK(_tablet_mgr->put_txn_log(log));

        PublishVersionRequest request;
        request.set_base_version(2);
        request.set_new_version(3);
        request.add_tablet_ids(_tablet_id);
        request.add_txn_ids(log.txn_id());

        PublishVersionResponse response;
        _lake_service.publish_version(nullptr, &request, &response, nullptr);

        ASSERT_EQ(0, response.failed_tablets_size()) << response.status().error_msgs(0);
        EXPECT_EQ(0, response.tablet_stats().count(_tablet_id))
                << "non-range, non-first-load tablet must not appear in tablet_stats";
    }

    // --- Positive: range-distribution tablet MUST appear in tablet_stats ---
    // Create a new tablet whose metadata has a range set.
    int64_t range_tablet_id = next_id();
    create_tablet_metadata_with_range(range_tablet_id, /*version=*/1, /*lower=*/0, /*upper=*/100);

    // Write a segment file for this tablet so publish has data to work with.
    auto seg_name = lake::gen_segment_filename(next_id());
    auto seg_path = _tablet_mgr->segment_location(range_tablet_id, seg_name);
    {
        ASSIGN_OR_ABORT(auto f, fs::new_writable_file(seg_path));
        CHECK_OK(f->append("dummy"));
        CHECK_OK(f->close());
    }

    // The metadata created by create_tablet_metadata_with_range already has a rowset
    // with data_size=100, so we can publish directly without a txn log by using
    // the idempotent-republish path: publish same version (already version 1, publish
    // base=1->new=1 is not valid), so instead we inject a simple txn log on top.
    {
        auto txn_id = next_id();
        TxnLog log;
        log.set_tablet_id(range_tablet_id);
        log.set_partition_id(_partition_id);
        log.set_txn_id(txn_id);
        auto* segment_meta = log.mutable_op_write()->mutable_rowset()->add_segment_metas();
        segment_meta->set_filename(seg_name);
        segment_meta->set_size(512);
        segment_meta->set_num_rows(10);
        log.mutable_op_write()->mutable_rowset()->set_data_size(512);
        log.mutable_op_write()->mutable_rowset()->set_num_rows(10);
        ASSERT_OK(_tablet_mgr->put_txn_log(log));

        PublishVersionRequest request;
        request.set_base_version(1);
        request.set_new_version(2);
        request.add_tablet_ids(range_tablet_id);
        request.add_txn_ids(txn_id);

        PublishVersionResponse response;
        _lake_service.publish_version(nullptr, &request, &response, nullptr);

        ASSERT_EQ(0, response.failed_tablets_size()) << response.status().error_msgs(0);
        auto it = response.tablet_stats().find(range_tablet_id);
        ASSERT_NE(it, response.tablet_stats().end()) << "range tablet must have a tablet_stats entry";
        EXPECT_GT(it->second.data_size(), 0) << "data_size must be positive for range tablet";
    }
}

TEST_F(LakeServiceTest, test_publish_version_reports_shared_files) {
    int64_t range_tablet_id = next_id();
    create_tablet_metadata_with_range(range_tablet_id, /*version=*/1, /*lower=*/0, /*upper=*/100);

    PublishVersionResponse response;
    publish_range_tablet_segment(range_tablet_id, /*shared=*/true, &response);

    ASSERT_EQ(0, response.failed_tablets_size()) << response.status().error_msgs(0);
    auto it = response.tablet_stats().find(range_tablet_id);
    ASSERT_NE(it, response.tablet_stats().end());
    ASSERT_TRUE(it->second.has_has_shared_files());
    EXPECT_TRUE(it->second.has_shared_files());
}

TEST_F(LakeServiceTest, test_publish_version_reports_no_shared_files) {
    int64_t range_tablet_id = next_id();
    create_tablet_metadata_with_range(range_tablet_id, /*version=*/1, /*lower=*/0, /*upper=*/100);

    PublishVersionResponse response;
    publish_range_tablet_segment(range_tablet_id, /*shared=*/false, &response);

    ASSERT_EQ(0, response.failed_tablets_size()) << response.status().error_msgs(0);
    auto it = response.tablet_stats().find(range_tablet_id);
    ASSERT_NE(it, response.tablet_stats().end());
    ASSERT_TRUE(it->second.has_has_shared_files());
    EXPECT_FALSE(it->second.has_shared_files());
}

// Compaction is what clears the shared flags, so its publish must carry the new answer back in the
// same round trip -- otherwise a tablet stays un-mergeable until the next periodic stats collection.
TEST_F(LakeServiceTest, test_publish_version_compaction_clears_shared_files) {
    int64_t range_tablet_id = next_id();
    create_tablet_metadata_with_range(range_tablet_id, /*version=*/1, /*lower=*/0, /*upper=*/100);

    PublishVersionResponse first;
    publish_range_tablet_segment(range_tablet_id, /*shared=*/true, &first);
    ASSERT_TRUE(first.tablet_stats().at(range_tablet_id).has_shared_files());

    // Publish a compaction whose output rowset replaces the shared input with a private segment.
    auto compact_txn_id = next_id();
    {
        TxnLog log;
        log.set_tablet_id(range_tablet_id);
        log.set_partition_id(_partition_id);
        log.set_txn_id(compact_txn_id);
        auto* op = log.mutable_op_compaction();
        op->add_input_rowsets(2); // the rowset written by publish_range_tablet_segment
        auto* out = op->mutable_output_rowset();
        out->set_overlapped(false);
        out->set_num_rows(10);
        out->set_data_size(512);
        auto* out_seg = out->add_segment_metas();
        out_seg->set_filename(generate_segment_file(compact_txn_id));
        out_seg->set_shared(false);
        op->set_new_segment_offset(0);
        op->set_new_segment_count(1);
        ASSERT_OK(_tablet_mgr->put_txn_log(log));
    }

    PublishVersionRequest compact_request;
    compact_request.set_base_version(2);
    compact_request.set_new_version(3);
    compact_request.add_tablet_ids(range_tablet_id);
    compact_request.add_txn_ids(compact_txn_id);

    PublishVersionResponse second;
    _lake_service.publish_version(nullptr, &compact_request, &second, nullptr);
    ASSERT_EQ(0, second.failed_tablets_size()) << second.status().error_msgs(0);

    auto it = second.tablet_stats().find(range_tablet_id);
    ASSERT_NE(it, second.tablet_stats().end());
    ASSERT_TRUE(it->second.has_has_shared_files());
    EXPECT_FALSE(it->second.has_shared_files());
}

// FE's prefer_shared_initial_metadata hint, end to end through the RPC handler and the production
// base-version read in lake::publish_version(). Every tablet of a `file_bundling` partition resolves
// version 1 from the single partition-shared object: the per-tablet version-1 key, which such a
// partition never writes, is not probed, and the shared object is fetched once for the whole request
// rather than once per tablet -- publish reads with fill_meta_cache off, so this relies on the shared
// object being cached and single-flighted regardless.
TEST_F(LakeServiceTest, test_publish_version_prefer_shared_initial_metadata) {
    // Two fresh tablets under one metadata root, i.e. one physical partition.
    auto tablet_a = next_id();
    auto tablet_b = next_id();
    auto txn_id = next_id();

    // Only the shared object exists, as DDL leaves a file_bundling partition.
    auto shared = lake::generate_simple_tablet_metadata(DUP_KEYS);
    shared->set_id(tablet_a);
    shared->set_version(1);
    const auto shared_location = _tablet_mgr->tablet_initial_metadata_location(tablet_a);
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(shared, shared_location));
    // put_tablet_metadata() caches what it wrote; a cold CN has nothing.
    _tablet_mgr->metacache()->erase(starrocks::lake::MetacacheKey::TEST_from_string(shared_location));

    for (auto tablet_id : {tablet_a, tablet_b}) {
        TxnLog log;
        log.set_tablet_id(tablet_id);
        log.set_partition_id(_partition_id);
        log.set_txn_id(txn_id);
        auto* rowset = log.mutable_op_write()->mutable_rowset();
        rowset->set_num_rows(0);
        rowset->set_data_size(0);
        rowset->set_overlapped(false);
        ASSERT_OK(_tablet_mgr->put_txn_log(log));
    }

    // Publish tasks run on a thread pool, so the recorder must be thread-safe.
    std::mutex read_paths_mtx;
    std::vector<std::string> read_paths;
    SyncPoint::GetInstance()->SetCallBack("TabletManager::load_tablet_metadata:path", [&](void* arg) {
        std::lock_guard l(read_paths_mtx);
        read_paths.emplace_back(*static_cast<std::string*>(arg));
    });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp cleanup([]() {
        SyncPoint::GetInstance()->ClearCallBack("TabletManager::load_tablet_metadata:path");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    PublishVersionRequest request;
    request.set_base_version(1);
    request.set_new_version(2);
    request.add_tablet_ids(tablet_a);
    request.add_tablet_ids(tablet_b);
    request.add_txn_ids(txn_id);
    request.set_prefer_shared_initial_metadata(true);

    PublishVersionResponse response;
    _lake_service.publish_version(nullptr, &request, &response, nullptr);
    ASSERT_EQ(0, response.failed_tablets_size()) << response.status().DebugString();
    EXPECT_EQ(0, response.status().status_code()) << response.status().DebugString();

    auto count_ending_with = [&](const std::string& suffix) {
        std::lock_guard l(read_paths_mtx);
        return std::count_if(read_paths.begin(), read_paths.end(), [&](const std::string& path) {
            return path.size() >= suffix.size() &&
                   path.compare(path.size() - suffix.size(), suffix.size(), suffix) == 0;
        });
    };
    // Neither tablet probed its own version-1 key ...
    EXPECT_EQ(0, count_ending_with(lake::tablet_metadata_filename(tablet_a, 1)));
    EXPECT_EQ(0, count_ending_with(lake::tablet_metadata_filename(tablet_b, 1)));
    // ... and the shared object was read from remote storage exactly once for both.
    EXPECT_EQ(1, count_ending_with(lake::tablet_initial_metadata_filename()));

    // Both tablets published under their own ids, not the id stored in the shared object.
    ASSIGN_OR_ABORT(auto meta_a, _tablet_mgr->get_tablet_metadata(tablet_a, 2));
    EXPECT_EQ(tablet_a, meta_a->id());
    ASSIGN_OR_ABORT(auto meta_b, _tablet_mgr->get_tablet_metadata(tablet_b, 2));
    EXPECT_EQ(tablet_b, meta_b->id());
}

} // namespace starrocks
