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

#include "data_workflows/load/tablet_writer/lake_tablets_channel.h"

#include <fmt/format.h>
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <mutex>
#include <set>
#include <thread>

#include "base/bthreads/util.h"
#include "base/testutil/assert.h"
#include "base/testutil/id_generator.h"
#include "base/testutil/scoped_updater.h"
#include "base/testutil/sync_point.h"
#include "base/time/time.h"
#include "base/uid_util.h"
#include "base/utility/defer_op.h"
#include "column/chunk.h"
#include "column/chunk_factory.h"
#include "column/fixed_length_column.h"
#include "column/schema.h"
#include "common/config_ingest_fwd.h"
#include "common/flexible_partial_update.h"
#include "common/logging.h"
#include "common/runtime_profile.h"
#include "common/util/debug_util.h"
#ifdef USE_STAROS
#include "compute_env/staros/staros_worker.h"
#include "compute_env/staros/staros_worker_runtime.h"
#endif
#include "data_workflows/load/tablet_writer/load_channel.h"
#include "data_workflows/load/tablet_writer/load_channel_mgr.h"
#include "fs/fs_factory.h"
#include "fs/fs_util.h"
#include "gen_cpp/internal_service.pb.h"
#include "platform/platform_env.h"
#include "runtime/mem_tracker.h"
#include "runtime/runtime_env.h"
#include "runtime/runtime_metrics.h"
#include "runtime/serde/protobuf_chunk_serde.h"
#include "storage/chunk_helper.h"
#include "storage/lake/async_delta_writer.h"
#include "storage/lake/fixed_location_provider.h"
#include "storage/lake/join_path.h"
#include "storage/lake/metacache.h"
#include "storage/lake/primary_key_manager.h"
#include "storage/lake/tablet_manager.h"
#include "storage/lake/test_util.h"
#include "storage/lake/txn_log.h"
#include "storage/lake/vacuum.h"
#include "storage/rowset/segment.h"
#include "storage/rowset/segment_options.h"
#include "storage/tablet_schema.h"

namespace starrocks {

// 2 senders, 1 index, each index has 2 partitions, each partition has 2 tablets, each tablet has 2 columns
// partition id: 10, 11
// tablet id: 10086, 10087, 10088, 10089
class LakeTabletsChannelTestBase : public testing::Test {
public:
    LakeTabletsChannelTestBase(const char* test_directory) : _test_directory(test_directory) {
        _schema_id = next_id();
        _mem_tracker = std::make_unique<MemTracker>(1024 * 1024);
        _root_profile = std::make_unique<RuntimeProfile>("LoadChannel");
        _location_provider = std::make_unique<lake::FixedLocationProvider>(_test_directory);
        _primary_key_manager = std::make_unique<lake::PrimaryKeyManager>(_location_provider, _mem_tracker.get());
        _tablet_manager = std::make_unique<lake::TabletManager>(_location_provider, _primary_key_manager.get(),
                                                                1024 * 1024, 1024 * 1024);

        _load_channel_mgr =
                std::make_unique<LoadChannelMgr>(_tablet_manager.get(), RuntimeEnv::GetInstance()->diagnose_daemon(),
                                                 PlatformEnv::GetInstance()->brpc_stub_cache());

        auto metadata = new_tablet_metadata(10086);
        _tablet_schema = TabletSchema::create(metadata->schema());
        _schema = std::make_shared<Schema>(ChunkHelper::convert_schema(_tablet_schema));

        // init _open_request
        _open_request.mutable_id()->set_hi(456789);
        _open_request.mutable_id()->set_lo(987654);
        _open_request.set_index_id(kIndexId);
        _open_request.set_txn_id(kTxnId);
        _open_request.set_num_senders(2);
        _open_request.set_need_gen_rollup(false);
        _open_request.set_load_channel_timeout_s(10);
        _open_request.set_is_vectorized(true);

        _open_request.mutable_schema()->set_db_id(100);
        _open_request.mutable_schema()->set_table_id(101);
        _open_request.mutable_schema()->set_version(1);
        auto index = _open_request.mutable_schema()->add_indexes();
        index->set_id(kIndexId);
        index->set_schema_hash(0);
        index->set_schema_id(_schema_id);
        for (int i = 0, sz = metadata->schema().column_size(); i < sz; i++) {
            auto slot = _open_request.mutable_schema()->add_slot_descs();
            slot->set_id(i);
            slot->set_byte_offset(i * sizeof(int) /*unused*/);
            slot->set_col_name(metadata->schema().column(i).name() /*unused*/);
            slot->set_slot_idx(i);
            slot->set_is_materialized(true);
            slot->mutable_slot_type()->add_types()->mutable_scalar_type()->set_type(TYPE_INT);

            index->add_columns(metadata->schema().column(i).name());
        }
        _open_request.mutable_schema()->mutable_tuple_desc()->set_id(1);
        _open_request.mutable_schema()->mutable_tuple_desc()->set_byte_size(8 /*unused*/);
        _open_request.mutable_schema()->mutable_tuple_desc()->set_num_null_bytes(0 /*unused*/);
        _open_request.mutable_schema()->mutable_tuple_desc()->set_table_id(10 /*unused*/);

        _schema_param.reset(new OlapTableSchemaParam());
        _schema_param->init(_open_request.schema());

        // partition 10 tablet 10086
        auto tablet0 = _open_request.add_tablets();
        tablet0->set_partition_id(10);
        tablet0->set_tablet_id(10086);
        // partition 10 tablet 10087
        auto tablet1 = _open_request.add_tablets();
        tablet1->set_partition_id(10);
        tablet1->set_tablet_id(10087);
        // partition 11 tablet 10088
        auto tablet2 = _open_request.add_tablets();
        tablet2->set_partition_id(11);
        tablet2->set_tablet_id(10088);
        // partition 11 tablet 10089
        auto tablet3 = _open_request.add_tablets();
        tablet3->set_partition_id(11);
        tablet3->set_tablet_id(10089);
    }

    std::unique_ptr<TabletMetadata> new_tablet_metadata(int64_t tablet_id) {
        auto metadata = std::make_unique<TabletMetadata>();
        metadata->set_id(tablet_id);
        metadata->set_version(1);
        //
        //  | column | type | KEY | NULL |
        //  +--------+------+-----+------+
        //  |   c0   |  INT | YES |  NO  |
        //  |   c1   |  INT | NO  |  NO  |
        auto schema = metadata->mutable_schema();
        schema->set_id(_schema_id);
        schema->set_num_short_key_columns(1);
        schema->set_keys_type(DUP_KEYS);
        schema->set_num_rows_per_row_block(65535);
        auto c0 = schema->add_column();
        {
            c0->set_unique_id(0);
            c0->set_name("c0");
            c0->set_type("INT");
            c0->set_is_key(true);
            c0->set_is_nullable(false);
        }
        auto c1 = schema->add_column();
        {
            c1->set_unique_id(1);
            c1->set_name("c1");
            c1->set_type("INT");
            c1->set_is_key(false);
            c1->set_is_nullable(false);
        }

        return metadata;
    }

    Chunk generate_data(int64_t chunk_size) {
        std::vector<int> v0(chunk_size);
        std::vector<int> v1(chunk_size);
        for (int i = 0; i < chunk_size; i++) {
            v0[i] = i;
        }
        auto c0 = Int32Column::create();
        auto c1 = Int32Column::create();
        c0->append_numbers(v0.data(), v0.size() * sizeof(int));
        c1->append_numbers(v1.data(), v1.size() * sizeof(int));
        Chunk chunk({std::move(c0), std::move(c1)}, _schema);
        chunk.set_slot_id_to_index(0, 0);
        chunk.set_slot_id_to_index(1, 1);
        return chunk;
    }

    template <class Iterator, class T>
    static bool contains(const Iterator& begin, const Iterator& end, T element) {
        return std::find(begin, end, element) != end;
    }

    template <class Container, class T>
    static bool contains(const Container& container, T element) {
        return contains(container.begin(), container.end(), element);
    }

protected:
    void SetUp() override {
        (void)fs::remove_all(_test_directory);
        CHECK_OK(fs::create_directories(lake::join_path(_test_directory, lake::kSegmentDirectoryName)));
        CHECK_OK(fs::create_directories(lake::join_path(_test_directory, lake::kMetadataDirectoryName)));
        CHECK_OK(fs::create_directories(lake::join_path(_test_directory, lake::kTxnLogDirectoryName)));

        CHECK_OK(_tablet_manager->put_tablet_metadata(*new_tablet_metadata(10086)));
        CHECK_OK(_tablet_manager->put_tablet_metadata(*new_tablet_metadata(10087)));
        CHECK_OK(_tablet_manager->put_tablet_metadata(*new_tablet_metadata(10088)));
        CHECK_OK(_tablet_manager->put_tablet_metadata(*new_tablet_metadata(10089)));

        auto load_mem_tracker = std::make_unique<MemTracker>(-1, "", _mem_tracker.get());
        _load_channel = std::make_shared<LoadChannel>(
                _load_channel_mgr.get(), _tablet_manager.get(), RuntimeEnv::GetInstance()->diagnose_daemon(),
                PlatformEnv::GetInstance()->brpc_stub_cache(), UniqueId::gen_uid(), next_id(), string(), 1000,
                std::move(load_mem_tracker));
        TabletsChannelKey key{UniqueId::gen_uid().to_proto(), 0, kIndexId};
        _tablets_channel = new_lake_tablets_channel(_load_channel.get(), _tablet_manager.get(), key,
                                                    _load_channel->mem_tracker(), _root_profile.get());
    }

    void TearDown() override {
        _tablets_channel.reset();
        _load_channel.reset();
        (void)fs::remove_all(_test_directory);
        _tablet_manager->prune_metacache();
    }

    ChunkUniquePtr read_segment(int64_t tablet_id, const std::string& filename) {
        // Check segment file
        ASSIGN_OR_ABORT(auto fs, FileSystemFactory::CreateSharedFromString(_test_directory));
        auto path = _location_provider->segment_location(tablet_id, filename);
        std::cerr << path << '\n';

        ASSIGN_OR_ABORT(auto seg, Segment::open(fs, FileInfo{path}, 0, _tablet_schema));

        OlapReaderStatistics statistics;
        SegmentReadOptions opts;
        opts.fs = fs;
        opts.tablet_id = tablet_id;
        opts.stats = &statistics;
        opts.chunk_size = 1024;

        ASSIGN_OR_ABORT(auto seg_iter, seg->new_iterator(*_schema, opts));
        auto read_chunk_ptr = ChunkFactory::new_chunk(*_schema, 1024);
        while (true) {
            auto tmp_chunk = ChunkFactory::new_chunk(*_schema, 1024);
            auto st = seg_iter->get_next(tmp_chunk.get());
            if (st.is_end_of_file()) {
                break;
            }
            CHECK_OK(st);
            read_chunk_ptr->append(*tmp_chunk);
        }
        seg_iter->close();
        return read_chunk_ptr;
    }

    static constexpr int kIndexId = 1;
    static constexpr int64_t kTxnId = 12345;

    const char* const _test_directory;
    int64_t _schema_id;
    std::unique_ptr<MemTracker> _mem_tracker;
    std::unique_ptr<RuntimeProfile> _root_profile;
    std::shared_ptr<lake::FixedLocationProvider> _location_provider;
    std::unique_ptr<lake::PrimaryKeyManager> _primary_key_manager;
    std::unique_ptr<lake::TabletManager> _tablet_manager;
    std::unique_ptr<LoadChannelMgr> _load_channel_mgr;
    std::shared_ptr<TabletSchema> _tablet_schema;
    std::shared_ptr<Schema> _schema;
    std::shared_ptr<OlapTableSchemaParam> _schema_param;
    PTabletWriterOpenRequest _open_request;
    PTabletWriterOpenResult _open_response;

    std::shared_ptr<LoadChannel> _load_channel;
    std::shared_ptr<TabletsChannel> _tablets_channel;
};

class LakeTabletsChannelTest : public LakeTabletsChannelTestBase {
public:
    LakeTabletsChannelTest() : LakeTabletsChannelTestBase("test_lake_tablets_channel") {}
};

TEST_F(LakeTabletsChannelTest, test_simple_write) {
    auto open_request = _open_request;
    open_request.set_num_senders(1);

    ASSERT_OK(_tablets_channel->open(open_request, &_open_response, _schema_param, false));

    constexpr int kChunkSize = 128;
    constexpr int kChunkSizePerTablet = kChunkSize / 4;
    auto chunk = generate_data(kChunkSize);

    PTabletWriterAddChunkRequest add_chunk_request;
    PTabletWriterAddBatchResult add_chunk_response;
    add_chunk_request.set_index_id(kIndexId);
    add_chunk_request.set_sender_id(0);
    add_chunk_request.set_eos(false);
    add_chunk_request.set_packet_seq(0);
    add_chunk_request.set_timeout_ms(60000);

    for (int i = 0; i < kChunkSize; i++) {
        int64_t tablet_id = 10086 + (i / kChunkSizePerTablet);
        add_chunk_request.add_tablet_ids(tablet_id);
        add_chunk_request.add_partition_ids(tablet_id < 10088 ? 10 : 11);
    }

    bool close_channel;
    ASSIGN_OR_ABORT(auto chunk_pb, serde::ProtobufChunkSerde::serialize(chunk));
    add_chunk_request.mutable_chunk()->Swap(&chunk_pb);

    _tablets_channel->add_chunk(&chunk, add_chunk_request, &add_chunk_response, &close_channel);
    ASSERT_TRUE(add_chunk_response.status().status_code() == TStatusCode::OK);
    ASSERT_FALSE(close_channel);

    // Duplicated request, should be ignored.
    _tablets_channel->add_chunk(&chunk, add_chunk_request, &add_chunk_response, &close_channel);
    ASSERT_TRUE(add_chunk_response.status().status_code() == TStatusCode::OK);
    ASSERT_FALSE(close_channel);

    // Out-of-order request, should return error.
    add_chunk_request.set_packet_seq(10);
    _tablets_channel->add_chunk(&chunk, add_chunk_request, &add_chunk_response, &close_channel);
    ASSERT_TRUE(add_chunk_response.status().status_code() != TStatusCode::OK);
    ASSERT_FALSE(close_channel);

    // No packet_seq
    add_chunk_request.clear_packet_seq();
    _tablets_channel->add_chunk(&chunk, add_chunk_request, &add_chunk_response, &close_channel);
    ASSERT_TRUE(add_chunk_response.status().status_code() != TStatusCode::OK);
    ASSERT_FALSE(close_channel);

    // No sender_id
    add_chunk_request.set_packet_seq(1);
    add_chunk_request.clear_sender_id();
    _tablets_channel->add_chunk(&chunk, add_chunk_request, &add_chunk_response, &close_channel);
    ASSERT_TRUE(add_chunk_response.status().status_code() != TStatusCode::OK);
    ASSERT_FALSE(close_channel);

    // sender_id < 0
    add_chunk_request.set_sender_id(-1);
    _tablets_channel->add_chunk(&chunk, add_chunk_request, &add_chunk_response, &close_channel);
    ASSERT_TRUE(add_chunk_response.status().status_code() != TStatusCode::OK);
    ASSERT_FALSE(close_channel);

    // sender_id too large
    add_chunk_request.set_sender_id(1);
    _tablets_channel->add_chunk(&chunk, add_chunk_request, &add_chunk_response, &close_channel);
    ASSERT_TRUE(add_chunk_response.status().status_code() != TStatusCode::OK);
    ASSERT_FALSE(close_channel);

    // no chunk and no eos
    add_chunk_request.set_sender_id(0);
    add_chunk_request.clear_chunk();
    _tablets_channel->add_chunk(nullptr, add_chunk_request, &add_chunk_response, &close_channel);
    ASSERT_TRUE(add_chunk_response.status().status_code() != TStatusCode::OK);
    ASSERT_FALSE(close_channel);

    PTabletWriterAddChunkRequest finish_request;
    PTabletWriterAddBatchResult finish_response;
    finish_request.set_index_id(kIndexId);
    finish_request.set_sender_id(0);
    finish_request.set_eos(true);
    finish_request.set_packet_seq(1);
    finish_request.set_timeout_ms(60000);
    finish_request.add_partition_ids(10);
    finish_request.add_partition_ids(11);

    config::stale_memtable_flush_time_sec = 30;
    _tablets_channel->add_chunk(nullptr, finish_request, &finish_response, &close_channel);
    config::stale_memtable_flush_time_sec = 0;
    ASSERT_EQ(TStatusCode::OK, finish_response.status().status_code());
    ASSERT_EQ(4, finish_response.tablet_vec_size());
    ASSERT_TRUE(close_channel);

    std::vector<int64_t> finished_tablets;
    for (auto& info : finish_response.tablet_vec()) {
        finished_tablets.emplace_back(info.tablet_id());
    }
    std::sort(finished_tablets.begin(), finished_tablets.end());
    ASSERT_EQ(10086, finished_tablets[0]);
    ASSERT_EQ(10087, finished_tablets[1]);
    ASSERT_EQ(10088, finished_tablets[2]);
    ASSERT_EQ(10089, finished_tablets[3]);

    for (auto tablet_id : finished_tablets) {
        ASSIGN_OR_ABORT(auto tablet, _tablet_manager->get_tablet(tablet_id));
        ASSIGN_OR_ABORT(auto txnlog, tablet.get_txn_log(kTxnId));
        ASSERT_EQ(1, txnlog->op_write().rowset().segment_metas_size());
        auto tmp_chunk = read_segment(tablet_id, txnlog->op_write().rowset().segment_metas(0).filename());
        ASSERT_EQ(kChunkSizePerTablet, tmp_chunk->num_rows());
    }

    // Duplicated eos request should return error
    _tablets_channel->add_chunk(nullptr, finish_request, &finish_response, &close_channel);
    ASSERT_EQ(TStatusCode::DUPLICATE_RPC_INVOCATION, finish_response.status().status_code());
    ASSERT_FALSE(close_channel);
}

// Verify that timing fields in the response are accumulated, not overwritten, when one response
// object is reused across multiple successful add_chunk() calls (the repeated-chunk RPC path that
// LoadChannel::add_chunks drives for enable_load_colocate_mv).
TEST_F(LakeTabletsChannelTest, test_add_chunk_accumulates_stats) {
    auto open_request = _open_request;
    open_request.set_num_senders(1);
    ASSERT_OK(_tablets_channel->open(open_request, &_open_response, _schema_param, false));

    constexpr int kChunkSize = 128;
    constexpr int kChunkSizePerTablet = kChunkSize / 4;
    auto chunk = generate_data(kChunkSize);

    PTabletWriterAddChunkRequest add_chunk_request;
    add_chunk_request.set_index_id(kIndexId);
    add_chunk_request.set_sender_id(0);
    add_chunk_request.set_eos(false);
    add_chunk_request.set_packet_seq(0);
    add_chunk_request.set_timeout_ms(60000);
    for (int i = 0; i < kChunkSize; i++) {
        int64_t tablet_id = 10086 + (i / kChunkSizePerTablet);
        add_chunk_request.add_tablet_ids(tablet_id);
        add_chunk_request.add_partition_ids(tablet_id < 10088 ? 10 : 11);
    }
    {
        ASSIGN_OR_ABORT(auto chunk_pb, serde::ProtobufChunkSerde::serialize(chunk));
        add_chunk_request.mutable_chunk()->Swap(&chunk_pb);
    }

    // Reuse a single response across two successful add_chunk() calls.
    PTabletWriterAddBatchResult response;
    bool close_channel = false;

    _tablets_channel->add_chunk(&chunk, add_chunk_request, &response, &close_channel);
    ASSERT_EQ(TStatusCode::OK, response.status().status_code());
    ASSERT_TRUE(response.has_execution_time_us());
    ASSERT_TRUE(response.has_wait_writer_time_us());
    int64_t exec_after_first = response.execution_time_us();
    int64_t writer_after_first = response.wait_writer_time_us();

    // Second in-order call reuses `response`, so it enters the has_execution_time_us() accumulate
    // branch. The accumulated values must not drop below the first call's.
    add_chunk_request.set_packet_seq(1);
    {
        ASSIGN_OR_ABORT(auto chunk_pb, serde::ProtobufChunkSerde::serialize(chunk));
        add_chunk_request.mutable_chunk()->Swap(&chunk_pb);
    }
    _tablets_channel->add_chunk(&chunk, add_chunk_request, &response, &close_channel);
    ASSERT_EQ(TStatusCode::OK, response.status().status_code());
    ASSERT_GE(response.execution_time_us(), exec_after_first);
    ASSERT_GE(response.wait_writer_time_us(), writer_after_first);
}

TEST_F(LakeTabletsChannelTest, test_write_partial_partition) {
    auto open_request = _open_request;
    open_request.set_num_senders(1);

    ASSERT_OK(_tablets_channel->open(open_request, &_open_response, _schema_param, false));

    constexpr int kChunkSize = 128;
    constexpr int kChunkSizePerTablet = kChunkSize / 2;
    auto chunk = generate_data(kChunkSize);

    PTabletWriterAddChunkRequest add_chunk_request;
    PTabletWriterAddBatchResult add_chunk_response;
    add_chunk_request.set_index_id(kIndexId);
    add_chunk_request.set_sender_id(0);
    add_chunk_request.set_eos(false);
    add_chunk_request.set_packet_seq(0);
    add_chunk_request.set_timeout_ms(60000);

    for (int i = 0; i < kChunkSize; i++) {
        int64_t tablet_id = 10086 + (i / kChunkSizePerTablet);
        add_chunk_request.add_tablet_ids(tablet_id);
        add_chunk_request.add_partition_ids(tablet_id < 10088 ? 10 : 11);
    }

    ASSIGN_OR_ABORT(auto chunk_pb, serde::ProtobufChunkSerde::serialize(chunk));
    add_chunk_request.mutable_chunk()->Swap(&chunk_pb);

    bool close_channel;
    _tablets_channel->add_chunk(&chunk, add_chunk_request, &add_chunk_response, &close_channel);
    ASSERT_TRUE(add_chunk_response.status().status_code() == TStatusCode::OK);
    ASSERT_FALSE(close_channel);

    PTabletWriterAddChunkRequest finish_request;
    PTabletWriterAddBatchResult finish_response;
    finish_request.set_index_id(kIndexId);
    finish_request.set_sender_id(0);
    finish_request.set_eos(true);
    finish_request.set_packet_seq(1);
    finish_request.set_timeout_ms(60000);
    // Does not contain partition 11
    finish_request.add_partition_ids(10);

    _tablets_channel->add_chunk(nullptr, finish_request, &finish_response, &close_channel);
    ASSERT_TRUE(finish_response.status().status_code() == TStatusCode::OK);
    ASSERT_EQ(2, finish_response.tablet_vec_size());
    ASSERT_TRUE(close_channel);

    std::vector<int64_t> finished_tablets;
    for (auto& info : finish_response.tablet_vec()) {
        finished_tablets.emplace_back(info.tablet_id());
    }
    std::sort(finished_tablets.begin(), finished_tablets.end());
    ASSERT_EQ(10086, finished_tablets[0]);
    ASSERT_EQ(10087, finished_tablets[1]);

    for (auto tablet_id : finished_tablets) {
        ASSIGN_OR_ABORT(auto tablet, _tablet_manager->get_tablet(tablet_id));
        ASSIGN_OR_ABORT(auto txnlog, tablet.get_txn_log(kTxnId));
        ASSERT_EQ(1, txnlog->op_write().rowset().segment_metas_size());
        auto tmp_chunk = read_segment(tablet_id, txnlog->op_write().rowset().segment_metas(0).filename());
        ASSERT_EQ(kChunkSizePerTablet, tmp_chunk->num_rows());
    }
}

TEST_F(LakeTabletsChannelTest, test_write_bundling_file) {
    auto open_request = _open_request;
    open_request.set_num_senders(1);
    open_request.mutable_lake_tablet_params()->set_enable_data_file_bundling(true);
    DeferOp defer([&]() { open_request.mutable_lake_tablet_params()->set_enable_data_file_bundling(false); });

    ASSERT_OK(_tablets_channel->open(open_request, &_open_response, _schema_param, false));

    constexpr int kChunkSize = 128;
    constexpr int kChunkSizePerTablet = kChunkSize / 4;
    auto chunk = generate_data(kChunkSize);

    PTabletWriterAddChunkRequest add_chunk_request;
    PTabletWriterAddBatchResult add_chunk_response;
    add_chunk_request.set_index_id(kIndexId);
    add_chunk_request.set_sender_id(0);
    add_chunk_request.set_eos(false);
    add_chunk_request.set_packet_seq(0);
    add_chunk_request.set_timeout_ms(60000);

    for (int i = 0; i < kChunkSize; i++) {
        int64_t tablet_id = 10086 + (i / kChunkSizePerTablet);
        add_chunk_request.add_tablet_ids(tablet_id);
        add_chunk_request.add_partition_ids(tablet_id < 10088 ? 10 : 11);
    }

    ASSIGN_OR_ABORT(auto chunk_pb, serde::ProtobufChunkSerde::serialize(chunk));
    add_chunk_request.mutable_chunk()->Swap(&chunk_pb);

    bool close_channel;
    _tablets_channel->add_chunk(&chunk, add_chunk_request, &add_chunk_response, &close_channel);
    ASSERT_TRUE(add_chunk_response.status().status_code() == TStatusCode::OK);
    ASSERT_FALSE(close_channel);

    PTabletWriterAddChunkRequest finish_request;
    PTabletWriterAddBatchResult finish_response;
    finish_request.set_index_id(kIndexId);
    finish_request.set_sender_id(0);
    finish_request.set_eos(true);
    finish_request.set_packet_seq(1);
    finish_request.set_timeout_ms(60000);
    finish_request.add_partition_ids(10);
    finish_request.add_partition_ids(11);

    _tablets_channel->add_chunk(nullptr, finish_request, &finish_response, &close_channel);
    ASSERT_TRUE(finish_response.status().status_code() == TStatusCode::OK);
    ASSERT_EQ(4, finish_response.tablet_vec_size());
    ASSERT_TRUE(close_channel);

    std::vector<int64_t> finished_tablets;
    for (auto& info : finish_response.tablet_vec()) {
        finished_tablets.emplace_back(info.tablet_id());
    }
    std::sort(finished_tablets.begin(), finished_tablets.end());
    ASSERT_EQ(10086, finished_tablets[0]);
    ASSERT_EQ(10087, finished_tablets[1]);
    ASSERT_EQ(10088, finished_tablets[2]);
    ASSERT_EQ(10089, finished_tablets[3]);

    for (auto tablet_id : finished_tablets) {
        ASSIGN_OR_ABORT(auto tablet, _tablet_manager->get_tablet(tablet_id));
        ASSIGN_OR_ABORT(auto txnlog, tablet.get_txn_log(kTxnId));
        ASSERT_EQ(1, txnlog->op_write().rowset().segment_metas_size());
        int bundle_file_offset_count = 0;
        for (const auto& sm : txnlog->op_write().rowset().segment_metas()) {
            if (sm.has_bundle_file_offset()) {
                bundle_file_offset_count++;
            }
        }
        ASSERT_EQ(1, bundle_file_offset_count);
    }
}

TEST_F(LakeTabletsChannelTest, test_adaptive_load_spill_merge) {
    lake::ConfigResetGuard<int64_t> max_merge_guard(&config::load_spill_max_merge_bytes, 1L << 30);
    // Every write fills a memtable, so the load spills instead of writing its only memtable directly.
    lake::ConfigResetGuard<int64_t> write_buffer_guard(&config::write_buffer_size, 1);

    std::mutex mutex;
    std::set<size_t> target_bytes;
    SyncPoint::GetInstance()->SetCallBack("LoadSpillPipelineMergeIterator::target_bytes", [&](void* arg) {
        std::lock_guard<std::mutex> l(mutex);
        target_bytes.insert(*static_cast<size_t*>(arg));
    });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("LoadSpillPipelineMergeIterator::target_bytes");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    constexpr int kChunkSize = 128;
    constexpr int kChunkSizePerTablet = kChunkSize / 4;
    for (bool adaptive : {false, true}) {
        auto open_request = _open_request;
        open_request.set_num_senders(1);
        if (adaptive) {
            auto* adaptive_merge = open_request.mutable_lake_tablet_params()->mutable_adaptive_load_spill_merge();
            adaptive_merge->set_min_bytes(128L << 20);
            adaptive_merge->set_tasks(8);
        }
        TabletsChannelKey key{UniqueId::gen_uid().to_proto(), 0, kIndexId};
        auto tablets_channel = new_lake_tablets_channel(_load_channel.get(), _tablet_manager.get(), key,
                                                        _load_channel->mem_tracker(), _root_profile.get());
        ASSERT_OK(tablets_channel->open(open_request, &_open_response, _schema_param, false));

        auto chunk = generate_data(kChunkSize);
        PTabletWriterAddChunkRequest request;
        PTabletWriterAddBatchResult response;
        request.set_index_id(kIndexId);
        request.set_sender_id(0);
        request.set_eos(true);
        request.set_packet_seq(0);
        request.set_timeout_ms(60000);
        for (int i = 0; i < kChunkSize; i++) {
            int64_t tablet_id = 10086 + (i / kChunkSizePerTablet);
            request.add_tablet_ids(tablet_id);
            request.add_partition_ids(tablet_id < 10088 ? 10 : 11);
        }
        ASSIGN_OR_ABORT(auto chunk_pb, serde::ProtobufChunkSerde::serialize(chunk));
        request.mutable_chunk()->Swap(&chunk_pb);

        bool close_channel;
        target_bytes.clear();
        tablets_channel->add_chunk(&chunk, request, &response, &close_channel);
        ASSERT_EQ(TStatusCode::OK, response.status().status_code());
        ASSERT_EQ(4, response.tablet_vec_size());
        EXPECT_EQ(std::set<size_t>{adaptive ? 128UL << 20 : 1UL << 30}, target_bytes);
    }
}

// With a sort key that differs from the primary key, the spill leaves outdated rows of a key in a segment for the
// publish to delete, which an older node does not do. So the writers spill only when the version that FE says all alive
// nodes run is the one of this node. Otherwise every flush writes a segment of its own.
TEST_F(LakeTabletsChannelTest, test_separate_sort_key_spill_needs_common_node_version) {
    // Every write fills a memtable, so the two writes below are two flushes.
    lake::ConfigResetGuard<int64_t> write_buffer_guard(&config::write_buffer_size, 1);
    for (int64_t tablet_id : {10086, 10087, 10088, 10089}) {
        auto metadata = new_tablet_metadata(tablet_id);
        auto* schema = metadata->mutable_schema();
        schema->set_keys_type(PRIMARY_KEYS);
        // A table with a single INT key takes the spill with this encoding only.
        schema->set_primary_key_encoding_type(PrimaryKeyEncodingTypePB::PK_ENCODING_TYPE_V2);
        schema->mutable_column(1)->set_aggregation("REPLACE");
        schema->add_sort_key_idxes(1);
        metadata->set_enable_persistent_index(true);
        metadata->set_persistent_index_type(PersistentIndexTypePB::CLOUD_NATIVE);
        ASSERT_OK(_tablet_manager->put_tablet_metadata(*metadata));
    }

    constexpr int kNumKeys = 10;
    const std::vector<std::pair<std::string, bool>> cases = {
            {"", false}, {"another-version", false}, {get_short_version(), true}};
    for (const auto& [common_node_version, spills] : cases) {
        SCOPED_TRACE("common_node_version: '" + common_node_version + "'");
        const int64_t txn_id = next_id();
        auto open_request = _open_request;
        open_request.set_num_senders(1);
        open_request.set_txn_id(txn_id);
        if (!common_node_version.empty()) {
            open_request.mutable_lake_tablet_params()->set_common_node_version(common_node_version);
        }
        TabletsChannelKey key{UniqueId::gen_uid().to_proto(), 0, kIndexId};
        auto tablets_channel = new_lake_tablets_channel(_load_channel.get(), _tablet_manager.get(), key,
                                                        _load_channel->mem_tracker(), _root_profile.get());
        ASSERT_OK(tablets_channel->open(open_request, &_open_response, _schema_param, false));

        // The same keys twice.
        for (int i = 0; i < 2; i++) {
            auto c0 = Int32Column::create();
            auto c1 = Int32Column::create();
            PTabletWriterAddChunkRequest request;
            for (int k = 0; k < kNumKeys; k++) {
                c0->append(k);
                c1->append(k + i * kNumKeys);
                request.add_tablet_ids(10086);
                request.add_partition_ids(10);
            }
            Chunk chunk({std::move(c0), std::move(c1)}, Chunk::SlotHashMap{{0, 0}, {1, 1}});
            request.set_index_id(kIndexId);
            request.set_sender_id(0);
            request.set_eos(i == 1);
            request.set_packet_seq(i);
            request.set_timeout_ms(60000);
            ASSIGN_OR_ABORT(auto chunk_pb, serde::ProtobufChunkSerde::serialize(chunk));
            request.mutable_chunk()->Swap(&chunk_pb);
            PTabletWriterAddBatchResult response;
            bool close_channel = false;
            tablets_channel->add_chunk(&chunk, request, &response, &close_channel);
            ASSERT_EQ(TStatusCode::OK, response.status().status_code()) << response.status().DebugString();
        }

        ASSIGN_OR_ABORT(auto txn_log, _tablet_manager->get_txn_log(10086, txn_id));
        const auto& op_write = txn_log->op_write();
        EXPECT_EQ(2 * kNumKeys, op_write.rowset().num_rows());
        EXPECT_EQ(spills ? 1 : 2, op_write.rowset().segment_metas_size());
        EXPECT_EQ(spills ? 1 : 0, op_write.ssts_size());
        EXPECT_EQ(spills ? 1 : 0, op_write.seg_delvecs_size());
    }
}

TEST_F(LakeTabletsChannelTest, test_write_concurrently) {
    ASSERT_OK(_tablets_channel->open(_open_request, &_open_response, _schema_param, false));

    constexpr int kChunkSize = 128;
    constexpr int kChunkSizePerTablet = kChunkSize / 4;
    constexpr int kNumSenders = 2;
    constexpr int kLookCount = 10;
    constexpr int kSegmentRows = kChunkSizePerTablet * kNumSenders * kLookCount;
    auto chunk = generate_data(kChunkSize);

    std::atomic<bool> started{false};
    std::atomic<int32_t> close_channel_count{0};

    auto do_write = [&](int sender_id) {
        while (!started) {
        }
        bool close_channel;
        for (int i = 0; i < kLookCount; i++) {
            PTabletWriterAddChunkRequest add_chunk_request;
            PTabletWriterAddBatchResult add_chunk_response;
            add_chunk_request.set_index_id(kIndexId);
            add_chunk_request.set_sender_id(sender_id);
            add_chunk_request.set_eos(false);
            add_chunk_request.set_packet_seq(i);
            add_chunk_request.set_timeout_ms(60000);

            for (int j = 0; j < kChunkSize; j++) {
                int64_t tablet_id = 10086 + (j / kChunkSizePerTablet);
                add_chunk_request.add_tablet_ids(tablet_id);
                add_chunk_request.add_partition_ids(tablet_id < 10088 ? 10 : 11);
            }

            ASSIGN_OR_ABORT(auto chunk_pb, serde::ProtobufChunkSerde::serialize(chunk));
            add_chunk_request.mutable_chunk()->Swap(&chunk_pb);

            _tablets_channel->add_chunk(&chunk, add_chunk_request, &add_chunk_response, &close_channel);
            ASSERT_TRUE(add_chunk_response.status().status_code() == TStatusCode::OK);
            ASSERT_FALSE(close_channel);
        }

        PTabletWriterAddChunkRequest finish_request;
        PTabletWriterAddBatchResult finish_response;
        finish_request.set_index_id(kIndexId);
        finish_request.set_sender_id(sender_id);
        finish_request.set_eos(true);
        finish_request.set_packet_seq(kLookCount);
        finish_request.set_timeout_ms(60000);
        finish_request.add_partition_ids(10);
        finish_request.add_partition_ids(11);

        _tablets_channel->add_chunk(nullptr, finish_request, &finish_response, &close_channel);
        ASSERT_TRUE(finish_response.status().status_code() == TStatusCode::OK);
        if (close_channel) {
            close_channel_count.fetch_add(1);
        }
    };

    auto t0 = std::thread([&]() { do_write(0); });
    auto t1 = std::thread([&]() { do_write(1); });
    started = true;
    t0.join();
    t1.join();

    for (auto tablet_id : std::vector<int64_t>{10086, 10087, 10088, 10089}) {
        ASSIGN_OR_ABORT(auto tablet, _tablet_manager->get_tablet(tablet_id));
        ASSIGN_OR_ABORT(auto txnlog, tablet.get_txn_log(kTxnId));
        ASSERT_EQ(1, txnlog->op_write().rowset().segment_metas_size());
        auto tmp_chunk = read_segment(tablet_id, txnlog->op_write().rowset().segment_metas(0).filename());
        ASSERT_EQ(kSegmentRows, tmp_chunk->num_rows());
    }
    ASSERT_EQ(1, close_channel_count.load());
}

TEST_F(LakeTabletsChannelTest, DISABLED_test_abort) {
    auto open_request = _open_request;
    open_request.set_num_senders(1);

    ASSERT_OK(_tablets_channel->open(open_request, &_open_response, _schema_param, false));

    constexpr int kChunkSize = 128;
    constexpr int kChunkSizePerTablet = kChunkSize / 4;
    auto chunk = generate_data(kChunkSize);
    std::atomic<int> write_count{0};
    std::atomic<bool> stopped{false};
    auto t0 = std::thread([&]() {
        int64_t packet_seq = 0;
        bool close_channel;
        while (true) {
            PTabletWriterAddChunkRequest add_chunk_request;
            PTabletWriterAddBatchResult add_chunk_response;
            add_chunk_request.set_index_id(kIndexId);
            add_chunk_request.set_sender_id(0);
            add_chunk_request.set_eos(false);
            add_chunk_request.set_packet_seq(packet_seq++);
            add_chunk_request.set_timeout_ms(60000);

            for (int i = 0; i < kChunkSize; i++) {
                int64_t tablet_id = 10086 + (i / kChunkSizePerTablet);
                add_chunk_request.add_tablet_ids(tablet_id);
                add_chunk_request.add_partition_ids(tablet_id < 10088 ? 10 : 11);
            }

            ASSIGN_OR_ABORT(auto chunk_pb, serde::ProtobufChunkSerde::serialize(chunk));
            add_chunk_request.mutable_chunk()->Swap(&chunk_pb);

            _tablets_channel->add_chunk(&chunk, add_chunk_request, &add_chunk_response, &close_channel);
            ASSERT_FALSE(close_channel);
            if (add_chunk_response.status().status_code() != TStatusCode::OK) {
                break;
            }
            write_count.fetch_add(1);
        }
        PTabletWriterAddChunkRequest finish_request;
        PTabletWriterAddBatchResult finish_response;
        finish_request.set_index_id(kIndexId);
        finish_request.set_sender_id(0);
        finish_request.set_eos(true);
        finish_request.set_packet_seq(packet_seq++);
        finish_request.add_partition_ids(10);
        finish_request.add_partition_ids(11);
        finish_request.set_timeout_ms(60000);
        _tablets_channel->add_chunk(nullptr, finish_request, &finish_response, &close_channel);
        ASSERT_NE(TStatusCode::OK, finish_response.status().status_code());
        ASSERT_TRUE(close_channel);
        stopped.store(true);
    });

    while (write_count.load() < 5 && !stopped.load()) {
        std::this_thread::yield();
    }
    ASSERT_FALSE(stopped.load());
    ASSERT_GT(write_count.load(), 0);
    _tablets_channel->abort();

    t0.join();

    ASSERT_TRUE(_tablet_manager->get_tablet(10086)->get_txn_log(kTxnId).status().is_not_found());
    ASSERT_TRUE(_tablet_manager->get_tablet(10087)->get_txn_log(kTxnId).status().is_not_found());
    ASSERT_TRUE(_tablet_manager->get_tablet(10088)->get_txn_log(kTxnId).status().is_not_found());
    ASSERT_TRUE(_tablet_manager->get_tablet(10089)->get_txn_log(kTxnId).status().is_not_found());
}

TEST_F(LakeTabletsChannelTest, test_write_failed) {
    auto open_request = _open_request;
    open_request.set_num_senders(1);

    ASSERT_OK(_tablets_channel->open(open_request, &_open_response, _schema_param, false));

    constexpr int kChunkSize = 128;
    constexpr int kChunkSizePerTablet = kChunkSize / 4;
    auto chunk = generate_data(kChunkSize);
    PTabletWriterAddChunkRequest add_chunk_request;
    PTabletWriterAddBatchResult add_chunk_response;
    add_chunk_request.set_index_id(kIndexId);
    add_chunk_request.set_sender_id(0);
    add_chunk_request.set_eos(false);
    add_chunk_request.set_packet_seq(0);
    add_chunk_request.set_timeout_ms(60000);
    for (int i = 0; i < kChunkSize; i++) {
        int64_t tablet_id = 10086 + (i / kChunkSizePerTablet);
        add_chunk_request.add_tablet_ids(tablet_id);
        add_chunk_request.add_partition_ids(tablet_id < 10088 ? 10 : 11);
    }

    ASSIGN_OR_ABORT(auto chunk_pb, serde::ProtobufChunkSerde::serialize(chunk));
    add_chunk_request.mutable_chunk()->Swap(&chunk_pb);

    {
        DeleteTabletRequest request;
        DeleteTabletResponse response;
        request.add_tablet_ids(10089);
        lake::delete_tablets(_tablet_manager.get(), request, &response);

        _tablet_manager->prune_metacache();
    }

    bool close_channel;
    _tablets_channel->add_chunk(&chunk, add_chunk_request, &add_chunk_response, &close_channel);
    ASSERT_NE(TStatusCode::OK, add_chunk_response.status().status_code());
    ASSERT_FALSE(close_channel);

    _tablets_channel->cancel("write failed");

    ASSERT_FALSE(fs::path_exist(_tablet_manager->txn_log_location(10086, kTxnId)));
    ASSERT_FALSE(fs::path_exist(_tablet_manager->txn_log_location(10087, kTxnId)));
    ASSERT_FALSE(fs::path_exist(_tablet_manager->txn_log_location(10088, kTxnId)));
}

TEST_F(LakeTabletsChannelTest, test_cancel_with_reason) {
    auto open_request = _open_request;
    open_request.set_num_senders(1);

    ASSERT_OK(_tablets_channel->open(open_request, &_open_response, _schema_param, false));

    constexpr int kChunkSize = 128;
    constexpr int kChunkSizePerTablet = kChunkSize / 4;
    auto chunk = generate_data(kChunkSize);

    // First write should succeed
    PTabletWriterAddChunkRequest add_chunk_request;
    PTabletWriterAddBatchResult add_chunk_response;
    add_chunk_request.set_index_id(kIndexId);
    add_chunk_request.set_sender_id(0);
    add_chunk_request.set_eos(false);
    add_chunk_request.set_packet_seq(0);
    add_chunk_request.set_timeout_ms(60000);
    for (int i = 0; i < kChunkSize; i++) {
        int64_t tablet_id = 10086 + (i / kChunkSizePerTablet);
        add_chunk_request.add_tablet_ids(tablet_id);
        add_chunk_request.add_partition_ids(tablet_id < 10088 ? 10 : 11);
    }

    ASSIGN_OR_ABORT(auto chunk_pb, serde::ProtobufChunkSerde::serialize(chunk));
    add_chunk_request.mutable_chunk()->Swap(&chunk_pb);

    bool close_channel;
    _tablets_channel->add_chunk(&chunk, add_chunk_request, &add_chunk_response, &close_channel);
    ASSERT_EQ(TStatusCode::OK, add_chunk_response.status().status_code());
    ASSERT_FALSE(close_channel);

    // Cancel with a specific reason
    _tablets_channel->cancel("load timeout by FE");

    // Subsequent write should fail with the cancel reason
    PTabletWriterAddChunkRequest add_chunk_request2;
    PTabletWriterAddBatchResult add_chunk_response2;
    add_chunk_request2.set_index_id(kIndexId);
    add_chunk_request2.set_sender_id(0);
    add_chunk_request2.set_eos(false);
    add_chunk_request2.set_packet_seq(1);
    add_chunk_request2.set_timeout_ms(60000);
    for (int i = 0; i < kChunkSize; i++) {
        int64_t tablet_id = 10086 + (i / kChunkSizePerTablet);
        add_chunk_request2.add_tablet_ids(tablet_id);
        add_chunk_request2.add_partition_ids(tablet_id < 10088 ? 10 : 11);
    }

    ASSIGN_OR_ABORT(auto chunk_pb2, serde::ProtobufChunkSerde::serialize(chunk));
    add_chunk_request2.mutable_chunk()->Swap(&chunk_pb2);

    _tablets_channel->add_chunk(&chunk, add_chunk_request2, &add_chunk_response2, &close_channel);
    ASSERT_NE(TStatusCode::OK, add_chunk_response2.status().status_code());
    // Verify the cancel reason is propagated in the error message
    ASSERT_GE(add_chunk_response2.status().error_msgs_size(), 1);
    const auto& error_msg = add_chunk_response2.status().error_msgs(0);
    ASSERT_TRUE(error_msg.find("load timeout by FE") != std::string::npos) << "error_msg: " << error_msg;
}

TEST_F(LakeTabletsChannelTest, test_cancel_with_empty_reason) {
    auto open_request = _open_request;
    open_request.set_num_senders(1);

    ASSERT_OK(_tablets_channel->open(open_request, &_open_response, _schema_param, false));

    constexpr int kChunkSize = 128;
    constexpr int kChunkSizePerTablet = kChunkSize / 4;
    auto chunk = generate_data(kChunkSize);

    // First write should succeed
    PTabletWriterAddChunkRequest add_chunk_request;
    PTabletWriterAddBatchResult add_chunk_response;
    add_chunk_request.set_index_id(kIndexId);
    add_chunk_request.set_sender_id(0);
    add_chunk_request.set_eos(false);
    add_chunk_request.set_packet_seq(0);
    add_chunk_request.set_timeout_ms(60000);
    for (int i = 0; i < kChunkSize; i++) {
        int64_t tablet_id = 10086 + (i / kChunkSizePerTablet);
        add_chunk_request.add_tablet_ids(tablet_id);
        add_chunk_request.add_partition_ids(tablet_id < 10088 ? 10 : 11);
    }

    ASSIGN_OR_ABORT(auto chunk_pb, serde::ProtobufChunkSerde::serialize(chunk));
    add_chunk_request.mutable_chunk()->Swap(&chunk_pb);

    bool close_channel;
    _tablets_channel->add_chunk(&chunk, add_chunk_request, &add_chunk_response, &close_channel);
    ASSERT_EQ(TStatusCode::OK, add_chunk_response.status().status_code());
    ASSERT_FALSE(close_channel);

    // Cancel with empty reason - should use default message
    _tablets_channel->cancel("");

    // Subsequent write should fail with the default cancel reason
    PTabletWriterAddChunkRequest add_chunk_request2;
    PTabletWriterAddBatchResult add_chunk_response2;
    add_chunk_request2.set_index_id(kIndexId);
    add_chunk_request2.set_sender_id(0);
    add_chunk_request2.set_eos(false);
    add_chunk_request2.set_packet_seq(1);
    add_chunk_request2.set_timeout_ms(60000);
    for (int i = 0; i < kChunkSize; i++) {
        int64_t tablet_id = 10086 + (i / kChunkSizePerTablet);
        add_chunk_request2.add_tablet_ids(tablet_id);
        add_chunk_request2.add_partition_ids(tablet_id < 10088 ? 10 : 11);
    }

    ASSIGN_OR_ABORT(auto chunk_pb2, serde::ProtobufChunkSerde::serialize(chunk));
    add_chunk_request2.mutable_chunk()->Swap(&chunk_pb2);

    _tablets_channel->add_chunk(&chunk, add_chunk_request2, &add_chunk_response2, &close_channel);
    ASSERT_NE(TStatusCode::OK, add_chunk_response2.status().status_code());
    // Verify the default cancel reason is used
    ASSERT_GE(add_chunk_response2.status().error_msgs_size(), 1);
    const auto& error_msg = add_chunk_response2.status().error_msgs(0);
    ASSERT_TRUE(error_msg.find("tablet channel cancelled") != std::string::npos) << "error_msg: " << error_msg;
}

TEST_F(LakeTabletsChannelTest, test_tablet_not_existed) {
    auto open_request = _open_request;
    open_request.set_num_senders(1);

    // 4 tablets opened: 10086/10087/10088/10089
    ASSERT_OK(_tablets_channel->open(open_request, &_open_response, _schema_param, false));

    constexpr int num_rows = 128;
    PTabletWriterAddChunkRequest add_chunk_request;
    PTabletWriterAddBatchResult add_chunk_response;
    add_chunk_request.set_index_id(kIndexId);
    add_chunk_request.set_sender_id(0);
    add_chunk_request.set_eos(false);
    add_chunk_request.set_packet_seq(0);
    add_chunk_request.set_timeout_ms(60000);

    for (int i = 0; i < num_rows; i++) {
        // generate tablet_id: [10086,10087,10088,10089,10090], 10090 not opened in open_request
        int64_t tablet_id = 10086 + i % 5;
        add_chunk_request.add_tablet_ids(tablet_id);
        add_chunk_request.add_partition_ids(tablet_id < 10088 ? 10 : 11);
    }

    {
        // `chunk` is only available inside the scope, will be released out of the scope to simulate resource release after RPC done.
        auto chunk = generate_data(num_rows);
        ASSIGN_OR_ABORT(auto chunk_pb, serde::ProtobufChunkSerde::serialize(chunk));
        add_chunk_request.mutable_chunk()->Swap(&chunk_pb);
        bool close_channel;
        _tablets_channel->add_chunk(&chunk, add_chunk_request, &add_chunk_response, &close_channel);
        ASSERT_EQ(TStatusCode::INTERNAL_ERROR, add_chunk_response.status().status_code());
        ASSERT_FALSE(close_channel);
    }

    _tablets_channel->abort();
    ASSERT_FALSE(fs::path_exist(_tablet_manager->txn_log_location(10086, kTxnId)));
    ASSERT_FALSE(fs::path_exist(_tablet_manager->txn_log_location(10087, kTxnId)));
    ASSERT_FALSE(fs::path_exist(_tablet_manager->txn_log_location(10088, kTxnId)));
}

TEST_F(LakeTabletsChannelTest, test_empty_tablet) {
    auto open_request = _open_request;
    open_request.set_num_senders(1);

    ASSERT_OK(_tablets_channel->open(open_request, &_open_response, _schema_param, false));

    constexpr int kChunkSize = 12;
    auto chunk = generate_data(kChunkSize);

    PTabletWriterAddChunkRequest add_chunk_request;
    PTabletWriterAddBatchResult add_chunk_response;
    add_chunk_request.set_index_id(kIndexId);
    add_chunk_request.set_sender_id(0);
    add_chunk_request.set_eos(false);
    add_chunk_request.set_packet_seq(0);
    add_chunk_request.set_timeout_ms(60000);

    // Only tablet 10086 has data
    for (int i = 0; i < kChunkSize; i++) {
        add_chunk_request.add_tablet_ids(10086);
        add_chunk_request.add_partition_ids(10);
    }

    ASSIGN_OR_ABORT(auto chunk_pb, serde::ProtobufChunkSerde::serialize(chunk));
    add_chunk_request.mutable_chunk()->Swap(&chunk_pb);

    bool close_channel;
    _tablets_channel->add_chunk(&chunk, add_chunk_request, &add_chunk_response, &close_channel);
    ASSERT_TRUE(add_chunk_response.status().status_code() == TStatusCode::OK);
    ASSERT_FALSE(close_channel);

    PTabletWriterAddChunkRequest finish_request;
    PTabletWriterAddBatchResult finish_response;
    finish_request.set_index_id(kIndexId);
    finish_request.set_sender_id(0);
    finish_request.set_eos(true);
    finish_request.set_packet_seq(1);
    finish_request.add_partition_ids(10);
    finish_request.add_partition_ids(11);
    finish_request.set_timeout_ms(60000);

    _tablets_channel->add_chunk(nullptr, finish_request, &finish_response, &close_channel);
    ASSERT_TRUE(finish_response.status().status_code() == TStatusCode::OK);
    ASSERT_EQ(4, finish_response.tablet_vec_size());
    ASSERT_TRUE(close_channel);

    std::vector<int64_t> finished_tablets;
    for (auto& info : finish_response.tablet_vec()) {
        ASSERT_TRUE(info.has_schema_hash());
        finished_tablets.emplace_back(info.tablet_id());
    }
    std::sort(finished_tablets.begin(), finished_tablets.end());
    ASSERT_EQ(10086, finished_tablets[0]);
    ASSERT_EQ(10087, finished_tablets[1]);
    ASSERT_EQ(10088, finished_tablets[2]);
    ASSERT_EQ(10089, finished_tablets[3]);

    for (auto tablet_id : finished_tablets) {
        ASSIGN_OR_ABORT(auto tablet, _tablet_manager->get_tablet(tablet_id));
        ASSIGN_OR_ABORT(auto txnlog, tablet.get_txn_log(kTxnId));
        if (tablet_id == 10086) {
            ASSERT_EQ(1, txnlog->op_write().rowset().segment_metas_size());
            auto tmp_chunk = read_segment(tablet_id, txnlog->op_write().rowset().segment_metas(0).filename());
            ASSERT_EQ(kChunkSize, tmp_chunk->num_rows());
        } else {
            ASSERT_EQ(0, txnlog->op_write().rowset().segment_metas_size());
        }
    }
}

TEST_F(LakeTabletsChannelTest, test_finish_failed) {
    auto open_request = _open_request;
    open_request.set_num_senders(1);

    ASSERT_OK(_tablets_channel->open(open_request, &_open_response, _schema_param, false));

    constexpr int kChunkSize = 12;
    auto chunk = generate_data(kChunkSize);

    PTabletWriterAddChunkRequest add_chunk_request;
    PTabletWriterAddBatchResult add_chunk_response;
    add_chunk_request.set_index_id(kIndexId);
    add_chunk_request.set_sender_id(0);
    add_chunk_request.set_eos(false);
    add_chunk_request.set_packet_seq(0);
    add_chunk_request.set_timeout_ms(60000);

    // Only tablet 10086 has data
    for (int i = 0; i < kChunkSize; i++) {
        add_chunk_request.add_tablet_ids(10086);
        add_chunk_request.add_partition_ids(10);
    }

    ASSIGN_OR_ABORT(auto chunk_pb, serde::ProtobufChunkSerde::serialize(chunk));
    add_chunk_request.mutable_chunk()->Swap(&chunk_pb);

    bool close_channel;
    _tablets_channel->add_chunk(&chunk, add_chunk_request, &add_chunk_response, &close_channel);
    ASSERT_TRUE(add_chunk_response.status().status_code() == TStatusCode::OK);
    ASSERT_FALSE(close_channel);

    // Remove txn log directory before finish
    fs::remove_all(_location_provider->txn_log_root_location(10087));

    PTabletWriterAddChunkRequest finish_request;
    PTabletWriterAddBatchResult finish_response;
    finish_request.set_index_id(kIndexId);
    finish_request.set_sender_id(0);
    finish_request.set_eos(true);
    finish_request.set_packet_seq(1);
    finish_request.add_partition_ids(10);
    finish_request.add_partition_ids(11);
    finish_request.set_timeout_ms(60000);

    _tablets_channel->add_chunk(nullptr, finish_request, &finish_response, &close_channel);
    ASSERT_NE(TStatusCode::OK, finish_response.status().status_code());
    ASSERT_TRUE(close_channel);
}

TEST_F(LakeTabletsChannelTest, test_finish_after_abort) {
    auto open_request = _open_request;
    open_request.set_num_senders(2);

    ASSERT_OK(_tablets_channel->open(open_request, &_open_response, _schema_param, false));

    {
        constexpr int kChunkSize = 128;
        constexpr int kChunkSizePerTablet = kChunkSize / 4;
        auto chunk = generate_data(kChunkSize);

        PTabletWriterAddChunkRequest add_chunk_request;
        PTabletWriterAddBatchResult add_chunk_response;
        add_chunk_request.set_index_id(kIndexId);
        add_chunk_request.set_sender_id(0);
        add_chunk_request.set_eos(true);
        add_chunk_request.set_packet_seq(0);
        add_chunk_request.set_timeout_ms(60000);

        for (int i = 0; i < kChunkSize; i++) {
            int64_t tablet_id = 10086 + (i / kChunkSizePerTablet);
            add_chunk_request.add_tablet_ids(tablet_id);
            add_chunk_request.add_partition_ids(tablet_id < 10088 ? 10 : 11);
        }

        ASSIGN_OR_ABORT(auto chunk_pb, serde::ProtobufChunkSerde::serialize(chunk));
        add_chunk_request.mutable_chunk()->Swap(&chunk_pb);

        bool close_channel;
        _tablets_channel->add_chunk(&chunk, add_chunk_request, &add_chunk_response, &close_channel);
        ASSERT_TRUE(add_chunk_response.status().status_code() == TStatusCode::OK);
        ASSERT_FALSE(close_channel);

        _tablets_channel->abort();

        _tablets_channel->add_chunk(nullptr, add_chunk_request, &add_chunk_response, &close_channel);
        ASSERT_EQ(TStatusCode::DUPLICATE_RPC_INVOCATION, add_chunk_response.status().status_code());
        ASSERT_FALSE(close_channel);
    }
    {
        PTabletWriterAddChunkRequest finish_request;
        PTabletWriterAddBatchResult finish_response;
        finish_request.set_index_id(kIndexId);
        finish_request.set_sender_id(1);
        finish_request.set_eos(true);
        finish_request.set_packet_seq(0);
        finish_request.set_timeout_ms(60000);

        bool close_channel;
        _tablets_channel->add_chunk(nullptr, finish_request, &finish_response, &close_channel);
        ASSERT_NE(TStatusCode::OK, finish_response.status().status_code());
        ASSERT_GE(finish_response.status().error_msgs_size(), 1);
        const auto& message = finish_response.status().error_msgs(0);
        ASSERT_TRUE(message.find("AsyncDeltaWriter has been closed") != std::string::npos) << message;
        ASSERT_TRUE(close_channel);

        PTabletWriterAddBatchResult finish_response2;
        _tablets_channel->add_chunk(nullptr, finish_request, &finish_response2, &close_channel);
        ASSERT_EQ(TStatusCode::DUPLICATE_RPC_INVOCATION, finish_response2.status().status_code());
        ASSERT_FALSE(close_channel);
    }
}

// The cancel RPC records a reason before aborting the channel. A sender whose eos races with the
// abort must report that reason -- it carries the root cause of the load failure -- instead of the
// generic "AsyncDeltaWriter has been closed" error.
TEST_F(LakeTabletsChannelTest, test_finish_after_cancel_and_abort) {
    constexpr const char* kCancelReason = "Cancelled by pipeline engine, reason: Division by zero";

    auto open_request = _open_request;
    open_request.set_num_senders(2);

    ASSERT_OK(_tablets_channel->open(open_request, &_open_response, _schema_param, false));

    {
        constexpr int kChunkSize = 128;
        constexpr int kChunkSizePerTablet = kChunkSize / 4;
        auto chunk = generate_data(kChunkSize);

        PTabletWriterAddChunkRequest add_chunk_request;
        PTabletWriterAddBatchResult add_chunk_response;
        add_chunk_request.set_index_id(kIndexId);
        add_chunk_request.set_sender_id(0);
        add_chunk_request.set_eos(true);
        add_chunk_request.set_packet_seq(0);
        add_chunk_request.set_timeout_ms(60000);

        for (int i = 0; i < kChunkSize; i++) {
            int64_t tablet_id = 10086 + (i / kChunkSizePerTablet);
            add_chunk_request.add_tablet_ids(tablet_id);
            add_chunk_request.add_partition_ids(tablet_id < 10088 ? 10 : 11);
        }

        ASSIGN_OR_ABORT(auto chunk_pb, serde::ProtobufChunkSerde::serialize(chunk));
        add_chunk_request.mutable_chunk()->Swap(&chunk_pb);

        bool close_channel;
        _tablets_channel->add_chunk(&chunk, add_chunk_request, &add_chunk_response, &close_channel);
        ASSERT_TRUE(add_chunk_response.status().status_code() == TStatusCode::OK);
        ASSERT_FALSE(close_channel);

        _tablets_channel->cancel(kCancelReason);
        _tablets_channel->abort();

        _tablets_channel->add_chunk(nullptr, add_chunk_request, &add_chunk_response, &close_channel);
        ASSERT_EQ(TStatusCode::DUPLICATE_RPC_INVOCATION, add_chunk_response.status().status_code());
        ASSERT_FALSE(close_channel);
    }
    {
        PTabletWriterAddChunkRequest finish_request;
        PTabletWriterAddBatchResult finish_response;
        finish_request.set_index_id(kIndexId);
        finish_request.set_sender_id(1);
        finish_request.set_eos(true);
        finish_request.set_packet_seq(0);
        finish_request.set_timeout_ms(60000);

        bool close_channel;
        _tablets_channel->add_chunk(nullptr, finish_request, &finish_response, &close_channel);
        ASSERT_EQ(TStatusCode::CANCELLED, finish_response.status().status_code());
        ASSERT_GE(finish_response.status().error_msgs_size(), 1);
        const auto& message = finish_response.status().error_msgs(0);
        ASSERT_TRUE(message.find(kCancelReason) != std::string::npos) << message;
        ASSERT_TRUE(message.find("AsyncDeltaWriter has been closed") == std::string::npos) << message;
        ASSERT_TRUE(close_channel);

        PTabletWriterAddBatchResult finish_response2;
        _tablets_channel->add_chunk(nullptr, finish_request, &finish_response2, &close_channel);
        ASSERT_EQ(TStatusCode::DUPLICATE_RPC_INVOCATION, finish_response2.status().status_code());
        ASSERT_FALSE(close_channel);
    }
}

TEST_F(LakeTabletsChannelTest, test_profile) {
    auto open_request = _open_request;
    open_request.set_num_senders(1);

    ASSERT_OK(_tablets_channel->open(open_request, &_open_response, _schema_param, false));

    constexpr int kChunkSize = 128;
    constexpr int kChunkSizePerTablet = kChunkSize / 4;
    auto chunk = generate_data(kChunkSize);

    PTabletWriterAddChunkRequest add_chunk_request;
    PTabletWriterAddBatchResult add_chunk_response;
    add_chunk_request.set_index_id(kIndexId);
    add_chunk_request.set_sender_id(0);
    add_chunk_request.set_eos(true);
    add_chunk_request.set_packet_seq(0);
    add_chunk_request.set_timeout_ms(60000);

    for (int i = 0; i < kChunkSize; i++) {
        int64_t tablet_id = 10086 + (i / kChunkSizePerTablet);
        add_chunk_request.add_tablet_ids(tablet_id);
        add_chunk_request.add_partition_ids(tablet_id < 10088 ? 10 : 11);
    }

    ASSIGN_OR_ABORT(auto chunk_pb, serde::ProtobufChunkSerde::serialize(chunk));
    add_chunk_request.mutable_chunk()->Swap(&chunk_pb);

    bool close_channel;
    _tablets_channel->add_chunk(&chunk, add_chunk_request, &add_chunk_response, &close_channel);
    ASSERT_TRUE(add_chunk_response.status().status_code() == TStatusCode::OK);
    ASSERT_TRUE(close_channel);

    // profile should be same if there is no new data no matter how many times we update the profile
    for (int i = 0; i < 3; i++) {
        _tablets_channel->update_profile();
        auto* profile = _root_profile->get_child(fmt::format("Index (id={})", kIndexId));
        ASSERT_NE(nullptr, profile);
        ASSERT_EQ(1, profile->get_counter("OpenRpcCount")->value());
        ASSERT_TRUE(profile->get_counter("OpenRpcTime")->value() > 0);
        ASSERT_EQ(1, profile->get_counter("AddChunkRpcCount")->value());
        ASSERT_TRUE(profile->get_counter("AddChunkRpcTime")->value() > 0);
        ASSERT_EQ(chunk.num_rows(), profile->get_counter("AddRowNum")->value());
        auto* replicas_profile = profile->get_child("PeerReplicas");
        ASSERT_NE(nullptr, replicas_profile);
        ASSERT_EQ(4, replicas_profile->get_counter("TabletsNum")->value());
        ASSERT_EQ(8, replicas_profile->get_counter("WriterTaskCount")->value());
        ASSERT_EQ(chunk.num_rows(), replicas_profile->get_counter("RowCount")->value());
        ASSERT_EQ(4, replicas_profile->get_counter("MemtableInsertCount")->value());
        ASSERT_EQ(4, replicas_profile->get_counter("MemtableFlushedCount")->value());
    }
}

TEST_F(LakeTabletsChannelTest, test_missing_timeout_ms) {
    auto open_request = _open_request;
    open_request.set_num_senders(1);

    ASSERT_OK(_tablets_channel->open(open_request, &_open_response, _schema_param, false));

    constexpr int kChunkSize = 32;
    constexpr int kChunkSizePerTablet = kChunkSize / 4;
    auto chunk = generate_data(kChunkSize);

    PTabletWriterAddChunkRequest add_chunk_request;
    add_chunk_request.set_index_id(kIndexId);
    add_chunk_request.set_sender_id(0);
    add_chunk_request.set_eos(false);
    add_chunk_request.set_packet_seq(0);

    for (int i = 0; i < kChunkSize; i++) {
        int64_t tablet_id = 10086 + (i / kChunkSizePerTablet);
        add_chunk_request.add_tablet_ids(tablet_id);
        add_chunk_request.add_partition_ids(tablet_id < 10088 ? 10 : 11);
    }

    ASSIGN_OR_ABORT(auto chunk_pb, serde::ProtobufChunkSerde::serialize(chunk));
    add_chunk_request.mutable_chunk()->Swap(&chunk_pb);

    bool close_channel;
    PTabletWriterAddBatchResult resp;
    _tablets_channel->add_chunk(&chunk, add_chunk_request, &resp, &close_channel);
    ASSERT_EQ(TStatusCode::INVALID_ARGUMENT, resp.status().status_code());
    ASSERT_GE(resp.status().error_msgs_size(), 1);
    {
        const auto& msg = resp.status().error_msgs(0);
        ASSERT_TRUE(msg.find("missing timeout_ms") != std::string::npos) << msg;
    }
    ASSERT_FALSE(close_channel);
}

// Flexible partial update: a request carries the entries of the load's column-set dictionary that its rows
// use for the first time, and the channel merges them into this node's registry before it writes the rows,
// because the delta writers decode the set-ids when their memtables flush.
TEST_F(LakeTabletsChannelTest, test_column_set_dict_merged_before_write) {
    auto open_request = _open_request;
    open_request.set_num_senders(1);
    ASSERT_OK(_tablets_channel->open(open_request, &_open_response, _schema_param, false));

    constexpr int kChunkSize = 32;
    constexpr int kChunkSizePerTablet = kChunkSize / 4;
    auto chunk = generate_data(kChunkSize);
    PTabletWriterAddChunkRequest request;
    request.set_index_id(kIndexId);
    request.set_sender_id(0);
    request.set_eos(false);
    request.set_timeout_ms(60000);
    request.set_packet_seq(0);
    for (int i = 0; i < kChunkSize; i++) {
        int64_t tablet_id = 10086 + (i / kChunkSizePerTablet);
        request.add_tablet_ids(tablet_id);
        request.add_partition_ids(tablet_id < 10088 ? 10 : 11);
    }
    ASSIGN_OR_ABORT(auto chunk_pb, serde::ProtobufChunkSerde::serialize(chunk));
    request.mutable_chunk()->Swap(&chunk_pb);
    auto* dict_pb = request.mutable_column_set_dict();
    dict_pb->set_first_set_id(0);
    dict_pb->add_sets()->add_column_names("c0");
    auto* set1 = dict_pb->add_sets();
    set1->add_column_names("c1");
    set1->add_column_names("c0");

    bool close_channel;
    PTabletWriterAddBatchResult resp;
    _tablets_channel->add_chunk(&chunk, request, &resp, &close_channel);
    ASSERT_EQ(TStatusCode::OK, resp.status().status_code()) << resp.status().DebugString();
    auto dict = FlexiblePartialUpdateRegistry::instance()->get(kTxnId);
    ASSERT_NE(nullptr, dict);
    ASSERT_EQ(2, dict->size());
    EXPECT_EQ((std::vector<std::string>{"c0", "c1"}), dict->snapshot(1)[0]);

    // Entries that start beyond the end of the dictionary would leave set-ids without entries.
    request.set_packet_seq(1);
    request.mutable_column_set_dict()->set_first_set_id(5);
    PTabletWriterAddBatchResult resp2;
    _tablets_channel->add_chunk(&chunk, request, &resp2, &close_channel);
    ASSERT_NE(TStatusCode::OK, resp2.status().status_code());
    ASSERT_GE(resp2.status().error_msgs_size(), 1);
    EXPECT_TRUE(resp2.status().error_msgs(0).find("arrived before") != std::string::npos)
            << resp2.status().error_msgs(0);
    EXPECT_EQ(2, dict->size());
}

TEST_F(LakeTabletsChannelTest, test_negative_timeout_ms) {
    auto open_request = _open_request;
    open_request.set_num_senders(1);

    ASSERT_OK(_tablets_channel->open(open_request, &_open_response, _schema_param, false));

    constexpr int kChunkSize = 32;
    constexpr int kChunkSizePerTablet = kChunkSize / 4;
    auto chunk = generate_data(kChunkSize);

    PTabletWriterAddChunkRequest add_chunk_request;
    add_chunk_request.set_index_id(kIndexId);
    add_chunk_request.set_sender_id(0);
    add_chunk_request.set_eos(false);
    add_chunk_request.set_packet_seq(0);
    add_chunk_request.set_timeout_ms(-1);

    for (int i = 0; i < kChunkSize; i++) {
        int64_t tablet_id = 10086 + (i / kChunkSizePerTablet);
        add_chunk_request.add_tablet_ids(tablet_id);
        add_chunk_request.add_partition_ids(tablet_id < 10088 ? 10 : 11);
    }

    ASSIGN_OR_ABORT(auto chunk_pb, serde::ProtobufChunkSerde::serialize(chunk));
    add_chunk_request.mutable_chunk()->Swap(&chunk_pb);

    bool close_channel;
    PTabletWriterAddBatchResult resp;
    _tablets_channel->add_chunk(&chunk, add_chunk_request, &resp, &close_channel);
    ASSERT_EQ(TStatusCode::INVALID_ARGUMENT, resp.status().status_code());
    ASSERT_GE(resp.status().error_msgs_size(), 1);
    {
        const auto& msg = resp.status().error_msgs(0);
        ASSERT_TRUE(msg.find("negtive timeout_ms") != std::string::npos) << msg;
    }
    ASSERT_FALSE(close_channel);
}

struct Param {
    int num_sender;
    int fail_tablet;
};

class LakeTabletsChannelMultiSenderTest : public LakeTabletsChannelTestBase,
                                          public ::testing::WithParamInterface<Param> {
public:
    LakeTabletsChannelMultiSenderTest() : LakeTabletsChannelTestBase("lake_tablets_channel_multi_sender_test") {}
};

// Regression test: in combined-txn-log mode the elected coordinator (sender 0) parks in
// `_txn_log_collector.wait()` until every sender's eos has been processed, because only that makes
// `close_channel` -- and with it the collector's one `notify()` -- happen. A cancelled load has no
// more eos coming, so before the fix the coordinator waited out `request.timeout_ms()`, which for an
// INSERT is `insert_timeout`: four hours by default. It holds the ClosureGuard of its
// tablet_writer_add_chunks for all of it, so brpc never recycles that connection and the BE cannot
// finish Server::Join() on exit.
//
// Here sender 1 never sends its eos, so sender 0 is left waiting, and cancel() has to release it.
TEST_F(LakeTabletsChannelTest, test_cancel_releases_txn_log_waiter) {
    constexpr int kChunkSize = 128;
    constexpr int kChunkSizePerTablet = kChunkSize / 4;
    // Long enough that a run which falls back to the timeout is unmistakable, and short enough that
    // such a run still ends instead of hanging the suite.
    constexpr int kTimeoutMs = 20000;
    auto chunk = generate_data(kChunkSize);

    auto open_request = _open_request;
    open_request.set_sender_id(0);
    open_request.set_num_senders(2); // sender 1 never reports, so sender 0 is left waiting
    open_request.mutable_lake_tablet_params()->set_write_txn_log(false);

    auto open_response = PTabletWriterOpenResult{};
    ASSERT_OK(_tablets_channel->open(open_request, &open_response, _schema_param, false));
    ASSERT_EQ(0, open_response.status().status_code());

    // Sender 0 writes its data.
    {
        PTabletWriterAddChunkRequest request;
        PTabletWriterAddBatchResult response;
        request.set_index_id(kIndexId);
        request.set_sender_id(0);
        request.set_eos(false);
        request.set_packet_seq(0);
        request.set_timeout_ms(kTimeoutMs);
        for (int i = 0; i < kChunkSize; i++) {
            int64_t tablet_id = 10086 + (i / kChunkSizePerTablet);
            request.add_tablet_ids(tablet_id);
            request.add_partition_ids(tablet_id < 10088 ? 10 : 11);
        }
        ASSIGN_OR_ABORT(auto chunk_pb, serde::ProtobufChunkSerde::serialize(chunk));
        request.mutable_chunk()->Swap(&chunk_pb);

        bool close_channel = false;
        _tablets_channel->add_chunk(&chunk, request, &response, &close_channel);
        ASSERT_EQ(TStatusCode::OK, response.status().status_code());
        ASSERT_FALSE(close_channel);
    }

    // Sender 0's eos. It parks in the collector: sender 1 still owes its eos.
    PTabletWriterAddBatchResult eos_response;
    std::atomic<bool> eos_returned{false};
    auto eos_task = std::thread([&]() {
        PTabletWriterAddChunkRequest request;
        request.set_index_id(kIndexId);
        request.set_sender_id(0);
        request.set_eos(true);
        request.set_packet_seq(1);
        request.add_partition_ids(10);
        request.add_partition_ids(11);
        request.set_timeout_ms(kTimeoutMs);

        bool close_channel = false;
        _tablets_channel->add_chunk(nullptr, request, &eos_response, &close_channel);
        eos_returned.store(true);
    });

    // Give it time to reach the wait, then end the load the way a cancelled one does.
    for (int i = 0; i < 100 && !eos_returned.load(); i++) {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    ASSERT_FALSE(eos_returned.load()) << "sender 0 returned before it could be cancelled";

    auto cancelled_at = MonotonicMillis();
    _tablets_channel->cancel("cancelled for test");
    // Bounded by kTimeoutMs even without the fix, so the suite ends either way.
    eos_task.join();
    auto waited_ms = MonotonicMillis() - cancelled_at;

    ASSERT_NE(TStatusCode::OK, eos_response.status().status_code());
    ASSERT_GT(eos_response.status().error_msgs_size(), 0);
    // Before the fix this reads "wait txn log timed out" instead, after the full timeout.
    EXPECT_NE(std::string::npos, eos_response.status().error_msgs(0).find("cancelled for test"))
            << eos_response.status().error_msgs(0);
    EXPECT_LT(waited_ms, kTimeoutMs / 2) << "cancel did not release the waiter promptly";
}

#ifdef USE_STAROS
class LakeTabletsChannelShardInfoHandoffTest : public LakeTabletsChannelTest {
protected:
    void SetUp() override {
        LakeTabletsChannelTest::SetUp();
        _origin_worker = get_staros_worker();
        auto worker = std::make_shared<StarOSWorker>();
        // This node owns 10086 of partition 10 and both tablets of partition 11, but not 10087.
        for (int64_t tablet_id : {10086, 10088, 10089}) {
            StarOSWorker::ShardInfo info;
            info.id = tablet_id;
            info.hash_code = 0;
            info.path_info.set_full_path(partition_path(tablet_id));
            CHECK(worker->add_shard(info).ok());
        }
        set_staros_worker_for_test(std::move(worker));
    }

    void TearDown() override {
        set_staros_worker_for_test(_origin_worker);
        LakeTabletsChannelTest::TearDown();
    }

    static std::string partition_path(int64_t tablet_id) {
        return fmt::format("s3://bucket/partition_{}", tablet_id < 10088 ? 10 : 11);
    }

    // Writes into tablets 10086..10089 (partitions 10 and 11) from a single sender in combined-txn-log
    // mode and returns the eos response, which carries the txn logs back to the load coordinator.
    PTabletWriterAddBatchResult write_and_finish() {
        constexpr int kChunkSize = 128;
        constexpr int kChunkSizePerTablet = kChunkSize / 4;
        auto chunk = generate_data(kChunkSize);

        auto open_request = _open_request;
        open_request.set_sender_id(0);
        open_request.set_num_senders(1);
        open_request.mutable_lake_tablet_params()->set_write_txn_log(false);
        PTabletWriterOpenResult open_response;
        CHECK_OK(_tablets_channel->open(open_request, &open_response, _schema_param, false));

        PTabletWriterAddChunkRequest request;
        PTabletWriterAddBatchResult response;
        request.set_index_id(kIndexId);
        request.set_sender_id(0);
        request.set_eos(false);
        request.set_packet_seq(0);
        request.set_timeout_ms(30 * 1000);
        for (int i = 0; i < kChunkSize; i++) {
            int64_t tablet_id = 10086 + (i / kChunkSizePerTablet);
            request.add_tablet_ids(tablet_id);
            request.add_partition_ids(tablet_id < 10088 ? 10 : 11);
        }
        ASSIGN_OR_ABORT(auto chunk_pb, serde::ProtobufChunkSerde::serialize(chunk));
        request.mutable_chunk()->Swap(&chunk_pb);
        bool close_channel = false;
        _tablets_channel->add_chunk(&chunk, request, &response, &close_channel);
        CHECK_EQ(TStatusCode::OK, response.status().status_code());

        PTabletWriterAddChunkRequest finish_request;
        PTabletWriterAddBatchResult finish_response;
        finish_request.set_index_id(kIndexId);
        finish_request.set_sender_id(0);
        finish_request.set_eos(true);
        finish_request.set_packet_seq(1);
        finish_request.add_partition_ids(10);
        finish_request.add_partition_ids(11);
        finish_request.set_timeout_ms(30 * 1000);
        _tablets_channel->add_chunk(nullptr, finish_request, &finish_response, &close_channel);
        return finish_response;
    }

    std::shared_ptr<StarOSWorker> _origin_worker;
};

// In combined-txn-log mode the load coordinator writes each partition's combined txn log itself and
// usually owns no tablet of the partition. The eos response hands it the shard info of one tablet this
// node owns per partition, so the coordinator need not ask starmgr for it.
TEST_F(LakeTabletsChannelShardInfoHandoffTest, test_eos_hands_over_one_shard_info_per_partition) {
    auto response = write_and_finish();
    ASSERT_EQ(TStatusCode::OK, response.status().status_code());
    ASSERT_EQ(4, response.lake_tablet_data().txn_logs_size());
    ASSERT_EQ(2, response.lake_tablet_data().shard_infos_size());
    std::set<int64_t> partitions;
    for (const auto& serialized : response.lake_tablet_data().shard_infos()) {
        staros::AddShardInfo info;
        ASSERT_TRUE(info.ParseFromString(serialized));
        // 10087 is written here but not owned here, so it is never the one handed over.
        ASSERT_NE(10087, info.shard_id());
        EXPECT_EQ(partition_path(info.shard_id()), info.file_path_info().full_path());
        partitions.insert(info.shard_id() < 10088 ? 10 : 11);
    }
    EXPECT_EQ((std::set<int64_t>{10, 11}), partitions);
}

TEST_F(LakeTabletsChannelShardInfoHandoffTest, test_no_shard_info_when_shard_info_cache_disabled) {
    SCOPED_UPDATE(int64_t, config::lake_shard_info_cache_ttl_sec, 0);
    auto response = write_and_finish();
    ASSERT_EQ(TStatusCode::OK, response.status().status_code());
    ASSERT_EQ(4, response.lake_tablet_data().txn_logs_size());
    ASSERT_EQ(0, response.lake_tablet_data().shard_infos_size());
}
#endif // USE_STAROS

TEST_P(LakeTabletsChannelMultiSenderTest, test_dont_write_txn_log) {
    auto num_sender = GetParam().num_sender;
    auto fail_tablet = GetParam().fail_tablet;

    constexpr int kChunkSize = 1024;
    constexpr int kChunkSizePerTablet = kChunkSize / 4;
    auto chunk = generate_data(kChunkSize);

    SyncPoint::GetInstance()->SetCallBack("AsyncDeltaWriter:enter_finish", [&](void* arg) {
        auto w = static_cast<lake::AsyncDeltaWriter*>(arg);
        LOG(INFO) << "tablet_id=" << w->tablet_id() << " fail_tablet=" << fail_tablet;
        if (w->tablet_id() == fail_tablet) {
            w->close();
        }
    });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([&]() {
        SyncPoint::GetInstance()->ClearCallBack("AsyncDeltaWriter:enter_finish");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    auto open_request = _open_request;
    open_request.set_sender_id(0);
    open_request.set_num_senders(num_sender);
    open_request.mutable_lake_tablet_params()->set_write_txn_log(false);

    auto open_response = PTabletWriterOpenResult{};

    ASSERT_OK(_tablets_channel->open(open_request, &open_response, _schema_param, false));
    ASSERT_EQ(0, open_response.status().status_code());
    std::atomic<int> close_channel_count{0};
    auto sender_task = [&](int sender_id) {
        PTabletWriterAddChunkRequest add_chunk_request;
        PTabletWriterAddBatchResult add_chunk_response;
        add_chunk_request.set_index_id(kIndexId);
        add_chunk_request.set_sender_id(sender_id);
        add_chunk_request.set_eos(false);
        add_chunk_request.set_packet_seq(0);
        add_chunk_request.set_timeout_ms(30 * 1000);

        for (int i = 0; i < kChunkSize; i++) {
            int64_t tablet_id = 10086 + (i / kChunkSizePerTablet);
            add_chunk_request.add_tablet_ids(tablet_id);
            add_chunk_request.add_partition_ids(tablet_id < 10088 ? 10 : 11);
        }

        ASSIGN_OR_ABORT(auto chunk_pb, serde::ProtobufChunkSerde::serialize(chunk));
        add_chunk_request.mutable_chunk()->Swap(&chunk_pb);

        bool close_channel;
        _tablets_channel->add_chunk(&chunk, add_chunk_request, &add_chunk_response, &close_channel);
        ASSERT_TRUE(add_chunk_response.status().status_code() == TStatusCode::OK);
        ASSERT_FALSE(add_chunk_response.has_lake_tablet_data());
        ASSERT_FALSE(close_channel);

        PTabletWriterAddChunkRequest finish_request;
        PTabletWriterAddBatchResult finish_response;
        finish_request.set_index_id(kIndexId);
        finish_request.set_sender_id(sender_id);
        finish_request.set_eos(true);
        finish_request.set_packet_seq(1);
        finish_request.add_partition_ids(10);
        finish_request.add_partition_ids(11);
        finish_request.set_timeout_ms(30 * 1000);

        _tablets_channel->add_chunk(nullptr, finish_request, &finish_response, &close_channel);
        if (close_channel) {
            close_channel_count.fetch_add(1);
        }

        LOG(INFO) << "sender_id=" << sender_id << " #finished_tablets=" << finish_response.tablet_vec_size();

        if (sender_id == 0 && fail_tablet == 0) {
            ASSERT_EQ(TStatusCode::OK, finish_response.status().status_code())
                    << finish_response.status().error_msgs(0);
            ASSERT_TRUE(finish_response.has_lake_tablet_data());
            ASSERT_EQ(4, finish_response.lake_tablet_data().txn_logs_size());
            // The txn logs shipped back to the coordinator must be dual-written (the deprecated legacy
            // arrays rebuilt from segment_metas), so a mixed-version coordinator that lacks the
            // segment_metas refactor still persists a combined txn log an old reader can resolve.
            for (const auto& txn_log : finish_response.lake_tablet_data().txn_logs()) {
                const auto& rowset = txn_log.op_write().rowset();
                ASSERT_GT(rowset.segment_metas_size(), 0);
                ASSERT_EQ(rowset.segment_metas_size(), rowset.deprecated_segments_size());
                for (int i = 0; i < rowset.segment_metas_size(); i++) {
                    EXPECT_FALSE(rowset.segment_metas(i).filename().empty());
                    EXPECT_EQ(rowset.segment_metas(i).filename(), rowset.deprecated_segments(i));
                }
            }
            auto metacache = _tablet_manager->metacache();
            for (auto tablet_id : {10086, 10087, 10088, 10089}) {
                auto txn_log_path = _tablet_manager->txn_log_location(tablet_id, kTxnId);
                ASSERT_TRUE(metacache->lookup_txn_log(starrocks::lake::MetacacheKey::txn_log(txn_log_path)));
                ASSERT_TRUE(FileSystem::Default()->path_exists(txn_log_path).is_not_found());
            }
        } else if (sender_id == 0) {
            ASSERT_NE(TStatusCode::OK, finish_response.status().status_code());
            ASSERT_EQ(0, finish_response.lake_tablet_data().txn_logs_size());
        } else {
            ASSERT_EQ(0, finish_response.lake_tablet_data().txn_logs_size());
        }
    };

    auto bids = std::vector<bthread_t>{};
    for (int i = 0; i < num_sender; i++) {
        ASSIGN_OR_ABORT(auto bid, bthreads::start_bthread([&, id = i]() { sender_task(id); }));
        bids.push_back(bid);
    }
    for (auto bid : bids) {
        (void)bthread_join(bid, nullptr);
    }
    ASSERT_EQ(1, close_channel_count.load());
}
// clang-format off
INSTANTIATE_TEST_SUITE_P(LakeTabletsChannelMultiSenderTest, LakeTabletsChannelMultiSenderTest,
                         ::testing::Values(Param{1, 0},
                                           Param{2, 0},
                                           Param{8, 0},
                                           Param{1, 10086},
                                           Param{4, 10087}));
// clang-format on

// Shared helpers for the per-partition coordinator dispatch tests below.
class LakeTabletsChannelPerPartitionCoordinatorTest : public LakeTabletsChannelTestBase {
public:
    LakeTabletsChannelPerPartitionCoordinatorTest()
            : LakeTabletsChannelTestBase("test_lake_tablets_channel_per_partition_coordinator") {}

protected:
    // Run a single-sender kDontWriteTxnLog load and return the finish response.
    // `flag_enabled_or_unset = -1` leaves the proto field unset (mimics an old
    // FE that doesn't know about it); `0` / `1` sets false / true explicitly.
    PTabletWriterAddBatchResult run_single_sender(int flag_enabled_or_unset) {
        constexpr int kChunkSize = 128;
        constexpr int kChunkSizePerTablet = kChunkSize / 4;
        auto chunk = generate_data(kChunkSize);

        auto open_request = _open_request;
        open_request.set_sender_id(0);
        open_request.set_num_senders(1);
        open_request.mutable_lake_tablet_params()->set_write_txn_log(false);
        if (flag_enabled_or_unset >= 0) {
            open_request.mutable_lake_tablet_params()->set_enable_per_partition_coordinator(flag_enabled_or_unset != 0);
        }

        PTabletWriterOpenResult open_response;
        CHECK_OK(_tablets_channel->open(open_request, &open_response, _schema_param, false));

        PTabletWriterAddChunkRequest add_req;
        PTabletWriterAddBatchResult add_resp;
        add_req.set_index_id(kIndexId);
        add_req.set_sender_id(0);
        add_req.set_eos(false);
        add_req.set_packet_seq(0);
        add_req.set_timeout_ms(30 * 1000);
        for (int i = 0; i < kChunkSize; i++) {
            int64_t tablet_id = 10086 + (i / kChunkSizePerTablet);
            add_req.add_tablet_ids(tablet_id);
            add_req.add_partition_ids(tablet_id < 10088 ? 10 : 11);
        }
        ASSIGN_OR_ABORT(auto chunk_pb, serde::ProtobufChunkSerde::serialize(chunk));
        add_req.mutable_chunk()->Swap(&chunk_pb);
        bool close_channel = false;
        _tablets_channel->add_chunk(&chunk, add_req, &add_resp, &close_channel);
        CHECK(add_resp.status().status_code() == TStatusCode::OK);

        PTabletWriterAddChunkRequest finish_req;
        PTabletWriterAddBatchResult finish_resp;
        finish_req.set_index_id(kIndexId);
        finish_req.set_sender_id(0);
        finish_req.set_eos(true);
        finish_req.set_packet_seq(1);
        finish_req.add_partition_ids(10);
        finish_req.add_partition_ids(11);
        finish_req.set_timeout_ms(30 * 1000);
        _tablets_channel->add_chunk(nullptr, finish_req, &finish_resp, &close_channel);
        return finish_resp;
    }
};

// Flag unset on the wire (old FE): dispatch falls into the legacy "sender 0
// collects all" branch, so `lake_txn_log_collect_legacy_total` increments and
// the per-partition counter does not.
TEST_F(LakeTabletsChannelPerPartitionCoordinatorTest, test_flag_unset_bumps_legacy_metric) {
    auto* m = RuntimeMetrics::instance();
    int64_t legacy_before = m->lake_txn_log_collect_legacy_total.value();
    int64_t per_partition_before = m->lake_txn_log_collect_per_partition_total.value();

    auto resp = run_single_sender(-1);
    ASSERT_EQ(TStatusCode::OK, resp.status().status_code()) << resp.status().error_msgs(0);
    ASSERT_TRUE(resp.has_lake_tablet_data());
    ASSERT_EQ(4, resp.lake_tablet_data().txn_logs_size());

    EXPECT_EQ(legacy_before + 1, m->lake_txn_log_collect_legacy_total.value());
    EXPECT_EQ(per_partition_before, m->lake_txn_log_collect_per_partition_total.value());
}

// Flag = false: same as unset, legacy path. Covers the case where FE is new but
// Config.lake_enable_per_partition_coordinator_txn_log has been flipped off.
TEST_F(LakeTabletsChannelPerPartitionCoordinatorTest, test_flag_false_bumps_legacy_metric) {
    auto* m = RuntimeMetrics::instance();
    int64_t legacy_before = m->lake_txn_log_collect_legacy_total.value();
    int64_t per_partition_before = m->lake_txn_log_collect_per_partition_total.value();

    auto resp = run_single_sender(0);
    ASSERT_EQ(TStatusCode::OK, resp.status().status_code()) << resp.status().error_msgs(0);
    ASSERT_EQ(4, resp.lake_tablet_data().txn_logs_size());

    EXPECT_EQ(legacy_before + 1, m->lake_txn_log_collect_legacy_total.value());
    EXPECT_EQ(per_partition_before, m->lake_txn_log_collect_per_partition_total.value());
}

// Flag = true with a single sender: sender 0 claims both partitions and is
// elected coordinator for both, so it collects every log just like the legacy
// path would — but routed through the new per-partition dispatch branch.
TEST_F(LakeTabletsChannelPerPartitionCoordinatorTest, test_flag_true_bumps_per_partition_metric) {
    auto* m = RuntimeMetrics::instance();
    int64_t legacy_before = m->lake_txn_log_collect_legacy_total.value();
    int64_t per_partition_before = m->lake_txn_log_collect_per_partition_total.value();

    auto resp = run_single_sender(1);
    ASSERT_EQ(TStatusCode::OK, resp.status().status_code()) << resp.status().error_msgs(0);
    ASSERT_EQ(4, resp.lake_tablet_data().txn_logs_size());

    EXPECT_EQ(legacy_before, m->lake_txn_log_collect_legacy_total.value());
    EXPECT_EQ(per_partition_before + 1, m->lake_txn_log_collect_per_partition_total.value());
}

// Flag disagreement across opens on the same channel (theoretically never
// emitted by FE, but defensively handled): AND semantics pulls the channel
// back to legacy.
TEST_F(LakeTabletsChannelPerPartitionCoordinatorTest, test_flag_disagreement_falls_back_to_legacy) {
    auto* m = RuntimeMetrics::instance();
    int64_t legacy_before = m->lake_txn_log_collect_legacy_total.value();
    int64_t per_partition_before = m->lake_txn_log_collect_per_partition_total.value();

    constexpr int kChunkSize = 128;
    constexpr int kChunkSizePerTablet = kChunkSize / 4;
    auto chunk = generate_data(kChunkSize);

    auto open_request = _open_request;
    open_request.set_sender_id(0);
    open_request.set_num_senders(1);
    open_request.mutable_lake_tablet_params()->set_write_txn_log(false);
    open_request.mutable_lake_tablet_params()->set_enable_per_partition_coordinator(true);

    PTabletWriterOpenResult open_response;
    ASSERT_OK(_tablets_channel->open(open_request, &open_response, _schema_param, false));

    // Simulate a second open arriving from a (hypothetical) sender with the
    // flag disabled. AND'ed with the previous `true` → channel flips to false.
    auto inc_request = _open_request;
    inc_request.set_sender_id(0);
    inc_request.set_num_senders(1);
    inc_request.mutable_lake_tablet_params()->set_write_txn_log(false);
    inc_request.mutable_lake_tablet_params()->set_enable_per_partition_coordinator(false);
    PTabletWriterOpenResult inc_response;
    (void)_tablets_channel->incremental_open(inc_request, &inc_response, _schema_param);

    PTabletWriterAddChunkRequest add_req;
    PTabletWriterAddBatchResult add_resp;
    add_req.set_index_id(kIndexId);
    add_req.set_sender_id(0);
    add_req.set_eos(false);
    add_req.set_packet_seq(0);
    add_req.set_timeout_ms(30 * 1000);
    for (int i = 0; i < kChunkSize; i++) {
        int64_t tablet_id = 10086 + (i / kChunkSizePerTablet);
        add_req.add_tablet_ids(tablet_id);
        add_req.add_partition_ids(tablet_id < 10088 ? 10 : 11);
    }
    ASSIGN_OR_ABORT(auto chunk_pb, serde::ProtobufChunkSerde::serialize(chunk));
    add_req.mutable_chunk()->Swap(&chunk_pb);
    bool close_channel = false;
    _tablets_channel->add_chunk(&chunk, add_req, &add_resp, &close_channel);

    PTabletWriterAddChunkRequest finish_req;
    PTabletWriterAddBatchResult finish_resp;
    finish_req.set_index_id(kIndexId);
    finish_req.set_sender_id(0);
    finish_req.set_eos(true);
    finish_req.set_packet_seq(1);
    finish_req.add_partition_ids(10);
    finish_req.add_partition_ids(11);
    finish_req.set_timeout_ms(30 * 1000);
    _tablets_channel->add_chunk(nullptr, finish_req, &finish_resp, &close_channel);

    ASSERT_EQ(TStatusCode::OK, finish_resp.status().status_code()) << finish_resp.status().error_msgs(0);
    EXPECT_EQ(legacy_before + 1, m->lake_txn_log_collect_legacy_total.value());
    EXPECT_EQ(per_partition_before, m->lake_txn_log_collect_per_partition_total.value());
}

// Two senders claiming different partitions: sender 0 owns partition 10's
// tablets, sender 1 owns partition 11's tablets. Exercises the scenario the
// fix exists for — sender 1 (non-zero) is the minimum claimant of partition
// 11 and therefore the elected coordinator for it. Each sender's eos should
// return ONLY the logs for partitions it coordinates.
TEST_F(LakeTabletsChannelPerPartitionCoordinatorTest, test_two_senders_split_partitions_each_collects_own) {
    auto* m = RuntimeMetrics::instance();
    int64_t per_partition_before = m->lake_txn_log_collect_per_partition_total.value();
    int64_t orphan_before = m->lake_txn_log_collect_orphan_partition_total.value();

    constexpr int kChunkSize = 128;
    auto chunk = generate_data(kChunkSize);

    // Build two tablet subsets: {10086,10087} in partition 10 (sender 0's)
    // and {10088,10089} in partition 11 (sender 1's).
    auto make_open = [&](int32_t sender_id, int32_t num_senders,
                         const std::vector<std::pair<int64_t, int64_t>>& partition_tablets) {
        PTabletWriterOpenRequest req;
        req.mutable_id()->CopyFrom(_open_request.id());
        req.set_index_id(kIndexId);
        req.set_txn_id(kTxnId);
        req.set_num_senders(num_senders);
        req.set_sender_id(sender_id);
        req.set_need_gen_rollup(false);
        req.set_load_channel_timeout_s(10);
        req.set_is_vectorized(true);
        req.mutable_schema()->CopyFrom(_open_request.schema());
        for (auto& [pid, tid] : partition_tablets) {
            auto* t = req.add_tablets();
            t->set_partition_id(pid);
            t->set_tablet_id(tid);
        }
        req.mutable_lake_tablet_params()->set_write_txn_log(false);
        req.mutable_lake_tablet_params()->set_enable_per_partition_coordinator(true);
        return req;
    };

    PTabletWriterOpenResult open_resp;
    ASSERT_OK(_tablets_channel->open(make_open(0, 2, {{10, 10086}, {10, 10087}}), &open_resp, _schema_param, false));
    PTabletWriterOpenResult inc_resp;
    ASSERT_OK(
            _tablets_channel->incremental_open(make_open(1, 2, {{11, 10088}, {11, 10089}}), &inc_resp, _schema_param));

    std::atomic<int> close_channel_count{0};
    std::atomic<int> sender_0_logs{-1};
    std::atomic<int> sender_1_logs{-1};

    auto sender_task = [&](int sender_id, std::vector<int64_t> tablet_ids, int64_t partition_id) {
        PTabletWriterAddChunkRequest add_req;
        PTabletWriterAddBatchResult add_resp;
        add_req.set_index_id(kIndexId);
        add_req.set_sender_id(sender_id);
        add_req.set_eos(false);
        add_req.set_packet_seq(0);
        add_req.set_timeout_ms(30 * 1000);
        for (int i = 0; i < kChunkSize; i++) {
            // Round-robin across this sender's tablets.
            add_req.add_tablet_ids(tablet_ids[i % tablet_ids.size()]);
            add_req.add_partition_ids(partition_id);
        }
        ASSIGN_OR_ABORT(auto chunk_pb, serde::ProtobufChunkSerde::serialize(chunk));
        add_req.mutable_chunk()->Swap(&chunk_pb);
        bool close_channel = false;
        _tablets_channel->add_chunk(&chunk, add_req, &add_resp, &close_channel);
        ASSERT_TRUE(add_resp.status().status_code() == TStatusCode::OK) << add_resp.status().error_msgs(0);

        PTabletWriterAddChunkRequest fin_req;
        PTabletWriterAddBatchResult fin_resp;
        fin_req.set_index_id(kIndexId);
        fin_req.set_sender_id(sender_id);
        fin_req.set_eos(true);
        fin_req.set_packet_seq(1);
        fin_req.add_partition_ids(partition_id);
        fin_req.set_timeout_ms(30 * 1000);
        _tablets_channel->add_chunk(nullptr, fin_req, &fin_resp, &close_channel);
        ASSERT_TRUE(fin_resp.status().status_code() == TStatusCode::OK) << fin_resp.status().error_msgs(0);
        if (close_channel) {
            close_channel_count.fetch_add(1);
        }
        int logs = fin_resp.lake_tablet_data().txn_logs_size();
        if (sender_id == 0) {
            sender_0_logs.store(logs);
            // Every log this sender returns must belong to partition 10.
            for (int i = 0; i < logs; i++) {
                EXPECT_EQ(10, fin_resp.lake_tablet_data().txn_logs(i).partition_id());
            }
        } else {
            sender_1_logs.store(logs);
            for (int i = 0; i < logs; i++) {
                EXPECT_EQ(11, fin_resp.lake_tablet_data().txn_logs(i).partition_id());
            }
        }
    };

    auto bids = std::vector<bthread_t>{};
    ASSIGN_OR_ABORT(auto b0, bthreads::start_bthread([&] { sender_task(0, {10086, 10087}, 10); }));
    bids.push_back(b0);
    ASSIGN_OR_ABORT(auto b1, bthreads::start_bthread([&] { sender_task(1, {10088, 10089}, 11); }));
    bids.push_back(b1);
    for (auto b : bids) (void)bthread_join(b, nullptr);

    ASSERT_EQ(1, close_channel_count.load());
    // Each coordinator sender sees exactly its partition's writer logs.
    EXPECT_EQ(2, sender_0_logs.load());
    EXPECT_EQ(2, sender_1_logs.load());

    // Two coordinators fired collect → two increments.
    EXPECT_EQ(per_partition_before + 2, m->lake_txn_log_collect_per_partition_total.value());
    // No log's partition should be orphan — every tablet's partition was
    // claimed by its opener.
    EXPECT_EQ(orphan_before, m->lake_txn_log_collect_orphan_partition_total.value());
}

// Regression test for the bug where a non-first-opener's non-incremental open
// was silently no-op'd by LoadChannel::open, leaving its partition claim out of
// `_partition_coordinator`. The repro: sender 1 arrives at the storage BE
// first and is recorded as the partition's only coordinator; sender 0 arrives
// second but its claim was being dropped, so the post-wait election picked
// sender 1 even though sender 0 has the smaller id — txn_logs were returned
// to OlapTableSink 1's NC instead of OlapTableSink 0's, and concurrent writes
// from multiple OlapTableSinks raced to write a partial combined_txn_log on
// shared-data OSS.
//
// With the fix, LoadChannel::open's new else branch invokes
// `LakeTabletsChannel::update_open` for the late-arriving sender, which
// re-runs `_record_coordinator_claims`. This test exercises that path
// directly: simulate sender 1 opening first, then call `update_open` with
// sender 0's params, and assert that sender 0 ends up the coordinator
// (collects all logs) and sender 1 collects nothing.
TEST_F(LakeTabletsChannelPerPartitionCoordinatorTest, test_late_arriving_sender_0_open_claims_via_update_open) {
    auto* m = RuntimeMetrics::instance();
    int64_t per_partition_before = m->lake_txn_log_collect_per_partition_total.value();
    int64_t orphan_before = m->lake_txn_log_collect_orphan_partition_total.value();

    constexpr int kChunkSize = 128;
    auto chunk = generate_data(kChunkSize);

    // Both senders cover the SAME tablet set across two partitions — this
    // mirrors how multiple OlapTableSink instances (different sender_ids) on
    // one FE-coord BE each open all of the storage BE's tablets.
    auto make_open = [&](int32_t sender_id) {
        PTabletWriterOpenRequest req;
        req.mutable_id()->CopyFrom(_open_request.id());
        req.set_index_id(kIndexId);
        req.set_txn_id(kTxnId);
        req.set_num_senders(2);
        req.set_sender_id(sender_id);
        req.set_need_gen_rollup(false);
        req.set_load_channel_timeout_s(10);
        req.set_is_vectorized(true);
        req.mutable_schema()->CopyFrom(_open_request.schema());
        for (auto& [pid, tid] :
             std::vector<std::pair<int64_t, int64_t>>{{10, 10086}, {10, 10087}, {11, 10088}, {11, 10089}}) {
            auto* t = req.add_tablets();
            t->set_partition_id(pid);
            t->set_tablet_id(tid);
        }
        req.mutable_lake_tablet_params()->set_write_txn_log(false);
        req.mutable_lake_tablet_params()->set_enable_per_partition_coordinator(true);
        return req;
    };

    // Sender 1 wins the race to create the channel (simulates the bug
    // trigger: a non-zero sender_id arriving first on this storage BE).
    PTabletWriterOpenResult open_resp;
    ASSERT_OK(_tablets_channel->open(make_open(1), &open_resp, _schema_param, false));

    // Sender 0's non-incremental open arrives second. LoadChannel::open's new
    // else branch funnels it through update_open() so the claim is recorded.
    // Calling update_open directly here is what that else branch boils down to.
    _tablets_channel->update_open(make_open(0));

    std::atomic<int> close_channel_count{0};
    std::atomic<int> sender_0_logs{-1};
    std::atomic<int> sender_1_logs{-1};

    auto sender_task = [&](int sender_id) {
        PTabletWriterAddChunkRequest add_req;
        PTabletWriterAddBatchResult add_resp;
        add_req.set_index_id(kIndexId);
        add_req.set_sender_id(sender_id);
        add_req.set_eos(false);
        add_req.set_packet_seq(0);
        add_req.set_timeout_ms(30 * 1000);
        for (int i = 0; i < kChunkSize; i++) {
            int64_t tablet_id = 10086 + (i % 4);
            add_req.add_tablet_ids(tablet_id);
            add_req.add_partition_ids(tablet_id < 10088 ? 10 : 11);
        }
        ASSIGN_OR_ABORT(auto chunk_pb, serde::ProtobufChunkSerde::serialize(chunk));
        add_req.mutable_chunk()->Swap(&chunk_pb);
        bool close_channel = false;
        _tablets_channel->add_chunk(&chunk, add_req, &add_resp, &close_channel);
        ASSERT_EQ(TStatusCode::OK, add_resp.status().status_code()) << add_resp.status().error_msgs(0);

        PTabletWriterAddChunkRequest fin_req;
        PTabletWriterAddBatchResult fin_resp;
        fin_req.set_index_id(kIndexId);
        fin_req.set_sender_id(sender_id);
        fin_req.set_eos(true);
        fin_req.set_packet_seq(1);
        fin_req.add_partition_ids(10);
        fin_req.add_partition_ids(11);
        fin_req.set_timeout_ms(30 * 1000);
        _tablets_channel->add_chunk(nullptr, fin_req, &fin_resp, &close_channel);
        ASSERT_EQ(TStatusCode::OK, fin_resp.status().status_code()) << fin_resp.status().error_msgs(0);
        if (close_channel) {
            close_channel_count.fetch_add(1);
        }
        int logs = fin_resp.lake_tablet_data().txn_logs_size();
        (sender_id == 0 ? sender_0_logs : sender_1_logs).store(logs);
    };

    auto bids = std::vector<bthread_t>{};
    ASSIGN_OR_ABORT(auto b0, bthreads::start_bthread([&] { sender_task(0); }));
    bids.push_back(b0);
    ASSIGN_OR_ABORT(auto b1, bthreads::start_bthread([&] { sender_task(1); }));
    bids.push_back(b1);
    for (auto b : bids) (void)bthread_join(b, nullptr);

    ASSERT_EQ(1, close_channel_count.load());

    // Smallest sender_id wins after update_open recorded sender 0's claim.
    // Sender 0 must collect ALL 4 tablet logs; sender 1 must collect none.
    // Without the fix, sender 0_logs would be 0 (claim never recorded) and
    // sender 1 would be the one returning logs, which is the bug.
    EXPECT_EQ(4, sender_0_logs.load());
    EXPECT_EQ(0, sender_1_logs.load());

    // Exactly one coordinator (sender 0) fired the collect path.
    EXPECT_EQ(per_partition_before + 1, m->lake_txn_log_collect_per_partition_total.value());
    EXPECT_EQ(orphan_before, m->lake_txn_log_collect_orphan_partition_total.value());
}

TEST_F(LakeTabletsChannelTest, test_open_with_global_dict_words) {
    auto open_request = _open_request;
    open_request.set_num_senders(1);
    auto* slot = open_request.mutable_schema()->mutable_slot_descs(1);
    slot->add_global_dict_words("dict_word_alpha");
    slot->add_global_dict_words("dict_word_beta_16");
    slot->set_global_dict_version(3);
    slot->set_global_dict_content_identity(42);

    ASSERT_OK(_tablets_channel->open(open_request, &_open_response, _schema_param, false));
}
} // namespace starrocks
