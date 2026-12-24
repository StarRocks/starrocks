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

#include "data_workflows/migration/engine_storage_migration_task.h"

#include <butil/file_util.h>
#include <butil/files/file_path.h>
#include <curl/curl.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <bit>
#include <ctime>
#include <limits>
#include <map>
#include <optional>
#include <utility>

#include "base/path/file_util.h"
#include "base/testutil/assert.h"
#include "base/testutil/sync_point.h"
#include "base/time/timezone_utils.h"
#include "base/utility/defer_op.h"
#include "column/chunk_factory.h"
#include "column/geo_column.h"
#include "column/nullable_column.h"
#include "common/config_exec_env_fwd.h"
#include "common/config_exec_fwd.h"
#include "common/config_lake_fwd.h"
#include "common/config_path_fwd.h"
#include "common/config_rowset_fwd.h"
#include "common/config_storage_fwd.h"
#include "common/glog_init.h"
#include "common/metrics/process_metrics_registry.h"
#include "common/system/cpu_info.h"
#include "common/system/disk_info.h"
#include "common/system/mem_info.h"
#include "common/thread/priority_thread_pool.hpp"
#include "compute_env/compute_env.h"
#include "exec/exec_env.h"
#include "exec/pipeline/driver_executor_factory.h"
#include "exec/pipeline/driver_queue_factory.h"
#include "exec/pipeline/query_context.h"
#include "exec_primitive/pipeline/primitives/pipeline_metrics.h"
#include "fs/fs_util.h"
#include "gutil/endian.h"
#include "platform/key_cache.h"
#include "platform/platform_env.h"
#include "platform/store_path.h"
#include "platform/user_function_cache.h"
#include "runtime/chunk_helper.h"
#include "runtime/current_thread.h"
#include "runtime/descriptor_helper.h"
#include "runtime/descriptors.h"
#include "runtime/mem_tracker.h"
#include "runtime/runtime_state.h"
#include "storage/chunk_helper.h"
#include "storage/delta_writer.h"
#include "storage/lake/metacache.h"
#include "storage/lake/tablet_manager.h"
#include "storage/options.h"
#include "storage/protobuf_file.h"
#include "storage/rowset/rowset_factory.h"
#include "storage/rowset/rowset_options.h"
#include "storage/rowset/rowset_writer.h"
#include "storage/rowset/rowset_writer_context.h"
#include "storage/snapshot_manager.h"
#include "storage/storage_engine.h"
#include "storage/storage_env.h"
#include "storage/tablet_meta_manager.h"
#include "storage/update_manager.h"
#include "testutil/exprs_test_helper.h"
#include "types/geo_wkb.h"
#include "types/time_types.h"

namespace starrocks {

class EngineStorageMigrationTaskTest : public testing::Test {
public:
    static void SetUpTestCase() { init(); }

    static void TearDownTestCase() { config::enable_event_based_compaction_framework = true; }

    static TabletSharedPtr create_pk_tablet(int64_t tablet_id, int32_t schema_hash) {
        TCreateTabletReq request;
        request.tablet_id = tablet_id;
        request.__set_version(1);
        request.__set_version_hash(0);
        request.tablet_schema.schema_hash = schema_hash;
        request.tablet_schema.short_key_column_count = 1;
        request.tablet_schema.keys_type = TKeysType::PRIMARY_KEYS;
        request.tablet_schema.storage_type = TStorageType::COLUMN;

        TColumn k1;
        k1.column_name = "pk";
        k1.__set_is_key(true);
        k1.__set_type_desc(ExprsTestHelper::BigIntTTypeDesc);
        request.tablet_schema.columns.push_back(k1);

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
        return StorageEngine::instance()->tablet_manager()->get_tablet(tablet_id, false);
    }

    static RowsetSharedPtr create_pk_rowset(const TabletSharedPtr& tablet, const vector<int64_t>& keys) {
        RowsetWriterContext writer_context;
        RowsetId rowset_id = StorageEngine::instance()->next_rowset_id();
        writer_context.rowset_id = rowset_id;
        writer_context.tablet_id = tablet->tablet_id();
        writer_context.tablet_schema_hash = tablet->schema_hash();
        writer_context.partition_id = 0;
        writer_context.rowset_path_prefix = tablet->schema_hash_path();
        writer_context.rowset_state = COMMITTED;
        writer_context.tablet_schema = tablet->tablet_schema();
        writer_context.version.first = 0;
        writer_context.version.second = 0;
        writer_context.segments_overlap = NONOVERLAPPING;
        std::unique_ptr<RowsetWriter> writer;
        EXPECT_TRUE(RowsetFactory::create_rowset_writer(writer_context, &writer).ok());

        auto schema = ChunkHelper::convert_schema(tablet->tablet_schema());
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
        if (!keys.empty()) {
            CHECK_OK(writer->flush_chunk(*chunk));
        } else {
            CHECK_OK(writer->flush());
        }
        return *writer->build();
    }

    static void init() {
        config::enable_event_based_compaction_framework = false;
        config::enable_transparent_data_encryption = true;
        // add encryption keys
        EncryptionKeyPB pb;
        pb.set_id(EncryptionKey::DEFAULT_MASTER_KYE_ID);
        pb.set_type(EncryptionKeyTypePB::NORMAL_KEY);
        pb.set_algorithm(EncryptionAlgorithmPB::AES_128);
        pb.set_plain_key("0000000000000000");
        std::unique_ptr<EncryptionKey> root_encryption_key = EncryptionKey::create_from_pb(pb).value();
        auto val_st = root_encryption_key->generate_key();
        EXPECT_TRUE(val_st.ok());
        std::unique_ptr<EncryptionKey> encryption_key = std::move(val_st.value());
        encryption_key->set_id(2);
        KeyCache::instance().add_key(root_encryption_key);
        KeyCache::instance().add_key(encryption_key);

        /*
            create duplicated key tablet
        */
        TCreateTabletReq request;
        set_default_create_tablet_request(&request);
        auto res = StorageEngine::instance()->create_tablet(request);
        ASSERT_TRUE(res.ok()) << res.to_string();
        TabletManager* tablet_manager = starrocks::StorageEngine::instance()->tablet_manager();
        TabletSharedPtr tablet = tablet_manager->get_tablet(12345);
        ASSERT_TRUE(tablet != nullptr);
        const TabletSchemaCSPtr& tablet_schema = tablet->tablet_schema();

        // create rowset
        RowsetWriterContext rowset_writer_context;
        create_rowset_writer_context(&rowset_writer_context, tablet->schema_hash_path(), tablet_schema);
        std::unique_ptr<RowsetWriter> rowset_writer;
        ASSERT_TRUE(RowsetFactory::create_rowset_writer(rowset_writer_context, &rowset_writer).ok());

        rowset_writer_add_rows(rowset_writer, tablet_schema);
        rowset_writer->flush();
        RowsetSharedPtr src_rowset = *rowset_writer->build();
        ASSERT_TRUE(src_rowset != nullptr);
        RowsetId src_rowset_id;
        src_rowset_id.init(10000);
        ASSERT_EQ(src_rowset_id, src_rowset->rowset_id());
        ASSERT_EQ(1024, src_rowset->num_rows());

        // add rowset to tablet
        auto st = tablet->add_rowset(src_rowset, true);
        ASSERT_TRUE(st.ok()) << st;
        sleep(2);

        /*
            create primary key tablet
        */
        TabletSharedPtr tablet_pk = create_pk_tablet(99999, 9999);
        tablet_pk->set_enable_persistent_index(false);
        const int N = 8000;
        std::vector<int64_t> keys;
        for (int i = 0; i < N; i++) {
            keys.push_back(i);
        }
        auto rs0 = create_pk_rowset(tablet_pk, keys);
        ASSERT_TRUE(tablet_pk->rowset_commit(2, rs0).ok());
        ASSERT_EQ(2, tablet_pk->updates()->max_version());
        auto rs1 = create_pk_rowset(tablet_pk, keys);
        ASSERT_TRUE(tablet_pk->rowset_commit(3, rs1).ok());
        ASSERT_EQ(3, tablet_pk->updates()->max_version());
        auto rs2 = create_pk_rowset(tablet_pk, keys);
        ASSERT_TRUE(tablet_pk->rowset_commit(4, rs2).ok());
        ASSERT_EQ(4, tablet_pk->updates()->max_version());

        /*
            create primary key empty tablet
        */
        TabletSharedPtr tablet_pk_empty = create_pk_tablet(66669, 6669);
        tablet_pk_empty->set_enable_persistent_index(false);

        sleep(2);
    }

    static void set_default_create_tablet_request(TCreateTabletReq* request) {
        request->tablet_id = 12345;
        request->__set_version(1);
        request->__set_version_hash(0);
        request->tablet_schema.schema_hash = 1111;
        request->tablet_schema.short_key_column_count = 2;
        request->tablet_schema.keys_type = TKeysType::DUP_KEYS;
        request->tablet_schema.storage_type = TStorageType::COLUMN;

        TColumn k1;
        k1.column_name = "k1";
        k1.__set_is_key(true);
        k1.__set_type_desc(ExprsTestHelper::IntTTypeDesc);
        request->tablet_schema.columns.push_back(k1);

        TColumn k2;
        k2.column_name = "k2";
        k2.__set_is_key(true);
        k2.__set_type_desc(ExprsTestHelper::create_scalar_type_desc(TPrimitiveType::VARCHAR, 64));
        k2.__set_index_len(0);
        request->tablet_schema.columns.push_back(k2);

        TColumn v;
        v.column_name = "v1";
        v.__set_is_key(false);
        v.__set_type_desc(ExprsTestHelper::IntTTypeDesc);
        v.__set_aggregation_type(TAggregationType::SUM);
        request->tablet_schema.columns.push_back(v);
    }

    static void create_rowset_writer_context(RowsetWriterContext* rowset_writer_context,
                                             const std::string& schema_hash_path,
                                             const TabletSchemaCSPtr& tablet_schema) {
        RowsetId rowset_id;
        rowset_id.init(10000);
        rowset_writer_context->rowset_id = rowset_id;
        rowset_writer_context->tablet_id = 12345;
        rowset_writer_context->tablet_schema_hash = 1111;
        rowset_writer_context->partition_id = 10;
        rowset_writer_context->rowset_path_prefix = schema_hash_path;
        rowset_writer_context->rowset_state = VISIBLE;
        rowset_writer_context->tablet_schema = tablet_schema;
        rowset_writer_context->version.first = 2;
        rowset_writer_context->version.second = 2;
    }

    static void rowset_writer_add_rows(std::unique_ptr<RowsetWriter>& writer, const TabletSchemaCSPtr& tablet_schema) {
        std::vector<std::string> test_data;
        auto schema = ChunkHelper::convert_schema(tablet_schema);
        auto chunk = ChunkFactory::new_chunk(schema, 1024);
        for (size_t i = 0; i < 1024; ++i) {
            test_data.push_back("well" + std::to_string(i));
            auto cols = chunk->columns();
            cols[0]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i)));
            Slice field_1(test_data[i]);
            cols[1]->as_mutable_ptr()->append_datum(Datum(field_1));
            cols[2]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(10000 + i)));
        }
        auto st = writer->add_chunk(*chunk);
        ASSERT_TRUE(st.ok()) << st.to_string() << ", version:" << writer->version();
    }

    TSlotDescriptor _create_slot_desc(LogicalType type, const std::string& col_name, int col_pos) {
        TSlotDescriptorBuilder builder;

        if (type == LogicalType::TYPE_VARCHAR || type == LogicalType::TYPE_CHAR) {
            return builder.string_type(1024).column_name(col_name).column_pos(col_pos).nullable(false).build();
        } else {
            return builder.type(type).column_name(col_name).column_pos(col_pos).nullable(false).build();
        }
    }

    TupleDescriptor* _create_tuple_desc() {
        TDescriptorTableBuilder table_builder;
        TTupleDescriptorBuilder tuple_builder;

        for (size_t i = 0; i < 3; i++) {
            tuple_builder.add_slot(_create_slot_desc(_primitive_type[i], _names[i], i));
        }

        tuple_builder.build(&table_builder);

        std::vector<TTupleId> row_tuples = std::vector<TTupleId>{0};
        DescriptorTbl* tbl = nullptr;
        DescriptorTbl::create(&_runtime_state, &_pool, table_builder.desc_tbl(), &tbl, config::vector_chunk_size);

        auto* tuple_desc = tbl->get_tuple_descriptor(row_tuples[0]);

        return tuple_desc;
    }

    TupleDescriptor* _create_tuple_desc_pk() {
        TDescriptorTableBuilder table_builder;
        TTupleDescriptorBuilder tuple_builder;

        {
            TSlotDescriptorBuilder builder;
            tuple_builder.add_slot(
                    builder.type(LogicalType::TYPE_BIGINT).column_name("pk").column_pos(0).nullable(false).build());
        }
        {
            TSlotDescriptorBuilder builder;
            tuple_builder.add_slot(
                    builder.type(LogicalType::TYPE_SMALLINT).column_name("v1").column_pos(1).nullable(false).build());
        }
        {
            TSlotDescriptorBuilder builder;
            tuple_builder.add_slot(
                    builder.type(LogicalType::TYPE_INT).column_name("v2").column_pos(2).nullable(false).build());
        }

        tuple_builder.build(&table_builder);

        std::vector<TTupleId> row_tuples = std::vector<TTupleId>{0};
        DescriptorTbl* tbl = nullptr;
        DescriptorTbl::create(&_runtime_state, &_pool, table_builder.desc_tbl(), &tbl, config::vector_chunk_size);

        auto* tuple_desc = tbl->get_tuple_descriptor(row_tuples[0]);

        return tuple_desc;
    }

    void do_cycle_migration(int64_t tablet_id, int32_t schema_hash) {
        TabletManager* tablet_manager = starrocks::StorageEngine::instance()->tablet_manager();
        TabletSharedPtr tablet = tablet_manager->get_tablet(tablet_id);
        ASSERT_TRUE(tablet != nullptr);
        ASSERT_EQ(tablet->tablet_id(), tablet_id);
        DataDir* source_path = tablet->data_dir();
        tablet.reset();
        DataDir* dest_path = nullptr;
        DataDir* data_dir_1 = starrocks::StorageEngine::instance()->get_stores()[0];
        DataDir* data_dir_2 = starrocks::StorageEngine::instance()->get_stores()[1];
        if (source_path == data_dir_1) {
            dest_path = data_dir_2;
        } else {
            dest_path = data_dir_1;
        }
        EngineStorageMigrationTask migration_task(tablet_id, schema_hash, dest_path, false);
        ASSERT_OK(migration_task.execute());
        ASSERT_GT(migration_task.get_copy_size(), 0);
        ASSERT_GE(migration_task.get_copy_time_ms(), 0);
        // sleep 2 second for add latency for load
        sleep(2);
        EngineStorageMigrationTask migration_task_2(tablet_id, schema_hash, source_path, false);
        ASSERT_OK(migration_task_2.execute());
        ASSERT_GT(migration_task_2.get_copy_size(), 0);
        ASSERT_GE(migration_task_2.get_copy_time_ms(), 0);
    }

    void do_chain_path_migration(int64_t tablet_id, int32_t schema_hash) {
        TabletManager* tablet_manager = starrocks::StorageEngine::instance()->tablet_manager();
        TabletSharedPtr tablet = tablet_manager->get_tablet(tablet_id);
        ASSERT_TRUE(tablet != nullptr);
        ASSERT_EQ(tablet->tablet_id(), tablet_id);
        DataDir* source_dir = tablet->data_dir();
        tablet.reset();

        std::vector<DataDir*> dest_dir;
        for (const auto& dir : starrocks::StorageEngine::instance()->get_stores()) {
            if (dir != source_dir) {
                dest_dir.push_back(dir);
            }
        }

        EngineStorageMigrationTask migration_task_1(tablet_id, schema_hash, dest_dir[0], false);
        ASSERT_OK(migration_task_1.execute());

        // sleep 2 second for add latency for load
        sleep(2);
        EngineStorageMigrationTask migration_task_2(tablet_id, schema_hash, dest_dir[1], false);
        ASSERT_OK(migration_task_2.execute());

        // sleep 2 second for add latency for load
        sleep(2);
        EngineStorageMigrationTask migration_task_3(tablet_id, schema_hash, dest_dir[0], false);
        ASSERT_OK(migration_task_3.execute());
    }

    void do_migration_fail(int64_t tablet_id, int32_t schema_hash) {
        TabletManager* tablet_manager = starrocks::StorageEngine::instance()->tablet_manager();
        TabletSharedPtr tablet = tablet_manager->get_tablet(tablet_id);
        ASSERT_TRUE(tablet != nullptr);
        ASSERT_EQ(tablet->tablet_id(), tablet_id);
        DataDir* source_path = tablet->data_dir();
        tablet.reset();
        DataDir* dest_path = nullptr;
        DataDir* data_dir_1 = starrocks::StorageEngine::instance()->get_stores()[0];
        DataDir* data_dir_2 = starrocks::StorageEngine::instance()->get_stores()[1];
        if (source_path == data_dir_1) {
            dest_path = data_dir_2;
        } else {
            dest_path = data_dir_1;
        }
        EngineStorageMigrationTask migration_task(tablet_id, schema_hash, dest_path, false);
        auto st = migration_task.execute();
        ASSERT_FALSE(st.ok());
    }

private:
    LogicalType _primitive_type[3] = {LogicalType::TYPE_INT, LogicalType::TYPE_VARCHAR, LogicalType::TYPE_INT};

    std::string _names[3] = {"k1", "k2", "v1"};
    RuntimeState _runtime_state;
    ObjectPool _pool;
};

namespace {

constexpr int64_t kFirstGeoVersion = 2;
constexpr int64_t kLastGeoVersion = 3;
constexpr int32_t kGeoSchemaHash = 6789;
constexpr int64_t kGeoSchemaId = 67890;
constexpr size_t kFirstGeoColumn = 2;
constexpr int kRowsPerGeoRowset = 2;
constexpr size_t kNumGeoColumns = 4;

const std::array<GeoTypeDescriptor, kNumGeoColumns> kGeoDescriptors{{
        {GEO_LOGICAL_TYPE_GEOGRAPHY, GEO_EDGE_ALGORITHM_SPHERICAL, "OGC:CRS84", 4326},
        {GEO_LOGICAL_TYPE_GEOMETRY, GEO_EDGE_ALGORITHM_PLANAR, "EPSG:3857", 3857},
        {GEO_LOGICAL_TYPE_GEOMETRY, GEO_EDGE_ALGORITHM_PLANAR, "EPSG:03857", 3857},
        {GEO_LOGICAL_TYPE_GEOMETRY, GEO_EDGE_ALGORITHM_PLANAR, "LOCAL:CITY", std::nullopt},
}};

using GeoRows = std::array<std::array<std::optional<std::string>, kNumGeoColumns>, 4>;
using VersionRowsets = std::map<Version, std::string>;

GeoRows geo_rows() {
    GeoRows rows;
    for (size_t key = 0; key < rows.size(); ++key) {
        for (size_t col = 0; col < kNumGeoColumns; ++col) {
            if (col == key) {
                continue;
            }
            const bool empty = col == (key + 1) % kNumGeoColumns;
            const bool little_endian = (key + col) % 2 == 0;
            const double x = empty ? std::numeric_limits<double>::quiet_NaN() : 8.0 * key + col;
            const double y = empty ? x : x + 0.5;
            std::array<uint8_t, kWkbXyPointSize> bytes;
            bytes.front() = little_endian ? 1 : 0;
            const auto store32 = little_endian ? LittleEndian::Store32 : BigEndian::Store32;
            const auto store64 = little_endian ? LittleEndian::Store64 : BigEndian::Store64;
            store32(bytes.data() + kWkbTypeOffset, wkb_type_code(WkbGeometryType::POINT));
            store64(bytes.data() + kWkbHeaderSize, std::bit_cast<uint64_t>(x));
            store64(bytes.data() + kWkbHeaderSize + sizeof(double), std::bit_cast<uint64_t>(y));
            rows[key][col].emplace(reinterpret_cast<const char*>(bytes.data()), bytes.size());
        }
    }
    return rows;
}

void create_geo_tablet(int64_t tablet_id, const GeoRows& rows, TabletSharedPtr* tablet,
                       VersionRowsets* source_rowsets) {
    auto* engine = StorageEngine::instance();
    TCreateTabletReq request;
    request.tablet_id = tablet_id;
    request.__set_version(1);
    request.tablet_schema.schema_hash = kGeoSchemaHash;
    request.tablet_schema.__set_id(kGeoSchemaId);
    request.tablet_schema.keys_type = TKeysType::DUP_KEYS;
    request.tablet_schema.short_key_column_count = 1;
    request.tablet_schema.storage_type = TStorageType::COLUMN;

    for (const char* name : {"k", "v"}) {
        TColumn& column = request.tablet_schema.columns.emplace_back();
        column.column_name = name;
        column.__set_is_key(request.tablet_schema.columns.size() == 1);
        column.__set_type_desc(ExprsTestHelper::IntTTypeDesc);
    }
    for (size_t col = 0; col < kGeoDescriptors.size(); ++col) {
        TColumn& column = request.tablet_schema.columns.emplace_back();
        column.column_name = fmt::format("geo{}", col);
        column.__set_is_allow_null(true);
        auto type = ExprsTestHelper::create_scalar_type_desc(col == 0 ? TPrimitiveType::GEOGRAPHY
                                                                      : TPrimitiveType::GEOMETRY);
        type.types.front().scalar_type.__set_geo(kGeoDescriptors[col].to_thrift());
        column.__set_type_desc(type);
    }

    ASSERT_OK(engine->create_tablet(request));
    *tablet = engine->tablet_manager()->get_tablet(tablet_id);
    ASSERT_NE(nullptr, *tablet);
    const auto schema = ChunkHelper::convert_schema((*tablet)->tablet_schema());
    for (int64_t version = kFirstGeoVersion; version <= kLastGeoVersion; ++version) {
        RowsetWriterContext context;
        context.rowset_id = engine->next_rowset_id();
        context.tablet_id = tablet_id;
        context.tablet_schema_hash = kGeoSchemaHash;
        context.rowset_path_prefix = (*tablet)->schema_hash_path();
        context.rowset_state = VISIBLE;
        context.tablet_schema = (*tablet)->tablet_schema();
        context.version = {version, version};
        context.segments_overlap = NONOVERLAPPING;
        std::unique_ptr<RowsetWriter> writer;
        ASSERT_OK(RowsetFactory::create_rowset_writer(context, &writer));
        for (int i = 0; i < kRowsPerGeoRowset; ++i) {
            const int key = (version - kFirstGeoVersion) * kRowsPerGeoRowset + i;
            auto chunk = ChunkFactory::new_chunk(schema, 1);
            chunk->get_column_raw_ptr_by_index(0)->append_datum(Datum(key));
            chunk->get_column_raw_ptr_by_index(1)->append_datum(Datum(100 + key));
            for (size_t col = 0; col < kNumGeoColumns; ++col) {
                const auto& value = rows[key][col];
                chunk->get_column_raw_ptr_by_index(kFirstGeoColumn + col)
                        ->append_datum(value ? Datum(Slice(*value)) : Datum());
            }
            ASSERT_OK(writer->flush_chunk(*chunk));
        }
        auto rowset = writer->build();
        ASSERT_OK(rowset.status());
        ASSERT_EQ(kRowsPerGeoRowset, rowset.value()->num_rows());
        ASSERT_EQ(kRowsPerGeoRowset, rowset.value()->num_segments());
        ASSERT_OK((*tablet)->add_inc_rowset(rowset.value(), version));
    }
    std::vector<RowsetSharedPtr> rowsets;
    ASSERT_OK((*tablet)->capture_consistent_rowsets({0, kLastGeoVersion}, &rowsets));
    ASSERT_EQ(3, rowsets.size());
    for (const auto& rowset : rowsets) {
        source_rowsets->emplace(rowset->version(), rowset->rowset_id().to_string());
    }
}

void check_geo_schema(const TabletSchemaPB& schema) {
    EXPECT_EQ(kGeoSchemaId, schema.id());
    EXPECT_EQ(DUP_KEYS, schema.keys_type());
    ASSERT_EQ(kFirstGeoColumn + kNumGeoColumns, schema.column_size());
    for (int col = 0; col < schema.column_size(); ++col) {
        const auto& column = schema.column(col);
        EXPECT_EQ(col, column.unique_id());
        EXPECT_EQ(col >= kFirstGeoColumn, column.is_nullable());
    }
    for (size_t col = 0; col < kNumGeoColumns; ++col) {
        const auto& column = schema.column(kFirstGeoColumn + col);
        EXPECT_EQ(col == 0 ? "GEOGRAPHY" : "GEOMETRY", column.type());
        ASSERT_TRUE(column.has_geo());
        EXPECT_EQ(kGeoDescriptors[col], GeoTypeDescriptor::from_protobuf(column.geo()));
    }
}

void check_geo_rowsets(const TabletMetaPB& metadata, const google::protobuf::RepeatedPtrField<RowsetMetaPB>& rowsets,
                       VersionRowsets source_rowsets, const std::string& path, const GeoRows& expected) {
    ASSERT_NO_FATAL_FAILURE(check_geo_schema(metadata.schema()));
    const auto tablet_schema = TabletSchema::create(metadata.schema());
    const auto schema = ChunkHelper::convert_schema(tablet_schema);
    ASSERT_EQ(source_rowsets.size(), rowsets.size());
    for (const auto& pb : rowsets) {
        const Version version{pb.start_version(), pb.end_version()};
        SCOPED_TRACE(version);
        const auto source = source_rowsets.find(version);
        ASSERT_NE(source_rowsets.end(), source);
        EXPECT_EQ(metadata.tablet_id(), pb.tablet_id());
        EXPECT_EQ(metadata.schema_hash(), pb.tablet_schema_hash());
        EXPECT_NE(source->second, pb.rowset_id());
        source_rowsets.erase(source);
        ASSERT_TRUE(pb.has_tablet_schema());
        ASSERT_NO_FATAL_FAILURE(check_geo_schema(pb.tablet_schema()));

        const bool initial = version.first == 0;
        ASSERT_EQ(initial ? 0 : kRowsPerGeoRowset, pb.num_segments());
        ASSERT_EQ(initial ? 0 : kRowsPerGeoRowset, pb.num_rows());
        auto rowset_meta = std::make_shared<RowsetMeta>(pb);
        for (int segment = 0; segment < pb.num_segments(); ++segment) {
            EXPECT_TRUE(fs::path_exist(Rowset::segment_file_path(path, rowset_meta->rowset_id(), segment)));
        }
        RowsetSharedPtr rowset;
        ASSERT_OK(RowsetFactory::create_rowset(tablet_schema, path, rowset_meta, &rowset, nullptr));
        RowsetReadOptions options;
        OlapReaderStatistics stats;
        options.stats = &stats;
        options.tablet_schema = tablet_schema;
        auto read = rowset->new_iterator(schema, options);
        ASSERT_OK(read.status());
        auto iter = std::move(read).value();
        DeferOp close([&] { iter->close(); });
        auto chunk = ChunkFactory::new_chunk(schema, kRowsPerGeoRowset);
        std::array<bool, kRowsPerGeoRowset> seen{};
        while (true) {
            auto status = iter->get_next(chunk.get());
            if (status.is_end_of_file()) {
                break;
            }
            ASSERT_OK(status);
            ASSERT_FALSE(initial);
            for (size_t row = 0; row < chunk->num_rows(); ++row) {
                const auto key = chunk->get_column_by_index(0)->get(row).get_int32();
                const int first_key = (version.first - kFirstGeoVersion) * kRowsPerGeoRowset;
                ASSERT_GE(key, first_key);
                ASSERT_LT(key, first_key + kRowsPerGeoRowset);
                ASSERT_FALSE(seen[key - first_key]);
                seen[key - first_key] = true;
                EXPECT_EQ(100 + key, chunk->get_column_by_index(1)->get(row).get_int32());
                for (size_t col = 0; col < kNumGeoColumns; ++col) {
                    const auto* value = chunk->get_column_by_index(kFirstGeoColumn + col).get();
                    ASSERT_TRUE(value->is_nullable());
                    const auto* nullable = down_cast<const NullableColumn*>(value);
                    const auto* geo = down_cast<const GeoColumn*>(nullable->data_column().get());
                    EXPECT_EQ(kGeoDescriptors[col], geo->descriptor().type);
                    const auto& payload = expected[key][col];
                    ASSERT_EQ(!payload.has_value(), nullable->is_null(row));
                    if (payload) {
                        EXPECT_EQ(Slice(*payload), geo->get_wkb(row));
                    }
                }
            }
            chunk->reset();
        }
        EXPECT_EQ(initial ? 0 : kRowsPerGeoRowset, std::count(seen.begin(), seen.end(), true));
    }
    EXPECT_TRUE(source_rowsets.empty());
}

void check_geo_snapshot(int64_t tablet_id, bool incremental) {
    auto rows = geo_rows();
    VersionRowsets source_rowsets;
    TabletSharedPtr tablet;
    ASSERT_NO_FATAL_FAILURE(create_geo_tablet(tablet_id, rows, &tablet, &source_rowsets));
    auto* snapshots = SnapshotManager::instance();
    constexpr int64_t timeout_seconds = 60;
    auto snapshot = incremental ? snapshots->snapshot_incremental(tablet, {kLastGeoVersion}, timeout_seconds)
                                : snapshots->snapshot_full(tablet, kLastGeoVersion, timeout_seconds);
    ASSERT_OK(snapshot.status());
    DeferOp release([&] { EXPECT_OK(snapshots->release_snapshot(snapshot.value())); });
    const auto path = snapshots->get_schema_hash_full_path(tablet, snapshot.value());
    const auto staged = snapshot.value() + "/download";
    ASSERT_OK(fs::create_directories(staged));
    const auto header = TabletMeta::construct_header_file_path(staged, tablet_id);
    TabletMetaPB pb;
    ASSERT_OK(ProtobufFileWithHeader(TabletMeta::construct_header_file_path(path, tablet_id)).load(&pb));
    ASSERT_EQ(incremental ? 0 : 3, pb.rs_metas_size());
    ASSERT_EQ(incremental ? 1 : 0, pb.inc_rs_metas_size());

    std::vector<std::string> files;
    ASSERT_OK(FileSystem::Default()->get_children(path, &files));
    for (const auto& file : files) {
        ASSERT_OK(fs::copy_file(path + "/" + file, staged + "/" + file).status());
    }
    ASSERT_OK(snapshots->convert_rowset_ids(staged, tablet_id, kGeoSchemaHash));
    ASSERT_OK(ProtobufFileWithHeader(header).load(&pb));
    EXPECT_EQ(tablet_id, pb.tablet_id());
    EXPECT_EQ(kGeoSchemaHash, pb.schema_hash());
    ASSERT_EQ(incremental ? 0 : 3, pb.rs_metas_size());
    ASSERT_EQ(incremental ? 1 : 0, pb.inc_rs_metas_size());
    if (incremental) {
        const Version version{kLastGeoVersion, kLastGeoVersion};
        source_rowsets = {{version, source_rowsets.at(version)}};
    }
    check_geo_rowsets(pb, incremental ? pb.inc_rs_metas() : pb.rs_metas(), std::move(source_rowsets), staged, rows);
}

} // namespace

TEST_F(EngineStorageMigrationTaskTest, native_geo_data_dir_migration) {
    constexpr int64_t tablet_id = 56401;
    auto rows = geo_rows();
    VersionRowsets source_rowsets;
    TabletSharedPtr tablet;
    ASSERT_NO_FATAL_FAILURE(create_geo_tablet(tablet_id, rows, &tablet, &source_rowsets));

    auto* engine = StorageEngine::instance();
    const auto stores = engine->get_stores();
    auto* source = tablet->data_dir();
    auto* destination = stores[0] == source ? stores[1] : stores[0];
    const auto source_path = tablet->schema_hash_path();
    const auto source_uid = tablet->tablet_uid();
    // At equal versions, TabletManager admits the copy only if its newest rowset is newer.
    tablet->rowset_with_max_version()->rowset_meta()->set_creation_time(std::time(nullptr) - 1);
    tablet.reset();

    EngineStorageMigrationTask migration(tablet_id, kGeoSchemaHash, destination, false);
    ASSERT_OK(migration.execute());
    ASSERT_GT(migration.get_copy_size(), 0);
    auto migrated = engine->tablet_manager()->get_tablet(tablet_id);
    ASSERT_NE(nullptr, migrated);
    ASSERT_EQ(destination, migrated->data_dir());
    EXPECT_NE(source_path, migrated->schema_hash_path());
    EXPECT_NE(source_uid, migrated->tablet_uid());

    // Read the stored protobuf before schema interning can reuse the source schema.
    TabletMetaPB pb;
    ASSERT_OK(TabletMetaManager::walk(destination->get_meta(), [&](long id, long hash, std::string_view data) {
        if (id != tablet_id || hash != kGeoSchemaHash) {
            return true;
        }
        EXPECT_TRUE(pb.ParseFromArray(data.data(), data.size()));
        return false;
    }));
    ASSERT_EQ(tablet_id, pb.tablet_id());
    EXPECT_EQ(kGeoSchemaHash, pb.schema_hash());
    EXPECT_EQ(migrated->tablet_uid(), TabletUid(pb.tablet_uid()));
    check_geo_rowsets(pb, pb.rs_metas(), std::move(source_rowsets), migrated->schema_hash_path(), rows);
}

TEST_F(EngineStorageMigrationTaskTest, native_geo_full_snapshot) {
    check_geo_snapshot(56402, false);
}

TEST_F(EngineStorageMigrationTaskTest, native_geo_incremental_snapshot) {
    check_geo_snapshot(56403, true);
}

TEST_F(EngineStorageMigrationTaskTest, test_cycle_migration) {
    do_cycle_migration(12345, 1111);
}

TEST_F(EngineStorageMigrationTaskTest, test_cycle_migration_pk) {
    do_cycle_migration(99999, 9999);
}

TEST_F(EngineStorageMigrationTaskTest, test_chain_path_migration) {
    do_chain_path_migration(12345, 1111);
}

TEST_F(EngineStorageMigrationTaskTest, test_chain_path_migration_pk) {
    do_chain_path_migration(99999, 9999);
}

TEST_F(EngineStorageMigrationTaskTest, test_concurrent_ingestion_and_migration) {
    TabletManager* tablet_manager = starrocks::StorageEngine::instance()->tablet_manager();
    TabletUid old_tablet_uid;
    {
        TabletSharedPtr tablet = tablet_manager->get_tablet(12345);
        old_tablet_uid = tablet->tablet_uid();
    }
    DeltaWriterOptions writer_options;
    writer_options.tablet_id = 12345;
    writer_options.schema_hash = 1111;
    writer_options.txn_id = 2222;
    writer_options.partition_id = 10;
    writer_options.load_id.set_hi(1000);
    writer_options.load_id.set_lo(2222);
    TupleDescriptor* tuple_desc = _create_tuple_desc();
    writer_options.slots = &tuple_desc->slots();

    {
        MemTracker mem_checker(1024 * 1024 * 1024);
        auto writer_status = DeltaWriter::open(writer_options, &mem_checker);
        ASSERT_TRUE(writer_status.ok());
        auto delta_writer = std::move(writer_status.value());
        ASSERT_TRUE(delta_writer != nullptr);
        // add sleep to add time of tablet create time gap
        sleep(2);
        // do migration check, migration will fail
        do_migration_fail(12345, 1111);
        TabletUid new_tablet_uid;
        {
            TabletSharedPtr tablet = tablet_manager->get_tablet(12345);
            new_tablet_uid = tablet->tablet_uid();
        }
        // the migration fail. so the tablet will not change
        ASSERT_TRUE(new_tablet_uid.hi == old_tablet_uid.hi && new_tablet_uid.lo == old_tablet_uid.lo);
        // prepare chunk
        std::vector<std::string> test_data;
        auto chunk = RuntimeChunkHelper::new_chunk(tuple_desc->slots(), 1024);
        std::vector<uint32_t> indexes;
        indexes.reserve(1024);
        for (size_t i = 0; i < 1024; ++i) {
            indexes.push_back(i);
            test_data.push_back("well" + std::to_string(i));
            auto cols = chunk->columns();
            cols[0]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i)));
            Slice field_1(test_data[i]);
            cols[1]->as_mutable_ptr()->append_datum(Datum(field_1));
            cols[2]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(10000 + i)));
        }
        auto st = delta_writer->write(*chunk, indexes.data(), 0, indexes.size());
        ASSERT_TRUE(st.ok());
        st = delta_writer->close();
        ASSERT_TRUE(st.ok());
        st = delta_writer->commit();
        ASSERT_TRUE(st.ok());
    }
    // make sure to release delta_writer from here
    // or it will not release the tablet in gc

    // clean trash and unused txns after commit
    // it will clean no tablet and txns
    tablet_manager->start_trash_sweep();
    starrocks::StorageEngine::instance()->_clean_unused_txns();

    std::map<TabletInfo, std::pair<RowsetSharedPtr, bool>> tablet_related_rs;
    StorageEngine::instance()->txn_manager()->get_txn_related_tablets(2222, 10, &tablet_related_rs);
    ASSERT_EQ(1, tablet_related_rs.size());
    TVersion version = 3;
    // publish version for txn
    auto tablet = tablet_manager->get_tablet(12345);
    for (auto& tablet_rs : tablet_related_rs) {
        const RowsetSharedPtr& rowset = tablet_rs.second.first;
        auto st = StorageEngine::instance()->txn_manager()->publish_txn(10, tablet, 2222, version, rowset);
        // success because the related transaction is GCed
        ASSERT_TRUE(st.ok());
    }
    Version max_version = tablet->max_version();
    ASSERT_EQ(3, max_version.first);
}

TEST_F(EngineStorageMigrationTaskTest, test_concurrent_ingestion_and_migration_pk) {
    TabletManager* tablet_manager = starrocks::StorageEngine::instance()->tablet_manager();
    TabletUid old_tablet_uid;
    {
        TabletSharedPtr tablet = tablet_manager->get_tablet(99999);
        old_tablet_uid = tablet->tablet_uid();
    }
    DeltaWriterOptions writer_options;
    writer_options.tablet_id = 99999;
    writer_options.schema_hash = 9999;
    writer_options.txn_id = 4444;
    writer_options.partition_id = 90;
    writer_options.load_id.set_hi(3000);
    writer_options.load_id.set_lo(4444);
    TupleDescriptor* tuple_desc = _create_tuple_desc_pk();
    writer_options.slots = &tuple_desc->slots();

    {
        MemTracker mem_checker(1024 * 1024 * 1024);
        auto writer_status = DeltaWriter::open(writer_options, &mem_checker);
        ASSERT_TRUE(writer_status.ok());
        auto delta_writer = std::move(writer_status.value());
        ASSERT_TRUE(delta_writer != nullptr);
        // add sleep to add time of tablet create time gap
        sleep(2);
        // do migration check, migration will fail
        do_migration_fail(99999, 9999);
        TabletUid new_tablet_uid;
        {
            TabletSharedPtr tablet = tablet_manager->get_tablet(99999);
            new_tablet_uid = tablet->tablet_uid();
        }
        // the migration fail. so the tablet will not change
        ASSERT_TRUE(new_tablet_uid.hi == old_tablet_uid.hi && new_tablet_uid.lo == old_tablet_uid.lo);
        // prepare chunk
        std::vector<std::string> test_data;
        auto chunk = RuntimeChunkHelper::new_chunk(tuple_desc->slots(), 1024);
        std::vector<uint32_t> indexes;
        indexes.reserve(1024);
        for (size_t i = 0; i < 1024; ++i) {
            indexes.push_back(i);
            auto cols = chunk->columns();
            cols[0]->as_mutable_ptr()->append_datum(Datum(static_cast<int64_t>(i)));
            cols[1]->as_mutable_ptr()->append_datum(Datum(static_cast<int16_t>(i + 1)));
            cols[2]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i + 2)));
        }
        auto st = delta_writer->write(*chunk, indexes.data(), 0, indexes.size());
        ASSERT_TRUE(st.ok());
        st = delta_writer->close();
        ASSERT_TRUE(st.ok());
        st = delta_writer->commit();
        ASSERT_TRUE(st.ok());
    }
    // make sure to release delta_writer from here
    // or it will not release the tablet in gc

    // clean trash and unused txns after commit
    // it will clean no tablet and txns
    tablet_manager->start_trash_sweep();
    starrocks::StorageEngine::instance()->_clean_unused_txns();

    std::map<TabletInfo, std::pair<RowsetSharedPtr, bool>> tablet_related_rs;
    StorageEngine::instance()->txn_manager()->get_txn_related_tablets(4444, 90, &tablet_related_rs);
    ASSERT_EQ(1, tablet_related_rs.size());
    TVersion version = 5;
    // publish version for txn
    auto tablet = tablet_manager->get_tablet(99999);
    for (auto& tablet_rs : tablet_related_rs) {
        const RowsetSharedPtr& rowset = tablet_rs.second.first;
        auto st = StorageEngine::instance()->txn_manager()->publish_txn(90, tablet, 4444, version, rowset);
        // success because the related transaction is GCed
        ASSERT_TRUE(st.ok());
    }
    ASSERT_EQ(5, tablet->updates()->max_version());
}

TEST_F(EngineStorageMigrationTaskTest, test_migrate_empty_pk_tablet) {
    int64_t empty_tablet_id = 66669;
    int32_t empty_schema_hash = 6669;
    TabletManager* tablet_manager = starrocks::StorageEngine::instance()->tablet_manager();
    TabletSharedPtr tablet = tablet_manager->get_tablet(empty_tablet_id);
    ASSERT_TRUE(tablet != nullptr);
    ASSERT_EQ(tablet->tablet_id(), empty_tablet_id);
    DataDir* source_path = tablet->data_dir();
    DataDir* dest_path = nullptr;
    DataDir* data_dir_1 = starrocks::StorageEngine::instance()->get_stores()[0];
    DataDir* data_dir_2 = starrocks::StorageEngine::instance()->get_stores()[1];
    if (source_path == data_dir_1) {
        dest_path = data_dir_2;
    } else {
        dest_path = data_dir_1;
    }
    tablet->set_tablet_state(TabletState::TABLET_NOTREADY);
    EngineStorageMigrationTask migration_task_not_ready(empty_tablet_id, empty_schema_hash, dest_path, false);
    ASSERT_ERROR(migration_task_not_ready.execute());
    tablet->set_tablet_state(TabletState::TABLET_RUNNING);
    tablet.reset();
    EngineStorageMigrationTask migration_task(empty_tablet_id, empty_schema_hash, dest_path, false);
    ASSERT_OK(migration_task.execute());
}

TEST_F(EngineStorageMigrationTaskTest, test_drop_pk_tablet_after_migration) {
    constexpr int64_t tablet_id = 77778;
    constexpr int32_t schema_hash = 7778;
    const auto old_trash_expiry = config::trash_file_expire_time_sec;
    config::trash_file_expire_time_sec = 86400;
    DeferOp restore_trash_expiry([&]() { config::trash_file_expire_time_sec = old_trash_expiry; });

    auto* engine = StorageEngine::instance();
    auto* tablet_manager = engine->tablet_manager();
    auto tablet = create_pk_tablet(tablet_id, schema_hash);
    ASSERT_NE(nullptr, tablet);
    tablet->set_enable_persistent_index(false);
    auto* disk_a = tablet->data_dir();
    const auto source_path = tablet->tablet_id_path();
    const auto source_uid = tablet->tablet_uid();
    const auto stores = engine->get_stores();
    const auto dest = std::find_if(stores.begin(), stores.end(), [disk_a](auto* store) { return store != disk_a; });
    ASSERT_NE(stores.end(), dest);
    auto* disk_b = *dest;

    int64_t rowset_time;
    {
        auto rowset = create_pk_rowset(tablet, {1, 2, 3});
        rowset_time = rowset->creation_time();
        ASSERT_OK(tablet->rowset_commit(2, rowset));
    }
    tablet->updates()->wait_apply_done();
    tablet.reset();

    // A same-version migrated rowset must have a later creation time than its source.
    for (int i = 0; i < 3000 && UnixSeconds() <= rowset_time; ++i) {
        usleep(10000);
    }
    ASSERT_GT(UnixSeconds(), rowset_time);
    ASSERT_OK(EngineStorageMigrationTask(tablet_id, schema_hash, disk_b, false).execute());

    tablet = tablet_manager->get_tablet(tablet_id);
    ASSERT_NE(nullptr, tablet);
    ASSERT_EQ(disk_b, tablet->data_dir());
    const auto dest_path = tablet->tablet_id_path();
    const auto dest_uid = tablet->tablet_uid();
    ASSERT_NE(source_uid, dest_uid);
    tablet.reset();

    // Drop B before the first sweep, while A is still registered for cleanup under the same tablet ID.
    ASSERT_OK(tablet_manager->drop_tablet(tablet_id, kMoveFilesToTrash));
    ASSERT_OK(tablet_manager->start_trash_sweep());
    EXPECT_FALSE(fs::path_exist(source_path));
    EXPECT_FALSE(fs::path_exist(dest_path));

    for (auto [disk, uid] : {std::pair{disk_a, source_uid}, std::pair{disk_b, dest_uid}}) {
        std::vector<std::string> trash_paths;
        disk->find_tablet_in_trash(tablet_id, &trash_paths);
        ASSERT_EQ(1, trash_paths.size());
        auto snapshot = SnapshotManager::instance()->parse_snapshot_meta(
                fmt::format("{}/{}/meta", trash_paths.front(), schema_hash));
        ASSERT_OK(snapshot.status());
        EXPECT_EQ(tablet_id, snapshot->tablet_meta().tablet_id());
        EXPECT_EQ(uid.hi, snapshot->tablet_meta().tablet_uid().hi());
        EXPECT_EQ(uid.lo, snapshot->tablet_meta().tablet_uid().lo());
        EXPECT_EQ(2, snapshot->snapshot_version());
        EXPECT_EQ(1, snapshot->rowset_metas().size());
        TabletMeta meta;
        EXPECT_TRUE(TabletMetaManager::get_tablet_meta(disk, tablet_id, schema_hash, &meta).is_not_found());
    }
}

TEST_F(EngineStorageMigrationTaskTest, test_pk_migration_does_not_clean_up_the_wrong_disk) {
    constexpr int64_t tablet_id = 77779;
    constexpr int32_t schema_hash = 7779;
    auto* engine = StorageEngine::instance();
    auto* tablet_manager = engine->tablet_manager();
    auto original = create_pk_tablet(tablet_id, schema_hash);
    ASSERT_NE(nullptr, original);
    auto* disk_a = original->data_dir();
    std::vector<DataDir*> other_disks;
    for (auto* store : engine->get_stores()) {
        if (store != disk_a) {
            other_disks.push_back(store);
        }
    }
    ASSERT_GE(other_disks.size(), 2);
    auto* disk_b = other_disks[0];
    auto* disk_c = other_disks[1];

    ASSERT_OK(EngineStorageMigrationTask(tablet_id, schema_hash, disk_b, false).execute());
    ASSERT_OK(EngineStorageMigrationTask(tablet_id, schema_hash, disk_c, false).execute());

    // A still has a reader, so both A and B have shutdown metadata. A migration targeting A must
    // not use its metadata to justify deleting the newer shutdown tablet on B.
    auto back_to_a = EngineStorageMigrationTask(tablet_id, schema_hash, disk_a, false).execute();
    EXPECT_EQ(TStatusCode::RESOURCE_BUSY, back_to_a.code());
    TabletMeta meta_b;
    ASSERT_OK(TabletMetaManager::get_tablet_meta(disk_b, tablet_id, schema_hash, &meta_b));
    EXPECT_EQ(TABLET_SHUTDOWN, meta_b.tablet_state());
    {
        auto current = tablet_manager->get_tablet(tablet_id);
        ASSERT_NE(nullptr, current);
        EXPECT_EQ(disk_c, current->data_dir());
    }

    original.reset();
    ASSERT_OK(tablet_manager->start_trash_sweep());
    ASSERT_OK(EngineStorageMigrationTask(tablet_id, schema_hash, disk_a, false).execute());
    {
        auto current = tablet_manager->get_tablet(tablet_id);
        ASSERT_NE(nullptr, current);
        EXPECT_EQ(disk_a, current->data_dir());
    }
    ASSERT_OK(tablet_manager->drop_tablet(tablet_id, kMoveFilesToTrash));
    ASSERT_OK(tablet_manager->start_trash_sweep());
}

// Verifies that rapid PK tablet re-migration (disk A->B->A) preserves the
// new tablet's rowset metadata when GC and migration race concurrently.
//
// Test flow:
//   1. Create PK tablet with rowset on disk_a, migrate A->B.
//   2. GC sweep phase 1 clears V1's meta from disk_a; a sync point callback
//      runs migration B->A before phase 2 removes the stale queue entry.
//   3. Verify V3's rowset metadata on disk_a is intact.
TEST_F(EngineStorageMigrationTaskTest, test_pk_migration_gc_race_preserves_new_tablet_meta) {
    // Migration's assign_new_rowset_id sets creation_time = UnixSeconds().
    // _add_tablet_unlocked requires new_time > old_time for same-version replacement.
    // Poll at 10ms until UnixSeconds() passes the reference time (max 30s).
    auto wait_until_after = [](int64_t ref_time) {
        for (int i = 0; i < 3000 && UnixSeconds() <= ref_time; i++) {
            usleep(10000);
        }
        CHECK_GT(UnixSeconds(), ref_time);
    };

    int64_t tablet_id = 77777;
    int32_t schema_hash = 7777;
    TabletManager* tablet_manager = StorageEngine::instance()->tablet_manager();

    ASSERT_OK(tablet_manager->start_trash_sweep());

    // Step 1: Create PK tablet with one committed rowset.
    TabletSharedPtr tablet = create_pk_tablet(tablet_id, schema_hash);
    tablet->set_enable_persistent_index(false);
    ASSERT_TRUE(tablet != nullptr);
    ASSERT_OK(tablet->set_tablet_state(TABLET_RUNNING));
    tablet->save_meta();

    std::vector<int64_t> keys = {1, 2, 3, 4, 5};
    auto rowset = create_pk_rowset(tablet, keys);
    int64_t rowset_time = rowset->creation_time();
    ASSERT_OK(tablet->rowset_commit(2, rowset));

    DataDir* disk_a = tablet->data_dir();
    DataDir* disk_b = nullptr;
    for (auto* store : StorageEngine::instance()->get_stores()) {
        if (store != disk_a) {
            disk_b = store;
            break;
        }
    }
    ASSERT_TRUE(disk_b != nullptr);
    tablet.reset();

    // Step 2: Migrate A->B. Wait until clock passes rowset_time so migration1 wins.
    wait_until_after(rowset_time);
    ASSERT_OK(EngineStorageMigrationTask(tablet_id, schema_hash, disk_b, false).execute());

    tablet = tablet_manager->get_tablet(tablet_id);
    ASSERT_TRUE(tablet != nullptr);
    ASSERT_EQ(tablet->data_dir(), disk_b);
    int64_t v2_time = tablet->updates()->max_rowset_creation_time();
    tablet.reset();

    // Step 3: GC runs synchronously. A sync point callback injects migration B->A
    // between phase 1 (sweep) and phase 2 (cleanup), reproducing the real race
    // window where a stale V1 entry is still in _shutdown_tablets.
    Status migration2_status;
    SyncPoint::GetInstance()->SetCallBack("TabletManager::start_trash_sweep:1", [&](void*) {
        wait_until_after(v2_time);
        EngineStorageMigrationTask migration2(tablet_id, schema_hash, disk_a, false);
        migration2_status = migration2.execute();
    });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer_sync([&]() {
        SyncPoint::GetInstance()->DisableProcessing();
        SyncPoint::GetInstance()->ClearAllCallBacks();
        SyncPoint::GetInstance()->ClearTrace();
    });

    ASSERT_OK(tablet_manager->start_trash_sweep());
    ASSERT_OK(migration2_status);

    // Step 4: Verify V3 on disk_a has its rowset metadata intact.
    tablet = tablet_manager->get_tablet(tablet_id);
    ASSERT_TRUE(tablet != nullptr);
    ASSERT_EQ(tablet->data_dir(), disk_a);

    int rowset_count = 0;
    ASSERT_OK(TabletMetaManager::rowset_iterate(disk_a, tablet_id, [&](const RowsetMetaSharedPtr&) -> bool {
        rowset_count++;
        return true;
    }));
    ASSERT_GT(rowset_count, 0);

    // Step 5: Verify restart-loading works — proves on-disk meta is complete.
    tablet.reset();
    ASSERT_OK(tablet_manager->drop_tablet(tablet_id, kKeepMetaAndFiles));

    TabletMeta reloaded_meta;
    ASSERT_OK(TabletMetaManager::get_tablet_meta(disk_a, tablet_id, schema_hash, &reloaded_meta));

    std::string meta_binary;
    ASSERT_OK(reloaded_meta.serialize(&meta_binary));
    ASSERT_OK(tablet_manager->load_tablet_from_meta(disk_a, tablet_id, schema_hash, meta_binary, false, false, false,
                                                    false));

    TabletSharedPtr reloaded = tablet_manager->get_tablet(tablet_id);
    ASSERT_TRUE(reloaded != nullptr);
    ASSERT_EQ(reloaded->data_dir(), disk_a);
    ASSERT_EQ(2, reloaded->updates()->max_version());

    reloaded.reset();
    ASSERT_OK(tablet_manager->start_trash_sweep());
}

} // namespace starrocks

int main(int argc, char** argv) {
    starrocks::init_glog("be_test", true);
    ::testing::InitGoogleTest(&argc, argv);
    if (getenv("STARROCKS_HOME") == nullptr) {
        fprintf(stderr, "you need set STARROCKS_HOME environment variable.\n");
        exit(-1);
    }
    std::string conffile = std::string(getenv("STARROCKS_HOME")) + "/conf/be_test.conf";
    if (!starrocks::config::init(conffile.c_str())) {
        fprintf(stderr, "error read config file. \n");
        return -1;
    }
    const CURLcode curl_status = curl_global_init(CURL_GLOBAL_ALL);
    if (curl_status != CURLE_OK) {
        fprintf(stderr, "failed to initialize libcurl, curl_status=%d\n", static_cast<int>(curl_status));
        return -1;
    }
    starrocks::DeferOp curl_cleanup([] { curl_global_cleanup(); });

    starrocks::config::sys_log_level = "INFO";
    butil::FilePath storage_root;
    CHECK(butil::CreateNewTempDirectory("tmp_ut_", &storage_root));
    std::string root_path_1 = storage_root.value() + "/migration_test_path_1";
    std::string root_path_2 = storage_root.value() + "/migration_test_path_2";
    std::string root_path_3 = storage_root.value() + "/migration_test_path_3";
    starrocks::fs::remove_all(root_path_1);
    starrocks::fs::create_directories(root_path_1);
    starrocks::fs::remove_all(root_path_2);
    starrocks::fs::create_directories(root_path_2);
    starrocks::fs::remove_all(root_path_3);
    starrocks::fs::create_directories(root_path_3);

    starrocks::config::storage_root_path = root_path_1 + ";" + root_path_2 + ";" + root_path_3;
    starrocks::config::storage_flood_stage_left_capacity_bytes = 10485600;

    starrocks::CpuInfo::init();
    starrocks::DiskInfo::init();
    starrocks::MemInfo::init();
    CHECK_OK(starrocks::UserFunctionCache::instance()->init(starrocks::config::user_function_dir));

    starrocks::date::init_date_cache();
    // Disable time zone cache, save time for unit test
    // starrocks::TimezoneUtils::init_time_zones();

    // first create the starrocks::config::storage_root_path ahead
    std::vector<starrocks::StorePath> paths;
    auto olap_res = starrocks::parse_conf_store_paths(starrocks::config::storage_root_path, &paths);
    if (!olap_res.ok()) {
        LOG(FATAL) << "parse config storage path failed, path=" << starrocks::config::storage_root_path;
        exit(-1);
    }

    // Metric singletons keep registry back-pointers, so the process registry must outlive shutdown.
    static auto* process_metrics_registry = new starrocks::ProcessMetricsRegistry("starrocks_be");
    auto* platform_env = starrocks::PlatformEnv::GetInstance();
    starrocks::PlatformEnvOptions platform_env_options;
    platform_env_options.metrics = process_metrics_registry->root_registry();
    platform_env_options.store_paths = paths;
    CHECK_OK(platform_env->init(std::move(platform_env_options)));
    auto* runtime_env = starrocks::RuntimeEnv::GetInstance();
    CHECK_OK(runtime_env->init(process_metrics_registry->root_registry()));
    starrocks::StorageEngine* engine = nullptr;
    starrocks::EngineOptions options;
    options.store_paths = paths;
    options.compaction_mem_tracker = runtime_env->process_mem_tracker();
    options.update_mem_tracker = runtime_env->update_mem_tracker();
    options.table_metrics_mgr = process_metrics_registry->table_metrics_mgr();
    starrocks::Status s = starrocks::StorageEngine::open(options, &engine);
    if (!s.ok()) {
        starrocks::fs::remove_all(root_path_1);
        starrocks::fs::remove_all(root_path_2);
        fprintf(stderr, "storage engine open failed, path=%s, msg=%s\n", starrocks::config::storage_root_path.c_str(),
                s.to_string().c_str());
        return -1;
    }
    auto* exec_env = starrocks::ExecEnv::GetInstance();
    auto* process_metrics = process_metrics_registry->root_registry();
    CHECK_OK(runtime_env->init_execution_thread_pools(process_metrics));
    starrocks::pipeline::PipelineExecutorMetrics::instance()->register_pipe_prepare_pool_queue_len_hook([runtime_env] {
        auto pool = runtime_env->pipeline_prepare_pool();
        return pool == nullptr ? 0L : static_cast<int64_t>(pool->get_queue_size());
    });

    std::vector<std::string> compute_store_paths;
    compute_store_paths.reserve(paths.size());
    for (const auto& path : paths) {
        compute_store_paths.emplace_back(path.path);
    }
    starrocks::ComputeEnvOptions compute_env_options;
    compute_env_options.runtime_env = runtime_env;
    compute_env_options.metrics = process_metrics;
    compute_env_options.store_paths = std::move(compute_store_paths);
    compute_env_options.query_cache_capacity =
            std::max<size_t>(starrocks::config::query_cache_capacity, 4L * 1024 * 1024);
    compute_env_options.driver_queue_factory = starrocks::pipeline::create_query_shared_driver_queue;
    compute_env_options.driver_executor_factory = starrocks::pipeline::create_workgroup_driver_executor;
    auto compute_env = std::make_unique<starrocks::ComputeEnv>();
    CHECK_OK(compute_env->init(compute_env_options));

    exec_env->set_compute_env(compute_env.get());
    CHECK_OK(runtime_env->init_lake_thread_pools(process_metrics));
    CHECK_OK(exec_env->init(process_metrics_registry, runtime_env));
    starrocks::StorageEnvOptions storage_env_options;
    storage_env_options.store_path_registry = platform_env->store_path_registry();
    storage_env_options.update_mem_tracker = runtime_env->update_mem_tracker();
    storage_env_options.process_mem_limit = runtime_env->process_mem_limit();
    storage_env_options.vector_index_mem_tracker = runtime_env->vector_index_mem_tracker();
    storage_env_options.lake_tablet_metadata_cache_limit = starrocks::lake::metacache_capacity(
            runtime_env->process_mem_limit(), starrocks::config::lake_tablet_metadata_cache_limit_percent);
    storage_env_options.lake_segment_metadata_cache_limit = starrocks::lake::metacache_capacity(
            runtime_env->process_mem_limit(), starrocks::config::lake_segment_metadata_cache_limit_percent);
#if defined(USE_STAROS) && !defined(BE_TEST) && !defined(BUILD_FORMAT_LIB)
    storage_env_options.lake_location_provider_mode = starrocks::LakeLocationProviderMode::kStarlet;
#elif defined(BE_TEST)
    storage_env_options.lake_location_provider_mode = starrocks::LakeLocationProviderMode::kFixed;
#endif
    CHECK_OK(starrocks::StorageEnv::GetInstance()->init(storage_env_options));
    starrocks::StorageEnv::GetInstance()->set_spill_dir_mgr(compute_env->spill_dir_mgr());
    starrocks::StorageEnv::GetInstance()->set_load_spill_block_merge_executor(
            compute_env->load_spill_block_merge_executor());
    int r = RUN_ALL_TESTS();

    sleep(10);

    // clear some trash objects kept in tablet_manager so mem_tracker checks will not fail
    starrocks::StorageEngine::instance()->tablet_manager()->start_trash_sweep();
    starrocks::fs::remove_all(storage_root.value());
    // delete engine
    engine->stop();
    delete engine;
    // destroy exec env
    starrocks::tls_thread_status.set_mem_tracker(nullptr);
    starrocks::StorageEnv::GetInstance()->stop();
    exec_env->stop();
    compute_env->stop();
    exec_env->clear_query_contexts();
    runtime_env->shutdown_thread_pools();
#ifdef USE_STAROS
    starrocks::StorageEnv::GetInstance()->stop_lake_tablet_manager();
#endif
    starrocks::StorageEnv::GetInstance()->set_spill_dir_mgr(nullptr);
    starrocks::StorageEnv::GetInstance()->set_load_spill_block_merge_executor(nullptr);
    starrocks::StorageEnv::GetInstance()->destroy();
    exec_env->destroy();
    compute_env->destroy();
    compute_env.reset();
    runtime_env->stop();
    platform_env->destroy();

    return r;
}
