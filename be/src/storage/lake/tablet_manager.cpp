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

#include "storage/lake/tablet_manager.h"

#include <butil/time.h>
#include <bvar/bvar.h>

#include <atomic>
#include <utility>

#include "base/container/raw_container.h"
#include "base/debug/trace.h"
#include "base/failpoint/fail_point.h"
#include "base/hash/crc32c.h"
#include "base/testutil/sync_point.h"
#include "base/utility/defer_op.h"
#include "cache/datacache.h"
#include "cache/disk_cache/io_buffer.h"
#include "cache/disk_cache/local_disk_cache_engine.h"
#include "common/compiler_util.h"
#include "common/config_lake_fwd.h"
#include "common/system/master_info.h"
#include "fmt/format.h"
#include "fs/fs.h"
#include "fs/fs_factory.h"
#include "fs/fs_util.h"
#include "gutil/strings/util.h"
#include "io/io_profiler.h"
#include "runtime/time_guard.h"
#include "storage/lake/cloud_native_index_compaction_task.h"
#include "storage/lake/compaction_policy.h"
#include "storage/lake/compaction_scheduler.h"
#include "storage/lake/filenames.h"
#include "storage/lake/horizontal_compaction_task.h"
#include "storage/lake/join_path.h"
#include "storage/lake/lake_proto_normalizer.h"
#include "storage/lake/location_provider.h"
#include "storage/lake/meta_file.h"
#include "storage/lake/metacache.h"
#include "storage/lake/options.h"
#include "storage/lake/primary_key_manager.h"
#include "storage/lake/table_schema_service.h"
#include "storage/lake/tablet.h"
#include "storage/lake/tablet_metadata.h"
#include "storage/lake/tablet_range_helper.h"
#include "storage/lake/txn_log.h"
#include "storage/lake/txn_vlog_format.h"
#include "storage/lake/vacuum.h"
#include "storage/lake/versioned_tablet.h"
#include "storage/lake/vertical_compaction_task.h"
#include "storage/metadata_util.h"
#include "storage/protobuf_file.h"
#include "storage/rowset/segment.h"
#include "storage/storage_metrics.h"
#include "storage/tablet_schema_map.h"
#include "storage/utils.h"
#include "storage_primitive/tablet_basic_info.h"

// TODO: Eliminate the explicit dependency on staros worker
#ifdef USE_STAROS
#include "compute_env/staros/staros_worker.h"
#include "compute_env/staros/staros_worker_runtime.h"
#endif

namespace starrocks::lake {
static bvar::LatencyRecorder g_get_tablet_metadata_latency("lake", "get_tablet_metadata");
static bvar::LatencyRecorder g_put_tablet_metadata_latency("lake", "put_tablet_metadata");
static bvar::LatencyRecorder g_get_txn_log_latency("lake", "get_txn_log");
static bvar::LatencyRecorder g_put_txn_log_latency("lake", "put_txn_log");
static bvar::LatencyRecorder g_del_txn_log_latency("lake", "del_txn_log");
static bvar::Adder<uint64_t> g_segment_cache_schema_reject_total("lake", "segment_cache_schema_reject_total");
static bvar::Adder<int64_t> g_read_bundle_tablet_meta_cnt("lake", "lake_read_bundle_tablet_meta_cnt");
static bvar::Adder<int64_t> g_read_bundle_tablet_meta_real_access_cnt("lake",
                                                                      "lake_read_bundle_tablet_meta_real_access_cnt");
static bvar::LatencyRecorder g_read_bundle_tablet_meta_latency("lake", "lake_read_bundle_tablet_meta_latency");

// Save a lake metadata/txn-log protobuf, using the checksummed header format when
// lake_enable_protobuf_file_checksum is on and the legacy headerless format otherwise.
static Status save_lake_protobuf(const std::string& path, const ::google::protobuf::Message& message,
                                 bool skip_fill_local_cache = false) {
    if (config::lake_enable_protobuf_file_checksum) {
        ProtobufFileWithHeader file(path, LAKE_META_HEADER_MAGIC_NUMBER, /*allow_plain_protobuf_fallback=*/true);
        return file.save(message, /*sync=*/true, skip_fill_local_cache);
    }
    ProtobufFile file(path);
    return file.save(message, /*sync=*/true, skip_fill_local_cache);
}

// Load a lake metadata/txn-log protobuf. Auto-detects the checksummed header format and
// falls back to legacy headerless protobuf, regardless of lake_enable_protobuf_file_checksum.
//
// This is the unmetered loader, correct for txn logs. To read a tablet metadata object,
// call TabletManager::load_tablet_metadata_file_with_meter instead, or
// lake_tablet_metadata_get_not_found_total will under-report.
static Status load_lake_protobuf(const std::string& path, ::google::protobuf::Message* message, bool fill_cache,
                                 const std::shared_ptr<FileSystem>& fs = nullptr) {
    ProtobufFileWithHeader file(path, fs, LAKE_META_HEADER_MAGIC_NUMBER, /*allow_plain_protobuf_fallback=*/true);
    return file.load(message, fill_cache);
}

static Status validate_txn_vlog_group(const TxnLogVector& logs, bool write_only) {
    if (logs.empty()) {
        return Status::InvalidArgument("empty txn vlog group");
    }
    for (const auto& log : logs) {
        if (!log || !log->has_tablet_id() || !log->has_txn_id()) {
            return Status::InvalidArgument("txn vlog group entry lacks tablet id or txn id");
        }
        if (log->tablet_id() != logs.front()->tablet_id() || log->txn_id() != logs.front()->txn_id()) {
            return Status::InvalidArgument("txn vlog group entries have different tablet ids or txn ids");
        }
        if (write_only && (!log->has_op_write() || log->has_op_compaction() || log->has_op_schema_change() ||
                           log->has_op_alter_metadata() || log->has_op_replication() ||
                           log->has_op_parallel_compaction() || log->has_op_add_index() || log->has_op_drop_index())) {
            return Status::InvalidArgument("txn vlog group only supports op_write statements");
        }
    }
    return Status::OK();
}

#if defined(USE_STAROS) && !defined(BUILD_FORMAT_LIB)
static std::pair<int64_t, int64_t> get_table_partition_id(const staros::starlet::ShardInfo& shard_info) {
    const auto& properties = shard_info.properties;

    int64_t table_id = -1;
    auto table_id_iter = properties.find("tableId");
    if (table_id_iter != properties.end()) {
        table_id = std::atol(table_id_iter->second.data());
    }

    int64_t partition_id = -1;
    auto partition_id_iter = properties.find("partitionId");
    if (partition_id_iter != properties.end()) {
        partition_id = std::atol(partition_id_iter->second.data());
    }

    return std::make_pair(table_id, partition_id);
}
#endif

TabletManager::TabletManager(std::shared_ptr<LocationProvider> location_provider, PrimaryKeyManager* primary_key_mgr,
                             int64_t tablet_metadata_cache_capacity, int64_t segment_metadata_cache_capacity,
                             const StorePathRegistry* store_path_registry)
        : _location_provider(std::move(location_provider)),
          _store_path_registry(store_path_registry),
          _metacache(std::make_unique<Metacache>(tablet_metadata_cache_capacity, segment_metadata_cache_capacity)),
          _compaction_scheduler(std::make_unique<CompactionScheduler>(this)),
          _primary_key_mgr(primary_key_mgr),
          _table_schema_service(std::make_unique<TableSchemaService>(this)) {
    _primary_key_mgr->set_tablet_mgr(this);
}

TabletManager::TabletManager(std::shared_ptr<LocationProvider> location_provider,
                             int64_t tablet_metadata_cache_capacity, int64_t segment_metadata_cache_capacity,
                             const StorePathRegistry* store_path_registry)
        : _location_provider(std::move(location_provider)),
          _store_path_registry(store_path_registry),
          _metacache(std::make_unique<Metacache>(tablet_metadata_cache_capacity, segment_metadata_cache_capacity)),
          _table_schema_service(std::make_unique<TableSchemaService>(this)) {}

TabletManager::~TabletManager() = default;

std::string TabletManager::tablet_root_location(int64_t tablet_id) const {
    return _location_provider->root_location(tablet_id);
}

std::string TabletManager::real_tablet_root_location(int64_t tablet_id) const {
    auto location_or = _location_provider->real_location(tablet_root_location(tablet_id));
    return location_or.ok() ? location_or.value() : "";
}

std::string TabletManager::tablet_metadata_root_location(int64_t tablet_id) const {
    return _location_provider->metadata_root_location(tablet_id);
}

void TabletManager::cache_bundled_metadata_partition_marker(int64_t tablet_id) {
    auto cache_key =
            MetacacheKey::bundled_metadata_marker(*_location_provider, tablet_metadata_root_location(tablet_id));
    if (cache_key.ok()) {
        _metacache->cache_bundled_metadata_marker(*cache_key);
    }
}

bool TabletManager::lookup_cached_bundled_metadata_partition_marker(int64_t tablet_id) {
    auto cache_key =
            MetacacheKey::bundled_metadata_marker(*_location_provider, tablet_metadata_root_location(tablet_id));
    return cache_key.ok() && _metacache->lookup_bundled_metadata_marker(*cache_key);
}

std::string TabletManager::tablet_metadata_location(int64_t tablet_id, int64_t version) const {
    return _location_provider->tablet_metadata_location(tablet_id, version);
}

std::string TabletManager::tablet_initial_metadata_location(int64_t tablet_id) const {
    return _location_provider->tablet_initial_metadata_location(tablet_id);
}

std::string TabletManager::bundle_tablet_metadata_location(int64_t tablet_id, int64_t version) const {
    return _location_provider->bundle_tablet_metadata_location(tablet_id, version);
}

std::string TabletManager::txn_log_location(int64_t tablet_id, int64_t txn_id) const {
    return _location_provider->txn_log_location(tablet_id, txn_id);
}

std::string TabletManager::txn_log_location(int64_t tablet_id, int64_t txn_id, const PUniqueId& load_id) const {
    return _location_provider->txn_log_location(tablet_id, txn_id, load_id);
}

std::string TabletManager::combined_txn_log_location(int64_t tablet_id, int64_t txn_id) const {
    return _location_provider->combined_txn_log_location(tablet_id, txn_id);
}

std::string TabletManager::txn_slog_location(int64_t tablet_id, int64_t txn_id) const {
    return _location_provider->txn_slog_location(tablet_id, txn_id);
}

std::string TabletManager::txn_vlog_location(int64_t tablet_id, int64_t version) const {
    return _location_provider->txn_vlog_location(tablet_id, version);
}

std::string TabletManager::txn_vlog_group_location(int64_t tablet_id, int64_t version) const {
    return _location_provider->txn_vlog_group_location(tablet_id, version);
}

std::string TabletManager::segment_location(int64_t tablet_id, std::string_view segment_name) const {
    return _location_provider->segment_location(tablet_id, segment_name);
}

std::string TabletManager::del_location(int64_t tablet_id, std::string_view del_name) const {
    return _location_provider->del_location(tablet_id, del_name);
}

std::string TabletManager::delvec_location(int64_t tablet_id, std::string_view delvec_name) const {
    return _location_provider->delvec_location(tablet_id, delvec_name);
}

std::string TabletManager::lcrm_location(int64_t tablet_id, std::string_view crm_name) const {
    return _location_provider->lcrm_location(tablet_id, crm_name);
}

std::string TabletManager::sst_location(int64_t tablet_id, std::string_view sst_name) const {
    return _location_provider->sst_location(tablet_id, sst_name);
}

MetacacheKey TabletManager::global_schema_cache_key(int64_t schema_id) {
    return MetacacheKey::global_schema(schema_id);
}

MetacacheKey TabletManager::tablet_schema_cache_key(int64_t tablet_id) {
    return MetacacheKey::tablet_schema(tablet_id);
}

MetacacheKey TabletManager::tablet_latest_metadata_cache_key(int64_t tablet_id) {
    return MetacacheKey::latest_tablet_metadata(tablet_id);
}

Status TabletManager::drop_local_cache(const std::string& path) {
    ASSIGN_OR_RETURN(auto fs, FileSystemFactory::CreateSharedFromString(path));
    return fs->drop_local_cache(path);
}

void TabletManager::update_segment_cache_size(const FileInfo& file, size_t mem_cost, const Segment* segment) {
    TEST_SYNC_POINT_CALLBACK("lake::TabletManager::update_segment_cache_size", nullptr);
    _metacache->update_segment_cache_size(MetacacheKey::segment(file), mem_cost, segment);
}

void TabletManager::prune_metacache() {
    _metacache->prune();
}

PrimaryKeyManager* TabletManager::primary_key_mgr() {
    return _primary_key_mgr;
}

// NOTE: if you add a new field here, also update construct_initial_metadata() and
// TCloudTabletMeta in FrontendService.thrift to keep them in sync.
Status TabletManager::create_tablet(const TCreateTabletReq& req) {
    // generate tablet metadata pb
    auto tablet_metadata_pb = std::make_shared<TabletMetadataPB>();
    tablet_metadata_pb->set_id(req.tablet_id);
    tablet_metadata_pb->set_version(kInitialVersion);
    tablet_metadata_pb->set_next_rowset_id(1);
    tablet_metadata_pb->set_cumulative_point(0);
    tablet_metadata_pb->set_gtid(req.gtid);
    if (req.__isset.range) {
        ASSIGN_OR_RETURN(auto range_pb, TabletRangeHelper::convert_t_range_to_pb_range(req.range));
        *tablet_metadata_pb->mutable_range() = range_pb;
    }

    if (req.__isset.enable_persistent_index) {
        tablet_metadata_pb->set_enable_persistent_index(req.enable_persistent_index);
        if (req.__isset.persistent_index_type) {
            switch (req.persistent_index_type) {
            case TPersistentIndexType::LOCAL:
                tablet_metadata_pb->set_persistent_index_type(PersistentIndexTypePB::LOCAL);
                break;
            case TPersistentIndexType::CLOUD_NATIVE:
                tablet_metadata_pb->set_persistent_index_type(PersistentIndexTypePB::CLOUD_NATIVE);
                break;
            default:
                return Status::InternalError(
                        strings::Substitute("Unknown persistent index type, tabletId:$0", req.tablet_id));
            }
        }
    }

    if (req.__isset.flat_json_config) {
        FlatJsonConfig flat_json_config;
        flat_json_config.update(req.flat_json_config);
        flat_json_config.to_pb(tablet_metadata_pb->mutable_flat_json_config());
    }

    if (req.__isset.compaction_strategy) {
        switch (req.compaction_strategy) {
        case TCompactionStrategy::DEFAULT:
            tablet_metadata_pb->set_compaction_strategy(CompactionStrategyPB::DEFAULT);
            break;
        case TCompactionStrategy::REAL_TIME:
            tablet_metadata_pb->set_compaction_strategy(CompactionStrategyPB::REAL_TIME);
            break;
        default:
            return Status::InternalError(
                    strings::Substitute("Unknown compaction strategy, tabletId:$0", req.tablet_id));
        }
    } else {
        tablet_metadata_pb->set_compaction_strategy(CompactionStrategyPB::DEFAULT);
    }

    auto compress_type = req.__isset.compression_type ? req.compression_type : TCompressionType::LZ4_FRAME;
    RETURN_IF_ERROR(
            convert_t_schema_to_pb_schema(req.tablet_schema, compress_type, tablet_metadata_pb->mutable_schema()));
    auto compession_level = req.__isset.compression_level ? req.compression_level : -1;
    tablet_metadata_pb->mutable_schema()->set_compression_level(compession_level);
    // Shared-data primary-key tablets only support the cloud-native persistent index. Normalize
    // here too (not just on load) so a create request never persists LOCAL/in-memory flags that
    // downstream cloud-native code paths would then read as stale.
    force_cloud_native_pk_persistent_index(tablet_metadata_pb.get());
    if (req.create_schema_file) {
        RETURN_IF_ERROR(create_schema_file(req.tablet_id, tablet_metadata_pb->schema()));
    }

    if (req.enable_tablet_creation_optimization) {
        // One version-1 object for the whole (partition, index) instead of one per tablet: FE sends a
        // single CreateReplicaTask and every tablet resolves version 1 from this object, which is why
        // it keeps THIS tablet's id and readers must stamp their own onto a copy. The name carries no
        // index discriminator, so FE only requests this for a single-index partition -- the rollup and
        // schema-change jobs always pass false and give their shadow tablets their own version-1
        // objects, which is why a version-1 read must try the per-tablet key before this one.
        return put_tablet_metadata(std::move(tablet_metadata_pb), tablet_initial_metadata_location(req.tablet_id));
    }

    return put_tablet_metadata(std::move(tablet_metadata_pb));
}

// Parse (table_id, partition_id, index_id) from StarOS shard properties.
Status TabletManager::parse_shard_properties(int64_t tablet_id,
                                             const std::unordered_map<std::string, std::string>& properties,
                                             int64_t* table_id, int64_t* partition_id, int64_t* index_id) {
    *table_id = -1;
    *partition_id = -1;
    *index_id = -1;
    auto table_id_iter = properties.find("tableId");
    if (table_id_iter != properties.end()) {
        *table_id = std::atol(table_id_iter->second.data());
    }
    auto partition_id_iter = properties.find("partitionId");
    if (partition_id_iter != properties.end()) {
        *partition_id = std::atol(partition_id_iter->second.data());
    }
    auto index_id_iter = properties.find("indexId");
    if (index_id_iter != properties.end()) {
        *index_id = std::atol(index_id_iter->second.data());
    }
    if (*table_id <= 0 || *partition_id <= 0 || *index_id <= 0) {
        return Status::InternalError(
                fmt::format("incomplete shard properties, tablet_id: {}, table_id: {}, partition_id: {}, index_id: {}",
                            tablet_id, *table_id, *partition_id, *index_id));
    }
    return Status::OK();
}

#if defined(USE_STAROS) && !defined(BUILD_FORMAT_LIB)
Status TabletManager::resolve_shard_properties(int64_t tablet_id, int64_t* table_id, int64_t* partition_id,
                                               int64_t* index_id) {
    auto worker = get_staros_worker();
    if (worker == nullptr) {
        // Fallback prerequisite not available; degrade to NOT_FOUND so the caller
        // surfaces "v1 metadata missing" instead of escalating to INTERNAL_ERROR.
        return Status::NotFound(fmt::format("starlet worker not initialized, tablet_id: {}", tablet_id));
    }
    auto shard_info_or = worker->retrieve_shard_info(tablet_id);
    if (!shard_info_or.ok()) {
        auto msg = fmt::format("fail to get shard info, tablet_id: {}, error: {}", tablet_id,
                               shard_info_or.status().message());
        // StarMgr answers NOT_EXIST for a dropped shard, which starlet surfaces as absl NotFound: version 1
        // of the tablet does not exist. Other failures (starlet not ready, a failed StarMgr RPC) may be
        // transient and must not be mistaken for missing metadata.
        if (absl::IsNotFound(shard_info_or.status())) {
            return Status::NotFound(msg);
        }
        return Status::InternalError(msg);
    }
    return parse_shard_properties(tablet_id, shard_info_or.value().properties, table_id, partition_id, index_id);
}
#endif // USE_STAROS

StatusOr<TabletMetadataPtr> TabletManager::construct_initial_metadata(int64_t tablet_id) {
    TEST_ERROR_POINT("TabletManager::construct_initial_metadata");
#ifdef BE_TEST
    // In unit test environment, starlet worker is not available. Return NOT_FOUND so
    // that callers treat cn-free fallback as a normal "tablet not found" case.
    return Status::NotFound(fmt::format("cn-free tablet creation disabled in unit test, tablet_id: {}", tablet_id));
#endif
#if defined(USE_STAROS) && !defined(BUILD_FORMAT_LIB)
    // Get (table_id, partition_id, index_id) from shard info.
    // These are used for the FE RPC request and for SingleFlight grouping by (table_id, index_id),
    // so concurrent requests for different tablets under the same index share one RPC.
    int64_t table_id = -1;
    int64_t partition_id = -1;
    int64_t index_id = -1;
    RETURN_IF_ERROR(resolve_shard_properties(tablet_id, &table_id, &partition_id, &index_id));

    ASSIGN_OR_RETURN(auto resp,
                     _table_schema_service->get_tablet_initial_metadata(tablet_id, table_id, partition_id, index_id));
    return build_initial_metadata(tablet_id, resp);
#else
    // Build doesn't include StarOS support, so the fallback prerequisites are
    // permanently unavailable; degrade to NOT_FOUND to preserve the pre-cn-free
    // behavior of get_tablet_metadata for missing v1 files.
    return Status::NotFound(fmt::format("cn-free tablet creation requires USE_STAROS, tablet_id: {}", tablet_id));
#endif
}

// NOTE: if you add a new field to create_tablet(), also update this method and
// TCloudTabletMeta in FrontendService.thrift to keep them in sync.
StatusOr<TabletMetadataPtr> TabletManager::build_initial_metadata(int64_t tablet_id,
                                                                  const TGetTabletMetadataResponse& resp) {
    if (!resp.__isset.meta) {
        return Status::InternalError(strings::Substitute("missing tablet meta in response, tabletId:$0", tablet_id));
    }
    const auto& meta = resp.meta;
    auto metadata = std::make_shared<TabletMetadataPB>();
    metadata->set_id(tablet_id);
    metadata->set_version(kInitialVersion);
    metadata->set_next_rowset_id(1);
    metadata->set_cumulative_point(0);
    metadata->set_gtid(meta.gtid);

    // schema
    auto compress_type = meta.__isset.compression_type ? meta.compression_type : TCompressionType::LZ4_FRAME;
    RETURN_IF_ERROR(convert_t_schema_to_pb_schema(meta.schema, compress_type, metadata->mutable_schema()));
    auto compression_level = meta.__isset.compression_level ? meta.compression_level : -1;
    metadata->mutable_schema()->set_compression_level(compression_level);

    // range: look up this tablet's range from the tablet_ranges map
    if (meta.__isset.tablet_ranges) {
        auto it = meta.tablet_ranges.find(tablet_id);
        if (it != meta.tablet_ranges.end()) {
            ASSIGN_OR_RETURN(auto range_pb, TabletRangeHelper::convert_t_range_to_pb_range(it->second));
            *metadata->mutable_range() = range_pb;
        }
    }

    // persistent index
    if (meta.__isset.enable_persistent_index) {
        metadata->set_enable_persistent_index(meta.enable_persistent_index);
        if (meta.__isset.persistent_index_type) {
            switch (meta.persistent_index_type) {
            case TPersistentIndexType::LOCAL:
                metadata->set_persistent_index_type(PersistentIndexTypePB::LOCAL);
                break;
            case TPersistentIndexType::CLOUD_NATIVE:
                metadata->set_persistent_index_type(PersistentIndexTypePB::CLOUD_NATIVE);
                break;
            default:
                return Status::InternalError(
                        strings::Substitute("Unknown persistent index type, tabletId:$0", tablet_id));
            }
        }
    }
    // Shared-data primary-key tablets only support the cloud-native persistent index; keep the
    // initial metadata consistent with that invariant regardless of what the FE sent.
    force_cloud_native_pk_persistent_index(metadata.get());

    // flat json config
    if (meta.__isset.flat_json_config) {
        FlatJsonConfig flat_json_config;
        flat_json_config.update(meta.flat_json_config);
        flat_json_config.to_pb(metadata->mutable_flat_json_config());
    }

    // compaction strategy
    if (meta.__isset.compaction_strategy) {
        switch (meta.compaction_strategy) {
        case TCompactionStrategy::DEFAULT:
            metadata->set_compaction_strategy(CompactionStrategyPB::DEFAULT);
            break;
        case TCompactionStrategy::REAL_TIME:
            metadata->set_compaction_strategy(CompactionStrategyPB::REAL_TIME);
            break;
        default:
            return Status::InternalError(strings::Substitute("Unknown compaction strategy, tabletId:$0", tablet_id));
        }
    } else {
        metadata->set_compaction_strategy(CompactionStrategyPB::DEFAULT);
    }

    return metadata;
}

StatusOr<Tablet> TabletManager::get_tablet(int64_t tablet_id) {
    Tablet tablet(this, tablet_id);
    if (auto metadata = get_latest_cached_tablet_metadata(tablet_id); metadata != nullptr) {
        tablet.set_version_hint(metadata->version());
    }
    return tablet;
}

int64_t TabletManager::get_average_row_size_from_latest_metadata(int64_t tablet_id) {
    auto metadata = get_latest_cached_tablet_metadata(tablet_id);
    if (metadata == nullptr) {
        return 0;
    }
    // calc avg row size by rowsets
    int64_t total_size = 0;
    int64_t total_rows = 0;
    // Pick 10 rowsets is enough
    int rowset_count = 0;
    for (const auto& rowset : metadata->rowsets()) {
        if (rowset_count++ >= 10) {
            break;
        }
        // `data_size()` is compressed, so multiply by 3 to get uncompressed size
        total_size += rowset.data_size() * 3;
        total_rows += rowset.num_rows();
    }
    TEST_SYNC_POINT_CALLBACK("TabletManager::get_average_row_size_from_latest_metadata", &total_size);
    return total_rows == 0 ? 0 : total_size / total_rows;
}

Status TabletManager::put_tablet_metadata(const TabletMetadataPtr& metadata, const std::string& metadata_location) {
    TEST_ERROR_POINT("TabletManager::put_tablet_metadata");
    // write metadata file
    // NOTE: the put_tablet_metadata_us total is already recorded by the caller's scope in
    // MetaFileBuilder::finalize(); do not re-open it here or the counter would double-count.
    auto t0 = butil::gettimeofday_us();

    // Serialize a normalized copy that dual-writes the deprecated legacy parallel arrays from
    // segment_metas (so a BE rolled back to a pre-feature version can still read this metadata),
    // without mutating the shared, immutable metadata object.
    auto serializable_metadata = std::make_shared<TabletMetadataPB>(*metadata);
    {
        // Deep-copy + legacy-array normalization is pure CPU; time it apart from the remote write.
        TRACE_COUNTER_SCOPE_LATENCY_US("meta_normalize_us");
        RETURN_IF_ERROR(normalize_tablet_metadata_before_save(serializable_metadata.get()));
    }

    // Record the serialized payload size so a slow publish can be attributed to metadata bloat
    // (driven by rowset / delvec-entry count) rather than object-store write latency.
    TRACE_COUNTER_INCREMENT("tablet_meta_bytes", static_cast<int64_t>(serializable_metadata->ByteSizeLong()));

    // Snapshot the thread-local IO counters around the object-store write so the real network
    // write+sync time is separated from the protobuf serialize CPU inside save_lake_protobuf.
    // The fs writers record add_write/add_sync into TLS unconditionally, so meta_put_write_ns is
    // populated even when the global IO profiler is not running.
    IOProfiler::IOStat io_before;
    IOProfiler::take_tls_io_snapshot(&io_before);
    {
        TRACE_COUNTER_SCOPE_LATENCY_US("meta_save_us");
        RETURN_IF_ERROR(save_lake_protobuf(metadata_location, *serializable_metadata));
    }
    const auto io_delta = IOProfiler::calculate_scoped_tls_io(io_before);
    TRACE_COUNTER_INCREMENT("meta_put_write_ns", static_cast<int64_t>(io_delta.write_time_ns));
    TRACE_COUNTER_INCREMENT("meta_put_sync_ns", static_cast<int64_t>(io_delta.sync_time_ns));
    TRACE_COUNTER_INCREMENT("meta_put_write_bytes", static_cast<int64_t>(io_delta.write_bytes));

    _metacache->cache_tablet_metadata(MetacacheKey::tablet_metadata(metadata_location), metadata);
    bool skip_cache_latest_metadata = false;
    TEST_SYNC_POINT_CALLBACK("TabletManager::skip_cache_latest_metadata", &skip_cache_latest_metadata);
    if (skip_cache_latest_metadata) {
        return Status::OK();
    }
    _metacache->cache_tablet_metadata(tablet_latest_metadata_cache_key(metadata->id()), metadata);

    auto t1 = butil::gettimeofday_us();
    g_put_tablet_metadata_latency << (t1 - t0);
    TRACE("end write tablet metadata");
    return Status::OK();
}

Status TabletManager::put_tablet_metadata(const TabletMetadataPtr& metadata) {
    return put_tablet_metadata(metadata, tablet_metadata_location(metadata->id(), metadata->version()));
}

// A partial_meta entry in the local disk cache: the payload size as a uint64_t and the payload's crc32c as a
// uint32_t, then the serialized TabletMetadataPB. The size comes first so that a read asks the cache for exactly the
// bytes that exist. Header and payload are two reads, and a later retry can overwrite the entry in between; the
// checksum rejects a payload that does not belong to the header read before it.
static constexpr size_t kPartialMetaHeaderSize = sizeof(uint64_t) + sizeof(uint32_t);

static std::string partial_tablet_metadata_cache_key(int64_t tablet_id, int64_t version) {
    // Short on purpose: the key is kept in the cache's index for every entry.
    return fmt::format("lpm/{}/{}", tablet_id, version);
}

static LocalDiskCacheEngine* partial_tablet_metadata_cache() {
    auto* cache = DataCache::GetInstance()->local_disk_cache();
    return cache != nullptr && cache->is_initialized() ? cache : nullptr;
}

Status TabletManager::put_partial_tablet_metadata(const TabletMetadataPtr& metadata) {
    TRACE_COUNTER_SCOPE_LATENCY_US("put_partial_meta_us");
    auto* cache = partial_tablet_metadata_cache();
    if (cache == nullptr) {
        return Status::NotSupported("local disk cache is not enabled");
    }
    std::string payload;
    if (!metadata->SerializeToString(&payload)) {
        return Status::InternalError(fmt::format("fail to serialize metadata of tablet {}", metadata->id()));
    }
    const uint64_t payload_size = payload.size();
    const uint32_t payload_crc = crc32c::Value(payload.data(), payload.size());
    IOBuffer buffer;
    buffer.raw_buf().append(&payload_size, sizeof(payload_size));
    buffer.raw_buf().append(&payload_crc, sizeof(payload_crc));
    buffer.raw_buf().append(payload);
    DiskCacheWriteOptions options;
    options.overwrite = true;
    return cache->write(partial_tablet_metadata_cache_key(metadata->id(), metadata->version()), buffer, &options);
}

StatusOr<TabletMetadataPtr> TabletManager::get_partial_tablet_metadata(int64_t tablet_id, int64_t version,
                                                                       int64_t expected_gtid) {
    TRACE_COUNTER_SCOPE_LATENCY_US("get_partial_meta_us");
    auto* cache = partial_tablet_metadata_cache();
    if (cache == nullptr) {
        return Status::NotFound("local disk cache is not enabled");
    }
    const auto key = partial_tablet_metadata_cache_key(tablet_id, version);
    IOBuffer header;
    RETURN_IF_ERROR(cache->read(key, 0, kPartialMetaHeaderSize, &header, nullptr));
    char header_bytes[kPartialMetaHeaderSize];
    if (header.copy_to(header_bytes, kPartialMetaHeaderSize) != kPartialMetaHeaderSize) {
        return Status::Corruption(fmt::format("truncated partial_meta of tablet {} version {}", tablet_id, version));
    }
    uint64_t payload_size = 0;
    uint32_t payload_crc = 0;
    memcpy(&payload_size, header_bytes, sizeof(payload_size));
    memcpy(&payload_crc, header_bytes + sizeof(payload_size), sizeof(payload_crc));
    IOBuffer body;
    RETURN_IF_ERROR(cache->read(key, kPartialMetaHeaderSize, payload_size, &body, nullptr));
    std::string payload(body.size(), '\0');
    body.copy_to(payload.data(), payload.size());
    auto metadata = std::make_shared<TabletMetadataPB>();
    if (payload.size() != payload_size || crc32c::Value(payload.data(), payload.size()) != payload_crc ||
        !metadata->ParseFromString(payload) || metadata->id() != tablet_id || metadata->version() != version) {
        return Status::Corruption(fmt::format("bad partial_meta of tablet {} version {}", tablet_id, version));
    }
    normalize_tablet_metadata_after_load(metadata.get());
    if (expected_gtid > 0 && metadata->gtid() > 0 && expected_gtid != metadata->gtid()) {
        return Status::NotFound("Not found expected tablet metadata");
    }
    return metadata;
}

Status TabletManager::cache_tablet_metadata(const TabletMetadataPtr& metadata) {
    auto metadata_location = tablet_metadata_location(metadata->id(), metadata->version());
    if (auto ptr = _metacache->lookup_tablet_metadata(MetacacheKey::tablet_metadata(metadata_location),
                                                      /*count_stats=*/false);
        ptr != nullptr) {
        return Status::OK();
    }
    _metacache->cache_tablet_metadata(MetacacheKey::tablet_metadata(metadata_location), metadata);
    _metacache->cache_tablet_metadata(tablet_latest_metadata_cache_key(metadata->id()), metadata);
    return Status::OK();
}

Status TabletManager::put_tablet_metadata(const TabletMetadata& metadata) {
    auto metadata_ptr = std::make_shared<TabletMetadata>(metadata);
    return put_tablet_metadata(std::move(metadata_ptr));
}

DEFINE_FAIL_POINT(get_real_location_failed);
DEFINE_FAIL_POINT(tablet_meta_not_found);

// Pick an anchor tablet id that this worker already owns, if possible. The bundled
// metadata / combined txn log path is derived from a single tablet id even though it
// logically represents the whole batch; all tablets in the batch belong to the same
// partition and resolve to the same root location. But downstream path/filesystem
// construction eventually consults the staros worker cache via get_shard_info. When
// the anchor is local we avoid a cross-node get-shard-info RPC; when it is not (e.g.
// FE picked an aggregator that does not own any tablet in the batch), the worker has
// to fall back to remote fetch. See the FE-side LakeAggregator.chooseAggregatorNode
// for the companion optimization. The load coordinator cannot be chosen that way, so
// the tablet owners hand it their shard info instead, see `borrow_shard_info`.
int64_t TabletManager::pick_local_anchor_tablet_id(const std::vector<int64_t>& candidates) {
    DCHECK(!candidates.empty());
#if defined(USE_STAROS) && !defined(BUILD_FORMAT_LIB)
    for (int64_t tablet_id : candidates) {
        if (is_tablet_in_worker(tablet_id)) {
            return tablet_id;
        }
    }
    if (auto worker = get_staros_worker(); worker != nullptr) {
        for (int64_t tablet_id : candidates) {
            if (worker->has_borrowed_shard_info(tablet_id)) {
                return tablet_id;
            }
        }
    }
#endif
    return candidates.front();
}

std::string TabletManager::export_shard_info(int64_t tablet_id) {
#if defined(USE_STAROS) && !defined(BUILD_FORMAT_LIB)
    if (auto worker = get_staros_worker(); worker != nullptr) {
        if (auto info_or = worker->export_shard_info(tablet_id); info_or.ok()) {
            return std::move(info_or).value();
        }
    }
#endif
    return {};
}

void TabletManager::borrow_shard_info(const std::string& serialized) {
#if defined(USE_STAROS) && !defined(BUILD_FORMAT_LIB)
    if (auto worker = get_staros_worker(); worker != nullptr) {
        if (auto st = worker->borrow_shard_info(serialized); !st.ok()) {
            LOG(WARNING) << "failed to keep the shard info handed over by a tablet owner: " << st;
        }
    }
#endif
}

// Refuse to persist a bundle that does not cover every tablet in |expected_tablet_ids|.
//
// This is an invariant of the file format rather than defensive paranoia: the file name encodes a
// version and the write truncates, so the bundle IS the whole metadata of that version. A map short
// by even one tablet silently yields a version that lacks it, which is unrecoverable once FE marks
// the version visible, because every later publish must read exactly that version as its base and
// can only reproduce the same miss. Failing here instead leaves the version unpublished, which is
// retryable.
static Status check_bundle_tablet_metadata_coverage(const std::map<int64_t, TabletMetadataPB>& tablet_metas,
                                                    const std::set<int64_t>& expected_tablet_ids) {
    std::string missing;
    size_t missing_count = 0;
    for (int64_t expected_id : expected_tablet_ids) {
        if (tablet_metas.find(expected_id) != tablet_metas.end()) {
            continue;
        }
        // Cap the id list: a whole sub-request can go missing at once, and this string ends up in
        // the publish error that FE retries every few milliseconds.
        if (missing_count < 16) {
            missing.append(missing.empty() ? "" : ",").append(std::to_string(expected_id));
        }
        ++missing_count;
    }
    if (missing_count > 0) {
        return Status::InternalError(
                fmt::format("refuse to write incomplete bundle tablet metadata: missing {} of {} tablets [{}{}]",
                            missing_count, expected_tablet_ids.size(), missing, missing_count > 16 ? ",..." : ""));
    }
    return Status::OK();
}

// NOTE: tablet_metas is non-const and we will clear schemas for optimization.
// Callers should ensure thread safety.
Status TabletManager::put_bundle_tablet_metadata(std::map<int64_t, TabletMetadataPB>& tablet_metas,
                                                 const std::set<int64_t>& expected_tablet_ids) {
    TEST_ERROR_POINT("TabletManager::put_bundle_tablet_metadata");
    if (tablet_metas.empty()) {
        return Status::InternalError("tablet_metas cannot be empty");
    }

    RETURN_IF_ERROR(check_bundle_tablet_metadata_coverage(tablet_metas, expected_tablet_ids));

    std::vector<int64_t> candidate_tablet_ids;
    candidate_tablet_ids.reserve(tablet_metas.size());
    for (const auto& [tid, _meta] : tablet_metas) {
        candidate_tablet_ids.push_back(tid);
    }
    const int64_t anchor_tablet_id = pick_local_anchor_tablet_id(candidate_tablet_ids);
    const int64_t anchor_version = tablet_metas.at(anchor_tablet_id).version();

    BundleTabletMetadataPB bundle_meta;
    ASSIGN_OR_RETURN(auto partition_location,
                     MetacacheKey::bundled_metadata_marker(*_location_provider,
                                                           tablet_metadata_root_location(anchor_tablet_id)));
    std::unordered_map<int64_t, TabletSchemaPB> unique_schemas;
    for (auto& [tablet_id, meta] : tablet_metas) {
        (*bundle_meta.mutable_tablet_to_schema())[tablet_id] = meta.schema().id();
        unique_schemas.emplace(meta.schema().id(), meta.schema());
        for (const auto& [schema_id, schema] : meta.historical_schemas()) {
            unique_schemas.emplace(schema_id, schema);
        }
    }

    for (auto& [schema_id, schema] : unique_schemas) {
        (*bundle_meta.mutable_schemas())[schema_id] = std::move(schema);
    }

    auto make_page_pointer = [](int64_t offset, int64_t size) {
        PagePointerPB pointer;
        pointer.set_offset(offset);
        pointer.set_size(size);
        return pointer;
    };

    const std::string meta_location = bundle_tablet_metadata_location(anchor_tablet_id, anchor_version);

    ASSIGN_OR_RETURN(auto fs, FileSystemFactory::CreateSharedFromString(meta_location));
    WritableFileOptions opts{.sync_on_close = true, .mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE};
    ASSIGN_OR_RETURN(auto meta_file, fs->new_writable_file(opts, meta_location));
    std::string serialized_buf;
    int64_t current_offset = 0;
    // Snapshot the mutable config once so a single bundle file is internally consistent: every
    // tablet page and the footer use the same decision, even if the flag is flipped concurrently.
    const bool enable_checksum = config::lake_enable_protobuf_file_checksum;
    for (auto& [tablet_id, meta] : tablet_metas) {
        // Normalize RPC-received metadata on entry exactly like S3-loaded metadata: after-load
        // (extend + back-fill segment_metas from the legacy arrays) BEFORE before-save rebuilds those
        // arrays. During a mixed-version upgrade an old worker can send legacy-shaped metadata whose
        // segment names live only in deprecated_segments; without this after-load the no-extend
        // before-save would drop them. Idempotent for already-normalized (new-worker) metadata.
        normalize_tablet_metadata_after_load(&meta);
        RETURN_IF_ERROR(normalize_tablet_metadata_before_save(&meta));
        meta.clear_schema();
        meta.mutable_historical_schemas()->clear();
        serialized_buf.clear();
        if (!meta.SerializeToString(&serialized_buf)) {
            return Status::InternalError("Failed to serialize tablet metadata");
        }

        (*bundle_meta.mutable_tablet_meta_pages())[tablet_id] =
                make_page_pointer(current_offset, serialized_buf.size());
        if (enable_checksum) {
            // Protects each tablet's metadata page. The shared BundleTabletMetadataPB header
            // (schemas, tablet_to_schema, page pointers, and this checksum map itself) is protected
            // separately by the footer crc32 written below.
            (*bundle_meta.mutable_tablet_meta_page_checksum())[tablet_id] =
                    olap_adler32(ADLER32_INIT, serialized_buf.data(), serialized_buf.size());
        }
        RETURN_IF_ERROR(meta_file->append(Slice(serialized_buf)));
        current_offset += serialized_buf.size();
    }

    serialized_buf.clear();
    if (!bundle_meta.SerializeToString(&serialized_buf)) {
        return Status::IOError("Failed to write shared metadata header");
    }
    RETURN_IF_ERROR(meta_file->append(Slice(serialized_buf)));
    std::string fixed_buf;
    uint64_t size_field_value = serialized_buf.size();
    if (enable_checksum) {
        // Footer layout: [bundle_meta][crc32(bundle_meta)][size | flag]. The crc protects the shared
        // bundle header (schemas, mappings, page pointers, per-page checksums); the high-bit flag in
        // the size lets readers tell this layout apart from the legacy [bundle_meta][size] with no
        // collision risk (a legacy size is always far below 2^63).
        put_fixed32_le(&fixed_buf, olap_adler32(ADLER32_INIT, serialized_buf.data(), serialized_buf.size()));
        size_field_value |= LAKE_BUNDLE_META_CHECKSUM_FLAG;
    }
    put_fixed64_le(&fixed_buf, size_field_value);
    RETURN_IF_ERROR(meta_file->append(Slice(fixed_buf)));
    RETURN_IF_ERROR(meta_file->close());
    _metacache->cache_bundled_metadata_marker(partition_location);
    return Status::OK();
}

Status TabletManager::corrupted_tablet_meta_handler(const Status& s, const std::string& metadata_location) {
    if (s.is_corruption() && config::lake_clear_corrupted_cache_meta) {
        auto drop_status = drop_local_cache(metadata_location);
        TEST_SYNC_POINT_CALLBACK("TabletManager::corrupted_tablet_meta_handler", &drop_status);
        if (!drop_status.ok()) {
            LOG(WARNING) << "clear corrupted cache for " << metadata_location << " failed, "
                         << "error: " << drop_status;
            return s; // return error so load tablet meta can be retried
        }
        LOG(INFO) << "clear corrupted cache for " << metadata_location << ", re-reading after: " << s;
        return Status::OK();
    } else {
        return s;
    }
}

// A txn log is immutable once written, so bytes that fail the checksum or do not parse are most
// likely a corrupted block in the local data cache rather than in remote storage; dropping the cache
// makes the re-read go through to the remote object. Without this, a publish keeps hitting the same
// poisoned cache copy until it is evicted. Gated by lake_clear_corrupted_cache_meta together with
// tablet metadata, since txn logs are metadata files. Segment pages, del files and persistent-index
// sstables recover from cache corruption the same way.
Status TabletManager::corrupted_txn_log_handler(const Status& s, const std::string& txn_log_location) {
    if (s.is_corruption() && config::lake_clear_corrupted_cache_meta) {
        auto drop_status = drop_local_cache(txn_log_location);
        TEST_SYNC_POINT_CALLBACK("TabletManager::corrupted_txn_log_handler", &drop_status);
        if (!drop_status.ok()) {
            LOG(WARNING) << "clear corrupted cache for " << txn_log_location << " failed, "
                         << "error: " << drop_status << ", original error: " << s;
            return s; // report the original corruption so the txn log load can be retried
        }
        LOG(INFO) << "clear corrupted cache for " << txn_log_location << ", re-reading after: " << s;
        return Status::OK();
    } else {
        return s;
    }
}

StatusOr<TabletMetadataPtr> TabletManager::load_tablet_metadata(const string& metadata_location, bool fill_data_cache,
                                                                int64_t expected_gtid,
                                                                const std::shared_ptr<FileSystem>& fs) {
    TEST_ERROR_POINT("TabletManager::load_tablet_metadata");
    // Lets tests count and classify the remote metadata reads a single get_tablet_metadata() issues,
    // which is the whole point of the version-1 layout hint.
    TEST_SYNC_POINT_CALLBACK("TabletManager::load_tablet_metadata:path", const_cast<std::string*>(&metadata_location));
    auto t0 = butil::gettimeofday_us();
    auto metadata = std::make_shared<TabletMetadataPB>();
    auto s = load_tablet_metadata_file_with_meter(metadata_location, metadata.get(), fill_data_cache, fs);
    if (!s.ok()) {
        RETURN_IF_ERROR(corrupted_tablet_meta_handler(s, metadata_location));
        // reset metadata
        metadata = std::make_shared<TabletMetadataPB>();
        // read again, into the freshly allocated metadata
        RETURN_IF_ERROR(load_tablet_metadata_file_with_meter(metadata_location, metadata.get(), fill_data_cache, fs));
    }

    // Back-fill segment_metas from the deprecated legacy arrays for rowsets written by a
    // pre-feature BE, so the migrated readers (which only consume segment_metas) work.
    normalize_tablet_metadata_after_load(metadata.get());

    if (expected_gtid > 0 && metadata->gtid() > 0 && expected_gtid != metadata->gtid()) {
        auto drop_status = drop_local_cache(metadata_location);
        if (!drop_status.ok()) {
            LOG(WARNING) << "clear dirty cache for " << metadata_location << " failed, "
                         << "error: " << drop_status;
            return drop_status;
        }
        LOG(INFO) << "clear dirty cache for " << metadata_location;
        return Status::NotFound("Not found expected tablet metadata");
    }

    g_get_tablet_metadata_latency << (butil::gettimeofday_us() - t0);
    return metadata;
}

StatusOr<TabletMetadataPtr> TabletManager::load_shared_initial_metadata(const std::string& sibling_path,
                                                                        int64_t tablet_id,
                                                                        const CacheOptions& cache_opts,
                                                                        int64_t expected_gtid,
                                                                        const std::shared_ptr<FileSystem>& fs) {
    // Read through the virtual path (the filesystem layer resolves it) but key the metacache entry and
    // the singleflight on the RESOLVED path, so every tablet of the partition shares one entry and one
    // in-flight read: sibling tablets have different virtual roots (staros://<shard>/meta) that map to
    // one physical partition.
    const std::string virtual_path = join_path(prefix_name(sibling_path), tablet_initial_metadata_filename());
    auto cache_key = MetacacheKey::shared_initial_metadata(*_location_provider, virtual_path);

    TabletMetadataPtr shared;
    if (!cache_opts.skip_meta_cache) {
        shared = _metacache->lookup_tablet_metadata(cache_key);
    }
    if (shared == nullptr) {
        // Cached regardless of |cache_opts.fill_meta_cache|. That flag is how publish keeps a tablet's
        // base-version metadata -- read once, then superseded -- out of the metacache, and the shared
        // object is the opposite case: one object per PARTITION that every tablet of the partition
        // reads in the same publish. Honoring the flag here made a cold CN fetch it once per tablet,
        // which is most of the traffic the version-1 hint exists to remove. One entry per partition is
        // not worth protecting the cache from.
        //
        // The singleflight collapses the cold-start burst: publish runs one task per tablet, and every
        // task that misses the metacache before the first read has landed would otherwise issue its
        // own. The key includes |expected_gtid| because load_tablet_metadata() rejects a gtid mismatch,
        // and a waiter must not inherit a check made against another caller's expectation.
        auto load_and_cache = [&]() -> StatusOr<TabletMetadataPtr> {
            ASSIGN_OR_RETURN(auto loaded,
                             load_tablet_metadata(virtual_path, cache_opts.fill_data_cache, expected_gtid, fs));
            _metacache->cache_tablet_metadata(cache_key, loaded);
            return loaded;
        };
        ASSIGN_OR_RETURN(shared, _shared_initial_metadata_group.Do(
                                         fmt::format("{}#{}", cache_key.view(), expected_gtid), load_and_cache));
    }

    // The shared object carries the id of whichever tablet FE picked to create it, so it must be
    // stamped for this caller. Copy rather than mutate: the PB is shared through the metacache.
    if (shared->id() == tablet_id) {
        return shared;
    }
    auto stamped = std::make_shared<TabletMetadataPB>(*shared);
    stamped->set_id(tablet_id);
    return stamped;
}

TabletMetadataPtr TabletManager::get_latest_cached_tablet_metadata(int64_t tablet_id) {
    return _metacache->lookup_tablet_metadata(tablet_latest_metadata_cache_key(tablet_id));
}

void TabletManager::erase_latest_cached_tablet_metadata(int64_t tablet_id) {
    _metacache->erase(tablet_latest_metadata_cache_key(tablet_id));
}

StatusOr<TabletMetadataPtr> TabletManager::get_tablet_metadata(int64_t tablet_id, int64_t version, bool fill_cache,
                                                               int64_t expected_gtid,
                                                               const std::shared_ptr<FileSystem>& fs) {
    CacheOptions cache_opts{.fill_meta_cache = fill_cache, .fill_data_cache = fill_cache};
    return get_tablet_metadata(tablet_id, version, cache_opts, expected_gtid, fs);
}

StatusOr<TabletMetadataPtr> TabletManager::get_tablet_metadata(int64_t tablet_id, int64_t version, bool fill_meta_cache,
                                                               bool fill_data_cache, int64_t expected_gtid,
                                                               const std::shared_ptr<FileSystem>& fs) {
    CacheOptions cache_opts{.fill_meta_cache = fill_meta_cache, .fill_data_cache = fill_data_cache};
    return get_tablet_metadata(tablet_id, version, cache_opts, expected_gtid, fs);
}

StatusOr<TabletMetadataPtr> TabletManager::get_tablet_metadata(int64_t tablet_id, int64_t version,
                                                               const CacheOptions& cache_opts, int64_t expected_gtid,
                                                               const std::shared_ptr<FileSystem>& fs,
                                                               InitialMetadataOrder initial_order) {
    TEST_ERROR_POINT("TabletManager::get_tablet_metadata");
    ASSIGN_OR_RETURN(auto metadata, get_tablet_metadata_impl(tablet_metadata_location(tablet_id, version), tablet_id,
                                                             cache_opts, expected_gtid, fs, initial_order));
    return stamp_tablet_id(std::move(metadata), tablet_id);
}

StatusOr<TabletMetadataPtr> TabletManager::get_tablet_metadata_via_anchor(int64_t tablet_id, int64_t version,
                                                                          int64_t anchor_tablet_id,
                                                                          const CacheOptions& cache_opts) {
    TEST_ERROR_POINT("TabletManager::get_tablet_metadata");
    ASSIGN_OR_RETURN(auto metadata, get_tablet_metadata_impl(tablet_metadata_location(tablet_id, version),
                                                             anchor_tablet_id, cache_opts, 0 /* expected_gtid */,
                                                             nullptr /* fs */, InitialMetadataOrder::kPerTabletFirst));
    return stamp_tablet_id(std::move(metadata), tablet_id);
}

TabletMetadataPtr TabletManager::stamp_tablet_id(TabletMetadataPtr metadata, int64_t tablet_id) {
    // The path-based lookup may resolve a request through a partition-shared metadata object,
    // especially the shared version-1 object. The serialized PB in that object can carry the id of
    // the tablet that originally wrote it rather than |tablet_id|, but a tablet-id overload must
    // always return metadata whose id identifies the requested tablet. Do not normalize the returned
    // PB in place because it may be shared through the metacache; copy only when the id differs.
    if (metadata->id() == tablet_id) {
        return metadata;
    }
    auto tablet_metadata = std::make_shared<TabletMetadata>(*metadata);
    tablet_metadata->set_id(tablet_id);
    return tablet_metadata;
}

StatusOr<TabletMetadataPtr> TabletManager::get_tablet_metadata(const string& path, bool fill_cache,
                                                               int64_t expected_gtid,
                                                               const std::shared_ptr<FileSystem>& fs) {
    CacheOptions cache_opts{.fill_meta_cache = fill_cache, .fill_data_cache = fill_cache};
    return get_tablet_metadata(path, cache_opts, expected_gtid, fs);
}

StatusOr<TabletMetadataPtr> TabletManager::get_tablet_metadata(const string& path, const CacheOptions& cache_opts,
                                                               int64_t expected_gtid,
                                                               const std::shared_ptr<FileSystem>& fs,
                                                               InitialMetadataOrder initial_order) {
    auto tablet_id = parse_tablet_metadata_filename(basename(path)).first;
    return get_tablet_metadata_impl(path, tablet_id, cache_opts, expected_gtid, fs, initial_order);
}

StatusOr<TabletMetadataPtr> TabletManager::get_tablet_metadata_impl(const string& path, int64_t anchor_tablet_id,
                                                                    const CacheOptions& cache_opts,
                                                                    int64_t expected_gtid,
                                                                    const std::shared_ptr<FileSystem>& fs,
                                                                    InitialMetadataOrder initial_order) {
    if (!cache_opts.skip_meta_cache) {
        if (auto ptr = _metacache->lookup_tablet_metadata(MetacacheKey::tablet_metadata(path)); ptr != nullptr) {
            TRACE("got cached tablet metadata");
            return ptr;
        }
    }
    StatusOr<TabletMetadataPtr> metadata_or;
    auto [tablet_id, version] = parse_tablet_metadata_filename(basename(path));
    // Every storage access below goes through |io_path| and |anchor_tablet_id|; |path| only keys the
    // metacache. They name the same object, because |anchor_tablet_id| is in |tablet_id|'s partition.
    std::string anchored_path;
    if (anchor_tablet_id != tablet_id) {
        anchored_path = join_path(tablet_metadata_root_location(anchor_tablet_id), basename(path));
    }
    const std::string& io_path = (anchor_tablet_id == tablet_id) ? path : anchored_path;
    const bool wants_initial_version = (tablet_id != 0 && version == kInitialVersion);
    // ORDERING INVARIANT for version 1: ask for the tablet's OWN key first, and only fall back to the
    // partition-shared object. Not a style choice -- it is what keeps a mixed-index partition correct.
    // Rollup and schema-change shadow indexes ALWAYS get per-tablet version-1 objects: LakeRollupJob
    // and LakeTableSchemaChangeJob deliberately opt out of the shared layout, because the shared name
    // is keyed on tablet id 0 with no index discriminator and a second index writing it would clobber
    // the base index's object. Those shadow tablets sit in the SAME metadata directory as a base
    // index that may own a shared object, so consulting the shared object first would hand them the
    // base index's schema -- and that object exists, so the read succeeds and nothing signals the
    // mistake.
    //
    // The one sanctioned reversal is kSharedFirst, which a caller may pass only while holding FE's
    // per-request hint -- FE sends it after confirming the partition holds exactly one index, and it
    // is never remembered past the request. It pays off because a partition created with
    // TCreateTabletReq::enable_tablet_creation_optimization never writes a per-tablet version-1 key
    // at all, making the probe a guaranteed NotFound for every one of its tablets. The
    // bundled-metadata marker cannot absorb that probe either: get_single_tablet_metadata()
    // short-circuits at kInitialVersion before reading anything, since there is no version-1 *bundle*
    // -- the shared object is a plain TabletMetadataPB.
    bool shared_initial_attempted = false;
    if (wants_initial_version && initial_order == InitialMetadataOrder::kSharedFirst) {
        shared_initial_attempted = true;
        metadata_or = load_shared_initial_metadata(io_path, tablet_id, cache_opts, expected_gtid, fs);
        if (metadata_or.status().is_not_found()) {
            // The hint did not match the layout: the shared object has been vacuumed, or this
            // partition owns per-tablet version-1 objects after all. Fall back, which is why the hint
            // costs a request rather than correctness when it is wrong.
            metadata_or = load_tablet_metadata(io_path, cache_opts.fill_data_cache, expected_gtid, fs);
        }
    } else if (lookup_cached_bundled_metadata_partition_marker(anchor_tablet_id)) {
        // The bundle is addressed from |anchor_tablet_id| through this process's LocationProvider, not
        // from |path|; see the precondition on the declaration of the path overload.
        metadata_or =
                get_single_tablet_metadata_impl(tablet_id, version, anchor_tablet_id, cache_opts, expected_gtid, fs);
        if (metadata_or.status().is_not_found()) {
            metadata_or = load_tablet_metadata(io_path, cache_opts.fill_data_cache, expected_gtid, fs);
        }
    } else {
        metadata_or = load_tablet_metadata(io_path, cache_opts.fill_data_cache, expected_gtid, fs);
        if (metadata_or.status().is_not_found()) {
            metadata_or = get_single_tablet_metadata_impl(tablet_id, version, anchor_tablet_id, cache_opts,
                                                          expected_gtid, fs);
            if (metadata_or.ok()) {
                cache_bundled_metadata_partition_marker(anchor_tablet_id);
            }
        }
    }

    if (metadata_or.status().is_not_found() && wants_initial_version && !shared_initial_attempted) {
        // Last-resort: this tablet has no version-1 key of its own, so try the partition-shared
        // object. Reached on any read that carries no hint, and on a partition whose shared layout FE
        // does not hint: one built by an older FE under Config.lake_enable_tablet_creation_optimization
        // rather than `file_bundling`, or a range-distribution partition created before FE stopped giving
        // those tables the shared layout. FE has since retired that config, but nothing else identifies
        // the partitions it built -- they are not `file_bundling` -- so this fallback is the only way their
        // version 1 resolves. Do not remove it while such partitions may still exist.
        //
        // Reached only after the tablet's own key missed, which is what the ordering invariant above
        // requires, and it memoizes nothing about the layout: the object itself is cached (see
        // load_shared_initial_metadata), but the decision to consult it is made afresh on every read.
        // Remembering that this partition resolved through the shared object would let a base-index
        // tablet's success talk a shadow tablet out of reading its own key on a later call --
        // reintroducing exactly the wrong-schema read the ordering prevents.
        metadata_or = load_shared_initial_metadata(io_path, tablet_id, cache_opts, expected_gtid, fs);
    }

    // CN-Free Tablet Creation fallback: when cn_free_tablet_creation is enabled, DDL skips
    // writing version 1 metadata to object storage. When a consumer first needs version 1
    // metadata, we fetch the tablet's initial configuration from FE and construct the
    // TabletMetadataPB on demand.
    //
    // The fs == nullptr check excludes cross-cluster replication reads, where |fs| points to
    // the source cluster's object storage. Without this check, a source tablet_id that
    // coincidentally matches a local tablet_id would cause us to fetch the wrong metadata
    // from the local FE. Other local callers that pass non-null fs (e.g. LakeDelvecLoader)
    // do not request version 1 in practice, since version 1 has no rowsets or delvecs.
    //
    // TODO: splitting this overload into a local id-addressed reader and one that takes its root
    // explicitly would make that exclusion structural instead of inferred from |fs|.
    if (metadata_or.status().is_not_found() && tablet_id != 0 && version == kInitialVersion && fs == nullptr) {
        metadata_or = construct_initial_metadata(tablet_id);
    }

    if (!metadata_or.ok()) {
        return metadata_or.status();
    }

    if (cache_opts.fill_meta_cache) {
        _metacache->cache_tablet_metadata(MetacacheKey::tablet_metadata(path), metadata_or.value());
    }
    TRACE("end read tablet metadata");
    return metadata_or.value();
}

StatusOr<BundleTabletMetadataPtr> TabletManager::parse_bundle_tablet_metadata(const std::string& path,
                                                                              const std::string& serialized_string) {
    const auto* data = serialized_string.data();
    auto file_size = serialized_string.size();
    const auto size_field = sizeof(uint64_t); // trailing 8-byte bundle metadata size, present in both layouts
    RETURN_IF(file_size < size_field,
              Status::Corruption(strings::Substitute("deserialized shared metadata($0) failed, file_size($1) too small",
                                                     path, file_size)));
    auto raw_size_field = decode_fixed64_le((uint8_t*)(data + file_size - size_field));

    // The high bit of the size field marks the checksummed footer layout written when
    // lake_enable_protobuf_file_checksum is on:
    //   [bundle_meta][crc32(bundle_meta)][size | flag]
    // versus the legacy footer [bundle_meta][size]. This is collision-free: a legacy size is bounded
    // by protobuf's 2GB message limit and so never has this bit set. Mask it off to get the real size.
    const bool checksummed = (raw_size_field & LAKE_BUNDLE_META_CHECKSUM_FLAG) != 0;
    const uint64_t bundle_metadata_size = raw_size_field & ~LAKE_BUNDLE_META_CHECKSUM_FLAG;
    uint32_t stored_checksum = 0;
    size_t bundle_metadata_offset = 0;
    if (checksummed) {
        const size_t crc_field = sizeof(uint32_t);
        RETURN_IF(file_size < size_field + crc_field + bundle_metadata_size,
                  Status::Corruption(strings::Substitute(
                          "deserialized shared metadata($0) failed, file_size($1), bundle_metadata_size($2)", path,
                          file_size, bundle_metadata_size)));
        stored_checksum = decode_fixed32_le((uint8_t*)(data + file_size - size_field - crc_field));
        bundle_metadata_offset = file_size - size_field - crc_field - bundle_metadata_size;
    } else {
        RETURN_IF(file_size < size_field + bundle_metadata_size,
                  Status::Corruption(strings::Substitute(
                          "deserialized shared metadata($0) failed, file_size($1), bundle_metadata_size($2)", path,
                          file_size, bundle_metadata_size)));
        bundle_metadata_offset = file_size - size_field - bundle_metadata_size;
    }
    RETURN_IF(bundle_metadata_size == 0,
              Status::Corruption(
                      strings::Substitute("deserialized shared metadata($0) failed, bundle_metadata_size(0)", path)));

    const char* bundle_metadata_str = data + bundle_metadata_offset;
    if (checksummed) {
        uint32_t computed = olap_adler32(ADLER32_INIT, bundle_metadata_str, bundle_metadata_size);
        RETURN_IF(computed != stored_checksum,
                  Status::Corruption(
                          strings::Substitute("mismatched checksum of bundle tablet metadata($0), expect($1) real($2)",
                                              path, stored_checksum, computed)));
    }

    auto bundle_metadata = std::make_shared<BundleTabletMetadataPB>();
    RETURN_IF(!bundle_metadata->ParseFromArray(bundle_metadata_str, bundle_metadata_size),
              Status::Corruption(strings::Substitute("deserialized shared metadata failed")));
#ifdef BE_TEST
    bool inject_error = false;
    TEST_SYNC_POINT_CALLBACK("TabletManager::parse_bundle_tablet_metadata::corruption", &inject_error);
    if (inject_error) {
        return Status::Corruption("injected error");
    }
#endif
    return bundle_metadata;
}

Status TabletManager::load_tablet_metadata_file_with_meter(const std::string& path, TabletMetadataPB* metadata,
                                                           bool fill_cache, const std::shared_ptr<FileSystem>& fs) {
    auto status = load_lake_protobuf(path, metadata, fill_cache, fs);
    if (status.is_not_found()) {
        StorageMetrics::instance()->lake_tablet_metadata_get_not_found_total.increment(1);
    }
    return status;
}

StatusOr<std::string> TabletManager::read_bundle_metadata_file_with_meter(FileSystem* fs, const std::string& path,
                                                                          bool skip_fill_local_cache) {
    RandomAccessFileOptions opts{.skip_fill_local_cache = skip_fill_local_cache};
    auto read_result = [&]() -> StatusOr<std::string> {
        ASSIGN_OR_RETURN(auto input_file, fs->new_random_access_file(opts, path));
        return input_file->read_all();
    }();
    if (!read_result.ok() && read_result.status().is_not_found()) {
        StorageMetrics::instance()->lake_tablet_metadata_get_not_found_total.increment(1);
    }
    return read_result;
}

StatusOr<TabletMetadataPtrs> TabletManager::get_metas_from_bundle_tablet_metadata(const std::string& location,
                                                                                  FileSystem* input_fs) {
    std::shared_ptr<FileSystem> owned_fs;
    if (input_fs == nullptr) {
        ASSIGN_OR_RETURN(owned_fs, FileSystemFactory::CreateSharedFromString(location));
        input_fs = owned_fs.get();
    }
    ASSIGN_OR_RETURN(auto serialized_string,
                     read_bundle_metadata_file_with_meter(input_fs, location, /*skip_fill_local_cache=*/true));
    TabletMetadataPtrs metadatas;
    RETURN_IF_ERROR(parse_bundle_metadata_with_reread(
            input_fs, location, /*skip_fill_local_cache=*/true, std::move(serialized_string),
            [&](const std::string& content, const BundleTabletMetadataPtr& footer) -> Status {
                metadatas.clear();
                metadatas.reserve(footer->tablet_meta_pages().size());
                for (const auto& [tablet_id, _] : footer->tablet_meta_pages()) {
                    ASSIGN_OR_RETURN(auto metadata, parse_bundle_tablet_page(location, content, *footer, tablet_id));
                    RETURN_IF(metadata->id() != tablet_id,
                              Status::InternalError(
                                      fmt::format("Tablet ID mismatch in bundle metadata, expected: {}, found: {}",
                                                  tablet_id, metadata->id())));
                    metadatas.push_back(std::move(metadata));
                }
                return Status::OK();
            }));
    return metadatas;
}

Status TabletManager::parse_bundle_metadata_with_reread(
        FileSystem* fs, const std::string& path, bool skip_fill_local_cache, std::string content,
        const std::function<Status(const std::string& content, const BundleTabletMetadataPtr& footer)>& consume) {
    auto parse = [&]() -> Status {
        ASSIGN_OR_RETURN(auto footer, parse_bundle_tablet_metadata(path, content));
        return consume(content, footer);
    };
    auto st = parse();
    if (!st.is_corruption()) {
        return st;
    }
    RETURN_IF_ERROR(corrupted_tablet_meta_handler(st, path));
    TRACE("re-read bundle metadata $0 after: $1", path, st.to_string());
    // Read the file directly rather than through a read shared with concurrent callers, which may have
    // started before the drop and would return the same bytes.
    ASSIGN_OR_RETURN(content, read_bundle_metadata_file_with_meter(fs, path, skip_fill_local_cache));
    return parse();
}

StatusOr<MutableTabletMetadataPtr> TabletManager::parse_bundle_tablet_page(const std::string& path,
                                                                           const std::string& content,
                                                                           const BundleTabletMetadataPB& footer,
                                                                           int64_t tablet_id) {
    auto page_it = footer.tablet_meta_pages().find(tablet_id);
    if (page_it == footer.tablet_meta_pages().end()) {
        return Status::NotFound(strings::Substitute("can not find tablet $0 from shared tablet metadata", tablet_id));
    }
    const uint64_t offset = page_it->second.offset();
    const uint64_t size = page_it->second.size();
    // Two comparisons, since offset + size can wrap around when a footer without a checksum holds garbage.
    if (offset > content.size() || size > content.size() - offset) {
        return Status::Corruption(
                strings::Substitute("deserialized shared metadata($0) failed, file_size($1) too small($2/$3)", path,
                                    content.size(), offset, size));
    }
    const char* page = content.data() + offset;
    auto crc_it = footer.tablet_meta_page_checksum().find(tablet_id);
    if (crc_it != footer.tablet_meta_page_checksum().end() &&
        olap_adler32(ADLER32_INIT, page, size) != crc_it->second) {
        return Status::Corruption(
                strings::Substitute("mismatched checksum of tablet $0 metadata in shared metadata", tablet_id));
    }
    auto metadata = std::make_shared<TabletMetadataPB>();
    if (!metadata->ParseFromArray(page, size)) {
        return Status::Corruption(strings::Substitute("deserialized tablet $0 metadata failed", tablet_id));
    }
    normalize_tablet_metadata_after_load(metadata.get());
    return metadata;
}

StatusOr<TabletMetadataPtr> TabletManager::get_single_tablet_metadata(int64_t tablet_id, int64_t version,
                                                                      bool fill_cache, int64_t expected_gtid,
                                                                      const std::shared_ptr<FileSystem>& fs) {
    CacheOptions cache_opts{.fill_meta_cache = fill_cache, .fill_data_cache = fill_cache};
    return get_single_tablet_metadata(tablet_id, version, cache_opts, expected_gtid, fs);
}

StatusOr<TabletMetadataPtr> TabletManager::get_single_tablet_metadata(int64_t tablet_id, int64_t version,
                                                                      const CacheOptions& cache_opts,
                                                                      int64_t expected_gtid,
                                                                      const std::shared_ptr<FileSystem>& fs) {
    return get_single_tablet_metadata_impl(tablet_id, version, tablet_id, cache_opts, expected_gtid, fs);
}

DEFINE_FAIL_POINT(tablet_schema_not_found_in_bundle_metadata);
StatusOr<TabletMetadataPtr> TabletManager::get_single_tablet_metadata_impl(int64_t tablet_id, int64_t version,
                                                                           int64_t anchor_tablet_id,
                                                                           const CacheOptions& cache_opts,
                                                                           int64_t expected_gtid,
                                                                           const std::shared_ptr<FileSystem>& fs) {
    auto tablet_path = tablet_metadata_location(tablet_id, version);
    if (!cache_opts.skip_meta_cache) {
        // Not counted: get_tablet_metadata_impl() has already counted its own lookup of this key.
        if (auto ptr = _metacache->lookup_tablet_metadata(MetacacheKey::tablet_metadata(tablet_path),
                                                          /*count_stats=*/false);
            ptr != nullptr) {
            return ptr;
        }
    }
    if (version == kInitialVersion) {
        return Status::NotFound("Not found expected tablet metadata");
    }
    auto path = bundle_tablet_metadata_location(anchor_tablet_id, version);
    TEST_SYNC_POINT_CALLBACK("TabletManager::get_single_tablet_metadata", &path);
    ASSIGN_OR_RETURN(auto real_path, _location_provider->real_location(path));
    std::shared_ptr<FileSystem> file_system;
    if (!fs) {
        ASSIGN_OR_RETURN(file_system, FileSystemFactory::CreateSharedFromString(path));
    } else {
        file_system = fs;
    }
    // TODO(zhangqiang)
    // `read_all` only need to one api call and not increase the IOPS
    // but it will incur additional IO bandwidth overhead
    // Perhaps we need to consider the additional costs of IO bandwidth and IOPS later.
    g_read_bundle_tablet_meta_cnt << 1;
    auto t0 = butil::gettimeofday_us();
    auto read_bundle_metadata_from_remote = [&]() -> StatusOr<std::string> {
        g_read_bundle_tablet_meta_real_access_cnt << 1;
        return read_bundle_metadata_file_with_meter(file_system.get(), path,
                                                    /*skip_fill_local_cache=*/!cache_opts.fill_data_cache);
    };
    // use real path as key, so that every tablet can share a same path of bundle tablet meta.
    ASSIGN_OR_RETURN(auto serialized_string,
                     _bundle_tablet_metadata_group.Do(real_path, read_bundle_metadata_from_remote));
    g_read_bundle_tablet_meta_latency << (butil::gettimeofday_us() - t0);

    BundleTabletMetadataPtr bundle_metadata;
    MutableTabletMetadataPtr metadata;
    RETURN_IF_ERROR(parse_bundle_metadata_with_reread(
            file_system.get(), path, /*skip_fill_local_cache=*/!cache_opts.fill_data_cache,
            std::move(serialized_string),
            [&](const std::string& content, const BundleTabletMetadataPtr& footer) -> Status {
                ASSIGN_OR_RETURN(metadata, parse_bundle_tablet_page(path, content, *footer, tablet_id));
                bundle_metadata = footer;
                return Status::OK();
            }));

    FAIL_POINT_TRIGGER_EXECUTE(tablet_schema_not_found_in_bundle_metadata, { tablet_id = 10003; });
    auto schema_id = bundle_metadata->tablet_to_schema().find(tablet_id);
    if (schema_id == bundle_metadata->tablet_to_schema().end()) {
        return Status::Corruption(
                strings::Substitute("tablet $0 metadata can not find schema_id in shared metadata", tablet_id));
    }
    auto schema_it = bundle_metadata->schemas().find(schema_id->second);
    if (schema_it == bundle_metadata->schemas().end()) {
        return Status::Corruption(strings::Substitute("tablet $0 metadata can not find schema($1) in shared metadata",
                                                      tablet_id, schema_id->second));
    } else {
        metadata->mutable_schema()->CopyFrom(schema_it->second);
        auto& item = (*metadata->mutable_historical_schemas())[schema_id->second];
        item.CopyFrom(schema_it->second);
    }

    // The schema was stripped from the bundle and only restored above, so the earlier
    // normalize_tablet_metadata_after_load() could not tell this was a primary-key tablet.
    // Re-apply the cloud-native persistent index normalization now that keys_type is known.
    force_cloud_native_pk_persistent_index(metadata.get());

    for (auto& [_, schema_id] : metadata->rowset_to_schema()) {
        schema_it = bundle_metadata->schemas().find(schema_id);
        if (schema_it == bundle_metadata->schemas().end()) {
            return Status::Corruption(strings::Substitute(
                    "tablet $0 metadata can not find schema($1) in shared metadata", tablet_id, schema_id));
        } else {
            auto& item = (*metadata->mutable_historical_schemas())[schema_id];
            item.CopyFrom(schema_it->second);
        }
    }

    if (expected_gtid > 0 && metadata->gtid() > 0 && expected_gtid != metadata->gtid()) {
        // The stale bytes came from the bundle file, not from the per-tablet file named by |tablet_path|.
        auto drop_status = drop_local_cache(path);
        if (!drop_status.ok()) {
            LOG(WARNING) << "clear dirty cache for " << path << " failed, "
                         << "error: " << drop_status;
            return drop_status;
        }
        LOG(INFO) << "clear dirty cache for " << path;
        return Status::NotFound("Not found expected tablet metadata");
    }

    if (cache_opts.fill_meta_cache) {
        _metacache->cache_tablet_metadata(MetacacheKey::tablet_metadata(tablet_path), metadata);
    }

    return metadata;
}

Status TabletManager::delete_tablet_metadata(int64_t tablet_id, int64_t version) {
    auto location = tablet_metadata_location(tablet_id, version);
    _metacache->erase(MetacacheKey::tablet_metadata(location));
    if (version <= kInitialVersion) {
        return ignore_not_found(fs::delete_file(location));
    }
    return fs::delete_file(location);
}

StatusOr<TabletMetadataIter> TabletManager::list_tablet_metadata(int64_t tablet_id) {
    std::set<std::string> objects;
    // TODO: construct prefix in LocationProvider
    std::string prefix = fmt::format("{:016X}_", tablet_id);

    auto root = _location_provider->metadata_root_location(tablet_id);
    ASSIGN_OR_RETURN(auto fs, FileSystemFactory::CreateSharedFromString(root));
    auto scan_cb = [&](std::string_view name) {
        if (HasPrefixString(name, prefix)) {
            objects.insert(join_path(root, name));
        }
        return true;
    };

    RETURN_IF_ERROR(fs->iterate_dir(root, scan_cb));

    if (objects.empty()) {
        // Put tablet initial metadata
        objects.insert(join_path(root, tablet_initial_metadata_filename()));
    }

    return TabletMetadataIter{this, tablet_id, std::move(objects)};
}

StatusOr<TxnLogPtr> TabletManager::load_txn_log(const std::string& txn_log_path, bool fill_cache) {
    TEST_ERROR_POINT("TabletManager::load_txn_log");
    auto t0 = butil::gettimeofday_us();
    auto meta = std::make_shared<TxnLog>();
    auto s = load_lake_protobuf(txn_log_path, meta.get(), fill_cache);
    if (!s.ok()) {
        RETURN_IF_ERROR(corrupted_txn_log_handler(s, txn_log_path));
        // The failed parse may have left partial content behind, so read again into a fresh log.
        meta = std::make_shared<TxnLog>();
        RETURN_IF_ERROR(load_lake_protobuf(txn_log_path, meta.get(), fill_cache));
    }
    // Back-fill the structured fields from the deprecated legacy arrays for logs written by a pre-feature BE.
    normalize_txn_log_after_load(meta.get());
    auto t1 = butil::gettimeofday_us();
    g_get_txn_log_latency << (t1 - t0);
    return std::move(meta);
}

StatusOr<TxnLogPtr> TabletManager::get_txn_vlog(const std::string& path, bool fill_cache) {
    TEST_ERROR_POINT("TabletManager::get_txn_vlog");
    return get_txn_log(path, fill_cache);
}

StatusOr<TxnLogVector> TabletManager::get_txn_vlog_group(const std::string& path, bool fill_cache) {
    TEST_ERROR_POINT("TabletManager::get_txn_vlog");
    auto t0 = butil::gettimeofday_us();
    // Set once bytes that carry a checksum have decoded. A validation failure after that is the file as written,
    // which dropping the cached copy and reading it again cannot change, so it skips the corruption handler.
    bool checksum_verified = false;
    auto load = [&]() -> StatusOr<TxnLogVector> {
        checksum_verified = false;
        ASSIGN_OR_RETURN(auto fs, FileSystemFactory::CreateSharedFromString(path));
        RandomAccessFileOptions opts{.skip_fill_local_cache = !fill_cache};
        ASSIGN_OR_RETURN(auto file, fs->new_random_access_file(opts, path));
        ASSIGN_OR_RETURN(auto content, file->read_all());
        const auto magic = txn_vlog_magic(content);
        const bool grouped = magic == kTxnVlogGroupMagic;
        if (!grouped && is_txn_vlog_group_file(path)) {
            // Do not let a damaged group header fall back to the legacy single-log parser.
            return Status::Corruption(fmt::format("txn vlog group {} lacks the group header", path));
        }
        TxnLogVector logs;
        if (grouped) {
            CombinedTxnLogPB group;
            RETURN_IF_ERROR(ProtobufFileWithHeader::load_from_buffer(&group, content, kTxnVlogGroupMagic));
            logs.reserve(group.txn_logs_size());
            for (auto& log : *group.mutable_txn_logs()) {
                normalize_txn_log_after_load(&log);
                logs.push_back(std::make_shared<TxnLog>(std::move(log)));
            }
        } else {
            auto log = std::make_shared<TxnLog>();
            RETURN_IF_ERROR(ProtobufFileWithHeader::load_from_buffer(log.get(), content, LAKE_META_HEADER_MAGIC_NUMBER,
                                                                     /*allow_plain_protobuf_fallback=*/true));
            normalize_txn_log_after_load(log.get());
            logs.push_back(std::move(log));
        }
        checksum_verified = grouped || magic == LAKE_META_HEADER_MAGIC_NUMBER;
        auto st = validate_txn_vlog_group(logs, grouped);
        if (!st.ok()) {
            return Status::Corruption(st.to_string());
        }
        return logs;
    };
    auto result = load();
    if (!result.ok() && !checksum_verified) {
        RETURN_IF_ERROR(corrupted_txn_log_handler(result.status(), path));
        // A cached filesystem block may have been corrupt. Re-read into fresh protobufs after the
        // existing cache-corruption handler drops it, as load_txn_log does for single logs.
        result = load();
    }
    if (result.ok()) {
        g_get_txn_log_latency << (butil::gettimeofday_us() - t0);
    }
    return result;
}

StatusOr<TxnLogVector> TabletManager::get_txn_vlog_group(int64_t tablet_id, int64_t version, std::string* path) {
    // Through the metacache, as a legacy version log was read before statement groups existed.
    return resolve_txn_vlog(tablet_id, version, get_txn_vlog(txn_vlog_location(tablet_id, version), false), path);
}

StatusOr<TxnLogVector> TabletManager::resolve_txn_vlog(int64_t tablet_id, int64_t version, StatusOr<TxnLogPtr> legacy,
                                                       std::string* path) {
    if (!legacy.ok() && (legacy.status().is_not_found() || legacy.status().is_corruption())) {
        // No legacy file, or a damaged one next to the group a retry wrote after a writer-flag change.
        auto group_path = txn_vlog_group_location(tablet_id, version);
        auto group = get_txn_vlog_group(group_path, false);
        // With neither file this reports the legacy one, as the read did before statement groups existed.
        if (group.ok() || (legacy.status().is_not_found() && !group.status().is_not_found())) {
            if (path != nullptr) {
                *path = std::move(group_path);
            }
            return group;
        }
    }
    if (path != nullptr) {
        *path = txn_vlog_location(tablet_id, version);
    }
    ASSIGN_OR_RETURN(auto log, std::move(legacy));
    return TxnLogVector{std::move(log)};
}

StatusOr<TxnLogPtr> TabletManager::get_txn_slog(const std::string& path, bool fill_cache) {
    TEST_ERROR_POINT("TabletManager::get_txn_slog");
    return get_txn_log(path, fill_cache);
}

StatusOr<TxnLogPtr> TabletManager::get_txn_log(const std::string& path, bool fill_cache) {
    if (auto ptr = _metacache->lookup_txn_log(MetacacheKey::txn_log(path)); ptr != nullptr) {
        TRACE("got cached txn log");
        return ptr;
    }
    ASSIGN_OR_RETURN(auto ptr, load_txn_log(path, fill_cache));
    if (fill_cache) {
        _metacache->cache_txn_log(MetacacheKey::txn_log(path), ptr);
    }
    TRACE("end load txn log");
    return ptr;
}

StatusOr<CombinedTxnLogPtr> TabletManager::load_combined_txn_log(const std::string& path, bool fill_cache) {
    TEST_ERROR_POINT("TabletManager::get_combined_txn_log");
    auto log = std::make_shared<CombinedTxnLogPB>();
    auto s = load_lake_protobuf(path, log.get(), fill_cache);
    if (!s.ok()) {
        RETURN_IF_ERROR(corrupted_txn_log_handler(s, path));
        // The failed parse may have left partial content behind, so read again into a fresh log.
        log = std::make_shared<CombinedTxnLogPB>();
        RETURN_IF_ERROR(load_lake_protobuf(path, log.get(), fill_cache));
    }
    // Back-fill the structured fields from the deprecated legacy arrays for logs written by a pre-feature BE.
    for (auto& txn_log : *log->mutable_txn_logs()) {
        normalize_txn_log_after_load(&txn_log);
    }
    return log;
}

StatusOr<CombinedTxnLogPtr> TabletManager::get_combined_txn_log(const std::string& path, bool fill_cache) {
    return get_combined_txn_log(path, CacheOptions{.fill_meta_cache = fill_cache, .fill_data_cache = fill_cache});
}

StatusOr<CombinedTxnLogPtr> TabletManager::get_combined_txn_log(const std::string& path,
                                                                const CacheOptions& cache_opts) {
    ASSIGN_OR_RETURN(auto cache_key, MetacacheKey::combined_txn_log(*_location_provider, path));
    if (auto ptr = _metacache->lookup_combined_txn_log(cache_key); ptr != nullptr) {
        TRACE("got cached combined txn log");
        return ptr;
    }
    return _combined_txn_log_group.Do(std::string(cache_key.view()), [&]() -> StatusOr<CombinedTxnLogPtr> {
        ASSIGN_OR_RETURN(auto log, load_combined_txn_log(path, cache_opts.fill_data_cache));
        if (cache_opts.fill_meta_cache) {
            _metacache->cache_combined_txn_log(cache_key, log);
        }
        return log;
    });
}

StatusOr<TxnLogPtr> TabletManager::get_txn_log(int64_t tablet_id, int64_t txn_id) {
    return get_txn_log(txn_log_location(tablet_id, txn_id));
}

StatusOr<TxnLogPtr> TabletManager::get_txn_log(int64_t tablet_id, int64_t txn_id, const PUniqueId& load_id) {
    return get_txn_log(txn_log_location(tablet_id, txn_id, load_id));
}

StatusOr<TxnLogPtr> TabletManager::get_txn_slog(int64_t tablet_id, int64_t txn_id) {
    return get_txn_log(txn_slog_location(tablet_id, txn_id));
}

DEFINE_FAIL_POINT(put_txn_log_fail);
Status TabletManager::put_txn_log(const TxnLogPtr& log, const std::string& path) {
    FAIL_POINT_TRIGGER_RETURN(put_txn_log_fail, Status::InternalError("put_txn_log_fail"));
    if (UNLIKELY(!log->has_tablet_id())) {
        return Status::InvalidArgument("txn log does not have tablet id");
    }
    if (UNLIKELY(!log->has_txn_id())) {
        return Status::InvalidArgument("txn log does not have txn id");
    }
    DUMP_TRACE_IF_TIMEOUT(config::lake_put_txn_log_timeout_guard_ms);
    auto t0 = butil::gettimeofday_us();

    // Serialize a normalized copy that dual-writes the deprecated legacy parallel arrays from the
    // structured fields (for rollback compat) without mutating the shared, immutable log object.
    auto serializable_log = std::make_shared<TxnLog>(*log);
    RETURN_IF_ERROR(normalize_txn_log_before_save(serializable_log.get()));

    RETURN_IF_ERROR(save_lake_protobuf(path, *serializable_log));

    _metacache->cache_txn_log(MetacacheKey::txn_log(path), log);

    VLOG(2) << "put log path " << path << " log " << log->DebugString();

    auto t1 = butil::gettimeofday_us();
    g_put_txn_log_latency << (t1 - t0);
    return Status::OK();
}

Status TabletManager::put_txn_log(const TxnLogPtr& log) {
    if (log->has_load_id()) {
        return put_txn_log(log, txn_log_location(log->tablet_id(), log->txn_id(), log->load_id()));
    } else {
        return put_txn_log(log, txn_log_location(log->tablet_id(), log->txn_id()));
    }
}

Status TabletManager::put_txn_log(const TxnLog& log) {
    return put_txn_log(std::make_shared<TxnLog>(log));
}

Status TabletManager::put_txn_slog(const TxnLogPtr& log) {
    return put_txn_log(log, txn_slog_location(log->tablet_id(), log->txn_id()));
}

Status TabletManager::put_txn_slog(const TxnLogPtr& log, const std::string& path) {
    return put_txn_log(log, path);
}

Status TabletManager::put_txn_vlog(const TxnLogPtr& log, int64_t version) {
    return put_txn_log(log, txn_vlog_location(log->tablet_id(), version));
}

Status TabletManager::put_txn_vlog_group(const TxnLogVector& logs, int64_t version) {
    RETURN_IF_ERROR(validate_txn_vlog_group(logs, logs.size() > 1));
    if (logs.size() == 1) {
        return put_txn_vlog(logs.front(), version);
    }
    // A file of its own: the legacy version log is never rewritten in this format, so a cached copy of it
    // can never turn stale.
    const auto path = txn_vlog_group_location(logs.front()->tablet_id(), version);
    // The fail point, slow-write guard and latency metric of put_txn_log.
    FAIL_POINT_TRIGGER_RETURN(put_txn_log_fail, Status::InternalError("put_txn_log_fail"));
    DUMP_TRACE_IF_TIMEOUT(config::lake_put_txn_log_timeout_guard_ms);
    auto t0 = butil::gettimeofday_us();
    CombinedTxnLogPB group;
    for (const auto& source : logs) {
        auto* log = group.add_txn_logs();
        log->CopyFrom(*source);
        normalize_txn_log_after_load(log);
        RETURN_IF_ERROR(normalize_txn_log_before_save(log));
    }
    // Always emit the distinct header, even with the general protobuf checksum option disabled.
    // Without it an older reader could parse CombinedTxnLogPB as an all-default TxnLogPB and a
    // cross-publish could then rewrite tablet_id and advance visibility without applying any data.
    RETURN_IF_ERROR(ProtobufFileWithHeader(path, kTxnVlogGroupMagic).save(group));
    VLOG(2) << "put txn vlog group path " << path << " statement count " << logs.size();
    g_put_txn_log_latency << (butil::gettimeofday_us() - t0);
    return Status::OK();
}

static Status check_combined_txn_log_coverage(const CombinedTxnLogPB& logs,
                                              const std::set<int64_t>& expected_tablet_ids) {
    if (expected_tablet_ids.empty()) {
        return Status::OK();
    }
    std::set<int64_t> present;
    for (const auto& log : logs.txn_logs()) {
        present.insert(log.tablet_id());
    }
    std::string missing;
    size_t missing_count = 0;
    for (int64_t expected_id : expected_tablet_ids) {
        if (present.count(expected_id) > 0) {
            continue;
        }
        // Cap the id list: a whole node's contribution can go missing at once, and this string
        // ends up in a load error that gets logged and returned to the client.
        if (missing_count < 16) {
            missing.append(missing.empty() ? "" : ",").append(std::to_string(expected_id));
        }
        ++missing_count;
    }
    if (missing_count > 0) {
        return Status::InternalError(
                fmt::format("refuse to write incomplete combined txn log: missing {} of {} tablets [{}{}]",
                            missing_count, expected_tablet_ids.size(), missing, missing_count > 16 ? ",..." : ""));
    }
    return Status::OK();
}

DEFINE_FAIL_POINT(put_combined_txn_log_success);
DEFINE_FAIL_POINT(put_combined_txn_log_fail);
Status TabletManager::put_combined_txn_log(const starrocks::CombinedTxnLogPB& logs,
                                           const std::set<int64_t>& expected_tablet_ids) {
    // Ahead of the fail points on purpose: this is an invariant on the object we are about to
    // write, not part of the write itself, so a fail point that stubs out the object-store call
    // must not be able to skip it -- otherwise put_combined_txn_log_success silently disables the
    // check and no test using that fail point can observe it.
    RETURN_IF_ERROR(check_combined_txn_log_coverage(logs, expected_tablet_ids));
    FAIL_POINT_TRIGGER_RETURN(put_combined_txn_log_success, Status::OK());
    FAIL_POINT_TRIGGER_RETURN(put_combined_txn_log_fail, Status::InternalError("write combined_txn_log_fail"));
    if (UNLIKELY(logs.txn_logs_size() == 0)) {
        return Status::InvalidArgument("empty CombinedTxnLogPB");
    }
    DUMP_TRACE_IF_TIMEOUT(config::lake_put_txn_log_timeout_guard_ms);
    std::vector<int64_t> candidate_tablet_ids;
    candidate_tablet_ids.reserve(logs.txn_logs_size());
    for (const auto& log : logs.txn_logs()) {
        candidate_tablet_ids.push_back(log.tablet_id());
    }
    auto tablet_id = pick_local_anchor_tablet_id(candidate_tablet_ids);
    auto txn_id = logs.txn_logs(0).txn_id();
#ifndef NDEBUG
    // Ensure that all tablets belongs to the same partition.
    auto partition_id = logs.txn_logs(0).partition_id();
    for (const auto& log : logs.txn_logs()) {
        DCHECK(log.has_tablet_id());
        DCHECK(log.has_partition_id());
        DCHECK(log.has_txn_id());
        DCHECK_EQ(partition_id, log.partition_id());
        DCHECK_EQ(txn_id, log.txn_id());
    }
#endif
    auto path = _location_provider->combined_txn_log_location(tablet_id, txn_id);
    // put_combined_txn_log persists txn logs COLLECTED FROM OTHER NODES over RPC (aggregate compaction
    // and the normal combined-txn write path), so a log can be legacy-shaped if produced by a pre-feature
    // BE during a mixed-version upgrade. Normalize each received log on entry exactly like a disk-loaded
    // one (after-load extends + back-fills segment_metas from the legacy arrays), which also makes the
    // subsequent no-extend before-save safe; before-save then dual-writes the legacy arrays back from the
    // structured fields for version-rollback compat.
    CombinedTxnLogPB normalized_logs = logs;
    for (auto& log : *normalized_logs.mutable_txn_logs()) {
        normalize_txn_log_after_load(&log);
        RETURN_IF_ERROR(normalize_txn_log_before_save(&log));
    }
    return save_lake_protobuf(path, normalized_logs, config::lake_skip_local_cache_for_combined_txn_log);
}

StatusOr<int64_t> TabletManager::get_tablet_data_size(int64_t tablet_id, int64_t* version_hint) {
    int64_t size = 0;
    TabletMetadataPtr metadata;
    if (version_hint != nullptr && *version_hint > 0) {
        ASSIGN_OR_RETURN(metadata, get_tablet_metadata(tablet_id, *version_hint));
        for (const auto& rowset : metadata->rowsets()) {
            size += rowset.data_size();
        }
        VLOG(2) << "get tablet " << tablet_id << " data size from version hint: " << *version_hint
                << ", size: " << size;
    } else {
        ASSIGN_OR_RETURN(TabletMetadataIter metadata_iter, list_tablet_metadata(tablet_id));
        if (!metadata_iter.has_next()) {
            return Status::NotFound(fmt::format("tablet {} metadata not found", tablet_id));
        }
        ASSIGN_OR_RETURN(metadata, metadata_iter.next());
        if (version_hint != nullptr) {
            *version_hint = metadata->version();
        }
        for (const auto& rowset : metadata->rowsets()) {
            size += rowset.data_size();
        }
        VLOG(2) << "get tablet " << tablet_id << " data size from version : " << metadata->version()
                << ", size: " << size;
    }

    return size;
}

StatusOr<int64_t> TabletManager::get_tablet_num_rows(int64_t tablet_id, int64_t version) {
    DCHECK(version != 0);
    int64_t num_rows = 0;
    TabletMetadataPtr metadata;
    ASSIGN_OR_RETURN(metadata, get_tablet_metadata(tablet_id, version));

    for (const auto& rowset : metadata->rowsets()) {
        num_rows += rowset.num_rows();
    }
    VLOG(2) << "get tablet " << tablet_id << " num_rows from version hint: " << version << ", num_rows: " << num_rows;

    return num_rows;
}

#if defined(USE_STAROS) && !defined(BUILD_FORMAT_LIB)
bool TabletManager::is_tablet_in_worker(int64_t tablet_id) {
    bool in_worker = true;
    auto worker = get_staros_worker();
    if (worker != nullptr) {
        auto shard_info_or = worker->get_shard_info(tablet_id);
        if (absl::IsNotFound(shard_info_or.status())) {
            in_worker = false;
        }
    }
    std::pair<int64_t, bool*> cb_arg{tablet_id, &in_worker};
    TEST_SYNC_POINT_CALLBACK("is_tablet_in_worker:2", &cb_arg);
    // think the tablet is assigned to this worker by default,
    // for we may take action if tablet is not in the worker
    return in_worker;
}
#endif // USE_STAROS

StatusOr<TabletSchemaPtr> TabletManager::get_tablet_schema(int64_t tablet_id, int64_t* version_hint) {
    // 1. direct lookup in cache, if there is schema info for the tablet
    auto cache_key = tablet_schema_cache_key(tablet_id);
    auto ptr = _metacache->lookup_tablet_schema(cache_key);
    RETURN_IF(ptr != nullptr, ptr);

    // Cache miss, load tablet metadata from remote storage use the hint version
#if defined(USE_STAROS) && !defined(BUILD_FORMAT_LIB)
    // TODO: Eliminate the explicit dependency on staros worker
    // 2. leverage `indexId` to lookup the global_schema from cache and if missing from file.
    auto worker = get_staros_worker();
    if (worker != nullptr) {
        auto shard_info_or = worker->retrieve_shard_info(tablet_id);
        if (shard_info_or.ok()) {
            const auto& shard_info = shard_info_or.value();
            const auto& properties = shard_info.properties;
            auto index_id_iter = properties.find("indexId");
            if (index_id_iter != properties.end()) {
                auto index_id = std::atol(index_id_iter->second.data());
                auto res = get_tablet_schema_by_id(tablet_id, index_id);
                if (res.ok()) {
                    return res;
                } else if (res.status().is_not_found()) {
                    // version 3.0 does not have schema file, ignore this error.
                } else {
                    return res.status();
                }
            } else {
                // no "indexId" property, will extract the tablet schema from the tablet metadata.
            }
        }
    }
#endif // USE_STAROS

    // 3. use version_hint to look from cache, and if miss, load from file
    TabletMetadataPtr metadata;
    if (version_hint != nullptr && *version_hint > 0) {
        if (auto res = get_tablet_metadata(tablet_id, *version_hint); res.ok()) {
            metadata = std::move(res).value();
        }
    }

    // 4. version hint not works, get tablet metadata by list directory. The most expensive way!
    if (metadata == nullptr) {
        // TODO: limit the list size
        ASSIGN_OR_RETURN(TabletMetadataIter metadata_iter, list_tablet_metadata(tablet_id));
        if (!metadata_iter.has_next()) {
            return Status::NotFound(fmt::format("tablet {} metadata not found", tablet_id));
        }
        ASSIGN_OR_RETURN(metadata, metadata_iter.next());
        if (version_hint != nullptr) {
            *version_hint = metadata->version();
        }
    }

    auto [schema, inserted] = GlobalTabletSchemaMap::Instance()->emplace(metadata->schema());
    if (UNLIKELY(schema == nullptr)) {
        return Status::InternalError(fmt::format("tablet schema {} failed to emplace in TabletSchemaMap", tablet_id));
    }

    auto cache_size = inserted ? schema->mem_usage() : 0;
    _metacache->cache_tablet_schema(cache_key, schema, cache_size);

    return schema;
}

StatusOr<TabletSchemaPtr> TabletManager::get_tablet_schema_by_id(int64_t tablet_id, int64_t schema_id) {
    auto global_cache_key = global_schema_cache_key(schema_id);
    auto schema = _metacache->lookup_tablet_schema(global_cache_key);
    TEST_SYNC_POINT_CALLBACK("get_tablet_schema_by_id.1", &schema);
    if (schema != nullptr) {
        return schema;
    }
    // else: Cache miss, read the schema file
    auto schema_file_path = join_path(tablet_root_location(tablet_id), schema_filename(schema_id));
    auto schema_or = _schema_group.Do(std::string(global_cache_key.view()),
                                      [&]() { return load_and_parse_schema_file(schema_file_path, schema_id); });
    //                                ^^^^^^^^^^^^^^^^ Do not use "schema_file_path" as the key for singleflight, as
    // our path is a virtual path rather than a real path (when the same file is accessed by different tablets, the
    // "schema_file_path" here is different), so using "schema_file_path" cannot achieve optimal effect.
    TEST_SYNC_POINT_CALLBACK("get_tablet_schema_by_id.2", &schema_or);
    if (schema_or.ok()) {
        schema = std::move(schema_or).value();
        // Save the schema into the in-memory cache, use the schema id as the cache key
        _metacache->cache_tablet_schema(global_cache_key, schema, 0 /*TODO*/);
        return std::move(schema);
    } else {
        return schema_or.status();
    }
}

// We will select the max version tablet schema as the output rowset schema.
// If table is non-primary key table, the last input rowset should be the latest rowset.
// However, if table is primary key table, the last input rowset maybe generated by compaction and is not
// generated by the latest tablet schema.
// So we will check the schema version of all input rowsets and select the latest tablet schema.
StatusOr<TabletSchemaPtr> TabletManager::get_output_rowset_schema(std::vector<uint32_t>& input_rowset,
                                                                  const TabletMetadata* metadata) {
    if (metadata->rowset_to_schema().empty() || metadata->schema().keys_type() == PRIMARY_KEYS ||
        input_rowset.size() <= 0) {
        // We can't pick schema from input rowset because when do column mode partial update, it will lost
        // latest add column data. And alsp primary key table doesn't support partial segment compaction now,
        // so we can use latest schema as compaction schema safely.
        return GlobalTabletSchemaMap::Instance()->emplace(metadata->schema()).first;
    }
    TabletSchemaPtr tablet_schema = GlobalTabletSchemaMap::Instance()->emplace(metadata->schema()).first;
    struct Finder {
        uint32_t id;
        bool operator()(const RowsetMetadata& r) const { return r.id() == id; }
    };

    auto input_rowsets_num = input_rowset.size();
    int64_t max_schema_version = -1;
    int64_t select_schema_id = tablet_schema->id();
    for (int i = 0; i < input_rowsets_num; i++) {
        auto iter = std::find_if(metadata->rowsets().begin(), metadata->rowsets().end(), Finder{input_rowset[i]});
        if (UNLIKELY(iter == metadata->rowsets().end())) {
            return Status::InternalError(fmt::format("input rowset {} not found", input_rowset[i]));
        }
        auto rowset_it = metadata->rowset_to_schema().find(input_rowset[i]);
        if (rowset_it != metadata->rowset_to_schema().end()) {
            auto schema_it = metadata->historical_schemas().find(rowset_it->second);
            if (schema_it != metadata->historical_schemas().end()) {
                if (schema_it->second.schema_version() >= max_schema_version) {
                    max_schema_version = schema_it->second.schema_version();
                    select_schema_id = schema_it->first;
                }
            } else {
                return Status::InternalError(fmt::format("can not find input rowset schema, id {}", rowset_it->second));
            }
        } else {
            // if downgrade to old version and ingeste some rowset and upgrade again, the rowset maybe not found in
            // `rowset_to_schema`. And we will consider it as the latest tablet schema.
            max_schema_version = tablet_schema->schema_version();
            select_schema_id = tablet_schema->id();
        }
    }

    if (select_schema_id != tablet_schema->id()) {
        auto schema_it = metadata->historical_schemas().find(select_schema_id);
        tablet_schema = GlobalTabletSchemaMap::Instance()->emplace(schema_it->second).first;
    }

    return tablet_schema;
}

StatusOr<CompactionTaskPtr> TabletManager::compact(CompactionTaskContext* context) {
#if defined(USE_STAROS) && !defined(BUILD_FORMAT_LIB)
    auto worker = get_staros_worker();
    if (worker != nullptr && (context->table_id == 0 || context->partition_id == 0)) {
        auto shard_info_or = worker->retrieve_shard_info(context->tablet_id);
        if (shard_info_or.ok()) {
            auto id_pair = get_table_partition_id(shard_info_or.value());
            if (context->table_id == 0) {
                context->table_id = id_pair.first;
            }
            if (context->partition_id == 0) {
                context->partition_id = id_pair.second;
            }
        }
    }
#endif

    ASSIGN_OR_RETURN(auto tablet, get_tablet(context->tablet_id, context->version));
    const auto& tablet_metadata = tablet.metadata();
    ASSIGN_OR_RETURN(auto runs_as_unshare, CompactionPolicy::runs_as_unshare(*tablet_metadata, context->is_unshare,
                                                                             context->force_base_compaction));
    if (runs_as_unshare != context->is_unshare) {
        VLOG(1) << "Run the requested UNSHARE as a manual compaction, nothing to unshare. tablet_id="
                << context->tablet_id << " version=" << context->version << " txn_id=" << context->txn_id;
        context->is_unshare = runs_as_unshare;
    }
    ASSIGN_OR_RETURN(auto compaction_policy,
                     CompactionPolicy::create(this, tablet_metadata, context->force_base_compaction,
                                              context->is_unshare, context->allow_base_compaction));
    ASSIGN_OR_RETURN(auto input_rowsets, compaction_policy->pick_rowsets());
    context->is_base_compaction = compaction_policy->picked_base_compaction();
    return compact(context, std::move(input_rowsets));
}

StatusOr<CompactionTaskPtr> TabletManager::compact(CompactionTaskContext* context,
                                                   std::vector<RowsetPtr> input_rowsets) {
#if defined(USE_STAROS) && !defined(BUILD_FORMAT_LIB)
    // Retrieve table_id and partition_id from shard info if not already set.
    // This is needed for parallel compaction which may call this overload directly.
    auto worker = get_staros_worker();
    if (worker != nullptr && (context->table_id == 0 || context->partition_id == 0)) {
        auto shard_info_or = worker->retrieve_shard_info(context->tablet_id);
        if (shard_info_or.ok()) {
            auto id_pair = get_table_partition_id(shard_info_or.value());
            if (context->table_id == 0) {
                context->table_id = id_pair.first;
            }
            if (context->partition_id == 0) {
                context->partition_id = id_pair.second;
            }
        }
    }
#endif

    ASSIGN_OR_RETURN(auto tablet, get_tablet(context->tablet_id, context->version));
    auto tablet_metadata = tablet.metadata();
    ASSIGN_OR_RETURN(auto compaction_policy,
                     CompactionPolicy::create(this, tablet_metadata, context->force_base_compaction,
                                              context->is_unshare, context->allow_base_compaction));
    ASSIGN_OR_RETURN(auto algorithm, compaction_policy->choose_compaction_algorithm(input_rowsets));
    std::vector<uint32_t> input_rowsets_id;
    size_t total_input_rowsets_file_size = 0;
    for (auto& rowset : input_rowsets) {
        input_rowsets_id.emplace_back(rowset->id());
        total_input_rowsets_file_size += rowset->data_size();
    }
    context->stats->input_file_size += total_input_rowsets_file_size;
    ASSIGN_OR_RETURN(auto tablet_schema, get_output_rowset_schema(input_rowsets_id, tablet_metadata.get()));
    if (algorithm == VERTICAL_COMPACTION) {
        return std::make_shared<VerticalCompactionTask>(std::move(tablet), std::move(input_rowsets), context,
                                                        std::move(tablet_schema));
    } else if (algorithm == HORIZONTAL_COMPACTION) {
        return std::make_shared<HorizontalCompactionTask>(std::move(tablet), std::move(input_rowsets), context,
                                                          std::move(tablet_schema));
    } else {
        DCHECK(algorithm == CLOUD_NATIVE_INDEX_COMPACTION);
        return std::make_shared<CloudNativeIndexCompactionTask>(std::move(tablet), std::move(input_rowsets), context,
                                                                std::move(tablet_schema));
    }
}

// Store a copy of the tablet schema in a separate schema file named SCHEMA_{indexId}.
Status TabletManager::create_schema_file(int64_t tablet_id, const TabletSchemaPB& schema_pb) {
    auto schema_file_path = _location_provider->schema_file_location(tablet_id, schema_pb.id());
    VLOG(3) << "Creating schema file of id " << schema_pb.id() << " for tablet " << tablet_id;
    ProtobufFile file(schema_file_path);
    RETURN_IF_ERROR(file.save(schema_pb));

    // Save the schema into the in-memory cache
    auto [schema, inserted] = GlobalTabletSchemaMap::Instance()->emplace(schema_pb);
    if (UNLIKELY(schema == nullptr)) {
        return Status::InternalError("failed to emplace the schema hash map");
    }
    auto cache_key = global_schema_cache_key(schema_pb.id());
    auto cache_size = inserted ? schema->mem_usage() : 0;
    _metacache->cache_tablet_schema(cache_key, schema, cache_size /*TODO*/);
    return Status::OK();
}

StatusOr<TabletSchemaPtr> TabletManager::load_and_parse_schema_file(const std::string& path, int64_t schema_id) {
    TabletSchemaPB schema_pb;
    ProtobufFile file(path);
    RETURN_IF_ERROR(file.load(&schema_pb));
    // The file has no length or checksum, and a protobuf truncated at a field boundary still parses. `id` is
    // serialized last, so any truncation that parses has lost it. The file is named after `id`, so an intact file
    // always matches, whichever version wrote it.
    if (!schema_pb.has_id() || schema_pb.id() != schema_id) {
        return Status::Corruption(fmt::format(
                "schema file {} is truncated or corrupted: expected schema id {}, real {}, columns {}", path, schema_id,
                schema_pb.has_id() ? std::to_string(schema_pb.id()) : "missing", schema_pb.column_size()));
    }
    auto [schema, inserted] = GlobalTabletSchemaMap::Instance()->emplace(schema_pb);
    if (UNLIKELY(schema == nullptr)) {
        return Status::InternalError("failed to emplace the schema hash map");
    }
    return std::move(schema);
}

int64_t TabletManager::in_writing_data_size(int64_t tablet_id) {
    {
        std::shared_lock rdlock(_meta_lock);
        const auto& it = _tablet_in_writing_size.find(tablet_id);
        if (it != _tablet_in_writing_size.end()) {
            VLOG(2) << "tablet " << tablet_id << " in writing data size: " << it->second;
            return it->second;
        }
    }
    return add_in_writing_data_size(tablet_id, 0);
}

int64_t TabletManager::add_in_writing_data_size(int64_t tablet_id, int64_t size) {
    {
        std::unique_lock wrlock(_meta_lock);
        const auto& it = _tablet_in_writing_size.find(tablet_id);
        if (it != _tablet_in_writing_size.end()) {
            it->second += size;
            return it->second;
        }
    }

    // Immutable check for random bucketing is best-effort.
    // On cache hit, compute base_size directly from the cached metadata to avoid any remote I/O.
    // On cache miss, whether to fallback LIST metadata files is controlled by
    // `allow_list_object_for_random_bucketing_on_cache_miss`.
    int64_t base_size = 0;
    if (auto metadata = get_latest_cached_tablet_metadata(tablet_id); metadata != nullptr) {
        for (const auto& rowset : metadata->rowsets()) {
            base_size += rowset.data_size();
        }
    } else if (config::allow_list_object_for_random_bucketing_on_cache_miss) {
        base_size = get_tablet_data_size(tablet_id, nullptr).value_or(0);
    }

    std::unique_lock wrlock(_meta_lock);
    const auto& it = _tablet_in_writing_size.find(tablet_id);
    if (it != _tablet_in_writing_size.end()) {
        it->second += size;
    } else {
        _tablet_in_writing_size[tablet_id] = base_size + size;
    }
    return _tablet_in_writing_size[tablet_id];
}

void TabletManager::clean_in_writing_data_size() {
#ifdef USE_STAROS
    std::unique_lock wrlock(_meta_lock);
    for (auto it = _tablet_in_writing_size.begin(); it != _tablet_in_writing_size.end();) {
        VLOG(2) << "clean in writing data size of tablet " << it->first << " size: " << it->second;
        if (!is_tablet_in_worker(it->first)) {
            it = _tablet_in_writing_size.erase(it);
        } else {
            ++it;
        }
    }
#endif
}

void TabletManager::TEST_set_global_schema_cache(int64_t schema_id, TabletSchemaPtr schema) {
    auto cache_key = global_schema_cache_key(schema_id);
    _metacache->cache_tablet_schema(cache_key, std::move(schema), 0);
}

StatusOr<VersionedTablet> TabletManager::get_tablet(int64_t tablet_id, int64_t version, bool fill_meta_cache,
                                                    bool fill_data_cache) {
    CacheOptions cache_opts{.fill_meta_cache = fill_meta_cache, .fill_data_cache = fill_data_cache};
    ASSIGN_OR_RETURN(auto metadata, get_tablet_metadata(tablet_id, version, cache_opts));
    return VersionedTablet(this, std::move(metadata));
}

// Whether a cached |segment| can serve a request for |tablet_schema|.
static bool segment_schema_matches(Segment& segment, const TabletSchemaPtr& tablet_schema) {
    const auto cached_schema = segment.tablet_schema_share_ptr();
    return cached_schema != nullptr && cached_schema->id() == tablet_schema->id() &&
           cached_schema->schema_version() == tablet_schema->schema_version() &&
           cached_schema->num_columns() == tablet_schema->num_columns();
}

SegmentPtr TabletManager::lookup_opened_segment(const FileInfo& segment_info, const TabletSchemaPtr& tablet_schema) {
    auto segment = metacache()->lookup_segment(MetacacheKey::segment(segment_info), /*count=*/false);
    if (segment == nullptr || !segment->has_opened() ||
        (tablet_schema != nullptr && !segment_schema_matches(*segment, tablet_schema))) {
        return nullptr;
    }
    // Counted only when the probe supplies the segment: a rejected entry is looked up, and counted, by the load.
    metacache()->count_segment_hit();
    return segment;
}

StatusOr<SegmentPtr> TabletManager::load_segment(const FileInfo& segment_info, int segment_id, size_t* footer_size_hint,
                                                 const LakeIOOptions& lake_io_opts, bool fill_meta_cache,
                                                 TabletSchemaPtr tablet_schema, OlapReaderStatistics* stats) {
    // NOTE: if partial compaction is turned on, `segment_id` might not be the same as cached segment id
    //       for example, in tablet X, segment `a` has segment id 10, if partial compaction happens,
    //                    in tablet X+1, segment `a` might still exists, but its actual id will not be 10.
    //       but in meta cache, segment `a` still has segment id 10, it is not changed.
    //
    // A bundled data file can be referenced by multiple rowsets at different byte ranges
    // (distinct bundle_file_offsets). The ranges contain different rows, so each must produce
    // its own Segment bound to its own slice. Keying the cache on path alone would let the
    // first-loaded slice be returned for every other offset, silently replacing later slices'
    // data with the first one. FileInfo::cache_key() folds bundle_file_offset into the key
    // for bundled slices and falls back to path for non-bundled segments.
    const auto cache_key = MetacacheKey::segment(segment_info);
    auto segment = metacache()->lookup_segment(cache_key);
    if (segment == nullptr) {
        std::shared_ptr<FileSystem> fs;
        if (segment_info.fs) {
            fs = segment_info.fs;
        } else {
            ASSIGN_OR_RETURN(fs, FileSystemFactory::CreateSharedFromString(segment_info.path));
        }
        segment = std::make_shared<Segment>(std::move(fs), segment_info, segment_id, tablet_schema, this);
        if (fill_meta_cache) {
            TEST_SYNC_POINT_CALLBACK("TabletManager::load_segment:before_cache_insert", &segment);
            // NOTE: the returned segment may be not the same as the parameter passed in
            // Use the one in cache if the same key already exists
            if (auto cached_segment = _metacache->cache_segment_if_absent(cache_key, segment);
                cached_segment != nullptr) {
                segment = cached_segment;
            }
        }
    }
    if (tablet_schema != nullptr) {
        if (!segment_schema_matches(*segment, tablet_schema)) {
            // A physical lookup hit can still be unusable for this request's schema.
            // Count the final cache winner, including an insert-if-absent race.
            g_segment_cache_schema_reject_total << 1;
            // Never mutate a Segment held by another reader. With cache filling enabled, replace
            // only the entry we just checked so subsequent requests can reuse this schema. A racing
            // replacement or eviction must not be overwritten; serve this request privately instead.
            auto fs = segment_info.fs ? segment_info.fs : segment->shared_file_system();
            auto replacement = std::make_shared<Segment>(fs, segment_info, segment_id, tablet_schema,
                                                         fill_meta_cache ? this : nullptr);
            if (fill_meta_cache) {
                TEST_SYNC_POINT_CALLBACK("TabletManager::load_segment:before_cache_replace", nullptr);
                if (!_metacache->replace_segment_if_matches(cache_key, segment.get(), replacement)) {
                    replacement = std::make_shared<Segment>(std::move(fs), segment_info, segment_id,
                                                            std::move(tablet_schema), /*tablet_manager=*/nullptr);
                }
            }
            segment = std::move(replacement);
        }
    }
    // segment->open will read the footer, and it is time-consuming.
    // separate it from static Segment::open is to prevent a large number of cache misses,
    // and many temporary segment objects generation when loading the same segment concurrently.
    RETURN_IF_ERROR(segment->open(footer_size_hint, nullptr, lake_io_opts, stats));
    return segment;
}

StatusOr<SegmentPtr> TabletManager::load_segment(const FileInfo& segment_info, int segment_id,
                                                 const LakeIOOptions& lake_io_opts, bool fill_meta_cache,
                                                 TabletSchemaPtr tablet_schema, OlapReaderStatistics* stats) {
    size_t footer_size_hint = 16 * 1024;
    return load_segment(segment_info, segment_id, &footer_size_hint, lake_io_opts, fill_meta_cache,
                        std::move(tablet_schema), stats);
}

#if defined(USE_STAROS) && !defined(BUILD_FORMAT_LIB)
StatusOr<TabletBasicInfo> TabletManager::get_tablet_basic_info(
        int64_t tablet_id, int64_t table_id, int64_t partition_id, const std::set<int64_t>& authorized_table_ids,
        const std::unordered_map<int64_t, int64_t>& partition_versions) {
    auto worker = get_staros_worker();
    if (worker == nullptr) {
        // Shutdown already released the StarOS worker while this operation was in flight.
        return Status::ServiceUnavailable(fmt::format("StarOS worker is not available, tablet_id: {}", tablet_id));
    }
    auto shard_info_or = worker->retrieve_shard_info(tablet_id);
    if (!shard_info_or.ok()) {
        return Status::InternalError(fmt::format("fail to get shard info of tablet: {}, err: {}", tablet_id,
                                                 shard_info_or.status().message()));
    }

    const auto& shard_info = shard_info_or.value();
    auto id_pair = get_table_partition_id(shard_info);
    auto shard_table_id = id_pair.first;
    auto shard_partition_id = id_pair.second;

    if ((partition_id != -1 && partition_id != shard_partition_id) || (table_id != -1 && table_id != shard_table_id) ||
        authorized_table_ids.find(shard_table_id) == authorized_table_ids.end()) {
        return Status::NotAuthorized(fmt::format("tablet: {}, table_id: {}, partition_id: {} not authorized", tablet_id,
                                                 table_id, partition_id));
    }

    auto search = partition_versions.find(shard_partition_id);
    if (search == partition_versions.end()) {
        return Status::NotFound(fmt::format("partition: {} not found, tablet: {}", shard_partition_id, tablet_id));
    }

    // Don't fill meta cache to avoid polluting the cache
    int64_t version = search->second;
    auto tablet_or = get_tablet(tablet_id, version, /*fill_meta_cache=*/false, /*fill_data_cache=*/true);
    if (!tablet_or.ok()) {
        return Status::InternalError(fmt::format("fail to get tablet: {}, version: {}, err: {}", tablet_id, version,
                                                 tablet_or.status().to_string()));
    }

    auto info = tablet_or.value().get_basic_info();
    info.table_id = shard_table_id;
    info.partition_id = shard_partition_id;

    return info;
}
#endif // USE_STAROS

void TabletManager::get_tablets_basic_info(int64_t table_id, int64_t partition_id, int64_t tablet_id,
                                           const std::set<int64_t>& authorized_table_ids,
                                           const std::unordered_map<int64_t, int64_t>& partition_versions,
                                           std::vector<TabletBasicInfo>& tablet_infos) {
#if defined(USE_STAROS) && !defined(BUILD_FORMAT_LIB)
    auto worker = get_staros_worker();
    if (worker == nullptr) {
        return;
    }

    if (tablet_id != -1) {
        // process the tablet with the given tablet_id
        auto tablet_info_or =
                get_tablet_basic_info(tablet_id, table_id, partition_id, authorized_table_ids, partition_versions);
        auto st = tablet_info_or.status();
        if (st.ok()) {
            tablet_infos.emplace_back(std::move(tablet_info_or.value()));
        } else if (!st.is_not_authorized() && !st.is_not_found()) {
            LOG(WARNING) << "fail to get tablet basic info, err: " << st;
        }
    } else {
        // iterate all shards and get the tablets belong to the given table_id and partition_id
        auto shard_ids = worker->shard_ids();
        for (const auto& shard_id : shard_ids) {
            auto tablet_info_or =
                    get_tablet_basic_info(shard_id, table_id, partition_id, authorized_table_ids, partition_versions);
            auto st = tablet_info_or.status();
            if (st.ok()) {
                tablet_infos.emplace_back(std::move(tablet_info_or.value()));
            } else if (!st.is_not_authorized() && !st.is_not_found()) {
                LOG(WARNING) << "fail to get tablet basic info, err: " << st;
            }
        }

        // order by table_id, partition_id, tablet_id by default
        std::sort(tablet_infos.begin(), tablet_infos.end(), [](const TabletBasicInfo& a, const TabletBasicInfo& b) {
            if (a.partition_id == b.partition_id) {
                return a.tablet_id < b.tablet_id;
            }
            if (a.table_id == b.table_id) {
                return a.partition_id < b.partition_id;
            }
            return a.table_id < b.table_id;
        });
    }
#endif // USE_STAROS
}

void TabletManager::stop() {
    _compaction_scheduler->stop();
}

StatusOr<TabletAndRowsets> TabletManager::capture_tablet_and_rowsets(int64_t tablet_id, int64_t from_version,
                                                                     int64_t to_version) {
    if (!config::experimental_enable_lake_capture_tablet_and_rowsets) {
        return Status::NotSupported("capture_tablet_and_rowsets is disabled");
    }
    DCHECK(from_version <= to_version);

    auto tablet_ptr = std::make_shared<Tablet>(this, tablet_id);
    std::vector<std::shared_ptr<BaseRowset>> rowsets;

    if (from_version == 0 || from_version == kInitialVersion) {
        ASSIGN_OR_RETURN(auto current_version_tablet_meta, get_tablet_metadata(tablet_id, to_version));
        for (int i = 0, size = current_version_tablet_meta->rowsets_size(); i < size; i++) {
            // inc rowset
            auto rowset = std::make_shared<Rowset>(this, current_version_tablet_meta, i, 0);
            rowsets.emplace_back(std::static_pointer_cast<BaseRowset>(rowset));
        }
        return std::make_tuple(std::move(tablet_ptr), std::move(rowsets));
    }

    TabletMetadataPtr pre_version_tablet_meta = nullptr;
    for (int version = from_version; version <= to_version; version++) {
        ASSIGN_OR_RETURN(auto current_version_tablet_meta, get_tablet_metadata(tablet_id, version));
        // indicates the tablet metadata is generated by load
        if (current_version_tablet_meta->compaction_inputs_size() == 0) {
            std::unordered_set<uint32_t> rowset_ids;
            if (pre_version_tablet_meta == nullptr) {
                ASSIGN_OR_RETURN(auto tmp_tablet_meta, get_tablet_metadata(tablet_id, version - 1));
                pre_version_tablet_meta = std::move(tmp_tablet_meta);
            }

            for (int i = 0, size = pre_version_tablet_meta->rowsets_size(); i < size; ++i) {
                rowset_ids.emplace(pre_version_tablet_meta->rowsets(i).id());
            }

            for (int i = 0, size = current_version_tablet_meta->rowsets_size(); i < size; i++) {
                if (rowset_ids.count(current_version_tablet_meta->rowsets(i).id()) == 0) {
                    // inc rowset
                    auto rowset = std::make_shared<Rowset>(this, current_version_tablet_meta, i, 0);
                    rowsets.emplace_back(std::static_pointer_cast<BaseRowset>(rowset));
                }
            }
            pre_version_tablet_meta = std::move(current_version_tablet_meta);
        } else {
            pre_version_tablet_meta = nullptr;
        }
    }

    return std::make_tuple(std::move(tablet_ptr), std::move(rowsets));
}

void TabletManager::cache_schema(const TabletSchemaPtr& schema) {
    // GlobalTabletSchemaMap and metadata cache overlap in functionality, but because many places
    // previously relied on GlobalTabletSchemaMap, caching is still performed in GlobalTabletSchemaMap
    // here. In the future, it may be possible to refactor and remove GlobalTabletSchemaMap.
    auto [cached_schema, inserted] = GlobalTabletSchemaMap::Instance()->emplace(schema);
    auto cache_key = global_schema_cache_key(cached_schema->id());
    auto cache_size = inserted ? cached_schema->mem_usage() : 0;
    _metacache->cache_tablet_schema(cache_key, cached_schema, cache_size);
}

TabletSchemaPtr TabletManager::get_cached_schema(int64_t schema_id) {
    auto cache_key = global_schema_cache_key(schema_id);
    return _metacache->lookup_tablet_schema(cache_key);
}

} // namespace starrocks::lake
