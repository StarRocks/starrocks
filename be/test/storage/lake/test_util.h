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

#pragma once
#include <gtest/gtest.h>

#include <ctime>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <utility>
#include <vector>

#include "base/failpoint/fail_point.h"
#include "base/testutil/assert.h"
#include "base/testutil/id_generator.h"
#include "base/testutil/sync_point.h"
#include "common/config_exec_fwd.h"
#include "common/config_primary_key_fwd.h"
#include "common/logging.h"
#include "compute_env/global_dict/fragment_dict_state.h"
#include "connector_primitive/connector.h"
#include "exec/exec_env.h"
#include "fs/fs_util.h"
#include "gutil/strings/join.h"
#include "platform/platform_env.h"
#include "runtime/descriptor_helper.h"
#include "runtime/descriptors.h"
#include "runtime/mem_tracker.h"
#include "runtime/runtime_env.h"
#include "runtime/runtime_state.h"
#include "storage/lake/filenames.h"
#include "storage/lake/fixed_location_provider.h"
#include "storage/lake/join_path.h"
#include "storage/lake/lake_persistent_index_parallel_compact_mgr.h"
#include "storage/lake/location_provider.h"
#include "storage/lake/primary_key_manager.h"
#include "storage/lake/tablet_manager.h"
#include "storage/lake/tablet_reshard.h"
#include "storage/lake/transactions.h"
#include "storage/storage_engine.h"
#include "storage/storage_env.h"

namespace starrocks::lake {

// Serves the anchor tablet from the real partition directory and every other tablet from a directory
// that does not exist, standing in for a tablet this node does not hold and could only resolve through
// a StarMgr GetShard RPC. Records every real_location() argument so a test can tell whether any read
// resolved a non-anchor tablet's location.
class AnchorOnlyLocationProvider final : public LocationProvider {
public:
    AnchorOnlyLocationProvider(std::string partition_dir, std::string unreachable_dir, int64_t anchor_tablet_id)
            : _partition_dir(std::move(partition_dir)),
              _unreachable_dir(std::move(unreachable_dir)),
              _anchor_tablet_id(anchor_tablet_id) {}

    std::string root_location(int64_t tablet_id) const override {
        if (tablet_id == _anchor_tablet_id) {
            return _partition_dir;
        }
        return join_path(_unreachable_dir, std::to_string(tablet_id));
    }

    StatusOr<std::string> real_location(const std::string& virtual_path) const override {
        std::lock_guard l(_mtx);
        _resolved.push_back(virtual_path);
        return virtual_path;
    }

    std::vector<std::string> resolved_outside_partition() const {
        std::lock_guard l(_mtx);
        std::vector<std::string> outside;
        for (const auto& path : _resolved) {
            if (path.starts_with(_unreachable_dir)) {
                outside.push_back(path);
            }
        }
        return outside;
    }

private:
    const std::string _partition_dir;
    const std::string _unreachable_dir;
    const int64_t _anchor_tablet_id;
    mutable std::mutex _mtx;
    mutable std::vector<std::string> _resolved;
};

StatusOr<TabletMetadataPtr> TEST_publish_single_version(TabletManager* tablet_mgr, int64_t tablet_id,
                                                        int64_t new_version, int64_t txn_id,
                                                        bool rebuild_pindex = false);

Status TEST_aggregate_publish_version(TabletManager* tablet_mgr, std::vector<int64_t> tablet_ids, int64_t new_version,
                                      int64_t txn_id, bool rebuild_pindex);

Status TEST_publish_single_log_version(TabletManager* tablet_mgr, int64_t tablet_id, int64_t txn_id,
                                       int64_t log_version);

StatusOr<TabletMetadataPtr> TEST_batch_publish(TabletManager* tablet_mgr, int64_t tablet_id, int64_t base_version,
                                               int64_t new_version, std::vector<int64_t>& txn_ids,
                                               bool is_retry_publish = false);

std::shared_ptr<RuntimeState> create_runtime_state();

std::shared_ptr<RuntimeState> create_runtime_state(const TQueryOptions& query_options);

DescriptorTbl* create_table_desc(RuntimeState* runtime_state, const std::vector<TypeDescriptor>& types);

std::shared_ptr<TPlanNode> create_tplan_node_cloud();

std::vector<TScanRangeParams> create_scan_ranges_cloud(std::vector<TabletMetadata*>& tablet_metas);

class TestBase : public ::testing::Test {
public:
    ~TestBase() override {
        // The parallel compaction manager is process-wide, so the pointer installed below
        // outlives this fixture. Put back whatever was there, otherwise every later suite in
        // the binary runs against a dangling TabletManager.
        if (auto* parallel_compact_mgr = StorageEnv::GetInstance()->parallel_compact_mgr();
            parallel_compact_mgr != nullptr) {
            parallel_compact_mgr->TEST_set_tablet_mgr(_previous_parallel_compact_tablet_mgr);
        }
        PFailPointTriggerMode trigger_mode;
        trigger_mode.set_mode(FailPointTriggerModeType::DISABLE);
        auto fp = starrocks::failpoint::FailPointRegistry::GetInstance()->get(
                "table_schema_service_disable_remote_schema_for_load");
        if (fp != nullptr) {
            fp->setMode(trigger_mode);
        }
        // SyncPoint is a process-wide singleton and LoadDependency() has no scoped form, so a
        // dependency graph loaded by one test stays live for the rest of the binary. A later
        // test that reaches a point with an unmet predecessor then blocks in Process()
        // forever. Reset it here so each fixture starts from a clean graph.
        SyncPoint::GetInstance()->LoadDependency({});
        SyncPoint::GetInstance()->ClearAllCallBacks();
        SyncPoint::GetInstance()->DisableProcessing();
        // Wait for all vacuum tasks finished processing before destroying
        // _tablet_mgr.
        StorageEngine::instance()->wait_storage_cleanup_tasks();
        (void)fs::remove_all(_test_dir);
    }

protected:
    explicit TestBase(std::string test_dir, int64_t cache_limit = 1024 * 1024)
            : _test_dir(std::move(test_dir)),
              _parent_tracker(std::make_unique<MemTracker>(-1)),
              _mem_tracker(std::make_unique<MemTracker>(10 * 1024 * 1024, "", _parent_tracker.get())),
              _lp(std::make_shared<FixedLocationProvider>(_test_dir)),
              _primary_key_mgr(std::make_unique<PrimaryKeyManager>(_lp, _mem_tracker.get())),
              _tablet_mgr(std::make_unique<TabletManager>(_lp, _primary_key_mgr.get(), cache_limit, cache_limit,
                                                          PlatformEnv::GetInstance()->store_path_registry())) {
        if (auto* parallel_compact_mgr = StorageEnv::GetInstance()->parallel_compact_mgr();
            parallel_compact_mgr != nullptr) {
            _primary_key_mgr->set_parallel_compact_mgr(parallel_compact_mgr);
            _previous_parallel_compact_tablet_mgr = parallel_compact_mgr->TEST_tablet_mgr();
            parallel_compact_mgr->TEST_set_tablet_mgr(_tablet_mgr.get());
        }
        PFailPointTriggerMode trigger_mode;
        trigger_mode.set_mode(FailPointTriggerModeType::ENABLE);
        auto fp = starrocks::failpoint::FailPointRegistry::GetInstance()->get(
                "table_schema_service_disable_remote_schema_for_load");
        if (fp != nullptr) {
            fp->setMode(trigger_mode);
        }
    }

    TabletManager* _previous_parallel_compact_tablet_mgr = nullptr;

    void remove_test_dir_or_die() { ASSERT_OK(fs::remove_all(_test_dir)); }

    void remove_test_dir_ignore_error() { (void)fs::remove_all(_test_dir); }

    void clear_and_init_test_dir() {
        remove_test_dir_ignore_error();
        CHECK_OK(fs::create_directories(lake::join_path(_test_dir, lake::kSegmentDirectoryName)));
        CHECK_OK(fs::create_directories(lake::join_path(_test_dir, lake::kMetadataDirectoryName)));
        CHECK_OK(fs::create_directories(lake::join_path(_test_dir, lake::kTxnLogDirectoryName)));
    }

    StatusOr<TabletMetadataPtr> publish_single_version(int64_t tablet_id, int64_t new_version, int64_t txn_id,
                                                       bool rebuild_pindex = false);

    Status aggregate_publish_version(std::vector<int64_t> tablet_ids, int64_t new_version, int64_t txn_id,
                                     bool rebuild_pindex = false);

    Status publish_single_log_version(int64_t tablet_id, int64_t txn_id, int64_t log_version);

    StatusOr<TabletMetadataPtr> batch_publish(int64_t tablet_id, int64_t base_version, int64_t new_version,
                                              std::vector<int64_t>& txn_ids, bool is_retry_publish = false);

    std::string _test_dir;
    std::unique_ptr<MemTracker> _parent_tracker;
    std::unique_ptr<MemTracker> _mem_tracker;
    std::shared_ptr<LocationProvider> _lp;
    std::unique_ptr<PrimaryKeyManager> _primary_key_mgr;
    std::unique_ptr<TabletManager> _tablet_mgr;
};

struct PrimaryKeyParam {
    // Shared-data primary-key tablets support only the cloud-native persistent index; the
    // in-memory index and the LOCAL persistent index are deprecated. Default accordingly.
    bool enable_persistent_index = true;
    PersistentIndexTypePB persistent_index_type = PersistentIndexTypePB::CLOUD_NATIVE;
    PartialUpdateMode partial_update_mode = PartialUpdateMode::ROW_MODE;
    bool enable_transparent_data_encryption = false;
    // When true, the tablet's sort key differs from the primary key (ORDER BY != PK).
    bool separate_sort_key = false;
    // With a separate sort key: true exercises the load-spill + unsort-SST-writer path, false the segment per flush
    // that loads write while the nodes run different versions.
    bool allow_separate_sort_key_spill = false;
};

template <typename T>
class ConfigResetGuard {
public:
    ConfigResetGuard(T* val, T new_val) {
        _val = val;
        _old_val = *val;
        *val = new_val;
    }
    ~ConfigResetGuard() { *_val = _old_val; }

private:
    T* _val;
    T _old_val;
};

// Drives the cold PK-index rebuild onto its single-pass fallback for the lifetime of the guard.
// should_parallel_rebuild_prefetch() gates the parallel prefetch on the update mem tracker being
// below pk_index_parallel_rebuild_mem_ratio percent of its limit; gating at 0 percent and holding a
// single byte on the tracker makes that read as exceeded without perturbing any other memory check.
class RebuildMemPressureGuard {
public:
    RebuildMemPressureGuard()
            : _ratio_guard(&config::pk_index_parallel_rebuild_mem_ratio, 0),
              _tracker(RuntimeEnv::GetInstance()->update_mem_tracker()) {
        _tracker->consume(kHeldBytes);
        // limit_exceeded_by_ratio() is false for an unlimited (_limit < 0) tracker no matter how much
        // is consumed, which would leave the rebuild on its parallel path and silently turn every
        // parallel-vs-serial equivalence test into parallel-vs-parallel -- still green, covering half
        // of what it claims. Assert the gate actually engaged instead.
        CHECK(_tracker->limit_exceeded_by_ratio(config::pk_index_parallel_rebuild_mem_ratio))
                << "RebuildMemPressureGuard did not engage the single-pass rebuild fallback; update mem "
                   "tracker limit="
                << _tracker->limit() << " consumption=" << _tracker->consumption();
    }
    ~RebuildMemPressureGuard() { _tracker->release(kHeldBytes); }

private:
    static constexpr int64_t kHeldBytes = 1;
    ConfigResetGuard<int32_t> _ratio_guard;
    MemTracker* _tracker;
};

inline TxnInfoPB TEST_txn_info(int64_t txn_id, int64_t commit_time, bool rebuild_pindex = false) {
    TxnInfoPB txn_info;
    txn_info.set_txn_id(txn_id);
    txn_info.set_txn_type(TXN_NORMAL);
    txn_info.set_combined_txn_log(false);
    txn_info.set_commit_time(commit_time);
    txn_info.set_force_publish(false);
    if (rebuild_pindex) {
        txn_info.set_rebuild_pindex(true);
    }
    return txn_info;
}

inline StatusOr<TabletMetadataPtr> TEST_publish_single_version(TabletManager* tablet_mgr, int64_t tablet_id,
                                                               int64_t new_version, int64_t txn_id,
                                                               bool rebuild_pindex) {
    auto txns = std::vector<TxnInfoPB>{TEST_txn_info(txn_id, time(nullptr), rebuild_pindex)};
    auto result = publish_version(tablet_mgr, PublishTabletInfo(tablet_id), new_version - 1, new_version, txns, false);
    if (!result.ok()) {
        return Status::InternalError(fmt::format("failed to publish version. tablet_id={} txn_id={} new_version={}: {}",
                                                 tablet_id, txn_id, new_version, result.status().to_string()));
    }
    return result;
}

inline Status TEST_aggregate_publish_version(TabletManager* tablet_mgr, std::vector<int64_t> tablet_ids,
                                             int64_t new_version, int64_t txn_id, bool rebuild_pindex) {
    auto txn_info = TEST_txn_info(txn_id, time(nullptr), rebuild_pindex);
    auto txns = std::vector<TxnInfoPB>{std::move(txn_info)};
    std::map<int64_t, TabletMetadataPB> tablet_metas;
    for (auto tablet_id : tablet_ids) {
        auto result =
                publish_version(tablet_mgr, PublishTabletInfo(tablet_id), new_version - 1, new_version, txns, true);
        if (!result.ok()) {
            return Status::InternalError(
                    fmt::format("failed to publish version. tablet_id={} tablet_sz={} txn_id={} new_version={}: {}",
                                tablet_id, tablet_ids.size(), txn_id, new_version, result.status().to_string()));
        }
        auto metadata = result.value();
        tablet_metas.emplace(metadata->id(), *metadata);
    }
    return tablet_mgr->put_bundle_tablet_metadata(tablet_metas);
}

inline StatusOr<TabletMetadataPtr> TEST_batch_publish(TabletManager* tablet_mgr, int64_t tablet_id,
                                                      int64_t base_version, int64_t new_version,
                                                      std::vector<int64_t>& txn_ids, bool is_retry_publish) {
    auto txns = std::vector<TxnInfoPB>();
    txns.reserve(txn_ids.size());
    auto commit_time = time(nullptr);
    for (auto& txn_id : txn_ids) {
        txns.emplace_back(TEST_txn_info(txn_id, commit_time));
    }
    auto result = publish_version(tablet_mgr, PublishTabletInfo(tablet_id), base_version, new_version, txns, false,
                                  /*fe_built_version=*/0, InitialMetadataOrder::kPerTabletFirst, is_retry_publish);
    if (!result.ok()) {
        return Status::InternalError(
                fmt::format("failed to publish version. tablet_id={} txn_ids={} base_version={} new_version={}: {}",
                            tablet_id, JoinInts(txn_ids, ","), base_version, new_version, result.status().to_string()));
    }
    return result;
}

inline Status TEST_publish_single_log_version(TabletManager* tablet_mgr, int64_t tablet_id, int64_t txn_id,
                                              int64_t log_version) {
    auto txns = std::vector<TxnInfoPB>{TEST_txn_info(txn_id, time(nullptr))};
    auto status = publish_log_version(tablet_mgr, tablet_id, txns, &log_version);
    if (!status.ok()) {
        return Status::InternalError(fmt::format("failed to publish log version. tablet_id={} txn_id={} version={}",
                                                 tablet_id, txn_id, log_version));
    }
    return Status::OK();
}

inline StatusOr<TabletMetadataPtr> TestBase::publish_single_version(int64_t tablet_id, int64_t new_version,
                                                                    int64_t txn_id, bool rebuild_pindex) {
    return TEST_publish_single_version(_tablet_mgr.get(), tablet_id, new_version, txn_id, rebuild_pindex);
}

inline Status TestBase::aggregate_publish_version(std::vector<int64_t> tablet_ids, int64_t new_version, int64_t txn_id,
                                                  bool rebuild_pindex) {
    return TEST_aggregate_publish_version(_tablet_mgr.get(), std::move(tablet_ids), new_version, txn_id,
                                          rebuild_pindex);
}

inline Status TestBase::publish_single_log_version(int64_t tablet_id, int64_t txn_id, int64_t log_version) {
    return TEST_publish_single_log_version(_tablet_mgr.get(), tablet_id, txn_id, log_version);
}

inline StatusOr<TabletMetadataPtr> TestBase::batch_publish(int64_t tablet_id, int64_t base_version, int64_t new_version,
                                                           std::vector<int64_t>& txn_ids, bool is_retry_publish) {
    return TEST_batch_publish(_tablet_mgr.get(), tablet_id, base_version, new_version, txn_ids, is_retry_publish);
}

inline std::shared_ptr<TabletMetadataPB> generate_simple_tablet_metadata(KeysType keys_type, size_t num_of_columns) {
    auto metadata = std::make_shared<TabletMetadata>();
    metadata->set_id(next_id());
    metadata->set_version(1);
    metadata->set_cumulative_point(0);
    metadata->set_next_rowset_id(1);
    //
    //  | column | type | KEY | NULL |
    //  +--------+------+-----+------+
    //  |   c0   |  INT | YES |  NO  |
    //  |   c1   |  INT | NO  |  NO  |
    //  |   ..   |  INT | ... |  ... |
    //  |   ci   |  INT | Y,N |  NO  |
    auto schema = metadata->mutable_schema();
    schema->set_keys_type(keys_type);
    schema->set_id(next_id());
    schema->set_num_short_key_columns(1);
    schema->set_num_rows_per_row_block(65535);
    for (size_t i = 0; i < num_of_columns; ++i) {
        auto c = schema->add_column();
        c->set_unique_id(next_id());
        c->set_name("c" + std::to_string(i));
        c->set_type("INT");
        c->set_is_nullable(false);
        c->set_is_key(i % 2 == 0);
        if (i % 2 == 1) {
            c->set_aggregation(keys_type == DUP_KEYS ? "NONE" : "REPLACE");
        }
    }
    return metadata;
}

inline std::shared_ptr<TabletMetadataPB> generate_simple_tablet_metadata(KeysType keys_type) {
    return generate_simple_tablet_metadata(keys_type, 2);
}

inline std::shared_ptr<TabletMetadataPB> generate_simple_tablet_metadata_v2(KeysType keys_type) {
    auto metadata = std::make_shared<TabletMetadata>();
    metadata->set_id(next_id());
    metadata->set_version(1);
    metadata->set_cumulative_point(0);
    metadata->set_next_rowset_id(1);
    //
    //  | column | type | KEY | NULL |
    //  +--------+------+-----+------+
    //  |   c0   |  VARCHAR | YES |  NO  |
    //  |   c1   |  INT | NO  |  NO  |
    auto schema = metadata->mutable_schema();
    schema->set_keys_type(keys_type);
    schema->set_id(next_id());
    schema->set_num_short_key_columns(1);
    schema->set_num_rows_per_row_block(65535);
    auto c0 = schema->add_column();
    {
        c0->set_unique_id(next_id());
        c0->set_name("c0");
        c0->set_type("VARCHAR");
        c0->set_is_key(true);
        c0->set_is_nullable(false);
        c0->set_length(3200);
    }
    auto c1 = schema->add_column();
    {
        c1->set_unique_id(next_id());
        c1->set_name("c1");
        c1->set_type("INT");
        c1->set_is_key(false);
        c1->set_is_nullable(false);
        c1->set_aggregation(keys_type == DUP_KEYS ? "NONE" : "REPLACE");
    }
    return metadata;
}

inline std::shared_ptr<RuntimeState> create_runtime_state() {
    TQueryOptions query_options;
    return create_runtime_state(query_options);
}

inline std::shared_ptr<RuntimeState> create_runtime_state(const TQueryOptions& query_options) {
    TUniqueId fragment_id;
    TQueryGlobals query_globals;
    auto* exec_env = ExecEnv::GetInstance();
    std::shared_ptr<RuntimeState> runtime_state = std::make_shared<RuntimeState>(
            fragment_id, query_options, query_globals, &exec_env->query_execution_services(), exec_env);
    auto* fragment_dict_state = runtime_state->obj_pool()->add(new FragmentDictState());
    runtime_state->set_fragment_dict_state(fragment_dict_state);
    TUniqueId id;
    runtime_state->init_mem_trackers(id);
    return runtime_state;
}

inline DescriptorTbl* create_table_desc(RuntimeState* runtime_state, const std::vector<TypeDescriptor>& types) {
    /// Init DescriptorTable
    TDescriptorTableBuilder desc_tbl_builder;
    TTupleDescriptorBuilder tuple_desc_builder;
    for (auto& t : types) {
        TSlotDescriptorBuilder slot_desc_builder;
        slot_desc_builder.type(t).length(t.len).precision(t.precision).scale(t.scale).nullable(true);
        tuple_desc_builder.add_slot(slot_desc_builder.build());
    }
    tuple_desc_builder.build(&desc_tbl_builder);

    DescriptorTbl* tbl = nullptr;
    CHECK(DescriptorTbl::create(runtime_state, runtime_state->obj_pool(), desc_tbl_builder.desc_tbl(), &tbl,
                                config::vector_chunk_size)
                  .ok());

    runtime_state->set_desc_tbl(tbl);
    return tbl;
}

inline std::shared_ptr<TPlanNode> create_tplan_node_cloud() {
    std::vector<::starrocks::TTupleId> tuple_ids{0};

    auto tnode = std::make_shared<TPlanNode>();
    tnode->__set_node_id(1);
    tnode->__set_node_type(TPlanNodeType::LAKE_SCAN_NODE);
    tnode->__set_row_tuples(tuple_ids);
    tnode->__set_limit(-1);

    TConnectorScanNode connector_scan_node;
    connector_scan_node.connector_name = connector::Connector::LAKE;
    tnode->__set_connector_scan_node(connector_scan_node);

    return tnode;
}

inline std::vector<TScanRangeParams> create_scan_ranges_cloud(std::vector<TabletMetadata*>& tablet_metas) {
    std::vector<TScanRangeParams> scan_ranges;

    for (auto tablet_meta : tablet_metas) {
        TInternalScanRange internal_scan_range;
        internal_scan_range.__set_tablet_id(tablet_meta->id());
        internal_scan_range.__set_version(std::to_string(tablet_meta->version()));

        TScanRange scan_range;
        scan_range.__set_internal_scan_range(internal_scan_range);

        TScanRangeParams param;
        param.__set_scan_range(scan_range);
        scan_ranges.push_back(param);
    }

    return scan_ranges;
}

} // namespace starrocks::lake
