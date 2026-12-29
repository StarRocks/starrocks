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

#include "storage/lake/txn_log_applier.h"

#include <fmt/format.h>

#include <algorithm>
#include <climits>

#include "base/debug/trace.h"
#include "base/phmap/phmap_fwd_decl.h"
#include "base/testutil/sync_point.h"
#include "base/time/time.h"
#include "cache/dynamic_cache.h"
#include "common/config_compaction_fwd.h"
#include "common/config_lake_fwd.h"
#include "common/config_primary_key_fwd.h"
#include "common/config_storage_fwd.h"
#include "common/system/master_info.h"
#include "gutil/strings/join.h"
#include "runtime/current_thread.h"
#include "storage/lake/lake_persistent_index.h"
#include "storage/lake/lake_primary_key_recover.h"
#include "storage/lake/lake_proto_normalizer.h"
#include "storage/lake/meta_file.h"
#include "storage/lake/primary_key_manager.h"
#include "storage/lake/replication_schema_utils.h"
#include "storage/lake/table_schema_service.h"
#include "storage/lake/tablet.h"
#include "storage/lake/tablet_metadata.h"
#include "storage/lake/tablet_range_helper.h"
#include "storage/lake/tablet_reshard_helper.h"
#include "storage/lake/tablet_write_log_manager.h"
#include "storage/lake/vacuum.h"
#include "storage/storage_metrics.h"
#include "storage/tablet_schema.h"

namespace starrocks::lake {

// Does this rowset hold any rows? The rowset-level count alone cannot answer it: a split cross
// publish apportions that count across the siblings, so a rowset whose segments hold this tablet's
// rows can arrive with num_rows == 0 and be mistaken for empty. The per-segment counts are not
// apportioned, so they settle it -- and they also keep a genuinely empty write (segments written,
// no rows in them) out, which the segment count alone would not.
//
// The last clause covers a legacy rowset whose segment_metas were back-filled by
// normalize_*_after_load from the deprecated parallel arrays, which carry no per-segment count:
// nothing proves it empty, so it is kept.
bool rowset_holds_rows(const RowsetMetadataPB& rowset) {
    if (rowset.num_rows() > 0) {
        return true;
    }
    if (rowset.segment_metas_size() == 0) {
        return false;
    }
    bool any_segment_counted = false;
    for (const auto& segment_meta : rowset.segment_metas()) {
        if (segment_meta.num_rows() > 0) {
            return true;
        }
        any_segment_counted |= segment_meta.has_num_rows();
    }
    return !any_segment_counted;
}

namespace {

void collect_rowset_referenced_files(const google::protobuf::RepeatedPtrField<RowsetMetadataPB>& rowsets,
                                     std::unordered_set<std::string>* referenced_files) {
    for (const auto& rowset : rowsets) {
        for (const auto& segment : rowset.segment_metas()) {
            referenced_files->insert(segment.filename());
        }
        for (const auto& del_file : rowset.del_files()) {
            referenced_files->insert(del_file.name());
        }
    }
}

bool has_rowset_file_overlap(const RowsetMetadataPB& rowset, const std::unordered_set<std::string>& referenced_files) {
    for (const auto& segment : rowset.segment_metas()) {
        if (referenced_files.contains(segment.filename())) {
            return true;
        }
    }
    for (const auto& del_file : rowset.del_files()) {
        if (referenced_files.contains(del_file.name())) {
            return true;
        }
    }
    return false;
}

void add_unreferenced_rowset_files_to_compaction_inputs(
        RowsetMetadataPB&& old_rowset, const std::unordered_set<std::string>& referenced_files,
        google::protobuf::RepeatedPtrField<RowsetMetadataPB>* compaction_inputs) {
    old_rowset.clear_delete_predicate();
    if (!has_rowset_file_overlap(old_rowset, referenced_files)) {
        compaction_inputs->Add(std::move(old_rowset));
        return;
    }

    RowsetMetadataPB garbage_rowset;
    garbage_rowset.CopyFrom(old_rowset);
    garbage_rowset.clear_deprecated_segments();
    garbage_rowset.clear_deprecated_segment_size();
    garbage_rowset.clear_deprecated_segment_encryption_metas();
    garbage_rowset.clear_deprecated_bundle_file_offsets();
    garbage_rowset.clear_deprecated_shared_segments();
    garbage_rowset.clear_segment_metas();
    garbage_rowset.clear_del_files();
    garbage_rowset.clear_next_compaction_offset();

    int64_t garbage_data_size = 0;
    bool has_complete_data_size = true;
    size_t garbage_file_count = 0;
    for (const auto& segment : old_rowset.segment_metas()) {
        if (referenced_files.contains(segment.filename())) {
            continue;
        }
        garbage_rowset.add_segment_metas()->CopyFrom(segment);
        if (segment.has_size()) {
            garbage_data_size += segment.size();
        } else {
            has_complete_data_size = false;
        }
        ++garbage_file_count;
    }
    for (const auto& del_file : old_rowset.del_files()) {
        if (referenced_files.contains(del_file.name())) {
            continue;
        }
        garbage_rowset.add_del_files()->CopyFrom(del_file);
        ++garbage_file_count;
    }

    if (garbage_file_count == 0) {
        return;
    }
    if (has_complete_data_size) {
        garbage_rowset.set_data_size(garbage_data_size);
    } else {
        garbage_rowset.clear_data_size();
    }
    compaction_inputs->Add(std::move(garbage_rowset));
}

// True when the caller must drop this rowset because it references nothing at all: no segments, no
// del files, and no delete predicate. It has no rows to read and no files to keep, and
// range-distribution tablet merge rejects the shape outright, so recording one wedges every later
// merge of the partition.
//
// Producers hand one over legitimately -- the range distribution online rewrite anchors an empty
// op_write as op_schema_change for a zero-row shadow tablet -- so it is dropped rather than treated
// as an error. Statistics without files are not actionable either way, but they would mean the log
// came from a producer we do not know, so those are worth a word.
//
// Not rowset_holds_rows: that is false for a rowset whose segments all report zero rows, and those
// are real files. A split child owning none of a cross-published segment's rows produces exactly
// that, and skipping it would orphan the files for good.
bool drop_rowset_that_references_no_data(const RowsetMetadataPB& rowset, int64_t tablet_id) {
    if (rowset.segment_metas_size() != 0 || rowset.del_files_size() != 0 || rowset.has_delete_predicate()) {
        return false;
    }
    LOG_IF(WARNING, rowset.num_rows() != 0 || rowset.data_size() != 0 || rowset.num_dels() != 0)
            << "dropping a schema change rowset that references no data but claims num_rows=" << rowset.num_rows()
            << " data_size=" << rowset.data_size() << " num_dels=" << rowset.num_dels() << ", tablet_id=" << tablet_id
            << ", rowset_id=" << rowset.id();
    return true;
}

// Non-clearing archival of the tablet's current schema before a new schema is installed: map every
// currently-unmapped rowset to the current schema id, and record the current schema in
// historical_schemas only if it is absent. Must be called BEFORE the caller overwrites
// metadata->schema() with the new schema.
void archive_current_schema_into_history(TabletMetadataPB* metadata) {
    const auto& old_schema = metadata->schema();
    bool record_old_schema_in_history = false;
    for (const auto& rowset : metadata->rowsets()) {
        if (metadata->rowset_to_schema().count(rowset.id()) <= 0) {
            record_old_schema_in_history = true;
            metadata->mutable_rowset_to_schema()->insert({rowset.id(), old_schema.id()});
        }
    }
    if (record_old_schema_in_history && metadata->historical_schemas().count(old_schema.id()) <= 0) {
        auto& item = (*metadata->mutable_historical_schemas())[old_schema.id()];
        item.CopyFrom(old_schema);
    }
}

Status apply_alter_meta_log(TabletMetadataPB* metadata, const TxnLogPB_OpAlterMetadata& op_alter_metas) {
    for (const auto& alter_meta : op_alter_metas.metadata_update_infos()) {
        // `enable_persistent_index` and `persistent_index_type` are deliberately NOT applied.
        //
        // A shared-data tablet has exactly one primary-key index implementation left, the cloud-native
        // one: force_cloud_native_pk_persistent_index() rewrites every primary-key tablet's metadata to
        // enabled + CLOUD_NATIVE as it is loaded, and LakePersistentIndex::_do_lake_load unconditionally
        // builds a LakePersistentIndex. The two fields are therefore immutable in practice, and writing
        // them here was the only way a value contradicting that could enter a live publish's metadata --
        // this function's output is both persisted and cached (put_tablet_metadata /
        // cache_tablet_metadata), neither of which normalizes.
        //
        // FE already rejects such a request (SchemaChangeHandler refuses to disable the persistent index
        // or to select LOCAL for a primary-key table), so ignoring it costs nothing on a matched pair;
        // for an older FE mid-rolling-upgrade, or a replayed txn log, the alter now no-ops instead of
        // planting a LOCAL that later deletes the tablet's index. For a non-primary-key tablet both
        // fields are inert -- every reader of them requires enabled + CLOUD_NATIVE, i.e. asks "is this a
        // cloud-native primary-key index".
        //
        // A range-carrying update is a metadata-only trailing sort-key ADD: the schema arity grows by
        // one or more and every tablet bound gains one trailing NULL sentinel per added column.
        // Validate the change against the
        // metadata as it stands (old schema + old range), archive the pre-alter schema without
        // clearing existing history, then install the new schema and range. This path is independent
        // of `lake_enable_alter_struct` and must not touch the clearing branch below.
        if (alter_meta.has_tablet_range()) {
            if (!alter_meta.has_tablet_schema()) {
                return Status::Corruption("alter metadata carries a range without a tablet schema");
            }
            auto new_schema = TabletSchema::create(alter_meta.tablet_schema());
            RETURN_IF_ERROR(TabletRangeHelper::validate_range_structural(alter_meta.tablet_range(), *new_schema));
            RETURN_IF_ERROR(
                    TabletRangeHelper::validate_range_transition(*metadata, *new_schema, alter_meta.tablet_range()));

            // Archive the pre-alter schema (non-clearing) before installing the new one.
            archive_current_schema_into_history(metadata);

            metadata->mutable_schema()->CopyFrom(alter_meta.tablet_schema());
            metadata->mutable_range()->CopyFrom(alter_meta.tablet_range());
        }
        // update tablet meta
        // 1. rowset_to_schema is empty, maybe upgrade from old version or first time to do fast ddl. So we will
        //    add the tablet schema before alter into historical schema.
        // 2. rowset_to_schema is not empty, no need to update historical schema because we historical schema already
        //    keep the tablet schema before alter.
        else if (alter_meta.has_tablet_schema()) {
            VLOG(2) << "old schema: " << metadata->schema().DebugString()
                    << " new schema: " << alter_meta.tablet_schema().DebugString();
            // add/drop field for struct column is under testing, To avoid impacting the existing logic, add the
            // `lake_enable_alter_struct` configuration. Once testing is complete, this configuration will be removed.
            if (config::lake_enable_alter_struct) {
                if (metadata->rowset_to_schema().empty() && metadata->rowsets_size() > 0) {
                    metadata->mutable_historical_schemas()->clear();
                    auto schema_id = metadata->schema().id();
                    auto& item = (*metadata->mutable_historical_schemas())[schema_id];
                    item.CopyFrom(metadata->schema());
                    for (const auto& rowset : metadata->rowsets()) {
                        (*metadata->mutable_rowset_to_schema())[rowset.id()] = schema_id;
                    }
                }
                // no need to update
            }
            metadata->mutable_schema()->CopyFrom(alter_meta.tablet_schema());
        }

        if (alter_meta.has_bundle_tablet_metadata()) {
            // do nothing
        }

        if (alter_meta.has_compaction_strategy()) {
            LOG(INFO) << fmt::format("alter compaction strategy from {} to {} for tablet id: {}",
                                     CompactionStrategyPB_Name(metadata->compaction_strategy()),
                                     CompactionStrategyPB_Name(alter_meta.compaction_strategy()), metadata->id());
            metadata->set_compaction_strategy(alter_meta.compaction_strategy());
        }

        if (alter_meta.has_flat_json_config()) {
            LOG(INFO) << fmt::format("alter flat_json_config from version {} to version {} for tablet id: {}",
                                     metadata->has_flat_json_config() ? metadata->flat_json_config().version() : 0,
                                     alter_meta.flat_json_config().version(), metadata->id());
            metadata->mutable_flat_json_config()->CopyFrom(alter_meta.flat_json_config());
        }
    }
    return Status::OK();
}

/**
 * @brief Updates the tablet metadata with the latest schema from the transaction log.
 * 
 * If the write operation contains a newer schema version than the current tablet schema,
 * this function attempts to fetch the new schema via TableSchemaService and update
 * the tablet metadata. It also archives the old schema into the historical schemas list.
 * 
 * @param op_write The write operation from the transaction log.
 * @param txn_id The transaction ID.
 * @param tablet_meta Pointer to the mutable tablet metadata to be updated.
 * @param tablet_mgr Pointer to the tablet manager.
 * @return Status::OK() on success or if no update is needed, otherwise an error status.
 */
Status update_metadata_schema(const TxnLogPB_OpWrite& op_write, int64_t txn_id,
                              const MutableTabletMetadataPtr& tablet_meta, TabletManager* tablet_mgr) {
    if (!op_write.has_schema_key()) {
        // not fast schema evolution v2, skip to update
        return Status::OK();
    }
    auto& schema_key = op_write.schema_key();
    if (schema_key.schema_id() == tablet_meta->schema().id() ||
        tablet_meta->historical_schemas().contains(schema_key.schema_id())) {
        return Status::OK();
    }
    ASSIGN_OR_RETURN(auto new_schema, tablet_mgr->table_schema_service()->get_schema_for_load(
                                              schema_key, tablet_meta->id(), txn_id, tablet_meta));
    auto& old_schema = tablet_meta->schema();
    if (new_schema->schema_version() <= old_schema.schema_version()) {
        return Status::OK();
    }

    LOG(INFO) << "update metadata schema. db_id: " << schema_key.db_id() << ", table_id: " << schema_key.table_id()
              << ", tablet_id: " << tablet_meta->id() << ", metadata version: " << tablet_meta->version()
              << ", txn_id: " << txn_id << ", new schema id/version: " << new_schema->id() << "/"
              << new_schema->schema_version() << ", old schema id/version: " << old_schema.id() << "/"
              << old_schema.schema_version();

    archive_current_schema_into_history(tablet_meta.get());
    tablet_meta->mutable_schema()->Clear();
    new_schema->to_schema_pb(tablet_meta->mutable_schema());
    return Status::OK();
}

// Build rssid_remap for DCG application during replication.
// Maps source rssid to target rssid based on which op_writes will actually be applied.
// The predicates below must stay identical to the ones the two appliers use to decide whether an
// op_write carries anything -- they model the same target_id advance.
// For PK tables: an op_write is applied when holds_rows || dels > 0 || has_delete_predicate.
// For Non-PK tables: an op_write is applied when has_rowset && (holds_rows || has_delete_predicate).
std::unordered_map<uint32_t, uint32_t> build_rssid_remap(const TxnLogPB_OpReplication& op_replication,
                                                         uint32_t start_target_id, bool is_pk) {
    std::unordered_map<uint32_t, uint32_t> rssid_remap;
    uint32_t target_id = start_target_id;
    for (const auto& op_write : op_replication.op_writes()) {
        if (!op_write.has_rowset()) {
            continue;
        }
        bool included = false;
        if (is_pk) {
            included = rowset_holds_rows(op_write.rowset()) || op_write.dels_meta_size() > 0 ||
                       op_write.rowset().has_delete_predicate();
        } else {
            included = rowset_holds_rows(op_write.rowset()) || op_write.rowset().has_delete_predicate();
        }
        if (included) {
            uint32_t source_id = op_write.rowset().id();
            uint32_t step = get_rowset_id_step(op_write.rowset());
            for (uint32_t i = 0; i < step; i++) {
                rssid_remap[source_id + i] = target_id + i;
            }
            target_id += step;
        }
    }
    return rssid_remap;
}

void apply_replication_dcg_meta(const TxnLogPB_OpReplication& op_replication,
                                const std::unordered_map<uint32_t, uint32_t>& rssid_remap, TabletMetadataPB* metadata) {
    if (!op_replication.has_dcg_meta()) return;
    // Remapping source rssid to target rssid using the provided map.
    // Keys not found in the map are kept unchanged.
    for (const auto& [src_rssid, dcg_ver] : op_replication.dcg_meta().dcgs()) {
        auto it = rssid_remap.find(src_rssid);
        uint32_t target_rssid = (it != rssid_remap.end()) ? it->second : src_rssid;
        (*metadata->mutable_dcg_meta()->mutable_dcgs())[target_rssid].CopyFrom(dcg_ver);
    }
}

void apply_replication_dcg_meta(const TxnLogPB_OpReplication& op_replication, uint32_t rssid_offset,
                                TabletMetadataPB* metadata) {
    if (!op_replication.has_dcg_meta()) return;
    // Adding a fixed offset to each source rssid.
    for (const auto& [src_rssid, dcg_ver] : op_replication.dcg_meta().dcgs()) {
        (*metadata->mutable_dcg_meta()->mutable_dcgs())[src_rssid + rssid_offset].CopyFrom(dcg_ver);
    }
}

void collect_dcg_orphan_files(const DeltaColumnGroupMetadataPB& old_dcg_meta,
                              const std::unordered_set<std::string>& new_referenced_files, TabletMetadataPB* metadata) {
    // Move old delta column group files to orphan files list for later cleanup.
    // Files still referenced by new metadata (in new_referenced_files) are skipped.
    for (const auto& [_, dcg_ver] : old_dcg_meta.dcgs()) {
        for (int i = 0; i < dcg_ver.column_files_size(); ++i) {
            if (new_referenced_files.count(dcg_ver.column_files(i)) > 0) continue;
            FileMetaPB file_meta;
            file_meta.set_name(dcg_ver.column_files(i));
            if (dcg_ver.shared_files_size() > 0 && i < dcg_ver.shared_files_size()) {
                file_meta.set_shared(dcg_ver.shared_files(i));
            }
            if (i < dcg_ver.versions_size()) {
                file_meta.set_version(dcg_ver.versions(i));
            }
            metadata->mutable_orphan_files()->Add(std::move(file_meta));
        }
    }
}

// Mirror of collect_dcg_orphan_files for IDG (.idx) files. Used at full
// replication snapshot to retire pre-replication .idx files whose owning
// rowset/segment is being replaced. Without this, the old idg_meta entries
// would either (a) leak forever, or (b) collide with a new segment that
// happens to land on the same rssid (source's next_rowset_id is adopted by
// the target, so rssid spaces can overlap) and silently apply a stale
// bitmap/bloom payload to fresh data.
void collect_idg_orphan_files(const IndexDeltaGroupMetadataPB& old_idg_meta,
                              const std::unordered_set<std::string>& new_referenced_files, TabletMetadataPB* metadata) {
    for (const auto& [_, idg_ver] : old_idg_meta.idgs()) {
        for (const auto& entry : idg_ver.entries()) {
            if (!entry.has_index_file()) continue;
            if (new_referenced_files.count(entry.index_file()) > 0) continue;
            FileMetaPB file_meta;
            file_meta.set_name(entry.index_file());
            if (entry.has_file_size()) file_meta.set_size(entry.file_size());
            file_meta.set_shared(entry.shared_file());
            file_meta.set_version(entry.version());
            metadata->mutable_orphan_files()->Add(std::move(file_meta));
        }
    }
}

// Rowset IDs are allocated in increasing order, so inputs below the ID of every rowset in |metadata| have been
// replaced, not lost.
bool input_rowsets_replaced(const TxnLogPB_OpCompaction& op, const TabletMetadataPB& metadata) {
    if (op.input_rowsets().empty()) {
        return false;
    }
    if (metadata.rowsets().empty()) {
        return true;
    }
    // Fast path for a compaction that still applies, the common case: a rowset whose ID is not above the first input is
    // not above the largest input either.
    if (metadata.rowsets(0).id() <= op.input_rowsets(0)) {
        return false;
    }
    const uint32_t max_input_id = *std::max_element(op.input_rowsets().begin(), op.input_rowsets().end());
    return std::all_of(metadata.rowsets().begin(), metadata.rowsets().end(),
                       [&](const RowsetMetadataPB& rowset) { return rowset.id() > max_input_id; });
}

} // namespace

// A full replication from a shared-nothing cluster replaces all rowsets of the tablet with new ones numbered from
// next_rowset_id. A compaction planned before it finds none of its input rowsets at publish, and can apply neither
// now nor on a retry. Drop it, as cross-publish drops a compaction it cannot apply: the version publishes as a no-op,
// and the output files, which only this compaction wrote, are deleted.
bool TxnLogApplier::drop_compaction_with_replaced_inputs(const Tablet& tablet, const TxnLogPB& log,
                                                         const TabletMetadataPB& metadata) {
    bool replaced;
    if (log.has_op_compaction()) {
        replaced = input_rowsets_replaced(log.op_compaction(), metadata);
    } else {
        const auto& subtasks = log.op_parallel_compaction().subtask_compactions();
        replaced = !subtasks.empty() && std::all_of(subtasks.begin(), subtasks.end(), [&](const auto& subtask) {
            return input_rowsets_replaced(subtask, metadata);
        });
    }
    if (!replaced) {
        return false;
    }
    auto output_files = tablet_reshard_helper::collect_compaction_output_files(log, tablet.tablet_mgr());
    LOG(WARNING) << "Drop compaction whose input rowsets were all replaced, tablet=" << log.tablet_id()
                 << " txn=" << log.txn_id() << ", delete " << output_files.size() << " output file(s): ["
                 << JoinStrings(output_files, ", ") << "]";
    delete_files_async(std::move(output_files));
    observe_no_op_apply();
    return true;
}

class PrimaryKeyTxnLogApplier : public TxnLogApplier {
public:
    PrimaryKeyTxnLogApplier(const Tablet& tablet, MutableTabletMetadataPtr metadata, int64_t new_version,
                            bool rebuild_pindex, bool skip_write_tablet_metadata, TabletMetadataPtr base_metadata,
                            bool enable_tablet_write_log)
            : _tablet(tablet),
              _metadata(std::move(metadata)),
              _base_metadata(std::move(base_metadata)),
              _base_version(_metadata->version()),
              _new_version(new_version),
              _builder(_tablet, _metadata),
              _rebuild_pindex(rebuild_pindex),
              _enable_tablet_write_log(enable_tablet_write_log) {
        // The index rebuild and the delete vector lookups would ignore any other metadata and read the base
        // version back from storage.
        DCHECK(_base_metadata == nullptr ||
               (_base_metadata->id() == _metadata->id() && _base_metadata->version() == _base_version));
        _metadata->set_version(_new_version);
        _skip_write_tablet_metadata = skip_write_tablet_metadata;
    }

    ~PrimaryKeyTxnLogApplier() override { handle_failure(); }

    Status init() override { return check_meta_version(); }

    Status check_meta_version() {
        // check tablet meta
        RETURN_IF_ERROR(_tablet.primary_key_mgr()->check_meta_version(_tablet, _base_version));
        return Status::OK();
    }

    void handle_failure() {
        if (_index_entry != nullptr && !_has_finalized) {
            // if we meet failures and have not finalized yet, have to clear primary index,
            // then we can retry again.
            // 1. unload index first
            _index_entry->value().unload();
            // The entry outlives this publish when another holder still references it, so it must not stay
            // charged for the memory the unload just freed.
            _tablet.primary_key_mgr()->index_cache().update_object_size(_index_entry,
                                                                        _index_entry->value().memory_usage());
            // 2. and then release guard
            _guard.reset(nullptr);
            // 3. remove index from cache to save resource
            _tablet.primary_key_mgr()->remove_primary_index_cache(_index_entry);
        } else {
            _tablet.primary_key_mgr()->release_primary_index_cache(_index_entry);
        }
        _index_entry = nullptr;
    }

    Status check_rebuild_index() {
        if (_rebuild_pindex) {
            for (const auto& sstable : _metadata->sstable_meta().sstables()) {
                FileMetaPB file_meta;
                file_meta.set_name(sstable.filename());
                file_meta.set_size(sstable.filesize());
                file_meta.set_shared(sstable.shared());
                file_meta.set_version(sstable.generation_version());
                _metadata->mutable_orphan_files()->Add(std::move(file_meta));
            }
            _metadata->clear_sstable_meta();
            _guard.reset(nullptr);
            _index_entry = nullptr;
            ASSIGN_OR_RETURN(_index_entry, _tablet.primary_key_mgr()->rebuild_primary_index(
                                                   _metadata, &_builder, _base_version, _new_version, _guard,
                                                   _base_metadata, &_index_rebuilt));
            _rebuild_pindex = false;
        }
        return Status::OK();
    }

    Status apply(const TxnLogPB& log) override {
        if (log.has_op_replication()) {
            RETURN_IF_ERROR(validate_normalized_replication_schema(log.op_replication(), *_metadata));
        }
        // Tablet id check for cross publish
        if (log.tablet_id() != _metadata->id()) {
            return Status::InternalError("Tablet id in txn log and metadata are not the same");
        }

        SCOPED_THREAD_LOCAL_CHECK_MEM_LIMIT_SETTER(true);
        SCOPED_THREAD_LOCAL_SINGLETON_CHECK_MEM_TRACKER_SETTER(
                config::enable_pk_strict_memcheck ? _tablet.primary_key_mgr()->mem_tracker() : nullptr);
        _max_txn_id = std::max(_max_txn_id, log.txn_id());
        if (log.has_partition_id()) {
            _partition_id = log.partition_id();
        }
        RETURN_IF_ERROR(check_rebuild_index());
        if (log.has_op_write()) {
            if (log.op_write().has_schema_key() && log.op_write().schema_key().has_table_id()) {
                _table_id = log.op_write().schema_key().table_id();
            }
            RETURN_IF_ERROR(check_and_recover([&]() { return apply_write_log(log.op_write(), log.txn_id()); }));
        }
        if (log.has_op_compaction() && !drop_compaction_with_replaced_inputs(_tablet, log, *_metadata)) {
            RETURN_IF_ERROR(
                    check_and_recover([&]() { return apply_compaction_log(log.op_compaction(), log.txn_id()); }));
            // Only when the compaction applied: a dropped one leaves its input rowsets in place.
            if (!log.op_compaction().input_rowsets().empty() && log.op_compaction().base_compaction_time() > 0 &&
                !_check_input_rowsets_exist(log.op_compaction())) {
                _metadata->set_last_base_compaction_time(
                        std::max(_metadata->last_base_compaction_time(), log.op_compaction().base_compaction_time()));
            }
        }
        if (log.has_op_parallel_compaction() && !drop_compaction_with_replaced_inputs(_tablet, log, *_metadata)) {
            RETURN_IF_ERROR(check_and_recover(
                    [&]() { return apply_parallel_compaction_log(log.op_parallel_compaction(), log.txn_id()); }));
        }
        if (log.has_op_schema_change()) {
            RETURN_IF_ERROR(apply_schema_change_log(log.op_schema_change()));
        }
        if (log.has_op_add_index()) {
            RETURN_IF_ERROR(_builder.apply_add_index(log.op_add_index()));
        }
        if (log.has_op_drop_index()) {
            _builder.apply_drop_index(log.op_drop_index());
        }
        if (log.has_op_alter_metadata()) {
            DCHECK_EQ(_base_version + 1, _new_version);
            return apply_alter_meta_log(_metadata.get(), log.op_alter_metadata());
        }
        if (log.has_op_replication()) {
            RETURN_IF_ERROR(apply_replication_log(log.op_replication(), log.txn_id()));
        }
        return Status::OK();
    }

    Status apply(const TxnLogVector& txn_logs) override {
        if (txn_logs.empty()) {
            return Status::OK();
        }

        SCOPED_THREAD_LOCAL_CHECK_MEM_LIMIT_SETTER(true);
        SCOPED_THREAD_LOCAL_SINGLETON_CHECK_MEM_TRACKER_SETTER(
                config::enable_pk_strict_memcheck ? _tablet.primary_key_mgr()->mem_tracker() : nullptr);

        // Pre-check: only accept op_write operations
        for (const auto& log : txn_logs) {
            // Tablet id check for cross publish
            if (log->tablet_id() != _metadata->id()) {
                return Status::InternalError("Tablet id in txn log and metadata are not the same");
            }

            _max_txn_id = std::max(_max_txn_id, log->txn_id());
            if (log->has_partition_id()) {
                _partition_id = log->partition_id();
            }
            if (log->has_op_write() && log->op_write().has_schema_key() &&
                log->op_write().schema_key().has_table_id()) {
                _table_id = log->op_write().schema_key().table_id();
            }

            // Ensure this log has op_write
            if (!log->has_op_write()) {
                return Status::NotSupported(
                        "Transaction log without op_write operation is not supported in batch apply");
            }
        }
        RETURN_IF_ERROR(check_rebuild_index());

        // At this point, all logs contain only op_write operations
        _tablet.primary_key_mgr()->lock_shard_pk_index_shard(_tablet.id());
        DeferOp defer([&]() { _tablet.primary_key_mgr()->unlock_shard_pk_index_shard(_tablet.id()); });

        // The batch's rowset reaches _metadata only in set_final_rowset, after every log is applied, so recover
        // cannot see any part of the batch whichever flag the failure raised. Roll back to the state before the
        // batch, recover from it, and apply the whole batch again. The rollback needs a snapshot because a
        // failed attempt also writes to _metadata directly: del stats, schema, and column-mode partial updates.
        std::unique_ptr<TabletMetadata> before_batch;
        if (config::enable_primary_key_recover) {
            before_batch = std::make_unique<TabletMetadata>(*_metadata);
        }
        auto ret = batch_apply_write_logs(txn_logs);
        if (before_batch != nullptr && need_recover(ret)) {
            LOG(WARNING) << "Batch apply needs recover, tablet_id: " << _tablet.id() << " status: " << ret;
            _metadata->CopyFrom(*before_batch);
            _builder.reset_pending_rowset_for_recover();
            RETURN_IF_ERROR(recover());
            _builder.set_recover_flag(RecoverFlag::OK);
            ret = batch_apply_write_logs(txn_logs);
        }
        return ret;
    }

    Status finish() override {
        if (_is_lake_replication) {
            return finalize_lake_replication();
        }

        SCOPED_THREAD_LOCAL_CHECK_MEM_LIMIT_SETTER(true);
        SCOPED_THREAD_LOCAL_SINGLETON_CHECK_MEM_TRACKER_SETTER(
                config::enable_pk_strict_memcheck ? _tablet.primary_key_mgr()->mem_tracker() : nullptr);
        // Still need to prepare the primary index even when this iteration produced no rowset changes
        // (legacy "empty compaction" or admin no-op publish). The old companion condition -- a LOCAL
        // persistent index, which had to be loaded so that its index version could be updated -- went
        // away with the LOCAL implementation itself.
        if (_index_entry == nullptr && _has_no_op_apply) {
            // get lock to avoid gc
            _tablet.primary_key_mgr()->lock_shard_pk_index_shard(_tablet.id());
            DeferOp defer([&]() { _tablet.primary_key_mgr()->unlock_shard_pk_index_shard(_tablet.id()); });
            RETURN_IF_ERROR(prepare_primary_index());
        }

        // Must call `commit` before `finalize`,
        // because if `commit` or `finalize` fail, we can remove index in `handle_failure`.
        // if `_index_entry` is null, do nothing.
        if (_index_entry != nullptr) {
            RETURN_IF_ERROR(_index_entry->value().commit(&_builder, /*generation_version=*/0,
                                                         /*wait_inflight_flushes=*/_index_rebuilt));
            _tablet.primary_key_mgr()->update_index_cache_size(_index_entry);
            // Record publish-phase SST flush stats
            if (config::enable_tablet_write_log || _enable_tablet_write_log) {
                int32_t sst_count = _index_entry->value().publish_sst_flush_count();
                int64_t sst_bytes = _index_entry->value().publish_sst_flush_bytes();
                if (sst_count > 0) {
                    int64_t finish_time = UnixMillis();
                    TabletWriteLogManager::instance()->add_publish_log(
                            get_backend_id().value_or(0), _max_txn_id, _tablet.id(), _table_id, _partition_id,
                            _publish_begin_time, finish_time, sst_count, sst_bytes);
                }
            }
        }
        _metadata->GetReflection()->MutableUnknownFields(_metadata.get())->Clear();
        RETURN_IF_ERROR(_builder.finalize(_max_txn_id, _skip_write_tablet_metadata));
        _has_finalized = true;
        return Status::OK();
    }

private:
    bool need_recover(const Status& st) { return _builder.recover_flag() != RecoverFlag::OK; }
    bool need_re_publish(const Status& st) { return _builder.recover_flag() == RecoverFlag::RECOVER_WITH_PUBLISH; }
    bool is_column_mode_partial_update(const TxnLogPB_OpWrite& op_write) const {
        auto mode = op_write.txn_meta().partial_update_mode();
        return mode == PartialUpdateMode::COLUMN_UPDATE_MODE || mode == PartialUpdateMode::COLUMN_UPSERT_MODE;
    }

    // Rebuild the delvecs and the primary index from the rowsets in _metadata.
    Status recover() {
        TRACE_COUNTER_SCOPE_LATENCY_US("primary_key_recover");
        LOG(INFO) << "Primary Key recover begin, tablet_id: " << _tablet.id() << " base_ver: " << _base_version;
        // Unload the index before letting go of it, as a failed publish does: this publish may already
        // have written to it, and recovery cannot remove it from the cache while another holder still
        // references it. The retry must then reload the index from the metadata instead of working on
        // top of this attempt's writes.
        handle_failure();
        // rebuild delvec and pk index
        LakePrimaryKeyRecover recover(&_builder, &_tablet, _metadata);
        RETURN_IF_ERROR(recover.recover());
        LOG(INFO) << "Primary Key recover finish, tablet_id: " << _tablet.id() << " base_ver: " << _base_version;
        return Status::OK();
    }

    Status check_and_recover(const std::function<Status()>& publish_func) {
        auto ret = publish_func();
        if (config::enable_primary_key_recover && need_recover(ret)) {
            RETURN_IF_ERROR(recover());
            if (need_re_publish(ret)) {
                _builder.set_recover_flag(RecoverFlag::OK);
                // duplicate primary key happen when prepare index, so we need to re-publish it.
                return publish_func();
            } else {
                _builder.set_recover_flag(RecoverFlag::OK);
                // No need to re-publish, make sure txn log already apply
                return Status::OK();
            }
        }
        return ret;
    }

    // We call `prepare_primary_index` only when first time we apply `write_log` or `compaction_log`, instead of
    // in `TxnLogApplier.init`, because we have to build primary index after apply `schema_change_log` finish.
    Status prepare_primary_index() {
        if (_index_entry == nullptr) {
            ASSIGN_OR_RETURN(_index_entry, _tablet.primary_key_mgr()->prepare_primary_index(
                                                   _metadata, &_builder, _base_version, _new_version, _guard,
                                                   _base_metadata, &_index_rebuilt));
            // Reset publish SST stats so we only count SSTs flushed during this publish session
            _index_entry->value().reset_publish_sst_stats();
            _publish_begin_time = UnixMillis();
        }
        return Status::OK();
    }

    Status finalize_lake_replication() {
        // For lake pk replication transactions, we don't need to handle primary index or delvec operations.
        // This is because the tablet metadata is directly copied from the source cluster's table
        _metadata->GetReflection()->MutableUnknownFields(_metadata.get())->Clear();
        _metadata->set_version(_new_version);
        if (_skip_write_tablet_metadata) {
            return _tablet.tablet_mgr()->cache_tablet_metadata(_metadata);
        }
        // Persist the tablet metadata
        RETURN_IF_ERROR(_tablet.put_metadata(_metadata));
        _has_finalized = true;
        return Status::OK();
    }

    // Apply the op_writes of a multi-statement transaction as one rowset. The caller holds the pk index shard lock.
    Status batch_apply_write_logs(const TxnLogVector& txn_logs) {
        RETURN_IF_ERROR(prepare_primary_index());

        // Collect all write operations data
        for (const auto& log : txn_logs) {
            if (log->has_op_write()) {
                const auto& op_write = log->op_write();
                RETURN_IF_ERROR(update_metadata_schema(op_write, log->txn_id(), _metadata, _tablet.tablet_mgr()));
                if (is_column_mode_partial_update(op_write)) {
                    RETURN_IF_ERROR(_tablet.primary_key_mgr()->publish_column_mode_partial_update(
                            op_write, log->txn_id(), _metadata, &_tablet, _index_entry, &_builder, _base_version,
                            _base_metadata));
                } else {
                    RETURN_IF_ERROR(_tablet.primary_key_mgr()->publish_primary_key_tablet(
                            op_write, log->txn_id(), _metadata, &_tablet, _index_entry, &_builder, _base_version,
                            _base_metadata, true));
                }
            }
        }
        return _builder.set_final_rowset();
    }

    Status apply_write_log(const TxnLogPB_OpWrite& op_write, int64_t txn_id) {
        RETURN_IF_ERROR(update_metadata_schema(op_write, txn_id, _metadata, _tablet.tablet_mgr()));
        // get lock to avoid gc
        _tablet.primary_key_mgr()->lock_shard_pk_index_shard(_tablet.id());
        DeferOp defer([&]() { _tablet.primary_key_mgr()->unlock_shard_pk_index_shard(_tablet.id()); });

        // Ask the segments, not just the rowset-level count: a cross publish apportions that count
        // across the siblings, so a rowset whose segments hold this tablet's rows can arrive with
        // num_rows == 0, and skipping on it drops those segments -- the rows are gone while the
        // transaction reports success. See rowset_holds_rows.
        if (!rowset_holds_rows(op_write.rowset()) && op_write.dels_meta_size() == 0 &&
            !op_write.rowset().has_delete_predicate()) {
            return Status::OK();
        }
        RETURN_IF_ERROR(prepare_primary_index());
        if (is_column_mode_partial_update(op_write)) {
            return _tablet.primary_key_mgr()->publish_column_mode_partial_update(
                    op_write, txn_id, _metadata, &_tablet, _index_entry, &_builder, _base_version, _base_metadata);
        } else {
            return _tablet.primary_key_mgr()->publish_primary_key_tablet(
                    op_write, txn_id, _metadata, &_tablet, _index_entry, &_builder, _base_version, _base_metadata);
        }
    }

    Status apply_compaction_log(const TxnLogPB_OpCompaction& op_compaction, int64_t txn_id) {
        // get lock to avoid gc
        _tablet.primary_key_mgr()->lock_shard_pk_index_shard(_tablet.id());
        DeferOp defer([&]() { _tablet.primary_key_mgr()->unlock_shard_pk_index_shard(_tablet.id()); });

        if (op_compaction.input_rowsets().empty()) {
            DCHECK(!op_compaction.has_output_rowset() || op_compaction.output_rowset().num_rows() == 0);
            if (op_compaction.input_sstables().empty()) {
                return Status::OK();
            }
            RETURN_IF_ERROR(prepare_primary_index());
            return apply_sstable_compaction(op_compaction, txn_id);
        }
        RETURN_IF_ERROR(prepare_primary_index());

        // The compaction can have merged index sstables too. An index rebuild published since it was planned replaced
        // them and left its input rowsets, but a full replication can bring other rowsets under the same ids. Its
        // output is not safe to apply then: drop all of it, and leave the work to a later compaction.
        if (!op_compaction.input_sstables().empty() && !_index_entry->value().has_compaction_inputs(op_compaction)) {
            drop_compaction_with_replaced_sstables(op_compaction, txn_id);
            return Status::OK();
        }

        // Single output compaction
        return _tablet.primary_key_mgr()->publish_primary_compaction(op_compaction, txn_id, _metadata, _tablet,
                                                                     _index_entry, &_builder, _base_version);
    }

    // Applies the sstables of an index compaction to the primary index. A full replication from a shared-nothing
    // cluster, or an index rebuild, replaces every sstable of the tablet, so an index compaction planned before it
    // finds none of its input sstables in the index and can never apply. It is dropped then.
    Status apply_sstable_compaction(const TxnLogPB_OpCompaction& op, int64_t txn_id) {
        bool applied = true;
        RETURN_IF_ERROR(_index_entry->value().apply_opcompaction(_metadata, op, &applied));
        if (applied) {
            _builder.remove_compacted_sst(op);
        } else {
            drop_compaction_with_replaced_sstables(op, txn_id);
        }
        return Status::OK();
    }

    // Drops |op|, none of whose input sstables is in the index. Its index files and rows mapper, which only it wrote,
    // go to orphan_files: vacuum deletes them after this metadata is written. Deleting them right away is not safe: a
    // retry that rebuilds the index replays the logs of versions whose metadata may already be written and reference
    // them. For the same reason they are stamped with the base version of this publish, so that vacuum keeps them
    // while a version from the base version up to, but not including, the new version is retained, as it keeps the
    // sstables the index rebuild hands to it.
    //
    // Its output segments are left to a full vacuum, which checks all references. Whether the compaction is dropped
    // depends on whether the index was rebuilt after it was planned, by this publish or an earlier one, and an earlier
    // attempt of the same versions may not have rebuilt it. That attempt applied the compaction and may have written
    // a later version, which the retry of that version adopts as it is. A publish cannot rule that out: it does not
    // know how far the batch of an earlier attempt reached, and that attempt may still be running on another node.
    // Losing an sstable of such a version only fails its publishes until the index is rebuilt; losing a segment loses
    // data.
    void drop_compaction_with_replaced_sstables(const TxnLogPB_OpCompaction& op, int64_t txn_id) {
        const int first_orphan = _metadata->orphan_files_size();
        TxnLogPB_OpCompaction dropped(op);
        std::vector<std::string> kept_segments;
        for (const auto& segment : op.output_rowset().segment_metas()) {
            kept_segments.push_back(segment.filename());
        }
        dropped.clear_output_rowset();
        _builder.apply_opcompaction_with_conflict(dropped);
        std::vector<std::string> orphans;
        for (int i = first_orphan; i < _metadata->orphan_files_size(); i++) {
            auto* file = _metadata->mutable_orphan_files(i);
            file->set_version(_base_version);
            orphans.push_back(file->name());
        }
        StorageMetrics::instance()->lake_pk_index_compaction_dropped_total.increment(1);
        LOG(WARNING) << "Drop index compaction whose input sstables were all replaced, tablet=" << _tablet.id()
                     << " txn=" << txn_id << ", input rowsets kept: " << op.input_rowsets_size() << ", orphan "
                     << orphans.size() << " output file(s): [" << JoinStrings(orphans, ", ")
                     << "], output segments left to a full vacuum: " << kept_segments.size() << " ["
                     << JoinStrings(kept_segments, ", ") << "]";
    }

    // Apply parallel compaction log: process multiple subtask compactions
    // Each subtask has its own OpCompaction with independent input/output rowsets and lcrm file.
    // Reuses publish_primary_compaction for each subtask, with pre-check to skip failed subtasks.
    Status apply_parallel_compaction_log(const TxnLogPB_OpParallelCompaction& op_parallel, int64_t txn_id) {
        // get lock to avoid gc
        _tablet.primary_key_mgr()->lock_shard_pk_index_shard(_tablet.id());
        DeferOp defer([&]() { _tablet.primary_key_mgr()->unlock_shard_pk_index_shard(_tablet.id()); });

        RETURN_IF_ERROR(prepare_primary_index());

        bool applied_rowsets = false;
        // Process each subtask's OpCompaction
        for (int i = 0; i < op_parallel.subtask_compactions_size(); i++) {
            const auto& subtask_op = op_parallel.subtask_compactions(i);

            // Pre-check: verify all input rowsets exist in current metadata
            // Skip this subtask if any input rowset is missing (partial success handling)
            if (!_check_input_rowsets_exist(subtask_op)) {
                std::vector<uint32_t> input_ids(subtask_op.input_rowsets().begin(), subtask_op.input_rowsets().end());
                LOG(WARNING) << "Parallel compaction subtask " << i << " skipped due to missing input rowsets"
                             << ", tablet=" << _tablet.id() << ", first_input_ids=["
                             << JoinInts(std::vector<uint32_t>(input_ids.begin(),
                                                               input_ids.begin() + std::min(5, (int)input_ids.size())),
                                         ",")
                             << "]";
                continue;
            }

            // Reuse publish_primary_compaction for each subtask
            // - Internal conflict check is performed per subtask
            // - Primary index and metadata are updated
            RETURN_IF_ERROR(_tablet.primary_key_mgr()->publish_primary_compaction(
                    subtask_op, txn_id, _metadata, _tablet, _index_entry, &_builder, _base_version));
            // The subtask can still be dropped on a conflict there, which leaves its input rowsets in place.
            applied_rowsets |= !_check_input_rowsets_exist(subtask_op);
        }

        // Apply unified SST compaction results (if any)
        // SST compaction is tablet-level, executed once after all subtasks complete
        // Reuse apply_opcompaction by constructing a temporary OpCompaction from OpParallelCompaction
        if (!op_parallel.input_sstables().empty() || op_parallel.has_output_sstable() ||
            !op_parallel.output_sstables().empty()) {
            TxnLogPB_OpCompaction sst_op;
            for (const auto& input_sst : op_parallel.input_sstables()) {
                sst_op.add_input_sstables()->CopyFrom(input_sst);
            }
            if (op_parallel.has_output_sstable()) {
                sst_op.mutable_output_sstable()->CopyFrom(op_parallel.output_sstable());
            }
            for (const auto& output_sst : op_parallel.output_sstables()) {
                sst_op.add_output_sstables()->CopyFrom(output_sst);
            }
            RETURN_IF_ERROR(apply_sstable_compaction(sst_op, txn_id));
        }

        // Cleanup orphan lcrm files from merged large rowset split subtasks
        // These files are no longer valid after merging (segment IDs changed)
        for (const auto& lcrm_file : op_parallel.orphan_lcrm_files()) {
            auto* added = _metadata->add_orphan_files();
            added->CopyFrom(lcrm_file);
            // Transient mapper file produced and orphaned by this compaction, never referenced by
            // visible metadata; stamp its creation version so vacuum can reclaim it rather than
            // over-retaining it under a covering snapshot.
            added->set_version(_new_version);
        }

        if (applied_rowsets && op_parallel.base_compaction_time() > 0) {
            _metadata->set_last_base_compaction_time(
                    std::max(_metadata->last_base_compaction_time(), op_parallel.base_compaction_time()));
        }
        return Status::OK();
    }

    // Helper function: check if all input rowsets exist in current metadata rowsets()
    bool _check_input_rowsets_exist(const TxnLogPB_OpCompaction& op) const {
        for (uint32_t input_id : op.input_rowsets()) {
            bool found = false;
            for (const auto& rowset : _metadata->rowsets()) {
                if (rowset.id() == input_id) {
                    found = true;
                    break;
                }
            }
            if (!found) {
                return false;
            }
        }
        return true;
    }

    Status apply_schema_change_log(const TxnLogPB_OpSchemaChange& op_schema_change) {
        DCHECK_EQ(1, _base_version);
        DCHECK_EQ(0, _metadata->rowsets_size());
        for (const auto& rowset : op_schema_change.rowsets()) {
            DCHECK(rowset.has_id());
            if (drop_rowset_that_references_no_data(rowset, _metadata->id())) {
                continue;
            }
            auto new_rowset = _metadata->add_rowsets();
            new_rowset->CopyFrom(rowset);
            new_rowset->set_version(_new_version);
            _metadata->set_next_rowset_id(new_rowset->id() + get_rowset_id_step(*new_rowset));
        }
        if (op_schema_change.has_delvec_meta()) {
            DCHECK(op_schema_change.linked_segment());
            _metadata->mutable_delvec_meta()->CopyFrom(op_schema_change.delvec_meta());
        }
        // op_schema_change.alter_version() + 1 < _new_version means there are other logs to apply besides the current
        // schema change log.
        if (op_schema_change.alter_version() + 1 < _new_version) {
            // Save metadata before applying other transaction logs, don't bother to update primary index and
            // load delete vector here.
            _base_version = op_schema_change.alter_version();
            auto base_meta = std::make_shared<TabletMetadata>(*_metadata);
            base_meta->set_version(_base_version);
            RETURN_IF_ERROR(_tablet.put_metadata(base_meta));
            // The logs after this one apply on the version just saved, so it is the base version now: the index
            // rebuild and the writes read the delete vectors at _base_version from it.
            _base_metadata = std::move(base_meta);
        }
        return Status::OK();
    }

    Status apply_replication_log(const TxnLogPB_OpReplication& op_replication, int64_t txn_id) {
        const auto& txn_meta = op_replication.txn_meta();

        if (txn_meta.txn_state() != ReplicationTxnStatePB::TXN_REPLICATED) {
            LOG(WARNING) << "Fail to apply replication log, invalid txn meta state: "
                         << ReplicationTxnStatePB_Name(txn_meta.txn_state());
            return Status::Corruption("Invalid txn meta state: " + ReplicationTxnStatePB_Name(txn_meta.txn_state()));
        }

        if (txn_meta.data_version() == 0) {
            if (txn_meta.snapshot_version() != _new_version) {
                LOG(WARNING) << "Fail to apply replication log, mismatched snapshot version and new version"
                             << ", snapshot version: " << txn_meta.snapshot_version()
                             << ", base version: " << txn_meta.visible_version() << ", new version: " << _new_version;
                return Status::Corruption("mismatched snapshot version and new version");
            }
        } else if (txn_meta.snapshot_version() - txn_meta.data_version() + _base_version != _new_version) {
            LOG(WARNING) << "Fail to apply replication log, mismatched version, snapshot version: "
                         << txn_meta.snapshot_version() << ", data version: " << txn_meta.data_version()
                         << ", base version: " << _base_version << ", new version: " << _new_version;
            return Status::Corruption("mismatched version");
        }

        if (txn_meta.incremental_snapshot()) {
            auto rssid_remap = build_rssid_remap(op_replication, _metadata->next_rowset_id(), /*is_pk=*/true);

            for (const auto& op_write : op_replication.op_writes()) {
                RETURN_IF_ERROR(apply_write_log(op_write, txn_id));
            }

            apply_replication_dcg_meta(op_replication, rssid_remap, _metadata.get());

            LOG(INFO) << "Apply pk incremental replication log finish. tablet_id: " << _tablet.id()
                      << ", base_version: " << _base_version << ", new_version: " << _new_version
                      << ", txn_id: " << txn_id;
        } else {
            auto old_rowsets = std::move(*_metadata->mutable_rowsets());
            auto old_delvec_meta = std::move(*_metadata->mutable_delvec_meta());
            auto old_sstable_meta = std::move(*_metadata->mutable_sstable_meta());
            auto old_dcg_meta = std::move(*_metadata->mutable_dcg_meta());
            // Take ownership of the old idg_meta the same way we do for dcg
            // above. Without this swap, the old IDG entries would persist
            // through the replication and could collide with new segments that
            // land on the same rssid (since the target adopts the source's
            // next_rowset_id, rssid spaces can overlap).
            auto old_idg_meta = std::move(*_metadata->mutable_idg_meta());
            _metadata->mutable_rowsets()->Clear();
            _metadata->mutable_delvec_meta()->Clear();
            _metadata->mutable_sstable_meta()->Clear();
            _metadata->mutable_dcg_meta()->Clear();
            _metadata->mutable_idg_meta()->Clear();

            if (op_replication.has_tablet_metadata()) {
                // Lake replication (replication from shared-data cluster) with tablet metadata provided.
                // Mark this as a lake replication transaction
                _is_lake_replication = true;

                const auto& copied_tablet_meta = op_replication.tablet_metadata();
                if (op_replication.normalize_rowset_schema()) {
                    *_metadata->mutable_rowset_to_schema() = copied_tablet_meta.rowset_to_schema();
                    *_metadata->mutable_historical_schemas() = copied_tablet_meta.historical_schemas();
                }
                _metadata->mutable_rowsets()->CopyFrom(copied_tablet_meta.rowsets());
                _metadata->mutable_dcg_meta()->CopyFrom(copied_tablet_meta.dcg_meta());
                _metadata->mutable_sstable_meta()->CopyFrom(copied_tablet_meta.sstable_meta());
                _metadata->mutable_delvec_meta()->CopyFrom(copied_tablet_meta.delvec_meta());
                if (copied_tablet_meta.has_idg_meta()) {
                    _metadata->mutable_idg_meta()->CopyFrom(copied_tablet_meta.idg_meta());
                }

                _metadata->set_next_rowset_id(copied_tablet_meta.next_rowset_id());
                // The replacement metadata may reuse individual files from an old rowset under a different rowset id.
                std::unordered_set<uint32_t> new_rowset_ids;
                std::unordered_set<std::string> new_referenced_rowset_files;
                for (const auto& rowset : _metadata->rowsets()) {
                    new_rowset_ids.insert(rowset.id());
                }
                collect_rowset_referenced_files(_metadata->rowsets(), &new_referenced_rowset_files);
                for (auto&& old_rowset : old_rowsets) {
                    if (!op_replication.normalize_rowset_schema() && new_rowset_ids.contains(old_rowset.id())) {
                        continue;
                    }
                    add_unreferenced_rowset_files_to_compaction_inputs(
                            std::move(old_rowset), new_referenced_rowset_files, _metadata->mutable_compaction_inputs());
                }

                VLOG(3) << "Apply pk replication log with tablet metadata provided. tablet_id: " << _tablet.id()
                        << ", base_version: " << _base_version << ", new_version: " << _new_version
                        << ", txn_id: " << txn_meta.txn_id() << ", metadata id: " << _metadata->id()
                        << ", next_rowset_id: " << _metadata->next_rowset_id()
                        << ", rowsets size: " << _metadata->rowsets_size();
            } else {
                // Non-Lake replication (replication from shared-nothing cluster).
                auto old_next_rowset_id = _metadata->next_rowset_id();
                auto new_next_rowset_id = _metadata->next_rowset_id();
                for (const auto& op_write : op_replication.op_writes()) {
                    auto rowset = _metadata->add_rowsets();
                    rowset->CopyFrom(op_write.rowset());
                    const auto new_rowset_id = rowset->id() + _metadata->next_rowset_id();
                    rowset->set_id(new_rowset_id);
                    rowset->set_version(_new_version);
                    new_next_rowset_id =
                            std::max<uint32_t>(new_next_rowset_id, new_rowset_id + get_rowset_id_step(*rowset));
                }
                for (const auto& [segment_id, delvec_data] : op_replication.delvecs()) {
                    auto delvec = std::make_shared<DelVector>();
                    RETURN_IF_ERROR(delvec->load(_new_version, delvec_data.data().data(), delvec_data.data().size()));
                    _builder.append_delvec(delvec, segment_id + old_next_rowset_id);
                }
                apply_replication_dcg_meta(op_replication, old_next_rowset_id, _metadata.get());
                _metadata->set_next_rowset_id(new_next_rowset_id);
                old_rowsets.Swap(_metadata->mutable_compaction_inputs());
                // Drop delete_predicate on the archived inputs; compaction_inputs is consumed only
                // by vacuum/file cleanup, never by readers, so the predicate is pure metadata bloat.
                for (auto& archived : *_metadata->mutable_compaction_inputs()) {
                    archived.clear_delete_predicate();
                }
            }

            _metadata->set_cumulative_point(0);

            // In lake replication scenario, build set of files still referenced by new metadata.
            // These files should not be added to orphan_files to avoid being deleted by vacuum.
            std::unordered_set<std::string> new_referenced_files;
            if (_is_lake_replication) {
                for (const auto& [ver, f] : _metadata->delvec_meta().version_to_file()) {
                    new_referenced_files.insert(f.name());
                }
                for (const auto& sst : _metadata->sstable_meta().sstables()) {
                    new_referenced_files.insert(sst.filename());
                }
                for (const auto& [sid, dcg] : _metadata->dcg_meta().dcgs()) {
                    for (const auto& cf : dcg.column_files()) {
                        new_referenced_files.insert(cf);
                    }
                }
                for (const auto& [_, idg_ver] : _metadata->idg_meta().idgs()) {
                    for (const auto& entry : idg_ver.entries()) {
                        if (entry.has_index_file()) new_referenced_files.insert(entry.index_file());
                    }
                }
            }

            // Clear delvec_meta and add to orphan files.
            for (const auto& [version, file] : old_delvec_meta.version_to_file()) {
                if (new_referenced_files.count(file.name()) > 0) continue;
                FileMetaPB file_meta;
                file_meta.set_name(file.name());
                file_meta.set_size(file.size());
                file_meta.set_shared(file.shared());
                file_meta.set_version(version);
                _metadata->mutable_orphan_files()->Add(std::move(file_meta));
            }
            // Clear sstable_meta and add to orphan files.
            for (const auto& sstable : old_sstable_meta.sstables()) {
                if (new_referenced_files.count(sstable.filename()) > 0) continue;
                FileMetaPB file_meta;
                file_meta.set_name(sstable.filename());
                file_meta.set_size(sstable.filesize());
                file_meta.set_shared(sstable.shared());
                file_meta.set_version(sstable.generation_version());
                _metadata->mutable_orphan_files()->Add(std::move(file_meta));
            }
            collect_dcg_orphan_files(old_dcg_meta, new_referenced_files, _metadata.get());
            collect_idg_orphan_files(old_idg_meta, new_referenced_files, _metadata.get());

            _tablet.primary_key_mgr()->unload_primary_index(_tablet.id());
            LOG(INFO) << "Apply pk full replication log finish. tablet_id: " << _tablet.id()
                      << ", base_version: " << _base_version << ", new_version: " << _new_version
                      << ", txn_id: " << txn_id;
        }

        if (op_replication.has_source_schema()) {
            _metadata->mutable_source_schema()->CopyFrom(op_replication.source_schema());
        }

        return Status::OK();
    }

    Tablet _tablet;
    MutableTabletMetadataPtr _metadata;
    // The tablet metadata at _base_version, or null: the metadata _metadata was copied from, or the version a
    // schema change log saved when it moved _base_version. Read-only: the delete vectors at _base_version come
    // from it, both for the old segments a write deletes rows from and for a cold index to rebuild with.
    TabletMetadataPtr _base_metadata;
    int64_t _base_version{0};
    int64_t _new_version{0};
    int64_t _max_txn_id{0}; // Used as the file name prefix of the delvec file
    MetaFileBuilder _builder;
    DynamicCache<uint64_t, LakePersistentIndex>::Entry* _index_entry{nullptr};
    std::unique_ptr<std::lock_guard<std::shared_timed_mutex>> _guard{nullptr};
    // True when finalize meta file success.
    bool _has_finalized = false;
    bool _rebuild_pindex = false;
    // True when this publish loaded the primary index and rebuilt rows from segments; commit() then waits for
    // the async flushes of that rebuild, so the next load does not rebuild the same rows.
    bool _index_rebuilt = false;
    // True when the transaction is a lake replication type (has tablet_metadata in op_replication).
    bool _is_lake_replication = false;
    // Timestamp when prepare_primary_index was first called (for publish SST logging)
    int64_t _publish_begin_time{0};
    // Table/partition IDs extracted from txn_logs during apply (for publish SST logging)
    int64_t _table_id{0};
    int64_t _partition_id{0};
    // The table's enable_tablet_write_log property from the publish request: record the publish SST flush
    // even when config::enable_tablet_write_log is off.
    bool _enable_tablet_write_log = false;
};

class NonPrimaryKeyTxnLogApplier : public TxnLogApplier {
public:
    NonPrimaryKeyTxnLogApplier(const Tablet& tablet, MutableTabletMetadataPtr metadata, int64_t new_version,
                               bool skip_write_tablet_metadata)
            : _tablet(tablet), _metadata(std::move(metadata)), _new_version(new_version) {
        _skip_write_tablet_metadata = skip_write_tablet_metadata;
    }

    Status apply(const TxnLogPB& log) override {
        if (log.has_op_replication()) {
            RETURN_IF_ERROR(validate_normalized_replication_schema(log.op_replication(), *_metadata));
        }
        // Tablet id check for cross publish
        if (log.tablet_id() != _metadata->id()) {
            return Status::InternalError("Tablet id in txn log and metadata are not the same");
        }

        if (log.has_op_write()) {
            RETURN_IF_ERROR(apply_write_log(log.op_write(), log.txn_id()));
        }
        if (log.has_op_compaction() && !drop_compaction_with_replaced_inputs(_tablet, log, *_metadata)) {
            RETURN_IF_ERROR(apply_compaction_log(log.op_compaction()));
            if (!log.op_compaction().input_rowsets().empty() && log.op_compaction().base_compaction_time() > 0) {
                _metadata->set_last_base_compaction_time(
                        std::max(_metadata->last_base_compaction_time(), log.op_compaction().base_compaction_time()));
            }
        }
        if (log.has_op_parallel_compaction() && !drop_compaction_with_replaced_inputs(_tablet, log, *_metadata)) {
            RETURN_IF_ERROR(apply_parallel_compaction_log(log.op_parallel_compaction()));
            if (log.op_parallel_compaction().subtask_compactions_size() > 0 &&
                log.op_parallel_compaction().base_compaction_time() > 0) {
                _metadata->set_last_base_compaction_time(std::max(_metadata->last_base_compaction_time(),
                                                                  log.op_parallel_compaction().base_compaction_time()));
            }
        }
        if (log.has_op_schema_change()) {
            RETURN_IF_ERROR(apply_schema_change_log(log.op_schema_change()));
        }
        if (log.has_op_add_index() || log.has_op_drop_index()) {
            // NonPrimaryKeyTxnLogApplier doesn't carry a persistent MetaFileBuilder,
            // but apply_add_index / apply_drop_index only mutate the embedded
            // TabletMetadata; construct a transient builder scoped to this log.
            MetaFileBuilder builder(_tablet, _metadata);
            if (log.has_op_add_index()) {
                RETURN_IF_ERROR(builder.apply_add_index(log.op_add_index()));
            }
            if (log.has_op_drop_index()) {
                builder.apply_drop_index(log.op_drop_index());
            }
        }
        if (log.has_op_replication()) {
            RETURN_IF_ERROR(apply_replication_log(log.op_replication()));
        }
        if (log.has_op_alter_metadata()) {
            return apply_alter_meta_log(_metadata.get(), log.op_alter_metadata());
        }
        return Status::OK();
    }

    Status apply(const TxnLogVector& txn_logs) override {
        if (txn_logs.empty()) {
            return Status::OK();
        }

        VLOG(2) << "Applying " << txn_logs.size() << " transaction logs in batch for tablet " << _tablet.id();

        // Collect all rowset information to be merged
        int64_t total_num_rows = 0;
        int64_t total_data_size = 0;
        std::vector<SegmentMetadataPB> all_segment_metas;
        bool has_bundle_offsets = false;
        bool has_segments_without_bundle_offsets = false;
        uint32_t assigned_segment_idx = 0;

        // Traverse all transaction logs and collect op_write information
        VLOG(2) << "Collecting op_write information from transaction logs for tablet " << _tablet.id();
        for (const auto& log : txn_logs) {
            // Tablet id check for cross publish
            if (log->tablet_id() != _metadata->id()) {
                return Status::InternalError("Tablet id in txn log and metadata are not the same");
            }

            if (log->has_op_write()) {
                const auto& op_write = log->op_write();
                RETURN_IF_ERROR(update_metadata_schema(op_write, log->txn_id(), _metadata, _tablet.tablet_mgr()));
                // Decide segment contribution by SEGMENTS, not num_rows: a cross-published op_write
                // has its num_rows scaled per child (update_rowset_data_stats), so a statement with
                // num_rows < split_count scales to 0 on some children even though its segments carry
                // data. Gating on num_rows would drop those segments; segment count is structural
                // and identical across children.
                if (op_write.has_rowset() && op_write.rowset().segment_metas_size() > 0) {
                    const auto& rowset = op_write.rowset();

                    // Check for delete predicate - not supported in batch mode
                    if (rowset.has_delete_predicate()) {
                        LOG(WARNING) << "Delete predicate is not supported in batch transaction log apply for tablet "
                                     << _tablet.id();
                        return Status::NotSupported("Delete predicate is not supported in batch transaction log apply");
                    }

                    // Accumulate row count and data size
                    total_num_rows += rowset.num_rows();
                    total_data_size += rowset.data_size();

                    // Collect segment metas (canonical: carry filename/size/encryption/shared/bundle_offset)
                    // and remap segment_id into the merged rowset's local id space.
                    // Keep one SegmentMetadataPB per segment to preserve index alignment.
                    all_segment_metas.reserve(all_segment_metas.size() + rowset.segment_metas_size());
                    for (int i = 0; i < rowset.segment_metas_size(); i++) {
                        all_segment_metas.emplace_back();
                        all_segment_metas.back().CopyFrom(rowset.segment_metas(i));
                        all_segment_metas.back().set_segment_idx(assigned_segment_idx + get_segment_idx(rowset, i));
                    }
                    assigned_segment_idx += get_rowset_id_step(rowset);

                    // Validate bundle file offsets for bundled data files.
                    // Each TxnLog's rowset either has all offsets (bundled) or none (standalone).
                    int bundle_offset_cnt = 0;
                    for (const auto& segment_meta : rowset.segment_metas()) {
                        if (segment_meta.has_bundle_file_offset()) {
                            bundle_offset_cnt++;
                        }
                    }
                    if (bundle_offset_cnt > 0) {
                        if (bundle_offset_cnt != rowset.segment_metas_size()) {
                            return Status::InternalError(
                                    fmt::format("bundle_file_offsets size mismatch in txn log for tablet {}: "
                                                "offsets={} segments={}",
                                                _tablet.id(), bundle_offset_cnt, rowset.segment_metas_size()));
                        } else {
                            has_bundle_offsets = true;
                        }
                    } else if (rowset.segment_metas_size() > 0) {
                        has_segments_without_bundle_offsets = true;
                    }
                }
            } else {
                return Status::NotSupported(
                        "Transaction log without op_write operation is not supported in batch apply");
            }
        }

        // If no segments to apply, return directly. Keyed on segments (not total_num_rows)
        // for the same reason as the per-op gate above: a fully cross-published txn can scale
        // every contributing op_write's num_rows to 0 while its segments still carry data.
        if (all_segment_metas.empty()) {
            VLOG(2) << "No valid rowset data to apply for tablet " << _tablet.id();
            return Status::OK();
        }

        VLOG(2) << "Creating merged rowset with total_num_rows=" << total_num_rows
                << ", total_data_size=" << total_data_size << " for tablet " << _tablet.id();
        // Create merged rowset
        auto merged_rowset = _metadata->add_rowsets();
        merged_rowset->set_num_rows(total_num_rows);
        merged_rowset->set_data_size(total_data_size);
        merged_rowset->set_overlapped(all_segment_metas.size() > 1);
        // Logical rowset identity: adopt the first log's uid. All logs of one txn share a producer
        // version and uids are CopyFrom-preserved across cross-publish, so this is stable across
        // cross-published split children.
        tablet_reshard_helper::inherit_or_set_uid(merged_rowset, txn_logs.front()->op_write().rowset());

        // Set segment metas (each entry already carries filename/size/encryption/shared/bundle_offset).
        for (const auto& segment_meta : all_segment_metas) {
            merged_rowset->add_segment_metas()->CopyFrom(segment_meta);
        }

        // Each statement of a multi-statement transaction writes its own log, bundled if the statement's
        // share of this tablet was one segment at end of stream and standalone if it flushed mid-load, so
        // the logs routinely disagree. Keep the offsets of the bundled ones (dropping them would lose the
        // slice positions) and give the standalone segments offset 0, which names the same bytes.
        if (has_bundle_offsets && has_segments_without_bundle_offsets) {
            give_standalone_segments_a_bundle_offset(merged_rowset);
        }

        // Set rowset ID and update next_rowset_id
        merged_rowset->set_id(_metadata->next_rowset_id());
        merged_rowset->set_version(_new_version);
        _metadata->set_next_rowset_id(_metadata->next_rowset_id() + get_rowset_id_step(*merged_rowset));
        VLOG(2) << "Set rowset id to " << merged_rowset->id() << " and updated next_rowset_id to "
                << _metadata->next_rowset_id() << " for tablet " << _tablet.id();

        // Update schema related information
        if (!_metadata->rowset_to_schema().empty()) {
            auto schema_id = _metadata->schema().id();
            (*_metadata->mutable_rowset_to_schema())[merged_rowset->id()] = schema_id;

            // Add to historical schema if it's the first rowset of latest schema
            if (_metadata->historical_schemas().count(schema_id) <= 0) {
                VLOG(2) << "Adding new schema " << schema_id << " to historical schemas for tablet " << _tablet.id();
                auto& item = (*_metadata->mutable_historical_schemas())[schema_id];
                item.CopyFrom(_metadata->schema());
            }
        }

        return Status::OK();
    }

    Status finish() override {
        _metadata->GetReflection()->MutableUnknownFields(_metadata.get())->Clear();
        _metadata->set_version(_new_version);
        if (_skip_write_tablet_metadata) {
            return _tablet.tablet_mgr()->cache_tablet_metadata(_metadata);
        }
        return _tablet.put_metadata(_metadata);
    }

private:
    Status apply_write_log(const TxnLogPB_OpWrite& op_write, int64_t txn_id) {
        TEST_ERROR_POINT("NonPrimaryKeyTxnLogApplier::apply_write_log");
        RETURN_IF_ERROR(update_metadata_schema(op_write, txn_id, _metadata, _tablet.tablet_mgr()));
        // Ask the segments too -- see rowset_holds_rows: num_rows is apportioned per sibling on a
        // cross publish and cannot be the only witness that the rowset exists.
        if (op_write.has_rowset() &&
            (rowset_holds_rows(op_write.rowset()) || op_write.rowset().has_delete_predicate())) {
            auto rowset = _metadata->add_rowsets();
            rowset->CopyFrom(op_write.rowset());
            rowset->set_id(_metadata->next_rowset_id());
            rowset->set_version(_new_version);
            _metadata->set_next_rowset_id(_metadata->next_rowset_id() + get_rowset_id_step(*rowset));
            if (!_metadata->rowset_to_schema().empty()) {
                auto schema_id = _metadata->schema().id();
                (*_metadata->mutable_rowset_to_schema())[rowset->id()] = schema_id;
                // first rowset of latest schema
                if (_metadata->historical_schemas().count(schema_id) <= 0) {
                    auto& item = (*_metadata->mutable_historical_schemas())[schema_id];
                    item.CopyFrom(_metadata->schema());
                }
            }
        }
        return Status::OK();
    }

    Status apply_compaction_log(const TxnLogPB_OpCompaction& op_compaction) {
        // Single output compaction (standard format)
        return apply_compaction_log_single_output(op_compaction);
    }

    // Apply parallel compaction log: process multiple subtask compactions
    // Each subtask has its own OpCompaction in subtask_compactions.
    // Reuses apply_compaction_log_single_output for each subtask.
    //
    // NOTE: Parallel compaction only supports:
    // 1. PK tables (cumulative_point is always 0)
    // 2. Non-PK tables with size-tiered compaction strategy (cumulative_point is always 0)
    // Non-PK tables with default (base+cumulative) strategy are NOT supported and will
    // fallback to normal compaction in TabletParallelCompactionManager.
    // Therefore, we don't need complex cumulative_point calculation here.
    Status apply_parallel_compaction_log(const TxnLogPB_OpParallelCompaction& op_parallel) {
        // Process each subtask's OpCompaction by reusing apply_compaction_log_single_output
        // All errors (including missing rowsets) are propagated immediately.
        for (int subtask_idx = 0; subtask_idx < op_parallel.subtask_compactions_size(); subtask_idx++) {
            const auto& subtask_op = op_parallel.subtask_compactions(subtask_idx);
            RETURN_IF_ERROR(apply_compaction_log_single_output(subtask_op));
            VLOG(1) << "Applied parallel compaction subtask " << subtask_idx << ", tablet=" << _metadata->id();
        }

        // Set cumulative point to 0.
        // Parallel compaction only supports PK tables and size-tiered non-PK tables,
        // both of which don't use cumulative_point (always 0).
        _metadata->set_cumulative_point(0);

        return Status::OK();
    }

    // Apply compaction with single merged output (standard format)
    Status apply_compaction_log_single_output(const TxnLogPB_OpCompaction& op_compaction) {
        // It's ok to have a compaction log without input rowset and output rowset.
        if (op_compaction.input_rowsets().empty()) {
            DCHECK(!op_compaction.has_output_rowset() || op_compaction.output_rowset().num_rows() == 0);
            return Status::OK();
        }

        struct Finder {
            int64_t id;
            bool operator()(const RowsetMetadata& r) const { return r.id() == id; }
        };

        auto input_id = op_compaction.input_rowsets(0);
        auto first_input_pos = std::find_if(_metadata->mutable_rowsets()->begin(), _metadata->mutable_rowsets()->end(),
                                            Finder{input_id});
        if (UNLIKELY(first_input_pos == _metadata->mutable_rowsets()->end())) {
            LOG(INFO) << "input rowset not found";
            return Status::InternalError(fmt::format("input rowset {} not found", input_id));
        }

        // Safety check:
        // 1. All input rowsets must exist in |_metadata->rowsets()|
        // 2. Position of the input rowsets must be adjacent.
        auto pre_input_pos = first_input_pos;
        for (int i = 1, sz = op_compaction.input_rowsets_size(); i < sz; i++) {
            input_id = op_compaction.input_rowsets(i);
            auto it = std::find_if(pre_input_pos + 1, _metadata->mutable_rowsets()->end(), Finder{input_id});
            if (it == _metadata->mutable_rowsets()->end()) {
                return Status::InternalError(fmt::format("input rowset {} not exist", input_id));
            } else if (it != pre_input_pos + 1) {
                return Status::InternalError(fmt::format("input rowset position not adjacent"));
            } else {
                pre_input_pos = it;
            }
        }

        std::vector<uint32_t> input_rowsets_id(op_compaction.input_rowsets().begin(),
                                               op_compaction.input_rowsets().end());
        ASSIGN_OR_RETURN(auto tablet_schema,
                         _tablet.tablet_mgr()->get_output_rowset_schema(input_rowsets_id, _metadata.get()));
        int64_t output_rowset_schema_id = tablet_schema->id();

        auto last_input_pos = pre_input_pos;
        RowsetMetadataPB last_input_rowset = *last_input_pos;
        trim_partial_compaction_last_input_rowset(_metadata, op_compaction, last_input_rowset);

        const auto end_input_pos = pre_input_pos + 1;

        // No read finds the IDG entries of the input segments any more: their rssids leave the tablet.
        // Rewritten segments build the indexes declared by their output schema inline. Segments kept by partial
        // compaction move into the output rowset under new rssids and read without the index until a later compaction
        // rewrites them under an indexed schema, since nothing moves their entries to the new rssids. Retire the
        // entries as the PK path does in MetaFileBuilder::apply_opcompaction; otherwise idg_meta keeps
        // their .idx files referenced and vacuum never reclaims them.
        if (_metadata->has_idg_meta()) {
            std::unordered_set<uint32_t> input_rssids;
            for (auto iter = first_input_pos; iter != end_input_pos; ++iter) {
                for (int i = 0; i < iter->segment_metas_size(); ++i) {
                    input_rssids.insert(get_rssid(*iter, i));
                }
            }
            retire_idg_entries(_metadata.get(), input_rssids);
        }

        for (auto iter = first_input_pos; iter != end_input_pos; ++iter) {
            if (iter != last_input_pos) {
                // Drop the delete_predicate before archiving into compaction_inputs; it is consumed
                // only by vacuum/file cleanup, never by readers, so it is pure metadata bloat here.
                (*iter).clear_delete_predicate();
                _metadata->mutable_compaction_inputs()->Add(std::move(*iter));
            } else {
                // might be a partial compaction, use real last input rowset
                last_input_rowset.clear_delete_predicate();
                _metadata->mutable_compaction_inputs()->Add(std::move(last_input_rowset));
            }
        }

        auto first_idx = static_cast<uint32_t>(first_input_pos - _metadata->mutable_rowsets()->begin());
        bool has_output_rowset = false;
        uint32_t output_rowset_id = 0;
        if (op_compaction.has_output_rowset() && op_compaction.output_rowset().num_rows() > 0) {
            // Replace the first input rowset with output rowset
            auto output_rowset = _metadata->mutable_rowsets(first_idx);
            output_rowset->CopyFrom(op_compaction.output_rowset());
            output_rowset->set_id(_metadata->next_rowset_id());
            output_rowset->set_version(_new_version);
            _metadata->set_next_rowset_id(_metadata->next_rowset_id() + get_rowset_id_step(*output_rowset));
            ++first_input_pos;
            has_output_rowset = true;
            output_rowset_id = output_rowset->id();
        }
        // Erase input rowsets from _metadata
        _metadata->mutable_rowsets()->erase(first_input_pos, end_input_pos);

        // Update historical schema and rowset schema id
        if (!_metadata->rowset_to_schema().empty()) {
            for (const auto& input_rowset : op_compaction.input_rowsets()) {
                _metadata->mutable_rowset_to_schema()->erase(input_rowset);
            }

            if (has_output_rowset) {
                (*_metadata->mutable_rowset_to_schema())[output_rowset_id] = output_rowset_schema_id;
                // Input rowsets without a mapping use the current schema, which the cleanup below may have dropped in
                // an earlier compaction.
                if (_metadata->historical_schemas().count(output_rowset_schema_id) <= 0) {
                    DCHECK_EQ(_metadata->schema().id(), output_rowset_schema_id);
                    (*_metadata->mutable_historical_schemas())[output_rowset_schema_id].CopyFrom(_metadata->schema());
                }
            }

            std::unordered_set<int64_t> schema_id;
            for (auto& pair : _metadata->rowset_to_schema()) {
                schema_id.insert(pair.second);
            }

            for (auto it = _metadata->mutable_historical_schemas()->begin();
                 it != _metadata->mutable_historical_schemas()->end();) {
                if (schema_id.find(it->first) == schema_id.end()) {
                    it = _metadata->mutable_historical_schemas()->erase(it);
                } else {
                    it++;
                }
            }
        }

        // Set new cumulative point
        uint32_t new_cumulative_point = 0;
        // size tiered compaction policy does not need cumulative point
        if (!config::enable_size_tiered_compaction_strategy) {
            if (first_idx >= _metadata->cumulative_point()) {
                // cumulative compaction
                new_cumulative_point = first_idx;
            } else if (_metadata->cumulative_point() >= op_compaction.input_rowsets_size()) {
                // base compaction
                new_cumulative_point = _metadata->cumulative_point() - op_compaction.input_rowsets_size();
            }
            if (op_compaction.has_output_rowset() && op_compaction.output_rowset().num_rows() > 0) {
                ++new_cumulative_point;
            }
            if (new_cumulative_point > _metadata->rowsets_size()) {
                return Status::InternalError(fmt::format("new cumulative point: {} exceeds rowset size: {}",
                                                         new_cumulative_point, _metadata->rowsets_size()));
            }
        }
        _metadata->set_cumulative_point(new_cumulative_point);

        // Debug new tablet metadata
        std::vector<uint32_t> rowset_ids;
        std::vector<uint32_t> delete_rowset_ids;
        for (const auto& rowset : _metadata->rowsets()) {
            rowset_ids.emplace_back(rowset.id());
            if (rowset.has_delete_predicate()) {
                delete_rowset_ids.emplace_back(rowset.id());
            }
        }
        LOG(INFO) << "Compaction finish. tablet: " << _metadata->id() << ", version: " << _metadata->version()
                  << ", cumulative point: " << _metadata->cumulative_point() << ", rowsets: ["
                  << JoinInts(rowset_ids, ",") << "]"
                  << ", delete rowsets: [" << JoinInts(delete_rowset_ids, ",") + "]";
        return Status::OK();
    }

    Status apply_schema_change_log(const TxnLogPB_OpSchemaChange& op_schema_change) {
        TEST_ERROR_POINT("NonPrimaryKeyTxnLogApplier::apply_schema_change_log");
        DCHECK_EQ(0, _metadata->rowsets_size());
        for (const auto& rowset : op_schema_change.rowsets()) {
            DCHECK(rowset.has_id());
            if (drop_rowset_that_references_no_data(rowset, _metadata->id())) {
                continue;
            }
            auto new_rowset = _metadata->add_rowsets();
            new_rowset->CopyFrom(rowset);
            new_rowset->set_version(_new_version);
            _metadata->set_next_rowset_id(new_rowset->id() + get_rowset_id_step(*new_rowset));
        }
        DCHECK(!op_schema_change.has_delvec_meta());
        return Status::OK();
    }

    Status apply_replication_log(const TxnLogPB_OpReplication& op_replication) {
        const auto& txn_meta = op_replication.txn_meta();

        if (txn_meta.txn_state() != ReplicationTxnStatePB::TXN_REPLICATED) {
            LOG(WARNING) << "Fail to apply replication log, invalid txn meta state: "
                         << ReplicationTxnStatePB_Name(txn_meta.txn_state());
            return Status::Corruption("Invalid txn meta state: " + ReplicationTxnStatePB_Name(txn_meta.txn_state()));
        }

        if (txn_meta.data_version() == 0) {
            if (txn_meta.snapshot_version() != _new_version) {
                LOG(WARNING) << "Fail to apply replication log, mismatched snapshot version and new version"
                             << ", snapshot version: " << txn_meta.snapshot_version()
                             << ", base version: " << txn_meta.visible_version() << ", new version: " << _new_version;
                return Status::Corruption("mismatched snapshot version and new version");
            }
        } else if (txn_meta.snapshot_version() - txn_meta.data_version() + _metadata->version() != _new_version) {
            LOG(WARNING) << "Fail to apply replication log, mismatched version, snapshot version: "
                         << txn_meta.snapshot_version() << ", data version: " << txn_meta.data_version()
                         << ", base version: " << _metadata->version() << ", new version: " << _new_version;
            return Status::Corruption("mismatched version");
        }

        int64_t base_version = _metadata->version();
        if (txn_meta.incremental_snapshot()) {
            auto rssid_remap = build_rssid_remap(op_replication, _metadata->next_rowset_id(), /*is_pk=*/false);

            for (const auto& op_write : op_replication.op_writes()) {
                RETURN_IF_ERROR(apply_write_log(op_write, txn_meta.txn_id()));
            }

            apply_replication_dcg_meta(op_replication, rssid_remap, _metadata.get());

            LOG(INFO) << "Apply incremental replication log finish. tablet_id: " << _tablet.id()
                      << ", base_version: " << base_version << ", new_version: " << _new_version
                      << ", txn_id: " << txn_meta.txn_id();
        } else {
            auto old_rowsets = std::move(*_metadata->mutable_rowsets());
            auto old_dcg_meta = std::move(*_metadata->mutable_dcg_meta());
            // Same reasoning as the PK applier: take ownership of old idg_meta
            // so stale IDG entries cannot collide with new rssids the source
            // is about to introduce.
            auto old_idg_meta = std::move(*_metadata->mutable_idg_meta());
            _metadata->mutable_rowsets()->Clear();
            _metadata->mutable_dcg_meta()->Clear();
            _metadata->mutable_idg_meta()->Clear();
            if (op_replication.has_tablet_metadata()) {
                // Lake replication (replication from shared-data cluster) with tablet metadata provided.
                const auto& copied_tablet_meta = op_replication.tablet_metadata();
                if (op_replication.normalize_rowset_schema()) {
                    *_metadata->mutable_rowset_to_schema() = copied_tablet_meta.rowset_to_schema();
                    *_metadata->mutable_historical_schemas() = copied_tablet_meta.historical_schemas();
                }
                _metadata->mutable_rowsets()->CopyFrom(copied_tablet_meta.rowsets());
                _metadata->mutable_dcg_meta()->CopyFrom(copied_tablet_meta.dcg_meta());
                if (copied_tablet_meta.has_idg_meta()) {
                    _metadata->mutable_idg_meta()->CopyFrom(copied_tablet_meta.idg_meta());
                }

                _metadata->set_next_rowset_id(copied_tablet_meta.next_rowset_id());
                // The replacement metadata may reuse individual files from an old rowset under a different rowset id.
                std::unordered_set<uint32_t> new_rowset_ids;
                std::unordered_set<std::string> new_referenced_rowset_files;
                for (const auto& rowset : _metadata->rowsets()) {
                    new_rowset_ids.insert(rowset.id());
                }
                collect_rowset_referenced_files(_metadata->rowsets(), &new_referenced_rowset_files);
                for (auto&& old_rowset : old_rowsets) {
                    if (!op_replication.normalize_rowset_schema() && new_rowset_ids.contains(old_rowset.id())) {
                        continue;
                    }
                    add_unreferenced_rowset_files_to_compaction_inputs(
                            std::move(old_rowset), new_referenced_rowset_files, _metadata->mutable_compaction_inputs());
                }
            } else {
                // Non-Lake replication (replication from shared-nothing cluster).
                auto rssid_remap = build_rssid_remap(op_replication, _metadata->next_rowset_id(), /*is_pk=*/false);
                for (const auto& op_write : op_replication.op_writes()) {
                    RETURN_IF_ERROR(apply_write_log(op_write, txn_meta.txn_id()));
                }
                apply_replication_dcg_meta(op_replication, rssid_remap, _metadata.get());
                old_rowsets.Swap(_metadata->mutable_compaction_inputs());
                // Drop delete_predicate on the archived inputs; compaction_inputs is consumed only
                // by vacuum/file cleanup, never by readers, so the predicate is pure metadata bloat.
                for (auto& archived : *_metadata->mutable_compaction_inputs()) {
                    archived.clear_delete_predicate();
                }
            }
            std::unordered_set<std::string> new_referenced_files;
            for (const auto& [_, dcg] : _metadata->dcg_meta().dcgs()) {
                for (const auto& cf : dcg.column_files()) {
                    new_referenced_files.insert(cf);
                }
            }
            for (const auto& [_, idg_ver] : _metadata->idg_meta().idgs()) {
                for (const auto& entry : idg_ver.entries()) {
                    if (entry.has_index_file()) new_referenced_files.insert(entry.index_file());
                }
            }
            // Clear dcg_meta / idg_meta and add to orphan files.
            collect_dcg_orphan_files(old_dcg_meta, new_referenced_files, _metadata.get());
            collect_idg_orphan_files(old_idg_meta, new_referenced_files, _metadata.get());
            _metadata->set_cumulative_point(0);
            LOG(INFO) << "Apply full replication log finish. tablet_id: " << _tablet.id()
                      << ", base_version: " << base_version << ", new_version: " << _new_version
                      << ", txn_id: " << txn_meta.txn_id();
        }

        if (op_replication.has_source_schema()) {
            _metadata->mutable_source_schema()->CopyFrom(op_replication.source_schema());
        }

        return Status::OK();
    }

    Tablet _tablet;
    MutableTabletMetadataPtr _metadata;
    int64_t _new_version;
    bool _skip_write_tablet_metadata;
};

std::unique_ptr<TxnLogApplier> new_txn_log_applier(const Tablet& tablet, MutableTabletMetadataPtr metadata,
                                                   int64_t new_version, bool rebuild_pindex,
                                                   bool skip_write_tablet_metadata, TabletMetadataPtr base_metadata,
                                                   bool enable_tablet_write_log) {
    if (metadata->schema().keys_type() == PRIMARY_KEYS) {
        return std::make_unique<PrimaryKeyTxnLogApplier>(tablet, std::move(metadata), new_version, rebuild_pindex,
                                                         skip_write_tablet_metadata, std::move(base_metadata),
                                                         enable_tablet_write_log);
    }
    return std::make_unique<NonPrimaryKeyTxnLogApplier>(tablet, std::move(metadata), new_version,
                                                        skip_write_tablet_metadata);
}

} // namespace starrocks::lake
