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

#include "storage/lake/transactions.h"

#include <bvar/bvar.h>

#include <thread>

#include "base/container/lru_cache.h"
#include "base/debug/trace.h"
#include "base/failpoint/fail_point.h"
#include "base/utility/defer_op.h"
#include "common/config_lake_fwd.h"
#include "common/config_primary_key_fwd.h"
#include "common/config_storage_fwd.h"
#include "fs/fs_factory.h"
#include "fs/fs_util.h"
#include "fs/remote_read_context.h"
#include "gen_cpp/lake_types.pb.h"
#include "gutil/strings/join.h"
#include "storage/lake/filenames.h"
#include "storage/lake/metacache.h"
#include "storage/lake/options.h"
#include "storage/lake/primary_key_manager.h"
#include "storage/lake/replication_txn_manager.h"
#include "storage/lake/tablet.h"
#include "storage/lake/tablet_manager.h"
#include "storage/lake/tablet_reshard.h"
#include "storage/lake/tablet_reshard_helper.h"
#include "storage/lake/txn_log.h"
#include "storage/lake/txn_log_applier.h"
#include "storage/lake/vacuum.h" // delete_files_async
#include "storage/storage_env.h"

namespace {

template <class T>
using ParallelSet = phmap::parallel_flat_hash_set<T, phmap::priv::hash_default_hash<T>, phmap::priv::hash_default_eq<T>,
                                                  phmap::priv::Allocator<T>, 4, std::mutex, true>;
ParallelSet<int64_t> tablet_txns;

// publish version with EMPTY_TXNLOG_TXNID means there is no txnlog
// and need to increase version number of the tablet,
// the situation happens in create rollup.
const int64_t EMPTY_TXNLOG_TXNID = -1;

// Tablet publishes of a retry answered by metadata already in storage instead of a full re-apply. A retry
// round that converges shows this rising while the publish latency falls.
bvar::Adder<int64_t> g_publish_skipped_durable_new_version("lake_publish_version_skipped_durable");
// Tablet publishes of a retry answered by the tablet's partial_meta (see lake_enable_publish_partial_meta).
bvar::Adder<int64_t> g_publish_skipped_by_partial_meta("lake_publish_skipped_by_partial_meta");

} // namespace

// Makes each tablet publish that applies its txns last 15 s longer, past a 10 s lake_publish_version_timeout_ms plus
// the 3 s after which the result is kept as its partial_meta, while a retry that reads the kept result stays fast.
// Lets a test make a node's tablets finish after the aggregator stopped waiting for them.
DEFINE_FAIL_POINT(lake_publish_tablet_delay_past_timeout);

namespace starrocks::lake {

bool acquire_publish_tablet(int64_t tablet_id) {
    auto [_, ok] = tablet_txns.insert(tablet_id);
    return ok;
}

void release_publish_tablet(int64_t tablet_id) {
    tablet_txns.erase(tablet_id);
}

// The stored PK index points at a segment the tablet no longer has. Retrying gives the same error
// forever, so ask the next attempt to rebuild the index from segments, as DROP PERSISTENT INDEX does.
static void request_pk_index_rebuild_if_stale(TabletManager* tablet_mgr, const TabletMetadata& metadata,
                                              int64_t base_version, const Status& st) {
    if (!config::lake_pk_index_auto_rebuild_on_missing_rssid || tablet_mgr->primary_key_mgr() == nullptr ||
        !PrimaryKeyManager::is_missing_rssid_error(st) || metadata.schema().keys_type() != PRIMARY_KEYS ||
        !metadata.enable_persistent_index() ||
        metadata.persistent_index_type() != PersistentIndexTypePB::CLOUD_NATIVE) {
        return;
    }
    if (!tablet_mgr->primary_key_mgr()->request_pk_index_rebuild(metadata.id(), base_version)) {
        return;
    }
    // The rebuild turns these sstables into orphan files, and they hold the stale entry.
    std::stringstream sstables;
    for (const auto& sstable : metadata.sstable_meta().sstables()) {
        sstables << " " << sstable.filename() << "(max_rss_rowid=" << (sstable.max_rss_rowid() >> 32) << ":"
                 << (sstable.max_rss_rowid() & 0xffffffff) << ")";
    }
    LOG(WARNING) << "PK index of tablet " << metadata.id() << " will be rebuilt from base version " << base_version
                 << " after: " << st << ". Its sstables:" << sstables.str();
}

static void clear_remote_snapshot_async(TabletManager* tablet_mgr, int64_t tablet_id, int64_t txn_id,
                                        std::vector<std::string>* files_to_delete) {
    auto slog_path = tablet_mgr->txn_slog_location(tablet_id, txn_id);
    auto txn_slog_or = tablet_mgr->get_txn_log(slog_path, false);

    if (!txn_slog_or.ok()) {
        // Not found is ok
        if (!txn_slog_or.status().is_not_found()) {
            LOG(WARNING) << "Fail to get txn slog " << slog_path << ": " << txn_slog_or.status();

            tablet_mgr->metacache()->erase(MetacacheKey::txn_log(slog_path));
            files_to_delete->emplace_back(std::move(slog_path));
        }
        return;
    }

    run_clear_task_async([txn_slog = std::move(txn_slog_or.value())]() {
        (void)StorageEnv::GetInstance()->lake_replication_txn_manager()->clear_snapshots(txn_slog);
    });

    tablet_mgr->metacache()->erase(MetacacheKey::txn_log(slog_path));
    files_to_delete->emplace_back(std::move(slog_path));
}

int64_t cal_new_base_version(int64_t tablet_id, TabletManager* tablet_mgr, int64_t base_version, int64_t new_version,
                             const std::span<const TxnInfoPB>& txns) {
    int64_t version = base_version;

    auto index_version = tablet_mgr->primary_key_mgr()->get_primary_index_data_version(tablet_id);
    if (index_version > new_version) {
        tablet_mgr->primary_key_mgr()->unload_and_remove_primary_index(tablet_id);
        return version;
    }
    if (index_version > version) {
        // There is a possibility that the index version is newer than the version in remote storage.
        // Check whether the index version exists in remote storage. If not, clear and rebuild the index.
        // skip_meta_cache forces this to read DURABLE storage only: with file bundling a version can sit in
        // the metacache (its metadata cached during publish) without a durable bundle written yet -- e.g. a
        // batch publish advanced the primary index and cached the metadata but had not written the bundle,
        // and is now being retried. A plain cache-hitting read would treat such a version as "exists in
        // remote", adopt it as the base, and record it as prev_garbage_version, leaving a dangling reference
        // (NotFound while vacuum walks the chain) once the cache is evicted.
        auto gtid = txns.size() == 1 ? txns[0].gtid() : txns[index_version - base_version - 1].gtid();
        auto res = tablet_mgr->get_tablet_metadata(
                tablet_id, index_version,
                CacheOptions{.fill_meta_cache = true, .fill_data_cache = true, .skip_meta_cache = true}, gtid);
        if (res.ok()) {
            version = index_version;
        } else {
            tablet_mgr->primary_key_mgr()->unload_and_remove_primary_index(tablet_id);
        }
    }

    return version;
}

namespace {
std::ostream& operator<<(std::ostream& os, const std::span<const TxnInfoPB>& txns) {
    os << "[";
    for (auto i = size_t(0), sz = txns.size(); i < sz; i++) {
        if (i > 0) {
            os << ", ";
        }
        os << txns[i].DebugString();
    }
    os << "]";
    return os;
}
} // namespace

// Move load_txn_log to external namespace for test linking
StatusOr<std::vector<TxnLogVector>> load_txn_log(TabletManager* tablet_mgr, std::vector<int64_t> tablet_ids,
                                                 const TxnInfoPB& txn_info) {
    std::vector<TxnLogVector> txn_logs_vector(tablet_ids.size());
    for (size_t i = 0; i < tablet_ids.size(); ++i) {
        auto tablet_id = tablet_ids[i];
        auto& txn_logs = txn_logs_vector[i];
        // multi statement transaction
        if (txn_info.load_ids_size() > 0) {
            for (const auto& load_id : txn_info.load_ids()) {
                auto log_path = tablet_mgr->txn_log_location(tablet_id, txn_info.txn_id(), load_id);
                auto txn_log = tablet_mgr->get_txn_log(log_path, false);
                VLOG(2) << "Loading txn log from path: " << log_path;
                if (txn_log.ok()) {
                    VLOG(2) << "Successfully loaded txn log for txn_log: " << *txn_log;
                    txn_logs.push_back(txn_log.value());
                } else if (txn_log.status().is_not_found()) {
                    VLOG(2) << "Txn log not found for load_id: " << load_id.DebugString() << ", skipping";
                    continue;
                } else {
                    return txn_log.status();
                }
            }
            // A statement writes txn logs only for the tablets it loads, so a load id without a log is expected.
            // A tablet without any log is not: FE commits a partition only after all of its tablets finished
            // loading. Report it like a missing single txn log rather than let the caller apply no statement.
            // A tablet that lost only some of its logs cannot be reported: it looks like one that some statements
            // did not load. The callers therefore keep the logs complete while a publish may read them again:
            // publish_version() leaves them to vacuum, and publish_log_version() deletes them only after it wrote
            // the version log, which its retry looks up first.
            if (txn_logs.empty()) {
                return Status::NotFound(fmt::format("no txn log of tablet {} for any of the {} load ids of txn {}",
                                                    tablet_id, txn_info.load_ids_size(), txn_info.txn_id()));
            }
            continue;
        } else if (!txn_info.combined_txn_log()) {
            auto log_path = tablet_mgr->txn_log_location(tablet_id, txn_info.txn_id());
            ASSIGN_OR_RETURN(auto txn_log, tablet_mgr->get_txn_log(log_path, false));
            txn_logs.push_back(txn_log);
            continue;
        } else {
            auto cache_key = tablet_mgr->txn_log_location(tablet_id, txn_info.txn_id());
            auto ptr = tablet_mgr->metacache()->lookup_txn_log(MetacacheKey::txn_log(cache_key));
            if (ptr) {
                txn_logs.push_back(ptr);
                continue;
            }
            auto log_path = tablet_mgr->combined_txn_log_location(tablet_id, txn_info.txn_id());
            ASSIGN_OR_RETURN(auto combined_log, tablet_mgr->get_combined_txn_log(log_path, true));
            for (const auto& log : combined_log->txn_logs()) {
                if (log.tablet_id() == tablet_id) {
                    if (!txn_logs.empty()) {
                        // A combined log holds at most one entry per tablet. Under multi-node write several
                        // nodes each produce a partial log for the same tablet and the sender folds them
                        // into one before writing this file (see merge_multi_node_write_txn_log); a second
                        // entry means the fold missed a node, so applying just the first would silently
                        // drop that node's rows. Fail the publish instead.
                        return Status::Corruption(
                                fmt::format("combined txn log of txn {} contains more than one txn log for tablet {}",
                                            txn_info.txn_id(), tablet_id));
                    }
                    txn_logs.push_back(std::make_shared<TxnLogPB>(log));
                }
            }
            if (txn_logs.empty()) {
                return Status::InternalError(
                        fmt::format("txn log list does not contain txn log of tablet {}", tablet_id));
            }
            continue;
        }
    }
    return txn_logs_vector;
}

// Build the op_schema_change@W log that anchors a TXN_SHADOW_REWRITE flip publish. The shadow tablet's
// source op_write is transformed in place into op_schema_change@alter_version (W); the post-watershed
// double-write vlogs W+1..commitVersion then replay as plain op_write (convert_txn_log is a passthrough
// for the now-PUBLISH_NORMAL shadow tablet). The returned log is handed to publish_version()'s shared
// apply path as a single (tablet, log) pair.
//
// An empty partition at the watershed produced no source op_write, so an empty op_schema_change@W is
// synthesized and returned WITHOUT any object-storage access (a source load would 404). Emptiness is known
// from alter_version == 1 (lake invariant: PARTITION_INIT_VERSION == 1, the first load publishes version 2)
// or from txn.shadow_rewrite_source_empty() (FE saw the rewrite load zero rows), the latter covering an empty
// partition at W > 1 (a repeat online rewrite of an empty range partition). Otherwise the source op_write
// MUST exist (a non-empty partition's rewrite INSERT opens and finishes a delta writer for every shadow
// tablet, even 0-row ones), so it is loaded and its status propagates as-is -- a not-found is NOT turned
// into an empty log (that would silently drop the partition's data by advancing the version). The caller
// routes any error through new_version_metadata_or_error, which hands back an idempotent retry whose source
// was already consumed by a prior successful publish (new_version already published) and otherwise fails the
// publish (which then retries).
static StatusOr<MutableTxnLogPtr> make_shadow_rewrite_schema_change_log(TabletManager* tablet_mgr,
                                                                        const PublishTabletInfo& tablet_info,
                                                                        const TxnInfoPB& txn, size_t txns_size,
                                                                        int64_t base_version, int64_t new_version) {
    const int64_t alter_version = txn.shadow_rewrite_alter_version();
    // Release-mode validation: a malformed request must fail loudly, not corrupt the flip. A missing
    // shadow_rewrite_alter_version reads back as 0 (proto2 implicit zero for an unset optional), which would
    // anchor the op_schema_change at version 0. The watershed W is always < the reserved commitVersion
    // (new_version), since commitVersion is reserved AFTER the watershed drain.
    if (alter_version < 1 || alter_version >= new_version) {
        return Status::InvalidArgument(
                fmt::format("shadow rewrite: invalid alter_version {} (new_version {})", alter_version, new_version));
    }
    if (base_version != 1) {
        return Status::InvalidArgument(fmt::format("shadow rewrite: base_version must be 1, got {}", base_version));
    }
    if (txns_size != 1) {
        return Status::InvalidArgument(fmt::format("shadow rewrite: expected exactly one txn, got {}", txns_size));
    }
    if (tablet_info.get_tablet_ids_in_txn_logs().size() != 1) {
        return Status::InvalidArgument("shadow rewrite: expected exactly one source tablet");
    }
    // Empty at the watershed: no source op_write was produced, so synthesize an empty
    // op_schema_change@W and return WITHOUT any object-storage access -- no source load (would 404) and no
    // already-published probe (which also 404s on the common first publish). Two ways to know the partition
    // was empty at W:
    //   - alter_version == 1: the lake invariant (PARTITION_INIT_VERSION == 1, the first load publishes
    //     version 2) makes W == 1 imply empty.
    //   - shadow_rewrite_source_empty: FE observed the rewrite txn loaded zero rows, i.e.
    //     the partition was empty at W > 1 (a repeat online rewrite of an empty range partition). Without
    //     this the W > 1 branch below would load the (absent) source and 404, wedging the flip.
    // Idempotent retries of an empty publish are handled upstream in publish_version (the metacache
    // short-circuit and the base-version read); a cold-cache retry that reaches here re-applies, which is
    // idempotent (vacuum reclaims oldest-first, so base_version 1 being present implies the post-watershed
    // vlogs are too).
    if (alter_version == 1 || txn.shadow_rewrite_source_empty()) {
        auto schema_change_log = std::make_shared<TxnLog>();
        schema_change_log->set_tablet_id(tablet_info.get_tablet_id_in_metadata());
        schema_change_log->set_txn_id(txn.txn_id());
        convert_op_write_to_op_schema_change(schema_change_log.get(), alter_version); // no op_write => empty
        return schema_change_log;
    }

    // Non-empty at the watershed (alter_version > 1 and not shadow_rewrite_source_empty): the rewrite INSERT
    // opens and finishes a delta writer for EVERY shadow tablet (LakeTabletsChannel::_create_delta_writers +
    // finish-all-on-EOS), so even a 0-row shadow tablet gets an (empty) op_write -- the source MUST exist.
    // A not-found (lost source) is NOT turned into an empty log here (that would silently drop the
    // partition's pre-watershed data by advancing the version); it propagates so the caller's
    // new_version_metadata_or_error hands back an idempotent retry whose source was already consumed
    // (new_version already published) or otherwise fails the publish (which retries).
    ASSIGN_OR_RETURN(auto source_log, load_txn_log(tablet_mgr, tablet_info.get_tablet_ids_in_txn_logs(), txn));

    // Source present: anchor it as op_schema_change@W.
    DCHECK(!source_log.empty() && !source_log[0].empty());
    auto schema_change_log = std::make_shared<TxnLog>();
    schema_change_log->set_tablet_id(tablet_info.get_tablet_id_in_metadata());
    schema_change_log->set_txn_id(txn.txn_id());
    *schema_change_log->mutable_op_write() = source_log[0][0]->op_write();
    convert_op_write_to_op_schema_change(schema_change_log.get(), alter_version);
    return schema_change_log;
}

// Returns the metadata of |new_version| when an earlier attempt already published it on this node, or nullptr
// when this request has to apply its txns.
//
// The metacache answers first. Its entry is evictable, and so is the primary index data version consulted by
// cal_new_base_version(); once they are gone, a retry of a publish that already finished here would replay every
// txn log and, for a primary key table, reload the index, only to rebuild a version that is already written. So a
// retry (FE sets is_retry_publish when an earlier attempt was sent and did not finish) also asks storage -- the
// datacache or object storage -- at the cost of one read. A first attempt, where new_version cannot exist yet, does
// not.
static StatusOr<TabletMetadataPtr> lookup_published_new_version(TabletManager* tablet_mgr,
                                                                const PublishTabletInfo& tablet_info,
                                                                int64_t base_version, int64_t new_version,
                                                                std::span<const TxnInfoPB> txns,
                                                                bool skip_write_tablet_metadata,
                                                                int64_t fe_built_version, bool is_retry_publish) {
    auto tablet_id = tablet_info.get_tablet_id_in_metadata();
    auto new_metadata_path = tablet_mgr->tablet_metadata_location(tablet_id, new_version);
    // If any txn in this batch is marked as no-op publish (admin escape hatch),
    // a stale "V meta with txn data" left from a previous publish attempt could
    // leak through the metacache. Actively erase the new_version entry for this
    // tablet so that:
    //   (a) the caller falls into the normal publish path which recomputes the
    //       metadata from base_version and writes the no-op result;
    //   (b) any concurrent reader (defensive: FE should not direct reads at a
    //       not-yet-visible version, but mutex-free callers can race) gets a
    //       clean cache miss rather than the stale entry;
    //   (c) if this no-op publish itself fails, the cache is left in a clean
    //       "no V entry" state instead of carrying poisoned data into the next
    //       retry.
    if (std::any_of(txns.begin(), txns.end(), [](const TxnInfoPB& t) { return t.no_op_publish(); })) {
        tablet_mgr->metacache()->erase(MetacacheKey::tablet_metadata(new_metadata_path));
        return nullptr;
    }
    if (auto cached_new_metadata =
                tablet_mgr->metacache()->lookup_tablet_metadata(MetacacheKey::tablet_metadata(new_metadata_path));
        cached_new_metadata != nullptr) {
        // The retries may be caused by some tablets failing to publish in a partition
        // set the following log as debug log to prevent excessive logging
        VLOG(1) << "Skipped publish version because target metadata found in cache. tablet_info=" << tablet_info
                << " base_version=" << base_version << " new_version=" << new_version << " txns=" << txns;
        return cached_new_metadata;
    }
    // Metadata at new_version attests that the VERSION was written, not that THIS request's instructions were
    // carried out. A requested primary index rebuild reaches the apply path only through new_txn_log_applier() and
    // is encoded in neither new_version nor its gtid, so it never takes the shortcut. |fe_built_version| is honoured
    // by inspecting the stored metadata: if a vector index build finished after the first attempt, the stored
    // watermark is older and the apply has to persist the newer one.
    if (!is_retry_publish ||
        std::any_of(txns.begin(), txns.end(), [](const TxnInfoPB& t) { return t.rebuild_pindex(); })) {
        return nullptr;
    }
    // Under file bundling the version's bundle is written only after every tablet of the partition succeeded,
    // so a tablet that finished in an earlier attempt on this node finds its result in its partial_meta, kept in
    // this node's local disk cache. Checked before the stored version below because it is a local read.
    if (skip_write_tablet_metadata && config::lake_enable_publish_partial_meta) {
        TRACE_COUNTER_SCOPE_LATENCY_US("check_partial_meta_latency_us");
        auto partial_metadata = tablet_mgr->get_partial_tablet_metadata(tablet_id, new_version, txns.back().gtid());
        if (partial_metadata.ok() && (*partial_metadata)->version() == new_version &&
            (*partial_metadata)->vector_index_built_version() >= fe_built_version) {
            g_publish_skipped_by_partial_meta << 1;
            VLOG(1) << "Skipped publish version because the tablet's partial_meta has it. tablet_info=" << tablet_info
                    << " base_version=" << base_version << " new_version=" << new_version;
            // Like the result of an apply under file bundling: cached for the aggregator's next attempt.
            RETURN_IF_ERROR(tablet_mgr->cache_tablet_metadata(*partial_metadata));
            tablet_mgr->cache_bundled_metadata_partition_marker(tablet_id);
            return std::move(partial_metadata).value();
        }
    }
    StatusOr<TabletMetadataPtr> durable_new_metadata;
    {
        TRACE_COUNTER_SCOPE_LATENCY_US("check_durable_new_version_latency_us");
        // skip_meta_cache for the same reason as in cal_new_base_version(): a metacache hit proves only that some
        // attempt cached the metadata, not that it was written. Not filled into the metacache here: a version
        // rejected below must not be there, or the next retry would take it from the cache if the re-apply fails.
        durable_new_metadata = tablet_mgr->get_tablet_metadata(
                tablet_id, new_version,
                CacheOptions{.fill_meta_cache = false, .fill_data_cache = false, .skip_meta_cache = true},
                txns.back().gtid());
    }
    if (!durable_new_metadata.ok() || (*durable_new_metadata)->vector_index_built_version() < fe_built_version) {
        return nullptr;
    }
    tablet_mgr->metacache()->cache_tablet_metadata(MetacacheKey::tablet_metadata(new_metadata_path),
                                                   *durable_new_metadata);
    g_publish_skipped_durable_new_version << 1;
    // Debug level like the metacache shortcut above: a retry of a large partition skips every tablet it already
    // published, so INFO would log one line per tablet while the cluster recovers.
    VLOG(1) << "Skipped publish version because target metadata is already written. tablet_info=" << tablet_info
            << " base_version=" << base_version << " new_version=" << new_version;
    return std::move(durable_new_metadata).value();
}

static StatusOr<TabletMetadataPtr> do_publish_version(TabletManager* tablet_mgr, const PublishTabletInfo& tablet_info,
                                                      int64_t base_version, int64_t new_version,
                                                      std::span<const TxnInfoPB> txns, bool skip_write_tablet_metadata,
                                                      int64_t fe_built_version, InitialMetadataOrder base_version_order,
                                                      bool is_retry_publish, int64_t* auto_rebuild_base_version) {
    if (txns.size() == 1 && (txns[0].txn_id() == EMPTY_TXNLOG_TXNID || txns[0].txn_type() == TXN_TABLET_RESHARD)) {
        LOG(INFO) << "publish version tablet_info: " << tablet_info << ", txn: " << txns[0].DebugString()
                  << ", base_version: " << base_version << ", new_version: " << new_version;
        // means there is no txnlog and need to increase version number,
        // just return tablet metadata of base_version.
        DCHECK_EQ(new_version, base_version + 1);
        ASSIGN_OR_RETURN(auto metadata, tablet_mgr->get_tablet_metadata(
                                                tablet_info.get_tablet_id_in_metadata(), base_version, CacheOptions{},
                                                /*expected_gtid=*/0, /*fs=*/nullptr, base_version_order));

        auto new_metadata = std::make_shared<TabletMetadataPB>(*metadata);
        new_metadata->set_version(new_version);
        new_metadata->set_gtid(txns[0].gtid());
        // Apply max(prev_bv, fe_bv) for async vector index build
        if (fe_built_version > 0 || new_metadata->has_vector_index_built_version()) {
            int64_t prev_bv =
                    new_metadata->has_vector_index_built_version() ? new_metadata->vector_index_built_version() : 0;
            new_metadata->set_vector_index_built_version(std::max(prev_bv, fe_built_version));
        }
        if (!skip_write_tablet_metadata) {
            RETURN_IF_ERROR(tablet_mgr->put_tablet_metadata(new_metadata));
        } else {
            RETURN_IF_ERROR(tablet_mgr->cache_tablet_metadata(new_metadata));
            tablet_mgr->cache_bundled_metadata_partition_marker(tablet_info.get_tablet_id_in_metadata());
        }
        return new_metadata;
    }

    if (!acquire_publish_tablet(tablet_info.get_tablet_id_in_metadata())) {
        return Status::ResourceBusy(
                fmt::format("The previous publish version task for tablet {} has not finished. You can ignore this "
                            "error and the task will retry later.",
                            tablet_info.get_tablet_id_in_metadata()));
    }
    DeferOp remove_tablet_txn([&] { release_publish_tablet(tablet_info.get_tablet_id_in_metadata()); });

    if (txns.size() > 1) {
        CHECK_EQ(new_version, base_version + txns.size());
    }

    VLOG(2) << "publish version tablet_info: " << tablet_info << ", txns: " << txns
            << ", base_version: " << base_version << ", new_version: " << new_version;

    ASSIGN_OR_RETURN(auto published,
                     lookup_published_new_version(tablet_mgr, tablet_info, base_version, new_version, txns,
                                                  skip_write_tablet_metadata, fe_built_version, is_retry_publish));
    if (published != nullptr) {
        return published;
    }

    auto new_version_metadata_or_error = [=](const Status& error) -> StatusOr<TabletMetadataPtr> {
        auto res = tablet_mgr->get_tablet_metadata(tablet_info.get_tablet_id_in_metadata(), new_version, true,
                                                   txns.back().gtid());
        if (res.ok()) return res;
        return error;
    };

    int64_t ori_base_version = base_version;
    int64_t new_base_version =
            cal_new_base_version(tablet_info.get_tablet_id_in_metadata(), tablet_mgr, base_version, new_version, txns);
    if (new_base_version > base_version) {
        LOG(INFO) << "Base version has been adjusted. tablet_info=" << tablet_info << " base_version=" << base_version
                  << " new_base_version=" << new_base_version << " new_version=" << new_version << " txns=" << txns;
        base_version = new_base_version;
    }

    if (base_version > new_version) {
        LOG(ERROR) << "base version should be less than or equal to new version, "
                   << "base version=" << base_version << ", new version=" << new_version
                   << ", tablet_info=" << tablet_info;
        return Status::InternalError("base version is larger than new version");
    }

    if (base_version == new_version) {
        return tablet_mgr->get_tablet_metadata(tablet_info.get_tablet_id_in_metadata(), new_version, true,
                                               txns.back().gtid());
    }

    // Read base version metadata. This is an object-storage/metacache read that
    // happens before the PublishTablet apply counters start, so time it here to
    // keep it from hiding inside the overall publish cost.
    auto base_metadata_or = [&] {
        TRACE_COUNTER_SCOPE_LATENCY_US("get_base_metadata_latency_us");
        return tablet_mgr->get_tablet_metadata(tablet_info.get_tablet_id_in_metadata(), base_version,
                                               CacheOptions{.fill_meta_cache = false, .fill_data_cache = false},
                                               /*expected_gtid=*/0, /*fs=*/nullptr, base_version_order);
    }();
    if (base_metadata_or.status().is_not_found()) {
        return new_version_metadata_or_error(base_metadata_or.status());
    }

    if (!base_metadata_or.ok()) {
        LOG(WARNING) << "Fail to get tablet=" << tablet_info << ", version=" << base_version << ": "
                     << base_metadata_or.status();
        return base_metadata_or.status();
    }

    auto base_metadata = std::move(base_metadata_or).value();
    std::unique_ptr<TxnLogApplier> log_applier;
    std::shared_ptr<TabletMetadataPB> new_metadata;
    std::vector<std::string> files_to_delete;
    auto commit_time = txns.back().commit_time();
    auto gtid = txns.back().gtid();

    // Apply txn logs
    int64_t alter_version = -1;
    // Do not delete txn logs if txns_size != 1, let vacuum do the work
    // If the txn logs are deleted, it will be tricky to handle the situation of batch publish switching to single.

    // for example:
    // 1. the mode of publish is batch,
    // 2. txn2 and txn3 have been published successfully and visible version in FE is updated to 3,
    // 3. then txn4 and txn5 are published successfully in BE and the txn_log of txn4 and txn5 have been deleted,
    // but FE do not get the response for some reason,
    // 4. turn the mode of publish to single,
    // 5. txn4 will be published in later publish task, but we can't judge what's the latest_version in BE and we can not reapply txn_log if
    // txn logs have been deleted.
    int txn_offset = base_version - ori_base_version;
    for (size_t i = txn_offset, sz = txns.size(); i < sz; i++) {
        ScopedRemoteReadContext txn_remote_read_scope(RemoteReadContext::for_load(txns[i].txn_id()));
        VLOG(2) << "[publish_version] applying txn i=" << i << " txn_id=" << txns[i].txn_id()
                << " force_publish=" << txns[i].force_publish() << " no_op_publish=" << txns[i].no_op_publish()
                << " load_ids_size=" << txns[i].load_ids_size();
        bool ignore_txn_log = false;
        StatusOr<std::vector<TxnLogVector>> txn_log_st = Status::NotFound("not loaded");

        if (txns[i].no_op_publish()) {
            // Admin-issued no-op publish: bypass loading and applying this txn's log
            // entirely. Falls through to log_applier init and the ignore_txn_log
            // handling below, which records the txn as an empty contribution and
            // advances the partition version without producing any data changes.
            ignore_txn_log = true;
            LOG(INFO) << "txn " << txns[i].txn_id() << " marked as no-op publish on tablet " << tablet_info;
        } else if (txns[i].txn_type() == TXN_SHADOW_REWRITE) {
            // Anchor the historical rewrite at the watershed version W during the flip publish: build the
            // op_schema_change@W (from the shadow tablet's source op_write, or empty for an empty partition)
            // and hand it to the apply path below as one tablet / one log. On any error -- a lost source at
            // W > 1, or a malformed/load failure -- new_version_metadata_or_error still returns the metadata
            // of an idempotent retry whose target version is already published; otherwise it surfaces the error.
            auto schema_change_log_or = make_shadow_rewrite_schema_change_log(tablet_mgr, tablet_info, txns[i],
                                                                              txns.size(), base_version, new_version);
            if (!schema_change_log_or.ok()) {
                return new_version_metadata_or_error(schema_change_log_or.status());
            }
            txn_log_st = std::vector<TxnLogVector>{{std::move(schema_change_log_or).value()}};
        } else {
            // Loading the txn log reads one or more log files from object storage
            // and is otherwise untraced; a slow/throttled read here would hide in
            // the total publish cost.
            {
                TRACE_COUNTER_SCOPE_LATENCY_US("load_txn_log_latency_us");
                txn_log_st = load_txn_log(tablet_mgr, tablet_info.get_tablet_ids_in_txn_logs(), txns[i]);
            }

            if (txn_log_st.status().is_not_found()) {
                if (i == 0) {
                    // this may happen in two situations, in every situation,
                    // needs take compaction(force_publish=true) into consideration
                    // 1. duplicate publish in mode single
                    if (txns.size() == 1) {
                        auto res = tablet_mgr->get_tablet_metadata(tablet_info.get_tablet_id_in_metadata(), new_version,
                                                                   true, txns.back().gtid());
                        if (!res.ok() && res.status().is_not_found()) {
                            if (!txns[i].force_publish()) {
                                return txn_log_st.status();
                            } else {
                                ignore_txn_log = true;
                            }
                        } else if (res.ok()) {
                            return res;
                        } else {
                            return txn_log_st.status();
                        }
                    }

                    // 2. when converting from single publish to batch for txn log has been deleted,
                    // for example:
                    // the current mode of publish is single,
                    // txn2 has been published successfully and visible version in FE is updated to 2,
                    // then txn3 is published successfully in BE and the txn_log of txn3 has been deleted, but FE do not get the response for some reason,
                    // turn the mode of publish to batch,
                    // txn3 ,txn4, txn5 will be published in one publish batch task, so txn3 should be skipped just apply txn_log of txn4 and txn5.
                    auto missig_txn_log_meta = tablet_mgr->get_tablet_metadata(tablet_info.get_tablet_id_in_metadata(),
                                                                               base_version + 1, true, txns[0].gtid());
                    if (missig_txn_log_meta.status().is_not_found()) {
                        if (txns[i].force_publish()) {
                            // can not change `base_metadata` below, just use old one
                            ignore_txn_log = true;
                        } else {
                            LOG(WARNING) << "txn_log of txn: " << txns[i].txn_id()
                                         << " not found, and can not find the tablet_meta";
                            return Status::InternalError("Both txn_log and corresponding tablet_meta missing");
                        }
                    } else if (!missig_txn_log_meta.status().ok()) {
                        LOG(WARNING) << "txn_log of txn: " << txns[i].txn_id()
                                     << " not found, find the tablet_meta error: "
                                     << missig_txn_log_meta.status().to_string();
                        return new_version_metadata_or_error(missig_txn_log_meta.status());
                    } else {
                        base_metadata = std::move(missig_txn_log_meta).value();
                        // Keep base_version in sync with base_metadata.
                        base_version = base_metadata->version();
                        continue;
                    }
                } else if (txns[i].force_publish()) {
                    ignore_txn_log = true;
                } else {
                    return new_version_metadata_or_error(txn_log_st.status());
                }
            } // close: if (txn_log_st.status().is_not_found())
        }     // close: else (admin force-skip vs normal path)

        if (!txn_log_st.ok() && !ignore_txn_log) {
            LOG(WARNING) << "Fail to get txn log: " << txn_log_st.status() << " tablet_info=" << tablet_info
                         << " txn=" << txns[i].DebugString();
            return txn_log_st.status();
        }

        if (log_applier == nullptr) {
            // init log_applier
            DCHECK_EQ(base_version, base_metadata->version());
            new_metadata = std::make_shared<TabletMetadataPB>(*base_metadata);
            bool rebuild_pindex = txns[i].rebuild_pindex();
            if (!rebuild_pindex && tablet_mgr->primary_key_mgr() != nullptr &&
                tablet_mgr->primary_key_mgr()->take_pk_index_rebuild_request(tablet_info.get_tablet_id_in_metadata(),
                                                                             base_version)) {
                rebuild_pindex = true;
                *auto_rebuild_base_version = base_version;
            }
            // base_metadata goes along so that a primary key publish takes the base version's delete vectors
            // from it -- for the old segments it deletes rows from and for an index it rebuilds -- rather than
            // reading that version back from storage.
            log_applier = new_txn_log_applier(Tablet(tablet_mgr, tablet_info.get_tablet_id_in_metadata()), new_metadata,
                                              new_version, rebuild_pindex, skip_write_tablet_metadata, base_metadata);

            if (new_metadata->compaction_inputs_size() > 0) {
                new_metadata->mutable_compaction_inputs()->Clear();
            }

            if (new_metadata->orphan_files_size() > 0) {
                new_metadata->mutable_orphan_files()->Clear();
            }

            // force update prev_garbage_version at most config::lake_max_garbage_version_distance,
            // prevent prev_garbage_version from not being updated for a long time and affecting tablet meta vacuum
            if (base_metadata->compaction_inputs_size() > 0 || base_metadata->orphan_files_size() > 0 ||
                base_metadata->version() - base_metadata->prev_garbage_version() >=
                        config::lake_max_garbage_version_distance) {
                new_metadata->set_prev_garbage_version(base_metadata->version());
            }

            new_metadata->set_commit_time(commit_time);
            new_metadata->set_gtid(gtid);

            auto init_st = log_applier->init();
            if (!init_st.ok()) {
                if (init_st.is_already_exist()) {
                    return new_version_metadata_or_error(init_st);
                } else {
                    return init_st;
                }
            }
        }

        // txn log ignored: either (a) txnlog not found + compaction force_publish,
        // (b) admin-issued no-op publish (no_op_publish=true). Either way, advance
        // version without applying any changes from this txn.
        if (ignore_txn_log) {
            LOG(INFO) << "txn_log of txn: " << txns[i].txn_id() << " for tablet: " << tablet_info
                      << " ignored (force_publish=" << txns[i].force_publish()
                      << " no_op_publish=" << txns[i].no_op_publish() << ")";
            log_applier->observe_no_op_apply(); // record no rowset changes for this txn
            continue;
        }

        auto& txn_logs_vector = txn_log_st.value();
        const auto& tablet_ids_in_txn_logs = tablet_info.get_tablet_ids_in_txn_logs();
        for (size_t j = 0; j < tablet_ids_in_txn_logs.size(); ++j) {
            auto tablet_id_in_txn_log = tablet_ids_in_txn_logs[j];
            auto& txn_logs = txn_logs_vector[j];
            for (auto& txn_log : txn_logs) {
                TRACE_COUNTER_SCOPE_LATENCY_US("convert_txn_log_us");
                ASSIGN_OR_RETURN(auto converted_txn_log, convert_txn_log(txn_log, base_metadata, tablet_info));
                txn_log = std::move(converted_txn_log);
            }
            // multi statement transaction
            if (txns[i].load_ids_size() > 0) {
                VLOG(2) << "[publish_version] applying multi-stmt txn txn_id=" << txns[i].txn_id()
                        << " load_ids_size=" << txns[i].load_ids_size();
                auto st = log_applier->apply(txn_logs);
                if (!st.ok()) {
                    LOG(WARNING) << "Fail to apply txn log : " << st << " tablet_info=" << tablet_info
                                 << " txn=" << txns[i].DebugString();
                    request_pk_index_rebuild_if_stale(tablet_mgr, *base_metadata, base_version, st);
                    return st;
                }
                for (const auto& load_id : txns[i].load_ids()) {
                    auto tablet_log_path =
                            tablet_mgr->txn_log_location(tablet_id_in_txn_log, txns[i].txn_id(), load_id);
                    if (tablet_info.can_delete_txn_log()) {
                        // Never delete the statement logs here, not even when this transaction is published
                        // alone and its metadata is written: vacuum deletes them by txn id once the transaction
                        // is visible. Unlike a single txn log, which is there or not, the statements' logs are
                        // several files, and load_txn_log() cannot tell one that is gone from a statement that
                        // did not load the tablet. Deleting them here could leave only some: the delete is
                        // asynchronous and not atomic, and a PUT that object storage applies late brings a log
                        // back. A publish that FE sends again and that does not find the version already
                        // written -- on another node, or as a batch that ends at a later version -- would then
                        // apply those statements alone and write a version without the rows of the others. A
                        // batch needs the logs for its retry as well: it writes the metadata of its last
                        // version only.
                        tablet_mgr->metacache()->erase(MetacacheKey::txn_log(tablet_log_path));
                    }
                }
                continue;
            }

            DCHECK_EQ(txn_logs.size(), 1);

            auto& txn_log = txn_logs[0];
            if (txn_log->has_op_schema_change()) {
                alter_version = txn_log->op_schema_change().alter_version();
            }

            auto st = log_applier->apply(*txn_log);
            if (!st.ok()) {
                LOG(WARNING) << "Fail to apply txn log : " << st << " tablet_info=" << tablet_info
                             << " txn=" << txns[i].DebugString();
                request_pk_index_rebuild_if_stale(tablet_mgr, *base_metadata, base_version, st);
                return st;
            }

            if (tablet_info.can_delete_txn_log()) {
                auto tablet_log_path = tablet_mgr->txn_log_location(tablet_id_in_txn_log, txns[i].txn_id());
                if (txns.size() == 1 && !txns[i].combined_txn_log() && !skip_write_tablet_metadata) {
                    files_to_delete.emplace_back(tablet_log_path);
                }

                tablet_mgr->metacache()->erase(MetacacheKey::txn_log(tablet_log_path));
            }

            // Clear remote snapshot and slog for replication txn
            if (txn_log->has_op_replication()) {
                clear_remote_snapshot_async(tablet_mgr, tablet_id_in_txn_log, txns[i].txn_id(), &files_to_delete);
            }
        }
    }

    // Apply vtxn logs for schema change
    // Should firstly apply schema change txn log, then apply txn version logs,
    // because the rowsets in txn log are older.
    if (alter_version != -1 && alter_version + 1 < new_version) {
        DCHECK(base_version == 1 && txns.size() == 1);
        // Set once a missing version log made this publish look for new_version, which only it can write.
        bool new_version_checked = false;
        for (int64_t v = alter_version + 1; v < new_version; ++v) {
            for (auto tablet_id_in_txn_log : tablet_info.get_tablet_ids_in_txn_logs()) {
                auto vlog_path = tablet_mgr->txn_vlog_location(tablet_id_in_txn_log, v);
                auto txn_vlog_or = tablet_mgr->get_txn_vlog(vlog_path, false);
                if (txn_vlog_or.status().is_not_found() && !new_version_checked) {
                    // As before statement groups: a publish that already finished returns its metadata.
                    auto finished = new_version_metadata_or_error(txn_vlog_or.status());
                    if (finished.ok()) {
                        return finished;
                    }
                    new_version_checked = true;
                }
                // The legacy file, or the statement group a multi-statement transaction stored instead. Neither is
                // rewritten in the other format, so the read may be served from the caches.
                auto txn_vlogs_or =
                        tablet_mgr->resolve_txn_vlog(tablet_id_in_txn_log, v, std::move(txn_vlog_or), &vlog_path);
                if (txn_vlogs_or.status().is_not_found()) {
                    return txn_vlogs_or.status();
                }

                if (!txn_vlogs_or.ok()) {
                    LOG(WARNING) << "Fail to get " << vlog_path << ": " << txn_vlogs_or.status();
                    return txn_vlogs_or.status();
                }

                TxnLogVector txn_vlogs;
                txn_vlogs.reserve(txn_vlogs_or->size());
                for (const auto& log : txn_vlogs_or.value()) {
                    ASSIGN_OR_RETURN(auto converted, convert_txn_log(log, base_metadata, tablet_info));
                    txn_vlogs.emplace_back(std::move(converted));
                }
                // Preserve each statement's write schema and local segment/delete positions. The
                // batch applier remaps them into one rowset only after applying them in SQL order.
                auto st =
                        txn_vlogs.size() == 1 ? log_applier->apply(*txn_vlogs.front()) : log_applier->apply(txn_vlogs);
                if (!st.ok()) {
                    LOG(WARNING) << "Fail to apply " << vlog_path << ": " << st;
                    return st;
                }

                if (tablet_info.can_delete_txn_log()) {
                    if (!skip_write_tablet_metadata) {
                        // CAN NOT delete txn log immediately, let vacuum do the work
                        // because tablet meta may not be written successfully, and may need to reapply the txn log.
                        files_to_delete.emplace_back(vlog_path);
                    }

                    tablet_mgr->metacache()->erase(MetacacheKey::txn_log(vlog_path));
                }
            }
        }
    }

    // Apply max(prev_bv, fe_bv) for async vector index build
    if (fe_built_version > 0 || new_metadata->has_vector_index_built_version()) {
        int64_t prev_bv =
                new_metadata->has_vector_index_built_version() ? new_metadata->vector_index_built_version() : 0;
        new_metadata->set_vector_index_built_version(std::max(prev_bv, fe_built_version));
    }

    // Save new metadata. finish() commits the primary index and writes the new
    // tablet metadata (and delvecs) to object storage; that metadata write is not
    // covered by the apply counters, so time the whole step here.
    {
        TRACE_COUNTER_SCOPE_LATENCY_US("apply_finish_latency_us");
        RETURN_IF_ERROR(log_applier->finish());
    }
    if (skip_write_tablet_metadata) {
        tablet_mgr->cache_bundled_metadata_partition_marker(tablet_info.get_tablet_id_in_metadata());
    }

    delete_files_async(std::move(files_to_delete));

    FAIL_POINT_TRIGGER_EXECUTE(lake_publish_tablet_delay_past_timeout,
                               { std::this_thread::sleep_for(std::chrono::seconds(15)); });
    return new_metadata;
}

StatusOr<TabletMetadataPtr> publish_version(TabletManager* tablet_mgr, const PublishTabletInfo& tablet_info,
                                            int64_t base_version, int64_t new_version, std::span<const TxnInfoPB> txns,
                                            bool skip_write_tablet_metadata, int64_t fe_built_version,
                                            InitialMetadataOrder base_version_order, bool is_retry_publish) {
    // What a publish reads -- tablet metadata, txn logs, delete files, primary key indexes, the rows a partial update
    // completes -- is the remote I/O of a load, one flow per transaction whatever tablets it publishes. A batch reads as
    // its first transaction, except in the steps of one transaction (see do_publish_version).
    ScopedRemoteReadContext remote_read_scope(RemoteReadContext::for_load(txns.empty() ? 0 : txns[0].txn_id()));
    int64_t auto_rebuild_base_version = -1;
    auto res = do_publish_version(tablet_mgr, tablet_info, base_version, new_version, txns, skip_write_tablet_metadata,
                                  fe_built_version, base_version_order, is_retry_publish, &auto_rebuild_base_version);
    if (auto_rebuild_base_version >= 0) {
        tablet_mgr->primary_key_mgr()->end_pk_index_rebuild(tablet_info.get_tablet_id_in_metadata(),
                                                            auto_rebuild_base_version, res.status());
    }
    // A primary key publish fails with MemoryLimitExceeded when it runs past the update memory limit. Its failed
    // applier has already dropped this tablet's index from the cache; shrink the indexes other tablets keep so
    // that the retry has memory to load into. Any other publish only checks the urgent level: the background
    // evict thread does the regular trimming to primary_key_index_memory_high_percent, and this is the backstop
    // for when the cache grows past the urgent level before that thread runs. Like that thread, it is part of
    // the automatic eviction that enable_auto_evict_update_cache turns off.
    if (res.status().is_mem_limit_exceeded()) {
        tablet_mgr->primary_key_mgr()->evict_cache(config::primary_key_index_memory_middle_percent);
    } else if (config::enable_auto_evict_update_cache) {
        tablet_mgr->primary_key_mgr()->evict_cache(config::primary_key_index_memory_urgent_percent);
    }
    return res;
}

Status publish_log_version(TabletManager* tablet_mgr, int64_t tablet_id, std::span<const TxnInfoPB> txn_infos,
                           const int64_t* log_versions) {
    auto files_to_delete = std::vector<std::string>{};
    for (int i = 0; i < txn_infos.size(); i++) {
        // Like publish_version: the reads of a transaction are a load flow of their own.
        ScopedRemoteReadContext remote_read_scope(RemoteReadContext::for_load(txn_infos[i].txn_id()));
        if (txn_infos[i].load_ids_size() > 0) {
            // Multi-statement transaction: each statement writes its own .log file at the
            // 4-segment path that encodes load_id. Read every per-load_id .log via
            // load_txn_log (which already understands this layout). The writer flag selects
            // ordered statement groups after the reader-first rollout, or the legacy merge.
            //
            // Without this branch, publish_log_version would fall back to the 2-segment
            // path and fail with NotFound during schema change, leaving the txn stuck in
            // COMMITTED and blocking the alter at FINISHED_REWRITING (see RCA: schema
            // change deadlock on publish_log_version load_ids).
            auto txn_id = txn_infos[i].txn_id();
            auto log_version = log_versions[i];
            auto expected_count = txn_infos[i].load_ids_size();
            // Stage every per-load_id source .log for async deletion. publish_version() leaves the statement
            // logs of a normal tablet to vacuum, because a retry there cannot tell that some were deleted. Here
            // it can: the version log is written before any source is deleted, and a retry that finds fewer
            // sources than load ids looks that log up before it uses them.
            auto stage_source_logs = [&]() {
                for (const auto& load_id : txn_infos[i].load_ids()) {
                    auto source_path = tablet_mgr->txn_log_location(tablet_id, txn_id, load_id);
                    files_to_delete.emplace_back(source_path);
                    tablet_mgr->metacache()->erase(MetacacheKey::txn_log(source_path));
                }
            };
            // FE sends the load ids of every statement of the transaction, but a statement writes txn logs only
            // for the tablets it loads (see load_txn_log): one that loaded another table or partition has no log
            // here. A materialized log therefore holds the statements that logged this tablet in request order,
            // possibly a strict subset of load_ids, and a statement it omits must not have a log here either.
            auto validate_existing_group = [&](const TxnLogVector& existing) -> Status {
                auto mismatch = [&](size_t k) {
                    return Status::Corruption(fmt::format(
                            "txn vlog group statement {} does not match publish request for tablet {} txn {}", k,
                            tablet_id, txn_id));
                };
                std::vector<bool> named(expected_count, false);
                int next = 0;
                for (size_t k = 0; k < existing.size(); ++k) {
                    const auto& log = existing[k];
                    if (log->tablet_id() != tablet_id || log->txn_id() != txn_id || !log->has_load_id()) {
                        return mismatch(k);
                    }
                    while (next < expected_count && (txn_infos[i].load_ids(next).hi() != log->load_id().hi() ||
                                                     txn_infos[i].load_ids(next).lo() != log->load_id().lo())) {
                        ++next;
                    }
                    if (next == expected_count) {
                        return mismatch(k);
                    }
                    named[next++] = true;
                }
                for (int k = 0; k < expected_count; ++k) {
                    if (named[k]) continue;
                    auto source = tablet_mgr->txn_log_location(tablet_id, txn_id, txn_infos[i].load_ids(k));
                    ASSIGN_OR_RETURN(auto fs, FileSystemFactory::CreateSharedFromString(source));
                    auto st = fs->path_exists(source);
                    if (st.ok()) {
                        // Reusing the log and deleting the sources would drop this statement.
                        return Status::Corruption(
                                fmt::format("txn vlog of tablet {} txn {} omits statement {}, which has a txn log",
                                            tablet_id, txn_id, k));
                    }
                    if (!st.is_not_found()) return st;
                }
                return Status::OK();
            };
            auto txn_logs_or = load_txn_log(tablet_mgr, {tablet_id}, txn_infos[i]);
            // NotFound means this tablet has no per-load_id file left; the shortfall below handles it.
            if (!txn_logs_or.ok() && !txn_logs_or.status().is_not_found()) {
                return txn_logs_or.status();
            }
            TxnLogVector txn_logs;
            if (txn_logs_or.ok()) {
                txn_logs = std::move(txn_logs_or.value()[0]);
            }

            if (static_cast<int>(txn_logs.size()) < expected_count) {
                // load_txn_log skips per-load_id files that are NotFound. A shortfall means either
                // statements that did not load this tablet, or an idempotent retry whose sources were
                // (partly) deleted after the target .vlog had been written. Look the target up as replay
                // reads it, legacy file first, and strictly decode it before accepting a retry or deleting
                // any remaining source. Complete-source retries skip this and rewrite the target below.
                auto existing = tablet_mgr->get_txn_vlog_group(tablet_id, log_version);
                if (existing.ok()) {
                    if (existing->size() > 1 || existing->front()->has_load_id()) {
                        // A merged legacy target clears load_id; a remaining statement cannot stand
                        // in for a multi-statement request merely because its tablet and txn match.
                        RETURN_IF_ERROR(validate_existing_group(*existing));
                    } else if (existing->front()->tablet_id() != tablet_id || existing->front()->txn_id() != txn_id) {
                        return Status::Corruption(fmt::format(
                                "txn vlog does not match publish request for tablet {} txn {}", tablet_id, txn_id));
                    }
                    stage_source_logs();
                    continue;
                }
                if (!existing.status().is_not_found()) return existing.status();
                // Without a target no source has been consumed: sources are deleted only after the target is
                // written, and vacuum keeps the txn logs of a transaction until it is visible. The logs found are
                // all this tablet has, so materialize them below, as publish_version applies them on a normal
                // tablet. Without any there is nothing to publish.
                if (txn_logs.empty()) {
                    return Status::NotFound(fmt::format(
                            "incomplete per-load_id txn logs for tablet {} txn {}: loaded {} of {} expected", tablet_id,
                            txn_id, txn_logs.size(), expected_count));
                }
                LOG(INFO) << "Materialize " << txn_logs.size() << " of " << expected_count << " statements of txn "
                          << txn_id << " into the version " << log_version << " log of tablet " << tablet_id
                          << ": the other statements have no txn log for this tablet";
            }

            // Write the configured format without looking for a target of the other one. Both formats can
            // exist only when a retry that still has every source straddles a writer-flag change. Replay then
            // takes the legacy file: the log just written after a switch to legacy, the earlier one after a
            // switch to groups. Either way the group goes unused and stays until the tablet is dropped.
            if (config::lake_enable_txn_vlog_group) {
                // A DELETE can carry a PK-only partial schema while a later INSERT carries full
                // rows. Keep each statement's schema and local segment/delete positions intact.
                RETURN_IF_ERROR(tablet_mgr->put_txn_vlog_group(txn_logs, log_version));
            } else {
                // Preserve the baseline writer until operators enable group emission after all
                // readers are deployed. The original metadata/delete-order bug remains here.
                auto merged = std::make_shared<TxnLogPB>(*txn_logs[0]);
                // The materialized .vlog spans every per-load_id source log, so the
                // single load_id field carried over from the first source no longer applies.
                merged->clear_load_id();
                if (txn_logs.size() > 1) {
                    // MergeFrom appends repeated fields (segment_metas, dels_meta, ...)
                    // and recursively merges optional message fields, which is what we want
                    // for the per-segment lists. But it overwrites scalar accumulators with
                    // the last source's value, so sum num_rows / data_size / num_dels back
                    // up afterwards to reflect the full transaction.
                    for (size_t k = 1; k < txn_logs.size(); ++k) {
                        merged->MergeFrom(*txn_logs[k]);
                    }
                    merged->clear_load_id();
                    // MergeFrom concatenated each source log's del_op_offsets, but those offsets are in
                    // per-statement-local segment space and this path (unlike batch_apply_opwrite) does not
                    // re-index the merged segment_metas into a global order -- so a later statement's delete
                    // would map onto an earlier statement's segment. Drop them so the merged log uniformly
                    // falls back to the legacy "delete after all segments" ordering. This retains
                    // the old write semantics while group-format emission is disabled for rollout.
                    // TODO: to also preserve intra-transaction upsert/delete order for multi-statement /
                    // merge-commit txns snapshotted through publish_log_version, re-index the merged
                    // segment_metas to a global order here and rebase del_op_offsets to match (as
                    // MetaFileBuilder::add_rowset does via assigned_segment_idx) instead of dropping them.
                    if (merged->has_op_write()) {
                        merged->mutable_op_write()->clear_del_op_offsets();
                    }
                    if (merged->has_op_write() && merged->op_write().has_rowset()) {
                        auto* rowset = merged->mutable_op_write()->mutable_rowset();
                        int64_t num_rows = 0;
                        int64_t data_size = 0;
                        int64_t num_dels = 0;
                        for (const auto& log : txn_logs) {
                            if (log->has_op_write() && log->op_write().has_rowset()) {
                                const auto& src = log->op_write().rowset();
                                num_rows += src.num_rows();
                                data_size += src.data_size();
                                num_dels += src.num_dels();
                            }
                        }
                        rowset->set_num_rows(num_rows);
                        rowset->set_data_size(data_size);
                        rowset->set_num_dels(num_dels);
                        rowset->set_overlapped(rowset->segment_metas_size() > 1);
                        // MergeFrom above overwrote the combined rowset's uid with the last source's;
                        // restore the first log's identity by re-reading txn_logs.front() (MergeFrom
                        // never mutates the sources) so it stays stable across cross-published children.
                        tablet_reshard_helper::inherit_or_set_uid(rowset, txn_logs.front()->op_write().rowset());
                    }
                }

                RETURN_IF_ERROR(tablet_mgr->put_txn_vlog(merged, log_version));
            }
            stage_source_logs();
        } else if (!txn_infos[i].combined_txn_log()) {
            auto txn_id = txn_infos[i].txn_id();
            auto log_version = log_versions[i];
            auto txn_log_path = tablet_mgr->txn_log_location(tablet_id, txn_id);
            auto txn_vlog_path = tablet_mgr->txn_vlog_location(tablet_id, log_version);
            // TODO: use rename() API if supported by the underlying filesystem.
            auto st = fs::copy_file(txn_log_path, txn_vlog_path).status();
            if (st.is_not_found()) {
                ASSIGN_OR_RETURN(auto fs, FileSystemFactory::CreateSharedFromString(txn_vlog_path));
                auto check_st = fs->path_exists(txn_vlog_path);
                if (check_st.ok()) {
                    continue;
                } else {
                    LOG_IF(WARNING, !check_st.is_not_found())
                            << "Fail to check the existance of " << txn_vlog_path << ": " << check_st;
                    return st;
                }
            } else if (!st.ok()) {
                return st;
            } else {
                files_to_delete.emplace_back(txn_log_path);
                tablet_mgr->metacache()->erase(MetacacheKey::txn_log(txn_log_path));
            }
        } else {
            ASSIGN_OR_RETURN(auto txn_logs, load_txn_log(tablet_mgr, {tablet_id}, txn_infos[i]));
            auto log_version = log_versions[i];
            RETURN_IF_ERROR(tablet_mgr->put_txn_vlog(txn_logs[0][0], log_version));
        }
    }
    delete_files_async(std::move(files_to_delete));
    return Status::OK();
}

void collect_files_in_log(TabletManager* tablet_mgr, const TxnLog& txn_log, std::vector<std::string>* files_to_delete) {
    auto tablet_id = txn_log.tablet_id();

    // Helper to collect .vi files tracked in a rowset's segment_metas
    auto collect_vi_files = [&](const RowsetMetadataPB& rowset) {
        for (const auto& segment_meta : rowset.segment_metas()) {
            for (int64_t vi_id : segment_meta.vector_index_ids()) {
                auto vi_name = gen_vector_index_filename_for_segment(segment_meta, vi_id);
                files_to_delete->emplace_back(tablet_mgr->segment_location(tablet_id, vi_name));
            }
        }
    };

    if (txn_log.has_op_write()) {
        for (const auto& segment_meta : txn_log.op_write().rowset().segment_metas()) {
            files_to_delete->emplace_back(tablet_mgr->segment_location(tablet_id, segment_meta.filename()));
        }
        for (const auto& del_meta : txn_log.op_write().dels_meta()) {
            files_to_delete->emplace_back(tablet_mgr->del_location(tablet_id, del_meta.name()));
        }
        // pre-built persistent index sstables, one per segment (empty name = segment had no sstable)
        for (const auto& sst : txn_log.op_write().ssts()) {
            if (!sst.name().empty()) {
                files_to_delete->emplace_back(tablet_mgr->sst_location(tablet_id, sst.name()));
            }
        }
        // pre-built tombstone sstables (empty name = del file had no sstable)
        for (const auto& del_sst : txn_log.op_write().del_ssts()) {
            if (!del_sst.name().empty()) {
                files_to_delete->emplace_back(tablet_mgr->sst_location(tablet_id, del_sst.name()));
            }
        }
        collect_vi_files(txn_log.op_write().rowset());
    }
    if (txn_log.has_op_compaction()) {
        // only delete actual new segments
        size_t new_segment_offset = txn_log.op_compaction().new_segment_offset();
        size_t new_segment_count = txn_log.op_compaction().new_segment_count();
        const auto& output_rowset = txn_log.op_compaction().output_rowset();
        const auto& segment_metas = output_rowset.segment_metas();
        for (size_t idx = new_segment_offset, cnt = 0; idx < segment_metas.size() && cnt < new_segment_count;
             ++idx, ++cnt) {
            const auto& segment_name = segment_metas[idx].filename();
            files_to_delete->emplace_back(tablet_mgr->segment_location(tablet_id, segment_name));
            // Delete .vi files for this new segment, named by its recorded owner tablet id.
            for (int64_t vi_id : segment_metas[idx].vector_index_ids()) {
                auto vi_name = gen_vector_index_filename_for_segment(segment_metas[idx], vi_id);
                files_to_delete->emplace_back(tablet_mgr->segment_location(tablet_id, vi_name));
            }
        }
        // pre-built persistent index sstables of the new segments
        for (const auto& sst : txn_log.op_compaction().ssts()) {
            if (!sst.name().empty()) {
                files_to_delete->emplace_back(tablet_mgr->sst_location(tablet_id, sst.name()));
            }
        }
    }
    if (txn_log.has_op_schema_change() && !txn_log.op_schema_change().linked_segment()) {
        for (const auto& rowset : txn_log.op_schema_change().rowsets()) {
            for (const auto& segment_meta : rowset.segment_metas()) {
                files_to_delete->emplace_back(tablet_mgr->segment_location(tablet_id, segment_meta.filename()));
            }
            collect_vi_files(rowset);
        }
    }
    if (txn_log.has_op_replication()) {
        for (const auto& op_write : txn_log.op_replication().op_writes()) {
            for (const auto& segment_meta : op_write.rowset().segment_metas()) {
                files_to_delete->emplace_back(tablet_mgr->segment_location(tablet_id, segment_meta.filename()));
            }
            for (const auto& del_meta : op_write.dels_meta()) {
                files_to_delete->emplace_back(tablet_mgr->del_location(tablet_id, del_meta.name()));
            }
            for (const auto& sst : op_write.ssts()) {
                if (!sst.name().empty()) {
                    files_to_delete->emplace_back(tablet_mgr->sst_location(tablet_id, sst.name()));
                }
            }
            for (const auto& del_sst : op_write.del_ssts()) {
                if (!del_sst.name().empty()) {
                    files_to_delete->emplace_back(tablet_mgr->sst_location(tablet_id, del_sst.name()));
                }
            }
            collect_vi_files(op_write.rowset());
        }
    }
    if (txn_log.has_op_add_index()) {
        // The .idx files the ADD INDEX fast path wrote. Until publish nothing but this log references them, and
        // full vacuum (off by default) is the only other path that would reclaim them. A file marked shared is
        // referenced by other tablets as well and is not this tablet's to delete. Only .idx names are files:
        // index_file may also name a GIN directory.
        for (const auto& segment_entry : txn_log.op_add_index().segment_entries()) {
            const auto& entry = segment_entry.entry();
            if (!entry.shared_file() && is_idx(entry.index_file())) {
                files_to_delete->emplace_back(tablet_mgr->segment_location(tablet_id, entry.index_file()));
            }
        }
    }

    // Multi-statement transactions cache the .log under the 4-segment key; use the
    // same path here so the cache entry actually drops.
    if (txn_log.has_load_id()) {
        tablet_mgr->metacache()->erase(
                MetacacheKey::txn_log(tablet_mgr->txn_log_location(tablet_id, txn_log.txn_id(), txn_log.load_id())));
    } else {
        tablet_mgr->metacache()->erase(
                MetacacheKey::txn_log(tablet_mgr->txn_log_location(tablet_id, txn_log.txn_id())));
    }
    tablet_mgr->primary_key_mgr()->try_remove_cache(tablet_id, txn_log.txn_id());
}

void abort_txn(TabletManager* tablet_mgr, int64_t tablet_id, std::span<const TxnInfoPB> txns) {
    TEST_SYNC_POINT("transactions::abort_txn:enter");
    std::vector<std::string> files_to_delete;
    for (size_t i = 0, sz = txns.size(); i < sz; ++i) {
        auto txn_id = txns[i].txn_id();
        auto txn_type = txns[i].txn_type();

        // Clear remote snapshot and slog for replication txn
        if (txn_type == TxnTypePB::TXN_REPLICATION) {
            clear_remote_snapshot_async(tablet_mgr, tablet_id, txn_id, &files_to_delete);
        }

        if (txns[i].load_ids_size() > 0) {
            // Multi-statement transaction: each statement's .log lives at the
            // 4-segment load_id path. Walking only the 2-segment path here would
            // silently leak per-statement .log files plus every segment / del they
            // reference, mirroring the shape of the publish_log_version bug.
            for (const auto& load_id : txns[i].load_ids()) {
                auto log_path = tablet_mgr->txn_log_location(tablet_id, txn_id, load_id);
                auto txn_log_or = tablet_mgr->get_txn_log(log_path, false);
                if (!txn_log_or.ok()) {
                    LOG_IF(WARNING, !txn_log_or.status().is_not_found())
                            << "Fail to get txn log " << log_path << ": " << txn_log_or.status();
                    continue;
                }
                TxnLogPtr txn_log = std::move(txn_log_or).value();
                collect_files_in_log(tablet_mgr, *txn_log, &files_to_delete);
                files_to_delete.emplace_back(log_path);
            }
        } else if (!txns[i].combined_txn_log()) {
            auto log_path = tablet_mgr->txn_log_location(tablet_id, txn_id);
            auto txn_log_or = tablet_mgr->get_txn_log(log_path, false);
            if (!txn_log_or.ok()) {
                LOG_IF(WARNING, !txn_log_or.status().is_not_found())
                        << "Fail to get txn log " << log_path << ": " << txn_log_or.status();
                continue;
            }

            TxnLogPtr txn_log = std::move(txn_log_or).value();
            collect_files_in_log(tablet_mgr, *txn_log, &files_to_delete);
            files_to_delete.emplace_back(log_path);
        } else {
            auto combined_log_path = tablet_mgr->combined_txn_log_location(tablet_id, txn_id);
            auto combined_log_or = tablet_mgr->get_combined_txn_log(combined_log_path, false);
            if (!combined_log_or.ok()) {
                LOG_IF(WARNING, !combined_log_or.status().is_not_found())
                        << "Fail to get txn log " << combined_log_path << ": " << combined_log_or.status();
                continue;
            }
            for (const auto& log : combined_log_or.value()->txn_logs()) {
                collect_files_in_log(tablet_mgr, log, &files_to_delete);
            }
            files_to_delete.emplace_back(combined_log_path);
        }
    }

    delete_files_async(std::move(files_to_delete));
}

} // namespace starrocks::lake
