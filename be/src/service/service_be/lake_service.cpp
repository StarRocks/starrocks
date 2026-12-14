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
#include <bthread/condition_variable.h>
#include <bthread/mutex.h>
#include <butil/time.h> // NOLINT

#include <set>

#include "agent/agent_server.h"
#include "base/brpc/brpc.h"
#include "base/concurrency/countdown_latch.h"
#include "base/debug/trace.h"
#include "base/failpoint/fail_point.h"
#include "base/testutil/sync_point.h"
#include "base/time/time.h"
#include "base/utility/defer_op.h"
#include "common/brpc/brpc_stub_cache.h"
#include "common/config_lake_fwd.h"
#include "common/config_vector_index_fwd.h"
#include "common/status.h"
#include "common/system/cpu_info.h"
#include "common/thread/thread.h"
#include "common/thread/threadpool.h"
#include "data_workflows/load/tablet_writer/load_channel_mgr.h"
#include "data_workflows/snapshot/lake_snapshot_loader.h"
#include "exec/exec_env.h"
#include "fs/fs_factory.h"
#include "fs/fs_util.h"
#include "gen_cpp/tablet_schema.pb.h"
#include "gutil/strings/join.h"
#include "storage/lake/combined_txn_log_writer.h"
#include "storage/lake/compaction_policy.h"
#include "storage/lake/compaction_scheduler.h"
#include "storage/lake/compaction_task.h"
#include "storage/lake/lake_proto_normalizer.h"
#include "storage/lake/local_pk_index_manager.h"
#include "storage/lake/metacache.h"
#include "storage/lake/options.h"
#include "storage/lake/primary_key_manager.h"
#include "storage/lake/tablet.h"
#include "storage/lake/tablet_metadata.h"
#include "storage/lake/tablet_reshard.h"
#include "storage/lake/tablet_reshard_helper.h"
#include "storage/lake/tablet_virtual_merge.h"
#include "storage/lake/transactions.h"
#include "storage/lake/vacuum.h"
#include "storage/lake/vacuum_full.h"
#include "storage/lake/vector_index_build_task.h"
#include "storage/storage_env.h"
#include "storage/tablet_index.h"

namespace starrocks {

namespace {
ThreadPool* get_thread_pool(ExecEnv* env, TTaskType::type type) {
    auto agent = env ? env->agent_server() : nullptr;
    return agent ? agent->get_thread_pool(type) : nullptr;
}

ThreadPool* publish_version_thread_pool(ExecEnv* env) {
    return get_thread_pool(env, TTaskType::PUBLISH_VERSION);
}

ThreadPool* abort_txn_thread_pool(ExecEnv* env) {
    return get_thread_pool(env, TTaskType::MAKE_SNAPSHOT);
}

ThreadPool* delete_tablet_thread_pool(ExecEnv* env) {
    return get_thread_pool(env, TTaskType::CLONE);
}

ThreadPool* drop_table_thread_pool(ExecEnv* env) {
    return get_thread_pool(env, TTaskType::CLONE);
}

ThreadPool* vacuum_thread_pool(ExecEnv* env) {
    return get_thread_pool(env, TTaskType::RELEASE_SNAPSHOT);
}

ThreadPool* vector_index_build_thread_pool(ExecEnv* env) {
    return env ? env->lake_services().lake_vector_index_build_thread_pool : nullptr;
}

int get_num_publish_queued_tasks(void*) {
#ifndef BE_TEST
    auto tp = publish_version_thread_pool(ExecEnv::GetInstance());
    return tp ? tp->num_queued_tasks() : 0;
#else
    return 0;
#endif
}

int get_num_publish_active_tasks(void*) {
#ifndef BE_TEST
    auto tp = publish_version_thread_pool(ExecEnv::GetInstance());
    return tp ? tp->active_threads() : 0;
#else
    return 0;
#endif
}

int get_num_vacuum_queued_tasks(void*) {
#ifndef BE_TEST
    auto tp = vacuum_thread_pool(ExecEnv::GetInstance());
    return tp ? tp->num_queued_tasks() : 0;
#else
    return 0;
#endif
}

int get_num_vacuum_active_tasks(void*) {
#ifndef BE_TEST
    auto tp = vacuum_thread_pool(ExecEnv::GetInstance());
    return tp ? tp->active_threads() : 0;
#else
    return 0;
#endif
}

bvar::Adder<int64_t> g_publish_version_failed_tasks("lake_publish_version_failed_tasks");
bvar::LatencyRecorder g_publish_tablet_version_latency("lake_publish_tablet_version");
bvar::LatencyRecorder g_publish_tablet_version_queuing_latency("lake_publish_tablet_version_queuing");
bvar::PassiveStatus<int> g_publish_version_queued_tasks("lake_publish_version_queued_tasks",
                                                        get_num_publish_queued_tasks, nullptr);
bvar::PassiveStatus<int> g_publish_version_active_tasks("lake_publish_version_active_tasks",
                                                        get_num_publish_active_tasks, nullptr);
bvar::PassiveStatus<int> g_vacuum_queued_tasks("lake_vacuum_queued_tasks", get_num_vacuum_queued_tasks, nullptr);
bvar::PassiveStatus<int> g_vacuum_active_tasks("lake_vacuum_active_tasks", get_num_vacuum_active_tasks, nullptr);
// metrics for aggregate publish version & compaction
bvar::Adder<int64_t> g_aggregate_publish_version_failed_tasks("lake_aggregate_publish_version_failed_tasks");
bvar::Adder<int64_t> g_aggregate_publish_version_total_tasks("lake_aggregate_publish_version_total_tasks");
bvar::LatencyRecorder g_aggregate_publish_version_wait_resp_latency("lake_aggregate_publish_version_wait_resp");
bvar::LatencyRecorder g_aggregate_publish_version_write_meta_latency("lake_aggregate_publish_version_write_meta");
bvar::Adder<int64_t> g_aggregate_compaction_failed_tasks("lake_aggregate_compaction_failed_tasks");
bvar::Adder<int64_t> g_aggregate_compaction_total_tasks("lake_aggregate_compaction_total_tasks");
// partial_meta entries written to this node's local disk cache, see lake_enable_publish_partial_meta.
bvar::Adder<int64_t> g_publish_partial_meta_written("lake_publish_partial_meta_written");
// A tablet that finishes this long after its request arrived cannot have been waited for by the aggregator,
// whose deadline started before it sent the request. The margin absorbs timing error between the two.
constexpr int64_t kPartialMetaTimeoutMarginMs = 3000;
bvar::LatencyRecorder g_aggregate_compaction_wait_resp_latency("lake_aggregate_compaction_wait_resp");
bvar::LatencyRecorder g_aggregate_compaction_write_meta_latency("lake_aggregate_compaction_write_meta");

std::string txn_info_string(const TxnInfoPB& info) {
    return info.DebugString();
}

std::string publish_tablet_info_string(const lake::PublishTabletInfo& tablet_info) {
    std::stringstream ss;
    ss << tablet_info;
    return ss.str();
}

void add_failed_tablets(PublishVersionResponse* response, const ReshardingTabletInfoPB& resharding_tablet_info) {
    if (resharding_tablet_info.has_splitting_tablet_info()) {
        response->add_failed_tablets(resharding_tablet_info.splitting_tablet_info().old_tablet_id());
    } else if (resharding_tablet_info.has_merging_tablet_info()) {
        response->mutable_failed_tablets()->Add(resharding_tablet_info.merging_tablet_info().old_tablet_ids().begin(),
                                                resharding_tablet_info.merging_tablet_info().old_tablet_ids().end());
    } else if (resharding_tablet_info.has_identical_tablet_info()) {
        response->add_failed_tablets(resharding_tablet_info.identical_tablet_info().old_tablet_id());
    }
}

bool should_rebuild_pindex(const std::unordered_set<int64>& rebuild_pindex_tablets,
                           const lake::PublishTabletInfo& tablet_info) {
    if (rebuild_pindex_tablets.count(tablet_info.get_tablet_id_in_metadata()) > 0) {
        return true;
    }
    for (auto tablet_id_in_txn_log : tablet_info.get_tablet_ids_in_txn_logs()) {
        if (rebuild_pindex_tablets.count(tablet_id_in_txn_log) > 0) {
            return true;
        }
    }
    return false;
}

// Returns true if any VECTOR index has index_build_mode = "async".
bool is_async_vector_index_table(const TabletMetadataPB& metadata) {
    if (!metadata.has_schema()) return false;
    for (const auto& index_pb : metadata.schema().table_indices()) {
        if (!index_pb.has_index_type() || index_pb.index_type() != VECTOR) {
            continue;
        }
        TabletIndex parsed;
        if (!parsed.init_from_pb(index_pb).ok()) {
            continue;
        }
        auto it = parsed.common_properties().find("index_build_mode");
        if (it != parsed.common_properties().end() && it->second == "async") {
            return true;
        }
    }
    return false;
}

// Under file bundling a tablet's publish result reaches storage only inside the version's bundle, which the
// aggregator writes once every tablet of the partition succeeded. Keeps a copy in this node's local disk cache when
// it may never get there: the aggregator has stopped waiting for it, or the partition is being retried and the copy
// in the metacache may be evicted before the next attempt. A retry on this node reads it back. A retry writes the
// entry again even when it was answered from it, which also keeps it recently used in the cache.
void maybe_keep_partial_meta(lake::TabletManager* tablet_mgr, const PublishVersionRequest& request,
                             bool skip_write_tablet_metadata, int64_t start_monotonic_us, int64_t timeout_ms,
                             const TabletMetadataPtr& metadata) {
    if (!skip_write_tablet_metadata || !config::lake_enable_publish_partial_meta ||
        request.resharding_tablet_infos_size() > 0) {
        return;
    }
    if (!request.is_retry_publish() &&
        MonotonicMicros() - start_monotonic_us <= (timeout_ms + kPartialMetaTimeoutMarginMs) * 1000) {
        return;
    }
    auto st = tablet_mgr->put_partial_tablet_metadata(metadata);
    if (st.ok()) {
        g_publish_partial_meta_written << 1;
    } else if (!st.is_not_supported()) {
        // Best effort: the publish itself succeeded, a retry just re-applies.
        LOG(WARNING) << "Fail to write partial_meta of tablet " << metadata->id() << " version " << metadata->version()
                     << ": " << st;
    }
}

} // namespace

// Get txn_ids string from request (compatible with both new and old FE versions)
// New FE uses txn_infos field, old FE uses deprecated txn_ids field
std::string get_txn_ids_string(const PublishVersionRequest* request) {
    if (request->txn_infos_size() > 0) {
        std::vector<int64_t> ids;
        ids.reserve(request->txn_infos_size());
        for (const auto& info : request->txn_infos()) {
            ids.push_back(info.txn_id());
        }
        return JoinInts(ids, ",");
    } else {
        return JoinInts(request->txn_ids(), ",");
    }
}

using BThreadCountDownLatch = GenericCountDownLatch<bthread::Mutex, bthread::ConditionVariable>;

<<<<<<< HEAD
=======
namespace {

bool has_no_op_publish(const PublishVersionRequest& request) {
    return std::any_of(request.txn_infos().begin(), request.txn_infos().end(),
                       [](const TxnInfoPB& txn_info) { return txn_info.no_op_publish(); });
}

Status validate_publish_version_request(const PublishVersionRequest& request) {
    if (!request.has_base_version()) {
        return Status::InvalidArgument("missing base version");
    }
    if (!request.has_new_version()) {
        return Status::InvalidArgument("missing new version");
    }
    if (request.txn_ids_size() == 0 && request.txn_infos_size() == 0) {
        return Status::InvalidArgument("neither txn_ids nor txn_infos is set, one of them must be set");
    }
    for (const auto& resharding_tablet_info : request.resharding_tablet_infos()) {
        if (!resharding_tablet_info.has_splitting_tablet_info()) {
            continue;
        }
        const auto& splitting_tablet_info = resharding_tablet_info.splitting_tablet_info();
        const int split_count = splitting_tablet_info.new_tablet_ids_size();
        if (split_count <= 1) {
            return Status::InvalidArgument(fmt::format("splitting tablet {} requires at least 2 new tablet ids, got {}",
                                                       splitting_tablet_info.old_tablet_id(), split_count));
        }
    }
    return Status::OK();
}

bool is_tablet_reshard_txn(const PublishVersionRequest& request) {
    return request.txn_infos_size() == 1 && request.txn_infos(0).txn_type() == TXN_TABLET_RESHARD;
}

// The tablets published by run_publish_tablet_task(), one task each.
//
// Both kinds of txn publish the requested tablet_ids. A tablet reshard txn does so because a CN may
// hold only indexes left unchanged by a split or merge on another CN, and their normal tablet_ids
// still need to advance to the partition's new version; its resharding_tablet_infos are published
// by run_publish_resharding_tablet_task() instead. A normal txn also cross-publishes onto the new
// tablets of every split, merge or identical reshard in the request.
std::vector<lake::PublishTabletInfo> build_publish_tablet_infos(const PublishVersionRequest& request,
                                                                bool tablet_reshard_txn) {
    std::vector<lake::PublishTabletInfo> publish_tablet_infos;
    publish_tablet_infos.reserve(request.tablet_ids_size());
    for (auto tablet_id : request.tablet_ids()) {
        // Publish normal tablets
        publish_tablet_infos.emplace_back(tablet_id);
    }
    if (tablet_reshard_txn) {
        return publish_tablet_infos;
    }
    for (const auto& resharding_tablet_info : request.resharding_tablet_infos()) {
        // Cross publish
        if (resharding_tablet_info.has_splitting_tablet_info()) {
            // Splitting tablet
            const auto& splitting_tablet_info = resharding_tablet_info.splitting_tablet_info();
            int32_t split_count = splitting_tablet_info.new_tablet_ids_size();
            int32_t split_index = 0;
            for (auto new_tablet_id : splitting_tablet_info.new_tablet_ids()) {
                publish_tablet_infos.emplace_back(lake::PublishTabletInfo::SPLITTING_TABLET,
                                                  splitting_tablet_info.old_tablet_id(), new_tablet_id, split_count,
                                                  split_index);
                split_index++;
            }
        } else if (resharding_tablet_info.has_merging_tablet_info()) {
            // Merging tablets
            const auto& merging_tablet_info = resharding_tablet_info.merging_tablet_info();
            publish_tablet_infos.emplace_back(lake::PublishTabletInfo::MERGING_TABLET,
                                              merging_tablet_info.old_tablet_ids(),
                                              merging_tablet_info.new_tablet_id());
        } else if (resharding_tablet_info.has_identical_tablet_info()) {
            // Identical tablet
            const auto& identical_tablet_info = resharding_tablet_info.identical_tablet_info();
            publish_tablet_infos.emplace_back(lake::PublishTabletInfo::IDENTICAL_TABLET,
                                              identical_tablet_info.old_tablet_id(),
                                              identical_tablet_info.new_tablet_id());
        }
    }
    return publish_tablet_infos;
}

// The txns to apply to one tablet.
std::vector<TxnInfoPB> build_publish_txns(const PublishVersionRequest& request, bool rebuild_pindex) {
    auto txns = std::vector<TxnInfoPB>();
    if (request.txn_infos_size() > 0) {
        txns.insert(txns.begin(), request.txn_infos().begin(), request.txn_infos().end());
        if (rebuild_pindex) {
            for (auto& txn : txns) {
                txn.set_rebuild_pindex(true);
            }
        }
    } else { // This is a request from older version FE
        // Construct TxnInfoPB from other fields
        txns.reserve(request.txn_ids_size());
        for (auto i = 0, sz = request.txn_ids_size(); i < sz; i++) {
            auto& info = txns.emplace_back();
            info.set_txn_id(request.txn_ids(i));
            info.set_txn_type(TXN_NORMAL);
            info.set_combined_txn_log(false);
            info.set_commit_time(request.commit_time());
            info.set_force_publish(false);
            if (rebuild_pindex) {
                info.set_rebuild_pindex(true);
            }
        }
    }
    return txns;
}

// FE-provided built version for the async vector index build of |tablet_id|, or 0 if FE sent none.
int64_t get_fe_built_version(const PublishVersionRequest& request, int64_t tablet_id) {
    auto it = request.tablet_built_versions().find(tablet_id);
    return it != request.tablet_built_versions().end() ? it->second : 0;
}

// Whether a rowset this publish added (version above |base_version|) has a segment with a vector index.
bool new_rowsets_have_vector_index(const TabletMetadataPB& metadata, int64_t base_version) {
    for (const auto& rowset : metadata.rowsets()) {
        int64_t rv = rowset.has_version() ? rowset.version() : 0;
        if (rv <= base_version) continue; // existing rowset, not from this publish
        for (const auto& segment_meta : rowset.segment_metas()) {
            if (segment_meta.vector_index_ids_size() > 0) {
                return true;
            }
        }
    }
    return false;
}

// State shared by the tasks of one publish_version RPC. It lives on the handler's stack and the handler
// returns once |latch| reaches zero, so each task must count the latch down exactly once -- after it
// runs, when it is cancelled, or when it cannot be submitted -- and touch nothing here afterwards.
struct PublishVersionContext {
    PublishVersionContext(lake::TabletManager* tablet_mgr, const PublishVersionRequest* request,
                          PublishVersionResponse* response, int64_t timeout_ms, int task_num)
            : tablet_mgr(tablet_mgr),
              request(request),
              response(response),
              timeout_ms(timeout_ms),
              timeout_deadline(std::chrono::system_clock::now() + std::chrono::milliseconds(timeout_ms)),
              start_ts(butil::gettimeofday_us()),
              start_monotonic_us(MonotonicMicros()),
              skip_write_tablet_metadata(request->has_enable_aggregate_publish() &&
                                         request->enable_aggregate_publish()),
              base_version_order(request->prefer_shared_initial_metadata()
                                         ? lake::InitialMetadataOrder::kSharedFirst
                                         : lake::InitialMetadataOrder::kPerTabletFirst),
              trace(new Trace()),
              latch(task_num) {
        for (auto id : request->rebuild_pindex_tablet_ids()) {
            LOG(INFO) << "get rebuild tablet: " << id;
            rebuild_pindex_tablets.insert(id);
        }
    }

    // TimedOut once the request deadline has passed. Checked by each task before it publishes.
    Status check_deadline() const {
        if (std::chrono::system_clock::now() < timeout_deadline) {
            return Status::OK();
        }
        auto t = MilliSecondsSinceEpochFromTimePoint(timeout_deadline);
        return Status::TimedOut(fmt::format("reached deadline={}/timeout={}", t, timeout_ms));
    }

    // Records a failed task in the response: its tablets go to failed_tablets and |st| becomes the
    // response status.
    template <typename TaskInfo>
    void record_failure(const TaskInfo& task_info, const Status& st) {
        std::lock_guard l(response_mtx);
        add_failed_tablets(response, task_info);
        st.to_protobuf(response->mutable_status());
    }

    // Like record_failure(), but does not overwrite a non-OK response status.
    template <typename TaskInfo>
    void record_cancellation(const TaskInfo& task_info, const Status& st) {
        std::lock_guard l(response_mtx);
        add_failed_tablets(response, task_info);
        if (response->status().status_code() == 0) {
            st.to_protobuf(response->mutable_status());
        }
    }

    lake::TabletManager* const tablet_mgr;
    const PublishVersionRequest* const request;
    PublishVersionResponse* const response;
    const int64_t timeout_ms;
    const std::chrono::system_clock::time_point timeout_deadline;
    const int64_t start_ts;
    const int64_t start_monotonic_us;
    // Aggregate publish: the new metadata goes back in the response and the aggregator writes it.
    const bool skip_write_tablet_metadata;
    // FE resolved this partition's version-1 layout from its own metadata and offers it as a lookup
    // preference, so no tablet task -- normal or resharding -- has to discover it by 404ing on a
    // per-tablet key that was never written. Applied per request and never remembered -- see
    // lake::InitialMetadataOrder.
    const lake::InitialMetadataOrder base_version_order;
    std::unordered_set<int64> rebuild_pindex_tablets;
    scoped_refptr<Trace> trace;
    BThreadCountDownLatch latch;
    // Guards |response| while tasks are running.
    bthread::Mutex response_mtx;
};

// Adds what FE reads from a published tablet to the response: the compaction score, the tablet stats,
// the metadata itself under aggregate publish, and the async vector index build info.
// If the metadata to return to the aggregator cannot be normalized, records |tablet_info| as failed
// instead, adds nothing else, and returns the error.
Status add_published_tablet(PublishVersionContext* ctx, const lake::PublishTabletInfo& tablet_info,
                            const TabletMetadataPtr& metadata) {
    const auto* request = ctx->request;
    auto* response = ctx->response;
    auto score = compaction_score(ctx->tablet_mgr, metadata);
    // Per-tablet stats returned to FE: for range-distribution tablets (every
    // publish) to drive real-time split/merge, and on first import (base_version==1)
    // for any tablet so FE can collect first-load statistics. Supersedes the
    // deprecated tablet_row_nums field; note num_rows here is the live-row count
    // (PK tablets subtract deletes) rather than that field's raw rowset row sum,
    // so a first load with intra-batch duplicate keys or deletes reports fewer
    // rows. Summed without delvec I/O (publish hot path).
    const bool emit_stats = metadata->has_range() || request->base_version() == 1;
    int64_t stats_num_rows = 0;
    int64_t stats_data_size = 0;
    bool stats_has_shared_files = false;
    if (emit_stats) {
        compute_tablet_stats(*metadata, &stats_num_rows, &stats_data_size);
        // Metadata-only scan; kept out of response_mtx for the same reason the
        // row/size computation is.
        stats_has_shared_files = lake::tablet_reshard_helper::has_shared_files(*metadata);
    }
    // Copy metadata out of the lock(response_mtx), to let it execute in parallel.
    TabletMetadataPB local_metadata;
    if (ctx->skip_write_tablet_metadata) {
        local_metadata.CopyFrom(*metadata);
        // Dual-write the legacy arrays into the RPC payload so an aggregator that
        // lacks the segment_metas refactor (a node not yet upgraded, or one rolled
        // back below this version) still persists metadata an old BE can read.
        // Mirrors the dual-write that every on-disk save performs.
        if (auto st = lake::normalize_tablet_metadata_before_save(&local_metadata); !st.ok()) {
            g_publish_version_failed_tasks << 1;
            LOG(WARNING) << "Fail to normalize aggregate-publish metadata: " << st << " tablet_id=" << metadata->id();
            ctx->record_failure(tablet_info, st);
            return st;
        }
    }
    {
        std::lock_guard l(ctx->response_mtx);
        response->mutable_compaction_scores()->insert({metadata->id(), score});
        if (emit_stats) {
            auto* stat = &(*response->mutable_tablet_stats())[metadata->id()];
            stat->set_num_rows(stats_num_rows);
            stat->set_data_size(stats_data_size);
            stat->set_has_shared_files(stats_has_shared_files);
            // Compat shim: also mirror the first-load row count into the legacy
            // field so an old FE (BE-before-FE rolling upgrade) still collects
            // first-load statistics from ordinal 4; a new FE reads tablet_stats.
            // Nested here because base_version==1 implies emit_stats, so
            // stats_num_rows is the freshly computed value.
            if (request->base_version() == 1) {
                (*response->mutable_deprecated_tablet_row_nums())[metadata->id()] = stats_num_rows;
            }
        }
        if (ctx->skip_write_tablet_metadata) {
            (*response->mutable_tablet_metas())[metadata->id()].Swap(&local_metadata);
        }
    }
    // Report tablet for async VI build-frontier tracking on async-mode
    // tables. We report whenever this publish advanced the tablet version,
    // even when the new rowset carries no vector_index_ids (bundle /
    // below-threshold segments skip the inline .vi). build_needed lets the
    // FE tell the two apart:
    //   true  -> a new segment needs a real .vi build; FE dispatches to CN.
    //   false -> nothing to build this version; FE advances built_version
    //            directly (no CN round-trip), so observability isn't stuck.
    // Sync-mode tables build VI inline, so no FE dispatch is needed.
    if (is_async_vector_index_table(*metadata) && metadata->version() > request->base_version()) {
        bool new_rowset_has_vi = new_rowsets_have_vector_index(*metadata, request->base_version());
        std::lock_guard l(ctx->response_mtx);
        auto* info = response->add_vector_index_build_infos();
        info->set_tablet_id(metadata->id());
        info->set_version(metadata->version());
        info->set_build_needed(new_rowset_has_vi);
    }
    return Status::OK();
}

// Publishes one tablet and records the result in the response. Runs on the publish thread pool.
void run_publish_tablet_task(PublishVersionContext* ctx, const lake::PublishTabletInfo& tablet_info) {
    scoped_refptr<Trace> child_trace(new Trace);
    Trace* sub_trace = child_trace.get();
    ctx->trace->AddChildTrace("PublishTablet", sub_trace);

    ADOPT_TRACE(sub_trace);
    TRACE("start publish tablet $0 at thread $1", tablet_info.get_tablet_id_in_metadata(),
          Thread::current_thread()->tid());

    auto run_ts = butil::gettimeofday_us();
    auto queuing_latency = run_ts - ctx->start_ts;
    g_publish_tablet_version_queuing_latency << queuing_latency;

    const auto* request = ctx->request;
    auto base_version = request->base_version();
    auto new_version = request->new_version();
    auto txns = build_publish_txns(*request, should_rebuild_pindex(ctx->rebuild_pindex_tablets, tablet_info));

    TRACE_COUNTER_INCREMENT("tablet_id", tablet_info.get_tablet_id_in_metadata());
    TRACE_COUNTER_INCREMENT("queuing_latency_us", queuing_latency);
    TEST_SYNC_POINT_CALLBACK("LakeServiceImpl::publish_version:before_publish", &txns);

    int64_t fe_built_version = get_fe_built_version(*request, tablet_info.get_tablet_id_in_metadata());

    StatusOr<TabletMetadataPtr> res;
    if (auto st = ctx->check_deadline(); st.ok()) {
        res = lake::publish_version(ctx->tablet_mgr, tablet_info, base_version, new_version, txns,
                                    ctx->skip_write_tablet_metadata, fe_built_version, ctx->base_version_order,
                                    request->is_retry_publish(), request->enable_tablet_write_log());
    } else {
        res = std::move(st);
    }
    if (res.ok()) {
        auto metadata = std::move(res).value();
        maybe_keep_partial_meta(ctx->tablet_mgr, *request, ctx->skip_write_tablet_metadata, ctx->start_monotonic_us,
                                ctx->timeout_ms, metadata);
        if (!add_published_tablet(ctx, tablet_info, metadata).ok()) {
            return;
        }
    } else {
        if (res.status().is_resource_busy()) {
            VLOG(2) << "Fail to publish version: " << res.status() << ". tablet_info=" << tablet_info
                    << " txns=" << JoinMapped(txns, txn_info_string, ",") << " version=" << new_version;
        } else {
            g_publish_version_failed_tasks << 1;
            LOG(WARNING) << "Fail to publish version: " << res.status() << ". tablet_info=" << tablet_info
                         << " txn_ids=" << JoinMapped(txns, txn_info_string, ",") << " version=" << new_version;
        }
        ctx->record_failure(tablet_info, res.status());
    }
    TRACE("finished");
    auto tablet_publish_cost = butil::gettimeofday_us() - run_ts;
    // Emit the per-tablet total into the child trace so the sub-latencies can be
    // reconciled against the whole: total - sum(sub-counters) is the still-untraced
    // residual, which makes an uncovered slow step obvious at a glance.
    TRACE_COUNTER_INCREMENT("publish_tablet_total_us", tablet_publish_cost);
    g_publish_tablet_version_latency << tablet_publish_cost;
}

// Publishes one resharding_tablet_info of a tablet reshard txn and records the result in the
// response. Runs on the publish thread pool.
void run_publish_resharding_tablet_task(PublishVersionContext* ctx,
                                        const ReshardingTabletInfoPB& resharding_tablet_info) {
    const auto* request = ctx->request;
    auto txn_info = request->txn_infos()[0];
    auto base_version = request->base_version();
    auto new_version = request->new_version();

    std::unordered_map<int64_t, TabletMetadataPtr> tablet_metadatas;
    std::unordered_map<int64_t, TabletRangePB> tablet_ranges;
    Status res = ctx->check_deadline();
    if (res.ok()) {
        res = lake::publish_resharding_tablet(ctx->tablet_mgr, resharding_tablet_info, base_version, new_version,
                                              txn_info, ctx->skip_write_tablet_metadata, tablet_metadatas,
                                              tablet_ranges, ctx->base_version_order);
    }
    if (!res.ok()) {
        if (res.is_resource_busy()) {
            VLOG(2) << "Failed to publish resharding tablet: " << res
                    << ". resharding_tablet_info=" << resharding_tablet_info.DebugString()
                    << " txn=" << txn_info.DebugString() << " version=" << new_version;
        } else {
            g_publish_version_failed_tasks << 1;
            LOG(WARNING) << "Failed to publish resharding tablet: " << res
                         << ". resharding_tablet_info=" << resharding_tablet_info.DebugString()
                         << " txn=" << txn_info.DebugString() << " version=" << new_version;
        }
        ctx->record_failure(resharding_tablet_info, res);
        return;
    }

    if (ctx->skip_write_tablet_metadata) {
        // Copy metadata out of the lock(response_mtx), to let it execute in parallel.
        std::unordered_map<int64_t, TabletMetadataPB> copied_tablet_metas;
        for (auto& pair : tablet_metadatas) {
            copied_tablet_metas[pair.first].CopyFrom(*pair.second);
        }
        // Dual-write the legacy arrays into the RPC payload (see add_published_tablet())
        // so an aggregator without the segment_metas refactor persists old-readable
        // metadata. If any fails, fail the whole reshard task rather than publish a
        // partial tablet_metas map.
        for (auto& pair : copied_tablet_metas) {
            if (auto st = lake::normalize_tablet_metadata_before_save(&pair.second); !st.ok()) {
                g_publish_version_failed_tasks << 1;
                LOG(WARNING) << "Fail to normalize aggregate reshard metadata: " << st << " tablet_id=" << pair.first;
                ctx->record_failure(resharding_tablet_info, st);
                return;
            }
        }

        std::lock_guard l(ctx->response_mtx);
        auto& response_tablet_metas = *ctx->response->mutable_tablet_metas();
        for (auto& pair : copied_tablet_metas) {
            response_tablet_metas[pair.first].Swap(&pair.second);
        }
    }
    if (!tablet_ranges.empty()) {
        std::lock_guard l(ctx->response_mtx);
        auto& response_tablet_ranges = *ctx->response->mutable_tablet_ranges();
        for (auto& pair : tablet_ranges) {
            response_tablet_ranges[pair.first].Swap(&pair.second);
        }
    }
}

void submit_publish_tablet_task(PublishVersionContext* ctx, ConcurrencyLimitedThreadPoolToken* thread_pool_token,
                                const lake::PublishTabletInfo& tablet_info) {
    auto task = std::make_shared<CancellableRunnable>(
            [ctx, tablet_info] {
                DeferOp defer([ctx] { ctx->latch.count_down(); });
                run_publish_tablet_task(ctx, tablet_info);
            },
            [ctx, tablet_info] {
                g_publish_version_failed_tasks << 1;
                Status st = Status::Cancelled(fmt::format("publish version task has been cancelled, tablet_info={}",
                                                          publish_tablet_info_string(tablet_info)));
                LOG(WARNING) << st;
                ctx->record_cancellation(tablet_info, st);
                ctx->latch.count_down();
            });

    auto st = thread_pool_token->submit(std::move(task), ctx->timeout_deadline);
    if (!st.ok()) {
        g_publish_version_failed_tasks << 1;
        LOG(WARNING) << "Fail to submit publish version task: " << st << ". tablet_info=" << tablet_info
                     << " txn_ids=" << get_txn_ids_string(ctx->request);
        ctx->record_failure(tablet_info, st);
        ctx->latch.count_down();
    }
}

void submit_publish_resharding_tablet_task(PublishVersionContext* ctx,
                                           ConcurrencyLimitedThreadPoolToken* thread_pool_token,
                                           const ReshardingTabletInfoPB& resharding_tablet_info) {
    auto task = std::make_shared<CancellableRunnable>(
            [ctx, resharding_tablet_info] {
                DeferOp defer([ctx] { ctx->latch.count_down(); });
                run_publish_resharding_tablet_task(ctx, resharding_tablet_info);
            },
            [ctx, resharding_tablet_info] {
                g_publish_version_failed_tasks << 1;
                Status st = Status::Cancelled(
                        fmt::format("publish resharding tablet task has been cancelled, resharding_tablet_info={}",
                                    resharding_tablet_info.DebugString()));
                LOG(WARNING) << st;
                ctx->record_cancellation(resharding_tablet_info, st);
                ctx->latch.count_down();
            });

    auto st = thread_pool_token->submit(std::move(task), ctx->timeout_deadline);
    if (!st.ok()) {
        g_publish_version_failed_tasks << 1;
        LOG(WARNING) << "Failed to submit publish resharding tablet task: " << st
                     << ". resharding_tablet_info=" << resharding_tablet_info.DebugString()
                     << " txn_infos=" << JoinMapped(ctx->request->txn_infos(), txn_info_string, ",")
                     << " version=" << ctx->request->new_version();
        ctx->record_failure(resharding_tablet_info, st);
        ctx->latch.count_down();
    }
}

} // namespace

>>>>>>> 68f8402 ([Enhancement] Support enabling the tablet write log per table (#86837))
LakeServiceImpl::LakeServiceImpl(ExecEnv* env, lake::TabletManager* tablet_mgr, LoadChannelMgr* load_channel_mgr)
        : _env(env), _tablet_mgr(tablet_mgr), _load_channel_mgr(load_channel_mgr) {}

LakeServiceImpl::~LakeServiceImpl() = default;

// Runtime-toggleable failpoint to pin lake publish_version RPC failing.
// Available only in builds compiled with ENABLE_FAULT_INJECTION=ON (e.g.
// ASAN-with-FIU). In default Release builds this expands to a no-op.
//
// Used by integration tests to park alter / load txns at FINISHED_REWRITING
// so the CANCEL ALTER TABLE ... FORCE escape hatch can be exercised on a
// real cluster. Enable via brpc HTTP on each CN's brpc port (shared-data):
//   curl -X POST -d '{"fail_point_name":"lake_publish_version_rpc_fail",
//     "trigger_mode":{"mode":1}}' http://<cn-host>:<brpc-port>/PInternalService/update_fail_point_status
//
// IMPORTANT: this failpoint deliberately lets requests with at least one
// TxnInfoPB.no_op_publish=true through. The FORCE-cancel path sends exactly
// such a request (to advance the partition version past the cancelled
// alter), and if the failpoint blocked it too, the test would not be able
// to verify the cancel-then-resume-loads behaviour. This also more
// accurately models production stuck-publish: the failure typically lives
// in the txn-log apply path (OSS read of txn_log, broken segment, ...),
// which no_op_publish=true bypasses entirely (transactions.cpp:320).
DEFINE_FAIL_POINT(lake_publish_version_rpc_fail);
// Forces the query-side parent alias back to the pre-fix behaviour (merge the primary-index
// sstables too), so the cost of that merge can be measured against the same data.

void LakeServiceImpl::publish_version(::google::protobuf::RpcController* controller,
                                      const ::starrocks::PublishVersionRequest* request,
                                      ::starrocks::PublishVersionResponse* response,
                                      ::google::protobuf::Closure* done) {
    brpc::ClosureGuard guard(done);
    auto cntl = static_cast<brpc::Controller*>(controller);
    bool any_no_op = false;
    for (int i = 0; i < request->txn_infos_size(); i++) {
        if (request->txn_infos(i).no_op_publish()) {
            any_no_op = true;
            break;
        }
    }
    if (!any_no_op) {
        FAIL_POINT_TRIGGER_RETURN(lake_publish_version_rpc_fail,
                                  cntl->SetFailed("inject lake_publish_version_rpc_fail"));
    }
    // Server-side BRPC queue time: latency from RPC arrival on this server to handler entry.
    // Used to attribute the FE-measured publish_rpc cost vs BE handler cost gap.
    // cntl can be nullptr in unit tests, so guard the access.
    int64_t brpc_queue_us = (cntl != nullptr) ? cntl->latency_us() : 0;

    if (!request->has_base_version()) {
        cntl->SetFailed("missing base version");
        return;
    }
    if (!request->has_new_version()) {
        cntl->SetFailed("missing new version");
        return;
    }
    if (request->txn_ids_size() == 0 && request->txn_infos_size() == 0) {
        cntl->SetFailed("neither txn_ids nor txn_infos is set, one of them must be set");
        return;
    }

    for (const auto& resharding_tablet_info : request->resharding_tablet_infos()) {
        if (!resharding_tablet_info.has_splitting_tablet_info()) {
            continue;
        }
        const auto& splitting_tablet_info = resharding_tablet_info.splitting_tablet_info();
        const int split_count = splitting_tablet_info.new_tablet_ids_size();
        if (split_count <= 1) {
            cntl->SetFailed(fmt::format("splitting tablet {} requires at least 2 new tablet ids, got {}",
                                        splitting_tablet_info.old_tablet_id(), split_count));
            return;
        }
    }

    int task_num = request->tablet_ids_size();

    // Prepare publish tablet infos
    std::vector<lake::PublishTabletInfo> publish_tablet_infos;
    publish_tablet_infos.reserve(request->tablet_ids_size());
    for (auto tablet_id : request->tablet_ids()) {
        // Publish normal tablets
        publish_tablet_infos.emplace_back(tablet_id);
    }

    bool is_tablet_reshard_txn = false;
    if (request->txn_infos_size() == 1 && request->txn_infos()[0].txn_type() == TXN_TABLET_RESHARD) {
        // A CN may hold only indexes left unchanged by a split or merge on another CN.
        // Their normal tablet_ids still need to advance to the partition's new version.
        is_tablet_reshard_txn = true;
        task_num += request->resharding_tablet_infos_size();
    } else { // Normal transaction
        for (const auto& resharding_tablet_info : request->resharding_tablet_infos()) {
            // Cross publish
            if (resharding_tablet_info.has_splitting_tablet_info()) {
                // Splitting tablet
                const auto& splitting_tablet_info = resharding_tablet_info.splitting_tablet_info();
                task_num += splitting_tablet_info.new_tablet_ids_size();
                int32_t split_count = splitting_tablet_info.new_tablet_ids_size();
                int32_t split_index = 0;
                for (auto new_tablet_id : splitting_tablet_info.new_tablet_ids()) {
                    publish_tablet_infos.emplace_back(lake::PublishTabletInfo::SPLITTING_TABLET,
                                                      splitting_tablet_info.old_tablet_id(), new_tablet_id, split_count,
                                                      split_index);
                    split_index++;
                }
            } else if (resharding_tablet_info.has_merging_tablet_info()) {
                // Merging tablets
                task_num += 1;
                const auto& merging_tablet_info = resharding_tablet_info.merging_tablet_info();
                publish_tablet_infos.emplace_back(lake::PublishTabletInfo::MERGING_TABLET,
                                                  merging_tablet_info.old_tablet_ids(),
                                                  merging_tablet_info.new_tablet_id());
            } else if (resharding_tablet_info.has_identical_tablet_info()) {
                // Identical tablet
                task_num += 1;
                const auto& identical_tablet_info = resharding_tablet_info.identical_tablet_info();
                publish_tablet_infos.emplace_back(lake::PublishTabletInfo::IDENTICAL_TABLET,
                                                  identical_tablet_info.old_tablet_id(),
                                                  identical_tablet_info.new_tablet_id());
            }
        }
    }

    if (task_num == 0) {
        cntl->SetFailed("neither tablet_ids nor resharding_tablet_infos is set, one of them must be set");
        return;
    }

    auto timeout_ms = request->has_timeout_ms() ? request->timeout_ms() : kDefaultTimeoutForPublishVersion;
    auto timeout_deadline = std::chrono::system_clock::now() + std::chrono::milliseconds(timeout_ms);
    auto start_ts = butil::gettimeofday_us();
    const int64_t start_monotonic_us = MonotonicMicros();
    auto thread_pool = publish_version_thread_pool(_env);
    CHECK(thread_pool != nullptr);
    auto thread_pool_token = ConcurrencyLimitedThreadPoolToken(thread_pool, thread_pool->max_threads() * 2);
    auto latch = BThreadCountDownLatch(task_num);
    bthread::Mutex response_mtx;
    scoped_refptr<Trace> trace_gurad = scoped_refptr<Trace>(new Trace());
    Trace* trace = trace_gurad.get();
    TRACE_TO(trace, "got request. txn_ids=$0 base_version=$1 new_version=$2 #tablets=$3 #task_num=$4",
             get_txn_ids_string(request), request->base_version(), request->new_version(), request->tablet_ids_size(),
             task_num);

    Status::OK().to_protobuf(response->mutable_status());
    std::unordered_set<int64> rebuild_pindex_tablets;
    for (auto id : request->rebuild_pindex_tablet_ids()) {
        LOG(INFO) << "get rebuild tablet: " << id;
        rebuild_pindex_tablets.insert(id);
    }
    bool skip_write_tablet_metadata = request->has_enable_aggregate_publish() && request->enable_aggregate_publish();
    // FE resolved this partition's version-1 layout from its own metadata and offers it as a lookup
    // preference, so no tablet task -- normal or resharding -- has to discover it by 404ing on a
    // per-tablet key that was never written. Applied per request and never remembered -- see
    // lake::InitialMetadataOrder.
    auto base_version_order = request->prefer_shared_initial_metadata() ? lake::InitialMetadataOrder::kSharedFirst
                                                                        : lake::InitialMetadataOrder::kPerTabletFirst;

    for (const auto& tablet_info : publish_tablet_infos) {
        auto task = std::make_shared<CancellableRunnable>(
                [&, tablet_info] {
                    DeferOp defer([&] { latch.count_down(); });

                    scoped_refptr<Trace> child_trace(new Trace);
                    Trace* sub_trace = child_trace.get();
                    trace->AddChildTrace("PublishTablet", sub_trace);

                    ADOPT_TRACE(sub_trace);
                    TRACE("start publish tablet $0 at thread $1", tablet_info.get_tablet_id_in_metadata(),
                          Thread::current_thread()->tid());

                    auto run_ts = butil::gettimeofday_us();
                    auto queuing_latency = run_ts - start_ts;
                    g_publish_tablet_version_queuing_latency << queuing_latency;

                    auto base_version = request->base_version();
                    auto new_version = request->new_version();
                    auto txns = std::vector<TxnInfoPB>();
                    bool rebuild_pindex = should_rebuild_pindex(rebuild_pindex_tablets, tablet_info);
                    if (request->txn_infos_size() > 0) {
                        txns.insert(txns.begin(), request->txn_infos().begin(), request->txn_infos().end());
                        if (rebuild_pindex) {
                            for (auto& txn : txns) {
                                txn.set_rebuild_pindex(true);
                            }
                        }
                    } else { // This is a request from older version FE
                        // Construct TxnInfoPB from other fields
                        txns.reserve(request->txn_ids_size());
                        for (auto i = 0, sz = request->txn_ids_size(); i < sz; i++) {
                            auto& info = txns.emplace_back();
                            info.set_txn_id(request->txn_ids(i));
                            info.set_txn_type(TXN_NORMAL);
                            info.set_combined_txn_log(false);
                            info.set_commit_time(request->commit_time());
                            info.set_force_publish(false);
                            if (rebuild_pindex) {
                                info.set_rebuild_pindex(true);
                            }
                        }
                    }

                    TRACE_COUNTER_INCREMENT("tablet_id", tablet_info.get_tablet_id_in_metadata());
                    TRACE_COUNTER_INCREMENT("queuing_latency_us", queuing_latency);
                    TEST_SYNC_POINT_CALLBACK("LakeServiceImpl::publish_version:before_publish", &txns);

                    // Look up FE-provided built version for async vector index build
                    int64_t fe_built_version = 0;
                    auto bv_it = request->tablet_built_versions().find(tablet_info.get_tablet_id_in_metadata());
                    if (bv_it != request->tablet_built_versions().end()) {
                        fe_built_version = bv_it->second;
                    }

                    StatusOr<TabletMetadataPtr> res;
                    if (std::chrono::system_clock::now() < timeout_deadline) {
                        res = lake::publish_version(_tablet_mgr, tablet_info, base_version, new_version, txns,
                                                    skip_write_tablet_metadata, fe_built_version, base_version_order,
                                                    request->is_retry_publish());
                    } else {
                        auto t = MilliSecondsSinceEpochFromTimePoint(timeout_deadline);
                        res = Status::TimedOut(fmt::format("reached deadline={}/timeout={}", t, timeout_ms));
                    }
                    if (res.ok()) {
                        auto metadata = std::move(res).value();
                        maybe_keep_partial_meta(_tablet_mgr, *request, skip_write_tablet_metadata, start_monotonic_us,
                                                timeout_ms, metadata);
                        auto score = compaction_score(_tablet_mgr, metadata);
                        // Per-tablet stats returned to FE: for range-distribution tablets (every
                        // publish) to drive real-time split/merge, and on first import (base_version==1)
                        // for any tablet so FE can collect first-load statistics. Supersedes the
                        // deprecated tablet_row_nums field; note num_rows here is the live-row count
                        // (PK tablets subtract deletes) rather than that field's raw rowset row sum,
                        // so a first load with intra-batch duplicate keys or deletes reports fewer
                        // rows. Summed without delvec I/O (publish hot path).
                        const bool emit_stats = metadata->has_range() || request->base_version() == 1;
                        int64_t stats_num_rows = 0;
                        int64_t stats_data_size = 0;
                        bool stats_has_shared_files = false;
                        if (emit_stats) {
                            compute_tablet_stats(*metadata, &stats_num_rows, &stats_data_size);
                            // Metadata-only scan; kept out of response_mtx for the same reason the
                            // row/size computation is.
                            stats_has_shared_files = lake::tablet_reshard_helper::has_shared_files(*metadata);
                        }
                        // Copy metadata out of the lock(response_mtx), to let it execute in parallel.
                        TabletMetadataPB local_metadata;
                        if (skip_write_tablet_metadata) {
                            local_metadata.CopyFrom(*metadata);
                            // Dual-write the legacy arrays into the RPC payload so an aggregator that
                            // lacks the segment_metas refactor (a node not yet upgraded, or one rolled
                            // back below this version) still persists metadata an old BE can read.
                            // Mirrors the dual-write that every on-disk save performs.
                            if (auto st = lake::normalize_tablet_metadata_before_save(&local_metadata); !st.ok()) {
                                g_publish_version_failed_tasks << 1;
                                LOG(WARNING) << "Fail to normalize aggregate-publish metadata: " << st
                                             << " tablet_id=" << metadata->id();
                                std::lock_guard l(response_mtx);
                                response->mutable_failed_tablets()->Add(
                                        tablet_info.get_tablet_ids_in_txn_logs().begin(),
                                        tablet_info.get_tablet_ids_in_txn_logs().end());
                                st.to_protobuf(response->mutable_status());
                                return;
                            }
                        }
                        {
                            std::lock_guard l(response_mtx);
                            response->mutable_compaction_scores()->insert({metadata->id(), score});
                            if (emit_stats) {
                                auto* stat = &(*response->mutable_tablet_stats())[metadata->id()];
                                stat->set_num_rows(stats_num_rows);
                                stat->set_data_size(stats_data_size);
                                stat->set_has_shared_files(stats_has_shared_files);
                                // Compat shim: also mirror the first-load row count into the legacy
                                // field so an old FE (BE-before-FE rolling upgrade) still collects
                                // first-load statistics from ordinal 4; a new FE reads tablet_stats.
                                // Nested here because base_version==1 implies emit_stats, so
                                // stats_num_rows is the freshly computed value.
                                if (request->base_version() == 1) {
                                    (*response->mutable_deprecated_tablet_row_nums())[metadata->id()] = stats_num_rows;
                                }
                            }
                            if (skip_write_tablet_metadata) {
                                (*response->mutable_tablet_metas())[metadata->id()].Swap(&local_metadata);
                            }
                        }
                        // Report tablet for async VI build-frontier tracking on async-mode
                        // tables. We report whenever this publish advanced the tablet version,
                        // even when the new rowset carries no vector_index_ids (bundle /
                        // below-threshold segments skip the inline .vi). build_needed lets the
                        // FE tell the two apart:
                        //   true  -> a new segment needs a real .vi build; FE dispatches to CN.
                        //   false -> nothing to build this version; FE advances built_version
                        //            directly (no CN round-trip), so observability isn't stuck.
                        // Sync-mode tables build VI inline, so no FE dispatch is needed.
                        if (is_async_vector_index_table(*metadata) && metadata->version() > base_version) {
                            bool new_rowset_has_vi = false;
                            for (const auto& rowset : metadata->rowsets()) {
                                int64_t rv = rowset.has_version() ? rowset.version() : 0;
                                if (rv <= base_version) continue; // existing rowset, not from this publish
                                for (const auto& segment_meta : rowset.segment_metas()) {
                                    if (segment_meta.vector_index_ids_size() > 0) {
                                        new_rowset_has_vi = true;
                                        break;
                                    }
                                }
                                if (new_rowset_has_vi) break;
                            }
                            std::lock_guard l(response_mtx);
                            auto* info = response->add_vector_index_build_infos();
                            info->set_tablet_id(metadata->id());
                            info->set_version(metadata->version());
                            info->set_build_needed(new_rowset_has_vi);
                        }
                    } else {
                        if (res.status().is_resource_busy()) {
                            VLOG(2) << "Fail to publish version: " << res.status() << ". tablet_info=" << tablet_info
                                    << " txns=" << JoinMapped(txns, txn_info_string, ",") << " version=" << new_version;
                        } else {
                            g_publish_version_failed_tasks << 1;
                            LOG(WARNING) << "Fail to publish version: " << res.status()
                                         << ". tablet_info=" << tablet_info
                                         << " txn_ids=" << JoinMapped(txns, txn_info_string, ",")
                                         << " version=" << new_version;
                        }

                        std::lock_guard l(response_mtx);
                        response->mutable_failed_tablets()->Add(tablet_info.get_tablet_ids_in_txn_logs().begin(),
                                                                tablet_info.get_tablet_ids_in_txn_logs().end());
                        res.status().to_protobuf(response->mutable_status());
                    }
                    TRACE("finished");
                    auto tablet_publish_cost = butil::gettimeofday_us() - run_ts;
                    // Emit the per-tablet total into the child trace so the sub-latencies can be
                    // reconciled against the whole: total - sum(sub-counters) is the still-untraced
                    // residual, which makes an uncovered slow step obvious at a glance.
                    TRACE_COUNTER_INCREMENT("publish_tablet_total_us", tablet_publish_cost);
                    g_publish_tablet_version_latency << tablet_publish_cost;
                },
                [&, tablet_info] {
                    g_publish_version_failed_tasks << 1;
                    Status st = Status::Cancelled(fmt::format("publish version task has been cancelled, tablet_info={}",
                                                              publish_tablet_info_string(tablet_info)));
                    LOG(WARNING) << st;
                    std::lock_guard l(response_mtx);
                    response->mutable_failed_tablets()->Add(tablet_info.get_tablet_ids_in_txn_logs().begin(),
                                                            tablet_info.get_tablet_ids_in_txn_logs().end());
                    if (response->status().status_code() == 0) {
                        st.to_protobuf(response->mutable_status());
                    }
                    latch.count_down();
                });

        auto st = thread_pool_token.submit(std::move(task), timeout_deadline);
        if (!st.ok()) {
            g_publish_version_failed_tasks << 1;
            LOG(WARNING) << "Fail to submit publish version task: " << st << ". tablet_info=" << tablet_info
                         << " txn_ids=" << get_txn_ids_string(request);
            std::lock_guard l(response_mtx);
            response->mutable_failed_tablets()->Add(tablet_info.get_tablet_ids_in_txn_logs().begin(),
                                                    tablet_info.get_tablet_ids_in_txn_logs().end());
            st.to_protobuf(response->mutable_status());
            latch.count_down();
        }
    }

    if (is_tablet_reshard_txn) {
        for (const auto& resharding_tablet_info : request->resharding_tablet_infos()) {
            auto task = std::make_shared<CancellableRunnable>(
                    [&, resharding_tablet_info] {
                        DeferOp defer([&latch] { latch.count_down(); });

                        auto txn_info = request->txn_infos()[0];
                        auto base_version = request->base_version();
                        auto new_version = request->new_version();

                        Status res;
                        std::unordered_map<int64_t, TabletMetadataPtr> tablet_metadatas;
                        std::unordered_map<int64_t, TabletRangePB> tablet_ranges;

                        if (std::chrono::system_clock::now() < timeout_deadline) {
                            res = lake::publish_resharding_tablet(_tablet_mgr, resharding_tablet_info, base_version,
                                                                  new_version, txn_info, skip_write_tablet_metadata,
                                                                  tablet_metadatas, tablet_ranges, base_version_order);
                        } else {
                            auto t = MilliSecondsSinceEpochFromTimePoint(timeout_deadline);
                            res = Status::TimedOut(fmt::format("reached deadline={}/timeout={}", t, timeout_ms));
                        }

                        if (res.ok()) {
                            if (skip_write_tablet_metadata) {
                                // Copy metadata out of the lock(response_mtx), to let it execute in parallel.
                                std::unordered_map<int64_t, TabletMetadataPB> copied_tablet_metas;
                                for (auto& pair : tablet_metadatas) {
                                    copied_tablet_metas[pair.first].CopyFrom(*pair.second);
                                }
                                // Dual-write the legacy arrays into the RPC payload (see the non-reshard
                                // publish path above) so an aggregator without the segment_metas refactor
                                // persists old-readable metadata. If any fails, fail the whole reshard
                                // task rather than publish a partial tablet_metas map.
                                for (auto& pair : copied_tablet_metas) {
                                    if (auto st = lake::normalize_tablet_metadata_before_save(&pair.second); !st.ok()) {
                                        g_publish_version_failed_tasks << 1;
                                        LOG(WARNING) << "Fail to normalize aggregate reshard metadata: " << st
                                                     << " tablet_id=" << pair.first;
                                        std::lock_guard l(response_mtx);
                                        add_failed_tablets(response, resharding_tablet_info);
                                        st.to_protobuf(response->mutable_status());
                                        return;
                                    }
                                }

                                std::lock_guard l(response_mtx);
                                auto& response_tablet_metas = *response->mutable_tablet_metas();
                                for (auto& pair : copied_tablet_metas) {
                                    response_tablet_metas[pair.first].Swap(&pair.second);
                                }
                            }
                            if (!tablet_ranges.empty()) {
                                std::lock_guard l(response_mtx);
                                auto& response_tablet_ranges = *response->mutable_tablet_ranges();
                                for (auto& pair : tablet_ranges) {
                                    response_tablet_ranges[pair.first].Swap(&pair.second);
                                }
                            }
                        } else {
                            if (res.is_resource_busy()) {
                                VLOG(2) << "Failed to publish resharding tablet: " << res
                                        << ". resharding_tablet_info=" << resharding_tablet_info.DebugString()
                                        << " txn=" << txn_info.DebugString() << " version=" << new_version;
                            } else {
                                g_publish_version_failed_tasks << 1;
                                LOG(WARNING) << "Failed to publish resharding tablet: " << res
                                             << ". resharding_tablet_info=" << resharding_tablet_info.DebugString()
                                             << " txn=" << txn_info.DebugString() << " version=" << new_version;
                            }

                            std::lock_guard l(response_mtx);
                            add_failed_tablets(response, resharding_tablet_info);
                            res.to_protobuf(response->mutable_status());
                        }
                    },
                    [&, resharding_tablet_info] {
                        g_publish_version_failed_tasks << 1;
                        Status st = Status::Cancelled(fmt::format(
                                "publish splitting tablet task has been cancelled, resharding_tablet_info={}",
                                resharding_tablet_info.DebugString()));
                        LOG(WARNING) << st;

                        std::lock_guard l(response_mtx);
                        add_failed_tablets(response, resharding_tablet_info);
                        if (response->status().status_code() == 0) {
                            st.to_protobuf(response->mutable_status());
                        }
                        latch.count_down();
                    });

            auto st = thread_pool_token.submit(std::move(task), timeout_deadline);
            if (!st.ok()) {
                g_publish_version_failed_tasks << 1;
                LOG(WARNING) << "Failed to submit publish splitting tablet task: " << st
                             << ". resharding_tablet_info=" << resharding_tablet_info.DebugString()
                             << " txn_infos=" << JoinMapped(request->txn_infos(), txn_info_string, ",")
                             << " version=" << request->new_version();
                std::lock_guard l(response_mtx);
                add_failed_tablets(response, resharding_tablet_info);
                st.to_protobuf(response->mutable_status());
                latch.count_down();
            }
        }
    }

    latch.wait();
    auto cost = butil::gettimeofday_us() - start_ts;
    auto is_slow = cost >= config::lake_publish_version_slow_log_ms * 1000;
    if (is_slow) {
        LOG(INFO) << "Published txns=" << get_txn_ids_string(request)
                  << ". tablets=" << JoinInts(request->tablet_ids(), ",") << " cost=" << cost
                  << "us brpc_queue_us=" << brpc_queue_us << ", trace: " << trace->MetricsAsJSON();
    }
    TEST_SYNC_POINT("LakeServiceImpl::publish_version:return");
}

template <typename ResponseType>
struct RequestContext {
    std::unique_ptr<brpc::Controller> cntl;
    std::unique_ptr<ResponseType> resp;
};

// The tablet ids an aggregate publish is expected to return metadata for, or an empty set meaning
// "cannot tell, skip the coverage check".
//
// Only plain transactions are modelled, where the bundle must contain exactly the requested
// tablet_ids. A reshard writes a set that has little to do with what was requested: which ids it
// covers is decided inside handle_splitting_tablet / handle_merging_tablet / handle_identical_tablet
// and differs per reshard kind and per txn type, and both sides of a split or merge get metadata at
// the new version. Restating those rules here would duplicate them in a second place and risk
// failing a legitimate reshard publish, so skip the coverage check whenever any sub-request carries
// reshard info.
static void collect_expected_metadata_tablet_ids(const AggregatePublishVersionRequest& request,
                                                 std::set<int64_t>* expected) {
    for (const auto& publish_req : request.publish_reqs()) {
        if (publish_req.resharding_tablet_infos_size() > 0) {
            expected->clear();
            return;
        }
        for (auto tablet_id : publish_req.tablet_ids()) {
            expected->insert(tablet_id);
        }
    }
}

// Build the query-only parent metadata after all child publishes have succeeded. Phase one
// intentionally rejects DCG/IDG instead of copying incomplete metadata into a query-visible parent.
static Status build_parent_tablet_metadata(lake::TabletManager* tablet_mgr,
                                           const AggregatePublishVersionRequest& request,
                                           std::map<int64_t, TabletMetadata>* tablet_metas) {
    if (request.parent_tablet_publish_infos().empty()) {
        return Status::OK();
    }
    if (request.publish_reqs().empty() || request.publish_reqs(0).txn_infos().empty()) {
        return Status::InvalidArgument("parent tablet publish requires transaction info");
    }

    const auto& publish_req = request.publish_reqs(0);
    const auto& txn_info = publish_req.txn_infos(publish_req.txn_infos_size() - 1);
    const int64_t new_version = publish_req.new_version();
    for (const auto& parent_info : request.parent_tablet_publish_infos()) {
        if (!parent_info.has_parent_tablet_id() || parent_info.child_tablet_ids_size() < 1) {
            return Status::InvalidArgument("parent tablet publish requires one parent and at least one child");
        }

        std::vector<TabletMetadataPtr> child_metas;
        child_metas.reserve(parent_info.child_tablet_ids_size());
        MergingTabletInfoPB merging_info;
        merging_info.set_new_tablet_id(parent_info.parent_tablet_id());
        for (int64_t child_id : parent_info.child_tablet_ids()) {
            if (child_id == parent_info.parent_tablet_id()) {
                return Status::InvalidArgument("parent tablet id cannot also be a child tablet id");
            }
            auto it = tablet_metas->find(child_id);
            if (it == tablet_metas->end()) {
                return Status::NotFound(fmt::format("missing child tablet {} metadata for parent {}", child_id,
                                                    parent_info.parent_tablet_id()));
            }
            const auto& child = it->second;
            if (child.version() != new_version) {
                return Status::InvalidArgument(
                        fmt::format("child tablet {} metadata version {} does not match publish version {}", child_id,
                                    child.version(), new_version));
            }
            if ((child.has_dcg_meta() && !child.dcg_meta().dcgs().empty()) ||
                (child.has_idg_meta() && !child.idg_meta().idgs().empty())) {
                return Status::NotSupported("parent tablet publish does not support DCG or IDG metadata yet");
            }
            child_metas.emplace_back(std::make_shared<TabletMetadata>(child));
            merging_info.add_old_tablet_ids(child_id);
        }

        const int64_t merge_begin_us = butil::gettimeofday_us();

        MutableTabletMetadataPtr parent_meta;
        if (child_metas.size() == 1) {
            // An untouched sibling is represented by an IdenticalTablet in the new index. Its
            // query parent only needs an id-adjusted copy; no rowset/delvec aggregation is needed.
            parent_meta = std::make_shared<TabletMetadata>(*child_metas.front());
            parent_meta->set_id(parent_info.parent_tablet_id());
        } else {
            // A read alias needs rowsets and delete vectors and nothing else, which is all the
            // virtual merge builds: no segment written, no rowset id allocated, no primary-key
            // index rebuilt. A real merge would additionally have to decide which child still owns
            // each row of a shared segment, which no parent view consumes.
            ASSIGN_OR_RETURN(parent_meta, lake::virtual_merge_for_read(tablet_mgr, child_metas, merging_info,
                                                                       new_version, txn_info));
        }
        // This runs on the publish critical path once per parent per version, so keep its cost
        // visible: it is what wedged loads while it went through the full tablet merge.
        const int64_t merge_cost_us = butil::gettimeofday_us() - merge_begin_us;
        LOG(INFO) << "build parent tablet alias, parent=" << parent_info.parent_tablet_id()
                  << " children=" << child_metas.size() << " version=" << new_version << " cost=" << merge_cost_us
                  << "us";
        // The parent is a read alias, never the owner of child files. Mark every
        // inherited reference shared so retiring the parent cannot delete a file
        // that remains live in a child. Its merged delvec is reclaimed through the
        // shared-file vacuum path once the parent disappears from retained bundles.
        lake::tablet_reshard_helper::set_all_data_files_shared(parent_meta.get());
        (*tablet_metas)[parent_info.parent_tablet_id()] = std::move(*parent_meta);
    }
    return Status::OK();
}

struct AggregatePublishContext {
    bthread::Mutex mutex;
    bool has_failure{false};
    std::map<int64_t, TabletMetadata> tablet_metas;
    // Union of what every sub-request was asked to publish, derived from the request rather than
    // from the responses, so that a response silently short of a tablet cannot pass the check in
    // put_bundle_tablet_metadata(). Empty for reshard publishes, which skip that check.
    std::set<int64_t> expected_tablet_ids;
    std::unique_ptr<BThreadCountDownLatch> latch;
    PublishVersionResponse* response;
    Status publish_status = Status::OK();
    int64_t begin_us = 0;

    using PublishRequestCtx = RequestContext<PublishVersionResponse>;
    std::vector<PublishRequestCtx> publish_request_ctx;
    // "host:port txn=.. tablets=.." per sub-request, filled before any dispatch so the completion
    // callback can name the peer it is reporting on without racing the dispatch loop.
    std::vector<std::string> sub_desc;

    AggregatePublishContext() : begin_us(butil::gettimeofday_us()) {}

    void handle_failure(const std::string& error) {
        std::lock_guard l(mutex);
        // Log here: the FE's own RPC budget equals the one this aggregator hands each sub-request,
        // so a sub-request failure is reported back after the FE has already timed out and the
        // reason never reaches it. Without this line the failure is invisible on both sides.
        LOG(WARNING) << "aggregate publish sub-request failed: " << error;
        has_failure = true;
        publish_status = Status::InternalError(error);
    }

    void aggregate_response(PublishVersionResponse* resp) {
        std::lock_guard l(mutex);
        for (auto tablet_id : resp->failed_tablets()) {
            response->add_failed_tablets(tablet_id);
        }
        for (const auto& [tid, score] : resp->compaction_scores()) {
            (*response->mutable_compaction_scores())[tid] = score;
        }
        for (const auto& [tid, stat] : resp->tablet_stats()) {
            (*response->mutable_tablet_stats())[tid] = stat;
        }
        for (const auto& [tid, row_num] : resp->deprecated_tablet_row_nums()) {
            (*response->mutable_deprecated_tablet_row_nums())[tid] = row_num;
        }
        for (auto& [tid, meta] : *resp->mutable_tablet_metas()) {
            // Use swap to avoid copy
            tablet_metas[tid].Swap(&meta);
        }
        for (auto& [tid, range] : *resp->mutable_tablet_ranges()) {
            // Use swap to avoid copy
            (*response->mutable_tablet_ranges())[tid].Swap(&range);
        }
        for (const auto& info : resp->vector_index_build_infos()) {
            *response->add_vector_index_build_infos() = info;
        }
    }

    void add_publish_request_ctx(std::unique_ptr<brpc::Controller> cntl, std::unique_ptr<PublishVersionResponse> resp) {
        std::lock_guard l(mutex);
        publish_request_ctx.push_back({std::move(cntl), std::move(resp)});
    }

    void count_down() {
        if (latch) {
            latch->count_down();
        }
    }

    void wait() {
        if (latch) {
            latch->wait();
        }
        g_aggregate_publish_version_wait_resp_latency << (butil::gettimeofday_us() - begin_us);
        begin_us = butil::gettimeofday_us();
        // clear pending resource
        std::lock_guard l(mutex);
        publish_request_ctx.clear();
    }

    void put_aggregate_metadata(ExecEnv* env, const AggregatePublishVersionRequest& request) {
        if (!has_failure) {
            auto thread_pool = env->lake_services().put_aggregate_metadata_thread_pool;
            if (UNLIKELY(thread_pool == nullptr)) {
                publish_status = Status::InternalError("can not find put_aggregate_metadata thread pool");
            } else {
                auto latch = BThreadCountDownLatch(1);
                auto task = std::make_shared<CancellableRunnable>(
                        [&] {
                            DeferOp defer([&] { latch.count_down(); });
                            auto* tablet_mgr = StorageEnv::GetInstance()->lake_tablet_manager();
                            publish_status = build_parent_tablet_metadata(tablet_mgr, request, &tablet_metas);
                            if (publish_status.ok()) {
                                publish_status =
                                        tablet_mgr->put_bundle_tablet_metadata(tablet_metas, expected_tablet_ids);
                            }
                            if (!publish_status.ok()) {
                                g_aggregate_publish_version_failed_tasks << 1;
                                LOG(WARNING) << "Fail to write bundle tablet metadata: " << publish_status;
                            }
                        },
                        [&] {
                            publish_status = Status::Cancelled("put_bundle_tablet_metadata task has been cancelled");
                            LOG(WARNING) << publish_status;
                            latch.count_down();
                        });
                Status submit_st = thread_pool->submit(std::move(task));
                if (!submit_st.ok()) {
                    LOG(WARNING) << "Fail to submit put_bundle_tablet_metadata task";
                    publish_status = submit_st;
                    latch.count_down();
                }
                latch.wait();
            }
        } else {
            g_aggregate_publish_version_failed_tasks << 1;
        }
        g_aggregate_publish_version_write_meta_latency << (butil::gettimeofday_us() - begin_us);
        g_aggregate_publish_version_total_tasks << 1;
    }
};

// A sub-publish this slow is on course to burn the whole shared 60s budget; name it while we still can.
static constexpr int64_t kSlowSubRequestUs = 20 * 1000 * 1000;
static const std::string kUnknownSubRequest = "unknown sub-request";

static void aggregate_publish_cb(brpc::Controller* cntl, PublishVersionResponse* resp, AggregatePublishContext* ctx,
                                 int sub_index) {
    // no need to release cntl and resp.
    // the resource will be release after all publish_request finished.
    DeferOp defer([&]() { ctx->count_down(); });
    const std::string& desc =
            sub_index < static_cast<int>(ctx->sub_desc.size()) ? ctx->sub_desc[sub_index] : kUnknownSubRequest;
    if (cntl->Failed()) {
        ctx->handle_failure(fmt::format("rpc failed: errcode={} {} [{}] after {}us", cntl->ErrorCode(),
                                        cntl->ErrorText(), desc, cntl->latency_us()));
    } else if (resp->status().status_code() != 0) {
        std::string msg;
        for (const auto& str : resp->status().error_msgs()) {
            msg += str;
        }
        ctx->handle_failure(fmt::format("{} [{}] after {}us", msg, desc, cntl->latency_us()));
    } else if (cntl->latency_us() > kSlowSubRequestUs) {
        LOG(WARNING) << "aggregate publish sub-request slow: [" << desc << "] took " << cntl->latency_us() << "us";
    }
    ctx->aggregate_response(resp);
}

void LakeServiceImpl::aggregate_publish_version(::google::protobuf::RpcController* controller,
                                                const AggregatePublishVersionRequest* request,
                                                PublishVersionResponse* response, ::google::protobuf::Closure* done) {
    brpc::ClosureGuard done_guard(done);
    AggregatePublishContext ctx;
    ctx.response = response;
    ctx.latch = std::make_unique<BThreadCountDownLatch>(request->publish_reqs_size());
    // Collected up front, over every sub-request: the loop below stops dispatching once one of
    // them fails, and the expected set must describe the whole publish either way.
    collect_expected_metadata_tablet_ids(*request, &ctx.expected_tablet_ids);

    // Fill every description first: a callback may fire while this loop is still dispatching, and
    // appending to the vector then would reallocate under it.
    ctx.sub_desc.reserve(request->publish_reqs_size());
    for (int i = 0; i < request->publish_reqs_size(); ++i) {
        const auto& node = request->compute_nodes(i);
        const auto& req = request->publish_reqs(i);
        ctx.sub_desc.push_back(fmt::format("{}:{} txns={} tablets={}", node.host(), node.brpc_port(),
                                           get_txn_ids_string(&req), JoinInts(req.tablet_ids(), ",")));
    }

    for (int i = 0; i < request->publish_reqs_size(); ++i) {
        if (ctx.has_failure) {
            ctx.count_down();
            continue;
        }

        const auto timeout_ms = request->publish_reqs(i).has_timeout_ms() ? request->publish_reqs(i).timeout_ms()
                                                                          : kDefaultTimeoutForPublishVersion;
        const auto& compute_node = request->compute_nodes(i);
        const auto& single_req = request->publish_reqs(i);

        auto res = LakeServiceBrpcStubCache::getInstance()->get_stub(compute_node.host(), compute_node.brpc_port());
        if (!res.ok()) {
            LOG(WARNING) << "aggregate publish failed because get stub failed: " << res.status();
            ctx.handle_failure(fmt::format("get stub failed: {}", res.status().to_string()));
            ctx.count_down();
            continue;
        }

        auto node_cntl = std::make_unique<brpc::Controller>();
        auto node_resp = std::make_unique<PublishVersionResponse>();
        node_cntl->set_timeout_ms(timeout_ms);
        ctx.add_publish_request_ctx(std::move(node_cntl), std::move(node_resp));

        auto* cntl_ptr = ctx.publish_request_ctx.back().cntl.get();
        auto* resp_ptr = ctx.publish_request_ctx.back().resp.get();
        (*res)->publish_version(cntl_ptr, &single_req, resp_ptr,
                                brpc::NewCallback(aggregate_publish_cb, cntl_ptr, resp_ptr, &ctx, i));
    }

    // wait for publish task finish
    ctx.wait();
    // write aggregate metadata
    ctx.put_aggregate_metadata(_env, *request);

    ctx.publish_status.to_protobuf(response->mutable_status());
}

void LakeServiceImpl::_submit_publish_log_version_task(const int64_t* tablet_ids, size_t tablet_size,
                                                       std::span<const TxnInfoPB> txn_infos,
                                                       const int64_t* log_versions,
                                                       ::starrocks::PublishLogVersionResponse* response) {
    auto txn_size = txn_infos.size();
    auto thread_pool = publish_version_thread_pool(_env);
    auto latch = BThreadCountDownLatch(tablet_size);
    bthread::Mutex response_mtx;

    for (int i = 0; i < tablet_size; i++) {
        auto tablet_id = tablet_ids[i];
        auto task = std::make_shared<CancellableRunnable>(
                [&, tablet_id] {
                    DeferOp defer([&] { latch.count_down(); });
                    auto st = lake::publish_log_version(_tablet_mgr, tablet_id, txn_infos, log_versions);
                    if (!st.ok()) {
                        g_publish_version_failed_tasks << 1;
                        LOG(WARNING) << "Fail to publish log version: " << st << " tablet_id=" << tablet_id
                                     << " txns=" << JoinMapped(txn_infos, txn_info_string, ",") << " versions="
                                     << JoinElementsIterator(log_versions, log_versions + txn_size, ",");
                        std::lock_guard l(response_mtx);
                        response->add_failed_tablets(tablet_id);
                    }
                },
                [&] {
                    g_publish_version_failed_tasks << 1;
                    LOG(WARNING) << "submit publish log version task has been cancelled: "
                                 << " tablet_id=" << tablet_id;
                    std::lock_guard l(response_mtx);
                    response->add_failed_tablets(tablet_id);
                    latch.count_down();
                });

        auto st = thread_pool->submit(std::move(task));
        if (!st.ok()) {
            g_publish_version_failed_tasks << 1;
            LOG(WARNING) << "Fail to submit publish log version task: " << st << " tablet_id=" << tablet_id
                         << " txns=" << JoinMapped(txn_infos, txn_info_string, ",")
                         << " versions=" << JoinElementsIterator(log_versions, log_versions + txn_size, ",");
            std::lock_guard l(response_mtx);
            response->add_failed_tablets(tablet_id);
            latch.count_down();
        }
    }

    latch.wait();
}
void LakeServiceImpl::publish_log_version(::google::protobuf::RpcController* controller,
                                          const ::starrocks::PublishLogVersionRequest* request,
                                          ::starrocks::PublishLogVersionResponse* response,
                                          ::google::protobuf::Closure* done) {
    brpc::ClosureGuard guard(done);
    auto cntl = static_cast<brpc::Controller*>(controller);

    if (request->tablet_ids_size() == 0) {
        cntl->SetFailed("missing tablet_ids");
        return;
    }
    if (!request->has_txn_id() && !request->has_txn_info()) {
        cntl->SetFailed("missing txn_id and txn_info");
        return;
    }
    if (!request->has_version()) {
        cntl->SetFailed("missing version");
        return;
    }

    auto tablet_ids = request->tablet_ids().data();
    auto version = int64_t{request->version()};
    if (!request->has_txn_info()) {
        DCHECK(request->has_txn_id());
        auto txn_info = TxnInfoPB();
        txn_info.set_txn_id(request->txn_id());
        txn_info.set_txn_type(TXN_NORMAL);
        txn_info.set_combined_txn_log(false);
        auto txn_infos = std::span<const TxnInfoPB>(&txn_info, 1);
        _submit_publish_log_version_task(tablet_ids, request->tablet_ids_size(), txn_infos, &version, response);
    } else {
        auto txn_infos = std::span<const TxnInfoPB>(&request->txn_info(), 1);
        _submit_publish_log_version_task(tablet_ids, request->tablet_ids_size(), txn_infos, &version, response);
    }
}

void LakeServiceImpl::publish_log_version_batch(::google::protobuf::RpcController* controller,
                                                const ::starrocks::PublishLogVersionBatchRequest* request,
                                                ::starrocks::PublishLogVersionResponse* response,
                                                ::google::protobuf::Closure* done) {
    brpc::ClosureGuard guard(done);
    auto cntl = static_cast<brpc::Controller*>(controller);

    if (request->tablet_ids_size() == 0) {
        cntl->SetFailed("missing tablet_ids");
        return;
    }
    if (request->txn_ids_size() == 0 && request->txn_infos_size() == 0) {
        cntl->SetFailed("neither txn_ids nor txn_infos is set, one of them must be set");
        return;
    }
    if (request->versions_size() == 0) {
        cntl->SetFailed("missing versions");
        return;
    }

    auto txn_infos = std::vector<TxnInfoPB>{};
    auto tablet_ids = request->tablet_ids().data();
    auto versions = request->versions().data();
    if (request->txn_infos_size() == 0) {
        DCHECK_EQ(request->txn_ids_size(), request->versions_size());
        txn_infos.reserve(request->txn_ids_size());
        for (auto txn_id : request->txn_ids()) {
            auto& txn_info = txn_infos.emplace_back();
            txn_info.set_txn_id(txn_id);
            txn_info.set_combined_txn_log(false);
            txn_info.set_txn_type(TXN_NORMAL);
        }
    } else {
        txn_infos.insert(txn_infos.begin(), request->txn_infos().begin(), request->txn_infos().end());
    }

    _submit_publish_log_version_task(tablet_ids, request->tablet_ids_size(), txn_infos, versions, response);
}

void LakeServiceImpl::abort_txn(::google::protobuf::RpcController* controller,
                                const ::starrocks::AbortTxnRequest* request, ::starrocks::AbortTxnResponse* response,
                                ::google::protobuf::Closure* done) {
    brpc::ClosureGuard guard(done);
    (void)controller;

    const std::string reason("transaction aborted via LakeService rpc");
    LOG(INFO) << "Aborting transactions. request=" << request->DebugString();

    // Cancel active tasks.
    if (LoadChannelMgr* load_mgr = _load_channel_mgr; load_mgr != nullptr) {
        for (auto& txn_id : request->txn_ids()) { // For request sent by and older version FE
            load_mgr->abort_txn(txn_id, reason);
        }
        for (auto& txn_info : request->txn_infos()) { // For request sent by a new version FE
            load_mgr->abort_txn(txn_info.txn_id(), reason);
        }
    }

    if (!request->has_skip_cleanup() || request->skip_cleanup()) {
        return;
    }

    auto thread_pool = abort_txn_thread_pool(_env);
    auto latch = BThreadCountDownLatch(1);
    auto task = std::make_shared<CancellableRunnable>(
            [&] {
                DeferOp defer([&] { latch.count_down(); });
                std::vector<TxnInfoPB> txn_infos;
                if (request->txn_infos_size() > 0) {
                    txn_infos.insert(txn_infos.begin(), request->txn_infos().begin(), request->txn_infos().end());
                } else {
                    // Construct TxnInfoPB from txn_id and txn_type
                    txn_infos.reserve(request->txn_ids_size());
                    auto has_txn_type = request->txn_types_size() == request->txn_ids_size();
                    for (int i = 0, sz = request->txn_ids_size(); i < sz; i++) {
                        auto& info = txn_infos.emplace_back();
                        info.set_txn_id(request->txn_ids(i));
                        info.set_txn_type(has_txn_type ? request->txn_types(i) : TXN_NORMAL);
                        info.set_combined_txn_log(false);
                    }
                }
                for (auto tablet_id : request->tablet_ids()) {
                    lake::abort_txn(_tablet_mgr, tablet_id, txn_infos);
                }
            },
            [&] {
                LOG(WARNING) << "abort transaction task has been cancelled";
                latch.count_down();
            });
    auto st = thread_pool->submit(std::move(task));
    if (!st.ok()) {
        LOG(WARNING) << "Fail to submit abort transaction task: " << st;
        latch.count_down();
    }

    latch.wait();
}

void LakeServiceImpl::delete_tablet(::google::protobuf::RpcController* controller,
                                    const ::starrocks::DeleteTabletRequest* request,
                                    ::starrocks::DeleteTabletResponse* response, ::google::protobuf::Closure* done) {
    brpc::ClosureGuard guard(done);
    auto cntl = static_cast<brpc::Controller*>(controller);

    if (request->tablet_ids_size() == 0) {
        cntl->SetFailed("missing tablet_ids");
        return;
    }

    auto thread_pool = delete_tablet_thread_pool(_env);
    if (UNLIKELY(thread_pool == nullptr)) {
        cntl->SetFailed("no thread pool to run task");
        return;
    }
    auto latch = BThreadCountDownLatch(1);
    auto task = std::make_shared<CancellableRunnable>(
            [&] {
                DeferOp defer([&] { latch.count_down(); });
                lake::delete_tablets(_tablet_mgr, *request, response);
            },
            [&] {
                Status st = Status::Cancelled("delete tablet task has been cancelled");
                LOG(WARNING) << st;
                st.to_protobuf(response->mutable_status());
                latch.count_down();
            });
    auto st = thread_pool->submit(std::move(task));
    if (!st.ok()) {
        LOG(WARNING) << "Fail to submit delete tablet task: " << st;
        st.to_protobuf(response->mutable_status());
        latch.count_down();
    }

    latch.wait();

    // Fill failed_tablets for backward compatibility
    if (response->status().status_code() != 0) {
        response->mutable_failed_tablets()->CopyFrom(request->tablet_ids());
    }
}

void LakeServiceImpl::delete_txn_log(::google::protobuf::RpcController* controller,
                                     const ::starrocks::DeleteTxnLogRequest* request,
                                     ::starrocks::DeleteTxnLogResponse* response, ::google::protobuf::Closure* done) {
    brpc::ClosureGuard guard(done);
    auto cntl = static_cast<brpc::Controller*>(controller);

    if (request->tablet_ids_size() == 0) {
        cntl->SetFailed("missing tablet_ids");
        return;
    }

    if (request->txn_ids_size() == 0 && request->txn_infos_size() == 0) {
        cntl->SetFailed("neither txn_ids nor txn_infos is set, one of them must be set");
        return;
    }

    auto thread_pool = vacuum_thread_pool(_env);
    if (UNLIKELY(thread_pool == nullptr)) {
        cntl->SetFailed("vacuum thread pool is null when delete txn log");
        return;
    }

    auto latch = BThreadCountDownLatch(1);
    auto task = std::make_shared<CancellableRunnable>(
            [&] {
                DeferOp defer([&] { latch.count_down(); });
                lake::delete_txn_log(_tablet_mgr, *request, response);
            },
            [&] {
                Status st = Status::Cancelled("txn log vacuum task has been cancelled");
                LOG(WARNING) << st;
                st.to_protobuf(response->mutable_status());
                latch.count_down();
            });
    auto st = thread_pool->submit(std::move(task));
    if (!st.ok()) {
        LOG(WARNING) << "Fail to submit vacuum task: " << st;
        st.to_protobuf(response->mutable_status());
        latch.count_down();
    }

    latch.wait();
}

namespace drop_table_helper {
static bthread::Mutex g_mutex;
static std::unordered_set<std::string> g_paths;

// Returns true if the container already contains a |path|, false otherwise.
bool dedup_path(const std::string& path) {
    if (path.empty()) {
        return false;
    }
    std::lock_guard l(g_mutex);
    return !(g_paths.insert(path).second);
}

void remove_path(const std::string& path) {
    if (path.empty()) {
        return;
    }
    std::lock_guard l(g_mutex);
    g_paths.erase(path);
}

}; // namespace drop_table_helper

void LakeServiceImpl::drop_table(::google::protobuf::RpcController* controller,
                                 const ::starrocks::DropTableRequest* request, ::starrocks::DropTableResponse* response,
                                 ::google::protobuf::Closure* done) {
    brpc::ClosureGuard guard(done);
    auto cntl = static_cast<brpc::Controller*>(controller);

    if (!request->has_tablet_id()) {
        cntl->SetFailed("missing tablet_id");
        return;
    }

    auto thread_pool = drop_table_thread_pool(_env);
    if (UNLIKELY(thread_pool == nullptr)) {
        cntl->SetFailed("no thread pool to run task");
        return;
    }

    response->mutable_status()->set_status_code(0);

    if (drop_table_helper::dedup_path(request->path())) {
        TEST_SYNC_POINT("LakeService::drop_table:duplicate_path_id");
        LOG(INFO) << "Rejected drop table request because the previous task has not yet finished. tablet_id="
                  << request->tablet_id() << " path=" << request->path();
        response->mutable_status()->set_status_code(TStatusCode::ALREADY_EXIST);
        response->mutable_status()->add_error_msgs("Previous delete task for the same path has not yet finished");
        return;
    }

    DeferOp defer([&]() { drop_table_helper::remove_path(request->path()); });

    LOG(INFO) << "Received drop table request. tablet_id=" << request->tablet_id() << " path=" << request->path()
              << " queued_tasks=" << thread_pool->num_queued_tasks();

    auto latch = BThreadCountDownLatch(1);
    auto task = std::make_shared<CancellableRunnable>(
            [&] {
                DeferOp defer([&] { latch.count_down(); });
                TEST_SYNC_POINT("LakeService::drop_table:task_run");
                auto location = _tablet_mgr->tablet_root_location(request->tablet_id());
                auto st = fs::remove_all(location);
                if (!st.ok() && !st.is_not_found()) {
                    LOG(ERROR) << "Fail to remove " << location << ": " << st << ". tablet_id=" << request->tablet_id()
                               << " path=" << request->path();
                    st.to_protobuf(response->mutable_status());
                } else {
                    LOG(INFO) << "Removed " << location << ". tablet_id=" << request->tablet_id()
                              << " path=" << request->path() << " is_not_found=" << st.is_not_found();
                }
            },
            [&] {
                Status st = Status::Cancelled(
                        fmt::format("drop table task has been cancelled, tablet id: {}", request->tablet_id()));
                LOG(WARNING) << st;
                st.to_protobuf(response->mutable_status());
                latch.count_down();
            });

    auto st = thread_pool->submit(std::move(task));
    if (!st.ok()) {
        LOG(WARNING) << "Fail to submit drop table task: " << st << " tablet_id=" << request->tablet_id()
                     << " path=" << request->path();
        st.to_protobuf(response->mutable_status());
        latch.count_down();
    }

    latch.wait();
}

void LakeServiceImpl::delete_data(::google::protobuf::RpcController* controller,
                                  const ::starrocks::DeleteDataRequest* request,
                                  ::starrocks::DeleteDataResponse* response, ::google::protobuf::Closure* done) {
    brpc::ClosureGuard guard(done);
    auto cntl = static_cast<brpc::Controller*>(controller);

    if (request->tablet_ids_size() == 0) {
        cntl->SetFailed("missing tablet_ids");
        return;
    }
    if (!request->has_txn_id()) {
        cntl->SetFailed("missing txn_id");
        return;
    }
    if (!request->has_delete_predicate()) {
        cntl->SetFailed("missing delete_predicate");
        return;
    }

    auto thread_pool = publish_version_thread_pool(_env);
    auto latch = BThreadCountDownLatch(request->tablet_ids_size());
    bthread::Mutex response_mtx;
    for (auto tablet_id : request->tablet_ids()) {
        auto task = std::make_shared<CancellableRunnable>(
                [&, tablet_id] {
                    DeferOp defer([&] { latch.count_down(); });
                    auto tablet = _tablet_mgr->get_tablet(tablet_id);
                    if (!tablet.ok()) {
                        LOG(WARNING) << "Fail to get tablet " << tablet_id << ": " << tablet.status();
                        std::lock_guard l(response_mtx);
                        response->add_failed_tablets(tablet_id);
                        return;
                    }

                    const TableSchemaKeyPB* schema_key = request->has_schema_key() ? &request->schema_key() : nullptr;
                    auto res = tablet->delete_data(request->txn_id(), request->delete_predicate(), schema_key);
                    if (!res.ok()) {
                        LOG(WARNING) << "Fail to delete data. tablet_id: " << tablet_id
                                     << ", txn_id: " << request->txn_id() << ", error: " << res;
                        std::lock_guard l(response_mtx);
                        response->add_failed_tablets(tablet_id);
                    }
                },
                [&] {
                    LOG(WARNING) << "delete data task has been cancelled. tablet_id: " << tablet_id;
                    std::lock_guard l(response_mtx);
                    response->add_failed_tablets(tablet_id);
                    latch.count_down();
                });

        auto st = thread_pool->submit(std::move(task));
        if (!st.ok()) {
            LOG(WARNING) << "Fail to submit delete data task: " << st;
            std::lock_guard l(response_mtx);
            response->add_failed_tablets(tablet_id);
            latch.count_down();
        }
    }

    latch.wait();
}

void LakeServiceImpl::get_tablet_stats(::google::protobuf::RpcController* controller,
                                       const ::starrocks::TabletStatRequest* request,
                                       ::starrocks::TabletStatResponse* response, ::google::protobuf::Closure* done) {
    brpc::ClosureGuard guard(done);
    auto cntl = static_cast<brpc::Controller*>(controller);

    if (request->tablet_infos_size() == 0) {
        cntl->SetFailed("missing tablet_infos");
        return;
    }
    auto thread_pool = _env->lake_services().lake_metadata_fetch_thread_pool;
    TEST_SYNC_POINT_CALLBACK("LakeServiceImpl::get_tablet_stats:thread_pool", &thread_pool);
    if (UNLIKELY(thread_pool == nullptr)) {
        cntl->SetFailed("lake metadata fetch thread pool is null");
        return;
    }
    // The magic number "10" is just a random chosen number, feel free to change it if you have a better choice.
    auto max_pending = std::max(10, thread_pool->max_threads() * 2);
    auto timeout_ms = request->has_timeout_ms() ? request->timeout_ms() : kDefaultTimeoutForGetTabletStat;
    auto timeout_deadline = std::chrono::system_clock::now() + std::chrono::milliseconds(timeout_ms);
    auto thread_pool_token = ConcurrencyLimitedThreadPoolToken(thread_pool, max_pending);
    auto latch = BThreadCountDownLatch(request->tablet_infos_size());
    bthread::Mutex response_mtx;
    for (const auto& tablet_info : request->tablet_infos()) {
        auto task = std::make_shared<CancellableRunnable>(
                [&, tablet_info] {
                    DeferOp defer([&] { latch.count_down(); });
                    int64_t tablet_id = tablet_info.tablet_id();
                    int64_t version = tablet_info.version();
                    if (std::chrono::system_clock::now() >= timeout_deadline) {
                        LOG(WARNING) << "Cancelled tablet stat collection task due to timeout exceeded. tablet_id: "
                                     << tablet_id << ", version: " << version;
                        return;
                    }

                    auto task_start_us = butil::gettimeofday_us();

                    // Don't fill meta cache to avoid polluting the cache
                    lake::CacheOptions cache_opts{.fill_meta_cache = false, .fill_data_cache = true};
                    auto tablet_metadata = _tablet_mgr->get_tablet_metadata(tablet_id, version, cache_opts);
                    if (!tablet_metadata.ok()) {
                        LOG(WARNING) << "Fail to get tablet metadata. tablet_id: " << tablet_id
                                     << ", version: " << version << ", error: " << tablet_metadata.status();
                        return;
                    }

                    // Determine if this is a primary-key tablet.  Only PK tablets maintain delete vectors
                    // (delvec), so calling get_rowset_num_deletes() for non-PK tablets is wasteful.
                    const bool is_pk_tablet = (*tablet_metadata)->schema().keys_type() == PRIMARY_KEYS;
                    const bool accurate_mode = is_pk_tablet && config::lake_enable_accurate_pk_row_count;
                    const int num_rowsets = (*tablet_metadata)->rowsets_size();

                    int64_t num_rows = 0;
                    int64_t data_size = 0;
                    for (const auto& rowset : (*tablet_metadata)->rowsets()) {
                        int64_t num_deletes = 0;
                        if (is_pk_tablet) {
                            if (rowset.has_range()) {
                                // Rowset went through a reshard (split or merge-back). Shared delvec
                                // cardinality reflects the parent's full delete set, not this child's
                                // share, so reading delvec would over-subtract. Use the pre-scaled
                                // num_dels written by tablet_splitter / tablet_merger / tablet_reshard_helper.
                                num_deletes = rowset.has_num_dels() ? rowset.num_dels() : 0;
                            } else if (accurate_mode) {
                                // Accurate mode (default): fetch delete vectors from object storage.
                                // Reuses the already-loaded tablet metadata to avoid repeated loads per segment.
                                num_deletes =
                                        static_cast<int64_t>(_tablet_mgr->primary_key_mgr()->get_rowset_num_deletes(
                                                **tablet_metadata, rowset));
                            } else if (rowset.has_num_dels()) {
                                // Approximate mode: prefer the pre-stored num_dels field in rowset
                                // metadata. This avoids additional I/O while still providing a reasonable estimate.
                                // Rows deleted but not yet compacted may be slightly overcounted.
                                num_deletes = rowset.num_dels();
                            } else {
                                // Fallback for old metadata without num_dels.
                                num_deletes =
                                        static_cast<int64_t>(_tablet_mgr->primary_key_mgr()->get_rowset_num_deletes(
                                                **tablet_metadata, rowset));
                            }
                        }
                        // For non-PK tablets, num_deletes stays 0: they have no delete vectors.
                        // Clamp to avoid negative contribution when approximate num_dels overcounts.
                        int64_t rowset_live_rows = rowset.num_rows() - num_deletes;
                        if (UNLIKELY(rowset_live_rows < 0)) {
                            rowset_live_rows = 0;
                        }
                        num_rows += rowset_live_rows;
                        data_size += rowset.data_size();
                    }
                    for (const auto& [_, file] : (*tablet_metadata)->delvec_meta().version_to_file()) {
                        data_size += file.size();
                    }

                    bool has_shared_files = lake::tablet_reshard_helper::has_shared_files(**tablet_metadata);

                    auto elapsed_ms = (butil::gettimeofday_us() - task_start_us) / 1000;
                    if (elapsed_ms >= config::lake_tablet_stat_slow_log_ms) {
                        TEST_SYNC_POINT_CALLBACK("LakeServiceImpl::get_tablet_stats:slow_log", nullptr);
                        LOG(WARNING) << "Slow tablet stat collection. tablet_id: " << tablet_id
                                     << ", version: " << version << ", is_pk_tablet: " << is_pk_tablet
                                     << ", accurate_mode: " << accurate_mode << ", num_rowsets: " << num_rowsets
                                     << ", num_rows: " << num_rows << ", data_size: " << data_size
                                     << ", elapsed_ms: " << elapsed_ms;
                    }

                    std::lock_guard l(response_mtx);
                    auto tablet_stat = response->add_tablet_stats();
                    tablet_stat->set_tablet_id(tablet_id);
                    tablet_stat->set_num_rows(num_rows);
                    tablet_stat->set_data_size(data_size);
                    tablet_stat->set_has_shared_files(has_shared_files);
                },
                [&] {
                    LOG(WARNING) << "get tablet stats task has been cancelled ";
                    latch.count_down();
                });
        TEST_SYNC_POINT_CALLBACK("LakeServiceImpl::get_tablet_stats:before_submit", nullptr);
        if (auto st = thread_pool_token.submit(std::move(task), timeout_deadline); !st.ok()) {
            LOG(WARNING) << "Fail to get tablet stats task: " << st;
            latch.count_down();
        }
    }

    latch.wait();
}

void LakeServiceImpl::lock_tablet_metadata(::google::protobuf::RpcController* controller,
                                           const ::starrocks::LockTabletMetadataRequest* request,
                                           ::starrocks::LockTabletMetadataResponse* response,
                                           ::google::protobuf::Closure* done) {
    brpc::ClosureGuard guard(done);
    auto cntl = static_cast<brpc::Controller*>(controller);
    cntl->SetFailed("does not support lock_tablet_metadata anymore");
}

void LakeServiceImpl::unlock_tablet_metadata(::google::protobuf::RpcController* controller,
                                             const ::starrocks::UnlockTabletMetadataRequest* request,
                                             ::starrocks::UnlockTabletMetadataResponse* response,
                                             ::google::protobuf::Closure* done) {
    brpc::ClosureGuard guard(done);
    auto cntl = static_cast<brpc::Controller*>(controller);
    cntl->SetFailed("does not support unlock_tablet_metadata anymore");
}

void LakeServiceImpl::upload_snapshots(::google::protobuf::RpcController* controller,
                                       const ::starrocks::UploadSnapshotsRequest* request,
                                       ::starrocks::UploadSnapshotsResponse* response,
                                       ::google::protobuf::Closure* done) {
    brpc::ClosureGuard guard(done);
    auto cntl = static_cast<brpc::Controller*>(controller);
    // TODO: Support fs upload directly
    if (!request->has_broker()) {
        cntl->SetFailed("missing broker");
        return;
    }

    auto thread_pool = _env->agent_server()->get_thread_pool(TTaskType::UPLOAD);
    auto latch = BThreadCountDownLatch(1);
    auto task = std::make_shared<CancellableRunnable>(
            [&] {
                DeferOp defer([&] { latch.count_down(); });
                auto loader = std::make_unique<LakeSnapshotLoader>(_env);
                auto st = loader->upload(request);
                if (!st.ok()) {
                    cntl->SetFailed("Fail to upload snapshot");
                }
            },
            [&] {
                Status st = Status::Cancelled("upload snapshots task has been cancelled");
                LOG(WARNING) << st;
                cntl->SetFailed(std::string(st.message()));
                latch.count_down();
            });
    auto st = thread_pool->submit(std::move(task));
    if (!st.ok()) {
        LOG(WARNING) << "Fail to submit upload snapshots task: " << st;
        cntl->SetFailed(std::string(st.message()));
        latch.count_down();
    }
    latch.wait();
}

void LakeServiceImpl::restore_snapshots(::google::protobuf::RpcController* controller,
                                        const ::starrocks::RestoreSnapshotsRequest* request,
                                        ::starrocks::RestoreSnapshotsResponse* response,
                                        ::google::protobuf::Closure* done) {
    brpc::ClosureGuard guard(done);
    auto cntl = static_cast<brpc::Controller*>(controller);
    // TODO: Support fs download and restore directly
    if (!request->has_broker()) {
        cntl->SetFailed("missing broker");
        return;
    }

    auto thread_pool = _env->agent_server()->get_thread_pool(TTaskType::DOWNLOAD);
    auto latch = BThreadCountDownLatch(1);
    auto task = std::make_shared<CancellableRunnable>(
            [&] {
                DeferOp defer([&] { latch.count_down(); });
                auto loader = std::make_unique<LakeSnapshotLoader>(_env);
                auto st = loader->restore(request);
                if (!st.ok()) {
                    cntl->SetFailed("Fail to restore snapshot");
                }
            },
            [&] {
                Status st = Status::Cancelled("restore snapshots task has been cancelled");
                LOG(WARNING) << st;
                cntl->SetFailed(std::string(st.message()));
                latch.count_down();
            });
    auto st = thread_pool->submit(std::move(task));
    if (!st.ok()) {
        LOG(WARNING) << "Fail to submit restore snapshots task: " << st;
        cntl->SetFailed(std::string(st.message()));
        latch.count_down();
    }
    latch.wait();
}

void LakeServiceImpl::compact(::google::protobuf::RpcController* controller, const ::starrocks::CompactRequest* request,
                              ::starrocks::CompactResponse* response, ::google::protobuf::Closure* done) {
    brpc::ClosureGuard guard(done);
    auto cntl = static_cast<brpc::Controller*>(controller);

    if (request->tablet_ids_size() == 0) {
        cntl->SetFailed("missing tablet_ids");
        return;
    }
    if (!request->has_txn_id()) {
        cntl->SetFailed("missing txn_id");
        return;
    }
    if (!request->has_version()) {
        cntl->SetFailed("missing version");
        return;
    }

    _tablet_mgr->compaction_scheduler()->compact(controller, request, response, guard.release());
}

struct AggregateCompactContext {
    bthread::Mutex response_mtx;
    Status final_status = Status::OK();
    CompactResponse* final_response;
    std::unique_ptr<BThreadCountDownLatch> latch;
    CombinedTxnLogPB combined_txn_log;
    int64_t begin_us = 0;
    int64_t partition_id = 0;

    using CompactRequestCtx = RequestContext<CompactResponse>;
    std::vector<CompactRequestCtx> compact_request_ctx;

    AggregateCompactContext(int64_t partition_id) : begin_us(butil::gettimeofday_us()), partition_id(partition_id) {}

    void handle_failure(const std::string& error) {
        std::lock_guard l(response_mtx);
        final_status = Status::InternalError(error);
    }

    void add_compact_request_ctx(std::unique_ptr<brpc::Controller> cntl, std::unique_ptr<CompactResponse> resp) {
        std::lock_guard l(response_mtx);
        compact_request_ctx.push_back({std::move(cntl), std::move(resp)});
    }

    void collect_txnlogs(CompactResponse* response) {
        std::lock_guard l(response_mtx);
        for (const auto& log : response->txn_logs()) {
            auto* next_txn_log = combined_txn_log.add_txn_logs();
            next_txn_log->CopyFrom(log);
            next_txn_log->set_partition_id(partition_id);
            // These collected logs are persisted by put_combined_txn_log, which normalizes each received
            // log on entry (after-load) before its dual-write before-save -- so an old compaction worker's
            // legacy-shaped op_compaction output rowset keeps its segment names. No need to after-load here.
        }
    }

    void collect_compact_stats(CompactResponse* response) {
        std::lock_guard l(response_mtx);
        for (const auto& stat : response->compact_stats()) {
            auto compact_stat = final_response->add_compact_stats();
            compact_stat->CopyFrom(stat);
        }
    }

    void wait() {
        if (latch) {
            latch->wait();
        }
        g_aggregate_compaction_wait_resp_latency << (butil::gettimeofday_us() - begin_us);
        begin_us = butil::gettimeofday_us();
        std::lock_guard l(response_mtx);
        compact_request_ctx.clear();
    }

    void count_down() {
        if (latch) {
            latch->count_down();
        }
    }

    Status validate_unshare_result(lake::TabletManager* tablet_mgr, const AggregateCompactRequest& request) {
        const bool has_unshare_request = std::any_of(request.requests().begin(), request.requests().end(),
                                                     [](const CompactRequest& req) { return req.unshare_segments(); });
        const bool has_default_request = std::any_of(request.requests().begin(), request.requests().end(),
                                                     [](const CompactRequest& req) { return !req.unshare_segments(); });
        if (has_unshare_request && has_default_request) {
            return Status::InvalidArgument("aggregate compaction cannot mix UNSHARE and default modes");
        }
        if (!has_unshare_request) {
            return Status::OK();
        }

        std::unordered_map<int64_t, const TxnLogPB*> tablet_to_log;
        for (const auto& log : combined_txn_log.txn_logs()) {
            if (!tablet_to_log.emplace(log.tablet_id(), &log).second) {
                return Status::Corruption(fmt::format("duplicate unshare txn log for tablet {}", log.tablet_id()));
            }
        }

        for (const auto& compact_request : request.requests()) {
            if (compact_request.allow_partial_success() || !compact_request.skip_write_txnlog()) {
                return Status::InvalidArgument(
                        "UNSHARE aggregate compaction requires allow_partial_success=false and skip_write_txnlog=true");
            }
            for (int64_t tablet_id : compact_request.tablet_ids()) {
                auto log_it = tablet_to_log.find(tablet_id);
                if (log_it == tablet_to_log.end()) {
                    return Status::Corruption(fmt::format("missing unshare txn log for tablet {}", tablet_id));
                }
                const auto* txn_log = log_it->second;
                // A tablet that took the parallel path reports one OpParallelCompaction holding
                // every subtask's OpCompaction instead of a single top-level one. Both shapes are
                // valid UNSHARE output, so validate against the flattened subtask list.
                std::vector<const TxnLogPB::OpCompaction*> compactions;
                if (txn_log->has_op_compaction()) {
                    compactions.push_back(&txn_log->op_compaction());
                } else if (txn_log->has_op_parallel_compaction()) {
                    for (const auto& subtask : txn_log->op_parallel_compaction().subtask_compactions()) {
                        compactions.push_back(&subtask);
                    }
                    if (compactions.empty()) {
                        return Status::Corruption(fmt::format(
                                "unshare txn log for tablet {} has an empty parallel compaction", tablet_id));
                    }
                } else {
                    return Status::Corruption(fmt::format(
                            "unshare txn log for tablet {} has neither op_compaction nor op_parallel_compaction",
                            tablet_id));
                }

                std::unordered_set<uint32_t> selected;
                for (const auto* compaction : compactions) {
                    for (const auto& segment : compaction->output_rowset().segment_metas()) {
                        if (segment.shared()) {
                            return Status::Corruption(fmt::format(
                                    "unshare output for tablet {} still contains a shared segment", tablet_id));
                        }
                    }
                    selected.insert(compaction->input_rowsets().begin(), compaction->input_rowsets().end());
                }

                ASSIGN_OR_RETURN(auto metadata, tablet_mgr->get_tablet_metadata(tablet_id, compact_request.version()));
                for (const auto& rowset : metadata->rowsets()) {
                    const bool contains_shared =
                            std::any_of(rowset.segment_metas().begin(), rowset.segment_metas().end(),
                                        [](const SegmentMetadataPB& segment) { return segment.shared(); });
                    if (contains_shared && !selected.contains(rowset.id())) {
                        return Status::Corruption(
                                fmt::format("unshare result for tablet {} did not rewrite shared rowset {}", tablet_id,
                                            rowset.id()));
                    }
                }
            }
        }
        return Status::OK();
    }

    void write_combined_txn_log(ExecEnv* env, const AggregateCompactRequest& request) {
        if (final_status.ok()) {
            VLOG(2) << "Write combined txn log. pb=" << combined_txn_log.ShortDebugString();
            auto thread_pool = env->execution_services().put_combined_txn_log_thread_pool;
            if (UNLIKELY(thread_pool == nullptr)) {
                final_status = Status::InternalError("can not find put_combined_txn_log thread pool");
            } else {
                auto latch = BThreadCountDownLatch(1);
                auto task = std::make_shared<CancellableRunnable>(
                        [&] {
                            DeferOp defer([&] { latch.count_down(); });
                            auto* tablet_mgr = StorageEnv::GetInstance()->lake_tablet_manager();
                            final_status = validate_unshare_result(tablet_mgr, request);
                            if (final_status.ok()) {
                                final_status = starrocks::write_combined_txn_log(combined_txn_log);
                            }
                        },
                        [&] {
                            final_status = Status::Cancelled("write combined_txn_log task has been cancelled");
                            LOG(WARNING) << final_status;
                            latch.count_down();
                        });
                Status submit_st = thread_pool->submit(std::move(task));
                if (!submit_st.ok()) {
                    LOG(WARNING) << "Fail to submit write combined_txn_log task";
                    final_status = submit_st;
                    latch.count_down();
                }
                latch.wait();
            }
        } else {
            g_aggregate_compaction_failed_tasks << 1;
        }
        g_aggregate_compaction_write_meta_latency << (butil::gettimeofday_us() - begin_us);
        g_aggregate_compaction_total_tasks << 1;
    }
};

static void aggregate_compact_cb(brpc::Controller* cntl, CompactResponse* response,
                                 AggregateCompactContext* ac_context) {
    // no need to release cntl and response here.
    // the resource will be release after all compact request finished.
    DeferOp defer([&]() { ac_context->count_down(); });

    // 2. check status
    if (cntl->Failed()) {
        ac_context->handle_failure(fmt::format("fail to call compact, error={}, error_text={}",
                                               berror(cntl->ErrorCode()), cntl->ErrorText()));
        return;
    } else if (response->status().status_code() != 0) {
        std::string msg;
        for (const auto& str : response->status().error_msgs()) {
            msg += str;
        }
        ac_context->handle_failure(msg);
        return;
    }

    // 3. collect txn logs
    ac_context->collect_txnlogs(response);

    // 4. collect compact stats
    ac_context->collect_compact_stats(response);
}

void LakeServiceImpl::aggregate_compact(::google::protobuf::RpcController* controller,
                                        const ::starrocks::AggregateCompactRequest* request,
                                        ::starrocks::CompactResponse* response, ::google::protobuf::Closure* done) {
    brpc::ClosureGuard guard(done);
    auto cntl = static_cast<brpc::Controller*>(controller);

    if (request->requests_size() == 0) {
        cntl->SetFailed("empty requests");
        return;
    }
    if (request->compute_nodes_size() != request->requests_size()) {
        cntl->SetFailed("compute nodes size not equal to requests size");
        return;
    }

    AggregateCompactContext ac_context(request->partition_id());
    ac_context.latch = std::make_unique<BThreadCountDownLatch>(request->requests_size());
    ac_context.final_response = response;

    for (int i = 0; i < request->requests_size(); i++) {
        if (!ac_context.final_status.ok()) {
            // skip next request if previous request failed
            ac_context.count_down();
            continue;
        }
        const auto& single_req = request->requests(i);
        const auto& compute_node = request->compute_nodes(i);
        if (!compute_node.has_host() || !compute_node.has_brpc_port()) {
            ac_context.handle_failure("compute node missing host/port");
            ac_context.count_down();
            continue;
        }

        auto res = LakeServiceBrpcStubCache::getInstance()->get_stub(compute_node.host(), compute_node.brpc_port());
        if (!res.ok()) {
            LOG(WARNING) << "aggregate compact failed because get stub failed: " << res.status();
            ac_context.handle_failure(fmt::format("get stub failed: {}", res.status().to_string()));
            ac_context.count_down();
            continue;
        }

        auto node_cntl = std::make_unique<brpc::Controller>();
        auto node_resp = std::make_unique<CompactResponse>();
        node_cntl->set_timeout_ms(single_req.timeout_ms());
        ac_context.add_compact_request_ctx(std::move(node_cntl), std::move(node_resp));

        auto* cntl_ptr = ac_context.compact_request_ctx.back().cntl.get();
        auto* resp_ptr = ac_context.compact_request_ctx.back().resp.get();
        (*res)->compact(cntl_ptr, &single_req, resp_ptr,
                        brpc::NewCallback(aggregate_compact_cb, cntl_ptr, resp_ptr, &ac_context));
    }

    // wait for all tasks to finish
    ac_context.wait();

    // write combined txn log
    ac_context.write_combined_txn_log(_env, *request);

    // fill response
    ac_context.final_status.to_protobuf(response->mutable_status());
}

void LakeServiceImpl::abort_compaction(::google::protobuf::RpcController* controller,
                                       const ::starrocks::AbortCompactionRequest* request,
                                       ::starrocks::AbortCompactionResponse* response,
                                       ::google::protobuf::Closure* done) {
    TEST_SYNC_POINT("LakeServiceImpl::abort_compaction:enter");

    brpc::ClosureGuard guard(done);
    auto cntl = static_cast<brpc::Controller*>(controller);

    if (!request->has_txn_id()) {
        cntl->SetFailed("missing txn_id");
        return;
    }

    auto scheduler = _tablet_mgr->compaction_scheduler();
    auto st = scheduler->abort(request->txn_id());
    TEST_SYNC_POINT("LakeServiceImpl::abort_compaction:aborted");
    st.to_protobuf(response->mutable_status());
}

void LakeServiceImpl::drop_tablet_cache(::google::protobuf::RpcController* controller,
                                        const ::starrocks::DropTabletCacheRequest* request,
                                        ::starrocks::DropTabletCacheResponse* response,
                                        ::google::protobuf::Closure* done) {
    brpc::ClosureGuard guard(done);
    auto cntl = static_cast<brpc::Controller*>(controller);

    if (request->tablets_size() == 0) {
        cntl->SetFailed("missing tablets");
        return;
    }

    auto thread_pool = delete_tablet_thread_pool(_env);
    TEST_SYNC_POINT_CALLBACK("LakeServiceImpl::drop_tablet_cache:thread_pool", &thread_pool);
    if (UNLIKELY(thread_pool == nullptr)) {
        cntl->SetFailed("no thread pool to run task");
        return;
    }

    // Version 1 is the initial empty metadata, with nothing to drop. A request with only such tablets, as for a
    // partition that was never loaded, answers at once instead of waiting for the pool.
    std::vector<std::pair<int64_t, int64_t>> tablets;
    tablets.reserve(request->tablets_size());
    for (const auto& tablet : request->tablets()) {
        if (tablet.version() > 1) {
            tablets.emplace_back(tablet.tablet_id(), tablet.version());
        }
    }
    if (tablets.empty()) {
        Status::OK().to_protobuf(response->mutable_status());
        return;
    }

    // The CLONE pool also runs drop_table and delete_tablet. Evicting the cache is best effort, so at most two requests
    // are on the pool at a time and one of its threads stays free for that work. The other requests wait here, where
    // they take neither a thread nor a slot of its queue, for at most 10 seconds; a request that has not got its turn
    // by then leaves the files to the cache's own eviction.
    constexpr int kMaxRequestsOnPool = 2;
    int64_t max_wait_ms = 10 * 1000;
    TEST_SYNC_POINT_CALLBACK("LakeServiceImpl::drop_tablet_cache:max_wait_ms", &max_wait_ms);
    const int64_t wait_deadline_ms = butil::gettimeofday_ms() + max_wait_ms;
    {
        std::unique_lock lock(_dropping_cache_mutex);
        while (_cache_drops_on_pool >= std::clamp(thread_pool->max_threads() - 1, 1, kMaxRequestsOnPool)) {
            const int64_t wait_ms = wait_deadline_ms - butil::gettimeofday_ms();
            if (wait_ms <= 0) {
                lock.unlock();
                auto wait_status = Status::TimedOut("too many drop tablet cache requests are running");
                VLOG(3) << "Skip dropping the cache of " << tablets.size() << " tablets: " << wait_status;
                wait_status.to_protobuf(response->mutable_status());
                return;
            }
            TEST_SYNC_POINT("LakeServiceImpl::drop_tablet_cache:wait_for_pool");
            _cache_drop_finished.wait_for(lock, wait_ms * 1000);
        }
        _cache_drops_on_pool++;
    }
    DeferOp release_pool_slot([&] {
        std::lock_guard l(_dropping_cache_mutex);
        _cache_drops_on_pool--;
        _cache_drop_finished.notify_one();
    });

    Status task_status;
    auto latch = BThreadCountDownLatch(1);
    auto task = std::make_shared<CancellableRunnable>(
            [&] {
                DeferOp defer([&] { latch.count_down(); });
                TEST_SYNC_POINT("LakeServiceImpl::drop_tablet_cache:task_run");
                for (const auto& [tablet_id, version] : tablets) {
                    lake::drop_tablet_cache(_tablet_mgr, tablet_id, version);
                }
            },
            [&] {
                task_status = Status::Cancelled("drop tablet cache task has been cancelled");
                LOG(WARNING) << task_status;
                latch.count_down();
            });
    auto st = thread_pool->submit(std::move(task));
    if (!st.ok()) {
        LOG(WARNING) << "Fail to submit drop tablet cache task: " << st << " tablets=" << tablets.size()
                     << " queued_tasks=" << thread_pool->num_queued_tasks();
        task_status = st;
        latch.count_down();
    }

    latch.wait();
    task_status.to_protobuf(response->mutable_status());
}

void LakeServiceImpl::vacuum(::google::protobuf::RpcController* controller, const ::starrocks::VacuumRequest* request,
                             ::starrocks::VacuumResponse* response, ::google::protobuf::Closure* done) {
    static bthread::Mutex s_mtx;
    static std::unordered_set<int64_t> s_vacuuming_partitions;

    brpc::ClosureGuard guard(done);
    auto cntl = static_cast<brpc::Controller*>(controller);
    auto thread_pool = vacuum_thread_pool(_env);
    if (UNLIKELY(thread_pool == nullptr)) {
        cntl->SetFailed("vacuum thread pool is null");
        return;
    }

    if (request->partition_id() > 0) {
        std::lock_guard l(s_mtx);
        if (!s_vacuuming_partitions.insert(request->partition_id()).second) {
            TEST_SYNC_POINT("LakeServiceImpl::vacuum:1");
            LOG(INFO) << "Ignored duplicate vacuum request of partition " << request->partition_id();
            cntl->SetFailed(fmt::format("duplicated vacuum request of partition {}", request->partition_id()));
            return;
        }
    }

    DeferOp defer([&]() {
        if (request->partition_id() > 0) {
            std::lock_guard l(s_mtx);
            s_vacuuming_partitions.erase(request->partition_id());
        }
    });

    TEST_SYNC_POINT("LakeServiceImpl::vacuum:2");

    // Anchor the deadline at the time the request is received: the FE caller waits at most
    // |timeout_ms| from now, so once the deadline passes (whether the task waited in the
    // thread pool queue or is in the middle of vacuuming) the task aborts itself instead of
    // keeping a vacuum worker occupied for a response nobody reads. Requests without the
    // field (older FE versions) carry no deadline and run to completion as before, and
    // setting |lake_vacuum_enable_task_timeout| to false disables the deadline entirely.
    int64_t deadline_ms = 0;
    if (config::lake_vacuum_enable_task_timeout && request->has_timeout_ms() && request->timeout_ms() > 0) {
        deadline_ms = butil::gettimeofday_ms() + request->timeout_ms();
    }

    auto latch = BThreadCountDownLatch(1);
    auto task = std::make_shared<CancellableRunnable>(
            [&] {
                DeferOp defer([&] { latch.count_down(); });
                lake::vacuum(_tablet_mgr, *request, response, deadline_ms);
            },
            [&] {
                Status st = Status::Cancelled("vacuum task has been cancelled");
                LOG(WARNING) << st;
                st.to_protobuf(response->mutable_status());
                latch.count_down();
            });
    auto st = thread_pool->submit(std::move(task));
    if (!st.ok()) {
        LOG(WARNING) << "Fail to submit vacuum task: " << st;
        st.to_protobuf(response->mutable_status());
        latch.count_down();
    }

    latch.wait();
}

void LakeServiceImpl::vacuum_full(::google::protobuf::RpcController* controller,
                                  const ::starrocks::VacuumFullRequest* request,
                                  ::starrocks::VacuumFullResponse* response, ::google::protobuf::Closure* done) {
    brpc::ClosureGuard guard(done);
    auto cntl = static_cast<brpc::Controller*>(controller);
    auto thread_pool = vacuum_thread_pool(_env);
    if (UNLIKELY(thread_pool == nullptr)) {
        cntl->SetFailed("full vacuum thread pool is null");
        return;
    }
    auto latch = BThreadCountDownLatch(1);
    auto task = std::make_shared<CancellableRunnable>(
            [&] {
                DeferOp defer([&] { latch.count_down(); });
                lake::vacuum_full(_tablet_mgr, *request, response);
            },
            [&] {
                Status st = Status::Cancelled("full vacuum task has been cancelled");
                st.to_protobuf(response->mutable_status());
                latch.count_down();
            });
    auto st = thread_pool->submit(std::move(task));
    if (!st.ok()) {
        LOG(WARNING) << "Fail to submit vacuum task: " << st;
        st.to_protobuf(response->mutable_status());
        latch.count_down();
    }

    latch.wait();
}

// Check missing files, like segment, delete vector, pk index sst, cols file
static Status check_missing_files(const TabletMetadata& metadata, const lake::TabletManager* tablet_mgr,
                                  ::starrocks::TabletMetadataEntry* entry,
                                  std::unordered_set<std::string>& known_existing_files,
                                  std::unordered_set<std::string>& known_missing_files) {
    std::unordered_set<std::string> missing_files;
    std::shared_ptr<FileSystem> fs = nullptr;
    auto check_file = [&](const std::string& path, const std::string& filename) -> Status {
        if (known_existing_files.count(filename)) {
            return Status::OK();
        }
        if (known_missing_files.count(filename)) {
            missing_files.emplace(filename);
            return Status::OK();
        }
        if (fs == nullptr) {
            ASSIGN_OR_RETURN(fs, FileSystemFactory::CreateSharedFromString(path));
        }
        auto st = fs->path_exists(path);
        if (st.is_not_found()) {
            known_missing_files.emplace(filename);
            missing_files.emplace(filename);
        } else if (!st.ok()) {
            return st;
        } else {
            known_existing_files.emplace(filename);
        }
        return Status::OK();
    };

    auto tablet_id = metadata.id();

    // segment
    for (const auto& rowset : metadata.rowsets()) {
        for (const auto& segment_metadata : rowset.segment_metas()) {
            const auto& seg_name = segment_metadata.filename();
            RETURN_IF_ERROR(check_file(tablet_mgr->segment_location(tablet_id, seg_name), seg_name));
        }
    }

    // delete vector
    if (metadata.has_delvec_meta()) {
        for (const auto& [_, file_meta] : metadata.delvec_meta().version_to_file()) {
            RETURN_IF_ERROR(check_file(tablet_mgr->delvec_location(tablet_id, file_meta.name()), file_meta.name()));
        }
    }

    // pk index sst
    if (metadata.has_sstable_meta()) {
        for (const auto& sst : metadata.sstable_meta().sstables()) {
            RETURN_IF_ERROR(check_file(tablet_mgr->sst_location(tablet_id, sst.filename()), sst.filename()));
        }
    }

    // cols
    if (metadata.has_dcg_meta()) {
        for (const auto& [_, dcg_ver] : metadata.dcg_meta().dcgs()) {
            for (const auto& filename : dcg_ver.column_files()) {
                RETURN_IF_ERROR(check_file(tablet_mgr->segment_location(tablet_id, filename), filename));
            }
        }
    }

    for (const auto& filename : missing_files) {
        entry->add_missing_files(filename);
    }
    return Status::OK();
}

// Get metadatas for a list of tablets within a specified version range.
// This function supports concurrent processing of tablet metadata fetch tasks.
void LakeServiceImpl::get_tablet_metadatas(::google::protobuf::RpcController* controller,
                                           const ::starrocks::GetTabletMetadatasRequest* request,
                                           ::starrocks::GetTabletMetadatasResponse* response,
                                           ::google::protobuf::Closure* done) {
    brpc::ClosureGuard guard(done);

    if (request->tablet_ids_size() == 0) {
        Status::InvalidArgument("missing tablet_ids").to_protobuf(response->mutable_status());
        return;
    }
    if (!request->has_max_version()) {
        Status::InvalidArgument("missing max_version").to_protobuf(response->mutable_status());
        return;
    }
    if (!request->has_min_version()) {
        Status::InvalidArgument("missing min_version").to_protobuf(response->mutable_status());
        return;
    }
    if (request->max_version() < request->min_version()) {
        Status::InvalidArgument("max_version should be >= min_version").to_protobuf(response->mutable_status());
        return;
    }
    auto thread_pool = _env->lake_services().lake_metadata_fetch_thread_pool;
    TEST_SYNC_POINT_CALLBACK("LakeServiceImpl::get_tablet_metadatas:thread_pool", &thread_pool);
    if (UNLIKELY(thread_pool == nullptr)) {
        Status::ServiceUnavailable("lake metadata fetch thread pool is null").to_protobuf(response->mutable_status());
        return;
    }

    Status::OK().to_protobuf(response->mutable_status());
    auto latch = BThreadCountDownLatch(request->tablet_ids_size());
    int64_t max_version = request->max_version();
    int64_t min_version = request->min_version();
    bool enable_check_missing_files = request->has_check_missing_files() && request->check_missing_files();

    response->mutable_tablet_results()->Reserve(request->tablet_ids_size());
    for (int i = 0; i < request->tablet_ids_size(); ++i) {
        response->add_tablet_results();
    }

    // traverse each tablet_id and submit get tablet metadatas task
    for (int i = 0; i < request->tablet_ids_size(); ++i) {
        auto tablet_id = request->tablet_ids(i);
        auto* tablet_result = response->mutable_tablet_results(i);
        tablet_result->set_tablet_id(tablet_id);

        auto task = std::make_shared<CancellableRunnable>(
                [&, tablet_id, max_version, min_version, tablet_result] {
                    DeferOp defer([&] { latch.count_down(); });

                    // Cache file existence check results across versions to avoid redundant
                    // object storage accesses. Higher versions are built on lower versions,
                    // so files in higher versions are very likely present in lower versions too.
                    std::unordered_set<std::string> known_existing_files;
                    std::unordered_set<std::string> known_missing_files;

                    // get tablet metadatas within the specified version range
                    for (int64_t version = max_version; version >= min_version; --version) {
                        // don't fill meta cache to avoid polluting the cache
                        lake::CacheOptions cache_opts{.fill_meta_cache = false, .fill_data_cache = true};
                        auto tablet_metadata_or = _tablet_mgr->get_tablet_metadata(tablet_id, version, cache_opts);
                        const auto& st = tablet_metadata_or.status();
                        if (st.ok()) {
                            const auto& tablet_metadata = tablet_metadata_or.value();
                            auto* entry = tablet_result->add_metadata_entries();
                            entry->mutable_metadata()->CopyFrom(*tablet_metadata);

                            if (enable_check_missing_files) {
                                auto check_st = check_missing_files(*tablet_metadata, _tablet_mgr, entry,
                                                                    known_existing_files, known_missing_files);
                                if (!check_st.ok()) {
                                    check_st.to_protobuf(tablet_result->mutable_status());
                                    return;
                                }
                            }
                        } else if (!st.is_not_found()) {
                            st.to_protobuf(tablet_result->mutable_status());
                            return;
                        }
                    }

                    if (tablet_result->metadata_entries_size() > 0) {
                        Status::OK().to_protobuf(tablet_result->mutable_status());
                    } else {
                        auto st = Status::NotFound(fmt::format("tablet {} metadata not found in version range [{}, {}]",
                                                               tablet_id, min_version, max_version));
                        st.to_protobuf(tablet_result->mutable_status());
                    }
                },
                [&, tablet_id, tablet_result] {
                    auto st = Status::Cancelled(
                            fmt::format("get tablet metadatas task has been cancelled. tablet: {}", tablet_id));
                    st.to_protobuf(tablet_result->mutable_status());
                    latch.count_down();
                });

        auto st = thread_pool->submit(std::move(task));
        if (!st.ok()) {
            st.to_protobuf(tablet_result->mutable_status());
            latch.count_down();
        }
    }

    latch.wait();

    // add a warning log if any tablets fail, show the first 10 failed tablets
    std::vector<std::string> messages;
    size_t failed_count = 0;
    for (const auto& tm : response->tablet_results()) {
        if (tm.status().status_code() != 0) {
            ++failed_count;
            if (messages.size() < 10) {
                std::string error_msg;
                for (const auto& msg : tm.status().error_msgs()) {
                    error_msg += msg;
                }
                messages.emplace_back(fmt::format("{{tablet_id: {}, status_code: {}, error_msg: {}}}", tm.tablet_id(),
                                                  tm.status().status_code(), error_msg));
            }
        }
    }
    if (!messages.empty()) {
        LOG(WARNING) << "Get tablet metadatas failed for " << failed_count << " tablets, the first " << messages.size()
                     << " tablets: [" << JoinStrings(messages, "; ") << "]";
    }
}

// clean up before repairing tablet metadata
// 1. drop local data cache
// 2. drop meta cache
// 3. drop bundle local data cache
// 4. clear primary key index
Status LakeServiceImpl::_cleanup_before_repair(const ::starrocks::RepairTabletMetadataRequest* request) {
    // we only need any tablet id to compute the bundle metadata location
    int64_t any_tablet_id = -1;
    // all tablets share the same version
    int64_t version = 0;
    for (const auto& metadata_pb : request->tablet_metadatas()) {
        auto tablet_id = metadata_pb.id();
        any_tablet_id = tablet_id;
        version = metadata_pb.version();
        auto tablet_metadata_location = _tablet_mgr->tablet_metadata_location(tablet_id, version);

        // drop local data cache
        auto st = _tablet_mgr->drop_local_cache(tablet_metadata_location);
        RETURN_IF(!st.ok() && !st.is_not_found(), st);

        // drop meta cache
        _tablet_mgr->metacache()->erase(lake::MetacacheKey::tablet_metadata(tablet_metadata_location));

        // clear primary key index
        if (metadata_pb.schema().keys_type() == PRIMARY_KEYS) {
            // remove from memory
            _tablet_mgr->primary_key_mgr()->unload_and_remove_primary_index(tablet_id);
            auto persistent_index_type = metadata_pb.persistent_index_type();

            // cloud native pk index does not need to rebuild
            if (persistent_index_type == PersistentIndexTypePB::LOCAL) {
                st = lake::LocalPkIndexManager::clear_persistent_index(tablet_id);
                RETURN_IF(!st.ok() && !st.is_not_found(), st);
            }
        }
    }

    // drop bundle local data cache
    auto bundle_location = _tablet_mgr->bundle_tablet_metadata_location(any_tablet_id, version);
    auto st = _tablet_mgr->drop_local_cache(bundle_location);
    return st.is_not_found() ? Status::OK() : st;
}

// Repair bundling or non-bundling tablet metadata for all tablets in one physical partition.
// 1. Receive a list of tablet metadatas sent from FE, check tablet metadatas.
// 2. Do some cleanup work, such as drop cache, clear primary key index.
// 3. Put the new metadatas through the tablet manager based on whether file bundling is enabled.
// This function supports concurrent processing of tablet metadata repair tasks.
void LakeServiceImpl::repair_tablet_metadata(::google::protobuf::RpcController* controller,
                                             const ::starrocks::RepairTabletMetadataRequest* request,
                                             ::starrocks::RepairTabletMetadataResponse* response,
                                             ::google::protobuf::Closure* done) {
    brpc::ClosureGuard guard(done);
    Status::OK().to_protobuf(response->mutable_status());

    // 1. check tablet metadatas
    if (request->tablet_metadatas_size() == 0) {
        Status::InvalidArgument("missing tablet_metadatas").to_protobuf(response->mutable_status());
        return;
    }

    std::unordered_set<int64_t> tablet_ids;
    int64_t version = 0;
    for (const auto& metadata_pb : request->tablet_metadatas()) {
        // check metadata have the same version
        if (version == 0) {
            version = metadata_pb.version();
            if (version <= 0) {
                Status::InvalidArgument(fmt::format("invalid version: {}", version))
                        .to_protobuf(response->mutable_status());
                return;
            }
        } else if (version != metadata_pb.version()) {
            Status::InvalidArgument("tablet metadatas should have the same version")
                    .to_protobuf(response->mutable_status());
            return;
        }

        // check duplicated tablet
        if (!tablet_ids.insert(metadata_pb.id()).second) {
            Status::InvalidArgument(fmt::format("duplicated tablet id: {}", metadata_pb.id()))
                    .to_protobuf(response->mutable_status());
            return;
        }
    }

    auto thread_pool = publish_version_thread_pool(_env);
    if (UNLIKELY(thread_pool == nullptr)) {
        Status::ServiceUnavailable("publish version thread pool is null").to_protobuf(response->mutable_status());
        return;
    }

    // 2. do some cleanup before repairing tablet metadata, such as drop local data cache and meta cache
    auto st = _cleanup_before_repair(request);
    if (!st.ok()) {
        // cleanup failure will affect correctness, so the rpc should fail immediately when cleanup fails
        st.to_protobuf(response->mutable_status());
        return;
    }

    // 3. put new tablet metadatas
    bool enable_file_bundling = request->has_enable_file_bundling() && request->enable_file_bundling();
    bool write_bundling_file = request->has_write_bundling_file() && request->write_bundling_file();
    if (enable_file_bundling && !write_bundling_file) {
        // if not write bundling file, only do some cleanup
        return;
    }

    if (enable_file_bundling) {
        // bundling tablet metadata
        std::map<int64_t, TabletMetadata> tablet_metadatas;
        for (const auto& metadata_pb : request->tablet_metadatas()) {
            tablet_metadatas.emplace(metadata_pb.id(), metadata_pb);
        }

        auto* repair_status = response->add_tablet_repair_statuses();
        // set tablet_id to 0 for bundling metadata
        repair_status->set_tablet_id(0);

        // submit one put bundling tablet metadata task
        auto latch = BThreadCountDownLatch(1);
        auto task = std::make_shared<CancellableRunnable>(
                [&, repair_status] {
                    DeferOp defer([&] { latch.count_down(); });
                    auto st = _tablet_mgr->put_bundle_tablet_metadata(tablet_metadatas);
                    st.to_protobuf(repair_status->mutable_status());
                },
                [&, version, repair_status] {
                    auto st = Status::Cancelled(fmt::format(
                            "repair bundling tablet metadata task has been cancelled. version: {}", version));
                    st.to_protobuf(repair_status->mutable_status());
                    latch.count_down();
                });

        auto st = thread_pool->submit(std::move(task));
        if (!st.ok()) {
            st.to_protobuf(repair_status->mutable_status());
            latch.count_down();
        }

        latch.wait();
    } else {
        // non-bundling tablet metadata
        // traverse each tablet metadata and submit put tablet metadata task
        auto latch = BThreadCountDownLatch(request->tablet_metadatas_size());
        response->mutable_tablet_repair_statuses()->Reserve(request->tablet_metadatas_size());
        for (const auto& metadata_pb : request->tablet_metadatas()) {
            auto tablet_id = metadata_pb.id();

            auto* repair_status = response->add_tablet_repair_statuses();
            repair_status->set_tablet_id(tablet_id);

            auto task = std::make_shared<CancellableRunnable>(
                    [&, metadata_pb, repair_status] {
                        DeferOp defer([&] { latch.count_down(); });
                        // The repaired metadata arrives over RPC and may be legacy-shaped (produced by a
                        // pre-feature BE during a mixed-version upgrade); normalize it on entry like every
                        // other foreign-metadata persist path (after-load extends + back-fills segment_metas
                        // from the legacy arrays) so put_tablet_metadata's no-extend dual-write before-save
                        // cannot drop segment names. (The bundling branch above gets this via
                        // put_bundle_tablet_metadata.)
                        auto metadata_ptr = std::make_shared<TabletMetadataPB>(metadata_pb);
                        lake::normalize_tablet_metadata_after_load(metadata_ptr.get());
                        auto st = _tablet_mgr->put_tablet_metadata(metadata_ptr);
                        st.to_protobuf(repair_status->mutable_status());
                    },
                    [&, tablet_id, repair_status] {
                        auto st = Status::Cancelled(
                                fmt::format("repair tablet metadata task has been cancelled. tablet: {}", tablet_id));
                        st.to_protobuf(repair_status->mutable_status());
                        latch.count_down();
                    });

            auto st = thread_pool->submit(std::move(task));
            if (!st.ok()) {
                st.to_protobuf(repair_status->mutable_status());
                latch.count_down();
            }
        }

        latch.wait();
    }

    // add a warning log if any tablets fail, at most 10 failed tablets
    std::vector<std::string> messages;
    size_t failed_count = 0;
    for (const auto& tr : response->tablet_repair_statuses()) {
        if (tr.status().status_code() != 0) {
            ++failed_count;
            if (messages.size() < 10) {
                std::string error_msg;
                for (const auto& msg : tr.status().error_msgs()) {
                    error_msg += msg;
                }
                messages.emplace_back(fmt::format("{{tablet_id: {}, status_code: {}, error_msg: {}}}", tr.tablet_id(),
                                                  tr.status().status_code(), error_msg));
            }
        }
    }
    if (!messages.empty()) {
        std::string file_bundling_msg = enable_file_bundling ? "bundling" : "non-bundling";
        LOG(WARNING) << "Repair " << file_bundling_msg << " tablet metadata failed for " << failed_count
                     << " tablets, the first " << messages.size() << " tablets: [" << JoinStrings(messages, "; ")
                     << "]";
    }
}

void LakeServiceImpl::build_vector_index(::google::protobuf::RpcController* controller,
                                         const ::starrocks::BuildVectorIndexRequest* request,
                                         ::starrocks::BuildVectorIndexResponse* response,
                                         ::google::protobuf::Closure* done) {
    brpc::ClosureGuard guard(done);
    auto cntl = static_cast<brpc::Controller*>(controller);

    if (!request->has_tablet_id()) {
        cntl->SetFailed("missing tablet_id");
        return;
    }
    if (!request->has_version()) {
        cntl->SetFailed("missing version");
        return;
    }

    auto thread_pool = vector_index_build_thread_pool(_env);
    if (UNLIKELY(thread_pool == nullptr)) {
        cntl->SetFailed("no thread pool to run vector index build task");
        return;
    }

    // Adaptive sizing: pool_size * omp_threads <= nproc * cpu_ratio.
    const int nproc = CpuInfo::num_cores();
    const int budget = std::max(2, static_cast<int>(nproc * config::vector_index_build_max_cpu_ratio));
    const int configured_omp = std::max(1, static_cast<int>(config::config_vector_index_build_concurrency));
    const int effective_pool = std::max(1, budget / configured_omp);
    const int effective_omp = std::min(configured_omp, std::max(1, budget / effective_pool));
    if (thread_pool->max_threads() != effective_pool) {
        auto st = thread_pool->update_max_threads(effective_pool);
        if (UNLIKELY(!st.ok())) {
            LOG(WARNING) << "build_vector_index: failed to resize thread pool from " << thread_pool->max_threads()
                         << " to " << effective_pool << ", tablet=" << request->tablet_id()
                         << ", version=" << request->version() << ", error=" << st;
            st.to_protobuf(response->mutable_status());
            return;
        }
    }

    LOG(INFO) << "build_vector_index RPC: tablet=" << request->tablet_id() << " version=" << request->version();

    // Tablet-level dedup
    {
        std::lock_guard lock(_building_vi_mutex);
        if (_building_vi_tablets.count(request->tablet_id())) {
            Status::ResourceBusy("vector index build already in progress").to_protobuf(response->mutable_status());
            return;
        }
        _building_vi_tablets.insert(request->tablet_id());
    }
    DeferOp remove_building([&] {
        std::lock_guard lock(_building_vi_mutex);
        _building_vi_tablets.erase(request->tablet_id());
    });

    lake::VectorIndexBuildTask build_task(_tablet_mgr);
    build_task.set_omp_threads(effective_omp);
    auto prepare_st = build_task.prepare(*request);
    if (!prepare_st.ok()) {
        prepare_st.to_protobuf(response->mutable_status());
        return;
    }

    size_t work_count = build_task.work_count();
    std::vector<Status> segment_results(work_count);

    if (work_count > 0) {
        auto latch = BThreadCountDownLatch(work_count);
        for (size_t i = 0; i < work_count; i++) {
            auto seg_task = std::make_shared<CancellableRunnable>(
                    [&, i] {
                        DeferOp defer([&] { latch.count_down(); });
                        segment_results[i] = build_task.build_one_segment(i);
                        if (!segment_results[i].ok()) {
                            LOG(WARNING) << "VectorIndexBuildTask: tablet=" << build_task.tablet_id() << " segment["
                                         << i << "] failed: " << segment_results[i];
                        }
                    },
                    [&, i] {
                        segment_results[i] = Status::Cancelled("vector index segment build cancelled");
                        latch.count_down();
                    });
            auto st = thread_pool->submit(std::move(seg_task));
            if (!st.ok()) {
                segment_results[i] = st;
                latch.count_down();
            }
        }
        latch.wait();
    }

    int failed_count = 0;
    for (const auto& st : segment_results) {
        if (!st.ok()) {
            failed_count++;
        }
    }
    int64_t new_built_version = build_task.compute_built_version(segment_results);
    response->set_new_built_version(new_built_version);
    LOG(INFO) << "build_vector_index: tablet=" << request->tablet_id() << " new_built_version=" << new_built_version
              << " segments_built=" << (work_count - failed_count) << " segments_failed=" << failed_count;
    Status::OK().to_protobuf(response->mutable_status());
}

} // namespace starrocks
