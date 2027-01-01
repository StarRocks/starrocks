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

#include "storage/lake/vacuum.h"

#include <butil/fast_rand.h>
#include <butil/time.h>
#include <bvar/bvar.h>
#include <fmt/format.h>

#include <algorithm>
#include <map>
#include <optional>
#include <set>
#include <string_view>
#include <unordered_map>
#include <unordered_set>

#include "base/container/raw_container.h"
#include "base/testutil/sync_point.h"
#include "base/utility/defer_op.h"
#include "common/config_lake_fwd.h"
#include "common/process_exit.h"
#include "common/status.h"
#include "common/storage_path_constants.h"
#include "fs/fs.h"
#include "fs/fs_factory.h"
#include "gutil/stl_util.h"
#include "gutil/strings/numbers.h"
#include "gutil/strings/util.h"
#include "storage/lake/filenames.h"
#include "storage/lake/join_path.h"
#include "storage/lake/lake_proto_normalizer.h"
#include "storage/lake/location_provider.h"
#include "storage/lake/meta_file.h"
#include "storage/lake/metacache.h"
#include "storage/lake/primary_key_manager.h"
#include "storage/lake/tablet_manager.h"
#include "storage/lake/tablet_metadata.h"
#include "storage/lake/tablet_retain_info.h"
#include "storage/protobuf_file.h"
#include "storage/storage_cleanup_executor.h"
#include "storage/storage_engine.h"

namespace starrocks::lake {

struct VacuumTabletMetaVerionRange {
    // range is [min_version, max_version)
    int64_t min_version = 0;
    int64_t max_version = 0;
    // When false (legacy unbounded pass): every tablet walks down to its true chain bottom, so the
    // partition-level deletable low end is the deepest any tablet reached -> take the MIN of the lows.
    // When true (bounded incremental round): tablets stop at different versions when the per-round
    // version budget runs out, and a tablet that stopped early has NOT yet collected the metadata
    // below where it stopped. Deleting the bundled metadata below that point would strand its chain,
    // so the deletable low end must be the INTERSECTION across tablets -> take the MAX of the lows.
    // The high end is always the low watermark (MIN) in both modes: never delete at/above a version
    // any tablet still retains.
    bool intersect_low = false;

    // True when nothing is deletable: either no tablet ever merged a range (the initial {0, 0} -- e.g.
    // the grace period stopped every tablet from advancing), or the merged range came out degenerate
    // (low >= high, e.g. an empty intersection across tablets). Callers must check this before acting
    // on |min_version| / |max_version|: on an empty range they carry no meaning.
    bool empty() const { return min_version >= max_version; }

    /*
    * if tablet a has version range [1, ..., 10) ,
    * and tablet b has version range [5, ..., 15),
    * then the merged version range is [1, ..., 10)
    *
    * The merge will calc the range of these two tablets both can delete,
    */
    void merge(int64_t min, int64_t max) {
        if (min_version == 0 && max_version == 0) {
            min_version = min;
            max_version = max;
        } else {
            min_version = intersect_low ? std::max(min_version, min) : std::min(min_version, min);
            // get the low watermark of the max version
            max_version = std::min(max_version, max);
        }
    }
};

static StorageCleanupExecutor* storage_cleanup_executor() {
    return StorageEngine::instance()->storage_cleanup_executor();
}

#ifndef BE_TEST
static StorageCleanupExecutor* storage_cleanup_executor_for_metrics() {
    auto* engine = StorageEngine::instance();
    return engine == nullptr ? nullptr : engine->storage_cleanup_executor();
}
#endif

static int get_num_delete_file_queued_tasks(void*) {
#ifndef BE_TEST
    auto* executor = storage_cleanup_executor_for_metrics();
    return executor == nullptr ? 0 : executor->num_queued_tasks();
#else
    return 0;
#endif
}

static int get_num_active_file_queued_tasks(void*) {
#ifndef BE_TEST
    auto* executor = storage_cleanup_executor_for_metrics();
    return executor == nullptr ? 0 : executor->active_threads();
#else
    return 0;
#endif
}

static bvar::LatencyRecorder g_del_file_latency("lake_vacuum_del_file"); // unit: us
static bvar::Adder<uint64_t> g_del_fails("lake_vacuum_del_file_fails");
static bvar::Adder<uint64_t> g_deleted_files("lake_vacuum_deleted_files");
static bvar::LatencyRecorder g_metadata_travel_latency("lake_vacuum_metadata_travel"); // unit: ms
static bvar::LatencyRecorder g_vacuum_txnlog_latency("lake_vacuum_delete_txnlog");
static bvar::LatencyRecorder g_vacuum_load_spill_latency("lake_vacuum_load_spill");
static bvar::Adder<uint64_t> g_vacuum_load_spill_deleted_files("lake_vacuum_load_spill_deleted_files");
static bvar::PassiveStatus<int> g_queued_delete_file_tasks("lake_vacuum_queued_delete_file_tasks",
                                                           get_num_delete_file_queued_tasks, nullptr);
static bvar::PassiveStatus<int> g_active_delete_file_tasks("lake_vacuum_active_delete_file_tasks",
                                                           get_num_active_file_queued_tasks, nullptr);

// Recent (60s) mean of files-per-batch across DeleteObjects calls. The IntRecorder is wrapped
// in a Window so the exposed value tracks current batch size after
// lake_vacuum_min_batch_delete_size tuning instead of the lifetime average dominated by
// historical samples. Recording happens once per logical batch (before retries) so that retried
// batches do not contribute duplicate samples that would bias the mean during throttling -- the
// very condition operators are trying to read.
static bvar::IntRecorder g_del_file_batch_size;
static bvar::Window<bvar::IntRecorder> g_del_file_batch_size_minute("lake_vacuum", "del_file_batch_size_minute",
                                                                    &g_del_file_batch_size, 60);

// Number of delete retries triggered in the last 60s. Surfaces transient throttling
// pressure (S3 RequestRate / try-again responses) and validates that jitter / backoff
// tuning actually reduces retry frequency.
static bvar::Adder<uint64_t> g_del_file_retries;
static bvar::Window<bvar::Adder<uint64_t>> g_del_file_retries_minute("lake_vacuum", "del_file_retries_minute",
                                                                     &g_del_file_retries, 60);

// Decorrelated jitter (AWS Architecture Blog "Exponential Backoff And Jitter"):
//   next_delay = min(cap, rand([base, last_delay * 3]))
// where cap = base * 2^max_retries.
//
// Pure helper: all knobs (base, max_retries) are passed in by the caller so the function has no
// hidden dependencies on global config and is trivial to unit-test. Caller passes
// last_delay (= base on the first attempt) and feeds the returned value back on the next call.
//
// Compared to deterministic backoff, retry timestamps of independent CNs grow decorrelated over
// successive attempts even when they all start throttled at the same moment, keeping the
// per-prefix request rate below the remote storage's limit. The returned value is always
// in [base, cap], so the caller-configured minimum delay is preserved as a floor.
int64_t calculate_retry_delay(int64_t last_delay, int64_t base, int64_t max_retries) {
    int64_t cap = base * (1L << max_retries);
    int64_t upper = std::min(cap, last_delay * 3);
    if (upper <= base) {
        return base;
    }
    int64_t range = upper - base + 1;
    return base + static_cast<int64_t>(butil::fast_rand_less_than(range));
}

namespace {

static bool is_shared_segment(const RowsetMetadataPB& rowset, int index) {
    if (index >= rowset.segment_metas_size()) {
        return false;
    }
    const auto& segment_meta = rowset.segment_metas(index);
    return segment_meta.has_bundle_file_offset() || segment_meta.shared();
}

const char* const kDuplicateFilesError =
        "Duplicate files were returned from the remote storage. The most likely cause is an S3 or HDFS API "
        "compatibility issue with your remote storage implementation.";

std::future<Status> completed_future(Status value) {
    std::promise<Status> p;
    p.set_value(std::move(value));
    return p.get_future();
}

bool should_retry(const Status& st, int64_t attempted_retries) {
    if (attempted_retries >= config::lake_vacuum_retry_max_attempts) {
        return false;
    }
    if (st.is_resource_busy()) {
        return true;
    }
    auto message = st.message();
    return MatchPattern(message, config::lake_vacuum_retry_pattern.value());
}

// Returns Status::TimedOut once |deadline_ms| (milliseconds since the Epoch) has passed, and Status::Cancelled once
// the process is exiting (see check_vacuum_process_exit).
// deadline_ms <= 0 means no deadline. The deadline is anchored at the time the BE received
// the vacuum request, so it also expires for tasks that waited too long in the thread pool
// queue: by then the FE caller has given up waiting and would re-dispatch the partition,
// continuing would only keep a vacuum worker occupied for a response nobody reads.
Status check_vacuum_deadline(int64_t deadline_ms) {
    RETURN_IF_ERROR(check_vacuum_process_exit());
    if (deadline_ms <= 0) {
        return Status::OK();
    }
    int64_t now_ms = butil::gettimeofday_ms();
    TEST_SYNC_POINT_CALLBACK("vacuum:check_deadline", &now_ms);
    if (now_ms >= deadline_ms) {
        return Status::TimedOut(fmt::format("vacuum task deadline exceeded, now={}, deadline={}", now_ms, deadline_ms));
    }
    return Status::OK();
}

Status delete_files_with_retry(FileSystem* fs, std::span<const std::string> paths) {
    const int64_t base = config::lake_vacuum_retry_min_delay_ms;
    const int64_t max_retries = config::lake_vacuum_retry_max_attempts;
    int64_t last_delay = base;
    for (int64_t attempted_retries = 0; /**/; attempted_retries++) {
        auto st = fs->delete_files(paths);
        if (!st.ok() && should_retry(st, attempted_retries)) {
            g_del_file_retries << 1;
            last_delay = calculate_retry_delay(last_delay, base, max_retries);
            LOG(WARNING) << "Fail to delete: " << st << " will retry after " << last_delay << "ms";
            std::this_thread::sleep_for(std::chrono::milliseconds(last_delay));
        } else {
            return st;
        }
    }
}

} // namespace

Status check_vacuum_process_exit() {
    bool exiting = process_exit_in_progress();
    TEST_SYNC_POINT_CALLBACK("vacuum:check_process_exit", &exiting);
    return exiting ? Status::Cancelled("the process is exiting") : Status::OK();
}

// Batch delete files with specified FileSystem object |fs|
Status do_delete_files(FileSystem* fs, const std::vector<std::string>& paths) {
    if (UNLIKELY(paths.empty())) {
        return Status::OK();
    }

    auto delete_single_batch = [fs](std::span<const std::string> batch) -> Status {
        g_del_file_batch_size << batch.size();
        auto wait_duration = config::experimental_lake_wait_per_delete_ms;
        if (wait_duration > 0) {
            std::this_thread::sleep_for(std::chrono::milliseconds(wait_duration));
        }

        if (config::lake_print_delete_log) {
            for (size_t i = 0, n = batch.size(); i < n; i++) {
                LOG(INFO) << "Deleting " << batch[i] << "(" << (i + 1) << '/' << n << ')';
            }
        }

        auto t0 = butil::gettimeofday_us();
        auto st = delete_files_with_retry(fs, batch);
        if (st.ok()) {
            auto t1 = butil::gettimeofday_us();
            g_del_file_latency << (t1 - t0);
            g_deleted_files << batch.size();
            VLOG(5) << "Deleted " << batch.size() << " files cost " << (t1 - t0) << "us";
        } else {
            g_del_fails << 1;
            LOG(WARNING) << "Fail to delete: " << st;
        }
        return st;
    };

    auto batch_size = int64_t{config::lake_vacuum_min_batch_delete_size};
    auto batch_count = static_cast<int64_t>((paths.size() + batch_size - 1) / batch_size);
    for (auto i = int64_t{0}; i < batch_count; i++) {
        auto begin = paths.begin() + (i * batch_size);
        auto end = std::min(begin + batch_size, paths.end());
        RETURN_IF_ERROR(delete_single_batch(std::span<const std::string>(begin, end)));
    }
    return Status::OK();
}

// Batch delete files with automatically derived FileSystems.
// REQUIRE: All files in |paths| have the same file system scheme.
Status delete_files(const std::vector<std::string>& paths) {
    if (paths.empty()) {
        return Status::OK();
    }
    ASSIGN_OR_RETURN(auto fs, FileSystemFactory::CreateSharedFromString(paths[0]));
    return do_delete_files(fs.get(), paths);
}

void delete_files_async(std::vector<std::string> files_to_delete) {
    if (UNLIKELY(files_to_delete.empty())) {
        return;
    }
    auto task = [files_to_delete = std::move(files_to_delete)]() { (void)delete_files(files_to_delete); };
    auto st = storage_cleanup_executor()->submit(std::move(task));
    LOG_IF(ERROR, !st.ok()) << st;
}

static bvar::Adder<int64_t> g_garbage_cache_drop_files("lake_garbage_cache_drop_files");
static bvar::Adder<int64_t> g_garbage_cache_drop_failed("lake_garbage_cache_drop_failed");
static bvar::Adder<int64_t> g_garbage_cache_drop_rejected("lake_garbage_cache_drop_rejected");
static bvar::Adder<int64_t> g_garbage_cache_drop_skipped_shared("lake_garbage_cache_drop_skipped_shared");
static bvar::Adder<int64_t> g_garbage_cache_drop_skipped_live("lake_garbage_cache_drop_skipped_live");

void drop_local_cache_async(std::vector<std::string> paths) {
    if (paths.empty()) {
        return;
    }
    const auto count = paths.size();
    auto task = [paths = std::move(paths)]() mutable {
        for (auto& path : paths) {
            auto fs = FileSystemFactory::CreateSharedFromString(path);
            TEST_SYNC_POINT_CALLBACK("drop_local_cache_async:drop_local_cache", &path);
            auto st = fs.ok() ? (*fs)->drop_local_cache(path) : fs.status();
            TEST_SYNC_POINT_CALLBACK("drop_local_cache_async:result", &st);
            if (st.ok()) {
                g_garbage_cache_drop_files << 1;
            } else if (!st.is_not_found()) {
                g_garbage_cache_drop_failed << 1;
            }
        }
    };
    auto* executor = storage_cleanup_executor();
    Status st = executor ? Status::OK() : Status::ServiceUnavailable("storage cleanup executor unavailable");
    TEST_SYNC_POINT_CALLBACK("drop_local_cache_async:submit", &st);
    if (st.ok()) {
        st = executor->submit(std::move(task));
    }
    if (!st.ok()) {
        g_garbage_cache_drop_rejected << count;
    }
}

std::future<Status> delete_files_callable(std::vector<std::string> files_to_delete) {
    if (UNLIKELY(files_to_delete.empty())) {
        return completed_future(Status::OK());
    }
    return storage_cleanup_executor()->submit_callable(
            [files_to_delete = std::move(files_to_delete)]() { return delete_files(files_to_delete); });
}

void run_clear_task_async(std::function<void()> task) {
    auto st = storage_cleanup_executor()->submit(std::move(task));
    LOG_IF(ERROR, !st.ok()) << st;
}

// Reads |tablet_id|'s metadata at |version| for vacuum, resolving storage through |anchor_tablet_id|, a
// tablet of the same partition that this node preferably holds (see pick_local_anchor_tablet_id). The FE
// sends a file-bundling partition's whole tablet set to one aggregator node, which holds few of them, and
// resolving every other tablet through its own shard costs StarMgr GetShard RPCs on each read.
static StatusOr<TabletMetadataPtr> get_tablet_metadata_for_vacuum(TabletManager* tablet_mgr, int64_t anchor_tablet_id,
                                                                  int64_t tablet_id, int64_t version,
                                                                  bool fill_data_cache) {
    CacheOptions cache_opts{.fill_meta_cache = false, .fill_data_cache = fill_data_cache};
    return tablet_mgr->get_tablet_metadata_via_anchor(tablet_id, version, anchor_tablet_id, cache_opts);
}

void drop_garbage_file_cache(TabletManager* tablet_mgr, const TabletMetadataPB& base_metadata,
                             const TabletMetadataPB& new_metadata) {
    std::unordered_set<std::string> live;
    std::unordered_set<std::string> shared;
    std::unordered_set<std::string> candidates;
    auto record_rowset = [&](const RowsetMetadataPB& rowset, std::unordered_set<std::string>* names) {
        for (int i = 0; i < rowset.segment_metas_size(); ++i) {
            const auto& name = rowset.segment_metas(i).filename();
            if (names != nullptr) {
                names->insert(name);
            }
            if (is_shared_segment(rowset, i)) {
                shared.insert(name);
            }
        }
        for (const auto& file : rowset.del_files()) {
            if (names != nullptr) {
                names->insert(file.name());
            }
            if (file.shared()) {
                shared.insert(file.name());
            }
        }
    };
    // Keep shared provenance even when another garbage record for the same name lacks it.
    for (const auto& rowset : base_metadata.rowsets()) {
        record_rowset(rowset, nullptr);
    }
    for (const auto& rowset : new_metadata.rowsets()) {
        record_rowset(rowset, &live);
    }
    for (const auto& [_, file] : new_metadata.delvec_meta().version_to_file()) {
        live.insert(file.name());
    }
    for (const auto& file : new_metadata.sstable_meta().sstables()) {
        live.insert(file.filename());
    }
    for (const auto& [_, dcg] : new_metadata.dcg_meta().dcgs()) {
        live.insert(dcg.column_files().begin(), dcg.column_files().end());
    }
    for (const auto& file : new_metadata.orphan_files()) {
        candidates.insert(file.name());
        if (file.shared()) {
            shared.insert(file.name());
        }
    }
    for (const auto& rowset : new_metadata.compaction_inputs()) {
        record_rowset(rowset, &candidates);
    }
    for (const auto& [_, file] : base_metadata.delvec_meta().version_to_file()) {
        if (!live.contains(file.name())) {
            candidates.insert(file.name());
        }
        if (file.shared()) {
            shared.insert(file.name());
        }
    }
    for (const auto& file : base_metadata.sstable_meta().sstables()) {
        if (!live.contains(file.filename())) {
            candidates.insert(file.filename());
        }
        if (file.shared()) {
            shared.insert(file.filename());
        }
    }
    for (const auto& [_, dcg] : base_metadata.dcg_meta().dcgs()) {
        for (int i = 0; i < std::min(dcg.column_files_size(), dcg.shared_files_size()); ++i) {
            if (dcg.shared_files(i)) {
                shared.insert(dcg.column_files(i));
            }
        }
    }

    std::vector<std::string> paths;
    for (const auto& name : candidates) {
        if (live.contains(name)) {
            // Defensive invariant: producers should never mark a live file as garbage.
            g_garbage_cache_drop_skipped_live << 1;
        } else if (shared.contains(name)) {
            g_garbage_cache_drop_skipped_shared << 1;
        } else {
            // All lake data files (including del/delvec/SST/DCG/lcrm) share this directory.
            paths.emplace_back(tablet_mgr->segment_location(new_metadata.id(), name));
        }
    }
    drop_local_cache_async(std::move(paths));
}

static Status collect_garbage_files(const TabletMetadataPB& metadata, const std::string& base_dir,
                                    AsyncFileDeleter* deleter, AsyncSharedFileDeleter* shared_file_deleter,
                                    int64_t* garbage_data_size, const TabletRetainInfo& retain_info) {
    for (const auto& rowset : metadata.compaction_inputs()) {
        // A rowset's segments share the rowset's creation version, so retain them together by
        // rowset.version(). The one compaction path that would break this equality is lake
        // partial-segment compaction, which carries OLDER segments forward into a higher-versioned
        // output rowset, so rowset.version() overstates those carried segments' creation version. That
        // path is config-gated (enable_lake_compaction_use_partial_segments, off by default), non-PK
        // only, and being retired in favor of parallel compaction, so it is deliberately not
        // special-cased here. CAUTION: if it is ever enabled, this can under-retain -- delete a carried
        // segment that an older retained snapshot still needs -- and the fix is to give those carried
        // segments their own persisted creation version to key on here instead of rowset.version().
        if (!retain_info.retained_by_version(rowset.version(), metadata.version())) {
            for (int i = 0; i < rowset.segment_metas_size(); ++i) {
                const auto& segment_meta = rowset.segment_metas(i);
                const bool shared_file = is_shared_segment(rowset, i);
                if (shared_file && shared_file_deleter != nullptr) {
                    RETURN_IF_ERROR(shared_file_deleter->delete_file(join_path(base_dir, segment_meta.filename())));
                } else {
                    RETURN_IF_ERROR(deleter->delete_file(join_path(base_dir, segment_meta.filename())));
                }
                // A .vi is a per-segment sidecar whose lifetime follows its segment: delete it with
                // the segment, routed the same way (shared segment -> shared-file deleter).
                for (int64_t vi_id : segment_meta.vector_index_ids()) {
                    auto vi_path = join_path(base_dir, gen_vector_index_filename_for_segment(segment_meta, vi_id));
                    if (shared_file && shared_file_deleter != nullptr) {
                        RETURN_IF_ERROR(shared_file_deleter->delete_file(vi_path));
                    } else {
                        RETURN_IF_ERROR(deleter->delete_file(vi_path));
                    }
                }
            }
            // rowset.data_size() is the segment payload; count it toward reclaimed bytes only when the
            // segments are actually deleted, so deleting only a del file (segments retained under a
            // snapshot) does not inflate the metric. segment_metas may omit per-file size, so this
            // stays a rowset-level estimate.
            *garbage_data_size += rowset.data_size();
        }

        // Del files can carry a version different from their rowset's: a cloud-native PK compaction
        // transfers older del files onto a higher-versioned output rowset, so retain them per file.
        for (const auto& del_file : rowset.del_files()) {
            if (retain_info.retained_by_version(del_file.version(), metadata.version())) {
                continue;
            }
            if (del_file.shared() && shared_file_deleter != nullptr) {
                RETURN_IF_ERROR(shared_file_deleter->delete_file(join_path(base_dir, del_file.name())));
            } else {
                RETURN_IF_ERROR(deleter->delete_file(join_path(base_dir, del_file.name())));
            }
        }
    }

    for (const auto& file : metadata.orphan_files()) {
        if (retain_info.retained_by_version(file.version(), metadata.version())) {
            continue;
        }

        if (file.shared() && shared_file_deleter != nullptr) {
            RETURN_IF_ERROR(shared_file_deleter->delete_file(join_path(base_dir, file.name())));
        } else {
            RETURN_IF_ERROR(deleter->delete_file(join_path(base_dir, file.name())));
        }
        *garbage_data_size += file.size();
    }
    return Status::OK();
}

// Register active file paths, optionally including non-shared references. Historical snapshot
// references may predate shared flags and therefore include all paths. These paths filter shared
// deletion candidates only; ordinary files remain protected by the version-interval checks in
// collect_garbage_files.
static Status collect_protected_file_paths(const TabletMetadataPB& metadata, std::string_view data_dir,
                                           AsyncSharedFileDeleter* deleter, bool include_non_shared,
                                           int64_t deadline_ms) {
    for (const auto& rowset : metadata.rowsets()) {
        RETURN_IF_ERROR(check_vacuum_deadline(deadline_ms));
        for (int i = 0; i < rowset.segment_metas_size(); ++i) {
            RETURN_IF_ERROR(check_vacuum_deadline(deadline_ms));
            if (include_non_shared || is_shared_segment(rowset, i)) {
                const auto& segment_meta = rowset.segment_metas(i);
                RETURN_IF_ERROR(deleter->delay_delete(join_path(data_dir, segment_meta.filename())));
                // The segment's per-segment .vi sidecars follow the segment; they are named by
                // its recorded owner, so delay-delete them under that owner-based name (covers
                // both split-shared and bundled segments, matching is_shared_segment above).
                for (int64_t vi_id : segment_meta.vector_index_ids()) {
                    RETURN_IF_ERROR(deleter->delay_delete(
                            join_path(data_dir, gen_vector_index_filename_for_segment(segment_meta, vi_id))));
                }
            }
        }
        for (const auto& del_file : rowset.del_files()) {
            RETURN_IF_ERROR(check_vacuum_deadline(deadline_ms));
            if (include_non_shared || del_file.shared()) {
                RETURN_IF_ERROR(deleter->delay_delete(join_path(data_dir, del_file.name())));
            }
        }
    }
    if (metadata.has_delvec_meta()) {
        for (const auto& [_, file] : metadata.delvec_meta().version_to_file()) {
            RETURN_IF_ERROR(check_vacuum_deadline(deadline_ms));
            if (include_non_shared || file.shared()) {
                RETURN_IF_ERROR(deleter->delay_delete(join_path(data_dir, file.name())));
            }
        }
    }
    if (metadata.has_dcg_meta()) {
        for (const auto& [_, dcg] : metadata.dcg_meta().dcgs()) {
            int file_count = include_non_shared ? dcg.column_files_size()
                                                : std::min(dcg.column_files_size(), dcg.shared_files_size());
            for (int i = 0; i < file_count; ++i) {
                RETURN_IF_ERROR(check_vacuum_deadline(deadline_ms));
                if (include_non_shared || dcg.shared_files(i)) {
                    RETURN_IF_ERROR(deleter->delay_delete(join_path(data_dir, dcg.column_files(i))));
                }
            }
        }
    }
    // IDG .idx files: delayed-delete shared ones, symmetrically with DCG.
    if (metadata.has_idg_meta()) {
        for (const auto& [_, idg_ver] : metadata.idg_meta().idgs()) {
            for (const auto& entry : idg_ver.entries()) {
                RETURN_IF_ERROR(check_vacuum_deadline(deadline_ms));
                if ((include_non_shared || entry.shared_file()) && entry.has_index_file() &&
                    !entry.index_file().empty()) {
                    RETURN_IF_ERROR(deleter->delay_delete(join_path(data_dir, entry.index_file())));
                }
            }
        }
    }
    if (metadata.has_sstable_meta()) {
        for (const auto& sstable : metadata.sstable_meta().sstables()) {
            RETURN_IF_ERROR(check_vacuum_deadline(deadline_ms));
            if (include_non_shared || sstable.shared()) {
                RETURN_IF_ERROR(deleter->delay_delete(join_path(data_dir, sstable.filename())));
            }
        }
    }
    return check_vacuum_deadline(deadline_ms);
}

static Status collect_alive_shared_files(TabletManager* tablet_mgr, const std::vector<TabletInfoPB>& tablet_infos,
                                         int64_t version, int64_t max_empty_walk_versions, std::string_view root_dir,
                                         int64_t anchor_tablet_id, AsyncSharedFileDeleter* deleter,
                                         int64_t deadline_ms) {
    auto data_dir = join_path(root_dir, kSegmentDirectoryName);
    for (const auto& tablet_info : tablet_infos) {
        RETURN_IF_ERROR(check_vacuum_deadline(deadline_ms));
        auto tablet_id = tablet_info.tablet_id();
        int64_t v = version;
        // fill data cache to avoid read bundle meta file from remote storage repeatedly.
        auto res = get_tablet_metadata_for_vacuum(tablet_mgr, anchor_tablet_id, tablet_id, v,
                                                  true /* fill data cache when enable file bundle */);
        TEST_SYNC_POINT_CALLBACK("collect_files_to_vacuum:get_tablet_metadata", &res);
        if (max_empty_walk_versions > 0) {
            // A non-bundle range-distribution table is the only case that reaches here with the partition retain
            // floor |version| unmaterialized for some tablet: its per-tablet metadata timelines diverge, so a
            // batch-publish hole can fold the floor into a higher version. (A file-bundling table shares one
            // partition-wide bundle, so a version exists for all tablets or none, and this scan never misses.)
            // The alive region is [floor, inf), so step UP to the nearest materialized snapshot -- it carries the
            // tablet's live shared-file references at the floor. If none is found within the fold width, abandon
            // shared cleanup this round (clear the deleter, keep every candidate for a later round) rather than
            // risk deleting a still-referenced file or wedging the commit. The legacy one-shot path passes 0 and
            // keeps the original must-exist read below (its floor is always materialized).
            int64_t walked = 0;
            while (!res.ok() && res.status().is_not_found()) {
                if (walked++ >= max_empty_walk_versions) {
                    LOG(WARNING) << "incremental vacuum shared-file cleanup: tablet " << tablet_id
                                 << " has no materialized snapshot within " << max_empty_walk_versions
                                 << " versions above floor " << version
                                 << "; abandoning shared-file cleanup this round (candidates kept for a later round)";
                    deleter->clear();
                    return Status::OK();
                }
                RETURN_IF_ERROR(check_vacuum_deadline(deadline_ms));
                res = get_tablet_metadata_for_vacuum(tablet_mgr, anchor_tablet_id, tablet_id, ++v,
                                                     true /* fill_data */);
            }
            if (res.ok() && v != version) {
                LOG(INFO) << "incremental vacuum shared-file cleanup: tablet " << tablet_id << " floor " << version
                          << " unmaterialized, stepped liveness anchor up to version " << v;
            }
        }
        if (!res.ok()) {
            return res.status();
        }
        RETURN_IF_ERROR(collect_protected_file_paths(*res.value(), data_dir, deleter, false /* include_non_shared */,
                                                     deadline_ms));
    }
    return check_vacuum_deadline(deadline_ms);
}

// Complete snapshot protection before either data or metadata deletion starts. The tablet IDs
// come from the snapshot, not the current generation. An empty tablet list is a version-only fence.
static StatusOr<bool> protect_snapshot_files(TabletManager* tablet_mgr, const VacuumRequest& request,
                                             const std::vector<TabletInfoPB>& tablet_infos, std::string_view root_dir,
                                             AsyncSharedFileDeleter* deleter, int64_t deadline_ms) {
    std::map<int64_t, std::set<int64_t>> tablets_by_version;
    if (request.retain_snapshots_size() > 0) {
        for (const auto& snapshot : request.retain_snapshots()) {
            if (!snapshot.has_version() || snapshot.version() <= 0) {
                return Status::InvalidArgument("vacuum snapshot version must be positive");
            }
            auto& tablets = tablets_by_version[snapshot.version()];
            for (int64_t tablet_id : snapshot.tablet_ids()) {
                if (tablet_id <= 0) {
                    return Status::InvalidArgument("vacuum snapshot tablet id must be positive");
                }
                tablets.insert(tablet_id);
            }
        }
    } else {
        // Compatibility with older FEs: reconstruct protection from their current tablet set.
        // Missing historical metadata disables shared cleanup because only upgraded FEs
        // can supply snapshot-owned tablet IDs and distinguish shadow indexes.
        for (int64_t version : request.retain_versions()) {
            for (const auto& tablet : tablet_infos) {
                tablets_by_version[version].insert(tablet.tablet_id());
            }
        }
    }
    for (const auto& [version, tablets] : tablets_by_version) {
        for (int64_t tablet_id : tablets) {
            RETURN_IF_ERROR(check_vacuum_deadline(deadline_ms));
            auto metadata = tablet_mgr->get_tablet_metadata(tablet_id, version, false, true);
            TEST_SYNC_POINT_CALLBACK("vacuum:read_snapshot_metadata", &metadata);
            RETURN_IF_ERROR(check_vacuum_deadline(deadline_ms));
            if (metadata.status().is_not_found() && request.retain_snapshots_size() == 0) {
                LOG(WARNING) << "vacuum shared cleanup disabled: legacy snapshot metadata unavailable, tablet="
                             << tablet_id << " version=" << version;
                return false;
            }
            if (!metadata.ok()) {
                LOG(WARNING) << "vacuum snapshot protection failed: tablet=" << tablet_id << " version=" << version
                             << ": " << metadata.status();
                return metadata.status();
            }
            auto data_dir = join_path(root_dir, kSegmentDirectoryName);
            RETURN_IF_ERROR(collect_protected_file_paths(*metadata.value(), data_dir, deleter,
                                                         true /* include_non_shared */, deadline_ms));
        }
    }
    RETURN_IF_ERROR(check_vacuum_deadline(deadline_ms));
    return true;
}

static size_t collect_extra_files_size(const TabletMetadataPB& metadata, int64_t min_retain_version) {
    int64_t metadata_version = metadata.version();
    if (metadata_version > min_retain_version) {
        return 0;
    }
    size_t extra_file_size = 0;
    for (const auto& rowset : metadata.compaction_inputs()) {
        extra_file_size += rowset.data_size();
    }
    for (const auto& file : metadata.orphan_files()) {
        extra_file_size += file.size();
    }
    return extra_file_size;
}

static Status collect_files_to_vacuum(TabletManager* tablet_mgr, std::string_view root_dir, int64_t anchor_tablet_id,
                                      TabletInfoPB& tablet_info, int64_t grace_timestamp, int64_t min_retain_version,
                                      VacuumTabletMetaVerionRange* vacuum_version_range,
                                      AsyncFileDeleter* datafile_deleter, AsyncFileDeleter* metafile_deleter,
                                      AsyncSharedFileDeleter* shared_file_deleter, int64_t* total_datafile_size,
                                      int64_t* vacuumed_version, int64_t* extra_datafile_size,
                                      const TabletRetainInfo& retain_info, int64_t deadline_ms) {
    auto t0 = butil::gettimeofday_ms();
    auto meta_dir = join_path(root_dir, kMetadataDirectoryName);
    auto data_dir = join_path(root_dir, kSegmentDirectoryName);
    auto final_retain_version = min_retain_version;
    auto version = final_retain_version;
    auto tablet_id = tablet_info.tablet_id();
    auto min_version = std::max<int64_t>(1, tablet_info.min_version());
    // grace_timestamp <= 0 means no grace timestamp
    auto skip_check_grace_timestamp = grace_timestamp <= 0;
    // Whether the walk read at least one tablet metadata at or below |min_retain_version|. It stays
    // false when the loop never runs (|min_version| has already advanced past |min_retain_version|)
    // or when the very first read returns NotFound, i.e. the metadata at and below the retain
    // boundary has already been vacuumed away by a previous run.
    bool read_any_metadata = false;
    // Whether the walk stopped because a metadata read returned NotFound rather than because the loop
    // guard dropped below |min_version|. Combined with |read_any_metadata| it identifies an ANCHORED
    // NotFound: the walk read a real metadata and then followed its |prev_garbage_version| to a version
    // that no longer exists. That pointer links only materialized versions, so such a NotFound is the
    // genuine chain bottom -- nothing exists at or below it.
    bool walk_hit_missing_version = false;
    size_t extra_file_size = 0;
    int64_t prepare_vacuum_file_size = 0;
    // Starting at |*final_retain_version|, read the tablet metadata forward along
    // the |prev_garbage_version| pointer until the tablet metadata does not exist.
    while (version >= min_version) {
        if (auto st = check_vacuum_deadline(deadline_ms); !st.ok()) {
            return st.clone_and_append(fmt::format("tablet_id={}", tablet_id));
        }
        // fill data cache to avoid read bundle meta file from remote storage repeatedly.
        auto res = get_tablet_metadata_for_vacuum(
                tablet_mgr, anchor_tablet_id, tablet_id, version,
                vacuum_version_range != nullptr /* fill data cache when enable file bundle */);
        TEST_SYNC_POINT_CALLBACK("collect_files_to_vacuum:get_tablet_metadata", &res);
        if (res.status().is_not_found()) {
            walk_hit_missing_version = true;
            break;
        } else if (!res.ok()) {
            return res.status();
        } else {
            auto metadata = std::move(res).value();
            read_any_metadata = true;
            extra_file_size += collect_extra_files_size(*metadata, min_retain_version);
            if (skip_check_grace_timestamp) {
                DCHECK_LE(version, final_retain_version);
                RETURN_IF_ERROR(collect_garbage_files(*metadata, data_dir, datafile_deleter, shared_file_deleter,
                                                      &prepare_vacuum_file_size, retain_info));
            } else {
                int64_t compare_time = 0;
                if (metadata->has_commit_time() && metadata->commit_time() > 0) {
                    compare_time = metadata->commit_time();
                } else {
                    /*
                    * The path is not available since we get tablet metadata by tablet_id and version.
                    * We remove the code which is to get file modified time by path.
                    * This change will break some compatibility when upgraded from a old version which have no commit time.
                    * In that case, the compare_time is 0, making a result that the vacuum will keep the latest version.
                    * The incompatibility will be vanished after a few versions ingestion/compaction/GC.
                    */

                    // ASSIGN_OR_RETURN(compare_time, fs->get_file_modified_time(path));
                    TEST_SYNC_POINT_CALLBACK("collect_files_to_vacuum:get_file_modified_time", &compare_time);
                }

                if (compare_time < grace_timestamp) {
                    // This is the first metadata we've encountered that was created or committed before
                    // the |grace_timestamp|, mark it as a version to retain prevents it from being deleted.
                    //
                    // Why not delete this version:
                    // Assuming |grace_timestamp| is the earliest possible initiation time of queries still
                    // in process, then the earliest version to be accessed is the last version created
                    // before |grace_timestamp|, so the last version created before |grace_timestamp| should
                    // be kept in case the query fails. And the |version| here is probably the last version
                    // created before grace_timestamp.
                    final_retain_version = version;

                    // From now on, all metadata encountered later will no longer need to be checked for
                    // |grace_timestamp| and will be considered ready for deletion.
                    skip_check_grace_timestamp = true;

                    // The metadata will be retained, but garbage files recorded in it can be deleted.
                    RETURN_IF_ERROR(collect_garbage_files(*metadata, data_dir, datafile_deleter, shared_file_deleter,
                                                          total_datafile_size, retain_info));
                } else {
                    DCHECK_LE(version, final_retain_version);
                    final_retain_version = version;
                }
            }

            CHECK_LT(metadata->prev_garbage_version(), version);
            version = metadata->prev_garbage_version();
        }
    }
    auto t1 = butil::gettimeofday_ms();
    g_metadata_travel_latency << (t1 - t0);
    if (!skip_check_grace_timestamp) {
        if (!read_any_metadata) {
            // No tablet metadata exists at or below |final_retain_version| (== min_retain_version): the
            // metadata down there has already been vacuumed away by a previous run. Reporting
            // `final_retain_version - 1` here understates the real progress. When min_retain_version is
            // pinned to a PhysicalPartition.metadataSwitchVersion whose metadata is already gone, that
            // understatement permanently strands the switch version on the FE, because the FE only clears
            // it once vacuumed_version >= switch_version. Report the true cleaned watermark instead: every
            // version below |min_version| is gone, so cleanup has reached at least `min_version - 1`, and
            // never below `final_retain_version` (which itself no longer exists).
            *vacuumed_version = std::max<int64_t>(final_retain_version, min_version - 1);
            return Status::OK();
        }
        // The grace period stopped this round from deleting anything, so |final_retain_version| must NOT
        // become the new floor: the versions between the walk terminus and the retain boundary still
        // exist and still reference garbage files that a later round must collect once they age past the
        // grace timestamp. Advancing the floor past them would strand that work forever.
        //
        // But an ANCHORED NotFound did prove something the next round can reuse: the chain bottom sits at
        // |version|, so nothing exists at or below it. Without recording it, the BE echoes back the floor
        // the FE sent, the next round re-walks the same versions and re-pays the same NotFound, once per
        // tablet per round for as long as the partition keeps being written inside the grace window.
        //
        // |version + 1| is the only bound the walk established -- the very same bound the success path
        // feeds to vacuum_version_range->merge(version + 1, final_retain_version). std::max keeps the
        // floor monotonic so a stale request can never move it backwards.
        //
        // Deliberately restricted to the anchored case. An un-anchored NotFound (the first read, handled
        // by the branch above) is NOT proof of a chain bottom: |min_retain_version| can be lowered to a
        // bookmark fence version that this tablet never materialized because batch publish folded it into
        // a later snapshot, and treating that hole as the bottom would strand every version below it.
        if (walk_hit_missing_version) {
            tablet_info.set_min_version(std::max<int64_t>(min_version, version + 1));
        }
        // All tablet metadata files encountered were created after the grace timestamp, there were no files to delete
        // The final_retain_version is set to min_retain_version or minmum exist version which has garbage files.
        // So we set vacuumed_version to `final_retain_version - 1` to avoid the garbage files of final_retain_version can
        // not be deleted
        *vacuumed_version = final_retain_version - 1;
        return Status::OK();
    }
    *vacuumed_version = final_retain_version;
    DCHECK_LE(version, final_retain_version);
    if (vacuum_version_range == nullptr) {
        for (auto v = version + 1; v < final_retain_version; v++) {
            if (retain_info.contains_version(v)) {
                continue;
            }
            RETURN_IF_ERROR(metafile_deleter->delete_file(join_path(meta_dir, tablet_metadata_filename(tablet_id, v))));
        }
    } else {
        // The vacuum_version_range is used to collect the version range of the tablet metadata files to be deleted.
        // So we can decide the final version range to be deleted when aggregate partition is enabled.
        vacuum_version_range->merge(version + 1, final_retain_version);
    }
    tablet_info.set_min_version(final_retain_version);
    *total_datafile_size += prepare_vacuum_file_size;
    *extra_datafile_size += extra_file_size;
    return Status::OK();
}

void erase_tablet_metadata_from_metacache(TabletManager* tablet_mgr, const std::vector<std::string>& metafiles) {
    auto cache = tablet_mgr->metacache();
    DCHECK(cache != nullptr);
    for (const auto& path : metafiles) {
        cache->erase(MetacacheKey::tablet_metadata(path));
        auto [tablet_id, version] = parse_tablet_metadata_filename(basename(path));
        if (tablet_id != 0) {
            cache->erase(MetacacheKey::tablet_metadata(tablet_mgr->tablet_metadata_location(tablet_id, version)));
        }
    }
}

static Status vacuum_tablet_metadata(TabletManager* tablet_mgr, std::string_view root_dir, int64_t anchor_tablet_id,
                                     std::vector<TabletInfoPB>& tablet_infos, int64_t min_retain_version,
                                     int64_t grace_timestamp, bool enable_file_bundling,
                                     bool enable_shared_file_cleanup, int64_t* vacuumed_files,
                                     int64_t* vacuumed_file_size, int64_t* vacuumed_version, int64_t* extra_file_size,
                                     const std::unordered_set<int64_t>& retain_versions, int64_t deadline_ms,
                                     AsyncSharedFileDeleter& shared_file_deleter) {
    DCHECK(tablet_mgr != nullptr);
    DCHECK(std::is_sorted(tablet_infos.begin(), tablet_infos.end(),
                          [](const auto& a, const auto& b) { return a.tablet_id() < b.tablet_id(); }));
    DCHECK(min_retain_version >= 0);
    DCHECK(grace_timestamp >= 0);
    DCHECK(vacuumed_files != nullptr);
    DCHECK(vacuumed_file_size != nullptr);

    auto metafile_delete_cb = [=](const std::vector<std::string>& files) {
        erase_tablet_metadata_from_metacache(tablet_mgr, files);
    };
    std::unique_ptr<VacuumTabletMetaVerionRange> vacuum_version_range;
    if (enable_file_bundling) {
        vacuum_version_range = std::make_unique<VacuumTabletMetaVerionRange>();
    }
    int64_t final_vacuum_version = std::numeric_limits<int64_t>::max();
    int64_t max_vacuum_version = 0;
    for (auto& tablet_info : tablet_infos) {
        TabletRetainInfo tablet_retain_info;
        tablet_retain_info.init(retain_versions);

        int64_t tablet_vacuumed_version = 0;
        AsyncFileDeleter datafile_deleter(config::lake_vacuum_min_batch_delete_size);
        AsyncFileDeleter metafile_deleter(INT64_MAX, metafile_delete_cb);
        RETURN_IF_ERROR(collect_files_to_vacuum(
                tablet_mgr, root_dir, anchor_tablet_id, tablet_info, grace_timestamp, min_retain_version,
                vacuum_version_range.get(), &datafile_deleter, &metafile_deleter, &shared_file_deleter,
                vacuumed_file_size, &tablet_vacuumed_version, extra_file_size, tablet_retain_info, deadline_ms));
        RETURN_IF_ERROR(datafile_deleter.finish());
        (*vacuumed_files) += datafile_deleter.delete_count();
        if (!enable_file_bundling) {
            RETURN_IF_ERROR(metafile_deleter.finish());
            (*vacuumed_files) += metafile_deleter.delete_count();
        }
        // set partition vacuumed_version to min tablet vacuumed version
        final_vacuum_version = std::min(final_vacuum_version, tablet_vacuumed_version);
        max_vacuum_version = std::max(max_vacuum_version, tablet_vacuumed_version);
    }
    if (!shared_file_deleter.is_empty() && !enable_shared_file_cleanup) {
        // If shared file cleanup is not enabled in the vacuum request issued by FE,
        // it indicates that the request does not contain the complete tablet information for the partition.
        // Due to this lack of sufficient information, shared files cannot be deleted.
        shared_file_deleter.clear();
    }
    // delete shared files
    if (max_vacuum_version > 0 && !shared_file_deleter.is_empty()) {
        RETURN_IF_ERROR(collect_alive_shared_files(tablet_mgr, tablet_infos, max_vacuum_version,
                                                   0 /* step-up bound (unused: floor is materialized here) */, root_dir,
                                                   anchor_tablet_id, &shared_file_deleter, deadline_ms));
        RETURN_IF_ERROR(check_vacuum_deadline(deadline_ms));
        RETURN_IF_ERROR(shared_file_deleter.finish());
        (*vacuumed_files) += shared_file_deleter.delete_count();
    }
    if (enable_file_bundling) {
        // collect meta files to vacuum at partition level
        AsyncFileDeleter metafile_deleter(INT64_MAX, metafile_delete_cb);
        auto meta_dir = join_path(root_dir, kMetadataDirectoryName);
        // a special case:
        // if a table enables shared cleanup and finished alter job, the new created tablet will create initial tablet metadata
        // its own tablet_id to avoid overwriting the initial tablet metadata.
        // After that, we need to vacuum these metadata file using its own tablet_id
        //
        // Only when version 1 actually falls inside the deletable range. Testing `min_version <= 1` alone
        // also matched the empty range {0, 0} -- the normal state when the grace period stopped every
        // tablet from advancing -- and vacuum then issued a speculative delete of every tablet's version-1
        // metadata and reported them as vacuumed, even though nothing was deletable this round. For a
        // freshly created partition still inside the grace window that file is the tablet's only metadata.
        // A merged range always has min_version >= 1 (it is a `version + 1`), so a non-empty range with
        // min_version <= 1 is exactly one that contains version 1.
        if (!retain_versions.contains(1) && !vacuum_version_range->empty() && vacuum_version_range->min_version <= 1) {
            for (auto& tablet_info : tablet_infos) {
                RETURN_IF_ERROR(metafile_deleter.delete_file(
                        join_path(meta_dir, tablet_metadata_filename(tablet_info.tablet_id(), 1))));
            }
        }
        for (auto v = vacuum_version_range->min_version; v < vacuum_version_range->max_version; v++) {
            if (retain_versions.find(v) != retain_versions.end()) {
                continue;
            }
            RETURN_IF_ERROR(metafile_deleter.delete_file(join_path(meta_dir, tablet_metadata_filename(0, v))));
            // A bundle contains one metadata object per tablet, cached under the tablet's own path.
            for (const auto& tablet_info : tablet_infos) {
                tablet_mgr->metacache()->erase(MetacacheKey::tablet_metadata(
                        tablet_mgr->tablet_metadata_location(tablet_info.tablet_id(), v)));
            }
        }
        RETURN_IF_ERROR(metafile_deleter.finish());
        (*vacuumed_files) += metafile_deleter.delete_count();
    }
    *vacuumed_version = final_vacuum_version;
    return Status::OK();
}

// Propose phase of the incremental vacuum protocol: WITHOUT deleting anything, walk each tablet's
// metadata chain for at most |max_versions_per_round| versions and compute the version range
// [*to_delete_low, *to_delete_high) (low inclusive, high EXCLUSIVE) the next round may safely delete, the
// resume cursor *next_propose_start_version (0 == the chain bottom was reached, i.e. the pass is
// complete), and -- on a fresh round only -- the pass retain floor *pass_start_version.
//
// Two ways to start a tablet's descent:
//   - Fresh pass (|resume_from_version| == 0): start at |min_retain_version| and, on the first round,
//     honor |grace_timestamp| -- descend until the first metadata older than the grace timestamp, which
//     becomes the retained boundary; everything strictly below it is deletable. If every examined
//     version is still within the grace window, the tablet has nothing deletable this round.
//   - Resume (|resume_from_version| > 0): start at the anchor |resume_from_version| the previous round
//     stopped at and deliberately retained, and re-read it so the anchor becomes deletable this round.
//     Every version at/below the anchor was already grace-checked when the pass first reached
//     |min_retain_version|, so grace is skipped on a resumed walk.
//
// Outputs (all partition-level aggregates across tablets):
//   - *to_delete_high = the INTERSECTION retained floor == MIN over tablets of their grace/min_retain
//     boundary (this is exactly VacuumTabletMetaVerionRange::max_version, the low watermark). It is the
//     EXCLUSIVE upper bound, so every version strictly below it is deletable by every tablet. The commit
//     round does not enter the chain at this (it is retained); it derives the range's top real node from
//     it (the node just below it for a fresh range, or to_delete_high - 1 for a resume range).
//   - *to_delete_low = the INTERSECTION low end (max of the per-tablet walk lows): a tablet whose budget
//     ran out has not examined the metadata below where it stopped, so nothing below the shallowest
//     progress may be deleted yet.
//   - *next_propose_start_version = the deepest version any tablet still has left to walk (max of the
//     per-tablet stops); a tablet that bottomed out within budget contributes 0 and never raises it.
//   - *pass_start_version = the retained floor g (the lowest surviving version this pass; equals
//     to_delete_high on a fresh round). Set only on a fresh round; the FE persists it pass-constant and
//     replays it so every commit round can read which shared files are still referenced (see commit).
static Status propose_metadata_range(TabletManager* tablet_mgr, int64_t anchor_tablet_id,
                                     std::vector<TabletInfoPB>& tablet_infos, int64_t min_retain_version,
                                     int64_t grace_timestamp, int64_t resume_from_version,
                                     int64_t max_versions_per_round, int64_t max_empty_walk_versions,
                                     int64_t deadline_ms, int64_t* to_delete_low, int64_t* to_delete_high,
                                     int64_t* next_propose_start_version, int64_t* pass_start_version,
                                     bool* grace_blocked) {
    DCHECK(tablet_mgr != nullptr);
    DCHECK(max_versions_per_round > 0);
    DCHECK(max_empty_walk_versions > 0);
    DCHECK(to_delete_low != nullptr && to_delete_high != nullptr && next_propose_start_version != nullptr &&
           pass_start_version != nullptr && grace_blocked != nullptr);

    VacuumTabletMetaVerionRange vacuum_version_range;
    vacuum_version_range.intersect_low = true;
    int64_t walk_stop_version = 0;
    bool nothing_to_delete = false;
    // Whether the walk read any tablet metadata at or below the retain floor across all tablets. Stays
    // false when everything at/below min_retain_version is already vacuumed away (the walk anchors nothing).
    bool read_any_metadata = false;
    const bool resumed = resume_from_version > 0;

    for (auto& tablet_info : tablet_infos) {
        auto tablet_id = tablet_info.tablet_id();
        auto min_version = std::max<int64_t>(1, tablet_info.min_version());
        auto max_version = resumed ? (resume_from_version + 1) : min_retain_version;
        auto version = resumed ? resume_from_version : max_version;
        bool skip_check_timestamp = (grace_timestamp <= 0) || resumed;
        int64_t versions_walked = 0;
        bool stopped_by_limit = false;
        bool anchored = false;

        while (version >= min_version) {
            if (auto st = check_vacuum_deadline(deadline_ms); !st.ok()) {
                return st.clone_and_append(fmt::format("tablet_id={}", tablet_id));
            }
            // fill data cache to avoid reading the bundle meta file from remote storage repeatedly.
            auto res = get_tablet_metadata_for_vacuum(tablet_mgr, anchor_tablet_id, tablet_id, version,
                                                      true /* fill_data_cache */);
            if (res.status().is_not_found()) {
                // The prev_garbage_version chain links only materialized versions, so once the walk is
                // anchored a NotFound is the genuine chain bottom (a version already vacuumed, or below this
                // tablet's existence) -- stop, as before. But a resume round's entry resume_from_version is
                // the MAX of the previous round's per-tablet stop cursors, so it can be materialized on the
                // tablet that produced it yet be a batch-publish hole on this one; before the walk is
                // anchored, step down to the nearest existing version (at most one folded batch away) to
                // anchor it, instead of zeroing this tablet's range (which zeroes the whole round via the
                // partition-level intersection). A fresh round's entry min_retain_version always exists.
                if (anchored) {
                    break;
                }
                --version;
                // Bound the pre-anchor step-down by max_empty_walk_versions (the batch-publish fold width),
                // NOT the full max_versions_per_round. The only legitimate run of missing versions here is a
                // batch-publish hole, which spans at most that many versions; a tablet that cannot anchor
                // within it is lagging / cross-generation (its versions all sit below the band being proposed),
                // so grinding on to max_versions_per_round is pure wasted remote reads against a tablet that
                // contributes nothing this round. Stop early instead. Guarded by skip_check_timestamp to match
                // the budget check below: a fresh round anchors immediately at min_retain_version and never
                // steps down; only a resume round, where skip_check_timestamp is already set, steps down here.
                // versions_walked is still 0-based here (the post-anchor chain walk has not run yet), so this
                // caps the hole search at exactly max_empty_walk_versions step-downs.
                if (skip_check_timestamp && ++versions_walked >= max_empty_walk_versions) {
                    stopped_by_limit = true;
                    break;
                }
                continue;
            } else if (!res.ok()) {
                return res.status();
            }
            anchored = true;
            read_any_metadata = true;
            auto metadata = std::move(res).value();
            if (!skip_check_timestamp) {
                int64_t compare_time = 0;
                if (metadata->has_commit_time() && metadata->commit_time() > 0) {
                    compare_time = metadata->commit_time();
                }
                // Retain this version either way; if it is the first one older than the grace timestamp,
                // stop checking grace from here down (everything below becomes deletable).
                max_version = version;
                if (compare_time < grace_timestamp) {
                    skip_check_timestamp = true;
                }
            }
            int64_t next_version = metadata->prev_garbage_version();
            CHECK_LT(next_version, version);
            int64_t span = version - next_version;
            version = next_version;
            if (skip_check_timestamp) {
                versions_walked += span;
                if (versions_walked >= max_versions_per_round) {
                    stopped_by_limit = true;
                    break;
                }
            }
        }

        // Clamp the proposed low to the walk floor |min_version|. |version| holds the last prev_garbage_version
        // hop; the chain's lowest surviving node -- the pass retain floor -- records a prev_garbage_version that
        // points at the PREVIOUS compaction anchor, one compaction interval below the floor and already
        // reclaimed by an earlier pass. Taking |version + 1| verbatim would dip the proposed low under the floor
        // and re-propose an already-vacuumed band (proposed.low < the prior pass's committed.high, replayed as a
        // benign but wasteful re-commit next round). Every node at or above the floor was already visited and its
        // garbage collected; nothing below the floor is deletable, so the low must never fall below it.
        int64_t proposed_low = std::max<int64_t>(min_version, version + 1);
        // Width clamp: the per-round budget is enforced only AFTER accumulating a whole prev_garbage_version
        // hop (versions_walked += span; then the >= check), so one large jump slips through and the deletable
        // band [proposed_low, max_version) can be thousands of versions wide even with a small
        // max_versions_per_round -- e.g. a reshard-reset chain whose retain-floor metadata records
        // prev_garbage_version == 0 collapses the entire [1, retain) into a single hop. Such a band is
        // expensive to commit and, against a stale/cross-generation tablet set, grinds version-by-version to
        // the RPC deadline. Cap the band at the budget and carry the remainder on the resume cursor so every
        // committed range stays bounded and the pass splits into budget-sized bands across rounds.
        // band_resume_cursor is where the next round re-enters: its max_version becomes cursor + 1, i.e. this
        // band's low, so consecutive bands stay contiguous with no overlap or gap.
        int64_t band_resume_cursor = version;
        if (max_version - proposed_low > max_versions_per_round) {
            proposed_low = max_version - max_versions_per_round;
            band_resume_cursor = proposed_low - 1;
            stopped_by_limit = true;
        }

        // Only a tablet that both anchored (read a real version) AND cleared the grace gate
        // (skip_check_timestamp) actually contributes a deletable range to the intersection below. The other
        // two outcomes compute a [proposed_low, max_version) that is NOT proposed: a never-anchored tablet
        // (all NotFound -- e.g. cross-generation) merges nothing, and a grace-blocked tablet (anchored but
        // every version it read is still within grace) takes the nothing_to_delete break and zeroes the whole
        // round. Log an empty band for both so the per-tablet line matches what it really proposes and the
        // partition summary.
        const bool proposes_range = anchored && skip_check_timestamp;
        VLOG(2) << "incremental vacuum propose tablet=" << tablet_id << " resume_from=" << resume_from_version
                << " min_retain=" << min_retain_version << " proposed="
                << (proposes_range ? fmt::format("[{},{})", proposed_low, max_version) : std::string("[0,0)"))
                << " walked=" << versions_walked << " stop="
                << (!anchored ? "not_found"
                              : (!skip_check_timestamp ? "grace_blocked"
                                                       : (stopped_by_limit ? "budget" : "chain_bottom")));

        if (!skip_check_timestamp) {
            if (!anchored) {
                // Never-anchored on a fresh round: this tablet has no metadata at or below the retain floor
                // -- a cross-generation tablet, or a non-base index whose first version sits above the floor
                // -- so every version it "examined" was a NotFound step-down, not a real within-grace
                // version. It is DRAINED, not grace-blocked: it neither restricts the deletable intersection
                // (nothing below the floor to protect) nor forces the round to wait. Skip it, exactly as the
                // resume-round path (the `if (anchored)` merge guard below) already does. Zeroing the node
                // here instead would (a) report grace_blocked and livelock the FE forever on a tablet that
                // can never anchor, and (b) discard the other tablets' real garbage below the raised floor.
                continue;
            }
            // Anchored but every version read is still within the grace window: genuinely grace-blocked. It
            // has nothing safely deletable this round. As the partition range is the intersection across
            // tablets, the whole round must wait (its garbage is not yet eligible for deletion).
            nothing_to_delete = true;
            break;
        }
        // Per-tablet deletable range merged into the intersection: [proposed_low, max_version). Only a tablet
        // that actually anchored (read at least one real version) may contribute a range or a resume cursor.
        // A tablet that never anchored -- it only stepped down through missing versions -- has nothing here:
        // do NOT merge a bogus all-hole range, and do NOT carry a cursor either. Carrying one would make the
        // next round resume the hole search one budget lower; with min_version low (e.g. 0 right after an
        // upgrade, before any pass has established a floor) that marches empty all the way to version 1. A
        // real batch-publish hole spans at most lake_batch_publish_max_version_num (default 10) versions --
        // far inside one round's budget -- so a genuine anchor is always found within the round; failing to
        // anchor across a whole round means there is nothing below (vacuum deletes contiguously from the
        // bottom up), so the pass is simply done.
        if (anchored) {
            vacuum_version_range.merge(proposed_low, max_version);
            if (stopped_by_limit) {
                walk_stop_version = std::max(walk_stop_version, band_resume_cursor);
            }
        }
    }

    // Default outputs: nothing proposed (empty round -- chain bottom reached, or grace blocked all).
    *to_delete_low = 0;
    *to_delete_high = 0;
    *next_propose_start_version = 0;
    *pass_start_version = 0;
    // Tell the FE WHY an empty proposal is empty: grace-blocked (a tablet is still within grace -> the
    // partition round must wait) vs drained/never-anchored (chain bottom -> the FE may ignore this node).
    // Only nothing_to_delete (the grace-branch break) is a grace block; an empty intersection from drained
    // tablets leaves it false. Meaningless on a non-empty proposal (the FE reads it only when empty).
    *grace_blocked = nothing_to_delete;
    if (!nothing_to_delete && vacuum_version_range.max_version > vacuum_version_range.min_version) {
        // min_version/max_version come straight from the intersection merge: min_version = max of the
        // per-tablet walk lows (intersect_low), max_version = MIN of the per-tablet retain boundaries =
        // the retained floor g. The deletable range is [to_delete_low, to_delete_high) with the high end
        // == the floor, which is also reported as the pass retain floor pass_start_version.
        *to_delete_low = vacuum_version_range.min_version;
        *to_delete_high = vacuum_version_range.max_version;
        *next_propose_start_version = walk_stop_version;
        *pass_start_version = vacuum_version_range.max_version;
    } else if (!read_any_metadata) {
        // Nothing was read at or below the retain floor: everything down here is already vacuumed away.
        // Report the retain floor as the pass floor (mirrors the one-shot path's read_any_metadata branch)
        // so the FE advances its watermark and clears a pinned metadataSwitchVersion. An empty proposal that
        // left pass_start_version at 0 would strand the switch -- and the retain floor capped to it --
        // forever, since the FE clears the switch only once the pass floor reaches the switch version.
        *pass_start_version = min_retain_version;
    }
    return Status::OK();
}

// Commit phase of the incremental vacuum protocol: physically delete the metadata version range
// [to_delete_low, to_delete_high) (low inclusive, high EXCLUSIVE) that the previous round proposed and
// the FE has durably persisted, together with the garbage data files those metadata reference and any
// shared files no longer referenced by alive metadata. Idempotent: a NotFound on any version is skipped,
// so a crashed/retried commit re-derives and re-deletes safely from the same range.
//
// |to_delete_high| is the range's retained boundary (the intersection floor) and is itself NOT deletable.
// The garbage walk enters each tablet's prev_garbage_version chain at the range's top real node, derived
// from it: for a fresh range (to_delete_high == |pass_start_version|, the pass floor g) read g and
// descend from its prev_garbage_version (g is retained); for a resume range the top real node is the
// anchor at to_delete_high - 1. |pass_start_version| is the pass retain floor g; the shared-file
// liveness check reads exactly g -- the lowest surviving version -- so a shared file still referenced
// there is spared from deletion.
//
// Unlike the legacy/propose walk this does NOT consult grace_timestamp: the range was already
// grace-checked when proposed and the FE persisted it as a firm delete commitment, so re-narrowing it
// here would risk a version that can never be reclaimed. Deletions run data-first then metadata so a
// crash never leaves metadata pointing at an already-deleted data file.
static Status commit_metadata_range(TabletManager* tablet_mgr, std::string_view root_dir, int64_t anchor_tablet_id,
                                    std::vector<TabletInfoPB>& tablet_infos, int64_t to_delete_low,
                                    int64_t to_delete_high, int64_t pass_start_version, bool enable_file_bundling,
                                    bool enable_shared_file_cleanup, int64_t max_empty_walk_versions,
                                    const std::unordered_set<int64_t>& retain_versions, int64_t* vacuumed_files,
                                    int64_t* vacuumed_file_size, int64_t deadline_ms,
                                    AsyncSharedFileDeleter& shared_file_deleter) {
    if (to_delete_low >= to_delete_high) {
        return Status::OK();
    }
    // The retain floor must sit at or above the range's exclusive high (it equals it on a fresh range, and
    // is strictly above on a resume range). A floor at/below the range means the FE forgot to replay it;
    // proceeding would misderive the chain entry and could delete still-referenced metadata. Fail loud.
    if (pass_start_version < to_delete_high) {
        return Status::InternalError(
                fmt::format("vacuum commit: pass_start_version {} must be >= delete-range high {} (range [{}, {}))",
                            pass_start_version, to_delete_high, to_delete_low, to_delete_high));
    }
    auto metafile_delete_cb = [=](const std::vector<std::string>& files) {
        erase_tablet_metadata_from_metacache(tablet_mgr, files);
    };
    auto meta_dir = join_path(root_dir, kMetadataDirectoryName);
    auto data_dir = join_path(root_dir, kSegmentDirectoryName);

    // Step 1: walk each tablet's prev_garbage_version chain from the range's top real node down to
    // |to_delete_low|, deleting the garbage data files each metadata references. The entry is derived
    // from |to_delete_high| (the retained, non-deletable boundary): a fresh range reads the pass floor g
    // and descends from its prev_garbage_version; a resume range starts at the anchor to_delete_high - 1.
    const bool is_fresh = (to_delete_high == pass_start_version);
    for (auto& tablet_info : tablet_infos) {
        RETURN_IF_ERROR(check_vacuum_deadline(deadline_ms));
        TabletRetainInfo tablet_retain_info;
        tablet_retain_info.init(retain_versions);
        auto tablet_id = tablet_info.tablet_id();
        AsyncFileDeleter datafile_deleter(config::lake_vacuum_min_batch_delete_size);
        int64_t garbage_data_size = 0;
        // On a fresh round to_delete_high is the pass retain floor: it stays retained this pass (Step 3
        // deletes only [to_delete_low, to_delete_high)), but the garbage files it records are superseded and
        // can be reclaimed now -- mirroring the legacy walk, which collects garbage at its final_retain node.
        // A tablet does not necessarily materialize a snapshot at every version: batch publish folds a run of
        // txns into a single snapshot at the batch's final version, so the floor can legitimately be absent
        // for THIS tablet (its garbage then lives in a retained higher version, reclaimed by a later,
        // higher-floor pass) -- a NotFound here is not corruption.
        int64_t version;
        bool anchored = false;
        if (is_fresh) {
            auto res = get_tablet_metadata_for_vacuum(tablet_mgr, anchor_tablet_id, tablet_id, to_delete_high,
                                                      true /* fill_data_cache */);
            if (res.ok()) {
                // Floor exists: collect its garbage and enter the chain directly from its prev_garbage_version
                // -- the walk is already anchored on a materialized version.
                auto floor_metadata = std::move(res).value();
                RETURN_IF_ERROR(collect_garbage_files(*floor_metadata, data_dir, &datafile_deleter,
                                                      &shared_file_deleter, &garbage_data_size, tablet_retain_info));
                version = floor_metadata->prev_garbage_version();
                anchored = true;
            } else if (res.status().is_not_found()) {
                // Floor folded away on this tablet: nothing to collect here; enter just below and let the walk
                // step down to the nearest existing version to anchor.
                version = to_delete_high - 1;
            } else {
                return res.status();
            }
        } else {
            // Resume round: to_delete_high was already deleted by an earlier chunk; enter at to_delete_high - 1
            // (which may itself be a hole -- the walk steps down to anchor).
            version = to_delete_high - 1;
        }
        const int64_t entry = version;
        while (version >= to_delete_low) {
            if (auto st = check_vacuum_deadline(deadline_ms); !st.ok()) {
                return st.clone_and_append(fmt::format("tablet_id={}", tablet_id));
            }
            auto res = get_tablet_metadata_for_vacuum(tablet_mgr, anchor_tablet_id, tablet_id, version,
                                                      true /* fill_data_cache */);
            if (res.status().is_not_found()) {
                // The prev_garbage_version chain links only materialized versions, so once anchored a NotFound
                // is the genuine chain bottom (a version already deleted by an earlier pass, or below this
                // tablet's existence) -- stop. Before anchoring, the directly-set entry may be a batch-publish
                // hole; step down (at most one folded batch) to the nearest existing version to anchor.
                if (anchored) {
                    break;
                }
                --version;
                continue;
            } else if (!res.ok()) {
                return res.status();
            }
            anchored = true;
            auto metadata = std::move(res).value();
            RETURN_IF_ERROR(collect_garbage_files(*metadata, data_dir, &datafile_deleter, &shared_file_deleter,
                                                  &garbage_data_size, tablet_retain_info));
            CHECK_LT(metadata->prev_garbage_version(), version);
            version = metadata->prev_garbage_version();
        }
        RETURN_IF_ERROR(datafile_deleter.finish());
        (*vacuumed_files) += datafile_deleter.delete_count();
        *vacuumed_file_size += garbage_data_size;
        VLOG(2) << "incremental vacuum commit tablet=" << tablet_id << " committed=[" << to_delete_low << ","
                << to_delete_high << ")"
                << " entry=" << entry << " gc_files=" << datafile_deleter.delete_count()
                << " gc_bytes=" << garbage_data_size;
    }

    // Step 2: shared data files no longer referenced by any metadata still alive at the retain floor
    // |pass_start_version| (the lowest surviving version this pass).
    if (!shared_file_deleter.is_empty() && !enable_shared_file_cleanup) {
        // Incomplete tablet set for the partition: cannot safely decide shared-file liveness.
        shared_file_deleter.clear();
    }
    if (!shared_file_deleter.is_empty()) {
        RETURN_IF_ERROR(collect_alive_shared_files(tablet_mgr, tablet_infos, pass_start_version,
                                                   max_empty_walk_versions, root_dir, anchor_tablet_id,
                                                   &shared_file_deleter, deadline_ms));
        RETURN_IF_ERROR(check_vacuum_deadline(deadline_ms));
        RETURN_IF_ERROR(shared_file_deleter.finish());
        (*vacuumed_files) += shared_file_deleter.delete_count();
    }

    // Step 3: delete the metadata files in [to_delete_low, to_delete_high) (high exclusive: it is the
    // retained floor). Every version here is strictly below the floor, so nothing retained is touched.
    AsyncFileDeleter metafile_deleter(INT64_MAX, metafile_delete_cb);
    if (enable_file_bundling) {
        // Special case mirrored from vacuum_tablet_metadata: after an alter, the version-1 initial
        // metadata may be written under each tablet's own id, so delete those by tablet_id.
        if (to_delete_low <= 1 && !retain_versions.contains(1)) {
            for (auto& tablet_info : tablet_infos) {
                RETURN_IF_ERROR(metafile_deleter.delete_file(
                        join_path(meta_dir, tablet_metadata_filename(tablet_info.tablet_id(), 1))));
            }
        }
        for (auto v = to_delete_low; v < to_delete_high; v++) {
            if (retain_versions.find(v) != retain_versions.end()) {
                continue;
            }
            RETURN_IF_ERROR(metafile_deleter.delete_file(join_path(meta_dir, tablet_metadata_filename(0, v))));
            // Bundle layout: the deleted file is the shared bundle path, but each tablet's metadata OBJECT is
            // cached under its own per-tablet path (tablet_metadata_location), so the delete callback's
            // metacache erase (keyed by the bundle path) is a no-op for them. Evict them here.
            for (auto& tablet_info : tablet_infos) {
                tablet_mgr->metacache()->erase(MetacacheKey::tablet_metadata(
                        tablet_mgr->tablet_metadata_location(tablet_info.tablet_id(), v)));
            }
        }
    } else {
        for (auto& tablet_info : tablet_infos) {
            TabletRetainInfo tablet_retain_info;
            tablet_retain_info.init(retain_versions);
            for (auto v = to_delete_low; v < to_delete_high; v++) {
                if (tablet_retain_info.contains_version(v)) {
                    continue;
                }
                RETURN_IF_ERROR(metafile_deleter.delete_file(
                        join_path(meta_dir, tablet_metadata_filename(tablet_info.tablet_id(), v))));
            }
        }
    }
    RETURN_IF_ERROR(metafile_deleter.finish());
    (*vacuumed_files) += metafile_deleter.delete_count();
    return Status::OK();
}

Status vacuum_txn_log(std::string_view root_location, int64_t min_active_txn_id, int64_t* vacuumed_files,
                      int64_t* vacuumed_file_size) {
    DCHECK(vacuumed_files != nullptr);
    DCHECK(vacuumed_file_size != nullptr);
    ASSIGN_OR_RETURN(auto fs, FileSystemFactory::CreateSharedFromString(root_location));
    auto t0 = butil::gettimeofday_s();
    auto deleter = AsyncFileDeleter(config::lake_vacuum_min_batch_delete_size);
    auto ret = Status::OK();
    auto log_dir = join_path(root_location, kTxnLogDirectoryName);
    auto iter_st = ignore_not_found(fs->iterate_dir2(log_dir, [&](DirEntry entry) {
        if (is_txn_log(entry.name)) {
            auto [tablet_id, txn_id] = parse_txn_log_filename(entry.name);
            if (txn_id >= min_active_txn_id) {
                return true;
            }
        } else if (is_txn_slog(entry.name)) {
            auto [tablet_id, txn_id] = parse_txn_slog_filename(entry.name);
            if (txn_id >= min_active_txn_id) {
                return true;
            }
        } else if (is_combined_txn_log(entry.name)) {
            auto txn_id = parse_combined_txn_log_filename(entry.name);
            if (txn_id >= min_active_txn_id) {
                return true;
            }
        } else {
            return true;
        }

        *vacuumed_files += 1;
        *vacuumed_file_size += entry.size.value_or(0);

        auto st = deleter.delete_file(join_path(log_dir, entry.name));
        if (!st.ok()) {
            LOG(WARNING) << "Fail to delete " << join_path(log_dir, entry.name) << ": " << st;
            ret.update(st);
        }
        return st.ok(); // Stop list if delete failed
    }));
    ret.update(iter_st);
    ret.update(deleter.finish());

    auto t1 = butil::gettimeofday_s();
    g_vacuum_txnlog_latency << (t1 - t0);

    return ret;
}

// Reclaim load_spill subtrees that no longer correspond to any active load.
Status vacuum_load_spill(std::string_view root_location, int64_t min_active_txn_id, bool cleanup_legacy_load_spill,
                         int64_t* deleted_files) {
    ASSIGN_OR_RETURN(auto fs, FileSystemFactory::CreateSharedFromString(root_location));
    auto t0 = butil::gettimeofday_s();
    auto ret = Status::OK();
    int64_t local_deleted = 0;

    // Object storage typically surfaces CommonPrefixes with a trailing '/'. Normalize
    // so the name-matching logic below works on both POSIX-style and S3-style listings.
    auto normalize_entry_name = [](DirEntry entry) -> std::string_view {
        std::string_view name = entry.name;
        if (!name.empty() && name.back() == '/') {
            name.remove_suffix(1);
        }
        return name;
    };

    // ---- (1) Active flat layout: <root>/load_spill_txns/<txn_id_hex>_..._<seq> ----
    // One paginated list over the flat dir; reclaim by parsing the leading hex segment.
    auto load_spill_txns_dir = join_path(root_location, kLoadSpillTxnsDirectoryName);

    // Parse the leading hex segment from "<hex>_...". Returns nullopt unless the name
    // starts with "<1..16 hex digits>_" decoding to a positive int64.
    auto parse_hex_txn_id_prefix = [](std::string_view name) -> std::optional<int64_t> {
        auto sep = name.find('_');
        if (sep == std::string_view::npos || sep == 0 || sep > 16) return std::nullopt;
        StringParser::ParseResult res = StringParser::PARSE_FAILURE;
        int64_t txn_id = StringParser::string_to_int<int64_t>(name.data(), sep, 16, &res);
        if (res != StringParser::PARSE_SUCCESS || txn_id <= 0) return std::nullopt;
        return txn_id;
    };

    std::vector<std::string> to_delete;

    auto txns_iter_st = ignore_not_found(fs->iterate_dir2(load_spill_txns_dir, [&](DirEntry entry) {
        std::string_view name = normalize_entry_name(entry);
        if (name.empty()) return true;

        // Defensive: residual sub-directory from any abandoned nested layout. Warn but do
        // not auto-delete to avoid wiping active data on a misconfigured deployment.
        if (entry.is_dir.has_value() && entry.is_dir.value()) {
            LOG_EVERY_N(WARNING, 100) << "Unexpected sub-directory under flat load_spill_txns: "
                                      << join_path(load_spill_txns_dir, std::string(name));
            return true;
        }

        auto parsed = parse_hex_txn_id_prefix(name);
        if (!parsed.has_value()) {
            LOG_EVERY_N(WARNING, 100) << "Skip unrecognized file under " << load_spill_txns_dir << ": " << name;
            return true;
        }
        if (*parsed >= min_active_txn_id) {
            return true; // still potentially in use
        }

        to_delete.emplace_back(join_path(load_spill_txns_dir, std::string(name)));
        return true;
    }));
    ret.update(txns_iter_st);

    if (!to_delete.empty()) {
        local_deleted += to_delete.size();
        delete_files_async(std::move(to_delete));
    }

    // ---- (2) Legacy layout: <root>/load_spill/<load_id>/ ----
    //
    // Safe to wipe in one shot when the caller opts in:
    //   - Post-upgrade Lake writers all use the flat layout above, so no in-flight writer
    //     produces new entries here.
    //   - Non-Lake callers (connector / SpillPartitionChunkWriter) write under a different
    //     LocationProvider root, never reachable via |root_location| of this function.
    auto legacy_dir = join_path(root_location, kLoadSpillDirectoryName);
    if (!cleanup_legacy_load_spill) {
        LOG_EVERY_N(INFO, 1000) << "Skip legacy load_spill tree (caller did not opt in): " << legacy_dir;
    } else {
        // Probe first: |delete_dir_recursive| swallows NotFound on some FS impls (e.g.
        // PosixFileSystem returns OK), so we cannot distinguish "really deleted a tree"
        // from "tree never existed" by looking at its return status alone. Avoid the
        // false +1 by skipping the call entirely when the legacy root is absent.
        auto exists_st = fs->path_exists(legacy_dir);
        if (exists_st.is_not_found()) {
            // Legacy tree never materialized on this root — common path, not a deletion.
        } else if (!exists_st.ok()) {
            LOG(WARNING) << "Fail to stat legacy load_spill tree " << legacy_dir << ": " << exists_st;
            ret.update(exists_st);
        } else {
            auto legacy_st = fs->delete_dir_recursive(legacy_dir);
            if (!legacy_st.ok()) {
                LOG(WARNING) << "Fail to delete legacy load_spill tree " << legacy_dir << ": " << legacy_st;
                ret.update(legacy_st);
            } else {
                // Recursive delete reclaims the whole subtree in one FS call; account it
                // as a single logical reclamation unit (per-file count is not surfaced).
                ++local_deleted;
            }
        }
    }

    auto t1 = butil::gettimeofday_s();
    g_vacuum_load_spill_latency << (t1 - t0);
    g_vacuum_load_spill_deleted_files << local_deleted;
    if (deleted_files != nullptr) {
        *deleted_files += local_deleted;
    }

    return ret;
}

Status vacuum_impl(TabletManager* tablet_mgr, const VacuumRequest& request, VacuumResponse* response,
                   int64_t deadline_ms) {
    if (UNLIKELY(tablet_mgr == nullptr)) {
        return Status::InvalidArgument("tablet_mgr is null");
    }
    if (UNLIKELY(request.tablet_ids_size() == 0 && request.tablet_infos_size() == 0)) {
        return Status::InvalidArgument("both tablet_ids and tablet_infos are empty");
    }
    if (UNLIKELY(request.min_retain_version() <= 0)) {
        return Status::InvalidArgument("value of min_retain_version is zero or negative");
    }
    if (UNLIKELY(request.grace_timestamp() <= 0)) {
        return Status::InvalidArgument("value of grace_timestamp is zero or nagative");
    }
    // The task may have stayed in the thread pool queue long enough that the FE caller already
    // timed out and gave up, or so long that only a sliver of the deadline window remains. Walking
    // the whole version chain only to abort mid-way would waste a worker and FS list QPS without
    // advancing any metadata, so refuse to start unless a minimum useful window is still left. The
    // window is min(5min, 1/10 of the FE timeout): 5min is roughly enough to make progress on a
    // round, while the 1/10 cap keeps it below the timeout so a freshly dispatched (full-window)
    // task is never rejected even when the timeout is configured very small. Bringing the effective
    // deadline that much earlier expresses exactly this, and a task whose deadline already passed
    // while queued is caught by the same check.
    static constexpr int64_t kMaxStartWindowMs = 5 * 60 * 1000;
    int64_t start_deadline_ms = deadline_ms;
    if (deadline_ms > 0 && request.has_timeout_ms() && request.timeout_ms() > 0) {
        start_deadline_ms -= std::min<int64_t>(kMaxStartWindowMs, request.timeout_ms() / 10);
    }
    RETURN_IF_ERROR(check_vacuum_deadline(start_deadline_ms));

    auto tablet_infos = std::vector<TabletInfoPB>();
    if (request.tablet_infos_size() > 0) {
        tablet_infos.reserve(request.tablet_infos_size());
        tablet_infos.insert(tablet_infos.begin(), request.tablet_infos().begin(), request.tablet_infos().end());
    } else { // This is a request from older version FE
        tablet_infos.reserve(request.tablet_ids_size());
        for (const auto& tablet_id : request.tablet_ids()) {
            auto& tablet_info = tablet_infos.emplace_back();
            tablet_info.set_tablet_id(tablet_id);
            tablet_info.set_min_version(0);
        }
    }
    // Under file-bundling / shared-file-cleanup, FE picks a single aggregator node to
    // run vacuum for the whole batch and it may not own tablet_infos[0]. Prefer a
    // locally-owned tablet id as the root-location anchor to avoid a get-shard-info RPC
    // when downstream fs ops resolve the URI.
    std::vector<int64_t> candidate_tablet_ids;
    candidate_tablet_ids.reserve(tablet_infos.size());
    for (const auto& info : tablet_infos) {
        candidate_tablet_ids.push_back(info.tablet_id());
    }
    // The same anchor resolves every tablet's metadata read, not just |root_loc|; see
    // get_tablet_metadata_for_vacuum().
    const int64_t anchor_tablet_id = tablet_mgr->pick_local_anchor_tablet_id(candidate_tablet_ids);
    auto root_loc = tablet_mgr->tablet_root_location(anchor_tablet_id);
    auto min_retain_version = request.min_retain_version();
    auto grace_timestamp = request.grace_timestamp();
    auto min_active_txn_id = request.min_active_txn_id();
    std::unordered_set<int64_t> retain_versions;
    if (request.retain_versions_size() > 0) {
        retain_versions.insert(request.retain_versions().begin(), request.retain_versions().end());
    }

    for (const auto& snapshot : request.retain_snapshots()) {
        if (!snapshot.has_version() || snapshot.version() <= 0) {
            return Status::InvalidArgument("vacuum snapshot version must be positive");
        }
        retain_versions.insert(snapshot.version());
    }

    int64_t vacuumed_files = 0;
    int64_t vacuumed_file_size = 0;
    int64_t vacuumed_version = 0;
    int64_t extra_file_size = 0;

    std::sort(tablet_infos.begin(), tablet_infos.end(),
              [](const auto& a, const auto& b) { return a.tablet_id() < b.tablet_id(); });

    const bool enable_file_bundling = request.has_enable_file_bundling() && request.enable_file_bundling();
    bool enable_shared_file_cleanup =
            request.has_enable_shared_file_cleanup() ? request.enable_shared_file_cleanup() : enable_file_bundling;
    AsyncSharedFileDeleter shared_file_deleter(config::lake_vacuum_min_batch_delete_size);
    if (enable_shared_file_cleanup) {
        ASSIGN_OR_RETURN(enable_shared_file_cleanup, protect_snapshot_files(tablet_mgr, request, tablet_infos, root_loc,
                                                                            &shared_file_deleter, deadline_ms));
    }
    // The presence of |max_versions_per_round| is the sole switch into the incremental/resumable vacuum
    // protocol (no mode flag): an old FE never sets it, so the request falls through to the legacy
    // one-shot path below and behaves exactly as before.
    if (request.has_max_versions_per_round()) {
        const int64_t round_start_ms = butil::gettimeofday_ms();
        // The incremental protocol state the FE persisted and replays each round (see
        // VacuumStatePB): the range to commit, the resume cursor, and the pass retain floor.
        const auto& req_state = request.vacuum_state();
        const int64_t resume_from = req_state.next_propose_start_version();
        const int64_t req_to_delete_low = req_state.to_delete_low();
        const int64_t req_to_delete_high = req_state.to_delete_high();
        // The pass retain floor g: set on a fresh round and replayed by the FE on every commit round. It
        // is the lowest surviving version of the pass; the commit reads it to spare still-referenced
        // shared files and never touches anything at or above it. 0/unset on a fresh round.
        const int64_t pass_start_version = req_state.pass_start_version();
        // Pre-anchor / hole-search bound (batch-publish fold width, fed by lake_batch_publish_max_version_num).
        // Used by BOTH the commit's shared-file liveness step-up and the propose walk below. An old FE never
        // sets it: fall back to max_versions_per_round so both behave exactly as before.
        const int64_t max_empty_walk_versions =
                (request.has_max_empty_walk_versions() && request.max_empty_walk_versions() > 0)
                        ? request.max_empty_walk_versions()
                        : request.max_versions_per_round();
        // Phase 1 (commit): physically delete the inclusive range the previous round proposed and the FE
        // has persisted. Absent/empty on the very first incremental round for a partition.
        if (req_to_delete_low < req_to_delete_high) {
            if (auto st = commit_metadata_range(tablet_mgr, root_loc, anchor_tablet_id, tablet_infos, req_to_delete_low,
                                                req_to_delete_high, pass_start_version, enable_file_bundling,
                                                enable_shared_file_cleanup, max_empty_walk_versions, retain_versions,
                                                &vacuumed_files, &vacuumed_file_size, deadline_ms, shared_file_deleter);
                !st.ok()) {
                LOG(WARNING) << "incremental vacuum commit failed: partition=" << request.partition_id()
                             << " resume_from=" << resume_from << " pass_start_version=" << pass_start_version
                             << " committed=[" << req_to_delete_low << "," << req_to_delete_high << ")"
                             << ": " << st;
                return st;
            }
        }
        // Phase 2 (propose): walk forward from the resume cursor for up to |max_versions_per_round|
        // versions, computing the next delete range, the resume cursor, and (on a fresh round) the
        // retain floor, without deleting anything.
        int64_t next_to_delete_low = 0;
        int64_t next_to_delete_high = 0;
        int64_t next_cursor = 0;
        int64_t next_pass_start = 0;
        bool next_grace_blocked = false;
        if (auto st = propose_metadata_range(tablet_mgr, anchor_tablet_id, tablet_infos, min_retain_version,
                                             grace_timestamp, resume_from, request.max_versions_per_round(),
                                             max_empty_walk_versions, deadline_ms, &next_to_delete_low,
                                             &next_to_delete_high, &next_cursor, &next_pass_start, &next_grace_blocked);
            !st.ok()) {
            LOG(WARNING) << "incremental vacuum propose failed: partition=" << request.partition_id()
                         << " resume_from=" << resume_from << " min_retain=" << min_retain_version << ": " << st;
            return st;
        }
        auto* resp_state = response->mutable_vacuum_state();
        resp_state->set_to_delete_low(next_to_delete_low);
        resp_state->set_to_delete_high(next_to_delete_high);
        resp_state->set_next_propose_start_version(next_cursor);
        // Tell the FE whether an empty proposal is grace-blocked (wait) or drained (ignorable), so a
        // drained node on a multi-node partition does not zero the aggregate and orphan another node's
        // backlog. Only meaningful when the proposal is empty; harmless otherwise.
        resp_state->set_grace_blocked(next_grace_blocked);
        // Only a fresh round (resume cursor 0/unset) establishes the pass retain floor; the FE captures
        // it then and holds it constant for the rest of the pass.
        if (resume_from == 0) {
            resp_state->set_pass_start_version(next_pass_start);
        }
        LOG(INFO) << "incremental vacuum: partition=" << request.partition_id() << " bundling=" << enable_file_bundling
                  << " min_retain=" << min_retain_version << " grace_ts=" << grace_timestamp
                  << " resume_from=" << resume_from << " pass_start_version=" << pass_start_version << " committed=["
                  << req_to_delete_low << "," << req_to_delete_high << ") proposed=[" << next_to_delete_low << ","
                  << next_to_delete_high << ") next_propose_start=" << next_cursor
                  << " vacuumed_files=" << vacuumed_files << " vacuumed_bytes=" << vacuumed_file_size
                  << " tablets=" << tablet_infos.size() << " cost=" << (butil::gettimeofday_ms() - round_start_ms)
                  << "ms";
        // NOTE: in incremental mode the response's vacuumed_version is NOT a committed per-pass
        // watermark (propose deletes nothing and never advances it). The FE advances its persisted
        // watermark from the cursor + proposed range -- the cursor resets to 0 only when a full pass
        // completes -- and must not read vacuumed_version here as "everything below is reclaimed".
        // extra_file_size is also left at 0: propose computes no orphan-size estimate, so the legacy
        // "extra minus vacuumed" adjustment below is skipped (it would otherwise report a negative).
    } else {
        RETURN_IF_ERROR(vacuum_tablet_metadata(tablet_mgr, root_loc, anchor_tablet_id, tablet_infos, min_retain_version,
                                               grace_timestamp, enable_file_bundling, enable_shared_file_cleanup,
                                               &vacuumed_files, &vacuumed_file_size, &vacuumed_version,
                                               &extra_file_size, retain_versions, deadline_ms, shared_file_deleter));
        extra_file_size -= vacuumed_file_size;
    }
    if (request.delete_txn_log()) {
        RETURN_IF_ERROR(vacuum_txn_log(root_loc, min_active_txn_id, &vacuumed_files, &vacuumed_file_size));
        // NOTE: vacuum_load_spill is intentionally NOT called from this high-frequency
        // auto-vacuum path. It is invoked exclusively by vacuum_full (60s cycle) so its
        // list QPS does not contend with the merge task hot-delete path under S3 list
        // rate limits.
    }
    response->set_vacuumed_files(vacuumed_files);
    response->set_vacuumed_file_size(vacuumed_file_size);
    response->set_vacuumed_version(vacuumed_version);
    response->set_extra_file_size(extra_file_size);
    for (const auto& tablet_info : tablet_infos) {
        response->add_tablet_infos()->CopyFrom(tablet_info);
    }
    return Status::OK();
}

void vacuum(TabletManager* tablet_mgr, const VacuumRequest& request, VacuumResponse* response, int64_t deadline_ms) {
    auto st = vacuum_impl(tablet_mgr, request, response, deadline_ms);
    LOG_IF(ERROR, !st.ok()) << "Fail to vacuum partition " << request.partition_id() << ": " << st;
    st.to_protobuf(response->mutable_status());
}

// The state of the bundle tablet meta, used to determine whether the bundle file can be deleted.
// ALL_TABLETS_TO_BE_DELETED means all tablets in this bundle tablet meta are going to be deleted,
// SOME_TABLETS_NOT_TO_BE_DELETED means some tablets in this bundle tablet meta aren't going to be deleted,
// NO_TABLETS_TO_BE_DELETED means no tablets in this bundle tablet meta are going to be deleted.
enum class BundleTabletMetaState {
    ALL_TABLETS_TO_BE_DELETED = 0,
    SOME_TABLETS_NOT_TO_BE_DELETED = 1,
    NO_TABLETS_TO_BE_DELETED = 2,
};

static bool can_bundle_meta_file_to_be_deleted(const BundleTabletMetaState& state) {
    // if there are some tablets in this bundle meta that are not to be deleted,
    // we can not delete the bundle file.
    return state == BundleTabletMetaState::ALL_TABLETS_TO_BE_DELETED;
}

// |to_delete_tablet_ids| must be sorted. If |present_tablet_ids| is not null, the tablets of
// |to_delete_tablet_ids| found in the bundle are added to it.
static StatusOr<BundleTabletMetaState> check_bundle_tablet_meta_state(const std::string& meta_path,
                                                                      const std::vector<int64_t>& to_delete_tablet_ids,
                                                                      std::unordered_set<int64_t>* present_tablet_ids) {
    ASSIGN_OR_RETURN(auto fs, FileSystemFactory::CreateSharedFromString(meta_path));
    // Read the entire file content into a string.
    ASSIGN_OR_RETURN(auto serialized_string, TabletManager::read_bundle_metadata_file_with_meter(
                                                     fs.get(), meta_path, /*skip_fill_local_cache=*/true));
    // Parse the bundle tablet metadata from the serialized string.
    BundleTabletMetadataPtr bundle_metadata;
    RETURN_IF_ERROR(TabletManager::parse_bundle_metadata_with_reread(
            fs.get(), meta_path, /*skip_fill_local_cache=*/true, std::move(serialized_string),
            [&](const std::string&, const BundleTabletMetadataPtr& footer) {
                bundle_metadata = footer;
                return Status::OK();
            }));
    bool shared_meta_contains_deleted_tablet = false;
    bool shared_meta_contains_alive_tablet = false;
    // Check if the shared metadata contains tablets that are not to be deleted.
    for (const auto& tablet_id : bundle_metadata->tablet_meta_pages()) {
        if (!std::binary_search(to_delete_tablet_ids.begin(), to_delete_tablet_ids.end(), tablet_id.first)) {
            shared_meta_contains_alive_tablet = true;
        } else {
            shared_meta_contains_deleted_tablet = true;
            if (present_tablet_ids != nullptr) {
                present_tablet_ids->insert(tablet_id.first);
            }
        }
    }
    // Determine the state of the bundle tablet meta based on the presence of deleted and alive tablets.
    if (shared_meta_contains_deleted_tablet && shared_meta_contains_alive_tablet) {
        // Some tablets in this bundle meta are not to be deleted,
        return BundleTabletMetaState::SOME_TABLETS_NOT_TO_BE_DELETED;
    } else if (shared_meta_contains_deleted_tablet) {
        // All tablets in this bundle meta are going to be deleted,
        return BundleTabletMetaState::ALL_TABLETS_TO_BE_DELETED;
    } else {
        // No tablets in this bundle meta are going to be deleted,
        return BundleTabletMetaState::NO_TABLETS_TO_BE_DELETED;
    }
}

static Status delete_files_under_txnlog(const std::string& data_dir, const TxnLogPB& log, bool contains_alive_tablets,
                                        bool is_combined_log, AsyncFileDeleter& deleter) {
    if (log.has_op_write()) {
        const auto& op = log.op_write();
        // Shared segments can be deleted only when we know all tablets in a combined log are being deleted.
        for (int i = 0; i < op.rowset().segment_metas_size(); ++i) {
            if (!is_shared_segment(op.rowset(), i) || (is_combined_log && !contains_alive_tablets)) {
                RETURN_IF_ERROR(deleter.delete_file(join_path(data_dir, op.rowset().segment_metas(i).filename())));
            }
        }
        // delete del files
        for (const auto& f : op.dels_meta()) {
            RETURN_IF_ERROR(deleter.delete_file(join_path(data_dir, f.name())));
        }
        // delete pre-built tombstone sstables (empty name = del file had no sstable)
        for (const auto& f : op.del_ssts()) {
            if (!f.name().empty()) {
                RETURN_IF_ERROR(deleter.delete_file(join_path(data_dir, f.name())));
            }
        }
    }
    if (log.has_op_compaction()) {
        const auto& op = log.op_compaction();
        for (int i = 0; i < op.output_rowset().segment_metas_size(); ++i) {
            if (!is_shared_segment(op.output_rowset(), i) || (is_combined_log && !contains_alive_tablets)) {
                RETURN_IF_ERROR(
                        deleter.delete_file(join_path(data_dir, op.output_rowset().segment_metas(i).filename())));
            }
        }
    }
    if (log.has_op_schema_change()) {
        const auto& op = log.op_schema_change();
        for (const auto& rowset : op.rowsets()) {
            for (int i = 0; i < rowset.segment_metas_size(); ++i) {
                if (!is_shared_segment(rowset, i) || (is_combined_log && !contains_alive_tablets)) {
                    RETURN_IF_ERROR(deleter.delete_file(join_path(data_dir, rowset.segment_metas(i).filename())));
                }
            }
        }
    }
    return Status::OK();
}

// TODO: remote list objects requests
// |is_range_distribution| arrives from FE and is then strengthened, never weakened, by what the dropped
// tablets' own metadata says. A range-distributed table's tablets share physical data files with the
// tablets a reshard produced, so this path must not delete their data -- the tablets that inherited those
// files are still reading them. Reading it off the dropped tablet's metadata is not enough on its own,
// because a reshard leaves that metadata behind for vacuum to remove, and once it is gone the tablet
// looks non-range and its still-shared files were deleted. FE reads the table definition, so its answer
// survives that; an older FE sends nothing and leaves only the metadata-derived answer, as before.
Status delete_tablets_impl(TabletManager* tablet_mgr, const std::string& root_dir,
                           const std::vector<int64_t>& tablet_ids, bool is_range_distribution) {
    DCHECK(tablet_mgr != nullptr);
    DCHECK(std::is_sorted(tablet_ids.begin(), tablet_ids.end()));

    // A partition can have thousands of versions, each read from remote storage. Stop between the reads when the process
    // exits, or its exit would wait for all of them. Metadata is deleted last, so FE can send the request again.
    RETURN_IF_ERROR(check_vacuum_process_exit());

    ASSIGN_OR_RETURN(auto fs, FileSystemFactory::CreateSharedFromString(root_dir));

    // Newest first, so that the first bundle recorded below is the one every tablet's walk can start in.
    std::set<int64_t, std::greater<>> bundle_tablet_versions;
    std::unordered_map<int64_t, std::set<int64_t>> tablet_versions;
    //                 ^^^^^^^ tablet id
    //                          ^^^^^^^^^^^^^^^^^ versions of this tablet's own (non-bundle) metadata files

    auto meta_dir = join_path(root_dir, kMetadataDirectoryName);
    auto data_dir = join_path(root_dir, kSegmentDirectoryName);
    auto log_dir = join_path(root_dir, kTxnLogDirectoryName);

    std::set<std::string> txn_logs;
    std::set<std::string> combine_txn_logs;
    RETURN_IF_ERROR(ignore_not_found(fs->iterate_dir(log_dir, [&](std::string_view name) {
        if (is_txn_log(name)) {
            auto [tablet_id, txn_id] = parse_txn_log_filename(name);
            if (!std::binary_search(tablet_ids.begin(), tablet_ids.end(), tablet_id)) {
                return true;
            }
        } else if (is_txn_slog(name)) {
            auto [tablet_id, txn_id] = parse_txn_slog_filename(name);
            if (!std::binary_search(tablet_ids.begin(), tablet_ids.end(), tablet_id)) {
                return true;
            }
        } else if (is_txn_vlog(name)) {
            auto [tablet_id, version] = parse_txn_vlog_filename(name);
            if (!std::binary_search(tablet_ids.begin(), tablet_ids.end(), tablet_id)) {
                return true;
            }
        } else if (is_combined_txn_log(name)) {
            // should be deleted
            combine_txn_logs.emplace(name);
            return true;
        } else {
            return true;
        }

        auto [_, inserted] = txn_logs.emplace(name);
        LOG_IF(FATAL, !inserted) << kDuplicateFilesError << " duplicate file:" << join_path(log_dir, name);

        return true;
    })));

    AsyncFileDeleter deleter(config::lake_vacuum_min_batch_delete_size);
    // Used to avoid deleting shared files that are shared by multiple tablets.
    AsyncSharedFileDeleter dummy_shared_file_deleter(config::lake_vacuum_min_batch_delete_size);

    RETURN_IF_ERROR(ignore_not_found(fs->iterate_dir(meta_dir, [&](std::string_view name) {
        if (!is_tablet_metadata(name)) {
            return true;
        }
        auto [tablet_id, version] = parse_tablet_metadata_filename(name);
        // if the tablet is the bundle tablet, we need to record the version.
        // And if the version is equal to kInitialVersion, it means this is the initial tablet meta,
        // not bundle tablet meta.
        if (tablet_id == 0 && version != kInitialVersion) {
            bundle_tablet_versions.insert(version);
            return true;
        }
        // if the tablet is not in tablet_ids, we need to skip it.
        if (!std::binary_search(tablet_ids.begin(), tablet_ids.end(), tablet_id)) {
            return true;
        }
        tablet_versions[tablet_id].insert(version);
        return true;
    })));

    // For tablet meta, there are three cases:
    // 1. This tablet meta is the bundle tablet meta, and all tablets in this bundle tablet meta are going to be deleted.
    // 2. This tablet meta is the bundle tablet meta, and some tablets in this bundle tablet aren't going to be deleted.
    // 3. This tablet meta is not the bundle tablet meta, and it is going to be deleted.
    //
    // We will check the bundle tablet meta state for each version in bundle_tablet_versions.
    // ALL_TABLETS_TO_BE_DELETED means all tablets in this bundle tablet meta are going to be deleted,
    // SOME_TABLETS_NOT_TO_BE_DELETED means some tablets in this bundle tablet meta aren't going to be deleted,
    // NO_TABLETS_TO_BE_DELETED means no tablets in this bundle tablet meta are going to be deleted.
    //
    // we will only delete the bundle segment files and bundle tablet meta when the state is ALL_TABLETS_TO_BE_DELETED.
    // A tablet meta that is not the bundle tablet meta is deleted unless a bundle tablet meta has the same version.
    // Prefer a locally-owned tablet id as the anchor so that downstream fs ops on the URI
    // can resolve the shard from the staros worker cache instead of paying for a
    // get-shard-info RPC when the vacuum aggregator does not own tablet_ids[0]. The anchor
    // is independent of `version`, so compute it once before the loop.
    const int64_t anchor_tablet_id = tablet_mgr->pick_local_anchor_tablet_id(tablet_ids);
    // Bundle version -> state, for the bundles that hold a tablet being deleted. The state is the same for
    // every tablet being deleted, so it is kept per version.
    std::map<int64_t, BundleTabletMetaState> bundle_version_states;
    // The tablets being deleted that the newest version in |bundle_version_states| holds.
    std::unordered_set<int64_t> tablets_in_newest_bundle;
    for (auto version : bundle_tablet_versions) {
        RETURN_IF_ERROR(check_vacuum_process_exit());
        // Get the path of the bundle tablet metadata file for this version.
        auto path = tablet_mgr->bundle_tablet_metadata_location(anchor_tablet_id, version);

        // Check the state of the bundle tablet metadata for this version
        // This tells us whether all tablets in this bundle are being deleted or not
        ASSIGN_OR_RETURN(
                auto bundle_meta_state,
                check_bundle_tablet_meta_state(path, tablet_ids,
                                               bundle_version_states.empty() ? &tablets_in_newest_bundle : nullptr));

        // If there are any tablets to be deleted in this bundle (not NO_TABLETS_TO_BE_DELETED),
        // record its state; it will be used later to determine if bundle files can be deleted
        if (bundle_meta_state != BundleTabletMetaState::NO_TABLETS_TO_BE_DELETED) {
            bundle_version_states[version] = bundle_meta_state;
        }
    }
    const auto num_kept_bundles =
            std::count_if(bundle_version_states.begin(), bundle_version_states.end(),
                          [](const auto& e) { return !can_bundle_meta_file_to_be_deleted(e.second); });
    // Normal while the partition is alive. If the partition is gone, the caller left out some of its tablets, and
    // nothing deletes these files later: the caller forgets the tablets once this request succeeds.
    LOG_IF(INFO, num_kept_bundles > 0) << "Keep " << num_kept_bundles << " of " << bundle_version_states.size()
                                       << " bundle metadata files and the data files they share in " << root_dir
                                       << ", because they contain tablets other than the " << tablet_ids.size()
                                       << " tablets to delete";
    if (!bundle_version_states.empty()) {
        // Any tablet being deleted may be in a bundle, so every one of them is walked below.
        for (auto tablet_id : tablet_ids) {
            tablet_versions.try_emplace(tablet_id);
        }
    }

    // The walk may need cached metadata. Evict on exit, including after a partial deletion failure:
    // already-deleted bundles will not be listed on a retry.
    DeferOp evict_dropped_metadata([&] {
        for (auto tablet_id : tablet_ids) {
            for (const auto& [version, state] : bundle_version_states) {
                tablet_mgr->metacache()->erase(
                        MetacacheKey::tablet_metadata(tablet_mgr->tablet_metadata_location(tablet_id, version)));
            }
            tablet_mgr->erase_latest_cached_tablet_metadata(tablet_id);
        }
    });

    // Shared files may go only at a version whose bundle holds nothing but tablets being deleted. A tablet's
    // own file at such a version follows the bundle, and a version no listing recorded (reachable only
    // through a stale metacache entry) keeps its shared files.
    auto can_delete_shared_files_at = [&](int64_t version) {
        auto it = bundle_version_states.find(version);
        return it != bundle_version_states.end() && can_bundle_meta_file_to_be_deleted(it->second);
    };
    int64_t newest_bundle_version = std::numeric_limits<int64_t>::min();
    int64_t oldest_bundle_version = std::numeric_limits<int64_t>::max();
    if (!bundle_version_states.empty()) {
        newest_bundle_version = bundle_version_states.rbegin()->first;
        oldest_bundle_version = bundle_version_states.begin()->first;
    }

    for (auto& [tablet_id, own_versions] : tablet_versions) {
        DCHECK(!own_versions.empty() || !bundle_version_states.empty());
        int64_t max_version = newest_bundle_version;
        int64_t min_version = oldest_bundle_version;
        if (!own_versions.empty()) {
            max_version = std::max(max_version, *own_versions.rbegin());
            min_version = std::min(min_version, *own_versions.begin());
        }

        // Unless the tablet has its own file at |max_version|, its walk starts in the newest bundle. A tablet
        // a reshard replaced is no longer in that bundle, and without a cached copy the read there returns
        // NotFound, which ends the walk before it collects anything: skip the read and the shard lookup it costs.
        if (own_versions.count(max_version) == 0 && tablets_in_newest_bundle.count(tablet_id) == 0 &&
            tablet_mgr->metacache()->lookup_tablet_metadata(MetacacheKey::tablet_metadata(
                    tablet_mgr->tablet_metadata_location(tablet_id, max_version))) == nullptr) {
            continue;
        }

        TabletMetadataPtr latest_metadata = nullptr;

        // Find metadata files that has garbage data files and delete all those files
        for (int64_t garbage_version = max_version; garbage_version >= min_version;
             /**/) {
            RETURN_IF_ERROR(check_vacuum_process_exit());
            auto res = tablet_mgr->get_tablet_metadata_via_anchor(
                    tablet_id, garbage_version, anchor_tablet_id,
                    CacheOptions{.fill_meta_cache = false, .fill_data_cache = false});
            if (res.status().is_not_found()) {
                break;
            } else if (!res.ok()) {
                LOG(ERROR) << "Fail to read tablet_id=" << tablet_id << ", version=" << garbage_version << ": "
                           << res.status();
                return res.status();
            } else {
                auto metadata = std::move(res).value();
                if (latest_metadata == nullptr) {
                    latest_metadata = metadata;
                    if (latest_metadata->has_range()) {
                        is_range_distribution = true;
                    }
                }
                int64_t dummy_file_size = 0;
                // For range distribution tablets, always protect shared files in garbage
                // collection. can_bundle_meta_file_to_be_deleted is unreliable after tablet
                // split because new split tablets may still reference shared files.
                const bool allow_delete_shared = !is_range_distribution && can_delete_shared_files_at(garbage_version);
                RETURN_IF_ERROR(collect_garbage_files(*metadata, data_dir, &deleter,
                                                      allow_delete_shared ? nullptr : &dummy_shared_file_deleter,
                                                      &dummy_file_size, TabletRetainInfo()));
                if (metadata->has_prev_garbage_version()) {
                    garbage_version = metadata->prev_garbage_version();
                } else {
                    break;
                }
            }
        }

        if (latest_metadata != nullptr) {
            // For range distribution tablets, skip data file deletion entirely.
            // After tablet split, data files in pre-split metadata may be shared with
            // new tablets but not marked as shared (shared flag only exists in the
            // split-version metadata which may have been vacuumed).
            // Data files will be cleaned up by new tablets' regular vacuum.
            if (!is_range_distribution) {
                const bool allow_delete_shared_files = can_delete_shared_files_at(latest_metadata->version());
                for (const auto& rowset : latest_metadata->rowsets()) {
                    for (int i = 0; i < rowset.segment_metas_size(); ++i) {
                        if (!is_shared_segment(rowset, i) || allow_delete_shared_files) {
                            const auto& segment_meta = rowset.segment_metas(i);
                            RETURN_IF_ERROR(deleter.delete_file(join_path(data_dir, segment_meta.filename())));
                            // Delete the segment's per-segment .vi sidecars under the same shared guard
                            // (skipped while a sibling may still reference a shared segment), named by
                            // the segment's recorded owner so the right file is removed after a split.
                            for (int64_t vi_id : segment_meta.vector_index_ids()) {
                                RETURN_IF_ERROR(deleter.delete_file(join_path(
                                        data_dir, gen_vector_index_filename_for_segment(segment_meta, vi_id))));
                            }
                        }
                    }
                    for (const auto& del_file : rowset.del_files()) {
                        if (!del_file.shared() || allow_delete_shared_files) {
                            RETURN_IF_ERROR(deleter.delete_file(join_path(data_dir, del_file.name())));
                        }
                    }
                }
                if (latest_metadata->has_delvec_meta()) {
                    for (const auto& [v, f] : latest_metadata->delvec_meta().version_to_file()) {
                        if (!f.shared() || allow_delete_shared_files) {
                            RETURN_IF_ERROR(deleter.delete_file(join_path(data_dir, f.name())));
                        }
                    }
                }
                if (latest_metadata->has_dcg_meta()) {
                    for (const auto& [_, dcg] : latest_metadata->dcg_meta().dcgs()) {
                        for (int i = 0; i < dcg.column_files_size(); ++i) {
                            const bool shared_file = i < dcg.shared_files_size() && dcg.shared_files(i);
                            if (!shared_file || allow_delete_shared_files) {
                                RETURN_IF_ERROR(deleter.delete_file(join_path(data_dir, dcg.column_files(i))));
                            }
                        }
                    }
                }
                // IDG .idx files for the latest metadata during full vacuum.
                if (latest_metadata->has_idg_meta()) {
                    for (const auto& [_, idg_ver] : latest_metadata->idg_meta().idgs()) {
                        for (const auto& entry : idg_ver.entries()) {
                            if (!entry.has_index_file() || entry.index_file().empty()) continue;
                            if (!entry.shared_file() || allow_delete_shared_files) {
                                RETURN_IF_ERROR(deleter.delete_file(join_path(data_dir, entry.index_file())));
                            }
                        }
                    }
                }
                if (latest_metadata->sstable_meta().sstables_size() > 0) {
                    for (const auto& sst : latest_metadata->sstable_meta().sstables()) {
                        if (!sst.shared() || allow_delete_shared_files) {
                            RETURN_IF_ERROR(deleter.delete_file(join_path(data_dir, sst.filename())));
                        }
                    }
                }
            }
        }
    }

    // A retry that straddled a writer-flag change can leave a damaged version log next to a valid one in the other
    // format for the same version. Publish reads the valid one and never deletes the other format's file, so the
    // damaged one stays until the tablet is dropped. Both hold the same statements of one transaction and name the
    // same data files, so the walk below needs only the valid one. Delete the damaged one first and synchronously:
    // should this drop fail later, its retry then finds the valid one alone instead of a damaged file it cannot walk.
    std::vector<std::string> damaged_vlogs;
    for (const auto& log_name : txn_logs) {
        if (!is_txn_vlog_group_file(log_name)) {
            continue;
        }
        const auto [tablet_id, version] = parse_txn_vlog_filename(log_name);
        auto legacy_name = txn_vlog_filename(tablet_id, version);
        if (txn_logs.count(legacy_name) == 0) {
            continue;
        }
        RETURN_IF_ERROR(check_vacuum_process_exit());
        auto group = tablet_mgr->get_txn_vlog_group(join_path(log_dir, log_name), false);
        auto legacy = tablet_mgr->get_txn_vlog_group(join_path(log_dir, legacy_name), false);
        if (group.status().is_corruption() && legacy.ok()) {
            LOG(WARNING) << "Deleting damaged version log " << join_path(log_dir, log_name) << ": the same version's "
                         << legacy_name << " is valid. error: " << group.status();
            damaged_vlogs.push_back(log_name);
        } else if (legacy.status().is_corruption() && group.ok()) {
            LOG(WARNING) << "Deleting damaged version log " << join_path(log_dir, legacy_name)
                         << ": the same version's " << log_name << " is valid. error: " << legacy.status();
            damaged_vlogs.push_back(std::move(legacy_name));
        }
    }
    for (const auto& log_name : damaged_vlogs) {
        auto [tablet_id, version] = parse_txn_vlog_filename(log_name);
        tablet_mgr->metacache()->erase(MetacacheKey::txn_log(
                join_path(tablet_mgr->location_provider()->txn_log_root_location(tablet_id), log_name)));
        RETURN_IF_ERROR(ignore_not_found(fs->delete_file(join_path(log_dir, log_name))));
        txn_logs.erase(log_name);
    }

    for (const auto& log_name : txn_logs) {
        RETURN_IF_ERROR(check_vacuum_process_exit());
        if (is_txn_vlog_group_file(log_name)) {
            // A statement group holds the logs of several statements and is never in the metacache. Every other
            // txn log is read below as before statement groups existed.
            auto group = tablet_mgr->get_txn_vlog_group(join_path(log_dir, log_name), false);
            if (group.status().is_not_found()) {
                continue;
            }
            RETURN_IF_ERROR(group.status());
            // As below: the data of a range distribution tablet may have been applied to new tablets.
            if (!is_range_distribution) {
                for (const auto& log : *group) {
                    RETURN_IF_ERROR(delete_files_under_txnlog(data_dir, *log, false, false, deleter));
                }
            }
            RETURN_IF_ERROR(deleter.delete_file(join_path(log_dir, log_name)));
            continue;
        }
        auto res = tablet_mgr->get_txn_log(join_path(log_dir, log_name), false);
        if (res.status().is_not_found()) {
            continue;
        } else if (!res.ok()) {
            return res.status();
        } else {
            auto log_ptr = std::move(res).value();
            // For range distribution tablets, skip deleting data files referenced by txn logs
            // because they may have been applied to new tablets after tablet split.
            if (!is_range_distribution) {
                RETURN_IF_ERROR(delete_files_under_txnlog(data_dir, *log_ptr, false, false, deleter));
            }
            // delete txnlog
            auto [tablet_id, txn_id] = parse_txn_log_filename(log_name);
            tablet_mgr->metacache()->erase(MetacacheKey::txn_log(
                    join_path(tablet_mgr->location_provider()->txn_log_root_location(tablet_id), log_name)));
            RETURN_IF_ERROR(deleter.delete_file(join_path(log_dir, log_name)));
        }
    }

    for (const auto& log_name : combine_txn_logs) {
        RETURN_IF_ERROR(check_vacuum_process_exit());
        auto res = tablet_mgr->get_combined_txn_log(join_path(log_dir, log_name), false);
        if (res.status().is_not_found()) {
            continue;
        } else if (!res.ok()) {
            return res.status();
        } else {
            auto combine_log_ptr = std::move(res).value();
            // check whether every txn_log is contained in tablet_ids.
            // If not, it means this combine txn log is also shared by other alive tablets.
            bool contains_alive_tablets = false;
            for (const auto& log : combine_log_ptr->txn_logs()) {
                if (!std::binary_search(tablet_ids.begin(), tablet_ids.end(), log.tablet_id())) {
                    contains_alive_tablets = true;
                    break;
                }
            }
            // delete files under txnlog
            for (const auto& log : combine_log_ptr->txn_logs()) {
                if (std::binary_search(tablet_ids.begin(), tablet_ids.end(), log.tablet_id())) {
                    tablet_mgr->metacache()->erase(
                            MetacacheKey::txn_log(tablet_mgr->txn_log_location(log.tablet_id(), log.txn_id())));
                    if (!is_range_distribution) {
                        RETURN_IF_ERROR(
                                delete_files_under_txnlog(data_dir, log, contains_alive_tablets, true, deleter));
                    }
                }
            }
            // delete txnlog
            if (!contains_alive_tablets) {
                ASSIGN_OR_RETURN(auto cache_key, MetacacheKey::combined_txn_log(*tablet_mgr->location_provider(),
                                                                                join_path(log_dir, log_name)));
                tablet_mgr->metacache()->erase(cache_key);
                RETURN_IF_ERROR(deleter.delete_file(join_path(log_dir, log_name)));
            }
        }
    }

    // Delete metadata files last.
    for (auto& [tablet_id, own_versions] : tablet_versions) {
        for (auto version : own_versions) {
            // A version that also has a bundle file follows the bundle's state, and the tablet's own file stays.
            if (bundle_version_states.count(version) == 0) {
                // delete the individual tablet metadata file
                auto path = join_path(meta_dir, tablet_metadata_filename(tablet_id, version));
                erase_tablet_metadata_from_metacache(tablet_mgr, {path});
                RETURN_IF_ERROR(deleter.delete_file(std::move(path)));
            }
        }
    }
    for (auto& [version, state] : bundle_version_states) {
        // A bundle file can only be deleted when every tablet in it is being deleted.
        if (state == BundleTabletMetaState::ALL_TABLETS_TO_BE_DELETED) {
            auto path = join_path(meta_dir, tablet_metadata_filename(0, version));
            RETURN_IF_ERROR(deleter.delete_file(std::move(path)));
        }
    }

    return deleter.finish();
}

void delete_tablets(TabletManager* tablet_mgr, const DeleteTabletRequest& request, DeleteTabletResponse* response) {
    DCHECK(tablet_mgr != nullptr);
    DCHECK(request.tablet_ids_size() > 0);
    DCHECK(response != nullptr);
    std::vector<int64_t> tablet_ids(request.tablet_ids().begin(), request.tablet_ids().end());
    std::sort(tablet_ids.begin(), tablet_ids.end());
    // With file bundling the drop-tablet RPC targets a single aggregator node that may
    // not own tablet_ids[0]. Pick a locally-owned tablet id as the root-location anchor
    // so downstream fs ops don't trigger a get-shard-info RPC.
    auto root_dir = tablet_mgr->tablet_root_location(tablet_mgr->pick_local_anchor_tablet_id(tablet_ids));
    auto st = delete_tablets_impl(tablet_mgr, root_dir, tablet_ids, request.is_range_distribution());
    st.to_protobuf(response->mutable_status());
}

void delete_txn_log(TabletManager* tablet_mgr, const DeleteTxnLogRequest& request, DeleteTxnLogResponse* response) {
    DCHECK(tablet_mgr != nullptr);
    DCHECK(request.tablet_ids_size() > 0);
    DCHECK(response != nullptr);

    std::vector<std::string> files_to_delete;
    files_to_delete.reserve(request.tablet_ids_size() * (request.txn_ids_size() + request.txn_infos_size()));

    for (auto tablet_id : request.tablet_ids()) {
        // For each DeleteTxnLogRequest, FE will only set one of txn_ids and txn_infos, here we don't want
        // to bother with determining which one is set, just iterate through both.
        for (auto txn_id : request.txn_ids()) {
            auto log_path = tablet_mgr->txn_log_location(tablet_id, txn_id);
            files_to_delete.emplace_back(log_path);
            tablet_mgr->metacache()->erase(MetacacheKey::txn_log(log_path));
        }
        for (auto&& info : request.txn_infos()) {
            // Writers also cache the individual tablet log when the persisted file is combined.
            tablet_mgr->metacache()->erase(
                    MetacacheKey::txn_log(tablet_mgr->txn_log_location(tablet_id, info.txn_id())));
            auto log_path = info.combined_txn_log() ? tablet_mgr->combined_txn_log_location(tablet_id, info.txn_id())
                                                    : tablet_mgr->txn_log_location(tablet_id, info.txn_id());
            files_to_delete.emplace_back(log_path);
            if (info.combined_txn_log()) {
                auto cache_key = MetacacheKey::combined_txn_log(*tablet_mgr->location_provider(), log_path);
                if (cache_key.ok()) {
                    tablet_mgr->metacache()->erase(*cache_key);
                } else {
                    LOG(WARNING) << "Fail to resolve combined txn log cache key for " << log_path << ": "
                                 << cache_key.status();
                }
            }
        }
    }

    delete_files_async(files_to_delete);
}

static std::string proto_to_json(const google::protobuf::Message& message) {
    json2pb::Pb2JsonOptions options;
    options.pretty_json = true;
    std::string json;
    std::string error;
    if (!json2pb::ProtoMessageToJson(message, &json, options, &error)) {
        LOG(WARNING) << "Failed to convert proto to json, " << error;
    }
    return json;
}

static StatusOr<TabletMetadataPtr> get_tablet_metadata(const string& metadata_location, bool fill_cache) {
    auto metadata = std::make_shared<TabletMetadataPB>();
    // Auto-detect the checksummed header format and fall back to legacy headerless protobuf.
    ProtobufFileWithHeader file(metadata_location, LAKE_META_HEADER_MAGIC_NUMBER,
                                /*allow_plain_protobuf_fallback=*/true);
    RETURN_IF_ERROR_WITH_WARN(file.load(metadata.get(), fill_cache), "Failed to load " + metadata_location);
    // Back-fill segment_metas from the deprecated legacy arrays for pre-feature metadata, so the
    // reference-file check below (which reads segment_metas) protects every live segment from GC.
    normalize_tablet_metadata_after_load(metadata.get());
    return metadata;
}

StatusOr<std::pair<std::list<std::string>, std::list<std::string>>> list_meta_files(
        FileSystem* fs, const std::string& metadata_root_location) {
    LOG(INFO) << "Start to list " << metadata_root_location;
    std::list<std::string> meta_files;
    std::list<std::string> bundle_meta_files;
    RETURN_IF_ERROR_WITH_WARN(
            ignore_not_found(fs->iterate_dir(metadata_root_location,
                                             [&](std::string_view name) {
                                                 if (!is_tablet_metadata(name)) {
                                                     return true;
                                                 }
                                                 auto [tablet_id, version] =
                                                         parse_tablet_metadata_filename(basename(name));
                                                 if (tablet_id == 0 && version != kInitialVersion) {
                                                     // This is a bundle tablet metadata file
                                                     bundle_meta_files.emplace_back(name);
                                                 } else {
                                                     meta_files.emplace_back(name);
                                                 }
                                                 return true;
                                             })),
            "Failed to list " + metadata_root_location);
    LOG(INFO) << "Found " << meta_files.size() << " meta files, " << bundle_meta_files.size() << " bundle meta files";
    return std::make_pair(std::move(meta_files), std::move(bundle_meta_files));
}

static StatusOr<std::map<std::string, DirEntry>> list_data_files(FileSystem* fs,
                                                                 const std::string& segment_root_location,
                                                                 int64_t expired_seconds) {
    LOG(INFO) << "Start to list " << segment_root_location;
    std::map<std::string, DirEntry> data_files;
    int64_t total_files = 0;
    int64_t total_bytes = 0;
    const auto now = std::time(nullptr);
    RETURN_IF_ERROR_WITH_WARN(ignore_not_found(fs->iterate_dir2(
                                      segment_root_location,
                                      [&](DirEntry entry) {
                                          total_files++;
                                          total_bytes += entry.size.value_or(0);

                                          // should consider segment files, sst, del file, delvector, vector index, idx, lcrm
                                          // NOTE: .idx files are produced by the ADD INDEX fast path (Index
                                          // Delta Group). Active .idx files are referenced from
                                          // TabletMetadataPB.idg_meta; dropped ones enter orphan_files via
                                          // MetaFileBuilder::apply_drop_index. Any .idx file that is older
                                          // than the expire window and not referenced by any live metadata is
                                          // a candidate here and reclaimed by the existing orphan scan logic.
                                          // NOTE: .lcrm files are the Lake Compaction Rows Mapper files produced
                                          // by (parallel and serial) PK compaction. They are referenced only from
                                          // the transaction log (OpCompaction.lcrm_file / OpParallelCompaction
                                          // subtask/orphan lcrm), never from any live TabletMetadataPB field --
                                          // on a successful publish they are consumed and deleted by
                                          // RowsMapperIterator, and superseded ones enter orphan_files. So an
                                          // .lcrm left behind by an aborted/failed/crashed compaction is
                                          // referenced by nothing durable and, before this filter included it,
                                          // could never be reclaimed by any GC path. An in-flight .lcrm is
                                          // protected here identically to the output segments the same
                                          // compaction wrote: the production full-vacuum path keeps any file
                                          // whose txn-id filename prefix is >= min_active_txn_id (see
                                          // vacuum_orphaned_datafiles, which runs this scan with
                                          // expired_seconds=0), and the offline datafile_gc tool keeps files
                                          // within its mtime expire window. So exposing .lcrm here only ever
                                          // reclaims a truly-orphaned mapper, never a live one.
                                          if (!is_segment(entry.name) && !is_sst(entry.name) &&
                                              !is_delvec(entry.name) && !is_del(entry.name) &&
                                              !is_vector_index(entry.name) && !is_idx(entry.name) &&
                                              !is_lcrm(entry.name)) {
                                              return true;
                                          }
                                          // Without an expire window a file's age is not consulted. Comparing
                                          // anyway could skip a file written moments ago: std::time() reads a
                                          // coarse clock, while a file system may stamp mtime from a finer one,
                                          // so a file written just after a second boundary can carry a later
                                          // second than |now|.
                                          if (expired_seconds <= 0) {
                                              data_files.emplace(entry.name, entry);
                                              return true;
                                          }
                                          if (!entry.mtime.has_value()) {
                                              LOG(WARNING) << "Fail to get modified time of " << entry.name;
                                              return true;
                                          }

                                          if (now >= entry.mtime.value() + expired_seconds) {
                                              data_files.emplace(entry.name, entry);
                                          }
                                          return true;
                                      })),
                              "Failed to list " + segment_root_location);
    LOG(INFO) << segment_root_location << ": Listed all data files, total files: " << total_files
              << ", total bytes: " << total_bytes << ", candidate files: " << data_files.size();
    return data_files;
}

StatusOr<std::map<std::string, DirEntry>> find_orphan_data_files(FileSystem* fs, std::string_view root_location,
                                                                 int64_t expired_seconds,
                                                                 const std::list<std::string>& meta_files,
                                                                 const std::list<std::string>& bundle_meta_files,
                                                                 std::ostream* audit_ostream) {
    const auto metadata_root_location = join_path(root_location, kMetadataDirectoryName);
    const auto segment_root_location = join_path(root_location, kSegmentDirectoryName);

    ASSIGN_OR_RETURN(auto data_files, list_data_files(fs, segment_root_location, expired_seconds));

    if (data_files.empty()) {
        return data_files;
    }

    std::set<std::string> data_files_in_metadatas;
    auto check_reference_files = [&](const TabletMetadataPtr& check_meta) {
        for (const auto& rowset : check_meta->rowsets()) {
            for (const auto& segment_meta : rowset.segment_metas()) {
                const auto& segment = segment_meta.filename();
                data_files.erase(segment);
                data_files_in_metadatas.emplace(segment);
            }
            // Protect associated .vi files, named by the segment's recorded owner (not
            // check_meta->id(): split-shared segments must be protected under the writer's name).
            for (const auto& segment_meta : rowset.segment_metas()) {
                for (int64_t vi_id : segment_meta.vector_index_ids()) {
                    auto vi_name = gen_vector_index_filename_for_segment(segment_meta, vi_id);
                    data_files.erase(vi_name);
                    data_files_in_metadatas.emplace(vi_name);
                }
            }
            for (const auto& del_file : rowset.del_files()) {
                data_files.erase(del_file.name());
                data_files_in_metadatas.emplace(del_file.name());
            }
        }

        const auto& delvector_meta = check_meta->delvec_meta();
        for (const auto& [_, file_meta_pb] : delvector_meta.version_to_file()) {
            data_files.erase(file_meta_pb.name());
            data_files_in_metadatas.emplace(file_meta_pb.name());
        }

        const auto& sstable_meta = check_meta->sstable_meta();
        for (const auto& sst : sstable_meta.sstables()) {
            data_files.erase(sst.filename());
            data_files_in_metadatas.emplace(sst.filename());
        }

        // Referenced .cols files from DCG metadata are live.
        if (check_meta->has_dcg_meta()) {
            for (const auto& [_, dcg] : check_meta->dcg_meta().dcgs()) {
                for (const auto& fname : dcg.column_files()) {
                    data_files.erase(fname);
                    data_files_in_metadatas.emplace(fname);
                }
            }
        }
        // Referenced .idx files from IDG metadata are live. Note: fully
        // tombstoned IDG entries have already been removed by apply_drop_index
        // (their files were moved to orphan_files), so iterating entries here
        // is correct without extra filtering.
        if (check_meta->has_idg_meta()) {
            for (const auto& [_, idg_ver] : check_meta->idg_meta().idgs()) {
                for (const auto& entry : idg_ver.entries()) {
                    if (entry.has_index_file() && !entry.index_file().empty()) {
                        data_files.erase(entry.index_file());
                        data_files_in_metadatas.emplace(entry.index_file());
                    }
                }
            }
        }
    };

    if (audit_ostream) {
        (*audit_ostream) << "Total meta files: " << meta_files.size() << " bundle meta files"
                         << bundle_meta_files.size() << std::endl;
    }
    LOG(INFO) << "Start to filter with metadatas, count: " << meta_files.size()
              << " bundle meta files: " << bundle_meta_files.size();

    int64_t progress = 0;
    // Iterate through all metadata files and check if the data files are referenced in them.
    for (const auto& name : meta_files) {
        RETURN_IF_ERROR(check_vacuum_process_exit());
        auto location = join_path(metadata_root_location, name);
        auto res = get_tablet_metadata(location, false);
        if (res.status().is_not_found()) { // This metadata file was deleted by another node
            LOG(INFO) << location << " is deleted by other node";
            continue;
        } else if (!res.ok()) {
            LOG(WARNING) << "Failed to read metadata file: " << location << ", error: " << res.status();
            return res.status();
        }
        const auto& metadata = res.value();
        check_reference_files(metadata);
        ++progress;
        if (audit_ostream) {
            (*audit_ostream) << '(' << progress << '/' << meta_files.size() << ") " << name << '\n'
                             << proto_to_json(*metadata) << std::endl;
        }
        LOG(INFO) << "Filtered with meta file: " << name << " (" << progress << '/' << meta_files.size() << ')';
    }

    // Iterate through all bundle metadata files and check if the data files are referenced in them.
    progress = 0;
    for (const auto& name : bundle_meta_files) {
        RETURN_IF_ERROR(check_vacuum_process_exit());
        auto location = join_path(metadata_root_location, name);
        ASSIGN_OR_RETURN(auto metadatas, TabletManager::get_metas_from_bundle_tablet_metadata(location, fs));
        for (const auto& metadata : metadatas) {
            check_reference_files(metadata);
        }
        ++progress;
        if (audit_ostream) {
            (*audit_ostream) << '(' << progress << '/' << bundle_meta_files.size() << ") " << name << std::endl;
        }
        LOG(INFO) << "Filtered with bundle meta file: " << name << " (" << progress << '/' << bundle_meta_files.size()
                  << ')';
    }

    LOG(INFO) << "Start to double checking";

    for (const auto& [name, entry] : data_files) {
        if (data_files_in_metadatas.contains(name)) {
            LOG(WARNING) << "Failed to do double checking, file: " << name;
            return Status::InternalError("Failed to do double checking");
        }
    }

    LOG(INFO) << "Succeed to do double checking";
    LOG(INFO) << "Found " << data_files.size() << " orphan files";

    return data_files;
}

static StatusOr<std::map<std::string, DirEntry>> find_orphan_data_files(FileSystem* fs, std::string_view root_location,
                                                                        int64_t expired_seconds,
                                                                        std::ostream& audit_ostream) {
    ASSIGN_OR_RETURN(auto meta_files_and_bundle_files,
                     list_meta_files(fs, join_path(root_location, kMetadataDirectoryName)));
    const auto& meta_files = std::move(meta_files_and_bundle_files.first);
    const auto& bundle_meta_files = std::move(meta_files_and_bundle_files.second);
    return find_orphan_data_files(fs, root_location, expired_seconds, meta_files, bundle_meta_files, &audit_ostream);
}

// root_location is a partition dir in s3
static StatusOr<std::pair<int64_t, int64_t>> partition_datafile_gc(std::string_view root_location,
                                                                   std::string_view audit_file_path,
                                                                   int64_t expired_seconds, bool do_delete) {
    ASSIGN_OR_RETURN(auto fs, FileSystemFactory::CreateSharedFromString(root_location));
    std::ofstream audit_ostream(std::string(audit_file_path), std::ofstream::app);

    if (audit_ostream) {
        audit_ostream << "Start to clean partition root location: " << root_location << std::endl;
    }
    LOG(INFO) << "Start to clean partition root location: " << root_location << std::endl;
    ASSIGN_OR_RETURN(auto orphan_data_files,
                     find_orphan_data_files(fs.get(), root_location, expired_seconds, audit_ostream));

    if (audit_ostream) {
        audit_ostream << "Total orphan data files: " << orphan_data_files.size() << std::endl;
    }
    LOG(INFO) << "Total orphan data files: " << orphan_data_files.size();

    std::vector<std::string> files_to_delete;
    std::set<int64_t> transaction_ids;
    int64_t bytes_to_delete = 0;
    int64_t progress = 0;
    const auto segment_root_location = join_path(root_location, kSegmentDirectoryName);
    for (const auto& [name, entry] : orphan_data_files) {
        files_to_delete.push_back(join_path(segment_root_location, name));
        transaction_ids.insert(extract_txn_id_prefix(name).value_or(0));
        bytes_to_delete += entry.size.value_or(0);
        std::time_t time = static_cast<std::time_t>(entry.mtime.value_or(0));
        std::tm tm_buf{};
        localtime_r(&time, &tm_buf);
        auto outtime = std::put_time(&tm_buf, "%Y-%m-%d %H:%M:%S");
        ++progress;
        if (audit_ostream) {
            audit_ostream << '(' << progress << '/' << orphan_data_files.size() << ") " << name
                          << ", size: " << entry.size.value_or(0) << ", time: " << outtime << std::endl;
        }
        LOG(INFO) << '(' << progress << '/' << orphan_data_files.size() << ") " << name
                  << ", size: " << entry.size.value_or(0) << ", time: " << outtime;
    }

    if (audit_ostream) {
        audit_ostream << "Total orphan data files: " << orphan_data_files.size() << ", total size: " << bytes_to_delete
                      << std::endl;
    }
    LOG(INFO) << "Total orphan data files: " << orphan_data_files.size() << ", total size: " << bytes_to_delete;

    if (audit_ostream) {
        audit_ostream << "Total transaction ids: " << transaction_ids.size() << std::endl;
    }
    LOG(INFO) << "Total transaction ids: " << transaction_ids.size();

    progress = 0;
    for (auto txn_id : transaction_ids) {
        ++progress;
        if (audit_ostream) {
            audit_ostream << '(' << progress << '/' << transaction_ids.size() << ") "
                          << "transaction id: " << txn_id << std::endl;
        }
        LOG(INFO) << '(' << progress << '/' << transaction_ids.size() << ") "
                  << "transaction id: " << txn_id;
    }

    if (audit_ostream) {
        audit_ostream << "Total orphan data files: " << orphan_data_files.size() << ", total size: " << bytes_to_delete
                      << ", total transaction ids: " << transaction_ids.size() << std::endl;
    }
    LOG(INFO) << "Total orphan data files: " << orphan_data_files.size() << ", total size: " << bytes_to_delete
              << ", total transaction ids: " << transaction_ids.size();

    if (!do_delete) {
        return std::pair<int64_t, int64_t>(orphan_data_files.size(), bytes_to_delete);
    }

    if (audit_ostream) {
        audit_ostream << "Start to delete orphan data files: " << orphan_data_files.size()
                      << ", total size: " << bytes_to_delete << ", total transaction ids: " << transaction_ids.size()
                      << std::endl;
    }
    LOG(INFO) << "Start to delete orphan data files: " << orphan_data_files.size()
              << ", total size: " << bytes_to_delete << ", total transaction ids: " << transaction_ids.size();

    RETURN_IF_ERROR(do_delete_files(fs.get(), files_to_delete));

    return std::pair<int64_t, int64_t>(orphan_data_files.size(), bytes_to_delete);
}

static StatusOr<std::pair<int64_t, int64_t>> path_datafile_gc(std::string_view root_location,
                                                              std::string_view audit_file_path, int64_t expired_seconds,
                                                              bool do_delete) {
    Status status;
    std::pair<int64_t, int64_t> total(0, 0);

    ASSIGN_OR_RETURN(auto fs, FileSystemFactory::CreateSharedFromString(root_location));
    RETURN_IF_ERROR_WITH_WARN(
            ignore_not_found(fs->iterate_dir2(
                    std::string(root_location),
                    [&](DirEntry entry) {
                        if (!entry.is_dir.value_or(false)) {
                            return true;
                        }

                        // Some object-storage FS impls (e.g. S3) surface subdirectories as
                        // CommonPrefixes with a trailing '/'. Normalize before comparison so
                        // the well-known Lake subdir names below match on both POSIX and S3.
                        std::string_view name = entry.name;
                        if (!name.empty() && name.back() == '/') {
                            name.remove_suffix(1);
                        }

                        // Both load_spill/ (legacy) and load_spill_txns/ (active flat layout)
                        // are reclaimed by vacuum_load_spill (which understands txn-id encoded
                        // in flat file names and the legacy opt-in flag); the data-file GC path
                        // would mistake live spill files for orphans, so skip the whole subtree.
                        if (name == kLoadSpillTxnsDirectoryName || name == kLoadSpillDirectoryName) {
                            return true;
                        }

                        if (name == kSegmentDirectoryName || name == kMetadataDirectoryName ||
                            name == kTxnLogDirectoryName) {
                            auto pair_or =
                                    partition_datafile_gc(root_location, audit_file_path, expired_seconds, do_delete);
                            if (!pair_or.ok()) {
                                status = pair_or.status();
                                LOG(WARNING) << "Failed to gc: " << root_location << ", status: " << pair_or.status();
                                return false;
                            }
                            total.first += pair_or.value().first;
                            total.second += pair_or.value().second;
                            return false;
                        }

                        auto pair_or = path_datafile_gc(join_path(root_location, entry.name), audit_file_path,
                                                        expired_seconds, do_delete);

                        if (!pair_or.ok()) {
                            status = pair_or.status();
                            LOG(WARNING) << "Failed to gc: " << root_location << ", status: " << pair_or.status();
                            return false;
                        }

                        total.first += pair_or.value().first;
                        total.second += pair_or.value().second;
                        return true;
                    })),
            "Failed to list " + std::string(root_location));

    if (!status.ok()) {
        return status;
    }
    return total;
}

StatusOr<int64_t> datafile_gc(std::string_view root_location, std::string_view audit_file_path, int64_t expired_seconds,
                              bool do_delete) {
    auto pair_or = path_datafile_gc(root_location, audit_file_path, expired_seconds, do_delete);
    if (!pair_or.ok()) {
        LOG(WARNING) << "Failed to gc: " << root_location << ", status: " << pair_or.status();
        return pair_or.status();
    }

    LOG(INFO) << "Finished to gc: " << root_location << ", total orphan data files: " << pair_or.value().first
              << ", total size: " << pair_or.value().second;

    return pair_or.value().first;
}

StatusOr<int64_t> garbage_file_check(std::string_view root_location) {
    return datafile_gc(root_location, "", 0, false);
}

void drop_tablet_cache(TabletManager* tablet_mgr, int64_t tablet_id, int64_t version) {
    // Only the files whose size is recorded are dropped: for a file of unknown size the file system looks the size up,
    // which may read the object storage. A size of 0 is unknown too, as for a .cols file written before its size was
    // recorded.
    auto drop_cache_func = [&](std::string& path, int64_t offset, int64_t size) {
        if (size <= 0) {
            return;
        }
        auto fs_or = FileSystemFactory::CreateSharedFromString(path);
        if (fs_or.ok()) {
            TEST_SYNC_POINT_CALLBACK("drop_tablet_cache:drop_local_cache", &path);
            auto result = (*fs_or)->drop_local_cache(path, offset, size);
            if (!result.ok()) {
                VLOG(3) << "fail to drop local cache for " << path << ", error: " << result;
            }
        } else {
            VLOG(3) << "fail to get file system for tablet " << tablet_id << ", error: " << fs_or.status();
        }
    };
    // Skip version 1 which is the initial empty metadata (no rowsets, no delvecs to drop).
    for (int64_t walked_versions = 0; version > 1 && walked_versions < kDropTabletCacheMaxWalkVersions;
         walked_versions++) {
        // Only the metadata already in the metadata cache is used, so that dropping the cache reads nothing from
        // storage. A version that is not there ends the walk, because its prev_garbage_version is unknown.
        auto metadata = tablet_mgr->metacache()->lookup_tablet_metadata(
                MetacacheKey::tablet_metadata(tablet_mgr->tablet_metadata_location(tablet_id, version)));
        if (metadata == nullptr) {
            break;
        }
        for (const auto& rowset : metadata->rowsets()) {
            for (const auto& segment_meta : rowset.segment_metas()) {
                std::string segment_path = tablet_mgr->segment_location(tablet_id, segment_meta.filename());
                int64_t offset = segment_meta.has_bundle_file_offset() ? segment_meta.bundle_file_offset() : 0;
                int64_t size = segment_meta.has_size() ? segment_meta.size() : -1;
                drop_cache_func(segment_path, offset, size);
            }
        }

        for (const auto& [_, file] : metadata->delvec_meta().version_to_file()) {
            std::string delvec_path = tablet_mgr->delvec_location(tablet_id, file.name());
            drop_cache_func(delvec_path, 0 /* offset */, file.size());
        }
        for (const auto& sst : metadata->sstable_meta().sstables()) {
            std::string sst_path = tablet_mgr->sst_location(tablet_id, sst.filename());
            drop_cache_func(sst_path, 0 /* offset */, sst.filesize());
        }
        for (const auto& [_, dcg_ver] : metadata->dcg_meta().dcgs()) {
            for (int i = 0; i < dcg_ver.column_files_size(); i++) {
                std::string dcg_path = tablet_mgr->segment_location(tablet_id, dcg_ver.column_files(i));
                // column_file_sizes is empty, or 0 for a file, when the sizes were not recorded.
                int64_t size = i < dcg_ver.column_file_sizes_size() ? dcg_ver.column_file_sizes(i) : 0;
                drop_cache_func(dcg_path, 0 /* offset */, size);
            }
        }
        // Drop local cache for active IDG .idx files. Mirrors the DCG branch
        // above so that removing a tablet version also evicts its per-segment
        // index payloads from local cache.
        if (metadata->has_idg_meta()) {
            for (const auto& [_, idg_ver] : metadata->idg_meta().idgs()) {
                for (const auto& entry : idg_ver.entries()) {
                    if (entry.has_index_file() && !entry.index_file().empty()) {
                        std::string idx_path = tablet_mgr->segment_location(tablet_id, entry.index_file());
                        drop_cache_func(idx_path, 0 /* offset */, entry.has_file_size() ? entry.file_size() : -1);
                    }
                }
            }
        }

        VLOG(3) << "finish drop local cache for tablet " << tablet_id << ", version: " << version;
        CHECK_LT(metadata->prev_garbage_version(), version);
        version = metadata->prev_garbage_version();
    }
}

} // namespace starrocks::lake
