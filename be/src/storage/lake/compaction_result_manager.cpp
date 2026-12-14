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

#include "storage/lake/compaction_result_manager.h"

#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ctime>

#include "common/config_lake_fwd.h"
#include "common/logging.h"
#include "fs/fs.h"
#include "fs/fs_factory.h"
#include "fs/fs_util.h"
#include "gutil/strings/numbers.h"
#include "gutil/strings/split.h"
#include "gutil/strings/substitute.h"
#include "storage/lake/join_path.h"

namespace starrocks::lake {

namespace {
constexpr const char* kFileSuffix = ".pb";
constexpr const char* kCorruptSuffix = ".corrupt";
constexpr const char* kTmpSuffix = ".tmp";

bool has_suffix(const std::string& name, const char* suffix) {
    size_t len = std::strlen(suffix);
    return name.size() > len && name.compare(name.size() - len, len, suffix) == 0;
}
} // namespace

CompactionResultManager::CompactionResultManager(std::vector<std::string> root_dirs)
        : _root_dirs(std::move(root_dirs)) {}

std::string CompactionResultManager::make_file_name(int64_t tablet_id, int64_t base_version, int64_t result_id) {
    return strings::Substitute("$0_$1_$2$3", tablet_id, base_version, result_id, kFileSuffix);
}

bool CompactionResultManager::parse_file_name(const std::string& name, int64_t* tablet_id, int64_t* base_version,
                                              int64_t* result_id) {
    // Expected pattern: <tablet_id>_<base_version>_<result_id>.pb
    if (name.size() <= std::strlen(kFileSuffix)) return false;
    if (name.compare(name.size() - std::strlen(kFileSuffix), std::strlen(kFileSuffix), kFileSuffix) != 0) {
        return false;
    }
    std::string stem = name.substr(0, name.size() - std::strlen(kFileSuffix));
    std::vector<std::string> parts = strings::Split(stem, "_");
    if (parts.size() != 3) return false;
    return safe_strto64(parts[0], tablet_id) && safe_strto64(parts[1], base_version) &&
           safe_strto64(parts[2], result_id);
}

std::string CompactionResultManager::pick_root_dir_for_tablet(int64_t tablet_id) const {
    // Hash by tablet_id so all results for the same tablet land on the same disk
    // (keeps per-tablet IO localized) but different tablets are spread across
    // disks to avoid filling disk 0 first on multi-disk BEs.
    if (_root_dirs.empty()) return std::string();
    size_t idx = static_cast<size_t>(tablet_id) % _root_dirs.size();
    return _root_dirs[idx];
}

Status CompactionResultManager::scan_on_startup() {
    std::lock_guard<std::mutex> guard(_mu);
    _tablet_results.clear();
    _pending_inputs.clear();
    _next_result_id.clear();
    _total_bytes.store(0, std::memory_order_relaxed);

    for (const auto& root : _root_dirs) {
        std::string dir = join_path(root, kSubDir);
        ASSIGN_OR_RETURN(auto fs, FileSystemFactory::CreateSharedFromString(dir));
        if (!fs->path_exists(dir).ok()) {
            // Lazy-create on first use; nothing to scan.
            continue;
        }
        std::vector<std::string> entries;
        auto st = fs->iterate_dir(dir, [&](std::string_view name) -> bool {
            entries.emplace_back(name);
            return true;
        });
        if (!st.ok()) {
            LOG(WARNING) << "Fail to iterate compaction result dir " << dir << ": " << st;
            continue;
        }
        for (const auto& name : entries) {
            std::string full_path = join_path(dir, name);
            if (has_suffix(name, kTmpSuffix)) {
                // Left by a crash before append_result renamed it: the result was never recorded.
                (void)fs->delete_file(full_path);
                continue;
            }
            int64_t tid = 0, ver = 0, rid = 0;
            if (!parse_file_name(name, &tid, &ver, &rid)) {
                LOG(WARNING) << "Skip unrecognized file in compaction result dir: " << full_path;
                continue;
            }
            auto load_st = load_one_file(full_path);
            if (!load_st.ok()) {
                LOG(WARNING) << "Corrupt compaction result file " << full_path << ": " << load_st
                             << "; renaming with .corrupt suffix";
                (void)fs->rename_file(full_path, full_path + kCorruptSuffix);
            }
        }
    }
    // Inline compute count + bytes — DO NOT call result_count() / total_bytes()
    // accessors here, they re-acquire _mu (already held by this scope) and would
    // self-deadlock on the non-recursive mutex.
    size_t loaded_count = 0;
    for (const auto& kv : _tablet_results) loaded_count += kv.second.size();
    LOG(INFO) << "CompactionResultManager: scan_on_startup loaded result_count=" << loaded_count
              << " total_bytes=" << _total_bytes.load(std::memory_order_relaxed);
    return Status::OK();
}

Status CompactionResultManager::load_one_file(const std::string& path) {
    // Caller already holds _mu.
    ASSIGN_OR_RETURN(auto rf, fs::new_random_access_file(path));
    ASSIGN_OR_RETURN(auto file_size, rf->get_size());
    std::string buf;
    buf.resize(file_size);
    RETURN_IF_ERROR(rf->read_at_fully(0, buf.data(), buf.size()));

    CompactionResultPB result;
    if (!result.ParseFromArray(buf.data(), static_cast<int>(buf.size()))) {
        return Status::Corruption("CompactionResultPB ParseFromArray failed");
    }
    if (!result.has_tablet_id() || !result.has_base_version() || !result.has_op_compaction()) {
        return Status::Corruption("CompactionResultPB missing required fields");
    }

    ResultRef ref;
    ref.base_version = result.base_version();
    ref.result_id = result.has_result_id() ? result.result_id() : 0;
    ref.file_path = path;
    ref.bytes = static_cast<int64_t>(file_size);
    ref.finish_time_ms = result.finish_time_ms();
    for (uint32_t rid : result.op_compaction().input_rowsets()) {
        ref.input_rowsets.push_back(rid);
    }

    auto& vec = _tablet_results[result.tablet_id()];
    vec.push_back(ref);
    auto& pending = _pending_inputs[result.tablet_id()];
    for (uint32_t rid : ref.input_rowsets) {
        pending.insert(rid);
    }
    auto& next_rid = _next_result_id[result.tablet_id()];
    if (ref.result_id >= next_rid) next_rid = ref.result_id + 1;
    _total_bytes.fetch_add(ref.bytes, std::memory_order_relaxed);
    return Status::OK();
}

Status CompactionResultManager::append_result(const CompactionResultPB& result) {
    if (!result.has_tablet_id() || !result.has_base_version() || !result.has_op_compaction() ||
        !result.has_result_id()) {
        return Status::InvalidArgument("CompactionResultPB missing required fields");
    }
    if (_root_dirs.empty()) {
        return Status::InternalError("CompactionResultManager has no root dirs configured");
    }

    if (is_full()) {
        return Status::ResourceBusy("local compaction result dir capacity reached");
    }

    std::string root = pick_root_dir_for_tablet(result.tablet_id());
    std::string dir = join_path(root, kSubDir);
    RETURN_IF_ERROR(fs::create_directories(dir));

    std::string fname = make_file_name(result.tablet_id(), result.base_version(), result.result_id());
    std::string tmp_path = join_path(dir, fname + kTmpSuffix);
    std::string final_path = join_path(dir, fname);

    std::string serialized;
    if (!result.SerializeToString(&serialized)) {
        return Status::InternalError("failed to serialize CompactionResultPB");
    }

    {
        // sync_on_close=false: results are small (a few KB) and the source of
        // truth after publish is the S3 TxnLog, not the local result. Trading
        // crash-recovery completeness for write latency / test friendliness;
        // any results lost on a hard crash will simply be re-computed by the
        // next compaction round.
        WritableFileOptions opts{.sync_on_close = false, .mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE};
        ASSIGN_OR_RETURN(auto wf, fs::new_writable_file(opts, tmp_path));
        RETURN_IF_ERROR(wf->append(serialized));
        RETURN_IF_ERROR(wf->close());
    }
    ASSIGN_OR_RETURN(auto fs, FileSystemFactory::CreateSharedFromString(dir));
    RETURN_IF_ERROR(fs->rename_file(tmp_path, final_path));

    {
        std::lock_guard<std::mutex> guard(_mu);
        ResultRef ref;
        ref.base_version = result.base_version();
        ref.result_id = result.result_id();
        ref.file_path = final_path;
        ref.bytes = static_cast<int64_t>(serialized.size());
        ref.finish_time_ms = result.finish_time_ms();
        for (uint32_t rid : result.op_compaction().input_rowsets()) {
            ref.input_rowsets.push_back(rid);
        }
        _tablet_results[result.tablet_id()].push_back(ref);
        auto& pending = _pending_inputs[result.tablet_id()];
        for (uint32_t rid : ref.input_rowsets) {
            pending.insert(rid);
        }
        auto& next_rid = _next_result_id[result.tablet_id()];
        if (ref.result_id >= next_rid) next_rid = ref.result_id + 1;
    }
    _total_bytes.fetch_add(static_cast<int64_t>(serialized.size()), std::memory_order_relaxed);

    LOG(INFO) << "CompactionResultManager appended result tablet_id=" << result.tablet_id()
              << " base_version=" << result.base_version() << " result_id=" << result.result_id()
              << " bytes=" << serialized.size();
    return Status::OK();
}

StatusOr<std::vector<CompactionResultPB>> CompactionResultManager::load_results(int64_t tablet_id,
                                                                                int64_t upper_bound_version) {
    std::vector<ResultRef> refs_to_load;
    {
        std::lock_guard<std::mutex> guard(_mu);
        auto it = _tablet_results.find(tablet_id);
        if (it == _tablet_results.end()) return std::vector<CompactionResultPB>{};
        for (const auto& ref : it->second) {
            if (ref.base_version <= upper_bound_version) {
                refs_to_load.push_back(ref);
            }
        }
    }

    std::sort(refs_to_load.begin(), refs_to_load.end(), [](const ResultRef& a, const ResultRef& b) {
        if (a.base_version != b.base_version) return a.base_version < b.base_version;
        return a.result_id < b.result_id;
    });

    std::vector<CompactionResultPB> out;
    out.reserve(refs_to_load.size());
    std::vector<int64_t> unreadable;
    for (const auto& ref : refs_to_load) {
        auto result_or = read_result_file(ref.file_path);
        Status st = result_or.status();
        if (st.ok() && (result_or->tablet_id() != tablet_id || result_or->base_version() != ref.base_version ||
                        result_or->result_id() != ref.result_id || !result_or->has_op_compaction())) {
            st = Status::Corruption("the file holds another result");
        }
        if (!st.ok()) {
            LOG(WARNING) << "Drop unreadable compaction result tablet_id=" << tablet_id
                         << " result_id=" << ref.result_id << " file=" << ref.file_path << ": " << st;
            unreadable.push_back(ref.result_id);
            continue;
        }
        out.push_back(std::move(result_or).value());
    }
    if (!unreadable.empty()) {
        (void)remove_results(tablet_id, unreadable, /*publishing_txn_id=*/0);
    }
    return out;
}

StatusOr<CompactionResultPB> CompactionResultManager::read_result_file(const std::string& path) {
    ASSIGN_OR_RETURN(auto rf, fs::new_random_access_file(path));
    ASSIGN_OR_RETURN(auto file_size, rf->get_size());
    std::string buf;
    buf.resize(file_size);
    RETURN_IF_ERROR(rf->read_at_fully(0, buf.data(), buf.size()));
    CompactionResultPB result;
    if (!result.ParseFromArray(buf.data(), static_cast<int>(buf.size()))) {
        return Status::Corruption("CompactionResultPB ParseFromArray failed");
    }
    return result;
}

Status CompactionResultManager::delete_results(int64_t tablet_id, const std::vector<int64_t>& result_ids) {
    return remove_results(tablet_id, result_ids, /*publishing_txn_id=*/0);
}

Status CompactionResultManager::consume_results(int64_t tablet_id, const std::vector<int64_t>& result_ids,
                                                int64_t txn_id) {
    return remove_results(tablet_id, result_ids, txn_id);
}

void CompactionResultManager::release_publishing(int64_t txn_id) {
    std::lock_guard<std::mutex> guard(_mu);
    for (auto it = _publishing_inputs.begin(); it != _publishing_inputs.end();) {
        std::erase_if(it->second, [&](const PublishingInputs& entry) { return entry.txn_id == txn_id; });
        if (it->second.empty()) {
            it = _publishing_inputs.erase(it);
        } else {
            ++it;
        }
    }
}

Status CompactionResultManager::remove_results(int64_t tablet_id, const std::vector<int64_t>& result_ids,
                                               int64_t publishing_txn_id) {
    if (result_ids.empty()) return Status::OK();
    // Collect (path, bytes) pairs under the lock so we can decrement _total_bytes
    // with the cached size after the file is deleted. Avoids the get_file_size
    // call that previously caused _total_bytes to drift up under FS flake.
    std::vector<std::pair<std::string, int64_t>> to_delete;
    {
        std::lock_guard<std::mutex> guard(_mu);
        auto it = _tablet_results.find(tablet_id);
        if (it == _tablet_results.end()) return Status::OK();
        std::unordered_set<int64_t> id_set(result_ids.begin(), result_ids.end());
        auto& vec = it->second;
        auto& pending = _pending_inputs[tablet_id];
        std::vector<ResultRef> remaining;
        remaining.reserve(vec.size());
        PublishingInputs publishing;
        for (auto& ref : vec) {
            if (id_set.count(ref.result_id) > 0) {
                to_delete.emplace_back(ref.file_path, ref.bytes);
                for (uint32_t rid : ref.input_rowsets) {
                    auto pit = pending.find(rid);
                    if (pit != pending.end()) pending.erase(pit);
                }
                publishing.input_rowsets.insert(publishing.input_rowsets.end(), ref.input_rowsets.begin(),
                                                ref.input_rowsets.end());
            } else {
                remaining.push_back(std::move(ref));
            }
        }
        if (remaining.empty()) {
            _tablet_results.erase(it);
        } else {
            it->second = std::move(remaining);
        }
        if (pending.empty()) {
            _pending_inputs.erase(tablet_id);
        }
        if (publishing_txn_id != 0 && !publishing.input_rowsets.empty()) {
            publishing.txn_id = publishing_txn_id;
            publishing.expire_time_s = static_cast<int64_t>(time(nullptr)) + kPublishingLeaseSeconds;
            _publishing_inputs[tablet_id].push_back(std::move(publishing));
        }
    }
    for (const auto& [p, sz] : to_delete) {
        auto st = fs::delete_file(p);
        if (!st.ok() && !st.is_not_found()) {
            LOG(WARNING) << "Fail to delete compaction result file " << p << ": " << st;
            continue;
        }
        if (sz > 0) {
            _total_bytes.fetch_sub(sz, std::memory_order_relaxed);
        }
    }
    return Status::OK();
}

std::unordered_set<uint32_t> CompactionResultManager::excluded_inputs(int64_t tablet_id,
                                                                      const TabletMetadataPB& metadata) {
    std::lock_guard<std::mutex> guard(_mu);
    std::unordered_set<uint32_t> excluded;
    auto pit = _pending_inputs.find(tablet_id);
    if (pit != _pending_inputs.end()) {
        excluded.insert(pit->second.begin(), pit->second.end());
    }
    auto it = _publishing_inputs.find(tablet_id);
    if (it == _publishing_inputs.end()) {
        return excluded;
    }
    std::unordered_set<uint32_t> present;
    for (const auto& rowset : metadata.rowsets()) {
        present.insert(rowset.id());
    }
    const int64_t now = static_cast<int64_t>(time(nullptr));
    auto& entries = it->second;
    // A missing input means the txn was applied: until then all inputs of a merged result stay in the metadata,
    // since FE runs no other compaction of the partition while the txn is in flight.
    std::erase_if(entries, [&](const PublishingInputs& entry) {
        return entry.expire_time_s <= now || std::any_of(entry.input_rowsets.begin(), entry.input_rowsets.end(),
                                                         [&](uint32_t rid) { return present.count(rid) == 0; });
    });
    for (const auto& entry : entries) {
        excluded.insert(entry.input_rowsets.begin(), entry.input_rowsets.end());
    }
    if (entries.empty()) {
        _publishing_inputs.erase(it);
    }
    return excluded;
}

size_t CompactionResultManager::expire_results(int64_t expire_before_ms) {
    std::vector<std::pair<int64_t, std::vector<int64_t>>> expired;
    {
        std::lock_guard<std::mutex> guard(_mu);
        for (const auto& [tablet_id, refs] : _tablet_results) {
            std::vector<int64_t> ids;
            for (const auto& ref : refs) {
                if (ref.finish_time_ms < expire_before_ms) {
                    ids.push_back(ref.result_id);
                }
            }
            if (!ids.empty()) {
                expired.emplace_back(tablet_id, std::move(ids));
            }
        }
    }
    size_t count = 0;
    for (const auto& [tablet_id, ids] : expired) {
        LOG(WARNING) << "CompactionResultManager: dropping " << ids.size() << " uncollected result(s) of tablet "
                     << tablet_id << " older than " << kResultTtlSeconds << "s";
        (void)remove_results(tablet_id, ids, /*publishing_txn_id=*/0);
        count += ids.size();
    }
    return count;
}

bool CompactionResultManager::is_full() const {
    int64_t cap = config::lake_autonomous_compaction_local_result_dir_max_bytes;
    return cap > 0 && _total_bytes.load(std::memory_order_relaxed) >= cap;
}

std::unordered_set<uint32_t> CompactionResultManager::pending_inputs(int64_t tablet_id) const {
    std::lock_guard<std::mutex> guard(_mu);
    auto it = _pending_inputs.find(tablet_id);
    if (it == _pending_inputs.end()) return {};
    return std::unordered_set<uint32_t>(it->second.begin(), it->second.end());
}

size_t CompactionResultManager::result_count() const {
    std::lock_guard<std::mutex> guard(_mu);
    size_t n = 0;
    for (const auto& kv : _tablet_results) n += kv.second.size();
    return n;
}

std::vector<CompactionResultManager::ResultRef> CompactionResultManager::list_results_for_tablet(
        int64_t tablet_id) const {
    std::lock_guard<std::mutex> guard(_mu);
    auto it = _tablet_results.find(tablet_id);
    if (it == _tablet_results.end()) return {};
    return it->second;
}

int64_t CompactionResultManager::next_result_id(int64_t tablet_id) {
    std::lock_guard<std::mutex> guard(_mu);
    auto& v = _next_result_id[tablet_id];
    int64_t out = v;
    ++v;
    return out;
}

std::shared_ptr<TxnLogPB> merge_results_to_txn_log(const std::vector<CompactionResultPB>& results, int64_t tablet_id,
                                                   int64_t txn_id) {
    auto log = std::make_shared<TxnLogPB>();
    log->set_tablet_id(tablet_id);
    log->set_txn_id(txn_id);
    if (results.size() == 1) {
        // The apply of an op_parallel_compaction resets the cumulative point, which only the policies that
        // parallel compaction supports can afford.
        log->mutable_op_compaction()->CopyFrom(results[0].op_compaction());
        return log;
    }
    auto* op_parallel = log->mutable_op_parallel_compaction();
    int32_t next_subtask_id = 0;
    int64_t base_compaction_time = 0;
    for (const auto& r : results) {
        auto* sub = op_parallel->add_subtask_compactions();
        sub->CopyFrom(r.op_compaction());
        sub->set_subtask_id(next_subtask_id);
        op_parallel->add_success_subtask_ids(next_subtask_id);
        ++next_subtask_id;
        base_compaction_time = std::max(base_compaction_time, r.op_compaction().base_compaction_time());
    }
    // The apply records the last base compaction from the parallel log, not from its subtasks.
    if (base_compaction_time > 0) {
        op_parallel->set_base_compaction_time(base_compaction_time);
    }
    return log;
}

Status persist_compaction_result_from_txn_log(CompactionResultManager* mgr, int64_t tablet_id, int64_t base_version,
                                              const TxnLogPB& txn_log) {
    if (mgr == nullptr) return Status::InternalError("CompactionResultManager not initialized");
    if (!txn_log.has_op_compaction()) return Status::InvalidArgument("TxnLog missing op_compaction");
    CompactionResultPB result;
    result.set_tablet_id(tablet_id);
    result.set_base_version(base_version);
    result.mutable_op_compaction()->CopyFrom(txn_log.op_compaction());
    result.set_finish_time_ms(static_cast<int64_t>(time(nullptr)) * 1000);
    result.set_result_id(mgr->next_result_id(tablet_id));
    return mgr->append_result(result);
}

} // namespace starrocks::lake
