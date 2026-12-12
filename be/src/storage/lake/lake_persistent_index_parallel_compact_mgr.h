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

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <memory>
#include <mutex>
#include <utility>
#include <vector>

#include "base/debug/trace.h"
#include "base/uid_util.h"
#include "common/status.h"
#include "common/thread/threadpool.h"
#include "fs/remote_read_context.h"
#include "gutil/ref_counted.h"
#include "storage/lake/sst_seek_range.h"
#include "storage/lake/tablet_metadata.h"

namespace starrocks::lake {

class TabletManager;
class PersistentIndexSstable;
class LakePersistentIndexParallelCompactTask;

class AsyncCompactCB {
public:
    AsyncCompactCB(std::unique_ptr<ThreadPoolToken> token,
                   std::function<Status(const std::vector<PersistentIndexSstablePB>&)> callback);
    virtual ~AsyncCompactCB();

    void add_result(const std::vector<PersistentIndexSstablePB>& ssts);

    void update_status(const Status& status);

    // Binds `task` to this callback and submits it through the token. A task submitted this way must call
    // task_done() once it has run or been cancelled, so that wait_for() can tell when the pool dropped it.
    Status submit(const std::shared_ptr<LakePersistentIndexParallelCompactTask>& task);

    // Called by a task submitted through submit() once it has run or been cancelled. `threw` marks a task that threw
    // before it reported its result or its cancellation; wait_for() then fails. It does not allocate, so a task can
    // call it while an exception unwinds.
    void task_done(bool threw);

    // -1 means wait forever.
    // return true when all tasks are done before timeout.
    // return false when timeout happens.
    // It should be called in main thread to wait for compaction done.
    // Returns Aborted if the pool was shut down before every task submitted through submit() ran or was cancelled.
    StatusOr<bool> wait_for(int timeout_ms = -1);

    ThreadPoolToken* thread_pool_token() { return _thread_pool_token.get(); }

    Trace* trace();

    int64_t create_us() const { return _create_us; }

private:
    std::unique_ptr<ThreadPoolToken> _thread_pool_token;
    std::function<Status(const std::vector<PersistentIndexSstablePB>&)> _callback;
    Status _status;
    std::mutex _mutex;
    std::vector<PersistentIndexSstablePB> _output_sstables;
    scoped_refptr<Trace> _trace_guard;
    int64_t _create_us;
    // Tasks accepted through submit(), how many of them have run or been cancelled, and how many of those threw.
    // Guarded by _mutex.
    int64_t _num_submitted = 0;
    int64_t _num_done = 0;
    int64_t _num_threw = 0;
    std::condition_variable _all_done_cv;
};

using AsyncCompactCBPtr = std::unique_ptr<AsyncCompactCB>;

class LakePersistentIndexParallelCompactTask : public Runnable {
public:
    LakePersistentIndexParallelCompactTask(const std::vector<std::vector<PersistentIndexSstablePB>>& input_sstables,
                                           TabletManager* tablet_mgr, TabletMetadataPtr metadata, bool merge_base_level,
                                           const UniqueId& fileset_id, SstSeekRange seek_range)
            : _input_sstables(input_sstables),
              _tablet_mgr(tablet_mgr),
              _metadata(std::move(metadata)),
              _merge_base_level(merge_base_level),
              _output_fileset_id(fileset_id),
              _seek_range(std::move(seek_range)),
              _remote_read(ScopedRemoteReadContext::current_or_load()) {}

    void set_cb(AsyncCompactCB* cb) { _cb = cb; }

    void set_bloom_filter_bits_per_key(int bits_per_key) { _bloom_filter_bits_per_key = bits_per_key; }

    void run() override;

    void cancel() override;

    const std::vector<PersistentIndexSstablePB>& output_sstables() const { return _output_sstables; }

private:
    Status do_run();

    size_t input_sstable_file_cnt() const;

    // Drop the local cache copy of every input sstable; called when do_run() fails
    // with Corruption so the next compaction round re-reads from remote storage.
    void drop_input_sstable_cache();

private:
    // Input sstables to be compacted
    // Each fileset is a vector of sstable metadata.
    // input_sstables contains partial sstable files in each input filesets.
    std::vector<std::vector<PersistentIndexSstablePB>> _input_sstables;

    // Context info needed for compaction
    TabletManager* _tablet_mgr = nullptr;
    TabletMetadataPtr _metadata;
    bool _merge_base_level = false;
    int _bloom_filter_bits_per_key = 10;
    UniqueId _output_fileset_id;
    SstSeekRange _seek_range;
    // Whom the task's reads are for: the work that created it (a compaction, or the publish that compacts the index
    // early), since the pool thread that runs it has no context of its own.
    RemoteReadContext _remote_read;
    AsyncCompactCB* _cb = nullptr;
    // output sstable pb
    std::vector<PersistentIndexSstablePB> _output_sstables;
};

// Manages parallel compaction of persistent index sstables.
class LakePersistentIndexParallelCompactMgr {
public:
    LakePersistentIndexParallelCompactMgr(TabletManager* tablet_mgr) : _tablet_mgr(tablet_mgr) {}
    ~LakePersistentIndexParallelCompactMgr();

    Status init();

    void shutdown();

    Status update_max_threads(int max_threads);

    int32_t calc_max_threads() const;

    StatusOr<AsyncCompactCBPtr> async_compact(
            const std::vector<std::vector<PersistentIndexSstablePB>>& candidates, const TabletMetadataPtr& metadata,
            bool merge_base_level, const std::function<Status(const std::vector<PersistentIndexSstablePB>&)>& callback);

    Status compact(const std::vector<std::vector<PersistentIndexSstablePB>>& candidates,
                   const TabletMetadataPtr& metadata, bool merge_base_level,
                   std::vector<PersistentIndexSstablePB>* output_sstables);

    static constexpr int kDefaultBloomFilterBitsPerKey = 10;
    static constexpr int kCompactBloomFilterBitsPerKey = 6;

    // Bloom filter bits per key of the sstables a compaction of |candidates| writes. Unless the tablet enables
    // enable_primary_index_memory_saving, it is always kDefaultBloomFilterBitsPerKey. Otherwise a compaction that
    // merges the base level, or whose inputs are at least a quarter of the tablet's index bytes, writes the filesets
    // that hold most keys, whose filters dominate the resident index memory: they get kCompactBloomFilterBitsPerKey,
    // trading a higher false positive rate for less memory. A lookup probes one filter per fileset, so the small
    // filesets keep kDefaultBloomFilterBitsPerKey.
    static int output_bloom_filter_bits_per_key(const std::vector<std::vector<PersistentIndexSstablePB>>& candidates,
                                                const TabletMetadataPB& metadata, bool merge_base_level);

    ThreadPool* thread_pool() { return _thread_pool.get(); }

    // For UT to test generate_compaction_tasks.
    void TEST_generate_compaction_tasks(const std::vector<std::vector<PersistentIndexSstablePB>>& candidates,
                                        const TabletMetadataPtr& metadata, bool merge_base_level,
                                        std::vector<std::shared_ptr<LakePersistentIndexParallelCompactTask>>* tasks);

    // For UT to test sample_keys_from_sstable.
    Status TEST_sample_keys_from_sstable(const PersistentIndexSstablePB& sstable_pb, const TabletMetadataPtr& metadata,
                                         std::vector<std::string>* sample_keys);

    // For UT
    void TEST_set_tablet_mgr(TabletManager* tablet_mgr) { _tablet_mgr = tablet_mgr; }
    TabletManager* TEST_tablet_mgr() const { return _tablet_mgr; }

private:
    // generate compaction tasks using candidate filesets.
    // The final task number will be decided by config pk_index_parallel_compaction_task_split_threshold_bytes
    void generate_compaction_tasks(const std::vector<std::vector<PersistentIndexSstablePB>>& candidates,
                                   const TabletMetadataPtr& metadata, bool merge_base_level,
                                   std::vector<std::shared_ptr<LakePersistentIndexParallelCompactTask>>* tasks);

    Status sample_keys_from_sstable(const PersistentIndexSstablePB& sstable_pb, const TabletMetadataPtr& metadata,
                                    std::vector<std::string>* sample_keys);

private:
    // Check if two key ranges overlap
    // Returns true if [start1, end1) overlaps with [start2, end2)
    static bool key_ranges_overlap(const std::string& start1, const std::string& end1, const std::string& start2,
                                   const std::string& end2);

    std::unique_ptr<ThreadPool> _thread_pool;
    TabletManager* _tablet_mgr = nullptr;
};

} // namespace starrocks::lake
