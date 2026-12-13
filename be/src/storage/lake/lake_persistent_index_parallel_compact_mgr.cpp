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

#include "storage/lake/lake_persistent_index_parallel_compact_mgr.h"

#include <bthread/condition_variable.h>
#include <bthread/mutex.h>

#include <algorithm>
#include <memory>
#include <utility>

#include "base/concurrency/countdown_latch.h"
#include "base/debug/trace.h"
#include "base/utility/defer_op.h"
#include "common/config_primary_key_fwd.h"
#include "common/system/cpu_info.h"
#include "fs/fs_util.h"
#include "gutil/strings/substitute.h"
#include "platform/key_cache.h"
#include "storage/lake/filenames.h"
#include "storage/lake/lake_persistent_index.h"
#include "storage/lake/lake_persistent_index_key_value_merger.h"
#include "storage/lake/persistent_index_sstable.h"
#include "storage/lake/primary_key_manager.h"
#include "storage/lake/tablet_manager.h"
#include "storage/lake/tablet_range_helper.h"
#include "storage/sstable/comparator.h"
#include "storage/sstable/concatenating_iterator.h"
#include "storage/sstable/iterator.h"
#include "storage/sstable/merger.h"
#include "storage/sstable/options.h"
#include "storage/sstable/table_builder.h"
#include "storage/storage_metrics.h"

namespace starrocks::lake {

using BThreadCountDownLatch = GenericCountDownLatch<bthread::Mutex, bthread::ConditionVariable>;
const sstable::Comparator* comparator = sstable::BytewiseComparator();

size_t LakePersistentIndexParallelCompactTask::input_sstable_file_cnt() const {
    size_t cnt = 0;
    for (const auto& fileset : _input_sstables) {
        cnt += fileset.size();
    }
    return cnt;
}

void LakePersistentIndexParallelCompactTask::run() {
    DCHECK(_cb != nullptr);
    bool reported = false;
    // With enable_threadpool_catch_task_exception the pool catches an exception thrown below and unwinds through
    // here. The task is counted as done either way, so ~AsyncCompactCB() does not wait for it forever, and marked as
    // having thrown if it did not report, so wait_for() does not apply a result without its output. This runs while
    // the exception unwinds, possibly one raised by an allocation, so it must not allocate: wait_for() builds the
    // error status instead.
    DeferOp report_done([&]() { _cb->task_done(/*threw=*/!reported); });
    Status status = do_run();
    if (status.is_corruption()) {
        // Corrupted bytes usually come from the local cache copy of an input sstable.
        // Drop those cache entries so the next compaction round re-reads from remote
        // storage, instead of hitting the same bad blocks and failing forever.
        StorageMetrics::instance()->pk_index_sst_read_error_total.increment(1);
        LOG(WARNING) << "PK index sst parallel compaction hit corruption, dropping local cache of "
                     << input_sstable_file_cnt() << " input sstables, tablet_id=" << _metadata->id()
                     << ", error: " << status;
        drop_input_sstable_cache();
    }
    _cb->update_status(status);
    if (status.ok()) {
        _cb->add_result(_output_sstables);
    }
    reported = true;
}

void LakePersistentIndexParallelCompactTask::drop_input_sstable_cache() {
    if (_tablet_mgr == nullptr || _metadata == nullptr) {
        return;
    }
    for (const auto& fileset : _input_sstables) {
        for (const auto& sstable_pb : fileset) {
            (void)drop_corrupted_sstable_cache(_tablet_mgr->sst_location(_metadata->id(), sstable_pb.filename()));
        }
    }
}

void LakePersistentIndexParallelCompactTask::cancel() {
    // When canceling, just update the status to cancelled.
    DCHECK(_cb != nullptr);
    bool reported = false;
    // Counted as done even if update_status() throws, which the pool catches; see run().
    DeferOp report_done([&]() { _cb->task_done(/*threw=*/!reported); });
    _cb->update_status(Status::Cancelled("LakePersistentIndexParallelCompactTask cancelled"));
    reported = true;
}

Status LakePersistentIndexParallelCompactTask::do_run() {
    ScopedRemoteReadContext remote_read_scope(_remote_read);
    Trace* trace = _cb->trace();
    scoped_refptr<Trace> child_trace(new Trace);
    Trace* sub_trace = child_trace.get();
    trace->AddChildTrace("SubCompactionTask", sub_trace);
    ADOPT_TRACE(sub_trace);
    TRACE_COUNTER_INCREMENT("queuing_latency_us", butil::gettimeofday_us() - _cb->create_us());
    TRACE_COUNTER_SCOPE_LATENCY_US("task_latency_us");
    const size_t file_cnt = input_sstable_file_cnt();
    if (file_cnt == 0 || _tablet_mgr == nullptr) {
        return Status::InternalError("Invalid task parameters");
    }

    // Collect all iterators from input sstables
    std::vector<sstable::Iterator*> concat_iters;
    std::vector<std::unique_ptr<PersistentIndexSstable>> sstables;
    DeferOp free_concat_iters([&] {
        for (sstable::Iterator* iter : concat_iters) {
            delete iter;
        }
    });

    sstable::ReadOptions read_options;
    read_options.fill_cache = false;
    // Catch corrupted data blocks as Corruption instead of merging garbage into the
    // compaction output.
    read_options.verify_checksums = config::lake_pk_index_sst_verify_checksum;

    bool contain_shared_sstables = false;
    // Open each sstable and create iterator
    for (const auto& fileset : _input_sstables) {
        std::vector<sstable::Iterator*> sst_iters;
        DeferOp free_iters([&] {
            for (sstable::Iterator* iter : sst_iters) {
                delete iter;
            }
        });
        for (const auto& sstable_pb : fileset) {
            if (sstable_pb.filesize() == 0) {
                continue;
            }
            TRACE_COUNTER_INCREMENT("compact_input_bytes", sstable_pb.filesize());
            TRACE_COUNTER_INCREMENT("compact_input_sst_cnt", 1);

            if (sstable_pb.shared()) {
                contain_shared_sstables = true;
            }

            // Open sstable file
            RandomAccessFileOptions opts;
            opts.remote_read = ScopedRemoteReadContext::current_or_load();
            if (!sstable_pb.encryption_meta().empty()) {
                ASSIGN_OR_RETURN(auto info, KeyCache::instance().unwrap_encryption_meta(sstable_pb.encryption_meta()));
                opts.encryption_info = std::move(info);
            }

            ASSIGN_OR_RETURN(auto rf, PersistentIndexSstable::open_sstable_file(
                                              opts, _tablet_mgr->sst_location(_metadata->id(), sstable_pb.filename()),
                                              sstable_pb.filesize()));

            // Create PersistentIndexSstable
            auto sst = std::make_unique<PersistentIndexSstable>();
            RETURN_IF_ERROR(sst->init(std::move(rf), sstable_pb, nullptr, false, nullptr, _metadata, _tablet_mgr));

            // Create iterator
            read_options.max_rss_rowid = sstable_pb.max_rss_rowid();
            read_options.shared_rssid = sstable_pb.shared_rssid();
            read_options.shared_version = sstable_pb.shared_version();
            read_options.rssid_offset = sstable_pb.rssid_offset();
            read_options.delvec = sst->delvec();

            sstable::Iterator* iter = sst->new_iterator(read_options);
            sst_iters.push_back(iter);
            sstables.push_back(std::move(sst));
        }
        // Create concatenating iterator for each fileset
        if (!sst_iters.empty()) {
            concat_iters.push_back(sstable::NewConcatenatingIterator(&sst_iters[0], sst_iters.size()));
            sst_iters.clear(); // Clear vector without deleting iterators (managed by concat_iters)
        }
    }

    if (concat_iters.empty()) {
        return Status::OK();
    }

    // adjust sst seek range by tablet range, so keys outside the range a tablet owns never reach its output
    if (_metadata->has_range()) {
        auto tablet_schema = TabletSchema::create(_metadata->schema());
        ASSIGN_OR_RETURN(auto tablet_range,
                         TabletRangeHelper::create_sst_seek_range_from(_metadata->range(), tablet_schema));
        _seek_range &= tablet_range;
    } else if (contain_shared_sstables) {
        return Status::InternalError("Tablet range is not set");
    }

    // Moving keeps the input files byte for byte, so a file shared with a split sibling, without a usable key range or
    // reaching outside the seek range is always rewritten.
    if (concat_iters.size() == 1) {
        // Only one fileset, only do move.
        const bool full_contain = std::none_of(sstables.begin(), sstables.end(), [&](const auto& sst) {
            return sstable_needs_rewrite(sst->sstable_pb(), &_seek_range);
        });
        if (full_contain) {
            for (const auto& sst : sstables) {
                _output_sstables.push_back(sst->sstable_pb());
                _output_sstables.back().mutable_fileset_id()->CopyFrom(_output_fileset_id.to_proto());
            }
            return Status::OK();
        }
    }

    // Create merging iterator for merging all filesets
    sstable::Options options;
    std::unique_ptr<sstable::Iterator> merging_iter(
            sstable::NewMergingIterator(options.comparator, &concat_iters[0], concat_iters.size()));
    concat_iters.clear(); // Clear vector without deleting iterators (managed by merging_iter)
    if (!_seek_range.seek_key.empty()) {
        merging_iter->Seek(_seek_range.seek_key);
    } else {
        merging_iter->SeekToFirst();
    }

    if (!merging_iter->Valid()) {
        return merging_iter->status();
    }

    auto merger = std::make_unique<KeyValueMerger>(merging_iter->key().to_string(), merging_iter->max_rss_rowid(),
                                                   _merge_base_level, _tablet_mgr, _metadata->id(),
                                                   true /* generate multi outputs*/);
    merger->set_bloom_filter_bits_per_key(_bloom_filter_bits_per_key);
    while (merging_iter->Valid()) {
        const Slice cur_key = merging_iter->key();
        if (!_seek_range.stop_key.empty() && options.comparator->Compare(cur_key, Slice(_seek_range.stop_key)) >= 0) {
            // meet the scan range boundary, quit.
            break;
        }
        RETURN_IF_ERROR(merger->merge(merging_iter.get()));
        merging_iter->Next();
    }
    RETURN_IF_ERROR(merging_iter->status());
    ASSIGN_OR_RETURN(auto merge_results, merger->finish());

    // Set output sstable metadata
    for (const auto& merge_result : merge_results) {
        PersistentIndexSstablePB output_sstable;
        output_sstable.set_filename(merge_result.filename);
        output_sstable.set_filesize(merge_result.filesize);
        output_sstable.set_encryption_meta(merge_result.encryption_meta);
        // Set key range
        output_sstable.mutable_range()->set_start_key(merge_result.start_key);
        output_sstable.mutable_range()->set_end_key(merge_result.end_key);
        // set fileset id
        output_sstable.mutable_fileset_id()->CopyFrom(_output_fileset_id.to_proto());

        _output_sstables.push_back(std::move(output_sstable));
        TRACE_COUNTER_INCREMENT("compact_output_bytes", merge_result.filesize);
    }

    return Status::OK();
}

AsyncCompactCB::AsyncCompactCB(std::unique_ptr<ThreadPoolToken> token,
                               std::function<Status(const std::vector<PersistentIndexSstablePB>&)> callback) {
    _thread_pool_token = std::move(token);
    _callback = std::move(callback);
    _trace_guard = scoped_refptr<Trace>(new Trace());
    _create_us = butil::gettimeofday_us();
}

AsyncCompactCB::~AsyncCompactCB() {
    // The tasks submitted through the token report into this object (trace(), create_us(), update_status(),
    // add_result()). Destroying the token cancels the queued tasks and waits for the running ones, so it must run
    // before the members those tasks touch are destroyed; as the first declared member, the token would otherwise be
    // destroyed last.
    _thread_pool_token.reset();
    // ThreadPool::shutdown() takes queued tasks off the token and only cancels them after its workers exit, so a
    // cancellation can still be on its way after the token is gone. Wait for it before the members it reports into
    // are destroyed.
    std::unique_lock<std::mutex> l(_mutex);
    _all_done_cv.wait(l, [this]() { return _num_done >= _num_submitted; });
}

Trace* AsyncCompactCB::trace() {
    return _trace_guard.get();
}

Status AsyncCompactCB::submit(const std::shared_ptr<LakePersistentIndexParallelCompactTask>& task) {
    task->set_cb(this);
    {
        // Counted before the submit so a worker that finishes the task first cannot make the done count overtake it.
        std::lock_guard<std::mutex> lg(_mutex);
        _num_submitted++;
    }
    bool accepted = false;
    // Rolled back unless the token accepted the task, including when submit() throws, or ~AsyncCompactCB() would
    // wait for a task that never reaches the pool.
    DeferOp rollback([&]() {
        if (!accepted) {
            std::lock_guard<std::mutex> lg(_mutex);
            _num_submitted--;
        }
    });
    auto st = _thread_pool_token->submit(task);
    accepted = st.ok();
    return st;
}

void AsyncCompactCB::task_done(bool threw) {
    std::lock_guard<std::mutex> lg(_mutex);
    _num_done++;
    if (threw) {
        _num_threw++;
    }
    // Notified under the lock: once the destructor sees the last task done it destroys the condition variable.
    _all_done_cv.notify_all();
}

StatusOr<bool> AsyncCompactCB::wait_for(int timeout_ms) {
    if (_thread_pool_token == nullptr) {
        return true;
    }
    bool succ = true;
    // Aborted when a shutdown dropped tasks. The status their cancellation sets and the counts below already catch
    // those tasks with more precise messages, so this only takes effect if they do not.
    Status dropped;
    if (timeout_ms < 0) {
        dropped = _thread_pool_token->wait();
    } else {
        auto waited = _thread_pool_token->wait_for(MonoDelta::FromMilliseconds(timeout_ms));
        succ = waited.idle;
        dropped = std::move(waited.status);
    }
    if (succ) {
        ADOPT_TRACE(_trace_guard.get());
        Status status;
        {
            std::lock_guard<std::mutex> lg(_mutex);
            if (_num_threw > 0) {
                _status.update(Status::InternalError(strings::Substitute(
                        "$0 of $1 parallel compaction tasks threw an exception", _num_threw, _num_submitted)));
            }
            if (_num_done < _num_submitted) {
                // The token is idle but some tasks neither ran nor were cancelled yet: ThreadPool::shutdown() took
                // them off the queue, and it wakes this waiter before it cancels them. Their output is missing, so
                // the result must not be applied.
                _status.update(Status::Aborted(
                        strings::Substitute("$0 of $1 parallel compaction tasks did not run, the thread pool was shut "
                                            "down",
                                            _num_submitted - _num_done, _num_submitted)));
            }
            _status.update(dropped);
            status = _status;
        }
        RETURN_IF_ERROR(status);
        std::sort(_output_sstables.begin(), _output_sstables.end(),
                  [&](const PersistentIndexSstablePB& a, const PersistentIndexSstablePB& b) {
                      return comparator->Compare(Slice(a.range().start_key()), Slice(b.range().start_key())) < 0;
                  });
        RETURN_IF_ERROR(_callback(_output_sstables));
        _thread_pool_token = nullptr;
        TRACE_COUNTER_INCREMENT("total_latency_us", butil::gettimeofday_us() - _create_us);
    }
    return succ;
}

void AsyncCompactCB::add_result(const std::vector<PersistentIndexSstablePB>& ssts) {
    std::lock_guard<std::mutex> lg(_mutex);
    for (const auto& sst : ssts) {
        _output_sstables.push_back(sst);
    }
}

void AsyncCompactCB::update_status(const Status& status) {
    std::lock_guard<std::mutex> lg(_mutex);
    _status.update(status);
}

LakePersistentIndexParallelCompactMgr::~LakePersistentIndexParallelCompactMgr() {
    shutdown();
}

Status LakePersistentIndexParallelCompactMgr::init() {
    ThreadPoolBuilder builder("cloud_native_pk_index_compact");
    builder.set_min_threads(1);
    builder.set_max_threads(calc_max_threads());
    builder.set_max_queue_size(config::pk_index_parallel_compaction_threadpool_size);
    auto st = builder.build(&_thread_pool);
    if (st.ok()) {
        REGISTER_STORAGE_THREAD_POOL_METRICS(StorageMetrics::instance(), cloud_native_pk_index_compact,
                                             _thread_pool.get());
    }
    return st;
}

void LakePersistentIndexParallelCompactMgr::shutdown() {
    // The pool is shut down but not destroyed. Lake compaction tasks and publishes can still be running when the
    // process stops: they call async_compact() after this point, and their AsyncCompactCBs own tokens of this pool.
    // A shut-down pool still hands out tokens and refuses their tasks, so those callers fail instead of
    // dereferencing a destroyed pool, and the pool is destroyed with this manager, once they have finished.
    if (_thread_pool) {
        _thread_pool->shutdown();
    }
}

Status LakePersistentIndexParallelCompactMgr::update_max_threads(int max_threads) {
    if (_thread_pool) {
        return _thread_pool->update_max_threads(max_threads);
    }
    return Status::OK();
}

int32_t LakePersistentIndexParallelCompactMgr::calc_max_threads() const {
    int32_t max_threads = config::pk_index_parallel_compaction_threadpool_max_threads;
    if (max_threads <= 0) {
        max_threads = CpuInfo::num_cores() / 2;
    }
    return std::max(1, max_threads);
}

// A merge that rewrites the base level or a quarter of the tablet's index bytes or more writes the filesets that hold
// most keys, whose filters dominate the resident index memory. Their filters trade a higher false positive rate for
// fewer bits per key; a lookup probes one filter per fileset, so the small filesets keep the full 10 bits.
static int output_bloom_filter_bits_per_key(const std::vector<std::vector<PersistentIndexSstablePB>>& candidates,
                                            const TabletMetadataPtr& metadata, bool merge_base_level) {
    const int large_bits = config::pk_index_base_sstable_bloom_filter_bits_per_key;
    if (merge_base_level) {
        return large_bits;
    }
    uint64_t input_bytes = 0;
    for (const auto& fileset : candidates) {
        for (const auto& sst : fileset) {
            input_bytes += sst.filesize();
        }
    }
    uint64_t index_bytes = 0;
    for (const auto& sst : metadata->sstable_meta().sstables()) {
        index_bytes += sst.filesize();
    }
    return input_bytes * 4 >= index_bytes ? large_bits : 10;
}

StatusOr<AsyncCompactCBPtr> LakePersistentIndexParallelCompactMgr::async_compact(
        const std::vector<std::vector<PersistentIndexSstablePB>>& candidates, const TabletMetadataPtr& metadata,
        bool merge_base_level, const std::function<Status(const std::vector<PersistentIndexSstablePB>&)>& callback) {
    std::vector<std::shared_ptr<LakePersistentIndexParallelCompactTask>> tasks;
    generate_compaction_tasks(candidates, metadata, merge_base_level, &tasks);
    const int bits_per_key = output_bloom_filter_bits_per_key(candidates, metadata, merge_base_level);
    for (auto& task : tasks) {
        task->set_bloom_filter_bits_per_key(bits_per_key);
    }
    AsyncCompactCBPtr cb;
    if (tasks.empty()) {
        // do nothing
    } else {
        // run via thread pool
        cb = std::make_unique<AsyncCompactCB>(_thread_pool->new_token(ThreadPool::ExecutionMode::CONCURRENT), callback);
        for (auto& task : tasks) {
            auto submit_st = cb->submit(task);
            if (!submit_st.ok()) {
                LOG(ERROR) << "Failed to submit persistent index parallel compaction task to thread pool: "
                           << submit_st;
                cb->update_status(submit_st);
                break;
            }
        }
    }
    return cb;
}

Status LakePersistentIndexParallelCompactMgr::compact(
        const std::vector<std::vector<PersistentIndexSstablePB>>& candidates, const TabletMetadataPtr& metadata,
        bool merge_base_level, std::vector<PersistentIndexSstablePB>* output_sstables) {
    ASSIGN_OR_RETURN(auto cb, async_compact(candidates, metadata, merge_base_level,
                                            [output_sstables](const std::vector<PersistentIndexSstablePB>& sstables) {
                                                output_sstables->insert(output_sstables->end(), sstables.begin(),
                                                                        sstables.end());
                                                return Status::OK();
                                            }));
    if (cb == nullptr) return Status::OK();
    RETURN_IF_ERROR(cb->wait_for());
    LOG(INFO) << strings::Substitute(
            "Lake persistent index parallel compaction completed for tablet $0, merge_base_level=$1, "
            "input filesets=$2, output sstables=$3, trace=$4",
            metadata->id(), merge_base_level, candidates.size(), output_sstables->size(), cb->trace()->MetricsAsJSON());
    return Status::OK();
}

bool LakePersistentIndexParallelCompactMgr::key_ranges_overlap(const std::string& start1, const std::string& end1,
                                                               const std::string& start2, const std::string& end2) {
    // Two ranges [start1, end1] and [start2, end2] (both inclusive) are non-overlapping if:
    bool cond1 = comparator->Compare(Slice(end1), Slice(start2)) < 0;
    bool cond2 = comparator->Compare(Slice(end2), Slice(start1)) < 0;

    return !(cond1 || cond2);
}

Status LakePersistentIndexParallelCompactMgr::sample_keys_from_sstable(const PersistentIndexSstablePB& sstable_pb,
                                                                       const TabletMetadataPtr& metadata,
                                                                       std::vector<std::string>* sample_keys) {
    // Always include start_key first, because sample_keys() samples from the
    // index block where entries correspond to the last key of each data block
    // (via FindShortestSeparator), not the first key. Without the start_key,
    // the first segment's seek_key may skip keys at the beginning of the SST.
    sample_keys->push_back(sstable_pb.range().start_key());
    if (sstable_pb.filesize() > config::pk_index_sstable_sample_interval_bytes) {
        // get sample keys from large sstables
        auto* block_cache = _tablet_mgr->primary_key_mgr()->block_cache();
        ASSIGN_OR_RETURN(auto sstable,
                         PersistentIndexSstable::new_sstable(
                                 sstable_pb, _tablet_mgr->sst_location(metadata->id(), sstable_pb.filename()),
                                 block_cache ? block_cache->cache() : nullptr, false, nullptr, metadata, _tablet_mgr));
        RETURN_IF_ERROR(sstable->sample_keys(sample_keys, config::pk_index_sstable_sample_interval_bytes));
    }
    return Status::OK();
}

void LakePersistentIndexParallelCompactMgr::generate_compaction_tasks(
        const std::vector<std::vector<PersistentIndexSstablePB>>& candidates, const TabletMetadataPtr& metadata,
        bool merge_base_level, std::vector<std::shared_ptr<LakePersistentIndexParallelCompactTask>>* tasks) {
    TRACE_COUNTER_SCOPE_LATENCY_US("generate_sst_compact_tasks_latency_us");
    const int64_t start_us = butil::gettimeofday_us();
    if (candidates.empty()) {
        return;
    }

    // Check if any sstable has no usable key range (infinite boundary, or a missing start or end key)
    // If found, create a single task without parallel splitting
    for (const auto& fileset : candidates) {
        for (const auto& sst : fileset) {
            if (!sstable_has_usable_range(sst)) {
                // This sstable has no usable key range, no parallel splitting
                tasks->push_back(std::make_shared<LakePersistentIndexParallelCompactTask>(
                        candidates, _tablet_mgr, metadata, merge_base_level, UniqueId::gen_uid(), SstSeekRange()));
                return;
            }
        }
    }

    // Collect all sstables with their fileset index
    struct SstableWithFileset {
        PersistentIndexSstablePB sstable;
        size_t fileset_index;

        bool operator<(const SstableWithFileset& other) const {
            return comparator->Compare(Slice(sstable.range().start_key()), Slice(other.sstable.range().start_key())) <
                   0;
        }
    };

    std::vector<SstableWithFileset> all_sstables;
    std::set<std::string, std::function<bool(const std::string&, const std::string&)>> boundary_keys(
            [](const std::string& a, const std::string& b) { return comparator->Compare(Slice(a), Slice(b)) < 0; });
    std::vector<std::string> boundary_keys_vec;
    size_t total_size = 0;
    for (size_t i = 0; i < candidates.size(); ++i) {
        for (const auto& sst : candidates[i]) {
            all_sstables.push_back({sst, i});
            total_size += sst.filesize();
            std::vector<std::string> sample_keys;
            auto st = sample_keys_from_sstable(sst, metadata, &sample_keys);
            if (st.ok()) {
                for (const auto& key : sample_keys) {
                    boundary_keys.insert(key);
                }
            } else {
                LOG(WARNING) << "Failed to sample keys from sstable " << sst.filename()
                             << ", use start_key as boundary key only: " << st;
                boundary_keys.insert(sst.range().start_key());
            }
        }
    }
    if (all_sstables.empty()) {
        return;
    }

    // prepare boundary keys vector
    boundary_keys_vec.assign(boundary_keys.begin(), boundary_keys.end());
    // Sort by start_key to ensure sstables are processed in order
    std::sort(all_sstables.begin(), all_sstables.end());

    // Calculate segment number based on total size, threshold and parallelism config
    size_t segment_num = std::max<size_t>(
            1, total_size / std::max<size_t>(1, config::pk_index_parallel_compaction_task_split_threshold_bytes));
    segment_num = std::min<size_t>(segment_num, calc_max_threads() * 2);

    struct Segment {
        // [seek_key, stop_key)
        SstSeekRange seek_range;
        std::vector<std::vector<PersistentIndexSstablePB>> filesets; // organized by fileset
        size_t file_cnt = 0;
    };

    // We use start_key of input sstable files as segment boundary candidates
    // E.g. if we have 4 input sstables with key ranges:
    //   sst1: [0, 100]
    //   sst2: [50, 150]
    //   sst3: [120, 200]
    //   sst4: [180, 250]
    // The candidate boundaries range are: [0, 50), [50, 120), [120, 180), [180, 250)
    // If we want to split into 2 segments, we can use [0, 120) and [120, 250)
    // Next step, we need to find out Step-X.
    // Range count <= segment_num * Step-X
    // And range count = sst count
    // So Step-X = sst count / segment_num
    size_t step_x = std::max((size_t)std::ceil((double)boundary_keys_vec.size() / (double)segment_num), (size_t)1);
    std::vector<Segment> segments;
    for (size_t i = 0; i < boundary_keys_vec.size();) {
        size_t end_idx = i + step_x;
        // Create a segment from i to end_idx
        Segment segment;
        segment.seek_range.seek_key = boundary_keys_vec[i];
        do {
            if (end_idx >= boundary_keys_vec.size()) {
                // last segment with infinite boundary
                segment.seek_range.stop_key = "";
            } else {
                segment.seek_range.stop_key = boundary_keys_vec[end_idx];
            }
            if (!segment.seek_range.stop_key.empty() &&
                comparator->Compare(Slice(segment.seek_range.seek_key), Slice(segment.seek_range.stop_key)) >= 0) {
                // invalid segment, move end_idx forward
                end_idx++;
            } else {
                break;
            }
        } while (true);
        segment.filesets.resize(candidates.size());
        segments.push_back(std::move(segment));
        i = end_idx;
    }
    // Assign sstables to segments
    for (const auto& sst_with_fileset : all_sstables) {
        const auto& sst = sst_with_fileset.sstable;
        // Find the first segment that has overlap with sst
        for (auto& segment : segments) {
            if (segment.seek_range.has_overlap(sst.range())) {
                segment.filesets[sst_with_fileset.fileset_index].push_back(sst);
                segment.file_cnt++;
            }
        }
    }

    // Create tasks from segments
    UniqueId fileset_id = UniqueId::gen_uid();
    for (auto& seg : segments) {
        if (seg.file_cnt > 0) {
            tasks->push_back(std::make_shared<LakePersistentIndexParallelCompactTask>(
                    std::move(seg.filesets), _tablet_mgr, metadata, merge_base_level, fileset_id, seg.seek_range));
        }
    }

    LOG(INFO) << fmt::format(
            "LakePersistentIndexParallelCompactMgr: generated {} compaction segments for tablet {}, cost {} us",
            segments.size(), metadata->id(), butil::gettimeofday_us() - start_us);
}

void LakePersistentIndexParallelCompactMgr::TEST_generate_compaction_tasks(
        const std::vector<std::vector<PersistentIndexSstablePB>>& candidates, const TabletMetadataPtr& metadata,
        bool merge_base_level, std::vector<std::shared_ptr<LakePersistentIndexParallelCompactTask>>* tasks) {
    generate_compaction_tasks(candidates, metadata, merge_base_level, tasks);
}

Status LakePersistentIndexParallelCompactMgr::TEST_sample_keys_from_sstable(const PersistentIndexSstablePB& sstable_pb,
                                                                            const TabletMetadataPtr& metadata,
                                                                            std::vector<std::string>* sample_keys) {
    return sample_keys_from_sstable(sstable_pb, metadata, sample_keys);
}

} // namespace starrocks::lake
