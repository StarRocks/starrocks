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

#include "storage/lake/async_delta_writer.h"

#include <bthread/execution_queue.h>
#include <fmt/format.h>

#include <atomic>
#include <memory>
#include <string_view>
#include <vector>

#include "base/testutil/sync_point.h"
#include "common/compiler_util.h"
#include "common/util/stack_trace_mutex.h"
#include "compute_env/load_spill/load_spill_block_merge_executor.h"
#include "storage/lake/delta_writer.h"
#include "storage/storage_engine.h"
#include "storage/storage_env.h"
#include "storage/storage_metrics.h"

namespace starrocks::lake {

namespace {
constexpr const char* kClosedMsg = "AsyncDeltaWriter has been closed";
constexpr const char* kNotOpenedOrClosedMsg = "AsyncDeltaWriterImpl not opened or has been closed";
} // namespace

class AsyncDeltaWriterImpl {
    friend class MergeBlockTask;
    using Chunk = starrocks::Chunk;

public:
    using Callback = AsyncDeltaWriter::Callback;
    using FinishCallback = AsyncDeltaWriter::FinishCallback;

    // Undocumented rule of bthread that -1(0xFFFFFFFFFFFFFFFF) is an invalid ExecutionQueueId
    constexpr static uint64_t kInvalidQueueId = (uint64_t)-1;

    AsyncDeltaWriterImpl(std::unique_ptr<DeltaWriter> writer) : _writer(std::move(writer)) {
        CHECK(_writer != nullptr) << "delta writer is null";
    }

    ~AsyncDeltaWriterImpl();

    DISALLOW_COPY_AND_MOVE(AsyncDeltaWriterImpl);

    Status open();

    void write(const Chunk* chunk, const uint32_t* indexes, uint32_t indexes_size, Callback cb);

    void flush(Callback cb);

    void finish(DeltaWriterFinishMode mode, FinishCallback cb);

    void cancel(const Status& st);

    void close();

    [[nodiscard]] int64_t queueing_memtable_num() const { return _writer->queueing_memtable_num(); }

    [[nodiscard]] int64_t tablet_id() const { return _writer->tablet_id(); }

    [[nodiscard]] int64_t partition_id() const { return _writer->partition_id(); }

    [[nodiscard]] int64_t txn_id() const { return _writer->txn_id(); }

    [[nodiscard]] bool is_immutable() const { return _writer->is_immutable(); }

    Status check_immutable() { return _writer->check_immutable(); }

    [[nodiscard]] int64_t last_write_ts() const { return _writer->last_write_ts(); }

    DeltaWriter* delta_writer() { return _writer.get(); }

private:
    enum TaskType {
        kWriteTask = 0,
        kFlushTask = 1,
        kFinishTask = 2,
    };

    struct Task {
        explicit Task(TaskType t) : type(t), create_time_ns(MonotonicNanos()) {}
        virtual ~Task() = default;

        TaskType type;
        int64_t create_time_ns;
    };

    struct WriteTask : public Task {
        WriteTask() : Task(kWriteTask) {}
        ~WriteTask() override = default;

        Callback cb;
        const Chunk* chunk = nullptr;
        const uint32_t* indexes = nullptr;
        uint32_t indexes_size = 0;
    };

    struct FlushTask : public Task {
        FlushTask() : Task(kFlushTask) {}
        ~FlushTask() override = default;

        Callback cb;
    };

    struct FinishTask : public Task {
        FinishTask() : Task(kFinishTask) {}
        ~FinishTask() override = default;

        FinishCallback cb;
        DeltaWriterFinishMode finish_mode = DeltaWriterFinishMode::kWriteTxnLog;
    };

    using TaskPtr = std::shared_ptr<Task>;

    static int execute(void* meta, bthread::TaskIterator<AsyncDeltaWriterImpl::TaskPtr>& iter);

    Status do_open();
    bool closed();
    // Status to report for a task rejected because the writer has been closed.
    Status closed_status(std::string_view generic_msg) const;

    std::unique_ptr<DeltaWriter> _writer{};
    bthread::ExecutionQueueId<TaskPtr> _queue_id{kInvalidQueueId};
    std::unique_ptr<ThreadPoolToken> _block_merge_token{};
    StackTraceMutex<bthread::Mutex> _mtx{};
    // _status、_opened and _closed are protected by _mtx
    Status _status{};
    bool _opened{false};
    bool _closed{false};
};

AsyncDeltaWriterImpl::~AsyncDeltaWriterImpl() {
    close();
}

inline bool AsyncDeltaWriterImpl::closed() {
    std::lock_guard l(_mtx);
    return _closed;
}

// The generic "closed" message says nothing about why the load stopped. The writer is closed by
// `TabletsChannel::abort()`, and on the cancel path `TabletsChannel::cancel()` runs first and
// records the reason sent by the load coordinator, which carries the root cause (e.g. the query
// error that triggered the cancel). Prefer that reason, so a sender whose RPC races with the abort
// reports the root cause instead of this derived error.
inline Status AsyncDeltaWriterImpl::closed_status(std::string_view generic_msg) const {
    auto cancel_status = _writer->cancel_status();
    if (!cancel_status.ok()) {
        return cancel_status;
    }
    return Status::InternalError(generic_msg);
}

class MergeBlockTask : public Runnable {
public:
    MergeBlockTask(std::shared_ptr<AsyncDeltaWriterImpl::FinishTask> finish_task, AsyncDeltaWriterImpl* async_writer)
            : _finish_task(std::move(finish_task)), _async_writer(async_writer) {}

    // Once this task has been submitted it holds the only remaining reference to the finish
    // callback, and that callback is the only thing that counts down the latch the caller waits
    // on -- LakeTabletsChannel::add_chunk(), which blocks the bthread that is holding the brpc
    // closure of a tablet_writer_add_chunks. ThreadPoolToken::shutdown() waits for the tasks it
    // is running but cancels the ones still queued, so a task that never runs has to answer for
    // the callback itself. Dropping it silently parks that closure forever, its connection is
    // never recycled, and the BE cannot finish brpc's Server::Join() on exit.
    //
    // Report through closed_status(), not a status of our own: on the cancel path
    // TabletsChannel::cancel() has already recorded the reason the coordinator sent -- the error
    // that actually ended the load -- before abort() closes the writers and gets us here.
    // WriteContext::update_status() is first-wins, so answering with a status of our own would put
    // this derived message in the response and hide that reason.
    ~MergeBlockTask() override { fail(_async_writer->closed_status("load spill block merge task was dropped")); }

    void cancel() override { fail(_async_writer->closed_status("load spill block merge task was cancelled")); }

    void run() override {
        if (!_claim()) {
            return;
        }
        auto delta_writer = _async_writer->_writer.get();
        if (_async_writer->closed()) {
            _finish_task->cb(_async_writer->closed_status(kClosedMsg));
            return;
        }
        auto res = delta_writer->finish_with_txnlog(_finish_task->finish_mode);
        LOG_IF(ERROR, !res.ok()) << "Fail to finish write. tablet_id: " << delta_writer->tablet_id()
                                 << " txn_id: " << delta_writer->txn_id() << ": " << res.status();
        _finish_task->cb(std::move(res));
    }

    // Report |st| through the finish callback unless the task has already answered it.
    void fail(const Status& st) {
        // An OK here would report a tablet that never finished as if it had: the caller's callback
        // would add it to the finished set and take a txn log out of a StatusOr that carries none.
        // closed_status() cannot return OK today; this is what keeps that true.
        DCHECK(!st.ok()) << "a dropped merge task must not answer its callback with OK";
        if (_claim()) {
            _finish_task->cb(st);
        }
    }

private:
    // Whoever wins this runs the callback, exactly once, whether the task ran, was cancelled by
    // the thread pool, or was never submitted at all.
    bool _claim() {
        bool expected = false;
        return _answered.compare_exchange_strong(expected, true);
    }

    std::shared_ptr<AsyncDeltaWriterImpl::FinishTask> _finish_task;
    AsyncDeltaWriterImpl* _async_writer;
    std::atomic<bool> _answered{false};
};

inline int AsyncDeltaWriterImpl::execute(void* meta, bthread::TaskIterator<AsyncDeltaWriterImpl::TaskPtr>& iter) {
    TEST_SYNC_POINT("AsyncDeltaWriterImpl::execute:1");
    auto async_writer = static_cast<AsyncDeltaWriterImpl*>(meta);
    auto delta_writer = async_writer->_writer.get();
    if (iter.is_queue_stopped()) {
        // We're in the execution queue's pthread thread pool — safe to block.
        // Merge tasks have already been drained by _block_merge_token->shutdown()
        // in AsyncDeltaWriterImpl::close() before execution_queue_stop().
        // close() runs here in pthread context, avoiding DCHECK_EQ(0, bthread_self()).
        delta_writer->close();
        return 0;
    }
    int num_tasks = 0;
    auto st = Status{};
    int64_t pending_time_ns = 0;
    MonotonicStopWatch watch;
    watch.start();
    for (; iter; ++iter) {
        // It's safe to run without checking `closed()` but doing so can make the task quit earlier on cancel/error.
        if (async_writer->closed()) {
            st.update(async_writer->closed_status(kClosedMsg));
        }
        const auto& task_ptr = *iter;
        num_tasks += 1;
        pending_time_ns += MonotonicNanos() - task_ptr->create_time_ns;
        switch (task_ptr->type) {
        case kWriteTask: {
            auto write_task = std::static_pointer_cast<WriteTask>(task_ptr);
            if (st.ok()) {
                // Check if finish task has already been executed. If so, reject this write task to prevent:
                // 1. Concurrent memtable access: write/flush/finish tasks all access memtable, but finish
                //    may run in a different thread pool (when spill occurs), causing race conditions.
                // 2. Data loss: finish task collects all data files and generates txnlog. Any subsequent
                //    write tasks will have their data discarded since txnlog is already finalized.
                if (delta_writer->already_finished()) {
                    st = Status::InternalError("DeltaWriter has already finished");
                } else {
                    st.update(delta_writer->write(*(write_task->chunk), write_task->indexes, write_task->indexes_size));
                }
                LOG_IF(ERROR, !st.ok()) << "Fail to write. tablet_id: " << delta_writer->tablet_id()
                                        << " txn_id: " << delta_writer->txn_id() << ": " << st;
            }
            write_task->cb(st);
            break;
        }
        case kFlushTask: {
            auto flush_task = std::static_pointer_cast<FlushTask>(task_ptr);
            if (st.ok()) {
                // Check if finish task has already been executed. If so, skip the flush operation
                // (but still return success as flush is idempotent and safe after finish).
                // This prevents concurrent memtable access when finish runs in a separate thread pool.
                if (!delta_writer->already_finished()) {
                    st.update(delta_writer->manual_flush());
                    LOG_IF(ERROR, !st.ok()) << "Fail to flush. tablet_id: " << delta_writer->tablet_id()
                                            << " txn_id: " << delta_writer->txn_id() << ": " << st;
                }
            }
            flush_task->cb(st);
            break;
        }
        case kFinishTask: {
            auto finish_task = std::static_pointer_cast<FinishTask>(task_ptr);
            const bool spill_flush_submitted = delta_writer->has_submitted_spill_flush();
            if (st.ok() && spill_flush_submitted) {
                // Preserve finish's cancellation precedence before checking for a recorded flush error.
                st = delta_writer->cancel_status();
                if (auto flush_token = delta_writer->get_flush_token(); st.ok() && flush_token != nullptr) {
                    st = flush_token->status();
                }
                LOG_IF(ERROR, !st.ok()) << "Fail to finish write. tablet_id: " << delta_writer->tablet_id()
                                        << " txn_id: " << delta_writer->txn_id() << ": " << st;
            }
            if (!st.ok()) {
                finish_task->cb(st);
            } else if (spill_flush_submitted) {
                // Keep the flush wait and final merge on the bounded merge pool.
                auto merge_task = std::make_shared<MergeBlockTask>(finish_task, async_writer);
                auto res = async_writer->_block_merge_token->submit(merge_task);
                if (!res.ok()) {
                    st.update(res);
                    LOG_IF(ERROR, !st.ok()) << "Fail to submit merge task: " << st;
                    // Report through the task so that it, and not this branch, decides whether the
                    // callback still needs an answer.
                    merge_task->fail(st);
                } else {
                    // Queued, not yet run. A test has to reach this point before closing the
                    // writer, or close() shuts the token down first, submit() fails, and the
                    // branch above answers the callback -- which passes whether or not the task
                    // itself would have.
                    TEST_SYNC_POINT("AsyncDeltaWriterImpl::merge_task_submitted");
                }
            } else {
                auto res = delta_writer->finish_with_txnlog(finish_task->finish_mode);
                st.update(res.status());
                LOG_IF(ERROR, !st.ok()) << "Fail to finish write. tablet_id: " << delta_writer->tablet_id()
                                        << " txn_id: " << delta_writer->txn_id() << ": " << st;
                finish_task->cb(std::move(res));
            }
            // Mark the delta writer as finished to prevent any subsequent write/flush tasks from executing.
            // This ensures data consistency and prevents concurrent memtable access when finish task runs
            // in a separate thread pool (during load spill scenarios).
            delta_writer->set_already_finished(true);
            break;
        }
        }
    }
    async_writer->_writer->update_task_stat(num_tasks, pending_time_ns);
    StorageMetrics::instance()->async_delta_writer_execute_total.increment(1);
    StorageMetrics::instance()->async_delta_writer_task_total.increment(num_tasks);
    StorageMetrics::instance()->async_delta_writer_task_execute_duration_us.increment(watch.elapsed_time() /
                                                                                      NANOSECS_PER_USEC);
    StorageMetrics::instance()->async_delta_writer_task_pending_duration_us.increment(pending_time_ns /
                                                                                      NANOSECS_PER_USEC);
    return 0;
}

inline Status AsyncDeltaWriterImpl::open() {
    std::lock_guard l(_mtx);
    if (_closed) {
        return closed_status(kClosedMsg);
    }
    if (_opened) {
        return _status;
    }
    _status = do_open();
    _opened = true;
    return _status;
}

inline Status AsyncDeltaWriterImpl::do_open() {
    if (UNLIKELY(StorageEngine::instance() == nullptr)) {
        return Status::InternalError("StorageEngine::instance() is NULL");
    }
    bthread::ExecutionQueueOptions opts;
    opts.executor = StorageEngine::instance()->async_delta_writer_executor();
    if (UNLIKELY(opts.executor == nullptr)) {
        return Status::InternalError("AsyncDeltaWriterExecutor init failed");
    }
    if (int r = bthread::execution_queue_start(&_queue_id, &opts, execute, this); r != 0) {
        _queue_id.value = kInvalidQueueId;
        return Status::InternalError(fmt::format("fail to create bthread execution queue: {}", r));
    }
    if (_block_merge_token == nullptr) {
        auto* executor = StorageEnv::GetInstance()->load_spill_block_merge_executor();
        if (UNLIKELY(executor == nullptr)) {
            return Status::InternalError("LoadSpillBlockMergeExecutor init failed");
        }
        _block_merge_token = executor->create_token();
    }
    return _writer->open();
}

inline void AsyncDeltaWriterImpl::write(const Chunk* chunk, const uint32_t* indexes, uint32_t indexes_size,
                                        Callback cb) {
    auto task = std::make_shared<WriteTask>();
    task->chunk = chunk;
    task->indexes = indexes;
    task->indexes_size = indexes_size;
    task->cb = std::move(cb); // Do NOT touch |cb| since here
    if (int r = bthread::execution_queue_execute(_queue_id, task); r != 0) {
        task->cb(closed_status(kNotOpenedOrClosedMsg));
    }
}

inline void AsyncDeltaWriterImpl::flush(Callback cb) {
    auto task = std::make_shared<FlushTask>();
    task->cb = std::move(cb); // Do NOT touch |cb| since here
    if (int r = bthread::execution_queue_execute(_queue_id, task); r != 0) {
        LOG(WARNING) << "Fail to execution_queue_execute: " << r;
        task->cb(closed_status(kNotOpenedOrClosedMsg));
    }
}

inline void AsyncDeltaWriterImpl::finish(DeltaWriterFinishMode mode, FinishCallback cb) {
    auto task = std::make_shared<FinishTask>();
    task->cb = std::move(cb); // Do NOT touch |cb| since here
    task->finish_mode = mode;
    // NOTE: the submited tasks will be executed in the thread pool `StorageEngine::instance()->async_delta_writer_executor()`,
    // which is a thread pool of pthraed NOT bthread, so don't worry the bthread worker threads or RPC threads will be blocked
    // by the submitted tasks.
    if (int r = bthread::execution_queue_execute(_queue_id, task); r != 0) {
        LOG(WARNING) << "Fail to execution_queue_execute: " << r;
        task->cb(closed_status(kNotOpenedOrClosedMsg));
    }
}

inline void AsyncDeltaWriterImpl::cancel(const Status& st) {
    _writer->cancel(st);
}

inline void AsyncDeltaWriterImpl::close() {
    std::unique_lock l(_mtx);
    TEST_SYNC_POINT("AsyncDeltaWriterImpl::close:1");
    _closed = true;
    if (_queue_id.value != kInvalidQueueId) {
        auto old_id = _queue_id;
        _queue_id.value = kInvalidQueueId;

        // Must unlock mutex first before joining the executino queue, otherwise deadlock may occur:
        //           Current Thread                  Execution Queue Thread
        //
        //   AsyncDeltaWriterImpl::close()     |
        //   \__  _mtx.lock (acquired)         |
        //                                     |  AsyncDeltaWriter::execute()
        //                                     |  \__ AsyncDeltaWriter::closed()
        //                                     |      \__ _mtx.lock (blocked)
        //                                     |
        //   execution_queue_join() (blocked)  |
        //
        l.unlock();

        TEST_SYNC_POINT("AsyncDeltaWriterImpl::close:2");

        // Shutdown merge token first to drain any running/pending merge tasks.
        // This must happen BEFORE execution_queue_stop() so that merge tasks
        // (which access writer state like _mem_table_sink, _flush_token) complete
        // before the stop handler calls delta_writer->close().
        // Queued FinishTasks that try to submit new merge tasks will get
        // ServiceUnavailable — that's fine since we're aborting anyway.
        if (_block_merge_token != nullptr) {
            _block_merge_token->shutdown();
        }

        // After the execution_queue been `stop()`ed all incoming `write()` and `finish()` requests
        // will fail immediately.
        int r = bthread::execution_queue_stop(old_id);
        PLOG_IF(WARNING, r != 0) << "Fail to stop execution queue";

        // Wait for all running tasks to complete. The stop handler runs in the
        // execution queue's pthread thread pool and calls delta_writer->close(),
        // which avoids DCHECK_EQ(0, bthread_self()) failure.
        r = bthread::execution_queue_join(old_id);
        PLOG_IF(WARNING, r != 0) << "Fail to join execution queue";

        // Safe to destroy token now since shutdown() already drained it.
        _block_merge_token.reset();
    }
}

AsyncDeltaWriter::~AsyncDeltaWriter() {
    delete _impl;
}

Status AsyncDeltaWriter::open() {
    return _impl->open();
}

void AsyncDeltaWriter::write(const Chunk* chunk, const uint32_t* indexes, uint32_t indexes_size, Callback cb) {
    _impl->write(chunk, indexes, indexes_size, std::move(cb));
}

void AsyncDeltaWriter::flush(Callback cb) {
    _impl->flush(std::move(cb));
}

void AsyncDeltaWriter::finish(DeltaWriterFinishMode mode, FinishCallback cb) {
    TEST_SYNC_POINT_CALLBACK("AsyncDeltaWriter:enter_finish", this);
    _impl->finish(mode, std::move(cb));
}

void AsyncDeltaWriter::cancel(const Status& st) {
    _impl->cancel(st);
}

void AsyncDeltaWriter::close() {
    _impl->close();
}

int64_t AsyncDeltaWriter::queueing_memtable_num() const {
    return _impl->queueing_memtable_num();
}

int64_t AsyncDeltaWriter::tablet_id() const {
    return _impl->tablet_id();
}

int64_t AsyncDeltaWriter::partition_id() const {
    return _impl->partition_id();
}

int64_t AsyncDeltaWriter::txn_id() const {
    return _impl->txn_id();
}

bool AsyncDeltaWriter::is_immutable() const {
    return _impl->is_immutable();
}

Status AsyncDeltaWriter::check_immutable() {
    return _impl->check_immutable();
}

int64_t AsyncDeltaWriter::last_write_ts() const {
    return _impl->last_write_ts();
}

DeltaWriter* AsyncDeltaWriter::delta_writer() {
    return _impl->delta_writer();
}

const DictColumnsValidMap* AsyncDeltaWriter::global_dict_columns_valid_info() const {
    return _impl->delta_writer()->global_dict_columns_valid_info();
}

StatusOr<AsyncDeltaWriterBuilder::AsyncDeltaWriterPtr> AsyncDeltaWriterBuilder::build() {
    ASSIGN_OR_RETURN(auto writer, DeltaWriterBuilder()
                                          .set_tablet_manager(_tablet_mgr)
                                          .set_txn_id(_txn_id)
                                          .set_tablet_id(_tablet_id)
                                          .set_db_id(_db_id)
                                          .set_table_id(_table_id)
                                          .set_partition_id(_partition_id)
                                          .set_slot_descriptors(_slots)
                                          .set_merge_condition(_merge_condition)
                                          .set_mem_tracker(_mem_tracker)
                                          .set_immutable_tablet_size(_immutable_tablet_size)
                                          .set_miss_auto_increment_column(_miss_auto_increment_column)
                                          .set_schema_id(_schema_id)
                                          .set_partial_update_mode(_partial_update_mode)
                                          .set_flexible_partial_update(_flexible_partial_update)
                                          .set_column_to_expr_value(_column_to_expr_value)
                                          .set_load_id(_load_id)
                                          .set_profile(_profile)
                                          .set_bundle_writable_file_context(_bundle_writable_file_context)
                                          .set_global_dicts(_global_dicts)
                                          .set_is_multi_statements_txn(_is_multi_statements_txn)
                                          .set_multi_node_write(_multi_node_write)
                                          .set_flat_json_config(_flat_json_config)
                                          .set_enable_tablet_write_log(_enable_tablet_write_log)
                                          .set_adaptive_load_spill_merge(_adaptive_load_spill_merge)
                                          .set_allow_separate_sort_key_spill(_allow_separate_sort_key_spill)
                                          .build());
    auto impl = new AsyncDeltaWriterImpl(std::move(writer));
    return std::make_unique<AsyncDeltaWriter>(impl);
}

} // namespace starrocks::lake
