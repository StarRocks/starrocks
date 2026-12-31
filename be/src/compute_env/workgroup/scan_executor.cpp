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

#include "compute_env/workgroup/scan_executor.h"

#include <algorithm>

#include "common/logging.h"
#include "common/thread/thread.h"
#include "compute_env/workgroup/scan_task_queue.h"
#include "exec_primitive/pipeline/primitives/pipeline_metrics.h"
#include "runtime/current_thread.h"

namespace starrocks::workgroup {

ScanExecutor::ScanExecutor(std::unique_ptr<ThreadPool> thread_pool, std::unique_ptr<ScanTaskQueue> task_queue,
                           pipeline::ScanExecutorMetrics* metrics)
        : _task_queue(std::move(task_queue)), _thread_pool(std::move(thread_pool)), _metrics(metrics) {
    _metrics->thread_pool.monitor(this, [this] {
        // The target changes immediately, while workers retire at task boundaries.
        const int32_t expected = std::min(_num_threads_setter.expect_num(), _thread_pool->max_threads());
        return pipeline::ScanThreadPoolMetrics::Sample{static_cast<uint64_t>(std::max(0, expected)),
                                                       static_cast<uint64_t>(std::max(0, _thread_pool->num_threads()))};
    });
}

ScanExecutor::~ScanExecutor() {
    // The executors of a resource group with exclusive ones are destroyed when the group goes
    // away, while the metrics instance is process-wide, so the pool must not be left behind in it.
    _stop_monitoring();
}

void ScanExecutor::close() {
    _task_queue->close_for_workers(_thread_pool->max_threads());
    _thread_pool->shutdown();
    _stop_monitoring();
}

void ScanExecutor::_stop_monitoring() {
    if (_metrics != nullptr) {
        _metrics->thread_pool.unmonitor(this);
        _metrics = nullptr;
    }
}

void ScanExecutor::initialize(int num_threads) {
    _num_threads_setter.set_actual_num(num_threads);
    for (auto i = 0; i < num_threads; ++i) {
        (void)_thread_pool->submit_func([this]() { this->worker_thread(); });
    }
}

void ScanExecutor::change_num_threads(int32_t num_threads) {
    // Each worker occupies a thread for its lifetime. Without growing the pool first, new
    // workers queue behind the existing ones indefinitely. Shrinking is handled by the workers.
    if (num_threads > _thread_pool->max_threads()) {
        auto st = _thread_pool->update_max_threads(num_threads);
        if (!st.ok()) {
            LOG(WARNING) << "Failed to grow scan thread pool to " << num_threads << ": " << st;
            return;
        }
    }

    // Resizes are serialized, but a worker can still be retiring from a previous shrink.
    int32_t old_target = 0;
    while (!_num_threads_setter.adjust_expect_num(num_threads, &old_target)) {
    }
    while (_num_threads_setter.should_expand()) {
        auto st = _thread_pool->submit_func([this]() { this->worker_thread(); });
        if (!st.ok()) {
            _num_threads_setter.cancel_expand();
            LOG(WARNING) << "Failed to submit scan worker for target " << num_threads << ": " << st;
            return;
        }
    }
}

void ScanExecutor::worker_thread() {
    // This executor is dedicated to query scan/IO tasks.
    SET_MODULE_TYPE(ThreadModuleType::QUERY);
    auto* current_thread = Thread::current_thread();
    const int worker_id = _next_worker_id.fetch_add(1, std::memory_order_relaxed);
    while (true) {
        if (_num_threads_setter.should_shrink()) {
            break;
        }

        if (current_thread != nullptr) {
            current_thread->set_idle(true);
        }
        auto maybe_task = _task_queue->take(worker_id);
        _metrics->pending_tasks.increment(-1);
        if (current_thread != nullptr) {
            current_thread->set_idle(false);
        }
        if (maybe_task.status().is_cancelled()) {
            return;
        }
        auto& task = maybe_task.value();

        _metrics->running_tasks.increment(1);
        int64_t time_spent_ns = 0;
        {
            SCOPED_RAW_TIMER(&time_spent_ns);
            task.run();
        }
        if (current_thread != nullptr) {
            current_thread->inc_finished_tasks();
        }
        _task_queue->update_statistics(task, time_spent_ns);
        _metrics->running_tasks.increment(-1);
        _metrics->finished_tasks.increment(1);
        _metrics->execution_time.increment(task.query_type(), time_spent_ns);

        // task
        if (!task.is_finished()) {
            _task_queue->force_put(std::move(task));
        }
    }
}

bool ScanExecutor::submit(ScanTask task) {
    bool ret = _task_queue->try_offer(std::move(task));
    _metrics->pending_tasks.increment(ret);
    return ret;
}

void ScanExecutor::force_submit(ScanTask task) {
    _task_queue->force_put(std::move(task));
    _metrics->pending_tasks.increment(1);
}

void ScanExecutor::bind_cpus(const CpuUtil::CpuIds& cpuids, const std::vector<CpuUtil::CpuIds>& borrowed_cpuids) {
    _thread_pool->bind_cpus(cpuids, borrowed_cpuids);
}

int64_t ScanExecutor::num_tasks() const {
    return _task_queue->size();
}

} // namespace starrocks::workgroup
