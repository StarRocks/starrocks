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

#include "service/service_be/node_workload_sources.h"

#include "compute_env/load/stream_load_metrics.h"
#include "compute_env/result/result_buffer_mgr.h"
#include "data_workflows/data_workflows_env.h"
#include "data_workflows/load/tablet_writer/load_channel_mgr.h"
#include "exec/exec_env.h"
#include "orchestration/external_scan_context_mgr.h"
#include "orchestration/orchestration_env.h"
#include "orchestration/routine_load_task_executor.h"
#include "storage/storage_cleanup_executor.h"
#include "storage/storage_engine.h"

namespace starrocks {

int64_t count_running_loads(const LoadChannelMgr* load_channel_mgr,
                            const orchestration::RoutineLoadTaskExecutor* routine_load_task_executor) {
    int64_t count = 0;
    if (load_channel_mgr != nullptr) {
        count += static_cast<int64_t>(load_channel_mgr->num_load_channels());
    }
    // Each of the two gauges counts the live StreamLoadContexts of its kind: a context adds one when it is created
    // and takes it back when it is destroyed, so the values are current without a metrics collection.
    auto* stream_load_metrics = StreamLoadMetrics::instance();
    count += stream_load_metrics->streaming_load_current_processing.value();
    count += stream_load_metrics->transaction_streaming_load_current_processing.value();
    if (routine_load_task_executor != nullptr) {
        count += static_cast<int64_t>(routine_load_task_executor->num_running_tasks());
    }
    return count;
}

int64_t count_unfetched_query_results(ResultBufferMgr* result_mgr,
                                      const orchestration::ExternalScanContextMgr* external_scan_context_mgr) {
    int64_t count = 0;
    if (result_mgr != nullptr) {
        count += static_cast<int64_t>(result_mgr->num_unfetched_results());
    }
    if (external_scan_context_mgr != nullptr) {
        count += static_cast<int64_t>(external_scan_context_mgr->num_active_contexts());
    }
    return count;
}

int64_t count_pending_storage_cleanup_tasks(const StorageCleanupExecutor* executor) {
    if (executor == nullptr) {
        return 0;
    }
    // A task leaves the queue and becomes active in one step, so reading the queue first cannot miss it.
    int64_t count = executor->num_queued_tasks();
    count += executor->active_threads();
    return count;
}

NodeWorkload::Sources make_node_workload_sources(ExecEnv* exec_env, DataWorkflowsEnv* data_workflows_env,
                                                 orchestration::OrchestrationEnv* orchestration_env) {
    NodeWorkload::Sources sources;
    sources.num_running_loads = [data_workflows_env, orchestration_env]() {
        return count_running_loads(
                data_workflows_env != nullptr ? data_workflows_env->load_channel_mgr() : nullptr,
                orchestration_env != nullptr ? orchestration_env->routine_load_task_executor() : nullptr);
    };
    sources.num_unfetched_query_results = [exec_env, orchestration_env]() {
        return count_unfetched_query_results(
                exec_env != nullptr ? exec_env->result_mgr() : nullptr,
                orchestration_env != nullptr ? orchestration_env->external_scan_context_mgr() : nullptr);
    };
    sources.num_deferred_background_tasks = []() {
        auto* storage_engine = StorageEngine::instance();
        return count_pending_storage_cleanup_tasks(
                storage_engine != nullptr ? storage_engine->storage_cleanup_executor() : nullptr);
    };
    return sources;
}

} // namespace starrocks
