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

#include <cstdint>

#include "agent/node_workload.h"

namespace starrocks {

class DataWorkflowsEnv;
class ExecEnv;
class LoadChannelMgr;
class ResultBufferMgr;
class StorageCleanupExecutor;

namespace orchestration {
class ExternalScanContextMgr;
class OrchestrationEnv;
class RoutineLoadTaskExecutor;
} // namespace orchestration

// Loads in progress on this node: open load channels, stream load requests being handled, transaction stream
// loads that are neither committed nor rolled back, and routine load tasks. A manager that is null counts as zero.
int64_t count_running_loads(const LoadChannelMgr* load_channel_mgr,
                            const orchestration::RoutineLoadTaskExecutor* routine_load_task_executor);

// Query results that a client still has to fetch from this node: result buffers with something left to fetch, and
// scan contexts that a connector opened and has not closed. A manager that is null counts as zero.
int64_t count_unfetched_query_results(ResultBufferMgr* result_mgr,
                                      const orchestration::ExternalScanContextMgr* external_scan_context_mgr);

// Storage cleanup tasks that are queued or running. Publish, abort and vacuum answer FE first and leave the
// deletion of the files they no longer need to this executor. A null executor counts as zero.
int64_t count_pending_storage_cleanup_tasks(const StorageCleanupExecutor* executor);

// The sources of NodeWorkload for a backend process. They look the managers up in the given environments on every
// call, so the environments must outlive the sources: clear the sources before stopping any of them. An
// environment that is null contributes nothing.
NodeWorkload::Sources make_node_workload_sources(ExecEnv* exec_env, DataWorkflowsEnv* data_workflows_env,
                                                 orchestration::OrchestrationEnv* orchestration_env);

} // namespace starrocks
