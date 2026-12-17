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
//
namespace cpp starrocks
namespace java com.starrocks.thrift


struct TResourceGroupUsage {
    1: optional i64 group_id

    2: optional i32 cpu_core_used_permille
    3: optional i64 mem_used_bytes;
    4: optional i32 num_running_queries;
    5: optional i64 mem_limit_bytes
    6: optional string mem_pool
    7: optional i64 mem_pool_mem_limit_bytes
    8: optional i64 mem_pool_mem_used_bytes
    9: optional i64 group_version
}

struct TResourceUsage {
    1: optional i32 num_running_queries
    2: optional i64 mem_limit_bytes
    3: optional i64 mem_used_bytes
    4: optional i32 cpu_used_permille

    // What the node still has to finish besides the queries counted by num_running_queries. FE uses them to tell
    // when a decommissioning compute node has nothing left to do. A node that predates them leaves them unset.
    // Loads in progress: open load channels, stream load requests being handled, transaction stream loads that
    // are neither committed nor rolled back, and routine load tasks.
    5: optional i64 num_running_loads
    // Background tasks sent by FE that have not finished: compaction, publish, schema change, vacuum and so on.
    6: optional i64 num_running_background_tasks
    // Query results that a client still has to fetch from this node: result buffers that hold data, and scan
    // contexts opened by a connector and not closed yet.
    7: optional i64 num_unfetched_query_results

    100: optional list<TResourceGroupUsage> group_usages;
}
