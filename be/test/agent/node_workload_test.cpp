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

#include "agent/node_workload.h"

#include <google/protobuf/stubs/callback.h>
#include <gtest/gtest.h>

#include <functional>
#include <utility>

#include "agent/agent_metrics.h"
#include "agent/agent_server.h"
#include "agent/task_signatures_manager.h"
#include "base/metrics.h"
#include "base/testutil/sync_point.h"
#include "base/utility/defer_op.h"
#include "common/system/master_info.h"
#include "exec/exec_env.h"
#include "gen_cpp/AgentService_types.h"
#include "gen_cpp/Types_types.h"

namespace starrocks {

namespace {

class FunctionClosure : public google::protobuf::Closure {
public:
    explicit FunctionClosure(std::function<void()> func) : _func(std::move(func)) {}
    void Run() override {
        ++num_runs;
        _func();
    }
    int num_runs = 0;

private:
    std::function<void()> _func;
};

// Signatures that no other test of this binary registers.
constexpr int64_t kSignatureBase = 7712101000;

} // namespace

// The task signatures and NodeWorkload::instance() are process wide, so these tests compare with the counts they
// start from instead of assuming that nothing else is registered.

TEST(TaskSignaturesManagerTest, count_registered_tasks_sums_every_task_type) {
    const size_t before = count_registered_tasks();

    ASSERT_TRUE(register_task_info(TTaskType::CREATE, kSignatureBase).first);
    ASSERT_TRUE(register_task_info(TTaskType::CREATE, kSignatureBase + 1).first);
    ASSERT_TRUE(register_task_info(TTaskType::DROP, kSignatureBase).first);
    EXPECT_EQ(before + 3, count_registered_tasks());

    // A signature that is already registered is not counted twice.
    ASSERT_FALSE(register_task_info(TTaskType::DROP, kSignatureBase).first);
    EXPECT_EQ(before + 3, count_registered_tasks());

    TAgentTaskRequest alter_task;
    alter_task.__set_task_type(TTaskType::ALTER);
    alter_task.__set_signature(kSignatureBase + 2);
    batch_register_task_info({&alter_task});
    EXPECT_EQ(before + 4, count_registered_tasks());

    remove_task_info(TTaskType::CREATE, kSignatureBase);
    EXPECT_EQ(before + 3, count_registered_tasks());
    // Removing a task that is not registered changes nothing.
    remove_task_info(TTaskType::CREATE, kSignatureBase);
    EXPECT_EQ(before + 3, count_registered_tasks());

    remove_task_info(TTaskType::CREATE, kSignatureBase + 1);
    remove_task_info(TTaskType::DROP, kSignatureBase);
    remove_task_info(TTaskType::ALTER, kSignatureBase + 2);
    EXPECT_EQ(before, count_registered_tasks());
}

// A task that the agent server could not hand to its thread pool will never run, so it must not stay registered.
TEST(TaskSignaturesManagerTest, task_rejected_by_its_thread_pool_does_not_stay_registered) {
    auto* agent_server = ExecEnv::GetInstance()->agent_server();
    ASSERT_NE(nullptr, agent_server);

    // submit_tasks() refuses everything until a heartbeat has told it who the master is.
    TMasterInfo saved = get_master_info();
    TMasterInfo info = saved;
    info.network_address.__set_hostname("127.0.0.1");
    info.network_address.__set_port(1);
    ASSERT_TRUE(update_master_info(info));
    DeferOp restore([&saved]() { (void)update_master_info(saved); });
    // Otherwise the request below would be turned away before any task is registered.
    ASSERT_EQ(1, get_master_address().port);

    const int64_t signature = kSignatureBase + 20;
    TAgentTaskRequest task;
    task.__set_task_type(TTaskType::DROP_AUTO_INCREMENT_MAP);
    task.__set_signature(signature);
    task.__set_drop_auto_increment_map_req(TDropAutoIncrementMapReq());

    const size_t before = count_registered_tasks();
    TAgentResult result;
    {
        // Every thread pool reports that it has no room left.
        SyncPoint::GetInstance()->SetCallBack("ThreadPool::do_submit:1", [](void* arg) { *(int64_t*)arg = 0; });
        SyncPoint::GetInstance()->EnableProcessing();
        DeferOp defer([]() {
            SyncPoint::GetInstance()->ClearCallBack("ThreadPool::do_submit:1");
            SyncPoint::GetInstance()->DisableProcessing();
        });
        agent_server->submit_tasks(result, {task});
    }
    EXPECT_NE(TStatusCode::OK, result.status.status_code);
    EXPECT_EQ(before, count_registered_tasks());

    // The signature is free again, so FE can send the task once more.
    auto registered = count_all_tasks();
    EXPECT_TRUE(registered.count(TTaskType::DROP_AUTO_INCREMENT_MAP) == 0 ||
                registered[TTaskType::DROP_AUTO_INCREMENT_MAP].count(signature) == 0);
    remove_task_info(TTaskType::DROP_AUTO_INCREMENT_MAP, signature);
}

TEST(NodeWorkloadTest, tracked_rpc_is_counted_until_its_closure_has_run) {
    NodeWorkload workload;
    ASSERT_EQ(0, workload.num_running_background_rpcs());

    int64_t count_seen_by_done = -1;
    FunctionClosure done([&]() { count_seen_by_done = workload.num_running_background_rpcs(); });

    auto* tracked = workload.track_background_rpc(&done);
    ASSERT_NE(&done, tracked);
    // Counted from the moment it is tracked, before anything has run.
    EXPECT_EQ(1, workload.num_running_background_rpcs());
    EXPECT_EQ(0, done.num_runs);

    tracked->Run();
    EXPECT_EQ(1, done.num_runs);
    // Still counted while the original closure was running, and not anymore afterwards.
    EXPECT_EQ(1, count_seen_by_done);
    EXPECT_EQ(0, workload.num_running_background_rpcs());
}

TEST(NodeWorkloadTest, tracked_rpcs_are_counted_independently) {
    NodeWorkload workload;
    FunctionClosure done1([]() {});
    FunctionClosure done2([]() {});

    auto* tracked1 = workload.track_background_rpc(&done1);
    auto* tracked2 = workload.track_background_rpc(&done2);
    // An RPC without a closure, as unit tests call the handlers, is counted like any other.
    auto* tracked3 = workload.track_background_rpc(nullptr);
    EXPECT_EQ(3, workload.num_running_background_rpcs());

    tracked2->Run();
    EXPECT_EQ(2, workload.num_running_background_rpcs());
    EXPECT_EQ(0, done1.num_runs);
    EXPECT_EQ(1, done2.num_runs);

    tracked3->Run();
    EXPECT_EQ(1, workload.num_running_background_rpcs());

    tracked1->Run();
    EXPECT_EQ(0, workload.num_running_background_rpcs());
    EXPECT_EQ(1, done1.num_runs);
    EXPECT_EQ(1, done2.num_runs);
}

TEST(NodeWorkloadTest, background_tasks_are_registered_agent_tasks_plus_tracked_rpcs) {
    NodeWorkload workload;
    const int64_t before = workload.num_running_background_tasks();

    ASSERT_TRUE(register_task_info(TTaskType::CREATE, kSignatureBase + 10).first);
    EXPECT_EQ(before + 1, workload.num_running_background_tasks());

    auto* tracked = workload.track_background_rpc(nullptr);
    EXPECT_EQ(before + 2, workload.num_running_background_tasks());

    remove_task_info(TTaskType::CREATE, kSignatureBase + 10);
    EXPECT_EQ(before + 1, workload.num_running_background_tasks());

    // What the tasks deferred counts as well, once a source for it is installed.
    int64_t num_deferred = 2;
    NodeWorkload::Sources sources;
    sources.num_deferred_background_tasks = [&]() { return num_deferred; };
    workload.set_sources(sources);
    EXPECT_EQ(before + 3, workload.num_running_background_tasks());

    tracked->Run();
    EXPECT_EQ(before + 2, workload.num_running_background_tasks());
    num_deferred = 0;
    EXPECT_EQ(before, workload.num_running_background_tasks());
}

TEST(NodeWorkloadTest, counts_without_a_source_are_unknown_and_not_zero) {
    NodeWorkload workload;
    EXPECT_FALSE(workload.num_running_loads().has_value());
    EXPECT_FALSE(workload.num_unfetched_query_results().has_value());

    int64_t num_running_loads = 0;
    int64_t num_unfetched_query_results = 0;
    NodeWorkload::Sources sources;
    sources.num_running_loads = [&]() { return num_running_loads; };
    sources.num_unfetched_query_results = [&]() { return num_unfetched_query_results; };
    workload.set_sources(sources);

    ASSERT_TRUE(workload.num_running_loads().has_value());
    ASSERT_TRUE(workload.num_unfetched_query_results().has_value());
    EXPECT_EQ(0, *workload.num_running_loads());
    EXPECT_EQ(0, *workload.num_unfetched_query_results());

    // The sources are asked on every call.
    num_running_loads = 3;
    num_unfetched_query_results = 5;
    EXPECT_EQ(3, *workload.num_running_loads());
    EXPECT_EQ(5, *workload.num_unfetched_query_results());

    workload.clear_sources();
    EXPECT_FALSE(workload.num_running_loads().has_value());
    EXPECT_FALSE(workload.num_unfetched_query_results().has_value());
}

TEST(NodeWorkloadTest, agent_metrics_export_the_three_counts) {
    auto* workload = NodeWorkload::instance();
    workload->clear_sources();

    AgentMetrics metrics;
    MetricRegistry registry("node_workload_test");
    metrics.install(&registry);
    ASSERT_NE(nullptr, registry.get_metric("running_load_count"));
    ASSERT_NE(nullptr, registry.get_metric("running_background_task_count"));
    ASSERT_NE(nullptr, registry.get_metric("unfetched_query_result_count"));

    // Without sources the two counts that need them are reported as not available.
    registry.trigger_hook();
    EXPECT_EQ(-1, metrics.running_load_count.value());
    EXPECT_EQ(-1, metrics.unfetched_query_result_count.value());
    const int64_t background_tasks = metrics.running_background_task_count.value();
    EXPECT_EQ(workload->num_running_background_tasks(), background_tasks);

    NodeWorkload::Sources sources;
    sources.num_running_loads = []() { return 4; };
    sources.num_unfetched_query_results = []() { return 6; };
    workload->set_sources(sources);
    auto* tracked = workload->track_background_rpc(nullptr);

    registry.trigger_hook();
    EXPECT_EQ("4", registry.get_metric("running_load_count")->to_string());
    EXPECT_EQ("6", registry.get_metric("unfetched_query_result_count")->to_string());
    EXPECT_EQ(std::to_string(background_tasks + 1), registry.get_metric("running_background_task_count")->to_string());

    tracked->Run();
    workload->clear_sources();
    registry.trigger_hook();
    EXPECT_EQ(background_tasks, metrics.running_background_task_count.value());
    EXPECT_EQ(-1, metrics.running_load_count.value());
}

} // namespace starrocks
