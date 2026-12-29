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

#include "compute_env/compute_env.h"

#include <arrow/io/interfaces.h>
#include <gtest/gtest.h>

#include <filesystem>
#include <string>
#include <utility>

#include "base/metrics.h"
#include "base/testutil/assert.h"
#include "base/testutil/scoped_updater.h"
#include "base/utility/defer_op.h"
#include "common/config_exec_env_fwd.h"
#include "common/config_llm_fwd.h"
#include "compute_env/ai/ai_executor.h"
#include "compute_env/arrow_io_thread_pool.h"
#include "compute_env/data_stream/data_stream_mgr.h"
#include "compute_env/data_stream/data_stream_recvr.h"
#include "compute_env/load_path/base_load_path_mgr.h"
#include "compute_env/pipeline/driver_limiter.h"
#include "compute_env/workgroup/work_group.h"
#include "compute_env/workgroup/work_group_manager.h"
#include "exec_primitive/pipeline/primitives/driver_executor.h"
#include "exec_primitive/pipeline/primitives/driver_queue.h"
#include "runtime/descriptors.h"
#include "runtime/runtime_env.h"
#include "runtime/runtime_state.h"

namespace starrocks {

namespace {

void assert_metric_value(MetricRegistry* registry, const std::string& name, const std::string& value) {
    auto* metric = registry->get_metric(name);
    ASSERT_NE(nullptr, metric);
    ASSERT_EQ(value, metric->to_string());
}

class FakeDriverQueue final : public pipeline::DriverQueue {
public:
    FakeDriverQueue() : DriverQueue(nullptr) {}

    void close() override {}
    void put_back(const pipeline::DriverRawPtr driver) override {}
    void put_back(const std::vector<pipeline::DriverRawPtr>& drivers) override {}
    void put_back_from_executor(const pipeline::DriverRawPtr driver) override {}
    StatusOr<pipeline::DriverRawPtr> take(const bool block) override { return nullptr; }
    void cancel(pipeline::DriverRawPtr driver) override {}
    void update_statistics(const pipeline::DriverRawPtr driver) override {}
    size_t size() const override { return 0; }
    bool should_yield(const pipeline::DriverRawPtr driver, int64_t unaccounted_runtime_ns) const override {
        return false;
    }
};

class FakeDriverExecutor final : public pipeline::DriverExecutor {
public:
    explicit FakeDriverExecutor(std::string name) : DriverExecutor(std::move(name)) {}

    void submit(pipeline::DriverRawPtr driver) override {}
    void cancel(pipeline::DriverRawPtr driver) override {}
    void close() override {}
    void report_exec_state(pipeline::QueryContext* query_ctx, pipeline::FragmentContext* fragment_ctx,
                           const Status& status, bool done) override {}
    void report_audit_statistics(pipeline::QueryContext* query_ctx, pipeline::FragmentContext* fragment_ctx) override {}
    void report_audit_statistics_on_failure(pipeline::QueryContext* query_ctx,
                                            pipeline::FragmentContext* fragment_ctx) override {}
    void iterate_immutable_blocking_driver(const pipeline::ConstDriverConsumer& call) const override {}
    void bind_cpus(const CpuUtil::CpuIds& cpuids, const std::vector<CpuUtil::CpuIds>& borrowed_cpuids) override {}
};

workgroup::WorkGroupManager::DriverQueueFactory make_fake_driver_queue_factory() {
    return [](pipeline::DriverQueueMetrics*) { return std::make_unique<FakeDriverQueue>(); };
}

workgroup::DriverExecutorFactory make_fake_driver_executor_factory() {
    return [](const std::string& name, const CpuUtil::CpuIds& cpuids,
              const std::vector<CpuUtil::CpuIds>& borrowed_cpuids, uint32_t num_driver_threads,
              pipeline::PipelineExecutorMetrics* metrics, const workgroup::WorkGroupSchedulePolicy& schedule_policy)
                   -> StatusOr<std::unique_ptr<pipeline::DriverExecutor>> {
        (void)cpuids;
        (void)borrowed_cpuids;
        (void)num_driver_threads;
        (void)metrics;
        (void)schedule_policy;
        std::unique_ptr<pipeline::DriverExecutor> executor = std::make_unique<FakeDriverExecutor>(name);
        return executor;
    };
}

void init_compute_env_test_context() {
    static bool initialized = false;
    static auto* metrics = new MetricRegistry("compute_env_global_test");
    if (initialized) {
        return;
    }

    config::pipeline_exec_thread_pool_thread_num = 1;
    config::pipeline_max_num_drivers_per_exec_thread = 4;
    const auto spill_path = std::filesystem::absolute("./ut_dir/compute_env_spill");
    config::spill_local_storage_dir = spill_path.string() + ",medium:ssd";
    std::error_code ec;
    std::filesystem::create_directories(spill_path, ec);
    ASSERT_FALSE(ec) << ec.message();
    ASSERT_OK(RuntimeEnv::GetInstance()->init_execution_thread_pools(metrics));
    initialized = true;
}

ComputeEnvOptions make_compute_env_options(MetricRegistry* metrics = nullptr) {
    ComputeEnvOptions options;
    options.runtime_env = RuntimeEnv::GetInstance();
    options.metrics = metrics;
    options.as_cn = true;
    options.query_cache_capacity = 4 * 1024 * 1024;
    options.driver_queue_factory = make_fake_driver_queue_factory();
    options.driver_executor_factory = make_fake_driver_executor_factory();
    return options;
}

} // namespace

TEST(ComputeEnvTest, DriverLimiterLifecycle) {
    init_compute_env_test_context();
    ComputeEnv env;

    ASSERT_OK(env.init(make_compute_env_options()));
    ASSERT_NE(env.driver_limiter(), nullptr);
    ASSERT_NE(env.pipeline_timer(), nullptr);
    ASSERT_NE(env.stream_mgr(), nullptr);
    ASSERT_NE(env.result_mgr(), nullptr);
    ASSERT_NE(env.result_queue_mgr(), nullptr);
    ASSERT_NE(env.load_path_mgr(), nullptr);
    ASSERT_NE(env.workgroup_manager(), nullptr);
    ASSERT_NE(env.cache_mgr(), nullptr);
    ASSERT_NE(env.spill_dir_mgr(), nullptr);
    ASSERT_NE(env.global_spill_manager(), nullptr);

    auto token_or = env.driver_limiter()->try_acquire(3);
    ASSERT_TRUE(token_or.ok()) << token_or.status();
    auto token = std::move(token_or).value();
    EXPECT_EQ(env.driver_limiter()->num_total_drivers(), 3);

    auto overloaded_token_or = env.driver_limiter()->try_acquire(2);
    ASSERT_FALSE(overloaded_token_or.ok());
    EXPECT_EQ(overloaded_token_or.status().code(), TStatusCode::TOO_MANY_TASKS);
    EXPECT_EQ(env.driver_limiter()->num_total_drivers(), 3);

    token.reset();
    EXPECT_EQ(env.driver_limiter()->num_total_drivers(), 0);

    env.destroy();
    EXPECT_EQ(env.driver_limiter(), nullptr);
    EXPECT_EQ(env.pipeline_timer(), nullptr);
    EXPECT_EQ(env.stream_mgr(), nullptr);
    EXPECT_EQ(env.result_mgr(), nullptr);
    EXPECT_EQ(env.result_queue_mgr(), nullptr);
    EXPECT_EQ(env.load_path_mgr(), nullptr);
    EXPECT_EQ(env.workgroup_manager(), nullptr);
    EXPECT_EQ(env.cache_mgr(), nullptr);
    EXPECT_EQ(env.spill_dir_mgr(), nullptr);
    EXPECT_EQ(env.global_spill_manager(), nullptr);
}

TEST(ComputeEnvTest, DriverLimiterOwnsPipeDriversMetric) {
    MetricRegistry registry("test_registry");
    {
        pipeline::DriverLimiter driver_limiter(4);
        driver_limiter.init(&registry);

        auto token_or = driver_limiter.try_acquire(3);
        ASSERT_TRUE(token_or.ok()) << token_or.status();
        auto token = std::move(token_or).value();

        registry.trigger_hook();
        assert_metric_value(&registry, "pipe_drivers", "3");

        token.reset();
        registry.trigger_hook();
        assert_metric_value(&registry, "pipe_drivers", "0");

        auto next_token_or = driver_limiter.try_acquire(2);
        ASSERT_TRUE(next_token_or.ok()) << next_token_or.status();
        auto next_token = std::move(next_token_or).value();
        registry.trigger_hook();
        assert_metric_value(&registry, "pipe_drivers", "2");
    }
    registry.trigger_hook();
    ASSERT_EQ(nullptr, registry.get_metric("pipe_drivers"));
}

TEST(ComputeEnvTest, ComputeEnvInstallsDriverLimiterMetric) {
    init_compute_env_test_context();
    MetricRegistry registry("test_registry");
    ComputeEnv env;

    ASSERT_OK(env.init(make_compute_env_options(&registry)));
    auto token_or = env.driver_limiter()->try_acquire(2);
    ASSERT_TRUE(token_or.ok()) << token_or.status();
    auto token = std::move(token_or).value();

    registry.trigger_hook();
    assert_metric_value(&registry, "pipe_drivers", "2");

    token.reset();
    env.destroy();
}

TEST(ComputeEnvTest, ComputeEnvInstallsQueryCacheMetrics) {
    init_compute_env_test_context();
    MetricRegistry registry("test_registry");
    ComputeEnv env;

    ASSERT_OK(env.init(make_compute_env_options(&registry)));
    registry.trigger_hook();
    assert_metric_value(&registry, "query_cache_capacity", "4194304");
    assert_metric_value(&registry, "query_cache_lookup_count", "0");

    env.destroy();
    ASSERT_EQ(nullptr, registry.get_metric("query_cache_capacity"));
}

TEST(ComputeEnvTest, LoadPathLifecycle) {
    init_compute_env_test_context();
    ComputeEnv env;
    EXPECT_EQ(env.load_path_mgr(), nullptr);

    ASSERT_OK(env.init(make_compute_env_options()));
    ASSERT_NE(env.load_path_mgr(), nullptr);

    std::string prefix;
    EXPECT_FALSE(env.load_path_mgr()->allocate_dir("db", "label", &prefix).ok());

    env.destroy();
    EXPECT_EQ(env.load_path_mgr(), nullptr);
}

TEST(ComputeEnvTest, InitializesAIRuntimeFromConfigGlobals) {
    init_compute_env_test_context();
    SCOPED_UPDATE(int64_t, config::ai_function_request_timeout_ms, 1234);
    SCOPED_UPDATE(int64_t, config::ai_function_connect_timeout_ms, 2345);
    SCOPED_UPDATE(int64_t, config::ai_function_max_response_bytes, 3456);
    SCOPED_UPDATE(int64_t, config::ai_function_max_input_file_bytes, 4567);
    SCOPED_UPDATE(int32_t, config::ai_function_worker_thread_num, 2);
    SCOPED_UPDATE(int32_t, config::ai_function_sub_chunk_size, 8);
    SCOPED_UPDATE(int32_t, config::ai_function_max_retries, 4);
    SCOPED_UPDATE(int32_t, config::ai_function_max_retries_on_throttle, 6);
    SCOPED_UPDATE(int32_t, config::ai_function_rate_limit_qps_chat, 17);
    SCOPED_UPDATE(int32_t, config::ai_function_rate_limit_qps_embedding, 23);
    SCOPED_UPDATE(int32_t, config::ai_function_max_inflight, 19);
    const std::string saved_on_error = config::ai_function_on_error.value();
    config::ai_function_on_error = "fail";
    DeferOp restore_on_error([&] { config::ai_function_on_error = saved_on_error; });

    ComputeEnv env;
    ASSERT_OK(env.init(make_compute_env_options()));
    ASSERT_NE(nullptr, env.ai_executor());

    const AIRuntimeConfig snapshot = env.ai_executor()->config_snapshot();
    EXPECT_EQ(1234, snapshot.request_timeout_ms);
    EXPECT_EQ(2345, snapshot.connect_timeout_ms);
    EXPECT_EQ(3456, snapshot.max_response_bytes);
    EXPECT_EQ(4567, snapshot.max_input_file_bytes);
    EXPECT_EQ(2, snapshot.worker_thread_num);
    EXPECT_EQ(8, snapshot.sub_chunk_size);
    EXPECT_EQ(4, snapshot.max_retries);
    EXPECT_EQ(6, snapshot.max_retries_on_throttle);
    EXPECT_EQ("fail", snapshot.on_error);
    EXPECT_EQ(17, snapshot.rate_limit_qps_chat);
    EXPECT_EQ(23, snapshot.rate_limit_qps_embedding);
    EXPECT_EQ(19, snapshot.max_inflight);

    env.destroy();
}

TEST(ComputeEnvTest, RejectsInvalidAIConfigWithoutPartialInitialization) {
    init_compute_env_test_context();
    SCOPED_UPDATE(int32_t, config::ai_function_max_inflight, 0);
    ComputeEnv env;

    const Status status = env.init(make_compute_env_options());

    EXPECT_TRUE(status.is_invalid_argument()) << status;
    EXPECT_EQ(nullptr, env.ai_executor());
    EXPECT_EQ(nullptr, env.driver_limiter());
    EXPECT_EQ(nullptr, env.pipeline_timer());
    EXPECT_EQ(nullptr, env.workgroup_manager());
    env.destroy();
}

TEST(ComputeEnvTest, AppliesArrowIOThreadPoolSizeAtInit) {
    init_compute_env_test_context();
    const int default_capacity = arrow_io_thread_pool_default_capacity();
    DeferOp restore_pool([] { ASSERT_OK(apply_arrow_io_thread_pool_size(0)); });
    SCOPED_UPDATE(int32_t, config::arrow_io_thread_pool_size, default_capacity + 5);

    ComputeEnv env;
    ASSERT_OK(env.init(make_compute_env_options()));
    EXPECT_EQ(default_capacity + 5, arrow::io::GetIOThreadPoolCapacity());
    env.destroy();
}

TEST(ComputeEnvTest, KeepsArrowIOThreadPoolSizeOnInvalidConfig) {
    init_compute_env_test_context();
    const int capacity = arrow::io::GetIOThreadPoolCapacity();
    SCOPED_UPDATE(int32_t, config::arrow_io_thread_pool_size, kMaxArrowIOThreadPoolSize + 1);

    // A bad value is logged and ignored, it does not fail the node's startup.
    ComputeEnv env;
    ASSERT_OK(env.init(make_compute_env_options()));
    EXPECT_EQ(capacity, arrow::io::GetIOThreadPoolCapacity());
    env.destroy();
}

TEST(ComputeEnvTest, StopsBeforeDestroyingOwnedAIExecutor) {
    init_compute_env_test_context();
    ComputeEnv env;
    ASSERT_OK(env.init(make_compute_env_options()));
    AIExecutor* const executor = env.ai_executor();
    ASSERT_NE(nullptr, executor);

    env.stop();

    EXPECT_EQ(executor, env.ai_executor());
    EXPECT_TRUE(executor->update_sub_chunk_size(32).is_shutdown());
    env.stop();
    EXPECT_EQ(executor, env.ai_executor());

    env.destroy();
    EXPECT_EQ(nullptr, env.ai_executor());
}

// A fragment that failed during shutdown may leave its receiver registered in the DataStreamMgr. The receiver keeps the
// query's MemTracker, whose parent is the MemTracker of the workgroup, so it has to be released before the workgroup:
// it was released after, which is a heap-use-after-free in ~MemTracker under ASAN.
TEST(ComputeEnvTest, DestroysLeakedReceiverBeforeItsWorkgroup) {
    init_compute_env_test_context();
    ComputeEnv env;
    ASSERT_OK(env.init(make_compute_env_options()));

    TUniqueId query_id;
    query_id.hi = 1;
    query_id.lo = 2;
    TUniqueId instance_id;
    instance_id.hi = 1;
    instance_id.lo = 3;
    std::weak_ptr<DataStreamRecvr> leaked_recvr;
    {
        auto workgroup = env.workgroup_manager()->get_default_workgroup();
        ASSERT_NE(nullptr, workgroup);
        auto query_mem_tracker =
                std::make_shared<MemTracker>(MemTrackerType::QUERY, -1, "leaked_query", workgroup->mem_tracker());
        RuntimeState runtime_state(query_id, instance_id, TQueryOptions(), TQueryGlobals(), nullptr);
        runtime_state.init_mem_trackers(query_mem_tracker);
        env.stream_mgr()->prepare_pass_through_chunk_buffer(query_id, nullptr);
        leaked_recvr = env.stream_mgr()->create_recvr(
                &runtime_state, RecordDescriptor(), instance_id, /*dest_node_id*/ 1, /*num_senders*/ 1,
                /*buffer_size*/ 1024, /*is_merging*/ false, std::make_shared<QueryStatisticsRecvr>(),
                /*is_pipeline*/ true, /*degree_of_parallelism*/ 1, /*keep_order*/ false);
    }
    ASSERT_FALSE(leaked_recvr.expired());

    env.stop();
    env.destroy();
    EXPECT_TRUE(leaked_recvr.expired());
}

} // namespace starrocks
