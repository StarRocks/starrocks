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

// This file is based on code available under the Apache license here:
//   https://github.com/apache/incubator-doris/blob/master/be/test/runtime/external_scan_context_mgr_test.cpp

// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#include "orchestration/external_scan_context_mgr.h"

#include <gtest/gtest.h>

#include <filesystem>
#include <memory>

#include "base/metrics.h"
#include "base/testutil/assert.h"
#include "common/config_exec_env_fwd.h"
#include "common/config_runtime_fwd.h"
#include "common/status.h"
#include "common/system/cpu_info.h"
#include "compute_env/compute_env.h"
#include "compute_env/result/result_queue_mgr.h"
#include "exec/exec_env.h"
#include "exec/pipeline/driver_executor_factory.h"
#include "exec/pipeline/driver_queue_factory.h"
#include "exec/pipeline/fragment_context.h"
#include "exec/pipeline/fragment_context_cancel.h"
#include "exec/pipeline/query_context.h"
#include "exec/runtime/fragment_context_manager.h"
#include "exec/runtime/query_context_manager.h"
#include "runtime/mem_tracker.h"
#include "runtime/runtime_env.h"
#include "runtime/runtime_env_test_util.h"
#include "runtime/runtime_state.h"

namespace starrocks::orchestration {

class ExternalScanContextMgrTest : public testing::Test {
public:
    ExternalScanContextMgrTest() = default;
    ~ExternalScanContextMgrTest() override = default;

protected:
    static void SetUpTestSuite() {
        static auto* metrics = new MetricRegistry("external_scan_context_mgr_global_test");
        CpuInfo::init();
        auto* runtime_env = RuntimeEnv::GetInstance();
        _previous_process_mem_tracker = runtime_env->_process_mem_tracker;
        _previous_query_pool_mem_tracker = runtime_env->_query_pool_mem_tracker;
        if (runtime_env->_process_mem_tracker == nullptr) {
            _process_mem_tracker = std::make_shared<MemTracker>(MemTrackerType::PROCESS, -1, "process");
            runtime_env->_process_mem_tracker = _process_mem_tracker;
        }
        if (runtime_env->_query_pool_mem_tracker == nullptr) {
            _query_pool_mem_tracker = std::make_shared<MemTracker>(MemTrackerType::QUERY_POOL, -1, "query_pool",
                                                                   runtime_env->process_mem_tracker());
            runtime_env->_query_pool_mem_tracker = _query_pool_mem_tracker;
        }

        runtime_env_test::set_small_thread_pool_configs();
        config::fragment_pool_thread_num_min = 1;
        config::fragment_pool_thread_num_max = 1;
        config::fragment_pool_queue_size = 64;
        config::pipeline_exec_thread_pool_thread_num = 1;
        config::pipeline_scan_thread_pool_thread_num = 1;
        config::pipeline_connector_scan_thread_num_per_cpu = 1;
        config::pipeline_max_num_drivers_per_exec_thread = 4;
        const auto spill_path = std::filesystem::absolute("./ut_dir/orchestration_spill");
        config::spill_local_storage_dir = spill_path.string() + ",medium:ssd";
        std::error_code ec;
        std::filesystem::create_directories(spill_path, ec);
        ASSERT_FALSE(ec) << ec.message();
        ASSERT_TRUE(runtime_env->init_execution_thread_pools(metrics).ok());
    }

    static void TearDownTestSuite() {
        auto* runtime_env = RuntimeEnv::GetInstance();
        runtime_env->_query_pool_mem_tracker = _previous_query_pool_mem_tracker;
        runtime_env->_process_mem_tracker = _previous_process_mem_tracker;
        _previous_query_pool_mem_tracker.reset();
        _previous_process_mem_tracker.reset();
        _query_pool_mem_tracker.reset();
        _process_mem_tracker.reset();
    }

    void SetUp() override {
        ComputeEnvOptions options;
        options.runtime_env = RuntimeEnv::GetInstance();
        options.as_cn = true;
        options.query_cache_capacity = 4 * 1024 * 1024;
        options.driver_queue_factory = pipeline::create_query_shared_driver_queue;
        options.driver_executor_factory = pipeline::create_workgroup_driver_executor;
        ASSERT_TRUE(_compute_env.init(options).ok());
        _exec_env.set_compute_env(&_compute_env);
        _exec_env._query_context_mgr = new pipeline::QueryContextManager(5);
        _exec_env._refresh_service_contexts();
    }

    void TearDown() override {
        delete _exec_env._query_context_mgr;
        _exec_env._query_context_mgr = nullptr;
        _exec_env.set_compute_env(nullptr);
        _compute_env.destroy();
    }

private:
    ExecEnv _exec_env;
    ComputeEnv _compute_env;
    static std::shared_ptr<MemTracker> _previous_process_mem_tracker;
    static std::shared_ptr<MemTracker> _previous_query_pool_mem_tracker;
    static std::shared_ptr<MemTracker> _process_mem_tracker;
    static std::shared_ptr<MemTracker> _query_pool_mem_tracker;
};

std::shared_ptr<MemTracker> ExternalScanContextMgrTest::_previous_process_mem_tracker;
std::shared_ptr<MemTracker> ExternalScanContextMgrTest::_previous_query_pool_mem_tracker;
std::shared_ptr<MemTracker> ExternalScanContextMgrTest::_process_mem_tracker;
std::shared_ptr<MemTracker> ExternalScanContextMgrTest::_query_pool_mem_tracker;

TEST_F(ExternalScanContextMgrTest, create_normal) {
    std::shared_ptr<ScanContext> context;
    ExternalScanContextMgr context_mgr(&_exec_env, nullptr);
    Status st = context_mgr.create_scan_context(&context);
    ASSERT_TRUE(st.ok());
    ASSERT_TRUE(context != nullptr);
}

TEST_F(ExternalScanContextMgrTest, get_normal) {
    std::shared_ptr<ScanContext> context;
    ExternalScanContextMgr context_mgr(&_exec_env, nullptr);
    Status st = context_mgr.create_scan_context(&context);
    ASSERT_TRUE(st.ok());
    ASSERT_TRUE(context != nullptr);

    std::string context_id = context->context_id;
    std::shared_ptr<ScanContext> result;
    st = context_mgr.get_scan_context(context_id, &result);
    ASSERT_TRUE(st.ok());
    ASSERT_TRUE(context != nullptr);
}

TEST_F(ExternalScanContextMgrTest, get_abnormal) {
    std::string context_id = "not_exist";
    std::shared_ptr<ScanContext> result;
    ExternalScanContextMgr context_mgr(&_exec_env, nullptr);
    Status st = context_mgr.get_scan_context(context_id, &result);
    ASSERT_TRUE(!st.ok());
    ASSERT_TRUE(result == nullptr);
}

TEST_F(ExternalScanContextMgrTest, clear_context) {
    std::shared_ptr<ScanContext> context;
    ExternalScanContextMgr context_mgr(&_exec_env, nullptr);
    Status st = context_mgr.create_scan_context(&context);
    ASSERT_TRUE(st.ok());
    ASSERT_TRUE(context != nullptr);

    std::string context_id = context->context_id;
    st = context_mgr.clear_scan_context(context_id);
    ASSERT_TRUE(st.ok());

    std::shared_ptr<ScanContext> result;
    st = context_mgr.get_scan_context(context_id, &result);
    ASSERT_TRUE(!st.ok());
    ASSERT_TRUE(result == nullptr);
}

TEST_F(ExternalScanContextMgrTest, num_active_contexts_counts_the_contexts_not_closed_yet) {
    ExternalScanContextMgr context_mgr(&_exec_env, nullptr);
    EXPECT_EQ(0U, context_mgr.num_active_contexts());

    std::shared_ptr<ScanContext> context1;
    std::shared_ptr<ScanContext> context2;
    ASSERT_TRUE(context_mgr.create_scan_context(&context1).ok());
    ASSERT_TRUE(context_mgr.create_scan_context(&context2).ok());
    EXPECT_EQ(2U, context_mgr.num_active_contexts());

    ASSERT_TRUE(context_mgr.clear_scan_context(context1->context_id).ok());
    EXPECT_EQ(1U, context_mgr.num_active_contexts());
    // Closing a context that is not open changes nothing.
    (void)context_mgr.clear_scan_context(context1->context_id);
    EXPECT_EQ(1U, context_mgr.num_active_contexts());

    ASSERT_TRUE(context_mgr.clear_scan_context(context2->context_id).ok());
    EXPECT_EQ(0U, context_mgr.num_active_contexts());
}

TEST_F(ExternalScanContextMgrTest, clear_scan_context_cancels_pipeline_fragment) {
    TUniqueId query_id;
    query_id.__set_hi(2026);
    query_id.__set_lo(715);
    TUniqueId fragment_id;
    fragment_id.__set_hi(2026);
    fragment_id.__set_lo(716);

    pipeline::QueryContext* query_ctx = nullptr;
    ASSIGN_OR_ASSERT_FAIL(query_ctx, _exec_env.query_context_mgr()->get_or_register(query_id));
    query_ctx->query_runtime_state().set_delivery_expire_seconds(60);
    query_ctx->query_runtime_state().set_query_expire_seconds(60);
    query_ctx->query_runtime_state().extend_delivery_lifetime();
    query_ctx->query_runtime_state().extend_query_lifetime();
    query_ctx->init_mem_tracker(RuntimeEnv::GetInstance()->query_pool_mem_tracker()->limit(),
                                RuntimeEnv::GetInstance()->query_pool_mem_tracker());

    auto fragment_ctx = std::make_shared<pipeline::FragmentContext>();
    auto* raw_fragment_ctx = fragment_ctx.get();
    fragment_ctx->set_query_id(query_id);
    fragment_ctx->set_fragment_instance_id(fragment_id);
    fragment_ctx->set_workgroup(_exec_env.workgroup_manager()->get_default_workgroup());
    fragment_ctx->set_runtime_state(std::make_unique<RuntimeState>(query_id, fragment_id, TQueryOptions(),
                                                                   TQueryGlobals(),
                                                                   &_exec_env.query_execution_services(), &_exec_env));
    ASSERT_OK(query_ctx->fragment_mgr()->register_ctx(fragment_id, std::move(fragment_ctx)));

    ExternalScanContextMgr context_mgr(&_exec_env, nullptr);
    std::shared_ptr<ScanContext> context;
    ASSERT_OK(context_mgr.create_scan_context(&context));
    context->query_id = query_id;
    context->fragment_instance_id = fragment_id;

    // clear_scan_context and the expired-context reaper share the same cancellation path
    // (_cancel_scan_context): the pipeline fragment must be cancelled, not the non-pipeline one.
    ASSERT_OK(context_mgr.clear_scan_context(context->context_id));

    ASSERT_TRUE(raw_fragment_ctx->final_status().is_cancelled());
}
} // namespace starrocks::orchestration
