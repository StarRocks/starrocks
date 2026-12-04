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
//   https://github.com/apache/incubator-doris/blob/master/be/test/http/stream_load_test.cpp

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

#include "http/action/stream_load.h"

#include <event2/buffer.h>
#include <event2/http.h>
#include <event2/http_struct.h>
#include <gtest/gtest.h>
#include <rapidjson/document.h>

#include <cstring>
#include <string>
#include <utility>
#include <vector>

#include "base/concurrency/concurrent_limiter.h"
#include "base/metrics.h"
#include "base/testutil/assert.h"
#include "base/testutil/sync_point.h"
#include "base/time/monotime.h"
#include "base/utility/defer_op.h"
#include "common/config_ingest_fwd.h"
#include "common/config_storage_fwd.h"
#include "common/process_exit.h"
#include "common/status.h"
#include "common/system/cpu_info.h"
#include "common/thread/threadpool.h"
#include "common/util/bthreads/executor.h"
#include "compute_env/compute_env.h"
#include "compute_env/load/http_load_params.h"
#include "compute_env/load/stream_load_context.h"
#include "compute_env/load/stream_load_pipe.h"
#include "data_workflows/load/batch_write/batch_write_mgr.h"
#include "data_workflows/load/stream_load/stream_load_executor.h"
#include "exec/exec_env.h"
#include "exec/pipeline/driver_executor_factory.h"
#include "exec/pipeline/driver_queue_factory.h"
#include "gen_cpp/FrontendService_types.h"
#include "gen_cpp/HeartbeatService_types.h"
#include "orchestration/stream_load_orchestrator.h"
#include "platform/http/http_channel.h"
#include "platform/http/http_request.h"
#include "platform/platform_env.h"
#include "runtime/byte_buffer.h"
#include "runtime/mem_tracker.h"
#include "runtime/runtime_env.h"
#include "simdjson.h"

class mg_connection;

namespace starrocks {

extern void (*s_injected_send_reply)(HttpRequest*, HttpStatus, std::string_view);
extern std::atomic<bool> k_starrocks_exit;

namespace {
static std::string k_response_str;
static void inject_send_reply(HttpRequest* request, HttpStatus status, std::string_view content) {
    k_response_str = content;
}

static Status init_platform_env_for_stream_load_test(MetricRegistry* metrics, bool* owns_platform_env) {
    auto* platform_env = PlatformEnv::GetInstance();
    if (platform_env->brpc_stub_cache() != nullptr) {
        return Status::OK();
    }

    PlatformEnvOptions options;
    options.metrics = metrics;
    options.store_paths.emplace_back(config::storage_root_path);
    Status status = platform_env->init(std::move(options));
    if (!status.ok()) {
        platform_env->destroy();
        platform_env->reset_store_paths_for_test();
        return status;
    }
    *owns_platform_env = true;
    return Status::OK();
}

static ComputeEnvOptions make_stream_load_compute_env_options(MetricRegistry* metrics) {
    ComputeEnvOptions options;
    options.runtime_env = RuntimeEnv::GetInstance();
    options.metrics = metrics;
    options.store_paths = PlatformEnv::GetInstance()->store_path_registry()->store_path_roots();
    options.as_cn = true;
    options.query_cache_capacity = 4 * 1024 * 1024;
    options.driver_queue_factory = pipeline::create_query_shared_driver_queue;
    options.driver_executor_factory = pipeline::create_workgroup_driver_executor;
    return options;
}
} // namespace

extern TLoadTxnBeginResult k_stream_load_begin_result;
extern TLoadTxnCommitResult k_stream_load_commit_result;
extern TLoadTxnRollbackResult k_stream_load_rollback_result;
extern TStreamLoadPutResult k_stream_load_put_result;

class StreamLoadActionTest : public testing::Test {
public:
    StreamLoadActionTest() = default;
    ~StreamLoadActionTest() override = default;
    static void SetUpTestSuite() { s_injected_send_reply = inject_send_reply; }
    static void TearDownTestSuite() { s_injected_send_reply = nullptr; }

    void SetUp() override {
        k_stream_load_begin_result = TLoadTxnBeginResult();
        k_stream_load_commit_result = TLoadTxnCommitResult();
        k_stream_load_rollback_result = TLoadTxnRollbackResult();
        k_stream_load_put_result = TStreamLoadPutResult();
        k_response_str = "";
        config::streaming_load_max_mb = 1;

        ASSERT_OK(init_platform_env_for_stream_load_test(&_metrics, &_owns_platform_env));
        ASSERT_OK(_compute_env.init(make_stream_load_compute_env_options(&_metrics)));
        _env.set_compute_env(&_compute_env);
        _stream_load_executor = std::make_unique<StreamLoadExecutor>();
        _env._refresh_service_contexts();
        ASSERT_NE(nullptr, _env.load_stream_mgr());
        ASSERT_NE(nullptr, _env.stream_context_mgr());

        std::unique_ptr<ThreadPool> batch_write_thread_pool;
        ASSERT_OK(ThreadPoolBuilder("StreamLoadActionTest")
                          .set_min_threads(0)
                          .set_max_threads(1)
                          .set_max_queue_size(16)
                          .set_idle_timeout(MonoDelta::FromMilliseconds(10000))
                          .build(&batch_write_thread_pool));
        auto batch_write_executor =
                std::make_unique<bthreads::ThreadPoolExecutor>(batch_write_thread_pool.release(), kTakesOwnership);
        _batch_write_mgr = std::make_unique<BatchWriteMgr>(_env.load_stream_mgr(), std::move(batch_write_executor));
        ASSERT_OK(_batch_write_mgr->init());

        _evhttp_req = evhttp_request_new(nullptr, nullptr);
        _evhttp_req->remote_host = nullptr;
        _limiter.reset(new ConcurrentLimiter(1000));
    }
    void TearDown() override {
        _batch_write_mgr.reset();
        _stream_load_executor.reset();
        _env.set_compute_env(nullptr);
        _compute_env.destroy();
        if (_owns_platform_env) {
            PlatformEnv::GetInstance()->destroy();
            PlatformEnv::GetInstance()->reset_store_paths_for_test();
            _owns_platform_env = false;
        }

        if (_evhttp_req != nullptr) {
            evhttp_request_free(_evhttp_req);
        }
    }

    // One partial_update_mode header probe. `partial_update` / `format` are the sibling headers the
    // parser consults for the auto token; nullptr leaves the header out of the request.
    struct PartialUpdateModeCase {
        const char* mode;
        const char* partial_update;
        const char* format;
        bool expect_ok;
        bool expect_mode_set;
        TPartialUpdateMode::type expect_mode;
        bool expect_flexible;
        // Substring of the failure message, only when !expect_ok.
        const char* expect_message;
    };
    void run_partial_update_mode_case(const PartialUpdateModeCase& tc);
    // Makes the mocked FE return a plan whose table sink is marked flexible, as a flexible-aware FE does.
    static void mark_plan_flexible(TStreamLoadPutResult* result) {
        auto& sink = result->params.fragment.output_sink.olap_table_sink;
        sink.__set_flexible_partial_update(true);
        result->params.fragment.output_sink.__isset.olap_table_sink = true;
        result->params.fragment.__isset.output_sink = true;
        result->params.__isset.fragment = true;
        result->__isset.params = true;
    }

private:
    ExecEnv _env;
    ComputeEnv _compute_env;
    orchestration::StreamLoadOrchestrator _stream_load_orchestrator{&_env, nullptr};
    evhttp_request* _evhttp_req = nullptr;
    std::unique_ptr<ConcurrentLimiter> _limiter;
    std::unique_ptr<StreamLoadExecutor> _stream_load_executor;
    std::unique_ptr<BatchWriteMgr> _batch_write_mgr;
    MetricRegistry _metrics{"stream_load_action_test"};
    bool _owns_platform_env = false;
};

void StreamLoadActionTest::run_partial_update_mode_case(const PartialUpdateModeCase& tc) {
    k_response_str = "";
    k_stream_load_put_result = TStreamLoadPutResult();
    if (tc.expect_flexible) {
        mark_plan_flexible(&k_stream_load_put_result);
    }
    StreamLoadAction action(&_env, &_stream_load_orchestrator, _stream_load_executor.get(), _limiter.get(),
                            _batch_write_mgr.get());
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("StreamLoadAction::_process_put::rpc_timeout");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    // Fires right before the plan request goes to FE, i.e. only after every header was accepted.
    bool captured = false;
    TStreamLoadPutRequest put_request;
    SyncPoint::GetInstance()->SetCallBack("StreamLoadAction::_process_put::rpc_timeout", [&](void* arg) {
        put_request = *static_cast<TStreamLoadPutRequest*>(arg);
        captured = true;
    });

    HttpRequest request(_evhttp_req);
    request._params.emplace(HTTP_DB_KEY, "db");
    request._params.emplace(HTTP_TABLE_KEY, "tbl");
    request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
    request._headers.emplace(HttpHeaders::CONTENT_LENGTH, "0");
    request._headers.emplace(HTTP_PARTIAL_UPDATE_MODE, tc.mode);
    if (tc.partial_update != nullptr) {
        request._headers.emplace(HTTP_PARTIAL_UPDATE, tc.partial_update);
    }
    if (tc.format != nullptr) {
        request._headers.emplace(HTTP_FORMAT_KEY, tc.format);
    }
    request.set_handler(&action);

    if (!tc.expect_ok) {
        ASSERT_EQ(-1, action.on_header(&request)) << tc.mode;
        // Rejected while parsing headers, before the plan request was built.
        ASSERT_FALSE(captured) << tc.mode;
        rapidjson::Document doc;
        doc.Parse(k_response_str.c_str());
        ASSERT_STREQ("Fail", doc["Status"].GetString()) << tc.mode;
        ASSERT_NE(nullptr, std::strstr(doc["Message"].GetString(), tc.expect_message))
                << tc.mode << " -> " << doc["Message"].GetString();
        return;
    }

    ASSERT_EQ(0, action.on_header(&request)) << tc.mode << " -> " << k_response_str;
    action.handle(&request);
    ASSERT_TRUE(captured) << tc.mode;
    EXPECT_EQ(tc.expect_mode_set, put_request.__isset.partial_update_mode) << tc.mode;
    if (tc.expect_mode_set) {
        EXPECT_EQ(tc.expect_mode, put_request.partial_update_mode) << tc.mode;
    }
    EXPECT_EQ(tc.expect_flexible, put_request.__isset.flexible_partial_update) << tc.mode;
    if (tc.expect_flexible) {
        EXPECT_TRUE(put_request.flexible_partial_update) << tc.mode;
    }
}

TEST_F(StreamLoadActionTest, no_auth) {
    StreamLoadAction action(&_env, &_stream_load_orchestrator, _stream_load_executor.get(), _limiter.get(),
                            _batch_write_mgr.get());

    HttpRequest request(_evhttp_req);
    request.set_handler(&action);
    action.on_header(&request);
    action.handle(&request);

    rapidjson::Document doc;
    doc.Parse(k_response_str.c_str());
    ASSERT_STREQ("Fail", doc["Status"].GetString());
}

#if 0
TEST_F(StreamLoadActionTest, no_content_length) {
    StreamLoadAction action(&_env, &_stream_load_orchestrator, _stream_load_executor.get(), _limiter.get(), _batch_write_mgr.get());

    HttpRequest request(_evhttp_req);
    request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
    request.set_handler(&action);
    action.on_header(&request);
    action.handle(&request);

    rapidjson::Document doc;
    doc.Parse(k_response_str.c_str());
    ASSERT_STREQ("Fail", doc["Status"].GetString());
}

TEST_F(StreamLoadActionTest, unknown_encoding) {
    StreamLoadAction action(&_env, &_stream_load_orchestrator, _stream_load_executor.get(), _limiter.get(), _batch_write_mgr.get());

    HttpRequest request(_evhttp_req);
    request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
    request._headers.emplace(HttpHeaders::TRANSFER_ENCODING, "chunked111");
    request.set_handler(&action);
    action.on_header(&request);
    action.handle(&request);

    rapidjson::Document doc;
    doc.Parse(k_response_str.c_str());
    ASSERT_STREQ("Fail", doc["Status"].GetString());
}
#endif

TEST_F(StreamLoadActionTest, normal) {
    StreamLoadAction action(&_env, &_stream_load_orchestrator, _stream_load_executor.get(), _limiter.get(),
                            _batch_write_mgr.get());

    HttpRequest request(_evhttp_req);
    request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
    request._headers.emplace(HttpHeaders::CONTENT_LENGTH, "0");
    request.set_handler(&action);
    action.on_header(&request);
    action.handle(&request);

    rapidjson::Document doc;
    doc.Parse(k_response_str.c_str());
    ASSERT_STREQ("Success", doc["Status"].GetString());
    auto* val = evhttp_find_header(evhttp_request_get_output_headers(_evhttp_req), "Content-Type");
    ASSERT_NE(val, nullptr);
    ASSERT_STREQ("application/json", val);
}

TEST_F(StreamLoadActionTest, process_exit_abort_stream_load) {
    StreamLoadAction action(&_env, &_stream_load_orchestrator, _stream_load_executor.get(), _limiter.get(),
                            _batch_write_mgr.get());

    HttpRequest request(_evhttp_req);
    request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
    request._headers.emplace(HttpHeaders::CONTENT_LENGTH, "0");
    request.set_handler(&action);

    // set process exit in progress flag
    k_starrocks_exit.store(true);

    action.on_header(&request);
    action.handle(&request);

    rapidjson::Document doc;
    doc.Parse(k_response_str.c_str());

    // {
    //   "TxnId": -1,
    //   "Status": "Fail",
    //   "Message", "Service is shutting down, please retry later!",
    //   ...
    // }
    ASSERT_STREQ("Fail", doc["Status"].GetString()) << k_response_str;
    ASSERT_EQ(-1, doc["TxnId"].GetInt());
    ASSERT_STREQ("Service is shutting down, please retry later!", doc["Message"].GetString());

    // restore the flags
    k_starrocks_exit.store(false);
}

TEST_F(StreamLoadActionTest, put_fail) {
    StreamLoadAction action(&_env, &_stream_load_orchestrator, _stream_load_executor.get(), _limiter.get(),
                            _batch_write_mgr.get());

    HttpRequest request(_evhttp_req);

    request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
    request._headers.emplace(HttpHeaders::CONTENT_LENGTH, "16");
    Status status = Status::InternalError("TestFail");
    status.to_thrift(&k_stream_load_put_result.status);
    request.set_handler(&action);
    action.on_header(&request);
    action.handle(&request);

    rapidjson::Document doc;
    doc.Parse(k_response_str.c_str());
    ASSERT_STREQ("Fail", doc["Status"].GetString());
}

TEST_F(StreamLoadActionTest, commit_fail) {
    StreamLoadAction action(&_env, &_stream_load_orchestrator, _stream_load_executor.get(), _limiter.get(),
                            _batch_write_mgr.get());

    HttpRequest request(_evhttp_req);
    request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
    request._headers.emplace(HttpHeaders::CONTENT_LENGTH, "16");
    Status status = Status::InternalError("TestFail");
    status.to_thrift(&k_stream_load_commit_result.status);
    request.set_handler(&action);
    action.on_header(&request);
    action.handle(&request);

    rapidjson::Document doc;
    doc.Parse(k_response_str.c_str());
    ASSERT_STREQ("Fail", doc["Status"].GetString());
}

TEST_F(StreamLoadActionTest, commit_try) {
    StreamLoadAction action(&_env, &_stream_load_orchestrator, _stream_load_executor.get(), _limiter.get(),
                            _batch_write_mgr.get());

    HttpRequest request(_evhttp_req);
    request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
    request._headers.emplace(HttpHeaders::CONTENT_LENGTH, "16");
    Status status = Status::ServiceUnavailable("service_unavailable");
    status.to_thrift(&k_stream_load_commit_result.status);
    request.set_handler(&action);
    action.on_header(&request);
    action.handle(&request);

    rapidjson::Document doc;
    doc.Parse(k_response_str.c_str());
    ASSERT_STREQ("Fail", doc["Status"].GetString());
}

TEST_F(StreamLoadActionTest, begin_fail) {
    StreamLoadAction action(&_env, &_stream_load_orchestrator, _stream_load_executor.get(), _limiter.get(),
                            _batch_write_mgr.get());

    HttpRequest request(_evhttp_req);
    request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
    request._headers.emplace(HttpHeaders::CONTENT_LENGTH, "16");
    Status status = Status::InternalError("TestFail");
    status.to_thrift(&k_stream_load_begin_result.status);
    request.set_handler(&action);
    action.on_header(&request);
    action.handle(&request);

    rapidjson::Document doc;
    doc.Parse(k_response_str.c_str());
    ASSERT_STREQ("Fail", doc["Status"].GetString());
}

#if 0
TEST_F(StreamLoadActionTest, receive_failed) {
    StreamLoadAction action(&_env, &_stream_load_orchestrator, _stream_load_executor.get(), _limiter.get(), _batch_write_mgr.get());

    HttpRequest request(_evhttp_req);
    request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
    request._headers.emplace(HttpHeaders::TRANSFER_ENCODING, "chunked");
    request.set_handler(&action);
    action.on_header(&request);
    action.handle(&request);

    rapidjson::Document doc;
    doc.Parse(k_response_str.c_str());
    ASSERT_STREQ("Fail", doc["Status"].GetString());
}
#endif

TEST_F(StreamLoadActionTest, plan_fail) {
    SyncPoint::GetInstance()->EnableProcessing();
    SyncPoint::GetInstance()->SetCallBack("StreamLoadExecutor::execute_plan_fragment:1",
                                          [](void* arg) { *((Status*)arg) = Status::InternalError("TestFail"); });

    StreamLoadAction action(&_env, &_stream_load_orchestrator, _stream_load_executor.get(), _limiter.get(),
                            _batch_write_mgr.get());

    HttpRequest request(_evhttp_req);
    request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
    request._headers.emplace(HttpHeaders::CONTENT_LENGTH, "16");

    request.set_handler(&action);
    action.on_header(&request);
    action.handle(&request);

    rapidjson::Document doc;
    doc.Parse(k_response_str.c_str());
    ASSERT_STREQ("Fail", doc["Status"].GetString());

    SyncPoint::GetInstance()->ClearCallBack("StreamLoadExecutor::execute_plan_fragment:1");
    SyncPoint::GetInstance()->DisableProcessing();
}

TEST_F(StreamLoadActionTest, huge_malloc) {
    StreamLoadAction action(&_env, &_stream_load_orchestrator, _stream_load_executor.get(), _limiter.get(),
                            _batch_write_mgr.get());
    auto ctx = new StreamLoadContext(_env.load_stream_mgr());
    ctx->ref();
    ctx->body_sink = std::make_shared<StreamLoadPipe>();
    HttpRequest request(_evhttp_req);
    std::string content = "abc";

    auto evb = request.get_evhttp_request()->input_buffer;

    request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
    request._headers.emplace(HttpHeaders::CONTENT_LENGTH, "16");
    request._headers.emplace(HTTP_DB_KEY, "db");
    request._headers.emplace(HTTP_LABEL_KEY, "123");
    request._headers.emplace(HTTP_COLUMN_SEPARATOR, "|");
    request.set_handler(&action);
    request.set_handler_ctx(ctx);

    evbuffer_add(evb, content.data(), content.size());
    SyncPoint::GetInstance()->EnableProcessing();
    SyncPoint::GetInstance()->SetCallBack("ByteBuffer::allocate_with_tracker",
                                          [](void* arg) { *((Status*)arg) = Status::MemoryLimitExceeded("TestFail"); });
    ctx->status = Status::OK();
    action.on_chunk_data(&request);
    ASSERT_TRUE(ctx->status.is_mem_limit_exceeded());
    SyncPoint::GetInstance()->ClearCallBack("ByteBuffer::allocate_with_tracker");
    SyncPoint::GetInstance()->DisableProcessing();
    ctx->status = Status::OK();
    action.on_chunk_data(&request);
    ASSERT_TRUE(ctx->status.ok());

    evbuffer_add(evb, content.data(), content.size());
    SyncPoint::GetInstance()->EnableProcessing();
    SyncPoint::GetInstance()->SetCallBack("ByteBuffer::allocate_with_tracker",
                                          [](void* arg) { *((Status*)arg) = Status::MemoryLimitExceeded("TestFail"); });
    ctx->buffer = ByteBufferPtr(new ByteBuffer(1));
    ctx->status = Status::OK();
    action.on_chunk_data(&request);
    ASSERT_TRUE(ctx->status.is_mem_limit_exceeded());
    ctx->buffer = nullptr;
    SyncPoint::GetInstance()->ClearCallBack("ByteBuffer::allocate_with_tracker");
    SyncPoint::GetInstance()->DisableProcessing();
    ctx->buffer = ByteBufferPtr(new ByteBuffer(1));
    ctx->status = Status::OK();
    action.on_chunk_data(&request);
    ASSERT_TRUE(ctx->status.ok());
    ctx->buffer = nullptr;

    evbuffer_add(evb, content.data(), content.size());
    auto old_format = ctx->format;
    SyncPoint::GetInstance()->EnableProcessing();
    SyncPoint::GetInstance()->SetCallBack("ByteBuffer::allocate_with_tracker",
                                          [](void* arg) { *((Status*)arg) = Status::MemoryLimitExceeded("TestFail"); });
    ctx->format = TFileFormatType::FORMAT_JSON;
    ctx->buffer = ByteBufferPtr(new ByteBuffer(1));
    ctx->status = Status::OK();
    action.on_chunk_data(&request);
    ASSERT_TRUE(ctx->status.is_mem_limit_exceeded());
    ctx->buffer = nullptr;
    SyncPoint::GetInstance()->ClearCallBack("ByteBuffer::allocate_with_tracker");
    SyncPoint::GetInstance()->DisableProcessing();
    ctx->format = TFileFormatType::FORMAT_JSON;
    ctx->buffer = ByteBufferPtr(new ByteBuffer(1));
    ctx->status = Status::OK();
    action.on_chunk_data(&request);
    ASSERT_TRUE(ctx->status.ok());
    ctx->buffer = nullptr;
    ctx->format = old_format;

    request.set_handler_ctx(nullptr);
    request.set_handler(nullptr);
    if (ctx->unref()) {
        delete ctx;
    }
}

TEST_F(StreamLoadActionTest, batch_write_csv) {
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("BatchWriteMgr::append_data::cb");
        SyncPoint::GetInstance()->ClearCallBack("BatchWriteMgr::append_data::success");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    StreamLoadAction action(&_env, &_stream_load_orchestrator, _stream_load_executor.get(), _limiter.get(),
                            _batch_write_mgr.get());
    HttpRequest request(_evhttp_req);

    request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
    request._params.emplace(HTTP_DB_KEY, "db");
    request._params.emplace(HTTP_TABLE_KEY, "tbl");
    request._headers.emplace(HTTP_LABEL_KEY, "batch_write_csv");
    request._headers.emplace(HTTP_ENABLE_MERGE_COMMIT, "true");
    request._headers.emplace(HTTP_MERGE_COMMIT_INTERVAL_MS, "1000");
    request._headers.emplace(HTTP_MERGE_COMMIT_ASYNC, "true");

    std::string content = "a|b|c|d";
    auto evb = request.get_evhttp_request()->input_buffer;
    request._headers.emplace(HTTP_FORMAT_KEY, "csv");
    request._headers.emplace(HTTP_COLUMN_SEPARATOR, "|");
    request._headers.emplace(HttpHeaders::CONTENT_LENGTH, std::to_string(content.length()));
    request.set_handler(&action);

    ASSERT_EQ(0, action.on_header(&request));
    StreamLoadContext* ctx = static_cast<StreamLoadContext*>(request._handler_ctx);
    ASSERT_NE(nullptr, ctx);
    ASSERT_TRUE(ctx->status.ok());
    ASSERT_TRUE(ctx->enable_batch_write);
    ASSERT_EQ(nullptr, ctx->buffer);

    evbuffer_add(evb, content.data(), content.size());
    ctx->status = Status::OK();
    action.on_chunk_data(&request);
    ASSERT_TRUE(ctx->status.ok());
    ASSERT_NE(nullptr, ctx->buffer);
    ASSERT_EQ(content.length(), ctx->buffer->limit);
    ASSERT_EQ(0, ctx->buffer->padding);
    ASSERT_EQ(content.length(), ctx->buffer->pos);

    SyncPoint::GetInstance()->SetCallBack("BatchWriteMgr::append_data::cb",
                                          [&](void* arg) { EXPECT_EQ(ctx, *(StreamLoadContext**)arg); });
    SyncPoint::GetInstance()->SetCallBack("BatchWriteMgr::append_data::success",
                                          [](void* arg) { *(Status*)arg = Status::OK(); });
    action.handle(&request);
    ASSERT_TRUE(ctx->status.ok());
    std::map<std::string, std::string> load_params = {{HTTP_ENABLE_MERGE_COMMIT, "true"},
                                                      {HTTP_MERGE_COMMIT_INTERVAL_MS, "1000"},
                                                      {HTTP_MERGE_COMMIT_ASYNC, "true"},
                                                      {HTTP_FORMAT_KEY, "csv"},
                                                      {HTTP_COLUMN_SEPARATOR, "|"}};
    ASSERT_EQ(load_params, ctx->load_parameters);
    ASSERT_EQ(content, std::string(ctx->buffer->ptr, ctx->buffer->limit));

    rapidjson::Document doc;
    doc.Parse(k_response_str.c_str());
    ASSERT_STREQ("Success", doc["Status"].GetString());
}

TEST_F(StreamLoadActionTest, batch_write_json) {
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("BatchWriteMgr::append_data::cb");
        SyncPoint::GetInstance()->ClearCallBack("BatchWriteMgr::append_data::success");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    StreamLoadAction action(&_env, &_stream_load_orchestrator, _stream_load_executor.get(), _limiter.get(),
                            _batch_write_mgr.get());
    HttpRequest request(_evhttp_req);

    request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
    request._params.emplace(HTTP_DB_KEY, "db");
    request._params.emplace(HTTP_TABLE_KEY, "tbl");
    request._headers.emplace(HTTP_LABEL_KEY, "batch_write_csv");
    request._headers.emplace(HTTP_ENABLE_MERGE_COMMIT, "true");
    request._headers.emplace(HTTP_MERGE_COMMIT_INTERVAL_MS, "1000");
    request._headers.emplace(HTTP_MERGE_COMMIT_ASYNC, "true");

    std::string content = "{\"c0\":\"a\",\"c1\":\"b\"}";
    auto evb = request.get_evhttp_request()->input_buffer;
    request._headers.emplace(HTTP_FORMAT_KEY, "json");
    request._headers.emplace(HttpHeaders::CONTENT_LENGTH, std::to_string(content.length()));
    request.set_handler(&action);

    ASSERT_EQ(0, action.on_header(&request));
    StreamLoadContext* ctx = static_cast<StreamLoadContext*>(request._handler_ctx);
    ASSERT_NE(nullptr, ctx);
    ASSERT_TRUE(ctx->status.ok());
    ASSERT_TRUE(ctx->enable_batch_write);
    ASSERT_EQ(nullptr, ctx->buffer);

    evbuffer_add(evb, content.data(), content.size());
    ctx->status = Status::OK();
    action.on_chunk_data(&request);
    ASSERT_TRUE(ctx->status.ok());
    ASSERT_NE(nullptr, ctx->buffer);
    ASSERT_EQ(content.length(), ctx->buffer->limit);
    ASSERT_EQ(simdjson::SIMDJSON_PADDING, ctx->buffer->padding);
    ASSERT_EQ(content.length(), ctx->buffer->pos);

    SyncPoint::GetInstance()->SetCallBack("BatchWriteMgr::append_data::cb",
                                          [&](void* arg) { EXPECT_EQ(ctx, *(StreamLoadContext**)arg); });
    SyncPoint::GetInstance()->SetCallBack("BatchWriteMgr::append_data::success",
                                          [](void* arg) { *(Status*)arg = Status::OK(); });
    action.handle(&request);
    ASSERT_TRUE(ctx->status.ok());
    std::map<std::string, std::string> load_params = {{HTTP_ENABLE_MERGE_COMMIT, "true"},
                                                      {HTTP_MERGE_COMMIT_INTERVAL_MS, "1000"},
                                                      {HTTP_MERGE_COMMIT_ASYNC, "true"},
                                                      {HTTP_FORMAT_KEY, "json"}};
    ASSERT_EQ(load_params, ctx->load_parameters);
    ASSERT_EQ(content, std::string(ctx->buffer->ptr, ctx->buffer->limit));

    rapidjson::Document doc;
    doc.Parse(k_response_str.c_str());
    ASSERT_STREQ("Success", doc["Status"].GetString());
}

TEST_F(StreamLoadActionTest, batch_write_empty_body) {
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("BatchWriteMgr::append_data::success");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    StreamLoadAction action(&_env, &_stream_load_orchestrator, _stream_load_executor.get(), _limiter.get(),
                            _batch_write_mgr.get());
    HttpRequest request(_evhttp_req);

    request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
    request._params.emplace(HTTP_DB_KEY, "db");
    request._params.emplace(HTTP_TABLE_KEY, "tbl");
    request._headers.emplace(HTTP_LABEL_KEY, "batch_write_empty_body");
    request._headers.emplace(HTTP_ENABLE_MERGE_COMMIT, "true");
    request._headers.emplace(HTTP_FORMAT_KEY, "json");
    request._headers.emplace(HttpHeaders::CONTENT_LENGTH, "0");
    request.set_handler(&action);

    ASSERT_EQ(0, action.on_header(&request));
    StreamLoadContext* ctx = static_cast<StreamLoadContext*>(request._handler_ctx);
    ASSERT_NE(nullptr, ctx);
    ASSERT_TRUE(ctx->enable_batch_write);
    ASSERT_EQ(nullptr, ctx->buffer);

    SyncPoint::GetInstance()->SetCallBack("BatchWriteMgr::append_data::success",
                                          [](void* arg) { *(Status*)arg = Status::OK(); });
    action.handle(&request);
    ASSERT_TRUE(ctx->status.ok());
    ASSERT_NE(nullptr, ctx->buffer);
    ASSERT_EQ(0, ctx->buffer->limit);

    rapidjson::Document doc;
    doc.Parse(k_response_str.c_str());
    ASSERT_STREQ("Success", doc["Status"].GetString());
}

TEST_F(StreamLoadActionTest, json_buffer_allocated_on_chunk_data) {
    StreamLoadAction action(&_env, &_stream_load_orchestrator, _stream_load_executor.get(), _limiter.get(),
                            _batch_write_mgr.get());
    auto load_mem_tracker = std::make_shared<MemTracker>(-1, "json_buffer_allocated_on_chunk_data");
    HttpRequest request(_evhttp_req);

    std::string content = "{\"c0\":\"a\",\"c1\":\"b\"}";
    request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
    request._headers.emplace(HTTP_FORMAT_KEY, "json");
    request._headers.emplace(HttpHeaders::CONTENT_LENGTH, std::to_string(content.length()));
    request.set_handler(&action);

    ASSERT_EQ(0, action.on_header(&request));
    StreamLoadContext* ctx = static_cast<StreamLoadContext*>(request._handler_ctx);
    ASSERT_NE(nullptr, ctx);
    ASSERT_TRUE(ctx->status.ok());
    ASSERT_FALSE(ctx->enable_batch_write);
    ASSERT_EQ(TFileFormatType::FORMAT_JSON, ctx->format);
    ASSERT_EQ(nullptr, ctx->buffer);

    ctx->instance_mem_tracker = load_mem_tracker;
    auto evb = request.get_evhttp_request()->input_buffer;
    evbuffer_add(evb, content.data(), content.size());
    action.on_chunk_data(&request);
    ASSERT_TRUE(ctx->status.ok());
    ASSERT_NE(nullptr, ctx->buffer);
    ASSERT_EQ(content.length(), ctx->buffer->limit);
    ASSERT_EQ(simdjson::SIMDJSON_PADDING, ctx->buffer->padding);
    ASSERT_EQ(content.length(), ctx->buffer->pos);
    auto* deleter = std::get_deleter<MemTrackerDeleter>(ctx->buffer);
    ASSERT_NE(nullptr, deleter);
    ASSERT_EQ(load_mem_tracker.get(), deleter->tracker);
}

TEST_F(StreamLoadActionTest, json_buffer_allocate_fail) {
    StreamLoadAction action(&_env, &_stream_load_orchestrator, _stream_load_executor.get(), _limiter.get(),
                            _batch_write_mgr.get());
    HttpRequest request(_evhttp_req);

    std::string content = "{\"c0\":\"a\",\"c1\":\"b\"}";
    request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
    request._headers.emplace(HTTP_FORMAT_KEY, "json");
    request._headers.emplace(HttpHeaders::CONTENT_LENGTH, std::to_string(content.length()));
    request.set_handler(&action);

    ASSERT_EQ(0, action.on_header(&request));
    StreamLoadContext* ctx = static_cast<StreamLoadContext*>(request._handler_ctx);
    ASSERT_NE(nullptr, ctx);

    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("ByteBuffer::allocate_with_tracker");
        SyncPoint::GetInstance()->DisableProcessing();
    });
    SyncPoint::GetInstance()->SetCallBack("ByteBuffer::allocate_with_tracker",
                                          [](void* arg) { *((Status*)arg) = Status::MemoryLimitExceeded("TestFail"); });
    auto evb = request.get_evhttp_request()->input_buffer;
    evbuffer_add(evb, content.data(), content.size());
    action.on_chunk_data(&request);
    ASSERT_TRUE(ctx->status.is_mem_limit_exceeded());
    ASSERT_EQ(nullptr, ctx->buffer);
}

TEST_F(StreamLoadActionTest, json_without_content_length) {
    StreamLoadAction action(&_env, &_stream_load_orchestrator, _stream_load_executor.get(), _limiter.get(),
                            _batch_write_mgr.get());
    HttpRequest request(_evhttp_req);

    std::string content = "{\"c0\":\"a\",\"c1\":\"b\"}";
    request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
    request._headers.emplace(HTTP_FORMAT_KEY, "json");
    request.set_handler(&action);

    ASSERT_EQ(0, action.on_header(&request));
    StreamLoadContext* ctx = static_cast<StreamLoadContext*>(request._handler_ctx);
    ASSERT_NE(nullptr, ctx);
    ASSERT_EQ(0, ctx->body_bytes);
    ASSERT_EQ(nullptr, ctx->buffer);

    auto evb = request.get_evhttp_request()->input_buffer;
    evbuffer_add(evb, content.data(), content.size());
    action.on_chunk_data(&request);
    ASSERT_TRUE(ctx->status.ok());
    ASSERT_NE(nullptr, ctx->buffer);
    ASSERT_EQ(StreamLoadContext::kDefaultBufferSize, ctx->buffer->limit);
    ASSERT_EQ(0, ctx->buffer->padding);
    ASSERT_EQ(content.length(), ctx->buffer->pos);
}

TEST_F(StreamLoadActionTest, json_exceed_max_batch_size) {
    auto old_max_batch_size_mb = config::streaming_load_max_batch_size_mb;
    config::streaming_load_max_batch_size_mb = 0;
    DeferOp defer([&]() { config::streaming_load_max_batch_size_mb = old_max_batch_size_mb; });

    std::string content = "{\"c0\":\"a\",\"c1\":\"b\"}";
    {
        StreamLoadAction action(&_env, &_stream_load_orchestrator, _stream_load_executor.get(), _limiter.get(),
                                _batch_write_mgr.get());
        HttpRequest request(_evhttp_req);
        request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        request._headers.emplace(HTTP_FORMAT_KEY, "json");
        request._headers.emplace(HttpHeaders::CONTENT_LENGTH, std::to_string(content.length()));
        request.set_handler(&action);

        ASSERT_EQ(-1, action.on_header(&request));
        rapidjson::Document doc;
        doc.Parse(k_response_str.c_str());
        ASSERT_STREQ("Fail", doc["Status"].GetString());
        ASSERT_NE(nullptr, std::strstr(doc["Message"].GetString(), "exceed the max size"));
    }
    {
        StreamLoadAction action(&_env, &_stream_load_orchestrator, _stream_load_executor.get(), _limiter.get(),
                                _batch_write_mgr.get());
        HttpRequest request(_evhttp_req);
        request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        request._headers.emplace(HTTP_FORMAT_KEY, "json");
        request._headers.emplace(HttpHeaders::CONTENT_LENGTH, std::to_string(content.length()));
        request._headers.emplace(HTTP_IGNORE_JSON_SIZE, "true");
        request.set_handler(&action);

        ASSERT_EQ(0, action.on_header(&request));
        StreamLoadContext* ctx = static_cast<StreamLoadContext*>(request._handler_ctx);
        ASSERT_NE(nullptr, ctx);
        ASSERT_TRUE(ctx->status.ok());
    }
}

TEST_F(StreamLoadActionTest, unknown_format) {
    StreamLoadAction action(&_env, &_stream_load_orchestrator, _stream_load_executor.get(), _limiter.get(),
                            _batch_write_mgr.get());
    HttpRequest request(_evhttp_req);
    request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
    request._headers.emplace(HTTP_FORMAT_KEY, "unknown_format");
    request._headers.emplace(HttpHeaders::CONTENT_LENGTH, "0");
    request.set_handler(&action);

    ASSERT_EQ(-1, action.on_header(&request));
    rapidjson::Document doc;
    doc.Parse(k_response_str.c_str());
    ASSERT_STREQ("Fail", doc["Status"].GetString());
    ASSERT_NE(nullptr, std::strstr(doc["Message"].GetString(), "unknown data format"));
}

TEST_F(StreamLoadActionTest, enable_batch_write_wrong_argument) {
    StreamLoadAction action(&_env, &_stream_load_orchestrator, _stream_load_executor.get(), _limiter.get(),
                            _batch_write_mgr.get());

    HttpRequest request(_evhttp_req);
    request._params.emplace(HTTP_DB_KEY, "db");
    request._params.emplace(HTTP_TABLE_KEY, "tbl");
    request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
    request._headers.emplace(HTTP_ENABLE_MERGE_COMMIT, "abc");
    request.set_handler(&action);
    action.on_header(&request);
    action.handle(&request);

    rapidjson::Document doc;
    doc.Parse(k_response_str.c_str());
    ASSERT_STREQ("Fail", doc["Status"].GetString());
    ASSERT_NE(nullptr, std::strstr(doc["Message"].GetString(), "Invalid parameter enable_merge_commit"));
}

// Merge commit loads the requests of a merge window as one file, so it cannot skip the header rows of each request:
// a CSV request that asks for it is refused instead of having its header rows loaded as data. The value is checked as
// for the classic Stream Load. on_header returning -1 makes the HTTP server reply at once, without receiving the body
// or calling handle, so the request never reaches a merge window.
TEST_F(StreamLoadActionTest, merge_commit_rejects_skip_header) {
    struct Case {
        std::string format; // empty: no format header, which is CSV
        std::string skip_header;
        std::string message;
    };
    const std::string not_supported = "skip_header is not supported by merge commit";
    const std::vector<Case> cases = {{"", "1", not_supported},
                                     {"csv", "1", not_supported},
                                     {"CSV", "2", not_supported},
                                     {"gzip", "1", not_supported},
                                     {"bzip2", "1", not_supported},
                                     {"lz4", "1", not_supported},
                                     {"deflate", "1", not_supported},
                                     {"zstd", "1", not_supported},
                                     {"csv", "-1", "skip_header must be equal or greater than 0"},
                                     {"csv", "abc", "Invalid parameter skip_header"}};
    for (const auto& c : cases) {
        // So that each case reads its own reply.
        k_response_str.clear();
        StreamLoadAction action(&_env, &_stream_load_orchestrator, _stream_load_executor.get(), _limiter.get(),
                                _batch_write_mgr.get());

        HttpRequest request(_evhttp_req);
        request._params.emplace(HTTP_DB_KEY, "db");
        request._params.emplace(HTTP_TABLE_KEY, "tbl");
        request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        request._headers.emplace(HttpHeaders::CONTENT_LENGTH, "0");
        request._headers.emplace(HTTP_ENABLE_MERGE_COMMIT, "true");
        request._headers.emplace(HTTP_MERGE_COMMIT_INTERVAL_MS, "1000");
        request._headers.emplace(HTTP_MERGE_COMMIT_PARALLEL, "1");
        if (!c.format.empty()) {
            request._headers.emplace(HTTP_FORMAT_KEY, c.format);
        }
        request._headers.emplace(HTTP_SKIP_HEADER, c.skip_header);
        request.set_handler(&action);

        ASSERT_EQ(-1, action.on_header(&request)) << "format '" << c.format << "', skip_header " << c.skip_header;

        // The reply on_header sent.
        rapidjson::Document doc;
        doc.Parse(k_response_str.c_str());
        ASSERT_STREQ("Fail", doc["Status"].GetString()) << c.format;
        ASSERT_NE(nullptr, std::strstr(doc["Message"].GetString(), c.message.c_str()))
                << "format '" << c.format << "', skip_header " << c.skip_header << ": " << doc["Message"].GetString();
    }
}

// skip_header: 0 skips nothing, and skip_header means nothing outside CSV on any load path: neither is refused.
TEST_F(StreamLoadActionTest, merge_commit_accepts_skip_header_that_skips_nothing) {
    for (const auto& [format, skip_header] :
         std::vector<std::pair<std::string, std::string>>{{"csv", "0"}, {"json", "1"}}) {
        StreamLoadAction action(&_env, &_stream_load_orchestrator, _stream_load_executor.get(), _limiter.get(),
                                _batch_write_mgr.get());

        HttpRequest request(_evhttp_req);
        request._params.emplace(HTTP_DB_KEY, "db");
        request._params.emplace(HTTP_TABLE_KEY, "tbl");
        request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        request._headers.emplace(HttpHeaders::CONTENT_LENGTH, "0");
        request._headers.emplace(HTTP_ENABLE_MERGE_COMMIT, "true");
        request._headers.emplace(HTTP_MERGE_COMMIT_INTERVAL_MS, "1000");
        request._headers.emplace(HTTP_MERGE_COMMIT_PARALLEL, "1");
        request._headers.emplace(HTTP_FORMAT_KEY, format);
        request._headers.emplace(HTTP_SKIP_HEADER, skip_header);
        request.set_handler(&action);

        ASSERT_EQ(0, action.on_header(&request)) << format << ", skip_header " << skip_header;
        auto* ctx = static_cast<StreamLoadContext*>(request._handler_ctx);
        ASSERT_NE(nullptr, ctx);
        ASSERT_TRUE(ctx->status.ok()) << ctx->status;
        ASSERT_TRUE(ctx->enable_batch_write);
    }
}

// Merge commit loads the requests of a merge window as one file, and the Arrow scanner reads only the first request's
// IPC stream of it, so the other requests would be reported as loaded with none of their rows. A merge commit request
// in the arrow format, in any case, is refused before its body is received. Without merge commit the format is
// accepted, as format_arrow checks.
TEST_F(StreamLoadActionTest, merge_commit_rejects_arrow) {
    for (const char* format : {"arrow", "ARROW", "Arrow"}) {
        // So that each case reads its own reply.
        k_response_str.clear();
        StreamLoadAction action(&_env, &_stream_load_orchestrator, _stream_load_executor.get(), _limiter.get(),
                                _batch_write_mgr.get());

        HttpRequest request(_evhttp_req);
        request._params.emplace(HTTP_DB_KEY, "db");
        request._params.emplace(HTTP_TABLE_KEY, "tbl");
        request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        request._headers.emplace(HttpHeaders::CONTENT_LENGTH, "0");
        request._headers.emplace(HTTP_ENABLE_MERGE_COMMIT, "true");
        request._headers.emplace(HTTP_MERGE_COMMIT_INTERVAL_MS, "1000");
        request._headers.emplace(HTTP_MERGE_COMMIT_PARALLEL, "1");
        request._headers.emplace(HTTP_FORMAT_KEY, format);
        request.set_handler(&action);

        ASSERT_EQ(-1, action.on_header(&request)) << format;

        // The reply on_header sent.
        rapidjson::Document doc;
        doc.Parse(k_response_str.c_str());
        ASSERT_STREQ("Fail", doc["Status"].GetString()) << format;
        ASSERT_NE(nullptr, std::strstr(doc["Message"].GetString(), "The arrow format is not supported by merge commit"))
                << format << ": " << doc["Message"].GetString();
    }
}

TEST_F(StreamLoadActionTest, merge_commit_response) {
    // success
    {
        StreamLoadContext ctx(_env.load_stream_mgr());
        ctx.enable_batch_write = true;
        ctx.status = Status::OK();
        ctx.txn_id = 1;
        ctx.batch_write_label = "label1";
        ctx.label = "request_id_1";
        ctx.db = "test_db1";
        ctx.table = "test_table1";
        ctx.receive_bytes = 10;
        ctx.load_cost_nanos = 1'200'000'000;
        ctx.mc_read_data_cost_nanos = 10'000'000;
        ctx.mc_pending_cost_nanos = 20'000'000;
        ctx.mc_wait_plan_cost_nanos = 100'000'000;
        ctx.mc_write_data_cost_nanos = 70'000'000;
        ctx.mc_wait_finish_cost_nanos = 1'000'000'000;
        ctx.mc_left_merge_time_nanos = 800'000'000;
        auto result = ctx.to_json();
        ASSERT_EQ(
                "{\n"
                "    \"TxnId\": 1,\n"
                "    \"Label\": \"label1\",\n"
                "    \"Db\": \"test_db1\",\n"
                "    \"Table\": \"test_table1\",\n"
                "    \"Status\": \"Success\",\n"
                "    \"Message\": \"OK\",\n"
                "    \"RequestId\": \"request_id_1\",\n"
                "    \"LoadBytes\": 10,\n"
                "    \"LoadTimeMs\": 1200,\n"
                "    \"ReadDataTimeMs\": 10,\n"
                "    \"PendingTimeMs\": 20,\n"
                "    \"WaitPlanTimeMs\": 100,\n"
                "    \"WriteDataTimeMs\": 70,\n"
                "    \"WaitFinishTimeMs\": 1000,\n"
                "    \"LeftMergeTimeMs\": 800\n"
                "}",
                result);
    }

    // fail
    {
        StreamLoadContext ctx(_env.load_stream_mgr());
        ctx.enable_batch_write = true;
        ctx.status = Status::InternalError("TestFail");
        ctx.txn_id = 2;
        ctx.batch_write_label = "label2";
        ctx.label = "request_id_2";
        ctx.db = "test_db2";
        ctx.table = "test_table2";
        ctx.receive_bytes = 20;
        ctx.load_cost_nanos = 100'000'000;
        ctx.mc_read_data_cost_nanos = 10'000'000;
        ctx.mc_pending_cost_nanos = 20'000'000;
        ctx.mc_wait_plan_cost_nanos = 70'000'000;
        ctx.mc_write_data_cost_nanos = 0;
        ctx.mc_wait_finish_cost_nanos = 0;
        ctx.mc_left_merge_time_nanos = 0;
        auto result = ctx.to_json();
        ASSERT_EQ(
                "{\n"
                "    \"TxnId\": 2,\n"
                "    \"Label\": \"label2\",\n"
                "    \"Db\": \"test_db2\",\n"
                "    \"Table\": \"test_table2\",\n"
                "    \"Status\": \"Fail\",\n"
                "    \"Message\": \"TestFail\",\n"
                "    \"RequestId\": \"request_id_2\",\n"
                "    \"LoadBytes\": 20,\n"
                "    \"LoadTimeMs\": 100,\n"
                "    \"ReadDataTimeMs\": 10,\n"
                "    \"PendingTimeMs\": 20,\n"
                "    \"WaitPlanTimeMs\": 70,\n"
                "    \"WriteDataTimeMs\": 0,\n"
                "    \"WaitFinishTimeMs\": 0,\n"
                "    \"LeftMergeTimeMs\": 0\n"
                "}",
                result);
    }
}

TEST_F(StreamLoadActionTest, url_db_key_decode_fail) {
    StreamLoadAction action(&_env, &_stream_load_orchestrator, _stream_load_executor.get(), _limiter.get(),
                            _batch_write_mgr.get());

    HttpRequest request(_evhttp_req);
    request._params.emplace(HTTP_DB_KEY, "%RR");
    request.set_handler(&action);
    ASSERT_EQ(-1, action.on_header(&request));
}

TEST_F(StreamLoadActionTest, url_table_key_decode_fail) {
    StreamLoadAction action(&_env, &_stream_load_orchestrator, _stream_load_executor.get(), _limiter.get(),
                            _batch_write_mgr.get());

    HttpRequest request(_evhttp_req);
    request._params.emplace(HTTP_DB_KEY, "db");
    request._params.emplace(HTTP_TABLE_KEY, "%RR");
    request.set_handler(&action);
    ASSERT_EQ(-1, action.on_header(&request));
}

TEST_F(StreamLoadActionTest, invalid_envelope) {
    StreamLoadAction action(&_env, &_stream_load_orchestrator, _stream_load_executor.get(), _limiter.get(),
                            _batch_write_mgr.get());

    HttpRequest request(_evhttp_req);
    request._params.emplace(HTTP_DB_KEY, "db");
    request._params.emplace(HTTP_TABLE_KEY, "tbl");
    request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
    request._headers.emplace(HttpHeaders::CONTENT_LENGTH, "0");
    request._headers.emplace(HTTP_FORMAT_KEY, "json");
    request._headers.emplace(HTTP_ENVELOPE, "custom");
    request.set_handler(&action);

    ASSERT_EQ(-1, action.on_header(&request));

    rapidjson::Document doc;
    doc.Parse(k_response_str.c_str());
    ASSERT_STREQ("Fail", doc["Status"].GetString());
    ASSERT_NE(nullptr, std::strstr(doc["Message"].GetString(), "Unknown envelope type: custom"));
}

TEST_F(StreamLoadActionTest, stream_load_put_rpc_timeout_setting) {
    struct TestCase {
        const char* timeout_header;
        int32_t expected_timeout_ms;
    };
    TestCase test_cases[] = {
            {nullptr, config::stream_load_thrift_rpc_timeout_ms}, // default timeout
            {"30", 15000},                                        // custom timeout: 30s -> 15000ms
    };

    for (const auto& tc : test_cases) {
        StreamLoadAction action(&_env, &_stream_load_orchestrator, _stream_load_executor.get(), _limiter.get(),
                                _batch_write_mgr.get());
        SyncPoint::GetInstance()->EnableProcessing();
        DeferOp defer([]() {
            SyncPoint::GetInstance()->ClearCallBack("StreamLoadAction::_process_put::rpc_timeout");
            SyncPoint::GetInstance()->DisableProcessing();
        });

        int32_t captured_timeout = -1;
        SyncPoint::GetInstance()->SetCallBack("StreamLoadAction::_process_put::rpc_timeout", [&](void* arg) {
            auto* request = static_cast<TStreamLoadPutRequest*>(arg);
            captured_timeout = request->thrift_rpc_timeout_ms;
        });

        HttpRequest request(_evhttp_req);
        request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        request._headers.emplace(HttpHeaders::CONTENT_LENGTH, "0");
        if (tc.timeout_header != nullptr) {
            request._headers.emplace(HTTP_TIMEOUT, tc.timeout_header);
        }
        request.set_handler(&action);
        action.on_header(&request);
        action.handle(&request);

        EXPECT_EQ(tc.expected_timeout_ms, captured_timeout);
    }
}

TEST_F(StreamLoadActionTest, format_arrow) {
    StreamLoadAction action(&_env, &_stream_load_orchestrator, _stream_load_executor.get(), _limiter.get(),
                            _batch_write_mgr.get());
    HttpRequest request(_evhttp_req);
    request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
    request._params.emplace(HTTP_DB_KEY, "db");
    request._params.emplace(HTTP_TABLE_KEY, "tbl");
    request._headers.emplace(HTTP_FORMAT_KEY, "arrow");
    request._headers.emplace(HttpHeaders::CONTENT_LENGTH, "0");
    request.set_handler(&action);
    ASSERT_EQ(0, action.on_header(&request));
    StreamLoadContext* ctx = static_cast<StreamLoadContext*>(request._handler_ctx);
    ASSERT_NE(nullptr, ctx);
    ASSERT_EQ(TFileFormatType::FORMAT_ARROW, ctx->format);
}

// Numeric request headers are attacker-controlled. std::stoll throws
// std::invalid_argument on a value that is not a number and std::out_of_range
// on one that does not fit; in production these run inside a libevent callback
// with no handler above them, so a throw takes down the whole BE process
// instead of failing the one request.
TEST_F(StreamLoadActionTest, content_length_not_a_number) {
    StreamLoadAction action(&_env, &_stream_load_orchestrator, _stream_load_executor.get(), _limiter.get(),
                            _batch_write_mgr.get());

    HttpRequest request(_evhttp_req);
    request._params.emplace(HTTP_DB_KEY, "db");
    request._params.emplace(HTTP_TABLE_KEY, "tbl");
    request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
    request._headers.emplace(HttpHeaders::CONTENT_LENGTH, "not-a-number");
    request.set_handler(&action);
    action.on_header(&request);
    action.handle(&request);

    rapidjson::Document doc;
    doc.Parse(k_response_str.c_str());
    ASSERT_STREQ("Fail", doc["Status"].GetString());
    ASSERT_NE(nullptr, std::strstr(doc["Message"].GetString(), "Content-Length"));
}

TEST_F(StreamLoadActionTest, content_length_does_not_fit_in_int64) {
    StreamLoadAction action(&_env, &_stream_load_orchestrator, _stream_load_executor.get(), _limiter.get(),
                            _batch_write_mgr.get());

    HttpRequest request(_evhttp_req);
    request._params.emplace(HTTP_DB_KEY, "db");
    request._params.emplace(HTTP_TABLE_KEY, "tbl");
    request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
    request._headers.emplace(HttpHeaders::CONTENT_LENGTH, "99999999999999999999");
    request.set_handler(&action);
    action.on_header(&request);
    action.handle(&request);

    rapidjson::Document doc;
    doc.Parse(k_response_str.c_str());
    ASSERT_STREQ("Fail", doc["Status"].GetString());
    ASSERT_NE(nullptr, std::strstr(doc["Message"].GetString(), "Content-Length"));
}

// skip_header was already wrapped in a try block, but it only caught
// std::invalid_argument. std::out_of_range is a sibling of that type, not a
// subclass, so an over-long number escaped the handler.
TEST_F(StreamLoadActionTest, skip_header_does_not_fit_in_int64) {
    StreamLoadAction action(&_env, &_stream_load_orchestrator, _stream_load_executor.get(), _limiter.get(),
                            _batch_write_mgr.get());

    HttpRequest request(_evhttp_req);
    request._params.emplace(HTTP_DB_KEY, "db");
    request._params.emplace(HTTP_TABLE_KEY, "tbl");
    request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
    request._headers.emplace(HttpHeaders::CONTENT_LENGTH, "0");
    request._headers.emplace(HTTP_SKIP_HEADER, "99999999999999999999");
    request.set_handler(&action);
    action.on_header(&request);
    action.handle(&request);

    rapidjson::Document doc;
    doc.Parse(k_response_str.c_str());
    ASSERT_STREQ("Fail", doc["Status"].GetString());
    ASSERT_NE(nullptr, std::strstr(doc["Message"].GetString(), "skip_header"));
}

// Every numeric load header now goes through the same parser, so one table
// covers them all: a value that is not a number, a value with trailing garbage
// that std::sto* used to accept and silently truncate, a value too large for
// int64_t, and a value outside the range the field itself allows.
TEST_F(StreamLoadActionTest, numeric_headers_rejected) {
    struct TestCase {
        std::string header;
        std::string value;
        std::string expected_message;
    };
    TestCase test_cases[] = {
            {HttpHeaders::CONTENT_LENGTH, "-1", "must be between 0 and"},
            {HTTP_SKIP_HEADER, "not-a-number", "skip_header"},
            {HTTP_SKIP_HEADER, "1abc", "skip_header"},
            {HTTP_SKIP_HEADER, "-1", "skip_header must be equal or greater than 0"},
            {HTTP_LOAD_MEM_LIMIT, "not-a-number", "load_mem_limit"},
            {HTTP_LOAD_MEM_LIMIT, "99999999999999999999", "load_mem_limit"},
            {HTTP_LOAD_MEM_LIMIT, "-1", "load_mem_limit must be equal or greater than 0"},
            {HTTP_LOAD_DOP, "not-a-number", "load_dop"},
            {HTTP_LOAD_DOP, "99999999999999999999", "load_dop"},
            // load_dop is an i32 on the wire; a wider value used to be truncated.
            {HTTP_LOAD_DOP, "2147483648", "must be between -2147483648 and 2147483647"},
            {HTTP_LOAD_DOP, "-2147483649", "must be between -2147483648 and 2147483647"},
            {HTTP_LOG_REJECTED_RECORD_NUM, "not-a-number", "log_rejected_record_num"},
            {HTTP_LOG_REJECTED_RECORD_NUM, "99999999999999999999", "log_rejected_record_num"},
            {HTTP_LOG_REJECTED_RECORD_NUM, "-2", "log_rejected_record_num must be equal or greater than -1"},
            {HTTP_EXEC_MEM_LIMIT, "not-a-number", "exec_mem_limit"},
            {HTTP_EXEC_MEM_LIMIT, "99999999999999999999", "exec_mem_limit"},
            {HTTP_EXEC_MEM_LIMIT, "0", "exec_mem_limit must be greater than 0"},
    };

    for (const auto& tc : test_cases) {
        k_response_str = "";
        StreamLoadAction action(&_env, &_stream_load_orchestrator, _stream_load_executor.get(), _limiter.get(),
                                _batch_write_mgr.get());

        HttpRequest request(_evhttp_req);
        request._params.emplace(HTTP_DB_KEY, "db");
        request._params.emplace(HTTP_TABLE_KEY, "tbl");
        request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        if (tc.header != HttpHeaders::CONTENT_LENGTH) {
            request._headers.emplace(HttpHeaders::CONTENT_LENGTH, "0");
        }
        request._headers.emplace(tc.header, tc.value);
        request.set_handler(&action);
        action.on_header(&request);
        action.handle(&request);

        rapidjson::Document doc;
        doc.Parse(k_response_str.c_str());
        ASSERT_STREQ("Fail", doc["Status"].GetString()) << tc.header << ": " << tc.value;
        ASSERT_NE(nullptr, std::strstr(doc["Message"].GetString(), tc.expected_message.c_str()))
                << tc.header << ": " << tc.value << " -> " << doc["Message"].GetString();
    }
}

// The same headers with values the parser accepts must still reach the plan
// request unchanged.
TEST_F(StreamLoadActionTest, numeric_headers_accepted) {
    StreamLoadAction action(&_env, &_stream_load_orchestrator, _stream_load_executor.get(), _limiter.get(),
                            _batch_write_mgr.get());
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("StreamLoadAction::_process_put::rpc_timeout");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    TStreamLoadPutRequest captured;
    SyncPoint::GetInstance()->SetCallBack("StreamLoadAction::_process_put::rpc_timeout",
                                          [&](void* arg) { captured = *static_cast<TStreamLoadPutRequest*>(arg); });

    HttpRequest request(_evhttp_req);
    request._params.emplace(HTTP_DB_KEY, "db");
    request._params.emplace(HTTP_TABLE_KEY, "tbl");
    request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
    request._headers.emplace(HttpHeaders::CONTENT_LENGTH, "6");
    request._headers.emplace(HTTP_SKIP_HEADER, "2");
    request._headers.emplace(HTTP_LOAD_MEM_LIMIT, "1048576");
    request._headers.emplace(HTTP_LOAD_DOP, "4");
    request._headers.emplace(HTTP_LOG_REJECTED_RECORD_NUM, "-1");
    request._headers.emplace(HTTP_EXEC_MEM_LIMIT, "2097152");
    request.set_handler(&action);
    ASSERT_EQ(0, action.on_header(&request));

    EXPECT_EQ(2, captured.skipHeader);
    EXPECT_EQ(1048576, captured.loadMemLimit);
    EXPECT_EQ(4, captured.load_dop);
    EXPECT_EQ(-1, captured.log_rejected_record_num);

    auto* ctx = static_cast<StreamLoadContext*>(request._handler_ctx);
    ASSERT_NE(nullptr, ctx);
    EXPECT_EQ(6, ctx->body_bytes);
    EXPECT_EQ(2097152, ctx->put_result.params.query_options.mem_limit);
}

// partial_update_mode keeps matching the tokens exactly (case-sensitive), and an unknown value is still
// ignored. The flexible_row token is refused while enable_flexible_partial_update is off rather than ignored:
// ignored, a load whose rows each declare other columns would run as a plain partial update of the union of
// the columns and overwrite the columns a row omits with NULL. The flexible token (column mode) is refused
// as not supported yet, whatever the config.
TEST_F(StreamLoadActionTest, partial_update_mode_flexible_disabled) {
    const bool saved = config::enable_flexible_partial_update;
    config::enable_flexible_partial_update = false;
    DeferOp restore([saved]() { config::enable_flexible_partial_update = saved; });

    PartialUpdateModeCase test_cases[] = {
            {"row", "true", "json", true, true, TPartialUpdateMode::ROW_MODE, false, nullptr},
            {"column", "true", "json", true, true, TPartialUpdateMode::COLUMN_UPSERT_MODE, false, nullptr},
            {"auto", "true", "json", true, true, TPartialUpdateMode::AUTO_MODE, false, nullptr},
            {"unknown_mode", "true", "json", true, false, TPartialUpdateMode::UNKNOWN_MODE, false, nullptr},
            {"Flexible", "true", "json", true, false, TPartialUpdateMode::UNKNOWN_MODE, false, nullptr},
            {"flexible", "true", "json", false, false, TPartialUpdateMode::UNKNOWN_MODE, false,
             "partial_update_mode=flexible (flexible partial update in column mode) is not supported yet"},
            {"flexible_row", "true", "json", false, false, TPartialUpdateMode::UNKNOWN_MODE, false,
             "partial_update_mode=flexible_row requires enable_flexible_partial_update"},
    };
    for (const auto& tc : test_cases) {
        ASSERT_NO_FATAL_FAILURE(run_partial_update_mode_case(tc)) << tc.mode;
    }
}

// With enable_flexible_partial_update on: flexible_row is row mode plus the flexible bit, flexible (column
// mode) is still refused as not supported yet, and every other token behaves as before.
TEST_F(StreamLoadActionTest, partial_update_mode_flexible_enabled) {
    const bool saved = config::enable_flexible_partial_update;
    config::enable_flexible_partial_update = true;
    DeferOp restore([saved]() { config::enable_flexible_partial_update = saved; });

    PartialUpdateModeCase test_cases[] = {
            {"flexible_row", "true", "json", true, true, TPartialUpdateMode::ROW_MODE, true, nullptr},
            {"flexible", "true", "json", false, false, TPartialUpdateMode::UNKNOWN_MODE, false,
             "partial_update_mode=flexible (flexible partial update in column mode) is not supported yet"},
            {"row", "true", "json", true, true, TPartialUpdateMode::ROW_MODE, false, nullptr},
            {"column", "true", "json", true, true, TPartialUpdateMode::COLUMN_UPSERT_MODE, false, nullptr},
            // auto never gets the flexible bit.
            {"auto", "true", "json", true, true, TPartialUpdateMode::AUTO_MODE, false, nullptr},
            {"unknown_mode", "true", "json", true, false, TPartialUpdateMode::UNKNOWN_MODE, false, nullptr},
            {"Flexible", "true", "json", true, false, TPartialUpdateMode::UNKNOWN_MODE, false, nullptr},
    };
    for (const auto& tc : test_cases) {
        ASSERT_NO_FATAL_FAILURE(run_partial_update_mode_case(tc)) << tc.mode;
    }
}

// An FE that does not know about flexible partial update ignores the flexible bit and returns a plain partial
// update plan, which would overwrite the columns a row omits with NULL. The load is refused unless the plan's
// table sink says it is flexible.
TEST_F(StreamLoadActionTest, flexible_partial_update_requires_a_flexible_plan) {
    const bool saved = config::enable_flexible_partial_update;
    config::enable_flexible_partial_update = true;
    DeferOp restore([saved]() { config::enable_flexible_partial_update = saved; });
    constexpr const char* kRefused = "the FE did not plan this load as a flexible partial update";

    for (bool flexible_plan : {false, true}) {
        k_stream_load_put_result = TStreamLoadPutResult();
        if (flexible_plan) {
            mark_plan_flexible(&k_stream_load_put_result);
        }
        k_response_str = "";
        StreamLoadAction action(&_env, &_stream_load_orchestrator, _stream_load_executor.get(), _limiter.get(),
                                _batch_write_mgr.get());
        HttpRequest request(_evhttp_req);
        request._params.emplace(HTTP_DB_KEY, "db");
        request._params.emplace(HTTP_TABLE_KEY, "tbl");
        request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        request._headers.emplace(HttpHeaders::CONTENT_LENGTH, "0");
        request._headers.emplace(HTTP_PARTIAL_UPDATE_MODE, "flexible_row");
        request._headers.emplace(HTTP_PARTIAL_UPDATE, "true");
        request._headers.emplace(HTTP_FORMAT_KEY, "json");
        request.set_handler(&action);
        // The plan is requested while the headers are processed, so a refused plan fails on_header.
        EXPECT_EQ(flexible_plan ? 0 : -1, action.on_header(&request)) << k_response_str;
        if (flexible_plan) {
            action.handle(&request);
        }
        rapidjson::Document doc;
        doc.Parse(k_response_str.c_str());
        ASSERT_TRUE(doc.HasMember("Message")) << k_response_str;
        const bool refused = std::strstr(doc["Message"].GetString(), kRefused) != nullptr;
        EXPECT_EQ(!flexible_plan, refused) << "flexible_plan=" << flexible_plan << " -> " << k_response_str;
        if (!flexible_plan) {
            EXPECT_STREQ("Fail", doc["Status"].GetString());
        }
    }
}

} // namespace starrocks
