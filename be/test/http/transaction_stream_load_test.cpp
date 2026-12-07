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

#include "http/action/transaction_stream_load.h"

#include <event2/buffer.h>
#include <event2/http.h>
#include <event2/http_struct.h>
#include <gtest/gtest.h>
#include <rapidjson/document.h>

#include <cstring>
#include <optional>
#include <string>
#include <utility>

#include "base/metrics.h"
#include "base/testutil/assert.h"
#include "base/testutil/sync_point.h"
#include "base/uid_util.h"
#include "base/utility/defer_op.h"
#include "common/config_ingest_fwd.h"
#include "common/config_storage_fwd.h"
#include "common/status.h"
#include "common/system/cpu_info.h"
#include "compute_env/compute_env.h"
#include "compute_env/load/http_load_params.h"
#include "compute_env/load/stream_context_mgr.h"
#include "compute_env/load/stream_load_context.h"
#include "compute_env/load/stream_load_pipe.h"
#include "data_workflows/load/stream_load/stream_load_executor.h"
#include "data_workflows/load/stream_load/transaction_mgr.h"
#include "exec/exec_env.h"
#include "exec/pipeline/driver_executor_factory.h"
#include "exec/pipeline/driver_queue_factory.h"
#include "gen_cpp/FrontendService_types.h"
#include "gen_cpp/HeartbeatService_types.h"
#include "http/download_action.h"
#include "orchestration/stream_load_orchestrator.h"
#include "platform/http/http_channel.h"
#include "platform/http/http_request.h"
#include "platform/platform_env.h"
#include "runtime/runtime_env.h"

class mg_connection;

namespace starrocks {

extern void (*s_injected_send_reply)(HttpRequest*, HttpStatus, std::string_view);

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

class TransactionStreamLoadActionTest : public testing::Test {
public:
    TransactionStreamLoadActionTest() = default;
    ~TransactionStreamLoadActionTest() override = default;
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
        _transaction_mgr = std::make_unique<TransactionMgr>(&_env, _stream_load_executor.get());
        _env._refresh_service_contexts();
        ASSERT_NE(nullptr, _env.load_stream_mgr());
        ASSERT_NE(nullptr, _env.stream_context_mgr());

        _evhttp_req = evhttp_request_new(nullptr, nullptr);
        _evhttp_req->remote_host = nullptr;
    }
    void TearDown() override {
        _transaction_mgr.reset();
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
        // Expected "Status" (TStatusCode name) and a substring of "Message", only when !expect_ok.
        const char* expect_status;
        const char* expect_message;
    };
    // A non-negative `channel_id` makes the context a channel context, as for a transaction the FE plans itself.
    void run_partial_update_mode_case(const PartialUpdateModeCase& tc, int channel_id = -1);
    // Makes the mocked FE return a plan whose table sink is marked flexible, as a flexible-aware FE does.
    static void mark_plan_flexible(TStreamLoadPutResult* result) {
        auto& sink = result->params.fragment.output_sink.olap_table_sink;
        sink.__set_flexible_partial_update(true);
        result->params.fragment.output_sink.__isset.olap_table_sink = true;
        result->params.fragment.__isset.output_sink = true;
        result->params.__isset.fragment = true;
        result->__isset.params = true;
    }

protected:
    ExecEnv _env;
    ComputeEnv _compute_env;
    orchestration::StreamLoadOrchestrator _stream_load_orchestrator{&_env, nullptr};
    std::unique_ptr<StreamLoadExecutor> _stream_load_executor;
    std::unique_ptr<TransactionMgr> _transaction_mgr;
    evhttp_request* _evhttp_req = nullptr;
    MetricRegistry _metrics{"transaction_stream_load_action_test"};
    bool _owns_platform_env = false;
};

void TransactionStreamLoadActionTest::run_partial_update_mode_case(const PartialUpdateModeCase& tc, int channel_id) {
    k_response_str = "";
    k_stream_load_put_result = TStreamLoadPutResult();
    if (tc.expect_flexible) {
        mark_plan_flexible(&k_stream_load_put_result);
    }
    TransactionStreamLoadAction action(&_env, &_stream_load_orchestrator, _transaction_mgr.get());
    auto ctx = new StreamLoadContext(_env.load_stream_mgr());
    ctx->ref();
    ctx->db = "db";
    ctx->table = "tbl";
    ctx->label = "partial_update_mode";
    ctx->body_sink = std::make_shared<StreamLoadPipe>();
    if (channel_id >= 0) {
        ctx->channel_id = channel_id;
        // A channel context keeps the format of its plan, and every request has to name the same one.
        ctx->format = TFileFormatType::FORMAT_JSON;
    }
    bool remove_from_stream_context_mgr = false;
    DeferOp defer([&]() {
        if (remove_from_stream_context_mgr) {
            _env.stream_context_mgr()->remove(ctx->label);
        }
        if (ctx->unref()) {
            delete ctx;
        }
    });
    ASSERT_OK((_env.stream_context_mgr())->put(ctx->label, ctx));
    remove_from_stream_context_mgr = true;

    HttpRequest request(_evhttp_req);
    request.set_handler(&action);
    request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
    request._headers.emplace(HttpHeaders::CONTENT_LENGTH, "3");
    request._headers.emplace(HTTP_DB_KEY, ctx->db);
    request._headers.emplace(HTTP_TABLE_KEY, ctx->table);
    request._headers.emplace(HTTP_LABEL_KEY, ctx->label);
    request._headers.emplace(HTTP_PARTIAL_UPDATE_MODE, tc.mode);
    if (tc.partial_update != nullptr) {
        request._headers.emplace(HTTP_PARTIAL_UPDATE, tc.partial_update);
    }
    if (tc.format != nullptr) {
        request._headers.emplace(HTTP_FORMAT_KEY, tc.format);
    }

    if (!tc.expect_ok) {
        ASSERT_EQ(-1, action.on_header(&request)) << tc.mode;
        rapidjson::Document doc;
        doc.Parse(k_response_str.c_str());
        ASSERT_STREQ(tc.expect_status, doc["Status"].GetString()) << tc.mode;
        ASSERT_NE(nullptr, std::strstr(doc["Message"].GetString(), tc.expect_message))
                << tc.mode << " -> " << doc["Message"].GetString();
        return;
    }

    ASSERT_EQ(0, action.on_header(&request)) << tc.mode << " -> " << k_response_str;
    // Releases the context lock and sends the reply, as the real request flow does.
    action.handle(&request);
    rapidjson::Document doc;
    doc.Parse(k_response_str.c_str());
    ASSERT_STREQ("OK", doc["Status"].GetString()) << tc.mode << " -> " << k_response_str;
    // _exec_plan_fragment caches the parsed plan request on the context.
    EXPECT_EQ(tc.expect_mode_set, ctx->request.__isset.partial_update_mode) << tc.mode;
    if (tc.expect_mode_set) {
        EXPECT_EQ(tc.expect_mode, ctx->request.partial_update_mode) << tc.mode;
    }
    EXPECT_EQ(tc.expect_flexible, ctx->request.__isset.flexible_partial_update) << tc.mode;
    if (tc.expect_flexible) {
        EXPECT_TRUE(ctx->request.flexible_partial_update) << tc.mode;
    }
}

// `need_auth() == false` for both handlers is pinned in handler_required_privilege_test.cpp
// (BeHandlerNeedAuthTest.transaction_endpoints_skip_framework_auth). This file focuses on
// the txn dispatch semantics under various auth/label combinations below.

TEST_F(TransactionStreamLoadActionTest, txn_begin_no_auth) {
    TransactionManagerAction txn_action(&_env, _transaction_mgr.get());

    HttpRequest b(_evhttp_req);
    b._headers.emplace(HTTP_LABEL_KEY, "123");
    b._params.emplace(HTTP_TXN_OP_KEY, TXN_BEGIN);
    txn_action.handle(&b);

    rapidjson::Document doc;
    doc.Parse(k_response_str.c_str());
    ASSERT_STREQ("INTERNAL_ERROR", doc["Status"].GetString());
}

TEST_F(TransactionStreamLoadActionTest, txn_begin_invalid) {
    TransactionManagerAction txn_action(&_env, _transaction_mgr.get());

    {
        HttpRequest b(_evhttp_req);
        b._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        b._headers.emplace(HttpHeaders::CONTENT_LENGTH, "0");
        b._headers.emplace(HTTP_LABEL_KEY, "123");
        txn_action.handle(&b);

        rapidjson::Document doc;
        doc.Parse(k_response_str.c_str());
        ASSERT_STREQ("INVALID_ARGUMENT", doc["Status"].GetString());
    }

    {
        HttpRequest b(_evhttp_req);
        b._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        b._headers.emplace(HttpHeaders::CONTENT_LENGTH, "0");
        txn_action.handle(&b);

        rapidjson::Document doc;
        doc.Parse(k_response_str.c_str());
        ASSERT_STREQ("INVALID_ARGUMENT", doc["Status"].GetString());
    }

    {
        HttpRequest b(_evhttp_req);
        b._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        b._headers.emplace(HttpHeaders::CONTENT_LENGTH, "0");
        b._headers.emplace(HTTP_LABEL_KEY, "123");
        b._params.emplace(HTTP_TXN_OP_KEY, "xxx");
        txn_action.handle(&b);

        rapidjson::Document doc;
        doc.Parse(k_response_str.c_str());
        ASSERT_STREQ("INVALID_ARGUMENT", doc["Status"].GetString());
    }
}

TEST_F(TransactionStreamLoadActionTest, txn_begin_normal) {
    TransactionManagerAction txn_action(&_env, _transaction_mgr.get());

    HttpRequest b(_evhttp_req);
    b._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
    b._headers.emplace(HttpHeaders::CONTENT_LENGTH, "0");
    b._headers.emplace(HTTP_LABEL_KEY, "123");
    b._params.emplace(HTTP_TXN_OP_KEY, TXN_BEGIN);
    txn_action.handle(&b);

    rapidjson::Document doc;
    doc.Parse(k_response_str.c_str());
    ASSERT_STREQ("OK", doc["Status"].GetString());

    auto* val = evhttp_find_header(evhttp_request_get_output_headers(_evhttp_req), "Content-Type");
    ASSERT_NE(val, nullptr);
    ASSERT_STREQ("application/json", val);
}

TEST_F(TransactionStreamLoadActionTest, txn_commit_fail) {
    TransactionManagerAction txn_action(&_env, _transaction_mgr.get());

    {
        HttpRequest b(_evhttp_req);
        b._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        b._headers.emplace(HttpHeaders::CONTENT_LENGTH, "0");
        b._headers.emplace(HTTP_LABEL_KEY, "123");
        b._params.emplace(HTTP_TXN_OP_KEY, TXN_BEGIN);
        txn_action.handle(&b);

        rapidjson::Document doc;
        doc.Parse(k_response_str.c_str());
        ASSERT_STREQ("OK", doc["Status"].GetString());
    }

    {
        HttpRequest b(_evhttp_req);
        b._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        b._headers.emplace(HttpHeaders::CONTENT_LENGTH, "0");
        b._headers.emplace(HTTP_LABEL_KEY, "123");
        b._params.emplace(HTTP_TXN_OP_KEY, TXN_COMMIT);
        txn_action.handle(&b);

        rapidjson::Document doc;
        doc.Parse(k_response_str.c_str());
        ASSERT_STREQ("INTERNAL_ERROR", doc["Status"].GetString());
    }

    {
        HttpRequest b(_evhttp_req);
        b._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        b._headers.emplace(HttpHeaders::CONTENT_LENGTH, "0");
        b._headers.emplace(HTTP_LABEL_KEY, "123");
        b._params.emplace(HTTP_TXN_OP_KEY, TXN_COMMIT);
        txn_action.handle(&b);

        rapidjson::Document doc;
        doc.Parse(k_response_str.c_str());
        ASSERT_STREQ("TXN_NOT_EXISTS", doc["Status"].GetString());
    }
}

TEST_F(TransactionStreamLoadActionTest, txn_prepare_fail) {
    TransactionManagerAction txn_action(&_env, _transaction_mgr.get());

    {
        HttpRequest b(_evhttp_req);
        b._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        b._headers.emplace(HttpHeaders::CONTENT_LENGTH, "0");
        b._headers.emplace(HTTP_LABEL_KEY, "123");
        b._params.emplace(HTTP_TXN_OP_KEY, TXN_BEGIN);
        txn_action.handle(&b);

        rapidjson::Document doc;
        doc.Parse(k_response_str.c_str());
        ASSERT_STREQ("OK", doc["Status"].GetString());
    }

    {
        HttpRequest b(_evhttp_req);
        b._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        b._headers.emplace(HttpHeaders::CONTENT_LENGTH, "0");
        b._headers.emplace(HTTP_LABEL_KEY, "123");
        b._params.emplace(HTTP_TXN_OP_KEY, TXN_COMMIT);
        txn_action.handle(&b);

        rapidjson::Document doc;
        doc.Parse(k_response_str.c_str());
        ASSERT_STREQ("INTERNAL_ERROR", doc["Status"].GetString());
    }

    {
        HttpRequest b(_evhttp_req);
        b._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        b._headers.emplace(HttpHeaders::CONTENT_LENGTH, "0");
        b._headers.emplace(HTTP_LABEL_KEY, "123");
        b._params.emplace(HTTP_TXN_OP_KEY, TXN_PREPARE);
        txn_action.handle(&b);

        rapidjson::Document doc;
        doc.Parse(k_response_str.c_str());
        ASSERT_STREQ("TXN_NOT_EXISTS", doc["Status"].GetString());
    }
}

TEST_F(TransactionStreamLoadActionTest, txn_rollback) {
    TransactionManagerAction txn_action(&_env, _transaction_mgr.get());

    {
        HttpRequest b(_evhttp_req);
        b._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        b._headers.emplace(HttpHeaders::CONTENT_LENGTH, "0");
        b._headers.emplace(HTTP_LABEL_KEY, "123");
        b._params.emplace(HTTP_TXN_OP_KEY, TXN_BEGIN);
        txn_action.handle(&b);

        rapidjson::Document doc;
        doc.Parse(k_response_str.c_str());
        ASSERT_STREQ("OK", doc["Status"].GetString());
    }

    {
        HttpRequest b(_evhttp_req);
        b._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        b._headers.emplace(HttpHeaders::CONTENT_LENGTH, "0");
        b._headers.emplace(HTTP_LABEL_KEY, "123");
        b._params.emplace(HTTP_TXN_OP_KEY, TXN_ROLLBACK);
        txn_action.handle(&b);

        rapidjson::Document doc;
        doc.Parse(k_response_str.c_str());
        ASSERT_STREQ("OK", doc["Status"].GetString());
    }

    {
        HttpRequest b(_evhttp_req);
        b._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        b._headers.emplace(HttpHeaders::CONTENT_LENGTH, "0");
        b._headers.emplace(HTTP_LABEL_KEY, "123");
        b._params.emplace(HTTP_TXN_OP_KEY, TXN_ROLLBACK);
        txn_action.handle(&b);

        rapidjson::Document doc;
        doc.Parse(k_response_str.c_str());
        ASSERT_STREQ("TXN_NOT_EXISTS", doc["Status"].GetString());
    }
}

TEST_F(TransactionStreamLoadActionTest, txn_commit_success) {
    TransactionManagerAction txn_action(&_env, _transaction_mgr.get());

    {
        HttpRequest b(_evhttp_req);
        b._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        b._headers.emplace(HttpHeaders::CONTENT_LENGTH, "0");
        b._headers.emplace(HTTP_LABEL_KEY, "123");
        b._params.emplace(HTTP_TXN_OP_KEY, TXN_BEGIN);
        txn_action.handle(&b);

        rapidjson::Document doc;
        doc.Parse(k_response_str.c_str());
        ASSERT_STREQ("OK", doc["Status"].GetString());
    }

    {
        TransactionStreamLoadAction action(&_env, &_stream_load_orchestrator, _transaction_mgr.get());

        HttpRequest request(_evhttp_req);
        request.set_handler(&action);

        request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        request._headers.emplace(HttpHeaders::CONTENT_LENGTH, "16");
        request._headers.emplace(HTTP_LABEL_KEY, "123");
        action.on_header(&request);
        action.handle(&request);

        rapidjson::Document doc;
        doc.Parse(k_response_str.c_str());
        ASSERT_STREQ("OK", doc["Status"].GetString());
    }

    {
        HttpRequest b(_evhttp_req);
        b._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        b._headers.emplace(HttpHeaders::CONTENT_LENGTH, "0");
        b._headers.emplace(HTTP_LABEL_KEY, "123");
        b._params.emplace(HTTP_TXN_OP_KEY, TXN_COMMIT);
        txn_action.handle(&b);

        rapidjson::Document doc;
        doc.Parse(k_response_str.c_str());
        ASSERT_STREQ("OK", doc["Status"].GetString());
    }
}

// The attachment of a transaction carries the bytes of all its load requests, not only those of the last one.
TEST_F(TransactionStreamLoadActionTest, txn_prepare_reports_bytes_of_all_loads) {
    TransactionManagerAction txn_action(&_env, _transaction_mgr.get());
    {
        HttpRequest b(_evhttp_req);
        b._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        b._headers.emplace(HttpHeaders::CONTENT_LENGTH, "0");
        b._headers.emplace(HTTP_LABEL_KEY, "123");
        b._params.emplace(HTTP_TXN_OP_KEY, TXN_BEGIN);
        txn_action.handle(&b);

        rapidjson::Document doc;
        doc.Parse(k_response_str.c_str());
        ASSERT_STREQ("OK", doc["Status"].GetString());
    }

    TransactionStreamLoadAction action(&_env, &_stream_load_orchestrator, _transaction_mgr.get());
    for (const std::string content : {"abc", "defgh"}) {
        HttpRequest request(_evhttp_req);
        request.set_handler(&action);
        evbuffer_add(request.get_evhttp_request()->input_buffer, content.data(), content.size());
        request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        request._headers.emplace(HttpHeaders::CONTENT_LENGTH, std::to_string(content.size()));
        request._headers.emplace(HTTP_LABEL_KEY, "123");
        ASSERT_EQ(0, action.on_header(&request));
        action.on_chunk_data(&request);
        action.handle(&request);

        rapidjson::Document doc;
        doc.Parse(k_response_str.c_str());
        ASSERT_STREQ("OK", doc["Status"].GetString());
    }

    int64_t received_bytes = -1;
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("StreamLoadExecutor::prepare_txn::rpc");
        SyncPoint::GetInstance()->DisableProcessing();
    });
    SyncPoint::GetInstance()->SetCallBack("StreamLoadExecutor::prepare_txn::rpc", [&](void* arg) {
        auto* request = static_cast<TLoadTxnCommitRequest*>(arg);
        ASSERT_TRUE(request->__isset.txnCommitAttachment);
        received_bytes = request->txnCommitAttachment.manualLoadTxnCommitAttachment.receivedBytes;
    });

    HttpRequest b(_evhttp_req);
    b._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
    b._headers.emplace(HttpHeaders::CONTENT_LENGTH, "0");
    b._headers.emplace(HTTP_LABEL_KEY, "123");
    b._params.emplace(HTTP_TXN_OP_KEY, TXN_PREPARE);
    txn_action.handle(&b);

    rapidjson::Document doc;
    doc.Parse(k_response_str.c_str());
    ASSERT_STREQ("OK", doc["Status"].GetString());
    ASSERT_EQ(8, received_bytes);
}

// Setup transaction stream load flow for prepare testing
void setup_prepare_txn_test(TransactionManagerAction& txn_action, ExecEnv* env,
                            orchestration::StreamLoadOrchestrator* stream_load_orchestrator,
                            TransactionMgr* transaction_mgr, evhttp_request* ev_request) {
    // Begin transaction
    HttpRequest b(ev_request);
    b._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
    b._headers.emplace(HttpHeaders::CONTENT_LENGTH, "0");
    b._headers.emplace(HTTP_LABEL_KEY, "123");
    b._params.emplace(HTTP_TXN_OP_KEY, TXN_BEGIN);
    txn_action.handle(&b);

    rapidjson::Document doc;
    doc.Parse(k_response_str.c_str());
    ASSERT_STREQ("OK", doc["Status"].GetString());

    // Perform load
    TransactionStreamLoadAction action(env, stream_load_orchestrator, transaction_mgr);
    HttpRequest request(ev_request);
    request.set_handler(&action);

    request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
    request._headers.emplace(HttpHeaders::CONTENT_LENGTH, "16");
    request._headers.emplace(HTTP_LABEL_KEY, "123");
    action.on_header(&request);
    action.handle(&request);

    doc.Parse(k_response_str.c_str());
    ASSERT_STREQ("OK", doc["Status"].GetString());
}

TEST_F(TransactionStreamLoadActionTest, txn_prepared_success_without_timeout) {
    TransactionManagerAction txn_action(&_env, _transaction_mgr.get());
    setup_prepare_txn_test(txn_action, &_env, &_stream_load_orchestrator, _transaction_mgr.get(), _evhttp_req);

    // Enable sync point to capture the prepared_timeout_second value
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("StreamLoadExecutor::prepare_txn:rpc");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    SyncPoint::GetInstance()->SetCallBack("StreamLoadExecutor::prepare_txn:rpc", [&](void* arg) {
        auto* request = static_cast<TLoadTxnCommitRequest*>(arg);
        EXPECT_FALSE(request->__isset.prepared_timeout_second);
    });

    HttpRequest b(_evhttp_req);
    b._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
    b._headers.emplace(HttpHeaders::CONTENT_LENGTH, "0");
    b._headers.emplace(HTTP_LABEL_KEY, "123");
    b._params.emplace(HTTP_TXN_OP_KEY, TXN_PREPARE);
    txn_action.handle(&b);

    rapidjson::Document doc;
    doc.Parse(k_response_str.c_str());
    ASSERT_STREQ("OK", doc["Status"].GetString());
}

TEST_F(TransactionStreamLoadActionTest, txn_prepared_success_with_timeout) {
    TransactionManagerAction txn_action(&_env, _transaction_mgr.get());
    setup_prepare_txn_test(txn_action, &_env, &_stream_load_orchestrator, _transaction_mgr.get(), _evhttp_req);

    // Enable sync point to capture the prepared_timeout_second value
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("StreamLoadExecutor::prepare_txn:rpc");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    SyncPoint::GetInstance()->SetCallBack("StreamLoadExecutor::prepare_txn:rpc", [&](void* arg) {
        auto* request = static_cast<TLoadTxnCommitRequest*>(arg);
        EXPECT_TRUE(request->__isset.prepared_timeout_second);
        EXPECT_EQ(300, request->prepared_timeout_second);
    });

    HttpRequest b(_evhttp_req);
    b._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
    b._headers.emplace(HttpHeaders::CONTENT_LENGTH, "0");
    b._headers.emplace(HTTP_LABEL_KEY, "123");
    b._headers.emplace(HTTP_PREPARED_TIMEOUT, "300");
    b._params.emplace(HTTP_TXN_OP_KEY, TXN_PREPARE);
    txn_action.handle(&b);

    rapidjson::Document doc;
    doc.Parse(k_response_str.c_str());
    ASSERT_STREQ("OK", doc["Status"].GetString());
}

TEST_F(TransactionStreamLoadActionTest, txn_prepared_with_invalid_timeout) {
    TransactionManagerAction txn_action(&_env, _transaction_mgr.get());
    setup_prepare_txn_test(txn_action, &_env, &_stream_load_orchestrator, _transaction_mgr.get(), _evhttp_req);

    // Test invalid timeout format
    HttpRequest b(_evhttp_req);
    b._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
    b._headers.emplace(HttpHeaders::CONTENT_LENGTH, "0");
    b._headers.emplace(HTTP_LABEL_KEY, "123");
    b._headers.emplace(HTTP_PREPARED_TIMEOUT, "invalid_timeout");
    b._params.emplace(HTTP_TXN_OP_KEY, TXN_PREPARE);
    txn_action.handle(&b);

    rapidjson::Document doc;
    doc.Parse(k_response_str.c_str());
    ASSERT_STREQ("INVALID_ARGUMENT", doc["Status"].GetString());
    ASSERT_NE(nullptr, std::strstr(doc["Message"].GetString(), "Invalid prepared_timeout: invalid_timeout"));
}

TEST_F(TransactionStreamLoadActionTest, txn_prepared_with_negative_timeout) {
    TransactionManagerAction txn_action(&_env, _transaction_mgr.get());
    setup_prepare_txn_test(txn_action, &_env, &_stream_load_orchestrator, _transaction_mgr.get(), _evhttp_req);

    // Test negative timeout value
    HttpRequest b(_evhttp_req);
    b._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
    b._headers.emplace(HttpHeaders::CONTENT_LENGTH, "0");
    b._headers.emplace(HTTP_LABEL_KEY, "123");
    b._headers.emplace(HTTP_PREPARED_TIMEOUT, "-1");
    b._params.emplace(HTTP_TXN_OP_KEY, TXN_PREPARE);
    txn_action.handle(&b);

    rapidjson::Document doc;
    doc.Parse(k_response_str.c_str());
    ASSERT_STREQ("INVALID_ARGUMENT", doc["Status"].GetString());
    ASSERT_NE(nullptr, std::strstr(doc["Message"].GetString(), "Invalid prepared_timeout: -1"));
}

TEST_F(TransactionStreamLoadActionTest, txn_prepared_with_zero_timeout) {
    TransactionManagerAction txn_action(&_env, _transaction_mgr.get());
    setup_prepare_txn_test(txn_action, &_env, &_stream_load_orchestrator, _transaction_mgr.get(), _evhttp_req);

    // Test zero timeout value
    HttpRequest b(_evhttp_req);
    b._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
    b._headers.emplace(HttpHeaders::CONTENT_LENGTH, "0");
    b._headers.emplace(HTTP_LABEL_KEY, "123");
    b._headers.emplace(HTTP_PREPARED_TIMEOUT, "0");
    b._params.emplace(HTTP_TXN_OP_KEY, TXN_PREPARE);
    txn_action.handle(&b);

    rapidjson::Document doc;
    doc.Parse(k_response_str.c_str());
    ASSERT_STREQ("INVALID_ARGUMENT", doc["Status"].GetString());
    ASSERT_NE(nullptr, std::strstr(doc["Message"].GetString(), "Invalid prepared_timeout: 0"));
}

TEST_F(TransactionStreamLoadActionTest, txn_put_fail) {
    TransactionManagerAction txn_action(&_env, _transaction_mgr.get());

    {
        HttpRequest b(_evhttp_req);
        b._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        b._headers.emplace(HttpHeaders::CONTENT_LENGTH, "0");
        b._headers.emplace(HTTP_LABEL_KEY, "123");
        b._params.emplace(HTTP_TXN_OP_KEY, TXN_BEGIN);
        txn_action.handle(&b);

        rapidjson::Document doc;
        doc.Parse(k_response_str.c_str());
        ASSERT_STREQ("OK", doc["Status"].GetString());
    }

    {
        TransactionStreamLoadAction action(&_env, &_stream_load_orchestrator, _transaction_mgr.get());

        HttpRequest request(_evhttp_req);
        request.set_handler(&action);

        request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        request._headers.emplace(HttpHeaders::CONTENT_LENGTH, "16");
        request._headers.emplace(HTTP_LABEL_KEY, "123");
        Status status = Status::InternalError("TestFail");
        status.to_thrift(&k_stream_load_put_result.status);
        action.on_header(&request);

        rapidjson::Document doc;
        doc.Parse(k_response_str.c_str());
        ASSERT_STREQ("INTERNAL_ERROR", doc["Status"].GetString());
    }

    {
        HttpRequest b(_evhttp_req);
        b._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        b._headers.emplace(HttpHeaders::CONTENT_LENGTH, "0");
        b._headers.emplace(HTTP_LABEL_KEY, "123");
        b._params.emplace(HTTP_TXN_OP_KEY, TXN_COMMIT);
        txn_action.handle(&b);

        rapidjson::Document doc;
        doc.Parse(k_response_str.c_str());
        ASSERT_STREQ("TXN_NOT_EXISTS", doc["Status"].GetString());
    }
}

TEST_F(TransactionStreamLoadActionTest, txn_commit_fe_fail) {
    TransactionManagerAction txn_action(&_env, _transaction_mgr.get());

    {
        HttpRequest b(_evhttp_req);
        b._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        b._headers.emplace(HttpHeaders::CONTENT_LENGTH, "0");
        b._headers.emplace(HTTP_LABEL_KEY, "123");
        b._params.emplace(HTTP_TXN_OP_KEY, TXN_BEGIN);
        txn_action.handle(&b);

        rapidjson::Document doc;
        doc.Parse(k_response_str.c_str());
        ASSERT_STREQ("OK", doc["Status"].GetString());
    }

    {
        TransactionStreamLoadAction action(&_env, &_stream_load_orchestrator, _transaction_mgr.get());

        HttpRequest request(_evhttp_req);
        request.set_handler(&action);

        request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        request._headers.emplace(HttpHeaders::CONTENT_LENGTH, "16");
        request._headers.emplace(HTTP_LABEL_KEY, "123");
        action.on_header(&request);
        action.handle(&request);

        rapidjson::Document doc;
        doc.Parse(k_response_str.c_str());
        ASSERT_STREQ("OK", doc["Status"].GetString());
    }

    {
        HttpRequest b(_evhttp_req);
        b._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        b._headers.emplace(HttpHeaders::CONTENT_LENGTH, "0");
        b._headers.emplace(HTTP_LABEL_KEY, "123");
        b._params.emplace(HTTP_TXN_OP_KEY, TXN_COMMIT);
        Status status = Status::InternalError("TestFail");
        status.to_thrift(&k_stream_load_commit_result.status);
        txn_action.handle(&b);

        rapidjson::Document doc;
        doc.Parse(k_response_str.c_str());
        ASSERT_STREQ("INTERNAL_ERROR", doc["Status"].GetString());
    }
}

TEST_F(TransactionStreamLoadActionTest, txn_prepare_fe_fail) {
    TransactionManagerAction txn_action(&_env, _transaction_mgr.get());

    {
        HttpRequest b(_evhttp_req);
        b._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        b._headers.emplace(HttpHeaders::CONTENT_LENGTH, "0");
        b._headers.emplace(HTTP_LABEL_KEY, "123");
        b._params.emplace(HTTP_TXN_OP_KEY, TXN_BEGIN);
        txn_action.handle(&b);

        rapidjson::Document doc;
        doc.Parse(k_response_str.c_str());
        ASSERT_STREQ("OK", doc["Status"].GetString());
    }

    {
        TransactionStreamLoadAction action(&_env, &_stream_load_orchestrator, _transaction_mgr.get());

        HttpRequest request(_evhttp_req);
        request.set_handler(&action);

        request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        request._headers.emplace(HttpHeaders::CONTENT_LENGTH, "16");
        request._headers.emplace(HTTP_LABEL_KEY, "123");
        action.on_header(&request);
        action.handle(&request);

        rapidjson::Document doc;
        doc.Parse(k_response_str.c_str());
        ASSERT_STREQ("OK", doc["Status"].GetString());
    }

    {
        HttpRequest b(_evhttp_req);
        b._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        b._headers.emplace(HttpHeaders::CONTENT_LENGTH, "0");
        b._headers.emplace(HTTP_LABEL_KEY, "123");
        b._params.emplace(HTTP_TXN_OP_KEY, TXN_PREPARE);
        Status status = Status::InternalError("TestFail");
        status.to_thrift(&k_stream_load_commit_result.status);
        txn_action.handle(&b);

        rapidjson::Document doc;
        doc.Parse(k_response_str.c_str());
        ASSERT_STREQ("INTERNAL_ERROR", doc["Status"].GetString());
    }
}

TEST_F(TransactionStreamLoadActionTest, txn_begin_fe_fail) {
    TransactionManagerAction txn_action(&_env, _transaction_mgr.get());

    {
        HttpRequest b(_evhttp_req);
        b._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        b._headers.emplace(HttpHeaders::CONTENT_LENGTH, "0");
        b._headers.emplace(HTTP_LABEL_KEY, "123");
        b._params.emplace(HTTP_TXN_OP_KEY, TXN_BEGIN);
        Status status = Status::InternalError("TestFail");
        status.to_thrift(&k_stream_load_begin_result.status);
        txn_action.handle(&b);

        rapidjson::Document doc;
        doc.Parse(k_response_str.c_str());
        ASSERT_STREQ("INTERNAL_ERROR", doc["Status"].GetString());
    }
}

TEST_F(TransactionStreamLoadActionTest, txn_plan_fail) {
    TransactionManagerAction txn_action(&_env, _transaction_mgr.get());

    {
        HttpRequest b(_evhttp_req);
        b._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        b._headers.emplace(HttpHeaders::CONTENT_LENGTH, "0");
        b._headers.emplace(HTTP_LABEL_KEY, "123");
        b._params.emplace(HTTP_TXN_OP_KEY, TXN_BEGIN);
        txn_action.handle(&b);

        rapidjson::Document doc;
        doc.Parse(k_response_str.c_str());
        ASSERT_STREQ("OK", doc["Status"].GetString());
    }

    {
        SyncPoint::GetInstance()->EnableProcessing();
        SyncPoint::GetInstance()->SetCallBack("StreamLoadExecutor::execute_plan_fragment:1",
                                              [](void* arg) { *(Status*)arg = Status::InternalError("TestFail"); });
        TransactionStreamLoadAction action(&_env, &_stream_load_orchestrator, _transaction_mgr.get());

        HttpRequest request(_evhttp_req);
        request.set_handler(&action);

        request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        request._headers.emplace(HttpHeaders::CONTENT_LENGTH, "16");
        request._headers.emplace(HTTP_LABEL_KEY, "123");
        action.on_header(&request);
        action.handle(&request);

        rapidjson::Document doc;
        doc.Parse(k_response_str.c_str());
        ASSERT_STREQ("OK", doc["Status"].GetString());

        SyncPoint::GetInstance()->ClearCallBack("StreamLoadExecutor::execute_plan_fragment:1");
        SyncPoint::GetInstance()->DisableProcessing();
    }
}

TEST_F(TransactionStreamLoadActionTest, txn_list) {
    TransactionManagerAction txn_action(&_env, _transaction_mgr.get());

    {
        HttpRequest b(_evhttp_req);
        b._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        b._headers.emplace(HttpHeaders::CONTENT_LENGTH, "0");
        b._headers.emplace(HTTP_LABEL_KEY, "123");
        b._params.emplace(HTTP_TXN_OP_KEY, TXN_BEGIN);
        txn_action.handle(&b);

        rapidjson::Document doc;
        doc.Parse(k_response_str.c_str());
        ASSERT_STREQ("OK", doc["Status"].GetString());
    }

    {
        HttpRequest b(_evhttp_req);
        b._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        b._headers.emplace(HttpHeaders::CONTENT_LENGTH, "0");
        b._params.emplace(HTTP_TXN_OP_KEY, TXN_LIST);
        txn_action.handle(&b);

        rapidjson::Document doc;
        doc.Parse(k_response_str.c_str());
        ASSERT_STREQ("OK", doc["Status"].GetString());
        ASSERT_STREQ("123", doc["Label"].GetString());
    }
}

TEST_F(TransactionStreamLoadActionTest, txn_idle_timeout) {
    TransactionManagerAction txn_action(&_env, _transaction_mgr.get());

    {
        HttpRequest b(_evhttp_req);
        b._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        b._headers.emplace(HttpHeaders::CONTENT_LENGTH, "0");
        b._headers.emplace(HTTP_LABEL_KEY, "123");
        b._headers.emplace(HTTP_IDLE_TRANSACTION_TIMEOUT, "1");
        b._params.emplace(HTTP_TXN_OP_KEY, TXN_BEGIN);
        txn_action.handle(&b);

        rapidjson::Document doc;
        doc.Parse(k_response_str.c_str());
        ASSERT_STREQ("OK", doc["Status"].GetString());
    }

    sleep(4);

    {
        TransactionStreamLoadAction action(&_env, &_stream_load_orchestrator, _transaction_mgr.get());

        HttpRequest request(_evhttp_req);
        request.set_handler(&action);

        request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        request._headers.emplace(HttpHeaders::CONTENT_LENGTH, "16");
        request._headers.emplace(HTTP_LABEL_KEY, "123");
        action.on_header(&request);
        action.handle(&request);

        rapidjson::Document doc;
        doc.Parse(k_response_str.c_str());
        ASSERT_STREQ("TXN_NOT_EXISTS", doc["Status"].GetString());
    }
}

TEST_F(TransactionStreamLoadActionTest, txn_not_same_load) {
    TransactionManagerAction txn_action(&_env, _transaction_mgr.get());

    {
        HttpRequest b(_evhttp_req);
        b._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        b._headers.emplace(HttpHeaders::CONTENT_LENGTH, "0");
        b._headers.emplace(HTTP_DB_KEY, "db");
        b._headers.emplace(HTTP_LABEL_KEY, "123");
        b._params.emplace(HTTP_TXN_OP_KEY, TXN_BEGIN);
        txn_action.handle(&b);

        rapidjson::Document doc;
        doc.Parse(k_response_str.c_str());
        ASSERT_STREQ("OK", doc["Status"].GetString());
    }

    TransactionStreamLoadAction action(&_env, &_stream_load_orchestrator, _transaction_mgr.get());
    {
        HttpRequest request(_evhttp_req);
        request.set_handler(&action);

        request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        request._headers.emplace(HttpHeaders::CONTENT_LENGTH, "16");
        request._headers.emplace(HTTP_DB_KEY, "db");
        request._headers.emplace(HTTP_LABEL_KEY, "123");
        request._headers.emplace(HTTP_COLUMN_SEPARATOR, "|");
        action.on_header(&request);
        action.handle(&request);

        rapidjson::Document doc;
        doc.Parse(k_response_str.c_str());
        ASSERT_STREQ("OK", doc["Status"].GetString());
    }

    {
        HttpRequest request(_evhttp_req);
        request.set_handler(&action);

        request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        request._headers.emplace(HttpHeaders::CONTENT_LENGTH, "16");
        request._headers.emplace(HTTP_DB_KEY, "db");
        request._headers.emplace(HTTP_LABEL_KEY, "123");
        request._headers.emplace(HTTP_COLUMN_SEPARATOR, "|");
        action.on_header(&request);
        action.handle(&request);

        rapidjson::Document doc;
        doc.Parse(k_response_str.c_str());
        ASSERT_STREQ("OK", doc["Status"].GetString());
    }

    {
        HttpRequest request(_evhttp_req);
        request.set_handler(&action);

        request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        request._headers.emplace(HttpHeaders::CONTENT_LENGTH, "16");
        request._headers.emplace(HTTP_DB_KEY, "db");
        request._headers.emplace(HTTP_LABEL_KEY, "123");
        request._headers.emplace(HTTP_COLUMN_SEPARATOR, ",");
        ASSERT_EQ(-1, action.on_header(&request));
    }
}

#define SET_MEMORY_LIMIT_EXCEEDED(stmt)                                                            \
    do {                                                                                           \
        DeferOp defer([]() {                                                                       \
            SyncPoint::GetInstance()->ClearCallBack("ByteBuffer::allocate_with_tracker");          \
            SyncPoint::GetInstance()->DisableProcessing();                                         \
        });                                                                                        \
        SyncPoint::GetInstance()->EnableProcessing();                                              \
        SyncPoint::GetInstance()->SetCallBack("ByteBuffer::allocate_with_tracker", [](void* arg) { \
            *((Status*)arg) = Status::MemoryLimitExceeded("TestFail");                             \
        });                                                                                        \
        { stmt; }                                                                                  \
    } while (0)

TEST_F(TransactionStreamLoadActionTest, huge_malloc) {
    TransactionStreamLoadAction action(&_env, &_stream_load_orchestrator, _transaction_mgr.get());
    auto ctx = new StreamLoadContext(_env.load_stream_mgr());
    ctx->db = "db";
    ctx->table = "tbl";
    ctx->label = "huge_malloc";
    ctx->ref();
    ctx->body_sink = std::make_shared<StreamLoadPipe>();
    bool remove_from_stream_context_mgr = false;
    DeferOp defer([&]() {
        if (remove_from_stream_context_mgr) {
            _env.stream_context_mgr()->remove(ctx->label);
        }
        if (ctx->unref()) {
            delete ctx;
        }
    });
    ASSERT_OK((_env.stream_context_mgr())->put(ctx->label, ctx));
    remove_from_stream_context_mgr = true;

    HttpRequest request(_evhttp_req);
    request.set_handler(&action);
    std::string content = "abc";

    auto evb = request.get_evhttp_request()->input_buffer;
    request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
    request._headers.emplace(HttpHeaders::CONTENT_LENGTH, "16");
    request._headers.emplace(HTTP_DB_KEY, ctx->db);
    request._headers.emplace(HTTP_TABLE_KEY, ctx->table);
    request._headers.emplace(HTTP_LABEL_KEY, ctx->label);
    ASSERT_EQ(0, action.on_header(&request));

    evbuffer_add(evb, content.data(), content.size());
    SET_MEMORY_LIMIT_EXCEEDED({
        ctx->status = Status::OK();
        action.on_chunk_data(&request);
        ASSERT_TRUE(ctx->status.is_mem_limit_exceeded());
    });
    ctx->status = Status::OK();
    action.on_chunk_data(&request);
    ASSERT_TRUE(ctx->status.ok());

    evbuffer_add(evb, content.data(), content.size());
    SET_MEMORY_LIMIT_EXCEEDED({
        ctx->buffer = ByteBufferPtr(new ByteBuffer(1));
        ctx->status = Status::OK();
        action.on_chunk_data(&request);
        ASSERT_TRUE(ctx->status.is_mem_limit_exceeded());
        ctx->buffer = nullptr;
    });
    ctx->buffer = ByteBufferPtr(new ByteBuffer(1));
    ctx->status = Status::OK();
    action.on_chunk_data(&request);
    ASSERT_TRUE(ctx->status.ok());
    ctx->buffer = nullptr;

    evbuffer_add(evb, content.data(), content.size());
    auto old_format = ctx->format;
    SET_MEMORY_LIMIT_EXCEEDED({
        ctx->format = TFileFormatType::FORMAT_JSON;
        ctx->buffer = ByteBufferPtr(new ByteBuffer(1));
        ctx->status = Status::OK();
        action.on_chunk_data(&request);
        ASSERT_TRUE(ctx->status.is_mem_limit_exceeded());
        ctx->buffer = nullptr;
    });
    ctx->format = TFileFormatType::FORMAT_JSON;
    ctx->buffer = ByteBufferPtr(new ByteBuffer(1));
    ctx->status = Status::OK();
    action.on_chunk_data(&request);
    ASSERT_TRUE(ctx->status.ok());
    ctx->buffer = nullptr;
    ctx->format = old_format;
}

TEST_F(TransactionStreamLoadActionTest, release_resource_for_success_request) {
    TransactionStreamLoadAction action(&_env, &_stream_load_orchestrator, _transaction_mgr.get());
    auto ctx = new StreamLoadContext(_env.load_stream_mgr());
    ctx->ref();
    ctx->db = "db";
    ctx->table = "tbl";
    ctx->label = "release_resource_for_success_request";
    ctx->body_sink = std::make_shared<StreamLoadPipe>();
    bool remove_from_stream_context_mgr = false;
    DeferOp defer([&]() {
        if (remove_from_stream_context_mgr) {
            _env.stream_context_mgr()->remove(ctx->label);
        }
        if (ctx->unref()) {
            delete ctx;
        }
    });
    ASSERT_OK((_env.stream_context_mgr())->put(ctx->label, ctx));
    remove_from_stream_context_mgr = true;
    ASSERT_TRUE(ctx->lock.try_lock());
    ctx->lock.unlock();

    // normal request
    {
        k_response_str = "";
        HttpRequest request(_evhttp_req);
        request.set_handler(&action);
        std::string content = "abc";
        auto evb = request.get_evhttp_request()->input_buffer;
        evbuffer_add(evb, content.data(), content.size());
        request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        request._headers.emplace(HttpHeaders::CONTENT_LENGTH, std::to_string(content.length()));
        request._headers.emplace(HTTP_DB_KEY, ctx->db);
        request._headers.emplace(HTTP_TABLE_KEY, ctx->table);
        request._headers.emplace(HTTP_LABEL_KEY, ctx->label);
        ASSERT_EQ(0, action.on_header(&request));
        ASSERT_EQ(3, ctx->num_refs());
        ASSERT_FALSE(ctx->lock.try_lock());
        ASSERT_TRUE(k_response_str.empty());
        action.on_chunk_data(&request);
        ASSERT_EQ(3, ctx->num_refs());
        ASSERT_FALSE(ctx->lock.try_lock());
        SyncPoint::GetInstance()->EnableProcessing();
        DeferOp defer([]() {
            SyncPoint::GetInstance()->ClearCallBack("TransactionStreamLoad::send_reply");
            SyncPoint::GetInstance()->DisableProcessing();
        });
        SyncPoint::GetInstance()->SetCallBack("TransactionStreamLoad::send_reply", [&](void* arg) {
            ASSERT_EQ(2, ctx->num_refs());
            ASSERT_TRUE(ctx->lock.try_lock());
            ctx->lock.unlock();
        });
        action.handle(&request);
        rapidjson::Document doc;
        doc.Parse(k_response_str.c_str());
        ASSERT_STREQ("OK", doc["Status"].GetString());
    }
    ASSERT_EQ(2, ctx->num_refs());
    ASSERT_TRUE(ctx->lock.try_lock());
    ctx->lock.unlock();
}

TEST_F(TransactionStreamLoadActionTest, release_resource_for_on_header_failure) {
    TransactionStreamLoadAction action(&_env, &_stream_load_orchestrator, _transaction_mgr.get());
    auto ctx = new StreamLoadContext(_env.load_stream_mgr());
    ctx->ref();
    ctx->db = "db";
    ctx->table = "tbl";
    ctx->label = "release_resource_for_on_header_failure";
    ctx->body_sink = std::make_shared<StreamLoadPipe>();
    bool remove_from_stream_context_mgr = false;
    DeferOp defer([&]() {
        if (remove_from_stream_context_mgr) {
            _env.stream_context_mgr()->remove(ctx->label);
        }
        if (ctx->unref()) {
            delete ctx;
        }
    });
    ASSERT_OK((_env.stream_context_mgr())->put(ctx->label, ctx));
    remove_from_stream_context_mgr = true;
    ASSERT_TRUE(ctx->lock.try_lock());
    ctx->lock.unlock();

    // on_header fail because of invalid format
    {
        k_response_str = "";
        HttpRequest request(_evhttp_req);
        request.set_handler(&action);
        std::string content = "abc";
        auto evb = request.get_evhttp_request()->input_buffer;
        evbuffer_add(evb, content.data(), content.size());
        request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        request._headers.emplace(HttpHeaders::CONTENT_LENGTH, std::to_string(content.length()));
        request._headers.emplace(HTTP_DB_KEY, ctx->db);
        request._headers.emplace(HTTP_TABLE_KEY, ctx->table);
        request._headers.emplace(HTTP_LABEL_KEY, ctx->label);
        request._headers.emplace(HTTP_FORMAT_KEY, "unknown");
        SyncPoint::GetInstance()->EnableProcessing();
        DeferOp defer([]() {
            SyncPoint::GetInstance()->ClearCallBack("TransactionStreamLoad::send_reply");
            SyncPoint::GetInstance()->DisableProcessing();
        });
        SyncPoint::GetInstance()->SetCallBack("TransactionStreamLoad::send_reply", [&](void* arg) {
            ASSERT_EQ(3, ctx->num_refs());
            ASSERT_TRUE(ctx->lock.try_lock());
            ctx->lock.unlock();
        });
        ASSERT_EQ(-1, action.on_header(&request));
        rapidjson::Document doc;
        doc.Parse(k_response_str.c_str());
        ASSERT_STREQ("INTERNAL_ERROR", doc["Status"].GetString());
        ASSERT_NE(nullptr, std::strstr(doc["Message"].GetString(), "unknown data format, format=unknown"));
    }
    ASSERT_EQ(2, ctx->num_refs());
    ASSERT_TRUE(ctx->lock.try_lock());
    ctx->lock.unlock();
}

TEST_F(TransactionStreamLoadActionTest, on_header_invalid_envelope) {
    TransactionStreamLoadAction action(&_env, &_stream_load_orchestrator, _transaction_mgr.get());
    auto ctx = new StreamLoadContext(_env.load_stream_mgr());
    ctx->ref();
    ctx->db = "db";
    ctx->table = "tbl";
    ctx->label = "invalid_envelope";
    ctx->body_sink = std::make_shared<StreamLoadPipe>();
    bool remove_from_stream_context_mgr = false;
    DeferOp defer([&]() {
        if (remove_from_stream_context_mgr) {
            _env.stream_context_mgr()->remove(ctx->label);
        }
        if (ctx->unref()) {
            delete ctx;
        }
    });
    ASSERT_OK((_env.stream_context_mgr())->put(ctx->label, ctx));
    remove_from_stream_context_mgr = true;

    HttpRequest request(_evhttp_req);
    request.set_handler(&action);
    request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
    request._headers.emplace(HttpHeaders::CONTENT_LENGTH, "3");
    request._headers.emplace(HTTP_DB_KEY, ctx->db);
    request._headers.emplace(HTTP_TABLE_KEY, ctx->table);
    request._headers.emplace(HTTP_LABEL_KEY, ctx->label);
    request._headers.emplace(HTTP_FORMAT_KEY, "json");
    request._headers.emplace(HTTP_ENVELOPE, "custom");

    ASSERT_EQ(-1, action.on_header(&request));

    rapidjson::Document doc;
    doc.Parse(k_response_str.c_str());
    ASSERT_STREQ("INVALID_ARGUMENT", doc["Status"].GetString());
    ASSERT_NE(nullptr, std::strstr(doc["Message"].GetString(), "Unknown envelope type: custom"));
}

// log_rejected_record_num is parsed on the transaction path as on the streaming path, and the plan request carries it
// to the FE. Without it the FE plans the load with 0 and the compute nodes record none of its rejected rows.
TEST_F(TransactionStreamLoadActionTest, on_header_log_rejected_record_num) {
    struct Case {
        const char* value; // nullptr leaves the header out of the request
        bool expect_ok;
        bool expect_set;
        int64_t expect_value;
        const char* expect_message; // a substring of "Message" when !expect_ok ("Status" is then INVALID_ARGUMENT)
    };
    const Case test_cases[] = {
            {nullptr, true, false, 0, nullptr},
            {"-1", true, true, -1, nullptr},
            {"0", true, true, 0, nullptr},
            {"10", true, true, 10, nullptr},
            {"-2", false, false, 0, "log_rejected_record_num must be equal or greater than -1"},
            {"abc", false, false, 0, "Invalid parameter log_rejected_record_num"},
    };
    for (const auto& tc : test_cases) {
        const std::string value = tc.value == nullptr ? "<none>" : tc.value;
        k_response_str = "";
        TransactionStreamLoadAction action(&_env, &_stream_load_orchestrator, _transaction_mgr.get());
        auto ctx = new StreamLoadContext(_env.load_stream_mgr());
        ctx->ref();
        ctx->db = "db";
        ctx->table = "tbl";
        ctx->label = "log_rejected_record_num";
        ctx->body_sink = std::make_shared<StreamLoadPipe>();
        bool remove_from_stream_context_mgr = false;
        DeferOp defer([&]() {
            if (remove_from_stream_context_mgr) {
                _env.stream_context_mgr()->remove(ctx->label);
            }
            if (ctx->unref()) {
                delete ctx;
            }
        });
        ASSERT_OK((_env.stream_context_mgr())->put(ctx->label, ctx));
        remove_from_stream_context_mgr = true;

        HttpRequest request(_evhttp_req);
        request.set_handler(&action);
        request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        request._headers.emplace(HttpHeaders::CONTENT_LENGTH, "3");
        request._headers.emplace(HTTP_DB_KEY, ctx->db);
        request._headers.emplace(HTTP_TABLE_KEY, ctx->table);
        request._headers.emplace(HTTP_LABEL_KEY, ctx->label);
        request._headers.emplace(HTTP_FORMAT_KEY, "json");
        if (tc.value != nullptr) {
            request._headers.emplace(HTTP_LOG_REJECTED_RECORD_NUM, tc.value);
        }

        if (!tc.expect_ok) {
            ASSERT_EQ(-1, action.on_header(&request)) << value;
            rapidjson::Document doc;
            doc.Parse(k_response_str.c_str());
            ASSERT_STREQ("INVALID_ARGUMENT", doc["Status"].GetString()) << value;
            ASSERT_NE(nullptr, std::strstr(doc["Message"].GetString(), tc.expect_message))
                    << value << " -> " << doc["Message"].GetString();
            continue;
        }

        ASSERT_EQ(0, action.on_header(&request)) << value << " -> " << k_response_str;
        // Releases the context lock and sends the reply, as the real request flow does.
        action.handle(&request);
        rapidjson::Document doc;
        doc.Parse(k_response_str.c_str());
        ASSERT_STREQ("OK", doc["Status"].GetString()) << value << " -> " << k_response_str;
        // _exec_plan_fragment caches on the context the plan request it sends to the FE.
        EXPECT_EQ(tc.expect_set, ctx->request.__isset.log_rejected_record_num) << value;
        if (tc.expect_set) {
            EXPECT_EQ(tc.expect_value, ctx->request.log_rejected_record_num) << value;
        }
    }
}

TEST_F(TransactionStreamLoadActionTest, release_resource_for_not_handle) {
    TransactionStreamLoadAction action(&_env, &_stream_load_orchestrator, _transaction_mgr.get());
    auto ctx = new StreamLoadContext(_env.load_stream_mgr());
    ctx->ref();
    ctx->db = "db";
    ctx->table = "tbl";
    ctx->label = "release_resource_for_not_handle";
    ctx->body_sink = std::make_shared<StreamLoadPipe>();
    bool remove_from_stream_context_mgr = false;
    DeferOp defer([&]() {
        if (remove_from_stream_context_mgr) {
            _env.stream_context_mgr()->remove(ctx->label);
        }
        if (ctx->unref()) {
            delete ctx;
        }
    });
    ASSERT_OK((_env.stream_context_mgr())->put(ctx->label, ctx));
    remove_from_stream_context_mgr = true;
    ASSERT_TRUE(ctx->lock.try_lock());
    ctx->lock.unlock();

    // skip on_chunk_data and handle
    {
        k_response_str = "";
        HttpRequest request(_evhttp_req);
        request.set_handler(&action);
        std::string content = "abc";
        auto evb = request.get_evhttp_request()->input_buffer;
        evbuffer_add(evb, content.data(), content.size());
        request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        request._headers.emplace(HttpHeaders::CONTENT_LENGTH, std::to_string(content.length()));
        request._headers.emplace(HTTP_DB_KEY, ctx->db);
        request._headers.emplace(HTTP_TABLE_KEY, ctx->table);
        request._headers.emplace(HTTP_LABEL_KEY, ctx->label);
        ASSERT_EQ(0, action.on_header(&request));
        ASSERT_EQ(3, ctx->num_refs());
        ASSERT_FALSE(ctx->lock.try_lock());
        ASSERT_TRUE(k_response_str.empty());
    }
    ASSERT_EQ(2, ctx->num_refs());
    ASSERT_TRUE(ctx->lock.try_lock());
    ctx->lock.unlock();
}

TEST_F(TransactionStreamLoadActionTest, stream_load_put_rpc_timeout_setting) {
    // Test cases: {label, timeout_header, expected_timeout_ms}
    struct TestCase {
        const char* label;
        const char* timeout_header;
        int32_t expected_timeout_ms;
    };
    TestCase test_cases[] = {
            {"rpc_timeout_default", nullptr, config::stream_load_thrift_rpc_timeout_ms}, // default timeout
            {"rpc_timeout_custom", "30", 15000}, // custom timeout: 30s -> 15000ms
    };

    for (const auto& tc : test_cases) {
        TransactionManagerAction txn_action(&_env, _transaction_mgr.get());
        HttpRequest begin_req(_evhttp_req);
        begin_req._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        begin_req._headers.emplace(HttpHeaders::CONTENT_LENGTH, "0");
        begin_req._headers.emplace(HTTP_LABEL_KEY, tc.label);
        if (tc.timeout_header != nullptr) {
            begin_req._headers.emplace(HTTP_TIMEOUT, tc.timeout_header);
        }
        begin_req._params.emplace(HTTP_TXN_OP_KEY, TXN_BEGIN);
        txn_action.handle(&begin_req);

        rapidjson::Document doc;
        doc.Parse(k_response_str.c_str());
        ASSERT_STREQ("OK", doc["Status"].GetString());

        SyncPoint::GetInstance()->EnableProcessing();
        DeferOp defer([]() {
            SyncPoint::GetInstance()->ClearCallBack("TransactionStreamLoadAction::_exec_plan_fragment::rpc_timeout");
            SyncPoint::GetInstance()->DisableProcessing();
        });

        int32_t captured_timeout = -1;
        SyncPoint::GetInstance()->SetCallBack("TransactionStreamLoadAction::_exec_plan_fragment::rpc_timeout",
                                              [&](void* arg) {
                                                  auto* request = static_cast<TStreamLoadPutRequest*>(arg);
                                                  captured_timeout = request->thrift_rpc_timeout_ms;
                                              });

        TransactionStreamLoadAction action(&_env, &_stream_load_orchestrator, _transaction_mgr.get());
        HttpRequest request(_evhttp_req);
        request.set_handler(&action);
        request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        request._headers.emplace(HttpHeaders::CONTENT_LENGTH, "16");
        request._headers.emplace(HTTP_LABEL_KEY, tc.label);
        action.on_header(&request);
        action.handle(&request);

        EXPECT_EQ(tc.expected_timeout_ms, captured_timeout);
    }
}

// The partial_update header used to be compared byte-exactly against "true", so "TRUE" (the
// casing the docs list as valid) or any other casing of true silently turned a partial update
// into a full upsert.
TEST_F(TransactionStreamLoadActionTest, partial_update_header_case_insensitive) {
    struct TestCase {
        const char* label;
        const char* header_value; // nullptr means the header is absent
        bool expected_partial_update;
    };
    TestCase test_cases[] = {
            {"partial_update_absent", nullptr, false},      {"partial_update_lower_true", "true", true},
            {"partial_update_upper_true", "TRUE", true},    {"partial_update_mixed_true", "True", true},
            {"partial_update_lower_false", "false", false}, {"partial_update_upper_false", "FALSE", false},
    };

    for (const auto& tc : test_cases) {
        TransactionManagerAction txn_action(&_env, _transaction_mgr.get());
        HttpRequest begin_req(_evhttp_req);
        begin_req._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        begin_req._headers.emplace(HttpHeaders::CONTENT_LENGTH, "0");
        begin_req._headers.emplace(HTTP_LABEL_KEY, tc.label);
        begin_req._params.emplace(HTTP_TXN_OP_KEY, TXN_BEGIN);
        txn_action.handle(&begin_req);

        rapidjson::Document doc;
        doc.Parse(k_response_str.c_str());
        ASSERT_STREQ("OK", doc["Status"].GetString()) << tc.label;

        SyncPoint::GetInstance()->EnableProcessing();
        DeferOp defer([]() {
            SyncPoint::GetInstance()->ClearCallBack("TransactionStreamLoadAction::_exec_plan_fragment::rpc_timeout");
            SyncPoint::GetInstance()->DisableProcessing();
        });

        bool captured = false;
        bool captured_partial_update = !tc.expected_partial_update;
        SyncPoint::GetInstance()->SetCallBack("TransactionStreamLoadAction::_exec_plan_fragment::rpc_timeout",
                                              [&](void* arg) {
                                                  auto* request = static_cast<TStreamLoadPutRequest*>(arg);
                                                  captured = true;
                                                  captured_partial_update = request->partial_update;
                                              });

        TransactionStreamLoadAction action(&_env, &_stream_load_orchestrator, _transaction_mgr.get());
        HttpRequest request(_evhttp_req);
        request.set_handler(&action);
        request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        request._headers.emplace(HttpHeaders::CONTENT_LENGTH, "16");
        request._headers.emplace(HTTP_LABEL_KEY, tc.label);
        if (tc.header_value != nullptr) {
            request._headers.emplace(HTTP_PARTIAL_UPDATE, tc.header_value);
        }
        action.on_header(&request);
        action.handle(&request);

        EXPECT_TRUE(captured) << tc.label;
        EXPECT_EQ(tc.expected_partial_update, captured_partial_update) << tc.label;
    }
}

TEST_F(TransactionStreamLoadActionTest, on_header_invalid_partial_update_rejected) {
    const char* invalid_values[] = {"1", "yes", "on", "partial"};

    for (const char* value : invalid_values) {
        k_response_str = "";
        TransactionStreamLoadAction action(&_env, &_stream_load_orchestrator, _transaction_mgr.get());
        auto ctx = new StreamLoadContext(_env.load_stream_mgr());
        ctx->ref();
        ctx->db = "db";
        ctx->table = "tbl";
        ctx->label = "invalid_partial_update";
        ctx->body_sink = std::make_shared<StreamLoadPipe>();
        bool remove_from_stream_context_mgr = false;
        DeferOp defer([&]() {
            if (remove_from_stream_context_mgr) {
                _env.stream_context_mgr()->remove(ctx->label);
            }
            if (ctx->unref()) {
                delete ctx;
            }
        });
        ASSERT_OK((_env.stream_context_mgr())->put(ctx->label, ctx));
        remove_from_stream_context_mgr = true;

        HttpRequest request(_evhttp_req);
        request.set_handler(&action);
        request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        request._headers.emplace(HttpHeaders::CONTENT_LENGTH, "3");
        request._headers.emplace(HTTP_DB_KEY, ctx->db);
        request._headers.emplace(HTTP_TABLE_KEY, ctx->table);
        request._headers.emplace(HTTP_LABEL_KEY, ctx->label);
        request._headers.emplace(HTTP_FORMAT_KEY, "json");
        request._headers.emplace(HTTP_PARTIAL_UPDATE, value);

        ASSERT_EQ(-1, action.on_header(&request)) << value;

        rapidjson::Document doc;
        doc.Parse(k_response_str.c_str());
        ASSERT_STREQ("INVALID_ARGUMENT", doc["Status"].GetString()) << value;
        ASSERT_NE(nullptr,
                  std::strstr(doc["Message"].GetString(), "Invalid partial update flag format. Must be bool type"))
                << value << " -> " << doc["Message"].GetString();
    }
}

// channel_id is parsed before the transaction context is even looked up, so a
// malformed value used to throw out of the libevent callback with nothing above
// it to catch the exception.
TEST_F(TransactionStreamLoadActionTest, on_header_channel_id_rejected) {
    struct TestCase {
        std::string value;
        std::string expected_message;
    };
    TestCase test_cases[] = {
            {"not-a-number", "The value must be an integer"},
            {"1abc", "The value must be an integer"},
            {"99999999999999999999", "must be between 0 and 2147483647"},
            {"-1", "must be between 0 and 2147483647"},
            {"2147483648", "must be between 0 and 2147483647"},
    };

    for (const auto& tc : test_cases) {
        k_response_str = "";
        TransactionStreamLoadAction action(&_env, &_stream_load_orchestrator, _transaction_mgr.get());

        HttpRequest request(_evhttp_req);
        request.set_handler(&action);
        request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        request._headers.emplace(HTTP_DB_KEY, "db");
        request._headers.emplace(HTTP_TABLE_KEY, "tbl");
        request._headers.emplace(HTTP_LABEL_KEY, "channel_id_rejected");
        request._headers.emplace(HTTP_CHANNEL_ID, tc.value);

        ASSERT_EQ(-1, action.on_header(&request)) << tc.value;

        rapidjson::Document doc;
        doc.Parse(k_response_str.c_str());
        ASSERT_STREQ("INVALID_ARGUMENT", doc["Status"].GetString()) << tc.value;
        ASSERT_NE(nullptr, std::strstr(doc["Message"].GetString(), tc.expected_message.c_str()))
                << tc.value << " -> " << doc["Message"].GetString();
    }
}

// A channel_id the parser accepts is used for the channel lookup, which fails
// here only because no such transaction was ever opened.
TEST_F(TransactionStreamLoadActionTest, on_header_channel_id_accepted) {
    TransactionStreamLoadAction action(&_env, &_stream_load_orchestrator, _transaction_mgr.get());

    HttpRequest request(_evhttp_req);
    request.set_handler(&action);
    request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
    request._headers.emplace(HTTP_DB_KEY, "db");
    request._headers.emplace(HTTP_TABLE_KEY, "tbl");
    request._headers.emplace(HTTP_LABEL_KEY, "channel_id_accepted");
    request._headers.emplace(HTTP_CHANNEL_ID, "3");

    ASSERT_EQ(-1, action.on_header(&request));

    rapidjson::Document doc;
    doc.Parse(k_response_str.c_str());
    ASSERT_NE(nullptr, std::strstr(doc["Message"].GetString(), "Transaction with label channel_id_accepted"))
            << doc["Message"].GetString();
}

TEST_F(TransactionStreamLoadActionTest, on_header_numeric_headers_rejected) {
    struct TestCase {
        std::string header;
        std::string value;
        std::string expected_message;
    };
    TestCase test_cases[] = {
            {HttpHeaders::CONTENT_LENGTH, "not-a-number", "The value must be an integer"},
            {HttpHeaders::CONTENT_LENGTH, "99999999999999999999", "must be between 0 and"},
            {HttpHeaders::CONTENT_LENGTH, "-1", "must be between 0 and"},
            {HTTP_LOAD_DOP, "not-a-number", "The value must be an integer"},
            // load_dop is an i32 on the wire; a wider value used to be truncated.
            {HTTP_LOAD_DOP, "2147483648", "must be between -2147483648 and 2147483647"},
    };

    for (const auto& tc : test_cases) {
        k_response_str = "";
        TransactionStreamLoadAction action(&_env, &_stream_load_orchestrator, _transaction_mgr.get());
        auto ctx = new StreamLoadContext(_env.load_stream_mgr());
        ctx->ref();
        ctx->db = "db";
        ctx->table = "tbl";
        ctx->label = "numeric_headers_rejected";
        ctx->body_sink = std::make_shared<StreamLoadPipe>();
        bool remove_from_stream_context_mgr = false;
        DeferOp defer([&]() {
            if (remove_from_stream_context_mgr) {
                _env.stream_context_mgr()->remove(ctx->label);
            }
            if (ctx->unref()) {
                delete ctx;
            }
        });
        ASSERT_OK((_env.stream_context_mgr())->put(ctx->label, ctx));
        remove_from_stream_context_mgr = true;

        HttpRequest request(_evhttp_req);
        request.set_handler(&action);
        request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        request._headers.emplace(HTTP_DB_KEY, ctx->db);
        request._headers.emplace(HTTP_TABLE_KEY, ctx->table);
        request._headers.emplace(HTTP_LABEL_KEY, ctx->label);
        if (tc.header != HttpHeaders::CONTENT_LENGTH) {
            request._headers.emplace(HttpHeaders::CONTENT_LENGTH, "3");
            request._headers.emplace(HTTP_FORMAT_KEY, "json");
        }
        request._headers.emplace(tc.header, tc.value);

        ASSERT_EQ(-1, action.on_header(&request)) << tc.header << ": " << tc.value;

        rapidjson::Document doc;
        doc.Parse(k_response_str.c_str());
        ASSERT_NE(nullptr, std::strstr(doc["Message"].GetString(), tc.expected_message.c_str()))
                << tc.header << ": " << tc.value << " -> " << doc["Message"].GetString();
    }
}

<<<<<<< HEAD
=======
// With enable_flexible_partial_update off, flexible_row is refused instead of being ignored and run as a plain
// partial update that overwrites the columns a row omits with NULL. The column-mode token is refused either way.
// The other tokens behave as before, an unknown one is still ignored, and none of them sets the flexible bit.
TEST_F(TransactionStreamLoadActionTest, partial_update_mode_flexible_disabled) {
    const bool saved = config::enable_flexible_partial_update;
    config::enable_flexible_partial_update = false;
    DeferOp restore([saved]() { config::enable_flexible_partial_update = saved; });

    PartialUpdateModeCase test_cases[] = {
            {"row", "true", "json", true, true, TPartialUpdateMode::ROW_MODE, false, nullptr, nullptr},
            {"column", "true", "json", true, true, TPartialUpdateMode::COLUMN_UPSERT_MODE, false, nullptr, nullptr},
            {"auto", "true", "json", true, true, TPartialUpdateMode::AUTO_MODE, false, nullptr, nullptr},
            {"unknown_mode", "true", "json", true, false, TPartialUpdateMode::UNKNOWN_MODE, false, nullptr, nullptr},
            {"flexible", "true", "json", false, false, TPartialUpdateMode::UNKNOWN_MODE, false, "NOT_IMPLEMENTED_ERROR",
             "partial_update_mode=flexible (flexible partial update in column mode) is not supported yet"},
            {"flexible_row", "true", "json", false, false, TPartialUpdateMode::UNKNOWN_MODE, false,
             "NOT_IMPLEMENTED_ERROR", "partial_update_mode=flexible_row requires enable_flexible_partial_update"},
    };
    for (const auto& tc : test_cases) {
        ASSERT_NO_FATAL_FAILURE(run_partial_update_mode_case(tc)) << tc.mode;
    }
}

// With enable_flexible_partial_update on, flexible_row is row mode plus the flexible bit, as on the stream load
// endpoint, and the other tokens do not get the bit.
TEST_F(TransactionStreamLoadActionTest, partial_update_mode_flexible_enabled) {
    const bool saved = config::enable_flexible_partial_update;
    config::enable_flexible_partial_update = true;
    DeferOp restore([saved]() { config::enable_flexible_partial_update = saved; });

    PartialUpdateModeCase test_cases[] = {
            {"flexible_row", "true", "json", true, true, TPartialUpdateMode::ROW_MODE, true, nullptr, nullptr},
            {"flexible", "true", "json", false, false, TPartialUpdateMode::UNKNOWN_MODE, false, "NOT_IMPLEMENTED_ERROR",
             "partial_update_mode=flexible (flexible partial update in column mode) is not supported yet"},
            {"row", "true", "json", true, true, TPartialUpdateMode::ROW_MODE, false, nullptr, nullptr},
            {"column", "true", "json", true, true, TPartialUpdateMode::COLUMN_UPSERT_MODE, false, nullptr, nullptr},
            {"auto", "true", "json", true, true, TPartialUpdateMode::AUTO_MODE, false, nullptr, nullptr},
            // Matching stays exact: a miscased token is an unknown token, which is ignored.
            {"Flexible_Row", "true", "json", true, false, TPartialUpdateMode::UNKNOWN_MODE, false, nullptr, nullptr},
    };
    for (const auto& tc : test_cases) {
        ASSERT_NO_FATAL_FAILURE(run_partial_update_mode_case(tc)) << tc.mode;
    }
}

// An FE that does not know about flexible partial update ignores the flexible bit and returns a plain partial
// update plan, which would overwrite the columns a row omits with NULL. The load is refused unless the plan's
// table sink says it is flexible. expect_flexible = false leaves the mocked plan unmarked.
TEST_F(TransactionStreamLoadActionTest, flexible_partial_update_requires_a_flexible_plan) {
    const bool saved = config::enable_flexible_partial_update;
    config::enable_flexible_partial_update = true;
    DeferOp restore([saved]() { config::enable_flexible_partial_update = saved; });

    const PartialUpdateModeCase tc{"flexible_row",
                                   "true",
                                   "json",
                                   false,
                                   false,
                                   TPartialUpdateMode::UNKNOWN_MODE,
                                   false,
                                   "NOT_IMPLEMENTED_ERROR",
                                   "the FE did not plan this load as a flexible partial update"};
    ASSERT_NO_FATAL_FAILURE(run_partial_update_mode_case(tc));
}

// A channel context belongs to a load the FE plans itself (a transaction with channels, or a table of a multi-table
// transaction), whose scanners can run on several nodes under one txn_id. Both tokens stay refused there, whatever
// the config, and the other tokens behave as before.
TEST_F(TransactionStreamLoadActionTest, partial_update_mode_flexible_rejected_on_channel_context) {
    const bool saved = config::enable_flexible_partial_update;
    DeferOp restore([saved]() { config::enable_flexible_partial_update = saved; });

    PartialUpdateModeCase test_cases[] = {
            {"row", "true", "json", true, true, TPartialUpdateMode::ROW_MODE, false, nullptr, nullptr},
            {"flexible", "true", "json", false, false, TPartialUpdateMode::UNKNOWN_MODE, false, "NOT_IMPLEMENTED_ERROR",
             "partial_update_mode=flexible is not supported by a transaction stream load with channels"},
            {"flexible_row", "true", "json", false, false, TPartialUpdateMode::UNKNOWN_MODE, false,
             "NOT_IMPLEMENTED_ERROR",
             "partial_update_mode=flexible_row is not supported by a transaction stream load with channels"},
    };
    for (bool enabled : {false, true}) {
        config::enable_flexible_partial_update = enabled;
        for (const auto& tc : test_cases) {
            ASSERT_NO_FATAL_FAILURE(run_partial_update_mode_case(tc, /*channel_id=*/0))
                    << tc.mode << " enabled=" << enabled;
        }
    }
}

// Every load call of a transaction feeds the plan of the first call. A later call that switches between flexible_row
// and another mode is refused: its rows would be parsed and applied with the semantics of the first call's plan.
TEST_F(TransactionStreamLoadActionTest, flexible_partial_update_mode_cannot_change_within_a_transaction) {
    const bool saved = config::enable_flexible_partial_update;
    config::enable_flexible_partial_update = true;
    DeferOp restore([saved]() { config::enable_flexible_partial_update = saved; });

    const std::pair<const char*, const char*> mode_changes[] = {{"flexible_row", "row"}, {"row", "flexible_row"}};
    for (const auto& [first_mode, second_mode] : mode_changes) {
        k_stream_load_put_result = TStreamLoadPutResult();
        if (std::strcmp(first_mode, "flexible_row") == 0) {
            mark_plan_flexible(&k_stream_load_put_result);
        }
        TransactionStreamLoadAction action(&_env, &_stream_load_orchestrator, _transaction_mgr.get());
        auto ctx = new StreamLoadContext(_env.load_stream_mgr());
        ctx->ref();
        ctx->db = "db";
        ctx->table = "tbl";
        ctx->label = "flexible_mode_change";
        ctx->body_sink = std::make_shared<StreamLoadPipe>();
        bool remove_from_stream_context_mgr = false;
        DeferOp defer([&]() {
            if (remove_from_stream_context_mgr) {
                _env.stream_context_mgr()->remove(ctx->label);
            }
            if (ctx->unref()) {
                delete ctx;
            }
        });
        ASSERT_OK((_env.stream_context_mgr())->put(ctx->label, ctx));
        remove_from_stream_context_mgr = true;

        auto add_headers = [&](HttpRequest* request, const char* mode) {
            request->set_handler(&action);
            request->_headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
            request->_headers.emplace(HttpHeaders::CONTENT_LENGTH, "3");
            request->_headers.emplace(HTTP_DB_KEY, ctx->db);
            request->_headers.emplace(HTTP_TABLE_KEY, ctx->table);
            request->_headers.emplace(HTTP_LABEL_KEY, ctx->label);
            request->_headers.emplace(HTTP_FORMAT_KEY, "json");
            request->_headers.emplace(HTTP_PARTIAL_UPDATE, "true");
            request->_headers.emplace(HTTP_PARTIAL_UPDATE_MODE, mode);
        };

        {
            k_response_str = "";
            HttpRequest first(_evhttp_req);
            add_headers(&first, first_mode);
            ASSERT_EQ(0, action.on_header(&first)) << first_mode << " -> " << k_response_str;
            action.handle(&first);
            rapidjson::Document doc;
            doc.Parse(k_response_str.c_str());
            ASSERT_STREQ("OK", doc["Status"].GetString()) << first_mode << " -> " << k_response_str;
        }
        {
            k_response_str = "";
            HttpRequest second(_evhttp_req);
            add_headers(&second, second_mode);
            ASSERT_EQ(-1, action.on_header(&second)) << second_mode;
            rapidjson::Document doc;
            doc.Parse(k_response_str.c_str());
            ASSERT_NE(nullptr, std::strstr(doc["Message"].GetString(), "load request not equal last"))
                    << first_mode << " then " << second_mode << " -> " << k_response_str;
        }
    }
}

>>>>>>> 2d3d031cc4b... [Enhancement][RB-101] Support flexible partial update on transaction stream load without channels (#71016)
// skip_header, trim_space, enclose and escape used to be dropped on this endpoint: the plan request sent to the FE
// never carried them, so a transaction stream load split quoted CSV fields that contain the column separator,
// loaded header rows as data and kept the spaces around fields, while the streaming endpoint honored the same
// headers. The plan request now carries them as on the streaming endpoint.
TEST_F(TransactionStreamLoadActionTest, csv_format_headers_reach_fe_plan_request) {
    struct TestCase {
        const char* label;
        // Header values; nullptr leaves the header out of the request.
        const char* skip_header;
        const char* trim_space;
        const char* enclose;
        const char* escape;
        // Plan request fields; std::nullopt means the field stays unset.
        std::optional<int64_t> expected_skip_header;
        std::optional<bool> expected_trim_space;
        std::optional<int8_t> expected_enclose;
        std::optional<int8_t> expected_escape;
    };
    TestCase test_cases[] = {
            {"csv_format_headers_absent", nullptr, nullptr, nullptr, nullptr, std::nullopt, std::nullopt, std::nullopt,
             std::nullopt},
            {"csv_format_headers_set", "1", "true", "\"", "\\", 1, true, '"', '\\'},
            {"csv_format_headers_other_values", "0", "FALSE", "'", "|", 0, false, '\'', '|'},
            {"csv_format_headers_trim_space_mixed_case", nullptr, "True", nullptr, nullptr, std::nullopt, true,
             std::nullopt, std::nullopt},
    };

    for (const auto& tc : test_cases) {
        TransactionManagerAction txn_action(&_env, _transaction_mgr.get());
        HttpRequest begin_req(_evhttp_req);
        begin_req._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        begin_req._headers.emplace(HttpHeaders::CONTENT_LENGTH, "0");
        begin_req._headers.emplace(HTTP_LABEL_KEY, tc.label);
        begin_req._params.emplace(HTTP_TXN_OP_KEY, TXN_BEGIN);
        txn_action.handle(&begin_req);

        rapidjson::Document doc;
        doc.Parse(k_response_str.c_str());
        ASSERT_STREQ("OK", doc["Status"].GetString()) << tc.label;

        SyncPoint::GetInstance()->EnableProcessing();
        DeferOp defer([]() {
            SyncPoint::GetInstance()->ClearCallBack("TransactionStreamLoadAction::_exec_plan_fragment::rpc_timeout");
            SyncPoint::GetInstance()->DisableProcessing();
        });

        bool captured = false;
        TStreamLoadPutRequest plan_request;
        SyncPoint::GetInstance()->SetCallBack("TransactionStreamLoadAction::_exec_plan_fragment::rpc_timeout",
                                              [&](void* arg) {
                                                  plan_request = *static_cast<TStreamLoadPutRequest*>(arg);
                                                  captured = true;
                                              });

        TransactionStreamLoadAction action(&_env, &_stream_load_orchestrator, _transaction_mgr.get());
        HttpRequest request(_evhttp_req);
        request.set_handler(&action);
        request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        request._headers.emplace(HttpHeaders::CONTENT_LENGTH, "16");
        request._headers.emplace(HTTP_LABEL_KEY, tc.label);
        request._headers.emplace(HTTP_COLUMN_SEPARATOR, ",");
        if (tc.skip_header != nullptr) {
            request._headers.emplace(HTTP_SKIP_HEADER, tc.skip_header);
        }
        if (tc.trim_space != nullptr) {
            request._headers.emplace(HTTP_TRIM_SPACE, tc.trim_space);
        }
        if (tc.enclose != nullptr) {
            request._headers.emplace(HTTP_ENCLOSE, tc.enclose);
        }
        if (tc.escape != nullptr) {
            request._headers.emplace(HTTP_ESCAPE, tc.escape);
        }
        ASSERT_EQ(0, action.on_header(&request)) << tc.label << " -> " << k_response_str;
        action.handle(&request);

        ASSERT_TRUE(captured) << tc.label;
        EXPECT_EQ(tc.expected_skip_header.has_value(), plan_request.__isset.skipHeader) << tc.label;
        if (tc.expected_skip_header.has_value()) {
            EXPECT_EQ(*tc.expected_skip_header, plan_request.skipHeader) << tc.label;
        }
        EXPECT_EQ(tc.expected_trim_space.has_value(), plan_request.__isset.trimSpace) << tc.label;
        if (tc.expected_trim_space.has_value()) {
            EXPECT_EQ(*tc.expected_trim_space, plan_request.trimSpace) << tc.label;
        }
        EXPECT_EQ(tc.expected_enclose.has_value(), plan_request.__isset.enclose) << tc.label;
        if (tc.expected_enclose.has_value()) {
            EXPECT_EQ(*tc.expected_enclose, plan_request.enclose) << tc.label;
        }
        EXPECT_EQ(tc.expected_escape.has_value(), plan_request.__isset.escape) << tc.label;
        if (tc.expected_escape.has_value()) {
            EXPECT_EQ(*tc.expected_escape, plan_request.escape) << tc.label;
        }

        // Roll the transaction back, so that the fixture's teardown has no context left to roll back.
        HttpRequest rollback_req(_evhttp_req);
        rollback_req._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        rollback_req._headers.emplace(HttpHeaders::CONTENT_LENGTH, "0");
        rollback_req._headers.emplace(HTTP_LABEL_KEY, tc.label);
        rollback_req._params.emplace(HTTP_TXN_OP_KEY, TXN_ROLLBACK);
        txn_action.handle(&rollback_req);
        doc.Parse(k_response_str.c_str());
        ASSERT_STREQ("OK", doc["Status"].GetString()) << tc.label << " rollback -> " << k_response_str;
    }
}

// A load with a channel (a parallel or multi-table transaction) was planned by the FE from the same headers, with
// the FE's own parsing: there trim_space: 1 is true and skip_header: -1 skips nothing, while the streaming endpoint
// refuses both values. The CN leaves the CSV format headers to that plan, so such a load is still accepted.
TEST_F(TransactionStreamLoadActionTest, channel_load_leaves_csv_format_headers_to_fe_plan) {
    const std::string label = "channel_csv_format_headers";
    const std::string db = "db";
    const std::string table = "tbl";
    const int channel_id = 0;
    StreamLoadContext* ctx = nullptr;
    ASSERT_OK(_env.stream_context_mgr()->create_channel_context(
            label, channel_id, db, table, TFileFormatType::FORMAT_CSV_PLAIN, ctx, UniqueId::gen_uid().to_thrift(), 1));
    DeferOp release_ctx([&] { StreamLoadContext::release(ctx); });
    ASSERT_OK(_env.stream_context_mgr()->put_channel_context(label, table, channel_id, ctx));
    DeferOp remove_ctx([&] { _env.stream_context_mgr()->remove_channel_context(ctx); });

    TransactionStreamLoadAction action(&_env, &_stream_load_orchestrator, _transaction_mgr.get());
    // Both load calls carry the same headers, so the check that they match passes too.
    for (int call = 1; call <= 2; ++call) {
        k_response_str = "";
        HttpRequest request(_evhttp_req);
        request.set_handler(&action);
        request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        request._headers.emplace(HttpHeaders::CONTENT_LENGTH, "16");
        request._headers.emplace(HTTP_DB_KEY, db);
        request._headers.emplace(HTTP_TABLE_KEY, table);
        request._headers.emplace(HTTP_LABEL_KEY, label);
        request._headers.emplace(HTTP_CHANNEL_ID, std::to_string(channel_id));
        request._headers.emplace(HTTP_TRIM_SPACE, "1");
        request._headers.emplace(HTTP_SKIP_HEADER, "-1");
        request._headers.emplace(HTTP_ENCLOSE, "\"");
        ASSERT_EQ(0, action.on_header(&request)) << "call " << call << " -> " << k_response_str;
        action.handle(&request);

        rapidjson::Document doc;
        doc.Parse(k_response_str.c_str());
        ASSERT_STREQ("OK", doc["Status"].GetString()) << "call " << call << " -> " << k_response_str;
    }
}

// Invalid skip_header and trim_space values are refused with the streaming endpoint's messages, instead of being
// ignored.
TEST_F(TransactionStreamLoadActionTest, on_header_invalid_csv_format_headers_rejected) {
    struct TestCase {
        std::string header;
        std::string value;
        std::string expected_message;
    };
    TestCase test_cases[] = {
            {HTTP_SKIP_HEADER, "-1", "skip_header must be equal or greater than 0"},
            {HTTP_SKIP_HEADER, "not-a-number", "Invalid parameter skip_header. The value must be an integer"},
            {HTTP_TRIM_SPACE, "yes", "Invalid trim space format. Must be bool type"},
            {HTTP_TRIM_SPACE, "1", "Invalid trim space format. Must be bool type"},
    };

    for (const auto& tc : test_cases) {
        k_response_str = "";
        TransactionStreamLoadAction action(&_env, &_stream_load_orchestrator, _transaction_mgr.get());
        auto ctx = new StreamLoadContext(_env.load_stream_mgr());
        ctx->ref();
        ctx->db = "db";
        ctx->table = "tbl";
        ctx->label = "invalid_csv_format_headers";
        ctx->body_sink = std::make_shared<StreamLoadPipe>();
        bool remove_from_stream_context_mgr = false;
        DeferOp defer([&]() {
            if (remove_from_stream_context_mgr) {
                _env.stream_context_mgr()->remove(ctx->label);
            }
            if (ctx->unref()) {
                delete ctx;
            }
        });
        ASSERT_OK((_env.stream_context_mgr())->put(ctx->label, ctx));
        remove_from_stream_context_mgr = true;

        HttpRequest request(_evhttp_req);
        request.set_handler(&action);
        request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
        request._headers.emplace(HttpHeaders::CONTENT_LENGTH, "3");
        request._headers.emplace(HTTP_DB_KEY, ctx->db);
        request._headers.emplace(HTTP_TABLE_KEY, ctx->table);
        request._headers.emplace(HTTP_LABEL_KEY, ctx->label);
        request._headers.emplace(tc.header, tc.value);

        ASSERT_EQ(-1, action.on_header(&request)) << tc.header << ": " << tc.value;

        rapidjson::Document doc;
        doc.Parse(k_response_str.c_str());
        ASSERT_STREQ("INVALID_ARGUMENT", doc["Status"].GetString()) << tc.header << ": " << tc.value;
        ASSERT_NE(nullptr, std::strstr(doc["Message"].GetString(), tc.expected_message.c_str()))
                << tc.header << ": " << tc.value << " -> " << doc["Message"].GetString();
    }
}

// The FE plans a transaction stream load once, from its first load call, so every load call of the transaction must
// carry the same parameters. The CSV format headers take part in that check now: a later call that changes one of
// them, or leaves out one that the first call sent, is refused instead of being parsed with the first call's
// settings.
TEST_F(TransactionStreamLoadActionTest, csv_format_headers_must_match_across_loads) {
    struct TestCase {
        const char* label;
        std::string header;
        const char* first_value;
        // nullptr leaves the header out of the later call.
        const char* changed_value;
    };
    TestCase test_cases[] = {
            {"csv_format_headers_changed_skip_header", HTTP_SKIP_HEADER, "1", "0"},
            {"csv_format_headers_dropped_skip_header", HTTP_SKIP_HEADER, "1", nullptr},
            {"csv_format_headers_changed_trim_space", HTTP_TRIM_SPACE, "true", "false"},
            {"csv_format_headers_changed_enclose", HTTP_ENCLOSE, "\"", "'"},
            {"csv_format_headers_changed_escape", HTTP_ESCAPE, "\\", "|"},
    };

    for (const auto& tc : test_cases) {
        TransactionManagerAction txn_action(&_env, _transaction_mgr.get());
        {
            HttpRequest begin_req(_evhttp_req);
            begin_req._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
            begin_req._headers.emplace(HttpHeaders::CONTENT_LENGTH, "0");
            begin_req._headers.emplace(HTTP_DB_KEY, "db");
            begin_req._headers.emplace(HTTP_LABEL_KEY, tc.label);
            begin_req._params.emplace(HTTP_TXN_OP_KEY, TXN_BEGIN);
            txn_action.handle(&begin_req);

            rapidjson::Document doc;
            doc.Parse(k_response_str.c_str());
            ASSERT_STREQ("OK", doc["Status"].GetString()) << tc.label;
        }

        TransactionStreamLoadAction action(&_env, &_stream_load_orchestrator, _transaction_mgr.get());
        // Sends one load call of the transaction and returns what on_header returned.
        auto send_load = [&](const char* value) {
            k_response_str = "";
            HttpRequest request(_evhttp_req);
            request.set_handler(&action);
            request._headers.emplace(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
            request._headers.emplace(HttpHeaders::CONTENT_LENGTH, "16");
            request._headers.emplace(HTTP_DB_KEY, "db");
            request._headers.emplace(HTTP_LABEL_KEY, tc.label);
            request._headers.emplace(HTTP_COLUMN_SEPARATOR, ",");
            if (value != nullptr) {
                request._headers.emplace(tc.header, value);
            }
            int ret = action.on_header(&request);
            if (ret == 0) {
                action.handle(&request);
            }
            return ret;
        };

        // The first call caches its plan request; a second call with the same headers passes the check.
        for (int call = 1; call <= 2; ++call) {
            ASSERT_EQ(0, send_load(tc.first_value)) << tc.label << " call " << call << " -> " << k_response_str;
            rapidjson::Document doc;
            doc.Parse(k_response_str.c_str());
            ASSERT_STREQ("OK", doc["Status"].GetString()) << tc.label << " call " << call;
        }

        ASSERT_EQ(-1, send_load(tc.changed_value)) << tc.label << " -> " << k_response_str;
        rapidjson::Document doc;
        doc.Parse(k_response_str.c_str());
        ASSERT_NE(nullptr, std::strstr(doc["Message"].GetString(), "load request not equal last"))
                << tc.label << " -> " << doc["Message"].GetString();
    }
}

// Transaction stream load does not plan a flexible partial update, so it refuses partial_update_mode=flexible /
// flexible_row whatever enable_flexible_partial_update says, instead of ignoring the value and running a plain
// partial update that overwrites the columns a row omits with NULL. The other tokens behave as before, an
// unknown one is still ignored, and none of them sets the flexible bit.
TEST_F(TransactionStreamLoadActionTest, partial_update_mode_flexible_rejected) {
    const bool saved = config::enable_flexible_partial_update;
    DeferOp restore([saved]() { config::enable_flexible_partial_update = saved; });

    PartialUpdateModeCase test_cases[] = {
            {"row", "true", "json", true, true, TPartialUpdateMode::ROW_MODE, false, nullptr, nullptr},
            {"column", "true", "json", true, true, TPartialUpdateMode::COLUMN_UPSERT_MODE, false, nullptr, nullptr},
            {"auto", "true", "json", true, true, TPartialUpdateMode::AUTO_MODE, false, nullptr, nullptr},
            {"unknown_mode", "true", "json", true, false, TPartialUpdateMode::UNKNOWN_MODE, false, nullptr, nullptr},
            {"flexible", "true", "json", false, false, TPartialUpdateMode::UNKNOWN_MODE, false, "NOT_IMPLEMENTED_ERROR",
             "partial_update_mode=flexible is not supported by transaction stream load"},
            {"flexible_row", "true", "json", false, false, TPartialUpdateMode::UNKNOWN_MODE, false,
             "NOT_IMPLEMENTED_ERROR", "partial_update_mode=flexible_row is not supported by transaction stream load"},
    };
    for (bool enabled : {false, true}) {
        config::enable_flexible_partial_update = enabled;
        for (const auto& tc : test_cases) {
            ASSERT_NO_FATAL_FAILURE(run_partial_update_mode_case(tc)) << tc.mode << " enabled=" << enabled;
        }
    }
}

} // namespace starrocks
