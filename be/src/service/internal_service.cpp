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
//   https://github.com/apache/incubator-doris/blob/master/be/src/service/internal_service.cpp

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

#include "service/internal_service.h"

#include <fmt/format.h>

#include <atomic>
#include <future>
#include <memory>
#include <shared_mutex>
#include <sstream>
#include <utility>
#include <vector>

#include "base/brpc/brpc.h"
#include "base/concurrency/stopwatch.hpp"
#include "base/failpoint/fail_point.h"
#include "base/hash/hash_std.hpp"
#include "base/time/time.h"
#include "base/uid_util.h"
#include "brpc/errno.pb.h"
#include "cache/datacache.h"
#include "cache/disk_cache/block_cache.h"
#include "column/arrow/record_batch_converter.h"
#include "common/compiler_util.h"
#include "common/config_exec_flow_fwd.h"
#include "common/config_ingest_fwd.h"
#include "common/constexpr.h"
#include "common/process_exit.h"
#include "common/status.h"
#include "common/util/thrift_util.h"
#include "compute_env/compute_env.h"
#include "compute_env/data_stream/data_stream_mgr.h"
#include "compute_env/dictionary_cache/dictionary_cache_manager.h"
#include "compute_env/result/buffer_control_block.h"
#include "compute_env/result/result_buffer_mgr.h"
#include "compute_env/workgroup/pipeline_executor_set.h"
#include "compute_env/workgroup/work_group.h"
#include "connector/file/scanner/file_scanner.h"
#include "data_workflows/load/batch_write/batch_write_mgr.h"
#include "exec/exec_env.h"
#include "exec/lookup_stream_mgr.h"
#include "exec/pipeline/fragment_context.h"
#include "exec/pipeline/fragment_context_cancel.h"
#include "exec/pipeline/lookup_request.h"
#include "exec/pipeline/query_context.h"
#include "exec/runtime/fragment_context_manager.h"
#include "exec/runtime/query_context_manager.h"
#include "exec/short_circuit.h"
#include "exec_primitive/pipeline/primitives/driver_executor.h"
#include "gen_cpp/AgentService_types.h"
#include "gen_cpp/BackendService.h"
#include "gen_cpp/InternalService_types.h"
#include "gutil/strings/substitute.h"
#include "orchestration/fragment_executor.h"
#include "orchestration/fragment_mgr.h"
#include "orchestration/orchestration_env.h"
#include "orchestration/routine_load_task_executor.h"
#include "orchestration/runtime_filter_worker.h"
#include "runtime/closure_guard.h"
#include "runtime/descriptors.h"
#include "runtime/time_guard.h"
#include "script/command_executor.h"
#include "service/service_metrics.h"
#include "storage/storage_engine.h"
#include "storage/txn_manager.h"
#include "types/type_descriptor.h"

namespace starrocks {

using PromiseStatus = std::promise<Status>;
using PromiseStatusSharedPtr = std::shared_ptr<PromiseStatus>;

static Status reject_legacy_stream_pipeline(const TExecPlanFragmentParams& params);
static Status reject_legacy_stream_pipeline(const TExecBatchPlanFragmentsParams& params);

namespace {

class RpcResponseBytesClosure : public google::protobuf::Closure {
public:
    RpcResponseBytesClosure(IntCounter* counter, brpc::Controller* cntl, const google::protobuf::Message* response,
                            google::protobuf::Closure* done)
            : _counter(counter), _cntl(cntl), _response(response), _done(done) {}
    ~RpcResponseBytesClosure() override = default;

    void Run() override {
        std::unique_ptr<RpcResponseBytesClosure> self_guard(this);
        int64_t bytes = _response != nullptr ? static_cast<int64_t>(_response->ByteSizeLong()) : 0;
        if (_cntl != nullptr) {
            bytes += static_cast<int64_t>(_cntl->response_attachment().size());
        }
        _counter->increment(bytes);
        if (_done != nullptr) {
            _done->Run();
        }
    }

private:
    IntCounter* _counter;
    brpc::Controller* _cntl;
    const google::protobuf::Message* _response;
    google::protobuf::Closure* _done;
};

} // namespace

template <typename T>
PInternalServiceImplBase<T>::PInternalServiceImplBase(ExecEnv* exec_env,
                                                      orchestration::OrchestrationEnv* orchestration_env,
                                                      BatchWriteMgr* batch_write_mgr)
        : _exec_env(exec_env), _orchestration_env(orchestration_env), _batch_write_mgr(batch_write_mgr) {}

template <typename T>
PInternalServiceImplBase<T>::~PInternalServiceImplBase() = default;

template <typename T>
void PInternalServiceImplBase<T>::CallMethod(const google::protobuf::MethodDescriptor* method,
                                             google::protobuf::RpcController* controller,
                                             const google::protobuf::Message* request,
                                             google::protobuf::Message* response, google::protobuf::Closure* done) {
    auto* metrics = ServiceMetrics::instance()->internal_service_rpc_metrics(method);
    if (metrics == nullptr) {
        T::CallMethod(method, controller, request, response, done);
        return;
    }

    auto* cntl = static_cast<brpc::Controller*>(controller);
    int64_t request_bytes = request != nullptr ? static_cast<int64_t>(request->ByteSizeLong()) : 0;
    if (cntl != nullptr) {
        request_bytes += static_cast<int64_t>(cntl->request_attachment().size());
    }
    metrics->request_bytes.increment(request_bytes);

    // bRPC passes a non-null `done` for every successful method call. `done` is null only when
    // 1. the method doesn't exist; 2. a handler is called directly in the process without network.
    if (done != nullptr) {
        done = new RpcResponseBytesClosure(&metrics->response_bytes, cntl, response, done);
    }
    T::CallMethod(method, controller, request, response, done);
}

template <typename T>
void PInternalServiceImplBase<T>::transmit_data(google::protobuf::RpcController* cntl_base,
                                                const PTransmitDataParams* request, PTransmitDataResult* response,
                                                google::protobuf::Closure* done) {
    Status st = Status::InternalError("transmit_data is only used for non-vectorized engine, is not supported now");
    LOG(ERROR) << "transmit_data failed: " << st.to_string();
    if (done != nullptr) {
        st.to_protobuf(response->mutable_status());
        done->Run();
    }
}

template <typename T>
void PInternalServiceImplBase<T>::transmit_chunk(google::protobuf::RpcController* cntl_base,
                                                 const PTransmitChunkParams* request, PTransmitChunkResult* response,
                                                 google::protobuf::Closure* done) {
    auto task = [=]() { this->_transmit_chunk(cntl_base, request, response, done); };
    if (!_exec_env->execution_services().query_rpc_pool->try_offer(std::move(task))) {
        ClosureGuard closure_guard(done);
        Status::ServiceUnavailable("submit transmit_chunk task failed").to_protobuf(response->mutable_status());
    }
}

template <typename T>
void PInternalServiceImplBase<T>::_transmit_chunk(google::protobuf::RpcController* cntl_base,
                                                  const PTransmitChunkParams* request, PTransmitChunkResult* response,
                                                  google::protobuf::Closure* done) {
    class WrapClosure : public google::protobuf::Closure {
    public:
        WrapClosure(google::protobuf::Closure* done, PTransmitChunkResult* response)
                : _done(done), _response(response) {}
        ~WrapClosure() override = default;
        void Run() override {
            std::unique_ptr<WrapClosure> self_guard(this);
            const auto response_timestamp = MonotonicNanos();
            _response->set_receiver_post_process_time(response_timestamp - _receive_timestamp);
            if (_done != nullptr) {
                _done->Run();
            }
        }

    private:
        google::protobuf::Closure* _done;
        PTransmitChunkResult* _response;
        const int64_t _receive_timestamp = MonotonicNanos();
    };
    google::protobuf::Closure* wrapped_done = new WrapClosure(done, response);

    auto begin_ts = MonotonicNanos();
    std::string transmit_info = "";
    auto gen_transmit_info = [&transmit_info, &request]() {
        transmit_info = "transmit data: " + std::to_string((uint64_t)(request)) +
                        " fragment_instance_id=" + print_id(request->finst_id()) +
                        " node=" + std::to_string(request->node_id());
    };
    if (VLOG_ROW_IS_ON) {
        gen_transmit_info();
    }
    VLOG_ROW << transmit_info << " begin";
    // NOTE: we should give a default value to response to avoid concurrent risk
    // If we don't give response here, stream manager will call done->Run before
    // transmit_data(), which will cause a dirty memory access.
    auto* cntl = static_cast<brpc::Controller*>(cntl_base);
    auto* req = const_cast<PTransmitChunkParams*>(request);
    Status st;
    st.to_protobuf(response->mutable_status());
    DeferOp defer([&]() {
        if (!st.ok()) {
            gen_transmit_info();
            LOG(WARNING) << "failed to " << transmit_info;
        }
        if (wrapped_done != nullptr) {
            // NOTE: only when done is not null, we can set response status
            st.to_protobuf(response->mutable_status());
            wrapped_done->Run();
        }
        VLOG_ROW << transmit_info << " cost time = " << MonotonicNanos() - begin_ts;
    });
    if (cntl->request_attachment().size() > 0) {
        butil::IOBuf& io_buf = cntl->request_attachment();
        for (size_t i = 0; i < req->chunks().size(); ++i) {
            auto chunk = req->mutable_chunks(i);
            if (UNLIKELY(io_buf.size() < chunk->data_size())) {
                auto msg = fmt::format("iobuf's size {} < {}", io_buf.size(), chunk->data_size());
                LOG(WARNING) << msg;
                st = Status::InternalError(msg);
                return;
            }
            // also with copying due to the discontinuous memory in chunk
            auto size = io_buf.cutn(chunk->mutable_data(), chunk->data_size());
            if (UNLIKELY(size != chunk->data_size())) {
                auto msg = fmt::format("iobuf read {} != expected {}.", size, chunk->data_size());
                LOG(WARNING) << msg;
                st = Status::InternalError(msg);
                return;
            }
        }
    }

    st = _exec_env->stream_mgr()->transmit_chunk(*request, &wrapped_done);
}

template <typename T>
void PInternalServiceImplBase<T>::transmit_chunk_via_http(google::protobuf::RpcController* cntl_base,
                                                          const PHttpRequest* request, PTransmitChunkResult* response,
                                                          google::protobuf::Closure* done) {
    auto task = [=]() {
        auto params = std::make_shared<PTransmitChunkParams>();
        auto get_params = [&]() -> Status {
            auto* cntl = static_cast<brpc::Controller*>(cntl_base);
            butil::IOBuf& iobuf = cntl->request_attachment();
            // deserialize PTransmitChunkParams
            size_t params_size = 0;
            iobuf.cutn(&params_size, sizeof(params_size));
            butil::IOBuf params_from;
            iobuf.cutn(&params_from, params_size);
            butil::IOBufAsZeroCopyInputStream wrapper(params_from);
            params->ParseFromZeroCopyStream(&wrapper);
            // the left size is from chunks' data
            size_t attachment_size = 0;
            iobuf.cutn(&attachment_size, sizeof(attachment_size));
            if (attachment_size != iobuf.size()) {
                Status st = Status::InternalError(
                        fmt::format("{} != {} during deserialization via http", attachment_size, iobuf.size()));
                return st;
            }
            return Status::OK();
        };
        // may throw std::bad_alloc exception.
        Status st = get_params();
        if (!st.ok()) {
            st.to_protobuf(response->mutable_status());
            done->Run();
            LOG(WARNING) << "transmit_data via http rpc failed, message=" << st.message();
            return;
        }
        this->_transmit_chunk(cntl_base, params.get(), response, done);
    };
    if (!_exec_env->execution_services().query_rpc_pool->try_offer(std::move(task))) {
        ClosureGuard closure_guard(done);
        Status::ServiceUnavailable("submit transmit_chunk_via_http task failed")
                .to_protobuf(response->mutable_status());
    }
}

template <typename T>
void PInternalServiceImplBase<T>::transmit_runtime_filter(google::protobuf::RpcController* cntl_base,
                                                          const PTransmitRuntimeFilterParams* request,
                                                          PTransmitRuntimeFilterResult* response,
                                                          google::protobuf::Closure* done) {
    auto task = [=]() { this->_transmit_runtime_filter(cntl_base, request, response, done); };
    if (!_exec_env->execution_services().query_rpc_pool->try_offer(std::move(task))) {
        ClosureGuard closure_guard(done);
        Status::ServiceUnavailable("submit transmit_runtime_filter task failed")
                .to_protobuf(response->mutable_status());
    }
}
template <typename T>
void PInternalServiceImplBase<T>::_transmit_runtime_filter(google::protobuf::RpcController* cntl_base,
                                                           const PTransmitRuntimeFilterParams* request,
                                                           PTransmitRuntimeFilterResult* response,
                                                           google::protobuf::Closure* done) {
    VLOG_FILE << "transmit runtime filter: fragment_instance_id = " << print_id(request->finst_id())
              << " query_id = " << print_id(request->query_id()) << ", is_partial = " << request->is_partial()
              << ", filter_id = " << request->filter_id() << ", is_pipeline = " << request->is_pipeline();
    ClosureGuard closure_guard(done);
    if (_orchestration_env == nullptr || _orchestration_env->runtime_filter_worker() == nullptr) {
        Status::InternalError("runtime filter worker is not initialized").to_protobuf(response->mutable_status());
        return;
    }
    _orchestration_env->runtime_filter_worker()->receive_runtime_filter(*request);
    Status st;
    st.to_protobuf(response->mutable_status());
}

template <typename T>
void PInternalServiceImplBase<T>::tablet_writer_open(google::protobuf::RpcController* cntl_base,
                                                     const PTabletWriterOpenRequest* request,
                                                     PTabletWriterOpenResult* response,
                                                     google::protobuf::Closure* done) {
    ClosureGuard closure_guard(done);
    response->mutable_status()->set_status_code(TStatusCode::NOT_IMPLEMENTED_ERROR);
}

template <typename T>
void PInternalServiceImplBase<T>::exec_plan_fragment(google::protobuf::RpcController* cntl_base,
                                                     const PExecPlanFragmentRequest* request,
                                                     PExecPlanFragmentResult* response,
                                                     google::protobuf::Closure* done) {
    auto task = [=]() { this->_exec_plan_fragment(cntl_base, request, response, done); };
    if (!_exec_env->execution_services().query_rpc_pool->try_offer(std::move(task))) {
        ClosureGuard closure_guard(done);
        Status::ServiceUnavailable("submit exec_plan_fragment task failed").to_protobuf(response->mutable_status());
    }
}

template <typename T>
void PInternalServiceImplBase<T>::_exec_plan_fragment(google::protobuf::RpcController* cntl_base,
                                                      const PExecPlanFragmentRequest* request,
                                                      PExecPlanFragmentResult* response,
                                                      google::protobuf::Closure* done) {
    ClosureGuard closure_guard(done);
    auto* cntl = static_cast<brpc::Controller*>(cntl_base);
    if (process_exit_in_progress()) {
        cntl->SetFailed(brpc::EINTERNAL, "BE is shutting down");
        LOG(WARNING) << "reject exec plan fragment because of exit";
        return;
    }

    auto st = _exec_plan_fragment(cntl, request, response);
    if (!st.ok()) {
        LOG(WARNING) << "exec plan fragment failed, errmsg=" << st.message();
    }
    st.to_protobuf(response->mutable_status());
}

template <typename T>
void PInternalServiceImplBase<T>::exec_batch_plan_fragments(google::protobuf::RpcController* cntl_base,
                                                            const PExecBatchPlanFragmentsRequest* request,
                                                            PExecBatchPlanFragmentsResult* response,
                                                            google::protobuf::Closure* done) {
    auto task = [=]() { this->_exec_batch_plan_fragments(cntl_base, request, response, done); };
    if (!_exec_env->execution_services().pipeline_prepare_pool->try_offer(std::move(task))) {
        ClosureGuard closure_guard(done);
        Status::ServiceUnavailable("submit exec_batch_plan_fragments failed").to_protobuf(response->mutable_status());
    }
}

template <typename T>
void PInternalServiceImplBase<T>::_exec_batch_plan_fragments(google::protobuf::RpcController* cntl_base,
                                                             const PExecBatchPlanFragmentsRequest* request,
                                                             PExecBatchPlanFragmentsResult* response,
                                                             google::protobuf::Closure* done) {
    ClosureGuard closure_guard(done);
    auto* cntl = static_cast<brpc::Controller*>(cntl_base);
    if (process_exit_in_progress()) {
        cntl->SetFailed(brpc::EINTERNAL, "BE is shutting down");
        LOG(WARNING) << "reject exec plan fragment because of exit";
        return;
    }

    auto ser_request = cntl->request_attachment().to_string();
    std::shared_ptr<TExecBatchPlanFragmentsParams> t_batch_requests = std::make_shared<TExecBatchPlanFragmentsParams>();
    {
        const auto* buf = (const uint8_t*)ser_request.data();
        uint32_t len = ser_request.size();
        if (Status status = deserialize_thrift_msg(buf, &len, request->attachment_protocol(), t_batch_requests.get());
            !status.ok()) {
            status.to_protobuf(response->mutable_status());
            return;
        }
    }
    if (Status status = reject_legacy_stream_pipeline(*t_batch_requests); !status.ok()) {
        status.to_protobuf(response->mutable_status());
        return;
    }

    bool is_pipeline = t_batch_requests->common_param.__isset.is_pipeline && t_batch_requests->common_param.is_pipeline;
    if (!is_pipeline) {
        Status::InvalidArgument(
                "non-pipeline engine is no longer supported since 3.2, please set enable_pipeline_engine=true.")
                .to_protobuf(response->mutable_status());
        return;
    }

    auto& common_request = t_batch_requests->common_param;
    auto& unique_requests = t_batch_requests->unique_param_per_instance;
    std::string instances_id;
    for (const auto& unique_request : unique_requests) {
        instances_id.append(print_id(unique_request.params.fragment_instance_id) + " ");
    }
    VLOG(1) << "exec plan batch plan_fragments:, query id=" << print_id(common_request.params.query_id)
            << ", instance id:" << instances_id;

    if (unique_requests.empty()) {
        Status::OK().to_protobuf(response->mutable_status());
        return;
    }

    SignalTimerGuard guard(config::pipeline_prepare_timeout_guard_ms);

    // prepare query context and desc table first
    orchestration::FragmentExecutor fragment_executor;
    Status status = fragment_executor.prepare_global_state(_exec_env, common_request);
    if (!status.ok()) {
        status.to_protobuf(response->mutable_status());
        return;
    }

    // prepare fragment instance in parallel
    std::vector<PromiseStatusSharedPtr> promise_statuses;
    std::vector<std::shared_future<Status>> prepare_futures;
    // must use shared_ptr to avoid uaf
    std::shared_ptr<std::vector<orchestration::FragmentExecutor>> fragment_executors =
            std::make_shared<std::vector<orchestration::FragmentExecutor>>(unique_requests.size());
    size_t failed_idx = unique_requests.size();
    bool submitted = true;
    auto* routine_load_task_executor =
            _orchestration_env != nullptr ? _orchestration_env->routine_load_task_executor() : nullptr;
    for (int i = 0; i < unique_requests.size(); ++i) {
        fragment_executors->at(i).set_batch_write_mgr(_batch_write_mgr);
        fragment_executors->at(i).set_routine_load_task_executor(routine_load_task_executor);
        PromiseStatusSharedPtr ms = std::make_shared<PromiseStatus>();
        submitted = _exec_env->execution_services().pipeline_prepare_pool->try_offer(
                [ms, i, fragment_executors, t_batch_requests, exec_env = _exec_env] {
                    auto& unique_requests = t_batch_requests->unique_param_per_instance;
                    auto& req = unique_requests[i];
                    auto& fragment_executor = fragment_executors->at(i);
                    ms->set_value(fragment_executor.prepare(exec_env, req, req));
                });
        if (!submitted) {
            failed_idx = i;
            break;
        }
        prepare_futures.emplace_back(ms->get_future().share());
        promise_statuses.emplace_back(std::move(ms));
    }

    // if some fragments submitted to prepare, and the following fragment submit failed
    // wait the former fragments prepared, then clean up the query context
    if (failed_idx != unique_requests.size()) {
        // Drain remaining preparations and release their query context references to avoid leaks when execute() is skipped.
        auto query_ctx = _exec_env->query_context_mgr()->get(common_request.params.query_id);
        for (size_t j = 0; j < failed_idx; ++j) {
            Status prepare_status = prepare_futures[j].get();
            if (prepare_status.ok() && query_ctx != nullptr) {
                fragment_executors->at(j)._fail_cleanup(true);
            }
        }
        Status::ServiceUnavailable("submit exec_batch_plan_fragment task failed")
                .to_protobuf(response->mutable_status());
        return;
    }

    failed_idx = unique_requests.size();
    for (size_t i = 0; i < unique_requests.size(); ++i) {
        // When a preparation fails, return error immediately. The other unfinished preparation is safe,
        // since they can use the shared pointer of promise/t_batch_requests/fragment_executors
        status = prepare_futures[i].get();
        if (status.ok()) {
            status = fragment_executors->at(i).execute(_exec_env);
        } else if (status.is_duplicate_rpc_invocation()) {
            status = Status::OK();
        }
        if (!status.ok()) {
            failed_idx = i;
            break;
        }
    }

    // fragment[failed_idx] prpare failed, but fragment[1..failed_idx-1] already executed
    // only wait fragment[failed_idx+1..., end] prepare finished and clean them
    // for fragment[1...fragment-1], let FE cancel them
    if (failed_idx != unique_requests.size()) {
        // Drain remaining preparations and release their query context references to avoid leaks when execute() is skipped.
        auto query_ctx = _exec_env->query_context_mgr()->get(common_request.params.query_id);
        for (size_t j = failed_idx + 1; j < unique_requests.size(); ++j) {
            Status prepare_status = prepare_futures[j].get();
            if (prepare_status.ok() && query_ctx != nullptr) {
                fragment_executors->at(j)._fail_cleanup(true);
            }
        }
    }

    // prepare_global_state is success when reach here, so we must count down once
    auto query_context = _exec_env->query_context_mgr()->get(common_request.params.query_id);
    if (query_context != nullptr) {
        query_context->count_down_fragment();
    }

    status.to_protobuf(response->mutable_status());
}

template <typename T>
void PInternalServiceImplBase<T>::tablet_writer_add_batch(google::protobuf::RpcController* controller,
                                                          const PTabletWriterAddBatchRequest* request,
                                                          PTabletWriterAddBatchResult* response,
                                                          google::protobuf::Closure* done) {
    ClosureGuard closure_guard(done);
    response->mutable_status()->set_status_code(TStatusCode::NOT_IMPLEMENTED_ERROR);
}

template <typename T>
void PInternalServiceImplBase<T>::tablet_writer_add_chunk(google::protobuf::RpcController* cntl_base,
                                                          const PTabletWriterAddChunkRequest* request,
                                                          PTabletWriterAddBatchResult* response,
                                                          google::protobuf::Closure* done) {
    ClosureGuard closure_guard(done);
    response->mutable_status()->set_status_code(TStatusCode::NOT_IMPLEMENTED_ERROR);
}

template <typename T>
void PInternalServiceImplBase<T>::tablet_writer_add_chunks(google::protobuf::RpcController* cntl_base,
                                                           const PTabletWriterAddChunksRequest* request,
                                                           PTabletWriterAddBatchResult* response,
                                                           google::protobuf::Closure* done) {
    ClosureGuard closure_guard(done);
    response->mutable_status()->set_status_code(TStatusCode::NOT_IMPLEMENTED_ERROR);
}

template <typename T>
void PInternalServiceImplBase<T>::tablet_writer_add_chunk_via_http(google::protobuf::RpcController* controller,
                                                                   const PHttpRequest* request,
                                                                   PTabletWriterAddBatchResult* response,
                                                                   google::protobuf::Closure* done) {
    ClosureGuard closure_guard(done);
    response->mutable_status()->set_status_code(TStatusCode::NOT_IMPLEMENTED_ERROR);
}

template <typename T>
void PInternalServiceImplBase<T>::tablet_writer_add_chunks_via_http(google::protobuf::RpcController* controller,
                                                                    const PHttpRequest* request,
                                                                    PTabletWriterAddBatchResult* response,
                                                                    google::protobuf::Closure* done) {
    ClosureGuard closure_guard(done);
    response->mutable_status()->set_status_code(TStatusCode::NOT_IMPLEMENTED_ERROR);
}

template <typename T>
void PInternalServiceImplBase<T>::tablet_writer_add_segment(google::protobuf::RpcController* controller,
                                                            const PTabletWriterAddSegmentRequest* request,
                                                            PTabletWriterAddSegmentResult* response,
                                                            google::protobuf::Closure* done) {
    ClosureGuard closure_guard(done);
    response->mutable_status()->set_status_code(TStatusCode::NOT_IMPLEMENTED_ERROR);
}

template <typename T>
void PInternalServiceImplBase<T>::tablet_writer_cancel(google::protobuf::RpcController* cntl_base,
                                                       const PTabletWriterCancelRequest* request,
                                                       PTabletWriterCancelResult* response,
                                                       google::protobuf::Closure* done) {}

static void copy_result_from_thrift_to_protobuf(const TExecPlanFragmentResult& t_response,
                                                PExecPlanFragmentResult* p_response) {
    if (t_response.__isset.closed_scan_nodes) {
        for (auto v : t_response.closed_scan_nodes) {
            p_response->add_closed_scan_nodes(v);
        }
    }
    if (t_response.__isset.runtime_filter_summaries) {
        for (const auto& t : t_response.runtime_filter_summaries) {
            auto* p = p_response->add_runtime_filter_summaries();
            p->set_node_id(t.node_id);
            p->set_filter_id(t.filter_id);
            p->set_slot_id(t.slot_id);
            p->set_has_null(t.has_null);
            p->set_empty(t.empty);
            if (t.__isset.min_value) p->set_min_value(t.min_value);
            if (t.__isset.max_value) p->set_max_value(t.max_value);
            if (t.__isset.min_string_value) p->set_min_string_value(t.min_string_value);
            if (t.__isset.max_string_value) p->set_max_string_value(t.max_string_value);
        }
    }
}

static Status reject_legacy_stream_pipeline(const TExecPlanFragmentParams& params) {
    if (params.__isset.is_stream_pipeline && params.is_stream_pipeline) {
        return Status::NotSupported("Legacy incremental MV maintenance is no longer supported");
    }
    return Status::OK();
}

static Status reject_legacy_stream_pipeline(const TExecBatchPlanFragmentsParams& params) {
    if (params.__isset.common_param) {
        RETURN_IF_ERROR(reject_legacy_stream_pipeline(params.common_param));
    }
    if (params.__isset.unique_param_per_instance) {
        for (const auto& unique_param : params.unique_param_per_instance) {
            RETURN_IF_ERROR(reject_legacy_stream_pipeline(unique_param));
        }
    }
    return Status::OK();
}

template <typename T>
void PInternalServiceImplBase<T>::get_load_replica_status(google::protobuf::RpcController* controller,
                                                          const PLoadReplicaStatusRequest* request,
                                                          PLoadReplicaStatusResult* response,
                                                          google::protobuf::Closure* done) {}

template <typename T>
void PInternalServiceImplBase<T>::load_diagnose(google::protobuf::RpcController* controller,
                                                const PLoadDiagnoseRequest* request, PLoadDiagnoseResult* response,
                                                google::protobuf::Closure* done) {}

template <typename T>
Status PInternalServiceImplBase<T>::_exec_plan_fragment(brpc::Controller* cntl, const PExecPlanFragmentRequest* request,
                                                        PExecPlanFragmentResult* response) {
    auto ser_request = cntl->request_attachment().to_string();
    TExecPlanFragmentParams t_request;
    {
        const auto* buf = (const uint8_t*)ser_request.data();
        uint32_t len = ser_request.size();
        RETURN_IF_ERROR(deserialize_thrift_msg(buf, &len, request->attachment_protocol(), &t_request));
    }
    RETURN_IF_ERROR(reject_legacy_stream_pipeline(t_request));
    // incremental scan ranges deployment.
    if (!t_request.__isset.fragment) {
        TExecPlanFragmentResult t_result;
        Status code = orchestration::FragmentExecutor::append_incremental_scan_ranges(_exec_env, std::move(t_request),
                                                                                      &t_result);
        copy_result_from_thrift_to_protobuf(t_result, response);
        return code;
    }

    if (UNLIKELY(!t_request.query_options.__isset.batch_size)) {
        return Status::InvalidArgument("batch_size is not set");
    }
    auto batch_size = t_request.query_options.batch_size;
    if (UNLIKELY(batch_size <= 0 || batch_size > MAX_CHUNK_SIZE)) {
        return Status::InvalidArgument(
                fmt::format("batch_size is out of range, it must be in the range (0, {}], current value is [{}]",
                            MAX_CHUNK_SIZE, batch_size));
    }

    bool is_pipeline = t_request.__isset.is_pipeline && t_request.is_pipeline;
    VLOG(1) << "exec plan fragment, fragment_instance_id=" << print_id(t_request.params.fragment_instance_id)
            << ", coord=" << t_request.coord << ", backend=" << t_request.backend_num << ", is_pipeline=" << is_pipeline
            << ", chunk_size=" << t_request.query_options.batch_size;
    if (is_pipeline) {
        return _exec_plan_fragment_by_pipeline(t_request, t_request);
    } else {
        bool has_schema_table_sink = t_request.__isset.fragment && t_request.fragment.__isset.output_sink &&
                                     t_request.fragment.output_sink.type == TDataSinkType::SCHEMA_TABLE_SINK;
        // SchemaTableSink is not supported on the Pipeline engine, we have to allow it to be executed on non-pipeline engine temporarily,
        // this will be removed in the future.
        if (has_schema_table_sink) {
            return _exec_plan_fragment_by_non_pipeline(t_request);
        }
        return Status::InvalidArgument(
                "non-pipeline engine is no longer supported since 3.2, please set enable_pipeline_engine=true.");
    }
}

template <typename T>
Status PInternalServiceImplBase<T>::_exec_plan_fragment_by_pipeline(const TExecPlanFragmentParams& t_common_param,
                                                                    const TExecPlanFragmentParams& t_unique_request) {
    SCOPED_SET_TRACE_INFO({}, t_common_param.params.query_id, t_unique_request.params.fragment_instance_id);
    SCOPED_SET_MODULE_TYPE(ThreadModuleType::QUERY);
    DUMP_TRACE_IF_TIMEOUT(config::pipeline_prepare_timeout_guard_ms);
    orchestration::FragmentExecutor fragment_executor(_batch_write_mgr);
    if (_orchestration_env != nullptr) {
        fragment_executor.set_routine_load_task_executor(_orchestration_env->routine_load_task_executor());
    }
    auto status = fragment_executor.prepare(_exec_env, t_common_param, t_unique_request);
    if (status.ok()) {
        return fragment_executor.execute(_exec_env);
    } else {
        return status.is_duplicate_rpc_invocation() ? Status::OK() : status;
    }
}

template <typename T>
Status PInternalServiceImplBase<T>::_exec_plan_fragment_by_non_pipeline(const TExecPlanFragmentParams& t_request) {
    DCHECK(_orchestration_env != nullptr);
    DCHECK(_orchestration_env->fragment_mgr() != nullptr);
    return _orchestration_env->fragment_mgr()->exec_plan_fragment(t_request);
}

inline std::string cancel_reason_to_string(::starrocks::PPlanFragmentCancelReason reason) {
    switch (reason) {
    case LIMIT_REACH:
        return "LimitReach";
    case USER_CANCEL:
        return "UserCancel";
    case INTERNAL_ERROR:
        return "InternalError";
    case TIMEOUT:
        return "TimeOut";
    case QUERY_FINISHED:
        return "QueryFinished";
    default:
        return "UnknownReason";
    }
}

// Check if a cancel reason should be logged.
// Normal cancellations (LIMIT_REACH, QUERY_FINISHED) should not be logged to reduce log noise.
// Exceptional cancellations (INTERNAL_ERROR, TIMEOUT, USER_CANCEL, UnknownReason) should be logged.
inline bool should_log_cancel_reason(::starrocks::PPlanFragmentCancelReason reason) {
    return reason != ::starrocks::PPlanFragmentCancelReason::LIMIT_REACH &&
           reason != ::starrocks::PPlanFragmentCancelReason::QUERY_FINISHED;
}

template <typename T>
void PInternalServiceImplBase<T>::cancel_plan_fragment(google::protobuf::RpcController* cntl_base,
                                                       const PCancelPlanFragmentRequest* request,
                                                       PCancelPlanFragmentResult* result,
                                                       google::protobuf::Closure* done) {
    auto task = [=]() { this->_cancel_plan_fragment(cntl_base, request, result, done); };
    if (!_exec_env->execution_services().query_rpc_pool->try_offer(std::move(task))) {
        ClosureGuard closure_guard(done);
        Status::ServiceUnavailable("submit cancel_plan_fragment task failed").to_protobuf(result->mutable_status());
    }
}

template <typename T>
void PInternalServiceImplBase<T>::_cancel_plan_fragment(google::protobuf::RpcController* cntl_base,
                                                        const PCancelPlanFragmentRequest* request,
                                                        PCancelPlanFragmentResult* result,
                                                        google::protobuf::Closure* done) {
    ClosureGuard closure_guard(done);
    TUniqueId tid;
    tid.__set_hi(request->finst_id().hi());
    tid.__set_lo(request->finst_id().lo());

    Status st;
    auto reason_string =
            request->has_cancel_reason() ? cancel_reason_to_string(request->cancel_reason()) : "UnknownReason";

    // Use error_message if provided (for INTERNAL_ERROR with actual error details)
    if (request->has_error_message() && !request->error_message().empty()) {
        reason_string = request->error_message();
    }

    bool cancel_query_ctx = tid.hi == 0 && tid.lo == 0;
    // Only log cancellations for exceptional reasons (errors, timeouts, user cancels).
    // Skip logging for normal cancellations (LIMIT_REACH, QUERY_FINISHED) to reduce log noise.
    bool should_log = !request->has_cancel_reason() || should_log_cancel_reason(request->cancel_reason());
    if (should_log) {
        if (cancel_query_ctx) {
            DCHECK(request->has_query_id());
            LOG(INFO) << "cancel query ctx, query_id=" << print_id(request->query_id())
                      << ", reason: " << reason_string;
        } else {
            LOG(INFO) << "cancel fragment, fragment_instance_id=" << print_id(tid) << ", reason: " << reason_string;
        }
    }

    if (request->has_is_pipeline() && request->is_pipeline()) {
        TUniqueId query_id;
        if (!request->has_query_id()) {
            LOG(WARNING) << "cancel_plan_fragment must provide query_id in request, upgrade FE";
            st = Status::NotSupported("cancel_plan_fragment must provide query_id in request, upgrade FE");
            st.to_protobuf(result->mutable_status());
            return;
        }
        query_id.__set_hi(request->query_id().hi());
        query_id.__set_lo(request->query_id().lo());

        auto query_ctx = _exec_env->query_context_mgr()->get(query_id);
        if (!query_ctx) {
            VLOG(1) << strings::Substitute("QueryContext already destroyed: query_id=$0, fragment_instance_id=$1",
                                           print_id(query_id), print_id(tid));
            st.to_protobuf(result->mutable_status());
            return;
        }
        if (cancel_query_ctx) {
            // cancel query_id
            query_ctx->cancel(Status::Cancelled(reason_string), true);
        } else {
            // cancel fragment
            auto&& fragment_ctx = query_ctx->fragment_mgr()->get(tid);
            if (!fragment_ctx) {
                LOG(INFO) << strings::Substitute(
                        "FragmentContext already destroyed: query_id=$0, fragment_instance_id=$1", print_id(query_id),
                        print_id(tid));
            } else {
                pipeline::cancel_fragment_context(fragment_ctx.get(), Status::Cancelled(reason_string), true);
            }
        }
    } else {
        if (request->has_cancel_reason()) {
            DCHECK(_orchestration_env != nullptr);
            DCHECK(_orchestration_env->fragment_mgr() != nullptr);
            st = _orchestration_env->fragment_mgr()->cancel(tid, request->cancel_reason());
        } else {
            DCHECK(_orchestration_env != nullptr);
            DCHECK(_orchestration_env->fragment_mgr() != nullptr);
            st = _orchestration_env->fragment_mgr()->cancel(tid);
        }
        if (!st.ok()) {
            LOG(WARNING) << "cancel plan fragment failed, errmsg=" << st.message();
        }
    }
    st.to_protobuf(result->mutable_status());
}

template <typename T>
void PInternalServiceImplBase<T>::fetch_data(google::protobuf::RpcController* cntl_base,
                                             const PFetchDataRequest* request, PFetchDataResult* result,
                                             google::protobuf::Closure* done) {
    auto task = [=]() { this->_fetch_data(cntl_base, request, result, done); };
    if (!_exec_env->execution_services().query_rpc_pool->try_offer(std::move(task))) {
        ClosureGuard closure_guard(done);
        Status::ServiceUnavailable("submit fetch_data task failed").to_protobuf(result->mutable_status());
    }
}

template <typename T>
void PInternalServiceImplBase<T>::_fetch_data(google::protobuf::RpcController* cntl_base,
                                              const PFetchDataRequest* request, PFetchDataResult* result,
                                              google::protobuf::Closure* done) {
    auto* cntl = static_cast<brpc::Controller*>(cntl_base);
    auto* ctx = new GetResultBatchCtx(cntl, result, done);
    _exec_env->result_mgr()->fetch_data(request->finst_id(), ctx);
}

template <typename T>
void PInternalServiceImplBase<T>::fetch_datacache(google::protobuf::RpcController* cntl_base,
                                                  const PFetchDataCacheRequest* request,
                                                  PFetchDataCacheResponse* response, google::protobuf::Closure* done) {
    auto task = [=]() { this->_fetch_datacache(cntl_base, request, response, done); };
    if (!_exec_env->execution_services().datacache_rpc_pool->try_offer(std::move(task))) {
        ClosureGuard closure_guard(done);
        Status::ServiceUnavailable("submit fetch_data task failed").to_protobuf(response->mutable_status());
    }
}

template <typename T>
void PInternalServiceImplBase<T>::_fetch_datacache(google::protobuf::RpcController* cntl_base,
                                                   const PFetchDataCacheRequest* request,
                                                   PFetchDataCacheResponse* response, google::protobuf::Closure* done) {
    auto begin_us = GetCurrentTimeMicros();
    // NOTE: we should give a default value to response to avoid concurrent risk
    // If we don't give response here, stream manager will call done->Run before
    // transmit_data(), which will cause a dirty memory access.
    auto* cntl = static_cast<brpc::Controller*>(cntl_base);
    Status st;
    st.to_protobuf(response->mutable_status());

    VLOG_CACHE << "recv fetch_datacache from " << cntl->remote_side().ip << ":" << cntl->remote_side().port
               << ", request_id: " << request->request_id()
               << ", cache_key: " << HashUtil::hash(request->cache_key().data(), request->cache_key().size(), 0)
               << ", offset: " << request->offset() << ", size: " << request->size();

    BlockCache* block_cache = DataCache::GetInstance()->block_cache();
    if (!block_cache || !block_cache->available()) {
        st = Status::ServiceUnavailable("block cache is unavailable");
    } else {
        DiskCacheReadOptions options;
        IOBuffer buf;
        st = block_cache->read(request->cache_key(), request->offset(), request->size(), &buf, &options);
        if (st.ok()) {
            cntl->response_attachment().swap(buf.raw_buf());
        }
    }
    LOG_IF(WARNING, !st.ok()) << "failed to fetch datacache, req_id: " << request->request_id()
                              << ", reason: " << st.message();

    if (done != nullptr) {
        // NOTE: only when done is not null, we can set response status
        st.to_protobuf(response->mutable_status());
        done->Run();
    }
    VLOG_CACHE << "finish fetch_datacache, request_id: " << request->request_id() << ", st: " << st
               << ", size: " << cntl->response_attachment().size()
               << ", latency_us: " << GetCurrentTimeMicros() - begin_us;
}

template <typename T>
void PInternalServiceImplBase<T>::trigger_profile_report(google::protobuf::RpcController* controller,
                                                         const PTriggerProfileReportRequest* request,
                                                         PTriggerProfileReportResult* result,
                                                         google::protobuf::Closure* done) {
    ClosureGuard closure_guard(done);
    result->mutable_status()->set_status_code(TStatusCode::OK);

    TUniqueId query_id;
    DCHECK(request->has_query_id());
    query_id.__set_hi(request->query_id().hi());
    query_id.__set_lo(request->query_id().lo());

    auto&& query_ctx = _exec_env->query_context_mgr()->get(query_id);
    if (query_ctx == nullptr) {
        LOG(WARNING) << "query context is null, query_id=" << print_id(query_id);
        result->mutable_status()->set_status_code(TStatusCode::NOT_FOUND);
        return;
    }

    for (size_t i = 0; i < request->instance_ids_size(); i++) {
        TUniqueId instance_id;
        instance_id.__set_hi(request->instance_ids(i).hi());
        instance_id.__set_lo(request->instance_ids(i).lo());

        auto&& fragment_ctx = query_ctx->fragment_mgr()->get(instance_id);
        if (fragment_ctx == nullptr) {
            LOG(WARNING) << "fragment context is null, query_id=" << print_id(query_id)
                         << ", instance_id=" << print_id(instance_id);
            result->mutable_status()->set_status_code(TStatusCode::NOT_FOUND);
            return;
        }
        pipeline::DriverExecutor* driver_executor = fragment_ctx->workgroup()->executors()->driver_executor();
        driver_executor->report_exec_state(query_ctx.get(), fragment_ctx.get(), Status::OK(), false);
    }
}

template <typename T>
void PInternalServiceImplBase<T>::collect_query_statistics(google::protobuf::RpcController* controller,
                                                           const PCollectQueryStatisticsRequest* request,
                                                           PCollectQueryStatisticsResult* result,
                                                           google::protobuf::Closure* done) {
    ClosureGuard closure_guard(done);
    _exec_env->query_context_mgr()->collect_query_statistics(request, result);
}

template <typename T>
void PInternalServiceImplBase<T>::get_info(google::protobuf::RpcController* controller, const PProxyRequest* request,
                                           PProxyResult* response, google::protobuf::Closure* done) {
    int timeout_ms =
            request->has_timeout() ? request->timeout() * 1000 : config::routine_load_kafka_timeout_second * 1000;

    auto task = [this, request, response, done, timeout_ms]() {
        this->_get_info_impl(request, response, done, timeout_ms);
    };

    auto st = _exec_env->execution_services().load_rpc_pool->submit_func(std::move(task));
    if (!st.ok()) {
        LOG(WARNING) << "get kafka info: " << st << " ,timeout: " << timeout_ms
                     << ", thread pool size: " << _exec_env->execution_services().load_rpc_pool->num_threads();
        ClosureGuard closure_guard(done);
        Status::ServiceUnavailable(
                fmt::format("too busy to get kafka info, please check the kafka broker status, timeout ms: {}",
                            timeout_ms))
                .to_protobuf(response->mutable_status());
    }
}

template <typename T>
void PInternalServiceImplBase<T>::_get_info_impl(const PProxyRequest* request, PProxyResult* response,
                                                 google::protobuf::Closure* done, int timeout_ms) {
    // Destroy the guard first: an evicted consumer's broker close must not hold up the RPC response.
    std::vector<std::shared_ptr<DataConsumer>> evicted_consumers;
    ClosureGuard closure_guard(done);
#ifdef __APPLE__
    Status::NotSupported("get_info is not supported on MacOS").to_protobuf(response->mutable_status());
#else
    // If we use timeout specified by user directly, there will be an issue that librakafka connect to kafka broker
    // time out, but the BE did not have the opportunity to send the error message back to the FE , and the timer on
    // the FE side has already timed out. This mean that the FE cannot retrieve the event message from librdkafka.
    // Therefore, here we are reducing the actual timeout threshold of librdkafka.
    timeout_ms = timeout_ms * 0.8;
    if (timeout_ms <= 0) {
        Status::TimedOut("get kafka info timeout").to_protobuf(response->mutable_status());
        return;
    }
    Status st = Status::OK();
    std::string group_id;
    MonotonicStopWatch watch;
    watch.start();
    DCHECK(_orchestration_env != nullptr);
    auto* routine_load_task_executor = _orchestration_env->routine_load_task_executor();
    DCHECK(routine_load_task_executor != nullptr);
    if (request->has_kafka_meta_request()) {
        std::vector<int32_t> partition_ids;
        st = routine_load_task_executor->get_kafka_partition_meta(request->kafka_meta_request(), &partition_ids,
                                                                  timeout_ms, &group_id, &evicted_consumers);
        if (st.ok()) {
            PKafkaMetaProxyResult* kafka_result = response->mutable_kafka_meta_result();
            for (int32_t id : partition_ids) {
                kafka_result->add_partition_ids(id);
            }
        }
    } else if (request->has_kafka_offset_request()) {
        std::vector<int64_t> beginning_offsets;
        std::vector<int64_t> latest_offsets;
        st = routine_load_task_executor->get_kafka_partition_offset(request->kafka_offset_request(), &beginning_offsets,
                                                                    &latest_offsets, timeout_ms, &group_id,
                                                                    &evicted_consumers);
        if (st.ok()) {
            auto result = response->mutable_kafka_offset_result();
            for (int i = 0; i < beginning_offsets.size(); i++) {
                result->add_partition_ids(request->kafka_offset_request().partition_ids(i));
                result->add_beginning_offsets(beginning_offsets[i]);
                result->add_latest_offsets(latest_offsets[i]);
            }
        }
    } else if (request->has_kafka_commit_offset_request()) {
        st = routine_load_task_executor->commit_kafka_offsets(request->kafka_commit_offset_request(), timeout_ms,
                                                              &group_id, &evicted_consumers);
    } else if (request->has_kafka_offset_batch_request()) {
        for (const auto& offset_req : request->kafka_offset_batch_request().requests()) {
            std::vector<int64_t> beginning_offsets;
            std::vector<int64_t> latest_offsets;

            auto left_ms = timeout_ms - watch.elapsed_time() / 1000 / 1000;
            if (left_ms <= 0) {
                st = Status::TimedOut("get kafka offset batch timeout");
                break;
            }

            st = routine_load_task_executor->get_kafka_partition_offset(offset_req, &beginning_offsets, &latest_offsets,
                                                                        left_ms, &group_id, &evicted_consumers);
            auto offset_result = response->mutable_kafka_offset_batch_result()->add_results();
            if (st.ok()) {
                for (int i = 0; i < beginning_offsets.size(); i++) {
                    offset_result->add_partition_ids(offset_req.partition_ids(i));
                    offset_result->add_beginning_offsets(beginning_offsets[i]);
                    offset_result->add_latest_offsets(latest_offsets[i]);
                }
            } else {
                response->clear_kafka_offset_batch_result();
                break;
            }
        }
    }
    st.to_protobuf(response->mutable_status());
    if (!st.ok()) {
        LOG(WARNING) << "group id " << group_id << " get kafka info timeout. used time(ms) "
                     << watch.elapsed_time() / 1000 / 1000 << ". error: " << st.to_string();
    }
#endif
}

template <typename T>
void PInternalServiceImplBase<T>::get_pulsar_info(google::protobuf::RpcController* controller,
                                                  const PPulsarProxyRequest* request, PPulsarProxyResult* response,
                                                  google::protobuf::Closure* done) {
    int timeout_ms =
            request->has_timeout() ? request->timeout() * 1000 : config::routine_load_pulsar_timeout_second * 1000;

    auto task = [this, request, response, done, timeout_ms]() {
        this->_get_pulsar_info_impl(request, response, done, timeout_ms);
    };

    auto st = _exec_env->execution_services().load_rpc_pool->submit_func(std::move(task));
    if (!st.ok()) {
        LOG(WARNING) << "get pulsar info: " << st << " ,timeout: " << timeout_ms
                     << ", thread pool size: " << _exec_env->execution_services().load_rpc_pool->num_threads();
        ClosureGuard closure_guard(done);
        Status::ServiceUnavailable(fmt::format("too busy to get pulsar info, please check the pulsar status, "
                                               "timeout ms: {}",
                                               timeout_ms))
                .to_protobuf(response->mutable_status());
    }
}

template <typename T>
void PInternalServiceImplBase<T>::_get_pulsar_info_impl(const PPulsarProxyRequest* request,
                                                        PPulsarProxyResult* response, google::protobuf::Closure* done,
                                                        int timeout_ms) {
    // The RPC owns request/response only until the guard runs; consumers own their broker state independently.
    std::vector<std::shared_ptr<DataConsumer>> evicted_consumers;
    ClosureGuard closure_guard(done);
#ifdef __APPLE__
    Status::NotSupported("get_pulsar_info is not supported on MacOS").to_protobuf(response->mutable_status());
#else
    if (timeout_ms <= 0) {
        Status::TimedOut("get pulsar info timeout").to_protobuf(response->mutable_status());
        return;
    }

    DCHECK(_orchestration_env != nullptr);
    auto* routine_load_task_executor = _orchestration_env->routine_load_task_executor();
    DCHECK(routine_load_task_executor != nullptr);

    if (request->has_pulsar_meta_request()) {
        std::vector<std::string> partitions;
        Status st = routine_load_task_executor->get_pulsar_partition_meta(request->pulsar_meta_request(), &partitions,
                                                                          &evicted_consumers);
        if (st.ok()) {
            PPulsarMetaProxyResult* pulsar_result = response->mutable_pulsar_meta_result();
            for (const std::string& p : partitions) {
                pulsar_result->add_partitions(p);
            }
        }
        st.to_protobuf(response->mutable_status());
        return;
    }
    if (request->has_pulsar_backlog_request()) {
        std::vector<int64_t> backlog_nums;
        Status st = routine_load_task_executor->get_pulsar_partition_backlog(request->pulsar_backlog_request(),
                                                                             &backlog_nums, &evicted_consumers);
        if (st.ok()) {
            auto result = response->mutable_pulsar_backlog_result();
            for (int i = 0; i < backlog_nums.size(); i++) {
                result->add_partitions(request->pulsar_backlog_request().partitions(i));
                result->add_backlog_nums(backlog_nums[i]);
            }
        }
        st.to_protobuf(response->mutable_status());
        return;
    }
    if (request->has_pulsar_backlog_batch_request()) {
        for (const auto& backlog_req : request->pulsar_backlog_batch_request().requests()) {
            std::vector<int64_t> backlog_nums;
            Status st = routine_load_task_executor->get_pulsar_partition_backlog(backlog_req, &backlog_nums,
                                                                                 &evicted_consumers);
            auto backlog_result = response->mutable_pulsar_backlog_batch_result()->add_results();
            if (st.ok()) {
                for (int i = 0; i < backlog_nums.size(); i++) {
                    backlog_result->add_partitions(backlog_req.partitions(i));
                    backlog_result->add_backlog_nums(backlog_nums[i]);
                }
            } else {
                response->clear_pulsar_backlog_batch_result();
                st.to_protobuf(response->mutable_status());
                return;
            }
        }
    }
    Status::OK().to_protobuf(response->mutable_status());
#endif
}

template <typename T>
void PInternalServiceImplBase<T>::get_file_schema(google::protobuf::RpcController* controller,
                                                  const PGetFileSchemaRequest* request, PGetFileSchemaResult* response,
                                                  google::protobuf::Closure* done) {
    auto task = [=]() { this->_get_file_schema(controller, request, response, done); };

    auto st = _exec_env->execution_services().load_rpc_pool->submit_func(std::move(task));
    if (!st.ok()) {
        LOG(WARNING) << "get file schema: " << st
                     << ", thread pool size: " << _exec_env->execution_services().load_rpc_pool->num_threads();
        ClosureGuard closure_guard(done);
        Status::ServiceUnavailable("too busy to get file schema").to_protobuf(response->mutable_status());
    }
}

template <typename T>
void PInternalServiceImplBase<T>::process_dictionary_cache(google::protobuf::RpcController* controller,
                                                           const PProcessDictionaryCacheRequest* request,
                                                           PProcessDictionaryCacheResult* response,
                                                           google::protobuf::Closure* done) {
    ClosureGuard closure_guard(done);
    PProcessDictionaryCacheRequestType request_type = request->type();
    auto* dictionary_cache_manager = _exec_env->compute_env()->dictionary_cache_manager();
    switch (request_type) {
    case PProcessDictionaryCacheRequestType::BEGIN: {
        auto st = dictionary_cache_manager->begin(request);
        if (!st.ok()) {
            LOG(WARNING) << st.message();
            Status::InternalError(st.message()).to_protobuf(response->mutable_status());
            break;
        }
        Status::OK().to_protobuf(response->mutable_status());
        break;
    }
    case PProcessDictionaryCacheRequestType::REFRESH: {
        auto st = dictionary_cache_manager->refresh(request);
        if (!st.ok()) {
            LOG(WARNING) << st.message();
            Status::InternalError(st.message()).to_protobuf(response->mutable_status());
            break;
        }
        Status::OK().to_protobuf(response->mutable_status());
        break;
    }
    case PProcessDictionaryCacheRequestType::COMMIT: {
        auto st = dictionary_cache_manager->commit(request);
        if (!st.ok()) {
            LOG(WARNING) << st.message();
            Status::InternalError(st.message()).to_protobuf(response->mutable_status());
            break;
        }
        Status::OK().to_protobuf(response->mutable_status());
        break;
    }
    case PProcessDictionaryCacheRequestType::CLEAR: {
        dictionary_cache_manager->clear(request->dict_id(), request->is_cancel());
        Status::OK().to_protobuf(response->mutable_status());
        break;
    }
    case PProcessDictionaryCacheRequestType::STATISTIC: {
        dictionary_cache_manager->get_info(request->dict_id(), *response);
        Status::OK().to_protobuf(response->mutable_status());
        break;
    }
    default: {
        std::stringstream ss;
        ss << "invalid request type for process_dictionary_cache";
        LOG(WARNING) << ss.str();
        Status::InternalError(ss.str()).to_protobuf(response->mutable_status());
        break;
    }
    }
}

template <typename T>
void PInternalServiceImplBase<T>::fetch_arrow_schema(google::protobuf::RpcController* controller,
                                                     const PFetchArrowSchemaRequest* request,
                                                     PFetchArrowSchemaResult* result, google::protobuf::Closure* done) {
    ClosureGuard closure_guard(done);
    std::shared_ptr<arrow::Schema> schema =
            ExecEnv::GetInstance()->result_mgr()->get_arrow_schema(UniqueId(request->finst_id()).to_thrift());
    if (schema == nullptr) {
        const auto status = Status::NotFound("arrow schema not found");
        status.to_protobuf(result->mutable_status());
        return;
    }

    std::string schema_as_str;
    const auto status = serialize_arrow_schema(&schema, &schema_as_str);
    if (status.ok()) {
        result->set_schema(std::move(schema_as_str));
    }
    status.to_protobuf(result->mutable_status());
}

template <typename T>
void PInternalServiceImplBase<T>::get_csv_splits(google::protobuf::RpcController* controller,
                                                 const PGetCsvSplitsRequest* request, PGetCsvSplitsResult* response,
                                                 google::protobuf::Closure* done) {
    auto task = [=]() { this->_get_csv_splits(controller, request, response, done); };

    auto st = _exec_env->execution_services().load_rpc_pool->submit_func(std::move(task));
    if (!st.ok()) {
        LOG(WARNING) << "get csv splits: " << st
                     << ", thread pool size: " << _exec_env->execution_services().load_rpc_pool->num_threads();
        ClosureGuard closure_guard(done);
        Status::ServiceUnavailable("too busy to get csv splits").to_protobuf(response->mutable_status());
    }
}

template <typename T>
void PInternalServiceImplBase<T>::_get_csv_splits(google::protobuf::RpcController* controller,
                                                  const PGetCsvSplitsRequest* request, PGetCsvSplitsResult* response,
                                                  google::protobuf::Closure* done) {
    ClosureGuard closure_guard(done);
    TGetCsvSplitsRequest t_request;

    auto st = Status::OK();
    DeferOp defer([&st, &response] { st.to_protobuf(response->mutable_status()); });

    {
        auto* cntl = static_cast<brpc::Controller*>(controller);
        auto ser_request = cntl->request_attachment().to_string();
        const auto* buf = (const uint8_t*)ser_request.data();
        uint32_t len = ser_request.size();
        st = deserialize_thrift_msg(buf, &len, TProtocolType::BINARY, &t_request);
        if (!st.ok()) {
            LOG(WARNING) << "deserialize thrift message error: " << st;
            return;
        }
    }

    if (!t_request.__isset.scan_range || !t_request.__isset.split_size) {
        st = Status::InvalidArgument("scan_range and split_size are both required");
        return;
    }
    const auto& scan_range = t_request.scan_range.broker_scan_range;
    if (scan_range.ranges.empty()) {
        st = Status::InvalidArgument("No file to split. Please check the specified path.");
        return;
    }
    if (t_request.split_size <= 0) {
        st = Status::InvalidArgument("split_size must be positive");
        return;
    }

    RuntimeState state(_exec_env);

    std::vector<std::vector<int64_t>> offsets;
    st = FileScanner::csv_split_offsets(&state, scan_range, t_request.split_size, &offsets);
    if (!st.ok()) {
        LOG(WARNING) << "get csv splits failed: " << st;
        return;
    }

    for (const auto& file_offsets : offsets) {
        auto* splits = response->add_splits();
        for (int64_t offset : file_offsets) {
            splits->add_offsets(offset);
        }
    }
}

template <typename T>
void PInternalServiceImplBase<T>::_get_file_schema(google::protobuf::RpcController* controller,
                                                   const PGetFileSchemaRequest* request, PGetFileSchemaResult* response,
                                                   google::protobuf::Closure* done) {
    ClosureGuard closure_guard(done);
    TGetFileSchemaRequest t_request;

    auto st = Status::OK();
    DeferOp defer1([&st, &response] { st.to_protobuf(response->mutable_status()); });

    {
        auto* cntl = static_cast<brpc::Controller*>(controller);
        auto ser_request = cntl->request_attachment().to_string();
        const auto* buf = (const uint8_t*)ser_request.data();
        uint32_t len = ser_request.size();
        st = deserialize_thrift_msg(buf, &len, TProtocolType::BINARY, &t_request);
        if (!st.ok()) {
            LOG(WARNING) << "deserialize thrift message error: " << st;
            return;
        }
    }
    const auto& scan_range = t_request.scan_range.broker_scan_range;
    if (scan_range.ranges.empty()) {
        st = Status::InvalidArgument("No file to scan. Please check the specified path.");
        return;
    }

    RuntimeState state(_exec_env);

    std::vector<SlotDescriptor> schema;
    st = FileScanner::sample_schema(&state, scan_range, &schema);
    if (!st.ok()) {
        LOG(WARNING) << "get schema failed: " << st;
        return;
    }

    for (const auto& slot : schema) {
        slot.to_protobuf(response->add_schema());
    }
    return;
}

template <typename T>
void PInternalServiceImplBase<T>::submit_mv_maintenance_task(google::protobuf::RpcController* controller,
                                                             const PMVMaintenanceTaskRequest* request,
                                                             PMVMaintenanceTaskResult* response,
                                                             google::protobuf::Closure* done) {
    ClosureGuard closure_guard(done);
    (void)controller;
    (void)request;

    Status st = Status::NotSupported("Legacy incremental MV maintenance is no longer supported");
    if (!st.ok()) {
        LOG(WARNING) << "submit mv maintenance task failed, errmsg=" << st.message();
    }
    st.to_protobuf(response->mutable_status());
    return;
}

template <typename T>
void PInternalServiceImplBase<T>::local_tablet_reader_open(google::protobuf::RpcController* controller,
                                                           const PTabletReaderOpenRequest* request,
                                                           PTabletReaderOpenResult* response,
                                                           google::protobuf::Closure* done) {
    ClosureGuard closure_guard(done);
    response->mutable_status()->set_status_code(TStatusCode::NOT_IMPLEMENTED_ERROR);
}

template <typename T>
void PInternalServiceImplBase<T>::local_tablet_reader_close(google::protobuf::RpcController* controller,
                                                            const PTabletReaderCloseRequest* request,
                                                            PTabletReaderCloseResult* response,
                                                            google::protobuf::Closure* done) {
    ClosureGuard closure_guard(done);
    response->mutable_status()->set_status_code(TStatusCode::NOT_IMPLEMENTED_ERROR);
}

template <typename T>
void PInternalServiceImplBase<T>::local_tablet_reader_multi_get(google::protobuf::RpcController* controller,
                                                                const PTabletReaderMultiGetRequest* request,
                                                                PTabletReaderMultiGetResult* response,
                                                                google::protobuf::Closure* done) {
    ClosureGuard closure_guard(done);
    response->mutable_status()->set_status_code(TStatusCode::NOT_IMPLEMENTED_ERROR);
}

template <typename T>
void PInternalServiceImplBase<T>::local_tablet_reader_scan_open(google::protobuf::RpcController* controller,
                                                                const PTabletReaderScanOpenRequest* request,
                                                                PTabletReaderScanOpenResult* response,
                                                                google::protobuf::Closure* done) {
    ClosureGuard closure_guard(done);
    response->mutable_status()->set_status_code(TStatusCode::NOT_IMPLEMENTED_ERROR);
}

template <typename T>
void PInternalServiceImplBase<T>::local_tablet_reader_scan_get_next(google::protobuf::RpcController* controller,
                                                                    const PTabletReaderScanGetNextRequest* request,
                                                                    PTabletReaderScanGetNextResult* response,
                                                                    google::protobuf::Closure* done) {
    ClosureGuard closure_guard(done);
    response->mutable_status()->set_status_code(TStatusCode::NOT_IMPLEMENTED_ERROR);
}

template <typename T>
void PInternalServiceImplBase<T>::execute_command(google::protobuf::RpcController* controller,
                                                  const ExecuteCommandRequestPB* request,
                                                  ExecuteCommandResultPB* response, google::protobuf::Closure* done) {
    ClosureGuard closure_guard(done);
    Status st = starrocks::execute_command(request->command(), request->params(), response->mutable_result());
    if (!st.ok()) {
        LOG(WARNING) << "execute_command failed, errmsg=" << st.to_string();
    }
    st.to_protobuf(response->mutable_status());
}

template <typename T>
void PInternalServiceImplBase<T>::update_fail_point_status(google::protobuf::RpcController* controller,
                                                           const PUpdateFailPointStatusRequest* request,
                                                           PUpdateFailPointStatusResponse* response,
                                                           google::protobuf::Closure* done) {
    ClosureGuard closure_guard(done);
#ifdef FIU_ENABLE
    const auto& name = request->fail_point_name();
    auto fp = starrocks::failpoint::FailPointRegistry::GetInstance()->get(name);
    if (fp == nullptr) {
        Status::InvalidArgument(fmt::format("FailPoint {} is not existed.", name))
                .to_protobuf(response->mutable_status());
        return;
    }
    fp->setMode(starrocks::failpoint::trigger_mode_from_request(*request));
    Status::OK().to_protobuf(response->mutable_status());
#else
    Status::NotSupported("FailPoint is not supported, need re-compile BE with ENABLE_FAULT_INJECTION")
            .to_protobuf(response->mutable_status());
#endif
}

template <typename T>
void PInternalServiceImplBase<T>::list_fail_point(google::protobuf::RpcController* controller,
                                                  const PListFailPointRequest* request,
                                                  PListFailPointResponse* response, google::protobuf::Closure* done) {
    ClosureGuard closure_guard(done);
#ifdef FIU_ENABLE
    starrocks::failpoint::FailPointRegistry::GetInstance()->iterate([&](starrocks::failpoint::FailPoint* fp) {
        auto fp_info = response->add_fail_points();
        *fp_info = fp->to_pb();
    });
#endif
    Status::OK().to_protobuf(response->mutable_status());
}

template <typename T>
Status PInternalServiceImplBase<T>::_exec_short_circuit(brpc::Controller* cntl, const PExecShortCircuitRequest* request,
                                                        PExecShortCircuitResult* response) {
    auto ser_request = cntl->request_attachment().to_string();
    std::shared_ptr<TExecShortCircuitParams> t_requests = std::make_shared<TExecShortCircuitParams>();
    {
        const auto* buf = (const uint8_t*)ser_request.data();
        uint32_t len = ser_request.size();
        RETURN_IF_ERROR(deserialize_thrift_msg(buf, &len, request->attachment_protocol(), t_requests.get()));
    }
    ShortCircuitExecutor executor{_exec_env};
    RETURN_IF_ERROR(executor.prepare(*t_requests));
    RETURN_IF_ERROR(executor.execute());
    RETURN_IF_ERROR(executor.fetch_data(cntl, *response));
    return Status::OK();
}

template <typename T>
void PInternalServiceImplBase<T>::exec_short_circuit(google::protobuf::RpcController* cntl_base,
                                                     const PExecShortCircuitRequest* request,
                                                     PExecShortCircuitResult* response,
                                                     google::protobuf::Closure* done) {
    ClosureGuard closure_guard(done);

    ServiceMetrics::instance()->short_circuit_request_total.increment(1);
    MonotonicStopWatch watch;
    watch.start();

    auto* cntl = static_cast<brpc::Controller*>(cntl_base);
    if (process_exit_in_progress()) {
        cntl->SetFailed(brpc::EINTERNAL, "BE is shutting down");
        return;
    }

    auto st = _exec_short_circuit(cntl, request, response);
    st.to_protobuf(response->mutable_status());
    uint64_t elapsed_time_ns = watch.elapsed_time();
    ServiceMetrics::instance()->short_circuit_request_duration_us.increment(elapsed_time_ns / 1000);
}

template <typename T>
void PInternalServiceImplBase<T>::stream_load(google::protobuf::RpcController* cntl_base,
                                              const PStreamLoadRequest* request, PStreamLoadResponse* response,
                                              google::protobuf::Closure* done) {
    ClosureGuard closure_guard(done);
    auto* cntl = static_cast<brpc::Controller*>(cntl_base);
    if (_batch_write_mgr == nullptr) {
        response->set_json_result(R"({"Status":"Fail","Message":"Batch write manager is unavailable"})");
        return;
    }
    _batch_write_mgr->receive_stream_load_rpc(cntl, request, response);
}

template <typename T>
void PInternalServiceImplBase<T>::update_transaction_state(google::protobuf::RpcController* cntl_base,
                                                           const PUpdateTransactionStateRequest* request,
                                                           PUpdateTransactionStateResponse* response,
                                                           google::protobuf::Closure* done) {
    ClosureGuard closure_guard(done);
    if (_batch_write_mgr == nullptr) {
        Status::ServiceUnavailable("Batch write manager is unavailable").to_protobuf(response->add_results());
        return;
    }
    _batch_write_mgr->update_transaction_state(request, response);
}

template <typename T>
void PInternalServiceImplBase<T>::lookup(google::protobuf::RpcController* cntl_base, const PLookUpRequest* request,
                                         PLookUpResponse* response, google::protobuf::Closure* done) {
    auto* cntl = static_cast<brpc::Controller*>(cntl_base);
    auto* req = const_cast<PLookUpRequest*>(request);

    Status st;
    DeferOp defer([&]() {
        if (!st.ok()) {
            st.to_protobuf(response->mutable_status());
            done->Run();
        }
    });

    if (cntl->request_attachment().size() > 0) {
        // parse chunk
        butil::IOBuf& io_buf = cntl->request_attachment();
        for (size_t i = 0; i < request->request_columns_size(); i++) {
            auto pcolumn = req->mutable_request_columns(i);
            if (UNLIKELY(io_buf.size() < pcolumn->data_size())) {
                auto msg = fmt::format("io_buf size {} is less than column data size {}", io_buf.size(),
                                       pcolumn->data_size());
                LOG(WARNING) << msg;
                st = Status::InternalError(msg);
                return;
            }
            size_t size = io_buf.cutn(pcolumn->mutable_data(), pcolumn->data_size());
            if (UNLIKELY(size != pcolumn->data_size())) {
                auto msg = fmt::format("iobuf read {} != expected {}", size, pcolumn->data_size());
                LOG(WARNING) << msg;
                st = Status::InternalError(msg);
                return;
            }
        }
    } else {
        st = Status::InternalError("no attachment in lookup request");
        return;
    }
    auto request_ctx = std::make_shared<pipeline::RemoteLookUpRequestContext>(cntl, req, response, done);
    st = _exec_env->lookup_dispatcher_mgr()->lookup(request_ctx);
}

template <typename T>
void PInternalServiceImplBase<T>::lookup_close(google::protobuf::RpcController* cntl_base,
                                               const PLookUpCloseRequest* request, PLookUpCloseResponse* response,
                                               google::protobuf::Closure* done) {
    ClosureGuard closure_guard(done);
    if (!request->has_query_id()) {
        Status::InvalidArgument("missing query_id in lookup_close request").to_protobuf(response->mutable_status());
        return;
    }
    TUniqueId query_id;
    query_id.hi = request->query_id().hi();
    query_id.lo = request->query_id().lo();
    auto st = _exec_env->lookup_dispatcher_mgr()->lookup_close(query_id, request->lookup_node_id());
    st.to_protobuf(response->mutable_status());
}

template class PInternalServiceImplBase<PInternalService>;

} // namespace starrocks
