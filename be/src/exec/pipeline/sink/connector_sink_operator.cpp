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

#include "connector_sink_operator.h"

#include <tuple>
#include <utility>

#include "compute_env/workgroup/pipeline_executor_set.h"
#include "compute_env/workgroup/work_group.h"
#include "exec/exec_env.h"
#include "exec/pipeline/fragment_context.h"
#include "exec/pipeline/fragment_context_cancel.h"
#include "exec_primitive/pipeline/primitives/driver_executor.h"
#include "formats/io/async_flush_stream_poller.h"
#include "formats/utils.h"
#include "glog/logging.h"
#include "runtime/current_thread.h"

namespace starrocks::pipeline {

ConnectorSinkOperator::ConnectorSinkOperator(OperatorFactory* factory, int32_t id, int32_t plan_node_id,
                                             int32_t driver_sequence,
                                             std::unique_ptr<connector::ConnectorSink> connector_sink,
                                             std::shared_ptr<connector::SinkMemoryManager> sink_mem_mgr,
                                             FragmentContext* fragment_context, std::atomic<int32_t>& num_sinkers)
        : Operator(factory, id, "connector_sink", plan_node_id, false, driver_sequence),
          _connector_sink(std::move(connector_sink)),
          _io_poller(std::make_unique<formats::AsyncFlushStreamPoller>()),
          _sink_mem_mgr(std::move(sink_mem_mgr)),
          _fragment_context(fragment_context),
          _num_sinkers(num_sinkers) {}

Status ConnectorSinkOperator::prepare(RuntimeState* state) {
#ifndef BE_TEST
    RETURN_IF_ERROR(Operator::prepare(state));
#endif
    RETURN_IF_ERROR(_connector_sink->init(_io_poller.get(), _unique_metrics.get(), _sink_mem_mgr.get()));
    return Status::OK();
}

void ConnectorSinkOperator::close(RuntimeState* state) {
    if (_is_cancelled) {
        _connector_sink->rollback();
    }
#ifndef BE_TEST
    Operator::close(state);
#endif
}

bool ConnectorSinkOperator::need_input() const {
    if (_no_more_input) {
        return false;
    }

    auto* runtime_state = _fragment_context->runtime_state();
    Status status;
    bool can_accept_more_input;
    {
        SCOPED_THREAD_LOCAL_MEM_TRACKER_SETTER(runtime_state->instance_mem_tracker());
        std::tie(status, std::ignore) = _io_poller->poll();
        if (status.ok()) {
            status = _connector_sink->status();
        }
        can_accept_more_input = _sink_mem_mgr->can_accept_more_input(_connector_sink->op_mem_mgr());
    }
    if (!status.ok()) {
        LOG(WARNING) << "cancel fragment: " << status;
        cancel_fragment_context(_fragment_context, status);
    }

    return can_accept_more_input;
}

bool ConnectorSinkOperator::is_finished() const {
    if (!_no_more_input) {
        return false;
    }

    auto* runtime_state = _fragment_context->runtime_state();
    Status status;
    bool finished;
    {
        SCOPED_THREAD_LOCAL_MEM_TRACKER_SETTER(runtime_state->instance_mem_tracker());
        auto [io_status, io_finished] = _io_poller->poll();
        finished = io_finished && _connector_sink->is_finished();
        // A spill failure may be followed by an output-close failure while draining the stream.
        status = _connector_sink->status();
        status.update(std::move(io_status));
    }
    if (!status.ok()) {
        LOG(WARNING) << "cancel fragment: " << status;
        cancel_fragment_context(_fragment_context, status);
    }
    return finished;
}

Status ConnectorSinkOperator::set_finishing(RuntimeState* state) {
    _no_more_input = true;

    Status st = _connector_sink->finish();

    // Decrement the counter unconditionally so the parallelism bookkeeping stays correct even when finish() fails.
    const bool is_last_sinker = _num_sinkers.fetch_sub(1, std::memory_order_acq_rel) == 1;
    if (st.ok() && is_last_sinker) {
        // Audit statistics do not encode query status. As with other final sinks, capture
        // counters when the last sinker enters FINISHING; later connector errors are propagated
        // through fragment cancellation.
        _fragment_context->workgroup()->executors()->driver_executor()->report_audit_statistics(state->query_ctx(),
                                                                                                state->fragment_ctx());
    }
    return st;
}

bool ConnectorSinkOperator::pending_finish() const {
    return !is_finished();
}

Status ConnectorSinkOperator::set_cancelled(RuntimeState* state) {
    _is_cancelled = true;
    return Status::OK();
}

StatusOr<ChunkPtr> ConnectorSinkOperator::pull_chunk(RuntimeState* state) {
    return Status::NotSupported("ConnectorSinkOperator::pull_chunk");
}

Status ConnectorSinkOperator::push_chunk(RuntimeState* state, const ChunkPtr& chunk) {
    RETURN_IF_ERROR(_connector_sink->add(chunk));
    return Status::OK();
}

ConnectorSinkOperatorFactory::ConnectorSinkOperatorFactory(
        int32_t id, std::unique_ptr<connector::ConnectorSinkProvider> data_sink_provider,
        FragmentContext* fragment_context)
        : OperatorFactory(id, "connector_sink", Operator::s_pseudo_plan_node_id_for_final_sink),
          _data_sink_provider(std::move(data_sink_provider)),
          _fragment_context(fragment_context) {
    MemTracker* query_pool_tracker = RuntimeEnv::GetInstance()->query_pool_mem_tracker();
    MemTracker* query_tracker = _fragment_context->runtime_state()->query_mem_tracker_ptr().get();
    _sink_mem_mgr = std::make_shared<connector::SinkMemoryManager>(query_pool_tracker, query_tracker);
}

OperatorPtr ConnectorSinkOperatorFactory::create(int32_t degree_of_parallelism, int32_t driver_sequence) {
    _increment_num_sinkers_no_barrier();
    auto connector_sink = _data_sink_provider->create_sink(driver_sequence).value();
    return std::make_shared<ConnectorSinkOperator>(this, _id, Operator::s_pseudo_plan_node_id_for_final_sink,
                                                   driver_sequence, std::move(connector_sink), _sink_mem_mgr,
                                                   _fragment_context, _num_sinkers);
}

} // namespace starrocks::pipeline
