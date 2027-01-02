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

#include "exec/pipeline/exchange/exchange_sink_operator.h"

#include <arpa/inet.h>
#include <malloc.h>

#include <cstring>
#include <iostream>
#include <memory>
#include <random>
#include <utility>

#include "base/compression/block_compression.h"
#include "base/compression/compression_utils.h"
#include "column/column_helper.h"
#include "column/json_column.h"
#include "common/brpc/brpc_stub_cache.h"
#include "common/brpc/internal_service_recoverable_stub.h"
#include "common/config_compression_fwd.h"
#include "common/config_connector_sink_fwd.h"
#include "common/config_exec_flow_fwd.h"
#include "common/config_network_fwd.h"
#include "common/system/backend_options.h"
#include "compute_env/data_stream/data_stream_mgr.h"
#include "compute_env/data_stream/local_pass_through_buffer.h"
#include "exec/exec_env.h"
#include "exec/pipeline/exchange/exchange_compression_strategy.h"
#include "exec/pipeline/exchange/shuffler.h"
#include "exec/pipeline/exchange/sink_buffer.h"
#include "exec/pipeline/fragment_context.h"
#include "exec/pipeline/query_context.h"
#include "exprs/expr.h"
#include "exprs/expr_executor.h"
#include "runtime/bucket_aware_partition.h"
#include "runtime/current_thread.h"
#include "runtime/descriptors.h"
#include "runtime/runtime_state.h"
#include "runtime/serde/protobuf_chunk_serde.h"

namespace starrocks::pipeline {

namespace {

Status attachment_alloc_failed_status(size_t data_size) {
    MemTracker* exceed_tracker = tls_exceed_mem_tracker;
    if (exceed_tracker != nullptr) {
        tls_exceed_mem_tracker = nullptr;
        return Status::MemoryLimitExceeded(exceed_tracker->err_msg(
                fmt::format("try consume:{}", CurrentThread::current().try_consume_mem_size())));
    }
    return Status::MemoryAllocFailed(fmt::format("failed to allocate {} bytes for exchange attachment", data_size));
}

std::shared_ptr<SharedSkewedPartitionRebalancer> create_adaptive_hash_rebalancer(
        const std::vector<TPlanFragmentDestination>& destinations, const std::shared_ptr<SinkBuffer>& buffer,
        FragmentContext* fragment_ctx) {
    const int32_t task_count = static_cast<int32_t>(destinations.size());
    const int64_t min_part_bytes =
            std::max<int64_t>(1, config::connector_sink_skew_rebalance_min_partition_data_processed);
    const int64_t min_global_bytes = std::max<int64_t>(1, config::connector_sink_skew_rebalance_min_data_processed);
    const double skewness_threshold = config::connector_sink_skew_rebalance_skewness_threshold;

    bool enable_backpressure = true;
    if (fragment_ctx != nullptr && fragment_ctx->runtime_state() != nullptr &&
        fragment_ctx->runtime_state()->query_options().__isset.enable_connector_sink_skew_rebalance_backpressure) {
        enable_backpressure =
                fragment_ctx->runtime_state()->query_options().enable_connector_sink_skew_rebalance_backpressure;
    }

    SharedSkewedPartitionRebalancer::BackpressureOptions backpressure;
    if (enable_backpressure && buffer != nullptr) {
        std::vector<int64_t> dest_instance_ids;
        dest_instance_ids.reserve(destinations.size());
        for (const auto& dest : destinations) {
            dest_instance_ids.push_back(dest.fragment_instance_id.lo);
        }
        const int64_t backpressure_ns =
                std::max<int64_t>(0, config::connector_sink_skew_rebalance_backpressure_ms) * 1'000'000L;
        backpressure.should_scale_from_task_fn = [buffer, dest_ids = dest_instance_ids,
                                                  backpressure_ns](int32_t task_id) {
            if (task_id < 0 || static_cast<size_t>(task_id) >= dest_ids.size()) {
                return false;
            }
            const int64_t dur_ns = buffer->dest_queue_congested_duration_ns(dest_ids[task_id]);
            return backpressure_ns <= 0 ? (dur_ns > 0) : (dur_ns >= backpressure_ns);
        };
        backpressure.can_assign_to_task_fn = [buffer, dest_ids = std::move(dest_instance_ids)](int32_t task_id) {
            if (task_id < 0 || static_cast<size_t>(task_id) >= dest_ids.size()) {
                return false;
            }
            return buffer->dest_queue_congested_duration_ns(dest_ids[task_id]) == 0;
        };
        backpressure.has_sustained_backpressure_fn = [buffer, backpressure_ns]() {
            return buffer->has_congested_dest_queue(backpressure_ns);
        };
        backpressure.cooldown_ns = backpressure_ns;
    }

    return std::make_shared<SharedSkewedPartitionRebalancer>(task_count, min_part_bytes, min_global_bytes,
                                                             skewness_threshold, std::move(backpressure));
}

} // namespace

class ExchangeSinkOperator::Channel {
public:
    // Create channel to send data to particular ipaddress/port/query/node
    // combination. buffer_size is specified in bytes and a soft limit on
    // how much tuple data is getting accumulated before being sent; it only applies
    // when data is added via add_row() and not sent directly via send_batch().
    Channel(ExchangeSinkOperator* parent, const TNetworkAddress& brpc_dest, const TUniqueId& fragment_instance_id,
            PlanNodeId dest_node_id, int32_t num_shuffles, bool enable_exchange_pass_through, bool enable_exchange_perf,
            PassThroughChunkBuffer* pass_through_chunk_buffer)
            : _parent(parent),
              _brpc_dest_addr(brpc_dest),
              _fragment_instance_id(fragment_instance_id),
              _dest_node_id(dest_node_id),
              _enable_exchange_pass_through(enable_exchange_pass_through),
              _enable_exchange_perf(enable_exchange_perf),
              _pass_through_context(pass_through_chunk_buffer, fragment_instance_id, dest_node_id),
              _chunks(num_shuffles),
              _chunk_container_usages(num_shuffles, 0),
              _chunk_reference_usages(num_shuffles, 0) {}

    // Initialize channel.
    // Returns OK if successful, error indication otherwise.
    Status init(RuntimeState* state);

    // Send one chunk to remote, this chunk may be batched in this channel.
    Status send_one_chunk(RuntimeState* state, const Chunk* chunk, int32_t driver_sequence, bool eos);

    // Send one chunk to remote, this chunk may be batched in this channel.
    // When the chunk is sent really rather than bachend, *is_real_sent will
    // be set to true.
    Status send_one_chunk(RuntimeState* state, const Chunk* chunk, int32_t driver_sequence, bool eos,
                          bool* is_real_sent);

    // Channel will sent input request directly without batch it.
    // This function is only used when broadcast, because request can be reused
    // by all the channels.
    Status send_chunk_request(RuntimeState* state, PTransmitChunkParamsPtr chunk_request,
                              const butil::IOBuf& attachment, size_t request_byte_size,
                              AttachmentMemAccountingPtr attachment_mem = nullptr);

    // Used when doing shuffle.
    // This function will copy selective rows in chunks to batch.
    // indexes contains row index of chunk and this function will copy from input
    // 'from' and copy 'size' rows
    Status add_rows_selective(Chunk* chunk, int32_t driver_sequence, const uint32_t* row_indexes, uint32_t from,
                              uint32_t size, RuntimeState* state);

    // Send every non-empty partial chunk and clear it (set_num_rows(0), which frees the referenced objects
    // but keeps the containers' capacity), adding the number of rows sent to *num_rows.
    Status flush_buffered_chunks(RuntimeState* state, size_t* num_rows);

    // Free the (cleared) partial chunks in order, capacity included, until the bytes retained by the
    // parent's partial chunks drop to `low_watermark`; a freed chunk is re-created on the next rows for it.
    void release_buffered_chunks(int64_t low_watermark, int64_t* num_released);

    size_t num_buffered_rows() const;

    // Flush buffered rows and close channel. This function don't wait the response
    // of close operation, client should call close_wait() to finish channel's close.
    // We split one close operation into two phases in order to make multiple channels
    // can run parallel.
    Status close(RuntimeState* state, FragmentContext* fragment_ctx);

    std::string get_fragment_instance_id_str() {
        UniqueId uid(_fragment_instance_id);
        return uid.to_string();
    }

    TUniqueId get_fragment_instance_id() { return _fragment_instance_id; }

    bool use_pass_through() const { return _use_pass_through; }

    bool is_local();

private:
    Status _close_internal(RuntimeState* state, FragmentContext* fragment_ctx);
    // Hands the pending request (_chunk_request) to the sink buffer.
    Status _transmit_request(bool eos);

    bool _check_use_pass_through();
    void _prepare_pass_through(RuntimeState* state);
    // Account the memory retained by _chunks[driver_sequence] into the parent's profile counter.
    // Container (capacity) usage is re-read each time, which is O(#columns); memory referenced by
    // out-of-line objects (JSON, bitmap, HLL, ...) is only measured for the rows just appended and
    // accumulated, so the cost stays proportional to the rows copied instead of O(rows) per append.
    void _on_chunk_buffer_appended(int32_t driver_sequence, size_t from, size_t size, bool recount_reference);
    void _on_chunk_buffer_reset(int32_t driver_sequence);
    void _on_chunk_buffer_released(int32_t driver_sequence);
    void _account_chunk_buffer(int64_t delta);

    ExchangeSinkOperator* _parent;

    const TNetworkAddress _brpc_dest_addr;
    const TUniqueId _fragment_instance_id;
    const PlanNodeId _dest_node_id;

    const bool _enable_exchange_pass_through;
    // enable it to profile exchange's performance, which ignores computing local data for exchange_speed/_bytes,
    // because local data isn't accessed by remote network.
    const bool _enable_exchange_perf;
    PassThroughContext _pass_through_context;

    bool _is_first_chunk = true;
    std::shared_ptr<PInternalService_RecoverableStub> _brpc_stub = nullptr;

    // If pipeline level shuffle is enable, the size of the _chunks
    // equals with dop of dest pipeline
    // If pipeline level shuffle is disable, the size of _chunks
    // always be 1
    std::vector<ChunkUniquePtr> _chunks;
    // Last accounted container_memory_usage() and the accumulated reference_memory_usage() of the rows
    // buffered in each entry of _chunks, so only the delta is applied to the counter.
    std::vector<size_t> _chunk_container_usages;
    std::vector<size_t> _chunk_reference_usages;
    PTransmitChunkParamsPtr _chunk_request;
    size_t _current_request_bytes = 0;

    bool _is_inited = false;
    bool _use_pass_through = false;
    // local data is shuffled without really remote network, so it cannot be considered in computing exchange speed.
    bool _ignore_local_data = false;
};

bool ExchangeSinkOperator::Channel::is_local() {
    if (BackendOptions::get_local_ip() != _brpc_dest_addr.hostname) {
        return false;
    }
    if (config::brpc_port != _brpc_dest_addr.port) {
        return false;
    }
    return true;
}

bool ExchangeSinkOperator::Channel::_check_use_pass_through() {
    if (!_enable_exchange_pass_through) {
        return false;
    }
    return is_local();
}

void ExchangeSinkOperator::Channel::_prepare_pass_through(RuntimeState* state) {
    _pass_through_context.init();
    _use_pass_through = _check_use_pass_through();
}

Status ExchangeSinkOperator::Channel::init(RuntimeState* state) {
    if (_is_inited) {
        return Status::OK();
    }

    if (_brpc_dest_addr.hostname.empty()) {
        LOG(WARNING) << "there is no brpc destination address's hostname"
                        ", maybe version is not compatible.";
        return Status::InternalError("no brpc destination");
    }

    // _brpc_timeout_ms = std::min(3600, state->query_options().query_timeout) * 1000;
    // For bucket shuffle, the dest is unreachable, there is no need to establish a connection
    if (_fragment_instance_id.lo == -1) {
        _is_inited = true;
        return Status::OK();
    }
    auto* query_execution_services = state->query_execution_services();
    _brpc_stub = query_execution_services->rpc->brpc_stub_cache->get_stub(_brpc_dest_addr);

    if (_brpc_stub == nullptr) {
        auto msg = fmt::format("The brpc stub of {}:{} is null.", _brpc_dest_addr.hostname, _brpc_dest_addr.port);
        LOG(WARNING) << msg;
        return Status::InternalError(msg);
    }

    _prepare_pass_through(state);
    _ignore_local_data = _enable_exchange_perf && is_local();

    _is_inited = true;
    return Status::OK();
}

// Number of JSON columns of the chunk that are in the flat representation.
static size_t num_flat_json_columns(const Chunk& chunk) {
    size_t num = 0;
    for (const auto& column : chunk.columns()) {
        const Column* data_column = ColumnHelper::get_data_column(column.get());
        if (data_column->is_json() && down_cast<const JsonColumn*>(data_column)->is_flat_json()) {
            ++num;
        }
    }
    return num;
}

void ExchangeSinkOperator::Channel::_on_chunk_buffer_appended(int32_t driver_sequence, size_t from, size_t size,
                                                              bool recount_reference) {
    const Chunk& chunk = *_chunks[driver_sequence];
    const size_t container = chunk.container_memory_usage();
    // The append rewrote the rows already buffered (e.g. flat JSON degraded to plain JSON), so their
    // referenced memory changed too: recount it for the whole chunk instead of adding the appended rows'.
    const size_t reference =
            recount_reference ? chunk.reference_memory_usage()
                              : _chunk_reference_usages[driver_sequence] + chunk.reference_memory_usage(from, size);
    const int64_t delta =
            static_cast<int64_t>(container) - static_cast<int64_t>(_chunk_container_usages[driver_sequence]) +
            static_cast<int64_t>(reference) - static_cast<int64_t>(_chunk_reference_usages[driver_sequence]);
    _chunk_container_usages[driver_sequence] = container;
    _chunk_reference_usages[driver_sequence] = reference;
    _account_chunk_buffer(delta);
}

void ExchangeSinkOperator::Channel::_on_chunk_buffer_reset(int32_t driver_sequence) {
    // set_num_rows(0) destroys the referenced objects but keeps the containers' capacity.
    const size_t container = _chunks[driver_sequence]->container_memory_usage();
    const int64_t delta = static_cast<int64_t>(container) -
                          static_cast<int64_t>(_chunk_container_usages[driver_sequence]) -
                          static_cast<int64_t>(_chunk_reference_usages[driver_sequence]);
    _chunk_container_usages[driver_sequence] = container;
    _chunk_reference_usages[driver_sequence] = 0;
    _account_chunk_buffer(delta);
}

void ExchangeSinkOperator::Channel::_on_chunk_buffer_released(int32_t driver_sequence) {
    const int64_t delta = -static_cast<int64_t>(_chunk_container_usages[driver_sequence]) -
                          static_cast<int64_t>(_chunk_reference_usages[driver_sequence]);
    _chunk_container_usages[driver_sequence] = 0;
    _chunk_reference_usages[driver_sequence] = 0;
    _account_chunk_buffer(delta);
}

void ExchangeSinkOperator::Channel::_account_chunk_buffer(int64_t delta) {
    if (delta == 0) {
        return;
    }
    COUNTER_ADD(_parent->_shuffle_chunk_buffer_peak_mem_usage, delta);
    _parent->_shuffle_buffered_bytes += delta;
}

Status ExchangeSinkOperator::Channel::flush_buffered_chunks(RuntimeState* state, size_t* num_rows) {
    for (int32_t driver_sequence = 0; driver_sequence < _chunks.size(); ++driver_sequence) {
        auto& chunk = _chunks[driver_sequence];
        if (chunk == nullptr || chunk->num_rows() == 0) {
            continue;
        }
        *num_rows += chunk->num_rows();
        RETURN_IF_ERROR(send_one_chunk(state, chunk.get(), driver_sequence, false));
        chunk->set_num_rows(0);
        _on_chunk_buffer_reset(driver_sequence);
    }
    return Status::OK();
}

void ExchangeSinkOperator::Channel::release_buffered_chunks(int64_t low_watermark, int64_t* num_released) {
    for (int32_t driver_sequence = 0; driver_sequence < _chunks.size(); ++driver_sequence) {
        if (_parent->_shuffle_buffered_bytes <= low_watermark) {
            return;
        }
        auto& chunk = _chunks[driver_sequence];
        if (chunk == nullptr) {
            continue;
        }
        DCHECK_EQ(chunk->num_rows(), 0);
        _on_chunk_buffer_released(driver_sequence);
        chunk.reset();
        ++*num_released;
    }
}

size_t ExchangeSinkOperator::Channel::num_buffered_rows() const {
    size_t num_rows = 0;
    for (const auto& chunk : _chunks) {
        if (chunk != nullptr) {
            num_rows += chunk->num_rows();
        }
    }
    return num_rows;
}

Status ExchangeSinkOperator::Channel::add_rows_selective(Chunk* chunk, int32_t driver_sequence, const uint32_t* indexes,
                                                         uint32_t from, uint32_t size, RuntimeState* state) {
    if (UNLIKELY(_chunks[driver_sequence] == nullptr)) {
        _chunks[driver_sequence] = chunk->clone_empty_with_slot(size);
        COUNTER_UPDATE(_parent->_shuffle_chunk_buffer_num_counter, 1);
    }

    if (_chunks[driver_sequence]->num_rows() + size > state->chunk_size()) {
        RETURN_IF_ERROR(send_one_chunk(state, _chunks[driver_sequence].get(), driver_sequence, false));
        // we only clear column data, because we need to reuse column schema
        _chunks[driver_sequence]->set_num_rows(0);
        _on_chunk_buffer_reset(driver_sequence);
    }

    const size_t num_buffered_rows = _chunks[driver_sequence]->num_rows();
    const size_t num_flat_json = num_buffered_rows > 0 ? num_flat_json_columns(*_chunks[driver_sequence]) : 0;
    {
        SCOPED_TIMER(_parent->_shuffle_chunk_append_timer);
        _chunks[driver_sequence]->append_selective(*chunk, indexes, from, size);
        COUNTER_UPDATE(_parent->_shuffle_chunk_append_counter, 1);
    }
    const bool recount_reference =
            num_flat_json > 0 && num_flat_json_columns(*_chunks[driver_sequence]) < num_flat_json;
    _on_chunk_buffer_appended(driver_sequence, num_buffered_rows, size, recount_reference);
    return Status::OK();
}

Status ExchangeSinkOperator::Channel::send_one_chunk(RuntimeState* state, const Chunk* chunk, int32_t driver_sequence,
                                                     bool eos) {
    bool is_real_sent = false;
    return send_one_chunk(state, chunk, driver_sequence, eos, &is_real_sent);
}

Status ExchangeSinkOperator::Channel::send_one_chunk(RuntimeState* state, const Chunk* chunk, int32_t driver_sequence,
                                                     bool eos, bool* is_real_sent) {
    *is_real_sent = false;

    if (_ignore_local_data && !eos) {
        return Status::OK();
    }

    if (_chunk_request == nullptr) {
        _chunk_request = std::make_shared<PTransmitChunkParams>();
        _chunk_request->set_node_id(_dest_node_id);
        _chunk_request->set_sender_id(_parent->_sender_id);
        _chunk_request->set_be_number(_parent->_be_number);
        if (_parent->_is_pipeline_level_shuffle) {
            _chunk_request->set_is_pipeline_level_shuffle(true);
        }
    }

    // If chunk is not null, append it to request
    if (chunk != nullptr) {
        if (_use_pass_through) {
            size_t chunk_size = serde::ProtobufChunkSerde::max_serialized_size(*chunk);
            // -1 means disable pipeline level shuffle
            TRY_CATCH_BAD_ALLOC(
                    _pass_through_context.append_chunk(_parent->_sender_id, chunk, chunk_size,
                                                       _parent->_is_pipeline_level_shuffle ? driver_sequence : -1));
            _current_request_bytes += chunk_size;
            COUNTER_UPDATE(_parent->_bytes_pass_through_counter, chunk_size);
            COUNTER_SET(_parent->_pass_through_buffer_peak_mem_usage, _pass_through_context.total_bytes());
        } else {
            if (_parent->_is_pipeline_level_shuffle) {
                _chunk_request->add_driver_sequences(driver_sequence);
            }
            auto pchunk = _chunk_request->add_chunks();
            TRY_CATCH_BAD_ALLOC(RETURN_IF_ERROR(_parent->serialize_chunk(chunk, pchunk, &_is_first_chunk)));
            _current_request_bytes += pchunk->data().size();
        }
    }

    // Try to accumulate enough bytes before sending a RPC. When eos is true we should send
    // last packet
    if (_current_request_bytes > config::max_transmit_batched_bytes || eos) {
        RETURN_IF_ERROR(_transmit_request(eos));
        *is_real_sent = true;
    }

    return Status::OK();
}

Status ExchangeSinkOperator::Channel::_transmit_request(bool eos) {
    _chunk_request->set_eos(eos);
    _chunk_request->set_use_pass_through(_use_pass_through);
    butil::IOBuf attachment;
    StatusOr<AttachmentMemAccountingPtr> attachment_mem = Status::OK();
    TRY_CATCH_BAD_ALLOC(attachment_mem = _parent->construct_brpc_attachment(_chunk_request, attachment));
    RETURN_IF_ERROR(attachment_mem.status());
    TransmitChunkInfo info = {this->_fragment_instance_id, _brpc_stub,      std::move(_chunk_request), attachment,
                              _current_request_bytes,      _brpc_dest_addr, attachment_mem.value()};
    RETURN_IF_ERROR(_parent->_buffer->add_request(info));
    _current_request_bytes = 0;
    _chunk_request.reset();
    return Status::OK();
}

Status ExchangeSinkOperator::Channel::send_chunk_request(RuntimeState* state, PTransmitChunkParamsPtr chunk_request,
                                                         const butil::IOBuf& attachment, size_t request_byte_size,
                                                         AttachmentMemAccountingPtr attachment_mem) {
    if (_ignore_local_data) {
        return Status::OK();
    }
    chunk_request->set_node_id(_dest_node_id);
    chunk_request->set_sender_id(_parent->_sender_id);
    chunk_request->set_be_number(_parent->_be_number);
    chunk_request->set_eos(false);
    chunk_request->set_use_pass_through(_use_pass_through);
    TransmitChunkInfo info = {this->_fragment_instance_id, _brpc_stub,      std::move(chunk_request), attachment,
                              request_byte_size,           _brpc_dest_addr, std::move(attachment_mem)};
    RETURN_IF_ERROR(_parent->_buffer->add_request(info));

    return Status::OK();
}

Status ExchangeSinkOperator::Channel::_close_internal(RuntimeState* state, FragmentContext* fragment_ctx) {
    // no need to send EOS packet to pseudo destinations in scenarios of bucket shuffle join.
    if (this->_fragment_instance_id.lo == -1) {
        return Status::OK();
    }
    Status res = Status::OK();

    DeferOp op([&res, &fragment_ctx]() {
        if (!res.ok()) {
            LOG(WARNING) << fmt::format("fragment id {} close channel error: {}",
                                        print_id(fragment_ctx->fragment_instance_id()), res.message());
        }
    });

    if (!fragment_ctx->runtime_state()->is_cancelled()) {
        for (auto driver_sequence = 0; driver_sequence < _chunks.size(); ++driver_sequence) {
            if (_chunks[driver_sequence] != nullptr) {
                RETURN_IF_ERROR(res = send_one_chunk(state, _chunks[driver_sequence].get(), driver_sequence, false));
            }
        }
        // Pass-through chunks reach the receiver only when it gets a request from this sender. While other drivers of
        // this fragment instance are still running, the sink buffer drops the EOS below because it carries no chunks,
        // so the rows this driver buffered would wait for the instance's last driver. Hand them over now.
        if (_use_pass_through && _chunk_request != nullptr && _current_request_bytes > 0) {
            RETURN_IF_ERROR(res = _transmit_request(false));
        }
        RETURN_IF_ERROR(res = send_one_chunk(state, nullptr, ExchangeSinkOperator::DEFAULT_DRIVER_SEQUENCE, true));
    }

    return Status::OK();
}

Status ExchangeSinkOperator::Channel::close(RuntimeState* state, FragmentContext* fragment_ctx) {
    return _close_internal(state, fragment_ctx);
}

ExchangeSinkOperator::ExchangeSinkOperator(
        OperatorFactory* factory, int32_t id, int32_t plan_node_id, int32_t driver_sequence,
        const std::shared_ptr<SinkBuffer>& buffer, TPartitionType::type part_type,
        const std::vector<TPlanFragmentDestination>& destinations, bool is_pipeline_level_shuffle,
        const int32_t num_shuffles_per_channel, int32_t sender_id, PlanNodeId dest_node_id,
        const std::vector<ExprContext*>& partition_expr_ctxs, bool enable_exchange_pass_through,
        bool enable_exchange_perf, FragmentContext* const fragment_ctx, const std::vector<int32_t>& output_columns,
        const std::vector<TBucketProperty>& bucket_properties, std::atomic<int32_t>& num_sinkers,
        std::shared_ptr<SharedSkewedPartitionRebalancer> shared_skew_rebalancer,
        std::shared_ptr<RuntimeProfile> skew_metrics_profile)
        : Operator(factory, id, "exchange_sink", plan_node_id, false, driver_sequence),
          _buffer(buffer),
          _part_type(part_type),
          _destinations(destinations),
          _num_shuffles_per_channel(num_shuffles_per_channel > 0 ? num_shuffles_per_channel : 1),
          _sender_id(sender_id),
          _dest_node_id(dest_node_id),
          _partition_expr_ctxs(partition_expr_ctxs),
          _fragment_ctx(fragment_ctx),
          _output_columns(output_columns),
          _bucket_properties(bucket_properties),
          _num_sinkers(num_sinkers) {
    std::map<int64_t, int64_t> fragment_id_to_channel_index;
    RuntimeState* state = fragment_ctx->runtime_state();

    PassThroughChunkBuffer* pass_through_chunk_buffer =
            state->query_execution_services()->runtime->stream_mgr->get_pass_through_chunk_buffer(state->query_id());

    _channels.reserve(destinations.size());
    std::vector<int> driver_sequence_per_channel(destinations.size(), 0);
    for (int i = 0; i < destinations.size(); ++i) {
        const auto& destination = destinations[i];
        const auto& fragment_instance_id = destination.fragment_instance_id;

        auto it = _instance_id2channel.find(fragment_instance_id.lo);
        if (it != _instance_id2channel.end()) {
            _channels.emplace_back(it->second.get());
        } else {
            std::unique_ptr<Channel> channel = std::make_unique<Channel>(
                    this, destination.brpc_server, fragment_instance_id, dest_node_id, _num_shuffles_per_channel,
                    enable_exchange_pass_through, enable_exchange_perf, pass_through_chunk_buffer);
            _channels.emplace_back(channel.get());
            _instance_id2channel.emplace(fragment_instance_id.lo, std::move(channel));
        }

        if (destination.__isset.pipeline_driver_sequence) {
            driver_sequence_per_channel[i] = destination.pipeline_driver_sequence;
            _is_channel_bound_driver_sequence = true;
        }
    }

    // Each channel is bound to a specific driver sequence for the local bucket shuffle join.
    if (_is_channel_bound_driver_sequence) {
        _num_shuffles_per_channel = 1;
        _driver_sequence_per_shuffle = std::move(driver_sequence_per_channel);
    } else {
        _driver_sequence_per_shuffle.reserve(_channels.size() * _num_shuffles_per_channel);
        for (int channel_id = 0; channel_id < _channels.size(); ++channel_id) {
            for (int i = 0; i < _num_shuffles_per_channel; ++i) {
                _driver_sequence_per_shuffle.emplace_back(i);
            }
        }
    }
    _num_shuffles = _channels.size() * _num_shuffles_per_channel;

    _is_pipeline_level_shuffle = is_pipeline_level_shuffle && (_num_shuffles > 1);

    if (_part_type == TPartitionType::ADAPTIVE_HASH_PARTITIONED && _channels.size() > 1) {
        // Layer 1 skew rebalancing operates strictly at BE/channel granularity (dest_dop == 1).
        // Pipeline-level shuffle stays off so all downstream ExchangeSourceOperator drivers pull
        // concurrently from shared queue 0 and intra-BE fan-out is handled by KeyPartitionExchanger.
        DCHECK_EQ(_num_shuffles_per_channel, 1);
        if (shared_skew_rebalancer == nullptr) {
            shared_skew_rebalancer = create_adaptive_hash_rebalancer(_destinations, _buffer, _fragment_ctx);
        }
        _skew_shuffler = std::make_unique<SkewedPartitionShuffler>(std::move(shared_skew_rebalancer), driver_sequence);
        _skew_metrics_profile = skew_metrics_profile != nullptr ? std::move(skew_metrics_profile) : _unique_metrics;
    } else {
        _shuffler = std::make_unique<Shuffler>(get_factory()->runtime_state()->func_version() <= 3,
                                               !_is_channel_bound_driver_sequence, _part_type, _channels.size(),
                                               _num_shuffles_per_channel, !bucket_properties.empty());
    }
}

Status ExchangeSinkOperator::prepare(RuntimeState* state) {
    RETURN_IF_ERROR(Operator::prepare(state));

    _buffer->incr_sinker(state);
    _buffer->attach_observer(state, observer());
    return Status::OK();
}

Status ExchangeSinkOperator::prepare_local_state(RuntimeState* state) {
    RETURN_IF_ERROR(Operator::prepare_local_state(state));

    _be_number = state->be_number();
    if (state->query_options().__isset.enable_exchange_sink_buffer_flush) {
        _enable_shuffle_buffer_flush = state->query_options().enable_exchange_sink_buffer_flush;
    }
    if (state->query_options().__isset.transmission_encode_level) {
        _encode_level = state->query_options().transmission_encode_level;
    }
    // Set exchange hash function version, default to 0 (fnv_hash) for backward compatibility
    if (state->query_options().__isset.exchange_hash_function_version) {
        _exchange_hash_function_version = state->query_options().exchange_hash_function_version;
    }
    // Set compression type according to query options
    if (state->query_options().__isset.transmission_compression_type) {
        TCompressionType::type type = state->query_options().transmission_compression_type;
        if (type == TCompressionType::AUTO) {
            _compress_type = CompressionTypePB::LZ4;
            _compress_strategy = std::make_shared<ExchangeCompressionStrategy>();
        } else {
            _compress_type = CompressionUtils::to_compression_pb(state->query_options().transmission_compression_type);
        }
    } else if (config::compress_rowbatches) {
        // If transmission_compression_type is not set, use compress_rowbatches to check if
        // compress transmitted data.
        _compress_type = CompressionTypePB::LZ4;
    }
    RETURN_IF_ERROR(get_block_compression_codec(_compress_type, &_compress_codec));

    std::string instances;
    for (const auto& channel : _channels) {
        if (instances.empty()) {
            instances = channel->get_fragment_instance_id_str();
        } else {
            instances += ", ";
            instances += channel->get_fragment_instance_id_str();
        }
    }
    _unique_metrics->add_info_string("DestID", std::to_string(_dest_node_id));
    _unique_metrics->add_info_string("DestFragments", instances);
    _unique_metrics->add_info_string("PartType", to_string(_part_type));
    _unique_metrics->add_info_string("ChannelNum", std::to_string(_channels.size()));

    if (_part_type == TPartitionType::HASH_PARTITIONED ||
        _part_type == TPartitionType::BUCKET_SHUFFLE_HASH_PARTITIONED ||
        _part_type == TPartitionType::ADAPTIVE_HASH_PARTITIONED) {
        _partitions_columns.resize(_partition_expr_ctxs.size());
        _unique_metrics->add_info_string("ShuffleNumPerChannel", std::to_string(_num_shuffles_per_channel));
        _unique_metrics->add_info_string("TotalShuffleNum", std::to_string(_num_shuffles));
        _unique_metrics->add_info_string("PipelineLevelShuffle", _is_pipeline_level_shuffle ? "Yes" : "No");
        const char* hash_fn = "fnv";
        if (_part_type == TPartitionType::HASH_PARTITIONED) {
            hash_fn = _exchange_hash_function_version == 1 ? "xxh3" : "fnv";
        } else if (_part_type == TPartitionType::ADAPTIVE_HASH_PARTITIONED) {
            hash_fn = "crc32";
        } else {
            hash_fn = _bucket_properties.empty() ? "crc32" : "murmur";
        }
        _unique_metrics->add_info_string("HashFunction", hash_fn);
        if (_part_type == TPartitionType::ADAPTIVE_HASH_PARTITIONED && _skew_shuffler != nullptr) {
            _unique_metrics->add_info_string(
                    "SkewRebalanceBackpressure",
                    _skew_shuffler->shared_rebalancer()->backpressure_enabled() ? "Yes" : "No");
        }
    }

    // Randomize the order we open/transmit to channels to avoid thundering herd problems.
    _channel_indices.resize(_channels.size());
    std::iota(_channel_indices.begin(), _channel_indices.end(), 0);
    // Initialize a std::mt19937 random number generator with a seed from std::random_device.
    // This is preferred over std::srand and std::rand as it provides better randomization
    // and is thread-safe without locking overhead.
    std::shuffle(_channel_indices.begin(), _channel_indices.end(), std::mt19937(std::random_device()()));

    _bytes_pass_through_counter = ADD_COUNTER(_unique_metrics, "BytesPassThrough", TUnit::BYTES);
    _raw_input_bytes_counter = ADD_COUNTER(_unique_metrics, "RawInputBytes", TUnit::BYTES);
    _serialized_bytes_counter = ADD_COUNTER(_unique_metrics, "SerializedBytes", TUnit::BYTES);
    _compressed_input_bytes_counter = ADD_COUNTER(_unique_metrics, "CompressedInputBytes", TUnit::BYTES);
    _compressed_bytes_counter = ADD_COUNTER(_unique_metrics, "CompressedBytes", TUnit::BYTES);

    _serialize_chunk_timer = ADD_TIMER(_unique_metrics, "SerializeChunkTime");
    _shuffle_hash_timer = ADD_TIMER(_unique_metrics, "ShuffleHashTime");
    _shuffle_chunk_append_counter = ADD_COUNTER(_unique_metrics, "ShuffleChunkAppendCounter", TUnit::UNIT);
    _shuffle_chunk_append_timer = ADD_TIMER(_unique_metrics, "ShuffleChunkAppendTime");
    _compress_timer = ADD_TIMER(_unique_metrics, "CompressTime");
    _pass_through_buffer_peak_mem_usage = _unique_metrics->AddHighWaterMarkCounter(
            "PassThroughBufferPeakMemoryUsage", TUnit::BYTES,
            RuntimeProfile::Counter::create_strategy(TUnit::BYTES, TCounterMergeType::SKIP_FIRST_MERGE));
    _shuffle_chunk_buffer_peak_mem_usage = _unique_metrics->AddHighWaterMarkCounter(
            "ShuffleChunkBufferPeakMemoryUsage", TUnit::BYTES, RuntimeProfile::Counter::create_strategy(TUnit::BYTES));
    _shuffle_chunk_buffer_num_counter = ADD_COUNTER(_unique_metrics, "ShuffleChunkBufferNum", TUnit::UNIT);
    _peak_serialized_chunk_bytes = _unique_metrics->AddHighWaterMarkCounter(
            "PeakSerializedChunkBytes", TUnit::BYTES,
            RuntimeProfile::Counter::create_strategy(TCounterAggregateType::AVG));
    _shuffle_buffer_flush_counter = ADD_COUNTER(_unique_metrics, "ShuffleBufferFlushCount", TUnit::UNIT);
    _shuffle_buffer_flush_rows_counter = ADD_COUNTER(_unique_metrics, "ShuffleBufferFlushRows", TUnit::UNIT);
    _shuffle_buffer_release_counter = ADD_COUNTER(_unique_metrics, "ShuffleBufferReleasedChunks", TUnit::UNIT);

    for (auto& [_, channel] : _instance_id2channel) {
        RETURN_IF_ERROR(channel->init(state));
    }

    _shuffle_channel_ids.resize(state->chunk_size());
    _row_indexes.resize(state->chunk_size());

    return Status::OK();
}

bool ExchangeSinkOperator::is_finished() const {
    return _is_finished;
}

bool ExchangeSinkOperator::need_input() const {
    return !is_finished() && !_buffer->is_full();
}

bool ExchangeSinkOperator::pending_finish() const {
    return _driver_sequence == 0 && !_buffer->is_finished();
}

Status ExchangeSinkOperator::set_cancelled(RuntimeState* state) {
    if (_driver_sequence == 0) {
        _buffer->cancel_one_sinker(state);
    }
    return Status::OK();
}

StatusOr<ChunkPtr> ExchangeSinkOperator::pull_chunk(RuntimeState* state) {
    return Status::InternalError("Shouldn't call pull_chunk from exchange sink.");
}

Status ExchangeSinkOperator::push_chunk(RuntimeState* state, const ChunkPtr& chunk) {
    uint16_t num_rows = chunk->num_rows();
    if (num_rows == 0) {
        return Status::OK();
    }
    DCHECK_LE(num_rows, state->chunk_size());

    Chunk temp_chunk;
    Chunk* send_chunk = chunk.get();
    if (!_output_columns.empty()) {
        for (int32_t cid : _output_columns) {
            temp_chunk.append_column(chunk->get_column_by_slot_id(cid), cid);
        }
        send_chunk = &temp_chunk;
    }

    if (_part_type == TPartitionType::UNPARTITIONED || _num_shuffles == 1) {
        if (_chunk_request == nullptr) {
            _chunk_request = std::make_shared<PTransmitChunkParams>();
        }

        // If we have any channel which can pass through chunks, we use `send_one_chunk`(without serialization)
        int has_not_pass_through = false;
        for (auto idx : _channel_indices) {
            if (_channels[idx]->use_pass_through()) {
                RETURN_IF_ERROR(_channels[idx]->send_one_chunk(state, send_chunk, DEFAULT_DRIVER_SEQUENCE, false));
            } else {
                has_not_pass_through = true;
            }
        }

        // And if we find if there are other channels can not pass through, we have to use old way.
        // Do serialization once, and send serialized data.
        if (has_not_pass_through) {
            // We use sender request to avoid serialize chunk many times.
            // 1. create a new chunk PB to serialize
            ChunkPB* pchunk = _chunk_request->add_chunks();
            // 2. serialize input chunk to pchunk
            TRY_CATCH_BAD_ALLOC(
                    RETURN_IF_ERROR(serialize_chunk(send_chunk, pchunk, &_is_first_chunk, _channels.size())));
            _current_request_bytes += pchunk->data().size();
            // 3. if request bytes exceede the threshold, send current request
            if (_current_request_bytes > config::max_transmit_batched_bytes) {
                butil::IOBuf attachment;
                StatusOr<AttachmentMemAccountingPtr> attachment_mem = Status::OK();
                TRY_CATCH_BAD_ALLOC(attachment_mem = construct_brpc_attachment(_chunk_request, attachment));
                RETURN_IF_ERROR(attachment_mem.status());
                // The same attachment is sent to every non-pass-through channel; charge/release it once.
                auto attachment_mem_ptr = attachment_mem.value();
                for (auto idx : _channel_indices) {
                    if (!_channels[idx]->use_pass_through()) {
                        PTransmitChunkParamsPtr copy = std::make_shared<PTransmitChunkParams>(*_chunk_request);
                        RETURN_IF_ERROR(_channels[idx]->send_chunk_request(state, copy, attachment,
                                                                           _current_request_bytes, attachment_mem_ptr));
                    }
                }
                _current_request_bytes = 0;
                _chunk_request.reset();
            }
        }
    } else if (_part_type == TPartitionType::RANDOM) {
        // Round-robin batches among channels. Wait for the current channel to finish its
        // rpc before overwriting its batch.
        // 1. Get request of that channel
        std::vector<Channel*> local_channels;
        for (const auto& channel : _channels) {
            if (channel->is_local()) {
                local_channels.emplace_back(channel);
            }
        }

        if (local_channels.empty()) {
            local_channels = _channels;
        }

        auto& channel = local_channels[_curr_random_channel_idx];
        bool real_sent = false;
        RETURN_IF_ERROR(channel->send_one_chunk(state, send_chunk, DEFAULT_DRIVER_SEQUENCE, false, &real_sent));
        if (real_sent) {
            _curr_random_channel_idx = (_curr_random_channel_idx + 1) % local_channels.size();
        }
    } else if (_part_type == TPartitionType::HASH_PARTITIONED ||
               _part_type == TPartitionType::BUCKET_SHUFFLE_HASH_PARTITIONED ||
               _part_type == TPartitionType::ADAPTIVE_HASH_PARTITIONED) {
        // hash-partition batch's rows across channels
        {
            SCOPED_TIMER(_shuffle_hash_timer);
            for (size_t i = 0; i < _partitions_columns.size(); ++i) {
                ASSIGN_OR_RETURN(_partitions_columns[i], _partition_expr_ctxs[i]->evaluate(chunk.get()))
                DCHECK(_partitions_columns[i] != nullptr);
            }

            // Compute hash for each partition column
            if (_part_type == TPartitionType::HASH_PARTITIONED) {
                if (_exchange_hash_function_version == 1) {
                    // Use xxh3_hash for better performance
                    _hash_values.assign(num_rows, HashUtil::XXH3_SEED_32);
                    for (const ColumnPtr& column : _partitions_columns) {
                        column->xxh3_hash(&_hash_values[0], 0, num_rows);
                    }
                } else {
                    // Default: use fnv_hash for backward compatibility
                    _hash_values.assign(num_rows, HashUtil::FNV_SEED);
                    for (const ColumnPtr& column : _partitions_columns) {
                        column->fnv_hash(&_hash_values[0], 0, num_rows);
                    }
                }
            } else if (_part_type == TPartitionType::ADAPTIVE_HASH_PARTITIONED) {
                _hash_values.assign(num_rows, 0);
                for (const ColumnPtr& column : _partitions_columns) {
                    column->crc32_hash(&_hash_values[0], 0, num_rows);
                }
            } else if (_bucket_properties.empty()) {
                // The data distribution was calculated using CRC32_HASH,
                // and bucket shuffle need to use the same hash function when sending data
                _hash_values.assign(num_rows, 0);
                for (const ColumnPtr& column : _partitions_columns) {
                    column->crc32_hash(&_hash_values[0], 0, num_rows);
                }
            } else {
                _compute_hash_values_and_bucket_ids();
            }

            // Compute row indexes for each channel's each shuffle
            _channel_row_idx_start_points.assign(_num_shuffles + 1, 0);
            if (_skew_shuffler != nullptr) {
                _skew_shuffler->exchange_shuffle(_shuffle_channel_ids, _hash_values, num_rows,
                                                 static_cast<int64_t>(send_chunk->bytes_usage()));
            } else {
                _shuffler->exchange_shuffle(_shuffle_channel_ids, _hash_values, _bucket_ids, num_rows);
            }

            for (size_t i = 0; i < num_rows; ++i) {
                _channel_row_idx_start_points[_shuffle_channel_ids[i]]++;
            }
            // NOTE:
            // we make the last item equal with number of rows of this chunk
            for (int32_t i = 1; i <= _num_shuffles; ++i) {
                _channel_row_idx_start_points[i] += _channel_row_idx_start_points[i - 1];
            }

            for (int32_t i = num_rows - 1; i >= 0; --i) {
                _row_indexes[_channel_row_idx_start_points[_shuffle_channel_ids[i]] - 1] = i;
                _channel_row_idx_start_points[_shuffle_channel_ids[i]]--;
            }
        }

        for (int32_t channel_id : _channel_indices) {
            if (_channels[channel_id]->get_fragment_instance_id().lo == -1) {
                // dest bucket is no used, continue
                continue;
            }

            for (int32_t i = 0; i < _num_shuffles_per_channel; ++i) {
                int shuffle_id = channel_id * _num_shuffles_per_channel + i;
                int driver_sequence = _driver_sequence_per_shuffle[shuffle_id];

                size_t from = _channel_row_idx_start_points[shuffle_id];
                size_t size = _channel_row_idx_start_points[shuffle_id + 1] - from;
                if (size == 0) {
                    // no data for this channel continue;
                    continue;
                }

                RETURN_IF_ERROR(_channels[channel_id]->add_rows_selective(send_chunk, driver_sequence,
                                                                          _row_indexes.data(), from, size, state));
            }
        }

        const int64_t buffer_mem_limit = config::exchange_sink_buffer_flush_threshold_bytes;
        if (_enable_shuffle_buffer_flush && buffer_mem_limit > 0 && _shuffle_buffered_bytes > buffer_mem_limit) {
            RETURN_IF_ERROR(_flush_shuffle_buffers(state, buffer_mem_limit));
        }
    }
    return Status::OK();
}

Status ExchangeSinkOperator::_flush_shuffle_buffers(RuntimeState* state, int64_t buffer_mem_limit) {
    size_t num_rows = 0;
    // Iterate the channels themselves rather than _channels: with bucket shuffle several destinations
    // share one channel and it must be flushed once.
    for (auto& [_, channel] : _instance_id2channel) {
        RETURN_IF_ERROR(channel->flush_buffered_chunks(state, &num_rows));
    }
    COUNTER_UPDATE(_shuffle_buffer_flush_counter, 1);
    COUNTER_UPDATE(_shuffle_buffer_flush_rows_counter, num_rows);

    // Clearing the chunks only frees the memory referenced by their rows; their capacity is kept so the
    // next rows do not reallocate. That is enough when out-of-line objects dominate. Only if the retained
    // capacity is still above the low watermark, release chunks in order until it is not.
    const int64_t low_watermark = buffer_mem_limit / 2;
    int64_t num_released = 0;
    for (auto& [_, channel] : _instance_id2channel) {
        if (_shuffle_buffered_bytes <= low_watermark) {
            break;
        }
        channel->release_buffered_chunks(low_watermark, &num_released);
    }
    COUNTER_UPDATE(_shuffle_buffer_release_counter, num_released);
    return Status::OK();
}

#ifdef BE_TEST
size_t ExchangeSinkOperator::num_buffered_shuffle_rows_for_testing() const {
    size_t num_rows = 0;
    for (const auto& [_, channel] : _instance_id2channel) {
        num_rows += channel->num_buffered_rows();
    }
    return num_rows;
}

size_t ExchangeSinkOperator::num_buffered_shuffle_rows_for_channel_for_testing(size_t channel_idx) const {
    if (channel_idx >= _channels.size()) {
        return 0;
    }
    return _channels[channel_idx]->num_buffered_rows();
}
#endif

void ExchangeSinkOperator::_compute_hash_values_and_bucket_ids() {
    std::vector<const Column*> partitions_columns;
    partitions_columns.reserve(_partitions_columns.size());
    for (size_t i = 0; i < _partitions_columns.size(); i++) {
        partitions_columns.emplace_back(_partitions_columns[i].get());
    }

    BucketAwarePartitionCtx bctx(_bucket_properties, _hash_values, _round_hashes, _bucket_ids, _round_ids);
    compute_hash_values_and_bucket_ids(partitions_columns, bctx);
}

void ExchangeSinkOperator::update_metrics(RuntimeState* state) {
    if (_driver_sequence == 0) {
        _buffer->update_profile(_unique_metrics.get());
    }
    if (_skew_shuffler != nullptr && _skew_metrics_profile != nullptr) {
        _skew_shuffler->shared_rebalancer()->update_profile(_skew_metrics_profile.get());
    }
}

Status ExchangeSinkOperator::set_finishing(RuntimeState* state) {
    _is_finished = true;
    if (_skew_shuffler != nullptr) {
        _skew_shuffler->flush();
    }

    if (_chunk_request != nullptr) {
        butil::IOBuf attachment;
        StatusOr<AttachmentMemAccountingPtr> attachment_mem = Status::OK();
        TRY_CATCH_BAD_ALLOC(attachment_mem = construct_brpc_attachment(_chunk_request, attachment));
        RETURN_IF_ERROR(attachment_mem.status());
        auto attachment_mem_ptr = attachment_mem.value();
        for (const auto& [_, channel] : _instance_id2channel) {
            PTransmitChunkParamsPtr copy = std::make_shared<PTransmitChunkParams>(*_chunk_request);
            RETURN_IF_ERROR(
                    channel->send_chunk_request(state, copy, attachment, _current_request_bytes, attachment_mem_ptr));
        }
        _current_request_bytes = 0;
        _chunk_request.reset();
    }
    Status status = Status::OK();
    for (auto& [_, channel] : _instance_id2channel) {
        auto tmp_status = channel->close(state, _fragment_ctx);
        if (!tmp_status.ok()) {
            status = tmp_status;
        }
    }

    _buffer->set_finishing();
    return status;
}

void ExchangeSinkOperator::close(RuntimeState* state) {
    if (_skew_shuffler != nullptr) {
        _skew_shuffler->flush();
    }
    if (_driver_sequence == 0) {
        _buffer->update_profile(_unique_metrics.get());
    }
    if (_num_sinkers.fetch_sub(1, std::memory_order_acq_rel) == 1) {
        if (_skew_shuffler != nullptr && _skew_metrics_profile != nullptr) {
            _skew_shuffler->shared_rebalancer()->update_profile(_skew_metrics_profile.get());
        }
        state->query_ctx()->incr_transmitted_bytes(_buffer->get_sent_bytes());
    }
    Operator::close(state);
}

Status ExchangeSinkOperator::serialize_chunk(const Chunk* src, ChunkPB* dst, bool* is_first_chunk, int num_receivers) {
    VLOG_ROW << "[ExchangeSinkOperator] serializing " << src->num_rows() << " rows";
    auto unserialized_bytes = src->bytes_usage();
    COUNTER_UPDATE(_raw_input_bytes_counter, unserialized_bytes * num_receivers);
    int64_t serialization_time_ns = 0;
    {
        ScopedTimer<MonotonicStopWatch> _timer(_serialize_chunk_timer);
        // We only serialize chunk meta for first chunk
        if (*is_first_chunk) {
            _encode_context = serde::EncodeContext::get_encode_context_shared_ptr(src->columns().size(), _encode_level);
            StatusOr<ChunkPB> res = Status::OK();
            TRY_CATCH_BAD_ALLOC(res = serde::ProtobufChunkSerde::serialize(*src, _encode_context));
            RETURN_IF_ERROR(res);
            res->Swap(dst);
            *is_first_chunk = false;
        } else {
            StatusOr<ChunkPB> res = Status::OK();
            TRY_CATCH_BAD_ALLOC(res = serde::ProtobufChunkSerde::serialize_without_meta(*src, _encode_context));
            RETURN_IF_ERROR(res);
            res->Swap(dst);
        }
        serialization_time_ns = _timer.elapsed_time();
    }
    if (_encode_context) {
        _encode_context->set_encode_levels_in_pb(dst);
    }
    DCHECK(dst->has_uncompressed_size());
    DCHECK_EQ(dst->uncompressed_size(), dst->data().size());
    const size_t serialized_size = dst->uncompressed_size();
    COUNTER_UPDATE(_serialized_bytes_counter, serialized_size * num_receivers);
    COUNTER_SET(_peak_serialized_chunk_bytes, static_cast<int64_t>(serialized_size));

    bool use_compression = true;
    // TODO: Better split the large chunk to smaller size and then compress.
    if (_compress_codec != nullptr && _compress_codec->exceed_max_input_size(serialized_size)) {
        if (config::enable_rpc_compress_overflow_skip) {
            LOG(WARNING) << "Serialized size " << serialized_size << " exceeds compression codec max input size "
                         << _compress_codec->max_input_size() << ", skipping compression";
            use_compression = false;
        } else {
            return Status::InternalError(strings::Substitute("The input size for compression should be less than $0",
                                                             _compress_codec->max_input_size()));
        }
    } else if (_compress_strategy) {
        // try compress the ChunkPB data
        use_compression = _compress_strategy->decide();
    }

    if (use_compression && _compress_codec != nullptr && serialized_size > 0) {
        ScopedTimer<MonotonicStopWatch> _timer(_compress_timer);
        BlockCompressionOptions compression_options;
        compression_options.lz4_acceleration = config::lz4_acceleration;

        if (use_compression_pool(_compress_codec->type())) {
            Slice compressed_slice;
            Slice input(dst->data());
            RETURN_IF_ERROR(_compress_codec->compress(input, &compressed_slice, true, serialized_size, nullptr,
                                                      &_compression_scratch, compression_options));
        } else {
            int max_compressed_size = _compress_codec->max_compressed_len(serialized_size);

            if (_compression_scratch.size() < max_compressed_size) {
                _compression_scratch.resize(max_compressed_size);
            }

            Slice compressed_slice{_compression_scratch.data(), _compression_scratch.size()};

            Slice input(dst->data());
            RETURN_IF_ERROR(_compress_codec->compress(input, &compressed_slice, compression_options));
            _compression_scratch.resize(compressed_slice.size);
        }
        if (_compress_strategy) {
            int64_t compression_time_ns = _timer.elapsed_time();
            _compress_strategy->feedback(serialized_size, _compression_scratch.size(), serialization_time_ns,
                                         compression_time_ns);
        }

        COUNTER_UPDATE(_compressed_input_bytes_counter, serialized_size * num_receivers);
        COUNTER_UPDATE(_compressed_bytes_counter, _compression_scratch.size() * num_receivers);
        double compress_ratio = (static_cast<double>(serialized_size)) / _compression_scratch.size();
        VLOG_ROW << "chunk compression: uncompressed size: " << serialized_size
                 << ", compressed size: " << _compression_scratch.size();
        if (LIKELY(compress_ratio > config::rpc_compress_ratio_threshold)) {
            dst->mutable_data()->swap(reinterpret_cast<std::string&>(_compression_scratch));
            dst->set_compress_type(_compress_type);
        }
    }
    return Status::OK();
}

StatusOr<AttachmentMemAccountingPtr> ExchangeSinkOperator::construct_brpc_attachment(
        const PTransmitChunkParamsPtr& chunk_request, butil::IOBuf& attachment) {
    auto accounting = std::make_shared<AttachmentMemAccounting>();
    int64_t attachment_physical_bytes = 0;
    for (int i = 0; i < chunk_request->chunks().size(); ++i) {
        auto* chunk = chunk_request->mutable_chunks(i);
        const size_t data_size = chunk->data().size();
        chunk->set_data_size(data_size);
        if (data_size == 0) {
            continue;
        }

        // Use our own buffer instead of IOBuf's internal block allocation: then the
        // bytes we account for are exactly the payload bytes, not IOBuf BlockRef
        // metadata that is separately allocated and released by IOBuf copies. The
        // malloc hook charges this buffer to the sender tracker; the deleter frees it
        // when the last IOBuf reference goes away. Once the accounting token has been
        // released from the sender chain, the payload belongs to the process root, so
        // the deleter must free under the process tracker even if the last reference is
        // dropped on a driver/teardown thread.
        struct FreeDeleter {
            void operator()(void* ptr) const { ::free(ptr); }
        };
        std::unique_ptr<void, FreeDeleter> data_guard(::malloc(data_size));
        if (UNLIKELY(data_guard == nullptr)) {
            return attachment_alloc_failed_status(data_size);
        }
        void* data = data_guard.get();
        std::memcpy(data, chunk->data().data(), data_size);
        try {
            auto payload_deleter = [accounting](void* ptr) {
                if (accounting->released.load(std::memory_order_acquire)) {
                    CurrentThreadMemTrackerSetter setter(nullptr);
                    ::free(ptr);
                } else {
                    ::free(ptr);
                }
            };
            if (UNLIKELY(attachment.append_user_data(data, data_size, std::move(payload_deleter)) != 0)) {
                // append_user_data does not take ownership on failure; data_guard frees it on return.
                return Status::MemoryAllocFailed(
                        fmt::format("failed to append {} bytes to exchange attachment", data_size));
            }
        } catch (const std::bad_alloc&) {
            // std::function conversion can allocate; data_guard still owns and frees the payload.
            return attachment_alloc_failed_status(data_size);
        }
        data_guard.release();
        attachment_physical_bytes += static_cast<int64_t>(malloc_usable_size(data));
    }

    // Clear payloads only after all chunks were attached successfully, so a failure
    // cannot leave a half-cleared request that looks sendable.
    for (int i = 0; i < chunk_request->chunks().size(); ++i) {
        auto* chunk = chunk_request->mutable_chunks(i);
        chunk->clear_data();
        // If the request is too big, free the memory in order to avoid OOM
        if (_is_large_chunk(chunk->data_size())) {
            chunk->mutable_data()->shrink_to_fit();
        }
    }

    if (attachment_physical_bytes == 0) {
        return AttachmentMemAccountingPtr{};
    }
    accounting->physical_bytes = attachment_physical_bytes;
    return accounting;
}

std::string ExchangeSinkOperator::get_name() const {
    std::string finished = is_finished() ? "X" : "O";
    return fmt::format("{}_{}_{}({}) {{ pending_finish:{} buffer:{} }}", _name, _plan_node_id, (void*)this, finished,
                       pending_finish(), _buffer->to_string());
}

void ExchangeSinkOperator::set_execute_mode(int performance_level) {
    size_t max_memory_usage = config::exchg_node_buffer_size_bytes;
    max_memory_usage = max_memory_usage * std::max(1, _num_sinkers.load());
    _buffer->update_memory_limit(max_memory_usage);
}

ExchangeSinkOperatorFactory::ExchangeSinkOperatorFactory(
        int32_t id, int32_t plan_node_id, std::shared_ptr<SinkBuffer> buffer, TPartitionType::type part_type,
        const std::vector<TPlanFragmentDestination>& destinations, bool is_pipeline_level_shuffle,
        int32_t num_shuffles_per_channel, int32_t sender_id, PlanNodeId dest_node_id,
        std::vector<ExprContext*> partition_expr_ctxs, bool enable_exchange_pass_through, bool enable_exchange_perf,
        FragmentContext* const fragment_ctx, std::vector<int32_t> output_columns,
        std::vector<TBucketProperty> bucket_properties)
        : OperatorFactory(id, "exchange_sink", plan_node_id),
          _buffer(std::move(buffer)),
          _part_type(part_type),
          _destinations(destinations),
          _is_pipeline_level_shuffle(is_pipeline_level_shuffle),
          _num_shuffles_per_channel(num_shuffles_per_channel),
          _sender_id(sender_id),
          _dest_node_id(dest_node_id),
          _partition_expr_ctxs(std::move(partition_expr_ctxs)),
          _enable_exchange_pass_through(enable_exchange_pass_through),
          _enable_exchange_perf(enable_exchange_perf),
          _fragment_ctx(fragment_ctx),
          _output_columns(std::move(output_columns)),
          _bucket_properties(std::move(bucket_properties)) {
    if (_part_type == TPartitionType::ADAPTIVE_HASH_PARTITIONED && _destinations.size() > 1) {
        _skew_rebalancer = create_adaptive_hash_rebalancer(_destinations, _buffer, _fragment_ctx);
    }
}

OperatorPtr ExchangeSinkOperatorFactory::create(int32_t degree_of_parallelism, int32_t driver_sequence) {
    _increment_num_sinkers_no_barrier();
    auto op = std::make_shared<ExchangeSinkOperator>(
            this, _id, _plan_node_id, driver_sequence, _buffer, _part_type, _destinations, _is_pipeline_level_shuffle,
            _num_shuffles_per_channel, _sender_id, _dest_node_id, _partition_expr_ctxs, _enable_exchange_pass_through,
            _enable_exchange_perf, _fragment_ctx, _output_columns, _bucket_properties, _num_sinkers, _skew_rebalancer,
            _skew_metrics_profile);
    if (_skew_rebalancer != nullptr && _skew_metrics_profile == nullptr) {
        _skew_metrics_profile = op->_skew_metrics_profile;
    }
    return op;
}

Status ExchangeSinkOperatorFactory::prepare(RuntimeState* state) {
    RETURN_IF_ERROR(OperatorFactory::prepare(state));

    if (_part_type == TPartitionType::HASH_PARTITIONED ||
        _part_type == TPartitionType::BUCKET_SHUFFLE_HASH_PARTITIONED ||
        _part_type == TPartitionType::ADAPTIVE_HASH_PARTITIONED) {
        RETURN_IF_ERROR(ExprExecutor::prepare(_partition_expr_ctxs, state));
        RETURN_IF_ERROR(ExprExecutor::open(_partition_expr_ctxs, state));
    }
    return Status::OK();
}

void ExchangeSinkOperatorFactory::close(RuntimeState* state) {
    _buffer.reset();
    _skew_rebalancer.reset();
    _skew_metrics_profile.reset();
    ExprExecutor::close(_partition_expr_ctxs, state);
    OperatorFactory::close(state);
}

} // namespace starrocks::pipeline
