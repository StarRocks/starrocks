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

#include "exec/pipeline/exchange/sink_buffer.h"

#include <bthread/bthread.h>
#include <fmt/std.h>

#include <algorithm>
#include <cerrno>
#include <cstddef>
#include <limits>
#include <mutex>
#include <string_view>

#include "base/testutil/sync_point.h"
#include "base/time/time.h"
#include "base/uid_util.h"
#include "base/utility/defer_op.h"
#include "common/brpc/brpc_stub_cache.h"
#include "common/brpc_helper.h"
#include "common/config_exec_flow_fwd.h"
#include "common/config_network_fwd.h"
#include "common/config_rpc_client_fwd.h"
#include "exec/exec_env.h"
#include "exec/pipeline/fragment_context.h"
#include "exec/pipeline/fragment_context_cancel.h"
#include "exec/pipeline/query_context.h"
#include "fmt/core.h"

namespace starrocks::pipeline {

namespace {
template <typename T>
void update_peak(std::atomic<T>& peak, T value) {
    T current = peak.load(std::memory_order_relaxed);
    while (value > current && !peak.compare_exchange_weak(current, value, std::memory_order_relaxed)) {
    }
}
} // namespace

// Tracks logical memory of a shared brpc attachment on the instance/query MemTracker hierarchy
// (excluding the root process_mem_tracker, which already accounts for the physical butil::IOBuf
// blocks via mem_hook). Shared across all broadcast channels and their in-flight bRPC closures so
// the attachment is charged once on creation and released exactly once when the last reference
// is dropped.
class AttachmentMemGuard {
public:
    AttachmentMemGuard(std::weak_ptr<QueryContext> query_ctx_weak, std::weak_ptr<MemTracker> query_mem_tracker_weak,
                       bool has_query_mem_tracker, std::weak_ptr<RuntimeProfile> profile_weak, bool has_profile,
                       std::weak_ptr<MemTracker> mem_tracker_weak, int64_t bytes)
            : _query_ctx_weak(std::move(query_ctx_weak)),
              _query_mem_tracker_weak(std::move(query_mem_tracker_weak)),
              _has_query_mem_tracker(has_query_mem_tracker),
              _profile_weak(std::move(profile_weak)),
              _has_profile(has_profile),
              _mem_tracker_weak(std::move(mem_tracker_weak)),
              _bytes(bytes) {
        if (_bytes > 0) {
            auto query_ctx_guard = _query_ctx_weak.lock();
            auto query_tracker_guard = _query_mem_tracker_weak.lock();
            auto profile_guard = _profile_weak.lock();
            if (query_ctx_guard != nullptr && (!_has_query_mem_tracker || query_tracker_guard != nullptr) &&
                (!_has_profile || profile_guard != nullptr)) {
                if (auto tracker = _mem_tracker_weak.lock()) {
                    tracker->consume_without_root(_bytes);
                    _consumed = true;
                }
            }
        }
    }

    ~AttachmentMemGuard() {
        if (!_consumed) {
            return;
        }
        // Keep QueryContext (ancestor trackers), query_mem_tracker, and RuntimeState's RuntimeProfile
        // (which owns the HighWaterMarkCounter backing instance_mem_tracker::_consumption) alive while
        // releasing from the instance tracker. Local guards destruct in reverse order:
        // tracker -> profile_guard -> query_tracker_guard -> query_ctx_guard.
        // If any of them has already been destroyed (e.g. during fragment/query teardown or graceful
        // shutdown), MemTracker::~MemTracker() has already returned its consumption to ancestor trackers.
        auto query_ctx_guard = _query_ctx_weak.lock();
        if (query_ctx_guard == nullptr) {
            return;
        }
        auto query_tracker_guard = _query_mem_tracker_weak.lock();
        if (_has_query_mem_tracker && query_tracker_guard == nullptr) {
            return;
        }
        auto profile_guard = _profile_weak.lock();
        if (_has_profile && profile_guard == nullptr) {
            return;
        }
        if (auto tracker = _mem_tracker_weak.lock()) {
            tracker->release_without_root(_bytes);
        }
    }

    AttachmentMemGuard(const AttachmentMemGuard&) = delete;
    AttachmentMemGuard& operator=(const AttachmentMemGuard&) = delete;

private:
    std::weak_ptr<QueryContext> _query_ctx_weak;
    std::weak_ptr<MemTracker> _query_mem_tracker_weak;
    bool _has_query_mem_tracker = false;
    std::weak_ptr<RuntimeProfile> _profile_weak;
    bool _has_profile = false;
    std::weak_ptr<MemTracker> _mem_tracker_weak;
    int64_t _bytes = 0;
    bool _consumed = false;
};

AttachmentMemGuardPtr SinkBuffer::create_attachment_mem_guard(RuntimeState* state, size_t bytes) {
    if (bytes == 0 || state == nullptr) {
        return nullptr;
    }
    auto* query_ctx = state->query_ctx();
    auto tracker = state->instance_mem_tracker_ptr();
    if (query_ctx == nullptr || tracker == nullptr) {
        return nullptr;
    }
    auto query_ctx_weak = query_ctx->weak_from_this();
    if (query_ctx_weak.expired()) {
        return nullptr;
    }
    auto query_tracker = state->query_mem_tracker_ptr();
    auto profile = state->runtime_profile_ptr();
    // Allocate the control block under process_mem_tracker so destroying it on a bRPC bthread
    // does not leave a small positive drift on instance_mem_tracker.
    SCOPED_THREAD_LOCAL_MEM_TRACKER_SETTER(nullptr);
    return std::make_shared<AttachmentMemGuard>(std::move(query_ctx_weak), std::weak_ptr<MemTracker>(query_tracker),
                                                query_tracker != nullptr, std::weak_ptr<RuntimeProfile>(profile),
                                                profile != nullptr, std::weak_ptr<MemTracker>(tracker),
                                                static_cast<int64_t>(bytes));
}

SinkBuffer::SinkBuffer(FragmentContext* fragment_ctx, const std::vector<TPlanFragmentDestination>& destinations,
                       bool is_dest_merge)
        : _fragment_ctx(fragment_ctx),
          _mem_tracker(fragment_ctx->runtime_state()->instance_mem_tracker()),
          _brpc_timeout_ms(fragment_ctx->runtime_state()->query_options().query_timeout * 1000),
          _is_dest_merge(is_dest_merge),
          _buffered_mem_usage(std::make_unique<MemTracker>()),
          _rpc_http_min_size(fragment_ctx->runtime_state()->get_rpc_http_min_size()),
          _stub_selection_policy(_stub_selection_policy_from_config()),
          _max_stubs_per_channel(config::brpc_max_stubs_per_exchange_channel),
          _sent_audit_stats_frequency_upper_limit(
                  std::max((int64_t)64, BitUtil::RoundUpToPowerOfTwo(fragment_ctx->total_dop() * 4))) {
    for (const auto& dest : destinations) {
        const auto& instance_id = dest.fragment_instance_id;
        // instance_id.lo == -1 indicates that the destination is pseudo for bucket shuffle join.
        if (instance_id.lo == -1) {
            continue;
        }

        if (_sink_ctxs.count(instance_id.lo) == 0) {
            _sink_ctxs[instance_id.lo] = std::make_unique<SinkContext>();
            auto& ctx = sink_ctx(instance_id.lo);
            ctx.num_sinker = 0;
            ctx.request_seq = -1;
            ctx.max_continuous_acked_seqs = -1;
            ctx.num_finished_rpcs = 0;
            ctx.num_in_flight_rpcs = 0;
            ctx.dest_addrs = dest.brpc_server;

            PUniqueId finst_id;
            finst_id.set_hi(instance_id.hi);
            finst_id.set_lo(instance_id.lo);
            ctx.finst_id = std::move(finst_id);
        }
    }
    _memory_limit = config::sink_buffer_mem_limit_per_driver * _sink_ctxs.size();
}

SinkBuffer::~SinkBuffer() {
    // In some extreme cases, the pipeline driver has not been created yet, and the query is over
    // At this time, sink_buffer also needs to be able to be destructed correctly
    _is_finishing = true;

    DCHECK(is_finished());

    // Release queued brpc attachments and their accounting guards under process_mem_tracker so
    // IOBuf blocks/BigView arrays are freed on the same tracker where they were allocated.
    for (auto& [_, context] : _sink_ctxs) {
        while (!context->buffer.empty()) {
            {
                SCOPED_THREAD_LOCAL_MEM_TRACKER_SETTER(nullptr);
                context->buffer.front().attachment.clear();
                context->buffer.front().attachment_mem_guard.reset();
            }
            context->buffer.pop();
        }
    }
    _sink_ctxs.clear();
}

DeferOp<std::function<void()>> SinkBuffer::defer_notify() {
    return DeferOp<std::function<void()>>([this]() {
        _observable.notify_sink_observers();
        if (bthread_self()) {
            CHECK(tls_thread_status.mem_tracker() == RuntimeEnv::GetInstance()->process_mem_tracker());
        }
    });
}

void SinkBuffer::incr_sinker(RuntimeState* state) {
    for (auto& [_, sink_ctx] : _sink_ctxs) {
        sink_ctx->num_sinker++;
    }
    _num_remaining_eos += _sink_ctxs.size();
}

Status SinkBuffer::add_request(TransmitChunkInfo& request) {
    DCHECK(_num_remaining_eos > 0);
    if (_is_finishing) {
        if (!request.attachment.empty() || request.attachment_mem_guard != nullptr) {
            SCOPED_THREAD_LOCAL_MEM_TRACKER_SETTER(nullptr);
            request.attachment.clear();
            request.attachment_mem_guard.reset();
        }
        return Status::OK();
    }
    if (request.attachment_mem_guard == nullptr && !request.attachment.empty()) {
        request.attachment_mem_guard =
                create_attachment_mem_guard(_fragment_ctx->runtime_state(), request.attachment.size());
    }
    _buffered_mem_usage->consume(request.request_byte_size);
    update_peak(_peak_buffered_requests, ++_num_buffered_requests);
    if (!request.attachment.empty()) {
        _bytes_enqueued += request.attachment.size();
        _request_enqueued++;
    }
    {
        // set stats every _sent_audit_stats_frequency, so FE can get approximate stats even missing eos chunks.
        // _sent_audit_stats_frequency grows exponentially to reduce the costs of collecting stats but
        // let the first (limited) chunks' stats approach truth。
        auto request_sequence = _request_sequence++;
        if (!request.params->eos() && (request_sequence & (_sent_audit_stats_frequency - 1)) == 0) {
            if (_sent_audit_stats_frequency < _sent_audit_stats_frequency_upper_limit) {
                _sent_audit_stats_frequency = _sent_audit_stats_frequency << 1;
            }

            if (auto part_stats = _fragment_ctx->runtime_state()->query_ctx()->intermediate_query_statistic(
                        _delta_bytes_sent.exchange(0))) {
                part_stats->to_pb(request.params->mutable_query_statistics());
            }
        }

        const TUniqueId instance_id = request.fragment_instance_id;
        auto& context = sink_ctx(instance_id.lo);

        // _num_sending_rpc is part of is_finished(), but _try_to_send_rpc() decreases it without notifying.
        // If another thread sets _is_finishing meanwhile (e.g. driver 0 cancels the buffer while this sinker
        // is still sending), its notification and its own pending-finish check may both see this thread as
        // still sending. Under the event scheduler nothing else would wake driver 0 then, so notify here once
        // this thread has left _try_to_send_rpc(). The fragment stays alive because this sinker's driver has
        // not finished yet.
        DeferOp notify_if_finishing([this]() {
            if (_is_finishing) {
                _observable.notify_sink_observers();
            }
        });
        RETURN_IF_ERROR(_try_to_send_rpc(instance_id, [&]() {
            // Swap the IOBuf and move the accounting guard around buffer.push() so:
            // 1) pushing never copies a BigView IOBuf under instance_mem_tracker; and
            // 2) the caller's stack TransmitChunkInfo does not retain a ref to the attachment or guard.
            butil::IOBuf attachment;
            attachment.swap(request.attachment);
            AttachmentMemGuardPtr guard = std::move(request.attachment_mem_guard);
            DeferOp clear_on_error([&]() {
                if (!attachment.empty() || guard != nullptr) {
                    SCOPED_THREAD_LOCAL_MEM_TRACKER_SETTER(nullptr);
                    attachment.clear();
                    guard.reset();
                }
            });
            context.buffer.push(request);
            context.buffer.back().attachment.swap(attachment);
            context.buffer.back().attachment_mem_guard = std::move(guard);
        }));
    }

    return Status::OK();
}

bool SinkBuffer::is_full() const {
    // std::queue' read is concurrent safe without mutex
    // Judgement may not that accurate because we do not known in advance which
    // instance the data to be sent corresponds to
    size_t max_buffer_size = config::pipeline_sink_buffer_size * _sink_ctxs.size();
    size_t buffer_size = 0;
    for (auto& [_, context] : _sink_ctxs) {
        buffer_size += context->buffer.size();
    }
    bool is_full = buffer_size > max_buffer_size;

    if (!is_full && buffer_size > 0) {
        is_full = _buffered_mem_usage->consumption() > _memory_limit;
    }
    int64_t last_full_timestamp = _last_full_timestamp;
    int64_t full_time = _full_time;

    if (is_full && last_full_timestamp == -1) {
        _last_full_timestamp.compare_exchange_weak(last_full_timestamp, MonotonicNanos());
    }
    if (!is_full && last_full_timestamp != -1) {
        // The following two update operations cannot guarantee atomicity as a whole without lock
        // But we can accept bias in estimatation
        _full_time.compare_exchange_weak(full_time, full_time + (MonotonicNanos() - last_full_timestamp));
        _last_full_timestamp.compare_exchange_weak(last_full_timestamp, -1);
    }

    return is_full;
}

void SinkBuffer::update_memory_limit(size_t mem_limit) {
    _memory_limit = mem_limit;
}

std::string SinkBuffer::to_string() const {
    size_t buffer_size = 0;
    for (auto& [_, context] : _sink_ctxs) {
        buffer_size += context->buffer.size();
    }
    return fmt::format("mem_limit:{} buffered_mem_usage: {}, buffer_size: {}", _memory_limit,
                       _buffered_mem_usage->consumption(), buffer_size);
}

void SinkBuffer::set_finishing() {
    _pending_timestamp = MonotonicNanos();
}

bool SinkBuffer::is_finished() const {
    if (!_is_finishing) {
        return false;
    }

    return _num_sending_rpc == 0 && _total_in_flight_rpc == 0;
}

void SinkBuffer::update_profile(RuntimeProfile* profile) {
    RuntimeProfile::Counter* rpc_count = ADD_COUNTER(profile, "RpcCount", TUnit::UNIT);
    RuntimeProfile::Counter* rpc_avg_timer = ADD_TIMER(profile, "RpcAvgTime");
    RuntimeProfile::Counter* network_timer = ADD_TIMER(profile, "NetworkTime");
    RuntimeProfile::Counter* wait_timer = ADD_TIMER(profile, "WaitTime");
    RuntimeProfile::Counter* buffer_full_timer = ADD_CHILD_TIMER(profile, "BufferFullTime", "WaitTime");
    RuntimeProfile::Counter* pending_finish_timer = ADD_CHILD_TIMER(profile, "PendingFinishTime", "WaitTime");
    RuntimeProfile::Counter* overall_timer = ADD_TIMER(profile, "OverallTime");

    COUNTER_SET(rpc_count, _rpc_count.load());
    COUNTER_SET(rpc_avg_timer, _rpc_cumulative_time / std::max(_rpc_count.load(), static_cast<int64_t>(1)));

    COUNTER_SET(network_timer, _network_time());
    COUNTER_SET(overall_timer, _last_receive_time - _first_send_time);

    // The most RPCs and bytes, from this or any other query or load, already in flight on the bRPC stub when this
    // exchange sent an RPC. These are peaks, so merge them like PeakRequestBytes rather than summing them across
    // instances.
    RuntimeProfile::Counter* peak_connection_in_flight_counter =
            profile->add_counter("PeakConnectionInFlightRpcNum", TUnit::UNIT,
                                 RuntimeProfile::Counter::create_strategy(TCounterAggregateType::AVG));
    RuntimeProfile::Counter* peak_connection_in_flight_bytes_counter =
            profile->add_counter("PeakConnectionInFlightBytes", TUnit::BYTES,
                                 RuntimeProfile::Counter::create_strategy(TCounterAggregateType::AVG));
    COUNTER_SET(peak_connection_in_flight_counter, _peak_connection_in_flight_rpc.load(std::memory_order_relaxed));
    COUNTER_SET(peak_connection_in_flight_bytes_counter,
                _peak_connection_in_flight_bytes.load(std::memory_order_relaxed));

    const int64_t buffer_full_time = _full_time.load();
    const int64_t pending_finish_time = MonotonicNanos() - _pending_timestamp;
    COUNTER_SET(buffer_full_timer, buffer_full_time);
    COUNTER_SET(pending_finish_timer, pending_finish_time);
    COUNTER_SET(wait_timer, buffer_full_time + pending_finish_time);

    RuntimeProfile::Counter* bytes_sent_counter = ADD_COUNTER(profile, "BytesSent", TUnit::BYTES);
    RuntimeProfile::Counter* request_sent_counter = ADD_COUNTER(profile, "RequestSent", TUnit::UNIT);
    COUNTER_SET(bytes_sent_counter, _bytes_sent.load());
    COUNTER_SET(request_sent_counter, _request_sent.load());

    RuntimeProfile::Counter* peak_request_bytes_counter = profile->add_counter(
            "PeakRequestBytes", TUnit::BYTES, RuntimeProfile::Counter::create_strategy(TCounterAggregateType::AVG));
    COUNTER_SET(peak_request_bytes_counter, _peak_request_bytes.load());

    RuntimeProfile::Counter* bytes_unsent_counter = ADD_COUNTER(profile, "BytesUnsent", TUnit::BYTES);
    RuntimeProfile::Counter* request_unsent_counter = ADD_COUNTER(profile, "RequestUnsent", TUnit::UNIT);
    COUNTER_SET(bytes_unsent_counter, _bytes_enqueued - _bytes_sent);
    COUNTER_SET(request_unsent_counter, _request_enqueued - _request_sent);

    // Memory of requests that are queued or in flight. It is only released when the RPC completes,
    // so it keeps growing while the receiver holds closures (back pressure) until it reaches
    // SinkBufferMemoryLimit, which is what finally blocks the upstream operators.
    RuntimeProfile::Counter* buffer_peak_mem_counter = ADD_COUNTER(profile, "SinkBufferPeakMemoryUsage", TUnit::BYTES);
    RuntimeProfile::Counter* buffer_mem_limit_counter = ADD_COUNTER(profile, "SinkBufferMemoryLimit", TUnit::BYTES);
    RuntimeProfile::Counter* peak_in_flight_rpc_counter =
            ADD_COUNTER(profile, "SinkBufferPeakInFlightRpcNum", TUnit::UNIT);
    RuntimeProfile::Counter* peak_buffered_request_counter =
            ADD_COUNTER(profile, "SinkBufferPeakRequestNum", TUnit::UNIT);
    COUNTER_SET(buffer_peak_mem_counter, _buffered_mem_usage->peak_consumption());
    COUNTER_SET(buffer_mem_limit_counter, static_cast<int64_t>(_memory_limit));
    COUNTER_SET(peak_in_flight_rpc_counter, static_cast<int64_t>(_peak_in_flight_rpc.load()));
    COUNTER_SET(peak_buffered_request_counter, _peak_buffered_requests.load());

    profile->add_derived_counter(
            "NetworkBandwidth", TUnit::BYTES_PER_SECOND,
            [bytes_sent_counter, network_timer] {
                return RuntimeProfile::units_per_second(bytes_sent_counter, network_timer);
            },
            "");
    profile->add_derived_counter(
            "OverallThroughput", TUnit::BYTES_PER_SECOND,
            [bytes_sent_counter, overall_timer] {
                return RuntimeProfile::units_per_second(bytes_sent_counter, overall_timer);
            },
            "");
}

int64_t SinkBuffer::_network_time() {
    int64_t max = 0;
    for (auto& [_, context] : _sink_ctxs) {
        auto& time_trace = context->network_time;
        double average_concurrency =
                static_cast<double>(time_trace.accumulated_concurrency) / std::max(1, time_trace.times);
        int64_t average_accumulated_time =
                static_cast<int64_t>(time_trace.accumulated_time / std::max(1.0, average_concurrency));
        if (average_accumulated_time > max) {
            max = average_accumulated_time;
        }
    }
    return max;
}

void SinkBuffer::cancel_one_sinker(RuntimeState* const state) {
    auto notify = this->defer_notify();
    _is_finishing = true;
    // Cancel all in-flight RPCs. Without this, a cancelled fragment keeps waiting until these RPCs drain.
    // bthread_id_list_reset() may call on_error() callback of valid call ids, which may lead to deadlock if the thread
    // is still holding the lock. So the lock-and-swap idiom is used. See bRPC comments (id.h) for more details.
    for (auto& [_, sink_context] : _sink_ctxs) {
        bthread_id_list_t tmplist;
        bthread_id_list_init(&tmplist, 0, 0);
        {
            std::lock_guard cids_guard(sink_context->in_flight_rpc_cids_mutex);
            bthread_id_list_swap(&tmplist, &sink_context->in_flight_rpc_cids);
        }
        bthread_id_list_reset(&tmplist, ECANCELED);
        bthread_id_list_destroy(&tmplist);
    }

    if (state != nullptr && state->query_runtime_state() && state->query_runtime_state()->is_query_expired()) {
        // check how many cancel operations are issued, and show the state of that time.
        VLOG_OPERATOR << fmt::format(
                "fragment_instance_id {}, _is_finishing {}, _num_remaining_eos {}, "
                "_num_sending_rpc {}, chunk is full {}",
                print_id(_fragment_ctx->fragment_instance_id()), _is_finishing, _num_remaining_eos, _num_sending_rpc,
                is_full());
    }
}

void SinkBuffer::_update_network_time(const TUniqueId& instance_id, const int64_t send_timestamp,
                                      const int64_t receiver_post_process_time) {
    auto& context = sink_ctx(instance_id.lo);
    const int64_t get_response_timestamp = MonotonicNanos();
    _last_receive_time = get_response_timestamp;
    int32_t concurrency = context.num_in_flight_rpcs;
    int64_t time_usage = get_response_timestamp - send_timestamp - receiver_post_process_time;
    context.network_time.update(time_usage, concurrency);
    _rpc_cumulative_time += time_usage;
    _rpc_count++;
}

void SinkBuffer::_process_send_window(const TUniqueId& instance_id, const int64_t sequence) {
    // Both sender side and receiver side can tolerate disorder of tranmission
    // if receiver side is not ExchangeMergeSortSourceOperator
    if (!_is_dest_merge) {
        return;
    }
    auto& context = sink_ctx(instance_id.lo);
    auto& seqs = context.discontinuous_acked_seqs;
    seqs.insert(sequence);
    auto& max_continuous_acked_seq = context.max_continuous_acked_seqs;
    std::unordered_set<int64_t>::iterator it;
    while ((it = seqs.find(max_continuous_acked_seq + 1)) != seqs.end()) {
        seqs.erase(it);
        ++max_continuous_acked_seq;
    }
}

Status SinkBuffer::_try_to_send_rpc(const TUniqueId& instance_id, const std::function<void()>& pre_works) {
    auto& context = sink_ctx(instance_id.lo);
    std::lock_guard guard(context.mutex);
    pre_works();

    DeferOp decrease_defer([this]() { --_num_sending_rpc; });
    ++_num_sending_rpc;
    TEST_SYNC_POINT("SinkBuffer::_try_to_send_rpc:after_incr_sending");

    // When the driver worker thread sends request and creates the protobuf request,
    // also use process_mem_tracker to record the memory of the protobuf request.
    SCOPED_THREAD_LOCAL_MEM_TRACKER_SETTER(nullptr);
    // must in the same scope following the above

    // Send until the queue is empty or in-flight RPCs reach pipeline_sink_brpc_dop.
    for (;;) {
        if (_is_finishing) {
            return Status::OK();
        }

        auto& buffer = context.buffer;

        bool too_much_brpc_process = false;
        if (_is_dest_merge) {
            // discontinuous_acked_window_size means that we are not received all the ack
            // with sequence from max_continuous_acked_seqs to request_seqs
            // Limit the size of the window to avoid buffering too much out-of-order data at the receiving side
            int64_t discontinuous_acked_window_size = context.request_seq - context.max_continuous_acked_seqs;
            too_much_brpc_process = discontinuous_acked_window_size >= config::pipeline_sink_brpc_dop;
        } else {
            too_much_brpc_process = context.num_in_flight_rpcs >= config::pipeline_sink_brpc_dop;
        }
        if (buffer.empty() || too_much_brpc_process) {
            return Status::OK();
        }

        TransmitChunkInfo& request = buffer.front();
        size_t request_byte_size = request.request_byte_size;

        bool need_wait = false;
        DeferOp pop_defer([this, &need_wait, &buffer, mem_tracker = _mem_tracker]() {
            if (need_wait) {
                return;
            }

            // Release the brpc attachment and its accounting guard under process_mem_tracker (active
            // in _try_to_send_rpc) before switching to instance_mem_tracker for the queue node and
            // protobuf params acquired by ExchangeSinkOperator.
            buffer.front().attachment.clear();
            buffer.front().attachment_mem_guard.reset();

            // The request memory is acquired by ExchangeSinkOperator,
            // so use the instance_mem_tracker passed from ExchangeSinkOperator to release memory.
            // This must be invoked before decrease_defer desctructed to avoid sink_buffer and fragment_ctx released.
            SCOPED_THREAD_LOCAL_MEM_TRACKER_SETTER(mem_tracker);
            buffer.pop();
            --_num_buffered_requests;
        });

        // The order of data transmiting in IO level may not be strictly the same as
        // the order of submitting data packets
        // But we must guarantee that first packet must be received first
        if (context.num_finished_rpcs == 0 && context.num_in_flight_rpcs > 0) {
            need_wait = true;
            return Status::OK();
        }

        if (request.params->eos()) {
            DeferOp eos_defer([this, &instance_id, &need_wait]() {
                if (need_wait) {
                    return;
                }
                if (--_num_remaining_eos == 0) {
                    auto notify = this->defer_notify();
                    _is_finishing = true;
                }
                sink_ctx(instance_id.lo).num_sinker--;
            });
            // Only the last eos is sent to ExchangeSourceOperator. it must be guaranteed that
            // eos is the last packet to send to finish the input stream of the corresponding of
            // ExchangeSourceOperator and eos is sent exactly-once.
            if (context.num_sinker > 1) {
                if (request.params->chunks_size() == 0) {
                    _buffered_mem_usage->release(request_byte_size);
                    continue;
                } else {
                    request.params->set_eos(false);
                }
            } else {
                // The order of data transmiting in IO level may not be strictly the same as
                // the order of submitting data packets
                // But we must guarantee that eos packent must be the last packet
                if (context.num_in_flight_rpcs > 0) {
                    need_wait = true;
                    return Status::OK();
                }

                if (!request.attachment.empty()) {
                    incr_sent_bytes(static_cast<int64_t>(request.attachment.size()));
                    _request_sent++;
                }
                // this is the last eos query, set query stats
                if (auto final_stats = _fragment_ctx->runtime_state()->query_ctx()->intermediate_query_statistic(
                            _delta_bytes_sent.exchange(0))) {
                    final_stats->to_pb(request.params->mutable_query_statistics());
                }
            }
        }

        if (!request.params->eos() || context.num_sinker > 1) {
            if (!request.attachment.empty()) {
                incr_sent_bytes(static_cast<int64_t>(request.attachment.size()));
                _request_sent++;
            }
        }

        *request.params->mutable_finst_id() = context.finst_id;
        request.params->set_sequence(++context.request_seq);

        auto* closure = new DisposableClosure<PTransmitChunkResult, ClosureContext>(
                {instance_id, request.params->sequence(), MonotonicNanos(), std::move(request.attachment_mem_guard)});
        if (_first_send_time == -1) {
            _first_send_time = MonotonicNanos();
        }

        auto query_ctx_weak = _fragment_ctx->runtime_state()->query_ctx()->weak_from_this();

        auto failed_function = [this, request_byte_size, query_ctx_weak](const ClosureContext& ctx,
                                                                         std::string_view rpc_error_msg) noexcept {
            auto query_ctx_guard = query_ctx_weak.lock();
            RETURN_IF(!query_ctx_guard, (void)0);
            auto notify = this->defer_notify();

            auto defer = DeferOp([this]() { --_total_in_flight_rpc; });
            _is_finishing = true;
            auto& context = sink_ctx(ctx.instance_id.lo);
            ++context.num_finished_rpcs;
            --context.num_in_flight_rpcs;
            _buffered_mem_usage->release(request_byte_size);
            ctx.attachment_mem_guard.reset();
            RuntimeEnv::GetInstance()->brpc_iobuf_mem_tracker()->set(butil::IOBuf::block_memory());

            const auto& dest_addr = context.dest_addrs;
            std::string err_msg =
                    fmt::format("transmit chunk rpc failed [dest_instance_id={}] [dest={}:{}] detail:{}",
                                print_id(ctx.instance_id), dest_addr.hostname, dest_addr.port, rpc_error_msg);

            cancel_fragment_context(_fragment_ctx, Status::ThriftRpcError(err_msg));
            LOG(WARNING) << err_msg;
        };

        auto success_function = [this, request_byte_size, query_ctx_weak](const ClosureContext& ctx,
                                                                          const PTransmitChunkResult& result) noexcept {
            auto query_ctx_guard = query_ctx_weak.lock();
            RETURN_IF(!query_ctx_guard, (void)0);
            auto notify = this->defer_notify();

            auto defer = DeferOp([this]() { --_total_in_flight_rpc; });
            Status status(result.status());
            auto& context = sink_ctx(ctx.instance_id.lo);
            ++context.num_finished_rpcs;
            --context.num_in_flight_rpcs;
            _buffered_mem_usage->release(request_byte_size);
            ctx.attachment_mem_guard.reset();
            RuntimeEnv::GetInstance()->brpc_iobuf_mem_tracker()->set(butil::IOBuf::block_memory());

            if (!status.ok()) {
                _is_finishing = true;
                cancel_fragment_context(_fragment_ctx, status);

                const auto& dest_addr = context.dest_addrs;
                LOG(WARNING) << fmt::format("transmit chunk rpc failed [dest_instance_id={}] [dest={}:{}] [msg={}]",
                                            print_id(ctx.instance_id), dest_addr.hostname, dest_addr.port,
                                            status.message());
            } else {
                Status st = _try_to_send_rpc(ctx.instance_id, [&]() {
                    _update_network_time(ctx.instance_id, ctx.send_timestamp, result.receiver_post_process_time());
                    _process_send_window(ctx.instance_id, ctx.sequence);
                });
                if (UNLIKELY(!st.ok())) {
                    _is_finishing = true;
                    cancel_fragment_context(_fragment_ctx, st);

                    const auto& dest_addr = context.dest_addrs;
                    LOG(WARNING) << fmt::format("transmit chunk rpc failed [dest_instance_id={}] [dest={}:{}] [msg={}]",
                                                print_id(ctx.instance_id), dest_addr.hostname, dest_addr.port,
                                                st.message());
                }
            }
        };

        closure->addFailureHandler(failed_function);
        closure->addSuccessHandler(success_function);

        update_peak(_peak_in_flight_rpc, ++_total_in_flight_rpc);
        update_peak(_peak_request_bytes, static_cast<int64_t>(request.attachment.size()));
        ++context.num_in_flight_rpcs;

        closure->cntl.Reset();
        closure->cntl.set_timeout_ms(_brpc_timeout_ms);
        set_ignore_overcrowded_for_query(closure->cntl);

        bool is_launched = false;
        Status st = _send_rpc(closure, request, &is_launched);
        if (UNLIKELY(!is_launched)) {
            delete closure;
            --context.num_in_flight_rpcs;
            --_total_in_flight_rpc;
            _buffered_mem_usage->release(request_byte_size);
            return st;
        }
        RETURN_IF_ERROR(st);
    }
    return Status::OK();
}

Status SinkBuffer::_send_rpc(DisposableClosure<PTransmitChunkResult, ClosureContext>* closure,
                             const TransmitChunkInfo& request, bool* is_launched) {
    *is_launched = false;
    auto register_in_flight_cid = [&]() -> bool {
        // Do not cancel eos request, because eos request is the last request to be sent,
        // and it must be sent to the destination.
        if (request.params->eos()) {
            return true;
        }
        // Synchronize late registration with cancel_one_sinker() (which sets _is_finishing before
        // draining in_flight_rpc_cids under the same mutex):
        // - If cancel_one_sinker() already drained the list, we observe _is_finishing == true and
        //   abort before calling call_id() or launching the RPC.
        // - Otherwise call_id is added before cancel_one_sinker() swaps the list and will be
        //   cancelled with ECANCELED.
        auto& context = sink_ctx(request.fragment_instance_id.lo);
        std::lock_guard cids_guard(context.in_flight_rpc_cids_mutex);
        if (_is_finishing) {
            return false;
        }
        // The call id must be obtained before launching the RPC, as per bRPC doc.
        const auto call_id = closure->cntl.call_id();
        bthread_id_list_add(&context.in_flight_rpc_cids, call_id);
        return true;
    };

    auto expected_iobuf_size = request.attachment.size() + request.params->ByteSizeLong() + sizeof(size_t) * 2;
    if (UNLIKELY(expected_iobuf_size > _rpc_http_min_size)) {
        butil::IOBuf iobuf;
        butil::IOBufAsZeroCopyOutputStream wrapper(&iobuf);
        request.params->SerializeToZeroCopyStream(&wrapper);
        // append params to iobuf
        size_t params_size = iobuf.size();
        closure->cntl.request_attachment().append(&params_size, sizeof(params_size));
        closure->cntl.request_attachment().append(iobuf);
        // append attachment
        size_t attachment_size = request.attachment.size();
        closure->cntl.request_attachment().append(&attachment_size, sizeof(attachment_size));
        closure->cntl.request_attachment().append(request.attachment);
        VLOG_ROW << "issue a http rpc, attachment's size = " << attachment_size
                 << " , total size = " << closure->cntl.request_attachment().size();

        if (UNLIKELY(expected_iobuf_size != closure->cntl.request_attachment().size())) {
            LOG(WARNING) << "http rpc expected iobuf size " << expected_iobuf_size << " != "
                         << " real iobuf size " << closure->cntl.request_attachment().size();
        }
        closure->cntl.http_request().set_content_type("application/proto");
        // create http_stub as needed
        auto res = HttpBrpcStubCache::getInstance()->get_http_stub(request.brpc_addr);
        if (!res.ok()) {
            return res.status();
        }
        if (UNLIKELY(!register_in_flight_cid())) {
            return Status::OK();
        }
        *is_launched = true;
        res.value()->transmit_chunk_via_http(&closure->cntl, nullptr, &closure->result, closure);
    } else {
        closure->cntl.request_attachment().append(request.attachment);
        auto stub = _select_stub(request);
        // A snapshot taken just before the send; other senders on the same stub may change it concurrently, which
        // is acceptable for a diagnostic counter.
        update_peak(_peak_connection_in_flight_rpc, stub->num_in_flight_rpcs());
        update_peak(_peak_connection_in_flight_bytes, stub->num_in_flight_payload_bytes());
        if (UNLIKELY(!register_in_flight_cid())) {
            return Status::OK();
        }
        *is_launched = true;
        stub->transmit_chunk(&closure->cntl, request.params.get(), &closure->result, closure);
    }
    return Status::OK();
}

SinkBuffer::StubSelectionPolicy SinkBuffer::_stub_selection_policy_from_config() {
    // The config only accepts the policies handled here, so any other value cannot reach this point.
    const std::string policy = config::brpc_stub_selection_policy.value();
    if (policy == "least_loaded") {
        // Picking among stubs only matters when a peer can have more than one single connection: with one
        // connection there is nothing to pick from, and pooled or short connections do not share a connection
        // between RPCs.
        if (config::brpc_connection_type == "single" && config::brpc_max_connections_per_server > 1) {
            return StubSelectionPolicy::LEAST_LOADED;
        }
        return StubSelectionPolicy::ROUND_ROBIN;
    }
    if (policy != "round_robin") {
        LOG(WARNING) << "unknown brpc_stub_selection_policy " << policy << ", use round_robin";
    }
    return StubSelectionPolicy::ROUND_ROBIN;
}

std::shared_ptr<PInternalService_RecoverableStub> SinkBuffer::_select_stub(const TransmitChunkInfo& request) {
    switch (_stub_selection_policy) {
    case StubSelectionPolicy::ROUND_ROBIN:
        return _select_stub_round_robin(request);
    case StubSelectionPolicy::LEAST_LOADED:
        return _select_stub_least_loaded(request);
    }
    return _select_stub_round_robin(request);
}

std::shared_ptr<PInternalService_RecoverableStub> SinkBuffer::_select_stub_round_robin(
        const TransmitChunkInfo& request) const {
    return request.brpc_stub;
}

std::shared_ptr<PInternalService_RecoverableStub> SinkBuffer::_select_stub_least_loaded(
        const TransmitChunkInfo& request) {
    auto& context = sink_ctx(request.fragment_instance_id.lo);
    const auto& endpoint = request.brpc_stub->endpoint();
    if (context.stub_pool == nullptr) {
        auto* cache = _fragment_ctx->runtime_state()->query_execution_services()->rpc->brpc_stub_cache;
        if (cache != nullptr) {
            context.stub_pool = cache->get_or_create_pool(endpoint);
        }
    }
    if (context.stub_pool == nullptr) {
        LOG(WARNING) << "no bRPC stub cache to select a stub for " << endpoint << ", use the channel's stub";
        return _select_stub_round_robin(request);
    }
    if (_max_stubs_per_channel > 0) {
        auto stub = _select_stub_within_channel_limit(context, endpoint);
        if (stub == nullptr) {
            LOG(WARNING) << "failed to select a bRPC stub for " << endpoint << ", use the channel's stub";
            return _select_stub_round_robin(request);
        }
        return stub;
    }
    auto selected = context.stub_pool->acquire_least_loaded(endpoint);
    if (!selected.ok()) {
        LOG(WARNING) << "failed to select a bRPC stub for " << endpoint << ": " << selected.status()
                     << ", use the channel's stub";
        return _select_stub_round_robin(request);
    }
    return std::move(selected).value();
}

std::shared_ptr<PInternalService_RecoverableStub> SinkBuffer::_select_stub_within_channel_limit(
        SinkContext& context, const butil::EndPoint& endpoint) {
    auto& own = context.stubs;
    const int64_t batch_bytes = std::max<int64_t>(config::max_transmit_batched_bytes, 1);
    // An idle stub of our own first, then remember the least-loaded busy one, with the same load as
    // BrpcStubCache::StubPool::acquire_least_loaded.
    std::shared_ptr<PInternalService_RecoverableStub> least_loaded;
    int64_t minimum = std::numeric_limits<int64_t>::max();
    for (size_t offset = 0; offset < own.size(); ++offset) {
        const size_t index = (context.next_stub + offset) % own.size();
        const auto& stub = own[index];
        const int64_t in_flight = stub->num_in_flight_rpcs();
        if (in_flight == 0) {
            context.next_stub = index + 1;
            return stub;
        }
        const int64_t load = in_flight + stub->num_in_flight_payload_bytes() / batch_bytes;
        if (load < minimum) {
            minimum = load;
            least_loaded = stub;
        }
    }
    if (own.size() >= static_cast<size_t>(_max_stubs_per_channel)) {
        return least_loaded;
    }
    // All of our own stubs are busy and we may take one more: the least-loaded stub of the whole pool, which is an
    // idle or a new one unless every stub of the pool is busy and the pool cannot grow.
    auto selected = context.stub_pool->acquire_least_loaded(endpoint);
    if (!selected.ok()) {
        LOG(WARNING) << "failed to take another bRPC stub for " << endpoint << ": " << selected.status();
        return least_loaded;
    }
    auto stub = std::move(selected).value();
    if (std::find(own.begin(), own.end(), stub) == own.end()) {
        own.push_back(stub);
    }
    return stub;
}

} // namespace starrocks::pipeline
