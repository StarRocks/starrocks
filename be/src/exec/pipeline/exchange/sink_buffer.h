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

#pragma once

#include <bthread/id.h>
#include <bthread/mutex.h>

#include <atomic>
#include <functional>
#include <list>
#include <memory>
#include <queue>
#include <unordered_set>
#include <vector>

#include "base/brpc/disposable_closure.h"
#include "base/phmap/phmap.h"
#include "base/utility/defer_op.h"
#include "common/brpc/brpc_stub_cache.h"
#include "common/brpc/internal_service_recoverable_stub.h"
#include "exec/pipeline/fragment_context.h"
#include "runtime/current_thread.h"
#include "runtime/mem_tracker.h"
#include "runtime/runtime_fwd.h"

namespace starrocks::pipeline {

using PTransmitChunkParamsPtr = std::shared_ptr<PTransmitChunkParams>;
struct ClosureContext {
    TUniqueId instance_id;
    int64_t sequence;
    int64_t send_timestamp;
};

// One physical exchange attachment can be shared by several broadcast destination requests:
// copying butil::IOBuf shares the underlying blocks, and the allocator hook charges the attachment
// bytes only once (on the sender's thread tracker). Track that single charge so SinkBuffer can
// release it once from the sender chain when the attachment first goes in flight; the process root
// keeps the physical charge until the bRPC closure releases the request attachment.
struct AttachmentMemAccounting {
    explicit AttachmentMemAccounting(int64_t bytes = 0) : physical_bytes(bytes) {}
    int64_t physical_bytes;
    std::atomic<bool> released{false};
};
using AttachmentMemAccountingPtr = std::shared_ptr<AttachmentMemAccounting>;

struct TransmitChunkInfo {
    // For BUCKET_SHUFFLE_HASH_PARTITIONED, multiple channels may be related to
    // a same exchange source fragment instance, so we should use fragment_instance_id
    // of the destination as the key of destination instead of channel_id.
    TUniqueId fragment_instance_id;
    std::shared_ptr<PInternalService_RecoverableStub> brpc_stub;
    PTransmitChunkParamsPtr params;
    butil::IOBuf attachment;
    // The byte size of this request
    // maybe passthrough or rpc request (physical attachment size)
    size_t request_byte_size;
    const TNetworkAddress brpc_addr;
    // Physical payload charge shared by requests built from the same attachment.
    // Set by ExchangeSinkOperator from construct_brpc_attachment(); null means no payload.
    AttachmentMemAccountingPtr attachment_mem;
};

// TimeTrace is introduced to estimate time more accurately.
// For every update
// 1. times will be increased by 1.
// 2. sample time will be accumulated to accumulated_time.
// 3. sample concurrency will be accumulated to accumulated_concurrency.
// So we can get the average time of each direction by
// `average_concurrency = accumulated_concurrency / times`
// `average_time = accumulated_time / average_concurrency`
struct TimeTrace {
    int32_t times = 0;
    int64_t accumulated_time = 0;
    int32_t accumulated_concurrency = 0;

    void update(int64_t time, int32_t concurrency) {
        times++;
        accumulated_time += time;
        accumulated_concurrency += concurrency;
    }
};

class SinkBuffer {
public:
    SinkBuffer(FragmentContext* fragment_ctx, const std::vector<TPlanFragmentDestination>& destinations,
               bool is_dest_merge);
    ~SinkBuffer();

    Status add_request(TransmitChunkInfo& request);
    bool is_full() const;

    void set_finishing();
    bool is_finished() const;

    // Add counters to the given profile
    void update_profile(RuntimeProfile* profile);

    // When all the ExchangeSinkOperator shared this SinkBuffer are cancelled,
    // the rest chunk request and EOS request needn't be sent anymore.
    void cancel_one_sinker(RuntimeState* const state);

    void incr_sinker(RuntimeState* state);

    void attach_observer(RuntimeState* state, PipelineObserver* observer) { _observable.add_observer(state, observer); }
    void notify_observers() { _observable.notify_sink_observers(); }
    DeferOp<std::function<void()>> defer_notify();

    int64_t get_sent_bytes() const { return _bytes_sent; }

    void update_memory_limit(size_t mem_limit);

    // Returns how long (in nanoseconds) the given destination's send queue has been continuously congested
    // (queued requests waiting behind saturated in-flight RPCs), or 0 if not currently congested.
    int64_t dest_queue_congested_duration_ns(int64_t dest_instance_id_lo, int64_t now_ns) const;
    int64_t dest_queue_congested_duration_ns(int64_t dest_instance_id_lo) const;

    // Returns true if any destination's send queue has been continuously congested for at least `threshold_ns`.
    bool has_congested_dest_queue(int64_t threshold_ns, int64_t now_ns) const;
    bool has_congested_dest_queue(int64_t threshold_ns) const;

    std::string to_string() const;

private:
    using Mutex = bthread::Mutex;

    void _update_network_time(const TUniqueId& instance_id, const int64_t send_timestamp,
                              const int64_t receiver_post_process_time);
    // Update the discontinuous acked window, here are the invariants:
    // all acks received with sequence from [0, _max_continuous_acked_seqs[x]]
    // not all the acks received with sequence from [_max_continuous_acked_seqs[x]+1, _request_seqs[x]]
    // _discontinuous_acked_seqs[x] stored the received discontinuous acks
    void _process_send_window(const TUniqueId& instance_id, const int64_t sequence);

    // Send the destination's queued requests until the queue is empty or in-flight RPCs reach pipeline_sink_brpc_dop
    // And we need to put this function and other extra works(pre_works) together as an atomic operation
    Status _try_to_send_rpc(const TUniqueId& instance_id, const std::function<void()>& pre_works);

    // send by rpc or http
    Status _send_rpc(DisposableClosure<PTransmitChunkResult, ClosureContext>* closure, const TransmitChunkInfo& req);

    // How a request picks the bRPC stub that sends it; see config::brpc_stub_selection_policy.
    enum class StubSelectionPolicy {
        // Send on the stub the channel got at Channel::init, which BrpcStubCache hands out in round-robin order.
        ROUND_ROBIN,
        // Send on the least-loaded stub of the destination's pool, creating stubs up to
        // brpc_max_connections_per_server while all of them are busy.
        LEAST_LOADED,
    };
    static StubSelectionPolicy _stub_selection_policy_from_config();

    // Pick the stub that sends the request, by the policy read when this sink buffer was created. It never fails:
    // _send_rpc calls it after counting the RPC as in flight, so an error here would leave that count behind.
    std::shared_ptr<PInternalService_RecoverableStub> _select_stub(const TransmitChunkInfo& request);
    std::shared_ptr<PInternalService_RecoverableStub> _select_stub_round_robin(const TransmitChunkInfo& request) const;
    // Falls back to the request's stub, which the channel has held since Channel::init, if no stub can be selected.
    std::shared_ptr<PInternalService_RecoverableStub> _select_stub_least_loaded(const TransmitChunkInfo& request);
    struct SinkContext;
    // Least-loaded selection limited to the destination's own stubs, see config::brpc_max_stubs_per_exchange_channel.
    // Returns nullptr if no stub can be selected.
    std::shared_ptr<PInternalService_RecoverableStub> _select_stub_within_channel_limit(
            SinkContext& context, const butil::EndPoint& endpoint);

    // Roughly estimate network time which is defined as the time between sending a and receiving a packet,
    // and the processing time of both sides are excluded
    // For each destination, we may send multiply packages at the same time, and the time is
    // related to the degree of concurrency, so the network_time will be calculated as
    // `accumulated_network_time / average_concurrency`
    // And we just pick the maximum accumulated_network_time among all destination
    int64_t _network_time();

    void incr_sent_bytes(int64_t sent_bytes) {
        _bytes_sent += sent_bytes;
        _delta_bytes_sent += sent_bytes;
    }

    FragmentContext* _fragment_ctx;
    MemTracker* const _mem_tracker;
    const int32_t _brpc_timeout_ms;
    const bool _is_dest_merge;

    /// Taking into account of efficiency, all the following maps
    /// use int64_t as key, which is the field type of TUniqueId::lo
    /// because TUniqueId::hi is exactly the same in one query

    struct SinkContext {
        SinkContext() { bthread_id_list_init(&in_flight_rpc_cids, 0, 0); }
        ~SinkContext() { bthread_id_list_destroy(&in_flight_rpc_cids); }

        // num eos per instance
        int64_t num_sinker;
        int64_t request_seq;
        // Considering the following situation
        // Sending request 1, 2, 3 in order with one possible order of response 1, 3, 2,
        // and field transformation are as following
        //      a. receive response-1, _max_continuous_acked_seqs[x]->1, _discontinuous_acked_seqs[x]->()
        //      b. receive response-3, _max_continuous_acked_seqs[x]->1, _discontinuous_acked_seqs[x]->(3)
        //      c. receive response-2, _max_continuous_acked_seqs[x]->3, _discontinuous_acked_seqs[x]->()
        int64_t max_continuous_acked_seqs;
        std::unordered_set<int64_t> discontinuous_acked_seqs;
        // The request needs the reference to the allocated finst id,
        // so cache finst id for each dest fragment instance.
        PUniqueId finst_id;
        std::queue<TransmitChunkInfo, std::list<TransmitChunkInfo>> buffer;
        Mutex request_mutex;

        std::atomic_size_t num_finished_rpcs;
        std::atomic_size_t num_in_flight_rpcs;
        // Monotonic timestamp (ns) when `buffer` first became non-empty under backpressure
        // (`num_finished_rpcs > 0` and queued requests remain after attempting dispatch); 0 when drained.
        std::atomic<int64_t> congested_since_ns{0};
        TimeTrace network_time;

        Mutex mutex;

        // call_ids of each in-flight RPC. Used to actively cancel outstanding RPCs when the fragment is cancelled.
        bthread_id_list_t in_flight_rpc_cids;
        Mutex in_flight_rpc_cids_mutex;

        TNetworkAddress dest_addrs;

        // The stub pool of this destination, used by the least-loaded policy. Taken from the cache on the first send
        // and held until the query ends, so that each RPC only takes the pool's own mutex, not the cache lock. The
        // cache does not evict a pool that is held, so all queries sending to the destination share it. Only
        // touched under `mutex`, which _try_to_send_rpc and _send_rpc hold.
        std::shared_ptr<BrpcStubCache::StubPool> stub_pool;
        // The stubs this destination has sent on under the least-loaded policy, at most _max_stubs_per_channel when
        // that is positive. `next_stub` rotates the scan start so that idle stubs take turns. Only touched under
        // `mutex`.
        std::vector<std::shared_ptr<PInternalService_RecoverableStub>> stubs;
        size_t next_stub = 0;
    };
    phmap::flat_hash_map<int64_t, std::unique_ptr<SinkContext>, StdHash<int64_t>> _sink_ctxs;
    SinkContext& sink_ctx(int64_t instance_id) { return *_sink_ctxs[instance_id]; }

    std::atomic<int32_t> _total_in_flight_rpc = 0;
    std::atomic<int32_t> _num_remaining_eos = 0;

    // Peak statistics exposed by update_profile() to explain where sink memory goes:
    // requests waiting in the per-destination queues plus requests already in flight.
    std::atomic<int32_t> _peak_in_flight_rpc = 0;
    std::atomic<int64_t> _num_buffered_requests = 0;
    std::atomic<int64_t> _peak_buffered_requests = 0;
    std::atomic<int64_t> _peak_request_bytes = 0;

    size_t _memory_limit = 0;

    // True means that SinkBuffer needn't input chunk and send chunk anymore,
    // but there may be still in-flight RPC running.
    // It becomes true, when all sinkers have sent EOS, or been set_finished/cancelled, or RPC has returned error.
    // Unfortunately, _is_finishing itself cannot guarantee that no brpc process will trigger if entering finishing stage,
    // considering the following situations(events order by time)
    //      time1(thread A): _try_to_send_rpc check _is_finishing which returns false
    //      time2(thread B): set _is_finishing to true
    //      time3(thread A): _try_to_send_rpc trigger brpc process
    // So _num_sending_rpc is introduced to solve this problem by providing extra information
    // of how many threads are calling _try_to_send_rpc
    std::atomic<bool> _is_finishing = false;
    std::atomic<int32_t> _num_sending_rpc = 0;

    std::atomic<int64_t> _rpc_count = 0;
    std::atomic<int64_t> _rpc_cumulative_time = 0;
    // The most RPCs and payload bytes already in flight on the stub when this sink sent an RPC.
    std::atomic<int64_t> _peak_connection_in_flight_rpc = 0;
    std::atomic<int64_t> _peak_connection_in_flight_bytes = 0;

    std::unique_ptr<MemTracker> _buffered_mem_usage;
    // RuntimeProfile counters
    std::atomic<int64_t> _bytes_enqueued = 0;
    std::atomic<int64_t> _request_enqueued = 0;
    std::atomic<int64_t> _bytes_sent = 0;
    std::atomic<int64_t> _request_sent = 0;

    std::atomic<int64_t> _delta_bytes_sent = 0;

    int64_t _pending_timestamp = -1;
    mutable std::atomic<int64_t> _last_full_timestamp = -1;
    mutable std::atomic<int64_t> _full_time = 0;

    // These two fields are used to calculate the overthroughput
    // Non-atomic type is enough because the concurrency inconsistency is acceptable
    int64_t _first_send_time = -1;
    int64_t _last_receive_time = -1;
    int64_t _rpc_http_min_size = 0;

    // Read once, so that a runtime change of the config does not switch policies in the middle of a query.
    const StubSelectionPolicy _stub_selection_policy;
    // config::brpc_max_stubs_per_exchange_channel, read once for the same reason; 0 or less means no limit.
    const int32_t _max_stubs_per_channel;

    std::atomic<int64_t> _request_sequence = 0;
    int64_t _sent_audit_stats_frequency = 1;
    int64_t _sent_audit_stats_frequency_upper_limit = 64;

    Observable _observable;
};

} // namespace starrocks::pipeline
