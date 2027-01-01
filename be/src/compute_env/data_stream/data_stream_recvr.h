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
//   https://github.com/apache/incubator-doris/blob/master/be/src/runtime/data_stream_recvr.h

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

#pragma once

#include <memory>

#include "base/utility/defer_op.h"
#include "column/vectorized_fwd.h"
#include "common/object_pool.h"
#include "common/runtime_profile.h"
#include "common/status.h"
#include "compute_env/data_stream/local_pass_through_buffer.h"
#include "compute_env/sorting/merge_path.h"
#include "exec_primitive/pipeline/pipeline_fwd.h"
#include "exec_primitive/pipeline/primitives/pipeline_observer.h"
#include "gen_cpp/Types_types.h" // for TUniqueId
#include "runtime/descriptors.h"
#include "runtime/query_statistics.h"

namespace google::protobuf {
class Closure;
} // namespace google::protobuf

namespace starrocks {

class SortedChunksMerger;
class CascadeChunkMerger;
class ChunkMerger;

class DataStreamMgr;
class ExprContext;
class MemTracker;
class RuntimeProfile;
class PTransmitChunkParams;

// Single receiver of an m:n data stream.
// DataStreamRecvr maintains one or more queues of row batches received by a
// DataStreamMgr from one or more sender fragment instances.
// Receivers are created via DataStreamMgr::CreateRecvr().
// Ownership of a stream recvr is shared between the DataStreamMgr that created it and
// the caller of DataStreamMgr::CreateRecvr() (i.e. the exchange node)
//
// The _is_merging member determines if the recvr merges input streams from different
// sender fragment instances according to a specified sort order.
// If _is_merging = false : Only one batch queue is maintained for row batches from all
// sender fragment instances. These row batches are returned one at a time via
// get_batch().
// If _is_merging is true : One queue is created for the batches from each distinct
// sender. A SortedRunMerger instance must be created via create_merger() prior to
// retrieving any rows from the receiver. Rows are retrieved from the receiver via
// get_next(RowBatch* output_batch, int limit, bool eos). After the final call to
// get_next(), transfer_all_resources() must be called to transfer resources from the input
// batches from each sender to the caller's output batch.
// The receiver sets deep_copy to false on the merger - resources are transferred from
// the input batches from each sender queue to the merger to the output batch by the
// merger itself as it processes each run.
//
// DataStreamRecvr::close() must be called by the caller of CreateRecvr() to remove the
// recvr instance from the tracking structure of its DataStreamMgr in all cases.
class DataStreamRecvr {
public:
    ~DataStreamRecvr();
    void bind_profile(int32_t driver_sequence, const std::shared_ptr<RuntimeProfile>& profile);

    Status get_chunk(ChunkUniquePtr* chunk);
    Status get_chunk_for_pipeline(ChunkUniquePtr* chunk, const int32_t driver_sequence);

    // Deregister from DataStreamMgr instance, which shares ownership of this instance.
    void close();

    // Create a SortedRunMerger instance to merge rows from multiple sender according to the
    // specified row comparator. Fetches the first batches from the individual sender
    // queues. The exprs used in less_than must have already been prepared and opened.
    Status create_merger(RuntimeState* state, RuntimeProfile* profile,
                         const std::vector<ExprContext*>& ordering_expr_ctxs, const std::vector<bool>* is_asc,
                         const std::vector<bool>* is_null_first);
    Status create_merger_for_pipeline(RuntimeState* state, const std::vector<ExprContext*>& ordering_expr_ctxs,
                                      bool is_constant_ordering, const std::vector<bool>* is_asc,
                                      const std::vector<bool>* is_null_first);

    std::vector<merge_path::MergePathChunkProvider> create_merge_path_chunk_providers();

    // Fill output_batch with the next batch of rows obtained by merging the per-sender
    // input streams. Must only be called if _is_merging is true.
    Status get_next(ChunkPtr* chunk, bool* eos);
    Status get_next_for_pipeline(ChunkPtr* chunk, std::atomic<bool>* eos, bool* should_exit);

    const TUniqueId& fragment_instance_id() const { return _fragment_instance_id; }
    PlanNodeId dest_node_id() const { return _dest_node_id; }

    void add_sub_plan_statistics(const PQueryStatistics& statistics, int sender_id) {
        if (_sub_plan_query_statistics_recvr) {
            _sub_plan_query_statistics_recvr->insert(statistics, sender_id);
        }
    }

    void short_circuit_for_pipeline(const int32_t driver_sequence);

    // Register (unregister=false) or unregister (unregister=true) a dynamically added sender.
    // Only supported on non-merging pipeline receivers; idempotent per be_number.
    Status update_senders(int be_number, bool unregister);

    bool has_output_for_pipeline(const int32_t driver_sequence) const;

    // See PipelineSenderQueue::set_deliver_eagerly. Only meaningful for a non-merging pipeline receiver.
    void set_deliver_eagerly(bool deliver_eagerly);

    bool is_finished() const;

    bool is_data_ready();

    bool get_encode_level() const { return _encode_level; }

#ifdef BE_TEST
    size_t num_buffered_bytes_for_test() const;
    RuntimeProfile::HighWaterMarkCounter* peak_buffer_mem_counter_for_test(int32_t driver_sequence);
#endif

    void attach_query_ctx(const pipeline::QueryContextPtr& query_ctx);
    void attach_observer(RuntimeState* state, pipeline::PipelineObserver* observer) {
        _observable.add_observer(state, observer);
    }
    void detach_observer() { _observable.detach_observers(); }

    auto defer_notify() {
        return DeferOp([query_ctx = _query_ctx, this]() {
            if (auto ctx = query_ctx.lock()) {
                this->_observable.notify_source_observers();
            }
        });
    }

private:
    friend class DataStreamMgr;
    class SenderQueue;
    class NonPipelineSenderQueue;
    class PipelineSenderQueue;
    struct Metrics;

    DataStreamRecvr(DataStreamMgr* stream_mgr, RuntimeState* runtime_state, const RecordDescriptor& record_desc,
                    const TUniqueId& fragment_instance_id, PlanNodeId dest_node_id, int num_senders, bool is_merging,
                    int total_buffer_limit, std::shared_ptr<QueryStatisticsRecvr> sub_plan_query_statistics_recvr,
                    bool is_pipeline, int32_t degree_of_parallelism, bool keep_order,
                    PassThroughChunkBuffer* pass_through_chunk_buffer);

    // If receive queue is full, done is enqueue pending, and return with *done is nullptr
    Status add_chunks(const PTransmitChunkParams& request, ::google::protobuf::Closure** done);

    // Indicate that a particular sender is done. Delegated to the appropriate
    // sender queue. Called from DataStreamMgr.
    void remove_sender(int sender_id, int be_number);

    // Empties the sender queues and notifies all waiting consumers of cancellation.
    void cancel_stream();

    // Return true if the addition of a new batch of size 'chunk_size' would exceed the
    // total buffer limit.
    bool exceeds_limit(int chunk_size) { return _num_buffered_bytes + chunk_size > _total_buffer_limit; }

    // Return a metrics for current rpc in round-robin manner.
    Metrics& get_metrics_round_robin() { return _metrics[_rpc_round_roubin_index++ % _metrics.size()]; }

    // DataStreamMgr instance used to create this recvr. (Not owned)
    DataStreamMgr* _mgr;

    // Fragment and node id of the destination exchange node this receiver is used by.
    TUniqueId _fragment_instance_id;
    PlanNodeId _dest_node_id;

    // soft upper limit on the total amount of buffering allowed for this stream across
    // all sender queues. we stop acking incoming data once the amount of buffered data
    // exceeds this value
    size_t _total_buffer_limit;

    // Describes the record the senders produce, used to type the incoming chunks.
    RecordDescriptor _record_desc;

    // True if this reciver merges incoming rows from different senders. Per-sender
    // row batch queues are maintained in this case.
    bool _is_merging;

    // total number of bytes held across all sender queues.
    std::atomic<size_t> _num_buffered_bytes{0};

    // One or more queues of row batches received from senders. If _is_merging is true,
    // there is one SenderQueue for each sender. Otherwise, row batches from all senders
    // are placed in the same SenderQueue. The SenderQueue instances are owned by the
    // receiver and placed in _sender_queue_pool.
    std::vector<SenderQueue*> _sender_queues;

    // SortedChunksMerger merges chunks from different senders.
    std::unique_ptr<SortedChunksMerger> _chunks_merger;
    std::unique_ptr<ChunkMerger> _cascade_merger;

    // Pool of sender queues.
    ObjectPool _sender_queue_pool;

    // instance profile and mem_tracker
    std::shared_ptr<RuntimeProfile> _instance_profile;
    std::shared_ptr<MemTracker> _query_mem_tracker;
    std::shared_ptr<MemTracker> _instance_mem_tracker;

    struct Metrics {
        std::shared_ptr<RuntimeProfile> runtime_profile;
        // Number of bytes received
        RuntimeProfile::Counter* bytes_received_counter = nullptr;
        RuntimeProfile::Counter* bytes_pass_through_counter = nullptr;

        // Time series of number of bytes received, samples _bytes_received_counter
        // RuntimeProfile::TimeSeriesCounter* _bytes_received_time_series_counter;
        RuntimeProfile::Counter* deserialize_chunk_timer = nullptr;
        RuntimeProfile::Counter* decompress_chunk_timer = nullptr;
        RuntimeProfile::Counter* request_received_counter = nullptr;

        // Average time of closure stayed in the buffer
        RuntimeProfile::Counter* closure_block_timer = nullptr;
        RuntimeProfile::Counter* closure_block_counter = nullptr;
        RuntimeProfile::Counter* process_total_timer = nullptr;

        // Total spent for senders putting data in the queue
        RuntimeProfile::Counter* wait_lock_timer = nullptr;

        RuntimeProfile::Counter* buffer_unplug_counter = nullptr;
        RuntimeProfile::HighWaterMarkCounter* peak_buffer_mem_bytes = nullptr;
    };

    // One DataStreamRecvr will be shared by a group of ExchangeSourceOperator
    // And the whole process at the receiver side can be split into to parts:
    //     Part one: Put chunk to queue, which is performed at the brpc thread
    //     Part two: Get chunk from queue, which is performed at the pipeline's working thread
    // We know excatly about the parallelism of the pipeline's working threads, but we cannot know the
    // concurrency of the brpc threads, so we let the size of _metrics to be the same as the pipeline's dop,
    // and use round-robin to choose the metrics for each brpc thread.
    std::vector<Metrics> _metrics;

    // used in event scheduler
    // Capture shared_ptr to avoid use-after-free.
    std::weak_ptr<pipeline::QueryContext> _query_ctx;
    pipeline::Observable _observable;

    std::atomic<size_t> _rpc_round_roubin_index = 0;

    // Sub plan query statistics receiver.
    std::shared_ptr<QueryStatisticsRecvr> _sub_plan_query_statistics_recvr;
    bool _is_pipeline;

    // Invalid if _is_pipeline is false
    // Pipeline will send packets out-of-order
    // if _keep_order is set to true, then receiver will keep the order according sequence
    bool _keep_order;
    PassThroughContext _pass_through_context;

    int _encode_level;
    bool _closed = false;
};

} // end namespace starrocks
