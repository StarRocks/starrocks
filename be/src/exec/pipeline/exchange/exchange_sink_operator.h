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

#include <memory>
#include <utility>

#include "base/container/raw_container.h"
#include "column/column.h"
#include "common/global_types.h"
#include "common/object_pool.h"
#include "common/runtime_profile.h"
#include "common/status.h"
#include "exec/pipeline/exchange/exchange_compression_strategy.h"
#include "exec/pipeline/exchange/shuffler.h"
#include "exec/pipeline/exchange/sink_buffer.h"
#include "exec/pipeline/exchange/skewed_partition_shuffler.h"
#include "exec/pipeline/fragment_context.h"
#include "exec_primitive/data_sink.h"
#include "exec_primitive/pipeline/operator_factory.h"
#include "gen_cpp/data.pb.h"
#include "gen_cpp/internal_service.pb.h"
#include "runtime/serde/protobuf_chunk_serde.h"

namespace butil {
class IOBuf;
}

namespace starrocks {

class BlockCompressionCodec;
class ExprContext;

namespace pipeline {
class SinkBuffer;
class ExchangeSinkOperator final : public Operator {
public:
    ExchangeSinkOperator(OperatorFactory* factory, int32_t id, int32_t plan_node_id, int32_t driver_sequence,
                         const std::shared_ptr<SinkBuffer>& buffer, TPartitionType::type part_type,
                         const std::vector<TPlanFragmentDestination>& destinations, bool is_pipeline_level_shuffle,
                         const int32_t num_shuffles_per_channel, int32_t sender_id, PlanNodeId dest_node_id,
                         const std::vector<ExprContext*>& partition_expr_ctxs, bool enable_exchange_pass_through,
                         bool enable_exchange_perf, FragmentContext* const fragment_ctx,
                         const std::vector<int32_t>& output_columns,
                         const std::vector<TBucketProperty>& bucket_properties, std::atomic<int32_t>& num_sinkers,
                         std::shared_ptr<SharedSkewedPartitionRebalancer> shared_skew_rebalancer = nullptr,
                         std::shared_ptr<RuntimeProfile> skew_metrics_profile = nullptr);

    ~ExchangeSinkOperator() override = default;

    Status prepare(RuntimeState* state) override;

    Status prepare_local_state(RuntimeState* state) override;

    void close(RuntimeState* state) override;

    bool has_output() const override { return false; }

    bool need_input() const override;

    bool is_finished() const override;

    bool pending_finish() const override;

    Status set_finishing(RuntimeState* state) override;

    Status set_cancelled(RuntimeState* state) override;

    StatusOr<ChunkPtr> pull_chunk(RuntimeState* state) override;

    Status push_chunk(RuntimeState* state, const ChunkPtr& chunk) override;

    void update_metrics(RuntimeState* state) override;

    // For the first chunk , serialize the chunk data and meta to ChunkPB both.
    // For other chunk, only serialize the chunk data to ChunkPB.
    Status serialize_chunk(const Chunk* chunk, ChunkPB* dst, bool* is_first_chunk, int num_receivers = 1);

    // Build attachment using explicitly owned payload buffers and return the accounting token
    // shared by the payload deleters.
    StatusOr<AttachmentMemAccountingPtr> construct_brpc_attachment(const PTransmitChunkParamsPtr& _chunk_request,
                                                                   butil::IOBuf& attachment);

    std::string get_name() const override;

    bool releaseable() const override { return true; }

    void set_execute_mode(int performance_level) override;

#ifdef BE_TEST
    // For testing only: inject a custom codec to simulate exceed_max_input_size scenarios.
    void set_compress_codec_for_testing(const BlockCompressionCodec* codec) { _compress_codec = codec; }
    // For testing only: rows currently held by the shuffle partial chunks of this operator.
    size_t num_buffered_shuffle_rows_for_testing() const;
    size_t num_buffered_shuffle_rows_for_channel_for_testing(size_t channel_idx) const;
    void set_enable_shuffle_buffer_flush_for_testing(bool enable) { _enable_shuffle_buffer_flush = enable; }
#endif

private:
    // Send and clear every non-empty shuffle partial chunk, then release partial chunks in order until
    // the retained capacity is below half of buffer_mem_limit. Called when the bytes the partial chunks
    // retain exceed config::exchange_sink_buffer_flush_threshold_bytes, which otherwise is
    // unbounded: a partial chunk is only sent once it holds chunk_size rows, and with many
    // destinations x dest_dop and wide rows the partial chunks can hold the whole input.
    Status _flush_shuffle_buffers(RuntimeState* state, int64_t buffer_mem_limit);

    bool _is_large_chunk(size_t sz) const {
        // ref olap_scan_node.cpp release_large_columns
        return sz > get_factory()->runtime_state()->chunk_size() * 512;
    }
    void _compute_hash_values_and_bucket_ids();

private:
    class Channel;

    static const int32_t DEFAULT_DRIVER_SEQUENCE = 0;

    const std::shared_ptr<SinkBuffer>& _buffer;

    const TPartitionType::type _part_type;

    const std::vector<TPlanFragmentDestination> _destinations;
    // If the pipeline of dest be is ExchangeSourceOperator -> AggregateBlockingSinkOperator(with group by)
    // then we shuffle for different parallelism at sender side(ExchangeSinkOperator) if _is_pipeline_level_shuffle is true
    bool _is_pipeline_level_shuffle;
    // Degree of pipeline level shuffle
    // - If _is_pipeline_level_shuffle is false, it is set to 1.
    // - If _is_pipeline_level_shuffle is true,
    //      - if each channel is bound to a specific driver sequence, it it set to 1.
    //      - otherwise, it is equal with dop of dest pipeline.
    int32_t _num_shuffles_per_channel;
    int32_t _num_shuffles = 0;
    // Channel is bound to the specific driver sequence only for the right exchange of local bucket shuffle join.
    // The shuffle way of right exchange must be identical to the bucket distribution of the left table,
    // so each bucket has a corresponding channel.
    // Because each tablet bucket of the left table is assigned to a scan operator with the specific driver sequence,
    // each channel of the right exchange must be bound to the same driver sequence.
    //
    // For example, assume that there are 5 tablet buckets and pipeline_dop is 3.
    //                                   ┌───────────┐                                                ┌──────────┐
    //                       ┌──────────►│Join Probe │◄───────────┐                  ┌──────────────► │Join Build│◄────────────────┐
    //                       │           └───────────┘            │                  │                └──────────┘                 │
    //                       │                  ▲                 │                  │                       ▲                     │
    //                       │                  │                 │                  │                       │                     │
    //               ┌───────┴──────┐   ┌───────┴──────┐  ┌───────┴──────┐  ┌────────┴───────┐      ┌────────┴───────┐  ┌──────────┴─────┐
    //               │ScanOperator#0│   │ScanOperator#1│  │ScanOperator#2│  │ExchangeSource#0│      │ExchangeSource#1│  │ExchangeSource#2│
    //               └──────────────┘   └──────────────┘  └──────────────┘  └────────────────┘      └────────────────┘  └────────────────┘
    //                                                                               ▲                       ▲                    ▲
    //                                                                               │                       │                    │
    //                                                                          ┌────┴──────┐           ┌────┴──────┐             │
    //                                                                          │           │           │           │             │
    //                                                                    ┌─────┴───┐ ┌─────┴───┐ ┌─────┴───┐ ┌─────┴───┐    ┌────┴────┐
    // Tablet Bucket      0, 2                1, 3                4       │Channel#0│ │Channel#2│ │Channel#1│ │Channel#3│    │Channel#4│
    //                                                                    └─────▲───┘ └─────▲───┘ └────▲────┘ └─────▲───┘    └─────▲───┘
    //                                                                          │           │          │            │              │
    //                                                                          └───────────┴──────────┴──────┬─────┴──────────────┘
    //                                                                                                        │
    //                                                                                                 ┌──────┴───────┐
    //                                                                                                 │ ExchangeSink │
    //                                                                                                 └──────────────┘
    bool _is_channel_bound_driver_sequence = false;

    // Sender instance id, unique within a fragment.
    const int32_t _sender_id;
    const PlanNodeId _dest_node_id;
    int32_t _encode_level = 0;
    // Hash function version for exchange shuffle: 0=fnv_hash (default), 1=xxh3_hash
    int32_t _exchange_hash_function_version = 0;
    // Will set in prepare
    int32_t _be_number = 0;
    phmap::flat_hash_map<int64_t, std::unique_ptr<Channel>, StdHash<int64_t>> _instance_id2channel;
    std::vector<Channel*> _channels;
    // index list for channels
    // We need a random order of sending channels to avoid rpc blocking at the same time.
    // But we can't change the order in the vector<channel> directly,
    // because the channel is selected based on the hash pattern,
    // so we pick a random order for the index
    std::vector<int> _channel_indices;
    // Index of current channel to send to if _part_type == RANDOM.
    int32_t _curr_random_channel_idx = 0;

    // Only used when broadcast
    PTransmitChunkParamsPtr _chunk_request;
    size_t _current_request_bytes = 0;

    bool _is_first_chunk = true;

    // String to write compressed chunk data in serialize().
    // This is a string so we can swap() with the string in the ChunkPB we're serializing
    // to (we don't compress directly into the ChunkPB in case the compressed data is
    // longer than the uncompressed data).
    raw::RawString _compression_scratch;

    CompressionTypePB _compress_type = CompressionTypePB::NO_COMPRESSION;
    const BlockCompressionCodec* _compress_codec = nullptr;
    std::shared_ptr<serde::EncodeContext> _encode_context = nullptr;
    std::shared_ptr<ExchangeCompressionStrategy> _compress_strategy;

    RuntimeProfile::Counter* _serialize_chunk_timer = nullptr;
    RuntimeProfile::Counter* _shuffle_hash_timer = nullptr;
    RuntimeProfile::Counter* _shuffle_chunk_append_counter = nullptr;
    RuntimeProfile::Counter* _shuffle_chunk_append_timer = nullptr;
    RuntimeProfile::Counter* _compress_timer = nullptr;
    RuntimeProfile::Counter* _bytes_pass_through_counter = nullptr;
    RuntimeProfile::Counter* _raw_input_bytes_counter = nullptr;
    RuntimeProfile::Counter* _serialized_bytes_counter = nullptr;
    RuntimeProfile::Counter* _compressed_input_bytes_counter = nullptr;
    RuntimeProfile::Counter* _compressed_bytes_counter = nullptr;
    RuntimeProfile::HighWaterMarkCounter* _pass_through_buffer_peak_mem_usage = nullptr;
    // Memory retained by the per-(channel, driver_sequence) partial chunks that buffer shuffled rows until
    // a chunk fills up. There are #destinations x dest_dop of them per sink driver and their capacity
    // never shrinks, so this is where high-cardinality shuffles usually keep their memory.
    RuntimeProfile::HighWaterMarkCounter* _shuffle_chunk_buffer_peak_mem_usage = nullptr;
    RuntimeProfile::Counter* _shuffle_chunk_buffer_num_counter = nullptr;
    // Bytes currently retained by all shuffle partial chunks (the current value behind the peak counter).
    int64_t _shuffle_buffered_bytes = 0;
    // Session variable enable_exchange_sink_buffer_flush: whether to flush the partial chunks
    // once they retain more than config::exchange_sink_buffer_flush_threshold_bytes.
    bool _enable_shuffle_buffer_flush = true;
    // How many times, and how many rows, the partial chunks were flushed because of the memory limit.
    RuntimeProfile::Counter* _shuffle_buffer_flush_counter = nullptr;
    RuntimeProfile::Counter* _shuffle_buffer_flush_rows_counter = nullptr;
    RuntimeProfile::Counter* _shuffle_buffer_release_counter = nullptr;
    // Largest single serialized (uncompressed) chunk, to spot wide rows such as big agg intermediate states.
    RuntimeProfile::HighWaterMarkCounter* _peak_serialized_chunk_bytes = nullptr;

    std::atomic<bool> _is_finished = false;
    std::atomic<bool> _is_cancelled = false;

    // The following fields are for shuffle exchange:
    const std::vector<ExprContext*>& _partition_expr_ctxs; // compute per-row partition values
    Columns _partitions_columns;
    std::vector<uint32_t> _hash_values;
    std::vector<uint32_t> _shuffle_channel_ids;
    std::vector<int> _driver_sequence_per_shuffle;
    // This array record the channel start point in _row_indexes
    // And the last item is the number of rows of the current shuffle chunk.
    // It will easy to get number of rows belong to one channel by doing
    // _channel_row_idx_start_points[i + 1] - _channel_row_idx_start_points[i]
    std::vector<uint32_t> _channel_row_idx_start_points;
    // Record the row indexes for the current shuffle index. Sender will arrange the row indexes
    // according to channels. For example, if there are 3 channels, this _row_indexes will put
    // channel 0's row first, then channel 1's row indexes, then put channel 2's row indexes in
    // the last.
    std::vector<uint32_t> _row_indexes;

    FragmentContext* const _fragment_ctx;

    const std::vector<int32_t>& _output_columns;
    const std::vector<TBucketProperty>& _bucket_properties;
    std::vector<uint32_t> _round_hashes;
    std::vector<uint32_t> _round_ids;
    std::vector<uint32_t> _bucket_ids;

    friend class ExchangeSinkOperatorFactory;

    std::unique_ptr<Shuffler> _shuffler;
    std::unique_ptr<SkewedPartitionShuffler> _skew_shuffler;
    std::shared_ptr<RuntimeProfile> _skew_metrics_profile;

    std::atomic<int32_t>& _num_sinkers;
};

class ExchangeSinkOperatorFactory final : public OperatorFactory {
public:
    ExchangeSinkOperatorFactory(int32_t id, int32_t plan_node_id, std::shared_ptr<SinkBuffer> buffer,
                                TPartitionType::type part_type,
                                const std::vector<TPlanFragmentDestination>& destinations,
                                bool is_pipeline_level_shuffle, int32_t num_shuffles_per_channel, int32_t sender_id,
                                PlanNodeId dest_node_id, std::vector<ExprContext*> partition_expr_ctxs,
                                bool enable_exchange_pass_through, bool enable_exchange_perf,
                                FragmentContext* const fragment_ctx, std::vector<int32_t> output_columns,
                                std::vector<TBucketProperty> bucket_properties);

    ~ExchangeSinkOperatorFactory() override = default;

    bool support_event_scheduler() const override { return true; }

    OperatorPtr create(int32_t degree_of_parallelism, int32_t driver_sequence) override;

    Status prepare(RuntimeState* state) override;

    void close(RuntimeState* state) override;

private:
    void _increment_num_sinkers_no_barrier() { _num_sinkers.fetch_add(1, std::memory_order_relaxed); }

    std::shared_ptr<SinkBuffer> _buffer;
    const TPartitionType::type _part_type;

    const std::vector<TPlanFragmentDestination>& _destinations;
    const bool _is_pipeline_level_shuffle;
    const int32_t _num_shuffles_per_channel;
    int32_t _sender_id;
    const PlanNodeId _dest_node_id;

    // For shuffle exchange
    std::vector<ExprContext*> _partition_expr_ctxs; // compute per-row partition values

    bool _enable_exchange_pass_through;
    bool _enable_exchange_perf;

    FragmentContext* const _fragment_ctx;

    const std::vector<int32_t> _output_columns;
    const std::vector<TBucketProperty> _bucket_properties;

    std::shared_ptr<SharedSkewedPartitionRebalancer> _skew_rebalancer;
    std::shared_ptr<RuntimeProfile> _skew_metrics_profile;

    std::atomic<int32_t> _num_sinkers = 0;
};

} // namespace pipeline
} // namespace starrocks
