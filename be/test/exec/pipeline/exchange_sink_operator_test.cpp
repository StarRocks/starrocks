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

// The whole starrocks_test_objs target is compiled with -fno-access-control, which already
// grants this test access to the private members it touches. Do not add `#define private public`
// here: this is the first header the TU pulls in, so the macro also rewrites the access
// specifiers of libstdc++'s own headers, and <sstream> then redeclares basic_stringbuf's
// __xfer_bufptrs with a different access than its forward declaration (a hard error on gcc 14).
#include "exec/pipeline/exchange/exchange_sink_operator.h"

#include <brpc/server.h>
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <thread>
#include <tuple>

#include "base/compression/block_compression.h"
#include "base/concurrency/countdown_latch.h"
#include "base/testutil/assert.h"
#include "base/testutil/sync_point.h"
#include "base/utility/defer_op.h"
#include "column/binary_column.h"
#include "column/chunk.h"
#include "column/flat_json/json_flattener.h"
#include "column/json_column.h"
#include "common/brpc/internal_service_recoverable_stub.h"
#include "common/config_connector_sink_fwd.h"
#include "common/config_exec_flow_fwd.h"
#include "common/config_network_fwd.h"
#include "common/config_rpc_client_fwd.h"
#include "common/runtime_profile.h"
#include "common/system/backend_options.h"
#include "exec/exec_env.h"
#include "exec/pipeline/exchange/sink_buffer.h"
#include "exec/pipeline/fragment_context.h"
#include "exec/pipeline/query_context.h"
#include "exprs/expr_executor.h"
#include "exprs/expr_factory.h"
#include "gen_cpp/DataSinks_types.h"
#include "gen_cpp/InternalService_types.h"
#include "gen_cpp/Partitions_types.h"
#include "gen_cpp/Types_types.h"
#include "gen_cpp/data.pb.h"
#include "gen_cpp/internal_service.pb.h"
#include "gutil/casts.h"
#include "runtime/current_thread.h"
#include "runtime/runtime_env.h"
#include "runtime/runtime_state.h"
#include "testutil/column_test_helper.h"
#include "testutil/exprs_test_helper.h"
#include "types/json_value.h"

namespace starrocks::pipeline {

// Mock codec that always reports exceed_max_input_size for any non-zero payload.
class AlwaysOverflowCodec final : public BlockCompressionCodec {
public:
    AlwaysOverflowCodec() : BlockCompressionCodec(LZ4) {}

    Status compress(const Slice& input, Slice* output, bool use_compression_buffer, size_t uncompressed_size,
                    faststring* compressed_body1, raw::RawString* compressed_body2,
                    const BlockCompressionOptions& /*options*/) const override {
        return Status::NotSupported("mock");
    }

    Status decompress(const Slice& input, Slice* output) const override { return Status::NotSupported("mock"); }

    size_t max_compressed_len(size_t len) const override { return len; }

    bool exceed_max_input_size(size_t len) const override { return len > 0; }

    size_t max_input_size() const override { return 0; }
};

class ExchangeSinkOperatorTest : public ::testing::Test {
public:
    void SetUp() override {
        BackendOptions::set_localhost("0.0.0.0");

        _exec_env = ExecEnv::GetInstance();

        _query_context = std::make_shared<QueryContext>();
        _query_context->set_query_execution_services(&_exec_env->query_execution_services());
        _query_context->init_mem_tracker(-1, RuntimeEnv::GetInstance()->process_mem_tracker());

        TQueryOptions query_options;
        // Use a large query timeout so an in-flight RPC does not complete on its own during the
        // cancellation test; the test relies on cancel_one_sinker() to abort it promptly instead.
        query_options.__set_query_timeout(300);
        TQueryGlobals query_globals;
        _runtime_state = std::make_shared<RuntimeState>(_fragment_id, query_options, query_globals,
                                                        &_exec_env->query_execution_services(), _exec_env);
        _query_context->attach_to_runtime_state(_runtime_state.get());
        _runtime_state->init_instance_mem_tracker();

        _fragment_context = std::make_shared<FragmentContext>();
        _fragment_context->set_fragment_instance_id(_fragment_id);
        _fragment_context->set_runtime_state(std::shared_ptr{_runtime_state});
        _runtime_state->set_fragment_ctx(_fragment_context.get(), &_fragment_context->fragment_runtime_state());
        _runtime_state->set_fragment_dict_state(_fragment_context->dict_state());

        TNetworkAddress address;
        address.__set_hostname(BackendOptions::get_local_ip());
        address.__set_port(config::brpc_port);
        // Set lo=-1 so Channel::init skips brpc stub creation (no brpc infra in test env).
        TUniqueId dest_fragment_id;
        dest_fragment_id.__set_lo(-1);
        dest_fragment_id.__set_hi(0);
        _destination.__set_fragment_instance_id(dest_fragment_id);
        _destination.__set_brpc_server(address);

        _destinations = {_destination};
        _sink_buffer = std::make_shared<SinkBuffer>(_fragment_context.get(), _destinations, /*is_dest_merge*/ false);

        _factory = std::make_shared<ExchangeSinkOperatorFactory>(
                0, 0, _sink_buffer, TPartitionType::UNPARTITIONED, _destinations,
                /*is_pipeline_level_shuffle*/ false, /*num_shuffles_per_channel*/ 1,
                /*sender_id*/ 0, /*dest_node_id*/ 0, /*partition_exprs*/ std::vector<ExprContext*>(),
                /*enable_exchange_pass_through*/ false, /*enable_exchange_perf*/ false, _fragment_context.get(),
                /*output_columns*/ std::vector<int32_t>(),
                /*bucket_properties*/ std::vector<TBucketProperty>());
        _factory->set_runtime_state(_runtime_state.get());
    }

    void TearDown() override { _query_context->set_query_execution_services(nullptr); }

    // Build a minimal single-column INT chunk.
    static ChunkPtr make_chunk() {
        auto chunk = std::make_shared<Chunk>();
        auto col = ColumnTestHelper::build_column<int32_t>({1, 2, 3});
        chunk->append_column(std::move(col), 0);
        return chunk;
    }

protected:
    TUniqueId _fragment_id;
    ExecEnv* _exec_env = nullptr;
    std::shared_ptr<QueryContext> _query_context;
    std::shared_ptr<RuntimeState> _runtime_state;
    std::shared_ptr<FragmentContext> _fragment_context;
    std::vector<TPlanFragmentDestination> _destinations;
    std::shared_ptr<SinkBuffer> _sink_buffer;
    std::shared_ptr<ExchangeSinkOperatorFactory> _factory;
    TPlanFragmentDestination _destination;

    AlwaysOverflowCodec _overflow_codec;
};

// REGRESSION (#2): construct_brpc_attachment must account for the payload buffer it
// explicitly allocates (including small payloads that do not allocate an IOBuf data block)
// and must not clear protobuf payloads until all chunks were attached successfully.
TEST_F(ExchangeSinkOperatorTest, construct_brpc_attachment_accounts_owned_payload_bytes) {
    auto op = _factory->create(1, 0);
    ASSERT_OK(op->prepare_local_state(_runtime_state.get()));
    auto* sink = down_cast<ExchangeSinkOperator*>(op.get());

    auto request = std::make_shared<PTransmitChunkParams>();
    auto* small = request->add_chunks();
    small->set_data(std::string(100, 'a'));
    auto* large = request->add_chunks();
    large->set_data(std::string(128 * 1024, 'b'));

    butil::IOBuf attachment;
    auto result = sink->construct_brpc_attachment(request, attachment);
    ASSERT_OK(result.status());
    ASSERT_NE(nullptr, result.value());
    EXPECT_EQ(100 + 128 * 1024, attachment.size());
    EXPECT_GT(result.value()->physical_bytes, 0);
    EXPECT_GE(result.value()->physical_bytes, static_cast<int64_t>(attachment.size()));
    EXPECT_FALSE(result.value()->released.load());
    EXPECT_TRUE(request->chunks(0).data().empty());
    EXPECT_TRUE(request->chunks(1).data().empty());

    op->close(_runtime_state.get());
}

// When enable_rpc_compress_overflow_skip=true and the codec reports overflow,
// serialize_chunk should succeed (skip compression rather than error).
TEST_F(ExchangeSinkOperatorTest, serialize_chunk_overflow_skip_enabled) {
    auto op = _factory->create(1, 0);
    ASSERT_OK(op->prepare_local_state(_runtime_state.get()));

    auto* sink = down_cast<ExchangeSinkOperator*>(op.get());
    sink->set_compress_codec_for_testing(&_overflow_codec);

    bool prev = config::enable_rpc_compress_overflow_skip;
    DeferOp restore([&] { config::enable_rpc_compress_overflow_skip = prev; });
    config::enable_rpc_compress_overflow_skip = true;

    ChunkPB chunk_pb;
    bool is_first = true;
    EXPECT_OK(sink->serialize_chunk(make_chunk().get(), &chunk_pb, &is_first));
    // No compression applied: compress_type stays at default (NO_COMPRESSION).
    EXPECT_EQ(chunk_pb.compress_type(), CompressionTypePB::NO_COMPRESSION);
    // The largest serialized chunk is recorded for the profile.
    auto* peak_serialized = sink->unique_metrics()->get_counter("PeakSerializedChunkBytes");
    ASSERT_NE(peak_serialized, nullptr);
    EXPECT_EQ(COUNTER_VALUE(peak_serialized), static_cast<int64_t>(chunk_pb.uncompressed_size()));
    EXPECT_GT(COUNTER_VALUE(peak_serialized), 0);

    op->close(_runtime_state.get());
}

// Scaffolding for the hash-shuffle tests: a HASH_PARTITIONED sink with pipeline-level shuffle to one
// real destination (the fixture destination uses lo=-1, which the hash-shuffle path treats as an unused
// bucket-shuffle pseudo destination and skips), partitioned on the INT column at slot 0.
class ShuffleSinkHarness {
public:
    ShuffleSinkHarness(RuntimeState* state, FragmentContext* fragment_ctx,
                       const TPlanFragmentDestination& fixture_destination, int64_t dest_lo, int32_t dest_dop,
                       bool enable_exchange_perf)
            : _state(state), _fragment_ctx(fragment_ctx) {
        TExprNode node;
        node.node_type = TExprNodeType::SLOT_REF;
        node.type = gen_type_desc(TPrimitiveType::INT);
        node.num_children = 0;
        TSlotRef slot_ref;
        slot_ref.slot_id = 0;
        slot_ref.tuple_id = 0;
        node.__set_slot_ref(slot_ref);
        node.is_nullable = false;
        TExpr t_expr;
        t_expr.nodes.emplace_back(node);
        CHECK(ExprFactory::create_expr_trees(&_pool, {t_expr}, &_partition_exprs, nullptr).ok());
        CHECK(ExprExecutor::prepare(_partition_exprs, _state).ok());
        CHECK(ExprExecutor::open(_partition_exprs, _state).ok());

        TUniqueId dest_id;
        dest_id.__set_hi(0);
        dest_id.__set_lo(dest_lo);
        TPlanFragmentDestination destination = fixture_destination;
        destination.__set_fragment_instance_id(dest_id);
        _destinations = {destination};
        _sink_buffer = std::make_shared<SinkBuffer>(_fragment_ctx, _destinations, /*is_dest_merge*/ false);

        // Channel::init() resolves the query's pass-through chunk buffer, which the fragment normally registers.
        _fragment_ctx->prepare_pass_through_chunk_buffer();

        _factory = std::make_shared<ExchangeSinkOperatorFactory>(
                0, 0, _sink_buffer, TPartitionType::HASH_PARTITIONED, _destinations,
                /*is_pipeline_level_shuffle*/ true, /*num_shuffles_per_channel*/ dest_dop,
                /*sender_id*/ 0, /*dest_node_id*/ 0, _partition_exprs,
                /*enable_exchange_pass_through*/ false, enable_exchange_perf, _fragment_ctx,
                /*output_columns*/ std::vector<int32_t>(),
                /*bucket_properties*/ std::vector<TBucketProperty>());
        _factory->set_runtime_state(_state);
        _op = _factory->create(1, 0);
        CHECK(_op->prepare(_state).ok());
        CHECK(_op->prepare_local_state(_state).ok());
    }

    ~ShuffleSinkHarness() {
        // Do not call set_finishing(): it would send an EOS rpc to a destination nobody listens on.
        _op->close(_state);
        _fragment_ctx->destroy_pass_through_chunk_buffer();
        ExprExecutor::close(_partition_exprs, _state);
    }

    ExchangeSinkOperator* sink() { return down_cast<ExchangeSinkOperator*>(_op.get()); }
    RuntimeProfile::Counter* counter(const std::string& name) { return sink()->unique_metrics()->get_counter(name); }
    RuntimeProfile::HighWaterMarkCounter* peak_counter() {
        return dynamic_cast<RuntimeProfile::HighWaterMarkCounter*>(counter("ShuffleChunkBufferPeakMemoryUsage"));
    }

private:
    RuntimeState* _state;
    FragmentContext* _fragment_ctx;
    ObjectPool _pool;
    std::vector<ExprContext*> _partition_exprs;
    std::vector<TPlanFragmentDestination> _destinations;
    std::shared_ptr<SinkBuffer> _sink_buffer;
    std::shared_ptr<ExchangeSinkOperatorFactory> _factory;
    OperatorPtr _op;
};

// INT partition column + one payload column, `num_rows` rows. The JSON payload lives outside the column
// container (reference memory); the VARCHAR payload lives inside it (container memory). The JSON payload is
// made much larger than a JsonValue object so that reference memory clearly dominates the container.
static ChunkPtr make_payload_chunk(size_t num_rows, bool json_payload) {
    auto ints = Int32Column::create();
    auto chunk = std::make_shared<Chunk>();
    for (size_t i = 0; i < num_rows; i++) {
        ints->append(static_cast<int32_t>(i));
    }
    chunk->append_column(std::move(ints), 0);
    const std::string payload(json_payload ? 4000 : 400, 'x');
    if (json_payload) {
        auto jsons = JsonColumn::create();
        for (size_t i = 0; i < num_rows; i++) {
            auto json = JsonValue::parse("{\"key\": \"" + payload + "\", \"n\": 1}");
            CHECK(json.ok());
            jsons->append(std::move(json.value()));
        }
        chunk->append_column(std::move(jsons), 1);
    } else {
        auto strings = BinaryColumn::create();
        for (size_t i = 0; i < num_rows; i++) {
            strings->append(Slice(payload));
        }
        chunk->append_column(std::move(strings), 1);
    }
    return chunk;
}

// Hash shuffle with pipeline-level shuffle buffers rows in one partial chunk per (channel, driver_sequence).
// The profile must report how many of those partial chunks were allocated and the memory they retain.
TEST_F(ExchangeSinkOperatorTest, shuffle_chunk_buffer_counters) {
    const int32_t dest_dop = 2;
    ShuffleSinkHarness harness(_runtime_state.get(), _fragment_context.get(), _destination, /*dest_lo*/ 1, dest_dop,
                               /*enable_exchange_perf*/ false);
    auto* sink = harness.sink();
    auto* buffer_num = harness.counter("ShuffleChunkBufferNum");
    auto* buffer_peak_mem = harness.counter("ShuffleChunkBufferPeakMemoryUsage");
    ASSERT_NE(buffer_num, nullptr);
    ASSERT_NE(buffer_peak_mem, nullptr);
    EXPECT_EQ(COUNTER_VALUE(buffer_num), 0);
    EXPECT_EQ(COUNTER_VALUE(buffer_peak_mem), 0);

    // 3 rows never fill a 4096-row chunk, so they stay buffered in the partial chunks.
    ASSERT_OK(sink->push_chunk(_runtime_state.get(), make_chunk()));

    // One channel x dest_dop partial chunks at most, at least one of them received rows.
    EXPECT_GE(COUNTER_VALUE(buffer_num), 1);
    EXPECT_LE(COUNTER_VALUE(buffer_num), dest_dop);
    EXPECT_GT(COUNTER_VALUE(buffer_peak_mem), 0);
    EXPECT_EQ(sink->num_buffered_shuffle_rows_for_testing(), 3);

    // Pushing the same rows again lands in the same partial chunks: no new allocation, peak is monotonic.
    const int64_t num_before = COUNTER_VALUE(buffer_num);
    const int64_t peak_before = COUNTER_VALUE(buffer_peak_mem);
    ASSERT_OK(sink->push_chunk(_runtime_state.get(), make_chunk()));
    EXPECT_EQ(COUNTER_VALUE(buffer_num), num_before);
    EXPECT_GE(COUNTER_VALUE(buffer_peak_mem), peak_before);
    EXPECT_EQ(sink->num_buffered_shuffle_rows_for_testing(), 6);
}

// When a partial chunk fills up it is serialized and reset with set_num_rows(0): the containers keep
// their capacity but the out-of-line objects (JSON here) are destroyed. The accounted memory must
// follow that, i.e. stay bounded by a couple of full chunks no matter how many chunks flow through.
TEST_F(ExchangeSinkOperatorTest, shuffle_chunk_buffer_counters_follow_reset) {
    const int32_t dest_dop = 2;
    ShuffleSinkHarness harness(_runtime_state.get(), _fragment_context.get(), _destination, /*dest_lo*/ 2, dest_dop,
                               /*enable_exchange_perf*/ false);
    auto* sink = harness.sink();
    const size_t chunk_size = _runtime_state->chunk_size();
    auto reference = make_payload_chunk(chunk_size, /*json_payload*/ true);
    ASSERT_GT(reference->reference_memory_usage(), 0);
    // Two partial chunks (dest_dop) that may each hold up to one full chunk, plus capacity-doubling slack.
    const int64_t bound = static_cast<int64_t>(reference->memory_usage()) * dest_dop * 2;

    auto* buffer_num = harness.counter("ShuffleChunkBufferNum");
    auto* peak_counter = harness.peak_counter();
    ASSERT_NE(buffer_num, nullptr);
    ASSERT_NE(peak_counter, nullptr);

    // Enough pushes for every partial chunk to fill and reset several times; without the reset
    // accounting the current value would grow linearly with the number of pushes and pass `bound`.
    const int num_pushes = 16;
    for (int i = 0; i < num_pushes; i++) {
        ASSERT_OK(sink->push_chunk(_runtime_state.get(), make_payload_chunk(chunk_size, /*json_payload*/ true)));
    }
    EXPECT_EQ(COUNTER_VALUE(buffer_num), dest_dop);
    EXPECT_GT(COUNTER_CURRENT_VALUE(peak_counter), 0);
    EXPECT_LE(COUNTER_CURRENT_VALUE(peak_counter), bound);
    EXPECT_LE(COUNTER_VALUE(peak_counter), bound);
    EXPECT_GE(COUNTER_VALUE(peak_counter), COUNTER_CURRENT_VALUE(peak_counter));
    // Far below the default memory limit: nothing was flushed because of memory.
    EXPECT_EQ(COUNTER_VALUE(harness.counter("ShuffleBufferFlushCount")), 0);
}

// INT partition column + a JSON column holding `num_rows` copies of `json`, flattened on `paths` unless `paths`
// is empty.
static ChunkPtr make_json_chunk(size_t num_rows, const std::string& json, const std::vector<std::string>& paths,
                                const std::vector<LogicalType>& types) {
    auto ints = Int32Column::create();
    auto plain = JsonColumn::create();
    for (size_t i = 0; i < num_rows; i++) {
        ints->append(static_cast<int32_t>(i));
        auto value = JsonValue::parse(json);
        CHECK(value.ok());
        plain->append(std::move(value.value()));
    }
    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(std::move(ints), 0);
    if (paths.empty()) {
        chunk->append_column(std::move(plain), 1);
        return chunk;
    }
    JsonFlattener flattener(paths, types, false);
    flattener.flatten(plain.get());
    auto flat = JsonColumn::create();
    flat->set_flat_columns(paths, types, flattener.mutable_result());
    CHECK(flat->is_flat_json());
    chunk->append_column(std::move(flat), 1);
    return chunk;
}

// Appending flat JSON of another schema degrades a buffered partial chunk to plain JSON. With numeric flat fields
// the rows already buffered move from the flat sub-columns (container memory only) to JSON values whose payload is
// reference memory, so the accounted memory must count that payload for the old rows, not only for the new ones.
TEST_F(ExchangeSinkOperatorTest, shuffle_chunk_buffer_counters_follow_flat_json_degrade) {
    // Two destination drivers: with a single shuffle the sink sends every chunk as is and buffers nothing.
    ShuffleSinkHarness harness(_runtime_state.get(), _fragment_context.get(), _destination, /*dest_lo*/ 5,
                               /*dest_dop*/ 2, /*enable_exchange_perf*/ false);
    auto* sink = harness.sink();
    auto* peak_counter = harness.peak_counter();
    ASSERT_NE(peak_counter, nullptr);

    std::vector<std::string> paths;
    std::string wide_json = "{";
    for (int i = 0; i < 40; i++) {
        paths.emplace_back("k" + std::to_string(i));
        wide_json += (i == 0 ? "\"" : ", \"") + paths.back() + "\": " + std::to_string(1000000007L * (i + 1));
    }
    wide_json += "}";
    const std::vector<LogicalType> types(paths.size(), TYPE_BIGINT);
    const size_t num_buffered = 1000;
    ASSERT_OK(sink->push_chunk(_runtime_state.get(), make_json_chunk(num_buffered, wide_json, paths, types)));

    // The same rows as plain JSON: the payload every buffered row holds once its partial chunk degrades.
    const auto plain_payload_bytes =
            static_cast<int64_t>(make_json_chunk(num_buffered, wide_json, {}, {})->reference_memory_usage());
    ASSERT_GT(plain_payload_bytes, static_cast<int64_t>(num_buffered * 200));

    ASSERT_OK(sink->push_chunk(_runtime_state.get(), make_json_chunk(10, "{\"n\": 2}", {"n"}, {TYPE_BIGINT})));
    // Still below chunk_size and the memory limit: every row stays buffered, now as plain JSON.
    EXPECT_EQ(COUNTER_VALUE(harness.counter("ShuffleBufferFlushCount")), 0);
    EXPECT_GE(COUNTER_CURRENT_VALUE(peak_counter), plain_payload_bytes);
}

// Drives `num_pushes` full chunks through a sink whose memory limit is half of one input chunk, so every
// push crosses the limit and flushes. Checks the invariants shared by both payload kinds and returns
// the harness for payload-specific assertions.
//
// enable_exchange_perf=true makes the (local) channel drop the data instead of sending it, so the flush
// path runs without any RPC; the flushed rows are still counted by ShuffleBufferFlushRows.
static void run_memory_limited_shuffle(ShuffleSinkHarness& harness, RuntimeState* state, bool json_payload,
                                       int num_pushes, int64_t* limit_out) {
    auto* sink = harness.sink();
    const size_t chunk_size = state->chunk_size();
    auto reference = make_payload_chunk(chunk_size, json_payload);
    const int64_t one_chunk_bytes = static_cast<int64_t>(reference->memory_usage());
    const int64_t limit = one_chunk_bytes / 2;
    *limit_out = limit;

    const int64_t prev_limit = config::exchange_sink_buffer_flush_threshold_bytes;
    config::exchange_sink_buffer_flush_threshold_bytes = limit;
    DeferOp restore_limit([&] { config::exchange_sink_buffer_flush_threshold_bytes = prev_limit; });

    auto* peak_counter = harness.peak_counter();
    auto* flush_count = harness.counter("ShuffleBufferFlushCount");
    auto* flush_rows = harness.counter("ShuffleBufferFlushRows");
    ASSERT_NE(peak_counter, nullptr);
    ASSERT_NE(flush_count, nullptr);
    ASSERT_NE(flush_rows, nullptr);

    for (int i = 0; i < num_pushes; i++) {
        ASSERT_OK(sink->push_chunk(state, make_payload_chunk(chunk_size, json_payload)));
        // Every push adds one chunk (> limit), so every push must have flushed ...
        EXPECT_EQ(COUNTER_VALUE(flush_count), i + 1);
        // ... leaving nothing buffered and the retained memory at or below the low watermark.
        EXPECT_EQ(sink->num_buffered_shuffle_rows_for_testing(), 0);
        EXPECT_LE(COUNTER_CURRENT_VALUE(peak_counter), limit / 2);
        // Nothing lost: every pushed row was flushed.
        EXPECT_EQ(static_cast<size_t>(COUNTER_VALUE(flush_rows)), chunk_size * (i + 1));
    }
    // Bounded: the limit plus what one push can add before the check runs.
    EXPECT_LE(COUNTER_VALUE(peak_counter), limit + one_chunk_bytes);
}

// JSON payload: the memory is referenced by the rows, so clearing the chunks is enough to get back under
// the low watermark and the partial chunks keep their capacity — no chunk is released or re-allocated.
TEST_F(ExchangeSinkOperatorTest, shuffle_buffer_flush_keeps_capacity_when_reference_memory_dominates) {
    const int32_t dest_dop = 4;
    ShuffleSinkHarness harness(_runtime_state.get(), _fragment_context.get(), _destination, /*dest_lo*/ 3, dest_dop,
                               /*enable_exchange_perf*/ true);
    int64_t limit = 0;
    run_memory_limited_shuffle(harness, _runtime_state.get(), /*json_payload*/ true, /*num_pushes*/ 8, &limit);
    EXPECT_EQ(COUNTER_VALUE(harness.counter("ShuffleBufferReleasedChunks")), 0);
    EXPECT_EQ(COUNTER_VALUE(harness.counter("ShuffleChunkBufferNum")), dest_dop);
}

// VARCHAR payload: the memory is the containers' capacity, which clearing does not give back, so the
// largest partial chunks must be released to get under the low watermark and are re-allocated later.
TEST_F(ExchangeSinkOperatorTest, shuffle_buffer_flush_releases_capacity_when_container_memory_dominates) {
    const int32_t dest_dop = 4;
    ShuffleSinkHarness harness(_runtime_state.get(), _fragment_context.get(), _destination, /*dest_lo*/ 4, dest_dop,
                               /*enable_exchange_perf*/ true);
    int64_t limit = 0;
    run_memory_limited_shuffle(harness, _runtime_state.get(), /*json_payload*/ false, /*num_pushes*/ 8, &limit);
    EXPECT_GT(COUNTER_VALUE(harness.counter("ShuffleBufferReleasedChunks")), 0);
    EXPECT_GT(COUNTER_VALUE(harness.counter("ShuffleChunkBufferNum")), dest_dop);
}

// With the session switch off, the partial chunks are never flushed because of memory no matter how
// small the BE limit is: everything stays buffered until the chunks fill up.
TEST_F(ExchangeSinkOperatorTest, shuffle_buffer_flush_disabled_by_session_variable) {
    const int32_t dest_dop = 4;
    ShuffleSinkHarness harness(_runtime_state.get(), _fragment_context.get(), _destination, /*dest_lo*/ 5, dest_dop,
                               /*enable_exchange_perf*/ true);
    auto* sink = harness.sink();
    sink->set_enable_shuffle_buffer_flush_for_testing(false);

    const int64_t prev_limit = config::exchange_sink_buffer_flush_threshold_bytes;
    config::exchange_sink_buffer_flush_threshold_bytes = 1;
    DeferOp restore_limit([&] { config::exchange_sink_buffer_flush_threshold_bytes = prev_limit; });

    const size_t chunk_size = _runtime_state->chunk_size();
    const int num_pushes = 3;
    for (int i = 0; i < num_pushes; i++) {
        // Every partial chunk gets ~chunk_size / dest_dop rows per push, so none of them fills up.
        ASSERT_OK(sink->push_chunk(_runtime_state.get(), make_payload_chunk(chunk_size, /*json_payload*/ false)));
    }
    EXPECT_EQ(COUNTER_VALUE(harness.counter("ShuffleBufferFlushCount")), 0);
    EXPECT_EQ(COUNTER_VALUE(harness.counter("ShuffleBufferFlushRows")), 0);
    EXPECT_EQ(sink->num_buffered_shuffle_rows_for_testing(), chunk_size * num_pushes);
}

// A brpc PInternalService whose transmit_chunk blocks until explicitly released, so the client-side
// RPC stays in-flight. This lets us assert that cancel_one_sinker() aborts outstanding RPCs actively
// rather than waiting for them to drain (which would otherwise take until the RPC timeout).
class HangingInternalService : public starrocks::PInternalService {
public:
    using Latch = CountDownLatch;

    explicit HangingInternalService(int expected_requests = 1) : received(expected_requests) {}

    void transmit_chunk(google::protobuf::RpcController* /*controller*/,
                        const starrocks::PTransmitChunkParams* /*request*/, starrocks::PTransmitChunkResult* response,
                        google::protobuf::Closure* done) override {
        received.count_down();
        // Block the handler until the test tears down, keeping the client RPC pending.
        release.wait();
        if (response != nullptr) {
            response->mutable_status()->set_status_code(0);
        }
        done->Run();
    }

    Latch received;
    Latch release{1};
};

class SinkBufferCancelTest : public ExchangeSinkOperatorTest {
protected:
    // Build a SinkBuffer with a single real remote destination pointing at the given brpc port.
    std::shared_ptr<SinkBuffer> make_remote_sink_buffer(int port, const TUniqueId& dest_id) {
        TNetworkAddress addr;
        addr.__set_hostname("127.0.0.1");
        addr.__set_port(port);

        TPlanFragmentDestination dest;
        dest.__set_fragment_instance_id(dest_id);
        dest.__set_brpc_server(addr);

        std::vector<TPlanFragmentDestination> destinations{dest};
        return std::make_shared<SinkBuffer>(_fragment_context.get(), destinations, /*is_dest_merge*/ false);
    }

    static TUniqueId make_dest_id(int64_t lo) {
        TUniqueId id;
        id.__set_hi(0);
        id.__set_lo(lo);
        return id;
    }

    static TransmitChunkInfo make_request(const TUniqueId& dest_id, int port,
                                          std::shared_ptr<PInternalService_RecoverableStub> stub) {
        TNetworkAddress addr;
        addr.__set_hostname("127.0.0.1");
        addr.__set_port(port);

        auto params = std::make_shared<PTransmitChunkParams>();
        params->set_eos(false);
        return TransmitChunkInfo{dest_id,        std::move(stub),           std::move(params),
                                 butil::IOBuf(), /*request_byte_size*/ 128, addr};
    }
};

// cancel_one_sinker() must actively cancel in-flight RPCs. We launch an RPC against a server that
// never responds, then cancel and assert the buffer reaches the finished state quickly (i.e. the
// failure callback fired with ECANCELED) rather than blocking until the RPC timeout.
TEST_F(SinkBufferCancelTest, cancel_aborts_inflight_rpc) {
    brpc::Server server;
    HangingInternalService service;
    brpc::ServerOptions options;
    options.num_threads = 2;
    ASSERT_EQ(server.AddService(&service, brpc::SERVER_DOESNT_OWN_SERVICE), 0);
    ASSERT_EQ(server.Start(0, &options), 0);
    const int port = server.listen_address().port;
    DeferOp stop_server([&] {
        // Release the blocked handler and shut down the server.
        service.release.count_down();
        server.Stop(0);
        server.Join();
    });

    auto dest_id = make_dest_id(/*lo*/ 987654321);
    auto buffer = make_remote_sink_buffer(port, dest_id);
    buffer->incr_sinker(_runtime_state.get());

    auto stub = std::make_shared<PInternalService_RecoverableStub>(server.listen_address(), "");
    ASSERT_OK(stub->reset_channel());

    auto request = make_request(dest_id, port, stub);
    request.attachment.append(std::string(1000, 'x'));
    ASSERT_OK(buffer->add_request(request));

    // Wait until the server has actually received the RPC, guaranteeing it is in-flight.
    ASSERT_TRUE(service.received.wait_for(std::chrono::seconds(10)));
    EXPECT_FALSE(buffer->is_finished());

    // While the RPC is in flight, its memory is still accounted to the sink buffer and the profile
    // reports the in-flight/queued peaks together with the limit that finally blocks the sinker.
    {
        RuntimeProfile profile("sink_buffer");
        buffer->update_profile(&profile);
        auto* peak_mem = profile.get_counter("SinkBufferPeakMemoryUsage");
        auto* mem_limit = profile.get_counter("SinkBufferMemoryLimit");
        auto* peak_in_flight = profile.get_counter("SinkBufferPeakInFlightRpcNum");
        auto* peak_requests = profile.get_counter("SinkBufferPeakRequestNum");
        auto* peak_request_bytes = profile.get_counter("PeakRequestBytes");
        ASSERT_NE(peak_mem, nullptr);
        ASSERT_NE(mem_limit, nullptr);
        ASSERT_NE(peak_in_flight, nullptr);
        ASSERT_NE(peak_requests, nullptr);
        ASSERT_NE(peak_request_bytes, nullptr);
        EXPECT_EQ(COUNTER_VALUE(peak_mem), 128);
        EXPECT_EQ(COUNTER_VALUE(mem_limit), config::sink_buffer_mem_limit_per_driver);
        EXPECT_EQ(COUNTER_VALUE(peak_in_flight), 1);
        EXPECT_EQ(COUNTER_VALUE(peak_requests), 1);
        EXPECT_EQ(COUNTER_VALUE(peak_request_bytes), 1000);
    }

    const auto cancel_start = std::chrono::steady_clock::now();
    buffer->cancel_one_sinker(_runtime_state.get());

    // The in-flight RPC should be aborted promptly. The query timeout is 300s, so if cancellation
    // did not work this loop would time out here and fail rather than hanging for the full timeout.
    const auto deadline = cancel_start + std::chrono::seconds(30);
    while (!buffer->is_finished() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    EXPECT_TRUE(buffer->is_finished());

    const auto elapsed =
            std::chrono::duration_cast<std::chrono::seconds>(std::chrono::steady_clock::now() - cancel_start);
    EXPECT_LT(elapsed.count(), 30) << "cancellation did not abort the in-flight RPC promptly";
}

class SinkBufferConnectionLoadTest : public SinkBufferCancelTest {
protected:
    void SetUp() override {
        SinkBufferCancelTest::SetUp();
        _saved_connection_type = config::brpc_connection_type;
        _saved_max_connections = config::brpc_max_connections_per_server;
        _saved_selection_policy = config::brpc_stub_selection_policy.value();
        _saved_max_stubs_per_channel = config::brpc_max_stubs_per_exchange_channel;
    }

    void TearDown() override {
        config::brpc_connection_type = _saved_connection_type;
        config::brpc_max_connections_per_server = _saved_max_connections;
        config::brpc_stub_selection_policy = _saved_selection_policy;
        config::brpc_max_stubs_per_exchange_channel = _saved_max_stubs_per_channel;
        SinkBufferCancelTest::TearDown();
    }

    void cancel_and_wait(const std::vector<std::shared_ptr<SinkBuffer>>& buffers) {
        for (const auto& buffer : buffers) {
            buffer->cancel_one_sinker(_runtime_state.get());
        }
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
        for (const auto& buffer : buffers) {
            while (!buffer->is_finished() && std::chrono::steady_clock::now() < deadline) {
                std::this_thread::sleep_for(std::chrono::milliseconds(10));
            }
            EXPECT_TRUE(buffer->is_finished());
        }
    }

    std::string _saved_connection_type;
    std::string _saved_selection_policy;
    int32_t _saved_max_connections = 0;
    int32_t _saved_max_stubs_per_channel = 0;
};

class SinkBufferStubLoadTest : public SinkBufferConnectionLoadTest,
                               public testing::WithParamInterface<std::tuple<const char*, int32_t>> {};

// Every RPC on the internal stub is counted as in flight on the stub until it completes, and an exchange reports the
// RPCs already in flight when it sends, whatever the connection type and the number of connections per server.
TEST_P(SinkBufferStubLoadTest, reports_peak_in_flight_on_stub) {
    config::brpc_connection_type = std::get<0>(GetParam());
    config::brpc_max_connections_per_server = std::get<1>(GetParam());

    brpc::Server server;
    HangingInternalService service(/*expected_requests*/ 2);
    brpc::ServerOptions options;
    options.num_threads = 4;
    ASSERT_EQ(server.AddService(&service, brpc::SERVER_DOESNT_OWN_SERVICE), 0);
    ASSERT_EQ(server.Start(0, &options), 0);
    const int port = server.listen_address().port;
    DeferOp stop_server([&] {
        service.release.count_down();
        server.Stop(0);
        server.Join();
    });

    // Two exchanges (e.g. two queries) whose channels share one connection.
    auto stub = std::make_shared<PInternalService_RecoverableStub>(server.listen_address(), "");
    ASSERT_OK(stub->reset_channel());

    // The first exchange sends a 1000-byte chunk, the second a 3000-byte chunk behind it.
    const std::vector<size_t> attachment_sizes{1000, 3000};
    int64_t first_rpc_bytes = 0;
    std::vector<std::shared_ptr<SinkBuffer>> buffers;
    for (int i = 0; i < 2; ++i) {
        auto dest_id = make_dest_id(/*lo*/ 3000 + i);
        auto buffer = make_remote_sink_buffer(port, dest_id);
        buffer->incr_sinker(_runtime_state.get());
        auto request = make_request(dest_id, port, stub);
        request.attachment.append(std::string(attachment_sizes[i], 'x'));
        ASSERT_OK(buffer->add_request(request));
        buffers.emplace_back(std::move(buffer));

        // Make sure the first RPC is in flight before the second exchange sends.
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
        while (stub->num_in_flight_rpcs() < i + 1 && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        ASSERT_EQ(i + 1, stub->num_in_flight_rpcs());
        if (i == 0) {
            // Request params plus the attachment.
            first_rpc_bytes = stub->num_in_flight_payload_bytes();
            ASSERT_GE(first_rpc_bytes, 1000);
            ASSERT_LT(first_rpc_bytes, 3000);
        }
    }
    ASSERT_TRUE(service.received.wait_for(std::chrono::seconds(10)));
    EXPECT_EQ(2, stub->num_in_flight_rpcs());
    EXPECT_GE(stub->num_in_flight_payload_bytes(), first_rpc_bytes + 3000);

    {
        RuntimeProfile profile("first exchange");
        buffers[0]->update_profile(&profile);
        ASSERT_NE(nullptr, profile.get_counter("PeakConnectionInFlightRpcNum"));
        ASSERT_NE(nullptr, profile.get_counter("PeakConnectionInFlightBytes"));
        EXPECT_EQ(0, profile.get_counter("PeakConnectionInFlightRpcNum")->value());
        EXPECT_EQ(0, profile.get_counter("PeakConnectionInFlightBytes")->value());
    }
    {
        RuntimeProfile profile("second exchange");
        buffers[1]->update_profile(&profile);
        EXPECT_EQ(1, profile.get_counter("PeakConnectionInFlightRpcNum")->value());
        // Only the first exchange's RPC was ahead of it, not its own.
        EXPECT_EQ(first_rpc_bytes, profile.get_counter("PeakConnectionInFlightBytes")->value());
    }

    // Cancelling fails the in-flight RPCs on the client side, which releases their accounting.
    cancel_and_wait(buffers);
    EXPECT_EQ(0, stub->num_in_flight_rpcs());
    EXPECT_EQ(0, stub->num_in_flight_payload_bytes());
}

INSTANTIATE_TEST_SUITE_P(ConnectionTypes, SinkBufferStubLoadTest,
                         testing::Combine(testing::Values("single", "pooled", "short"), testing::Values(1, 2)));

TEST_F(SinkBufferConnectionLoadTest, least_loaded_selects_least_loaded_stub) {
    config::brpc_connection_type = "single";
    config::brpc_max_connections_per_server = 2;
    config::brpc_stub_selection_policy = "least_loaded";

    brpc::Server server;
    HangingInternalService service(/*expected_requests*/ 3);
    brpc::ServerOptions options;
    options.num_threads = 4;
    ASSERT_EQ(server.AddService(&service, brpc::SERVER_DOESNT_OWN_SERVICE), 0);
    ASSERT_EQ(server.Start(0, &options), 0);
    const int port = server.listen_address().port;
    DeferOp stop_server([&] {
        service.release.count_down();
        server.Stop(0);
        server.Join();
    });

    BthreadTimer timer;
    ASSERT_OK(timer.start());
    BrpcStubCache cache(&timer);
    RpcServices rpc_services;
    rpc_services.brpc_stub_cache = &cache;
    QueryExecutionServices query_execution_services = _exec_env->query_execution_services();
    query_execution_services.rpc = &rpc_services;
    _runtime_state->set_query_execution_services(&query_execution_services);
    DeferOp restore_services(
            [&] { _runtime_state->set_query_execution_services(&_exec_env->query_execution_services()); });

    auto initial_stub = cache.get_stub(server.listen_address());
    ASSERT_NE(nullptr, initial_stub);

    // Three exchanges send one RPC each, all of which stay in flight.
    std::vector<std::shared_ptr<SinkBuffer>> buffers;
    for (int i = 0; i < 3; ++i) {
        auto dest_id = make_dest_id(/*lo*/ 1000 + i);
        auto buffer = make_remote_sink_buffer(port, dest_id);
        buffer->incr_sinker(_runtime_state.get());
        auto request = make_request(dest_id, port, initial_stub);
        ASSERT_OK(buffer->add_request(request));
        buffers.emplace_back(std::move(buffer));
    }
    ASSERT_TRUE(service.received.wait_for(std::chrono::seconds(10)));

    // The first two RPCs each get their own stub (an idle one, then a new one), and the third, at the
    // connection limit, shares one of them.
    auto pool = cache.get_or_create_pool(initial_stub->endpoint());
    ASSERT_EQ(2, pool->_stubs.size());
    const auto in_flight_0 = pool->_stubs[0]->num_in_flight_rpcs();
    const auto in_flight_1 = pool->_stubs[1]->num_in_flight_rpcs();
    EXPECT_EQ(1, std::min(in_flight_0, in_flight_1));
    EXPECT_EQ(2, std::max(in_flight_0, in_flight_1));

    // The first exchange takes the idle stub.
    RuntimeProfile first_profile("first single exchange");
    buffers[0]->update_profile(&first_profile);
    EXPECT_EQ(0, first_profile.get_counter("PeakConnectionInFlightRpcNum")->value());

    // The second finds it busy and creates another stub.
    RuntimeProfile second_profile("second single exchange");
    buffers[1]->update_profile(&second_profile);
    EXPECT_EQ(0, second_profile.get_counter("PeakConnectionInFlightRpcNum")->value());

    // The third is at the connection limit and shares a busy stub.
    RuntimeProfile third_profile("third single exchange");
    buffers[2]->update_profile(&third_profile);
    EXPECT_EQ(1, third_profile.get_counter("PeakConnectionInFlightRpcNum")->value());
    EXPECT_GT(third_profile.get_counter("PeakConnectionInFlightBytes")->value(), 0);

    // Cancelling fails the in-flight RPCs on the client side, which releases their accounting.
    cancel_and_wait(buffers);
    EXPECT_EQ(0, pool->_stubs[0]->num_in_flight_rpcs());
    EXPECT_EQ(0, pool->_stubs[1]->num_in_flight_rpcs());
    EXPECT_EQ(0, pool->_stubs[0]->num_in_flight_payload_bytes());
    EXPECT_EQ(0, pool->_stubs[1]->num_in_flight_payload_bytes());
}

TEST_F(SinkBufferConnectionLoadTest, least_loaded_keeps_request_stub_without_multiple_single_connections) {
    config::brpc_stub_selection_policy = "least_loaded";

    // A single connection per server, or pooled and short connections, keep the round-robin policy, which sends on
    // the request's stub. The request's stub is not in the stub cache, so if the least-loaded policy took effect, it
    // would send on a stub of the cache's pool instead, and the request's stub would have nothing in flight.
    BthreadTimer timer;
    ASSERT_OK(timer.start());
    BrpcStubCache cache(&timer);
    RpcServices rpc_services;
    rpc_services.brpc_stub_cache = &cache;
    QueryExecutionServices query_execution_services = _exec_env->query_execution_services();
    query_execution_services.rpc = &rpc_services;
    _runtime_state->set_query_execution_services(&query_execution_services);
    DeferOp restore_services(
            [&] { _runtime_state->set_query_execution_services(&_exec_env->query_execution_services()); });

    int64_t dest_lo = 2000;
    for (const auto& [connection_type, max_connections] :
         {std::make_tuple("single", 1), std::make_tuple("pooled", 2), std::make_tuple("short", 2)}) {
        SCOPED_TRACE(std::string(connection_type) + " x " + std::to_string(max_connections));
        config::brpc_connection_type = connection_type;
        config::brpc_max_connections_per_server = max_connections;

        brpc::Server server;
        HangingInternalService service;
        brpc::ServerOptions options;
        options.num_threads = 2;
        ASSERT_EQ(server.AddService(&service, brpc::SERVER_DOESNT_OWN_SERVICE), 0);
        ASSERT_EQ(server.Start(0, &options), 0);
        DeferOp stop_server([&] {
            service.release.count_down();
            server.Stop(0);
            server.Join();
        });

        auto dest_id = make_dest_id(dest_lo++);
        auto buffer = make_remote_sink_buffer(server.listen_address().port, dest_id);
        buffer->incr_sinker(_runtime_state.get());
        auto stub = std::make_shared<PInternalService_RecoverableStub>(server.listen_address());
        ASSERT_OK(stub->reset_channel());

        auto request = make_request(dest_id, server.listen_address().port, stub);
        ASSERT_OK(buffer->add_request(request));
        ASSERT_TRUE(service.received.wait_for(std::chrono::seconds(10)));
        EXPECT_EQ(1, stub->num_in_flight_rpcs());
        // No stub was selected from, or created in, the cache's pool for this endpoint.
        EXPECT_TRUE(cache.get_or_create_pool(stub->endpoint())->snapshot_stubs().empty());

        cancel_and_wait({buffer});
        EXPECT_EQ(0, stub->num_in_flight_rpcs());
        EXPECT_EQ(0, stub->num_in_flight_payload_bytes());
    }
}

TEST_F(SinkBufferConnectionLoadTest, least_loaded_falls_back_to_request_stub_without_cache) {
    config::brpc_connection_type = "single";
    config::brpc_max_connections_per_server = 2;
    config::brpc_stub_selection_policy = "least_loaded";

    brpc::Server server;
    HangingInternalService service;
    brpc::ServerOptions options;
    options.num_threads = 2;
    ASSERT_EQ(server.AddService(&service, brpc::SERVER_DOESNT_OWN_SERVICE), 0);
    ASSERT_EQ(server.Start(0, &options), 0);
    DeferOp stop_server([&] {
        service.release.count_down();
        server.Stop(0);
        server.Join();
    });

    RpcServices rpc_services;
    QueryExecutionServices query_execution_services = _exec_env->query_execution_services();
    query_execution_services.rpc = &rpc_services;
    _runtime_state->set_query_execution_services(&query_execution_services);
    DeferOp restore_services(
            [&] { _runtime_state->set_query_execution_services(&_exec_env->query_execution_services()); });

    auto dest_id = make_dest_id(/*lo*/ 3000);
    auto buffer = make_remote_sink_buffer(server.listen_address().port, dest_id);
    buffer->incr_sinker(_runtime_state.get());
    auto stub = std::make_shared<PInternalService_RecoverableStub>(server.listen_address());
    ASSERT_OK(stub->reset_channel());

    // The least-loaded policy is in effect, but there is no stub cache to select from, so the RPC is still sent, on
    // the request's stub, and the buffer finishes once it is cancelled.
    auto request = make_request(dest_id, server.listen_address().port, stub);
    ASSERT_OK(buffer->add_request(request));
    ASSERT_TRUE(service.received.wait_for(std::chrono::seconds(10)));
    EXPECT_EQ(1, stub->num_in_flight_rpcs());

    cancel_and_wait({buffer});
    EXPECT_EQ(0, stub->num_in_flight_rpcs());
    EXPECT_EQ(0, stub->num_in_flight_payload_bytes());
}

// Replies to the first transmit_chunk at once and holds every later one until the test releases it. A sink buffer only
// sends more than one RPC to a destination after the first one has finished, and then sends each request as it is
// added; the success callback of a finished RPC sends at most one queued request.
class FirstRepliesInternalService : public starrocks::PInternalService {
public:
    explicit FirstRepliesInternalService(int expected_held_requests) : held(expected_held_requests) {}

    void transmit_chunk(google::protobuf::RpcController* /*controller*/,
                        const starrocks::PTransmitChunkParams* /*request*/, starrocks::PTransmitChunkResult* response,
                        google::protobuf::Closure* done) override {
        if (num_requests.fetch_add(1) > 0) {
            held.count_down();
            release.wait();
        }
        if (response != nullptr) {
            response->mutable_status()->set_status_code(0);
        }
        done->Run();
    }

    std::atomic<int> num_requests{0};
    CountDownLatch held;
    CountDownLatch release{1};
};

class SinkBufferStubLimitTest : public SinkBufferConnectionLoadTest,
                                public testing::WithParamInterface<std::tuple<int32_t, size_t, size_t>> {};

// One destination keeps several RPCs in flight. With a limit on the stubs per channel, it takes another stub from the
// pool only up to the limit and then shares its own; without one, every RPC that finds all stubs busy takes another.
TEST_P(SinkBufferStubLimitTest, least_loaded_limits_stubs_per_channel) {
    const auto [max_stubs_per_channel, min_expected_stubs, max_expected_stubs] = GetParam();
    config::brpc_connection_type = "single";
    config::brpc_max_connections_per_server = 8;
    config::brpc_stub_selection_policy = "least_loaded";
    config::brpc_max_stubs_per_exchange_channel = max_stubs_per_channel;

    constexpr int kHeldRequests = 4;
    brpc::Server server;
    FirstRepliesInternalService service(kHeldRequests);
    brpc::ServerOptions options;
    options.num_threads = kHeldRequests + 2;
    ASSERT_EQ(server.AddService(&service, brpc::SERVER_DOESNT_OWN_SERVICE), 0);
    ASSERT_EQ(server.Start(0, &options), 0);
    const int port = server.listen_address().port;
    DeferOp stop_server([&] {
        service.release.count_down();
        server.Stop(0);
        server.Join();
    });

    BthreadTimer timer;
    ASSERT_OK(timer.start());
    BrpcStubCache cache(&timer);
    RpcServices rpc_services;
    rpc_services.brpc_stub_cache = &cache;
    QueryExecutionServices query_execution_services = _exec_env->query_execution_services();
    query_execution_services.rpc = &rpc_services;
    _runtime_state->set_query_execution_services(&query_execution_services);
    DeferOp restore_services(
            [&] { _runtime_state->set_query_execution_services(&_exec_env->query_execution_services()); });

    // The request's stub is not in the cache, so every stub of the pool was selected by the sink buffer.
    auto request_stub = std::make_shared<PInternalService_RecoverableStub>(server.listen_address());
    ASSERT_OK(request_stub->reset_channel());

    auto dest_id = make_dest_id(/*lo*/ 4000);
    auto buffer = make_remote_sink_buffer(port, dest_id);
    buffer->incr_sinker(_runtime_state.get());
    auto first = make_request(dest_id, port, request_stub);
    ASSERT_OK(buffer->add_request(first));
    // The first RPC is replied at once. Wait until its success callback has finished, so that the sink buffer sends
    // each later request as it is added instead of queuing it behind the first one.
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (buffer->_total_in_flight_rpc.load() > 0 && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_EQ(0, buffer->_total_in_flight_rpc.load());
    ASSERT_EQ(1, service.num_requests.load());

    for (int i = 0; i < kHeldRequests; ++i) {
        auto request = make_request(dest_id, port, request_stub);
        ASSERT_OK(buffer->add_request(request));
    }
    ASSERT_TRUE(service.held.wait_for(std::chrono::seconds(10)));
    EXPECT_EQ(0, request_stub->num_in_flight_rpcs());

    auto stubs = cache.get_or_create_pool(server.listen_address())->snapshot_stubs();
    EXPECT_GE(stubs.size(), min_expected_stubs);
    EXPECT_LE(stubs.size(), max_expected_stubs);
    int64_t in_flight = 0;
    for (const auto& stub : stubs) {
        in_flight += stub->num_in_flight_rpcs();
    }
    EXPECT_EQ(kHeldRequests, in_flight);

    cancel_and_wait({buffer});
    for (const auto& stub : stubs) {
        EXPECT_EQ(0, stub->num_in_flight_rpcs());
        EXPECT_EQ(0, stub->num_in_flight_payload_bytes());
    }
}

// A limit of 2 keeps the destination on 2 stubs. Without a limit, each of the 4 held RPCs finds every stub it could
// share busy and goes to a stub of its own: the first, replied RPC's stub if it is idle again, or a new one.
INSTANTIATE_TEST_SUITE_P(StubLimits, SinkBufferStubLimitTest,
                         testing::Values(std::make_tuple(2, size_t{2}, size_t{2}),
                                         std::make_tuple(0, size_t{4}, size_t{5})));

// cancel_one_sinker() must be safe when there are no in-flight RPCs registered (the swap-and-reset
// runs against a freshly initialized, empty bthread_id_list).
TEST_F(SinkBufferCancelTest, cancel_with_no_inflight_rpc_is_safe) {
    auto dest_id = make_dest_id(/*lo*/ 123456789);
    // Any port works; no RPC is ever sent in this test.
    auto buffer = make_remote_sink_buffer(/*port*/ 1, dest_id);
    buffer->incr_sinker(_runtime_state.get());

    buffer->cancel_one_sinker(_runtime_state.get());
    EXPECT_TRUE(buffer->is_finished());
}

// Records whether a sink notification arrived while the buffer was already finished, which is what
// the event scheduler needs to move a PENDING_FINISH driver forward.
class FinishedNotifyObserver final : public PipelineObserver {
public:
    explicit FinishedNotifyObserver(const SinkBuffer* buffer) : _buffer(buffer) {}

    void source_trigger() override {}
    void sink_trigger() override {
        if (_buffer->is_finished()) {
            notified_finished = true;
        }
    }
    void cancel_trigger() override {}
    void all_trigger() override {}
    void runtime_filter_timeout_trigger() override {}
    std::string debug_string() const override { return "FinishedNotifyObserver"; }

    std::atomic<bool> notified_finished{false};

private:
    const SinkBuffer* _buffer;
};

// Driver 0 cancels the buffer while another sinker is still inside _try_to_send_rpc(). The cancel
// notification sees that sinker as sending, so the buffer becomes finished only when the sinker leaves.
// That transition must be notified too, otherwise driver 0 stays PENDING_FINISH until the query timeout.
TEST_F(SinkBufferCancelTest, notify_when_last_sender_leaves_after_cancel) {
    auto dest_id = make_dest_id(/*lo*/ 135792468);
    // No RPC is sent: the sinker sees _is_finishing before issuing one.
    auto buffer = make_remote_sink_buffer(/*port*/ 1, dest_id);
    buffer->incr_sinker(_runtime_state.get());
    buffer->incr_sinker(_runtime_state.get());

    _runtime_state->set_enable_event_scheduler(true);
    FinishedNotifyObserver observer(buffer.get());
    buffer->attach_observer(_runtime_state.get(), &observer);

    CountDownLatch entered(1);
    CountDownLatch release(1);
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp clear_sync_point([]() {
        SyncPoint::GetInstance()->ClearCallBack("SinkBuffer::_try_to_send_rpc:after_incr_sending");
        SyncPoint::GetInstance()->DisableProcessing();
    });
    SyncPoint::GetInstance()->SetCallBack("SinkBuffer::_try_to_send_rpc:after_incr_sending", [&](void*) {
        entered.count_down();
        release.wait();
    });

    std::thread sender([&]() {
        auto request = make_request(dest_id, /*port*/ 1, /*stub*/ nullptr);
        EXPECT_OK(buffer->add_request(request));
    });
    DeferOp join_sender([&]() {
        release.count_down();
        if (sender.joinable()) {
            sender.join();
        }
    });
    ASSERT_TRUE(entered.wait_for(std::chrono::seconds(10)));

    buffer->cancel_one_sinker(_runtime_state.get());
    EXPECT_FALSE(buffer->is_finished());
    EXPECT_FALSE(observer.notified_finished);

    release.count_down();
    sender.join();

    EXPECT_TRUE(buffer->is_finished());
    EXPECT_TRUE(observer.notified_finished);
}

// REGRESSION (E2): _buffered_mem_usage covers queued requests and in-flight RPCs. Once a request
// has been sent the queue can be empty while the in-flight bytes still exceed the limit; is_full()
// must stay true so the upstream operator remains backpressured.
TEST_F(SinkBufferCancelTest, is_full_checks_in_flight_memory_when_queue_empty) {
    brpc::Server server;
    HangingInternalService service(/*expected_requests*/ 1);
    brpc::ServerOptions options;
    options.num_threads = 2;
    ASSERT_EQ(server.AddService(&service, brpc::SERVER_DOESNT_OWN_SERVICE), 0);
    ASSERT_EQ(server.Start(0, &options), 0);
    DeferOp stop_server([&] {
        service.release.count_down();
        server.Stop(0);
        server.Join();
    });

    auto dest_id = make_dest_id(/*lo*/ 1001);
    auto buffer = make_remote_sink_buffer(server.listen_address().port, dest_id);
    buffer->incr_sinker(_runtime_state.get());
    auto stub = std::make_shared<PInternalService_RecoverableStub>(server.listen_address(), "");
    ASSERT_OK(stub->reset_channel());

    constexpr size_t kLimit = 512;
    constexpr size_t kRequestBytes = 1024;
    auto request = make_request(dest_id, server.listen_address().port, stub);
    request.request_byte_size = kRequestBytes;
    request.attachment.append(std::string(100, 'x'));
    buffer->update_memory_limit(kLimit);
    ASSERT_OK(buffer->add_request(request));
    ASSERT_TRUE(service.received.wait_for(std::chrono::seconds(10)));

    ASSERT_EQ(static_cast<int64_t>(kRequestBytes), buffer->_buffered_mem_usage->consumption());
    ASSERT_EQ(kLimit, buffer->_memory_limit);
    EXPECT_TRUE(buffer->is_full());

    buffer->cancel_one_sinker(_runtime_state.get());
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
    while (!buffer->is_finished() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    EXPECT_TRUE(buffer->is_finished());
}

// REGRESSION (E1): a broadcast/UNPARTITIONED exchange builds one physical attachment and copies the
// IOBuf into several channel requests. Those copies share the underlying blocks, so the allocator
// charged the attachment physical bytes once. Sending it to two destinations must release that
// single physical charge once from the sender chain (not attachment.size() once per request).
TEST_F(SinkBufferCancelTest, shared_attachment_is_released_once_by_physical_bytes) {
    brpc::Server server;
    HangingInternalService service(/*expected_requests*/ 2);
    brpc::ServerOptions options;
    options.num_threads = 4;
    ASSERT_EQ(server.AddService(&service, brpc::SERVER_DOESNT_OWN_SERVICE), 0);
    ASSERT_EQ(server.Start(0, &options), 0);
    DeferOp stop_server([&] {
        service.release.count_down();
        server.Stop(0);
        server.Join();
    });

    MemTracker* process = RuntimeEnv::GetInstance()->process_mem_tracker();
    CurrentThread::current().mem_tracker_ctx_shift();
    const int64_t process_before = process->consumption();
    auto query = std::make_shared<MemTracker>(MemTrackerType::QUERY, int64_t{1} << 40, "acct_query", process);
    _runtime_state->init_mem_trackers(query);
    MemTracker* instance = _runtime_state->instance_mem_tracker();

    TNetworkAddress addr;
    addr.__set_hostname("127.0.0.1");
    addr.__set_port(server.listen_address().port);
    std::vector<TPlanFragmentDestination> destinations;
    for (int i = 0; i < 2; i++) {
        TPlanFragmentDestination dest;
        dest.__set_fragment_instance_id(make_dest_id(2000 + i));
        dest.__set_brpc_server(addr);
        destinations.push_back(dest);
    }
    auto buffer = std::make_shared<SinkBuffer>(_fragment_context.get(), destinations, /*is_dest_merge*/ false);
    buffer->incr_sinker(_runtime_state.get());
    auto stub = std::make_shared<PInternalService_RecoverableStub>(server.listen_address(), "");
    ASSERT_OK(stub->reset_channel());

    constexpr int64_t kLogicalBytes = 4096;
    constexpr int64_t kPhysicalBytes = 4608; // IOBuf block overhead, as the malloc hook would measure
    {
        // Simulate the malloc hook charging the one shared IOBuf attachment to the sender's TLS tracker.
        CurrentThreadMemTrackerSetter setter(instance);
        CurrentThread::current().mem_consume(kPhysicalBytes);
        CurrentThread::current().mem_tracker_ctx_shift();
    }
    butil::IOBuf shared_attachment;
    shared_attachment.append(std::string(kLogicalBytes, 'x'));
    // Simulates the physical bytes returned by construct_brpc_attachment once per attachment.
    auto attachment_mem = std::make_shared<AttachmentMemAccounting>(kPhysicalBytes);
    auto make = [&](int64_t lo) {
        auto request = make_request(make_dest_id(lo), server.listen_address().port, stub);
        request.attachment = shared_attachment;
        request.request_byte_size = kLogicalBytes;
        request.attachment_mem = attachment_mem;
        return request;
    };
    auto request_a = make(2000);
    auto request_b = make(2001);
    ASSERT_OK(buffer->add_request(request_a));
    ASSERT_OK(buffer->add_request(request_b));
    ASSERT_TRUE(service.received.wait_for(std::chrono::seconds(10)));

    // The single physical charge is moved out of the sender chain once; the process root keeps it
    // while both RPCs are in flight. (Before the fix this was kPhysicalBytes - 2 * kLogicalBytes.)
    EXPECT_TRUE(attachment_mem->released.load());
    EXPECT_EQ(0, instance->consumption());
    EXPECT_EQ(0, query->consumption());
    EXPECT_EQ(process_before + kPhysicalBytes, process->consumption());

    buffer->cancel_one_sinker(_runtime_state.get());
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
    while (!buffer->is_finished() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    EXPECT_TRUE(buffer->is_finished());
    // Rewind the simulated hook charge on the shared process root so other tests start clean.
    process->release(kPhysicalBytes);
    EXPECT_EQ(process_before, process->consumption());
}

TEST_F(ExchangeSinkOperatorTest, connector_sink_skew_hash_rebalance_shared_across_drivers) {
    int64_t prev_min_data = config::connector_sink_skew_rebalance_min_data_processed;
    int64_t prev_min_part = config::connector_sink_skew_rebalance_min_partition_data_processed;
    bool prev_bp = _runtime_state->query_options().__isset.enable_connector_sink_skew_rebalance_backpressure
                           ? _runtime_state->query_options().enable_connector_sink_skew_rebalance_backpressure
                           : true;
    DeferOp restore_cfg([&] {
        config::connector_sink_skew_rebalance_min_data_processed = prev_min_data;
        config::connector_sink_skew_rebalance_min_partition_data_processed = prev_min_part;
        _runtime_state->_query_options.__set_enable_connector_sink_skew_rebalance_backpressure(prev_bp);
    });
    config::connector_sink_skew_rebalance_min_data_processed = 2048;
    config::connector_sink_skew_rebalance_min_partition_data_processed = 1024;
    _runtime_state->_query_options.__set_enable_connector_sink_skew_rebalance_backpressure(false);

    ObjectPool pool;
    TExprNode node;
    node.node_type = TExprNodeType::SLOT_REF;
    node.type = gen_type_desc(TPrimitiveType::INT);
    node.num_children = 0;
    TSlotRef slot_ref;
    slot_ref.slot_id = 0;
    slot_ref.tuple_id = 0;
    node.__set_slot_ref(slot_ref);
    node.is_nullable = false;
    TExpr t_expr;
    t_expr.nodes.emplace_back(node);
    std::vector<ExprContext*> partition_exprs;
    ASSERT_OK(ExprFactory::create_expr_trees(&pool, {t_expr}, &partition_exprs, nullptr));

    // Two destinations with distinct fragment instance IDs (lo = -1 skips RPC sends after shuffling,
    // so use real distinct lo IDs with small row counts below chunk_size so partial chunks stay buffered).
    std::vector<TPlanFragmentDestination> dests(2, _destination);
    dests[0].fragment_instance_id.__set_lo(1001);
    dests[1].fragment_instance_id.__set_lo(1002);
    auto sink_buffer = std::make_shared<SinkBuffer>(_fragment_context.get(), dests, /*is_dest_merge*/ false);
    _fragment_context->prepare_pass_through_chunk_buffer();
    DeferOp cleanup([&] { _fragment_context->destroy_pass_through_chunk_buffer(); });

    auto factory = std::make_shared<ExchangeSinkOperatorFactory>(
            0, 0, sink_buffer, TPartitionType::ADAPTIVE_HASH_PARTITIONED, dests,
            /*is_pipeline_level_shuffle*/ false, /*num_shuffles_per_channel*/ 1,
            /*sender_id*/ 0, /*dest_node_id*/ 0, partition_exprs,
            /*enable_exchange_pass_through*/ false, /*enable_exchange_perf*/ false, _fragment_context.get(),
            /*output_columns*/ std::vector<int32_t>(), /*bucket_properties*/ std::vector<TBucketProperty>());
    factory->set_runtime_state(_runtime_state.get());
    ASSERT_OK(factory->prepare(_runtime_state.get()));

    auto op0 = factory->create(2, 0);
    auto op1 = factory->create(2, 1);
    ASSERT_OK(op0->prepare(_runtime_state.get()));
    ASSERT_OK(op1->prepare(_runtime_state.get()));
    ASSERT_OK(op0->prepare_local_state(_runtime_state.get()));
    ASSERT_OK(op1->prepare_local_state(_runtime_state.get()));

    auto* sink0 = down_cast<ExchangeSinkOperator*>(op0.get());
    auto* sink1 = down_cast<ExchangeSinkOperator*>(op1.get());
    ASSERT_NE(sink0->_skew_shuffler, nullptr);
    ASSERT_NE(sink1->_skew_shuffler, nullptr);
    // Both drivers on the same BE must share the exact same rebalancer instance.
    EXPECT_EQ(sink0->_skew_shuffler->shared_rebalancer().get(), sink1->_skew_shuffler->shared_rebalancer().get());
    auto hash_fn = sink0->unique_metrics()->get_info_string("HashFunction");
    ASSERT_TRUE(hash_fn.has_value());
    EXPECT_EQ(*hash_fn, "crc32");
    auto bp_info = sink0->unique_metrics()->get_info_string("SkewRebalanceBackpressure");
    ASSERT_TRUE(bp_info.has_value());
    EXPECT_EQ(*bp_info, "No");

    auto make_hot_chunk = [](int num_rows) {
        auto chunk = std::make_shared<Chunk>();
        std::vector<int32_t> part_vals(num_rows, 42);
        auto part_col = ColumnTestHelper::build_column<int32_t>(part_vals);
        auto payload_col = BinaryColumn::create();
        std::string payload(64, 'x');
        for (int i = 0; i < num_rows; ++i) {
            payload_col->append(Slice(payload));
        }
        chunk->append_column(std::move(part_col), 0);
        chunk->append_column(std::move(payload_col), 1);
        return chunk;
    };

    // Push chunks through both drivers; each chunk is ~2 KB so combined bytes cross the 2048 B threshold.
    ASSERT_OK(op0->push_chunk(_runtime_state.get(), make_hot_chunk(32)));
    ASSERT_OK(op1->push_chunk(_runtime_state.get(), make_hot_chunk(32)));
    ASSERT_OK(op0->push_chunk(_runtime_state.get(), make_hot_chunk(32)));
    ASSERT_OK(op1->push_chunk(_runtime_state.get(), make_hot_chunk(32)));

    // Verify rows for the hot partition were actually routed across both channels.
    size_t ch0_rows = sink0->num_buffered_shuffle_rows_for_channel_for_testing(0) +
                      sink1->num_buffered_shuffle_rows_for_channel_for_testing(0);
    size_t ch1_rows = sink0->num_buffered_shuffle_rows_for_channel_for_testing(1) +
                      sink1->num_buffered_shuffle_rows_for_channel_for_testing(1);
    EXPECT_GT(ch0_rows, 0);
    EXPECT_GT(ch1_rows, 0);
    EXPECT_EQ(ch0_rows + ch1_rows, 128);

    // Live profile reporting via update_metrics() before close() must publish shared counters on driver 0 only.
    op1->update_metrics(_runtime_state.get());
    op0->update_metrics(_runtime_state.get());
    auto verify_rebalance_counters = [&]() {
        auto* pass_counter = sink0->unique_metrics()->get_counter("SkewRebalancePassCount");
        auto* spread_counter = sink0->unique_metrics()->get_counter("SkewRebalanceSpreadEvents");
        auto* max_tasks_counter = sink0->unique_metrics()->get_counter("SkewRebalanceMaxAssignedTasks");
        auto* spread_parts_counter = sink0->unique_metrics()->get_counter("SkewRebalanceSpreadPartitionCount");
        auto* bytes_counter = sink0->unique_metrics()->get_counter("SkewRebalanceDataProcessed");

        ASSERT_NE(pass_counter, nullptr);
        ASSERT_NE(spread_counter, nullptr);
        ASSERT_NE(max_tasks_counter, nullptr);
        ASSERT_NE(spread_parts_counter, nullptr);
        ASSERT_NE(bytes_counter, nullptr);

        EXPECT_GE(pass_counter->value(), 1);
        EXPECT_EQ(spread_counter->value(), 1);
        EXPECT_EQ(max_tasks_counter->value(), 2);
        EXPECT_EQ(spread_parts_counter->value(), 1);
        EXPECT_GT(bytes_counter->value(), 4096);
        // Driver 1 should not duplicate the shared counters.
        EXPECT_EQ(sink1->unique_metrics()->get_counter("SkewRebalancePassCount"), nullptr);
    };
    verify_rebalance_counters();

    // Driver 1 closes first, then driver 0 closes and publishes the shared profile counters.
    op1->close(_runtime_state.get());
    op0->close(_runtime_state.get());
    factory->close(_runtime_state.get());

    verify_rebalance_counters();
}

TEST_F(ExchangeSinkOperatorTest, connector_sink_skew_hash_single_destination_skips_rebalancer) {
    ObjectPool pool;
    TExprNode node;
    node.node_type = TExprNodeType::SLOT_REF;
    node.type = gen_type_desc(TPrimitiveType::INT);
    node.num_children = 0;
    TSlotRef slot_ref;
    slot_ref.slot_id = 0;
    slot_ref.tuple_id = 0;
    node.__set_slot_ref(slot_ref);
    node.is_nullable = false;
    TExpr t_expr;
    t_expr.nodes.emplace_back(node);
    std::vector<ExprContext*> partition_exprs;
    ASSERT_OK(ExprFactory::create_expr_trees(&pool, {t_expr}, &partition_exprs, nullptr));

    std::vector<TPlanFragmentDestination> dests(1, _destination);
    dests[0].fragment_instance_id.__set_lo(2001);
    auto sink_buffer = std::make_shared<SinkBuffer>(_fragment_context.get(), dests, /*is_dest_merge*/ false);
    _fragment_context->prepare_pass_through_chunk_buffer();
    DeferOp cleanup([&] { _fragment_context->destroy_pass_through_chunk_buffer(); });

    auto factory = std::make_shared<ExchangeSinkOperatorFactory>(
            0, 0, sink_buffer, TPartitionType::ADAPTIVE_HASH_PARTITIONED, dests,
            /*is_pipeline_level_shuffle*/ false, /*num_shuffles_per_channel*/ 1,
            /*sender_id*/ 0, /*dest_node_id*/ 0, partition_exprs,
            /*enable_exchange_pass_through*/ false, /*enable_exchange_perf*/ true, _fragment_context.get(),
            /*output_columns*/ std::vector<int32_t>(), /*bucket_properties*/ std::vector<TBucketProperty>());
    factory->set_runtime_state(_runtime_state.get());
    ASSERT_OK(factory->prepare(_runtime_state.get()));

    auto op = factory->create(1, 0);
    ASSERT_OK(op->prepare(_runtime_state.get()));
    ASSERT_OK(op->prepare_local_state(_runtime_state.get()));

    auto* sink = down_cast<ExchangeSinkOperator*>(op.get());
    EXPECT_EQ(sink->_skew_shuffler, nullptr);

    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ColumnTestHelper::build_column<int32_t>({1, 2, 3, 4}), 0);
    ASSERT_OK(op->push_chunk(_runtime_state.get(), chunk));

    op->update_metrics(_runtime_state.get());
    EXPECT_EQ(sink->unique_metrics()->get_counter("SkewRebalancePassCount"), nullptr);

    op->close(_runtime_state.get());
    factory->close(_runtime_state.get());
    EXPECT_EQ(sink->unique_metrics()->get_counter("SkewRebalancePassCount"), nullptr);
}

TEST_F(ExchangeSinkOperatorTest, connector_sink_skew_hash_early_driver0_close_preserves_tail_metrics) {
    int64_t prev_min_data = config::connector_sink_skew_rebalance_min_data_processed;
    int64_t prev_min_part = config::connector_sink_skew_rebalance_min_partition_data_processed;
    bool prev_bp = _runtime_state->query_options().__isset.enable_connector_sink_skew_rebalance_backpressure
                           ? _runtime_state->query_options().enable_connector_sink_skew_rebalance_backpressure
                           : true;
    DeferOp restore_cfg([&] {
        config::connector_sink_skew_rebalance_min_data_processed = prev_min_data;
        config::connector_sink_skew_rebalance_min_partition_data_processed = prev_min_part;
        _runtime_state->_query_options.__set_enable_connector_sink_skew_rebalance_backpressure(prev_bp);
    });
    // local_flush_bytes = 8192 / 16 = 512 B.
    config::connector_sink_skew_rebalance_min_data_processed = 8192;
    config::connector_sink_skew_rebalance_min_partition_data_processed = 4096;
    _runtime_state->_query_options.__set_enable_connector_sink_skew_rebalance_backpressure(false);

    ObjectPool pool;
    TExprNode node;
    node.node_type = TExprNodeType::SLOT_REF;
    node.type = gen_type_desc(TPrimitiveType::INT);
    node.num_children = 0;
    TSlotRef slot_ref;
    slot_ref.slot_id = 0;
    slot_ref.tuple_id = 0;
    node.__set_slot_ref(slot_ref);
    node.is_nullable = false;
    TExpr t_expr;
    t_expr.nodes.emplace_back(node);
    std::vector<ExprContext*> partition_exprs;
    ASSERT_OK(ExprFactory::create_expr_trees(&pool, {t_expr}, &partition_exprs, nullptr));

    std::vector<TPlanFragmentDestination> dests(2, _destination);
    dests[0].fragment_instance_id.__set_lo(3001);
    dests[1].fragment_instance_id.__set_lo(3002);
    auto sink_buffer = std::make_shared<SinkBuffer>(_fragment_context.get(), dests, /*is_dest_merge*/ false);
    _fragment_context->prepare_pass_through_chunk_buffer();
    DeferOp cleanup([&] { _fragment_context->destroy_pass_through_chunk_buffer(); });

    auto factory = std::make_shared<ExchangeSinkOperatorFactory>(
            0, 0, sink_buffer, TPartitionType::ADAPTIVE_HASH_PARTITIONED, dests,
            /*is_pipeline_level_shuffle*/ false, /*num_shuffles_per_channel*/ 1,
            /*sender_id*/ 0, /*dest_node_id*/ 0, partition_exprs,
            /*enable_exchange_pass_through*/ false, /*enable_exchange_perf*/ false, _fragment_context.get(),
            /*output_columns*/ std::vector<int32_t>(), /*bucket_properties*/ std::vector<TBucketProperty>());
    factory->set_runtime_state(_runtime_state.get());
    ASSERT_OK(factory->prepare(_runtime_state.get()));

    auto op0 = factory->create(2, 0);
    auto op1 = factory->create(2, 1);
    ASSERT_OK(op0->prepare(_runtime_state.get()));
    ASSERT_OK(op1->prepare(_runtime_state.get()));
    ASSERT_OK(op0->prepare_local_state(_runtime_state.get()));
    ASSERT_OK(op1->prepare_local_state(_runtime_state.get()));

    auto* sink0 = down_cast<ExchangeSinkOperator*>(op0.get());
    auto* sink1 = down_cast<ExchangeSinkOperator*>(op1.get());

    auto make_hot_chunk = [](int num_rows, size_t payload_len) {
        auto chunk = std::make_shared<Chunk>();
        std::vector<int32_t> part_vals(num_rows, 42);
        auto part_col = ColumnTestHelper::build_column<int32_t>(part_vals);
        auto payload_col = BinaryColumn::create();
        std::string payload(payload_len, 'x');
        for (int i = 0; i < num_rows; ++i) {
            payload_col->append(Slice(payload));
        }
        chunk->append_column(std::move(part_col), 0);
        chunk->append_column(std::move(payload_col), 1);
        return chunk;
    };

    // Driver 0 pushes a small chunk (below 8192 B global gate) and closes BEFORE driver 1 finishes.
    auto c0 = make_hot_chunk(32, 64);
    int64_t expected_bytes = static_cast<int64_t>(c0->bytes_usage());
    ASSERT_OK(op0->push_chunk(_runtime_state.get(), c0));
    op0->update_metrics(_runtime_state.get());
    op0->close(_runtime_state.get());

    // After driver 0 closes early, no spread has happened yet.
    ASSERT_NE(sink0->unique_metrics()->get_counter("SkewRebalanceSpreadEvents"), nullptr);
    EXPECT_EQ(sink0->unique_metrics()->get_counter("SkewRebalanceSpreadEvents")->value(), 0);

    // Driver 1 now pushes enough data to cross the 8192 B threshold, plus a sub-512 B tail chunk
    // that stays buffered locally inside driver 1's shuffler until close() flushes it.
    auto c1 = make_hot_chunk(64, 128);
    auto c_tail = make_hot_chunk(2, 8);
    ASSERT_LT(static_cast<int64_t>(c_tail->bytes_usage()), sink1->_skew_shuffler->local_flush_bytes());
    expected_bytes += static_cast<int64_t>(c1->bytes_usage()) + static_cast<int64_t>(c_tail->bytes_usage());

    ASSERT_OK(op1->push_chunk(_runtime_state.get(), c1));
    ASSERT_OK(op1->push_chunk(_runtime_state.get(), c_tail));

    // Even before driver 1 closes, update_metrics() on driver 1 refreshes the shared target profile.
    op1->update_metrics(_runtime_state.get());
    EXPECT_EQ(sink0->unique_metrics()->get_counter("SkewRebalanceSpreadEvents")->value(), 1);
    EXPECT_EQ(sink1->unique_metrics()->get_counter("SkewRebalancePassCount"), nullptr);

    // Driver 1 is the last sinker to close: flushes the sub-threshold tail and publishes final metrics.
    op1->close(_runtime_state.get());
    factory->close(_runtime_state.get());

    EXPECT_GE(sink0->unique_metrics()->get_counter("SkewRebalancePassCount")->value(), 1);
    EXPECT_EQ(sink0->unique_metrics()->get_counter("SkewRebalanceSpreadEvents")->value(), 1);
    EXPECT_EQ(sink0->unique_metrics()->get_counter("SkewRebalanceMaxAssignedTasks")->value(), 2);
    EXPECT_EQ(sink0->unique_metrics()->get_counter("SkewRebalanceSpreadPartitionCount")->value(), 1);
    EXPECT_EQ(sink0->unique_metrics()->get_counter("SkewRebalanceDataProcessed")->value(), expected_bytes);
    // Driver 1's own unique_metrics must stay clean to avoid double-counting in merge_isomorphic_profiles.
    EXPECT_EQ(sink1->unique_metrics()->get_counter("SkewRebalancePassCount"), nullptr);
}

TEST_F(ExchangeSinkOperatorTest, connector_sink_skew_hash_backpressure_gate_and_early_trigger) {
    int64_t prev_min_data = config::connector_sink_skew_rebalance_min_data_processed;
    int64_t prev_min_part = config::connector_sink_skew_rebalance_min_partition_data_processed;
    int64_t prev_bp_ms = config::connector_sink_skew_rebalance_backpressure_ms;
    bool prev_bp = _runtime_state->query_options().__isset.enable_connector_sink_skew_rebalance_backpressure
                           ? _runtime_state->query_options().enable_connector_sink_skew_rebalance_backpressure
                           : true;
    DeferOp restore_cfg([&] {
        config::connector_sink_skew_rebalance_min_data_processed = prev_min_data;
        config::connector_sink_skew_rebalance_min_partition_data_processed = prev_min_part;
        config::connector_sink_skew_rebalance_backpressure_ms = prev_bp_ms;
        _runtime_state->_query_options.__set_enable_connector_sink_skew_rebalance_backpressure(prev_bp);
    });
    config::connector_sink_skew_rebalance_min_data_processed = 16384;
    config::connector_sink_skew_rebalance_min_partition_data_processed = 2048;
    config::connector_sink_skew_rebalance_backpressure_ms = 10;
    _runtime_state->_query_options.__set_enable_connector_sink_skew_rebalance_backpressure(true);

    ObjectPool pool;
    TExprNode node;
    node.node_type = TExprNodeType::SLOT_REF;
    node.type = gen_type_desc(TPrimitiveType::INT);
    node.num_children = 0;
    TSlotRef slot_ref;
    slot_ref.slot_id = 0;
    slot_ref.tuple_id = 0;
    node.__set_slot_ref(slot_ref);
    node.is_nullable = false;
    TExpr t_expr;
    t_expr.nodes.emplace_back(node);
    std::vector<ExprContext*> partition_exprs;
    ASSERT_OK(ExprFactory::create_expr_trees(&pool, {t_expr}, &partition_exprs, nullptr));

    std::vector<TPlanFragmentDestination> dests(2, _destination);
    dests[0].fragment_instance_id.__set_lo(4001);
    dests[1].fragment_instance_id.__set_lo(4002);
    auto sink_buffer = std::make_shared<SinkBuffer>(_fragment_context.get(), dests, /*is_dest_merge*/ false);
    _fragment_context->prepare_pass_through_chunk_buffer();
    DeferOp cleanup([&] { _fragment_context->destroy_pass_through_chunk_buffer(); });

    auto factory = std::make_shared<ExchangeSinkOperatorFactory>(
            0, 0, sink_buffer, TPartitionType::ADAPTIVE_HASH_PARTITIONED, dests,
            /*is_pipeline_level_shuffle*/ false, /*num_shuffles_per_channel*/ 1,
            /*sender_id*/ 0, /*dest_node_id*/ 0, partition_exprs,
            /*enable_exchange_pass_through*/ false, /*enable_exchange_perf*/ false, _fragment_context.get(),
            /*output_columns*/ std::vector<int32_t>(), /*bucket_properties*/ std::vector<TBucketProperty>());
    factory->set_runtime_state(_runtime_state.get());
    ASSERT_OK(factory->prepare(_runtime_state.get()));

    auto op0 = factory->create(1, 0);
    ASSERT_OK(op0->prepare(_runtime_state.get()));
    ASSERT_OK(op0->prepare_local_state(_runtime_state.get()));
    auto* sink0 = down_cast<ExchangeSinkOperator*>(op0.get());

    auto bp_info = sink0->unique_metrics()->get_info_string("SkewRebalanceBackpressure");
    ASSERT_TRUE(bp_info.has_value());
    EXPECT_EQ(*bp_info, "Yes");

    auto make_hot_chunk = [](int num_rows, size_t payload_len) {
        auto chunk = std::make_shared<Chunk>();
        std::vector<int32_t> part_vals(num_rows, 42);
        auto part_col = ColumnTestHelper::build_column<int32_t>(part_vals);
        auto payload_col = BinaryColumn::create();
        std::string payload(payload_len, 'x');
        for (int i = 0; i < num_rows; ++i) {
            payload_col->append(Slice(payload));
        }
        chunk->append_column(std::move(part_col), 0);
        chunk->append_column(std::move(payload_col), 1);
        return chunk;
    };

    // 1) Push 4 KB (< 16 KB global gate, > 2 KB per-partition floor) with NO SinkBuffer congestion:
    // neither normal trigger nor early trigger fires; all rows go to initial single channel.
    ASSERT_OK(op0->push_chunk(_runtime_state.get(), make_hot_chunk(64, 64)));
    EXPECT_EQ(sink_buffer->dest_queue_congested_duration_ns(4001), 0);
    EXPECT_FALSE(sink_buffer->has_congested_dest_queue(10'000'000L));
    size_t ch0_before = sink0->num_buffered_shuffle_rows_for_channel_for_testing(0);
    size_t ch1_before = sink0->num_buffered_shuffle_rows_for_channel_for_testing(1);
    EXPECT_TRUE((ch0_before == 64 && ch1_before == 0) || (ch0_before == 0 && ch1_before == 64));
    const int64_t hot_dest_lo = ch0_before > 0 ? 4001 : 4002;

    // 2) Simulate sustained congestion (> 10 ms) on the hot destination in SinkBuffer.
    const int64_t past_ns = MonotonicNanos() - 50'000'000L; // 50 ms ago
    sink_buffer->_sink_ctxs[hot_dest_lo]->congested_since_ns.store(past_ns, std::memory_order_release);
    EXPECT_GE(sink_buffer->dest_queue_congested_duration_ns(hot_dest_lo), 50'000'000L);
    EXPECT_TRUE(sink_buffer->has_congested_dest_queue(10'000'000L));

    // Push a tiny sub-flush chunk: sustained backpressure triggers an early rebalance pass below 16 KB,
    // spreading the hot partition to the other (uncongested) destination immediately.
    ASSERT_OK(op0->push_chunk(_runtime_state.get(), make_hot_chunk(4, 16)));
    EXPECT_EQ(sink0->_skew_shuffler->shared_rebalancer()->metrics().backpressure_early_trigger_count, 1);
    EXPECT_EQ(sink0->_skew_shuffler->shared_rebalancer()->metrics().spread_events_count, 1);

    // Subsequent chunks now route across both channels.
    ASSERT_OK(op0->push_chunk(_runtime_state.get(), make_hot_chunk(16, 16)));
    ASSERT_OK(op0->push_chunk(_runtime_state.get(), make_hot_chunk(16, 16)));
    EXPECT_GT(sink0->num_buffered_shuffle_rows_for_channel_for_testing(0), 0U);
    EXPECT_GT(sink0->num_buffered_shuffle_rows_for_channel_for_testing(1), 0U);

    op0->close(_runtime_state.get());
    factory->close(_runtime_state.get());
}

} // namespace starrocks::pipeline
