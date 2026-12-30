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

#include <gtest/gtest.h>

#include <memory>
#include <numeric>
#include <thread>

#include "base/testutil/assert.h"
#include "base/testutil/sync_point.h"
#include "base/utility/defer_op.h"
#include "column/chunk.h"
#include "column/column_helper.h"
#include "column/const_column.h"
#include "common/config_exec_flow_fwd.h"
#include "exec/chunk_buffer_memory_manager.h"
#include "exec/exec_env.h"
#include "exec/pipeline/exchange/local_exchange.h"
#include "exec/pipeline/exchange/local_exchange_source_operator.h"
#include "exec/pipeline/query_context.h"
#include "exec_primitive/pipeline/primitives/pipeline_observer.h"
#include "gutil/casts.h"
#include "testutil/column_test_helper.h"
#include "types/logical_type.h"
#include "types/type_descriptor.h"

namespace starrocks::pipeline {

class LocalExchangeMemoryTest : public ::testing::Test {
public:
    void SetUp() override {
        _exec_env = ExecEnv::GetInstance();

        _query_context = std::make_shared<QueryContext>();
        _query_context->set_query_execution_services(&_exec_env->query_execution_services());
        _query_context->init_mem_tracker(-1, RuntimeEnv::GetInstance()->process_mem_tracker());

        TQueryOptions query_options;
        query_options.batch_size = 4096;
        TQueryGlobals query_globals;
        _runtime_state = std::make_shared<RuntimeState>(_fragment_id, query_options, query_globals,
                                                        &_exec_env->query_execution_services(), _exec_env);
        _query_context->attach_to_runtime_state(_runtime_state.get());
        _runtime_state->init_instance_mem_tracker();

        _memory_manager = std::make_shared<ChunkBufferMemoryManager>(_dop, 1024 * 1024);
        _source_op_factory = std::make_unique<LocalExchangeSourceOperatorFactory>(0, 1, _memory_manager);
        _source_op_factory->set_runtime_state(_runtime_state.get());
        for (size_t i = 0; i < _dop; i++) {
            _sources.emplace_back(_source_op_factory->create(_dop, i));
        }
        // Wire up an exchanger so pull_chunk / set_finished have a valid factory exchanger.
        _exchanger = std::make_unique<PassthroughExchanger>(_memory_manager, _source_op_factory.get());
    }

protected:
    LocalExchangeSourceOperator* _source(size_t i) {
        return down_cast<LocalExchangeSourceOperator*>(_sources[i].get());
    }

    static ChunkPtr _make_int_chunk(size_t num_rows) {
        auto chunk = std::make_shared<Chunk>();
        auto col = ColumnHelper::create_column(TYPE_INT_DESC, false);
        for (size_t i = 0; i < num_rows; i++) {
            col->append_datum(Datum(static_cast<int32_t>(i)));
        }
        chunk->append_column(std::move(col), 1);
        return chunk;
    }

    std::shared_ptr<ChunkBufferMemoryManager> _memory_manager;
    std::unique_ptr<LocalExchangeSourceOperatorFactory> _source_op_factory;
    std::unique_ptr<PassthroughExchanger> _exchanger;
    TUniqueId _fragment_id;
    ExecEnv* _exec_env;
    std::shared_ptr<QueryContext> _query_context;
    std::shared_ptr<RuntimeState> _runtime_state;
    std::vector<OperatorPtr> _sources;
    size_t _dop = 3;
};

// ChunkBufferMemoryEntry should add memory/rows to the manager on construction and
// refund them exactly once on destruction.
TEST_F(LocalExchangeMemoryTest, chunk_buffer_memory_entry_raii) {
    constexpr size_t kMemory = 1024;
    constexpr size_t kRows = 32;
    EXPECT_EQ(0, _memory_manager->get_memory_usage());
    {
        auto entry = std::make_shared<ChunkBufferMemoryEntry>(_memory_manager.get(), kMemory, kRows);
        EXPECT_EQ(kMemory, _memory_manager->get_memory_usage());
        EXPECT_EQ(kMemory, entry->memory_usage());
        EXPECT_EQ(kRows, entry->num_rows());

        // A second shared_ptr to the same entry must NOT double-account.
        auto alias = entry;
        EXPECT_EQ(kMemory, _memory_manager->get_memory_usage());
    }
    EXPECT_EQ(0, _memory_manager->get_memory_usage());
}

// Passthrough: a chunk added to the queue accounts its memory once, and pulling it
// refunds the manager.
TEST_F(LocalExchangeMemoryTest, passthrough_add_pull_accounting) {
    auto chunk = _make_int_chunk(100);
    const size_t mem = chunk->memory_usage();
    const size_t rows = chunk->num_rows();
    ASSERT_GT(mem, 0);

    EXPECT_EQ(0, _memory_manager->get_memory_usage());
    _source(0)->add_chunk(chunk);
    EXPECT_EQ(mem, _memory_manager->get_memory_usage());

    auto pulled = _source(0)->pull_chunk(_runtime_state.get());
    ASSERT_OK(pulled);
    ASSERT_TRUE(pulled.value() != nullptr);
    EXPECT_EQ(rows, pulled.value()->num_rows());
    EXPECT_EQ(0, _memory_manager->get_memory_usage());
}

// Each way to buffer a chunk reports the first one, once, and a finished source buffers nothing.
TEST_F(LocalExchangeMemoryTest, first_buffered_chunk_reported_once) {
    std::vector<int> num_calls(_dop, 0);
    for (size_t i = 0; i < _dop; i++) {
        _source(i)->set_first_chunk_buffered_callback([&num_calls, i] { ++num_calls[i]; });
    }
    EXPECT_EQ((std::vector<int>{0, 0, 0}), num_calls);

    auto indexes = std::make_shared<std::vector<uint32_t>>(std::vector<uint32_t>{0, 1, 2, 3});
    for (int round = 0; round < 2; round++) {
        _source(0)->add_chunk(_make_int_chunk(4));

        auto chunk = _make_int_chunk(4);
        auto entry = std::make_shared<ChunkBufferMemoryEntry>(_memory_manager.get(), chunk->memory_usage(), 4);
        ASSERT_OK(_source(1)->add_chunk(chunk, indexes, 0, 4, entry));

        ASSERT_OK(_source(2)->add_chunk({std::string("key")}, {}, _make_int_chunk(4)->clone_unique()));
        EXPECT_EQ((std::vector<int>{1, 1, 1}), num_calls);
    }

    auto finished = _source_op_factory->create(_dop, 0);
    auto* finished_source = down_cast<LocalExchangeSourceOperator*>(finished.get());
    finished_source->set_first_chunk_buffered_callback([&num_calls] { ++num_calls[0]; });
    ASSERT_OK(finished_source->set_finishing(_runtime_state.get()));
    finished_source->add_chunk(_make_int_chunk(4));
    EXPECT_EQ(1, num_calls[0]);
}

// Partition shuffle fan-out: a chunk shared across N source shards must add its memory
// to the manager exactly once, not N times.
TEST_F(LocalExchangeMemoryTest, partition_fanout_accounts_chunk_once) {
    auto chunk = _make_int_chunk(_dop * 4);
    const size_t mem = chunk->memory_usage();
    const size_t rows = chunk->num_rows();
    ASSERT_GT(mem, 0);

    EXPECT_EQ(0, _memory_manager->get_memory_usage());
    auto entry = std::make_shared<ChunkBufferMemoryEntry>(_memory_manager.get(), mem, rows);
    EXPECT_EQ(mem, _memory_manager->get_memory_usage());

    auto indexes = std::make_shared<std::vector<uint32_t>>(rows);
    std::iota(indexes->begin(), indexes->end(), 0);

    const size_t per_shard = rows / _dop;
    for (size_t i = 0; i < _dop; ++i) {
        ASSERT_OK(_source(i)->add_chunk(chunk, indexes, i * per_shard, per_shard, entry));
        // Memory must remain at exactly the chunk's memory regardless of how many
        // shards have been enqueued.
        EXPECT_EQ(mem, _memory_manager->get_memory_usage());
    }

    // Drop the local reference; sources still hold the entry, so the record stays.
    entry.reset();
    EXPECT_EQ(mem, _memory_manager->get_memory_usage());
}

// The manager record for a fanned-out chunk must persist until the LAST source shard
// is consumed; pulling from earlier sources should not refund anything.
TEST_F(LocalExchangeMemoryTest, partition_memory_released_on_last_pull) {
    auto chunk = _make_int_chunk(_dop * 4);
    const size_t mem = chunk->memory_usage();
    const size_t rows = chunk->num_rows();
    ASSERT_GT(mem, 0);

    auto entry = std::make_shared<ChunkBufferMemoryEntry>(_memory_manager.get(), mem, rows);
    auto indexes = std::make_shared<std::vector<uint32_t>>(rows);
    std::iota(indexes->begin(), indexes->end(), 0);

    const size_t per_shard = rows / _dop;
    for (size_t i = 0; i < _dop; ++i) {
        ASSERT_OK(_source(i)->add_chunk(chunk, indexes, i * per_shard, per_shard, entry));
    }
    entry.reset();
    EXPECT_EQ(mem, _memory_manager->get_memory_usage());

    // Pull from every source except the last; memory must still be charged because
    // the final source still holds a reference to the shared entry.
    for (size_t i = 0; i + 1 < _dop; ++i) {
        auto pulled = _source(i)->pull_chunk(_runtime_state.get());
        ASSERT_OK(pulled);
        ASSERT_TRUE(pulled.value() != nullptr);
        EXPECT_EQ(per_shard, pulled.value()->num_rows());
        EXPECT_EQ(mem, _memory_manager->get_memory_usage());
    }

    // Pulling from the last source releases the entry and refunds memory.
    auto pulled = _source(_dop - 1)->pull_chunk(_runtime_state.get());
    ASSERT_OK(pulled);
    ASSERT_TRUE(pulled.value() != nullptr);
    EXPECT_EQ(0, _memory_manager->get_memory_usage());
}

// Two distinct fanned-out chunks should be accounted independently — each should add
// its own memory exactly once and be refunded only when fully consumed.
TEST_F(LocalExchangeMemoryTest, multiple_partition_chunks_independent) {
    auto chunk_a = _make_int_chunk(_dop * 4);
    auto chunk_b = _make_int_chunk(_dop * 4);
    const size_t mem_a = chunk_a->memory_usage();
    const size_t mem_b = chunk_b->memory_usage();
    ASSERT_GT(mem_a, 0);
    ASSERT_GT(mem_b, 0);

    auto entry_a = std::make_shared<ChunkBufferMemoryEntry>(_memory_manager.get(), mem_a, chunk_a->num_rows());
    auto entry_b = std::make_shared<ChunkBufferMemoryEntry>(_memory_manager.get(), mem_b, chunk_b->num_rows());

    auto indexes_a = std::make_shared<std::vector<uint32_t>>(chunk_a->num_rows());
    auto indexes_b = std::make_shared<std::vector<uint32_t>>(chunk_b->num_rows());
    std::iota(indexes_a->begin(), indexes_a->end(), 0);
    std::iota(indexes_b->begin(), indexes_b->end(), 0);

    const size_t per_shard = chunk_a->num_rows() / _dop;
    for (size_t i = 0; i < _dop; ++i) {
        ASSERT_OK(_source(i)->add_chunk(chunk_a, indexes_a, i * per_shard, per_shard, entry_a));
        ASSERT_OK(_source(i)->add_chunk(chunk_b, indexes_b, i * per_shard, per_shard, entry_b));
    }
    entry_a.reset();
    entry_b.reset();
    EXPECT_EQ(mem_a + mem_b, _memory_manager->get_memory_usage());

    // Each pull merges all enqueued shards for that source up to chunk_size, so a
    // single pull releases this source's contribution to BOTH entries.
    for (size_t i = 0; i + 1 < _dop; ++i) {
        auto pulled = _source(i)->pull_chunk(_runtime_state.get());
        ASSERT_OK(pulled);
        EXPECT_EQ(mem_a + mem_b, _memory_manager->get_memory_usage());
    }
    auto pulled = _source(_dop - 1)->pull_chunk(_runtime_state.get());
    ASSERT_OK(pulled);
    EXPECT_EQ(0, _memory_manager->get_memory_usage());
}

// set_finished must refund every byte/row buffered across passthrough, partition, and
// key-partition queues.
TEST_F(LocalExchangeMemoryTest, set_finished_refunds_all_queues) {
    auto chunk_pass = _make_int_chunk(50);
    auto chunk_part = _make_int_chunk(_dop * 4);

    _source(0)->add_chunk(chunk_pass);

    auto entry = std::make_shared<ChunkBufferMemoryEntry>(_memory_manager.get(), chunk_part->memory_usage(),
                                                          chunk_part->num_rows());
    auto indexes = std::make_shared<std::vector<uint32_t>>(chunk_part->num_rows());
    std::iota(indexes->begin(), indexes->end(), 0);
    const size_t per_shard = chunk_part->num_rows() / _dop;
    for (size_t i = 0; i < _dop; ++i) {
        ASSERT_OK(_source(i)->add_chunk(chunk_part, indexes, i * per_shard, per_shard, entry));
    }
    entry.reset();

    EXPECT_GT(_memory_manager->get_memory_usage(), 0);

    for (auto& source : _sources) {
        ASSERT_OK(source->set_finished(_runtime_state.get()));
    }
    EXPECT_EQ(0, _memory_manager->get_memory_usage());
}

// Regression: a chunk built from const columns has tiny pre-unpack memory_usage
// (O(1) per column) but is materialized to O(num_rows) by Partitioner::send_chunk
// before being buffered. The memory manager must record the post-unpack footprint,
// otherwise back-pressure under-counts buffered memory by orders of magnitude.
TEST_F(LocalExchangeMemoryTest, const_column_accounted_after_unpack) {
    constexpr size_t kNumRows = 4096;

    // Chunk with a single const-INT column over kNumRows virtual rows.
    auto inner = ColumnHelper::create_column(TYPE_INT_DESC, false);
    inner->append_datum(Datum(static_cast<int32_t>(42)));
    auto chunk = std::make_shared<Chunk>();
    chunk->append_column(ConstColumn::create(std::move(inner), kNumRows), 1);
    ASSERT_EQ(kNumRows, chunk->num_rows());

    const size_t pre_unpack_mem = chunk->memory_usage();

    // Partition + send a copy of the chunk. RandomPartitioner needs no expr context.
    auto partitioner = std::make_unique<RandomPartitioner>(_source_op_factory.get());
    auto partition_row_indexes = std::make_shared<std::vector<uint32_t>>(kNumRows);
    ASSERT_OK(partitioner->partition_chunk(chunk, _dop, *partition_row_indexes));
    ASSERT_OK(partitioner->send_chunk(chunk, partition_row_indexes));

    // After send_chunk, the const column has been materialized into a regular column
    // of kNumRows datums; the per-shard buffered memory is therefore much larger than
    // what chunk->memory_usage() would have reported pre-unpack.
    const size_t post_unpack_mem = chunk->memory_usage();
    EXPECT_GT(post_unpack_mem, pre_unpack_mem) << "const-column unpack should grow chunk memory_usage";

    // The manager must record the post-unpack footprint, not the tiny pre-unpack
    // value. Equality (rather than >=) ensures we accounted exactly once.
    EXPECT_EQ(post_unpack_mem, _memory_manager->get_memory_usage());
}

// is_full() must reflect actual chunk memory, not an N-times-inflated value. With a
// chunk whose true memory fits inside the manager limit but whose Nx-inflated value
// would exceed it, single-count accounting must keep the manager not-full.
TEST_F(LocalExchangeMemoryTest, fanout_does_not_falsely_trip_is_full) {
    // per-driver limit = 1MB, dop = 3 → manager max = 3MB. Use a "claimed" chunk
    // memory of 1.5MB: real single-count = 1.5MB < 3MB (not full); a broken N=3
    // accounting would be 4.5MB ≥ 3MB (full).
    auto chunk = _make_int_chunk(_dop * 4);
    constexpr size_t kClaimedChunkMemory = 1500UL * 1024;

    auto entry =
            std::make_shared<ChunkBufferMemoryEntry>(_memory_manager.get(), kClaimedChunkMemory, chunk->num_rows());
    auto indexes = std::make_shared<std::vector<uint32_t>>(chunk->num_rows());
    std::iota(indexes->begin(), indexes->end(), 0);
    const size_t per_shard = chunk->num_rows() / _dop;
    for (size_t i = 0; i < _dop; ++i) {
        ASSERT_OK(_source(i)->add_chunk(chunk, indexes, i * per_shard, per_shard, entry));
    }
    entry.reset();

    EXPECT_EQ(kClaimedChunkMemory, _memory_manager->get_memory_usage());
    EXPECT_FALSE(_memory_manager->is_full());
}

// Early-finish on one source must release ONLY that source's contribution to a
// shared fan-out entry; the chunk's memory record must persist while at least one
// other source still holds a reference. After the remaining sources drain, memory
// drops to zero — i.e. early finish does not leak nor pile up memory.
TEST_F(LocalExchangeMemoryTest, early_finish_one_source_keeps_other_refs) {
    auto chunk = _make_int_chunk(_dop * 4);
    const size_t mem = chunk->memory_usage();
    ASSERT_GT(mem, 0);

    auto entry = std::make_shared<ChunkBufferMemoryEntry>(_memory_manager.get(), mem, chunk->num_rows());
    auto indexes = std::make_shared<std::vector<uint32_t>>(chunk->num_rows());
    std::iota(indexes->begin(), indexes->end(), 0);
    const size_t per_shard = chunk->num_rows() / _dop;
    for (size_t i = 0; i < _dop; ++i) {
        ASSERT_OK(_source(i)->add_chunk(chunk, indexes, i * per_shard, per_shard, entry));
    }
    entry.reset();
    EXPECT_EQ(mem, _memory_manager->get_memory_usage());

    // Source 0 finishes early. Its queue clears and its ref to the shared entry drops,
    // but sources 1..N-1 still hold the entry, so the chunk's memory stays accounted.
    ASSERT_OK(_source(0)->set_finished(_runtime_state.get()));
    EXPECT_EQ(mem, _memory_manager->get_memory_usage());

    // Drain the remaining sources; memory only returns to zero after the last ref drops.
    for (size_t i = 1; i + 1 < _dop; ++i) {
        auto pulled = _source(i)->pull_chunk(_runtime_state.get());
        ASSERT_OK(pulled);
        EXPECT_EQ(mem, _memory_manager->get_memory_usage());
    }
    auto pulled = _source(_dop - 1)->pull_chunk(_runtime_state.get());
    ASSERT_OK(pulled);
    EXPECT_EQ(0, _memory_manager->get_memory_usage());
}

// After one source has finished, subsequent send_chunk fan-outs must only accumulate
// references in the remaining active sources — memory still scales as 1x per chunk,
// not by the (already-dead) finished sources.
TEST_F(LocalExchangeMemoryTest, send_after_partial_finish_only_charges_active_sources) {
    // Source 0 finishes before any chunk arrives.
    ASSERT_OK(_source(0)->set_finished(_runtime_state.get()));
    EXPECT_EQ(0, _memory_manager->get_memory_usage());

    // Fan a chunk out via the partitioner. The finished source's add_chunk no-ops,
    // and add_chunk takes the entry by value, so its parameter copy is dropped on
    // return — the entry ends up held only by the active sources.
    auto chunk = _make_int_chunk(_dop * 4);
    auto partitioner = std::make_unique<RandomPartitioner>(_source_op_factory.get());
    auto partition_row_indexes = std::make_shared<std::vector<uint32_t>>(chunk->num_rows());
    ASSERT_OK(partitioner->partition_chunk(chunk, _dop, *partition_row_indexes));
    ASSERT_OK(partitioner->send_chunk(chunk, partition_row_indexes));

    const size_t mem = chunk->memory_usage();
    EXPECT_EQ(mem, _memory_manager->get_memory_usage());

    // Drain the active sources; memory drops to zero after the last one pulls.
    for (size_t i = 1; i + 1 < _dop; ++i) {
        auto pulled = _source(i)->pull_chunk(_runtime_state.get());
        ASSERT_OK(pulled);
        EXPECT_EQ(mem, _memory_manager->get_memory_usage());
    }
    auto pulled = _source(_dop - 1)->pull_chunk(_runtime_state.get());
    ASSERT_OK(pulled);
    EXPECT_EQ(0, _memory_manager->get_memory_usage());
}

// When ALL sources have already finished, send_chunk briefly registers the entry
// (constructor side-effect) but every per-source add_chunk no-ops, so the entry has
// no holders by the time send_chunk returns and the manager goes back to zero.
// Verifies that finishing all consumers does not strand chunks in the manager.
TEST_F(LocalExchangeMemoryTest, send_after_all_sources_finished_refunds_immediately) {
    for (auto& source : _sources) {
        ASSERT_OK(source->set_finished(_runtime_state.get()));
    }
    EXPECT_EQ(0, _memory_manager->get_memory_usage());

    auto chunk = _make_int_chunk(_dop * 4);
    auto partitioner = std::make_unique<RandomPartitioner>(_source_op_factory.get());
    auto partition_row_indexes = std::make_shared<std::vector<uint32_t>>(chunk->num_rows());
    ASSERT_OK(partitioner->partition_chunk(chunk, _dop, *partition_row_indexes));
    ASSERT_OK(partitioner->send_chunk(chunk, partition_row_indexes));

    EXPECT_EQ(0, _memory_manager->get_memory_usage());
}

// Records sink notifications that are issued while the local-exchange buffer is not full,
// i.e. the ones that can actually wake an OUTPUT_FULL sink driver.
class SinkWakeupObserver final : public PipelineObserver {
public:
    explicit SinkWakeupObserver(ChunkBufferMemoryManager* manager) : _manager(manager) {}
    void source_trigger() override {}
    void sink_trigger() override {
        if (!_manager->is_full()) {
            not_full_sink_count++;
        }
    }
    void cancel_trigger() override {}
    void all_trigger() override { sink_trigger(); }
    void runtime_filter_timeout_trigger() override {}
    std::string debug_string() const override { return "SinkWakeupObserver"; }

    std::atomic_int32_t not_full_sink_count{0};

private:
    ChunkBufferMemoryManager* _manager;
};

// A consumer reads prev_full=false, then a producer fills the buffer and another pull consumes the
// full-changed flag while the buffer is still full. When the consumer finally refunds its chunk the
// buffer drops below the limit, but its stale prev_full hides the transition. Sinks must still be woken.
TEST_F(LocalExchangeMemoryTest, sink_woken_when_full_transition_is_missed) {
    _runtime_state->set_enable_event_scheduler(true);
    SinkWakeupObserver observer(_memory_manager.get());
    _exchanger->attach_sink_observer(_runtime_state.get(), &observer);

    auto chunk = _make_int_chunk(100);
    const int64_t mem = chunk->memory_usage();
    _memory_manager->update_max_memory_usage(2 * mem);
    // consume the event recorded by changing the limit, so only the scenario below can set it
    _memory_manager->full_events_changed();

    _source(0)->add_chunk(_make_int_chunk(100));
    ASSERT_FALSE(_memory_manager->is_full());

    bool injected = false;
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("ChunkBufferMemoryManager::update_memory_usage::begin");
        SyncPoint::GetInstance()->DisableProcessing();
    });
    SyncPoint::GetInstance()->SetCallBack("ChunkBufferMemoryManager::update_memory_usage::begin", [&](void* arg) {
        if (injected || *static_cast<int64_t*>(arg) >= 0) {
            return;
        }
        injected = true;
        // producer pushes the buffer over the limit
        _source(1)->add_chunk(_make_int_chunk(100));
        ASSERT_TRUE(_memory_manager->is_full());
        // another pull that releases no memory (e.g. a fanned-out shard whose entry is still shared)
        // consumes the full-changed flag while the buffer is still full
        { auto notify = _exchanger->defer_notify_sink(); }
        observer.not_full_sink_count = 0;
    });

    ASSERT_OK(_source(0)->pull_chunk(_runtime_state.get()));
    ASSERT_TRUE(injected);
    ASSERT_FALSE(_memory_manager->is_full());
    EXPECT_GT(observer.not_full_sink_count, 0);
}

// All partition shards are consumed before Partitioner::send_chunk() returns, so the last reference to the
// shared memory entry is dropped on the sink thread. That refund unblocks the buffer and must wake sinks.
TEST_F(LocalExchangeMemoryTest, sink_woken_when_last_refund_happens_in_send_chunk) {
    _runtime_state->set_enable_event_scheduler(true);
    SinkWakeupObserver observer(_memory_manager.get());
    _exchanger->attach_sink_observer(_runtime_state.get(), &observer);

    auto chunk = _make_int_chunk(_dop * 4);
    _memory_manager->update_max_memory_usage(chunk->memory_usage());
    // consume the event recorded by changing the limit, so only the refund in send_chunk() can set it
    _memory_manager->full_events_changed();

    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("Partitioner::send_chunk::after_add_chunks");
        SyncPoint::GetInstance()->DisableProcessing();
    });
    SyncPoint::GetInstance()->SetCallBack("Partitioner::send_chunk::after_add_chunks", [&](void*) {
        ASSERT_TRUE(_memory_manager->is_full());
        for (size_t i = 0; i < _dop; ++i) {
            auto pulled = _source(i)->pull_chunk(_runtime_state.get());
            ASSERT_OK(pulled);
            ASSERT_TRUE(pulled.value() != nullptr);
        }
        // sink still holds the entry, so the buffer stays full
        ASSERT_TRUE(_memory_manager->is_full());
        observer.not_full_sink_count = 0;
    });

    auto partitioner = std::make_unique<RandomPartitioner>(_source_op_factory.get());
    auto partition_row_indexes = std::make_shared<std::vector<uint32_t>>(chunk->num_rows());
    ASSERT_OK(partitioner->partition_chunk(chunk, _dop, *partition_row_indexes));
    ASSERT_OK(partitioner->send_chunk(chunk, partition_row_indexes));

    EXPECT_EQ(0, _memory_manager->get_memory_usage());
    EXPECT_GT(observer.not_full_sink_count, 0);
}

// Memory and rows are updated by separate fetch_add()s, so is_full() over both counters has no consistent snapshot.
// A full -> not-full transition completed by interleaved updates must still be recorded.
TEST_F(LocalExchangeMemoryTest, full_transition_recorded_across_two_counters) {
    // memory limit 10, rows limit 10
    ChunkBufferMemoryManager manager(1, 10, 10);
    manager.update_memory_usage(11, 12);
    ASSERT_TRUE(manager.is_full());
    (void)manager.full_events_changed();

    bool injected = false;
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp defer([]() {
        SyncPoint::GetInstance()->ClearCallBack("ChunkBufferMemoryManager::update_memory_usage::between_counters");
        SyncPoint::GetInstance()->DisableProcessing();
    });
    SyncPoint::GetInstance()->SetCallBack("ChunkBufferMemoryManager::update_memory_usage::between_counters",
                                          [&](void* arg) {
                                              if (injected || *static_cast<int64_t*>(arg) >= 0) {
                                                  return;
                                              }
                                              injected = true;
                                              // runs between the outer update's memory and rows fetch_add()
                                              manager.update_memory_usage(-1, -1);
                                          });

    manager.update_memory_usage(-1, -1);
    ASSERT_TRUE(injected);
    // memory 9 < 10 and rows 10 <= 10
    ASSERT_FALSE(manager.is_full());
    EXPECT_TRUE(manager.full_events_changed());
}

// Without backpressure no full -> not-full event happens, so pulls must not broadcast to sink observers.
TEST_F(LocalExchangeMemoryTest, no_sink_notification_without_backpressure) {
    _runtime_state->set_enable_event_scheduler(true);
    SinkWakeupObserver observer(_memory_manager.get());
    _exchanger->attach_sink_observer(_runtime_state.get(), &observer);

    _source(0)->add_chunk(_make_int_chunk(100));
    _source(0)->add_chunk(_make_int_chunk(100));
    ASSERT_FALSE(_memory_manager->is_full());
    for (int i = 0; i < 2; ++i) {
        auto pulled = _source(0)->pull_chunk(_runtime_state.get());
        ASSERT_OK(pulled);
        ASSERT_TRUE(pulled.value() != nullptr);
    }
    EXPECT_EQ(0, observer.not_full_sink_count);
}

// Lowering the limit races with refunds: a sink may combine a stale counter with the new limit and park on a
// "full" state that never existed, while the refund compared against the old limit and saw no falling edge.
// Entering release-memory mode must therefore wake sinks by itself, without waiting for a later pull.
TEST_F(LocalExchangeMemoryTest, sink_woken_when_limit_is_lowered) {
    _runtime_state->set_enable_event_scheduler(true);
    SinkWakeupObserver observer(_memory_manager.get());
    _exchanger->attach_sink_observer(_runtime_state.get(), &observer);

    _source(0)->add_chunk(_make_int_chunk(100));
    ASSERT_FALSE(_memory_manager->is_full());

    _source(0)->enter_release_memory_mode();
    ASSERT_FALSE(_memory_manager->is_full());
    EXPECT_GT(observer.not_full_sink_count, 0);
}

// With scale_once, one writer takes everything up to the threshold. After that every sink driver feeds a writer of its
// own, all of them at once, although the buffer is far from half full.
TEST_F(LocalExchangeMemoryTest, connector_sink_passthrough_scales_once) {
    const int64_t saved_min_mb = config::writer_scaling_min_size_mb;
    config::writer_scaling_min_size_mb = 1;
    DeferOp restore_cfg([saved_min_mb]() { config::writer_scaling_min_size_mb = saved_min_mb; });

    constexpr size_t kDop = 4;
    constexpr size_t kThreshold = 1024 * 1024;
    auto mem_mgr = std::make_shared<ChunkBufferMemoryManager>(kDop, /*per driver*/ 1024L * 1024 * 1024);
    LocalExchangeSourceOperatorFactory source_factory(10, 1, mem_mgr);
    source_factory.set_runtime_state(_runtime_state.get());
    std::vector<OperatorPtr> sources;
    for (size_t i = 0; i < kDop; ++i) {
        sources.emplace_back(source_factory.create(kDop, i));
    }
    ConnectorSinkPassthroughExchanger exchanger(mem_mgr, &source_factory, /*scale_once=*/true);

    // Drivers 1 to 3 cross the threshold together. Driver 0 stays idle, so writer 0 only has the rows below it.
    constexpr size_t kChunksPerDriver = 100;
    constexpr size_t kRowsPerChunk = 4096;
    const size_t chunk_bytes = _make_int_chunk(kRowsPerChunk)->bytes_usage();
    const size_t chunks_below_threshold = (kThreshold + chunk_bytes - 1) / chunk_bytes;
    ASSERT_LT(chunks_below_threshold, kChunksPerDriver);
    std::vector<std::thread> threads;
    for (int driver = 1; driver < static_cast<int>(kDop); ++driver) {
        threads.emplace_back([&, driver]() {
            for (size_t i = 0; i < kChunksPerDriver; ++i) {
                auto chunk = std::make_shared<Chunk>();
                chunk->append_column(
                        ColumnTestHelper::build_column<int32_t>(std::vector<int32_t>(kRowsPerChunk, driver)), 1);
                CHECK(exchanger.accept(chunk, driver).ok());
            }
        });
    }
    for (auto& thread : threads) {
        thread.join();
    }
    ASSERT_FALSE(mem_mgr->is_half_full());

    size_t total_rows = 0;
    for (size_t i = 0; i < kDop; ++i) {
        auto* source = down_cast<LocalExchangeSourceOperator*>(sources[i].get());
        size_t rows = 0;
        while (source->has_output()) {
            ASSIGN_OR_ASSERT_FAIL(auto chunk, source->pull_chunk(_runtime_state.get()));
            rows += chunk->num_rows();
            if (i > 0) {
                ASSERT_EQ(static_cast<int32_t>(i), chunk->get_column_by_index(0)->get(0).get_int32());
                ASSERT_EQ(static_cast<int32_t>(i),
                          chunk->get_column_by_index(0)->get(chunk->num_rows() - 1).get_int32());
            }
        }
        if (i == 0) {
            EXPECT_EQ(chunks_below_threshold * kRowsPerChunk, rows);
        } else {
            EXPECT_GT(rows, 0) << "writer " << i;
        }
        total_rows += rows;
    }
    EXPECT_EQ((kDop - 1) * kChunksPerDriver * kRowsPerChunk, total_rows);
}

} // namespace starrocks::pipeline
