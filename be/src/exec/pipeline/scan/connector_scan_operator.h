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

#include "compute_env/query/connector_scan_mem_share_arbitrator.h"
#include "compute_env/workgroup/work_group_fwd.h"
#include "connector_primitive/connector.h"
#include "exec/pipeline/pipeline_builder.h"
#include "exec/pipeline/scan/balanced_chunk_buffer.h"
#include "exec/pipeline/scan/scan_operator.h"
#include "gutil/casts.h"
#include "storage/chunk_helper.h"

namespace starrocks {

class ScanNode;

namespace pipeline {

struct ConnectorScanOperatorIOTasksMemLimiter;

class ConnectorScanOperatorFactory : public ScanOperatorFactory {
public:
    using ActiveInputKey = std::pair<int32_t, int32_t>;
    using ActiveInputSet = phmap::parallel_flat_hash_set<
            ActiveInputKey, typename phmap::Hash<ActiveInputKey>, typename phmap::EqualTo<ActiveInputKey>,
            typename std::allocator<ActiveInputKey>, NUM_LOCK_SHARD_LOG, std::mutex, true>;

    ConnectorScanOperatorFactory(int32_t id, ScanNode* scan_node, RuntimeState* state, size_t dop,
                                 ChunkBufferLimiterPtr buffer_limiter);

    ~ConnectorScanOperatorFactory() override = default;

    bool support_event_scheduler() const override { return true; }

    Status do_prepare(RuntimeState* state) override;
    void do_close(RuntimeState* state) override;
    OperatorPtr do_create(int32_t dop, int32_t driver_sequence) override;
    BalancedChunkBuffer& get_chunk_buffer() { return _chunk_buffer; }
    ActiveInputSet& get_active_inputs() { return _active_inputs; }

    TPartitionType::type partition_type() const override { return TPartitionType::BUCKET_SHUFFLE_HASH_PARTITIONED; }
    const std::vector<ExprContext*>& partition_exprs() const override;
    const std::vector<TBucketProperty>& get_bucket_properties() const override;
    void set_chunk_source_mem_bytes(int64_t mem_bytes);
    void set_scan_mem_limit(int64_t scan_mem_limit);
    void set_mem_share_arb(ConnectorScanOperatorMemShareArbitrator* arb);
    void set_data_source_mem_bytes(int64_t value);
    Status mark_split_source_morsel_finished();

    void attach_shared_input(int32_t operator_seq, int32_t source_index);
    void detach_shared_input(int32_t operator_seq, int32_t source_index);
    bool active_inputs_empty_event() {
        bool val = true;
        return _active_inputs_empty.compare_exchange_strong(val, false);
    }
    // Set when the last split source morsel is reported, consumed by the operator that wakes the other drivers.
    void set_split_sources_finished_event() { _split_sources_finished = true; }
    bool split_sources_finished_event() {
        bool val = true;
        return _split_sources_finished.compare_exchange_strong(val, false);
    }

private:
    // TODO: refactor the OlapScanContext, move them into the context
    BalancedChunkBuffer _chunk_buffer;
    ActiveInputSet _active_inputs;
    std::atomic_int _num_active_inputs{};
    std::atomic_bool _active_inputs_empty{};
    std::atomic_bool _split_sources_finished{};

public:
    ConnectorScanOperatorIOTasksMemLimiter* _io_tasks_mem_limiter = nullptr;
    ConnectorScanOperatorMemShareArbitrator* _mem_share_arb = nullptr;
};

struct ConnectorScanOperatorAdaptiveProcessor;
class ConnectorScanOperator : public ScanOperator {
public:
    ConnectorScanOperator(OperatorFactory* factory, int32_t id, int32_t driver_sequence, int32_t dop,
                          ScanNode* scan_node);

    ~ConnectorScanOperator() override = default;

    Status do_prepare(RuntimeState* state) override;
    void do_close(RuntimeState* state) override;
    ChunkSourcePtr create_chunk_source(MorselPtr morsel, int32_t chunk_source_index) override;
    Status set_finishing(RuntimeState* state) override;

    connector::ConnectorType connector_type() const;

    void attach_chunk_source(int32_t source_index) override;
    void detach_chunk_source(int32_t source_index) override;
    bool has_shared_chunk_source() const override;
    BalancedChunkBuffer& get_chunk_buffer() const override {
        auto* factory = down_cast<ConnectorScanOperatorFactory*>(_factory);
        return factory->get_chunk_buffer();
    }

    int available_pickup_morsel_count() override;
    void begin_driver_process() override;
    void end_driver_process(DriverState driver_state) override;
    bool is_running_all_io_tasks() const override;

    Status append_morsels(std::vector<MorselPtr>&& morsels);
    Status mark_split_source_morsel_finished();
    ConnectorScanOperatorAdaptiveProcessor* adaptive_processor() const { return _adaptive_processor; }
    bool enable_adaptive_io_tasks() const { return _enable_adaptive_io_tasks; }

    workgroup::ScanSchedEntityType sched_entity_type() const override {
        return workgroup::ScanSchedEntityType::CONNECTOR;
    }
    std::string get_name() const override;
    bool need_notify_all() override;

    int64_t get_scan_table_id() const override;

    void wake_mem_waiters() override;
    void record_mem_admission(int64_t wait_count, int64_t wait_ns, bool over_commit) {
        COUNTER_UPDATE(_mem_wait_counter, wait_count);
        COUNTER_UPDATE(_mem_wait_timer, wait_ns);
        COUNTER_UPDATE(_mem_over_commit_counter, over_commit ? 1 : 0);
    }
    void update_peak_source_mem(int64_t bytes) { _peak_source_mem_counter->set(bytes); }

private:
    int64_t _adjust_scan_mem_limit(int64_t old_chunk_source_mem_bytes, int64_t new_chunk_source_mem_bytes);
    bool _can_reuse_chunk_source_for(Morsel& morsel) const override;
    void _record_reusable_chunk_source_event(ReusableChunkSourceEvent event) override;
    bool _is_empty_slot_for_new_morsel(int chunk_source_index) const override;
    ReusableChunkSourceLookup _take_reusable_chunk_source(RuntimeState* state, int chunk_source_index,
                                                          Morsel& morsel) override;
    void _stash_reusable_chunk_source(RuntimeState* state, int chunk_source_index,
                                      ChunkSourcePtr chunk_source) override;
    mutable ConnectorScanOperatorAdaptiveProcessor* _adaptive_processor;
    bool _enable_adaptive_io_tasks = true;
    // Only the lake prepared-physical-split path uses chunk-source reuse. Cache the flag once so the
    // per-morsel reuse hot path (slot classification lock, dynamic_cast) is skipped when it is off,
    // keeping the flag-off scan path identical to the pre-optimization behavior.
    bool _prepared_split_reuse_enabled = false;
    std::vector<ChunkSourcePtr> _reusable_chunk_sources;
    RuntimeProfile::Counter* _chunk_source_reuse_candidate_counter = nullptr;
    RuntimeProfile::Counter* _chunk_source_reuse_hit_counter = nullptr;
    RuntimeProfile::Counter* _chunk_source_reuse_miss_counter = nullptr;
    RuntimeProfile::Counter* _chunk_source_reuse_stale_close_counter = nullptr;
    RuntimeProfile::Counter* _chunk_source_reuse_failure_counter = nullptr;
    RuntimeProfile::Counter* _mem_wait_counter = nullptr;
    RuntimeProfile::Counter* _mem_wait_timer = nullptr;
    RuntimeProfile::Counter* _mem_over_commit_counter = nullptr;
    RuntimeProfile::HighWaterMarkCounter* _peak_source_mem_counter = nullptr;
};

class ConnectorChunkSource : public ChunkSource {
public:
    ConnectorChunkSource(ScanOperator* op, RuntimeProfile* runtime_profile, MorselPtr&& morsel,
                         ConnectorScanNode* scan_node, BalancedChunkBuffer& chunk_buffer);

    ~ConnectorChunkSource() override;

    Status prepare(RuntimeState* state) override;
    void close(RuntimeState* state) override;
    const std::string get_custom_coredump_msg() const override;

    bool reach_limit() override { return _limit != -1 && _reach_limit.load(); }
    bool has_reusable_state() const override;
    bool can_reuse_with(Morsel& morsel) const override;
    Status reuse(RuntimeState* state, MorselPtr&& morsel) override;
    void release_for_reuse(RuntimeState* state) override;
    bool is_waiting_for_input() const override {
        return is_waiting_for_memory() ||
               (_input_waiting != nullptr && _input_waiting->load(std::memory_order_acquire));
    }
    bool is_waiting_for_memory() const override { return _mem_waiting->load(std::memory_order_acquire); }

protected:
    virtual bool _reach_eof() const { return _limit != -1 && _chunk_rows_read >= _limit; }
    Status _open_data_source(RuntimeState* state, bool* mem_alloc_failed);

    connector::DataSourcePtr _data_source;
    [[maybe_unused]] ConnectorScanNode* _scan_node;

private:
    Status _read_chunk(RuntimeState* state, ChunkPtr* chunk) override;
    Status _report_split_source_morsel_finished_once();
    Status _publish_generated_split_tasks(RuntimeState* state);
    bool _should_publish_generated_split_tasks_after_open() const;
    void _reset_reuse_state(RuntimeState* state, MorselPtr&& morsel);
    void _update_catalog_metrics();
    void _wait_for_input();
    // Reserves the memory this source is expected to use, or parks the source until another one releases some.
    bool _try_admit(RuntimeState* state);
    bool _resize_mem_to_estimate(RuntimeState* state);
    void _release_mem(RuntimeState* state);

    ConnectorScanOperatorIOTasksMemLimiter* _get_io_tasks_mem_limiter() const;

    const int64_t _limit; // -1: no limit
    const std::vector<ExprContext*>& _runtime_in_filters;
    RuntimeFilterProbeCollector* _runtime_bloom_filters;

    // copied from scan node and merge predicates from runtime filter.
    std::vector<ExprContext*> _conjunct_ctxs;

    // =========================
    RuntimeState* _runtime_state = nullptr;
    ChunkPipelineAccumulator _ck_acc;
    bool _opened = false;
    bool _closed = false;
    bool _is_split_source_morsel = false;
    bool _split_source_morsel_reported = false;
    uint64_t _chunk_rows_read = 0;
    // Exponentially weighted size of the chunks this chunk source has produced, i.e. how big a
    // chunk from it has been lately. It replaces a cumulative `sum(bytes) / sum(rows)` average over
    // the whole lifetime, which was doubly damped: it never forgot, and it was weighted by rows, so
    // chunks packed with narrow rows dominated. Over the ~250 chunks a large row group produces, a
    // chunk ten times the running mean moved that average by under 4%; here it moves this by ~110%.
    int64_t _recent_chunk_mem_bytes = 0;
    int64_t _request_mem_tracker_bytes = 0;
    int64_t _mem_alloc_failed_count = 0;
    int64_t _mem_wait_start_ns = 0;
    // Whether this source holds _request_mem_tracker_bytes and counts as running in the limiter.
    bool _admitted = false;
    bool _generated_split_tasks = false;
    // The peak the reader estimated so far, which the reservation follows.
    int64_t _reader_mem_bytes = 0;
    // Set while the source waits for its input (connector::DataSource::wait_for_input), and cleared by the callback
    // that wakes the operator, which owns a reference since it may run after the source is gone. Only a data source
    // that can wait for its input has one.
    std::shared_ptr<std::atomic<bool>> _input_waiting;
    // The same for a source that waits for scan memory.
    std::shared_ptr<std::atomic<bool>> _mem_waiting;
};

} // namespace pipeline
} // namespace starrocks
