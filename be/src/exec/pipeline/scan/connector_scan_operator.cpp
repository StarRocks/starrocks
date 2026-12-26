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

#include "exec/pipeline/scan/connector_scan_operator.h"

#include "common/config_scan_io_fwd.h"
#include "compute_env/global_dict/parser.h"
#include "exec/catalog_scan_metrics.h"
#include "exec/connector_scan_node.h"
#include "exec/exec_env.h"
#include "exec/pipeline/query_context.h"
#include "exec/pipeline/scan/balanced_chunk_buffer.h"
#include "exec/pipeline/scan/morsel_queue_factory.h"
#include "exec_primitive/pipeline/primitives/driver_state.h"
#include "exec_primitive/pipeline/scan/scan_morsel.h"
#include "exprs/expr_executor.h"
#include "gutil/casts.h"
#include "gutil/walltime.h"
#include "runtime/descriptors.h"
#include "runtime/runtime_state.h"
#include "storage/query/split_scan_morsel.h"

namespace starrocks::pipeline {

namespace {

bool can_generate_split_tasks(ScanMorsel* morsel, MorselQueue* morsel_queue) {
    if (morsel == nullptr || morsel_queue == nullptr || !morsel_queue->has_more_from_split()) {
        return false;
    }
    ScanSplitContext* split_context = morsel->get_split_context();
    if (split_context == nullptr) {
        return true;
    }
    auto* lake_split_context = dynamic_cast<const LakeSplitContext*>(split_context);
    return lake_split_context != nullptr && lake_split_context->is_prepared_physical_split() &&
           lake_split_context->rowid_range_source == LakeSplitContext::RowidRangeSource::INITIAL_COARSE;
}

} // namespace

// Weight of one chunk in ConnectorChunkSource::_recent_chunk_mem_bytes: each chunk moves the value
// by 1/8 of its distance from it. Chunk-level observations are far denser than the chunk-source-level
// ones the node limiter averages, so this reacts faster than the window used there.
constexpr int64_t kRecentChunkMemBytesWeight = 8;

// ==================== ConnectorScanOperatorFactory ====================
class ConnectorScanOperatorIOTasksMemLimiter {
private:
    // Number of observations the mean of `chunk_source_mem_bytes` averages over. An unbounded
    // cumulative mean never forgets: after 10k chunk sources a 4GB outlier moves the estimate by
    // 0.04%, so a workload switch (a partition of wider row groups, a dictionary-encoded column of
    // long strings) leaves the limiter blind. Past this many observations the mean degrades into an
    // exponential moving average with the same weight.
    static constexpr int64_t kMemBytesMeanWindow = 16;
    // Per-observation decay of the high-water mark. Admission is decided by the tail, not the mean,
    // so the node stays cautious for a while after seeing an expensive chunk source instead of
    // forgetting it as soon as a cheap one follows.
    static constexpr int64_t kMemBytesHighWaterDecayNum = 15;
    static constexpr int64_t kMemBytesHighWaterDecayDen = 16;

    mutable std::mutex lock;

    const int64_t dop = 0;
    const bool shared_scan = false;
    // query scan mem limit means limit for all scan nodes.
    // scan mem limit means limit for this scan node.
    int64_t query_scan_mem_limit = std::numeric_limits<int64_t>::max();
    std::atomic<int64_t> scan_mem_limit = 0;
    std::atomic<int64_t> running_chunk_source_count = 0;
    int64_t data_source_mem_bytes = 0;
    std::atomic<int64_t> chunk_source_mem_bytes = 0;
    int64_t chunk_source_mem_bytes_update_count = 0;
    int64_t chunk_source_mem_bytes_mean = 0;
    int64_t chunk_source_mem_bytes_high_water = 0;
    int64_t arb_chunk_source_mem_bytes = 0;
    mutable int64_t debug_output_timestamp = 0;
    std::atomic<int64_t> open_scan_operator_count = 0;

public:
    ConnectorScanOperatorIOTasksMemLimiter(int64_t dop, bool shared_scan) : dop(dop), shared_scan(shared_scan) {}

    int available_chunk_source_count(int32_t plan_node_id, int driver_sequence) const {
        int64_t scan_mem_limit_value = scan_mem_limit.load(std::memory_order_relaxed);
        int64_t running_chunk_source_count_value = running_chunk_source_count.load(std::memory_order_relaxed);
        int64_t chunk_source_mem_bytes_value = get_chunk_source_mem_bytes();

        int64_t max_count = std::max<int64_t>(1, scan_mem_limit_value / chunk_source_mem_bytes_value);
        int64_t avail_count = max_count;
        int64_t per_count = avail_count / dop;
        // Hand the remainder to the first few drivers instead of granting every driver an extra
        // slot. The non-shared path used to add 1 unconditionally, so the dop drivers summed to
        // `max_count + dop` concurrent chunk sources and over-committed this node's budget by
        // `dop * chunk_source_mem_bytes`, on top of whatever the estimate already got wrong.
        if (driver_sequence < (avail_count - per_count * dop)) {
            per_count += 1;
        }
        if (!shared_scan) {
            // Without shared scan each driver drains its own morsel queue, so a zero quota would
            // park those morsels for the whole query. Keep that escape, but bound it at one chunk
            // source for the drivers that would otherwise get none, rather than one extra for all.
            per_count = std::max<int64_t>(1, per_count);
        }

        [[maybe_unused]] auto build_debug_string = [&]() {
            std::stringstream ss;
            ss << "available_chunk_source_count. max_count=" << max_count << "(" << scan_mem_limit_value << "/"
               << chunk_source_mem_bytes_value << "), query_scan_mem_limit = " << query_scan_mem_limit
               << ", running_chunk_source_count = " << running_chunk_source_count_value << ", dop = " << dop
               << ", avail_count = " << avail_count << ", op_id = " << plan_node_id << "/" << driver_sequence
               << ", per_count = " << per_count;
            return ss.str();
        };

        if (VLOG_OPERATOR_IS_ON) {
            int64_t now = GetCurrentTimeMicros();
            // output every 1 second.
            if (now - debug_output_timestamp > 1000000) {
                VLOG_OPERATOR << build_debug_string();
                debug_output_timestamp = now;
            }
        }
        return per_count;
    }

    int64_t update_running_chunk_source_count(int delta) {
        return running_chunk_source_count.fetch_add(delta, std::memory_order_seq_cst);
    }

    void update_chunk_source_mem_bytes(int64_t value) {
        if (value == 0) return;
        value = std::min(value, query_scan_mem_limit);

        std::lock_guard<std::mutex> L(lock);
        // Weight the old mean by at most `window - 1` observations. Below the window this is the
        // exact running mean, unchanged from before; at and above it the update becomes
        // `mean += (value - mean) / window`.
        const int64_t weight = std::min(chunk_source_mem_bytes_update_count, kMemBytesMeanWindow - 1);
        chunk_source_mem_bytes_mean = (chunk_source_mem_bytes_mean * weight + value) / (weight + 1);
        chunk_source_mem_bytes_update_count = std::min(chunk_source_mem_bytes_update_count + 1, kMemBytesMeanWindow);
        chunk_source_mem_bytes_high_water = std::max(
                value, chunk_source_mem_bytes_high_water * kMemBytesHighWaterDecayNum / kMemBytesHighWaterDecayDen);
        // Admit on whichever is larger: the mean tracks the trend, the decaying high-water mark
        // keeps the tail from being averaged away.
        chunk_source_mem_bytes.store(std::max(chunk_source_mem_bytes_mean, chunk_source_mem_bytes_high_water),
                                     std::memory_order_relaxed);
    }

    void set_query_scan_mem_limit(int64_t value) { query_scan_mem_limit = value; }
    void update_scan_mem_limit(int64_t value) { scan_mem_limit.store(value, std::memory_order_relaxed); }
    void update_arb_chunk_source_mem_bytes(int64_t value) {
        value = std::min(value, query_scan_mem_limit);
        arb_chunk_source_mem_bytes = value;
    }
    int64_t get_arb_chunk_source_mem_bytes() const { return arb_chunk_source_mem_bytes; }

    void set_data_source_mem_bytes(int64_t value) { data_source_mem_bytes = value; }
    int64_t get_data_source_mem_bytes() const { return data_source_mem_bytes; }
    int64_t get_chunk_source_mem_bytes() const { return chunk_source_mem_bytes.load(std::memory_order_relaxed); }

    int64_t update_open_scan_operator_count(int delta) {
        return open_scan_operator_count.fetch_add(delta, std::memory_order_seq_cst);
    }
};

ConnectorScanOperatorFactory::ConnectorScanOperatorFactory(int32_t id, ScanNode* scan_node, RuntimeState* state,
                                                           size_t dop, ChunkBufferLimiterPtr buffer_limiter)
        : ScanOperatorFactory(id, scan_node),
          _chunk_buffer(scan_node->is_shared_scan_enabled() ? BalanceStrategy::kRoundRobin : BalanceStrategy::kDirect,
                        dop, std::move(buffer_limiter)) {
    _io_tasks_mem_limiter = state->obj_pool()->add(
            new ConnectorScanOperatorIOTasksMemLimiter(dop, scan_node->is_shared_scan_enabled()));
}

Status ConnectorScanOperatorFactory::do_prepare(RuntimeState* state) {
    const auto& conjunct_ctxs = _scan_node->conjunct_ctxs();
    DictOptimizeParser::disable_open_rewrite(&conjunct_ctxs);
    RETURN_IF_ERROR(ExprExecutor::prepare(conjunct_ctxs, state));
    RETURN_IF_ERROR(ExprExecutor::open(conjunct_ctxs, state));
    return Status::OK();
}

void ConnectorScanOperatorFactory::do_close(RuntimeState* state) {
    const auto& conjunct_ctxs = _scan_node->conjunct_ctxs();
    ExprExecutor::close(conjunct_ctxs, state);
}

OperatorPtr ConnectorScanOperatorFactory::do_create(int32_t dop, int32_t driver_sequence) {
    return std::make_shared<ConnectorScanOperator>(this, _id, driver_sequence, dop, _scan_node);
}

const std::vector<ExprContext*>& ConnectorScanOperatorFactory::partition_exprs() const {
    auto* connector_scan_node = down_cast<ConnectorScanNode*>(_scan_node);
    auto* provider = connector_scan_node->data_source_provider();
    return provider->partition_exprs();
}

const std::vector<TBucketProperty>& ConnectorScanOperatorFactory::get_bucket_properties() const {
    auto* connector_scan_node = down_cast<ConnectorScanNode*>(_scan_node);
    auto* provider = connector_scan_node->data_source_provider();
    return provider->get_bucket_properties();
}

void ConnectorScanOperatorFactory::set_chunk_source_mem_bytes(int64_t value) {
    _io_tasks_mem_limiter->update_chunk_source_mem_bytes(value);
    _io_tasks_mem_limiter->update_arb_chunk_source_mem_bytes(value);
}

void ConnectorScanOperatorFactory::set_scan_mem_limit(int64_t value) {
    _io_tasks_mem_limiter->update_scan_mem_limit(value);
    _io_tasks_mem_limiter->set_query_scan_mem_limit(value);
}

void ConnectorScanOperatorFactory::set_mem_share_arb(ConnectorScanOperatorMemShareArbitrator* arb) {
    _mem_share_arb = arb;
}

void ConnectorScanOperatorFactory::set_data_source_mem_bytes(int64_t value) {
    _io_tasks_mem_limiter->set_data_source_mem_bytes(value);
}

void ConnectorScanOperatorFactory::attach_shared_input(int32_t operator_seq, int32_t source_index) {
    auto key = std::make_pair(operator_seq, source_index);
    VLOG_ROW << fmt::format("attach_shared_input ({}, {}), active {}", operator_seq, source_index,
                            _active_inputs.size());
    _num_active_inputs += _active_inputs.emplace(key).second;
}

void ConnectorScanOperatorFactory::detach_shared_input(int32_t operator_seq, int32_t source_index) {
    auto key = std::make_pair(operator_seq, source_index);
    VLOG_ROW << fmt::format("detach_shared_input ({}, {}), remain {}", operator_seq, source_index,
                            _active_inputs.size());
    int erased = _active_inputs.erase(key);
    if (erased && _num_active_inputs.fetch_sub(1) == 1) {
        _active_inputs_empty = true;
    }
}

Status ConnectorScanOperatorFactory::mark_split_source_morsel_finished() {
    return morsel_queue_factory()->mark_split_source_morsel_finished();
}

// ===============================================================
struct ConnectorScanOperatorAdaptiveProcessor {
    // ----------------------
    // op expected io tasks in this cycle.
    int expected_io_tasks = 0;
    // if scan operator is in drive process cycle.
    bool in_driver_process = false;

    // ----------------------
    // when this op starts to run.
    int64_t op_start_time = 0;

    // ----------------------
    // how long when there is no any io task at all.
    int64_t cs_total_halt_time = 0;
    int64_t cs_gen_chunks_time = 0;
    // total io time and running time of io tasks.
    std::atomic_int64_t cs_total_io_time = 0;
    std::atomic_int64_t cs_total_running_time = 0;
    std::atomic_int64_t cs_total_scan_bytes = 0;

    // ----------------------
    std::atomic_int64_t last_chunk_souce_finish_timestamp = 0;
    int64_t check_all_io_tasks_last_timestamp = 0;
    int64_t adjust_io_tasks_last_timestamp = 0;
    int64_t last_driver_output_full_timestamp = 0;

    // ----------------------
    // adjust strategy fields.
    bool try_add_io_tasks = false;
    double expected_speedup_ratio = 0;
    double last_cs_scan_speed = 0;
    int64_t last_cs_total_scan_bytes = 0;
    int try_add_io_tasks_fail_count = 0;
    int check_slow_io = 0;
    int32_t slow_io_latency_ms = config::connector_io_tasks_adjust_interval_ms;
};

// ==================== ConnectorScanOperator ====================

ConnectorScanOperator::ConnectorScanOperator(OperatorFactory* factory, int32_t id, int32_t driver_sequence, int32_t dop,
                                             ScanNode* scan_node)
        : ScanOperator(factory, id, driver_sequence, dop, scan_node),
          _reusable_chunk_sources(_io_tasks_per_scan_operator) {}

int64_t ConnectorScanOperator::_adjust_scan_mem_limit(int64_t old_value, int64_t new_value) {
    auto* factory = down_cast<ConnectorScanOperatorFactory*>(_factory);
    ConnectorScanOperatorIOTasksMemLimiter* L = factory->_io_tasks_mem_limiter;
    ConnectorScanOperatorMemShareArbitrator* arb = factory->_mem_share_arb;
    int64_t new_scan_mem_limit = arb->update_chunk_source_mem_bytes(old_value, new_value);

    L->update_scan_mem_limit(new_scan_mem_limit);
    L->update_arb_chunk_source_mem_bytes(new_value);

    ChunkBufferLimiter* limiter = factory->get_chunk_buffer().limiter();
    limiter->update_mem_limit(new_scan_mem_limit * ConnectorScanOperatorMemShareArbitrator::kChunkBufferMemRatio);

    [[maybe_unused]] auto build_debug_string = [&]() {
        std::stringstream ss;
        ss << "adjust_scan_mem_limit. scan node id = " << _plan_node_id
           << ", new mem scan limit = " << new_scan_mem_limit << ", chunk source mem bytes = " << old_value << " -> "
           << new_value;
        return ss.str();
    };
    VLOG_OPERATOR << build_debug_string();

    return new_scan_mem_limit;
}

Status ConnectorScanOperator::do_prepare(RuntimeState* state) {
    const TQueryOptions& options = state->query_options();
    if (options.__isset.enable_connector_adaptive_io_tasks) {
        _enable_adaptive_io_tasks = options.enable_connector_adaptive_io_tasks;
    }

    bool shared_scan = _scan_node->is_shared_scan_enabled();
    _unique_metrics->add_info_string("SharedScan", shared_scan ? "True" : "False");
    _unique_metrics->add_info_string("AdaptiveIOTasks", _enable_adaptive_io_tasks ? "True" : "False");
    {
        auto* provider = down_cast<ConnectorScanNode*>(_scan_node)->data_source_provider();
        _prepared_split_reuse_enabled = provider->enable_prepared_split_chunk_source_reuse();
    }
    const std::string chunk_source_reuse_name = "ChunkSourceReuse";
    ADD_COUNTER(_unique_metrics, chunk_source_reuse_name, TUnit::NONE);
    _chunk_source_reuse_candidate_counter =
            ADD_CHILD_COUNTER(_unique_metrics, "Candidates", TUnit::UNIT, chunk_source_reuse_name);
    _chunk_source_reuse_hit_counter = ADD_CHILD_COUNTER(_unique_metrics, "Hits", TUnit::UNIT, chunk_source_reuse_name);
    _chunk_source_reuse_miss_counter =
            ADD_CHILD_COUNTER(_unique_metrics, "Misses", TUnit::UNIT, chunk_source_reuse_name);
    _chunk_source_reuse_stale_close_counter =
            ADD_CHILD_COUNTER(_unique_metrics, "StaleCloses", TUnit::UNIT, chunk_source_reuse_name);
    _chunk_source_reuse_failure_counter =
            ADD_CHILD_COUNTER(_unique_metrics, "Failures", TUnit::UNIT, chunk_source_reuse_name);
    _adaptive_processor = state->obj_pool()->add(new ConnectorScanOperatorAdaptiveProcessor());
    _adaptive_processor->op_start_time = GetCurrentTimeMicros();
    if (options.__isset.connector_io_tasks_slow_io_latency_ms) {
        _adaptive_processor->slow_io_latency_ms = options.connector_io_tasks_slow_io_latency_ms;
    }

    // As the first running scan operator, it will update the scan mem limit
    {
        auto* factory = down_cast<ConnectorScanOperatorFactory*>(_factory);
        ConnectorScanOperatorIOTasksMemLimiter* L = factory->_io_tasks_mem_limiter;
        int64_t c = L->update_open_scan_operator_count(1);
        if (c == 0) {
            _adjust_scan_mem_limit(connector::DataSourceProvider::DEFAULT_DATA_SOURCE_MEM_BYTES,
                                   L->get_arb_chunk_source_mem_bytes());
        }
    }
    return Status::OK();
}

void ConnectorScanOperator::do_close(RuntimeState* state) {
    for (auto& reusable_chunk_source : _reusable_chunk_sources) {
        if (reusable_chunk_source != nullptr) {
            reusable_chunk_source->close(state);
            reusable_chunk_source = nullptr;
        }
    }
    // ScanOperator::close() closed the chunk sources, which may have reported the last split source.
    auto* factory = down_cast<ConnectorScanOperatorFactory*>(_factory);
    if (factory->split_sources_finished_event()) {
        _source_factory()->observes().notify_source_observers();
    }

    // As the last closing scan operator, it will update the scan mem limit.
    ConnectorScanOperatorIOTasksMemLimiter* L = factory->_io_tasks_mem_limiter;
    int64_t c = L->update_open_scan_operator_count(-1);
    if (c == 1) {
        _adjust_scan_mem_limit(L->get_arb_chunk_source_mem_bytes(), 0);
    }
}

Status ConnectorScanOperator::set_finishing(RuntimeState* state) {
    _scan_stop.request_stop();
    return ScanOperator::set_finishing(state);
}

ChunkSourcePtr ConnectorScanOperator::create_chunk_source(MorselPtr morsel, int32_t chunk_source_index) {
    auto* scan_node = down_cast<ConnectorScanNode*>(_scan_node);
    auto* factory = down_cast<ConnectorScanOperatorFactory*>(_factory);

    return std::make_shared<ConnectorChunkSource>(this, _chunk_source_profiles[chunk_source_index].get(),
                                                  std::move(morsel), scan_node, factory->get_chunk_buffer(),
                                                  _enable_adaptive_io_tasks, _scan_stop.get_token());
}

bool ConnectorScanOperator::_can_reuse_chunk_source_for(Morsel& morsel) const {
    if (!_prepared_split_reuse_enabled) {
        return false;
    }
    if (connector_type() != connector::ConnectorType::LAKE || morsel.from_version() != 0) {
        return false;
    }
    const auto* split_context = dynamic_cast<const LakeSplitContext*>(morsel.get_split_context());
    return split_context != nullptr && split_context->is_prepared_physical_split() &&
           split_context->rowid_range_source == LakeSplitContext::RowidRangeSource::REFINED;
}

void ConnectorScanOperator::_record_reusable_chunk_source_event(ReusableChunkSourceEvent event) {
    switch (event) {
    case ReusableChunkSourceEvent::CANDIDATE:
        COUNTER_UPDATE(_chunk_source_reuse_candidate_counter, 1);
        break;
    case ReusableChunkSourceEvent::HIT:
        COUNTER_UPDATE(_chunk_source_reuse_hit_counter, 1);
        break;
    case ReusableChunkSourceEvent::MISS:
        COUNTER_UPDATE(_chunk_source_reuse_miss_counter, 1);
        break;
    case ReusableChunkSourceEvent::STALE_CLOSE:
        COUNTER_UPDATE(_chunk_source_reuse_stale_close_counter, 1);
        break;
    case ReusableChunkSourceEvent::FAILURE:
        COUNTER_UPDATE(_chunk_source_reuse_failure_counter, 1);
        break;
    }
}

bool ConnectorScanOperator::_is_empty_slot_for_new_morsel(int chunk_source_index) const {
    if (!_prepared_split_reuse_enabled) {
        return false;
    }
    if (connector_type() != connector::ConnectorType::LAKE) {
        return false;
    }
    std::shared_lock guard(_task_mutex);
    return _chunk_sources[chunk_source_index] == nullptr && _reusable_chunk_sources[chunk_source_index] == nullptr;
}

ScanOperator::ReusableChunkSourceLookup ConnectorScanOperator::_take_reusable_chunk_source(RuntimeState* /*state*/,
                                                                                           int chunk_source_index,
                                                                                           Morsel& morsel) {
    ReusableChunkSourceLookup result;
    const size_t slot_count = _reusable_chunk_sources.size();
    for (size_t offset = 0; offset < slot_count; ++offset) {
        const size_t probe_idx = (static_cast<size_t>(chunk_source_index) + offset) % slot_count;
        auto& candidate = _reusable_chunk_sources[probe_idx];
        if (candidate == nullptr) {
            continue;
        }
        if (candidate->can_reuse_with(morsel)) {
            if (probe_idx != static_cast<size_t>(chunk_source_index)) {
                auto& stale = _reusable_chunk_sources[chunk_source_index];
                if (stale != nullptr) {
                    result.stale_chunk_source = std::move(stale);
                }
            }
            result.reusable_chunk_source = std::move(candidate);
            return result;
        }
        if (probe_idx == static_cast<size_t>(chunk_source_index)) {
            result.stale_chunk_source = std::move(candidate);
        }
    }
    return result;
}

void ConnectorScanOperator::_stash_reusable_chunk_source(RuntimeState* state, int chunk_source_index,
                                                         ChunkSourcePtr chunk_source) {
    if (chunk_source == nullptr) {
        return;
    }
    if (connector_type() != connector::ConnectorType::LAKE) {
        chunk_source->close(state);
        return;
    }

    auto& slot = _reusable_chunk_sources[chunk_source_index];
    if (slot != nullptr) {
        slot->close(state);
    }
    slot = std::move(chunk_source);
}

void ConnectorScanOperator::attach_chunk_source(int32_t source_index) {
    auto* factory = down_cast<ConnectorScanOperatorFactory*>(_factory);
    factory->attach_shared_input(_driver_sequence, source_index);
}

void ConnectorScanOperator::detach_chunk_source(int32_t source_index) {
    auto* factory = down_cast<ConnectorScanOperatorFactory*>(_factory);
    factory->detach_shared_input(_driver_sequence, source_index);
}

bool ConnectorScanOperator::has_shared_chunk_source() const {
    auto* factory = down_cast<ConnectorScanOperatorFactory*>(_factory);
    auto& active_inputs = factory->get_active_inputs();
    auto* morsel_factory = factory->morsel_queue_factory();
    if (_scan_node->is_shared_scan_enabled() || morsel_factory == nullptr || morsel_factory->is_shared() ||
        morsel_factory->enable_random_append_split_morsel()) {
        return !active_inputs.empty();
    }

    // With independent work and output, only our sources can still produce for this operator.
    // Keep every slot registered until close, including paused readers and pending split publication.
    for (int32_t slot = 0; slot < _io_tasks_per_scan_operator; ++slot) {
        if (active_inputs.contains(std::make_pair(_driver_sequence, slot))) {
            return true;
        }
    }
    return false;
}

connector::ConnectorType ConnectorScanOperator::connector_type() const {
    auto* scan_node = down_cast<ConnectorScanNode*>(_scan_node);
    return scan_node->connector_type();
}

void ConnectorScanOperator::begin_driver_process() {
    _adaptive_processor->in_driver_process = true;
    _unpluging = true;

    if (_adaptive_processor->last_driver_output_full_timestamp != 0) {
        int64_t now = GetCurrentTimeMicros();
        int64_t wait = (now - _adaptive_processor->last_driver_output_full_timestamp) * 1000;
        _op_running_time_ns += wait;
        _adaptive_processor->last_driver_output_full_timestamp = 0;
    }
}

void ConnectorScanOperator::end_driver_process(DriverState driver_state) {
    _adaptive_processor->check_all_io_tasks_last_timestamp = 0;
    _adaptive_processor->in_driver_process = false;
    _unpluging = false;

    // we think when scan operator is blocked by output full state
    // it's still running, and it will affect consume chunk speed.
    if (driver_state == DriverState::OUTPUT_FULL) {
        int64_t now = GetCurrentTimeMicros();
        _adaptive_processor->last_driver_output_full_timestamp = now;
    }
}

bool ConnectorScanOperator::is_running_all_io_tasks() const {
    if (!_enable_adaptive_io_tasks) {
        return _num_running_io_tasks >= _io_tasks_per_scan_operator;
    }

    ConnectorScanOperatorAdaptiveProcessor& P = *_adaptive_processor;
    bool ret = (P.expected_io_tasks != 0) && (_num_running_io_tasks >= P.expected_io_tasks);

    // when in poll state, we don't want this operator sleeps too long time and miss out the chance
    // to adjust io tasks. so we will break it when it runs for too long time
    if (!P.in_driver_process && ret) {
        int64_t now = GetCurrentTimeMicros();
        if (P.check_all_io_tasks_last_timestamp == 0) {
            P.check_all_io_tasks_last_timestamp = now;
        } else if (num_buffered_chunks() > 0) {
            int64_t delta = now - P.check_all_io_tasks_last_timestamp;
            if (delta > config::connector_io_tasks_adjust_interval_ms * 1000) {
                return false;
            }
        }
    }
    return ret;
}
int ConnectorScanOperator::available_pickup_morsel_count() {
    if (!_enable_adaptive_io_tasks) return _io_tasks_per_scan_operator;

    ConnectorScanOperatorAdaptiveProcessor& P = *_adaptive_processor;
    int min_io_tasks = config::connector_io_tasks_min_size;
    auto* factory = down_cast<ConnectorScanOperatorFactory*>(_factory);
    ConnectorScanOperatorIOTasksMemLimiter* L = factory->_io_tasks_mem_limiter;
    int max_io_tasks = L->available_chunk_source_count(_plan_node_id, _driver_sequence);
    max_io_tasks = std::min(max_io_tasks, _io_tasks_per_scan_operator);
    min_io_tasks = std::min(min_io_tasks, max_io_tasks);

    int64_t now = GetCurrentTimeMicros();
    if (_num_running_io_tasks == 0) {
        // if there is no running io tasks, and we record the last chunk source finish time
        // then we can know how long there is no chunk source running at all.
        int64_t halt_time = 0;
        if (P.last_chunk_souce_finish_timestamp != 0) {
            halt_time = now - P.last_chunk_souce_finish_timestamp;
        }
        P.last_chunk_souce_finish_timestamp = now;
        P.cs_total_halt_time += halt_time;
    }

    // to avoid frequent adjustment.
    int& io_tasks = P.expected_io_tasks;
    io_tasks = std::max(min_io_tasks, io_tasks);
    io_tasks = std::min(max_io_tasks, io_tasks);
    if ((now - P.adjust_io_tasks_last_timestamp) <= config::connector_io_tasks_adjust_interval_ms * 1000) {
        return io_tasks;
    }
    P.adjust_io_tasks_last_timestamp = now;

    // scan operator(0) as representative of this scan node,
    // to adjust mem limit via mem share arbitrater.
    if (_driver_sequence == 0) {
        _adjust_scan_mem_limit(L->get_arb_chunk_source_mem_bytes(), L->get_chunk_source_mem_bytes());
    }

    // adjust io tasks according information collected
    P.cs_gen_chunks_time = (now - P.op_start_time - P.cs_total_halt_time);
    // chunk sources in each scan operator don't generate chunks in uniform speed
    // but chunks are distributed evenly to scan operator. So we I think we'd better not to
    // use chunks generated by chunks source issues by this scan operator, but to use
    // chunks generated by all scan operators. A approximate value is to use `op_pull_chunks`
    // produced chunks per 10ms, but cs running time is microsecond unit.
    double source_speed = _op_pull_chunks * 1e4 / (P.cs_gen_chunks_time + 1);
    // consumed chunks per 10ms, but op_running time is nanosecond unit.
    double operator_speed = _op_pull_chunks * 1e7 / (_op_running_time_ns + 1);

    // `cs_scan_speed` is speed in this single scan operator. bytes/us.
    int64_t cs_total_scan_bytes = P.cs_total_scan_bytes.load();
    double cs_scan_speed = cs_total_scan_bytes * 1.0 / (P.cs_gen_chunks_time + 1);

    // chunk source: total io time and running time.
    // we can see if this is slow device. io_latency in ms unit.
    double cs_total_io_time = P.cs_total_io_time.load() * 1e-6;
    double cs_total_scan_bytes_mb = P.cs_total_scan_bytes.load() / (1024 * 1024);
    double io_latency = cs_total_io_time / (cs_total_scan_bytes_mb + 1e-3);

    // adjust routines.
    auto try_add_io_tasks = [&]() {
        if (!P.try_add_io_tasks) return true;
        if (P.last_cs_total_scan_bytes == cs_total_scan_bytes) return true;
        return (cs_scan_speed > (P.last_cs_scan_speed * P.expected_speedup_ratio));
    };
    auto do_add_io_tasks = [&]() {
        P.try_add_io_tasks = true;
        const int smooth = config::connector_io_tasks_adjust_smooth;
        P.expected_speedup_ratio =
                (io_tasks + config::connector_io_tasks_adjust_step + smooth) * 1.0 / (io_tasks + smooth);
        io_tasks += config::connector_io_tasks_adjust_step;
    };
    auto do_sub_io_tasks = [&]() {
        io_tasks -= config::connector_io_tasks_adjust_step;
        P.try_add_io_tasks = false;
        P.try_add_io_tasks_fail_count += 1;
        if (P.try_add_io_tasks_fail_count >= 4) {
            P.try_add_io_tasks_fail_count = 0;
            io_tasks -= config::connector_io_tasks_adjust_step;
        }
    };

    auto check_slow_io = [&]() {
        if (((P.check_slow_io++) % 8) != 0) return;
        if (io_latency >= 2 * P.slow_io_latency_ms) {
            io_tasks = std::max(io_tasks, _io_tasks_per_scan_operator / 2);
        } else if (io_latency >= P.slow_io_latency_ms) {
            io_tasks = std::max(io_tasks, _io_tasks_per_scan_operator / 4);
        } else {
        }
    };

    // adjust io tasks according to feedback.
    auto do_adjustment = [&]() {
        // if operator can not consume chunks, dec io task.
        if (source_speed > operator_speed) {
            do_sub_io_tasks();
            return;
        }

        check_slow_io();

        // if source is too slow, add io task
        if ((source_speed * 4) < operator_speed) {
            do_add_io_tasks();
        } else if (try_add_io_tasks()) {
            // if we don't try add io tasks before,
            // or if we've tried and we get expected speedup ratio.
            do_add_io_tasks();
        } else {
            do_sub_io_tasks();
        }
    };

    do_adjustment();
    io_tasks = std::min(io_tasks, max_io_tasks);
    io_tasks = std::max(io_tasks, min_io_tasks);

    [[maybe_unused]] auto build_debug_string = [&]() {
        auto doround = [](double x) { return round(x * 100.0) / 100.0; };
        std::stringstream ss;
        ss << "available_pickup_morsel_count. id = " << _plan_node_id << ", seq = " << _driver_sequence;

        // ---- adaptive chunk source scan speed -----
        ss << ", scan = " << doround(cs_scan_speed) << "(" << cs_total_scan_bytes << "/" << P.cs_gen_chunks_time << ")";
        ss << ", last_scan = " << doround(P.last_cs_scan_speed) << "("
           << doround(cs_scan_speed / (P.last_cs_scan_speed + 1e-3)) << ")";

        // --- source vs. operator -----
        ss << ", src = " << doround(source_speed) << "(" << _op_pull_chunks << "/" << (P.cs_gen_chunks_time * 1e-4)
           << ")";
        ss << ", op = " << doround(operator_speed) << "(" << _op_pull_chunks << "/" << (_op_running_time_ns * 1e-7)
           << ")";
        ss << ", src/op = " << doround(source_speed) << "/" << doround(operator_speed) << "("
           << doround(source_speed / operator_speed) << ")";

        // --- io latency metrics ----
        ss << ", iolatency = " << cs_total_io_time << "/" << cs_total_scan_bytes_mb << "(" << doround(io_latency)
           << "ms/MB)";

        // --- final decision -----
        ss << ", proposal = " << io_tasks << "(" << doround(P.expected_speedup_ratio)
           << "), current = " << _num_running_io_tasks;
        return ss.str();
    };

    VLOG_OPERATOR << build_debug_string();

    P.last_cs_scan_speed = cs_scan_speed;
    P.last_cs_total_scan_bytes = cs_total_scan_bytes;
    return io_tasks;
}

std::string ConnectorScanOperator::get_name() const {
    std::string finished = is_finished() ? "X" : "O";
    bool full = is_buffer_full();
    int io_tasks = _num_running_io_tasks;
    bool has_active = has_shared_chunk_source();
    std::string morsel_queue_name = _morsel_queue->name();
    bool morsel_queue_empty = _morsel_queue->empty();
    return fmt::format("{}_{}_{}({}) {{ full:{} iostasks:{} has_active:{} num_chunks:{} morsel:{} empty:{}}}", _name,
                       _plan_node_id, (void*)this, finished, full, io_tasks, has_active, num_buffered_chunks(),
                       morsel_queue_name, morsel_queue_empty);
}

bool ConnectorScanOperator::need_notify_all() {
    // Edge-triggered fan-out wakeups only (see OlapScanOperator::need_notify_all). The
    // per-chunk producer->consumer wakeup is handled by a targeted notify in ChunkSource.
    auto* factory = down_cast<ConnectorScanOperatorFactory*>(_factory);
    // Consume both events: one notify to every driver serves both.
    const bool active_inputs_empty = factory->active_inputs_empty_event();
    const bool split_sources_finished = factory->split_sources_finished_event();
    return active_inputs_empty || split_sources_finished || has_full_events();
}

// With random-append split morsels, a driver whose morsel queue is empty is not finished until every split
// source morsel of the scan is reported as finished, which a chunk source does at EOF or when it is closed.
// A finishing operator (e.g. a shared LIMIT is reached) reads none of its split sources anymore, but it closes an
// idle chunk source only when the driver is finalized, and never picks up the morsels left in its queue. Driver 0
// is finalized only after the other drivers send EOS, so the split sources must be finished here, or the drivers
// wait for each other. The defer wakes the other drivers after the last report (see mark_split_source_morsel_finished()).
Status ConnectorScanOperator::set_finishing(RuntimeState* state) {
    auto notify = scan_defer_notify(this);
    RETURN_IF_ERROR(ScanOperator::set_finishing(state));
    auto* morsel_queue_factory = _source_factory()->morsel_queue_factory();
    if (state == nullptr || _morsel_queue == nullptr || morsel_queue_factory == nullptr ||
        !morsel_queue_factory->enable_random_append_split_morsel()) {
        return Status::OK();
    }

    {
        // As in close(): a running IO task closes its chunk source when it ends, because this operator is finished.
        std::lock_guard guard(_task_mutex);
        for (size_t i = 0; i < _chunk_sources.size(); ++i) {
            if (!_is_io_task_running[i]) {
                _close_chunk_source_unlocked(state, i);
            }
        }
    }

    // Decide for every morsel before reporting any of them: has_more_from_split() turns false after the last one.
    int64_t num_unread_split_sources = 0;
    while (!_morsel_queue->empty()) {
        auto maybe_morsel = _morsel_queue->try_get();
        if (!maybe_morsel.ok() || maybe_morsel.value() == nullptr) {
            LOG_IF(WARNING, !maybe_morsel.ok())
                    << "drain morsel queue failed, fragment_instance_id=" << print_id(state->fragment_instance_id())
                    << ", error=" << maybe_morsel.status().to_string();
            break;
        }
        auto* scan_morsel = down_cast<ScanMorsel*>(maybe_morsel.value().get());
        num_unread_split_sources += can_generate_split_tasks(scan_morsel, _morsel_queue) ? 1 : 0;
    }
    for (int64_t i = 0; i < num_unread_split_sources; ++i) {
        Status status = mark_split_source_morsel_finished();
        LOG_IF(WARNING, !status.ok()) << "mark split source morsel finished failed, fragment_instance_id="
                                      << print_id(state->fragment_instance_id()) << ", error=" << status.to_string();
    }
    return Status::OK();
}

Status ConnectorScanOperator::append_morsels(std::vector<MorselPtr>&& morsels) {
    SplitMorselTicketChecker* ticket_checker = _ticket_checker.get();
    if (ticket_checker != nullptr) {
        int64_t cached_owner_id = -1;
        for (const MorselPtr& morsel : morsels) {
            if (!morsel->has_owner_id()) continue;
            int64_t owner_id = morsel->owner_id();
            if (owner_id != cached_owner_id) {
                cached_owner_id = owner_id;
                ticket_checker->more_tickets(cached_owner_id);
            }
        }
    }

    auto* morsel_queue_factory = _source_factory()->morsel_queue_factory();
    if (morsel_queue_factory != nullptr && morsel_queue_factory->enable_random_append_split_morsel()) {
        int64_t split_source_count = 0;
        for (const auto& morsel : morsels) {
            split_source_count += can_generate_split_tasks(down_cast<ScanMorsel*>(morsel.get()), _morsel_queue) ? 1 : 0;
        }
        morsel_queue_factory->add_split_source_morsels(split_source_count);
    }
    if (morsel_queue_factory != nullptr && morsel_queue_factory->size() > 1 &&
        morsel_queue_factory->enable_random_append_split_morsel()) {
        auto notify = defer_notify([&]() { return true; });
        for (auto& morsel : morsels) {
            Morsels one;
            one.emplace_back(std::move(morsel));
            ASSIGN_OR_RETURN(int driver_seq, morsel_queue_factory->next_driver_seq());
            RETURN_IF_ERROR(morsel_queue_factory->append_morsels(driver_seq, std::move(one)));
        }
        return Status::OK();
    }

    RETURN_IF_ERROR(_morsel_queue->append_morsels(std::move(morsels)));
    return Status::OK();
}

Status ConnectorScanOperator::mark_split_source_morsel_finished() {
    auto* factory = down_cast<ConnectorScanOperatorFactory*>(_factory);
    const bool had_more_from_split = _morsel_queue->has_more_from_split();
    RETURN_IF_ERROR(factory->mark_split_source_morsel_finished());
    // The last report clears has_more_from_split of every queue, which finishes the scan of a sibling driver that
    // only waited for it, and nothing else wakes a sibling that is parked in the event scheduler. A report may run
    // under _task_mutex, so it only records the event; the operator wakes the other drivers after releasing its
    // locks (see need_notify_all()).
    if (had_more_from_split && !_morsel_queue->has_more_from_split() && !_destroying) {
        factory->set_split_sources_finished_event();
    }
    return Status::OK();
}

int64_t ConnectorScanOperator::get_scan_table_id() const {
    auto* scan_node = down_cast<ConnectorScanNode*>(_scan_node);

    if (scan_node->connector_type() != connector::ConnectorType::LAKE) {
        return -1;
    }

    const auto& tuple_ids = scan_node->get_tuple_ids();
    if (tuple_ids.empty()) {
        return -1;
    }

    TupleId tuple_id = tuple_ids[0];
    const TupleDescriptor* tuple_desc = get_factory()->runtime_state()->desc_tbl().get_tuple_descriptor(tuple_id);
    if (tuple_desc != nullptr && tuple_desc->table_desc() != nullptr) {
        return tuple_desc->table_desc()->table_id();
    }

    return -1;
}

// ==================== ConnectorChunkSource ====================
ConnectorChunkSource::ConnectorChunkSource(ScanOperator* op, RuntimeProfile* runtime_profile, MorselPtr&& morsel,
                                           ConnectorScanNode* scan_node, BalancedChunkBuffer& chunk_buffer,
                                           bool enable_adaptive_io_tasks, std::stop_token scan_stop)
        : ChunkSource(op, runtime_profile, std::move(morsel), chunk_buffer),
          _scan_node(scan_node),
          _limit(scan_node->limit()),
          _runtime_in_filters(op->runtime_in_filters()),
          _runtime_bloom_filters(op->get_factory()->get_runtime_bloom_filters()),
          _enable_adaptive_io_tasks(enable_adaptive_io_tasks) {
    _conjunct_ctxs = scan_node->conjunct_ctxs();
    for (auto* filter : _runtime_in_filters) {
        // Filters on heavy-expression slots run in ChunkSource once those slots are materialized.
        if (!scan_node->uses_heavy_expr_slot(filter)) {
            _conjunct_ctxs.push_back(filter);
        }
    }
    auto* scan_morsel = (ScanMorsel*)_morsel.get();
    TScanRange* scan_range = scan_morsel->get_scan_range();
    ScanSplitContext* split_context = scan_morsel->get_split_context();
    // A split source morsel means this morsel can potentially produce split tasks.
    // Root morsels produce first-level split tasks; Lake prepared initial coarse
    // morsels can produce refined child tasks.
    _is_split_source_morsel = can_generate_split_tasks(scan_morsel, op->morsel_queue());

    _data_source = scan_node->data_source_provider()->create_data_source(*scan_range);
    _data_source->set_scan_stop_token(std::move(scan_stop));
    _data_source->set_driver_sequence(op->get_driver_sequence());
    _data_source->set_split_context(split_context);

    _data_source->set_morsel(scan_morsel);
    _data_source->set_predicates(_conjunct_ctxs);
    _data_source->set_runtime_filters(_runtime_bloom_filters);
    _data_source->set_read_limit(_limit);
    _data_source->set_runtime_profile(runtime_profile);
    _data_source->update_has_any_predicate();
    if (_data_source->can_wait_for_input()) {
        _input_waiting = std::make_shared<std::atomic<bool>>(false);
    }
}

// The input is empty for now and something else fills it, such as the pipe of a Kafka scan range: instead of the
// operator running IO tasks that keep finding it empty, the source waits until it becomes readable, which wakes the
// operator.
void ConnectorChunkSource::_wait_for_input() {
    if (_input_waiting == nullptr) {
        return;
    }
    // set first, since the callback may run before wait_for_input() returns
    _input_waiting->store(true, std::memory_order_release);
    if (!_data_source->wait_for_input(_scan_op->input_ready_callback(_input_waiting))) {
        // readable already, so the next IO task reads it at once
        _input_waiting->store(false, std::memory_order_release);
    }
}

ConnectorChunkSource::~ConnectorChunkSource() {
    if (_runtime_state != nullptr) {
        close(_runtime_state);
    }
}

Status ConnectorChunkSource::prepare(RuntimeState* state) {
    RETURN_IF_ERROR(ChunkSource::prepare(state));
    _runtime_state = state;
    RETURN_IF_ERROR(_data_source->parse_runtime_filters(state));
    return Status::OK();
}

bool ConnectorChunkSource::has_reusable_state() const {
    return _status.is_end_of_file() && !_is_split_source_morsel && _morsel != nullptr && _data_source != nullptr &&
           _data_source->has_reusable_state();
}

bool ConnectorChunkSource::can_reuse_with(Morsel& morsel) const {
    return _data_source != nullptr && _data_source->can_reuse_with(morsel);
}

Status ConnectorChunkSource::reuse(RuntimeState* state, MorselPtr&& morsel) {
    if (morsel == nullptr || _data_source == nullptr) {
        return Status::NotSupported("connector chunk source reuse is not supported");
    }

    _reset_reuse_state(state, std::move(morsel));
    return _data_source->reuse(state, _morsel.get());
}

void ConnectorChunkSource::_reset_reuse_state(RuntimeState* state, MorselPtr&& morsel) {
    _morsel = std::move(morsel);
    _runtime_state = state;
    _opened = false;
    _closed = false;
    _is_split_source_morsel = false;
    _split_source_morsel_reported = false;
    _chunk_rows_read = 0;
    _recent_chunk_mem_bytes = 0;
    _mem_alloc_failed_count = 0;
    _cpu_time_spent_ns = 0;
    _scan_rows_num = 0;
    _scan_bytes = 0;
    _scan_audit_counters = ScanAuditCounters{};
    _reported_scan_audit_counters = ScanAuditCounters{};
    _io_time_spent_ns = 0;
    _status = Status::OK();
    _reach_limit.store(false);
    _ck_acc.reset_state();
    unpin_chunk_token();
}

void ConnectorChunkSource::release_for_reuse(RuntimeState* state) {
    // Flush this pass's scan rows/bytes to catalog metrics before parking (mirrors close(), which the
    // parked source skips); must precede _data_source->release_for_reuse() which zeros the read counters.
    _update_catalog_metrics();
    if (_enable_adaptive_io_tasks) {
        MemTracker* mem_tracker = state->query_ctx()->connector_scan_mem_tracker();
        mem_tracker->release(_request_mem_tracker_bytes);
        _request_mem_tracker_bytes = 0;

        ConnectorScanOperatorIOTasksMemLimiter* limiter = _get_io_tasks_mem_limiter();
        limiter->update_running_chunk_source_count(-1);
    }

    _data_source->release_for_reuse(state);
    _scan_audit_counters = _data_source->scan_audit_counters();
    _opened = false;
    _closed = true;
    _status = Status::EndOfFile("");
    unpin_chunk_token();
}

const std::string ConnectorChunkSource::get_custom_coredump_msg() const {
    return _data_source->get_custom_coredump_msg();
}

ConnectorScanOperatorIOTasksMemLimiter* ConnectorChunkSource::_get_io_tasks_mem_limiter() const {
    auto* f = down_cast<ConnectorScanOperatorFactory*>(_scan_op->get_factory());
    return f->_io_tasks_mem_limiter;
}

Status ConnectorChunkSource::_report_split_source_morsel_finished_once() {
    if (!_is_split_source_morsel || _split_source_morsel_reported) {
        return Status::OK();
    }

    auto* scan_op = down_cast<ConnectorScanOperator*>(_scan_op);
    RETURN_IF_ERROR(scan_op->mark_split_source_morsel_finished());
    _split_source_morsel_reported = true;
    return Status::OK();
}

Status ConnectorChunkSource::_publish_generated_split_tasks(RuntimeState* state) {
    std::vector<ScanSplitContextPtr> split_tasks;
    _data_source->get_split_tasks(&split_tasks);
    if (split_tasks.empty()) {
        return Status::OK();
    }

    auto* scan_op = down_cast<ConnectorScanOperator*>(_scan_op);
    auto* current_morsel = down_cast<ScanMorsel*>(_morsel.get());
    VLOG_OPERATOR << "get_split_tasks. query_id = " << print_id(state->query_id())
                  << ", op_id = " << _scan_op->get_plan_node_id() << "/" << _scan_op->get_driver_sequence()
                  << ", split_tasks = " << split_tasks.size();

    std::vector<MorselPtr> split_morsels;
    if (current_morsel->is_last_split()) {
        split_tasks.back()->set_last_split(true);
    }

    for (auto& t : split_tasks) {
        std::unique_ptr<ScanMorsel> m =
                std::make_unique<ScanMorsel>(current_morsel->get_plan_node_id(), *current_morsel->get_scan_range());
        m->set_split_context(std::move(t));
        split_morsels.emplace_back(std::move(m));
    }

    return scan_op->append_morsels(std::move(split_morsels));
}

bool ConnectorChunkSource::_should_publish_generated_split_tasks_after_open() const {
    auto* current_morsel = down_cast<ScanMorsel*>(_morsel.get());
    if (current_morsel == nullptr) {
        return false;
    }
    const auto* split_context = dynamic_cast<const LakeSplitContext*>(current_morsel->get_split_context());
    return split_context != nullptr && split_context->is_prepared_physical_split() &&
           split_context->rowid_range_source == LakeSplitContext::RowidRangeSource::INITIAL_COARSE;
}

void ConnectorChunkSource::close(RuntimeState* state) {
    if (_closed) return;

    _update_catalog_metrics();

    // Ensure split-source completion is reported even when this chunk source
    // exits through non-EOF paths (cancel/close/error/limit reach).
    Status report_status = _report_split_source_morsel_finished_once();
    LOG_IF(WARNING, !report_status.ok()) << "mark split source morsel finished failed, fragment_instance_id="
                                         << print_id(state->fragment_instance_id())
                                         << ", error=" << report_status.to_string();

    if (_enable_adaptive_io_tasks) {
        MemTracker* mem_tracker = state->query_runtime_state()->connector_scan_mem_tracker();
        mem_tracker->release(_request_mem_tracker_bytes);

        ConnectorScanOperatorIOTasksMemLimiter* limiter = _get_io_tasks_mem_limiter();
        limiter->update_running_chunk_source_count(-1);

        bool need_update = true;
        int64_t data_source_mem_bytes = _data_source->estimated_mem_usage();
        // 1. if this data source can estimate memory usage but estimated mem usage == 0
        // it means in this chunk source, estimated memory usage is not available, then we don't update
        // 2. but if this data sourcen can not estimate memory usage, we will use default mem usage
        // in following code. We can adjust chunk mem usage.
        if (data_source_mem_bytes == 0 && _data_source->can_estimate_mem_usage()) {
            need_update = false;
        }

        int64_t chunk_source_mem_bytes = 0;
        if (need_update) {
            if (data_source_mem_bytes == 0) {
                data_source_mem_bytes = limiter->get_data_source_mem_bytes();
            }
            chunk_source_mem_bytes = data_source_mem_bytes + _recent_chunk_mem_bytes;
            limiter->update_chunk_source_mem_bytes(chunk_source_mem_bytes);
        }

        [[maybe_unused]] auto build_debug_string = [&]() {
            std::stringstream ss;
            ss << "try_mem_tracker. query_id = " << print_id(state->query_id())
               << ", op_id = " << _scan_op->get_plan_node_id() << "/" << _scan_op->get_driver_sequence()
               << ", release. this = " << (void*)this << ", request mem bytes = " << _request_mem_tracker_bytes
               << ", chunk source mem bytes = " << chunk_source_mem_bytes
               << ", recent chunk mem bytes = " << _recent_chunk_mem_bytes
               << ", data source mem usage = " << data_source_mem_bytes;
            return ss.str();
        };
        VLOG_OPERATOR << build_debug_string();
    }

    {
        connector::DataSource::Profile profile;
        profile.mem_alloc_failed_count = _mem_alloc_failed_count;
        _data_source->update_profile(profile);
    }
    _closed = true;
    _data_source->close(state);
    _scan_audit_counters = _data_source->scan_audit_counters();
}

Status ConnectorChunkSource::_open_data_source(RuntimeState* state, bool* mem_alloc_failed) {
    if (_opened) {
        return Status::OK();
    }

    ConnectorScanOperator* scan_op = down_cast<ConnectorScanOperator*>(_scan_op);
    if (scan_op->enable_adaptive_io_tasks()) {
        ConnectorScanOperatorIOTasksMemLimiter* limiter = _get_io_tasks_mem_limiter();
        MemTracker* mem_tracker = state->query_runtime_state()->connector_scan_mem_tracker();

        [[maybe_unused]] auto build_debug_string = [&](const std::string& action) {
            std::stringstream ss;
            ss << "try_mem_tracker. query_id = " << print_id(state->query_id())
               << ", op_id = " << _scan_op->get_plan_node_id() << "/" << _scan_op->get_driver_sequence() << ", "
               << action << ". this = " << (void*)this << ", value = " << _request_mem_tracker_bytes
               << ", running = " << limiter->update_running_chunk_source_count(0);
            return ss.str();
        };

        int retry = 3;
        while (retry > 0) {
            retry--;
            *mem_alloc_failed = false;
            _request_mem_tracker_bytes = limiter->get_chunk_source_mem_bytes();
            if (mem_tracker->try_consume(_request_mem_tracker_bytes) == nullptr) {
                break;
            }
            *mem_alloc_failed = true;
            sched_yield();
        }

        if (*mem_alloc_failed) {
            // if this is the only running chunk source of this scan node
            // we have to let it run to avoid deadlock of data flow.
            // and in this case, memory is over-committed.
            int64_t running = limiter->update_running_chunk_source_count(1);
            if (running == 0) {
                *mem_alloc_failed = false;
                mem_tracker->consume(_request_mem_tracker_bytes);
            } else {
                limiter->update_running_chunk_source_count(-1);
                VLOG_OPERATOR << build_debug_string("alloc failed");
                _request_mem_tracker_bytes = 0;
                return Status::OK();
            }
        } else {
            limiter->update_running_chunk_source_count(1);
        }
        VLOG_OPERATOR << build_debug_string("consume");
    }
    RETURN_IF_ERROR(_data_source->open(state));
    if (_should_publish_generated_split_tasks_after_open()) {
        RETURN_IF_ERROR(_publish_generated_split_tasks(state));
    }
    if (!_data_source->has_any_predicate() && _limit != -1 && _limit < state->chunk_size()) {
        _ck_acc.set_max_size(_limit);
    } else {
        _ck_acc.set_max_size(state->chunk_size());
    }

    _opened = true;

    return Status::OK();
}

Status ConnectorChunkSource::_read_chunk(RuntimeState* state, ChunkPtr* chunk) {
    ConnectorScanOperator* scan_op = down_cast<ConnectorScanOperator*>(_scan_op);
    ConnectorScanOperatorAdaptiveProcessor& P = *(scan_op->adaptive_processor());

    DeferOp defer_op([&]() { P.last_chunk_souce_finish_timestamp = GetCurrentTimeMicros(); });
    auto is_terminal_status = [](const Status& st) {
        return st.is_end_of_file() || st.is_cancelled() || (!st.ok() && !st.is_time_out() && !st.is_eagain());
    };

    Status ret = [&]() -> Status {
        int64_t total_time_ns = 0;
        int64_t delta_io_time_ns = 0;
        int64_t delta_scan_bytes = 0;
        {
            SCOPED_RAW_TIMER(&total_time_ns);
            int64_t prev_io_time_ns = get_io_time_spent();
            int64_t prev_scan_bytes = get_scan_bytes();

            bool mem_alloc_failed = false;
            RETURN_IF_ERROR(_open_data_source(state, &mem_alloc_failed));
            if (mem_alloc_failed) {
                _mem_alloc_failed_count += 1;
                return Status::EAgain("");
            }
            if (state->is_cancelled()) {
                return Status::Cancelled("canceled state");
            }

            // Improve for select * from table limit x, x is small
            if (_reach_eof()) {
                _reach_limit.store(true);
                return Status::EndOfFile("limit reach");
            }

            while (_status.ok()) {
                ChunkPtr tmp;
                _status = _data_source->get_next(state, &tmp);
                if (_status.ok()) {
                    if (tmp->num_rows() == 0) continue;
                    _ck_acc.push(tmp);
                    if (_ck_acc.has_output()) break;
                } else if (!_status.is_end_of_file()) {
                    if (_status.is_time_out()) {
                        Status t = _status;
                        _status = Status::OK();
                        _wait_for_input();
                        return t;
                    } else {
                        return _status;
                    }
                } else {
                    _ck_acc.finalize();
                    DCHECK(_status.is_end_of_file());
                }
            }

            DCHECK(_status.ok() || _status.is_end_of_file());
            _scan_rows_num = _data_source->raw_rows_read();
            _scan_bytes = _data_source->num_bytes_read();
            _scan_audit_counters = _data_source->scan_audit_counters();
            _cpu_time_spent_ns = _data_source->cpu_time_spent();
            _io_time_spent_ns = _data_source->io_time_spent();
            delta_io_time_ns = _io_time_spent_ns - prev_io_time_ns;
            delta_scan_bytes = _scan_bytes - prev_scan_bytes;
        }

        if (_ck_acc.has_output()) {
            *chunk = std::move(_ck_acc.pull());
            P.cs_total_running_time += total_time_ns;
            P.cs_total_io_time += delta_io_time_ns;
            P.cs_total_scan_bytes += delta_scan_bytes;
            _chunk_rows_read += (*chunk)->num_rows();
            const int64_t chunk_mem_bytes = (*chunk)->memory_usage();
            // Seed on the first chunk, otherwise it would take several chunks to climb off zero and
            // the estimate would understate a chunk source that only produces a couple of chunks.
            if (_recent_chunk_mem_bytes == 0) {
                _recent_chunk_mem_bytes = chunk_mem_bytes;
            } else {
                _recent_chunk_mem_bytes += (chunk_mem_bytes - _recent_chunk_mem_bytes) / kRecentChunkMemBytesWeight;
            }
            _chunk_buffer.update_limiter(chunk->get());
            return Status::OK();
        }
        _ck_acc.reset();

        RETURN_IF_ERROR(_publish_generated_split_tasks(state));
        return Status::EndOfFile("");
    }();

    if (is_terminal_status(ret)) {
        RETURN_IF_ERROR(_report_split_source_morsel_finished_once());
    }
    return ret;
}

void ConnectorChunkSource::_update_catalog_metrics() {
    auto* catalog_metrics = CatalogScanMetrics::instance();
    if (catalog_metrics == nullptr || _scan_node == nullptr) {
        return;
    }

    const std::string& catalog_type = _scan_node->catalog_type();
    if (catalog_type.empty()) {
        return;
    }

    catalog_metrics->update_scan_bytes(catalog_type, _scan_bytes);
    catalog_metrics->update_scan_rows(catalog_type, _scan_rows_num);

    // files_scan metrics from data source
    if (_data_source != nullptr) {
        catalog_metrics->update_files_scan_bytes_read(catalog_type, _data_source->num_bytes_read());
        catalog_metrics->update_files_scan_rows_return(catalog_type, _data_source->num_rows_read());
    }
}

} // namespace starrocks::pipeline
