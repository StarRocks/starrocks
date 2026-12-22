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

#include "exec/pipeline/scan/scan_operator.h"

#include "base/concurrency/race_detect.h"
#include "base/failpoint/fail_point.h"
#include "base/time/time.h"
#include "column/chunk.h"
#include "common/config_exec_flow_fwd.h"
#include "common/runtime_profile.h"
#include "common/status.h"
#include "common/statusor.h"
#include "compute_env/pipeline/pipeline_timer_context.h"
#include "compute_env/query/query_remote_read.h"
#include "compute_env/workgroup/scan_executor.h"
#include "compute_env/workgroup/work_group.h"
#include "exec/exec_env.h"
#include "exec/olap_scan_node.h"
#include "exec/pipeline/exec_node_pipeline_adapter.h"
#include "exec/pipeline/fragment_context.h"
#include "exec/pipeline/limit_operator.h"
#include "exec/pipeline/pipeline_builder.h"
#include "exec/pipeline/pipeline_builder_operators.h"
#include "exec/pipeline/query_context.h"
#include "exec/pipeline/scan/connector_scan_operator.h"
#include "exec/pipeline/scan/morsel_queue_factory.h"
#include "exec/runtime/query_context_manager.h"
#include "exec/runtime/schedule/common.h"
#include "exprs/expr_executor.h"
#include "gutil/casts.h"
#include "runtime/current_thread.h"
#include "runtime/service_contexts.h"
#include "runtime/time_guard.h"

namespace starrocks::pipeline {

namespace {
// The pipeline timer used to wake a throttled scan driver when its TopN back-pressure window ends.
// Mirrors wait_operator.cpp: the timer lives on the per-query ExecutionEnv, reached through the
// runtime state's query-execution services (FragmentContext exposes no direct accessor).
PipelineTimer* scan_pipeline_timer(RuntimeState* state) {
    const auto* services = state == nullptr ? nullptr : state->query_execution_services();
    if (services == nullptr || services->execution == nullptr) {
        return nullptr;
    }
    return services->execution->pipeline_timer;
}
} // namespace

// ========== ScanOperator ==========

ScanOperator::ScanOperator(OperatorFactory* factory, int32_t id, int32_t driver_sequence, int32_t dop,
                           ScanNode* scan_node)
        : SourceOperator(factory, id, scan_node->name(), scan_node->id(), false, driver_sequence),
          _scan_node(scan_node),
          _dop(dop),
          _output_chunk_by_bucket(scan_node->output_chunk_by_bucket()),
          _io_tasks_per_scan_operator(scan_node->io_tasks_per_scan_operator()),
          _is_asc(scan_node->is_asc_hint()),
          _chunk_source_profiles(_io_tasks_per_scan_operator),
          _is_io_task_running(_io_tasks_per_scan_operator),
          _chunk_sources(_io_tasks_per_scan_operator) {
    for (auto i = 0; i < _io_tasks_per_scan_operator; i++) {
        _chunk_source_profiles[i] = std::make_shared<RuntimeProfile>(strings::Substitute("ChunkSource$0", i));
    }
}

ScanOperator::~ScanOperator() {
    auto* state = get_factory()->runtime_state();
    if (state == nullptr) {
        return;
    }

    _destroying = true;
    for (size_t i = 0; i < _chunk_sources.size(); i++) {
        _close_chunk_source(state, i);
    }
}

Status ScanOperator::prepare(RuntimeState* state) {
    DCHECK(_scan_executor != nullptr);

    RETURN_IF_ERROR(SourceOperator::prepare(state));

    _unique_metrics->add_info_string("MorselQueueType", _morsel_queue->name());
    auto num_heavy_exprs = down_cast<ScanOperatorFactory*>(_factory)->scan_node()->get_heavy_expr_ctxs().size();
    _unique_metrics->add_info_string("NumHeavyExprs", std::to_string(num_heavy_exprs));
    _peak_buffer_size_counter = _unique_metrics->AddHighWaterMarkCounter(
            "PeakChunkBufferSize", TUnit::UNIT,
            RuntimeProfile::Counter::create_strategy(TUnit::UNIT, TCounterMergeType::SKIP_ALL),
            RuntimeProfile::ROOT_COUNTER);

    _peak_buffer_memory_usage = _unique_metrics->AddHighWaterMarkCounter(
            "PeakChunkBufferMemoryUsage", TUnit::BYTES,
            RuntimeProfile::Counter::create_strategy(TUnit::BYTES, TCounterMergeType::SKIP_ALL),
            RuntimeProfile::ROOT_COUNTER);

    _morsels_counter = ADD_COUNTER(_unique_metrics, "MorselsCount", TUnit::UNIT);
    _submit_task_counter = ADD_COUNTER(_unique_metrics, "SubmitTaskCount", TUnit::UNIT);
    _peak_scan_task_queue_size_counter = _unique_metrics->AddHighWaterMarkCounter(
            "PeakScanTaskQueueSize", TUnit::UNIT, RuntimeProfile::Counter::create_strategy(TUnit::UNIT));
    _peak_io_tasks_counter = _unique_metrics->AddHighWaterMarkCounter(
            "PeakIOTasks", TUnit::UNIT, RuntimeProfile::Counter::create_strategy(TCounterAggregateType::AVG));

    _prepare_chunk_source_timer = ADD_TIMER(_unique_metrics, "PrepareChunkSourceTime");
    _submit_io_task_timer = ADD_TIMER(_unique_metrics, "SubmitTaskTime");

    const bool fe_enable_back_pressure = _scan_node->is_enable_topn_filter_back_pressure();
    // FE suppresses back-pressure for this scan when the TopN RF only reaches it across a
    // non-aggregation deterministic pipeline breaker (blocking sort, analytic/window): the RF can't
    // arrive while the scan is still reading, so throttling would only stall it.
    if ((fe_enable_back_pressure || _self_enable_topn_back_pressure(state)) &&
        !_scan_node->is_topn_filter_back_pressure_disabled()) {
        if (auto* runtime_filters = get_factory()->get_runtime_bloom_filters(); runtime_filters != nullptr) {
            auto has_topn_filters =
                    std::any_of(runtime_filters->descriptors().begin(), runtime_filters->descriptors().end(),
                                [](const auto& e) { return e.second->is_stream_build_filter(); });
            if (has_topn_filters) {
                if (fe_enable_back_pressure) {
                    // FE-driven path: honor the per-scan-node throttle parameters sent over thrift.
                    _topn_filter_back_pressure = std::make_unique<TopnRfBackPressure>(
                            0.1, _scan_node->get_back_pressure_throttle_time_upper_bound(),
                            _scan_node->get_back_pressure_max_rounds(), _scan_node->get_back_pressure_throttle_time(),
                            _scan_node->get_back_pressure_num_rows());
                } else {
                    // Lake/connector self-enabled path: throttle parameters are session-tunable via
                    // TQueryOptions (defaults match the tuned values).
                    const auto& opts = state->query_options();
                    const int64_t upper_bound_ms = opts.__isset.topn_back_pressure_throttle_time_upper_bound_ms
                                                           ? opts.topn_back_pressure_throttle_time_upper_bound_ms
                                                           : 100;
                    const int max_rounds =
                            opts.__isset.topn_back_pressure_max_rounds ? opts.topn_back_pressure_max_rounds : 8;
                    const int64_t throttle_time_ms = opts.__isset.topn_back_pressure_throttle_time_ms
                                                             ? opts.topn_back_pressure_throttle_time_ms
                                                             : 8;
                    const int64_t num_rows =
                            opts.__isset.topn_back_pressure_num_rows ? opts.topn_back_pressure_num_rows : 1024;
                    _topn_filter_back_pressure = std::make_unique<TopnRfBackPressure>(
                            0.1, upper_bound_ms, max_rounds, throttle_time_ms, static_cast<size_t>(num_rows));
                }
                const auto& query_options = state->query_options();
                _topn_back_pressure_io_tasks = query_options.__isset.topn_filter_back_pressure_io_tasks
                                                       ? query_options.topn_filter_back_pressure_io_tasks
                                                       : 1;
                if (_topn_back_pressure_io_tasks > 0) {
                    _register_topn_rf_arrival_wakeup(state);
                }
            }
        }
    }
    RETURN_IF_ERROR(do_prepare(state));
    return Status::OK();
}

// Wakes the operator for its chunk sources whose input became readable, from whatever thread made it readable. The
// operator detaches it when it closes, and from then on a wake-up only clears the waiting flag.
class ScanOperator::InputReadyWaker {
public:
    explicit InputReadyWaker(ScanOperator* op) : _op(op) {}

    void wake(std::atomic<bool>* waiting) {
        std::lock_guard guard(_lock);
        waiting->store(false, std::memory_order_release);
        if (_op != nullptr) {
            // notifies when it goes out of scope, before the lock is released: the operator stays open meanwhile
            auto notify = scan_defer_notify(_op);
        }
    }

    void detach() {
        std::lock_guard guard(_lock);
        _op = nullptr;
    }

private:
    std::mutex _lock;
    ScanOperator* _op;
};

std::function<void()> ScanOperator::input_ready_callback(std::shared_ptr<std::atomic<bool>> waiting) {
    std::shared_ptr<InputReadyWaker> waker;
    {
        std::lock_guard guard(_input_ready_waker_lock);
        if (_input_ready_waker == nullptr) {
            _input_ready_waker = std::make_shared<InputReadyWaker>(_input_ready_waker_detached ? nullptr : this);
        }
        waker = _input_ready_waker;
    }
    return [waker = std::move(waker), waiting = std::move(waiting)]() { waker->wake(waiting.get()); };
}

void ScanOperator::close(RuntimeState* state) {
    {
        // An input that becomes readable from now on must not touch the operator. Not under _task_mutex: a wake-up
        // holds the waker's lock while has_output() takes _task_mutex.
        std::lock_guard guard(_input_ready_waker_lock);
        _input_ready_waker_detached = true;
        if (_input_ready_waker != nullptr) {
            _input_ready_waker->detach();
        }
    }
    // For the running io task, we close its chunk sources in ~ScanOperator not in ScanOperator::close.
    for (size_t i = 0; i < _chunk_sources.size(); i++) {
        std::lock_guard guard(_task_mutex);
        if (!_is_io_task_running[i]) {
            _close_chunk_source_unlocked(state, i);
        }
    }

    _default_buffer_capacity_counter = ADD_COUNTER_SKIP_MERGE(_unique_metrics, "DefaultChunkBufferCapacity",
                                                              TUnit::UNIT, TCounterMergeType::SKIP_ALL);
    COUNTER_SET(_default_buffer_capacity_counter, static_cast<int64_t>(default_buffer_capacity()));
    _buffer_capacity_counter =
            ADD_COUNTER_SKIP_MERGE(_unique_metrics, "ChunkBufferCapacity", TUnit::UNIT, TCounterMergeType::SKIP_ALL);
    COUNTER_SET(_buffer_capacity_counter, static_cast<int64_t>(buffer_capacity()));

    _tablets_counter =
            ADD_COUNTER_SKIP_MERGE(_unique_metrics, "TabletCount", TUnit::UNIT, TCounterMergeType::SKIP_FIRST_MERGE);
    COUNTER_SET(_tablets_counter,
                static_cast<int64_t>(_source_factory()->morsel_queue_factory()->num_original_morsels()));

    _merge_chunk_source_profiles(state);

    if (_bp_throttle_timer != nullptr) {
        if (auto* timer = scan_pipeline_timer(state); timer != nullptr) {
            _bp_throttle_timer->unschedule_and_join(timer);
        }
        _bp_throttle_timer.reset();
    }

    do_close(state);
    Operator::close(state);
}

void ScanOperator::_arm_back_pressure_throttle_timer() const {
    auto* factory = get_factory();
    auto* state = factory != nullptr ? factory->runtime_state() : nullptr;
    if (state == nullptr || !state->enable_event_scheduler()) {
        return;
    }
    const int64_t deadline = _topn_filter_back_pressure->current_throttle_deadline();
    if (deadline <= 0 || deadline == _bp_throttle_timer_deadline) {
        // Not throttling, or a timer is already armed for this window.
        return;
    }
    auto* timer = scan_pipeline_timer(state);
    if (timer == nullptr) {
        return;
    }
    if (_bp_throttle_timer != nullptr) {
        _bp_throttle_timer->unschedule_and_join(timer);
    }
    const int64_t now_ms =
            std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now().time_since_epoch())
                    .count();
    const int64_t delay_ns = std::max<int64_t>(0, deadline - now_ms) * 1000000;
    auto timer_task = std::make_shared<RFScanWaitTimeout>(false);
    timer_task->add_observer(state, observer());
    const timespec abstime = butil::nanoseconds_from_now(delay_ns);
    WARN_IF_ERROR(timer->schedule(timer_task.get(), abstime), "schedule topn back-pressure throttle timer");
    _bp_throttle_timer = std::move(timer_task);
    _bp_throttle_timer_deadline = deadline;
}

bool ScanOperator::_topn_runtime_filter_arrived() const {
    auto* runtime_filters = get_factory()->get_runtime_bloom_filters();
    if (runtime_filters == nullptr) {
        return false;
    }
    for (const auto& [_, desc] : runtime_filters->descriptors()) {
        if (desc->is_stream_build_filter() && desc->runtime_filter(_runtime_filter_probe_sequence) != nullptr) {
            return true;
        }
    }
    return false;
}

void ScanOperator::_register_topn_rf_arrival_wakeup(RuntimeState* state) {
    auto* driver_observer = observer();
    if (!state->enable_event_scheduler() || driver_observer == nullptr) {
        return;
    }
    _topn_rf_wakeup_armed = std::make_shared<std::atomic<bool>>(false);
    for (const auto& [_, desc] : get_factory()->get_runtime_bloom_filters()->descriptors()) {
        if (desc->is_stream_build_filter()) {
            desc->add_observer(state, [driver_observer, armed = _topn_rf_wakeup_armed]() {
                if (armed->exchange(false)) {
                    driver_observer->source_trigger();
                }
            });
        }
    }
}

int ScanOperator::_topn_back_pressure_io_task_limit() const {
    if (_topn_filter_back_pressure == nullptr || _topn_back_pressure_io_tasks <= 0 || _topn_runtime_filter_arrived() ||
        _topn_filter_back_pressure->is_pass_through()) {
        return 0;
    }
    return _topn_back_pressure_io_tasks;
}

bool ScanOperator::_self_enable_topn_back_pressure(RuntimeState* state) const {
    // Self-enable TopN back-pressure for any scan that a TopN RF targets, even when the FE
    // topn_filter_back_pressure_mode is 0. Gated by the enable_topn_filter_back_pressure session
    // variable (default true); applies to both shared-nothing olap and shared-data lake/connector.
    const auto* opts = state == nullptr ? nullptr : &state->query_options();
    return opts == nullptr || !opts->__isset.enable_topn_filter_back_pressure || opts->enable_topn_filter_back_pressure;
}

size_t ScanOperator::_buffer_unplug_threshold() const {
    size_t threshold = buffer_capacity() / _dop / 2;
    threshold = std::max<size_t>(1, std::min<size_t>(kIOTaskBatchSize, threshold));
    return threshold;
}

bool ScanOperator::is_running_all_io_tasks() const {
    return _num_running_io_tasks >= _io_tasks_per_scan_operator;
}

bool ScanOperator::has_output() const {
    if (_is_finished) {
        return false;
    }
    // if storage layer returns an error, we should make sure `pull_chunk` has a chance to get it
    if (!_get_scan_status().ok()) {
        return true;
    }

    if (_topn_filter_back_pressure != nullptr && _topn_runtime_filter_arrived()) {
        _topn_filter_back_pressure->notify_rf_arrived();
    }
    if (!_morsel_queue->empty() && _topn_filter_back_pressure && _topn_filter_back_pressure->should_throttle()) {
        _arm_back_pressure_throttle_timer();
        return false;
    }

    // Try to buffer enough chunks for exec thread, to reduce scheduling overhead.
    // It's like the Linux Block-Scheduler's Unplug algorithm, so we just name it unplug.
    // The default threshould of unpluging is BufferCapacity/DOP/4, and its range is [1, 16]
    // The overall strategy:
    // 1. If enough buffered chunks: pull_chunk, so return true
    // 2. If not enough buffered chunks (plug mode):
    //   2.1 Buffer full: return true if has any chunk, else false
    //   2.2 Enough running io-tasks: wait some time for more chunks, so return false
    //   2.3 Not enough running io-tasks: submit io tasks, so return true
    //   2.4 No more tasks: pull_chunk, so return true

    size_t chunk_number = num_buffered_chunks();
    if (_unpluging) {
        if (chunk_number > 0) {
            return true;
        }
        _unpluging = false;
    }
    if (chunk_number >= _buffer_unplug_threshold()) {
        _unpluging = true;
        return true;
    }

    DCHECK(!_unpluging);
    bool buffer_full = is_buffer_full();
    if (buffer_full) {
        return chunk_number > 0;
    }

    if (is_running_all_io_tasks()) {
        return false;
    }

    // Under the back-pressure IO limit pull_chunk cannot submit another IO task, so only buffered chunks can be
    // pulled; reporting output anyway makes the driver pull nothing until its time slice ends. The driver parks until
    // a chunk is buffered or the TopN RF lifts the limit.
    if (const int limit = _topn_back_pressure_io_task_limit(); limit > 0 && _num_running_io_tasks >= limit) {
        if (chunk_number > 0) {
            return true;
        }
        if (_topn_rf_wakeup_armed == nullptr) {
            return false;
        }
        // Armed before the re-check, so an RF published in between still wakes the driver.
        _topn_rf_wakeup_armed->store(true);
        if (!_topn_runtime_filter_arrived()) {
            return false;
        }
    }

    // Can pick up more morsels or submit more tasks
    if (!_morsel_queue->empty()) {
        std::shared_lock guard(_task_mutex);
        // A chunk source that waits for its input keeps its slot without an IO task: a morsel needs a slot that neither
        // runs an IO task nor waits, and without one the operator waits until an input wakes it.
        bool has_slot_for_morsel = false;
        for (int i = 0; i < _io_tasks_per_scan_operator; ++i) {
            const bool waiting = _chunk_sources[i] != nullptr && _chunk_sources[i]->is_waiting_for_input();
            if (!_is_io_task_running[i] && !waiting) {
                has_slot_for_morsel = true;
                break;
            }
        }
        if (has_slot_for_morsel) {
            auto status_or_is_ready = _morsel_queue->ready_for_next();
            if (status_or_is_ready.ok() && status_or_is_ready.value()) {
                return true;
            }
        }
    }

    for (int i = 0; i < _io_tasks_per_scan_operator; ++i) {
        std::shared_lock guard(_task_mutex);
        if (_chunk_sources[i] != nullptr && !_is_io_task_running[i] && _chunk_sources[i]->has_next_chunk() &&
            !_chunk_sources[i]->is_waiting_for_input()) {
            return true;
        }
    }

    return num_buffered_chunks() > 0;
}

bool ScanOperator::pending_finish() const {
    DCHECK(is_finished());
    return false;
}

bool ScanOperator::is_finished() const {
    if (_is_finished) {
        return true;
    }
    // if storage layer returns an error, we should make sure `pull_chunk` has a chance to get it
    if (!_get_scan_status().ok()) {
        return false;
    }

    // Any io task is running or needs to run.
    if (_num_running_io_tasks > 0) {
        return false;
    }

    // Once the pushed down limit has been reached, neither the remaining morsels nor the scan ranges
    // that FE may still deliver are useful. FE stops delivering incremental scan ranges once it is
    // informed of reach_limit, so waiting for a terminal has_more=false sentinel here would block
    // this operator until the query times out.
    if (!_morsel_queue->reach_limit() && (_morsel_queue->has_more() || !_morsel_queue->empty())) {
        return false;
    }

    // Any chunk source that may still produce output or work for this operator.
    if (has_shared_chunk_source()) {
        return false;
    }

    // Remain some data in the buffer
    if (num_buffered_chunks() > 0) {
        return false;
    }

    // This scan operator is finished, if no more io tasks are running
    // or need to run, and all the read chunks are consumed.
    return true;
}

void ScanOperator::_detach_chunk_sources() {
    for (size_t i = 0; i < _chunk_sources.size(); i++) {
        detach_chunk_source(i);
    }
}

OperatorExecStatsSnapshot ScanOperator::exec_stats_snapshot() const {
    OperatorExecStatsSnapshot snapshot;
    snapshot.plan_node_id = _plan_node_id;
    snapshot.update_pull_rows = true;
    snapshot.pull_rows = COUNTER_VALUE(_pull_row_num_counter);
    if (_bloom_filter_eval_context.join_runtime_filter_input_counter != nullptr) {
        snapshot.update_rf_filter_rows = true;
        int64_t input_rows = COUNTER_VALUE(_bloom_filter_eval_context.join_runtime_filter_input_counter);
        int64_t output_rows = COUNTER_VALUE(_bloom_filter_eval_context.join_runtime_filter_output_counter);
        snapshot.rf_filter_rows = input_rows - output_rows;
    }
    return snapshot;
}

Status ScanOperator::set_finishing(RuntimeState* state) {
    auto notify = scan_defer_notify(this);
    // check when expired, are there running io tasks or submitted tasks
    if (UNLIKELY(state != nullptr && state->query_runtime_state()->is_query_expired() &&
                 (_num_running_io_tasks > 0 || COUNTER_VALUE(_submit_task_counter) == 0))) {
        LOG(WARNING) << "set_finishing scan fragment " << print_id(state->fragment_instance_id()) << " driver_id  "
                     << get_driver_sequence() << " _num_running_io_tasks= " << _num_running_io_tasks
                     << " _submit_task_counter= " << COUNTER_VALUE(_submit_task_counter)
                     << " _morsels_counter= " << COUNTER_VALUE(_morsels_counter)
                     << (is_buffer_full() && (num_buffered_chunks() == 0) ? ", buff is full but without local chunks"
                                                                          : "");
    }
    std::lock_guard guard(_task_mutex);
    _detach_chunk_sources();
    set_buffer_finished();
    _is_finished = true;
    return Status::OK();
}

StatusOr<ChunkPtr> ScanOperator::pull_chunk(RuntimeState* state) {
    RACE_DETECT(race_pull_chunk);
    RETURN_IF_ERROR(_get_scan_status());
    auto defer = scan_defer_notify(this);
    _peak_buffer_size_counter->set(buffer_size());
    _peak_buffer_memory_usage->set(buffer_memory_usage());

    RETURN_IF_ERROR(_try_to_trigger_next_scan(state));
    ChunkPtr res = get_chunk_from_buffer();
    if (res != nullptr) {
        begin_pull_chunk(res);
        // for query cache mechanism, we should emit EOS chunk when we receive the last chunk.
        auto [owner_id, is_eos] = _should_emit_eos(res);
        evaluate_topn_runtime_filters(res.get());
        eval_runtime_bloom_filters(res.get());
        res->owner_info().set_owner_id(owner_id, is_eos);
        _audit_output_rows += res->num_rows();
    }

    if (_scan_node->limit() != -1 && _op_pull_rows >= _scan_node->limit()) {
        _morsel_queue->set_reach_limit(true);
    }

    return res;
}

void ScanOperator::_add_scan_audit_counters(const ScanAuditCounters& delta) {
    if (delta.empty()) {
        return;
    }
    std::lock_guard l(_audit_counters_lock);
    _audit_counters.add(delta);
}

ScanAuditCounters ScanOperator::take_scan_audit_counters() {
    ScanAuditCounters res;
    {
        std::lock_guard l(_audit_counters_lock);
        std::swap(res, _audit_counters);
    }
    // Every scan counts its output rows; the reader counters apply only where the reader tracks them.
    res.output_rows = _audit_output_rows.exchange(0);
    // Report at least once, even a scan that read nothing: the receiver tells a scan that read nothing from one that
    // never reported.
    if (!res.empty() || !_audit_counters_reported) {
        res.mask |= ScanAuditCounters::OUTPUT_ROWS;
        _audit_counters_reported = true;
    }
    return res;
}

std::tuple<int64_t, bool> ScanOperator::_should_emit_eos(const ChunkPtr& chunk) {
    auto owner_id = chunk->owner_info().owner_id();
    auto is_last_chunk = chunk->owner_info().is_last_chunk();
    if (is_last_chunk && _ticket_checker != nullptr) {
        is_last_chunk = _ticket_checker->leave(owner_id);
    }
    return {owner_id, is_last_chunk};
}

int64_t ScanOperator::global_rf_wait_timeout_ns() const {
    const auto* global_rf_collector = get_factory()->get_runtime_bloom_filters();
    if (global_rf_collector == nullptr) {
        return 0;
    }

    return 1000'000L * global_rf_collector->scan_wait_timeout_ms();
}
Status ScanOperator::_try_to_trigger_next_scan(RuntimeState* state) {
    // to sure to put it here for updating state.
    // because we want to update state based on raw data.
    int total_cnt = available_pickup_morsel_count();

    // TopN-RF back-pressure: until the runtime filter actually arrives at the scan, clamp
    // read-ahead to a small number of IO tasks regardless of io_tasks_per_scan_operator. A burst
    // of concurrent readers overshoots the back-pressure row budget (which is not concurrency-aware)
    // and floods the downstream aggregation before the RF can prune. The clamp count is tunable via
    // the topn_filter_back_pressure_io_tasks session variable (default 1; <=0 disables the clamp).
    // Full DOP resumes once the RF arrives, OR once back-pressure gives up (PASS_THROUGH) after
    // exhausting its round/time/row budget without the RF ever arriving -- otherwise a query whose
    // TopN RF is never published (e.g. an aggregation whose group count stays below the limit) would
    // stay clamped to a single IO task for its entire lifetime.
    int effective_io_tasks = _io_tasks_per_scan_operator;
    if (const int limit = _topn_back_pressure_io_task_limit(); limit > 0) {
        effective_io_tasks = std::min(effective_io_tasks, limit);
    }
    total_cnt = std::min(total_cnt, effective_io_tasks);

    if (_num_running_io_tasks >= effective_io_tasks) {
        return Status::OK();
    }
    if (_unpluging && num_buffered_chunks() >= _buffer_unplug_threshold()) {
        return Status::OK();
    }
    // Avoid uneven distribution when io tasks execute very fast, so we start
    // traverse the chunk_source array from last visit idx

    int to_sched[_io_tasks_per_scan_operator];
    int size = 0;

    // right here, we want total running io tasks as `total_cnt`
    {
        bool skip[_io_tasks_per_scan_operator];
        // check if we can return earlier.
        for (int i = 0; i < _io_tasks_per_scan_operator; i++) {
            if (!_is_io_task_running[i] && _chunk_sources[i] != nullptr && _chunk_sources[i]->reach_limit()) {
                return Status::OK();
            }
        }
        // update skip vector, and pick up already started chunk source.
        for (int i = 0; i < _io_tasks_per_scan_operator && total_cnt > 0; i++) {
            if (_is_io_task_running[i]) {
                skip[i] = true;
                total_cnt -= 1;
            } else if (_chunk_sources[i] != nullptr && _chunk_sources[i]->is_waiting_for_input()) {
                // keeps its slot without an IO task until its input wakes the operator
                skip[i] = true;
            } else if (_chunk_sources[i] != nullptr && _chunk_sources[i]->has_next_chunk()) {
                RETURN_IF_ERROR(_trigger_next_scan(state, i));
                skip[i] = true;
                total_cnt -= 1;
            } else {
                skip[i] = false;
            }
        }

        int empty_slots[_io_tasks_per_scan_operator];
        int normal_slots[_io_tasks_per_scan_operator];
        int empty_count = 0;
        int normal_count = 0;

        // Collect the next `total_cnt` schedulable slots in the existing round-robin order (advancing
        // _chunk_source_idx exactly as the original single loop did, so the anti-skew rotation is
        // preserved across calls), then schedule truly-empty slots before reusable-state-holding ones.
        for (int i = 0; i < _io_tasks_per_scan_operator && (empty_count + normal_count) < total_cnt; i++) {
            _chunk_source_idx = (_chunk_source_idx + 1) % _io_tasks_per_scan_operator;
            int idx = _chunk_source_idx;
            if (skip[idx]) continue;
            if (_is_empty_slot_for_new_morsel(idx)) {
                empty_slots[empty_count++] = idx;
            } else {
                normal_slots[normal_count++] = idx;
            }
        }

        for (int i = 0; i < empty_count && size < total_cnt; ++i) {
            to_sched[size++] = empty_slots[i];
        }
        for (int i = 0; i < normal_count && size < total_cnt; ++i) {
            to_sched[size++] = normal_slots[i];
        }
    }

    // pick up new chunk source.
    ASSIGN_OR_RETURN(auto morsel_ready, _morsel_queue->ready_for_next());
    if (size > 0 && morsel_ready) {
        for (int i = 0; i < size; i++) {
            int idx = to_sched[i];
            RETURN_IF_ERROR(_pickup_morsel(state, idx));
        }
    }

    _peak_io_tasks_counter->set(_num_running_io_tasks);
    return Status::OK();
}

void ScanOperator::_close_chunk_source_unlocked(RuntimeState* state, int chunk_source_index) {
    if (_chunk_sources[chunk_source_index] != nullptr) {
        _chunk_sources[chunk_source_index]->close(state);
        // Some readers complete their audit counters only when closed, e.g. a lake tablet reader adds the IO bytes of
        // its segment files then. Taken before the detach: is_finished() holds while the source is attached, so the
        // driver collects the scan statistics for the last time after these counters are in.
        _add_scan_audit_counters(_chunk_sources[chunk_source_index]->take_unreported_scan_audit_counters());
        _chunk_sources[chunk_source_index] = nullptr;
        detach_chunk_source(chunk_source_index);
    }
}

void ScanOperator::_close_chunk_source(RuntimeState* state, int chunk_source_index) {
    std::lock_guard guard(_task_mutex);
    _close_chunk_source_unlocked(state, chunk_source_index);
}

void ScanOperator::_finish_chunk_source_task(RuntimeState* state, int chunk_source_index, int64_t cpu_time_ns,
                                             int64_t scan_rows, int64_t scan_bytes) {
    _last_growth_cpu_time_ns += cpu_time_ns;
    _last_scan_rows_num += scan_rows;
    _last_scan_bytes += scan_bytes;
    _num_running_io_tasks--;

    DCHECK(_chunk_sources[chunk_source_index] != nullptr);
    {
        // - close() closes the chunk source which is not running.
        // - _finish_chunk_source_task() closes the chunk source conditionally and then make it as not running.
        // Therefore, closing chunk source and storing/loading `_is_finished` and `_is_io_task_running`
        // must be protected by lock
        std::lock_guard guard(_task_mutex);
        if (!_chunk_sources[chunk_source_index]->has_next_chunk() || _is_finished) {
            _chunk_sources[chunk_source_index]->update_chunk_exec_stats(state);
            if (!_is_finished && _chunk_sources[chunk_source_index]->has_reusable_state()) {
                auto reusable_chunk_source = std::move(_chunk_sources[chunk_source_index]);
                reusable_chunk_source->release_for_reuse(state);
                // Counters completed by the release, taken before the detach as in _close_chunk_source_unlocked.
                _add_scan_audit_counters(reusable_chunk_source->take_unreported_scan_audit_counters());
                detach_chunk_source(chunk_source_index);
                _stash_reusable_chunk_source(state, chunk_source_index, std::move(reusable_chunk_source));
            } else {
                _close_chunk_source_unlocked(state, chunk_source_index);
            }
        }
        _is_io_task_running[chunk_source_index] = false;
    }
}

Status ScanOperator::_trigger_next_scan(RuntimeState* state, int chunk_source_index) {
    ChunkBufferTokenPtr buffer_token;
    if (buffer_token = pin_chunk(1); buffer_token == nullptr) {
        return Status::OK();
    }

    COUNTER_UPDATE(_submit_task_counter, 1);
    _chunk_sources[chunk_source_index]->pin_chunk_token(std::move(buffer_token));
    _num_running_io_tasks++;
    _is_io_task_running[chunk_source_index] = true;

    int32_t driver_id = CurrentThread::current().get_driver_id();

    workgroup::ScanTask task;
    task.workgroup = _workgroup;
    // TODO: consider more factors, such as scan bytes and i/o time.
    task.priority = OlapScanNode::compute_priority(COUNTER_VALUE(_submit_task_counter));
    task.task_group = down_cast<const ScanOperatorFactory*>(_factory)->scan_task_group();
    task.peak_scan_task_queue_size_counter = _peak_scan_task_queue_size_counter;
    const auto io_task_start_nano = MonotonicNanos();
    task.work_function = [wp = _query_ctx, this, state, chunk_source_index, driver_id, io_task_start_nano](auto& ctx) {
        if (auto sp = wp.lock()) {
            // set driver_id/query_id/fragment_instance_id to thread local
            // driver_id will be used in some Expr such as regex_replace
            SCOPED_SET_TRACE_INFO(driver_id, state->query_id(), state->fragment_instance_id());
            SCOPED_SET_TRACE_PLAN_NODE_ID(get_plan_node_id());
            SCOPED_THREAD_LOCAL_MEM_TRACKER_SETTER(state->instance_mem_tracker());
            DUMP_TRACE_IF_TIMEOUT(config::pipeline_scan_timeout_guard_ms);
            // The files the scan opens here without a remote read context of their own are this query's.
            ScopedRemoteReadContext remote_read_scope(query_remote_read_context(state));

            auto chunk_source = _chunk_sources[chunk_source_index];
            SCOPED_SET_CUSTOM_COREDUMP_MSG(chunk_source->get_custom_coredump_msg());

#if !defined(ADDRESS_SANITIZER) && !defined(LEAK_SANITIZER) && !defined(THREAD_SANITIZER)
            FAIL_POINT_SCOPE(mem_alloc_error);
#endif
            DeferOp timer_defer([chunk_source]() {
                COUNTER_SET(chunk_source->scan_timer(), COUNTER_VALUE(chunk_source->io_task_wait_timer()) +
                                                                COUNTER_VALUE(chunk_source->io_task_exec_timer()));
            });
            auto notify = scan_defer_notify(this);
            COUNTER_UPDATE(chunk_source->io_task_wait_timer(), MonotonicNanos() - io_task_start_nano);
            SCOPED_TIMER(chunk_source->io_task_exec_timer());

            int64_t prev_cpu_time = chunk_source->get_cpu_time_spent();
            int64_t prev_scan_rows = chunk_source->get_scan_rows();
            int64_t prev_scan_bytes = chunk_source->get_scan_bytes();

            // kick start this chunk source
            auto start_status = chunk_source->start(state);
            if (!start_status.ok()) {
                LOG(WARNING) << "start chunk_source failed, fragment_instance_id="
                             << print_id(state->fragment_instance_id()) << ", error=" << start_status.to_string();
                _set_scan_status(start_status);
            }
            Status status;

            if (start_status.ok()) {
                status = chunk_source->buffer_next_batch_chunks_blocking(state, kIOTaskBatchSize, _workgroup.get());
            }

            if (!status.ok() && !status.is_end_of_file()) {
                LOG_IF(WARNING, !status.is_suppressed())
                        << "scan fragment " << print_id(state->fragment_instance_id()) << " driver "
                        << get_driver_sequence() << " Scan tasks error: " << status.to_string();
                _set_scan_status(status);
            }

            int64_t delta_cpu_time = chunk_source->get_cpu_time_spent() - prev_cpu_time;
            _add_scan_audit_counters(chunk_source->take_unreported_scan_audit_counters());
            _finish_chunk_source_task(state, chunk_source_index, delta_cpu_time,
                                      chunk_source->get_scan_rows() - prev_scan_rows,
                                      chunk_source->get_scan_bytes() - prev_scan_bytes);
        }
    };

    task.set_query_type(state->query_options().query_type);

    bool submit_success;
    {
        SCOPED_TIMER(_submit_io_task_timer);
        submit_success = _scan_executor->submit(std::move(task));
    }

    if (submit_success) {
        _io_task_retry_cnt = 0;
    } else {
        _chunk_sources[chunk_source_index]->unpin_chunk_token();
        _num_running_io_tasks--;
        _is_io_task_running[chunk_source_index] = false;
        // TODO(hcf) set a proper retry times
        LOG(WARNING) << "ScanOperator failed to offer io task due to thread pool overload, retryCnt="
                     << _io_task_retry_cnt;
        if (++_io_task_retry_cnt > 100) {
            return Status::RuntimeError("ScanOperator failed to offer io task due to thread pool overload");
        }
    }

    return Status::OK();
}

Status ScanOperator::_pickup_morsel(RuntimeState* state, int chunk_source_index) {
    DCHECK(_morsel_queue != nullptr);
    // A split morsel queue loads the rowsets and indexes it splits while handing out morsels, on this thread.
    ScopedRemoteReadContext remote_read_scope(query_remote_read_context(state));
    _close_chunk_source(state, chunk_source_index);

    // NOTE: attach an active source before really creating it, to avoid the race condition
    bool need_detach = true;
    attach_chunk_source(chunk_source_index);
    DeferOp defer([&]() {
        if (need_detach) {
            detach_chunk_source(chunk_source_index);
        }
    });

    // if current morsel not ready for get next. we should wait current bucket finish. just return directly
    ASSIGN_OR_RETURN(auto ready, _morsel_queue->ready_for_next());
    RETURN_IF(!ready, Status::OK());

    ASSIGN_OR_RETURN(auto morsel, _morsel_queue->try_get());

    if (_cache_context != nullptr) {
        while (morsel != nullptr) {
            auto [lane_owner, version] = morsel->get_lane_owner_and_version();
            auto acquire_result = _cache_context->try_acquire_lane(lane_owner);
            if (acquire_result == query_cache::AR_BUSY) {
                _morsel_queue->unget(std::move(morsel));
                return Status::OK();
            } else if (acquire_result == query_cache::AR_PROBE) {
                auto hit = _cache_context->probe_cache(lane_owner, version);
                RETURN_IF_ERROR(_cache_context->reset_lane(state, lane_owner));
                if (!hit) {
                    break;
                }
                auto [delta_version, delta_rowsets] = _cache_context->delta_version_and_rowsets(lane_owner);
                if (!delta_rowsets.empty()) {
                    // We must reset rowsets of Morsel to captured delta rowsets, because TabletReader now
                    // created from rowsets passed in to itself instead of capturing it from TabletManager again.
                    morsel->set_from_version(delta_version);

                    std::vector<BaseRowsetSharedPtr> drs;
                    for (auto& rs : delta_rowsets) {
                        drs.emplace_back(rs);
                    }
                    morsel->set_delta_rowsets(std::move(drs));
                    break;
                } else {
                    ASSIGN_OR_RETURN(morsel, _morsel_queue->try_get());
                }
            } else if (acquire_result == query_cache::AR_SKIP) {
                ASSIGN_OR_RETURN(morsel, _morsel_queue->try_get());
            } else if (acquire_result == query_cache::AR_IO) {
                // When both intra-tablet parallelism and multi-version cache mechanisms take effects, we must
                // use delta rowsets instead of the ensemble of rowsets to fetch rows from disk for all of the
                // morsels originated from the identical tablet.
                auto [delta_verrsion, delta_rowsets] = _cache_context->delta_version_and_rowsets(lane_owner);
                if (!delta_rowsets.empty()) {
                    morsel->set_from_version(delta_verrsion);
                    std::vector<BaseRowsetSharedPtr> drs;
                    for (auto& rs : delta_rowsets) {
                        drs.emplace_back(rs);
                    }
                    morsel->set_delta_rowsets(std::move(drs));
                }
                break;
            }
        }
    }

    if (morsel != nullptr) {
        COUNTER_UPDATE(_morsels_counter, 1);

        {
            SCOPED_TIMER(_prepare_chunk_source_timer);
            if (_can_reuse_chunk_source_for(*morsel)) {
                _record_reusable_chunk_source_event(ReusableChunkSourceEvent::CANDIDATE);
                ReusableChunkSourceLookup reusable_lookup;
                {
                    std::lock_guard guard(_task_mutex);
                    reusable_lookup = _take_reusable_chunk_source(state, chunk_source_index, *morsel);
                }
                if (reusable_lookup.stale_chunk_source != nullptr) {
                    _record_reusable_chunk_source_event(ReusableChunkSourceEvent::STALE_CLOSE);
                    reusable_lookup.stale_chunk_source->close(state);
                }
                if (reusable_lookup.reusable_chunk_source != nullptr) {
                    auto status = reusable_lookup.reusable_chunk_source->reuse(state, std::move(morsel));
                    if (!status.ok()) {
                        _record_reusable_chunk_source_event(ReusableChunkSourceEvent::FAILURE);
                        reusable_lookup.reusable_chunk_source->close(state);
                        static_cast<void>(set_finishing(state));
                        return status;
                    }
                    _record_reusable_chunk_source_event(ReusableChunkSourceEvent::HIT);
                    _chunk_sources[chunk_source_index] = std::move(reusable_lookup.reusable_chunk_source);
                } else {
                    _record_reusable_chunk_source_event(ReusableChunkSourceEvent::MISS);
                }
            }
            if (_chunk_sources[chunk_source_index] == nullptr) {
                _chunk_sources[chunk_source_index] = create_chunk_source(std::move(morsel), chunk_source_index);
                auto status = _chunk_sources[chunk_source_index]->prepare(state);
                if (!status.ok()) {
                    _chunk_sources[chunk_source_index] = nullptr;
                    static_cast<void>(set_finishing(state));
                    return status;
                }
            }
        }

        need_detach = false;
        RETURN_IF_ERROR(_trigger_next_scan(state, chunk_source_index));
    }

    return Status::OK();
}

void ScanOperator::_merge_chunk_source_profiles(RuntimeState* state) {
    auto query_ctx = _query_ctx.lock();
    // _query_ctx uses lazy initialization, maybe it is not initialized
    // under certain circumstance
    if (query_ctx == nullptr) {
        auto* query_execution_services = state->query_execution_services();
        query_ctx = query_execution_services->runtime->query_context_mgr->get(state->query_id());
        DCHECK(query_ctx != nullptr);
    }
    auto* query_runtime_state = &query_ctx->query_runtime_state();
    if (!query_runtime_state->enable_profile()) {
        return;
    }
    std::vector<RuntimeProfile*> profiles(_chunk_source_profiles.size());
    for (auto i = 0; i < _chunk_source_profiles.size(); i++) {
        profiles[i] = _chunk_source_profiles[i].get();
    }

    ObjectPool obj_pool;
    RuntimeProfile* merged_profile = RuntimeProfile::merge_isomorphic_profiles(&obj_pool, profiles, false);

    _unique_metrics->copy_all_info_strings_from(merged_profile);
    _unique_metrics->copy_all_counters_from(merged_profile);

    // Copy all data source's metrics
    auto* data_source_profile = merged_profile->get_child(connector::DataSource::PROFILE_NAME);
    if (data_source_profile != nullptr) {
        _unique_metrics->copy_all_info_strings_from(data_source_profile);
        if (_unique_metrics->get_counter("IOTaskExecTime") != nullptr) {
            _unique_metrics->copy_all_counters_from(data_source_profile, "IOTaskExecTime");
        } else {
            _unique_metrics->copy_all_counters_from(data_source_profile);
        }
    }
}

void ScanOperator::set_query_ctx(const QueryContextPtr& query_ctx) {
    _query_ctx = query_ctx;
}

// ========== ScanOperatorFactory ==========

ScanOperatorFactory::ScanOperatorFactory(int32_t id, ScanNode* scan_node)
        : SourceOperatorFactory(id, scan_node->name(), scan_node->id()),
          _scan_node(scan_node),
          _scan_task_group(std::make_shared<workgroup::ScanTaskGroup>()) {}

Status ScanOperatorFactory::prepare(RuntimeState* state) {
    TEST_SUCC_POINT("ScanOperatorFactory::prepare");

    RETURN_IF_ERROR(OperatorFactory::prepare(state));
    RETURN_IF_ERROR(ExprExecutor::prepare(_scan_node->get_heavy_expr_ctxs(), state));
    RETURN_IF_ERROR(ExprExecutor::open(_scan_node->get_heavy_expr_ctxs(), state));
    RETURN_IF_ERROR(do_prepare(state));

    return Status::OK();
}

OperatorPtr ScanOperatorFactory::create(int32_t degree_of_parallelism, int32_t driver_sequence) {
    return do_create(degree_of_parallelism, driver_sequence);
}

void ScanOperatorFactory::close(RuntimeState* state) {
    do_close(state);
    // Do not call Expr::close, since async io task would access heavy exprs after
    // they are closed; exprs in scan operators are auto-closed by ExprContext.
    // ExprExecutor::close(_scan_node->get_heavy_expr_ctxs(), state);
    OperatorFactory::close(state);
}

// ====================

pipeline::OpFactories decompose_scan_node_to_pipeline(std::shared_ptr<ScanOperatorFactory> scan_operator,
                                                      ScanNode* scan_node, pipeline::PipelineBuilderContext* context) {
    OpFactories ops;

    const auto* morsel_queue_factory = context->morsel_queue_factory_of_source_operator(scan_operator.get());
    scan_operator->set_degree_of_parallelism(morsel_queue_factory->size());
    scan_operator->set_could_local_shuffle(morsel_queue_factory->could_local_shuffle());

    ops.emplace_back(std::move(scan_operator));

    size_t limit = scan_node->limit();
    if (limit != -1) {
        ops.emplace_back(
                std::make_shared<pipeline::LimitOperatorFactory>(context->next_operator_id(), scan_node->id(), limit));
    }

    if ((!scan_node->conjunct_ctxs().empty() || ops.back()->has_runtime_filters()) && !ops.back()->has_topn_filter()) {
        pipeline::may_add_chunk_accumulate_operator(ops, context, scan_node->id());
    }

    ops = ::starrocks::pipeline::builder::maybe_interpolate_collect_stats(context, context->runtime_state(),
                                                                          scan_node->id(), ops);

    return ops;
}
} // namespace starrocks::pipeline
