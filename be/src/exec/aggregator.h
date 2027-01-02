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

#include <any>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <new>
#include <utility>

#include "column/chunk.h"
#include "column/column_helper.h"
#include "column/vectorized_fwd.h"
#include "common/config_exec_flow_fwd.h"
#include "common/object_pool.h"
#include "common/statusor.h"
#include "exec/aggregate/agg_hash_variant.h"
#include "exec/aggregate/agg_profile.h"
#include "exec/aggregator_fwd.h"
#include "exec/limited_pipeline_chunk_buffer.h"
#include "exec/pipeline/context_with_dependency.h"
#include "exec/pipeline/spill_process_channel.h"
#include "exec_primitive/pipeline/pipeline_fwd.h"
#include "exec_primitive/pipeline/primitives/pipeline_observer.h"
#include "exprs/agg/aggregate.h"
#include "exprs/expr.h"
#include "runtime/descriptors.h"
#include "runtime/mem_pool.h"
#include "runtime/memory/counting_allocator.h"
#include "runtime/runtime_state_fwd.h"
#include "types/type_descriptor.h"

namespace starrocks {
class RuntimeFilter;
class RuntimeFilterBuildDescriptor;
class AggTopNRuntimeFilterBuilder;
class AggInRuntimeFilterMerger;
struct HashTableKeyAllocator;
class VectorizedLiteral;

struct RawHashTableIterator {
    RawHashTableIterator(HashTableKeyAllocator* alloc_, size_t x_, int y_) : alloc(alloc_), x(x_), y(y_) {}
    bool operator==(const RawHashTableIterator& other) { return x == other.x && y == other.y; }
    bool operator!=(const RawHashTableIterator& other) { return !this->operator==(other); }
    inline void next();
    // return alloc[x]->states[y]
    inline uint8_t* value();
    HashTableKeyAllocator* alloc;
    size_t x;
    int y;
};

struct HashTableKeyAllocator {
    // number of states allocated consecutively in a single alloc
    static auto constexpr alloc_batch_size = 1024;
    // memory aligned when allocate
    static size_t constexpr aligned = 16;

    int aggregate_key_size = 0;
    std::vector<std::pair<void*, int>> vecs;
    MemPool* pool = nullptr;

    RawHashTableIterator begin() { return {this, 0, 0}; }

    RawHashTableIterator end() { return {this, vecs.size(), 0}; }

    AggDataPtr allocate() {
        if (vecs.empty() || vecs.back().second == alloc_batch_size) {
            uint8_t* mem = pool->allocate_aligned(alloc_batch_size * aggregate_key_size, aligned);
            if (mem == nullptr) {
                throw std::bad_alloc();
            }
            vecs.emplace_back(mem, 0);
        }
        return static_cast<AggDataPtr>(vecs.back().first) + aggregate_key_size * vecs.back().second++;
    }

    AggDataPtr allocate_null_key_data() { return pool->allocate_aligned(aggregate_key_size, aligned); }

    void reset() { vecs.clear(); }

    void rollback() {
        DCHECK(!vecs.empty());
        DCHECK_GT(vecs.back().second, 0);
        vecs.back().second--;
        if (vecs.back().second == 0) {
            vecs.pop_back();
        }
    }
};

inline void RawHashTableIterator::next() {
    y++;
    if (y == alloc->vecs[x].second) {
        y = 0;
        x++;
    }
}

inline uint8_t* RawHashTableIterator::value() {
    return static_cast<uint8_t*>(alloc->vecs[x].first) + alloc->aggregate_key_size * y;
}

struct AggFunctionTypes {
    TypeDescriptor result_type;
    TypeDescriptor serde_type; // for serialize
    std::vector<FunctionContext::TypeDesc> arg_typedescs;
    bool has_nullable_child;
    bool is_nullable; // whether result of agg function is nullable
    // hold order-by info
    std::vector<bool> is_asc_order;
    std::vector<bool> nulls_first;

    bool is_distinct = false;
    bool is_always_nullable_result = false;
    bool serialize_always_nullable = false;

    template <bool UseIntermediateAsOutput>
    bool is_result_nullable() const {
        if constexpr (UseIntermediateAsOutput) {
            // If using intermediate results as output, no output will be generated and only the input will be serialized.
            // Therefore, only judge whether the input is nullable to decide whether to serialize null data.
            return has_nullable_child || serialize_always_nullable;
        } else {
            // `is_nullable` means whether the output MAY be nullable. It will be false only when the output is always non-nullable.
            // Therefore, we need to decide whether the output is really nullable case by case:
            // 1. Same as input: `has_nullable_child` = `has_nullable_child && is_nullable(true)`.
            // 2. Always non-nullable: `false` = `has_nullable_child && is_nullable(false)`, eg. count, count distinct, and bitmap_union_int.
            // 3. Always nullable: `is_always_nullable_result`.
            return (has_nullable_child && is_nullable) || is_always_nullable_result;
        }
    }
    bool use_nullable_fn(bool use_intermediate_as_output) const;
};

struct ColumnType {
    TypeDescriptor result_type;
    bool is_nullable;
};

enum AggrMode {
    AM_DEFAULT, // normal mode(cache feature turn off)
    // A blocking operator is split into a pair {blocking operator(before cache), blocking operator(after cache)]
    // process non-passthrough chunks: (pre-cache: input-->intermediate) => (post-cache: intermediate->output)
    // process passthrough chunks: (pre-cache: input-->input) => (post-cache: input--> output)
    AM_BLOCKING_PRE_CACHE,
    AM_BLOCKING_POST_CACHE,
    // A streaming operator is split into a pair {streaming operator(before cache), streaming operator(after cache)]
    // process non-passthrough chunks: (pre-cache: input-->intermediate) => (post-cache: intermediate->intermediate)
    // process passthrough chunks: (pre-cache: input-->input) = > (post-cache: input-->intermediate)
    AM_STREAMING_PRE_CACHE,
    AM_STREAMING_POST_CACHE
};

enum AggrAutoState { INIT_PREAGG = 0, ADJUST, PASS_THROUGH, FORCE_PREAGG, PREAGG, SELECTIVE_PREAGG };

struct AggrAutoContext {
    static constexpr size_t ContinuousUpperLimit = 10000;
    static constexpr int ForcePreaggLimit = 3;
    static constexpr int PreaggLimit = 100;
    static constexpr int AdjustLimit = 100;
    static constexpr double LowReduction = 0.2;
    static constexpr double HighReduction = 0.9;
    static constexpr size_t MaxHtSize = 64 * 1024 * 1024; // 64 MB
    static constexpr int StableLimit = 5;
    std::string get_auto_state_string(const AggrAutoState& state);
    size_t get_continuous_limit();
    void update_continuous_limit();
    bool is_high_reduction(const size_t agg_count, const size_t chunk_size);
    bool is_low_reduction(const size_t agg_count, const size_t chunk_size);
    // Whether a hash table with all the groups is expected to stay below max_ht_bytes. If the table now gets agg_count
    // hits out of chunk_size rows, it holds about that share of the groups, so the full one needs about
    // ht_bytes * chunk_size / agg_count bytes. This only means something if the table holds the states completely, see
    // Aggregator::has_only_pod_states().
    bool can_hold_all_groups(const size_t agg_count, const size_t chunk_size, const size_t ht_bytes,
                             const size_t max_ht_bytes);
    size_t init_preagg_count = 0;
    size_t adjust_count = 0;
    size_t pass_through_count = 0;
    size_t force_preagg_count = 0;
    size_t preagg_count = 0;
    size_t selective_preagg_count = 0;
    size_t continuous_limit = 100;
};

struct StreamingHtMinReductionEntry {
    int min_ht_mem;
    double streaming_ht_min_reduction;
};

static const StreamingHtMinReductionEntry STREAMING_HT_MIN_REDUCTION[] = {
        {0, 0.0},
        {256 * 1024, 1.1},
        {2 * 1024 * 1024, 2.0},
};

static const int STREAMING_HT_MIN_REDUCTION_SIZE =
        sizeof(STREAMING_HT_MIN_REDUCTION) / sizeof(STREAMING_HT_MIN_REDUCTION[0]);

struct LimitedMemAggState {
    size_t limited_memory_size{};
    bool has_limited(const Aggregator& aggregator) const;

    // The smallest LIMITED_MEM budget of an aggregation whose states are all POD, unless the cap is lower or
    // config::enable_spill_delayed_low_memory_mode is off.
    static constexpr int64_t kMinBudgetBytes = 2 * 1024 * 1024;

    // Compute the LIMITED_MEM budget: memory_usage, raised to a minimum, then capped. Both
    // streaming pre-agg sinks cap by config::streaming_agg_limited_memory_size. The minimum is
    // essential: set_execute_mode() latches this budget exactly once (enter_low_memory_mode() is a
    // one-shot latch), often before the sink got any input.
    // - A budget of the few bytes an empty table takes would make has_limited() true for every
    //   chunk, so even a handful of groups would never be aggregated. With POD states the minimum
    //   is therefore kMinBudgetBytes. Other states may own memory that memory_usage() misses (e.g.
    //   the columns of array_agg), which could grow without limit below that budget.
    // - A 0 budget would make has_limited() permanently false (it tests `limited_memory_size > 0
    //   && ...`), silently degrading LIMITED_MEM back to AUTO with no memory cap and
    //   reintroducing the streaming pre-aggregation OOM. So the minimum is never 0.
    static size_t clamp_budget(int64_t memory_usage, int64_t cap, bool all_pod_states);
};

using AggregatorPtr = std::shared_ptr<Aggregator>;

struct AggregatorParams {
    bool needs_finalize;
    bool has_outer_join_child;
    int64_t limit;
    bool enable_pipeline_share_limit;
    TStreamingPreaggregationMode::type streaming_preaggregation_mode;
    // Whether FORCE_PREAGGREGATION may hand an over-budget hash table to the source (see TAggregationNode).
    bool bound_force_preaggregation = false;
    TupleId intermediate_tuple_id;
    TupleId output_tuple_id;
    std::string sql_grouping_keys;
    std::string sql_aggregate_functions;
    std::vector<TExpr> conjuncts;
    std::vector<TExpr> grouping_exprs;
    std::vector<TExpr> aggregate_functions;
    std::vector<TExpr> intermediate_aggr_exprs;
    std::vector<TExpr> grouping_min_max;

    // Incremental MV
    // Whether it's testing, use MemStateTable in testing, instead use IMTStateTable.
    bool is_testing;
    // Whether input is only append-only or with retract messages.
    bool is_append_only;
    // Whether output is generated with retract or without retract messages.
    bool is_generate_retract;
    // The agg index of count agg function.
    int32_t count_agg_idx;

    // aggregate function types
    // only invalid after inited
    std::vector<AggFunctionTypes> agg_fn_types;
    // group by types
    // only invalid after inited
    std::vector<ColumnType> group_by_types;

    bool has_nullable_key;

    void init();
};
using AggregatorParamsPtr = std::shared_ptr<AggregatorParams>;
AggregatorParamsPtr convert_to_aggregator_params(const TPlanNode& tnode);

// it contains common data struct and algorithm of aggregation
class Aggregator : public pipeline::ContextWithDependency {
public:
    Aggregator(AggregatorParamsPtr params);

    ~Aggregator() noexcept override {
        if (_state != nullptr) {
            close(_state);
        }
    }

    virtual Status open(RuntimeState* state);
    Status prepare(RuntimeState* state, RuntimeProfile* runtime_profile);
    void close(RuntimeState* state) override;

    const MemPool* mem_pool() const { return _mem_pool.get(); }
    bool is_none_group_by_exprs() { return _group_by_expr_ctxs.empty(); }
    bool only_group_by_exprs() { return _is_only_group_by_columns; }
    // Whether all the aggregate states are plain data: they need no destroy(), and allocate nothing outside the table.
    bool has_only_pod_states() const;
    const std::vector<ExprContext*>& conjunct_ctxs() { return _conjunct_ctxs; }
    const std::vector<ExprContext*>& group_by_expr_ctxs() { return _group_by_expr_ctxs; }
    const std::vector<FunctionContext*>& agg_fn_ctxs() { return _agg_fn_ctxs; }
    const std::vector<std::vector<ExprContext*>>& agg_expr_ctxs() { return _agg_expr_ctxs; }
    int64_t limit() { return _limit; }
    bool needs_finalize() { return _needs_finalize; }
    bool is_ht_eos() { return _is_ht_eos; }
    void set_ht_eos() { _is_ht_eos = true; }
    bool is_sink_complete() { return _is_sink_complete.load(std::memory_order_acquire); }
    int64_t num_input_rows() { return _num_input_rows; }
    int64_t num_rows_returned() { return _num_rows_returned; }
    void update_num_rows_returned(int64_t increment) { _num_rows_returned += increment; };
    void update_num_input_rows(int64_t increment) { _num_input_rows += increment; }
    int64_t num_pass_through_rows() { return _num_pass_through_rows; }
    void set_aggr_phase(AggrPhase aggr_phase) { _aggr_phase = aggr_phase; }
    AggrPhase get_aggr_phase() { return _aggr_phase; }

    bool is_hash_set() const { return _is_only_group_by_columns; }
    const int64_t hash_map_memory_usage() const { return _hash_map_variant.reserved_memory_usage(mem_pool()); }
    const int64_t hash_set_memory_usage() const { return _hash_set_variant.reserved_memory_usage(mem_pool()); }
    const int64_t agg_state_memory_usage() const { return _agg_state_mem_usage; }
    const int64_t allocator_memory_usage() const { return _allocator->memory_usage(); }

    const int64_t memory_usage() const {
        if (is_hash_set()) {
            return hash_set_memory_usage() + agg_state_memory_usage() + allocator_memory_usage();
        } else if (!_group_by_expr_ctxs.empty()) {
            return hash_map_memory_usage() + agg_state_memory_usage() + allocator_memory_usage();
        } else {
            return 0;
        }
    }
    size_t size() const {
        if (is_hash_set()) {
            return _hash_set_variant.size();
        } else {
            return _hash_map_variant.size();
        }
    }

    TStreamingPreaggregationMode::type& streaming_preaggregation_mode() { return _streaming_preaggregation_mode; }
    TStreamingPreaggregationMode::type streaming_preaggregation_mode() const { return _streaming_preaggregation_mode; }
    bool bound_force_preaggregation() const { return _params->bound_force_preaggregation; }
    const AggHashMapVariant& hash_map_variant() { return _hash_map_variant; }
    const AggHashSetVariant& hash_set_variant() { return _hash_set_variant; }
    std::any& it_hash() { return _it_hash; }
    const Filter& streaming_selection() { return _streaming_selection; }
    RuntimeProfile::Counter* agg_compute_timer() { return _agg_stat->agg_compute_timer; }
    RuntimeProfile::Counter* agg_expr_timer() { return _agg_stat->agg_function_compute_timer; }
    RuntimeProfile::Counter* streaming_timer() { return _agg_stat->streaming_timer; }
    RuntimeProfile::Counter* input_row_count() { return _agg_stat->input_row_count; }
    RuntimeProfile::Counter* rows_returned_counter() { return _agg_stat->rows_returned_counter; }
    RuntimeProfile::Counter* hash_table_size() { return _agg_stat->hash_table_size; }
    RuntimeProfile::Counter* pass_through_row_count() { return _agg_stat->pass_through_row_count; }

    void sink_complete() { _is_sink_complete.store(true, std::memory_order_release); }

    bool is_chunk_buffer_empty();
    ChunkPtr poll_chunk_buffer();
    void offer_chunk_to_buffer(const ChunkPtr& chunk);
    bool is_chunk_buffer_full();

    bool should_expand_preagg_hash_tables(size_t prev_row_returned, size_t input_chunk_size, int64_t ht_mem,
                                          int64_t ht_rows) const;

    // For aggregate without group by
    Status compute_single_agg_state(Chunk* chunk, size_t chunk_size);
    // For aggregate with group by
    Status compute_batch_agg_states(Chunk* chunk, size_t chunk_size);
    Status compute_batch_agg_states_with_selection(Chunk* chunk, size_t chunk_size);

    RuntimeFilter* build_in_filters(RuntimeState* state, RuntimeFilterBuildDescriptor* desc);
    RuntimeFilter* build_topn_filters(RuntimeState* state, RuntimeFilterBuildDescriptor* desc);
    AggTopNRuntimeFilterBuilder* topn_runtime_filter_builder() { return _topn_runtime_filter_builder; }

    // Convert one row agg states to chunk
    Status convert_to_chunk_no_groupby(ChunkPtr* chunk);

    void process_limit(ChunkPtr* chunk);

    Status evaluate_groupby_exprs(Chunk* chunk);
    Status evaluate_agg_fn_exprs(Chunk* chunk);
    Status evaluate_agg_fn_exprs(Chunk* chunk, bool use_intermediate);
    Status evaluate_agg_input_column(Chunk* chunk, std::vector<ExprContext*>& agg_expr_ctxs, int i);

    Status output_chunk_by_streaming(Chunk* input_chunk, ChunkPtr* chunk,
                                     bool force_use_intermediate_as_output = false);
    Status output_chunk_by_streaming(Chunk* input_chunk, ChunkPtr* chunk, size_t num_input_rows, bool use_selection,
                                     bool force_use_intermediate_as_output = false);

    // convert input chunk to spill format
    Status convert_to_spill_format(Chunk* input_chunk, ChunkPtr* chunk);

    // Elements queried in HashTable will be added to HashTable,
    // elements that cannot be queried are not processed,
    // and are mainly used in the first stage of two-stage aggregation when aggr reduction is low
    // selection[i] = 0: found in hash table
    // selection[1] = 1: not found in hash table
    Status output_chunk_by_streaming_with_selection(Chunk* input_chunk, ChunkPtr* chunk,
                                                    bool force_use_intermediate_as_output = false);

    // At first, we use single hash map, if hash map is too big,
    // we convert the single hash map to two level hash map.
    // two level hash map is better in large data set.
    void try_convert_to_two_level_map();
    void try_convert_to_two_level_set();

    Status check_has_error();

    void set_aggr_mode(AggrMode aggr_mode) { _aggr_mode = aggr_mode; }
    // reset_state is used to clear the internal state of the Aggregator, then it can process new tablet, in
    // multi-version cache, we should refill the chunks (i.e.partial-hit result) from the stale cache back to
    // the pre-cache agg, after that, the incremental rowsets are read out and merged with these partial state
    // to produce the final result that will be populated into the cache.
    // refill_chunk: partial-hit result of stale version.
    // refill_op: pre-cache agg operator, Aggregator's holder.
    // reset_sink_complete: reset sink_complete state. sometimes if operator sink has complete we don't have to reset sink state
    Status reset_state(RuntimeState* state, const std::vector<ChunkPtr>& refill_chunks, pipeline::Operator* refill_op,
                       bool reset_sink_complete = true);

    const AggregatorParamsPtr& params() const { return _params; }

    bool is_full() { return _spiller != nullptr && _spiller->is_full(); }

    const std::shared_ptr<spill::Spiller>& spiller() const { return _spiller; }
    void set_spiller(std::shared_ptr<spill::Spiller> spiller) { _spiller = std::move(spiller); }

    const SpillProcessChannelPtr spill_channel() const { return _spill_channel; }
    void set_spill_channel(SpillProcessChannelPtr channel) { _spill_channel = std::move(channel); }

    Status spill_aggregate_data(RuntimeState* state, std::function<StatusOr<ChunkPtr>()> chunk_provider);

    bool has_pending_data() const { return _spiller != nullptr && _spiller->has_pending_data(); }
    bool has_pending_restore() const { return _spiller != nullptr && !_spiller->restore_finished(); }
    bool is_spilled_eos() const {
        return _spiller == nullptr || _spiller->spilled_append_rows() == _spiller->restore_read_rows();
    }

    void set_streaming_all_states(bool streaming_all_states) { _streaming_all_states = streaming_all_states; }

    bool is_streaming_all_states() const { return _streaming_all_states; }

    HashTableKeyAllocator& state_allocator() { return _state_allocator; }

    void attach_sink_observer(RuntimeState* state, pipeline::PipelineObserver* observer) {
        _pip_observable.attach_sink_observer(state, observer);
    }
    void attach_source_observer(RuntimeState* state, pipeline::PipelineObserver* observer) {
        _pip_observable.attach_source_observer(state, observer);
    }
    auto defer_notify_source() { return _pip_observable.defer_notify_source(); }
    auto defer_notify_sink() { return _pip_observable.defer_notify_sink(); }

protected:
    AggregatorParamsPtr _params;

    bool _is_closed = false;
    RuntimeState* _state = nullptr;

    // Expr/Object pool owned by Aggregator.
    // Used to allocate ExprContext and other helper objects whose lifetime
    // is tied to the Aggregator itself rather than a specific operator.
    std::unique_ptr<ObjectPool> _pool;
    std::unique_ptr<MemPool> _mem_pool;
    // used to count heap memory usage of agg states
    std::unique_ptr<CountingAllocatorWithHook> _allocator;

    HashTableKeyAllocator _state_allocator;
    // The open phase still relies on the TFunction object for some initialization operations
    std::vector<TFunction> _fns;

    RuntimeProfile* _runtime_profile;

    int64_t _limit = -1;
    int64_t _num_rows_returned = 0;
    int64_t _num_rows_processed = 0;

    // only used in pipeline engine
    std::atomic<bool> _is_sink_complete = false;
    // only used in pipeline engine
    std::unique_ptr<LimitedPipelineChunkBuffer<AggStatistics>> _limited_buffer;

    // Certain aggregates require a finalize step, which is the final step of the
    // aggregate after consuming all input rows. The finalize step converts the aggregate
    // value into its final form. This is true if this node contains aggregate that requires
    // a finalize step.
    bool _needs_finalize;
    // Indicate whether data of the hash table has been taken out or reach limit
    bool _is_ht_eos = false;
    std::atomic_bool _streaming_all_states = false;
    bool _is_only_group_by_columns = false;
    // At least one group by column is nullable
    bool _has_nullable_key = false;
    int64_t _num_input_rows = 0;
    int64_t _num_pass_through_rows = 0;

    TStreamingPreaggregationMode::type _streaming_preaggregation_mode;

    // The key is all group by column, the value is all agg function column
    AggHashMapVariant _hash_map_variant;
    AggHashSetVariant _hash_set_variant;
    std::any _it_hash;

    // The offset of the n-th aggregate function in a row of aggregate functions.
    std::vector<size_t> _agg_states_offsets;
    // The total size of the row for the aggregate function state.
    size_t _agg_states_total_size = 0;
    // The max align size for all aggregate state
    size_t _max_agg_state_align_size = 1;
    // The followings are aggregate function information:
    std::vector<FunctionContext*> _agg_fn_ctxs;
    std::vector<const AggregateFunction*> _agg_functions;
    // agg state when no group by columns
    AggDataPtr _single_agg_state = nullptr;
    // The expr used to evaluate agg input columns
    // one agg function could have multi input exprs
    std::vector<std::vector<ExprContext*>> _agg_expr_ctxs;
    std::vector<Columns> _agg_input_columns;
    //raw pointers in order to get multi-column values
    std::vector<std::vector<const Column*>> _agg_input_raw_columns;
    // The expr used to evaluate agg intermediate columns.
    std::vector<std::vector<ExprContext*>> _intermediate_agg_expr_ctxs;

    // Indicates we should use update or merge method to process aggregate column data
    std::vector<bool> _is_merge_funcs;
    // In order batch update agg states
    Buffer<AggDataPtr> _tmp_agg_states;
    std::vector<AggFunctionTypes> _agg_fn_types;

    // Exprs used to evaluate conjunct
    std::vector<ExprContext*> _conjunct_ctxs;

    // Exprs used to evaluate group by column
    std::vector<ExprContext*> _group_by_expr_ctxs;
    std::vector<ExprContext*> _group_by_min_max;
    std::vector<std::optional<std::pair<VectorizedLiteral*, VectorizedLiteral*>>> _ranges;
    Columns _group_by_columns;
    std::vector<ColumnType> _group_by_types;

    // Tuple into which Update()/Merge()/Serialize() results are stored.
    TupleId _intermediate_tuple_id;
    TupleDescriptor* _intermediate_tuple_desc = nullptr;

    // Tuple into which Finalize() results are stored. Possibly the same as
    // the intermediate tuple.
    TupleId _output_tuple_id;
    TupleDescriptor* _output_tuple_desc = nullptr;

    // used for blocking aggregate
    AggrPhase _aggr_phase = AggrPhase1;
    AggrMode _aggr_mode = AM_DEFAULT;
    bool _is_passthrough = false;
    bool _is_pending_reset_state = false;
    Filter _streaming_selection;
    // scratch buffer for the row indexes selected by _streaming_selection, only valid inside
    // _filter_columns_by_streaming_selection()
    std::vector<uint32_t> _streaming_selection_indexes;

    // Agg functions whose state keeps only the first value it sees (AggregateFunction::is_first_value_only, e.g.
    // any_value). While there is one, build_hash_map marks the rows that created a group in `_new_group_selection`
    // (Filter convention: 0 = created a group) and compute_batch_agg_states feeds those functions only these rows
    // (plus the non-NULL rows of groups created by a NULL row, see _first_value_only_selection), so the rows of the
    // other groups never touch their states.
    std::vector<uint8_t> _is_first_value_only_funcs;
    size_t _num_first_value_only_funcs = 0;
    Filter _new_group_selection;
    Filter _first_value_only_selection_buffer;
    // Bloom filter over the states of groups whose first-value-only functions may still lack a value.
    std::vector<uint64_t> _pending_first_value_groups;
    bool _has_pending_first_value_groups = false;
    // Whether `_new_group_selection` describes the rows of the last build_hash_map.
    bool _new_group_selection_ready = false;

    bool _has_udaf = false;

    AggStatistics* _agg_stat;

    std::shared_ptr<spill::Spiller> _spiller;
    SpillProcessChannelPtr _spill_channel;
    bool _is_opened = false;
    bool _is_prepared = false;
    int64_t _agg_state_mem_usage = 0;

    // aggregate combinator functions since they are not persisted in agg hash map
    std::vector<const AggregateFunction*> _combinator_function;

    pipeline::PipeObservable _pip_observable;
    // used to build the topn runtime filter
    AggTopNRuntimeFilterBuilder* _topn_runtime_filter_builder = nullptr;

public:
    void build_hash_map(size_t chunk_size, bool agg_group_by_with_limit = false);
    void build_hash_map(size_t chunk_size, std::atomic<int64_t>& shared_limit_countdown, bool agg_group_by_with_limit);
    void build_hash_map_with_selection(size_t chunk_size);
    void build_hash_map_with_selection_and_allocation(size_t chunk_size, bool agg_group_by_with_limit = false);
    void build_hash_map_with_topn_runtime_filter(size_t chunk_size);

private:
    const Filter& _first_value_only_selection(size_t i, bool use_intermediate, size_t chunk_size);

public:
    Status convert_hash_map_to_chunk(int32_t chunk_size, ChunkPtr* chunk,
                                     bool force_use_intermediate_as_output = false);

    void build_hash_set(size_t chunk_size);
    void build_hash_set_with_selection(size_t chunk_size);
    // Inserts the group by keys of the current chunk into the hash set and, through streaming_selection(),
    // marks the rows whose key was not in the set before.
    void build_hash_set_with_new_keys(size_t chunk_size);
    // Builds the result chunk of a DISTINCT aggregation from the rows build_hash_set_with_new_keys() marked.
    // The group by columns are filtered in place.
    Status output_new_distinct_keys(ChunkPtr* chunk);
    void convert_hash_set_to_chunk(int32_t chunk_size, ChunkPtr* chunk);

    bool is_pre_cache() { return _aggr_mode == AM_BLOCKING_PRE_CACHE || _aggr_mode == AM_STREAMING_PRE_CACHE; }
    MutableColumns create_group_by_columns(size_t num_rows) const { return _create_group_by_columns(num_rows); }

protected:
    bool _reached_limit() { return _limit != -1 && _num_rows_returned >= _limit; }

    void _build_hash_map_with_shared_limit(size_t chunk_size, std::atomic<int64_t>& shared_limit_countdown);

    bool _use_intermediate_as_input() {
        if (is_pending_reset_state()) {
            DCHECK(_aggr_mode == AM_BLOCKING_PRE_CACHE || _aggr_mode == AM_STREAMING_PRE_CACHE);
            return true;
        } else {
            return ((_aggr_mode == AM_BLOCKING_POST_CACHE) || (_aggr_mode == AM_STREAMING_POST_CACHE)) &&
                   !_is_passthrough;
        }
    }

    bool _use_intermediate_as_output() {
        return _aggr_mode == AM_STREAMING_PRE_CACHE || _aggr_mode == AM_BLOCKING_PRE_CACHE || !_needs_finalize;
    }

    Status _reset_state(RuntimeState* state, bool reset_sink_complete);

    // initial const columns for i'th FunctionContext.
    Status _evaluate_const_columns(int i);

    // Create new aggregate function result column by type
    MutableColumns _create_agg_result_columns(size_t num_rows, bool use_intermediate);
    MutableColumns _create_group_by_columns(size_t num_rows) const;

    void _serialize_to_chunk(ConstAggDataPtr __restrict state, MutableColumns& agg_result_columns);
    void _finalize_to_chunk(ConstAggDataPtr __restrict state, MutableColumns& agg_result_columns);
    void _destroy_state(AggDataPtr __restrict state);

    ChunkPtr _build_output_chunk(const Columns& group_by_columns, const Columns& agg_result_columns,
                                 bool use_intermediate);
    ChunkPtr _build_output_chunk(MutableColumns&& group_by_columns, MutableColumns&& agg_result_columns,
                                 bool use_intermediate);

    void _set_passthrough(bool flag) { _is_passthrough = flag; }
    bool is_passthrough() const { return _is_passthrough; }

    void begin_pending_reset_state() { _is_pending_reset_state = true; }
    void end_pending_reset_state() { _is_pending_reset_state = false; }
    bool is_pending_reset_state() { return _is_pending_reset_state; }

    void _reset_exprs();
    Status _evaluate_group_by_exprs(Chunk* chunk);
    // Replaces the group-by columns and the evaluated argument columns by new columns holding only the rows selected
    // by _streaming_selection (rows passed through by streaming pre-aggregation); never changes them in place.
    void _filter_columns_by_streaming_selection(size_t num_input_rows);

    // Choose different agg hash map/set by different group by column's count, type, nullable
    template <typename HashVariantType>
    void _init_agg_hash_variant(HashVariantType& hash_variant);

    // Publishes the selected key representation to the query profile.
    void _report_hash_variant(const char* name);
    // get spec hash table/set type
    template <typename HashVariantType>
    typename HashVariantType::Type _get_hash_table_type();

    template <typename HashVariantType>
    typename HashVariantType::Type _try_to_apply_fixed_size_opt(typename HashVariantType::Type type,
                                                                bool* has_null_column, int* fixed_byte_size);
    struct CompressKeyContext {
        std::vector<int> offsets;
        std::vector<int> used_bits;
        std::vector<std::any> bases;
    };
    template <typename HashVariantType>
    typename HashVariantType::Type _try_to_apply_compressed_key_opt(typename HashVariantType::Type input_type,
                                                                    CompressKeyContext* ctx);
    template <typename HashVariantType>
    void _build_hash_variant(HashVariantType& hash_variant, typename HashVariantType::Type type,
                             CompressKeyContext&& context);

    void _release_agg_memory();

    bool _is_agg_result_nullable(const TExpr& desc, const AggFunctionTypes& agg_func_type);

    Status _create_aggregate_function(starrocks::RuntimeState* state, const TFunction& fn, bool is_result_nullable,
                                      const AggregateFunction** ret);

    int64_t get_two_level_threahold();

    template <class HashMapWithKey>
    friend struct AllocateState;
};

inline bool LimitedMemAggState::has_limited(const Aggregator& aggregator) const {
    return limited_memory_size > 0 && aggregator.memory_usage() >= limited_memory_size;
}

inline size_t LimitedMemAggState::clamp_budget(int64_t memory_usage, int64_t cap, bool all_pod_states) {
    const int64_t min_budget = config::enable_spill_delayed_low_memory_mode && all_pod_states ? kMinBudgetBytes : 1;
    return std::min(std::max(memory_usage, min_budget), cap);
}

template <class T>
class AggregatorFactoryBase {
public:
    using Ptr = std::shared_ptr<T>;
    AggregatorFactoryBase(const TPlanNode& tnode)
            : _tnode(tnode), _aggregator_param(convert_to_aggregator_params(_tnode)) {
        _shared_limit_countdown.store(_aggregator_param->limit);
    }

    Ptr get_or_create(size_t id) {
        auto it = _aggregators.find(id);
        if (it != _aggregators.end()) {
            return it->second;
        }
        auto aggregator = std::make_shared<T>(_aggregator_param);
        aggregator->set_aggr_mode(_aggr_mode);
        _aggregators[id] = aggregator;
        return aggregator;
    }

    void set_aggr_mode(AggrMode aggr_mode) { _aggr_mode = aggr_mode; }

    const AggregatorParamsPtr& aggregator_param() { return _aggregator_param; }

    const TPlanNode& t_node() { return _tnode; }
    const AggrMode aggr_mode() { return _aggr_mode; }

    std::atomic<int64_t>& get_shared_limit_countdown() { return _shared_limit_countdown; }

    // The sinks that share _shared_limit_countdown. When one of them uses the countdown up, the others have to
    // finish too, but a sink that gets no more input never runs push_chunk to notice, and with the event scheduler
    // its driver sleeps until something notifies it. See AggregateDistinctBlockingSinkOperator.
    pipeline::Observable& shared_limit_observable() { return _shared_limit_observable; }

    // Notified whenever the sinks take keys off _shared_limit_countdown and it is not used up yet: the operators below
    // that release held rows once they could fill the rest of the LIMIT (see RowDemand) re-check then.
    pipeline::Observable& shared_limit_progress_observable() { return _shared_limit_progress_observable; }

private:
    const TPlanNode& _tnode;
    AggregatorParamsPtr _aggregator_param;
    std::unordered_map<size_t, Ptr> _aggregators;
    AggrMode _aggr_mode = AggrMode::AM_DEFAULT;
    std::atomic<int64_t> _shared_limit_countdown;
    pipeline::Observable _shared_limit_observable;
    pipeline::Observable _shared_limit_progress_observable;
};

} // namespace starrocks
