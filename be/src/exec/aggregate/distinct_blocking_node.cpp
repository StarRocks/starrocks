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

#include "exec/aggregate/distinct_blocking_node.h"

#include <variant>

#include "exec/aggregator.h"
#include "exec/pipeline/aggregate/aggregate_distinct_blocking_sink_operator.h"
#include "exec/pipeline/aggregate/aggregate_distinct_blocking_source_operator.h"
#include "exec/pipeline/aggregate/aggregate_distinct_streaming_sink_operator.h"
#include "exec/pipeline/aggregate/aggregate_distinct_streaming_source_operator.h"
#include "exec/pipeline/aggregate/sorted_aggregate_streaming_sink_operator.h"
#include "exec/pipeline/aggregate/sorted_aggregate_streaming_source_operator.h"
#include "exec/pipeline/aggregate/spillable_aggregate_distinct_blocking_operator.h"
#include "exec/pipeline/aggregate/spillable_partitionwise_distinct_operator.h"
#include "exec/pipeline/bucket_process_operator.h"
#include "exec/pipeline/chunk_accumulate_operator.h"
#include "exec/pipeline/exchange/local_exchange_source_operator.h"
#include "exec/pipeline/exec_node_pipeline_adapter.h"
#include "exec/pipeline/fragment_context.h"
#include "exec/pipeline/limit_operator.h"
#include "exec/pipeline/pipeline_builder.h"
#include "exec/pipeline/pipeline_builder_operators.h"
#include "exec/pipeline/row_demand.h"
#include "exec_primitive/pipeline/operator.h"
#include "exprs/chunk_predicate_evaluator.h"
#include "exprs/expr_factory.h"
#include "runtime/current_thread.h"

namespace starrocks {

template <class AggFactory, class SourceFactory, class SinkFactory>
StatusOr<pipeline::OpFactories> DistinctBlockingNode::_decompose_to_pipeline(pipeline::OpFactories& ops_with_sink,
                                                                             pipeline::PipelineBuilderContext* context,
                                                                             bool per_bucket_optimize) {
    using namespace pipeline;

    auto degree_of_parallelism = context->source_operator(ops_with_sink)->degree_of_parallelism();
    auto spill_channel_factory = std::make_shared<SpillProcessChannelFactory>(degree_of_parallelism);

    if (std::is_same_v<SinkFactory, SpillableAggregateDistinctBlockingSinkOperatorFactory> ||
        std::is_same_v<SinkFactory, SpillablePartitionWiseDistinctSinkOperatorFactory>) {
        ::starrocks::pipeline::builder::interpolate_spill_process(context, id(), spill_channel_factory,
                                                                  degree_of_parallelism);
    }

    // shared by sink operator and source operator
    auto should_cache =
            ::starrocks::pipeline::builder::should_interpolate_cache_operator(context, id(), ops_with_sink[0]);
    auto* upstream_source_op = context->source_operator(ops_with_sink);
    auto operators_generator = [
        this, &should_cache, &upstream_source_op, context, &spill_channel_factory,
        per_bucket_optimize
    ]<typename SinkFactoryT = SinkFactory, typename SourceFactoryT = SourceFactory>(bool post_cache) {
        auto aggregator_factory = std::make_shared<AggFactory>(_tnode);
        AggrMode aggr_mode = should_cache ? (post_cache ? AM_BLOCKING_POST_CACHE : AM_BLOCKING_PRE_CACHE) : AM_DEFAULT;
        aggregator_factory->set_aggr_mode(aggr_mode);
        auto sink_operator = std::make_shared<SinkFactoryT>(context->next_operator_id(), id(), aggregator_factory,
                                                            spill_channel_factory);
        if constexpr (std::is_same_v<SinkFactoryT, AggregateDistinctBlockingSinkOperatorFactory>) {
            // The query cache and per-bucket processing both rely on the result being produced after the input.
            sink_operator->set_may_output_new_keys(!should_cache && !per_bucket_optimize);
        }
        auto source_operator = std::make_shared<SourceFactoryT>(context->next_operator_id(), id(), aggregator_factory);
        context->inherit_upstream_source_properties(source_operator.get(), upstream_source_op);
        // Only a sink that counts its keys against the shared LIMIT can tell the rows below how many it still
        // needs. The spillable sinks keep reading after the LIMIT once they have spilled, and the query cache needs
        // every key of a tablet, so with either the demand stays unbound and changes nothing.
        if constexpr (std::is_same_v<SinkFactoryT, AggregateDistinctBlockingSinkOperatorFactory>) {
            if (_row_demand != nullptr && !_row_demand->bound() && !should_cache) {
                _row_demand->bind(&aggregator_factory->get_shared_limit_countdown(),
                                  &aggregator_factory->shared_limit_progress_observable());
                if (auto* local_shuffle = dynamic_cast<LocalExchangeSourceOperatorFactory*>(upstream_source_op)) {
                    local_shuffle->set_row_demand(_row_demand);
                }
            }
        }
        return std::tuple<OpFactoryPtr, SourceOperatorFactoryPtr>{sink_operator, source_operator};
    };

    auto [agg_sink_op, agg_source_op] = operators_generator(false);
    if constexpr (std::is_same_v<SourceFactory, SpillablePartitionWiseDistinctSourceOperatorFactory>) {
        auto old_value = should_cache;
        should_cache = true;
        DeferOp restore([old_value, &should_cache]() { should_cache = old_value; });
        auto [agg_blocking_sink_op, agg_blocking_source_op] =
                operators_generator.template operator()<AggregateDistinctBlockingSinkOperatorFactory,
                                                        AggregateDistinctBlockingSourceOperatorFactory>(true);
        ConjugateOperatorFactoryPtr conjugate_op =
                std::make_shared<query_cache::ConjugateOperatorFactory>(agg_blocking_sink_op, agg_blocking_source_op);
        std::dynamic_pointer_cast<SpillablePartitionWiseDistinctSourceOperatorFactory>(agg_source_op)
                ->set_pw_distinct_factory(std::move(conjugate_op));
    }

    auto bucket_process_context_factory = std::make_shared<BucketProcessContextFactory>();
    if (per_bucket_optimize) {
        agg_sink_op = std::make_shared<BucketProcessSinkOperatorFactory>(
                context->next_operator_id(), id(), bucket_process_context_factory, std::move(agg_sink_op));
    }

    // Create a shared RefCountedRuntimeFilterCollector
    auto&& rc_rf_probe_collector = std::make_shared<RcRfProbeCollector>(2, std::move(this->runtime_filter_collector()));
    // Initialize OperatorFactory's fields involving runtime filters.
    pipeline::init_runtime_filter_for_operator(*this, agg_sink_op.get(), context, rc_rf_probe_collector);

    if (per_bucket_optimize) {
        auto bucket_source_operator = std::make_shared<BucketProcessSourceOperatorFactory>(
                context->next_operator_id(), id(), bucket_process_context_factory, std::move(agg_source_op));
        context->inherit_upstream_source_properties(bucket_source_operator.get(), upstream_source_op);
        agg_source_op = std::move(bucket_source_operator);
    }

    OpFactories ops_with_source;
    // Initialize OperatorFactory's fields involving runtime filters.
    pipeline::init_runtime_filter_for_operator(*this, agg_source_op.get(), context, rc_rf_probe_collector);
    ops_with_sink.push_back(std::move(agg_sink_op));

    // The upstream pipeline may be changed by *maybe_interpolate_local_shuffle_exchange*.
    upstream_source_op = context->source_operator(ops_with_sink);
    context->inherit_upstream_source_properties(agg_source_op.get(), upstream_source_op);
    ops_with_source.push_back(std::move(agg_source_op));

    if (should_cache) {
        ops_with_source = ::starrocks::pipeline::builder::interpolate_cache_operator(
                context, id(), ops_with_sink, ops_with_source, operators_generator);
    }
    context->add_pipeline(ops_with_sink);

    return ops_with_source;
}

StatusOr<pipeline::OpFactories> DistinctBlockingNode::decompose_to_pipeline(pipeline::PipelineBuilderContext* context) {
    using namespace pipeline;

    bool sorted_streaming_aggregate = _tnode.agg_node.__isset.use_sort_agg && _tnode.agg_node.use_sort_agg;
    // The sinks count the keys they share against the LIMIT and finish once it is filled (see
    // AggregateDistinctBlockingSinkOperator::push_chunk); a HAVING predicate needs all keys. Only sinks that update
    // the shared countdown bind the demand, otherwise it stays unbound and changes nothing.
    const bool share_limit =
            _tnode.agg_node.__isset.enable_pipeline_share_limit && _tnode.agg_node.enable_pipeline_share_limit;
    _row_demand = limit() != -1 && _tnode.conjuncts.empty() && share_limit && !sorted_streaming_aggregate
                          ? std::make_shared<RowDemand>()
                          : nullptr;
    context->set_row_demand(_children[0]->id(), _row_demand);
    ASSIGN_OR_RETURN(auto ops_with_sink, _children[0]->decompose_to_pipeline(context));
    bool use_per_bucket_optimize =
            _tnode.agg_node.__isset.use_per_bucket_optimize && _tnode.agg_node.use_per_bucket_optimize;
    bool could_local_shuffle = context->could_local_shuffle(ops_with_sink);

    auto try_interpolate_local_shuffle = [this, context](auto& ops) {
        return ::starrocks::pipeline::builder::maybe_interpolate_local_shuffle_exchange(
                context, runtime_state(), id(), ops, [this]() {
                    std::vector<ExprContext*> group_by_expr_ctxs;
                    WARN_IF_ERROR(ExprFactory::create_expr_trees(_pool, _tnode.agg_node.grouping_exprs,
                                                                 &group_by_expr_ctxs, runtime_state(), true),
                                  "create grouping expr failed");
                    return group_by_expr_ctxs;
                });
    };

    // Local shuffle does not guarantee orderliness, so sorted streaming agg should not be introduced
    if (!sorted_streaming_aggregate) {
        ops_with_sink = try_interpolate_local_shuffle(ops_with_sink);
    }
    use_per_bucket_optimize &= dynamic_cast<LocalExchangeSourceOperatorFactory*>(ops_with_sink.back().get()) == nullptr;

    OpFactories ops_with_source;

    if (sorted_streaming_aggregate) {
        ASSIGN_OR_RETURN(
                ops_with_source,
                (_decompose_to_pipeline<StreamingAggregatorFactory, SortedAggregateStreamingSourceOperatorFactory,
                                        SortedAggregateStreamingSinkOperatorFactory>(ops_with_sink, context, false)));
    } else {
        if (runtime_state()->enable_spill() && runtime_state()->enable_agg_distint_spill()) {
            if (runtime_state()->spill_partitionwise_agg() || !_group_by_keys_support_orderby()) {
                ASSIGN_OR_RETURN(
                        ops_with_source,
                        (_decompose_to_pipeline<AggregatorFactory, SpillablePartitionWiseDistinctSourceOperatorFactory,
                                                SpillablePartitionWiseDistinctSinkOperatorFactory>(ops_with_sink,
                                                                                                   context, false)));
            } else {
                ASSIGN_OR_RETURN(ops_with_source,
                                 (_decompose_to_pipeline<AggregatorFactory,
                                                         SpillableAggregateDistinctBlockingSourceOperatorFactory,
                                                         SpillableAggregateDistinctBlockingSinkOperatorFactory>(
                                         ops_with_sink, context, false)));
            }
        } else {
            ASSIGN_OR_RETURN(ops_with_source,
                             (_decompose_to_pipeline<AggregatorFactory, AggregateDistinctBlockingSourceOperatorFactory,
                                                     AggregateDistinctBlockingSinkOperatorFactory>(
                                     ops_with_sink, context, use_per_bucket_optimize)));
        }
    }

    if (_tnode.agg_node.need_finalize && sorted_streaming_aggregate && could_local_shuffle) {
        ops_with_source = try_interpolate_local_shuffle(ops_with_source);
    }

    if (limit() != -1) {
        ops_with_source.emplace_back(
                std::make_shared<LimitOperatorFactory>(context->next_operator_id(), id(), limit()));
    }

    if (!_tnode.conjuncts.empty() || ops_with_source.back()->has_runtime_filters()) {
        pipeline::may_add_chunk_accumulate_operator(ops_with_source, context, id());
    }
    ops_with_source =
            ::starrocks::pipeline::builder::maybe_interpolate_debug_ops(context, runtime_state(), _id, ops_with_source);

    return ops_with_source;
}

} // namespace starrocks
