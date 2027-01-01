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
//   https://github.com/apache/incubator-doris/blob/master/be/src/exec/scan_node.cpp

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

#include "exec/scan_node.h"

#include <algorithm>
#include <optional>
#include <unordered_map>

#include "common/config_scan_io_fwd.h"
#include "exec/pipeline/query_context.h"
#include "exec/pipeline/scan/morsel_queue_factory.h"
#include "exec_primitive/pipeline/scan/morsel_queue_builder.h"
#include "exec_primitive/pipeline/scan/scan_morsel.h"
#include "exprs/expr.h"
#include "exprs/expr_context.h"
#include "exprs/expr_factory.h"
#include "runtime/runtime_state.h"
#include "storage/query/olap_dynamic_morsel_queue.h"
#include "storage/query/olap_fixed_morsel_queue_builder.h"
#include "storage/query/range_group_task.h"

namespace starrocks {

const std::string ScanNode::_s_bytes_read_counter = "BytesRead";
const std::string ScanNode::_s_rows_read_counter = "RowsRead";
const std::string ScanNode::_s_total_read_timer = "TotalRawReadTime(*)";
const std::string ScanNode::_s_total_throughput_counter = "TotalReadThroughput";
const std::string ScanNode::_s_materialize_tuple_timer = "MaterializeTupleTime(*)";
const std::string ScanNode::_s_num_disks_accessed_counter = "NumDiskAccess";
const std::string ScanNode::_s_scanner_thread_counters_prefix = "ScannerThreads";
const std::string ScanNode::_s_scanner_thread_total_wallclock_time = "ScannerThreadsTotalWallClockTime";

const string ScanNode::_s_num_scanner_threads_started = "NumScannerThreadsStarted";

ScanNode::ScanNode(ObjectPool* pool, const TPlanNode& tnode, const DescriptorTbl& descs)
        : ExecNode(pool, tnode, descs), _io_tasks_per_scan_operator(config::io_tasks_per_scan_operator) {}

bool ScanNode::uses_heavy_expr_slot(ExprContext* context) const {
    if (_heavy_expr_slot_ids.empty()) {
        return false;
    }
    bool found = false;
    context->root()->for_each_slot_id([&](SlotId slot_id) {
        found |= std::find(_heavy_expr_slot_ids.begin(), _heavy_expr_slot_ids.end(), slot_id) !=
                 _heavy_expr_slot_ids.end();
    });
    return found;
}

Status ScanNode::init(const TPlanNode& tnode, RuntimeState* state) {
    RETURN_IF_ERROR(ExecNode::init(tnode, state));
    if (tnode.__isset.common && tnode.common.__isset.heavy_exprs && !tnode.common.heavy_exprs.empty()) {
        _heavy_expr_slot_ids.reserve(tnode.common.heavy_exprs.size());
        _heavy_expr_ctxs.reserve(tnode.common.heavy_exprs.size());

        for (auto const& [key, val] : tnode.common.heavy_exprs) {
            ExprContext* context;
            RETURN_IF_ERROR(ExprFactory::create_expr_tree(_pool, val, &context, state, true));
            _heavy_expr_slot_ids.emplace_back(key);
            _heavy_expr_ctxs.emplace_back(context);
        }
    }

    const TQueryOptions& options = state->query_options();
    if (options.__isset.io_tasks_per_scan_operator) {
        _io_tasks_per_scan_operator = options.io_tasks_per_scan_operator;
    }
    double mem_ratio = config::scan_use_query_mem_ratio;
    if (options.__isset.scan_use_query_mem_ratio) {
        mem_ratio = options.scan_use_query_mem_ratio;
    }
    if (runtime_state()->query_runtime_state() != nullptr) {
        // Used in pipeline-engine
        _mem_limit = state->query_runtime_state()->static_query_mem_limit() * mem_ratio;
    } else if (runtime_state()->query_mem_tracker_ptr()) {
        // Fallback in non-pipeline
        _mem_limit = state->query_mem_tracker_ptr()->limit() * mem_ratio;
    }
    return Status::OK();
}

Status ScanNode::prepare(RuntimeState* state) {
    RETURN_IF_ERROR(ExecNode::prepare(state));

    _scanner_thread_counters = ADD_THREAD_COUNTERS(runtime_profile(), _s_scanner_thread_counters_prefix);
    _bytes_read_counter = ADD_COUNTER(runtime_profile(), _s_bytes_read_counter, TUnit::BYTES);
    //TODO: The _rows_read_counter == RowsReturned counter in exec node, there is no need to keep both of them
    _rows_read_counter = ADD_COUNTER(runtime_profile(), _s_rows_read_counter, TUnit::UNIT);
    _read_timer = ADD_TIMER(runtime_profile(), _s_total_read_timer);
#ifndef BE_TEST
    _total_throughput_counter = runtime_profile()->add_derived_counter(
            _s_total_throughput_counter, TUnit::BYTES_PER_SECOND,
            [bytes_read_counter = _bytes_read_counter, total_time_countger = runtime_profile()->total_time_counter()] {
                return RuntimeProfile::units_per_second(bytes_read_counter, total_time_countger);
            },
            "");
#endif
    _materialize_tuple_timer =
            ADD_CHILD_TIMER(runtime_profile(), _s_materialize_tuple_timer, _s_scanner_thread_total_wallclock_time);
    _num_disks_accessed_counter = ADD_COUNTER(runtime_profile(), _s_num_disks_accessed_counter, TUnit::UNIT);

    return Status::OK();
}

// Distribute morsels from a single builder to multiple queues.
static StatusOr<std::map<int, pipeline::MorselQueuePtr>> uniform_distribute_morsels(
        pipeline::MorselQueueBuilder* builder, int dop) {
    DCHECK(builder != nullptr);
    DCHECK(builder->can_uniform_distribute());

    std::map<int, pipeline::MorselQueuePtr> queue_per_driver;
    std::map<int, pipeline::Morsels> morsels_per_driver;
    int driver_seq = 0;

    auto morsels = builder->take_morsels();
    for (auto& morsel : morsels) {
        morsels_per_driver[driver_seq].push_back(std::move(morsel));
        driver_seq = (driver_seq + 1) % dop;
    }

    for (auto& [operator_seq, morsels] : morsels_per_driver) {
        ASSIGN_OR_RETURN(auto queue, builder->build_from_morsels(std::move(morsels)));
        queue_per_driver.emplace(operator_seq, std::move(queue));
    }

    // queue_per_driver's size determines the scan's dop.
    // If morsels can be split, then scan's dop should stay equal to pipeline dop.
    if (builder->has_more_from_split()) {
        for (driver_seq = static_cast<int>(queue_per_driver.size()); driver_seq < dop; driver_seq++) {
            ASSIGN_OR_RETURN(auto queue, builder->build_from_morsels(pipeline::Morsels()));
            queue->set_has_more_from_split(true);
            queue_per_driver.emplace(driver_seq, std::move(queue));
        }
        DCHECK_EQ(queue_per_driver.size(), dop);
        for (auto& [_, queue] : queue_per_driver) {
            queue->set_has_more_from_split(true);
        }
    }

    return queue_per_driver;
}

StatusOr<pipeline::MorselQueueFactoryPtr> ScanNode::convert_scan_range_to_morsel_queue_factory(
        const std::vector<TScanRangeParams>& global_scan_ranges,
        const std::map<int32_t, std::vector<TScanRangeParams>>& scan_ranges_per_driver_seq, int node_id,
        int pipeline_dop, bool in_colocate_exec_group, bool enable_tablet_internal_parallel,
        TTabletInternalParallelMode::type tablet_internal_parallel_mode, bool enable_shared_scan) {
    prepare_morsel_queues(global_scan_ranges, scan_ranges_per_driver_seq, enable_tablet_internal_parallel);
    if (type() == TPlanNodeType::LAKE_GROUPED_SCAN_NODE) {
        if (!in_colocate_exec_group || pipeline_dop <= 0 || !global_scan_ranges.empty() ||
            scan_ranges_per_driver_seq.empty() || output_chunk_by_bucket()) {
            return Status::InvalidArgument("grouped scan requires per-driver ranges in a colocate execution group");
        }
        std::unordered_map<int32_t, int32_t> group_owner;
        size_t task_count = 0;
        for (const auto& [driver, ranges] : scan_ranges_per_driver_seq) {
            if (driver < 0 || driver >= pipeline_dop) {
                return Status::InvalidArgument("grouped scan driver sequence exceeds logical DOP");
            }
            std::optional<int32_t> driver_group;
            for (const auto& range : ranges) {
                if (range.__isset.has_more && range.has_more) {
                    return Status::InvalidArgument("grouped scan requires complete fixed task queues");
                }
                if (range.__isset.empty && range.empty) continue;
                const auto& scan = range.scan_range;
                if (!scan.__isset.internal_scan_range || !scan.__isset.grouped_range_task) {
                    return Status::InvalidArgument("grouped scan requires owned internal ranges and task envelopes");
                }
                ASSIGN_OR_RETURN(auto task, decode_range_group_task(scan.grouped_range_task));
                if (!scan.internal_scan_range.__isset.bucket_sequence ||
                    scan.internal_scan_range.bucket_sequence != task->group_id) {
                    return Status::InvalidArgument("grouped scan bucket sequence must match its task group ID");
                }
                if (driver_group.has_value() && *driver_group != task->group_id) {
                    return Status::InvalidArgument("grouped scan driver must own one complete group");
                }
                driver_group = task->group_id;
                auto [owner, inserted] = group_owner.emplace(task->group_id, driver);
                if (!inserted && owner->second != driver) {
                    return Status::InvalidArgument("grouped scan group cannot span multiple drivers");
                }
                if (++task_count > 8192 || group_owner.size() > 1024) {
                    return Status::InvalidArgument("grouped scan exceeds the group or clip-task budget");
                }
            }
        }
        std::map<int, pipeline::MorselQueuePtr> queues;
        // Preserve one queue per logical driver, with truly empty padding. Dynamic
        // children stay local and retained active sources guard aggregate finalization.
        const std::vector<TScanRangeParams> empty_ranges;
        for (int driver = 0; driver < pipeline_dop; ++driver) {
            auto it = scan_ranges_per_driver_seq.find(driver);
            const auto& ranges = it == scan_ranges_per_driver_seq.end() ? empty_ranges : it->second;
            ASSIGN_OR_RETURN(auto builder, convert_scan_range_to_morsel_queue_builder(
                                                   ranges, node_id, pipeline_dop, enable_tablet_internal_parallel,
                                                   tablet_internal_parallel_mode, task_count));
            ASSIGN_OR_RETURN(auto queue, builder->build());
            if (queue->type() != pipeline::MorselQueue::FIXED && queue->type() != pipeline::MorselQueue::DYNAMIC) {
                return Status::InvalidArgument("grouped scan requires independent fixed or dynamic driver queues");
            }
            queue->set_has_more_scan_ranges(false);
            queue->set_has_more_from_split(false);
            queues.emplace(driver, std::move(queue));
        }
        return std::make_unique<pipeline::IndividualMorselQueueFactory>(std::move(queues), false, false);
    }
    if (scan_ranges_per_driver_seq.empty() && !in_colocate_exec_group) {
        ASSIGN_OR_RETURN(auto builder,
                         convert_scan_range_to_morsel_queue_builder(
                                 global_scan_ranges, node_id, pipeline_dop, enable_tablet_internal_parallel,
                                 tablet_internal_parallel_mode, global_scan_ranges.size()));
        int scan_dop = std::min<int>(std::max<int>(1, builder->max_degree_of_parallelism()), pipeline_dop);
        int io_parallelism = scan_dop * io_tasks_per_scan_operator();

        bool can_uniform_distribute = builder->can_uniform_distribute();

        // If not so much morsels, try to assign morsel uniformly among operators to avoid data skew
        // for DLA, always use SharedMorselQueueFactory
        // for cloud, if enable_shared_scan, then always use SharedMorselQueueFactory
        // else it will consider the morsel numbers and io_parallelism to choose individual or shared morsel queue factory
        if (!always_shared_scan() && !enable_shared_scan && scan_dop > 1 && can_uniform_distribute &&
            builder->num_original_morsels() <= io_parallelism) {
            bool enable_random_append_split_morsel = builder->has_more_from_split();
            ASSIGN_OR_RETURN(auto morsel_queue_map, uniform_distribute_morsels(builder.get(), scan_dop));
            return std::make_unique<pipeline::IndividualMorselQueueFactory>(std::move(morsel_queue_map),
                                                                            /*could_local_shuffle*/ true,
                                                                            enable_random_append_split_morsel);
        } else {
            builder->set_has_more_from_split(false);
            if (config::use_default_dop_when_shared_scan && enable_shared_scan && can_uniform_distribute) {
                scan_dop = pipeline_dop;
            }
            ASSIGN_OR_RETURN(auto morsel_queue, builder->build());
            return std::make_unique<pipeline::SharedMorselQueueFactory>(std::move(morsel_queue), scan_dop);
        }
    } else {
        size_t num_total_scan_ranges = 0;
        for (const auto& [_, scan_ranges] : scan_ranges_per_driver_seq) {
            num_total_scan_ranges += scan_ranges.size();
        }

        std::map<int, pipeline::MorselQueuePtr> queue_per_driver_seq;
        for (const auto& [dop, scan_ranges] : scan_ranges_per_driver_seq) {
            ASSIGN_OR_RETURN(auto builder, convert_scan_range_to_morsel_queue_builder(
                                                   scan_ranges, node_id, pipeline_dop, enable_tablet_internal_parallel,
                                                   tablet_internal_parallel_mode, num_total_scan_ranges));
            ASSIGN_OR_RETURN(auto queue, builder->build());
            queue->set_has_more_from_split(false);
            queue_per_driver_seq.emplace(dop, std::move(queue));
        }

        // both of global_scan_ranges and scan_ranges_per_driver_seq are empty, create an empty morsel queue
        if (queue_per_driver_seq.empty()) {
            queue_per_driver_seq.emplace(pipeline_dop - 1, pipeline::create_empty_morsel_queue());
        }

        if (output_chunk_by_bucket()) {
            return std::make_unique<pipeline::BucketSequenceMorselQueueFactory>(std::move(queue_per_driver_seq),
                                                                                /*could_local_shuffle*/ false);
        } else {
            return std::make_unique<pipeline::IndividualMorselQueueFactory>(std::move(queue_per_driver_seq),
                                                                            /*could_local_shuffle*/ false, false);
        }
    }
}

StatusOr<pipeline::MorselQueueBuilderPtr> ScanNode::convert_scan_range_to_morsel_queue_builder(
        const std::vector<TScanRangeParams>& scan_ranges, int node_id, int32_t pipeline_dop,
        bool enable_tablet_internal_parallel, TTabletInternalParallelMode::type tablet_internal_parallel_mode,
        size_t num_total_scan_ranges) {
    pipeline::Morsels morsels;
    [[maybe_unused]] bool has_more_morsel = false;
    pipeline::ScanMorsel::build_scan_morsels(node_id, scan_ranges, accept_empty_scan_ranges(), &morsels,
                                             &has_more_morsel);
    DCHECK(has_more_morsel == false);
    return pipeline::make_olap_fixed_morsel_queue_builder(std::move(morsels));
}

void ScanNode::enable_shared_scan(bool enable) {
    _enable_shared_scan = enable;
}

bool ScanNode::is_shared_scan_enabled() const {
    return _enable_shared_scan;
}
} // namespace starrocks
