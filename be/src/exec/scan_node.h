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
//   https://github.com/apache/incubator-doris/blob/master/be/src/exec/scan_node.h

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

#include <cstddef>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "column/column_access_path.h"
#include "common/runtime_profile.h"
#include "exec_primitive/exec_node.h"
#include "exec_primitive/pipeline/scan/morsel_queue_factory_base.h"
#include "gen_cpp/InternalService_types.h"

namespace starrocks {

namespace pipeline {
class MorselQueueBuilder;
using MorselQueueBuilderPtr = std::unique_ptr<MorselQueueBuilder>;
} // namespace pipeline

class TScanRange;

// Abstract base class of all scan nodes; introduces set_scan_range().
//
// Includes ScanNode common counters:
//   BytesRead - total bytes read by this scan node
//
//   NumDisksAccessed - number of disks accessed.

//   AverageScannerThreadConcurrency - the average number of active scanner threads. A
//     scanner thread is considered active if it is not blocked by IO. This number would
//     be low (less than 1) for IO bounded queries. For cpu bounded queries, this number
//     would be close to the max scanner threads allowed.
//
//   ScanRangesComplete - number of scan ranges completed
//
//   ScannerThreadsTotalWallClockTime - total time spent in all scanner threads.
//
class ScanNode : public ExecNode {
public:
    ScanNode(ObjectPool* pool, const TPlanNode& tnode, const DescriptorTbl& descs);
    ~ScanNode() override = default;

    Status init(const TPlanNode& tnode, RuntimeState* state) override;

    // Set up counters
    Status prepare(RuntimeState* state) override;

    // Convert scan_ranges into node-specific scan restrictions.  This should be
    // called after prepare()
    virtual Status set_scan_ranges(const std::vector<TScanRangeParams>& scan_ranges) = 0;
    StatusOr<pipeline::MorselQueueFactoryPtr> convert_scan_range_to_morsel_queue_factory(
            const std::vector<TScanRangeParams>& scan_ranges,
            const std::map<int32_t, std::vector<TScanRangeParams>>& scan_ranges_per_driver_seq, int node_id,
            int pipeline_dop, bool in_colocate_exec_group, bool enable_tablet_internal_parallel,
            TTabletInternalParallelMode::type tablet_internal_parallel_mode, bool enable_shared_scan = false);
    virtual StatusOr<pipeline::MorselQueueBuilderPtr> convert_scan_range_to_morsel_queue_builder(
            const std::vector<TScanRangeParams>& scan_ranges, int node_id, int32_t pipeline_dop,
            bool enable_tablet_internal_parallel, TTabletInternalParallelMode::type tablet_internal_parallel_mode,
            size_t num_total_scan_ranges);

    // Called once by convert_scan_range_to_morsel_queue_factory(), before it builds the first morsel queue.
    // |scan_ranges_per_driver_seq| is not empty when every driver is assigned its own scan ranges.
    virtual void prepare_morsel_queues(
            const std::vector<TScanRangeParams>& scan_ranges,
            const std::map<int32_t, std::vector<TScanRangeParams>>& scan_ranges_per_driver_seq,
            bool enable_tablet_internal_parallel) {}

    // If this scan node accept empty scan ranges.
    virtual bool accept_empty_scan_ranges() const { return true; }

    bool is_scan_node() const override { return true; }

    RuntimeProfile::Counter* bytes_read_counter() const { return _bytes_read_counter; }
    RuntimeProfile::Counter* rows_read_counter() const { return _rows_read_counter; }
    RuntimeProfile::Counter* read_timer() const { return _read_timer; }
    RuntimeProfile::Counter* total_throughput_counter() const { return _total_throughput_counter; }
    RuntimeProfile::Counter* materialize_tuple_timer() const { return _materialize_tuple_timer; }
    RuntimeProfile::ThreadCounters* scanner_thread_counters() const { return _scanner_thread_counters; }

    // names of ScanNode common counters
    static const std::string _s_bytes_read_counter;
    static const std::string _s_rows_read_counter;
    static const std::string _s_total_read_timer;
    static const std::string _s_total_throughput_counter;
    static const std::string _s_num_disks_accessed_counter;
    static const std::string _s_materialize_tuple_timer;
    static const std::string _s_scanner_thread_counters_prefix;
    static const std::string _s_scanner_thread_total_wallclock_time;
    static const std::string _s_average_io_mgr_queue_capacity;
    static const std::string _s_num_scanner_threads_started;

    const std::string& name() const { return _name; }

    virtual int io_tasks_per_scan_operator() const { return _io_tasks_per_scan_operator; }
    virtual bool always_shared_scan() const { return false; }
    virtual bool output_chunk_by_bucket() const { return false; }
    virtual bool is_asc_hint() const { return true; }
    virtual std::optional<bool> partition_order_hint() const { return std::nullopt; }

    // TODO: support more share_scan strategy
    void enable_shared_scan(bool enable);
    bool is_shared_scan_enabled() const;

    const std::vector<ColumnAccessPathPtr>& column_access_paths() const { return _column_access_paths; }

    bool is_enable_topn_filter_back_pressure() const { return this->_enable_topn_filter_back_pressure; }
    void set_enable_topn_filter_back_pressure(bool value) { this->_enable_topn_filter_back_pressure = value; }
    int get_back_pressure_max_rounds() const { return this->_back_pressure_max_rounds; }
    void set_back_pressure_max_rounds(int value) { this->_back_pressure_max_rounds = value; }
    size_t get_back_pressure_num_rows() const { return this->_back_pressure_num_rows; }
    void set_back_pressure_num_rows(size_t value) { this->_back_pressure_num_rows = value; }
    int64_t get_back_pressure_throttle_time() const { return this->_back_pressure_throttle_time; }
    void set_back_pressure_throttle_time(int64_t value) { this->_back_pressure_throttle_time = value; }
    int64_t get_back_pressure_throttle_time_upper_bound() const {
        return this->_back_pressure_throttle_time_upper_bound;
    }
    void set_back_pressure_throttle_time_upper_bound(int64_t value) {
        this->_back_pressure_throttle_time_upper_bound = value;
    }
    // True when FE detected a non-aggregation deterministic pipeline breaker between the TopN RF
    // builder and this scan: suppress TopN back-pressure (incl. the lake/connector self-enable path).
    bool is_topn_filter_back_pressure_disabled() const { return this->_topn_filter_back_pressure_disabled; }
    void set_topn_filter_back_pressure_disabled(bool value) { this->_topn_filter_back_pressure_disabled = value; }

    void set_heavy_expr_slot_ids(std::vector<SlotId>&& slot_ids) { _heavy_expr_slot_ids = std::move(slot_ids); }

    void set_heavy_expr_ctxs(std::vector<ExprContext*>& ctxs) { _heavy_expr_ctxs = std::move(ctxs); }

    std::vector<SlotId>& get_heavy_expr_slot_ids() { return _heavy_expr_slot_ids; }

    std::vector<ExprContext*>& get_heavy_expr_ctxs() { return _heavy_expr_ctxs; }

    bool uses_heavy_expr_slot(ExprContext* context) const;

    // Set once at fragment setup (FragmentExecutor tree walk): true when a row-reducing operator
    // (e.g. a SELECT for a residual predicate that could not be pushed into this scan) sits ABOVE
    // this scan but below the TopN limit. An ANN top-k scan reads this so the vector filter resolver
    // can route to exact brute-force when the top-k underfill fallback is enabled.
    virtual void set_filtered_above_iterator(bool v) { _filtered_above_iterator = v; }
    bool is_filtered_above_iterator() const { return _filtered_above_iterator; }

protected:
    RuntimeProfile::Counter* _bytes_read_counter = nullptr; // # bytes read from the scanner
    // # rows/tuples read from the scanner (including those discarded by eval_conjucts())
    RuntimeProfile::Counter* _rows_read_counter = nullptr;
    RuntimeProfile::Counter* _read_timer = nullptr; // total read time
    // Wall based aggregate read throughput [bytes/sec]
    RuntimeProfile::Counter* _total_throughput_counter = nullptr;
    // Per thread read throughput [bytes/sec]
    RuntimeProfile::Counter* _num_disks_accessed_counter = nullptr;
    RuntimeProfile::Counter* _materialize_tuple_timer = nullptr; // time writing tuple slots
    // Aggregated scanner thread counters
    RuntimeProfile::ThreadCounters* _scanner_thread_counters = nullptr;
    RuntimeProfile::Counter* _num_scanner_threads_started_counter = nullptr;
    std::string _name;
    bool _enable_shared_scan = false;
    bool _filtered_above_iterator = false;
    int64_t _mem_limit = 0;
    int32_t _io_tasks_per_scan_operator = 0;

    std::vector<ColumnAccessPathPtr> _column_access_paths;

    bool _enable_topn_filter_back_pressure = false;
    // Defaults for the FE-driven olap path (upstream values). The lake/connector self-enabled path
    // takes its throttle parameters from session variables (TQueryOptions) instead, see ScanOperator.
    int _back_pressure_max_rounds = 5;
    size_t _back_pressure_num_rows = 10240;
    int64_t _back_pressure_throttle_time = 500;
    int64_t _back_pressure_throttle_time_upper_bound = 5000;
    bool _topn_filter_back_pressure_disabled = false;

    std::vector<SlotId> _heavy_expr_slot_ids;
    std::vector<ExprContext*> _heavy_expr_ctxs;
};

} // namespace starrocks
