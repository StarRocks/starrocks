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

#include <future>

#include "base/utility/exclusive_ptr.h"
#include "column/vectorized_fwd.h"
#include "common/runtime_profile.h"
#include "common/scan_audit_counters.h"
#include "common/statusor.h"
#include "compute_env/workgroup/work_group_fwd.h"
#include "exec_primitive/pipeline/scan/scan_morsel.h"

namespace starrocks {

class ExprContext;
class RuntimeState;
class RuntimeProfile;

namespace pipeline {

class ScanOperator;
class BalancedChunkBuffer;
class ChunkBufferToken;
using ChunkBufferTokenPtr = std::unique_ptr<ChunkBufferToken>;

class ChunkSource {
public:
    inline static const std::string IO_TASK_EXEC_TIMER_NAME = "IOTaskExecTime";

public:
    ChunkSource(ScanOperator* op, RuntimeProfile* runtime_profile, MorselPtr&& morsel,
                BalancedChunkBuffer& chunk_buffer);

    virtual ~ChunkSource() = default;

    virtual Status prepare(RuntimeState* state);

    virtual void close(RuntimeState* state) = 0;

    // Start the ChunkSource for some heavy operations like RPC calls
    // The difference between prepare() is, the start() is executed in IO-ThreadPool instead of Exec-ThreadPool,
    // which is more suitable for blocking network operations.
    // The start() itself should use std::once to make sure it's idempotent and called once, since the io-thread would
    // call it multiple times
    virtual Status start(RuntimeState* state) { return {}; }

    // Return true if eos is not reached
    // Return false if eos is reached or error occurred
    bool has_next_chunk() const { return _status.ok(); }

    Status buffer_next_batch_chunks_blocking(RuntimeState* state, size_t batch_size,
                                             const workgroup::WorkGroup* running_wg);

    // Counters of scan
    int64_t get_cpu_time_spent() const { return _cpu_time_spent_ns; }
    int64_t get_io_time_spent() const { return _io_time_spent_ns; }
    int64_t get_scan_rows() const { return _scan_rows_num; }
    int64_t get_scan_bytes() const { return _scan_bytes; }
    // Growth of the audit read counters of the reader behind this chunk source (see ScanAuditCounters) since the
    // last call. Called by the io task, so never concurrently.
    ScanAuditCounters take_unreported_scan_audit_counters() {
        ScanAuditCounters delta = ScanAuditCounters::delta(_scan_audit_counters, _reported_scan_audit_counters);
        _reported_scan_audit_counters = _scan_audit_counters;
        return delta;
    }

    RuntimeProfile::Counter* scan_timer() { return _scan_timer; }
    RuntimeProfile::Counter* io_task_wait_timer() { return _io_task_wait_timer; }
    RuntimeProfile::Counter* io_task_exec_timer() { return _io_task_exec_timer; }

    void pin_chunk_token(ChunkBufferTokenPtr chunk_token);
    void unpin_chunk_token();

    virtual bool reach_limit() { return false; }

    // Whether the source waits for its input to become readable, which wakes the scan operator: it has nothing to
    // read until then, so the operator runs no IO task for it.
    virtual bool is_waiting_for_input() const { return false; }
    // Implies is_waiting_for_input(). The operator starts no new morsel meanwhile, it would have to wait as well.
    virtual bool is_waiting_for_memory() const { return false; }

    virtual void update_chunk_exec_stats(RuntimeState* state) {}
    virtual bool has_reusable_state() const { return false; }
    virtual bool can_reuse_with(Morsel& morsel) const { return false; }
    virtual Status reuse(RuntimeState* state, MorselPtr&& morsel) {
        return Status::NotSupported("chunk source reuse is not supported");
    }
    virtual void release_for_reuse(RuntimeState* state) { close(state); }
    // Used to print custom error msg in be.out when coredmp
    // Don't do heavey work, it calls frequently
    virtual const std::string get_custom_coredump_msg() const { return ""; }

protected:
    // MUST be implemented by different ChunkSource
    virtual Status _read_chunk(RuntimeState* state, ChunkPtr* chunk) = 0;
    // The schedule entity of this workgroup for resource group.
    const workgroup::WorkGroupScanSchedEntity* _scan_sched_entity(const workgroup::WorkGroup* wg) const;

    ScanOperator* _scan_op;
    const int32_t _scan_operator_seq;
    RuntimeProfile* _runtime_profile;
    // The morsel will own by pipeline driver
    MorselPtr _morsel;

    // NOTE: These counters need to be maintained by ChunkSource implementations, and update in realtime
    int64_t _cpu_time_spent_ns = 0;
    int64_t _scan_rows_num = 0;
    int64_t _scan_bytes = 0;
    int64_t _io_time_spent_ns = 0;
    // Cumulative audit read counters, and the part of them already reported. Output rows are counted by the scan
    // operator, not here.
    ScanAuditCounters _scan_audit_counters;
    ScanAuditCounters _reported_scan_audit_counters;

    BalancedChunkBuffer& _chunk_buffer;
    Status _status = Status::OK();
    ChunkBufferTokenPtr _chunk_token;
    std::atomic<bool> _reach_limit = false;

private:
    // Runtime IN filters that read a heavy-expression slot. The storage layer cannot evaluate them because
    // the slot only exists once this ChunkSource has materialized the heavy expressions.
    std::vector<ExprContext*> _heavy_expr_runtime_in_filters;
    RuntimeProfile::Counter* _heavy_expr_rf_input_rows = nullptr;
    RuntimeProfile::Counter* _heavy_expr_rf_output_rows = nullptr;

    // _scan_timer = _io_task_wait_timer + _io_task_exec_timer
    RuntimeProfile::Counter* _scan_timer = nullptr;
    RuntimeProfile::Counter* _io_task_wait_timer = nullptr;
    RuntimeProfile::Counter* _io_task_exec_timer = nullptr;
};

using ChunkSourcePtr = std::shared_ptr<ChunkSource>;
using ChunkSourcePromise = std::promise<ChunkSourcePtr>;
using ChunkSourceFromisePtr = starrocks::exclusive_ptr<ChunkSourcePromise>;
using ChunkSourceFuture = std::future<ChunkSourcePtr>;
using OptionalChunkSourceFuture = std::optional<ChunkSourceFuture>;

} // namespace pipeline
} // namespace starrocks
