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

#include "base/phmap/phmap.h"
#include "column/column.h"
#include "column/sorting/sort_permute.h"
#include "exec/pipeline/fetch_task.h"
#include "exec/pipeline/lookup/tablet_adaptor.h"
#include "gen_cpp/internal_service.pb.h"
#include "runtime/descriptors_fwd.h"
#include "runtime/runtime_fwd.h"
#include "storage_primitive/range.h"
#include "storage_primitive/rowid_types.h"

namespace starrocks::pipeline {

// Describes the lifecycle of a single lookup request, regardless of whether
// it is served locally or remotely. Implementations collect the columns needed
// for the request, populate response columns, and notify the caller once the
// fetch finishes.
class LookUpRequestContext {
public:
    virtual ~LookUpRequestContext() = default;

    virtual TupleId request_tuple_id() const = 0;
    virtual Status collect_input_columns(ChunkPtr chunk) = 0;
    virtual StatusOr<size_t> fill_response(const ChunkPtr& result_chunk, const std::vector<SlotDescriptor*>& slots,
                                           size_t start_offset) = 0;
    virtual void callback(const Status& status) = 0;

    int64_t receive_ts = 0;
};
using LookUpRequestContextPtr = std::shared_ptr<LookUpRequestContext>;

class RemoteLookUpRequestContext final : public LookUpRequestContext {
public:
    RemoteLookUpRequestContext(::google::protobuf::RpcController* cntl, const PLookUpRequest* request,
                               PLookUpResponse* response, ::google::protobuf::Closure* done)
            : cntl(cntl), request(request), response(response), done(done) {}
    ~RemoteLookUpRequestContext() override = default;

    TupleId request_tuple_id() const override { return request->request_tuple_id(); }
    Status collect_input_columns(ChunkPtr chunk) override;
    StatusOr<size_t> fill_response(const ChunkPtr& result_chunk, const std::vector<SlotDescriptor*>& slots,
                                   size_t start_offset) override;
    void callback(const Status& status) override;

    ::google::protobuf::RpcController* cntl = nullptr;
    const PLookUpRequest* request = nullptr;
    PLookUpResponse* response = nullptr;
    ::google::protobuf::Closure* done = nullptr;
    ChunkPtr request_chunk;
};
using RemoteLookUpRequestContextPtr = std::shared_ptr<RemoteLookUpRequestContext>;

class LookUpProcessor;
class LookUpOperator;
class LookUpTaskContext {
public:
    TupleId request_tuple_id;
    int64_t scan_id;
    SlotId row_source_slot_id;
    std::vector<SlotId> lookup_ref_slot_ids;
    std::vector<SlotId> fetch_ref_slot_ids;
    std::vector<LookUpRequestContextPtr> request_ctxs;

    RuntimeProfile* profile = nullptr;
    Permutation permutation;
    LookUpOperator* parent = nullptr;
};
using LookUpTaskContextPtr = std::shared_ptr<LookUpTaskContext>;

class LookUpTask;
using LookUpTaskPtr = std::shared_ptr<LookUpTask>;

// Groups lookup requests that share the same tuple descriptor and executes
// them as a batch. Each concrete data source provides its own task that knows
// how to process the request chunk and fill responses for its contexts.
class LookUpTask {
public:
    LookUpTask(LookUpTaskContextPtr ctx) : _ctx(std::move(ctx)) {}
    virtual ~LookUpTask() = default;

    virtual Status process(RuntimeState* state, const ChunkPtr& request_chunk) = 0;

protected:
    StatusOr<ChunkPtr> _sort_chunk(RuntimeState* state, const ChunkPtr& chunk, const Columns& order_by_columns);
    LookUpTaskContextPtr _ctx;
};

// Handles lookup batches against Iceberg v3 tables. The task expands the
// incoming position metadata into row-id ranges, reads the matching rows from
// storage, reorders them to the original request order, and forwards the data
// back to every pending request context.
class IcebergV3LookUpTask final : public LookUpTask {
public:
    IcebergV3LookUpTask(LookUpTaskContextPtr ctx) : LookUpTask(std::move(ctx)) {}
    ~IcebergV3LookUpTask() override = default;

    Status process(RuntimeState* state, const ChunkPtr& request_chunk) override;

private:
    StatusOr<ChunkPtr> _calculate_row_id_range(
            RuntimeState* state, const ChunkPtr& request_chunk,
            phmap::flat_hash_map<int32_t, std::shared_ptr<SparseRange<int64_t>>>* row_id_ranges,
            Buffer<uint32_t>* replicated_offsets);

    StatusOr<ChunkPtr> _get_data_from_storage(
            RuntimeState* state, const std::vector<SlotDescriptor*>& slots,
            const phmap::flat_hash_map<int32_t, std::shared_ptr<SparseRange<int64_t>>>& row_id_ranges);

    TExpr create_row_id_filter_expr(SlotId slot_id, const SparseRange<int64_t>& row_id_range);
};

class NativeLookUpTask final : public LookUpTask {
public:
    NativeLookUpTask(LookUpTaskContextPtr ctx, LookUpTabletAdaptorPtr adaptor, RowPositionDescriptor::Type row_pos_type)
            : LookUpTask(std::move(ctx)), _tablet_adaptor(std::move(adaptor)), _row_pos_type(row_pos_type) {}
    ~NativeLookUpTask() override = default;

    Status process(RuntimeState* state, const ChunkPtr& request_chunk) override;

    // tablet_id, rssid, row_id range
    using RowLocatorTuple = std::tuple<int64_t, uint32_t, SparseRange<rowid_t>>;
    using RowLocators = std::vector<RowLocatorTuple>;

    StatusOr<ChunkPtr> TEST_late_materialize_by_row_locators(RuntimeState* state,
                                                             const std::vector<SlotDescriptor*>& slots,
                                                             const RowLocators& row_locators, const ChunkPtr& chunk) {
        return _late_materialize_by_row_locators(state, slots, row_locators, chunk);
    }

private:
    // build rowid range
    StatusOr<RowLocators> _build_row_id_range(RuntimeState* state, const Columns& row_locator,
                                              SmallPermutation* permutation, Buffer<uint32_t>* replicated);
    // fetch data by rowid range
    StatusOr<SmallPermutation> _sort_columns(RuntimeState* state, const Columns& columns);

    StatusOr<ChunkPtr> _late_materialize_by_row_locators(RuntimeState* state, const std::vector<SlotDescriptor*>& slots,
                                                         const RowLocators& row_locators, const ChunkPtr& chunk);

    // Prepares `adaptor` for the rows of `row_locator` and returns the iterator over them. `pool` keeps what the
    // adaptor allocates for the read.
    StatusOr<ChunkIteratorPtr> _open_row_locator(RuntimeState* state, GlobalLateMaterilizationContext* glm_ctx,
                                                 LookUpTabletAdaptor* adaptor, ObjectPool* pool,
                                                 const std::vector<SlotDescriptor*>& slots,
                                                 const RowLocatorTuple& row_locator);
    // Reads every row of `iterator` into `chunks`, then closes it.
    Status _drain_row_locator(const ChunkIteratorPtr& iterator, const SparseRange<rowid_t>& row_id_ranges,
                              std::vector<ChunkPtr>* chunks);
    // Adds what the reads of a locator added to its adaptor's stats, from `before` to `after`, to the profile.
    void _report_row_locator_stats(const OlapReaderStatistics& before, const OlapReaderStatistics& after);

    // Reads the rows of one locator through `adaptor`, appending the chunks to `chunks`.
    Status _read_row_locator(RuntimeState* state, GlobalLateMaterilizationContext* glm_ctx,
                             LookUpTabletAdaptor* adaptor, ObjectPool* pool, const std::vector<SlotDescriptor*>& slots,
                             const RowLocatorTuple& row_locator, std::vector<ChunkPtr>* chunks);

    // Opens every locator on the load segment pool, each with its own adaptor, and starts its read-ahead; then reads
    // the locators one after another into the slot of `locator_chunks` at their index. Returns the first error in
    // locator order.
    Status _read_row_locators_in_parallel(RuntimeState* state, GlobalLateMaterilizationContext* glm_ctx,
                                          const std::vector<SlotDescriptor*>& slots, const RowLocators& row_locators,
                                          std::vector<std::vector<ChunkPtr>>* locator_chunks);

private:
    LookUpTabletAdaptorPtr _tablet_adaptor;
    RowPositionDescriptor::Type _row_pos_type;
};

} // namespace starrocks::pipeline
