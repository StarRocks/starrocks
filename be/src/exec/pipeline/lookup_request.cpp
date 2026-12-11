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

#include "exec/pipeline/lookup_request.h"

#include <brpc/controller.h>

#include <future>
#include <memory>

#include "base/container/raw_container.h"
#include "base/failpoint/fail_point.h"
#include "base/status.h"
#include "base/utility/defer_op.h"
#include "column/chunk.h"
#include "column/chunk_factory.h"
#include "column/column_helper.h"
#include "column/serde/column_array_serde.h"
#include "column/sorting/sort_permute.h"
#include "column/sorting/sorting.h"
#include "column/vectorized_fwd.h"
#include "common/config_lake_fwd.h"
#include "common/object_pool.h"
#include "common/runtime_profile.h"
#include "compute_env/query/query_remote_read.h"
#include "connector/hive/hive_connector.h"
#include "connector/hive/iceberg_global_late_materialization_context.h"
#include "exec/pipeline/lookup_operator.h"
#include "exec/pipeline/query_context.h"
#include "exprs/expr_executor.h"
#include "exprs/expr_factory.h"
#include "fs/remote_read_context.h"
#include "runtime/chunk_accumulator.h"
#include "runtime/current_thread.h"
#include "runtime/descriptors.h"
#include "runtime/runtime_env.h"
#include "runtime/runtime_state.h"
#include "storage_primitive/range.h"
#include "storage_primitive/storage_stats.h"

namespace starrocks::pipeline {

DEFINE_FAIL_POINT(lookup_request_failed);

// Deserialize remote request payload into a reusable chunk for processing.
Status RemoteLookUpRequestContext::collect_input_columns(ChunkPtr chunk) {
    request_chunk = std::make_shared<Chunk>();
    for (size_t i = 0; i < request->request_columns_size(); i++) {
        const auto& pcolumn = request->request_columns(i);
        SlotId slot_id = pcolumn.slot_id();
        int64_t data_size = pcolumn.data_size();
        auto dst_col = chunk->get_column_by_slot_id(slot_id)->as_mutable_raw_ptr();
        auto col = dst_col->clone_empty();
        VLOG_FILE << "deserialize column, slot_id: " << slot_id << ", data_size: " << data_size
                  << ", column: " << col->get_name();
        const uint8_t* buff = reinterpret_cast<const uint8_t*>(pcolumn.data().data());
        const auto* end = buff + data_size;
        auto ret = serde::ColumnArraySerde::deserialize(buff, end, col.get());
        if (!ret.ok()) {
            auto msg = fmt::format("deserialize column failed, slot_id: {}, data_size: {}", slot_id, data_size);
            LOG(WARNING) << msg;
            return Status::InternalError(msg);
        }
        dst_col->append(*col, 0, col->size());
        request_chunk->append_column(std::move(col), slot_id);
    }
    chunk->check_or_die();
    VLOG_FILE << "RemoteLookUpRequestContext collect input columns: " << chunk->debug_columns();
    return Status::OK();
}

// Serialize the result subset and write it back to the RPC response attachment.
StatusOr<size_t> RemoteLookUpRequestContext::fill_response(const ChunkPtr& result_chunk,
                                                           const std::vector<SlotDescriptor*>& slots,
                                                           size_t start_offset) {
    size_t num_rows = request_chunk->num_rows();
    VLOG_FILE << "RemoteLookUpRequestContext fill response, num_rows: " << num_rows << ", slots: " << slots.size();
    std::vector<ColumnPtr> columns;
    size_t max_serialized_size = 0;
    for (const auto& slot : slots) {
        auto src_col = result_chunk->get_column_by_slot_id(slot->id());
        auto dst_col = src_col->clone_empty();
        dst_col->append(*src_col, start_offset, num_rows);
        max_serialized_size += serde::ColumnArraySerde::max_serialized_size(*dst_col);
        columns.emplace_back(std::move(dst_col));
    }
    // @TODO reuse serialize buffer
    raw::RawString serialize_buffer;
    serialize_buffer.resize(max_serialized_size);
    uint8_t* buff = reinterpret_cast<uint8_t*>(serialize_buffer.data());
    uint8_t* begin = buff;
    for (size_t i = 0; i < slots.size(); i++) {
        auto column = columns[i];
        auto pcolumn = response->add_columns();
        pcolumn->set_slot_id(slots[i]->id());
        uint8_t* start = buff;
        ASSIGN_OR_RETURN(buff, serde::ColumnArraySerde::serialize(*column, buff));
        pcolumn->set_data_size(buff - start);
        VLOG_FILE << "serialize column: " << slots[i]->id() << ", " << column->get_name()
                  << ", data_size: " << (buff - start);
    }
    size_t actual_serialize_size = buff - begin;
    auto* brpc_cntl = static_cast<brpc::Controller*>(cntl);
    brpc_cntl->response_attachment().append(serialize_buffer.data(), actual_serialize_size);

    return num_rows;
}

void RemoteLookUpRequestContext::callback(const Status& status) {
    VLOG_FILE << "RemoteLookUpRequestContext callback: " << status.to_string();
    status.to_protobuf(response->mutable_status());
    done->Run();
}

StatusOr<ChunkPtr> LookUpTask::_sort_chunk(RuntimeState* state, const ChunkPtr& chunk,
                                           const Columns& order_by_columns) {
    SortDescs sort_descs;
    sort_descs.descs.reserve(order_by_columns.size());
    for (size_t i = 0; i < order_by_columns.size(); i++) {
        sort_descs.descs.emplace_back(true, true);
    }
    _ctx->permutation.resize(0);

    RETURN_IF_ERROR(sort_and_tie_columns(state->cancelled_ref(), order_by_columns, sort_descs, &_ctx->permutation));
    auto sorted_chunk = chunk->clone_empty_with_slot(chunk->num_rows());
    materialize_by_permutation(sorted_chunk.get(), {chunk}, _ctx->permutation);

    return sorted_chunk;
}

// Derives row-id ranges for the incoming batch and records duplicates so
// downstream data can be replicated to match request cardinality.
StatusOr<ChunkPtr> IcebergV3LookUpTask::_calculate_row_id_range(
        RuntimeState* state, const ChunkPtr& request_chunk,
        phmap::flat_hash_map<int32_t, std::shared_ptr<SparseRange<int64_t>>>* row_id_ranges,
        Buffer<uint32_t>* replicated_offsets) {
    SCOPED_TIMER(_ctx->parent->_calculate_row_id_range_timer);
    // Step 1: Add position column to track original row order
    UInt32Column::MutablePtr position_column = UInt32Column::create();
    position_column->resize_uninitialized(request_chunk->num_rows());
    auto& position_data = position_column->get_data();
    for (size_t i = 0; i < request_chunk->num_rows(); i++) {
        position_data[i] = i;
    }
    request_chunk->append_column(std::move(position_column), Chunk::SORT_ORDINAL_COLUMN_SLOT_ID);
    request_chunk->check_or_die();

    // Step 2: Sort by scan_range_id and row_id for efficient range calculation
    auto scan_range_id_column = request_chunk->get_column_by_slot_id(_ctx->fetch_ref_slot_ids[0]);
    auto row_id_column = request_chunk->get_column_by_slot_id(_ctx->fetch_ref_slot_ids[1]);

    ASSIGN_OR_RETURN(auto sorted_chunk, _sort_chunk(state, request_chunk, {scan_range_id_column, row_id_column}));

    // Step 3: Calculate row_id ranges and replicated_offsets for duplicate handling
    const auto& nullable_scan_range_id_column = down_cast<NullableColumn*>(
            sorted_chunk->get_column_by_slot_id(_ctx->fetch_ref_slot_ids[0])->as_mutable_raw_ptr());
    DCHECK(!nullable_scan_range_id_column->has_null()) << "scan_range_id column should not have null";
    auto ordered_scan_range_id_column = Int32Column::static_pointer_cast(nullable_scan_range_id_column->data_column());
    const auto ordered_scan_range_ids = ordered_scan_range_id_column->immutable_data();

    const auto& nullable_row_id_column = down_cast<NullableColumn*>(
            sorted_chunk->get_column_by_slot_id(_ctx->fetch_ref_slot_ids[1])->as_mutable_raw_ptr());
    DCHECK(!nullable_row_id_column->has_null()) << "row_id column should not have null";
    auto ordered_row_id_column = Int64Column::static_pointer_cast(nullable_row_id_column->data_column());
    const auto ordered_row_ids = ordered_row_id_column->immutable_data();

    size_t num_rows = ordered_scan_range_id_column->size();

    int32_t cur_scan_range_id = ordered_scan_range_ids[0];
    int64_t cur_row_id = ordered_row_ids[0];
    Range<int64_t> cur_range(cur_row_id, cur_row_id + 1);

    replicated_offsets->emplace_back(0);
    replicated_offsets->emplace_back(1);

    bool has_duplicated_row = false;
    for (size_t i = 1; i < num_rows; i++) {
        int32_t scan_range_id = ordered_scan_range_ids[i];
        int64_t row_id = ordered_row_ids[i];
        if (scan_range_id == cur_scan_range_id) {
            // same scan range, check if need add a new range
            if (row_id == cur_range.end() - 1) {
                // Duplicate row_id found, increment replication count
                replicated_offsets->back()++;
                has_duplicated_row = true;
                continue;
            }
            if (row_id == cur_range.end()) {
                // Continuous range, expand current range
                cur_range.expand(1);
            } else {
                // Non-continuous, add current range to row_id_ranges
                auto [iter, _] =
                        row_id_ranges->try_emplace(cur_scan_range_id, std::make_shared<SparseRange<int64_t>>());
                iter->second->add(cur_range);
                cur_range = Range<int64_t>(row_id, row_id + 1);
            }
        } else {
            // Move to next scan range, add current range to row_id_ranges
            auto [iter, _] = row_id_ranges->try_emplace(cur_scan_range_id, std::make_shared<SparseRange<int64_t>>());
            iter->second->add(cur_range);
            cur_scan_range_id = scan_range_id;
            cur_range = Range<int64_t>(row_id, row_id + 1);
        }
        replicated_offsets->emplace_back(replicated_offsets->back() + 1);
    }
    // Add the last range
    auto [iter, _] = row_id_ranges->try_emplace(cur_scan_range_id, std::make_shared<SparseRange<int64_t>>());
    iter->second->add(cur_range);
    for (const auto& [scan_range_id, range] : *row_id_ranges) {
        VLOG_FILE << "scan_range_id: " << scan_range_id << ", range: " << range->to_string();
    }

    if (!has_duplicated_row) {
        replicated_offsets->clear();
    }
    return sorted_chunk;
}

TExpr create_between_expr(int32_t slot_id, int64_t start, int64_t end) {
    TExpr expr;
    std::vector<TExprNode>& nodes = expr.nodes;

    // Root node: COMPOUND_AND (slot_id >= start AND slot_id < end)
    TExprNode and_node;
    and_node.node_type = TExprNodeType::COMPOUND_PRED;
    and_node.opcode = TExprOpcode::COMPOUND_AND;
    and_node.__isset.opcode = true;
    and_node.num_children = 2;
    and_node.is_nullable = true;

    TTypeDesc bool_type;
    TTypeNode bool_type_node;
    bool_type_node.type = TTypeNodeType::SCALAR;
    bool_type_node.__isset.scalar_type = true;
    bool_type_node.scalar_type.type = TPrimitiveType::BOOLEAN;
    bool_type.types.push_back(bool_type_node);
    and_node.type = bool_type;

    nodes.push_back(and_node);

    // Left child: slot_id >= start
    TExprNode ge_node;
    ge_node.node_type = TExprNodeType::BINARY_PRED;
    ge_node.opcode = TExprOpcode::GE;
    ge_node.__isset.opcode = true;
    ge_node.num_children = 2;
    ge_node.is_nullable = true;
    ge_node.child_type = TPrimitiveType::BIGINT;
    ge_node.__isset.child_type = true;
    ge_node.type = bool_type;

    nodes.push_back(ge_node);

    // SlotRef for GE left operand
    TExprNode slot_ref_1;
    slot_ref_1.node_type = TExprNodeType::SLOT_REF;
    slot_ref_1.num_children = 0;
    slot_ref_1.is_nullable = true;

    TTypeDesc bigint_type;
    TTypeNode bigint_type_node;
    bigint_type_node.type = TTypeNodeType::SCALAR;
    bigint_type_node.__isset.scalar_type = true;
    bigint_type_node.scalar_type.type = TPrimitiveType::BIGINT;
    bigint_type.types.push_back(bigint_type_node);
    slot_ref_1.type = bigint_type;

    TSlotRef slot_ref_info_1;
    slot_ref_info_1.slot_id = slot_id;
    slot_ref_info_1.tuple_id = 0;
    slot_ref_1.slot_ref = slot_ref_info_1;
    slot_ref_1.__isset.slot_ref = true;

    nodes.push_back(slot_ref_1);

    // Literal for start value
    TExprNode literal_1;
    literal_1.node_type = TExprNodeType::INT_LITERAL;
    literal_1.num_children = 0;
    literal_1.is_nullable = false;
    literal_1.type = bigint_type;

    TIntLiteral int_literal_1;
    int_literal_1.value = start;
    literal_1.int_literal = int_literal_1;
    literal_1.__isset.int_literal = true;

    nodes.push_back(literal_1);

    // Right child: slot_id < end
    TExprNode le_node;
    le_node.node_type = TExprNodeType::BINARY_PRED;
    le_node.opcode = TExprOpcode::LT;
    le_node.__isset.opcode = true;
    le_node.num_children = 2;
    le_node.is_nullable = true;
    le_node.child_type = TPrimitiveType::BIGINT;
    le_node.__isset.child_type = true;
    le_node.type = bool_type;

    nodes.push_back(le_node);

    // SlotRef for LT left operand
    TExprNode slot_ref_2;
    slot_ref_2.node_type = TExprNodeType::SLOT_REF;
    slot_ref_2.num_children = 0;
    slot_ref_2.is_nullable = true;
    slot_ref_2.type = bigint_type;

    TSlotRef slot_ref_info_2;
    slot_ref_info_2.slot_id = slot_id;
    slot_ref_info_2.tuple_id = 0;
    slot_ref_2.slot_ref = slot_ref_info_2;
    slot_ref_2.__isset.slot_ref = true;

    nodes.push_back(slot_ref_2);

    // Literal for end value
    TExprNode literal_10;
    literal_10.node_type = TExprNodeType::INT_LITERAL;
    literal_10.num_children = 0;
    literal_10.is_nullable = false;
    literal_10.type = bigint_type;

    TIntLiteral int_literal_10;
    int_literal_10.value = end;
    literal_10.int_literal = int_literal_10;
    literal_10.__isset.int_literal = true;

    nodes.push_back(literal_10);

    return expr;
}

TExpr IcebergV3LookUpTask::create_row_id_filter_expr(SlotId slot_id, const SparseRange<int64_t>& row_id_range) {
    SCOPED_TIMER(_ctx->parent->_build_row_id_filter_timer);
    TExpr expr;
    std::vector<TExprNode>& nodes = expr.nodes;

    if (row_id_range.empty()) {
        // Return a false literal if no ranges
        TExprNode false_node;
        false_node.node_type = TExprNodeType::BOOL_LITERAL;
        false_node.num_children = 0;
        false_node.is_nullable = false;

        TTypeDesc bool_type;
        TTypeNode bool_type_node;
        bool_type_node.type = TTypeNodeType::SCALAR;
        bool_type_node.__isset.scalar_type = true;
        bool_type_node.scalar_type.type = TPrimitiveType::BOOLEAN;
        bool_type.types.push_back(bool_type_node);
        false_node.type = bool_type;

        TBoolLiteral bool_literal;
        bool_literal.value = false;
        false_node.bool_literal = bool_literal;
        false_node.__isset.bool_literal = true;

        nodes.push_back(false_node);
        return expr;
    }

    if (row_id_range.size() == 1) {
        return create_between_expr(slot_id, row_id_range[0].begin(), row_id_range[0].end());
    }

    TTypeDesc bool_type;
    TTypeNode bool_type_node;
    bool_type_node.type = TTypeNodeType::SCALAR;
    bool_type_node.__isset.scalar_type = true;
    bool_type_node.scalar_type.type = TPrimitiveType::BOOLEAN;
    bool_type.types.push_back(bool_type_node);

    TTypeDesc bigint_type;
    TTypeNode bigint_type_node;
    bigint_type_node.type = TTypeNodeType::SCALAR;
    bigint_type_node.__isset.scalar_type = true;
    bigint_type_node.scalar_type.type = TPrimitiveType::BIGINT;
    bigint_type.types.push_back(bigint_type_node);

    auto emit_between = [&](const Range<int64_t>& range) {
        // AND node for this range
        TExprNode and_node;
        and_node.node_type = TExprNodeType::COMPOUND_PRED;
        and_node.opcode = TExprOpcode::COMPOUND_AND;
        and_node.__isset.opcode = true;
        and_node.num_children = 2;
        and_node.is_nullable = true;
        and_node.type = bool_type;
        nodes.push_back(and_node);

        // GE node: slot_id >= range.begin
        TExprNode ge_node;
        ge_node.node_type = TExprNodeType::BINARY_PRED;
        ge_node.opcode = TExprOpcode::GE;
        ge_node.__isset.opcode = true;
        ge_node.num_children = 2;
        ge_node.is_nullable = true;
        ge_node.child_type = TPrimitiveType::BIGINT;
        ge_node.__isset.child_type = true;
        ge_node.type = bool_type;
        nodes.push_back(ge_node);

        // SlotRef for GE
        TExprNode slot_ref_ge;
        slot_ref_ge.node_type = TExprNodeType::SLOT_REF;
        slot_ref_ge.num_children = 0;
        slot_ref_ge.is_nullable = true;
        slot_ref_ge.type = bigint_type;

        TSlotRef slot_ref_info_ge;
        slot_ref_info_ge.slot_id = slot_id;
        slot_ref_info_ge.tuple_id = 0;
        slot_ref_ge.slot_ref = slot_ref_info_ge;
        slot_ref_ge.__isset.slot_ref = true;
        nodes.push_back(slot_ref_ge);

        // Literal for range.begin
        TExprNode literal_begin;
        literal_begin.node_type = TExprNodeType::INT_LITERAL;
        literal_begin.num_children = 0;
        literal_begin.is_nullable = false;
        literal_begin.type = bigint_type;

        TIntLiteral int_literal_begin;
        int_literal_begin.value = range.begin();
        literal_begin.int_literal = int_literal_begin;
        literal_begin.__isset.int_literal = true;
        nodes.push_back(literal_begin);

        // LT node: slot_id < range.end
        TExprNode lt_node;
        lt_node.node_type = TExprNodeType::BINARY_PRED;
        lt_node.opcode = TExprOpcode::LT;
        lt_node.__isset.opcode = true;
        lt_node.num_children = 2;
        lt_node.is_nullable = true;
        lt_node.child_type = TPrimitiveType::BIGINT;
        lt_node.__isset.child_type = true;
        lt_node.type = bool_type;
        nodes.push_back(lt_node);

        // SlotRef for LT
        TExprNode slot_ref_lt;
        slot_ref_lt.node_type = TExprNodeType::SLOT_REF;
        slot_ref_lt.num_children = 0;
        slot_ref_lt.is_nullable = true;
        slot_ref_lt.type = bigint_type;

        TSlotRef slot_ref_info_lt;
        slot_ref_info_lt.slot_id = slot_id;
        slot_ref_info_lt.tuple_id = 0;
        slot_ref_lt.slot_ref = slot_ref_info_lt;
        slot_ref_lt.__isset.slot_ref = true;
        nodes.push_back(slot_ref_lt);

        // Literal for range.end
        TExprNode literal_end;
        literal_end.node_type = TExprNodeType::INT_LITERAL;
        literal_end.num_children = 0;
        literal_end.is_nullable = false;
        literal_end.type = bigint_type;

        TIntLiteral int_literal_end;
        int_literal_end.value = range.end();
        literal_end.int_literal = int_literal_end;
        literal_end.__isset.int_literal = true;
        nodes.push_back(literal_end);
    };

    auto build_or = [&](auto&& self, size_t left, size_t right) -> void {
        if (left == right) {
            emit_between(row_id_range[left]);
            return;
        }

        TExprNode or_node;
        or_node.node_type = TExprNodeType::COMPOUND_PRED;
        or_node.opcode = TExprOpcode::COMPOUND_OR;
        or_node.__isset.opcode = true;
        or_node.num_children = 2;
        or_node.is_nullable = true;
        or_node.type = bool_type;
        nodes.push_back(or_node);

        size_t mid = left + (right - left) / 2;
        self(self, left, mid);
        self(self, mid + 1, right);
    };

    build_or(build_or, 0, row_id_range.size() - 1);

    return expr;
}

// Scans the Iceberg storage engine for the calculated row-id ranges and
// accumulates the resulting columns.
StatusOr<ChunkPtr> IcebergV3LookUpTask::_get_data_from_storage(
        RuntimeState* state, const std::vector<SlotDescriptor*>& slots,
        const phmap::flat_hash_map<int32_t, std::shared_ptr<SparseRange<int64_t>>>& row_id_ranges) {
    SCOPED_TIMER(_ctx->parent->_get_data_from_storage_timer);
    ChunkPtr result_chunk;
    for (const auto& [scan_range_id, row_id_range] : row_id_ranges) {
        ObjectPool obj_pool;

        // Create filter expression for row_id column
        TExpr expr = create_row_id_filter_expr(_ctx->lookup_ref_slot_ids[1], *row_id_range);

        ExprContext* expr_ctx = nullptr;
        RETURN_IF_ERROR(ExprFactory::create_expr_tree(&obj_pool, expr, &expr_ctx, state, false));
        std::vector<ExprContext*> conjunct_ctxs{expr_ctx};

        RETURN_IF_ERROR(ExprExecutor::prepare(conjunct_ctxs, state));
        RETURN_IF_ERROR(ExprExecutor::open(conjunct_ctxs, state));

        // Build HiveDataSource for this scan range
        auto glm_ctx = down_cast<IcebergGlobalLateMaterilizationContext*>(
                state->query_runtime_state()->global_late_materialization_ctx_mgr()->get_ctx(_ctx->scan_id));
        if (glm_ctx == nullptr) {
            return Status::InternalError("GlobalLateMaterilizationContext not found for scan_id: " +
                                         std::to_string(_ctx->scan_id));
        }
        auto hdfs_scan_node = glm_ctx->hdfs_scan_node;
        hdfs_scan_node.tuple_id = _ctx->request_tuple_id;

        auto provider = std::make_unique<connector::HiveDataSourceProvider>(_ctx->scan_id, hdfs_scan_node);
        const auto& scan_range = glm_ctx->get_hdfs_scan_range(scan_range_id);
        auto data_source = std::make_shared<connector::HiveDataSource>(provider.get(), scan_range);
        data_source->set_runtime_profile(_ctx->profile);
        data_source->set_predicates(conjunct_ctxs);

        RETURN_IF_ERROR(data_source->open(state));
        do {
            ChunkPtr chunk = std::make_shared<Chunk>();
            auto status = data_source->get_next(state, &chunk);
            if (status.is_end_of_file()) {
                break;
            }
            RETURN_IF_ERROR(status);
            if (chunk->num_rows() == 0) {
                break;
            }

            // Accumulate data from multiple chunks. Keep the row_id column and tag every row with its
            // scan range: process() orders the rows by (scan_range_id, row_id) to pair them with the
            // requests, because neither the file order nor the scan range iteration order follows it.
            auto scan_range_id_col = Int32Column::create(chunk->num_rows(), scan_range_id);
            if (result_chunk == nullptr) {
                result_chunk = std::make_shared<Chunk>();
                for (const auto& [slot_id, idx] : chunk->get_slot_id_to_index_map()) {
                    if (slot_id == _ctx->lookup_ref_slot_ids[0]) {
                        continue;
                    }
                    auto src_col = chunk->get_column_by_index(idx);
                    result_chunk->append_column(std::move(src_col), slot_id);
                }
                result_chunk->append_column(std::move(scan_range_id_col), _ctx->lookup_ref_slot_ids[0]);
            } else {
                for (const auto& [slot_id, idx] : chunk->get_slot_id_to_index_map()) {
                    if (slot_id == _ctx->lookup_ref_slot_ids[0]) {
                        continue;
                    }
                    auto src_col = chunk->get_column_by_index(idx);
                    auto dst_col = result_chunk->get_column_by_slot_id(slot_id)->as_mutable_raw_ptr();
                    dst_col->append(*src_col, 0, chunk->num_rows());
                }
                result_chunk->get_column_by_slot_id(_ctx->lookup_ref_slot_ids[0])
                        ->as_mutable_raw_ptr()
                        ->append(*scan_range_id_col, 0, chunk->num_rows());
            }
        } while (true);
        data_source->close(state);
    }
    return result_chunk;
}

// Executes the Iceberg lookup: build row-id ranges, fetch data, reorder to the
// original request layout, and feed responses back to each waiting context.
Status IcebergV3LookUpTask::process(RuntimeState* state, const ChunkPtr& request_chunk) {
    VLOG_FILE << "IcebergV3LookUpTask process, request_ctxs size: " << _ctx->request_ctxs.size();
    if (_ctx->request_ctxs.empty()) {
        return Status::OK();
    }

    // Calculate row_id ranges and fetch data from storage
    phmap::flat_hash_map<int32_t, std::shared_ptr<SparseRange<int64_t>>> row_id_ranges;
    Buffer<uint32_t> replicated_offsets;
    ASSIGN_OR_RETURN(auto sorted_chunk,
                     _calculate_row_id_range(state, request_chunk, &row_id_ranges, &replicated_offsets));
    ASSIGN_OR_RETURN(auto result_chunk, _get_data_from_storage(state, {}, row_id_ranges));

    // sorted_chunk is ordered by (scan_range_id, row_id) with duplicates collapsed, while storage returns
    // each file's rows in file order and the scan ranges in hash-map order. A file's row ids need not
    // ascend with the row position (an UPDATE or a sorted rewrite keeps each row's original _row_id), so
    // order the fetched rows by the same key before pairing them with the requests by position.
    const size_t expected_rows = replicated_offsets.empty() ? sorted_chunk->num_rows() : replicated_offsets.size() - 1;
    if (result_chunk == nullptr || result_chunk->num_rows() != expected_rows) {
        return Status::InternalError(fmt::format("Iceberg lookup fetched {} rows for {} requested row ids",
                                                 result_chunk == nullptr ? 0 : result_chunk->num_rows(),
                                                 expected_rows));
    }
    ASSIGN_OR_RETURN(result_chunk, _sort_chunk(state, result_chunk,
                                               {result_chunk->get_column_by_slot_id(_ctx->lookup_ref_slot_ids[0]),
                                                result_chunk->get_column_by_slot_id(_ctx->lookup_ref_slot_ids[1])}));

    {
        auto unordered_position_column = sorted_chunk->get_column_by_slot_id(Chunk::SORT_ORDINAL_COLUMN_SLOT_ID);
        if (!replicated_offsets.empty()) {
            // Replicate data for duplicate row_ids
            for (const auto& [slot_id, _] : result_chunk->get_slot_id_to_index_map()) {
                auto old_column = result_chunk->get_column_by_slot_id(slot_id)->as_mutable_raw_ptr();
                ASSIGN_OR_RETURN(auto new_column, old_column->replicate(replicated_offsets));
                result_chunk->append_or_update_column(std::move(new_column), slot_id);
            }
            result_chunk->check_or_die();
        }
        result_chunk->append_column(unordered_position_column, Chunk::SORT_ORDINAL_COLUMN_SLOT_ID);
        result_chunk->check_or_die();
        ASSIGN_OR_RETURN(auto sorted_result_chunk, _sort_chunk(state, result_chunk, {unordered_position_column}));
        result_chunk = sorted_result_chunk;
    }
    VLOG_FILE << "IcebergV3LookUpTask fill response, result_chunk: " << result_chunk->debug_columns();

    // Collect slots to fill response, excluding lookup ref columns
    auto tuple_desc = state->desc_tbl().get_tuple_descriptor(_ctx->request_tuple_id);
    std::vector<SlotDescriptor*> slots;

    for (const auto& slot : tuple_desc->slots()) {
        if (slot->id() == _ctx->lookup_ref_slot_ids[0] || slot->id() == _ctx->lookup_ref_slot_ids[1]) {
            continue;
        }
        slots.emplace_back(slot);
    }
    {
        SCOPED_TIMER(_ctx->parent->_fill_response_timer);
        size_t start_offset = 0;
        for (const auto& request_ctx : _ctx->request_ctxs) {
            ASSIGN_OR_RETURN(auto num_rows, request_ctx->fill_response(result_chunk, slots, start_offset));
            start_offset += num_rows;
        }
    }

    return Status::OK();
}

Status NativeLookUpTask::process(RuntimeState* state, const ChunkPtr& request_chunk) {
    FAIL_POINT_TRIGGER_RETURN_ERROR(lookup_request_failed);

    // For native lookup, the request chunk is already in the expected order and contains all necessary columns,
    // so we can directly fill the response without additional processing.
    if (_ctx->request_ctxs.empty()) {
        return Status::OK();
    }

    SmallPermutation permutation;
    Buffer<uint32_t> replicated;

    Columns columns;

    for (size_t i = 0; i < _ctx->fetch_ref_slot_ids.size(); i++) {
        columns.push_back(request_chunk->get_column_by_slot_id(_ctx->fetch_ref_slot_ids[i]));
    }

    ASSIGN_OR_RETURN(auto locators, _build_row_id_range(state, columns, &permutation, &replicated));

    auto tuple_desc = state->desc_tbl().get_tuple_descriptor(_ctx->request_tuple_id);

    std::vector<SlotDescriptor*> query_slots;

    // skip all request column (they have existed in request chunk)
    auto should_keep = [&](SlotDescriptor* slot) {
        int id = slot->id();
        return !std::ranges::any_of(_ctx->lookup_ref_slot_ids, [&](int ref_id) { return id == ref_id; });
    };

    const auto& slots = tuple_desc->slots();

    for (auto* slot : slots | std::views::filter(should_keep)) {
        query_slots.push_back(slot);
    }

    ASSIGN_OR_RETURN(auto late_materialized_chunk,
                     _late_materialize_by_row_locators(state, query_slots, locators, request_chunk));

    if (!replicated.empty()) {
        auto chunk = std::make_shared<Chunk>();
        for (const auto& [slot_id, _] : late_materialized_chunk->get_slot_id_to_index_map()) {
            auto old_column = late_materialized_chunk->get_column_by_slot_id(slot_id)->as_mutable_raw_ptr();
            ASSIGN_OR_RETURN(auto new_column, old_column->replicate(replicated));
            chunk->append_column(std::move(new_column), slot_id);
        }
        late_materialized_chunk = std::move(chunk);
    }
    {
        size_t num_rows = late_materialized_chunk->num_rows();
        auto sorted_chunk = late_materialized_chunk->clone_empty_with_slot(num_rows);
        materialize_by_permutation_single(sorted_chunk.get(), late_materialized_chunk, permutation);
        late_materialized_chunk = std::move(sorted_chunk);
    }

    {
        size_t start_offset = 0;
        for (const auto& request_ctx : _ctx->request_ctxs) {
            ASSIGN_OR_RETURN(auto num_rows,
                             request_ctx->fill_response(late_materialized_chunk, query_slots, start_offset));
            start_offset += num_rows;
        }
    }

    return Status::OK();
}

// Generate the inverse of a given permutation.
SmallPermutation transform(const SmallPermutation& origin) {
    SmallPermutation result;
    result.resize(origin.size());

    for (size_t i = 0; i < origin.size(); ++i) {
        result[origin[i].index_in_chunk].index_in_chunk = i;
    }

    return result;
}

auto NativeLookUpTask::_build_row_id_range(RuntimeState* state, const Columns& row_locator, SmallPermutation* output,
                                           Buffer<uint32_t>* replicated) -> StatusOr<RowLocators> {
    DCHECK_EQ(row_locator[0]->size(), row_locator[1]->size());
    DCHECK_EQ(row_locator[0]->size(), row_locator[2]->size());

    for (const auto& col : row_locator) {
        DCHECK(!col->is_constant()) << "row locator columns should not be constant";
        DCHECK(!col->is_nullable() || !col->has_null());
    }

    ASSIGN_OR_RETURN(auto permutation, _sort_columns(state, row_locator));

    auto chunk = std::make_shared<Chunk>();
    for (size_t i = 0; i < row_locator.size(); ++i) {
        chunk->append_column(row_locator[i], i);
    }

    auto sorted_chunk = chunk->clone_empty_with_slot(chunk->num_rows());

    materialize_by_permutation_single(sorted_chunk.get(), chunk, permutation);

    {
        // right now we only have semantics a[i] = b[c[i]] (in materialize_by_permutation_single). so we need to transform permutation.
        // if we implement semantics a[c[i]] = b[i], then we can directly use the permutation from sort_and_tie_columns without transformation.
        *output = transform(permutation);
    }

    size_t num_rows = sorted_chunk->num_rows();
    const auto& sorted_columns = sorted_chunk->columns();

    const auto& tablet_id_column = ColumnHelper::get_data_column_by_type<TYPE_BIGINT>(sorted_columns[0]);
    const auto& rss_id_column = ColumnHelper::get_data_column_by_type<TYPE_INT>(sorted_columns[1]);
    const auto& row_id_column = ColumnHelper::get_data_column_by_type<TYPE_BIGINT>(sorted_columns[2]);

    const auto tablet_ids = tablet_id_column->immutable_data();
    const auto rss_ids = rss_id_column->immutable_data();
    const auto row_ids = row_id_column->immutable_data();

    std::vector<RowLocatorTuple> locators;

    if (num_rows == 0) {
        return locators;
    }

    int64_t cur_tablet = tablet_ids[0];
    uint32_t cur_rss_id = rss_ids[0];

    SparseRange<rowid_t> ranges;
    Range<rowid_t> cur_range(row_ids[0], row_ids[0] + 1);

    replicated->push_back(0);
    uint32_t current_group_size = 1;

    for (size_t i = 1; i < num_rows; ++i) {
        int64_t tablet = tablet_ids[i];
        uint32_t rssid = rss_ids[i];
        rowid_t rowid = row_ids[i];

        bool same_locator = tablet == tablet_ids[i - 1] && rssid == rss_ids[i - 1] && rowid == row_ids[i - 1];

        bool same_segment = tablet == cur_tablet && rssid == cur_rss_id;

        if (same_locator) {
            current_group_size++;
        } else {
            replicated->push_back(replicated->back() + current_group_size);
            current_group_size = 1;
        }

        // not the same segment file
        if (!same_segment) {
            ranges.add(cur_range);
            locators.emplace_back(cur_tablet, cur_rss_id, std::move(ranges));

            // reset
            ranges = SparseRange<rowid_t>();
            cur_range = Range<rowid_t>(rowid, rowid + 1);

            cur_tablet = tablet;
            cur_rss_id = rssid;

            continue;
        }

        // rowid continuous -> expand current range
        if (rowid == cur_range.end()) {
            cur_range.expand(1);
        }

        // new rowid -> new range
        else if (rowid != cur_range.end() - 1) {
            ranges.add(cur_range);
            cur_range = Range<rowid_t>(rowid, rowid + 1);
        }
    }

    // flush the last range
    ranges.add(cur_range);
    locators.emplace_back(cur_tablet, cur_rss_id, std::move(ranges));
    replicated->push_back(replicated->back() + current_group_size);

    return locators;
}

StatusOr<SmallPermutation> NativeLookUpTask::_sort_columns(RuntimeState* state, const Columns& columns) {
    SortDescs sort_descs;
    sort_descs.descs.reserve(columns.size());
    for (size_t i = 0; i < columns.size(); i++) {
        sort_descs.descs.emplace_back(true, true);
    }
    SmallPermutation permutation = create_small_permutation(columns[0]->size());
    RETURN_IF_ERROR(sort_and_tie_columns(state->cancelled_ref(), columns, sort_descs, permutation));
    return permutation;
}

auto NativeLookUpTask::_late_materialize_by_row_locators(RuntimeState* state, const std::vector<SlotDescriptor*>& slots,
                                                         const RowLocators& row_locators, const ChunkPtr& chunk)
        -> StatusOr<ChunkPtr> {
    ChunkAccumulator accumulator(chunk->num_rows());

    // acquire global late materialization context
    auto scan_id = _ctx->scan_id;
    auto glm_ctx = state->query_runtime_state()->global_late_materialization_ctx_mgr()->get_ctx(_ctx->scan_id);
    if (glm_ctx == nullptr) {
        return Status::InternalError("GlobalLateMaterilizationContext not found for scan_id: " +
                                     std::to_string(scan_id));
    }

    ObjectPool obj_pool;

    // On shared-data, a locator whose segment is not cached waits on a chain of dependent object-storage reads
    // (segment footers, the ordinal index of each fetched column, the data pages), so reading the locators one
    // after another adds those chains up. Read them in parallel and keep their order for the permutation.
    std::vector<std::vector<ChunkPtr>> locator_chunks(row_locators.size());
    auto* parent = _ctx->parent;
    if (parent != nullptr) {
        COUNTER_UPDATE(parent->_row_locator_counter, row_locators.size());
    }
    SCOPED_TIMER(parent != nullptr ? parent->_read_row_locators_timer : nullptr);
    // Like the segment opens of a query scan, the locators are opened in parallel only under lake_scan_parallel_segment_open
    // while the remote I/O scheduler is on.
    if (_row_pos_type == RowPositionDescriptor::Type::LAKE_SCAN && row_locators.size() > 1 &&
        config::lake_scan_parallel_segment_open && remote_io_scheduler_enabled()) {
        RETURN_IF_ERROR(_read_row_locators_in_parallel(state, glm_ctx, slots, row_locators, &locator_chunks));
    } else {
        for (size_t i = 0; i < row_locators.size(); i++) {
            RETURN_IF_ERROR(_read_row_locator(state, glm_ctx, _tablet_adaptor.get(), &obj_pool, slots, row_locators[i],
                                              &locator_chunks[i]));
        }
    }
    for (auto& chunks : locator_chunks) {
        for (auto& chunk : chunks) {
            RETURN_IF_ERROR(accumulator.push(std::move(chunk)));
        }
    }

    accumulator.finalize();
    auto accumulated = accumulator.pull();

    for (const auto& slot : slots) {
        size_t column_index = accumulated->schema()->get_field_index_by_name(slot->col_name());
        accumulated->set_slot_id_to_index(slot->id(), column_index);
        auto column = accumulated->get_column_by_slot_id(slot->id());
        if (slot->is_nullable() && !column->is_nullable()) {
            auto nullable_column = NullableColumn::wrap_if_necessary(std::move(column));
            accumulated->update_column(std::move(nullable_column), slot->id());
        }
    }

    return accumulated;
}

StatusOr<ChunkIteratorPtr> NativeLookUpTask::_open_row_locator(RuntimeState* state,
                                                               GlobalLateMaterilizationContext* glm_ctx,
                                                               LookUpTabletAdaptor* adaptor, ObjectPool* pool,
                                                               const std::vector<SlotDescriptor*>& slots,
                                                               const RowLocatorTuple& row_locator) {
    const auto& [tablet_id, rssid, row_id_ranges] = row_locator;
    RETURN_IF_ERROR(adaptor->capture(glm_ctx));
    RETURN_IF_ERROR(adaptor->init(tablet_id));
    RETURN_IF_ERROR(adaptor->init_schema(state));
    RETURN_IF_ERROR(adaptor->init_access_path(state, pool));
    RETURN_IF_ERROR(adaptor->init_global_dicts(state, pool, slots));
    RETURN_IF_ERROR(adaptor->init_read_columns(slots));
    return adaptor->get_iterator(rssid, row_id_ranges);
}

Status NativeLookUpTask::_drain_row_locator(const ChunkIteratorPtr& iterator, const SparseRange<rowid_t>& row_id_ranges,
                                            std::vector<ChunkPtr>* chunks) {
    // The iterator adds the IO of its column files to the stats when it closes: close it before they are reported.
    DeferOp close_iterator([&iterator]() { iterator->close(); });
    do {
        ChunkPtr chunk(ChunkFactory::new_chunk_pooled(iterator->output_schema(), row_id_ranges.span_size()));
        auto status = iterator->get_next(chunk.get());
        if (status.is_end_of_file()) {
            break;
        }
        RETURN_IF_ERROR(status);
        chunks->emplace_back(std::move(chunk));
    } while (true);
    return Status::OK();
}

void NativeLookUpTask::_report_row_locator_stats(const OlapReaderStatistics& before,
                                                 const OlapReaderStatistics& after) {
    if (auto* parent = _ctx->parent; parent != nullptr) {
        COUNTER_UPDATE(parent->_row_locator_io_timer, after.io_ns - before.io_ns);
        COUNTER_UPDATE(parent->_row_locator_remote_io_counter, after.io_count_remote - before.io_count_remote);
        COUNTER_UPDATE(parent->_row_locator_remote_bytes_counter,
                       after.compressed_bytes_read_remote - before.compressed_bytes_read_remote);
    }
}

Status NativeLookUpTask::_read_row_locator(RuntimeState* state, GlobalLateMaterilizationContext* glm_ctx,
                                           LookUpTabletAdaptor* adaptor, ObjectPool* pool,
                                           const std::vector<SlotDescriptor*>& slots,
                                           const RowLocatorTuple& row_locator, std::vector<ChunkPtr>* chunks) {
    // The adaptor's stats add up over its reads, so report what this read added.
    const OlapReaderStatistics before = adaptor->stats();
    DeferOp report_stats([&]() { _report_row_locator_stats(before, adaptor->stats()); });
    ASSIGN_OR_RETURN(auto iterator, _open_row_locator(state, glm_ctx, adaptor, pool, slots, row_locator));
    return _drain_row_locator(iterator, std::get<2>(row_locator), chunks);
}

Status NativeLookUpTask::_read_row_locators_in_parallel(RuntimeState* state, GlobalLateMaterilizationContext* glm_ctx,
                                                        const std::vector<SlotDescriptor*>& slots,
                                                        const RowLocators& row_locators,
                                                        std::vector<std::vector<ChunkPtr>>* locator_chunks) {
    const size_t num_locators = row_locators.size();
    // The adaptor keeps the state of one read, so each locator gets its own, with its own pool.
    std::vector<LookUpTabletAdaptorPtr> adaptors(num_locators);
    std::vector<std::unique_ptr<ObjectPool>> pools(num_locators);
    std::vector<ChunkIteratorPtr> iterators(num_locators);
    for (size_t i = 0; i < num_locators; i++) {
        ASSIGN_OR_RETURN(adaptors[i], create_look_up_tablet_adaptor(_row_pos_type));
        pools[i] = std::make_unique<ObjectPool>();
    }
    // Each adaptor is new: all its stats are this lookup's.
    DeferOp report_stats([&]() {
        const OlapReaderStatistics none;
        for (const auto& adaptor : adaptors) {
            if (adaptor != nullptr) {
                _report_row_locator_stats(none, adaptor->stats());
            }
        }
    });
    // The pool threads do not see this thread's scoped context: charge the memory and the remote reads to the query.
    MemTracker* mem_tracker = CurrentThread::mem_tracker();
    const RemoteReadContext remote_read = query_remote_read_context(state);
    std::atomic<int64_t> read_ahead_started = 0;

    // Open every locator's segment and start fetching what it will read on the pool, in parallel: a cold locator
    // waits on a chain of dependent object-storage reads (its segment footer, the ordinal index of each fetched
    // column), which then overlap instead of adding up. The data pages the rows are in are warmed into the local
    // cache by the read-ahead of the segment iterator, without being held in memory: the rows themselves are read
    // below, one locator after another, so that one locator's pages and chunks are in memory at a time.
    {
        std::vector<std::future<Status>> futures;
        futures.reserve(num_locators);
        // The tasks refer to locals of this frame: none may outlive it, also on an early return.
        DeferOp wait_futures([&futures]() {
            for (auto& future : futures) {
                if (future.valid()) {
                    future.wait();
                }
            }
        });
        for (size_t i = 0; i < num_locators; i++) {
            auto task = std::make_shared<std::packaged_task<Status()>>([&, i, mem_tracker]() -> Status {
                if (state->is_cancelled()) {
                    return Status::Cancelled("cancelled while fetching rows");
                }
                SCOPED_THREAD_LOCAL_MEM_TRACKER_SETTER(mem_tracker);
                ScopedRemoteReadContext remote_read_scope(remote_read);
                ASSIGN_OR_RETURN(iterators[i], _open_row_locator(state, glm_ctx, adaptors[i].get(), pools[i].get(),
                                                                 slots, row_locators[i]));
                bool started = false;
                // A failure to get ready is returned again by the read, in locator order.
                if (iterators[i]->start_read_ahead(&started).ok() && started) {
                    read_ahead_started++;
                }
                return Status::OK();
            });
            futures.emplace_back(task->get_future());
            if (!RuntimeEnv::GetInstance()->load_segment_thread_pool()->submit_func([task]() { (*task)(); }).ok()) {
                (*task)();
            }
        }
        Status first_error;
        for (auto& future : futures) {
            auto st = future.get();
            if (first_error.ok() && !st.ok()) {
                first_error = std::move(st);
            }
        }
        RETURN_IF_ERROR(first_error);
    }
    if (auto* parent = _ctx->parent; parent != nullptr) {
        COUNTER_UPDATE(parent->_row_locator_read_ahead_counter, read_ahead_started.load());
    }

    for (size_t i = 0; i < num_locators; i++) {
        if (state->is_cancelled()) {
            return Status::Cancelled("cancelled while fetching rows");
        }
        auto iterator = std::move(iterators[i]);
        RETURN_IF_ERROR(_drain_row_locator(iterator, std::get<2>(row_locators[i]), &(*locator_chunks)[i]));
    }
    return Status::OK();
}

} // namespace starrocks::pipeline
