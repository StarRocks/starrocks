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

#include "table_function_operator.h"

#include "runtime/current_thread.h"
#include "runtime/runtime_state.h"

namespace starrocks::pipeline {
void TableFunctionOperator::close(RuntimeState* state) {
    if (_table_function != nullptr && _table_function_state != nullptr) {
        (void)_table_function->close(state, _table_function_state);
        _table_function_state = nullptr;
    }
    Operator::close(state);
}

// Whether the current table-function result still owes the operator rows.
//
// This is the single source of truth for that question and must stay so: has_output(), pull_chunk()'s
// drain loop and _copy_result()'s emit loop all have to agree, or the operator either spins on an
// exhausted result or abandons rows it still owed. An earlier version of the LEFT JOIN work inlined
// this test in each of those places and missed one of them, which silently dropped injected rows.
//
// Two modes, because the two cursors measure different things:
//   * normally, progress is a position in the element column, and the result is drained when that
//     position reaches the end;
//   * under LEFT JOIN, _copy_result also injects a row for every zero-length bracket. Such a row
//     consumes no source element, so the element position can already sit at the end while brackets
//     are still owed. Progress then has to be counted in brackets.
bool TableFunctionOperator::_result_has_output() const {
    if (_table_function_result.first.empty() || _table_function_result.second == nullptr ||
        _table_function_result.second->size() <= 1) {
        return false;
    }
    const auto offsets_data = _table_function_result.second->immutable_data();
    const bool inject_missing_rows = _table_function_state != nullptr && _table_function_state->get_is_left_join();
    return inject_missing_rows ? _next_output_row_offset + 1 < offsets_data.size()
                               : _next_output_row < offsets_data.back();
}

bool TableFunctionOperator::has_output() const {
    if (_result_has_output()) {
        return true;
    }
    if (_input_chunk != nullptr && _table_function_state != nullptr &&
        _table_function_state->processed_rows() < _input_chunk->num_rows()) {
        return true;
    }
    return false;
}

bool TableFunctionOperator::need_input() const {
    return !has_output();
}

bool TableFunctionOperator::is_finished() const {
    return _is_finished && !has_output();
}

Status TableFunctionOperator::set_finishing(RuntimeState* state) {
    _is_finished = true;
    return Status::OK();
}

Status TableFunctionOperator::prepare(RuntimeState* state) {
    RETURN_IF_ERROR(Operator::prepare(state));
    if (_tnode.table_function_node.__isset.param_columns) {
        _param_slots.insert(_param_slots.end(), _tnode.table_function_node.param_columns.begin(),
                            _tnode.table_function_node.param_columns.end());
    } else {
        return Status::InternalError("param slots not set in table function node");
    }

    if (_tnode.table_function_node.__isset.outer_columns) {
        _outer_slots.insert(_outer_slots.end(), _tnode.table_function_node.outer_columns.begin(),
                            _tnode.table_function_node.outer_columns.end());
    } else {
        return Status::InternalError("outer slots not set in table function node");
    }

    if (_tnode.table_function_node.__isset.fn_result_columns) {
        _fn_result_slots.insert(_fn_result_slots.end(), _tnode.table_function_node.fn_result_columns.begin(),
                                _tnode.table_function_node.fn_result_columns.end());
    } else {
        return Status::InternalError("fn result slots not set in table function node");
    }

    // Get table function from TableFunctionResolver
    TFunction table_fn = _tnode.table_function_node.table_function.nodes[0].fn;
    std::string table_function_name = table_fn.name.function_name;
    std::vector<LogicalType> arg_types;
    for (const TTypeDesc& ttype_desc : table_fn.arg_types) {
        TypeDescriptor arg_type = TypeDescriptor::from_thrift(ttype_desc);
        arg_types.emplace_back(arg_type.type);
    }

    std::vector<LogicalType> return_types;
    for (const TTypeDesc& ttype_desc : table_fn.table_fn.ret_types) {
        TypeDescriptor return_type = TypeDescriptor::from_thrift(ttype_desc);
        return_types.emplace_back(return_type.type);
    }

    if (table_function_name == "unnest" && arg_types.size() > 1) {
        _table_function = get_table_function(table_function_name, {}, {}, table_fn.binary_type);
    } else {
        bool is_arrow_input = table_fn.__isset.input_type && table_fn.input_type == "arrow";
        _table_function =
                get_table_function(table_function_name, arg_types, return_types, table_fn.binary_type, is_arrow_input);
    }

    if (_table_function == nullptr) {
        return Status::InternalError("can't find table function " + table_function_name);
    }
    if (_tnode.table_function_node.__isset.fn_result_required) {
        _fn_result_required = _tnode.table_function_node.fn_result_required;
    } else {
        _fn_result_required = true;
    }
    RETURN_IF_ERROR(_table_function->init(table_fn, &_table_function_state));
    _table_function_state->set_is_required(_fn_result_required);
    _table_function_exec_timer = ADD_TIMER(_unique_metrics, "TableFunctionExecTime");
    _table_function_exec_counter = ADD_COUNTER(_unique_metrics, "TableFunctionExecCount", TUnit::UNIT);
    RETURN_IF_ERROR(_table_function->prepare(_table_function_state));
    return _table_function->open(state, _table_function_state);
}

StatusOr<ChunkPtr> TableFunctionOperator::pull_chunk(RuntimeState* state) {
    DCHECK(_input_chunk != nullptr);
    size_t max_chunk_size = state->chunk_size();
    Columns output_columns;

    if (_table_function_result.second == nullptr) {
        RETURN_IF_ERROR(_process_table_function(state));
    }

    output_columns.reserve(_outer_slots.size());
    for (int _outer_slot : _outer_slots) {
        output_columns.emplace_back(_input_chunk->get_column_by_slot_id(_outer_slot)->clone_empty());
    }
    for (size_t i = 0; i < _fn_result_slots.size(); ++i) {
        output_columns.emplace_back(_table_function_result.first[i]->clone_empty());
    }

    while (output_columns[0]->size() < max_chunk_size) {
        if (_result_has_output()) {
            _copy_result(output_columns, max_chunk_size);
        } else if (_table_function_state->processed_rows() < _input_chunk->num_rows()) {
            RETURN_IF_ERROR(_process_table_function(state));
        } else {
            DCHECK(!has_output());
            DCHECK(need_input());
            break;
        }
    }

    // Just return the chunk whether it's full or not in order to keep the semantics of pipeline
    for (const auto& column : output_columns) {
        RETURN_IF_ERROR(column->capacity_limit_reached());
    }
    return _build_chunk(output_columns);
}

Status TableFunctionOperator::push_chunk(RuntimeState* state, const ChunkPtr& chunk) {
    DCHECK(_input_chunk == nullptr || _table_function_state->processed_rows() >= _input_chunk->num_rows());
    _input_chunk = chunk;
    _input_index_of_first_result = 0;
    _next_output_row = 0;
    _next_output_row_offset = 0;
    Columns table_function_params;
    for (SlotId slotId : _param_slots) {
        table_function_params.emplace_back(_input_chunk->get_column_by_slot_id(slotId));
    }

    _table_function_state->set_params(table_function_params);
    _table_function_result.first.clear();
    _table_function_result.second = nullptr;
    return Status::OK();
}

ChunkPtr TableFunctionOperator::_build_chunk(const Columns& columns) {
    ChunkPtr chunk = std::make_shared<Chunk>();

    for (size_t i = 0; i < _outer_slots.size(); ++i) {
        chunk->append_column(columns[i], _outer_slots[i]);
    }

    if (_fn_result_required) {
        for (size_t i = 0; i < _fn_result_slots.size(); ++i) {
            chunk->append_column(columns[_outer_slots.size() + i], _fn_result_slots[i]);
        }
    }

    return chunk;
}

Status TableFunctionOperator::_process_table_function(RuntimeState* state) {
    SCOPED_TIMER(_table_function_exec_timer);
    COUNTER_UPDATE(_table_function_exec_counter, 1);
    _input_index_of_first_result = _table_function_state->processed_rows();
    _next_output_row = 0;
    _next_output_row_offset = 0;

    // A table function (e.g. unnest) materializes the whole expansion of the input chunk in
    // this single call, with no intermediate memory-limit check. For wide arrays this one step
    // can allocate tens of GB and get the BE OOM-killed before the next pipeline-driver limit
    // check fires. For implementations whose process() is exception-safe, wrap it in
    // TRY_CATCH_BAD_ALLOC so allocations are checked against the query/query_pool/process mem
    // tracker per batch and a runaway query fails with MemoryLimitExceeded instead of crashing
    // the whole BE; implementations that are not exception-safe keep the original behavior.
    if (_table_function->is_exception_safe()) {
        TRY_CATCH_BAD_ALLOC(_table_function_result = _table_function->process(state, _table_function_state));
    } else {
        _table_function_result = _table_function->process(state, _table_function_state);
    }
    return _table_function_state->status();
}

Status TableFunctionOperator::reset_state(RuntimeState* state, const std::vector<ChunkPtr>& refill_chunks) {
    _input_chunk.reset();
    _input_index_of_first_result = 0;
    _next_output_row_offset = 0;
    _next_output_row = 0;
    _is_finished = false;
    _table_function_result.first.clear();
    _table_function_result.second = nullptr;
    if (_table_function_state != nullptr) {
        _table_function_state->set_params(Columns{});
    }
    return Status::OK();
}

void TableFunctionOperator::_copy_result(Columns& columns, uint32_t max_output_size) {
    const auto& fn_result_cols = _table_function_result.first;
    const auto& offsets_col = _table_function_result.second;
    const auto offsets_data = offsets_col->immutable_data();

    // A LEFT JOIN keeps the left row even when its expansion is empty, as a single NULL row. That
    // extra element exists in no source column, so a table function can only express it by rebuilding
    // its whole element column. Injecting it here instead - while assembling an output chunk that is
    // already bounded by max_output_size - lets Unnest hand back the source elements and offsets by
    // reference for LEFT JOIN as well, rather than materializing the entire chunk expansion.
    //
    // Gated on is_left_join, which only Unnest, UnnestBitmap and MultiUnnest ever set, so every other table
    // function runs the same code as before. MultiUnnest is unaffected too: it already emits a length-1 bracket
    // for an empty expansion under LEFT JOIN (multi_unnest.h), so no bracket here is ever zero-length
    // and nothing gets injected twice.
    const bool inject_missing_rows = _table_function_state != nullptr && _table_function_state->get_is_left_join();

    DCHECK(offsets_col->size() > 1);
    DCHECK_LT(_next_output_row_offset, offsets_col->size());
    uint32_t curr_output_size = columns[0]->size();

    // Pending contiguous run of the fn-result columns, flushed as a single append per column. Only an
    // injected row breaks a run, so a query with nothing to inject performs exactly one append per
    // column, as before.
    uint32_t fn_result_start = _next_output_row;
    uint32_t fn_result_count = 0;
    auto flush_fn_result = [&]() {
        if (_fn_result_required && fn_result_count > 0) {
            for (size_t i = 0; i < _fn_result_slots.size(); ++i) {
                columns[_outer_slots.size() + i]->as_mutable_raw_ptr()->append(*(fn_result_cols[i]), fn_result_start,
                                                                               fn_result_count);
            }
        }
        fn_result_count = 0;
    };
    // Build outer data for the current bracket, repeated `times`.
    //
    // Takes the (const Column&, index, size) overload rather than routing through a Datum. For a binary
    // column that overload precomputes the destination extent and does a single offsets/bytes resize
    // followed by a memcpy loop, whereas the Datum overload reserves only the added byte count - which
    // is a no-op once the column already holds rows - and then grows both buffers incrementally.
    // NullableColumn's overload handles NULLs and maintains _has_null itself, so no null branch is
    // needed here either.
    auto append_outer = [&](uint32_t times) {
        const auto input_row = static_cast<uint32_t>(_input_index_of_first_result + _next_output_row_offset);
        for (size_t i = 0; i < _outer_slots.size(); ++i) {
            const ColumnPtr& input_column_ptr = _input_chunk->get_column_by_slot_id(_outer_slots[i]);
            columns[i]->as_mutable_raw_ptr()->append_value_multiple_times(*input_column_ptr, input_row, times);
        }
    };

    while (curr_output_size < max_output_size && _result_has_output()) {
        uint32_t start = _next_output_row;
        uint32_t end = offsets_data[_next_output_row_offset + 1];
        DCHECK_GE(start, offsets_data[_next_output_row_offset]);
        DCHECK_LE(start, end);

        if (inject_missing_rows && end == start) {
            // No source element is consumed, so _next_output_row stays put. The loop condition
            // guarantees room for at least one row, so an injected row never has to be split across
            // calls and needs no intra-bracket cursor.
            flush_fn_result();
            append_outer(1);
            if (_fn_result_required) {
                for (size_t i = 0; i < _fn_result_slots.size(); ++i) {
                    // ArrayColumn guarantees nullable elements (see its constructor), and the rebuild
                    // path already relies on this to append its own NULLs. UnnestBitmap returns a nullable
                    // column under LEFT JOIN.
                    DCHECK(columns[_outer_slots.size() + i]->is_nullable());
                    down_cast<NullableColumn*>(columns[_outer_slots.size() + i]->as_mutable_raw_ptr())->append_nulls(1);
                }
            }
            curr_output_size += 1;
            _next_output_row_offset++;
            fn_result_start = _next_output_row;
            continue;
        }

        uint32_t copy_rows = std::min(end - start, max_output_size - curr_output_size);
        VLOG_ROW << "_next_output_row=" << _next_output_row << " start=" << start << " end=" << end
                 << " copy_rows=" << copy_rows << " input_size=" << offsets_data.back()
                 << " _next_output_row_offset=" << _next_output_row_offset
                 << " _input_index_of_first_result=" << _input_index_of_first_result;

        if (copy_rows > 0) {
            append_outer(copy_rows);
        }

        curr_output_size += copy_rows;
        _next_output_row += copy_rows;
        fn_result_count += copy_rows;
        DCHECK_LE(start + copy_rows, end);
        if (start + copy_rows == end) {
            _next_output_row_offset++;
        }
    }

    flush_fn_result();
}
} // namespace starrocks::pipeline
