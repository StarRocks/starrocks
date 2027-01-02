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

#include "exprs/array_map_expr.h"

#include <fmt/format.h>

#include <algorithm>
#include <memory>
#include <sstream>

#include "base/simd/simd.h"
#include "column/array_column.h"
#include "column/array_view_column.h"
#include "column/chunk.h"
#include "column/column_helper.h"
#include "column/const_column.h"
#include "column/fixed_length_column.h"
#include "column/nullable_column.h"
#include "column/vectorized_fwd.h"
#include "common/constexpr.h"
#include "common/statusor.h"
#include "exprs/expr_context.h"
#include "exprs/function_helper.h"
#include "exprs/lambda_function.h"
#include "runtime/current_thread.h"

namespace starrocks {
ArrayMapExpr::ArrayMapExpr(const TExprNode& node) : Expr(node, false) {}

ArrayMapExpr::ArrayMapExpr(TypeDescriptor type) : Expr(std::move(type), false) {}

Status ArrayMapExpr::prepare(RuntimeState* state, ExprContext* context) {
    for (int i = 1; i < _children.size(); ++i) {
        RETURN_IF_ERROR(_children[i]->prepare(state, context));
    }

    auto lambda_expr = down_cast<LambdaFunction*>(_children[0]);
    LambdaFunction::ExtractContext extract_ctx;
    extract_ctx.column_ref_pool = _column_ref_pool.get();
    extract_ctx.next_slot_id = context->root()->max_used_slot_id() + 1;
    std::vector<SlotId> tmp_slots;
    lambda_expr->get_slot_ids(&tmp_slots);
    for (const auto id : tmp_slots) {
        _initial_required_slots.insert(id);
    }

    RETURN_IF_ERROR(lambda_expr->extract_outer_common_exprs(state, context, &extract_ctx));
    _outer_common_exprs.swap(extract_ctx.outer_common_exprs);
    for (auto [_, expr] : _outer_common_exprs) {
        RETURN_IF_ERROR(expr->prepare(state, context));
    }
    RETURN_IF_ERROR(lambda_expr->prepare(state, context));
    {
        // remove lambda arguments and common sub exprs from _initial_required_slots
        for (auto id : extract_ctx.all_lambda_arguments) {
            _initial_required_slots.erase(id);
        }
        for (auto id : extract_ctx.all_common_sub_expr_ids) {
            _initial_required_slots.erase(id);
        }
    }

    return Status::OK();
}
Status ArrayMapExpr::open(RuntimeState* state, ExprContext* context, FunctionContext::FunctionStateScope scope) {
    RETURN_IF_ERROR(Expr::open(state, context, scope));
    for (auto [_, expr] : _outer_common_exprs) {
        RETURN_IF_ERROR(expr->open(state, context, scope));
    }
    return Status::OK();
}

void ArrayMapExpr::close(RuntimeState* state, ExprContext* context, FunctionContext::FunctionStateScope scope) {
    for (auto [_, expr] : _outer_common_exprs) {
        expr->close(state, context, scope);
    }
    Expr::close(state, context, scope);
}

template <bool all_const_input, bool independent_lambda_expr>
StatusOr<ColumnPtr> ArrayMapExpr::evaluate_lambda_expr(ExprContext* context, Chunk* chunk,
                                                       const Columns& input_elements,
                                                       const NullColumnPtr& result_null_column) {
    // create a new chunk to evaluate the lambda expression
    auto cur_chunk = std::make_shared<Chunk>();
    auto tmp_chunk = std::make_shared<Chunk>();

    {
        // We put the slots needed for lambda function evaluation into a separate chunk to avoid conflicts between outer_common_expr and other slots.
        for (const auto& slot_id : _initial_required_slots) {
            tmp_chunk->append_column(chunk->get_column_by_slot_id(slot_id), slot_id);
        }
    }

    // 1. evaluate outer common expressions
    const size_t num_rows = input_elements[0]->size();
    for (const auto& [slot_id, expr] : _outer_common_exprs) {
        ColumnPtr col;
        if (tmp_chunk->has_columns()) {
            ASSIGN_OR_RETURN(col, context->evaluate(expr, tmp_chunk.get()));
        } else {
            // The expression reads no column of the chunk (e.g. a nested array_map over constants whose lambda does
            // not use the outer argument): an empty chunk has no rows to give its result, so evaluate it once and
            // spread that row over the input's rows, like a constant. It is deterministic: nothing is extracted from
            // a lambda that calls a nondeterministic function.
            ASSIGN_OR_RETURN(col, context->evaluate(expr, nullptr));
            if (col->is_constant()) {
                col->as_mutable_raw_ptr()->resize(num_rows);
            } else if (col->size() != num_rows) {
                DCHECK_EQ(col->size(), 1);
                if (col->has_null()) {
                    col = ColumnHelper::create_const_null_column(num_rows);
                } else {
                    col = ConstColumn::create(ColumnHelper::get_data_column(col.get()), num_rows);
                }
            }
        }
        tmp_chunk->append_column(std::move(col), slot_id);
    }
    auto lambda_func = dynamic_cast<LambdaFunction*>(_children[0]);
    std::vector<SlotId> capture_slot_ids;
    lambda_func->get_captured_slot_ids(&capture_slot_ids);

    // 2. check captured columns' size
    for (auto slot_id : capture_slot_ids) {
        DCHECK(slot_id > 0);
        auto captured_column = tmp_chunk->is_slot_exist(slot_id) ? tmp_chunk->get_column_by_slot_id(slot_id)
                                                                 : chunk->get_column_by_slot_id(slot_id);

        if (UNLIKELY(captured_column->size() < input_elements[0]->size())) {
            return Status::InternalError(fmt::format("The size of the captured column {} is less than array's size.",
                                                     captured_column->get_name()));
        }
    }

    UInt32Column::Ptr aligned_offsets = nullptr;
    size_t null_rows = result_null_column ? SIMD::count_nonzero(result_null_column->immutable_data()) : 0;

    std::vector<SlotId> arguments_ids;
    int argument_num = lambda_func->get_lambda_arguments_ids(&arguments_ids);

    // 3. prepare arguments of lambda expr, put all arguments into cur_chunk
    for (int i = 0; i < argument_num; ++i) {
        ColumnPtr data_column = FunctionHelper::get_data_column_of_const(input_elements[i]);
        auto array_column = down_cast<const ArrayColumn*>(data_column.get());
        ColumnPtr elements_column = array_column->elements_column();
        ColumnPtr offsets_column = array_column->offsets_column();

        if (input_elements[i]->is_constant()) {
            if (!all_const_input || !capture_slot_ids.empty()) {
                // if not all input columns are constant,
                // or all input columns are constant but lambda expr depends on other capture columns(e.g. array_map(x->x+k,[1,2,3])),
                // we should unpack the const column before evaluation
                size_t elements_num = array_column->get_element_size(0);
                auto new_elements_column = elements_column->clone_empty();
                auto new_offsets_column = UInt32Column::create();
                // Replicate the array once per row. A null row gets an empty array, but it still needs its own
                // offset: the result has one offset and one null flag per row, and the other arguments keep an
                // empty array for the null rows too.
                const size_t num_rows = input_elements[i]->size();
                const uint8_t* null_data = null_rows > 0 ? result_null_column->immutable_data().data() : nullptr;
                size_t offset = 0;
                new_offsets_column->reserve(num_rows + 1);
                new_offsets_column->append(0);
                for (size_t row = 0; row < num_rows; row++) {
                    if (null_data == nullptr || !null_data[row]) {
                        new_elements_column->append(*elements_column, 0, elements_num);
                        offset += elements_num;
                    }
                    new_offsets_column->append(offset);
                }
                elements_column = std::move(new_elements_column);
                offsets_column = std::move(new_offsets_column);
            }
        } else {
            // The null flags are those of all the arguments together, so a row can be null here although this
            // argument has a value. The argument may be a column of the input chunk, which other expressions
            // read too: empty those rows in a copy.
            if (null_rows > 0 &&
                array_column->get_total_elements_num(result_null_column) != array_column->elements().size()) {
                auto new_data_column = data_column->clone();
                new_data_column->empty_null_in_complex_column(result_null_column->immutable_data(),
                                                              array_column->offsets().immutable_data());
                data_column = std::move(new_data_column);
                array_column = down_cast<const ArrayColumn*>(data_column.get());
                elements_column = array_column->elements_column();
                offsets_column = array_column->offsets_column();
            }
        }

        if (aligned_offsets == nullptr) {
            aligned_offsets = UInt32Column::static_pointer_cast(offsets_column);
        }

        // if lambda expr doesn't rely on argument, we don't need to put it into cur_chunk
        if constexpr (!independent_lambda_expr) {
            // Move it in: when the same array column is passed as two lambda arguments
            // (e.g. array_map((x, y) -> ..., a, a)), both iterations yield the same elements
            // column, and Chunk requires its columns to be unique. The rvalue overload
            // copy-on-writes the duplicate instead of aliasing one column to two slots.
            cur_chunk->append_column(std::move(elements_column), arguments_ids[i]);
        }
    }
    DCHECK(aligned_offsets != nullptr);
    auto& aligned_offsets_data =
            ColumnHelper::as_raw_column<UInt32Column>(aligned_offsets->as_mutable_raw_ptr())->get_data();

    // 4. prepare capture columns
    for (auto slot_id : capture_slot_ids) {
        ColumnPtr captured_column = tmp_chunk->is_slot_exist(slot_id) ? tmp_chunk->get_column_by_slot_id(slot_id)
                                                                      : chunk->get_column_by_slot_id(slot_id);
        if constexpr (independent_lambda_expr) {
            cur_chunk->append_column(captured_column, slot_id);
        } else {
            if (!captured_column->is_constant() && captured_column->is_array()) {
                auto view_column = ArrayViewColumn::from_array_column(captured_column);
                ASSIGN_OR_RETURN(auto replicated_view_column, view_column->replicate(aligned_offsets_data));
                cur_chunk->append_column(replicated_view_column, slot_id);
                // The replicated column, not the view it was replicated from: the size that can
                // overflow is the element-level one, and the view has the chunk's row count.
                RETURN_IF_ERROR(replicated_view_column->capacity_limit_reached());
            } else {
                ASSIGN_OR_RETURN(auto replicated_column,
                                 captured_column->as_mutable_raw_ptr()->replicate(aligned_offsets_data));
                cur_chunk->append_column(replicated_column, slot_id);
                RETURN_IF_ERROR(replicated_column->capacity_limit_reached());
            }
        }
    }

    // 5. evaluate lambda expr
    MutableColumnPtr column = nullptr;
    if constexpr (independent_lambda_expr) {
        // if lambda expr doesn't rely on arguments, we evaluate it first, and then align offsets
        ColumnPtr tmp_col;
        if (!cur_chunk->has_columns()) {
            ASSIGN_OR_RETURN(tmp_col, context->evaluate(_children[0], nullptr));
            DCHECK_EQ(tmp_col->size(), 1);
            // Now we cannot guarantee that a const column input will return a const column.
            if (tmp_col->has_null()) {
                tmp_col = ColumnHelper::create_const_null_column(1);
            } else {
                tmp_col = ConstColumn::create(ColumnHelper::get_data_column(tmp_col.get()), 1);
            }
        } else {
            ASSIGN_OR_RETURN(tmp_col, context->evaluate(_children[0], cur_chunk.get()));
        }
        tmp_col->check_or_die();
        ASSIGN_OR_RETURN(column, tmp_col->as_mutable_raw_ptr()->replicate(aligned_offsets_data));
        column = ColumnHelper::align_return_type(std::move(column), type().children[0], column->size(), true);

        RETURN_IF_ERROR(column->capacity_limit_reached());
    } else {
        // if all input arguments are constant and lambda expr doesn't rely on other capture columns,
        // we can evaluate it based on const column
        if (all_const_input && capture_slot_ids.empty()) {
            ASSIGN_OR_RETURN(auto tmp_col, context->evaluate(_children[0], cur_chunk.get()));
            tmp_col->check_or_die();
            // if result is a const column, we should unpack it first and make it to be the elements column of array column
            size_t num_rows = tmp_col->size();
            column = ColumnHelper::align_return_type(std::move(tmp_col), type().children[0], num_rows, true);
        } else {
            // The lambda is evaluated over one bounded slice of the element-level chunk at a time, so
            // that its intermediate results cost a slice rather than the whole expansion. The slicing
            // used to go through ChunkAccumulator, which cuts a chunk that is already fully built into
            // pieces and holds *all* of them until they are pulled - a second copy of the entire
            // element-level chunk (every lambda argument plus every replicated capture column, at
            // sum(array lengths) rows) alive at the same time as the original. Cutting the pieces here
            // keeps one of them alive instead, and the arithmetic below is the accumulator's own: full
            // slices of DEFAULT_CHUNK_SIZE rows and a shorter last one.
            const size_t element_rows = cur_chunk->num_rows();
            for (size_t start = 0; start < element_rows; start += DEFAULT_CHUNK_SIZE) {
                const size_t count = std::min<size_t>(DEFAULT_CHUNK_SIZE, element_rows - start);
                auto slice_chunk = cur_chunk->clone_empty(count);
                TRY_CATCH_BAD_ALLOC(slice_chunk->append(*cur_chunk, start, count));
                RETURN_IF_ERROR(slice_chunk->capacity_limit_reached());
                slice_chunk->check_or_die();
                for (auto& slice_column : slice_chunk->columns()) {
                    // because not all functions can handle ArrayViewColumn correctly, we need to convert it back to ArrayColumn first.
                    // in the future, this copy can be removed when we solve this problem.
                    if (slice_column->is_array_view()) {
                        slice_column = ArrayViewColumn::to_array_column(slice_column);
                    }
                }
                ASSIGN_OR_RETURN(auto tmp_col, context->evaluate(_children[0], slice_chunk.get()));
                tmp_col->check_or_die();
                tmp_col = ColumnHelper::align_return_type(std::move(tmp_col), type().children[0], count, true);
                if (column == nullptr) {
                    column = std::move(*tmp_col).mutate();
                } else {
                    column->append(*tmp_col);
                }
            }
        }
    }

    DCHECK(column != nullptr);
    column = ColumnHelper::cast_to_nullable_column(std::move(column));

    if (all_const_input && capture_slot_ids.empty()) {
        // if all input arguments are const and lambdaexpr doesn't depend on other capture columns,
        // we can return a const column
        auto data_column = FunctionHelper::get_data_column_of_const(column);

        auto new_aligned_offsets = UInt32Column::create();
        new_aligned_offsets->append(0);
        new_aligned_offsets->append(data_column->size());
        aligned_offsets = std::move(new_aligned_offsets);
        auto array_column = ArrayColumn::create(std::move(*data_column).mutate(), aligned_offsets);
        array_column->check_or_die();
        ColumnPtr result_column = array_column;
        if (result_null_column != nullptr) {
            result_column = NullableColumn::create(std::move(array_column), result_null_column);
            result_column->check_or_die();
        }
        result_column = ConstColumn::create(result_column, chunk->num_rows());
        result_column->check_or_die();
        return result_column;
    } else {
        auto array_column =
                ArrayColumn::create(std::move(column), ColumnHelper::as_column<UInt32Column>(aligned_offsets->clone()));
        array_column->check_or_die();
        if (result_null_column != nullptr) {
            return NullableColumn::create(std::move(array_column), result_null_column);
        }
        return array_column;
    }
}

// The input array column maybe nullable, so first remove the wrap of nullable property.
// The result of lambda expressions do not change the offsets of the current array and the null map.
// NOTE the return column must be of the return type.
StatusOr<ColumnPtr> ArrayMapExpr::evaluate_checked(ExprContext* context, Chunk* chunk) {
    Columns input_elements;
    bool is_single_nullable_child = false;

    NullColumnPtr result_null_column = nullptr;
    bool all_input_is_constant = true;

    for (int i = 1; i < _children.size(); ++i) {
        ASSIGN_OR_RETURN(auto child_col, context->evaluate(_children[i], chunk));
        // the column is a null literal.
        if (child_col->only_null()) {
            return ColumnHelper::align_return_type(std::move(child_col), type(), chunk->num_rows(), true);
        }

        bool is_const = child_col->is_constant();
        bool is_nullable = child_col->is_nullable();
        size_t num_rows = child_col->size();
        all_input_is_constant &= is_const;

        auto data_column = child_col;
        if (is_const) {
            auto const_column = down_cast<const ConstColumn*>(child_col.get());
            data_column = const_column->data_column();
        }

        if (is_nullable) {
            auto nullable_column = down_cast<const NullableColumn*>(data_column.get());
            DCHECK(nullable_column);
            data_column = nullable_column->data_column();

            NullColumn::MutablePtr null_column =
                    NullColumn::static_pointer_cast(nullable_column->null_column()->clone());
            if (is_const) {
                // if null_column is from const_column, should unpack
                null_column->assign(num_rows, 0);
            }

            if (result_null_column) {
                is_single_nullable_child = false;
                result_null_column = FunctionHelper::union_null_column(null_column, result_null_column);
            } else {
                is_single_nullable_child = true;
                result_null_column = null_column;
            }
        }
        DCHECK(data_column->is_array() && !data_column->is_nullable());

        ColumnPtr column = data_column;
        if (is_const) {
            // keep it as a const array column in input_elements
            column = ConstColumn::create(std::move(data_column), num_rows);
        }

        // check each array's lengths in input_elements
        if (!input_elements.empty()) {
            const auto& first_input = input_elements[0];

            bool is_array_lengths_valid =
                    result_null_column
                            ? ArrayColumn::is_all_array_lengths_equal<false>(first_input, column, result_null_column)
                            : ArrayColumn::is_all_array_lengths_equal<true>(first_input, column, result_null_column);
            if (!is_array_lengths_valid) {
                return Status::InternalError("Input array element's size is not equal in array_map().");
            }
        }

        input_elements.emplace_back(column);
    }

    if (is_single_nullable_child) {
        DCHECK(result_null_column != nullptr);
        // If there are more than one nullable children, the nullable column has been cloned when calling
        // union_null_column to merge, so only one nullable child needs to be cloned.
        result_null_column = ColumnHelper::as_column<NullColumn>(result_null_column->clone());
    }

    MutableColumnPtr column = nullptr;
    size_t null_rows = result_null_column ? SIMD::count_nonzero(result_null_column->immutable_data()) : 0;

    if (null_rows == input_elements[0]->size()) {
        // if all input rows are null, just return a const nullable array column as result
        column = ColumnHelper::create_column(type().children[0],
                                             true); // array->elements must be of return array->elements' type
        column->append_default(1);
        auto aligned_offsets = UInt32Column::create(0);
        aligned_offsets->append(0);
        aligned_offsets->append(1);
        auto array_col = ArrayColumn::create(std::move(column), std::move(aligned_offsets));
        array_col->check_or_die();
        if (result_null_column) {
            auto result_null_mut = NullColumn::static_pointer_cast(std::move(*result_null_column).mutate());
            result_null_mut->resize(1);
            auto result = ConstColumn::create(NullableColumn::create(std::move(array_col), std::move(result_null_mut)),
                                              chunk->num_rows());
            result->check_or_die();
            return result;
        }
        auto result = ConstColumn::create(std::move(array_col), chunk->num_rows());
        result->check_or_die();
        return result;
    }

    ColumnPtr first_data_column = FunctionHelper::get_data_column_of_const(input_elements[0]);
    const auto* first_array = down_cast<const ArrayColumn*>(first_data_column.get());
    // The data of a constant input is a single row, so the null flags of the chunk do not line up with it. At least
    // one row is not null here, and that row has all the elements of the constant.
    size_t total_elements_num = input_elements[0]->is_constant()
                                        ? first_array->get_element_size(0)
                                        : first_array->get_total_elements_num(result_null_column);

    if (total_elements_num == 0) {
        // All non-null input arrays are empty. When some rows are null we cannot use a const
        // column (null rows and empty-`[]` rows differ): build `num_rows` empty arrays and apply
        // the per-row null mask so null inputs stay null instead of being rendered as `[]` (and
        // so the row count is correct). With no null rows every row is identical, so a const
        // empty array column is fine.
        column = ColumnHelper::create_column(type().children[0], true);
        auto aligned_offsets = UInt32Column::create(0);
        if (result_null_column) {
            // all-zero offsets (num_rows + 1 of them) -> every row is an empty array
            aligned_offsets->append_default(chunk->num_rows() + 1);
            auto array_col = ArrayColumn::create(std::move(column), std::move(aligned_offsets));
            array_col->check_or_die();
            auto result_null_mut = NullColumn::static_pointer_cast(std::move(*result_null_column).mutate());
            // result_null_column may be shorter than num_rows when the nullable input is a
            // const/single-row column that has not been materialized to chunk size; align the
            // per-row null mask to the empty-array column (padded rows are non-null, since the
            // all-null case already returned above) so the NullableColumn stays consistent.
            result_null_mut->resize(chunk->num_rows());
            auto result = NullableColumn::create(std::move(array_col), std::move(result_null_mut));
            result->check_or_die();
            return result;
        }
        aligned_offsets->append_default(2);
        auto array_col = ArrayColumn::create(std::move(column), std::move(aligned_offsets));
        array_col->check_or_die();
        auto result = ConstColumn::create(std::move(array_col), chunk->num_rows());
        result->check_or_die();
        return result;
    }

    auto lambda_func = dynamic_cast<LambdaFunction*>(_children[0]);
    // A lambda that calls a nondeterministic function (rand()) is evaluated for every element of every row: neither
    // once for a lambda expression that reads no argument nor once for constant input.
    const bool nondeterministic = lambda_func->is_nondeterministic();
    bool is_lambda_expr_independent = lambda_func->is_lambda_expr_independent() && !nondeterministic;
    all_input_is_constant &= !nondeterministic;
    if (all_input_is_constant && is_lambda_expr_independent) {
        return evaluate_lambda_expr<true, true>(context, chunk, input_elements, result_null_column);
    } else if (all_input_is_constant && !is_lambda_expr_independent) {
        return evaluate_lambda_expr<true, false>(context, chunk, input_elements, result_null_column);
    } else if (!all_input_is_constant && is_lambda_expr_independent) {
        return evaluate_lambda_expr<false, true>(context, chunk, input_elements, result_null_column);
    } else {
        return evaluate_lambda_expr<false, false>(context, chunk, input_elements, result_null_column);
    }
}

std::string ArrayMapExpr::debug_string() const {
    std::stringstream out;
    auto expr_debug_string = Expr::debug_string();
    out << "array_map (";
    for (int i = 0; i < _children.size(); i++) {
        out << (i == 0 ? "" : ", ") << _children[i]->debug_string();
    }
    out << ")";
    return out.str();
}

int ArrayMapExpr::get_slot_ids(std::vector<SlotId>* slot_ids) const {
    std::vector<SlotId> collected;
    Expr::get_slot_ids(&collected);
    // The columns the extracted common expressions depend on are genuine captures.
    for (const auto& [slot_id, expr] : _outer_common_exprs) {
        expr->get_slot_ids(&collected);
    }
    int num = 0;
    for (SlotId id : collected) {
        // Drop the synthetic slot ids we assigned to the extracted common expressions themselves:
        // each is produced and consumed inside this array_map's own evaluate_lambda_expr (in its
        // private tmp_chunk) and never exists in an enclosing chunk. Such a slot can reach here
        // through the child lambda's captured slots, because extraction rewrote the lambda body to
        // reference it. Surfacing it to an enclosing lambda makes that lambda treat it as a
        // captured column and look it up via Chunk::get_column_by_slot_id on the input chunk,
        // crashing the BE (e.g. nested array_map over a constant array whose inner lambda captures
        // the outer lambda argument).
        if (_outer_common_exprs.find(id) != _outer_common_exprs.end()) {
            continue;
        }
        slot_ids->push_back(id);
        num++;
    }
    return num;
}

Status ArrayMapExpr::do_for_each_child(const std::function<Status(Expr*)>& callback) {
    RETURN_IF_ERROR(Expr::do_for_each_child(callback));

    for (const auto& [slot_id, expr] : _outer_common_exprs) {
        RETURN_IF_ERROR(callback(expr));
    }
    return Status::OK();
}

} // namespace starrocks
