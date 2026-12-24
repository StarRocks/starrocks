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

#include <array>

#include "base/string/slice.h"
#include "column/array_column.h"
#include "column/column_builder.h"
#include "column/column_helper.h"
#include "column/column_viewer.h"
#include "column/json_column.h"
#include "column/variant_column.h"
#include "exprs/cast_expr.h"
#include "exprs/expr_context.h"
#include "gutil/casts.h"
#include "gutil/strings/split.h"
#include "gutil/strings/strip.h"
#include "gutil/strings/substitute.h"
#include "runtime/memory/memory_resource.h"
#include "types/logical_type.h"
#include "velocypack/Iterator.h"

namespace starrocks {

static const char* kArrayDelimeter = ",";

inline bool is_quote(char c) {
    return c == '\'' || c == '"';
}

// Whether |c| can change the state of the scans below: quotes, brackets and the delimiter. The scans skip the other
// characters, which leave their state unchanged.
static const std::array<bool, 256> kArraySyntaxChars = [] {
    std::array<bool, 256> chars{};
    for (char c : {'\'', '"', '[', ']', *kArrayDelimeter}) {
        chars[static_cast<uint8_t>(c)] = true;
    }
    return chars;
}();

// The first position at or after |i| holding a character of kArraySyntaxChars, or |length|.
static inline size_t next_syntax_char(const char* data, size_t i, size_t length) {
    while (i < length && !kArraySyntaxChars[static_cast<uint8_t>(data[i])]) {
        ++i;
    }
    return i;
}

bool is_valid_array(const Slice& src, std::vector<char>& container) {
    size_t length = src.get_size();
    const char* data = src.get_data();
    bool has_bracket = false;
    container.clear();

    for (size_t i = next_syntax_char(data, 0, length); i < length; i = next_syntax_char(data, i + 1, length)) {
        // process string literal
        if (!container.empty() && is_quote(container.back())) {
            if (container.back() != src[i]) {
                continue;
            }
        }
        if (is_quote(src[i])) {
            if (!container.empty() && container.back() == src[i]) {
                container.pop_back();
            } else {
                container.push_back(src[i]);
            }
        } else if (src[i] == '[') {
            container.push_back(src[i]);
            has_bracket = true;
        } else if (src[i] == ']') {
            if (!container.empty() && container.back() == '[') {
                container.pop_back();
            } else {
                return false;
            }
        }
    }

    return has_bracket && container.empty();
}

// [[],[]] -> [],[]
// [],[] -> [],[]
// [[]] -> []
Slice strip_array_wrapper(const Slice& src) {
    size_t length = src.get_size();
    if (length < 2) {
        return src;
    }

    size_t stack_size = src[0] == '[';

    // Position 1 is checked even if it holds no bracket: the count may already be 0.
    const char* data = src.get_data();
    for (size_t i = 1; i < length - 1; i = next_syntax_char(data, i + 1, length - 1)) {
        stack_size += src[i] == '[';
        stack_size -= src[i] == ']';

        if (stack_size == 0) {
            return src;
        }
    }

    return {src.get_data() + 1, src.get_size() - 2};
}

//
void array_delimeter_split(const Slice& src, std::vector<Slice>& res, std::vector<char>& stack) {
    stack.clear();

    size_t length = src.get_size();
    size_t begin = 0;
    const char* raw_data = src.get_data();
    size_t stack_size = 0;

    for (size_t i = next_syntax_char(raw_data, 0, length); i < length; i = next_syntax_char(raw_data, i + 1, length)) {
        if (is_quote(src[i])) {
            if (!stack.empty() && src[i] == stack.back()) {
                stack.pop_back();
            } else {
                stack.push_back(src[i]);
            }
        }

        if (!stack.empty()) {
            continue;
        }

        if (src[i] == *kArrayDelimeter && stack_size == 0) {
            res.emplace_back(raw_data + begin, i - begin);
            begin = i + 1;
        }

        stack_size += src[i] == '[';
        stack_size -= src[i] == ']';
    }
    if (begin <= length && stack_size == 0) {
        res.emplace_back(raw_data + begin, length - begin);
    }
}

Status CastStringToArray::open(RuntimeState* state, ExprContext* context, FunctionContext::FunctionStateScope scope) {
    RETURN_IF_ERROR(Expr::open(state, context, scope));
    if (scope == FunctionContext::FRAGMENT_LOCAL) {
        if (is_constant()) {
            ASSIGN_OR_RETURN(_constant_res, evaluate_const(context));
        }
    }
    return Status::OK();
}

// Cast string to array<ANY>
StatusOr<ColumnPtr> CastStringToArray::evaluate_checked(ExprContext* context, Chunk* input_chunk) {
    if (_constant_res != nullptr && _constant_res->is_constant()) {
        const auto* input = down_cast<const ConstColumn*>(_constant_res.get());
        size_t rows = input_chunk == nullptr ? 1 : input_chunk->num_rows();
        if (input->only_null()) {
            return ColumnHelper::create_const_null_column(rows);
        } else {
            return ConstColumn::create(std::move(*(input->data_column())).clone(), rows);
        }
    }
    ASSIGN_OR_RETURN(ColumnPtr column, _children[0]->evaluate_checked(context, input_chunk));
    if (column->only_null()) {
        return ColumnHelper::create_const_null_column(column->size());
    }

    LogicalType element_type = _cast_elements_expr->type().type;
    ColumnViewer<TYPE_VARCHAR> src(column);
    UInt32Column::MutablePtr offsets = UInt32Column::create();
    NullColumn::MutablePtr null_column = NullColumn::create();

    std::vector<char> stack;
    std::vector<Slice> splited_slice;

    // 1. Split string with ',' delimiter
    uint32_t offset = 0;
    bool has_null = false;
    ColumnBuilder<TYPE_VARCHAR> slice_builder(src.size());
    for (size_t i = 0; i < src.size(); i++) {
        offsets->append(offset);
        if (src.is_null(i)) {
            has_null = true;
            null_column->append(1);
            continue;
        }
        Slice str = src.value(i);

        // return null if not valid array
        if (!is_valid_array(str, stack)) {
            if (_throw_exception_if_err) {
                return Status::InternalError(
                        fmt::format("invalid array input: {}", std::string_view(str.get_data(), str.get_size())));
            } else {
                has_null = true;
                null_column->append(1);
            }
            continue;
        }
        null_column->append(0);

        auto trimed = _trim(str);
        auto slice = strip_array_wrapper(trimed);

        if (!slice.empty()) {
            splited_slice.clear();
            array_delimeter_split(slice, splited_slice, stack);

            // Unquote slice for string type
            if (element_type == TYPE_VARCHAR || element_type == TYPE_CHAR) {
                for (auto& piece : splited_slice) {
                    slice_builder.append(_unquote(piece));
                }
            } else {
                for (auto& piece : splited_slice) {
                    slice_builder.append(piece);
                }
            }

            offset += splited_slice.size();
        }
    }
    offsets->append(offset);

    // 2. Cast string to specified type
    ColumnPtr elements = slice_builder.build_nullable_column();
    if (element_type != TYPE_VARCHAR && element_type != TYPE_CHAR) {
        ChunkPtr chunk = std::make_shared<Chunk>();
        SlotId slot_id = down_cast<ColumnRef*>(_cast_elements_expr->get_child(0))->slot_id();
        chunk->append_column(std::move(elements), slot_id);
        ASSIGN_OR_RETURN(auto cast_res, _cast_elements_expr->evaluate_checked(context, chunk.get()));
        elements = ColumnHelper::cast_to_nullable_column(std::move(cast_res));
    }

    // 3. Assemble elements into array column
    ColumnPtr res = ArrayColumn::create(elements, std::move(offsets));

    if (column->is_nullable() || has_null) {
        res = NullableColumn::create(res, std::move(null_column));
    }

    // Wrap constant column if source column is constant.
    if (column->is_constant()) {
        res = ConstColumn::create(std::move(res), column->size());
    }
    return res;
}

Slice CastStringToArray::_trim(Slice slice) const {
    while (slice.starts_with(" ")) {
        slice.remove_prefix(1);
    }
    while (slice.ends_with(" ")) {
        slice.remove_suffix(1);
    }
    return slice;
}

Slice CastStringToArray::_unquote(Slice slice) const {
    slice = _trim(slice);

    if ((slice.starts_with("\"") && slice.ends_with("\"")) || (slice.starts_with("'") && slice.ends_with("'"))) {
        slice.remove_prefix(1);
        slice.remove_suffix(1);
    }
    return slice;
}

StatusOr<ColumnPtr> CastJsonToArray::evaluate_checked(ExprContext* context, Chunk* input_chunk) {
    ASSIGN_OR_RETURN(ColumnPtr column, _children[0]->evaluate_checked(context, input_chunk));
    if (column->only_null()) {
        return ColumnHelper::create_const_null_column(column->size());
    }

    LogicalType element_type = _cast_elements_expr->type().type;
    ColumnViewer<TYPE_JSON> src(column);
    UInt32Column::MutablePtr offsets = UInt32Column::create();
    NullColumn::MutablePtr null_column = NullColumn::create();

    // 1. Cast JsonArray to ARRAY<JSON>
    uint32_t offset = 0;
    ColumnBuilder<TYPE_JSON> json_column_builder(src.size());
    for (size_t i = 0; i < src.size(); i++) {
        offsets->append(offset);
        if (src.is_null(i)) {
            null_column->append(1);
            continue;
        }
        const JsonValue* json_value = src.value(i);
        if (json_value && json_value->get_type() == JsonType::JSON_ARRAY) {
            vpack::Slice json_slice = json_value->to_vslice();
            DCHECK(json_slice.isArray());
            for (const auto& element : vpack::ArrayIterator(json_slice)) {
                JsonValue element_value(element);
                json_column_builder.append(std::move(element_value));
            }
            offset += json_slice.length();
            null_column->append(0);
        } else {
            null_column->append(1);
        }
    }
    offsets->append(offset);

    // 2. Cast json to specified type
    ColumnPtr elements = json_column_builder.build_nullable_column();
    if (element_type != TYPE_JSON) {
        ChunkPtr chunk = std::make_shared<Chunk>();
        SlotId slot_id = down_cast<ColumnRef*>(_cast_elements_expr->get_child(0))->slot_id();
        chunk->append_column(std::move(elements), slot_id);
        ASSIGN_OR_RETURN(auto cast_res, _cast_elements_expr->evaluate_checked(context, chunk.get()));
        elements = ColumnHelper::cast_to_nullable_column(std::move(cast_res));
    }

    // 3. Assemble elements into array column
    ColumnPtr res = ArrayColumn::create(elements, std::move(offsets));
    // Non-array JSON values generate NULL rows even when the input is non-nullable.
    res = NullableColumn::create(res, std::move(null_column));

    // Wrap constant column if source column is constant.
    if (column->is_constant()) {
        res = ConstColumn::create(std::move(res), column->size());
    }
    return res;
}

// Elements of an ARRAY<STRUCT> / ARRAY<ARRAY> cast stay views of their parent row. Any other element type keeps the
// two-pass path: the element cast needs a materialized VARIANT column, or the result (ARRAY<VARIANT>) must own its
// bytes.
static bool elements_cast_takes_views(const Expr* element_cast) {
    const LogicalType element_type = element_cast->type().type;
    if (element_type == TYPE_VARIANT) {
        return false;
    }
    return dynamic_cast<const CastVariantToStruct*>(element_cast) != nullptr ||
           dynamic_cast<const CastVariantToArray*>(element_cast) != nullptr;
}

StatusOr<ColumnPtr> CastVariantToArray::evaluate_checked(ExprContext* context, Chunk* input_chunk) {
    ASSIGN_OR_RETURN(ColumnPtr column, _children[0]->evaluate_checked(context, input_chunk));
    if (column->only_null()) {
        return ColumnHelper::create_const_null_column(column->size());
    }

    DCHECK(_cast_elements_expr != nullptr);
    const ColumnViewer<TYPE_VARIANT> src(column);
    const auto* variant_data_column = down_cast<const VariantColumn*>(ColumnHelper::get_data_column(column.get()));
    const size_t num_rows = src.size();
    NullColumn::MutablePtr row_nulls = NullColumn::create();
    row_nulls->reserve(num_rows);

    // Resolve every row to a view of its variant value once. A row that has to be materialized (e.g. a shredded row
    // read from typed columns) keeps its owned value in `rows`; a NULL row is only a placeholder.
    VariantRowInput rows;
    rows.reserve(num_rows);
    for (size_t i = 0; i < num_rows; i++) {
        if (src.is_null(i)) {
            row_nulls->append(1);
            rows.push_back_placeholder();
            continue;
        }
        const size_t variant_row = column->is_constant() ? 0 : i;
        VariantRowRef row_ref;
        if (variant_data_column->try_get_row_ref(variant_row, &row_ref)) {
            row_nulls->append(0);
            rows.push_back(row_ref);
            continue;
        }
        VariantRowValue variant_buffer;
        const VariantRowValue* variant = variant_data_column->get_row_value(variant_row, &variant_buffer);
        if (variant == nullptr) {
            row_nulls->append(1);
            rows.push_back_placeholder();
            continue;
        }
        if (variant != &variant_buffer) {
            row_nulls->append(0);
            rows.push_back(variant->as_ref());
            continue;
        }
        const VariantValue& value = variant->get_value();
        if (value.is_null() || value.type() != VariantType::ARRAY) {
            row_nulls->append(1);
            rows.push_back_placeholder();
            continue;
        }
        row_nulls->append(0);
        if (elements_cast_takes_views(_cast_elements_expr)) {
            // The elements stay views of this row; keep it whole so they share one buffer and one decoded
            // dictionary instead of owning a copy each.
            rows.push_back_owned_row(std::move(variant_buffer));
            continue;
        }
        // The elements are copied out of the row; expand them now so the rebuilt row is released with
        // variant_buffer instead of being retained for the whole batch.
        ASSIGN_OR_RETURN(const auto array_info, value.get_array_info());
        rows.push_back_rebuilt(array_info.num_elements);
        for (uint32_t element_idx = 0; element_idx < array_info.num_elements; ++element_idx) {
            ASSIGN_OR_RETURN(VariantValue element, value.get_element_at_index(variant->get_metadata(), element_idx));
            rows.set_rebuilt_value(i, element_idx, VariantRowValue::from_variant(variant->get_metadata(), element));
        }
    }

    // A nullable input type keeps a nullable output type even when this batch holds no NULL row.
    ASSIGN_OR_RETURN(ColumnPtr res, evaluate_from_rows(context, rows, *row_nulls));
    if (column->is_constant()) {
        res = ConstColumn::create(res, column->size());
    }
    return res;
}

StatusOr<ColumnPtr> CastVariantToArray::evaluate_from_rows(ExprContext* context, const VariantRowInput& rows,
                                                           const NullColumn& row_nulls) {
    const size_t num_rows = rows.size();
    DCHECK_EQ(row_nulls.size(), num_rows);
    DCHECK(_cast_elements_expr != nullptr);
    const uint8_t* is_null_row = row_nulls.get_data().data();
    const LogicalType element_type = _cast_elements_expr->type().type;

    auto* nested_struct_cast = dynamic_cast<CastVariantToStruct*>(_cast_elements_expr);
    auto* nested_array_cast = dynamic_cast<CastVariantToArray*>(_cast_elements_expr);
    const bool elements_as_views = elements_cast_takes_views(_cast_elements_expr);

    UInt32Column::MutablePtr offsets = UInt32Column::create();
    NullColumn::MutablePtr null_column = NullColumn::create();
    null_column->reserve(num_rows);
    ColumnBuilder<TYPE_VARIANT> variant_column_builder(num_rows);
    VariantRowInput elements;
    uint32_t offset = 0;

    // 1. Cast a variant(type=ARRAY) to ARRAY<VARIANT>
    // If the variant is not array type, set null
    for (size_t i = 0; i < num_rows; i++) {
        offsets->append(offset);
        if (is_null_row[i]) {
            null_column->append(1);
            continue;
        }
        // A rebuilt row was validated while its elements were extracted, and owns exactly those elements.
        if (rows.is_rebuilt(i)) {
            const size_t num_elements = rows.rebuilt_size(i);
            for (size_t element_idx = 0; element_idx < num_elements; ++element_idx) {
                if (elements_as_views) {
                    const VariantRowValue* element = rows.rebuilt_value(i, element_idx);
                    elements.push_back(element != nullptr ? element->as_ref() : VariantRowRef());
                } else if (const VariantRowValue* element = rows.rebuilt_value(i, element_idx); element != nullptr) {
                    variant_column_builder.append(VariantRowValue(*element));
                } else {
                    variant_column_builder.append_null();
                }
            }
            offset += num_elements;
            null_column->append(0);
            continue;
        }
        const VariantRowRef& row_ref = rows[i];
        if (row_ref.is_null()) {
            null_column->append(1);
            continue;
        }
        const VariantValue& value = row_ref.get_value();
        if (value.type() != VariantType::ARRAY) {
            null_column->append(1);
            continue;
        }
        const VariantMetadata& metadata = row_ref.get_metadata();
        ASSIGN_OR_RETURN(const auto array_info, value.get_array_info());
        if (elements_as_views && array_info.num_elements > 0) {
            // Element views copy this metadata, so decoding its dictionary here lets them share one index instead of
            // every element building its own. Only do it when an element can need a key lookup: scalar and NULL
            // elements make the child cast skip the dictionary, and decoding it would just waste the memory.
            ASSIGN_OR_RETURN(VariantValue first_element, value.get_element_at_index(metadata, 0));
            if (first_element.type() == VariantType::OBJECT || first_element.type() == VariantType::ARRAY) {
                (void)metadata.ensure_lookup_index();
            }
        }
        for (uint32_t j = 0; j < array_info.num_elements; ++j) {
            ASSIGN_OR_RETURN(VariantValue element_variant, value.get_element_at_index(metadata, j));
            if (elements_as_views) {
                elements.push_back(VariantRowRef::from_variant(metadata, element_variant));
            } else {
                variant_column_builder.append(VariantRowValue::from_variant(metadata, element_variant));
            }
        }
        offset += array_info.num_elements;
        null_column->append(0);
    }
    offsets->append(offset);

    // 2. Cast variant to specified type
    MutableColumnPtr elements_column;
    if (elements_as_views) {
        auto element_nulls = NullColumn::create(elements.size(), 0);
        ASSIGN_OR_RETURN(ColumnPtr casted,
                         nested_struct_cast != nullptr
                                 ? nested_struct_cast->evaluate_from_rows(context, elements, *element_nulls, true)
                                 : nested_array_cast->evaluate_from_rows(context, elements, *element_nulls));
        elements_column = std::move(casted)->as_mutable_ptr();
    } else {
        ColumnPtr built_elements = variant_column_builder.build_nullable_column();
        if (element_type != TYPE_VARIANT) {
            const auto chunk = std::make_shared<Chunk>();
            const SlotId slot_id = down_cast<ColumnRef*>(_cast_elements_expr->get_child(0))->slot_id();
            chunk->append_column(built_elements, slot_id);
            ASSIGN_OR_RETURN(auto cast_res, _cast_elements_expr->evaluate_checked(context, chunk.get()));
            built_elements = ColumnHelper::cast_to_nullable_column(std::move(cast_res));
        }
        elements_column = std::move(built_elements)->as_mutable_ptr();
    }

    // 3. Assemble elements into array column
    MutableColumnPtr res = ArrayColumn::create(std::move(elements_column), std::move(offsets));
    // Cast from variant may generate NULL rows for non-array/null variant values even when source column itself is
    // non-nullable, so keep the per-row null bitmap.
    return NullableColumn::create(std::move(res), std::move(null_column));
}

} // namespace starrocks
