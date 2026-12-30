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

#include "connector/common/decimal_range_checker.h"

#include <fmt/format.h>

#include <algorithm>

#include "column/array_column.h"
#include "column/chunk.h"
#include "column/column_helper.h"
#include "column/map_column.h"
#include "column/struct_column.h"
#include "types/decimalv3.h"

namespace starrocks::connector {

namespace {

template <LogicalType Type>
bool any_decimal_out_of_range(const Column* data_column, int precision) {
    const auto max = get_max_decimal<RunTimeCppType<Type>>(precision);
    bool out_of_range = false;
    for (const auto& value : down_cast<const RunTimeColumnType<Type>*>(data_column)->immutable_data()) {
        out_of_range |= (value > max) | (value < -max);
    }
    return out_of_range;
}

// Whether a DECIMAL in the column is out of range. It also looks at the undefined values of NULL rows, so only false is
// final.
bool may_be_out_of_range(const Column* column, const TypeDescriptor& type) {
    const Column* data_column = ColumnHelper::get_data_column(column);
    switch (type.type) {
    case TYPE_DECIMAL32:
        return any_decimal_out_of_range<TYPE_DECIMAL32>(data_column, type.precision);
    case TYPE_DECIMAL64:
        return any_decimal_out_of_range<TYPE_DECIMAL64>(data_column, type.precision);
    case TYPE_DECIMAL128:
        return any_decimal_out_of_range<TYPE_DECIMAL128>(data_column, type.precision);
    case TYPE_DECIMAL256:
        return any_decimal_out_of_range<TYPE_DECIMAL256>(data_column, type.precision);
    case TYPE_ARRAY:
        return may_be_out_of_range(down_cast<const ArrayColumn*>(data_column)->elements_column_raw_ptr(),
                                   type.children[0]);
    case TYPE_MAP: {
        const auto* map_column = down_cast<const MapColumn*>(data_column);
        return may_be_out_of_range(map_column->keys_column_raw_ptr(), type.children[0]) ||
               may_be_out_of_range(map_column->values_column_raw_ptr(), type.children[1]);
    }
    case TYPE_STRUCT: {
        const auto* struct_column = down_cast<const StructColumn*>(data_column);
        for (size_t i = 0; i < type.children.size(); ++i) {
            if (may_be_out_of_range(struct_column->field_column_raw_ptr(i), type.children[i])) {
                return true;
            }
        }
        return false;
    }
    default:
        return false;
    }
}

template <LogicalType Type>
Status check_decimal(const Column* data_column, size_t row, const TypeDescriptor& type,
                     const std::string& column_name) {
    using CppType = RunTimeCppType<Type>;
    const CppType value = down_cast<const RunTimeColumnType<Type>*>(data_column)->immutable_data()[row];
    if (!DecimalV3Cast::exceeds_precision(value, type.precision)) {
        return Status::OK();
    }
    // A cast that overflows the storage type gives the least value past every precision (cast_keep_decimal_overflow)
    const auto past_limit = get_scale_factor<CppType>(decimal_precision_limit<CppType>);
    const char* bound = value >= past_limit ? " or greater" : (value <= -past_limit ? " or less" : "");
    return Status::InvalidArgument(
            fmt::format("Decimal '{}'{} is out of range. The type of '{}' is DECIMAL({},{})",
                        DecimalV3Cast::to_string<CppType>(std::clamp<CppType>(value, -past_limit, past_limit),
                                                          type.precision, type.scale),
                        bound, column_name, type.precision, type.scale));
}

Status check_row(const Column* column, size_t row, const TypeDescriptor& type, const std::string& column_name) {
    if (column->is_null(row)) {
        return Status::OK();
    }
    if (column->is_constant()) {
        row = 0;
    }
    const Column* data_column = ColumnHelper::get_data_column(column);
    switch (type.type) {
    case TYPE_DECIMAL32:
        return check_decimal<TYPE_DECIMAL32>(data_column, row, type, column_name);
    case TYPE_DECIMAL64:
        return check_decimal<TYPE_DECIMAL64>(data_column, row, type, column_name);
    case TYPE_DECIMAL128:
        return check_decimal<TYPE_DECIMAL128>(data_column, row, type, column_name);
    case TYPE_DECIMAL256:
        return check_decimal<TYPE_DECIMAL256>(data_column, row, type, column_name);
    case TYPE_ARRAY: {
        const auto* array_column = down_cast<const ArrayColumn*>(data_column);
        const auto offsets = array_column->offsets().immutable_data();
        for (size_t i = offsets[row]; i < offsets[row + 1]; ++i) {
            RETURN_IF_ERROR(check_row(array_column->elements_column_raw_ptr(), i, type.children[0], column_name));
        }
        return Status::OK();
    }
    case TYPE_MAP: {
        const auto* map_column = down_cast<const MapColumn*>(data_column);
        const auto offsets = map_column->offsets().immutable_data();
        for (size_t i = offsets[row]; i < offsets[row + 1]; ++i) {
            RETURN_IF_ERROR(check_row(map_column->keys_column_raw_ptr(), i, type.children[0], column_name));
            RETURN_IF_ERROR(check_row(map_column->values_column_raw_ptr(), i, type.children[1], column_name));
        }
        return Status::OK();
    }
    case TYPE_STRUCT: {
        const auto* struct_column = down_cast<const StructColumn*>(data_column);
        for (size_t i = 0; i < type.children.size(); ++i) {
            RETURN_IF_ERROR(check_row(struct_column->field_column_raw_ptr(i), row, type.children[i], column_name));
        }
        return Status::OK();
    }
    default:
        return Status::OK();
    }
}

} // namespace

std::vector<DecimalRangeChecker> DecimalRangeChecker::create(
        const std::vector<std::string>& column_names, const std::vector<std::unique_ptr<ColumnEvaluator>>& evaluators,
        const std::map<std::string, TTypeDesc>& decimal_column_types) {
    std::vector<DecimalRangeChecker> checkers;
    for (size_t i = 0; i < column_names.size(); ++i) {
        const auto it = decimal_column_types.find(column_names[i]);
        if (it != decimal_column_types.end()) {
            checkers.emplace_back(column_names[i], TypeDescriptor::from_thrift(it->second), evaluators[i]->clone());
        }
    }
    return checkers;
}

Status DecimalRangeChecker::check(Chunk* chunk) const {
    ASSIGN_OR_RETURN(const auto column, _evaluator->evaluate(chunk));
    // The data of a constant NULL may be of another type
    if (column->only_null() || !may_be_out_of_range(column.get(), _type)) {
        return Status::OK();
    }
    for (size_t row = 0; row < column->size(); ++row) {
        RETURN_IF_ERROR(check_row(column.get(), row, _type, _column_name));
    }
    return Status::OK();
}

} // namespace starrocks::connector
