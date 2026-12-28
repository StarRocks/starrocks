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

#include "exprs/udf/udf_strict.h"

#include <fmt/format.h>

#include "column/column_helper.h"
#include "column/nullable_column.h"
#include "gutil/casts.h"

namespace starrocks {

// The rows of a batch of `num_rows` rows without a NULL in any of `columns`.
static RowSelection rows_without_null(const Columns& columns, size_t num_rows) {
    Filter left_out;
    for (const auto& column : columns) {
        if (column->only_null()) {
            left_out.assign(num_rows, 1);
            break;
        }
        if (column->is_constant() || !column->is_nullable() || !column->has_null()) {
            continue;
        }
        const auto nulls = down_cast<const NullableColumn*>(column.get())->immutable_null_column_data();
        if (left_out.empty()) {
            left_out.assign(num_rows, 0);
        }
        for (size_t i = 0; i < num_rows; ++i) {
            left_out[i] |= nulls[i];
        }
    }
    return left_out.empty() ? RowSelection(num_rows) : RowSelection::excluding(std::move(left_out));
}

UdfNullPolicy::UdfNullPolicy(bool strict, std::string function, std::string method, std::vector<size_t> primitive_args)
        : _strict(strict),
          _function(std::move(function)),
          _method(std::move(method)),
          _primitive_args(std::move(primitive_args)) {}

StatusOr<RowSelection> UdfNullPolicy::select_rows(const Columns& columns, size_t num_rows) const {
    if (_strict) {
        return rows_without_null(columns, num_rows);
    }
    for (size_t arg : _primitive_args) {
        if (arg < columns.size() && udf_argument_has_null(columns[arg].get())) {
            return Status::InvalidArgument(fmt::format(
                    "{} got NULL for argument {}, which its {} method takes as a primitive type. Use the boxed "
                    "type (for example Integer for int) to accept NULL, or create the function with "
                    "\"strict\" = \"true\"",
                    _function, arg + 1, _method));
        }
    }
    return RowSelection(num_rows);
}

Columns select_udf_arguments(const RowSelection& rows, const Columns& columns) {
    Columns selected = rows.select(columns);
    if (rows.is_all()) {
        return selected;
    }
    // The selected rows have no NULL: drop the null flags. A constant is not nullable unless it is a NULL constant,
    // which stays one: its data column has a placeholder type, not the argument's.
    for (auto& column : selected) {
        if (!column->is_constant() && column->is_nullable()) {
            column = down_cast<const NullableColumn*>(column.get())->data_column();
        }
    }
    return selected;
}

StatusOr<ColumnPtr> call_scalar_udf(const RowSelection& rows, const TypeDescriptor& return_type, const Columns& columns,
                                    const UdfBatchCall& call) {
    if (rows.is_all()) {
        return call(columns, rows.num_rows());
    }
    if (rows.size() == 0) {
        return ColumnHelper::create_const_null_column(rows.num_rows());
    }
    ASSIGN_OR_RETURN(auto result, call(select_udf_arguments(rows, columns), rows.size()));
    return rows.scatter(return_type, result);
}

bool udf_argument_has_null(const Column* column) {
    if (column->only_null()) {
        return true;
    }
    if (column->is_constant() || !column->is_nullable() || !column->has_null()) {
        return false;
    }
    // has_null() can stay true after the NULL rows are filtered out.
    return down_cast<const NullableColumn*>(column)->null_count() > 0;
}

} // namespace starrocks
