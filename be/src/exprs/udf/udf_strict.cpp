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

#include <vector>

#include "base/simd/simd.h"
#include "column/column.h"
#include "column/column_helper.h"
#include "column/const_column.h"
#include "column/nullable_column.h"
#include "exprs/function_helper.h"
#include "gutil/casts.h"

namespace starrocks {

StatusOr<ColumnPtr> call_strict_udf(const TypeDescriptor& return_type, const Columns& columns, size_t num_rows,
                                    const UdfBatchCall& call) {
    // null_rows[i] is 1 when row i has a NULL argument.
    Filter null_rows;
    for (const auto& column : columns) {
        if (column->only_null()) {
            return ColumnHelper::create_const_null_column(num_rows);
        }
        if (column->is_constant() || !column->is_nullable() || !column->has_null()) {
            continue;
        }
        const auto nulls = down_cast<const NullableColumn*>(column.get())->immutable_null_column_data();
        if (null_rows.empty()) {
            null_rows.assign(num_rows, 0);
        }
        for (size_t i = 0; i < num_rows; ++i) {
            null_rows[i] |= nulls[i];
        }
    }
    if (null_rows.empty()) {
        return call(columns, num_rows);
    }
    const size_t num_nulls = SIMD::count_nonzero(null_rows);
    if (num_nulls == 0) {
        return call(columns, num_rows);
    }
    if (num_nulls == num_rows) {
        return ColumnHelper::create_const_null_column(num_rows);
    }

    // The rows without a NULL argument, without their (all zero) null flags.
    const size_t num_kept = num_rows - num_nulls;
    std::vector<uint32_t> kept_rows;
    kept_rows.reserve(num_kept);
    for (uint32_t i = 0; i < num_rows; ++i) {
        if (!null_rows[i]) {
            kept_rows.push_back(i);
        }
    }
    Columns kept;
    kept.reserve(columns.size());
    for (const auto& column : columns) {
        if (column->is_constant()) {
            ColumnPtr value = down_cast<const ConstColumn*>(column.get())->data_column();
            if (value->is_nullable()) {
                value = down_cast<const NullableColumn*>(value.get())->data_column();
            }
            kept.emplace_back(ConstColumn::create(value, num_kept));
        } else {
            const Column* data = ColumnHelper::get_data_column(column.get());
            auto selected = data->clone_empty();
            selected->append_selective(*data, kept_rows);
            kept.emplace_back(std::move(selected));
        }
    }

    ASSIGN_OR_RETURN(auto result, call(kept, num_kept));
    result = ColumnHelper::unfold_const_column(return_type, num_kept, result);
    if (result->size() != num_kept) {
        return Status::InternalError(
                fmt::format("UDF returned {} rows for {} rows without NULL arguments", result->size(), num_kept));
    }

    // Put the results back in place, in runs of rows with and without a NULL argument.
    auto output = FunctionHelper::create_column(return_type, true);
    output->reserve(num_rows);
    for (size_t start = 0, from = 0; start < num_rows;) {
        size_t end = start + 1;
        while (end < num_rows && null_rows[end] == null_rows[start]) {
            ++end;
        }
        if (null_rows[start]) {
            output->append_nulls(end - start);
        } else {
            output->append(*result, from, end - start);
            from += end - start;
        }
        start = end;
    }
    return output;
}

} // namespace starrocks
