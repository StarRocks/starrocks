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

#include "column/row_selection.h"

#include <fmt/format.h>

#include <vector>

#include "base/simd/simd.h"
#include "column/column_helper.h"
#include "column/const_column.h"
#include "gutil/casts.h"

namespace starrocks {

RowSelection RowSelection::excluding(Filter left_out) {
    RowSelection selection(left_out.size());
    selection._size = left_out.size() - SIMD::count_nonzero(left_out);
    if (!selection.is_all()) {
        selection._left_out = std::move(left_out);
    }
    return selection;
}

Filter RowSelection::left_out_with(const Filter& filter) const {
    Filter result = filter;
    if (!is_all()) {
        for (size_t i = 0; i < _num_rows; ++i) {
            result[i] |= _left_out[i];
        }
    }
    return result;
}

Columns RowSelection::select(const Columns& columns) const {
    if (is_all()) {
        return columns;
    }
    std::vector<uint32_t> selected_rows;
    selected_rows.reserve(_size);
    for (uint32_t i = 0; i < _num_rows; ++i) {
        if (!_left_out[i]) {
            selected_rows.push_back(i);
        }
    }
    Columns selected;
    selected.reserve(columns.size());
    for (const auto& column : columns) {
        if (column->is_constant()) {
            selected.emplace_back(
                    ConstColumn::create(down_cast<const ConstColumn*>(column.get())->data_column(), _size));
        } else {
            auto rows = column->clone_empty();
            rows->append_selective(*column, selected_rows);
            selected.emplace_back(std::move(rows));
        }
    }
    return selected;
}

StatusOr<ColumnPtr> RowSelection::scatter(const TypeDescriptor& type, const ColumnPtr& values) const {
    if (_size == 0) {
        return ColumnHelper::create_const_null_column(_num_rows);
    }
    ColumnPtr unfolded = ColumnHelper::unfold_const_column(type, _size, values);
    if (unfolded->size() != _size) {
        return Status::InternalError(fmt::format("{} values for {} selected rows", unfolded->size(), _size));
    }
    auto output = ColumnHelper::create_column(type, true);
    output->reserve(_num_rows);
    if (is_all()) {
        output->append(*unfolded, 0, _size);
        return output;
    }
    // In runs of rows that are selected or left out.
    for (size_t start = 0, from = 0; start < _num_rows;) {
        size_t end = start + 1;
        while (end < _num_rows && _left_out[end] == _left_out[start]) {
            ++end;
        }
        if (_left_out[start]) {
            output->append_nulls(end - start);
        } else {
            output->append(*unfolded, from, end - start);
            from += end - start;
        }
        start = end;
    }
    return output;
}

} // namespace starrocks
