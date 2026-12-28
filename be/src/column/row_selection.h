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

#include <cstddef>

#include "column/column.h"
#include "common/statusor.h"
#include "types/type_descriptor.h"

namespace starrocks {

// The rows of a batch that something is computed for: every row, or the rows that a filter leaves in.
class RowSelection {
public:
    // Every row of a batch of `num_rows` rows.
    explicit RowSelection(size_t num_rows) : _num_rows(num_rows), _size(num_rows) {}

    // The rows that `left_out` (1 = left out, one element per row) does not leave out.
    static RowSelection excluding(Filter left_out);

    // The number of rows of the batch.
    size_t num_rows() const { return _num_rows; }
    // The number of selected rows.
    size_t size() const { return _size; }
    bool is_all() const { return _size == _num_rows; }
    bool contains(size_t row) const { return is_all() || !_left_out[row]; }
    // 1 for a row that is left out; empty when every row is selected.
    const Filter& left_out() const { return _left_out; }

    // `filter` (1 = left out) with the rows that are not selected left out too.
    Filter left_out_with(const Filter& filter) const;

    // The selected rows of `columns`: `columns` itself when every row is selected. A constant column stays
    // constant.
    Columns select(const Columns& columns) const;

    // `values`, one for each selected row, put in place among the rows of the batch as a nullable column of
    // `type`: the rows that are not selected are NULL.
    StatusOr<ColumnPtr> scatter(const TypeDescriptor& type, const ColumnPtr& values) const;

private:
    size_t _num_rows;
    size_t _size;
    Filter _left_out;
};

} // namespace starrocks
