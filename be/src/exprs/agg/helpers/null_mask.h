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

#include <utility>

#include "column/column_helper.h"
#include "column/nullable_column.h"

namespace starrocks::agg_helpers {

// A const column as a full one; any other column as it is. ColumnHelper::unpack_and_duplicate_const_column() would
// copy a shared non-const column.
inline ColumnPtr unpack_const(size_t num_rows, const Column* column) {
    if (!column->is_constant()) {
        return column->get_ptr();
    }
    const ColumnPtr const_column = column->get_ptr();
    return ColumnHelper::unpack_and_duplicate_const_column(num_rows, const_column);
}

// The column, NULL as well in the rows set in `nulls`, which it takes over. The data column is shared, not copied.
inline ColumnPtr add_nulls(size_t num_rows, const Column* column, NullColumn::MutablePtr nulls) {
    if (column->only_null()) {
        return column->get_ptr();
    }
    ColumnPtr unpacked = unpack_const(num_rows, column);
    ColumnPtr data_column = unpacked;
    if (unpacked->is_nullable()) {
        const auto* nullable_column = down_cast<const NullableColumn*>(unpacked.get());
        if (nullable_column->has_null()) {
            ColumnHelper::or_two_filters(num_rows, nulls->get_data().data(),
                                         nullable_column->immutable_null_column_data().data());
        }
        data_column = nullable_column->data_column();
    }
    // Both as immutable pointers: the mutable overload of create() would copy the shared data column.
    ColumnPtr null_column = std::move(nulls);
    return NullableColumn::create(data_column, null_column);
}

} // namespace starrocks::agg_helpers
