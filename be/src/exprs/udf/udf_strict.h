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
#include <functional>
#include <string>
#include <vector>

#include "column/column.h"
#include "column/row_selection.h"
#include "common/statusor.h"
#include "types/type_descriptor.h"

namespace starrocks {

// Evaluates a batch of a scalar UDF.
using UdfBatchCall = std::function<StatusOr<ColumnPtr>(const Columns& columns, size_t num_rows)>;

// How a UDF takes NULL arguments. A UDF created with "strict" = "true" (TFunction.strict) is called only with the
// rows without a NULL argument. Any other UDF is called with every row, and a NULL for a parameter that its method
// takes as a primitive type (int, ...) is an error.
class UdfNullPolicy {
public:
    // A UDF without primitive parameters.
    explicit UdfNullPolicy(bool strict = false) : _strict(strict) {}
    // The UDF `function` (such as "Java UDF f"), whose method `method` takes the arguments `primitive_args`
    // (0-based) as a primitive type.
    UdfNullPolicy(bool strict, std::string function, std::string method, std::vector<size_t> primitive_args);

    // The rows of a batch of `num_rows` rows to call the UDF with.
    StatusOr<RowSelection> select_rows(const Columns& columns, size_t num_rows) const;

private:
    bool _strict;
    std::string _function;
    std::string _method;
    std::vector<size_t> _primitive_args;
};

// The arguments `columns` of the rows `rows`. Unless they are all the rows, the columns are not nullable, so that a
// strict UDF receives no NULL at all; a NULL constant, of which no row is left, stays one.
Columns select_udf_arguments(const RowSelection& rows, const Columns& columns);

// Calls the scalar UDF `call` with the rows `rows` of `columns`, and returns its result for every row: the rows
// that are not among `rows` are NULL. When there is none of `rows`, `call` is not called.
StatusOr<ColumnPtr> call_scalar_udf(const RowSelection& rows, const TypeDescriptor& return_type, const Columns& columns,
                                    const UdfBatchCall& call);

// Whether a row of the UDF argument `column` is NULL.
bool udf_argument_has_null(const Column* column);

} // namespace starrocks
