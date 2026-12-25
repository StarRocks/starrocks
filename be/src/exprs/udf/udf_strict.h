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

#include "column/column.h"
#include "common/statusor.h"
#include "types/type_descriptor.h"

namespace starrocks {

// Evaluates a batch of a scalar UDF.
using UdfBatchCall = std::function<StatusOr<ColumnPtr>(const Columns& columns, size_t num_rows)>;

// Evaluates a UDF created with "strict" = "true" (TFunction.strict): a row with a NULL
// argument gets a NULL result, and `call` never sees it.
//
// `call` gets only the rows whose arguments are all non-NULL, as columns that are not nullable, so that a UDF
// receives no NULL at all; constant arguments stay constant. When no argument holds a NULL, `call` gets `columns`
// unchanged, and when every row holds one, it is not called.
StatusOr<ColumnPtr> call_strict_udf(const TypeDescriptor& return_type, const Columns& columns, size_t num_rows,
                                    const UdfBatchCall& call);

} // namespace starrocks
