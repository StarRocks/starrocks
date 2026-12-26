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

#include "exprs/agg/factory/aggregate_resolver.hpp"
#include "exprs/agg/ols.h"
#include "types/logical_type.h"

namespace starrocks {

void AggregateFuncResolver::register_regression() {
    // Each function is looked up by its first argument, y, and its return type; one instance serves every arity.
    add_aggregate_mapping_variadic<TYPE_DOUBLE, TYPE_JSON, OlsState>("ols_train", false,
                                                                     new OlsAggregateFunction<true, false>());
    add_aggregate_mapping_variadic<TYPE_DOUBLE, TYPE_VARCHAR, OlsState>("ols", false,
                                                                        new OlsAggregateFunction<false, false>());
    add_aggregate_mapping_variadic<TYPE_DOUBLE, TYPE_JSON, OlsState>("wls_train", false,
                                                                     new OlsAggregateFunction<true, true>());
    add_aggregate_mapping_variadic<TYPE_DOUBLE, TYPE_VARCHAR, OlsState>("wls", false,
                                                                        new OlsAggregateFunction<false, true>());
}

} // namespace starrocks
