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

package com.starrocks.sql.optimizer.rule.tree.pdagg;

import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;

class PushDownAggregateUtils {
    private PushDownAggregateUtils() {
    }

    /**
     * An aggregate pushed to the null-supplying child of an outer join yields NULL for the unmatched rows, while the
     * original one is evaluated over them. The two agree only if its argument is NULL on such a row, so that the
     * aggregate ignores it: max(v) and sum(v + 1) do, max(coalesce(v, 0)), max(v is null) and sum(1) don't.
     */
    static boolean canPushToNullSupplyingChild(CallOperator aggregate) {
        return !aggregate.getArguments().isEmpty() && Utils.isNullOnNullRow(aggregate.getChild(0));
    }
}
