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

package com.starrocks.sql.optimizer.rewrite.scalar;

import com.starrocks.sql.optimizer.operator.scalar.IsNullPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rewrite.ScalarOperatorRewriteContext;

/**
 * MV rewrite canonicalizes predicates that are not bound to a scan. The column's declared nullability
 * says nothing there: a NOT NULL column on the null-extended side of an outer join is NULL in the join
 * output. {@link SimplifiedScanColumnRule} folds {@code col IS NULL} into a constant from that flag, so
 * keep the predicate for the executor instead. The scan-level rule set still performs the fold.
 */
public class MvSimplifiedScanColumnRule extends SimplifiedScanColumnRule {
    @Override
    public ScalarOperator visitIsNullPredicate(IsNullPredicateOperator predicate,
                                               ScalarOperatorRewriteContext context) {
        return predicate;
    }
}
