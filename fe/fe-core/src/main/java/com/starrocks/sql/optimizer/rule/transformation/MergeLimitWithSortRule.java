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


package com.starrocks.sql.optimizer.rule.transformation;

import com.google.common.collect.Lists;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.operator.OperatorType;
import com.starrocks.sql.optimizer.operator.TopNType;
import com.starrocks.sql.optimizer.operator.logical.LogicalLimitOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalTopNOperator;
import com.starrocks.sql.optimizer.operator.pattern.Pattern;
import com.starrocks.sql.optimizer.rule.RuleType;

import java.util.List;

public class MergeLimitWithSortRule extends TransformationRule {
    public MergeLimitWithSortRule() {
        super(RuleType.TF_MERGE_LIMIT_WITH_SORT, Pattern.create(OperatorType.LOGICAL_LIMIT)
                .addChildren(Pattern.create(OperatorType.LOGICAL_TOPN, OperatorType.PATTERN_LEAF)));
    }

    @Override
    public boolean check(final OptExpression input, OptimizerContext context) {
        LogicalTopNOperator topN = (LogicalTopNOperator) input.getInputs().get(0).getOp();
        LogicalLimitOperator limit = ((LogicalLimitOperator) input.getOp());
        LogicalTopNOperator sort = (LogicalTopNOperator) input.getInputs().get(0).getOp();

        // Merge Init-Limit/Local-limit and Sort
        // Local-limit may be generate at MergeLimitWithLimitRule
        if (!limit.isInit() && !limit.isLocal()) {
            return false;
        }
        // only a plain top-N keeps the first rows of one ordering, which the limit can be folded into
        if ((sort.getPartitionByColumns() != null && !sort.getPartitionByColumns().isEmpty())
                || sort.getTopNType() != TopNType.ROW_NUMBER || sort.getPredicate() != null) {
            return false;
        }
        // the limit skips every row the top-N keeps: leave it to the limit rules
        return mergedLimit(limit, sort) > 0;
    }

    @Override
    public List<OptExpression> transform(OptExpression input, OptimizerContext context) {
        // will transform to topN
        LogicalLimitOperator limit = (LogicalLimitOperator) input.getOp();
        LogicalTopNOperator sort = (LogicalTopNOperator) input.getInputs().get(0).getOp();

        // The top-N keeps rows [sortOffset, sortOffset + sortLimit) of its ordering and the limit takes
        // rows [limitOffset, limitOffset + limitLimit) of those.
        LogicalTopNOperator merged = LogicalTopNOperator.builder().withOperator(sort)
                .setLimit(mergedLimit(limit, sort))
                .setOffset(sort.getOffset() + limit.getOffset())
                .build();
        OptExpression result = new OptExpression(merged);
        result.getInputs().addAll(input.getInputs().get(0).getInputs());
        return Lists.newArrayList(result);
    }

    private static long mergedLimit(LogicalLimitOperator limit, LogicalTopNOperator sort) {
        if (!sort.hasLimit()) {
            return limit.getLimit();
        }
        return Math.min(limit.getLimit(), sort.getLimit() - limit.getOffset());
    }
}
