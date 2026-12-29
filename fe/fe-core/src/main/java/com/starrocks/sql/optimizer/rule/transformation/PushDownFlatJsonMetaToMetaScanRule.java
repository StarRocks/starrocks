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
import com.google.common.collect.Maps;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.common.Pair;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.operator.OperatorType;
import com.starrocks.sql.optimizer.operator.logical.LogicalAggregationOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalMetaScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalProjectOperator;
import com.starrocks.sql.optimizer.operator.pattern.Pattern;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.rule.RuleType;
import com.starrocks.type.ArrayType;
import com.starrocks.type.Type;
import org.apache.commons.collections4.CollectionUtils;

import java.util.List;
import java.util.Map;

// For meta scan query:
//     select flat_json_meta(a) from test_all_type [_META_]
// to: select flat_json_meta_a  from test_all_type [_META_] group by flat_json_meta_a
public class PushDownFlatJsonMetaToMetaScanRule extends TransformationRule {
    public PushDownFlatJsonMetaToMetaScanRule() {
        super(RuleType.TF_PUSH_DOWN_AGG_TO_META_SCAN,
                Pattern.create(OperatorType.LOGICAL_AGGR).
                        addChildren(Pattern.create(OperatorType.LOGICAL_PROJECT, OperatorType.LOGICAL_META_SCAN)));
    }

    @Override
    public boolean check(OptExpression input, OptimizerContext context) {
        LogicalAggregationOperator agg = (LogicalAggregationOperator) input.getOp();
        List<CallOperator> flatJsonMetaCalls = Lists.newArrayList();
        for (CallOperator aggCall : agg.getAggregations().values()) {
            String aggFuncName = aggCall.getFnName();
            if (aggFuncName.equalsIgnoreCase(FunctionSet.FLAT_JSON_META)) {
                if (!aggCall.isVariable()) {
                    throw new SemanticException("flat_json_meta must query on column");
                }
                flatJsonMetaCalls.add(aggCall);
            }
        }

        if (flatJsonMetaCalls.isEmpty()) {
            return false;
        }

        if (CollectionUtils.isNotEmpty(agg.getGroupingKeys())) {
            throw new SemanticException("flat_json_meta don't support group-by");
        }

        LogicalProjectOperator projectOperator = (LogicalProjectOperator) input.inputAt(0).getOp();
        if (projectOperator.getColumnRefMap().entrySet().stream().anyMatch(e -> !e.getKey().equals(e.getValue()))) {
            throw new SemanticException("flat_json_meta don't support complex project");
        }

        LogicalMetaScanOperator metaScan = (LogicalMetaScanOperator) input.inputAt(0).inputAt(0).getOp();
        if (!metaScan.getAggColumnIdToColumns().isEmpty()) {
            throw new SemanticException("flat_json_meta don't support complex meta");
        }
        // A meta scan reads per-tablet meta values, not rows, so it cannot evaluate a predicate on the table
        // columns. Fail instead of pushing down aggregates whose meta values would ignore the predicate.
        if (metaScan.getPredicate() != null) {
            throw new SemanticException("[_META_] scan does not support filter predicates");
        }

        // The call's argument type is not the column's type. A non-JSON column reaches the JSON overload
        // through an implicit cast, so the call reports JSON while transform() below hands the underlying
        // column to the meta scan. Validate the column the backend will actually be asked about, using the
        // same resolution transform() uses, and accept exactly what is_semi_type() accepts in
        // be/src/types/logical_type.h -- the backend descends into ARRAY/MAP/STRUCT looking for nested JSON,
        // so those are supported and must not be rejected here.
        for (CallOperator aggCall : flatJsonMetaCalls) {
            List<ColumnRefOperator> refs = aggCall.getColumnRefs();
            if (refs.isEmpty()) {
                return false;
            }
            Column column = metaScan.getColRefToColumnMetaMap().get(refs.get(0));
            if (column == null) {
                return false;
            }
            Type type = column.getType();
            if (!type.isJsonType() && !type.isVariantType() && !type.isComplexType()) {
                throw new SemanticException("flat_json_meta only supports JSON, ARRAY, MAP, STRUCT and VARIANT"
                        + " columns, but column '" + column.getName() + "' is " + type.toSql());
            }
        }
        return true;
    }

    @Override
    public List<OptExpression> transform(OptExpression input, OptimizerContext context) {
        LogicalAggregationOperator agg = (LogicalAggregationOperator) input.getOp();
        LogicalMetaScanOperator metaScan = (LogicalMetaScanOperator) input.inputAt(0).inputAt(0).getOp();

        Map<ColumnRefOperator, CallOperator> newAggCalls = Maps.newHashMap();
        List<ColumnRefOperator> newAggGroupBys = Lists.newArrayList();

        Map<Integer, Pair<String, Column>> aggColumnIdToColumns = Maps.newHashMap();
        Map<ColumnRefOperator, Column> newScanColumnRefs = Maps.newHashMap();

        for (Map.Entry<ColumnRefOperator, CallOperator> kv : agg.getAggregations().entrySet()) {
            CallOperator aggCall = kv.getValue();
            ColumnRefOperator metaRef = kv.getKey();
            if (!aggCall.getFnName().equals(FunctionSet.FLAT_JSON_META)) {
                newAggCalls.put(kv.getKey(), kv.getValue());
                continue;
            }
            ColumnRefOperator usedColumn = aggCall.getColumnRefs().get(0);
            String aggFuncName = aggCall.getFnName();
            // The meta reader produces flat_json_meta as ARRAY<VARCHAR>, and the slot built from this column
            // is sent to the backend with the column's type, so describe the meta column, not the JSON column.
            Column c = metaScan.getColRefToColumnMetaMap().get(usedColumn).deepCopy();
            c.setType(ArrayType.ARRAY_VARCHAR);
            newScanColumnRefs.put(metaRef, c);
            newAggGroupBys.add(metaRef);
            aggColumnIdToColumns.put(metaRef.getId(), Pair.create(aggFuncName, c));
        }

        LogicalMetaScanOperator newMetaScan = LogicalMetaScanOperator.builder().withOperator(metaScan)
                .setColRefToColumnMetaMap(newScanColumnRefs)
                .setAggColumnIdToColumns(aggColumnIdToColumns)
                .build();

        // keep the HAVING predicate, limit and projection of the aggregation, they still refer to its outputs
        LogicalAggregationOperator newAggOperator = LogicalAggregationOperator.builder()
                .setType(agg.getType())
                .setSplit(!agg.getType().isGlobal())
                .setGroupingKeys(newAggGroupBys)
                .setPartitionByColumns(newAggGroupBys)
                .setAggregations(newAggCalls)
                .setPredicate(agg.getPredicate())
                .setLimit(agg.getLimit())
                .setProjection(agg.getProjection())
                .build();

        // all used columns from aggCalls are from newMetaScan, we can remove the old project directly.
        return Lists.newArrayList(OptExpression.create(newAggOperator, OptExpression.create(newMetaScan)));
    }
}
