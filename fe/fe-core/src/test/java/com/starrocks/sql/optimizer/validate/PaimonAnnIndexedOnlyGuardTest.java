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

package com.starrocks.sql.optimizer.validate;

import com.starrocks.catalog.Column;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.catalog.PaimonTable;
import com.starrocks.qe.SessionVariable;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.InsertStmt;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.OptimizerOptions;
import com.starrocks.sql.optimizer.base.Ordering;
import com.starrocks.sql.optimizer.operator.Projection;
import com.starrocks.sql.optimizer.operator.logical.LogicalLimitOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalPaimonScanOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalProjectOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalTopNOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalUnionOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalPaimonScanOperator;
import com.starrocks.sql.optimizer.operator.scalar.ArrayOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rule.transformation.RewriteToPaimonVectorPlanRule;
import com.starrocks.type.ArrayType;
import com.starrocks.type.FloatType;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class PaimonAnnIndexedOnlyGuardTest {
    private final ArrayType vectorType = new ArrayType(FloatType.FLOAT);
    private final ColumnRefOperator vectorColumn = new ColumnRefOperator(1, vectorType, "vec", false);
    private final ColumnRefOperator outputScore = new ColumnRefOperator(2, FloatType.FLOAT, "score", false);
    private final ArrayOperator vector = new ArrayOperator(vectorType, false,
            List.of(ConstantOperator.createFloat(1), ConstantOperator.createFloat(2)));

    private OptimizerContext context(String mode, boolean indexedOnly) {
        var context = mock(OptimizerContext.class);
        var variables = new SessionVariable();
        variables.setPaimonGlobalIndexMode(mode);
        variables.setPaimonAnnIndexedOnly(indexedOnly);
        when(context.getSessionVariable()).thenReturn(variables);
        when(context.getOptimizerOptions()).thenReturn(new OptimizerOptions());
        when(context.getStatement()).thenReturn(mock(QueryStatement.class));
        return context;
    }

    private OptExpression input(ScalarOperator literal) {
        Column column = new Column("embedding", vectorType);
        var scan = new LogicalPaimonScanOperator(mock(PaimonTable.class), Map.of(vectorColumn, column),
                Map.of(column, vectorColumn), -1, null);
        scan.setProjection(new Projection(Map.of(outputScore,
                new CallOperator(FunctionSet.APPROX_L2_DISTANCE, FloatType.FLOAT, List.of(vectorColumn, literal)))));
        return OptExpression.create(new LogicalTopNOperator(List.of(new Ordering(outputScore, true, true)), 3, 2),
                OptExpression.create(scan));
    }

    private OptExpression physical(OptExpression input, OptimizerContext context) {
        var rewritten = new RewriteToPaimonVectorPlanRule().transform(input, context).get(0);
        return OptExpression.create(new PhysicalPaimonScanOperator(rewritten.inputAt(0).getOp().cast()));
    }

    @Test
    void defaultsOffAndClonesWithoutLeaking() {
        var variables = new SessionVariable();
        assertFalse(variables.isPaimonAnnIndexedOnly());
        var clone = variables.clone();
        clone.setPaimonAnnIndexedOnly(true);
        assertTrue(clone.isPaimonAnnIndexedOnly());
        assertFalse(variables.isPaimonAnnIndexedOnly());
    }

    @Test
    void requiresTheOriginalTargetsVectorRequestToSurvive() {
        for (String mode : List.of("auto", "distributed")) {
            var context = context(mode, true);
            var original = input(vector);
            var guard = PaimonAnnIndexedOnlyGuard.capture(original, context);
            assertDoesNotThrow(() -> guard.validate(physical(original, context)));
            var ordinary = OptExpression.create(new PhysicalPaimonScanOperator(original.inputAt(0).getOp().cast()));
            assertThrows(SemanticException.class, () -> guard.validate(ordinary));
        }
    }

    @Test
    void rejectsAnAnnIntentWhenTheArrayCannotBeRewritten() {
        var cosine = new CallOperator("cos", FloatType.DOUBLE, List.of(ConstantOperator.createDouble(0)));
        var original = input(new ArrayOperator(vectorType, false, List.of(cosine, cosine)));
        var context = context("auto", true);
        assertTrue(new RewriteToPaimonVectorPlanRule().transform(original, context).isEmpty());
        var ordinary = OptExpression.create(new PhysicalPaimonScanOperator(original.inputAt(0).getOp().cast()));
        assertThrows(SemanticException.class,
                () -> PaimonAnnIndexedOnlyGuard.capture(original, context).validate(ordinary));
        assertDoesNotThrow(() -> PaimonAnnIndexedOnlyGuard.capture(original, context("auto", false)).validate(ordinary));
    }

    @Test
    void recognizesAliasesAndLimitBeforeTheLimitMergeRule() {
        var original = input(vector);
        LogicalPaimonScanOperator scan = original.inputAt(0).getOp().cast();
        ScalarOperator score = scan.getProjection().getColumnRefMap().get(outputScore);
        scan.setProjection(null);
        var alias = new ColumnRefOperator(3, FloatType.FLOAT, "alias", false);
        var project = OptExpression.create(new LogicalProjectOperator(Map.of(outputScore, score)),
                OptExpression.create(scan));
        var aliasProject = OptExpression.create(new LogicalProjectOperator(Map.of(alias, outputScore)), project);
        var sort = OptExpression.create(new LogicalTopNOperator(List.of(new Ordering(alias, true, true))), aliasProject);
        var limit = OptExpression.create(LogicalLimitOperator.init(3, 2), sort);
        assertThrows(SemanticException.class,
                () -> PaimonAnnIndexedOnlyGuard.capture(limit, context("auto", true))
                        .validate(OptExpression.create(new PhysicalPaimonScanOperator(scan))));
    }

    @Test
    void rejectsUnsupportedSecondaryOrderingWithoutChangingTheDefault() {
        var original = input(vector);
        var topN = new LogicalTopNOperator(List.of(new Ordering(outputScore, true, true),
                new Ordering(vectorColumn, true, true)), 3, 2);
        var secondary = OptExpression.create(topN, original.inputAt(0));
        var ordinary = OptExpression.create(new PhysicalPaimonScanOperator(original.inputAt(0).getOp().cast()));
        assertThrows(SemanticException.class,
                () -> PaimonAnnIndexedOnlyGuard.capture(secondary, context("auto", true)).validate(ordinary));
        assertDoesNotThrow(() -> PaimonAnnIndexedOnlyGuard.capture(secondary, context("auto", false)).validate(ordinary));
    }

    @Test
    void conflictsOnlyForTargetAnnQueriesAndNotProjectionOrScalarQueries() {
        for (String mode : List.of("off", "local")) {
            var context = context(mode, true);
            var original = input(vector);
            assertThrows(SemanticException.class, () -> PaimonAnnIndexedOnlyGuard.capture(original, context));
            // The score is only projected, not used by a bounded vector ordering.
            assertDoesNotThrow(() -> PaimonAnnIndexedOnlyGuard.capture(original.inputAt(0), context));
        }
    }

    @Test
    void doesNotLosePaimonProvenanceAcrossASetOperation() {
        var original = input(vector);
        var unionVector = new ColumnRefOperator(4, vectorType, "union_vec", false);
        var union = OptExpression.create(new LogicalUnionOperator(List.of(unionVector),
                List.of(List.of(vectorColumn), List.of(vectorColumn)), true),
                original.inputAt(0), original.inputAt(0));
        var score = new CallOperator(FunctionSet.APPROX_L2_DISTANCE, FloatType.FLOAT, List.of(unionVector, vector));
        var projection = OptExpression.create(new LogicalProjectOperator(Map.of(outputScore, score)), union);
        var topN = OptExpression.create(
                new LogicalTopNOperator(List.of(new Ordering(outputScore, true, true)), 3, 0), projection);
        assertThrows(SemanticException.class,
                () -> PaimonAnnIndexedOnlyGuard.capture(topN, context("off", true)));
        assertDoesNotThrow(() -> PaimonAnnIndexedOnlyGuard.capture(topN, context("off", false)));

        var unionScore = new ColumnRefOperator(5, FloatType.FLOAT, "union_score", false);
        var scoreUnion = OptExpression.create(new LogicalUnionOperator(List.of(unionScore),
                List.of(List.of(outputScore), List.of(outputScore)), true),
                original.inputAt(0), original.inputAt(0));
        var orderProjectedScores = OptExpression.create(
                new LogicalTopNOperator(List.of(new Ordering(unionScore, true, true)), 3, 0), scoreUnion);
        assertThrows(SemanticException.class,
                () -> PaimonAnnIndexedOnlyGuard.capture(orderProjectedScores, context("off", true)));
    }

    @Test
    void rejectsOnlyAnnTargetsInWritesAndRefreshes() {
        var original = input(vector);
        var write = context("auto", true);
        when(write.getStatement()).thenReturn(mock(InsertStmt.class));
        assertThrows(SemanticException.class, () -> PaimonAnnIndexedOnlyGuard.capture(original, write));
        assertDoesNotThrow(() -> PaimonAnnIndexedOnlyGuard.capture(original.inputAt(0), write));
        var refresh = context("auto", true);
        when(refresh.isMaterializedViewRefresh()).thenReturn(true);
        assertThrows(SemanticException.class, () -> PaimonAnnIndexedOnlyGuard.capture(original, refresh));
    }
}
