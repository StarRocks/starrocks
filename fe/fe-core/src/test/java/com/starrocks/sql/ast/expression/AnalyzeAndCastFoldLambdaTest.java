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

package com.starrocks.sql.ast.expression;

import com.starrocks.planner.SlotDescriptor;
import com.starrocks.planner.SlotId;
import com.starrocks.qe.SqlModeHelper;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.type.ArrayType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.Type;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

/**
 * ExprUtils.analyzeAndCastFold folds expressions whose column slots are already bound, e.g. the expression of a
 * generated column added by schema change or the define expression of a rollup. A lambda in them reads such
 * slots from its body.
 */
public class AnalyzeAndCastFoldLambdaTest {

    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createDefaultCtx().setThreadLocalInfo();
    }

    private static SlotRef analyzedSlot(int slotId, String columnName, Type type, boolean nullable) {
        return new SlotRef(new SlotDescriptor(new SlotId(slotId), columnName, type, nullable));
    }

    private static Expr bound(String sql, int arraySlotId, int capturedSlotId) {
        Expr expr = SqlParser.parseSqlToExpr(sql, SqlModeHelper.MODE_DEFAULT);
        ExprSubstitutionMap smap = new ExprSubstitutionMap();
        smap.put(new SlotRef(null, "a"), analyzedSlot(arraySlotId, "a", new ArrayType(IntegerType.INT), true));
        smap.put(new SlotRef(null, "k"), analyzedSlot(capturedSlotId, "k", IntegerType.INT, true));
        return ExprSubstitutionVisitor.rewrite(expr, smap);
    }

    private static LambdaFunctionExpr lambdaOf(Expr expr) {
        List<LambdaFunctionExpr> lambdas = new ArrayList<>();
        expr.collect(LambdaFunctionExpr.class, lambdas);
        Assertions.assertEquals(1, lambdas.size(), expr.toString());
        return lambdas.get(0);
    }

    @Test
    public void testLambdaReadingABoundSlot() {
        // k is slot 1, the id a fresh column ref factory gives the first lambda argument
        Expr folded = ExprUtils.analyzeAndCastFold(bound("array_map(x -> x + k, a)", 0, 1));

        LambdaFunctionExpr lambda = lambdaOf(folded);
        List<LambdaArgument> unresolved = new ArrayList<>();
        folded.collect(LambdaArgument.class, unresolved);
        Assertions.assertTrue(unresolved.isEmpty(), folded.toString());

        SlotRef argument = (SlotRef) lambda.getChild(1);
        Assertions.assertTrue(argument.isFromLambda(), folded.toString());
        Assertions.assertTrue(argument.getSlotId().asInt() > 1, folded.toString());

        List<SlotRef> bodySlots = new ArrayList<>();
        lambda.getChild(0).collect(SlotRef.class, bodySlots);
        // the body reads the argument through the argument slot, and still reads k as slot 1
        Assertions.assertTrue(bodySlots.stream().anyMatch(s -> s.isFromLambda() &&
                s.getSlotId().equals(argument.getSlotId())), folded.toString());
        Assertions.assertTrue(bodySlots.stream().anyMatch(s -> !s.isFromLambda() && s.getSlotId().asInt() == 1),
                folded.toString());
    }
}
