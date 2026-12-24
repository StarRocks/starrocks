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

import com.google.common.collect.Lists;
import com.starrocks.catalog.AggregateFunction;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.catalog.ScalarFunction;
import com.starrocks.catalog.TableName;
import com.starrocks.common.util.DateUtils;
import com.starrocks.planner.SlotDescriptor;
import com.starrocks.planner.SlotId;
import com.starrocks.planner.expression.ExprToThrift;
import com.starrocks.sql.ast.QueryRelation;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.UnitIdentifier;
import com.starrocks.sql.common.StarRocksPlannerException;
import com.starrocks.sql.parser.NodePosition;
import com.starrocks.sql.parser.ParsingException;
import com.starrocks.thrift.TExpr;
import com.starrocks.thrift.TExprNode;
import com.starrocks.thrift.TExprNodeType;
import com.starrocks.thrift.TInPredicate;
import com.starrocks.thrift.TInfoFunc;
import com.starrocks.type.ArrayType;
import com.starrocks.type.BooleanType;
import com.starrocks.type.CharType;
import com.starrocks.type.DateType;
import com.starrocks.type.FloatType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.MapType;
import com.starrocks.type.PrimitiveType;
import com.starrocks.type.ScalarType;
import com.starrocks.type.Type;
import com.starrocks.type.TypeFactory;
import com.starrocks.type.VarbinaryType;
import com.starrocks.type.VarcharType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

public class ExprToThriftTest {

    @Test
    public void testOnlyExplicitBoundedCharCastRequestsTruncation() {
        SlotRef source = new SlotRef(new SlotDescriptor(new SlotId(0), "n", IntegerType.BIGINT, true));
        CastExpr assignment = new CastExpr(new CharType(10), source);
        Assertions.assertFalse(convert(assignment).isSetCast_char_truncate());

        CastExpr explicit = new CastExpr(new CharType(10), source);
        explicit.setImplicit(false);
        Assertions.assertTrue(convert(explicit).isCast_char_truncate());
        Assertions.assertTrue(convert(explicit.clone()).isCast_char_truncate());

        for (Type target : List.of(CharType.CHAR, new VarcharType(10))) {
            CastExpr cast = new CastExpr(target, source);
            cast.setImplicit(false);
            Assertions.assertFalse(convert(cast).isSetCast_char_truncate());
        }
    }

    @Test
    public void testOnlyExplicitDecimalCastThatMayGiveNullChecksPrecision() {
        Type decimal52 = TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL32, 5, 2);
        SlotRef source = new SlotRef(new SlotDescriptor(new SlotId(0), "n", IntegerType.BIGINT, true));
        CastExpr assignment = new CastExpr(decimal52, source);
        Assertions.assertFalse(convert(assignment).isSetCast_decimal_check_precision());

        CastExpr explicit = new CastExpr(decimal52, source);
        explicit.setImplicit(false);
        Assertions.assertTrue(convert(explicit).isCast_decimal_check_precision());

        // The BE checks the elements of an ARRAY as the outer cast says
        SlotRef array = new SlotRef(new SlotDescriptor(new SlotId(1), "a", new ArrayType(IntegerType.BIGINT), true));
        CastExpr explicitArray = new CastExpr(new ArrayType(decimal52), array);
        explicitArray.setImplicit(false);
        Assertions.assertTrue(convert(explicitArray).isCast_decimal_check_precision());

        // The planner takes a cast between fully compatible types for one that gives no NULL
        SlotRef decimal = new SlotRef(new SlotDescriptor(new SlotId(2), "d", decimal52, true));
        CastExpr widening = new CastExpr(TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL64, 10, 2), decimal);
        widening.setImplicit(false);
        Assertions.assertFalse(convert(widening).isSetCast_decimal_check_precision());

        CastExpr toInt = new CastExpr(IntegerType.INT, source);
        toInt.setImplicit(false);
        Assertions.assertFalse(convert(toInt).isSetCast_decimal_check_precision());

        // A complex type without a DECIMAL in it has no precision to check
        SlotRef strings = new SlotRef(new SlotDescriptor(new SlotId(3), "s", new ArrayType(VarcharType.VARCHAR), true));
        CastExpr toIntArray = new CastExpr(new ArrayType(IntegerType.INT), strings);
        toIntArray.setImplicit(false);
        Assertions.assertFalse(convert(toIntArray).isSetCast_decimal_check_precision());

        // A DECIMAL nested deeper is checked
        SlotRef map = new SlotRef(new SlotDescriptor(new SlotId(4), "m",
                new MapType(VarcharType.VARCHAR, new ArrayType(VarcharType.VARCHAR)), true));
        CastExpr toDecimalMap = new CastExpr(new MapType(VarcharType.VARCHAR, new ArrayType(decimal52)), map);
        toDecimalMap.setImplicit(false);
        Assertions.assertTrue(convert(toDecimalMap).isCast_decimal_check_precision());
    }

    @Test
    public void testLoadSlotConversionPreservesAssignmentSemantics() throws Exception {
        SlotRef source = new SlotRef(new SlotDescriptor(new SlotId(0), "n", IntegerType.BIGINT, true));
        // ScanNode.castToSlot uses the same helper for file and stream load destination columns.
        Expr cast = ExprCastFunction.castTo(source, new CharType(10));
        Assertions.assertTrue(((CastExpr) cast).isImplicit());
        Assertions.assertFalse(convert(cast).isSetCast_char_truncate());
    }

    @Test
    public void testDateTruncMonotonicity() {
        for (Type type : List.of(DateType.DATE, DateType.DATETIME)) {
            List<String> units = type.isDate()
                    ? List.of("day", "week", "month", "quarter", "year")
                    : List.of("second", "minute", "hour", "day", "week", "month", "quarter", "year");
            for (boolean nullable : List.of(false, true)) {
                SlotRef slot = new SlotRef(new SlotDescriptor(new SlotId(0), "ts", type, nullable));
                for (String unit : units) {
                    FunctionCallExpr trunc = new FunctionCallExpr(FunctionSet.DATE_TRUNC,
                            List.of(new StringLiteral(unit), slot));
                    trunc.setFn(ScalarFunction.createBuiltinOperator(FunctionSet.DATE_TRUNC,
                            Lists.newArrayList(VarcharType.VARCHAR, type), type));
                    trunc.setType(type);
                    trunc.setOriginType(type);

                    // The BE uses this flag for expression zone-map predicates. Equality is
                    // handled by splitting it into >= and <= when both children are monotonic.
                    Assertions.assertTrue(convert(trunc).isIs_monotonic(), type + ": " + unit);
                    DateLiteral bound = type.isDate() ? new DateLiteral(2024, 1, 1)
                            : new DateLiteral(2024, 1, 1, 0, 0, 0, 0);
                    for (BinaryType op : List.of(BinaryType.EQ, BinaryType.LT, BinaryType.LE,
                            BinaryType.GT, BinaryType.GE)) {
                        BinaryPredicate predicate = ExprCaseFactory.withType(
                                new BinaryPredicate(op, trunc, bound), BooleanType.BOOLEAN);
                        TExpr thrift = ExprToThrift.treeToThrift(predicate);
                        Assertions.assertEquals(op.isMonotonic(), thrift.getNodes().get(0).isIs_monotonic());
                        Assertions.assertTrue(thrift.getNodes().get(1).isIs_monotonic());
                    }

                    // A non-monotonic timestamp expression must still prevent pruning.
                    DateLiteral future = type.isDate() ? new DateLiteral(2025, 1, 1)
                            : new DateLiteral(2025, 1, 1, 0, 0, 0, 0);
                    BinaryPredicate condition = ExprCaseFactory.withType(
                            new BinaryPredicate(BinaryType.LT, slot, bound), BooleanType.BOOLEAN);
                    CaseExpr timestamp = new CaseExpr(null, List.of(new CaseWhenClause(condition, future)), slot);
                    timestamp.setType(type);
                    timestamp.setOriginType(type);
                    trunc.setChild(1, timestamp);
                    Assertions.assertFalse(convert(trunc).isIs_monotonic());
                }
            }
        }
    }

    @Test
    public void testExprToThriftCoverage() {
        for (ExprCase exprCase : ExprCaseFactory.ALL_CASES) {
            if (exprCase.expectedException != null) {
                Assertions.assertThrows(exprCase.expectedException,
                        () -> convert(exprCase.factory.get()),
                        () -> "Expected exception for " + exprCase.name);
                continue;
            }

            TExprNode node = Assertions.assertDoesNotThrow(
                    () -> convert(exprCase.factory.get()),
                    () -> "Conversion failed for " + exprCase.name);

            if (exprCase.expectedNodeType != null) {
                Assertions.assertEquals(exprCase.expectedNodeType, node.getNode_type(),
                        () -> "Unexpected node type for " + exprCase.name);
            }

            if (exprCase.afterCheck != null) {
                exprCase.afterCheck.accept(node);
            }
        }
    }

    private static TExprNode convert(Expr expr) {
        TExpr thrift = ExprToThrift.treeToThrift(expr);
        Assertions.assertFalse(thrift.getNodes().isEmpty(), "No nodes produced");
        return thrift.getNodes().get(0);
    }

    private record ExprCase(String name,
                            Supplier<Expr> factory,
                            TExprNodeType expectedNodeType,
                            Class<? extends Throwable> expectedException,
                            java.util.function.Consumer<TExprNode> afterCheck) {
    }

    private static final class ExprCaseFactory {
        private static final List<ExprCase> ALL_CASES = buildCases();

        private static List<ExprCase> buildCases() {
            List<ExprCase> cases = new ArrayList<>();

            // Literals
            cases.add(nodeCase("IntLiteral", () -> withType(new IntLiteral(7), IntegerType.INT), TExprNodeType.INT_LITERAL));
            cases.add(nodeCase("FloatLiteral", ExprCaseFactory::buildFloatLiteral,
                    TExprNodeType.FLOAT_LITERAL));
            cases.add(nodeCase("DecimalLiteral", ExprCaseFactory::buildDecimalLiteral,
                    TExprNodeType.DECIMAL_LITERAL));
            cases.add(nodeCase("StringLiteral", () -> withType(new StringLiteral("starrocks"),
                    TypeFactory.createVarcharType(16)), TExprNodeType.STRING_LITERAL));
            cases.add(nodeCase("BoolLiteral", () -> withType(new BoolLiteral(true), BooleanType.BOOLEAN),
                    TExprNodeType.BOOL_LITERAL));
            cases.add(nodeCase("VarBinaryLiteral", () -> withType(new VarBinaryLiteral(new byte[] {1, 2}),
                    VarbinaryType.VARBINARY), TExprNodeType.BINARY_LITERAL));
            cases.add(nodeCase("DateLiteral", ExprCaseFactory::buildDateLiteral, TExprNodeType.DATE_LITERAL));
            cases.add(nodeCase("NullLiteral", () -> NullLiteral.create(IntegerType.INT), TExprNodeType.NULL_LITERAL));
            cases.add(nodeCase("LargeIntLiteral", ExprCaseFactory::buildLargeIntLiteral,
                    TExprNodeType.LARGE_INT_LITERAL));
            cases.add(nodeCase("MaxLiteral", ExprCaseFactory::buildMaxLiteral, null,
                    node -> Assertions.assertFalse(node.isSetNode_type())));

            // Collection & JSON related
            cases.add(nodeCase("ArrayExpr", ExprCaseFactory::buildArrayExpr, TExprNodeType.ARRAY_EXPR));
            cases.add(nodeCase("CollectionElementArray", ExprCaseFactory::buildArrayElementExpr,
                    TExprNodeType.ARRAY_ELEMENT_EXPR));
            cases.add(nodeCase("CollectionElementMap", ExprCaseFactory::buildMapElementExpr,
                    TExprNodeType.MAP_ELEMENT_EXPR));
            cases.add(nodeCase("ArraySliceExpr", ExprCaseFactory::buildArraySliceExpr,
                    TExprNodeType.ARRAY_SLICE_EXPR));
            cases.add(nodeCase("MapExpr", ExprCaseFactory::buildMapExpr, TExprNodeType.MAP_EXPR));
            cases.add(nodeCase("SubfieldExpr", ExprCaseFactory::buildSubfieldExpr, TExprNodeType.SUBFIELD_EXPR));
            cases.add(nodeCase("CloneExpr", ExprCaseFactory::buildCloneExpr, TExprNodeType.CLONE_EXPR));
            cases.add(nodeCase("DictMappingExpr", ExprCaseFactory::buildDictMappingExpr, TExprNodeType.DICT_EXPR));

            // Functions and operators
            cases.add(nodeCase("ArithmeticExpr", ExprCaseFactory::buildArithmeticExpr,
                    TExprNodeType.ARITHMETIC_EXPR));
            cases.add(nodeCase("CaseExpr", ExprCaseFactory::buildCaseExpr, TExprNodeType.CASE_EXPR));
            cases.add(nodeCase("FunctionCall", ExprCaseFactory::buildScalarFunctionCall,
                    TExprNodeType.FUNCTION_CALL));
            cases.add(nodeCase("AggregateFunctionCall", ExprCaseFactory::buildAggregateFunctionCall,
                    TExprNodeType.AGG_EXPR));
            cases.add(nodeCase("AnalyticExpr", ExprCaseFactory::buildAnalyticExpr, null, node -> {
                // AnalyticExpr historically leaves node type unset
                Assertions.assertFalse(node.isSetNode_type());
            }));
            cases.add(nodeCase("InformationFunction", ExprCaseFactory::buildInformationFunction,
                    TExprNodeType.INFO_FUNC, node -> Assertions.assertEquals(new TInfoFunc(11, "cluster"),
                            node.getInfo_func())));
            cases.add(nodeCase("TimestampArithmeticExpr", ExprCaseFactory::buildTimestampArithmeticExpr,
                    TExprNodeType.COMPUTE_FUNCTION_CALL));
            cases.add(nodeCase("LambdaFunctionExpr", ExprCaseFactory::buildLambdaFunctionExpr,
                    TExprNodeType.LAMBDA_FUNCTION_EXPR, node -> Assertions.assertEquals(1, node.getOutput_column())));

            // Predicates
            cases.add(nodeCase("BinaryPredicate", ExprCaseFactory::buildBinaryPredicate, TExprNodeType.BINARY_PRED));
            cases.add(nodeCase("CompoundPredicate", ExprCaseFactory::buildCompoundPredicate,
                    TExprNodeType.COMPOUND_PRED));
            cases.add(nodeCase("InPredicate", ExprCaseFactory::buildInPredicate, TExprNodeType.IN_PRED,
                    node -> Assertions.assertEquals(new TInPredicate(false), node.getIn_predicate())));
            cases.add(nodeCase("LikePredicate", ExprCaseFactory::buildLikePredicate, TExprNodeType.FUNCTION_CALL));
            cases.add(nodeCase("MatchExpr", ExprCaseFactory::buildMatchExpr, TExprNodeType.MATCH_EXPR));
            cases.add(nodeCase("IsNullPredicate", ExprCaseFactory::buildIsNullPredicate, TExprNodeType.FUNCTION_CALL));

            // Exception expected predicates
            cases.add(exceptionCase("BetweenPredicate", ExprCaseFactory::buildBetweenPredicate,
                    IllegalStateException.class));
            cases.add(exceptionCase("ExistsPredicate", ExprCaseFactory::buildExistsPredicate,
                    IllegalStateException.class));
            cases.add(exceptionCase("LargeInPredicate", ExprCaseFactory::buildLargeInPredicate,
                    UnsupportedOperationException.class));

            // Dictionary functions
            cases.add(nodeCase("DictionaryGetExpr", ExprCaseFactory::buildDictionaryGetExpr,
                    TExprNodeType.DICTIONARY_GET_EXPR));
            cases.add(nodeCase("DictQueryExpr", ExprCaseFactory::buildDictQueryExpr, TExprNodeType.DICT_QUERY_EXPR));

            // References
            cases.add(nodeCase("SlotRef", ExprCaseFactory::buildSlotRef, TExprNodeType.SLOT_REF,
                    node -> Assertions.assertEquals(0, node.getOutput_column())));
            cases.add(nodeCase("PlaceHolderExpr", ExprCaseFactory::buildPlaceHolderExpr,
                    TExprNodeType.PLACEHOLDER_EXPR));
            cases.add(exceptionCase("FieldReference", ExprCaseFactory::buildFieldReference,
                    StarRocksPlannerException.class));
            cases.add(exceptionCase("LambdaArgument", ExprCaseFactory::buildLambdaArgument,
                    StarRocksPlannerException.class));
            cases.add(exceptionCase("ArrowExpr", ExprCaseFactory::buildArrowExpr,
                    StarRocksPlannerException.class));
            // A subquery has to be rewritten into a join/apply by the optimizer. Serializing one used to
            // produce a TExprNode without a node_type, which the BE rejects with an unhelpful thrift error.
            cases.add(exceptionCase("Subquery", ExprCaseFactory::buildSubquery,
                    StarRocksPlannerException.class));

            // Miscellaneous
            cases.add(nodeCase("DefaultValueExpr", ExprCaseFactory::buildDefaultValueExpr, null,
                    node -> Assertions.assertFalse(node.isSetNode_type())));
            cases.add(exceptionCase("IntervalLiteral", ExprCaseFactory::buildIntervalLiteral,
                    StarRocksPlannerException.class));

            return cases;
        }

        private static ExprCase nodeCase(String name, Supplier<Expr> factory, TExprNodeType nodeType) {
            return nodeCase(name, factory, nodeType, null);
        }

        private static ExprCase nodeCase(String name, Supplier<Expr> factory, TExprNodeType nodeType,
                                         java.util.function.Consumer<TExprNode> afterCheck) {
            return new ExprCase(name, factory, nodeType, null, afterCheck);
        }

        private static ExprCase exceptionCase(String name, Supplier<Expr> factory,
                                              Class<? extends Throwable> expectedException) {
            return new ExprCase(name, factory, null, expectedException, null);
        }

        private static Expr buildFloatLiteral() {
            try {
                FloatLiteral literal = new FloatLiteral(3.14);
                literal.setType(FloatType.DOUBLE);
                literal.setOriginType(FloatType.DOUBLE);
                return literal;
            } catch (ParsingException e) {
                throw new RuntimeException(e);
            }
        }

        private static Expr buildDecimalLiteral() {
            try {
                DecimalLiteral literal = new DecimalLiteral("1.23");
                ScalarType type = TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL128, 6, 2);
                literal.setType(type);
                literal.setOriginType(type);
                return literal;
            } catch (ParsingException e) {
                throw new RuntimeException(e);
            }
        }

        private static Expr buildDateLiteral() {
            try {
                DateLiteral literal = new DateLiteral(DateUtils.parseStrictDateTime("2024-01-02"), DateType.DATE);
                literal.setOriginType(DateType.DATE);
                return literal;
            } catch (ParsingException e) {
                throw new RuntimeException(e);
            }
        }

        private static Expr buildLargeIntLiteral() {
            LargeIntLiteral literal = LargeIntLiteral.createMaxValue();
            literal.setOriginType(IntegerType.LARGEINT);
            return literal;
        }

        private static Expr buildMaxLiteral() {
            MaxLiteral max = MaxLiteral.MAX_VALUE;
            max.setType(IntegerType.INT);
            max.setOriginType(IntegerType.INT);
            return max;
        }

        private static Expr buildArrayExpr() {
            ArrayExpr arrayExpr = new ArrayExpr(new ArrayType(IntegerType.INT),
                    Lists.newArrayList(new IntLiteral(1), new IntLiteral(2)));
            arrayExpr.setOriginType(arrayExpr.getType());
            return arrayExpr;
        }

        private static Expr buildArrayElementExpr() {
            ArrayExpr arrayExpr = (ArrayExpr) buildArrayExpr();
            CollectionElementExpr expr =
                    new CollectionElementExpr(IntegerType.INT, arrayExpr, new IntLiteral(0), false);
            expr.setOriginType(IntegerType.INT);
            return expr;
        }

        private static Expr buildMapExpr() {
            List<Expr> children = List.of(
                    withType(new StringLiteral("k"), TypeFactory.createVarcharType(8)),
                    withType(new IntLiteral(1), IntegerType.INT),
                    withType(new StringLiteral("k2"), TypeFactory.createVarcharType(8)),
                    withType(new IntLiteral(2), IntegerType.INT));
            MapExpr mapExpr = new MapExpr(new MapType(TypeFactory.createVarcharType(8), IntegerType.INT), children);
            mapExpr.setOriginType(mapExpr.getType());
            return mapExpr;
        }

        private static Expr buildMapElementExpr() {
            MapExpr mapExpr = (MapExpr) buildMapExpr();
            CollectionElementExpr expr =
                    new CollectionElementExpr(IntegerType.INT, mapExpr, withType(new StringLiteral("k"),
                            TypeFactory.createVarcharType(8)), true);
            expr.setOriginType(IntegerType.INT);
            return expr;
        }

        private static Expr buildArraySliceExpr() {
            ArrayExpr arrayExpr = (ArrayExpr) buildArrayExpr();
            ArraySliceExpr sliceExpr =
                    new ArraySliceExpr(arrayExpr, new IntLiteral(0), new IntLiteral(1));
            sliceExpr.setType(arrayExpr.getType());
            sliceExpr.setOriginType(arrayExpr.getType());
            return sliceExpr;
        }

        private static Expr buildSubfieldExpr() {
            SlotRef structRef = buildSlotRef();
            SubfieldExpr expr = new SubfieldExpr(structRef, List.of("f1", "f2"));
            expr.setType(IntegerType.INT);
            expr.setOriginType(IntegerType.INT);
            return expr;
        }

        private static Expr buildCloneExpr() {
            CloneExpr expr = new CloneExpr(new IntLiteral(5));
            expr.setType(IntegerType.INT);
            expr.setOriginType(IntegerType.INT);
            return expr;
        }

        private static Expr buildDictMappingExpr() {
            DictMappingExpr expr = new DictMappingExpr(buildSlotRef(), withType(new StringLiteral("expr"),
                    TypeFactory.createVarcharType(16)));
            expr.setType(TypeFactory.createVarcharType(16));
            expr.setOriginType(expr.getType());
            return expr;
        }

        private static Expr buildArithmeticExpr() {
            ArithmeticExpr expr = new ArithmeticExpr(ArithmeticExpr.Operator.ADD,
                    new IntLiteral(1), new IntLiteral(2));
            expr.setType(IntegerType.INT);
            expr.setOriginType(IntegerType.INT);
            return expr;
        }

        private static Expr buildCaseExpr() {
            CaseExpr expr = new CaseExpr(new IntLiteral(1),
                    List.of(new CaseWhenClause(new IntLiteral(1), new StringLiteral("x"))),
                    new StringLiteral("y"));
            expr.setType(TypeFactory.createVarcharType(8));
            expr.setOriginType(expr.getType());
            return expr;
        }

        private static Expr buildScalarFunctionCall() {
            FunctionCallExpr call = new FunctionCallExpr("abs", List.of(new IntLiteral(-3)));
            ScalarFunction fn = ScalarFunction.createBuiltinOperator("abs",
                    Lists.newArrayList(IntegerType.INT), IntegerType.INT);
            call.setFn(fn);
            call.setType(IntegerType.INT);
            call.setOriginType(IntegerType.INT);
            return call;
        }

        private static Expr buildAggregateFunctionCall() {
            FunctionCallExpr call = new FunctionCallExpr("sum", List.of(new IntLiteral(3)));
            AggregateFunction fn = AggregateFunction.createBuiltin("sum", List.of(IntegerType.INT),
                    IntegerType.INT, IntegerType.INT, false, false, false, false);
            call.setFn(fn);
            call.setType(IntegerType.INT);
            call.setOriginType(IntegerType.INT);
            return call;
        }

        private static Expr buildAnalyticExpr() {
            FunctionCallExpr call = new FunctionCallExpr("row_number", Collections.emptyList());
            AggregateFunction fn = AggregateFunction.createBuiltin("row_number", Collections.emptyList(),
                    IntegerType.BIGINT, IntegerType.BIGINT, false, false, true, true);
            call.setFn(fn);
            call.setType(IntegerType.BIGINT);
            call.setOriginType(IntegerType.BIGINT);
            call.setIsAnalyticFnCall(true);
            AnalyticExpr analyticExpr = new AnalyticExpr(call, List.of(new IntLiteral(1)),
                    Collections.emptyList(), null, null);
            analyticExpr.setType(IntegerType.BIGINT);
            analyticExpr.setOriginType(IntegerType.BIGINT);
            return analyticExpr;
        }

        private static Expr buildInformationFunction() {
            InformationFunction infoFunction = new InformationFunction("CURRENT_CATALOG", "cluster", 11);
            infoFunction.setType(TypeFactory.createVarcharType(16));
            infoFunction.setOriginType(infoFunction.getType());
            return infoFunction;
        }

        private static Expr buildTimestampArithmeticExpr() {
            try {
                DateLiteral dateLiteral = new DateLiteral(DateUtils.parseStrictDateTime("2024-01-01"), DateType.DATE);
                TimestampArithmeticExpr expr =
                        new TimestampArithmeticExpr(ArithmeticExpr.Operator.ADD, dateLiteral,
                                new IntLiteral(1), "DAY", false);
                expr.setType(DateType.DATE);
                expr.setOriginType(DateType.DATE);
                return expr;
            } catch (ParsingException e) {
                throw new RuntimeException(e);
            }
        }

        private static Expr buildLambdaFunctionExpr() {
            SlotRef argSlot = buildSlotRef();
            List<Expr> children = new ArrayList<>(List.of(new IntLiteral(1), argSlot));
            Map<SlotRef, Expr> commonSubOperatorMap = Map.of(argSlot, new IntLiteral(2));
            children.addAll(commonSubOperatorMap.keySet());
            children.addAll(commonSubOperatorMap.values());
            LambdaFunctionExpr lambda = new LambdaFunctionExpr(children, commonSubOperatorMap.size());
            lambda.setType(IntegerType.INT);
            lambda.setOriginType(IntegerType.INT);
            return lambda;
        }

        private static Expr buildBinaryPredicate() {
            BinaryPredicate predicate =
                    new BinaryPredicate(BinaryType.EQ, new IntLiteral(1), new IntLiteral(1));
            predicate.setType(BooleanType.BOOLEAN);
            predicate.setOriginType(BooleanType.BOOLEAN);
            return predicate;
        }

        private static Expr buildCompoundPredicate() {
            CompoundPredicate predicate =
                    new CompoundPredicate(CompoundPredicate.Operator.AND, new BoolLiteral(true),
                            new BoolLiteral(false));
            predicate.setType(BooleanType.BOOLEAN);
            predicate.setOriginType(BooleanType.BOOLEAN);
            return predicate;
        }

        private static Expr buildInPredicate() {
            InPredicate predicate =
                    new InPredicate(new IntLiteral(1), Lists.newArrayList(new IntLiteral(2), new IntLiteral(3)), false);
            predicate.setType(BooleanType.BOOLEAN);
            predicate.setOriginType(BooleanType.BOOLEAN);
            return predicate;
        }

        private static Expr buildLikePredicate() {
            LikePredicate predicate =
                    new LikePredicate(LikePredicate.Operator.LIKE, new StringLiteral("abc"),
                            new StringLiteral("a%"));
            predicate.setType(BooleanType.BOOLEAN);
            predicate.setOriginType(BooleanType.BOOLEAN);
            return predicate;
        }

        private static Expr buildMatchExpr() {
            MatchExpr expr = new MatchExpr(new StringLiteral("field"), new StringLiteral("value"));
            expr.setType(BooleanType.BOOLEAN);
            expr.setOriginType(BooleanType.BOOLEAN);
            return expr;
        }

        private static Expr buildIsNullPredicate() {
            IsNullPredicate predicate = new IsNullPredicate(new IntLiteral(1), false);
            predicate.setType(BooleanType.BOOLEAN);
            predicate.setOriginType(BooleanType.BOOLEAN);
            return predicate;
        }

        private static Expr buildBetweenPredicate() {
            BetweenPredicate predicate =
                    new BetweenPredicate(new IntLiteral(1), new IntLiteral(0), new IntLiteral(2), false);
            predicate.setType(BooleanType.BOOLEAN);
            predicate.setOriginType(BooleanType.BOOLEAN);
            return predicate;
        }

        private static Expr buildExistsPredicate() {
            ExistsPredicate predicate = new ExistsPredicate(buildSubquery(), false);
            predicate.setType(BooleanType.BOOLEAN);
            predicate.setOriginType(BooleanType.BOOLEAN);
            return predicate;
        }

        private static Expr buildLargeInPredicate() {
            LargeInPredicate predicate = new LargeInPredicate(new IntLiteral(1), "(1,2,3)",
                    List.of(1, 2, 3), 3, false, List.of(new IntLiteral(1)), NodePosition.ZERO);
            predicate.setType(BooleanType.BOOLEAN);
            predicate.setOriginType(BooleanType.BOOLEAN);
            return predicate;
        }

        private static Expr buildDictionaryGetExpr() {
            DictionaryGetExpr expr = new DictionaryGetExpr(List.of(new IntLiteral(1)));
            expr.setDictionaryId(99L);
            expr.setDictionaryTxnId(100L);
            expr.setKeySize(10);
            expr.setNullIfNotExist(true);
            expr.setType(IntegerType.INT);
            expr.setOriginType(IntegerType.INT);
            return expr;
        }

        private static Expr buildDictQueryExpr() {
            DictQueryExpr expr = new DictQueryExpr(List.of(new StringLiteral("dict")));
            expr.setDictQueryExpr(new com.starrocks.thrift.TDictQueryExpr());
            expr.setType(IntegerType.INT);
            expr.setOriginType(IntegerType.INT);
            return expr;
        }

        private static SlotRef buildSlotRef() {
            SlotDescriptor descriptor = new SlotDescriptor(new SlotId(3), "col", IntegerType.INT, true);
            SlotRef slotRef = new SlotRef(descriptor);
            slotRef.setType(IntegerType.INT);
            slotRef.setOriginType(IntegerType.INT);
            return slotRef;
        }

        private static Expr buildPlaceHolderExpr() {
            PlaceHolderExpr expr = new PlaceHolderExpr(5, true, IntegerType.INT);
            expr.setOriginType(IntegerType.INT);
            return expr;
        }

        private static Expr buildFieldReference() {
            FieldReference ref = new FieldReference(1, new TableName("db", "tbl").toString());
            ref.setType(IntegerType.INT);
            ref.setOriginType(IntegerType.INT);
            return ref;
        }

        private static Expr buildLambdaArgument() {
            LambdaArgument arg = new LambdaArgument("arg");
            arg.setType(IntegerType.INT);
            arg.setOriginType(IntegerType.INT);
            return arg;
        }

        private static Expr buildArrowExpr() {
            ArrowExpr arrowExpr = new ArrowExpr(new StringLiteral("k"), new StringLiteral("v"));
            ScalarType varchar = TypeFactory.createVarcharType(8);
            arrowExpr.setType(varchar);
            arrowExpr.setOriginType(varchar);
            return arrowExpr;
        }

        private static Subquery buildSubquery() {
            DummyRelation relation = new DummyRelation();
            QueryStatement statement = new QueryStatement(relation);
            Subquery subquery = new Subquery(statement);
            subquery.setType(IntegerType.INT);
            subquery.setOriginType(IntegerType.INT);
            return subquery;
        }

        private static Expr buildDefaultValueExpr() {
            DefaultValueExpr expr = new DefaultValueExpr(NodePosition.ZERO);
            expr.setType(IntegerType.INT);
            expr.setOriginType(IntegerType.INT);
            return expr;
        }

        private static Expr buildIntervalLiteral() {
            IntervalLiteral intervalLiteral = new IntervalLiteral(new IntLiteral(1), new UnitIdentifier("DAY"));
            intervalLiteral.setType(IntegerType.INT);
            intervalLiteral.setOriginType(IntegerType.INT);
            return intervalLiteral;
        }

        private static <T extends Expr> T withType(T expr, Type type) {
            expr.setType(type);
            expr.setOriginType(type);
            return expr;
        }
    }

    private static final class DummyRelation extends QueryRelation {
        DummyRelation() {
            super(NodePosition.ZERO);
        }

        @Override
        public List<Expr> getOutputExpression() {
            return List.of(new IntLiteral(1));
        }
    }
}
