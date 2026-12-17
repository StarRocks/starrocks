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

package com.starrocks.catalog;

import com.google.common.collect.Lists;
import com.google.gson.annotations.SerializedName;
import com.starrocks.persist.gson.GsonPostProcessable;
import com.starrocks.persist.gson.GsonPreProcessable;
import com.starrocks.persist.proto.DefaultExprPB;
import com.starrocks.qe.SqlModeHelper;
import com.starrocks.sql.ast.expression.ArrayExpr;
import com.starrocks.sql.ast.expression.CastExpr;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.ExprToSql;
import com.starrocks.sql.ast.expression.ExprUtils;
import com.starrocks.sql.ast.expression.FunctionCallExpr;
import com.starrocks.sql.ast.expression.FunctionParams;
import com.starrocks.sql.ast.expression.IntLiteral;
import com.starrocks.sql.ast.expression.MapExpr;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.type.IntegerType;
import com.starrocks.type.Type;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class DefaultExpr implements GsonPreProcessable, GsonPostProcessable {
    private static final Logger LOG = LogManager.getLogger(DefaultExpr.class);

    // Captures the fractional-second scale from a time-function default, e.g. "now(3)" -> 3.
    private static final Pattern TIME_FUNCTION_SCALE_PATTERN = Pattern.compile("\\(\\s*(\\d+)\\s*\\)");

    @SerializedName("expr")
    private String expr;

    // StarRocks Gson skips fields without @SerializedName (see HiddenAnnotationExclusionStrategy).
    // Without persistence this flag flipped to false after FE restart / edit-log replay, which lost
    // the distinction between the bare now() / current_timestamp() form and the precision-bearing
    // now(N) form when rendering the default back to SQL (toSql / SHOW CREATE TABLE).
    @SerializedName("hasArguments")
    private boolean hasArguments;

    @SerializedName("serializedExpr")
    private String serializedExpr;

    private Expr exprObject;

    private DefaultExpr() {
    }

    public DefaultExpr(String expr, boolean hasArguments) {
        this.expr = expr;
        this.hasArguments = hasArguments;
        this.exprObject = null;
        this.serializedExpr = null;
    }

    public DefaultExpr(Expr exprObject) {
        this.expr = null;
        this.hasArguments = false;
        this.exprObject = exprObject;
    }

    public String getExpr() {
        return expr;
    }

    public void setExpr(String expr) {
        this.expr = expr;
    }

    public boolean hasArgs() {
        return hasArguments;
    }

    public boolean hasExprObject() {
        return exprObject != null || serializedExpr != null;
    }

    public Expr getExprObject() {
        return exprObject;
    }

    public void setExprObject(Expr exprObject) {
        this.exprObject = exprObject;
    }

    @Override
    public void gsonPreProcess() throws IOException {
        if (exprObject != null) {
            serializedExpr = ExprToSql.toSql(exprObject);
        }
    }

    @Override
    public void gsonPostProcess() throws IOException {
        restoreExprObject();
        // Backfill hasArguments for columns persisted before the @SerializedName annotation existed:
        // the field deserialized to the primitive default false. The argument list is observable from
        // the expr string itself - a valid time-function default with a non-empty paren means args.
        if (!hasArguments && isTimeFunctionWithArguments(expr)) {
            hasArguments = true;
        }
    }

    // Whether expr is a valid time function default with an argument, such as now(6). The parser marks the arguments
    // only of the CURRENT_TIMESTAMP(n) syntax, so a default written as an expression, such as now(6) or
    // (current_timestamp(6)), has them in its text only until gsonPostProcess reads them back.
    public static boolean isTimeFunctionWithArguments(String expr) {
        if (expr == null) {
            return false;
        }
        String trimmed = expr.trim();
        return isValidDefaultTimeFunction(trimmed) && !trimmed.endsWith("()");
    }

    /** Re-parses the persisted SQL into the expression object. Shared by the GSON hook and {@link #fromProto}. */
    private void restoreExprObject() {
        if (serializedExpr != null && !serializedExpr.isEmpty()) {
            try {
                exprObject = SqlParser.parseSqlToExpr(serializedExpr, SqlModeHelper.MODE_DEFAULT);
            } catch (Exception e) {
                LOG.warn("Failed to restore expr object from SQL: {}", serializedExpr, e);
            }
        }
    }

    public DefaultExprPB toProto() {
        DefaultExprPB.Builder builder = DefaultExprPB.newBuilder().setHasArguments(hasArguments);
        if (expr != null) {
            builder.setExpr(expr);
        }
        // Same rule as gsonPreProcess: the live expression object wins over the SQL it was loaded from.
        String sql = exprObject != null ? ExprToSql.toSql(exprObject) : serializedExpr;
        if (sql != null) {
            builder.setSerializedExpr(sql);
        }
        return builder.build();
    }

    public static DefaultExpr fromProto(DefaultExprPB pb) {
        DefaultExpr defaultExpr = new DefaultExpr();
        if (pb.hasExpr()) {
            defaultExpr.expr = pb.getExpr();
        }
        if (pb.hasHasArguments()) {
            defaultExpr.hasArguments = pb.getHasArguments();
        }
        if (pb.hasSerializedExpr()) {
            defaultExpr.serializedExpr = pb.getSerializedExpr();
        }
        defaultExpr.restoreExprObject();
        return defaultExpr;
    }

    public static boolean isValidDefaultFunction(String expr) {
        String[] defaultfunctions = {
                "current_timestamp\\([0-6]?\\)",
                "now\\([0-6]?\\)",
                "uuid\\(\\)",
                "uuid_numeric\\(\\)"
        };

        String combinedPattern = String.format("^(%s)$", String.join("|", defaultfunctions));
        Pattern pattern = Pattern.compile(combinedPattern, Pattern.CASE_INSENSITIVE);

        Matcher matcher = pattern.matcher(expr.trim());
        return matcher.matches();
    }

    public static boolean isValidDefaultTimeFunction(String expr) {
        String[] defaultfunctions = {
                "current_timestamp\\([0-6]?\\)",
                "now\\([0-6]?\\)"
        };

        String combinedPattern = String.format("^(%s)$", String.join("|", defaultfunctions));
        Pattern pattern = Pattern.compile(combinedPattern, Pattern.CASE_INSENSITIVE);

        Matcher matcher = pattern.matcher(expr.trim());
        return matcher.matches();
    }

    // A stable time-function default: now() / now(N) / current_timestamp() / current_timestamp(N).
    // These are constant within a statement, so they materialize to a single value at a given time
    // (with fractional-second scale N). They are NOT volatile - unlike uuid(), every row of one
    // statement sees the same value. Classification is by function identity, not by whether the
    // precision argument is present.
    public boolean isTimeFunction() {
        return !hasExprObject() && expr != null && isValidDefaultTimeFunction(expr);
    }

    // Fractional-second scale of a time-function default (e.g. now(3) -> 3); 0 for the bare
    // now() / current_timestamp() form. Read straight from the canonical expr string so it never
    // depends on the historically-fragile hasArguments flag.
    public int getTimeFunctionScale() {
        if (!isTimeFunction()) {
            return 0;
        }
        Matcher matcher = TIME_FUNCTION_SCALE_PATTERN.matcher(expr);
        return matcher.find() ? Integer.parseInt(matcher.group(1)) : 0;
    }

    public Expr obtainExpr() {
        if (exprObject != null) {
            return exprObject;
        }

        // Legacy: handle simple function expressions like now()
        if (expr != null && isValidDefaultFunction(expr)) {
            String functionName = expr.replaceAll("\\(.*\\)", "");

            Pattern pattern = Pattern.compile("\\(([^)]+)\\)");
            Matcher matcher = pattern.matcher(expr);
            String parameter = null;

            if (matcher.find()) {
                parameter = matcher.group(1);
            }
            List<Expr> exprs = Lists.newArrayList();
            Type[] argumentTypes = new Type[] {};
            if (parameter != null) {
                exprs.add(new IntLiteral(Long.parseLong(parameter), IntegerType.INT));
                argumentTypes = exprs.stream().map(Expr::getType).toArray(Type[]::new);
            }
            FunctionCallExpr functionCallExpr =
                    new FunctionCallExpr(functionName, new FunctionParams(false, exprs));
            Function fn = ExprUtils.getBuiltinFunction(functionName, argumentTypes, Function.CompareMode.IS_IDENTICAL);
            functionCallExpr.setFn(fn);
            functionCallExpr.setType(fn.getReturnType());
            return functionCallExpr;
        }
        return null;
    }

    private static Expr removeAllCastExprs(Expr expr) {
        if (expr instanceof CastExpr) {
            Expr unwrapped = expr.getChild(0);
            return removeAllCastExprs(unwrapped);
        }

        if (expr instanceof MapExpr mapExpr) {
            boolean anyChanged = false;
            List<Expr> newChildren = new ArrayList<>();
            for (Expr child : mapExpr.getChildren()) {
                Expr newChild = removeAllCastExprs(child);
                newChildren.add(newChild);
                if (newChild != child) {
                    anyChanged = true;
                }
            }
            if (!anyChanged) {
                return mapExpr;
            }
            return new MapExpr(mapExpr.getType(), newChildren, mapExpr.getPos());
        }

        if (expr instanceof ArrayExpr arrayExpr) {
            boolean anyChanged = false;
            List<Expr> newChildren = new ArrayList<>();
            for (Expr child : arrayExpr.getChildren()) {
                Expr newChild = removeAllCastExprs(child);
                newChildren.add(newChild);
                if (newChild != child) {
                    anyChanged = true;
                }
            }
            if (!anyChanged) {
                return arrayExpr;
            }
            return new ArrayExpr(arrayExpr.getType(), newChildren, arrayExpr.getPos());
        }

        if (expr instanceof FunctionCallExpr funcExpr) {
            String funcName = funcExpr.getFunctionName();
            if ("row".equalsIgnoreCase(funcName)) {
                boolean anyChanged = false;
                List<Expr> newChildren = new ArrayList<>();
                for (Expr child : funcExpr.getChildren()) {
                    Expr newChild = removeAllCastExprs(child);
                    newChildren.add(newChild);
                    if (newChild != child) {
                        anyChanged = true;
                    }
                }
                if (!anyChanged) {
                    return funcExpr;
                }
                FunctionCallExpr newFuncExpr = new FunctionCallExpr(funcName, newChildren);
                newFuncExpr.setType(funcExpr.getType());
                newFuncExpr.setFn(funcExpr.getFn());
                return newFuncExpr;
            }
        }

        return expr;
    }

    public String toSql() {
        if (exprObject != null) {
            Expr exprWithoutCast = removeAllCastExprs(exprObject);
            return ExprToSql.toSql(exprWithoutCast);
        }
        if (serializedExpr != null) {
            return serializedExpr;
        }
        return expr;
    }
}