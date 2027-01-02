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

package com.starrocks.sql.parser;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.catalog.TableName;
import com.starrocks.sql.ast.OrderByElement;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.SelectList;
import com.starrocks.sql.ast.SelectListItem;
import com.starrocks.sql.ast.SelectRelation;
import com.starrocks.sql.ast.SubqueryRelation;
import com.starrocks.sql.ast.VectorSearchRelation;
import com.starrocks.sql.ast.expression.ArrayExpr;
import com.starrocks.sql.ast.expression.BoolLiteral;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.FunctionCallExpr;
import com.starrocks.sql.ast.expression.IntLiteral;
import com.starrocks.sql.ast.expression.LimitElement;
import com.starrocks.sql.ast.expression.LiteralExpr;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.ast.expression.StringLiteral;

import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/** Build a normal query tree so that table resolution, authorization and score evaluation follow SELECT. */
final class VectorSearchBuilder {
    private static final Set<String> ARGUMENTS = Set.of("table", "vector_column", "query_vector", "metric",
            "top_k", "offset", "candidate_k", "options", "filter", "prefilter");
    private static final ObjectMapper JSON = new ObjectMapper()
            .enable(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    private VectorSearchBuilder() {
    }

    static VectorSearchRelation build(Map<String, Expr> args, NodePosition pos) {
        for (String key : args.keySet()) {
            if (!ARGUMENTS.contains(key)) {
                throw new ParsingException("Unknown VECTOR_SEARCH argument: " + key, pos);
            }
        }
        for (String key : List.of("table", "vector_column", "query_vector", "metric", "top_k")) {
            if (!args.containsKey(key)) {
                throw new ParsingException("Missing VECTOR_SEARCH argument: " + key, pos);
            }
        }

        int topK = integer(args.get("top_k"), "top_k", 1);
        int offset = args.containsKey("offset") ? integer(args.get("offset"), "offset", 0) : 0;
        if (topK > Integer.MAX_VALUE - offset) {
            throw new ParsingException("VECTOR_SEARCH top_k + offset exceeds INT", pos);
        }
        int candidateK = args.containsKey("candidate_k") ?
                integer(args.get("candidate_k"), "candidate_k", topK + offset) : topK + offset;
        var options = options(args.get("options"), candidateK);
        String column = identifier(string(args.get("vector_column"), "vector_column"), pos);
        var source = new VectorSearchRelation.Source(tableName(args.get("table")), column, options);
        String function = switch (string(args.get("metric"), "metric").toLowerCase(Locale.ROOT)) {
            case "l2" -> FunctionSet.APPROX_L2_DISTANCE;
            case "cosine" -> FunctionSet.APPROX_COSINE_SIMILARITY;
            case "dot" -> FunctionSet.APPROX_INNER_PRODUCT;
            default -> throw new ParsingException("VECTOR_SEARCH metric must be l2, cosine, or dot", pos);
        };
        boolean asc = function.equals(FunctionSet.APPROX_L2_DISTANCE);
        Expr vector = args.get("query_vector");
        checkVector(vector, function.equals(FunctionSet.APPROX_COSINE_SIMILARITY));
        Expr score = new FunctionCallExpr(function, List.of(new SlotRef(null, column), vector.clone()), pos);

        Expr filter = args.get("filter");
        Expr prefilter = args.get("prefilter");
        if (prefilter != null && (!(prefilter instanceof BoolLiteral) || filter == null)) {
            throw new ParsingException("VECTOR_SEARCH prefilter requires TRUE or FALSE and a filter", pos);
        }
        if (filter instanceof StringLiteral) {
            throw new ParsingException("VECTOR_SEARCH filter requires a SQL predicate, not a string", pos);
        }
        boolean pre = prefilter instanceof BoolLiteral flag && flag.getValue();
        SelectList outputs = new SelectList(List.of(new SelectListItem(null),
                new SelectListItem(score, "_score", pos)), false);
        SelectRelation query = new SelectRelation(outputs, source, pre ? filter.clone() : null, null, null, pos);
        query.setOrderBy(List.of(new OrderByElement(score.clone(), asc, false, pos)));
        if (filter != null && !pre) {
            // A global candidate boundary gives postfilters the same meaning with and without an index.
            query.setLimit(new LimitElement(0, candidateK, pos));
            SubqueryRelation candidates = new SubqueryRelation(new QueryStatement(query));
            candidates.setAlias(new TableName(null, "vector_candidates"));
            query = new SelectRelation(new SelectList(List.of(new SelectListItem(null)), false),
                    candidates, filter.clone(), null, null, pos);
            query.setOrderBy(List.of(new OrderByElement(new SlotRef(null, "_score"), asc, false, pos)));
        }
        query.setLimit(new LimitElement(offset, topK, pos));
        return new VectorSearchRelation(new QueryStatement(query), source, args, pos);
    }

    private static void checkVector(Expr vector, boolean cosine) {
        if (!(vector instanceof ArrayExpr) || vector.getChildren().isEmpty() || vector.getChildren().size() > 4096) {
            throw new ParsingException("VECTOR_SEARCH query_vector requires 1 to 4096 numbers", vector.getPos());
        }
        boolean nonzero = false;
        for (Expr child : vector.getChildren()) {
            if (!(child instanceof LiteralExpr value) || !value.getType().isNumericType()
                    || !Float.isFinite((float) value.getDoubleValue())) {
                throw new ParsingException("VECTOR_SEARCH requires finite numeric literals", child.getPos());
            }
            nonzero |= (float) value.getDoubleValue() != 0;
        }
        if (cosine && !nonzero) {
            throw new ParsingException("VECTOR_SEARCH cosine requires a nonzero vector", vector.getPos());
        }
    }

    private static int integer(Expr value, String key, int minimum) {
        if (!(value instanceof IntLiteral literal) || literal.getLongValue() < minimum
                || literal.getLongValue() > Integer.MAX_VALUE) {
            throw new ParsingException("VECTOR_SEARCH " + key + " must be an INT >= " + minimum, value.getPos());
        }
        return (int) literal.getLongValue();
    }

    private static String string(Expr value, String key) {
        if (!(value instanceof StringLiteral literal) || literal.getStringValue().isBlank()) {
            throw new ParsingException("VECTOR_SEARCH " + key + " requires a string literal", value.getPos());
        }
        return literal.getStringValue();
    }

    private static String identifier(String value, NodePosition pos) {
        if (!value.matches("[\\p{L}\\p{N}_-]+")) {
            throw new ParsingException("Invalid VECTOR_SEARCH identifier", pos);
        }
        return value;
    }

    private static TableName tableName(Expr argument) {
        NodePosition pos = argument.getPos();
        String[] parts = string(argument, "table").split("\\.", -1);
        if (parts.length > 3) {
            throw new ParsingException("Invalid VECTOR_SEARCH table name", pos);
        }
        for (String part : parts) {
            identifier(part, pos);
        }
        return new TableName(parts.length == 3 ? parts[0] : null, parts.length > 1 ? parts[parts.length - 2] : null,
                parts[parts.length - 1], pos);
    }

    private static VectorSearchRelation.Options options(Expr value, int candidateK) {
        if (value == null) {
            return new VectorSearchRelation.Options(candidateK, 0, 0);
        }
        JsonNode json;
        try {
            json = JSON.readTree(string(value, "options"));
        } catch (JsonProcessingException e) {
            throw new ParsingException("Invalid VECTOR_SEARCH options JSON", value.getPos());
        }
        if (!json.isObject()) {
            throw new ParsingException("VECTOR_SEARCH options requires a JSON object", value.getPos());
        }
        int nprobes = 0;
        int refineFactor = 0;
        for (var fields = json.fields(); fields.hasNext();) {
            var entry = fields.next();
            int number;
            try {
                number = Integer.parseInt(entry.getValue().asText());
                if (number < 1) {
                    throw new NumberFormatException();
                }
            } catch (NumberFormatException e) {
                throw new ParsingException("VECTOR_SEARCH options require positive integers", value.getPos());
            }
            switch (entry.getKey()) {
                case "lance.nprobes" -> nprobes = number;
                case "lance.refine_factor" -> refineFactor = number;
                default -> throw new ParsingException("Unknown VECTOR_SEARCH option: " + entry.getKey(), value.getPos());
            }
        }
        if (refineFactor > Integer.MAX_VALUE / candidateK) {
            throw new ParsingException("VECTOR_SEARCH candidate_k * refine_factor exceeds INT", value.getPos());
        }
        return new VectorSearchRelation.Options(candidateK, nprobes, refineFactor);
    }
}
