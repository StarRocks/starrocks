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

package com.starrocks.sql.ast;

import com.starrocks.catalog.TableName;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.StringLiteral;
import com.starrocks.sql.parser.NodePosition;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/** A VECTOR_SEARCH is a regular derived table for analysis, access control and optimization. */
public final class VectorSearchRelation extends SubqueryRelation {
    // Keep the budget with the table occurrence, including when two searches reference the same dataset.
    public record Options(int candidateK, int nprobes, int refineFactor) {
    }

    public static final class Source extends TableRelation {
        private final String vectorColumn;
        private final Options options;

        public Source(TableName table, String vectorColumn, Options options) {
            super(table);
            this.vectorColumn = vectorColumn;
            this.options = options;
        }

        public String getVectorColumn() {
            return vectorColumn;
        }

        public Options getOptions() {
            return options;
        }
    }

    private final Source source;
    private final Map<String, Expr> arguments;

    public VectorSearchRelation(QueryStatement query, Source source, Map<String, Expr> arguments, NodePosition pos) {
        super(query, false, pos);
        this.source = source;
        this.arguments = new LinkedHashMap<>(arguments);
    }

    // Preserve named arguments for view replay while resolving the table in the view creator's context.
    public Map<String, Expr> getReplayArguments() {
        Map<String, Expr> result = new LinkedHashMap<>(arguments);
        TableName name = source.getName();
        result.put("table", new StringLiteral(Stream.of(name.getCatalog(), name.getDb(), name.getTbl())
                .filter(Objects::nonNull).collect(Collectors.joining("."))));
        return result;
    }
}
