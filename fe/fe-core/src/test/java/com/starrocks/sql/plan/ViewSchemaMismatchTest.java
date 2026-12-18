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

package com.starrocks.sql.plan;

import com.starrocks.catalog.Column;
import com.starrocks.catalog.HiveView;
import com.starrocks.catalog.Table;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.analyzer.QueryAnalyzer;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.ast.TableRelation;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.type.IntegerType;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ViewSchemaMismatchTest {
    @Test
    void rejectsViewDefinitionWithTooFewColumns() {
        // GIVEN a Hive view that declares two columns and returns one.
        List<Column> schema = List.of(new Column("id", IntegerType.INT), new Column("quantity", IntegerType.INT));
        HiveView view = new HiveView(1, "hive_catalog", "db", "broken_view", schema, "SELECT 1 AS id", HiveView.Type.Hive);
        ConnectContext context = new ConnectContext();
        QueryAnalyzer analyzer = new QueryAnalyzer(context) {
            @Override
            public Table resolveTable(TableRelation tableRelation) {
                return view;
            }
        };

        // WHEN analyzing a query that reads the view.
        StatementBase query = SqlParser.parseSingleStatement("EXPLAIN SELECT * FROM hive_catalog.db.broken_view",
                context.getSessionVariable().getSqlMode());
        SemanticException error = assertThrows(SemanticException.class, () -> analyzer.analyze(query));

        // THEN the semantic error identifies the view and both column counts.
        assertTrue(error.getDetailMsg().startsWith("View hive_catalog.db.broken_view has 2 columns in its schema, " +
                "but its query returns 1 columns."), error::getMessage);
    }
}
