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

package com.starrocks.qe;

import com.google.common.base.Strings;
import com.google.common.collect.ImmutableList;
import com.starrocks.analysis.GroupByClause;
import com.starrocks.analysis.TableName;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Table;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.ast.AstTraverser;
import com.starrocks.sql.ast.CTERelation;
import com.starrocks.sql.ast.FileTableFunctionRelation;
import com.starrocks.sql.ast.PivotRelation;
import com.starrocks.sql.ast.PrepareStmt;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.SelectRelation;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.ast.SubqueryRelation;
import com.starrocks.sql.ast.TableRelation;
import com.starrocks.sql.parser.SqlParser;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * The text of a prepared query, to parse it again for an EXECUTE.
 *
 * <p>Analysis writes what it finds into the statement: the body of a view takes the place of its name, an external
 * table or the files of FILES() stay on their relation, an alias or an ordinal becomes the expression it stood for.
 * A second analysis of the same statement starts from those findings, not from the text, so a view that was changed in
 * between is read with its old body.
 */
class PreparedQuery {
    /**
     * What the parser reads from the session. Not kept as a whole SessionVariable, which is large and would be there once
     * per prepared statement.
     */
    record ParserSettings(long sqlMode, String sqlDialect, boolean dialectDowngrade) {
        static ParserSettings of(SessionVariable session) {
            return new ParserSettings(session.getSqlMode(), session.getSqlDialect(), session.isEnableDialectDowngrade());
        }

        private SessionVariable applyTo(SessionVariable session) {
            SessionVariable settings = (SessionVariable) session.clone();
            settings.setSqlMode(sqlMode);
            settings.setSqlDialect(sqlDialect);
            settings.setEnableDialectDowngrade(dialectDowngrade);
            return settings;
        }
    }

    private final PrepareStmt stmt;
    private final OriginStatement text;
    // SET sql_mode afterwards does not change what the text means, nor does a SET_VAR hint in it
    private final ParserSettings settings;
    // Every table the text names, in its order. Analysis qualifies the names in place, so that they keep the catalog
    // and the database that were current at PREPARE.
    private final List<TableRelation> tables;

    /**
     * To be created before the first analysis of the statement, while it still is what the parser made of the text with
     * these settings.
     */
    PreparedQuery(PrepareStmt parsed, ParserSettings settings) {
        this(parsed, parsed.getOrigStmt(), settings);
    }

    private PreparedQuery(PrepareStmt parsed, OriginStatement text, ParserSettings settings) {
        this.stmt = parsed;
        this.text = text;
        this.settings = settings;
        this.tables = collectTables(parsed.getInnerStmt());
    }

    PrepareStmt getStmt() {
        return stmt;
    }

    /**
     * True for a query that reads one table of the internal catalog and nothing else, as long as its name still leads
     * to such a table. Its analysis looks the table up every time, and the plan cached for it belongs to its statement.
     */
    boolean canAnalyzeAgain(ConnectContext session) {
        if (tables.size() != 1 || !(tables.get(0).getTable() instanceof OlapTable)) {
            return false;
        }
        QueryStatement query = (QueryStatement) stmt.getInnerStmt();
        if (!(query.getQueryRelation() instanceof SelectRelation select) || select.getRelation() != tables.get(0)) {
            return false;
        }
        TableName name = tables.get(0).getName();
        Table current = GlobalStateMgr.getCurrentState().getMetadataMgr()
                .getTable(session, name.getCatalog(), name.getDb(), name.getTbl());
        return current == null || current instanceof OlapTable;
    }

    PreparedQuery parseAgain(SessionVariable current) {
        StatementBase parsed = SqlParser.parse(text.getOrigStmt(), settings.applyTo(current)).get(text.getIdx());
        // COM_STMT_PREPARE sends the bare query, which the parser wraps only when it has parameters
        PreparedQuery again = new PreparedQuery(parsed instanceof PrepareStmt prepare
                ? prepare : new PrepareStmt("", parsed, ImmutableList.of()), text, settings);
        for (int i = 0; i < tables.size(); i++) {
            TableName pinned = tables.get(i).getName();
            // the name of a CTE is never qualified
            if (!Strings.isNullOrEmpty(pinned.getDb())) {
                again.tables.get(i).getName().setCatalog(pinned.getCatalog());
                again.tables.get(i).getName().setDb(pinned.getDb());
            }
        }
        return again;
    }

    private static List<TableRelation> collectTables(StatementBase parsed) {
        List<TableRelation> tables = new ArrayList<>();
        if (!(parsed instanceof QueryStatement)) {
            // the analysis rejects it
            return tables;
        }
        new AstTraverser<Void, Void>() {
            @Override
            public Void visitSelect(SelectRelation node, Void context) {
                GroupByClause grouping = node.getGroupByClause();
                if (node.getGroupBy() == null && grouping != null) {
                    // Before analysis the grouping expressions are only in the parsed clause.
                    if (grouping.getOriGroupingExprs() != null) {
                        grouping.getOriGroupingExprs().stream().filter(Objects::nonNull).forEach(this::visit);
                    }
                    if (grouping.getGroupingSetList() != null) {
                        grouping.getGroupingSetList().stream().filter(Objects::nonNull)
                                .flatMap(List::stream).filter(Objects::nonNull).forEach(this::visit);
                    }
                }
                return super.visitSelect(node, context);
            }

            @Override
            public Void visitTable(TableRelation node, Void context) {
                tables.add(node);
                return null;
            }

            @Override
            public Void visitFileTableFunction(FileTableFunctionRelation node, Void context) {
                tables.add(node);
                return null;
            }

            @Override
            public Void visitPivotRelation(PivotRelation node, Void context) {
                if (node.getQuery() != null) {
                    visit(node.getQuery(), context);
                }
                node.getAggregateFunctions().forEach(x -> visit(x.getFunctionCallExpr(), context));
                node.getPivotValues().forEach(x -> x.getExprs().forEach(e -> visit(e, context)));
                return null;
            }

            @Override
            public Void visitSubqueryRelation(SubqueryRelation node, Void context) {
                // WITH ... (SELECT ...)
                node.getCteRelations().forEach(this::visit);
                return super.visitSubqueryRelation(node, context);
            }

            @Override
            public Void visitCTE(CTERelation node, Void context) {
                // the recursive part too, which AstTraverser leaves out
                return visit(node.getCteQueryStatement(), context);
            }
        }.visit(parsed);
        return tables;
    }
}
