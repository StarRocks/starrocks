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

import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.Subquery;
import com.starrocks.sql.ast.pipe.CreatePipeStmt;

import java.util.IdentityHashMap;
import java.util.Map;

public class AstTraverser<R, C> implements AstVisitorExtendInterface<R, C> {
    // Walks so far of each CTE body, by identity: every reference to a CTE shares the definition's QueryStatement. Only
    // kept when maxWalksPerCteBody() sets a limit. It lives as long as the traverser, so use a new one for each statement:
    // a second walk with the same one would skip the bodies the first has walked.
    private Map<QueryStatement, Integer> cteBodyWalks;

    // ---------------------------------------- Query Statement --------------------------------------------------------------

    @Override
    public R visitQueryStatement(QueryStatement statement, C context) {
        visit(statement.getQueryRelation(), context);
        return null;
    }

    // ------------------------------------------- DML Statement -------------------------------------------------------

    @Override
    public R visitInsertStatement(InsertStmt statement, C context) {
        if (statement.getQueryStatement() != null) {
            visit(statement.getQueryStatement(), context);
        }
        return null;
    }

    @Override
    public R visitUpdateStatement(UpdateStmt statement, C context) {
        //Update Statement after analyze, all information will be used to build QueryStatement, so it is enough to traverse Query
        if (statement.getQueryStatement() != null) {
            visit(statement.getQueryStatement(), context);
        }
        return null;
    }

    @Override
    public R visitDeleteStatement(DeleteStmt statement, C context) {
        //Delete Statement after analyze, all information will be used to build QueryStatement, so it is enough to traverse Query
        if (statement.getQueryStatement() != null) {
            visit(statement.getQueryStatement(), context);
        }
        return null;
    }

    @Override
    public R visitMergeIntoStatement(MergeIntoStmt statement, C context) {
        //MergeInto Statement after analyze, all information will be used to build QueryStatement, so it is enough to traverse Query
        if (statement.getQueryStatement() != null) {
            visit(statement.getQueryStatement(), context);
        }
        return null;
    }

    @Override
    public R visitSubmitTaskStatement(SubmitTaskStmt statement, C context) {
        if (statement.getInsertStmt() != null) {
            visit(statement.getInsertStmt(), context);
        }
        if (statement.getCreateTableAsSelectStmt() != null) {
            visit(statement.getCreateTableAsSelectStmt(), context);
        }
        return null;
    }

    @Override
    public R visitAlterTaskStatement(AlterTaskStmt statement, C context) {
        return null;
    }

    @Override
    public R visitCreatePipeStatement(CreatePipeStmt statement, C context) {
        if (statement.getInsertStmt() != null) {
            visit(statement.getInsertStmt(), context);
        }
        return null;
    }

    @Override
    public R visitCreateTableAsSelectStatement(CreateTableAsSelectStmt statement, C context) {
        if (statement.getQueryStatement() != null) {
            visit(statement.getQueryStatement(), context);
        }
        if (statement.getInsertStmt() != null) {
            visit(statement.getInsertStmt(), context);
        }
        return null;
    }

    // ------------------------------------------- DDL Statement -------------------------------------------------------

    @Override
    public R visitAlterTableStatement(AlterTableStmt statement, C context) {
        statement.getAlterClauseList().forEach(x -> visit(x, context));
        return null;
    }

    @Override
    public R visitAlterViewStatement(AlterViewStmt statement, C context) {
        if (statement.getAlterClause() != null) {
            visit(statement.getAlterClause(), context);
        }
        return null;
    }

    @Override
    public R visitAlterMaterializedViewStatement(AlterMaterializedViewStmt statement, C context) {
        if (statement.getAlterTableClause() != null) {
            visit(statement.getAlterTableClause(), context);
        }
        return null;
    }

    // ------------------------------------------- Relation ------------------------------------------------------------

    @Override
    public R visitSelect(SelectRelation node, C context) {
        if (node.hasWithClause()) {
            node.getCteRelations().forEach(x -> visit(x, context));
        }

        if (node.getOrderBy() != null) {
            for (OrderByElement orderByElement : node.getOrderBy()) {
                visit(orderByElement.getExpr(), context);
            }
        }

        if (node.getOutputExpression() != null) {
            node.getOutputExpression().forEach(x -> visit(x, context));
        } else if (node.getSelectList() != null) {
            node.getSelectList().getItems().stream()
                    .filter(item -> !item.isStar() && item.getExpr() != null)
                    .forEach(item -> visit(item.getExpr(), context));
        }

        if (node.getPredicate() != null) {
            visit(node.getPredicate(), context);
        }

        if (node.getGroupBy() != null) {
            node.getGroupBy().forEach(x -> visit(x, context));
        } else if (node.getGroupByClause() != null) {
            // Before analysis the grouping expressions are only in the parsed clause, as the select list is above.
            node.getGroupByClause().getParsedGroupingExprs().forEach(x -> visit(x, context));
        }

        if (node.getAggregate() != null) {
            node.getAggregate().forEach(x -> visit(x, context));
        }

        if (node.getHaving() != null) {
            visit(node.getHaving(), context);
        }

        return visit(node.getRelation(), context);
    }

    @Override
    public R visitJoin(JoinRelation node, C context) {
        if (node.getOnPredicate() != null) {
            visit(node.getOnPredicate(), context);
        }

        visit(node.getLeft(), context);
        visit(node.getRight(), context);
        return null;
    }

    @Override
    public R visitSubqueryRelation(SubqueryRelation node, C context) {
        return visit(node.getQueryStatement(), context);
    }

    @Override
    public R visitPivotRelation(PivotRelation node, C context) {
        // The parser moves the whole FROM clause under PIVOT: every table the statement reads there is in its query.
        if (node.getQuery() != null) {
            visit(node.getQuery(), context);
        }
        node.getAggregateFunctions().forEach(x -> visit(x.getFunctionCallExpr(), context));
        node.getPivotValues().forEach(x -> x.getExprs().forEach(e -> visit(e, context)));
        return null;
    }

    @Override
    public R visitSetOp(SetOperationRelation node, C context) {
        if (node.hasWithClause()) {
            node.getCteRelations().forEach(x -> visit(x, context));
        }
        node.getRelations().forEach(x -> visit(x, context));
        return null;
    }

    @Override
    public R visitCTE(CTERelation node, C context) {
        if (node.isRecursive() && !node.isAnchor()) {
            // For recursive CTE, only traverse the non-recursive part (anchor member)
            return null;
        }
        if (!enterCteBody(node)) {
            return null;
        }
        return visit(node.getCteQueryStatement(), context);
    }

    /**
     * How many times this traverser walks the body of one CTE; unlimited by default.
     *
     * <p>In an analyzed statement every reference to a CTE is a {@link CTERelation} of its own that shares the
     * definition's query, so an unlimited walk expands the body at the definition and again at each reference. When
     * CTEs read other CTEs that multiplies at every level: ten levels of four references each are millions of walks
     * over a statement of a few kilobytes, and planning does some of these walks with the meta lock held.
     *
     * <p>A traverser that only gathers what the statement contains should return 1: a later walk of the same body
     * finds nothing new. The definition is walked before the references, so the one walk is the definition's. A
     * traverser whose result tells a relation read once from one read several times, as a self join of a CTE is,
     * should return 2: a body the unlimited walk reaches more than once is then still reached more than once.
     */
    protected int maxWalksPerCteBody() {
        return Integer.MAX_VALUE;
    }

    /** Counts a walk of the body of {@code node}; false when it has been walked {@link #maxWalksPerCteBody} times. */
    protected final boolean enterCteBody(CTERelation node) {
        int maxWalks = maxWalksPerCteBody();
        if (maxWalks == Integer.MAX_VALUE) {
            return true;
        }
        if (cteBodyWalks == null) {
            cteBodyWalks = new IdentityHashMap<>();
        }
        return cteBodyWalks.merge(node.getCteQueryStatement(), 1, Integer::sum) <= maxWalks;
    }

    @Override
    public R visitView(ViewRelation node, C context) {
        return visit(node.getQueryStatement(), context);
    }

    // ------------------------------------------- Expression --------------------------------==------------------------

    @Override
    public R visitExpression(Expr node, C context) {
        node.getChildren().forEach(x -> visit(x, context));
        return null;
    }

    @Override
    public R visitSubqueryExpr(Subquery node, C context) {
        return visit(node.getQueryStatement(), context);
    }
}
