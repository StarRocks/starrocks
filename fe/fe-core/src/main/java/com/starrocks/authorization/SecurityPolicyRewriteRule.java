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

package com.starrocks.authorization;

import com.google.common.collect.MapMaker;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.TableName;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.analyzer.AnalyzerUtils;
import com.starrocks.sql.analyzer.Authorizer;
import com.starrocks.sql.ast.AstTraverser;
import com.starrocks.sql.ast.DeleteStmt;
import com.starrocks.sql.ast.InsertStmt;
import com.starrocks.sql.ast.MergeIntoStmt;
import com.starrocks.sql.ast.MergeWhenClause;
import com.starrocks.sql.ast.MergeWhenMatchedUpdateClause;
import com.starrocks.sql.ast.MergeWhenNotMatchedInsertClause;
import com.starrocks.sql.ast.ParseNode;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.Relation;
import com.starrocks.sql.ast.SelectList;
import com.starrocks.sql.ast.SelectListItem;
import com.starrocks.sql.ast.SelectRelation;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.ast.TableRelation;
import com.starrocks.sql.ast.UpdateStmt;
import com.starrocks.sql.ast.ViewRelation;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.parser.NodePosition;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

public class SecurityPolicyRewriteRule {
    /**
     * The INSERT, UPDATE, DELETE and MERGE INTO statements markRelationsForRewrite marked: their target is subject to
     * the user's security policies (DmlTargetPolicyCheck, DeleteAnalyzer, InsertPlanner). The target is not a relation
     * before analysis, and AST nodes take no new state after parsing, so the mark is kept here, by identity. The keys
     * are weak: a statement is forgotten once nothing refers to it any more.
     */
    private static final Set<StatementBase> DML_TARGETS_UNDER_POLICY =
            Collections.newSetFromMap(new MapMaker().weakKeys().makeMap());

    public static void markRelationsForRewrite(StatementBase statement) {
        new PolicyRelationMarker().visit(statement);
    }

    /**
     * Whether markRelationsForRewrite marked this INSERT, UPDATE, DELETE or MERGE INTO, i.e. it comes from a client
     * and its target is subject to its user's security policies. Statements the FE runs on its own are not marked.
     */
    public static boolean isTargetUnderPolicy(StatementBase statement) {
        return statement != null && DML_TARGETS_UNDER_POLICY.contains(statement);
    }

    /**
     * Marks every relation it reaches. An UPDATE, DELETE or MERGE INTO has no QueryStatement before analysis (the
     * analyzer builds it), so the default traversal reaches none of its relations: visit what the user wrote,
     * which the analyzers reuse as is in the query they build. An INSERT, UPDATE, DELETE or MERGE INTO is marked
     * itself for its target (isTargetUnderPolicy).
     */
    private static class PolicyRelationMarker extends AstTraverser<Void, Void> {
        @Override
        public Void visitRelation(Relation relation, Void context) {
            relation.setNeedRewrittenByPolicy(true);
            return null;
        }

        @Override
        public Void visitInsertStatement(InsertStmt statement, Void context) {
            // The query an INSERT writes is analyzed as is: the default traversal marks its relations.
            DML_TARGETS_UNDER_POLICY.add(statement);
            return super.visitInsertStatement(statement, context);
        }

        @Override
        public Void visitUpdateStatement(UpdateStmt statement, Void context) {
            DML_TARGETS_UNDER_POLICY.add(statement);
            if (statement.getQueryStatement() == null) {
                visitAll(statement.getCommonTableExpressions());
                visitAll(statement.getFromRelations());
                visitIfPresent(statement.getWherePredicate());
                if (statement.getAssignments() != null) {
                    statement.getAssignments().forEach(a -> visitIfPresent(a.getExpr()));
                }
            }
            return super.visitUpdateStatement(statement, context);
        }

        @Override
        public Void visitDeleteStatement(DeleteStmt statement, Void context) {
            DML_TARGETS_UNDER_POLICY.add(statement);
            if (statement.getQueryStatement() == null) {
                visitAll(statement.getCommonTableExpressions());
                visitAll(statement.getUsingRelations());
                visitIfPresent(statement.getWherePredicate());
            }
            return super.visitDeleteStatement(statement, context);
        }

        @Override
        public Void visitMergeIntoStatement(MergeIntoStmt statement, Void context) {
            DML_TARGETS_UNDER_POLICY.add(statement);
            if (statement.getQueryStatement() == null) {
                visitIfPresent(statement.getSourceRelation());
                visitIfPresent(statement.getMergeCondition());
                if (statement.getWhenClauses() != null) {
                    for (MergeWhenClause clause : statement.getWhenClauses()) {
                        visitIfPresent(clause.getOptionalCondition());
                        if (clause instanceof MergeWhenMatchedUpdateClause update && update.getAssignments() != null) {
                            update.getAssignments().forEach(a -> visitIfPresent(a.getExpr()));
                        } else if (clause instanceof MergeWhenNotMatchedInsertClause insert
                                && insert.getValues() != null) {
                            insert.getValues().forEach(this::visitIfPresent);
                        }
                    }
                }
            }
            return super.visitMergeIntoStatement(statement, context);
        }

        private void visitIfPresent(ParseNode node) {
            if (node != null) {
                visit(node);
            }
        }

        private void visitAll(List<? extends ParseNode> nodes) {
            if (nodes != null) {
                nodes.forEach(this::visit);
            }
        }
    }

    public static QueryStatement buildView(ConnectContext context, Relation relation, TableName tableName) {
        if (relation instanceof TableRelation && ((TableRelation) relation).isSyncMVQuery()) {
            return null;
        }

        List<Column> columns;
        if (relation instanceof ViewRelation) {
            ViewRelation viewRelation = (ViewRelation) relation;
            columns = viewRelation.getView().getBaseSchema();
        } else if (relation instanceof TableRelation) {
            TableRelation tableRelation = (TableRelation) relation;
            columns = tableRelation.getTable().getBaseSchema();
        } else {
            return null;
        }

        List<Column> validColumns = columns.stream().filter(c -> !c.getType().isUnknown()).collect(Collectors.toList());
        Map<String, Expr> maskingExprMap = Authorizer.getColumnMaskingPolicy(context, tableName, validColumns);
        Expr rowAccessExpr = Authorizer.getRowAccessPolicy(context, tableName);
        if ((maskingExprMap == null || maskingExprMap.isEmpty()) && rowAccessExpr == null) {
            return null;
        }

        List<SelectListItem> selectListItemList = new ArrayList<>();
        for (Column column : validColumns) {
            String columnName = column.getName();
            if (maskingExprMap != null && maskingExprMap.containsKey(columnName)) {
                Expr maskingExpr = maskingExprMap.get(columnName);
                selectListItemList.add(new SelectListItem(maskingExpr, columnName, NodePosition.ZERO));
                Map<TableName, Relation> allTablesRelations = AnalyzerUtils.collectAllTableAndViewRelations(maskingExpr);
                allTablesRelations.values().forEach(r -> r.setCreateByPolicyRewritten(true));
            } else {
                selectListItemList.add(new SelectListItem(new SlotRef(tableName, columnName), columnName, NodePosition.ZERO));
            }
        }

        if (rowAccessExpr != null) {
            Map<TableName, Relation> allTablesRelations = AnalyzerUtils.collectAllTableAndViewRelations(rowAccessExpr);
            allTablesRelations.values().forEach(r -> r.setCreateByPolicyRewritten(true));
        }

        // Eliminate the effects of aliases
        // `select v1 from tbl t` is rewritten as `select t.v1 from (select tbl.v1 from tbl) t`
        // If the influence of alias is not eliminated, it will cause tbl.v1 resolve error.
        if (relation.getAlias() != null) {
            relation.setAlias(null);
        }

        SelectRelation selectRelation = new SelectRelation(new SelectList(selectListItemList, false),
                relation, rowAccessExpr, null, null);
        selectRelation.setOrderBy(Collections.emptyList());
        return new QueryStatement(selectRelation);
    }
}
