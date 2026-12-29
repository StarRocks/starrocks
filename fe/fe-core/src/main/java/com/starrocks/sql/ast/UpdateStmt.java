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

import com.google.common.collect.Sets;
import com.starrocks.catalog.Table;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.Parameter;
import com.starrocks.sql.parser.NodePosition;

import java.util.List;
import java.util.Set;

public class UpdateStmt extends DmlStmt {
    // the Iceberg branch to read and write, or null for the main branch
    private final String targetBranch;

    private TableRef tableRef;
    private final List<ColumnAssignment> assignments;
    private final List<Relation> fromRelations;
    // for each of fromRelations, whether LATERAL comes before it: FROM a, LATERAL b
    private final List<Boolean> fromRelationLaterals;
    private final Expr wherePredicate;
    private final List<CTERelation> commonTableExpressions;
    private final Set<String> assignmentColumns;

    private Table table;
    private QueryStatement queryStatement;

    private boolean usePartialUpdate;

    public UpdateStmt(TableRef tableRef, List<ColumnAssignment> assignments, List<Relation> fromRelations,
                      Expr wherePredicate, List<CTERelation> commonTableExpressions) {
        this(tableRef, assignments, fromRelations, wherePredicate, commonTableExpressions, NodePosition.ZERO);
    }

    public UpdateStmt(TableRef tableRef, List<ColumnAssignment> assignments, List<Relation> fromRelations,
                      Expr wherePredicate, List<CTERelation> commonTableExpressions, NodePosition pos) {
        this(tableRef, assignments, fromRelations, wherePredicate, commonTableExpressions, null, pos);
    }

    public UpdateStmt(TableRef tableRef, List<ColumnAssignment> assignments, List<Relation> fromRelations,
                      Expr wherePredicate, List<CTERelation> commonTableExpressions, String targetBranch,
                      NodePosition pos) {
        this(tableRef, assignments, fromRelations, null, wherePredicate, commonTableExpressions, targetBranch, pos);
    }

    public UpdateStmt(TableRef tableRef, List<ColumnAssignment> assignments, List<Relation> fromRelations,
                      List<Boolean> fromRelationLaterals, Expr wherePredicate, List<CTERelation> commonTableExpressions,
                      String targetBranch, NodePosition pos) {
        super(pos);
        this.fromRelationLaterals = fromRelationLaterals;
        this.targetBranch = targetBranch;
        this.tableRef = tableRef;
        this.assignments = assignments;
        this.fromRelations = fromRelations;
        this.wherePredicate = wherePredicate;
        this.commonTableExpressions = commonTableExpressions;
        this.assignmentColumns = Sets.newTreeSet(String.CASE_INSENSITIVE_ORDER);
        for (ColumnAssignment each : assignments) {
            this.assignmentColumns.add(each.getColumn());
        }
        this.usePartialUpdate = false;
    }

    public boolean isAssignmentColumn(String colName) {
        return assignmentColumns.contains(colName);
    }

    @Override
    public TableRef getTableRef() {
        return tableRef;
    }

    public void setTableRef(TableRef tableRef) {
        this.tableRef = tableRef;
    }

    public List<ColumnAssignment> getAssignments() {
        return assignments;
    }

    public boolean assignmentsContainsParameter() {
        for (ColumnAssignment assignment : assignments) {
            if (assignment.getExpr().contains(Parameter.class)) {
                return true;
            }
        }
        return false;
    }

    public List<Relation> getFromRelations() {
        return fromRelations;
    }

    public boolean isLateralFromRelation(int index) {
        return fromRelationLaterals != null && fromRelationLaterals.get(index);
    }

    public Expr getWherePredicate() {
        return wherePredicate;
    }

    public List<CTERelation> getCommonTableExpressions() {
        return commonTableExpressions;
    }

    public void setTable(Table table) {
        this.table = table;
    }

    public Table getTable() {
        return table;
    }

    public void setQueryStatement(QueryStatement queryStatement) {
        this.queryStatement = queryStatement;
    }

    public QueryStatement getQueryStatement() {
        return queryStatement;
    }

    public void setUsePartialUpdate(boolean usePartialUpdate) {
        this.usePartialUpdate = usePartialUpdate;
    }

    public boolean usePartialUpdate() {
        return this.usePartialUpdate;
    }

    public <R, C> R accept(AstVisitor<R, C> visitor, C context) {
        return ((AstVisitorExtendInterface<R, C>) visitor).visitUpdateStatement(this, context);
    }

    public String getTargetBranch() {
        return targetBranch;
    }
}
