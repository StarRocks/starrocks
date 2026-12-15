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

// This file is based on code available under the Apache license here:
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/analysis/DeleteStmt.java

// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package com.starrocks.sql.ast;

import com.google.common.collect.Lists;
import com.starrocks.catalog.Table;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.Predicate;
import com.starrocks.sql.parser.NodePosition;

import java.util.List;

public class DeleteStmt extends DmlStmt {
    // the Iceberg branch to read and write, or null for the main branch
    private final String targetBranch;

    private TableRef tableRef;
    private final PartitionRef partitionRef;
    private final List<Relation> usingRelations;
    // for each of usingRelations, whether LATERAL comes before it: USING a, LATERAL b
    private final List<Boolean> usingRelationLaterals;
    private final Expr wherePredicate;
    private final List<CTERelation> commonTableExpressions;

    // fields for new planer, primary key table
    private Table table;
    private QueryStatement queryStatement;

    // fields for old planer, non-primary key table
    private List<Predicate> deleteConditions;
    // Each deleteStmt corresponds to a DeleteJob.
    // The JobID is generated here for easy correlation when cancel Delete
    private long jobId = -1;

    // Optional MySQL OK-packet info string attached at analyze time, surfaced to the
    // client after DeleteMgr.process() succeeds. Used to warn about merge-on-read cost
    // on non-Primary-Key tables and recommend TRUNCATE PARTITION for bulk removal.
    private String okInfoMessage;

    public DeleteStmt(TableRef tableRef, PartitionRef partitionNames, Expr wherePredicate) {
        this(tableRef, partitionNames, null, wherePredicate, null, NodePosition.ZERO);
    }

    public DeleteStmt(TableRef tableRef, PartitionRef partitionNames, List<Relation> usingRelations,
                      Expr wherePredicate, List<CTERelation> commonTableExpressions) {
        this(tableRef, partitionNames, usingRelations, wherePredicate, commonTableExpressions, NodePosition.ZERO);
    }

    public DeleteStmt(TableRef tableRef, PartitionRef partitionNames, List<Relation> usingRelations,
                      Expr wherePredicate, List<CTERelation> commonTableExpressions, NodePosition pos) {
        this(tableRef, partitionNames, usingRelations, wherePredicate, commonTableExpressions, null, pos);
    }

<<<<<<< HEAD
    public DeleteStmt(TableRef tableRef, PartitionRef partitionNames, List<Relation> usingRelations,
                      Expr wherePredicate, List<CTERelation> commonTableExpressions, String targetBranch,
                      NodePosition pos) {
=======
    public DeleteStmt(TableRef tableRef, PartitionRef partitionNames, List<Long> tabletIds,
                      List<Relation> usingRelations, Expr wherePredicate, List<CTERelation> commonTableExpressions,
                      String targetBranch, NodePosition pos) {
        this(tableRef, partitionNames, tabletIds, usingRelations, null, wherePredicate, commonTableExpressions,
                targetBranch, pos);
    }

    public DeleteStmt(TableRef tableRef, PartitionRef partitionNames, List<Long> tabletIds,
                      List<Relation> usingRelations, List<Boolean> usingRelationLaterals, Expr wherePredicate,
                      List<CTERelation> commonTableExpressions, String targetBranch, NodePosition pos) {
>>>>>>> 61f2b1b94a0... [BugFix][RB-1127] Keep LATERAL after a comma in FROM, in SELECT and UPDATE ... FROM (#72697)
        super(pos);
        this.usingRelationLaterals = usingRelationLaterals;
        this.tableRef = tableRef;
        this.partitionRef = partitionNames;
        this.usingRelations = usingRelations;
        this.wherePredicate = wherePredicate;
        this.commonTableExpressions = commonTableExpressions;
        this.targetBranch = targetBranch;
    }

    public long getJobId() {
        return jobId;
    }

    public void setJobId(long jobId) {
        this.jobId = jobId;
    }

    @Override
    public TableRef getTableRef() {
        return tableRef;
    }

    public void setTableRef(TableRef tableRef) {
        this.tableRef = tableRef;
    }

    public Expr getWherePredicate() {
        return wherePredicate;
    }

    public List<CTERelation> getCommonTableExpressions() {
        return commonTableExpressions;
    }

    public List<String> getPartitionNamesList() {
        return partitionRef == null ? Lists.newArrayList() : partitionRef.getPartitionNames();
    }

    public PartitionRef getPartitionNames() {
        return partitionRef;
    }

    public List<Relation> getUsingRelations() {
        return usingRelations;
    }

    public boolean isLateralUsingRelation(int index) {
        return usingRelationLaterals != null && usingRelationLaterals.get(index);
    }

    public List<Predicate> getDeleteConditions() {
        return deleteConditions;
    }

    public void setDeleteConditions(List<Predicate> deleteConditions) {
        this.deleteConditions = deleteConditions;
    }

    public boolean shouldHandledByDeleteHandler() {
        // table must present if analyzed and is a delele for primary key table, so it is executed by new
        // planner&execution engine, otherwise(non-pk table) it is handled by DeleteHandler
        return table == null;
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

    public String getOkInfoMessage() {
        return okInfoMessage;
    }

    public void setOkInfoMessage(String okInfoMessage) {
        this.okInfoMessage = okInfoMessage;
    }

    public <R, C> R accept(AstVisitor<R, C> visitor, C context) {
        return ((AstVisitorExtendInterface<R, C>) visitor).visitDeleteStatement(this, context);
    }

    public String getTargetBranch() {
        return targetBranch;
    }
}
