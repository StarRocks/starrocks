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

import com.starrocks.catalog.OlapTable;
import com.starrocks.sql.analyzer.QueryAnalyzer;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.PrepareStmt;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.SelectRelation;
import com.starrocks.sql.ast.TableRelation;
import com.starrocks.sql.plan.ExecPlan;

public class PrepareStmtContext {
    private final PrepareStmt stmt;
    private final ConnectContext connectContext;
    private ExecPlan execPlan;
    private boolean isCached = false;
    private long planStartTime = -1;
    private long tableId = -1;
    private long partitionLayoutVersion = -1;

    public PrepareStmtContext(PrepareStmt stmt, ConnectContext connectContext, ExecPlan execPlan) {
        this.stmt = stmt;
        this.connectContext = connectContext;
        this.execPlan = execPlan;
    }

    public PrepareStmt getStmt() {
        return stmt;
    }

    public ConnectContext getConnectContext() {
        return connectContext;
    }

    public void setExecPlan(ExecPlan execPlan) {
        this.execPlan = execPlan;
    }

    public ExecPlan getExecPlan() {
        return execPlan;
    }

    public boolean isCached() {
        return isCached;
    }

    public void cachePlan(ExecPlan execPlan, OlapTable planningSnapshot, long planStartTime) {
        this.execPlan = execPlan;
        this.planStartTime = planStartTime;
        this.tableId = planningSnapshot.getId();
        this.partitionLayoutVersion = planningSnapshot.getPartitionLayoutVersion();
        this.isCached = true;
    }

    public boolean needReAnalyze(QueryStatement stmt, ConnectContext session) {
        OlapTable table = tryResolveTableWithoutLock(stmt, session);
        return table == null
                || table.getId() != this.tableId
                || table.lastSchemaUpdateTime.get() >= this.planStartTime
                || table.getPartitionLayoutVersion() != this.partitionLayoutVersion;
    }

    private static OlapTable tryResolveTableWithoutLock(QueryStatement stmt, ConnectContext session) {
        SelectRelation selectRelation = (SelectRelation) (stmt.getQueryRelation());
        TableRelation tableRelation = (TableRelation) selectRelation.getRelation();
        try {
            TableRelation tableWithoutPartitionNames = new TableRelation(tableRelation.getName());
            return (OlapTable) new QueryAnalyzer(session).resolveTable(tableWithoutPartitionNames);
        } catch (SemanticException e) {
            return null;
        }
    }

    public void reset() {
        this.isCached = false;
        this.planStartTime = -1;
        this.tableId = -1;
        this.partitionLayoutVersion = -1;
        this.execPlan = null;
    }
}
