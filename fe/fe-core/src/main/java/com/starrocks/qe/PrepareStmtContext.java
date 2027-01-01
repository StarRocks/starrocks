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
import com.starrocks.sql.ast.OriginStatement;
import com.starrocks.sql.ast.PrepareStmt;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.SelectRelation;
import com.starrocks.sql.ast.TableRelation;
import com.starrocks.sql.plan.ExecPlan;

public class PrepareStmtContext {
    private final PrepareStmt stmt;
    // The query as the user wrote it, with its parameter markers. Kept here because every EXECUTE puts its own text on
    // the statement it runs.
    private final OriginStatement queryText;
    // what the last EXECUTE analyzed. stmt stays for the parameters: a client sends their types only once
    private PreparedQuery queryToExecute;
    private final ConnectContext connectContext;
    private ExecPlan execPlan;
    private boolean isCached = false;
    private long lastSchemaUpdateTime = -1;
    private long tableId = -1;

    public PrepareStmtContext(PrepareStmt stmt, ConnectContext connectContext, ExecPlan execPlan) {
        this(stmt, connectContext, execPlan, PreparedQuery.ParserSettings.of(connectContext.getSessionVariable()));
    }

    // to be created before the first analysis of the statement, see PreparedQuery
    PrepareStmtContext(PrepareStmt stmt, ConnectContext connectContext, ExecPlan execPlan,
                       PreparedQuery.ParserSettings parserSettings) {
        this.stmt = stmt;
        // COM_STMT_PREPARE sends the bare query, whose text is on the PrepareStmt when it has parameters
        OriginStatement innerText = stmt.getInnerStmt().getOrigStmt();
        this.queryText = innerText != null ? innerText : stmt.getOrigStmt();
        this.queryToExecute = new PreparedQuery(stmt, parserSettings);
        this.connectContext = connectContext;
        this.execPlan = execPlan;
    }

    public PrepareStmt getStmt() {
        return stmt;
    }

    public OriginStatement getQueryText() {
        return queryText;
    }

    // the statement for one EXECUTE to analyze, free of what the analysis of the last one may have left in it
    public PrepareStmt getStmtToExecute(ConnectContext session) {
        if (!queryToExecute.canAnalyzeAgain(session)) {
            reset();
            queryToExecute = queryToExecute.parseAgain(session.getSessionVariable());
        }
        return queryToExecute.getStmt();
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

    public void updateLastSchemaUpdateTime(QueryStatement stmt, ConnectContext session) {
        OlapTable table = resolveOlapTable(stmt, session);
        this.lastSchemaUpdateTime = table.lastSchemaUpdateTime.get();
        this.tableId = table.getId();
    }

    // true when the plan scans the live table itself rather than a private copy of it -- planning with the meta
    // lock held for the whole phase (cbo_use_lock_db, or a copy-unsafe table) does -- such a plan must not be cached,
    // since a hit prunes partitions and tablets on the table the plan scans without any lock, which on the live one
    // races a concurrent INSERT OVERWRITE or partition change
    public boolean isPlannedOnLiveTable(QueryStatement stmt, ConnectContext session, OlapTable plannedTable) {
        return plannedTable == resolveOlapTable(stmt, session);
    }

    private static OlapTable resolveOlapTable(QueryStatement stmt, ConnectContext session) {
        SelectRelation selectRelation = (SelectRelation) (stmt.getQueryRelation());
        TableRelation tableRelation = (TableRelation) selectRelation.getRelation();
        QueryAnalyzer queryAnalyzer = new QueryAnalyzer(session);
        return (OlapTable) queryAnalyzer.resolveTable(tableRelation);
    }

    public void cachePlan(ExecPlan execPlan) {
        this.execPlan = execPlan;
        this.isCached = true;
    }

    public boolean needReAnalyze(QueryStatement stmt, ConnectContext session) {
        SelectRelation selectRelation = (SelectRelation) (stmt.getQueryRelation());
        TableRelation tableRelation = (TableRelation) selectRelation.getRelation();
        QueryAnalyzer queryAnalyzer = new QueryAnalyzer(session);
        OlapTable table = (OlapTable) queryAnalyzer.resolveTable(tableRelation);
        long lastSchemaUpdateTime = table.lastSchemaUpdateTime.get();
        long tableId = table.getId();
        if (lastSchemaUpdateTime > this.lastSchemaUpdateTime) {
            return true;
        }
        if (tableId != this.tableId) {
            return true;
        }
        return false;
    }

    public void reset() {
        this.isCached = false;
        this.lastSchemaUpdateTime = -1;
        this.tableId = -1;
        this.execPlan = null;
    }
}
