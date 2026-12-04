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

package com.starrocks.common.proc;

import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.common.collect.ImmutableList;
import com.starrocks.alter.AlterJobV2;
import com.starrocks.alter.SchemaChangeHandler;
<<<<<<< HEAD
import com.starrocks.analysis.Expr;
import com.starrocks.analysis.LimitElement;
=======
import com.starrocks.authorization.AccessDeniedException;
>>>>>>> afa32aa ([BugFix] Apply default buckets when offline rebucketing partially succeeds (#85760))
import com.starrocks.catalog.Database;
import com.starrocks.catalog.Table;
import com.starrocks.common.AnalysisException;
<<<<<<< HEAD
import com.starrocks.common.util.OrderByPair;
=======
import com.starrocks.common.util.concurrent.lock.AutoCloseableLock;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.analyzer.Authorizer;
import com.starrocks.sql.ast.OrderByPair;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.LimitElement;
>>>>>>> afa32aa ([BugFix] Apply default buckets when offline rebucketing partially succeeds (#85760))

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;

public class OptimizeProcDir implements ProcDirInterface {
    public static final ImmutableList<String> TITLE_NAMES = new ImmutableList.Builder<String>()
            .add("JobId").add("TableName").add("CreateTime").add("FinishTime")
            .add("Operation")
            .add("TransactionId").add("State").add("Msg").add("Progress").add("Timeout")
            .build();
    private static final int JOB_ID_COLUMN = TITLE_NAMES.indexOf("JobId");
    private static final int MSG_COLUMN = TITLE_NAMES.indexOf("Msg");

    private SchemaChangeHandler schemaChangeHandler;
    private Database db;

    public OptimizeProcDir(SchemaChangeHandler schemaChangeHandler, Database db) {
        this.schemaChangeHandler = schemaChangeHandler;
        this.db = db;
    }

    public List<List<Comparable>> getOptimizeJobInfos() {
        return schemaChangeHandler.getOptimizeJobInfosByDb(db);
    }

    public ProcResult fetchResultByFilter(ConnectContext context, HashMap<String, Expr> filter,
                                          List<OrderByPair> orderByPairs, LimitElement limitElement)
            throws AnalysisException {
        Preconditions.checkNotNull(db);
        Preconditions.checkNotNull(schemaChangeHandler);

        List<List<Comparable>> rows = getOptimizeJobInfos();
        List<List<Comparable>> visibleRows = new ArrayList<>(rows.size());
        for (List<Comparable> row : rows) {
            visibleRows.add(redactMessage(context, row));
        }
        return ProcUtils.applyFilterOrderLimit(TITLE_NAMES, visibleRows, filter, orderByPairs, limitElement);
    }

    private List<Comparable> redactMessage(ConnectContext context, List<Comparable> row) {
        if (row.size() != TITLE_NAMES.size()
                || Strings.isNullOrEmpty((String) row.get(MSG_COLUMN))
                || canSeeMessage(context, (Long) row.get(JOB_ID_COLUMN))) {
            return row;
        }
        List<Comparable> redactedRow = new ArrayList<>(row);
        redactedRow.set(MSG_COLUMN, "");
        return redactedRow;
    }

    private boolean canSeeMessage(ConnectContext context, long jobId) {
        AlterJobV2 job = schemaChangeHandler.getAlterJobsV2().get(jobId);
        if (job == null) {
            return false;
        }
        long tableId = job.getTableId();
        try (AutoCloseableLock ignored = new AutoCloseableLock(db.getId(), tableId, LockType.READ)) {
            Table table = db.getTable(tableId);
            if (table == null) {
                return false;
            }
            Authorizer.checkAnyActionOnTableLikeObject(context, db.getFullName(), table);
            return true;
        } catch (AccessDeniedException e) {
            return false;
        }
    }

    @Override
    public ProcResult fetchResult() throws AnalysisException {
        Preconditions.checkNotNull(db);
        Preconditions.checkNotNull(schemaChangeHandler);

        return ProcUtils.toProcResult(TITLE_NAMES, getOptimizeJobInfos());
    }

    public static int analyzeColumn(String columnName) throws AnalysisException {
        return ProcUtils.analyzeColumn(TITLE_NAMES, columnName);
    }

    @Override
    public boolean register(String name, ProcNodeInterface node) {
        return false;
    }

    @Override
    public ProcNodeInterface lookup(String jobIdStr) throws AnalysisException {
        throw new AnalysisException("Not support");
    }
}
