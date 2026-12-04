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


package com.starrocks.common.proc;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.starrocks.alter.AlterJobV2;
import com.starrocks.alter.OptimizeJobV2;
import com.starrocks.alter.SchemaChangeHandler;
import com.starrocks.analysis.BinaryPredicate;
import com.starrocks.analysis.BinaryType;
import com.starrocks.analysis.Expr;
import com.starrocks.analysis.LimitElement;
import com.starrocks.analysis.StringLiteral;
import com.starrocks.authorization.AccessDeniedException;
import com.starrocks.catalog.BasicTable;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.OlapTable;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.DdlException;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.common.util.OrderByPair;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.ShowExecutor;
import com.starrocks.sql.analyzer.Authorizer;
import com.starrocks.sql.ast.ShowAlterStmt;
import mockit.Expectations;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertThrows;


public class OptimizeProcDirTest {
    private Database db;
    private OptimizeProcDir optimizeProcDir;

    @BeforeEach
    public void setUp() throws DdlException, AnalysisException {
        db = new Database(10000L, "db1");
        SchemaChangeHandler schemaChangeHandler = new SchemaChangeHandler();
        optimizeProcDir = new OptimizeProcDir(schemaChangeHandler, db);

        List<List<Comparable>> infos = Lists.newArrayList();

        List<Comparable> info = Lists.newArrayList();
        info.add(1);
        info.add("tb1");
        info.add("2020-01-01");
        info.add("2020-01-01");
        info.add("ALTER");
        info.add(0);
        info.add("FINISHED");
        info.add("");
        info.add(100);
        info.add(10000);
        infos.add(info);

        List<Comparable> info2 = Lists.newArrayList();
        info2.add(2);
        info2.add("tb2");
        info2.add("2020-01-02");
        info2.add("2020-01-02");
        info2.add("ALTER");
        info2.add(0);
        info2.add("CANCELLED");
        info2.add("");
        info2.add(100);
        info2.add(10000);
        infos.add(info);

        new Expectations(optimizeProcDir) {
            {
                optimizeProcDir.getOptimizeJobInfos();
                minTimes = 0;
                result = infos;
            }
        };
    }

    @Test
    public void testShowOptimizeMessageRequiresTableAccess() {
        OlapTable table = new OlapTable();
        table.setId(10001L);
        table.setName("table_with_optimize_job");
        Assertions.assertTrue(db.registerTableUnlocked(table));
        SchemaChangeHandler handler = new SchemaChangeHandler();
        OptimizeJobV2 job = new OptimizeJobV2(1L, db.getId(), table.getId(), table.getName(), 10000);
        String message = "partition skipped";
        Deencapsulation.setField(job, "errMsg", message);
        handler.getAlterJobsV2().put(job.getJobId(), job);

        ShowAlterStmt stmt = new ShowAlterStmt(ShowAlterStmt.AlterType.OPTIMIZE, db.getFullName(),
                null, null, null);
        stmt.setNode(new OptimizeProcDir(handler, db));
        ConnectContext allowedContext = new ConnectContext(null);
        ConnectContext deniedContext = new ConnectContext(null);
        new MockUp<Authorizer>() {
            @Mock
            public void checkAnyActionOnTableLikeObject(ConnectContext context, String dbName, BasicTable target)
                    throws AccessDeniedException {
                Assertions.assertEquals(db.getFullName(), dbName);
                Assertions.assertSame(table, target);
                if (context == deniedContext) {
                    throw new AccessDeniedException();
                }
            }
        };

        int msgColumn = OptimizeProcDir.TITLE_NAMES.indexOf("Msg");
        int stateColumn = OptimizeProcDir.TITLE_NAMES.indexOf("State");
        for (AlterJobV2.JobState state : List.of(
                AlterJobV2.JobState.RUNNING, AlterJobV2.JobState.FINISHED, AlterJobV2.JobState.CANCELLED)) {
            job.setJobState(state);
            List<List<String>> deniedRows = ShowExecutor.execute(stmt, deniedContext).getResultRows();
            Assertions.assertEquals(1, deniedRows.size());
            Assertions.assertEquals("1", deniedRows.get(0).get(0));
            Assertions.assertEquals(state.name(), deniedRows.get(0).get(stateColumn));
            Assertions.assertEquals("", deniedRows.get(0).get(msgColumn));
            Assertions.assertEquals(message, ShowExecutor.execute(stmt, allowedContext).getResultRows().get(0).get(msgColumn));
        }

        db.unRegisterTableUnlocked(table);
        OlapTable replacement = new OlapTable();
        replacement.setId(10002L);
        replacement.setName(table.getName());
        Assertions.assertTrue(db.registerTableUnlocked(replacement));
        Assertions.assertEquals("", ShowExecutor.execute(stmt, allowedContext).getResultRows().get(0).get(msgColumn));
    }

    @Test
    public void testFetchResult() throws AnalysisException {
        BaseProcResult result = (BaseProcResult) optimizeProcDir.fetchResult();
        List<List<String>> rows = result.getRows();
        List<String> list1 = rows.get(0);
        Assertions.assertEquals(list1.size(), OptimizeProcDir.TITLE_NAMES.size());
        // JobId
        Assertions.assertEquals("1", list1.get(0));
        // TableName
        Assertions.assertEquals("tb1", list1.get(1));
        // CreateTime
        Assertions.assertEquals("2020-01-01", list1.get(2));
        // FinishTime
        Assertions.assertEquals("2020-01-01", list1.get(3));
        // Operation
        Assertions.assertEquals("ALTER", list1.get(4));
        // TransactionId
        Assertions.assertEquals("0", list1.get(5));
        // State
        Assertions.assertEquals("FINISHED", list1.get(6));
        // Msg
        Assertions.assertEquals("", list1.get(7));
        // Progress
        Assertions.assertEquals("100", list1.get(8));
        // Timeout
        Assertions.assertEquals("10000", list1.get(9));

        List<String> list2 = rows.get(1);
        Assertions.assertEquals(list2.size(), OptimizeProcDir.TITLE_NAMES.size());
        // JobId
        Assertions.assertEquals("1", list2.get(0));
        // TableName
        Assertions.assertEquals("tb1", list2.get(1));
        // CreateTime
        Assertions.assertEquals("2020-01-01", list2.get(2));
        // FinishTime
        Assertions.assertEquals("2020-01-01", list2.get(3));
        // Operation
        Assertions.assertEquals("ALTER", list2.get(4));
        // TransactionId
        Assertions.assertEquals("0", list2.get(5));
        // State
        Assertions.assertEquals("FINISHED", list2.get(6));
        // Msg
        Assertions.assertEquals("", list2.get(7));
        // Progress
        Assertions.assertEquals("100", list2.get(8));
        // Timeout
        Assertions.assertEquals("10000", list2.get(9));

    }

    @Test
    public void testLookup() {
        assertThrows(AnalysisException.class, () -> optimizeProcDir.lookup(""));
    }

    @Test
    public void testRegister() {
        Assertions.assertFalse(optimizeProcDir.register(null, null));
    }

    @Test
    public void testAnalyzeColumn() {
        assertThrows(AnalysisException.class, () -> {
            Assertions.assertEquals(optimizeProcDir.analyzeColumn("jobId"), 0);
            optimizeProcDir.analyzeColumn("Database");
        });
    }

    @Test
    public void testFetchResultByFilterNull() throws AnalysisException {
        BaseProcResult result = (BaseProcResult) optimizeProcDir.fetchResultByFilter(
                new ConnectContext(null), null, null, null);
        List<List<String>> rows = result.getRows();
        List<String> list1 = rows.get(0);
        Assertions.assertEquals(list1.size(), OptimizeProcDir.TITLE_NAMES.size());
        // JobId
        Assertions.assertEquals("1", list1.get(0));
        // TableName
        Assertions.assertEquals("tb1", list1.get(1));
        // CreateTime
        Assertions.assertEquals("2020-01-01", list1.get(2));
        // FinishTime
        Assertions.assertEquals("2020-01-01", list1.get(3));
        // Operation
        Assertions.assertEquals("ALTER", list1.get(4));
        // TransactionId
        Assertions.assertEquals("0", list1.get(5));
        // State
        Assertions.assertEquals("FINISHED", list1.get(6));
        // Msg
        Assertions.assertEquals("", list1.get(7));
        // Progress
        Assertions.assertEquals("100", list1.get(8));
        // Timeout
        Assertions.assertEquals("10000", list1.get(9));

        List<String> list2 = rows.get(1);
        Assertions.assertEquals(list2.size(), OptimizeProcDir.TITLE_NAMES.size());
        // JobId
        Assertions.assertEquals("1", list2.get(0));
        // TableName
        Assertions.assertEquals("tb1", list2.get(1));
        // CreateTime
        Assertions.assertEquals("2020-01-01", list2.get(2));
        // FinishTime
        Assertions.assertEquals("2020-01-01", list2.get(3));
        // Operation
        Assertions.assertEquals("ALTER", list2.get(4));
        // TransactionId
        Assertions.assertEquals("0", list2.get(5));
        // State
        Assertions.assertEquals("FINISHED", list2.get(6));
        // Msg
        Assertions.assertEquals("", list2.get(7));
        // Progress
        Assertions.assertEquals("100", list2.get(8));
        // Timeout
        Assertions.assertEquals("10000", list2.get(9));

    }

    @Test
    public void testFetchResultByFilter() throws AnalysisException {
        HashMap<String, Expr> filter = Maps.newHashMap();
        filter.put("jobId", new BinaryPredicate(BinaryType.EQ, new StringLiteral(), new StringLiteral("1")));

        ArrayList<OrderByPair> orderByPairs = Lists.newArrayList();
        orderByPairs.add(new OrderByPair(0));

        LimitElement limitElement = new LimitElement(0, 1);

        BaseProcResult result = (BaseProcResult) optimizeProcDir.fetchResultByFilter(
                new ConnectContext(null), filter, orderByPairs, limitElement);

        List<List<String>> rows = result.getRows();
        List<String> list1 = rows.get(0);
        Assertions.assertEquals(list1.size(), OptimizeProcDir.TITLE_NAMES.size());
        // JobId
        Assertions.assertEquals("1", list1.get(0));
        // TableName
        Assertions.assertEquals("tb1", list1.get(1));
        // CreateTime
        Assertions.assertEquals("2020-01-01", list1.get(2));
        // FinishTime
        Assertions.assertEquals("2020-01-01", list1.get(3));
        // Operation
        Assertions.assertEquals("ALTER", list1.get(4));
        // TransactionId
        Assertions.assertEquals("0", list1.get(5));
        // State
        Assertions.assertEquals("FINISHED", list1.get(6));
        // Msg
        Assertions.assertEquals("", list1.get(7));
        // Progress
        Assertions.assertEquals("100", list1.get(8));
        // Timeout
        Assertions.assertEquals("10000", list1.get(9));

    }
}
