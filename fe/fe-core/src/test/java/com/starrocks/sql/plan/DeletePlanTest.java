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

import com.starrocks.common.util.UUIDUtil;
import com.starrocks.planner.OlapTableSink;
import com.starrocks.qe.QueryState;
import com.starrocks.qe.StmtExecutor;
import com.starrocks.sql.StatementPlanner;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.optimizer.dump.QueryDumpInfo;
import com.starrocks.thrift.TExplainLevel;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;

public class DeletePlanTest extends PlanTestBase {
    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
    }

    // The sink finds the partition of a deleted row by the partition column, so the rows carry it. They carry no other
    // generated column.
    @Test
    public void testPrimaryKeyDeletePartitionedByGeneratedColumn() throws Exception {
        starRocksAssert.withTable("CREATE TABLE tprimary_generated_partition (k1 int NOT NULL, dt datetime NOT NULL, " +
                "v1 bigint, week_start datetime AS (date_trunc('week', dt)), v2 bigint AS (v1 + 1)) " +
                "PRIMARY KEY(k1, dt) PARTITION BY (week_start) DISTRIBUTED BY HASH(k1) BUCKETS 1 " +
                "PROPERTIES('replication_num' = '1')");
        ExecPlan plan = planDelete("delete from tprimary_generated_partition where v1 > 0");
        OlapTableSink sink = (OlapTableSink) plan.getFragments().get(0).getSink();
        List<String> columns = sink.getTupleDescriptor().getSlots().stream()
                .map(slot -> slot.getColumn().getName()).collect(Collectors.toList());
        assertEquals(List.of("k1", "dt", "week_start", "__op"), columns);
        assertEquals(columns.size(), plan.getOutputExprs().size());
    }

    @Test
    public void testDelete() throws Exception {
        String explainString = getDeleteExecPlan("delete from tprimary where pk = 1");
        Assertions.assertTrue(explainString.contains("PREDICATES: 1: pk = 1"));

        testExplain("explain delete from tprimary where pk = 1");
        testExplain("explain verbose delete from tprimary where pk = 1");
        testExplain("explain costs delete from tprimary where pk = 1");
    }

    private void testExplain(String explainStmt) throws Exception {
        connectContext.setQueryId(UUIDUtil.genUUID());
        connectContext.setExecutionId(UUIDUtil.toTUniqueId(connectContext.getQueryId()));
        connectContext.getState().reset();
        List<StatementBase> statements =
                com.starrocks.sql.parser.SqlParser.parse(explainStmt, connectContext.getSessionVariable().getSqlMode());
        StmtExecutor stmtExecutor = new StmtExecutor(connectContext, statements.get(0));
        stmtExecutor.execute();
        Assertions.assertEquals(connectContext.getState().getStateType(), QueryState.MysqlStateType.EOF);
    }

    private static String getDeleteExecPlan(String originStmt) throws Exception {
        return planDelete(originStmt).getExplainString(TExplainLevel.NORMAL);
    }

    private static ExecPlan planDelete(String originStmt) throws Exception {
        connectContext.setQueryId(UUIDUtil.genUUID());
        connectContext.setExecutionId(UUIDUtil.toTUniqueId(connectContext.getQueryId()));
        connectContext.setDumpInfo(new QueryDumpInfo(connectContext));
        StatementBase statementBase =
                com.starrocks.sql.parser.SqlParser.parse(originStmt, connectContext.getSessionVariable().getSqlMode())
                        .get(0);
        connectContext.getDumpInfo().setOriginStmt(originStmt);
        return new StatementPlanner().plan(statementBase, connectContext);
    }
}