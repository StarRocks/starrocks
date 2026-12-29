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

import com.starrocks.catalog.Database;
import com.starrocks.catalog.HiveTable;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableWriteTrait;
import com.starrocks.common.Status;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.load.loadv2.LoadMgr;
import com.starrocks.metric.MetricRepo;
import com.starrocks.mysql.MysqlSerializer;
import com.starrocks.planner.DataSink;
import com.starrocks.planner.DescriptorTable;
import com.starrocks.planner.HiveTableSink;
import com.starrocks.planner.IcebergTableSink;
import com.starrocks.planner.PlanFragment;
import com.starrocks.planner.PlanNode;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.MetadataMgr;
import com.starrocks.sql.analyzer.AnalyzerUtils;
import com.starrocks.sql.ast.InsertStmt;
import com.starrocks.sql.ast.OriginStatement;
import com.starrocks.sql.ast.QualifiedName;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.TableRef;
import com.starrocks.sql.parser.NodePosition;
import com.starrocks.sql.plan.ExecPlan;
import com.starrocks.task.LoadEtlTask;
import com.starrocks.thrift.TIcebergDataFile;
import com.starrocks.thrift.TSinkCommitInfo;
import com.starrocks.thrift.TUniqueId;
import com.starrocks.transaction.GlobalTransactionMgr;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

// When a failed write to a Hive or Iceberg table may delete the files it wrote
public class ExternalSinkAbortTest {

    @AfterEach
    public void clearContext() {
        ConnectContext.remove();
    }

    @Test
    public void testFilteredRowsCleanUpHiveFiles() throws Exception {
        try (Fixture fixture = new Fixture(Table.TableType.HIVE, 1, 1)) {
            fixture.executor.handleDMLStmt(fixture.plan, fixture.statement);

            assertEquals(QueryState.MysqlStateType.ERR, fixture.queryState.getStateType());
            verify(fixture.metadata).abortSink("c", fixture.statement.getTargetTable(), "db", "t", fixture.commitInfos);
            verify(fixture.metadata, never()).finishSink(anyString(), anyString(), anyString(), anyList(), any());
        }
    }

    @Test
    public void testFilteredRowsCleanUpIcebergFiles() throws Exception {
        try (Fixture fixture = new Fixture(Table.TableType.ICEBERG, 1, 1)) {
            fixture.executor.handleDMLStmt(fixture.plan, fixture.statement);

            assertEquals(QueryState.MysqlStateType.ERR, fixture.queryState.getStateType());
            verify(fixture.metadata).abortSink("c", fixture.statement.getTargetTable(), "db", "t", fixture.commitInfos);
            verify(fixture.metadata, never()).finishSink(anyString(), anyString(), anyString(), anyList(), any(),
                    any(), any());
        }
    }

    @Test
    public void testFilteredRowsKeepQualityErrorWhenCleanupFails() throws Exception {
        try (Fixture fixture = new Fixture(Table.TableType.HIVE, 1, 1)) {
            doThrow(new StarRocksConnectorException("cleanup failed")).when(fixture.metadata)
                    .abortSink("c", fixture.statement.getTargetTable(), "db", "t", fixture.commitInfos);

            fixture.executor.handleDMLStmt(fixture.plan, fixture.statement);

            assertEquals(QueryState.MysqlStateType.ERR, fixture.queryState.getStateType());
            assertEquals(true, fixture.queryState.getErrorMessage().contains("Insert has filtered data"));
        }
    }

    @Test
    public void testHiveCommitFailureCleansUpFiles() throws Exception {
        // The Hive committer rolls back a commit that fails, so the files are not published
        try (Fixture fixture = new Fixture(Table.TableType.HIVE, 1, 0)) {
            doThrow(new StarRocksConnectorException("commit refused")).when(fixture.metadata)
                    .finishSink(eq("c"), eq("db"), eq("t"), anyList(), any());

            assertThrows(Exception.class, () -> fixture.executor.handleDMLStmt(fixture.plan, fixture.statement));

            verify(fixture.metadata).abortSink("c", fixture.statement.getTargetTable(), "db", "t", fixture.commitInfos);
        }
    }

    @Test
    public void testIcebergCommitFailureKeepsFiles() throws Exception {
        // A failed Iceberg commit can have an unknown outcome: the table may reference the files
        try (Fixture fixture = new Fixture(Table.TableType.ICEBERG, 1, 0)) {
            doThrow(new StarRocksConnectorException("commit state unknown")).when(fixture.metadata)
                    .finishSink(eq("c"), eq("db"), eq("t"), anyList(), any(), any(), any());

            assertThrows(Exception.class, () -> fixture.executor.handleDMLStmt(fixture.plan, fixture.statement));

            verify(fixture.metadata, never()).abortSink(anyString(), any(Table.class), anyString(), anyString(), anyList());
        }
    }

    @Test
    public void testExecutionFailureCleansUpIcebergFiles() throws Exception {
        try (Fixture fixture = new Fixture(Table.TableType.ICEBERG, 1, 0)) {
            doThrow(new IllegalStateException("writer failed")).when(fixture.coordinator).exec();

            assertThrows(Exception.class, () -> fixture.executor.handleDMLStmt(fixture.plan, fixture.statement));

            verify(fixture.metadata).abortSink("c", fixture.statement.getTargetTable(), "db", "t", fixture.commitInfos);
        }
    }

    private static final class Fixture implements AutoCloseable {
        private final ConnectContext context = mock(ConnectContext.class);
        private final QueryState queryState = new QueryState();
        private final MetadataMgr metadata = mock(MetadataMgr.class);
        private final DefaultCoordinator coordinator = mock(DefaultCoordinator.class);
        private final ExecPlan plan = mock(ExecPlan.class);
        private final List<TSinkCommitInfo> commitInfos = new ArrayList<>();
        private final InsertStmt statement;
        private final StmtExecutor executor;
        private final MockedStatic<GlobalStateMgr> global;
        private final MockedStatic<AnalyzerUtils> analyzer;
        private final MockedConstruction<DefaultCoordinator.Factory> factory;

        private Fixture(Table.TableType type, long rows, long filteredRows) throws Exception {
            MetricRepo.init();
            GlobalStateMgr state = mock(GlobalStateMgr.class);
            when(state.getMetadataMgr()).thenReturn(metadata);
            when(state.getGlobalTransactionMgr()).thenReturn(mock(GlobalTransactionMgr.class));
            when(state.getLoadMgr()).thenReturn(mock(LoadMgr.class));
            when(metadata.getDb(context, "c", "db")).thenReturn(new Database(100, "db"));
            global = mockStatic(GlobalStateMgr.class);
            global.when(GlobalStateMgr::getCurrentState).thenReturn(state);
            analyzer = mockStatic(AnalyzerUtils.class);
            analyzer.when(() -> AnalyzerUtils.isStatisticsJob(any(), any())).thenReturn(false);
            SessionVariable variables = new SessionVariable();
            variables.setInsertMaxFilterRatio(0);
            when(context.getSessionVariable()).thenReturn(variables);
            when(context.getGlobalStateMgr()).thenReturn(state);
            when(context.getState()).thenReturn(queryState);
            when(context.getSerializer()).thenReturn(MysqlSerializer.newInstance());
            when(context.getExecutionId()).thenReturn(new TUniqueId(5, 6));
            when(context.getQueryId()).thenReturn(new UUID(5, 6));
            ConnectContext.threadLocalInfo.set(context);

            TableRef target = new TableRef(QualifiedName.of(List.of("c", "db", "t")), null, NodePosition.ZERO);
            statement = new InsertStmt(target, null, null, null, mock(QueryStatement.class), false,
                    Map.of(), NodePosition.ZERO);
            statement.setOrigStmt(new OriginStatement("insert into c.db.t select 1", 0));
            DataSink sink;
            TSinkCommitInfo commitInfo = new TSinkCommitInfo();
            if (type == Table.TableType.HIVE) {
                statement.setTargetTable(tableWithTraits(type, HiveTable.WRITE_TRAITS));
                HiveTableSink hiveSink = mock(HiveTableSink.class);
                when(hiveSink.getStagingDir()).thenReturn("/staging");
                sink = hiveSink;
            } else {
                statement.setTargetTable(tableWithTraits(type, IcebergTable.WRITE_TRAITS));
                sink = mock(IcebergTableSink.class);
                commitInfo.setIceberg_data_file(new TIcebergDataFile().setPath("/data/f1.parquet"));
            }
            commitInfos.add(commitInfo);

            PlanFragment fragment = mock(PlanFragment.class);
            when(fragment.getSink()).thenReturn(sink);
            when(fragment.getPlanRoot()).thenReturn(mock(PlanNode.class));
            when(plan.getFragments()).thenReturn(new ArrayList<>(List.of(fragment)));
            when(plan.getScanNodes()).thenReturn(List.of());
            when(plan.getDescTbl()).thenReturn(new DescriptorTable());
            when(coordinator.getSinkCommitInfos()).thenReturn(commitInfos);
            when(coordinator.isDone()).thenReturn(true);
            when(coordinator.getExecStatus()).thenReturn(new Status());
            when(coordinator.getTrackingUrl()).thenReturn("");
            Map<String, String> counters = new HashMap<>();
            counters.put(LoadEtlTask.DPP_NORMAL_ALL, Long.toString(rows));
            counters.put(LoadEtlTask.DPP_ABNORMAL_ALL, Long.toString(filteredRows));
            when(coordinator.getLoadCounters()).thenReturn(counters);
            factory = mockConstruction(DefaultCoordinator.Factory.class, (mock, construction) ->
                    when(mock.createInsertScheduler(any(), anyList(), anyList(), any(), any())).thenReturn(coordinator));
            executor = new StmtExecutor(context, statement);
        }

        @Override
        public void close() {
            factory.close();
            analyzer.close();
            global.close();
            ConnectContext.remove();
        }
    }

    private static Table tableWithTraits(Table.TableType type, Set<TableWriteTrait> traits) {
        return new Table(type) {
            @Override
            public Set<TableWriteTrait> getWriteTraits() {
                return traits;
            }
        };
    }
}
