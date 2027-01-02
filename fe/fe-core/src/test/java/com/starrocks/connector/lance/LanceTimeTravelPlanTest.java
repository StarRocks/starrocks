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

package com.starrocks.connector.lance;

import com.starrocks.catalog.LanceTable;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.connector.MockedMetadataMgr;
import com.starrocks.qe.StmtExecutor;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.MetadataMgr;
import com.starrocks.sql.PrepareStmtPlanner;
import com.starrocks.sql.StatementPlanner;
import com.starrocks.sql.analyzer.Analyzer;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.DropCatalogStmt;
import com.starrocks.sql.ast.ExecuteStmt;
import com.starrocks.sql.ast.OriginStatement;
import com.starrocks.sql.ast.PrepareStmt;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.sql.plan.ExecPlan;
import com.starrocks.sql.plan.PlanTestBase;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class LanceTimeTravelPlanTest extends PlanTestBase {
    @Test
    public void bindHistoricalColumnsAndPlanEachRequestedVersion() throws Exception {
        String catalog = "lance_time_travel";
        Map<String, String> properties = Map.of("type", "lance", "lance.catalog.warehouse", "/warehouse");
        GlobalStateMgr state = connectContext.getGlobalStateMgr();
        state.getCatalogMgr().createCatalog("lance", catalog, "", properties);
        MetadataMgr original = state.getMetadataMgr();
        try {
            LanceDirectoryCatalog directory = mock(LanceDirectoryCatalog.class);
            when(directory.listNamespaces(eq("/warehouse"), any(), anyInt(), any()))
                    .thenReturn(Optional.of(Map.of("team", "/warehouse/team")));
            when(directory.listNamespaces(eq("/warehouse/team"), any(), anyInt(), any()))
                    .thenReturn(Optional.of(Map.of("project", "/warehouse/team/project")));
            when(directory.listNamespaces(eq("/warehouse/team/project"), any(), anyInt(), any()))
                    .thenReturn(Optional.of(Map.of()));
            when(directory.listTables("/warehouse", "{}")).thenReturn("[\"events\"]");
            when(directory.listTables("/warehouse/team/project", "{}")).thenReturn("[\"events\"]");
            when(directory.describeTable("/warehouse", "{}", "events")).thenReturn(description(2, "new_name"));
            when(directory.describeTable("/warehouse", "{}", "events", "1", null)).thenReturn(description(1, "old_name"));
            when(directory.describeTable("/warehouse", "{}", "events", null, "release")).thenReturn(description(2, "new_name"));
            when(directory.describeBranch("/warehouse", "{}", "events", "dev", "2"))
                    .thenReturn(description(2, "dev_name").replace("events.lance", "events.lance/tree/dev"));
            when(directory.describeTable("/warehouse/team/project", "{}", "events", "1", null))
                    .thenReturn(description("/warehouse/team/project/events.lance", 1, "nested_v1"));
            when(directory.describeBranch("/warehouse/team/project", "{}", "events", "dev", "2"))
                    .thenReturn(description("/warehouse/team/project/events.lance/tree/dev", 2, "nested_dev"));
            MockedMetadataMgr metadata = new MockedMetadataMgr(state.getLocalMetastore(), state.getConnectorMgr());
            metadata.registerMockedMetadata(catalog, new LanceMetadata(catalog, properties, directory));
            state.setMetadataMgr(metadata);

            String table = catalog + ".`default`.events";
            String sql = "SELECT a.old_name, b.new_name FROM " + table + " FOR VERSION AS OF 1 a JOIN "
                    + table + " FOR VERSION AS OF 'release' b ON a.old_name = b.new_name";
            ExecPlan plan = planQuery(sql);
            Set<Long> versions = new HashSet<>();
            Assertions.assertEquals(2, plan.getScanNodes().size());
            for (var descriptor : plan.getDescTbl().toThrift().getTableDescriptors()) {
                versions.add(descriptor.getLanceTable().getLance_dataset_version());
            }
            Assertions.assertEquals(Set.of(1L, 2L), versions);
            String branchSql = "SELECT a.new_name, b.dev_name FROM " + table + " a JOIN "
                    + table + " FOR VERSION AS OF 'branch:dev@2' b ON a.new_name = b.dev_name";
            Set<String> locations = new HashSet<>();
            for (var descriptor : planQuery(branchSql).getDescTbl().toThrift().getTableDescriptors()) {
                Assertions.assertEquals("events", descriptor.getTableName());
                Assertions.assertEquals(2, descriptor.getLanceTable().getLance_dataset_version());
                locations.add(descriptor.getLanceTable().getLance_dataset_uri());
            }
            Assertions.assertEquals(Set.of("/warehouse/events.lance", "/warehouse/events.lance/tree/dev"), locations);

            String nestedTable = catalog + ".`team$project`.events";
            ExecPlan nestedPlan = planQuery("SELECT a.nested_v1, b.nested_dev FROM " + nestedTable
                    + " FOR VERSION AS OF 1 a JOIN " + nestedTable
                    + " FOR VERSION AS OF 'branch:dev@2' b ON a.nested_v1 = b.nested_dev");
            Set<Long> nestedVersions = new HashSet<>();
            Set<String> nestedLocations = new HashSet<>();
            for (var descriptor : nestedPlan.getDescTbl().toThrift().getTableDescriptors()) {
                nestedVersions.add(descriptor.getLanceTable().getLance_dataset_version());
                nestedLocations.add(descriptor.getLanceTable().getLance_dataset_uri());
            }
            Assertions.assertEquals(Set.of(1L, 2L), nestedVersions);
            Assertions.assertEquals(Set.of("/warehouse/team/project/events.lance",
                    "/warehouse/team/project/events.lance/tree/dev"), nestedLocations);

            Assertions.assertThrows(SemanticException.class, () -> planQuery("SELECT new_name FROM " + table
                    + " FOR VERSION AS OF 1"));
            Assertions.assertThrows(SemanticException.class, () -> planQuery("SELECT * FROM " + table
                    + " FOR TIMESTAMP AS OF '2025-01-01 01:00:00'"));
            Assertions.assertThrows(SemanticException.class, () -> planQuery("SELECT * FROM " + table + " FOR VERSION ALL"));
        } finally {
            state.setMetadataMgr(original);
            state.getCatalogMgr().dropCatalog(new DropCatalogStmt(catalog));
        }
    }

    @Test
    public void preparedStatementReResolvesMovedTagOnReExecute() throws Exception {
        String catalog = "lance_prepare_tag";
        Map<String, String> properties = Map.of("type", "lance", "lance.catalog.warehouse", "/warehouse");
        GlobalStateMgr state = connectContext.getGlobalStateMgr();
        state.getCatalogMgr().createCatalog("lance", catalog, "", properties);
        MetadataMgr original = state.getMetadataMgr();
        boolean prevPrepare = connectContext.getSessionVariable().isEnablePrepareStmt();
        try {
            AtomicReference<String> releaseDesc = new AtomicReference<>(description(1, "id"));
            LanceDirectoryCatalog directory = mock(LanceDirectoryCatalog.class);
            when(directory.listTables("/warehouse", "{}")).thenReturn("[\"events\"]");
            when(directory.describeTable("/warehouse", "{}", "events", null, "release"))
                    .thenAnswer(inv -> releaseDesc.get());

            MockedMetadataMgr metadata = new MockedMetadataMgr(state.getLocalMetastore(), state.getConnectorMgr());
            metadata.registerMockedMetadata(catalog, new LanceMetadata(catalog, properties, directory));
            state.setMetadataMgr(metadata);

            connectContext.getSessionVariable().setEnablePrepareStmt(true);
            String prepareSql = "PREPARE lance_tag_stmt FROM SELECT id FROM " + catalog
                    + ".`default`.events FOR VERSION AS OF 'release'";
            StatementBase parsed = SqlParser.parse(prepareSql, connectContext.getSessionVariable()).get(0);
            PrepareStmt prepareStmt = (PrepareStmt) parsed;
            prepareStmt.setOrigStmt(new OriginStatement(prepareSql, 0));
            resetQuery();
            connectContext.getState().reset();
            new StmtExecutor(connectContext, prepareStmt).execute();
            Assertions.assertFalse(connectContext.getState().isError(), connectContext.getState().getErrorMessage());

            ExecPlan firstPlan = executePrepared(prepareStmt);
            Assertions.assertEquals(1L, firstPlan.getDescTbl().toThrift().getTableDescriptors()
                    .get(0).getLanceTable().getLance_dataset_version());

            // Retarget tag to version 2 and simulate a new query metadata instance.
            releaseDesc.set(description(2, "id"));
            metadata.registerMockedMetadata(catalog, new LanceMetadata(catalog, properties, directory));
            ExecPlan secondPlan = executePrepared(prepareStmt);
            Assertions.assertEquals(2L, secondPlan.getDescTbl().toThrift().getTableDescriptors()
                    .get(0).getLanceTable().getLance_dataset_version());
        } finally {
            connectContext.removePreparedStmt("lance_tag_stmt");
            connectContext.getSessionVariable().setEnablePrepareStmt(prevPrepare);
            state.setMetadataMgr(original);
            state.getCatalogMgr().dropCatalog(new DropCatalogStmt(catalog));
        }
    }

    @Test
    public void insertSelectAutoRefreshPreservesHistoricalVersion() throws Exception {
        String catalog = "lance_insert_refresh";
        Map<String, String> properties = Map.of("type", "lance", "lance.catalog.warehouse", "/warehouse");
        GlobalStateMgr state = connectContext.getGlobalStateMgr();
        state.getCatalogMgr().createCatalog("lance", catalog, "", properties);
        MetadataMgr original = state.getMetadataMgr();
        boolean prevAutoRefresh = connectContext.getSessionVariable().isEnableInsertSelectExternalAutoRefresh();
        try {
            AtomicReference<Long> latestVersion = new AtomicReference<>(1L);
            LanceDirectoryCatalog directory = mock(LanceDirectoryCatalog.class);
            when(directory.listTables("/warehouse", "{}")).thenReturn("[\"events\"]");
            when(directory.describeTable("/warehouse", "{}", "events"))
                    .thenAnswer(inv -> description(latestVersion.get(), "id"));
            when(directory.describeTable("/warehouse", "{}", "events", "1", null))
                    .thenReturn(description(1, "old_id"));

            var loader = new LanceMetadata(catalog, properties, directory);
            var snapshots = new LanceSnapshotCache(Map.of(), loader::loadSnapshot, () -> 0, Runnable::run);
            var lanceMetadata = new LanceMetadata(catalog, properties, directory, snapshots);
            LanceTable initial = (LanceTable) lanceMetadata.getTable(null, "default", "events");
            Assertions.assertTrue(initial.isExternalTableWithFileSystem());
            Assertions.assertEquals(1L, initial.getDatasetVersion());

            MockedMetadataMgr metadata = new MockedMetadataMgr(state.getLocalMetastore(), state.getConnectorMgr());
            metadata.registerMockedMetadata(catalog, lanceMetadata);
            state.setMetadataMgr(metadata);

            connectContext.getSessionVariable().setEnableInsertSelectExternalAutoRefresh(true);
            latestVersion.set(2L);

            // Historical INSERT ... SELECT must preserve version 1 and its historical schema (old_id).
            ExecPlan historicalInsert = planQuery("INSERT INTO test.t0 (v1) SELECT old_id FROM "
                    + catalog + ".`default`.events FOR VERSION AS OF 1");
            long historicalVer = historicalInsert.getDescTbl().toThrift().getTableDescriptors().stream()
                    .filter(td -> td.isSetLanceTable())
                    .findFirst().orElseThrow()
                    .getLanceTable().getLance_dataset_version();
            Assertions.assertEquals(1L, historicalVer);
            // Only the initial cache warm-up may have read the latest schema.
            verify(directory).describeTable("/warehouse", "{}", "events");

            // Unversioned INSERT ... SELECT auto-refreshes past the cached snapshot to version 2.
            ExecPlan latestInsert = planQuery("INSERT INTO test.t0 (v1) SELECT id FROM "
                    + catalog + ".`default`.events");
            long refreshedVer = latestInsert.getDescTbl().toThrift().getTableDescriptors().stream()
                    .filter(td -> td.isSetLanceTable())
                    .findFirst().orElseThrow()
                    .getLanceTable().getLance_dataset_version();
            Assertions.assertEquals(2L, refreshedVer);
        } finally {
            connectContext.getSessionVariable().setEnableInsertSelectExternalAutoRefresh(prevAutoRefresh);
            state.setMetadataMgr(original);
            state.getCatalogMgr().dropCatalog(new DropCatalogStmt(catalog));
        }
    }

    private ExecPlan executePrepared(PrepareStmt prepareStmt) {
        resetQuery();
        ExecuteStmt execute = new ExecuteStmt(prepareStmt.getName(), List.of());
        Analyzer.analyze(execute, connectContext);
        PrepareStmt toExecute = connectContext.getPreparedStmt(prepareStmt.getName()).getStmtToExecute(connectContext);
        return PrepareStmtPlanner.plan(execute, toExecute.assignValues(execute.getParamsExpr()), connectContext);
    }

    private void resetQuery() {
        connectContext.setQueryId(UUIDUtil.genUUID());
        connectContext.setExecutionId(UUIDUtil.toTUniqueId(connectContext.getQueryId()));
        connectContext.setThreadLocalInfo();
    }

    private ExecPlan planQuery(String sql) throws Exception {
        // Time travel is supported in SELECT; getExecPlan also tries to create a view from the SQL.
        resetQuery();
        return StatementPlanner.plan(SqlParser.parse(sql, connectContext.getSessionVariable()).get(0), connectContext);
    }

    private static String description(long version, String column) {
        return description("/warehouse/events.lance", version, column);
    }

    private static String description(String location, long version, String column) {
        return """
                {"location":"%s","version":%d,"schema":{"fields":[
                {"name":"%s","nullable":true,"type":{"name":"int","bitWidth":64,"isSigned":true},"children":[]}]}}
                """.formatted(location, version, column);
    }
}
