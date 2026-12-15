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

package com.starrocks.alter;

import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.MaterializedIndexMeta;
import com.starrocks.catalog.OlapTable;
import com.starrocks.common.Config;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.qe.DDLStmtExecutor;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.RunMode;
import com.starrocks.sql.ast.AlterTableStmt;
import com.starrocks.thrift.TStorageType;
import com.starrocks.type.IntegerType;
import com.starrocks.utframe.TestWithFeService;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

public class AddColumnIfNotExistsTest extends TestWithFeService {
    private String dbName;
    private int tableSuffix;

    @Override
    protected void runBeforeAll() throws Exception {
        dbName = getClass().getSimpleName().toLowerCase();
        createDatabase(dbName);
        connectContext.setDatabase(dbName);
    }

    private OlapTable newTable() throws Exception {
        return newTable("k1 INT, v1 INT DEFAULT '1', v2 INT");
    }

    private OlapTable newTable(String columns) throws Exception {
        return newTable(columns, "DUPLICATE KEY(k1)");
    }

    private OlapTable newTable(String columns, String keys) throws Exception {
        return newTable(columns, keys, "");
    }

    private OlapTable newTable(String columns, String keys, String extraProperties) throws Exception {
        String tableName = "t" + tableSuffix++;
        String lakeProperty = runMode == RunMode.SHARED_DATA ? ", 'cloud_native_fast_schema_evolution_v2' = 'true'" : "";
        createTable("CREATE TABLE " + dbName + "." + tableName + " (" + columns + ") " + keys + " "
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1 PROPERTIES ('replication_num' = '1', "
                + "'fast_schema_evolution' = 'true'" + lakeProperty + extraProperties + ")");
        return (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(dbName, tableName);
    }

    private AlterTableStmt analyze(OlapTable table, String clauses) throws Exception {
        return (AlterTableStmt) parseAndAnalyzeStmt("ALTER TABLE " + dbName + "." + table.getName() + " " + clauses);
    }

    private void execute(OlapTable table, String clauses) throws Exception {
        DDLStmtExecutor.execute(analyze(table, clauses), connectContext);
    }

    private List<String> columnNames(OlapTable table) {
        return table.getBaseSchema().stream().map(Column::getName).collect(Collectors.toList());
    }

    private void mutateTable(OlapTable table, Runnable mutation) {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbName);
        Locker locker = new Locker();
        locker.lockTableWithIntensiveDbLock(db.getId(), table.getId(), LockType.WRITE);
        try {
            mutation.run();
        } finally {
            locker.unLockTableWithIntensiveDbLock(db.getId(), table.getId(), LockType.WRITE);
        }
    }

    private long jobCount(OlapTable table) {
        return GlobalStateMgr.getCurrentState().getSchemaChangeHandler().getAlterJobsV2().values().stream()
                .filter(job -> job.getTableId() == table.getId()).count();
    }

    private void assertNoChange(OlapTable table, String clauses) throws Exception {
        List<Column> originalSchema = new ArrayList<>(table.getBaseSchema());
        MaterializedIndexMeta indexMeta = table.getIndexMetaByMetaId(table.getBaseIndexMetaId());
        long schemaId = indexMeta.getSchemaId();
        int schemaVersion = indexMeta.getSchemaVersion();
        int maxUniqueId = table.getMaxColUniqueId();
        long jobs = jobCount(table);
        execute(table, clauses);
        Assertions.assertEquals(originalSchema, table.getBaseSchema());
        Assertions.assertEquals(schemaId, indexMeta.getSchemaId());
        Assertions.assertEquals(schemaVersion, indexMeta.getSchemaVersion());
        Assertions.assertEquals(maxUniqueId, table.getMaxColUniqueId());
        Assertions.assertEquals(jobs, jobCount(table));
        Assertions.assertEquals(OlapTable.OlapTableState.NORMAL, table.getState());
    }

    @Test
    public void testExistingColumnAndCaseInsensitiveName() throws Exception {
        OlapTable table = newTable();
        assertNoChange(table, "ADD COLUMN IF NOT EXISTS V1 BIGINT DEFAULT '9' AFTER v2");
        Assertions.assertEquals(IntegerType.INT, table.getColumn("v1").getType());
        Assertions.assertEquals("1", table.getColumn("v1").getDefaultValue());
        Assertions.assertEquals(List.of("k1", "v1", "v2"), columnNames(table));
        assertNoChange(table, "ADD COLUMN IF NOT EXISTS v1 INT");
    }

    @Test
    public void testNewColumnPositionDefaultAndRepeatedExecution() throws Exception {
        OlapTable table = newTable();
        String clause = "ADD COLUMN IF NOT EXISTS v3 INT NOT NULL DEFAULT '7' AFTER k1";
        execute(table, clause);
        Assertions.assertEquals(List.of("k1", "v3", "v1", "v2"), columnNames(table));
        Assertions.assertEquals("7", table.getColumn("v3").getDefaultValue());
        Assertions.assertFalse(table.getColumn("v3").isAllowNull());
        assertNoChange(table, clause);
    }

    @Test
    public void testMultiColumnClauseSkipsEachExistingName() throws Exception {
        OlapTable table = newTable();
        String clause = "ADD COLUMN IF NOT EXISTS (V1 BIGINT, v3 INT DEFAULT '3', V3 BIGINT, v4 INT DEFAULT '4')";
        execute(table, clause);
        Assertions.assertEquals(List.of("k1", "v1", "v2", "v3", "v4"), columnNames(table));
        Assertions.assertEquals(IntegerType.INT, table.getColumn("v3").getType());
        Assertions.assertEquals("3", table.getColumn("v3").getDefaultValue());
        Assertions.assertEquals("4", table.getColumn("v4").getDefaultValue());
        assertNoChange(table, clause);
    }

    @Test
    public void testMultipleClausesSeePendingSchema() throws Exception {
        OlapTable table = newTable();
        execute(table, "ADD COLUMN IF NOT EXISTS v1 BIGINT, ADD COLUMN IF NOT EXISTS v3 INT DEFAULT '3', "
                + "ADD COLUMN IF NOT EXISTS V3 BIGINT, ADD COLUMN IF NOT EXISTS (V3 BIGINT, v4 INT)");
        Assertions.assertEquals(List.of("k1", "v1", "v2", "v3", "v4"), columnNames(table));
        Assertions.assertEquals(IntegerType.INT, table.getColumn("v3").getType());
        Assertions.assertEquals("3", table.getColumn("v3").getDefaultValue());
        assertNoChange(table, "ADD COLUMN IF NOT EXISTS v3 INT, ADD COLUMN IF NOT EXISTS (v1 INT, V4 BIGINT)");
    }

    @Test
    public void testSkippedClauseDoesNotHideSiblingChangeOrError() throws Exception {
        OlapTable table = newTable();
        execute(table, "ADD COLUMN IF NOT EXISTS v1 BIGINT, DROP COLUMN v2");
        Assertions.assertEquals(List.of("k1", "v1"), columnNames(table));
        Assertions.assertThrows(Exception.class,
                () -> execute(table, "ADD COLUMN IF NOT EXISTS v1 INT, DROP COLUMN missing_column"));
        Assertions.assertEquals(List.of("k1", "v1"), columnNames(table));
    }

    @Test
    public void testNoClauseKeepsDuplicateErrors() throws Exception {
        OlapTable table = newTable();
        Assertions.assertThrows(Exception.class, () -> execute(table, "ADD COLUMN v1 INT DEFAULT '1'"));
        Assertions.assertThrows(Exception.class, () -> execute(table, "ADD COLUMN (v1 INT, v3 INT)"));
        Assertions.assertThrows(Exception.class,
                () -> execute(table, "ADD COLUMN v3 INT, ADD COLUMN V3 BIGINT"));
        Assertions.assertNull(table.getColumn("v3"));
        Assertions.assertEquals(List.of("k1", "v1", "v2"), columnNames(table));
    }

    @Test
    public void testInvalidTargetAndPositionRemainErrors() throws Exception {
        OlapTable table = newTable();
        Exception positionError = Assertions.assertThrows(Exception.class,
                () -> execute(table, "ADD COLUMN IF NOT EXISTS v1 INT AFTER missing_column"));
        Assertions.assertTrue(positionError.getMessage().contains("missing_column"));
        Exception indexError = Assertions.assertThrows(Exception.class,
                () -> execute(table, "ADD COLUMN IF NOT EXISTS v1 INT TO missing_rollup"));
        Assertions.assertTrue(indexError.getMessage().contains("missing_rollup"));
        Assertions.assertThrows(Exception.class,
                () -> execute(table, "ADD COLUMN IF NOT EXISTS v1 INT TO " + table.getName()));
        Assertions.assertEquals(List.of("k1", "v1", "v2"), columnNames(table));
    }

    @Test
    public void testRollupChecksTheTargetSchema() throws Exception {
        OlapTable table = newTable();
        long rollupId = GlobalStateMgr.getCurrentState().getNextId();
        List<Column> rollupSchema = new ArrayList<>(table.getBaseSchema().subList(0, 2));
        mutateTable(table, () -> table.setIndexMeta(rollupId, "r1", rollupSchema, 0, 0, (short) 1,
                TStorageType.COLUMN, table.getKeysType()));
        assertNoChange(table, "ADD COLUMN IF NOT EXISTS V1 BIGINT TO r1");
        // A column absent from the rollup still follows the existing ADD rules, including base-column conflicts.
        Assertions.assertThrows(Exception.class,
                () -> execute(table, "ADD COLUMN IF NOT EXISTS v2 INT TO r1"));
        Assertions.assertEquals(rollupSchema, table.getSchemaByIndexMetaId(rollupId));
    }

    @Test
    public void testExistingGeneratedColumnDoesNotCreateJob() throws Exception {
        OlapTable table = newTable("k1 INT, v1 INT, g1 BIGINT AS (v1 + 1)");
        assertNoChange(table, "ADD COLUMN IF NOT EXISTS g1 BIGINT AS (v1 + 1)");
        assertNoChange(table, "ADD COLUMN IF NOT EXISTS (g1 BIGINT AS (v1 + 1))");
        execute(table, "ADD COLUMN IF NOT EXISTS g1 BIGINT AS (v1 + 1), ADD COLUMN IF NOT EXISTS v2 INT");
        Assertions.assertEquals(List.of("k1", "v1", "v2", "g1"), columnNames(table));
        Assertions.assertTrue(table.getColumn("g1").isGeneratedColumn());
    }

    @Test
    public void testSkippedStatementAppliesNoProperties() throws Exception {
        // Applying the bloom filter would start a schema change job although no column is added.
        OlapTable table = newTable();
        assertNoChange(table, "ADD COLUMN IF NOT EXISTS v1 INT PROPERTIES ('bloom_filter_columns' = 'k1')");
        assertNoChange(table, "ADD COLUMN IF NOT EXISTS (V1 BIGINT, v2 INT) PROPERTIES ('bloom_filter_columns' = 'k1')");
        Assertions.assertNull(table.getBfColumnNames());

        // Rerunning an applied statement restates the same bloom filter, which used to fail with
        // "Bloom filter index has no change".
        OlapTable applied = newTable("k1 INT, v1 INT DEFAULT '1', v2 INT", "DUPLICATE KEY(k1)",
                ", 'bloom_filter_columns' = 'k1'");
        assertNoChange(applied, "ADD COLUMN IF NOT EXISTS v1 INT PROPERTIES ('bloom_filter_columns' = 'k1')");
        assertNoChange(applied, "ADD COLUMN IF NOT EXISTS v2 INT, "
                + "ADD COLUMN IF NOT EXISTS (V1 BIGINT) PROPERTIES ('bloom_filter_columns' = 'k1')");
        Assertions.assertEquals(Set.of("k1"), applied.getBfColumnNames());
    }

    @Test
    public void testPropertiesStillApplyWhenAnotherColumnIsAdded() throws Exception {
        // Both run modes share the PROPERTIES handling; this case also runs the resulting schema change job to
        // completion, which the background scheduler does for shared-nothing jobs in this harness.
        Assumptions.assumeTrue(runMode == RunMode.SHARED_NOTHING);
        OlapTable table = newTable();
        // PROPERTIES belong to the statement, so skipping the clause that carries them does not drop them.
        // Adding v3 alone is a metadata-only change; the bloom filter change makes it a schema change job.
        execute(table, "ADD COLUMN IF NOT EXISTS v3 INT, "
                + "ADD COLUMN IF NOT EXISTS v1 INT PROPERTIES ('bloom_filter_columns' = 'k1')");
        waitForAlterJobs(table);
        Assertions.assertEquals(List.of("k1", "v1", "v2", "v3"), columnNames(table));
        Assertions.assertEquals(Set.of("k1"), table.getBfColumnNames());
    }

    private void waitForAlterJobs(OlapTable table) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 120_000L;
        while (!GlobalStateMgr.getCurrentState().getSchemaChangeHandler()
                .getUnfinishedAlterJobV2ByTableId(table.getId()).isEmpty()
                || table.getState() != OlapTable.OlapTableState.NORMAL) {
            Assertions.assertTrue(System.currentTimeMillis() < deadline,
                    "schema change job on " + table.getName() + " did not finish");
            Thread.sleep(100);
        }
    }

    @Test
    public void testRechecksMetadataAfterAnalysis() throws Exception {
        OlapTable table = newTable();
        AlterTableStmt delayedStatement = analyze(table, "ADD COLUMN IF NOT EXISTS v3 BIGINT DEFAULT '9'");
        // Another ALTER commits after analysis but before the delayed statement obtains the table WRITE lock.
        execute(table, "ADD COLUMN v3 INT DEFAULT '3'");
        long jobs = jobCount(table);
        DDLStmtExecutor.execute(delayedStatement, connectContext);
        Assertions.assertEquals(jobs, jobCount(table));
        Assertions.assertEquals(IntegerType.INT, table.getColumn("v3").getType());
        Assertions.assertEquals("3", table.getColumn("v3").getDefaultValue());
    }

    @Test
    public void testInvalidDefinitionsRemainErrors() throws Exception {
        OlapTable duplicate = newTable();
        Exception aggregationError = Assertions.assertThrows(Exception.class,
                () -> execute(duplicate, "ADD COLUMN IF NOT EXISTS v1 INT SUM DEFAULT '0'"));
        Assertions.assertTrue(aggregationError.getMessage().contains("Duplicate data model"));
        OlapTable aggregate = newTable("k1 INT, v1 INT SUM DEFAULT '0'", "AGGREGATE KEY(k1)");
        Exception defaultError = Assertions.assertThrows(Exception.class,
                () -> execute(aggregate, "ADD COLUMN IF NOT EXISTS v1 INT SUM DEFAULT '1'"));
        Assertions.assertTrue(defaultError.getMessage().contains("must be zero"));
        OlapTable unique = newTable("k1 INT, v1 INT", "UNIQUE KEY(k1)");
        Assertions.assertThrows(Exception.class,
                () -> execute(unique, "ADD COLUMN IF NOT EXISTS v1 INT SUM DEFAULT '0'"));
        OlapTable primary = newTable("k1 INT, v1 INT", "PRIMARY KEY(k1)");
        Assertions.assertThrows(Exception.class,
                () -> execute(primary, "ADD COLUMN IF NOT EXISTS k1 INT KEY DEFAULT '0'"));
        // LakeTable derives fast schema evolution from shared-data configuration, not this table property.
        if (runMode == RunMode.SHARED_NOTHING) {
            mutateTable(duplicate, () -> duplicate.setUseFastSchemaEvolution(false));
            Exception complexDefaultError = Assertions.assertThrows(Exception.class,
                    () -> execute(duplicate, "ADD COLUMN IF NOT EXISTS v1 ARRAY<INT> DEFAULT [1, 2]"));
            Assertions.assertTrue(complexDefaultError.getMessage().contains("require fast schema evolution"));
        } else {
            assertNoChange(duplicate, "ADD COLUMN IF NOT EXISTS v1 ARRAY<INT> DEFAULT [1, 2]");
        }
        assertNoChange(duplicate, "ADD COLUMN IF NOT EXISTS v1 INT");
    }

    @Test
    public void testAggregateImplicitKeyConfigurationRemainsEnforced() throws Exception {
        OlapTable table = newTable("k1 INT, v1 INT SUM DEFAULT '0'", "AGGREGATE KEY(k1)");
        boolean oldAllowImplicitKey = Config.allow_implicit_key_column_in_agg_add_column;
        Config.allow_implicit_key_column_in_agg_add_column = false;
        try {
            Exception definitionError = Assertions.assertThrows(Exception.class,
                    () -> execute(table, "ADD COLUMN IF NOT EXISTS k1 INT"));
            Assertions.assertTrue(definitionError.getMessage().contains("allow_implicit_key_column_in_agg_add_column"));
            Assertions.assertThrows(Exception.class,
                    () -> execute(table, "ADD COLUMN IF NOT EXISTS (k1 INT KEY, new_key INT)"));
            Assertions.assertNull(table.getColumn("new_key"));
            assertNoChange(table, "ADD COLUMN IF NOT EXISTS k1 INT KEY");
            Config.allow_implicit_key_column_in_agg_add_column = true;
            assertNoChange(table, "ADD COLUMN IF NOT EXISTS k1 INT");
        } finally {
            Config.allow_implicit_key_column_in_agg_add_column = oldAllowImplicitKey;
        }
    }

    @Test
    public void testSkippedRangeKeyDoesNotRouteValueAdditionToRewrite() throws Exception {
        Assumptions.assumeTrue(runMode == RunMode.SHARED_DATA);
        boolean oldEnableRangeDistribution = Config.enable_range_distribution;
        Config.enable_range_distribution = true;
        try {
            String tableName = "t" + tableSuffix++;
            createTable("CREATE TABLE " + dbName + "." + tableName + " (k1 INT, v1 INT) DUPLICATE KEY(k1) "
                    + "ORDER BY(k1) PROPERTIES ('replication_num' = '1', 'fast_schema_evolution' = 'true', "
                    + "'cloud_native_fast_schema_evolution_v2' = 'true')");
            OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(dbName, tableName);
            Assertions.assertTrue(table.isRangeDistribution());
            assertNoChange(table, "ADD COLUMN IF NOT EXISTS k1 INT KEY");
            execute(table, "ADD COLUMN IF NOT EXISTS (k1 INT KEY, v2 INT)");
            execute(table, "ADD COLUMN IF NOT EXISTS k1 INT KEY, ADD COLUMN IF NOT EXISTS v3 INT");
            Assertions.assertEquals(List.of("k1", "v1", "v2", "v3"), columnNames(table));
            Assertions.assertTrue(GlobalStateMgr.getCurrentState().getSchemaChangeHandler().getAlterJobsV2().values().stream()
                    .filter(job -> job.getTableId() == table.getId())
                    .noneMatch(job -> job instanceof LakeRangeRewriteSchemaChangeJob));
            Assertions.assertEquals(OlapTable.OlapTableState.NORMAL, table.getState());
        } finally {
            Config.enable_range_distribution = oldEnableRangeDistribution;
        }
    }

    @Test
    public void testRunningSchemaChangeRemainsAnError() throws Exception {
        OlapTable table = newTable();
        AlterTableStmt statement = analyze(table, "ADD COLUMN IF NOT EXISTS v1 INT");
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbName);
        long jobs = jobCount(table);
        mutateTable(table, () -> table.setState(OlapTable.OlapTableState.SCHEMA_CHANGE));
        try {
            Assertions.assertThrows(Exception.class, () -> DDLStmtExecutor.execute(statement, connectContext));
            // Also cover a state transition after the dispatcher's initial state check, before its lock acquisition.
            Locker locker = new Locker();
            locker.lockTableWithIntensiveDbLock(db.getId(), table.getId(), LockType.WRITE);
            try {
                Assertions.assertThrows(Exception.class, () -> GlobalStateMgr.getCurrentState().getSchemaChangeHandler()
                        .analyzeAndCreateJob(statement.getAlterClauseList(), db, table));
            } finally {
                locker.unLockTableWithIntensiveDbLock(db.getId(), table.getId(), LockType.WRITE);
            }
            Assertions.assertEquals(jobs, jobCount(table));
            Assertions.assertEquals(List.of("k1", "v1", "v2"), columnNames(table));
        } finally {
            mutateTable(table, () -> table.setState(OlapTable.OlapTableState.NORMAL));
        }
    }
}
