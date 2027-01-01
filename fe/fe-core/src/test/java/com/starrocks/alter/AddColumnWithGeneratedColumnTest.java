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
import com.starrocks.catalog.OlapTable;
import com.starrocks.qe.DDLStmtExecutor;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.RunMode;
import com.starrocks.sql.ast.AlterTableStmt;
import com.starrocks.utframe.TestWithFeService;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Comparator;
import java.util.List;
import java.util.stream.Collectors;

/**
 * Ordinary columns added to a table that has generated columns are placed before them, by ADD COLUMN c and by
 * ADD COLUMN (...) alike. That placement alone must not turn a fast schema evolution add into a schema change
 * job that rewrites every tablet.
 */
public class AddColumnWithGeneratedColumnTest extends TestWithFeService {
    private String dbName;
    private int tableSuffix;

    @Override
    protected void runBeforeAll() throws Exception {
        dbName = getClass().getSimpleName().toLowerCase();
        createDatabase(dbName);
        connectContext.setDatabase(dbName);
    }

    private OlapTable newTable(String keys) throws Exception {
        String tableName = "t" + tableSuffix++;
        String lakeProperty = runMode == RunMode.SHARED_DATA ? ", 'cloud_native_fast_schema_evolution_v2' = 'true'" : "";
        createTable("CREATE TABLE " + dbName + "." + tableName + " (k1 INT NOT NULL, v1 VARCHAR(64), "
                + "g1 BIGINT NULL AS (k1 + 1)) " + keys + " "
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1 PROPERTIES ('replication_num' = '1', "
                + "'fast_schema_evolution' = 'true'" + lakeProperty + ")");
        return (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(dbName, tableName);
    }

    private void execute(OlapTable table, String clauses) throws Exception {
        DDLStmtExecutor.execute(
                (AlterTableStmt) parseAndAnalyzeStmt("ALTER TABLE " + dbName + "." + table.getName() + " " + clauses),
                connectContext);
    }

    private List<String> columnNames(OlapTable table) {
        return table.getBaseSchema().stream().map(Column::getName).collect(Collectors.toList());
    }

    private AlterJobV2 latestJob(OlapTable table) {
        return GlobalStateMgr.getCurrentState().getSchemaChangeHandler().getAlterJobsV2().values().stream()
                .filter(job -> job.getTableId() == table.getId())
                .max(Comparator.comparingLong(AlterJobV2::getJobId))
                .orElseThrow();
    }

    // Fast schema evolution applies the change in the statement and records an already finished job; a schema
    // change job that rewrites data is still pending when the statement returns.
    private void assertFast(OlapTable table) {
        Assertions.assertEquals(AlterJobV2.JobState.FINISHED, latestJob(table).getJobState());
        Assertions.assertEquals(OlapTable.OlapTableState.NORMAL, table.getState());
    }

    private void assertFastAdds(String keys) throws Exception {
        OlapTable table = newTable(keys);

        execute(table, "ADD COLUMN v2 VARCHAR(64) NULL");
        assertFast(table);
        Assertions.assertEquals(List.of("k1", "v1", "v2", "g1"), columnNames(table));

        execute(table, "ADD COLUMN (v3 INT, v4 INT)");
        assertFast(table);
        Assertions.assertEquals(List.of("k1", "v1", "v2", "v3", "v4", "g1"), columnNames(table));
        Assertions.assertTrue(table.getColumn("g1").isGeneratedColumn());
    }

    @Test
    public void testAddOrdinaryColumnsToDuplicateKeyTableIsFast() throws Exception {
        assertFastAdds("DUPLICATE KEY(k1)");
    }

    @Test
    public void testAddOrdinaryColumnsToPrimaryKeyTableIsFast() throws Exception {
        assertFastAdds("PRIMARY KEY(k1)");
    }

    @Test
    public void testAddGeneratedColumnStillRewrites() throws Exception {
        OlapTable table = newTable("DUPLICATE KEY(k1)");

        // Existing rows need the new expression computed, so this stays a schema change job.
        execute(table, "ADD COLUMN g2 BIGINT NULL AS (k1 + 2)");
        Assertions.assertFalse(latestJob(table).getJobState().isFinalState());
    }
}
