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

package com.starrocks.scheduler.history;

import com.google.common.collect.Lists;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.PartitionInfo;
import com.starrocks.common.Config;
import com.starrocks.common.util.FrontendDaemon;
<<<<<<< HEAD
=======
import com.starrocks.common.util.PropertyAnalyzer;
import com.starrocks.extension.ExtensionManager;
>>>>>>> 0c43f6c368d... [BugFix][RB-2638] Keep flat JSON off on _statistics_.loads_history (#73678)
import com.starrocks.load.loadv2.LoadsHistorySyncer;
import com.starrocks.load.rejected.RejectedRecordsTable;
import com.starrocks.qe.SimpleExecutor;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.statistic.columns.ExternalPredicateColumnsStorage;
import com.starrocks.statistic.columns.PredicateColumnsStorage;
import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;

/**
 * Keeper:
 * 1. Create the table for the history storage
 * 2. Cleanup stale history
 */
public class TableKeeper {

    private static final Logger LOG = LogManager.getLogger(TableKeeper.class);

    /**
     * The table property that turns flat JSON off, for the CREATE TABLE of a table whose keeper keeps flat JSON off.
     * See {@link #disableFlatJson()}.
     */
    public static final String FLAT_JSON_DISABLED_PROPERTY =
            "'" + PropertyAnalyzer.PROPERTIES_FLAT_JSON_ENABLE + "' = 'false'";

    private final String databaseName;
    private final String tableName;
    private final String createTableSql;

    private final boolean tableCorrected = false;
    private final Supplier<Integer> ttlSupplier;
    // Whether the keeper keeps flat JSON off on its table, see disableFlatJson().
    private final boolean flatJsonOff;

    public TableKeeper(String database,
                       String table,
                       String createTable,
                       Supplier<Integer> ttlSupplier) {
        this(database, table, createTable, ttlSupplier, false);
    }

    public TableKeeper(String database,
                       String table,
                       String createTable,
                       Supplier<Integer> ttlSupplier,
                       boolean flatJsonOff) {
        this.databaseName = database;
        this.tableName = table;
        this.createTableSql = createTable;
        this.ttlSupplier = ttlSupplier;
        this.flatJsonOff = flatJsonOff;
    }

    public synchronized void run() {
        try {
            if (!checkDatabaseExists()) {
                LOG.warn("database not exists: {}", databaseName);
                return;
            }
            if (!checkTableExists()) {
                createTable();
                LOG.info("table created: {}", tableName);
            }
            if (checkTableExists()) {
                // First: it handles its own failures, so one in the corrections below cannot keep it from running.
                disableFlatJson();
                correctTable();
                changeTTL();
            }
        } catch (Exception e) {
            LOG.error("error happens in Keeper: {}", e.getMessage(), e);
        }
    }

    /**
     * Is the table ready for insert
     */
    public synchronized boolean isReady() {
        return checkDatabaseExists() && checkTableExists();
    }

    public boolean checkDatabaseExists() {
        return GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(databaseName) != null;
    }

    public boolean checkTableExists() {
        return GlobalStateMgr.getCurrentState().getLocalMetastore().mayGetTable(databaseName, tableName).isPresent();
    }

    public void createTable() {
        SimpleExecutor.getRepoExecutor().executeDDL(createTableSql);
    }

    public void correctTable() {
        int expectedReplicationNum =
                GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getSystemTableExpectedReplicationNum();
        int replica = GlobalStateMgr.getCurrentState()
                .getLocalMetastore().mayGetTable(databaseName, tableName)
                .map(tbl -> ((OlapTable) tbl).getPartitionInfo().getMinReplicationNum())
                .orElse((short) 1);

        if (replica != expectedReplicationNum) {
            String sql = alterTableReplicas(expectedReplicationNum);
            if (StringUtils.isNotEmpty(sql)) {
                SimpleExecutor.getRepoExecutor().executeDDL(sql);
            }
            LOG.info("changed replication_number of table {} from {} to {}",
                    tableName, replica, expectedReplicationNum);
        }
    }

    public void changeTTL() {
        if (ttlSupplier == null) {
            return;
        }
        Optional<OlapTable> table = mayGetTable();
        if (table.isEmpty()) {
            return;
        }
        OlapTable olapTable = table.get();
        int currentTTLNumber = olapTable.getTableProperty().getPartitionTTLNumber();
        int expectedTTLDays = ttlSupplier.get();
        if (currentTTLNumber == expectedTTLDays || expectedTTLDays == 0) {
            return;
        }
        String sql = alterTableTTL(expectedTTLDays);
        try {
            SimpleExecutor.getRepoExecutor().executeDDL(sql);
            LOG.info("change table {}.{} TTL from {} to {}",
                    databaseName, tableName, currentTTLNumber, expectedTTLDays);
        } catch (Throwable e) {
            LOG.warn("change table TTL failed", e);
        }
    }

    /**
     * Turns flat JSON off on the table of a keeper created with flatJsonOff, when the table has a JSON column and no
     * flat_json property of its own.
     *
     * <p>Without a flat_json property a table follows the flat JSON settings in be.conf. loads_history.runtime_details
     * keys its backends maps by load id, so every INSERT and broker load adds new keys. Under loose settings
     * (json_flat_sparsity_factor 0, json_flat_column_max 0) each key becomes a sub-column, and the compaction of a day
     * partition, which keeps the union of its inputs' sub-columns, grows with every load until it runs out of memory.
     * Nothing reads those columns by path, so flat JSON buys them nothing. Such a table gets
     * {@link #FLAT_JSON_DISABLED_PROPERTY} in its CREATE TABLE; this corrects the tables created before that. A table
     * with a flat_json property, such as one a user set with ALTER TABLE, is left as it is.
     */
    public void disableFlatJson() {
        if (!flatJsonOff) {
            return;
        }
        Optional<OlapTable> table = mayGetTable();
        if (table.isEmpty()) {
            return;
        }
        OlapTable olapTable = table.get();
        if (olapTable.containsFlatJsonConfig() ||
                olapTable.getBaseSchema().stream().noneMatch(column -> column.getType().isJsonType())) {
            return;
        }
        if (olapTable.getState() != OlapTable.OlapTableState.NORMAL) {
            // An ALTER is running, e.g. on a shared-data table the one an earlier round issued: it would refuse
            // another. Try again in the next round.
            return;
        }
        String sql = String.format("ALTER TABLE %s.%s SET (%s)", databaseName, tableName, FLAT_JSON_DISABLED_PROPERTY);
        try {
            SimpleExecutor.getRepoExecutor().executeDDL(sql);
            // A shared-data table takes the property when the alter job this started finishes.
            LOG.info("issued ALTER TABLE to turn flat json off on table {}.{}", databaseName, tableName);
        } catch (Throwable e) {
            LOG.warn("failed to turn flat json off on table {}.{}", databaseName, tableName, e);
        }
    }

    @VisibleForTesting
    public boolean keepsFlatJsonOff() {
        return flatJsonOff;
    }

    private Optional<OlapTable> mayGetTable() {
        return GlobalStateMgr.getCurrentState()
                .getLocalMetastore().mayGetTable(databaseName, tableName)
                .flatMap(x -> Optional.of((OlapTable) x));
    }

    private String alterTableReplicas(int replicationNum) {
        Optional<OlapTable> table = mayGetTable();
        if (table.isEmpty()) {
            return "";
        }
        PartitionInfo partitionInfo = table.get().getPartitionInfo();
        if (partitionInfo.isRangePartition()) {
            String sql1 = String.format("ALTER TABLE %s.%s MODIFY PARTITION(*) SET ('replication_num'='%d');",
                    databaseName, tableName, replicationNum);
            String sql2 = String.format("ALTER TABLE %s.%s SET ('default.replication_num'='%d');",
                    databaseName, tableName, replicationNum);
            return sql1 + sql2;
        } else {
            return String.format("ALTER TABLE %s.%s SET ('replication_num'='%d')",
                    databaseName, tableName, replicationNum);
        }
    }

    private String alterTableTTL(int days) {
        return String.format("ALTER TABLE %s.%s SET ('partition_live_number' = '%d') ", databaseName, tableName, days);
    }

    public String getDatabaseName() {
        return databaseName;
    }

    public String getTableName() {
        return tableName;
    }

    public String getCreateTableSql() {
        return createTableSql;
    }

    public boolean isTableCorrected() {
        return tableCorrected;
    }

    public static TableKeeperDaemon startDaemon() {
        TableKeeperDaemon daemon = TableKeeperDaemon.getInstance();
        daemon.start();
        return daemon;
    }

    /**
     * The daemon thread running the TableKeeper
     */
    public static class TableKeeperDaemon extends FrontendDaemon {

        private static final TableKeeperDaemon INSTANCE = new TableKeeperDaemon();
        private final List<TableKeeper> keeperList = Lists.newArrayList();

        TableKeeperDaemon() {
            super("table-keeper", Config.table_keeper_interval_second * 1000L);

            keeperList.add(TaskRunHistoryTable.createKeeper());
            keeperList.add(LoadsHistorySyncer.createKeeper());
            keeperList.add(com.starrocks.lake.TabletWriteLogHistorySyncer.createKeeper());
            keeperList.add(PredicateColumnsStorage.createKeeper());
            keeperList.add(ExternalPredicateColumnsStorage.createKeeper());
            keeperList.add(RejectedRecordsTable.createKeeper());
            // TODO: add FileListPipeRepo
            // TODO: add statistic table
        }

        public static TableKeeperDaemon getInstance() {
            return INSTANCE;
        }

        @Override
        protected void runAfterCatalogReady() {
            if (!GlobalStateMgr.getCurrentState().isLeader()) {
                return;
            }
            setInterval(Config.table_keeper_interval_second * 1000L);

            for (TableKeeper keeper : keeperList) {
                try {
                    keeper.run();
                } catch (Exception e) {
                    LOG.warn("error in TableKeeper: ", e);
                }
            }
        }
    }
}
