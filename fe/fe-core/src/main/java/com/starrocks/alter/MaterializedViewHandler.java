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

// This file is based on code available under the Apache license here:
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/alter/MaterializedViewHandler.java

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

package com.starrocks.alter;

import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.HashDistributionInfo;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.MaterializedIndex.IndexState;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.OlapTable.OlapTableState;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.SyncMvDefinitionRecord;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.Tablet;
import com.starrocks.catalog.TabletInvertedIndex;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.ErrorReport;
import com.starrocks.common.FeConstants;
import com.starrocks.common.MetaNotFoundException;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.util.ListComparator;
import com.starrocks.common.util.PropertyAnalyzer;
import com.starrocks.common.util.concurrent.lock.AutoCloseableLock;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.persist.BatchDropInfo;
import com.starrocks.persist.DropInfo;
import com.starrocks.persist.EditLog;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.ShowResultSet;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.RunMode;
import com.starrocks.server.WarehouseManager;
import com.starrocks.sql.analyzer.AstToSQLBuilder;
import com.starrocks.sql.ast.AddRollupClause;
import com.starrocks.sql.ast.AggregateType;
import com.starrocks.sql.ast.AlterClause;
import com.starrocks.sql.ast.CancelAlterTableStmt;
import com.starrocks.sql.ast.CancelStmt;
import com.starrocks.sql.ast.CreateSyncMVStmt;
import com.starrocks.sql.ast.DropMaterializedViewStmt;
import com.starrocks.sql.ast.DropRollupClause;
import com.starrocks.sql.ast.KeysType;
import com.starrocks.sql.ast.MVColumnItem;
import com.starrocks.sql.ast.OriginStatement;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.warehouse.Warehouse;
import com.starrocks.warehouse.cngroup.ComputeResource;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;


/*
 * MaterializedViewHandler is responsible for ADD/DROP materialized view.
 * For compatible with older version, it is also responsible for ADD/DROP rollup.
 * In function level, the mv completely covers the rollup in the future.
 * In grammar level, there is some difference between mv and rollup.
 */
public class MaterializedViewHandler extends AlterHandler {
    private static final Logger LOG = LogManager.getLogger(MaterializedViewHandler.class);

    public MaterializedViewHandler() {
        super("materialized view");
    }

    // for batch submit rollup job, tableId -> jobId
    // keep table's not final state job size. The job size determine's table's state, = 0 means table is normal, otherwise is rollup
    private final Map<Long, Set<Long>> tableNotFinalStateJobMap = new ConcurrentHashMap<>();
    // keep table's running job,used for concurrency limit
    // table id -> set of running job ids
    private final Map<Long, Set<Long>> tableRunningJobMap = new ConcurrentHashMap<>();

    @Override
    protected void onStopped() {
        super.onStopped();
        // Leader-only concurrency gate, fully repopulated by runAlterJobV2 on the next
        // leadership. Clearing it also fixes a slot leak: a job that finished and was
        // expiry-removed by another leader while this node was a follower is removed from
        // alterJobsV2 by replay but never from this map, permanently consuming a per-table
        // slot and suspending new rollups on that table.
        // tableNotFinalStateJobMap is deliberately NOT cleared: replay maintains it, and it
        // drives the ROLLUP -> NORMAL table-state restore for jobs finished via replay.
        synchronized (tableRunningJobMap) {
            tableRunningJobMap.clear();
        }
    }

    @Override
    public void addAlterJobV2(AlterJobV2 alterJob) {
        super.addAlterJobV2(alterJob);
        addAlterJobV2ToTableNotFinalStateJobMap(alterJob);
    }

    protected void batchAddAlterJobV2(List<AlterJobV2> alterJobV2List) {
        for (AlterJobV2 alterJobV2 : alterJobV2List) {
            addAlterJobV2(alterJobV2);
        }
    }

    // return true iff job is actually added this time
    private void addAlterJobV2ToTableNotFinalStateJobMap(AlterJobV2 alterJobV2) {
        if (alterJobV2.isDone()) {
            LOG.info("try to add a final job({}) to a unfinal set. db: {}, tbl: {}",
                    alterJobV2.getJobId(), alterJobV2.getDbId(), alterJobV2.getTableId());
            return;
        }

        Long tableId = alterJobV2.getTableId();
        Long jobId = alterJobV2.getJobId();

        synchronized (tableNotFinalStateJobMap) {
            Set<Long> tableNotFinalStateJobIdSet =
                    tableNotFinalStateJobMap.computeIfAbsent(tableId, k -> new HashSet<>());
            tableNotFinalStateJobIdSet.add(jobId);
        }
    }

    /**
     * @param alterJobV2
     * @return true iif we really removed a job from tableNotFinalStateJobMap,
     * and there is no running job of this table
     * false otherwise.
     */
    private boolean removeAlterJobV2FromTableNotFinalStateJobMap(AlterJobV2 alterJobV2) {
        Long tableId = alterJobV2.getTableId();
        Long jobId = alterJobV2.getJobId();

        synchronized (tableNotFinalStateJobMap) {
            Set<Long> tableNotFinalStateJobIdset = tableNotFinalStateJobMap.get(tableId);
            if (tableNotFinalStateJobIdset == null) {
                // This could happen when this job is already removed before.
                // return false, so that we will not set table's to NORMAL again.
                return false;
            }
            tableNotFinalStateJobIdset.remove(jobId);
            if (tableNotFinalStateJobIdset.size() == 0) {
                tableNotFinalStateJobMap.remove(tableId);
                return true;
            }
            return false;
        }
    }

    /**
     * There are 2 main steps in this function.
     * Step1: validate the request.
     * Step1.1: semantic analysis: the name of olapTable must be same as the base table name in addMVClause.
     * Step1.2: base table validation: the status of base table and partition could be NORMAL.
     * Step1.3: materialized view validation: the name and columns of mv is checked.
     * Step2: create mv job
     *
     * @param addMVClause
     * @param db
     * @param olapTable
     * @throws DdlException
     */
    public void processCreateMaterializedView(CreateSyncMVStmt addMVClause, Database db, OlapTable olapTable)
            throws DdlException, AnalysisException {

        if (olapTable.existTempPartitions()) {
            throw new DdlException("Can not alter table when there are temp partitions in table");
        }

        // Step1.1: semantic analysis
        // TODO(ML): support the materialized view as base index
        if (!addMVClause.getBaseIndexName().equals(olapTable.getName())) {
            throw new DdlException("The name of table in from clause must be same as the name of alter table");
        }
        // Step1.2: base table validation
        String baseIndexName = addMVClause.getBaseIndexName();
        String mvIndexName = addMVClause.getMVName();
        LOG.info("process add materialized view[{}] based on [{}]", mvIndexName, baseIndexName);

        // avoid conflict against with batch add rollup job
        Preconditions.checkState(olapTable.getState() == OlapTableState.NORMAL);

        long baseIndexMetaId = checkAndGetBaseIndex(baseIndexName, olapTable);
        // Step1.3: mv clause validation
        List<Column> mvColumns = checkAndPrepareMaterializedView(addMVClause, db, olapTable);
        SyncMvDefinitionRecord syncMvRecord = SyncMvDefinitionRecord.capture(addMVClause.getSqlMode(), mvColumns);

        // Step2: create mv job
        AlterJobV2 rollupJobV2 = isRangeRollupRoutable(olapTable)
                ? createRangeMaterializedViewJob(addMVClause, olapTable, db, baseIndexMetaId, mvColumns, syncMvRecord)
                : createMaterializedViewJob(mvIndexName, baseIndexName, mvColumns,
                        addMVClause.getWhereClause(), addMVClause.getProperties(), olapTable, db, baseIndexMetaId,
                        addMVClause.getMVKeysType(), addMVClause.getOrigStmt(), addMVClause.getQueryStatement(),
                        syncMvRecord);

        GlobalStateMgr.getCurrentState().getEditLog().logAlterJob(rollupJobV2, wal -> {
            olapTable.setState(OlapTableState.ROLLUP);
            addAlterJobV2(rollupJobV2);
        });

        LOG.info("finished to create materialized view job: {}", rollupJobV2.getJobId());
    }

    /**
     * There are 2 main steps.
     * Step1: validate the request
     * Step1.1: base table validation: the status of base table and partition could be NORMAL.
     * Step1.2: rollup validation: the name and columns of rollup is checked.
     * Step2: create rollup job
     *
     * @param alterClauses
     * @param db
     * @param olapTable
     * @throws DdlException
     * @throws AnalysisException
     */
    public void processBatchAddRollup(List<AlterClause> alterClauses, Database db, OlapTable olapTable)
            throws DdlException, AnalysisException {
        Map<String, AlterJobV2> rollupNameJobMap = new LinkedHashMap<>();
        // save job id for log
        Set<Long> logJobIdSet = new HashSet<>();

        // A routable range rollup promotes its shadow to NORMAL directly, so it cannot share the
        // multi-job ROLLUP-state batch the existing rollup path uses; reject more than one in one
        // statement before any job is built.
        boolean rangeRoutable = isRangeRollupRoutable(olapTable);
        if (rangeRoutable) {
            long rollupClauseCount = alterClauses.stream()
                    .filter(clause -> clause instanceof AddRollupClause)
                    .count();
            if (rollupClauseCount > 1) {
                throw new DdlException(
                        "A range-distribution table supports at most one rollup per ALTER TABLE statement");
            }
        }

        try {
            // 1 check and make rollup job
            for (AlterClause alterClause : alterClauses) {
                AddRollupClause addRollupClause = (AddRollupClause) alterClause;

                // step 1 check whether current alter is change storage format
                String rollupIndexName = addRollupClause.getRollupName();
                if (rollupIndexName.equalsIgnoreCase(olapTable.getName())) {
                    throw new DdlException("Rollup name should be different with base table:" + olapTable.getName());
                }

                // get base index schema
                String baseIndexName = addRollupClause.getBaseRollupName();
                if (baseIndexName == null) {
                    // use table name as base table name
                    baseIndexName = olapTable.getName();
                }

                // step 2 alter clause validation
                // step 2.1 check whether base index already exists in globalStateMgr
                long baseIndexMetaId = checkAndGetBaseIndex(baseIndexName, olapTable);

                // A range-distribution rollup is always derived from the base index (the K-tablet
                // sampling and the version-pinned rewrite read the base). ADD ROLLUP ... FROM <rollup>
                // is not supported. Checked here, before schema validation, so a FROM whose columns
                // differ from the base reports this precise error rather than "column does not exist".
                if (rangeRoutable && baseIndexMetaId != olapTable.getBaseIndexMetaId()) {
                    throw new DdlException("A range-distribution rollup must be derived from the base index; "
                            + "FROM <rollup> is not supported");
                }

                // step 2.2  check rollup schema
                List<Column> rollupSchema =
                        checkAndPrepareMaterializedView(addRollupClause, olapTable, baseIndexMetaId);

                // step 3 create rollup job
                AlterJobV2 alterJobV2;
                if (rangeRoutable) {
                    // Shared-data range table: build the additive K-tablet range-rollup job directly.
                    // Any range table that is NOT routable (shared-nothing, primary-key, or with
                    // colocate_with but not a member of its colocate group) keeps the existing
                    // rejection in createMaterializedViewJob.
                    alterJobV2 = createRangeRollupJob(addRollupClause, olapTable, db, baseIndexMetaId,
                            rollupIndexName, rollupSchema);
                } else {
                    alterJobV2 = createMaterializedViewJob(rollupIndexName, baseIndexName, rollupSchema,
                            null, addRollupClause.getProperties(),
                            olapTable, db, baseIndexMetaId, olapTable.getKeysType(), null,
                            null, null);
                }

                rollupNameJobMap.put(addRollupClause.getRollupName(), alterJobV2);
                logJobIdSet.add(alterJobV2.getJobId());
            }
        } catch (Exception e) {
            // remove tablet which has already inserted into TabletInvertedIndex
            TabletInvertedIndex tabletInvertedIndex = GlobalStateMgr.getCurrentState().getTabletInvertedIndex();
            for (AlterJobV2 rollupJobV2 : rollupNameJobMap.values()) {
                for (MaterializedIndex index : rollupJobV2.getPartitionIdToRollupIndex().values()) {
                    for (Tablet tablet : index.getTablets()) {
                        tabletInvertedIndex.deleteTablet(tablet.getId());
                    }
                }
            }
            throw e;
        }

        // 2 batch submit rollup job
        List<AlterJobV2> rollupJobV2List = new ArrayList<>(rollupNameJobMap.values());
        BatchAlterJobPersistInfo batchAlterJobV2 = new BatchAlterJobPersistInfo(rollupJobV2List);
        GlobalStateMgr.getCurrentState().getEditLog().logBatchAlterJob(batchAlterJobV2, wal -> {
            // set table' state to ROLLUP before adding rollup jobs.
            // so that when the AlterHandler thread run the jobs, it will see the expected table's state.
            // ATTN: This order is not mandatory, because database lock will protect us,
            // but this order is more reasonable
            olapTable.setState(OlapTableState.ROLLUP);
            batchAddAlterJobV2(rollupJobV2List);
        });
        LOG.info("finished to create materialized view job: {}", logJobIdSet);
    }

    /**
     * Whether an {@code ADD ROLLUP} or synchronous MV on a range-distribution table is routed to the additive
     * {@link LakeRangeRollupJob} (instead of being rejected by {@code createMaterializedViewJob}).
     * Only a shared-data, non-primary-key range table qualifies; one with colocate_with only when it is a
     * member of its colocate group (see {@link SchemaChangeHandler#hasColocateWithOutsideRangeColocateGroup}).
     */
    public static boolean isRangeRollupRoutable(OlapTable olapTable) {
        // A cloud-native, non-primary-key range-distribution table admits an additive rollup, a table with
        // colocate_with only as a member of its range colocate group: the rollup is laid out against the
        // group's ColocateRanges and its sort key must start with the colocate columns
        // (checkRangeColocateRollupPrefix). A table that already carries one or more rollups is still routable:
        // each additive job is serialized by the table's OlapTableState (a new ADD ROLLUP requires the
        // table to be NORMAL) and operates only on its own shadow index meta id, so a completed rollup
        // does not interfere. Synchronous MVs use the same eligibility constraints.
        return olapTable.isRangeDistribution()
                && olapTable.isCloudNativeTable()
                && !SchemaChangeHandler.hasColocateWithOutsideRangeColocateGroup(olapTable)
                && olapTable.getKeysType() != KeysType.PRIMARY_KEYS;
    }

    /**
     * How the sort key of a synchronous materialized view is derived, added to the colocate prefix rule's message
     * for one: a view without GROUP BY, aggregation or DISTINCT can not choose its sort key.
     */
    static final String SYNC_MV_SORT_KEY_HINT = "The sort key of a synchronous materialized view is its leading "
            + "non-aggregated columns in SELECT order; for a view without GROUP BY, aggregation or DISTINCT it is the "
            + "short-key prefix of the SELECT list (at most 3 columns and 36 bytes; it ends with the first VARCHAR "
            + "column, or before the first column whose type cannot be a key, such as FLOAT or DOUBLE), "
            + "and ORDER BY does not change it. Use ALTER TABLE ... ADD ROLLUP ... ORDER BY (...) to choose the sort key "
            + "of such a projection.";

    /** Added to the colocate prefix rule's message for a rollup named in CREATE TABLE. */
    static final String CREATE_TABLE_ROLLUP_SORT_KEY_HINT = "A rollup defined in CREATE TABLE is sorted by its key "
            + "columns; an ORDER BY written in it is not used.";

    /**
     * Rejects a rollup or synchronous materialized view {@code indexName} of a table in a range colocate group whose
     * routing columns do not start with the group's colocate columns: every index of a member is laid out against the
     * group's ColocateRanges. Does nothing for a table that is not in a range colocate group.
     */
    static void checkRangeColocateRollupPrefix(OlapTable table, String indexName, boolean syncMv,
                                               List<Column> routingColumns) throws DdlException {
        SchemaChangeHandler.checkRangeColocatePrefix(table, routingColumns, rollupPrefixSubject(indexName, syncMv),
                syncMv ? SYNC_MV_SORT_KEY_HINT : null);
    }

    /**
     * The same rule for a rollup named in CREATE TABLE, checked against the explicit colocate columns before the
     * table joins its group.
     */
    public static void checkRangeColocateRollupPrefix(List<Column> colocateColumns, String rollupName,
                                                      List<Column> routingColumns) throws DdlException {
        SchemaChangeHandler.checkRangeColocatePrefix(colocateColumns, null, routingColumns,
                rollupPrefixSubject(rollupName, false), CREATE_TABLE_ROLLUP_SORT_KEY_HINT);
    }

    private static String rollupPrefixSubject(String indexName, boolean syncMv) {
        return (syncMv ? "synchronous materialized view " : "rollup ") + indexName + " of a table";
    }

    /**
     * Build the additive range-rollup job for a shared-data range table. The rollup schema is stored
     * in SORT-KEY order ({@code [ORDER BY columns in declared order, then the remaining selected
     * columns]}) so the leading prefix is the sort key: the optimizer's prefix-index scorer scores
     * candidates by schema column order, so storing the schema in sort-key order makes the rollup
     * selectable for {@code WHERE <sort-key-prefix> = ...} with no optimizer-rule change. Column order
     * is an internal layout detail (queries reference columns by name), so the reorder is safe.
     *
     * <p>The model key rules are validated on this FINAL order; for AGG/UNIQUE the ORDER BY column set
     * must equal the rollup key-column set (mirrors {@code CreateTableAnalyzer} for range base tables).
     */
    private AlterJobV2 createRangeRollupJob(AddRollupClause addRollupClause, OlapTable olapTable, Database db,
                                            long baseIndexMetaId, String rollupIndexName,
                                            List<Column> rollupSchema) throws DdlException, AnalysisException {
        List<String> sortKeyNames = addRollupClause.getSortKeys();
        if (sortKeyNames == null || sortKeyNames.isEmpty()) {
            throw new DdlException("A range-distribution rollup requires an explicit ORDER BY (sort key)");
        }

        // Index the validated rollup columns by name (case-insensitive). These already carry the base
        // column identities (uniqueId / type / aggregation) from checkAndPrepareMaterializedView.
        Map<String, Column> rollupColumnByName = new LinkedHashMap<>();
        for (Column column : rollupSchema) {
            rollupColumnByName.put(column.getName().toLowerCase(), column);
        }

        // Resolve the ORDER BY columns and validate they are a subset of the rollup columns
        // (defense-in-depth beyond the analyzer's same check).
        List<Column> sortKeyColumns = new ArrayList<>(sortKeyNames.size());
        Set<String> sortKeyNameSet = new HashSet<>();
        for (String sortKeyName : sortKeyNames) {
            Column column = rollupColumnByName.get(sortKeyName.toLowerCase());
            if (column == null) {
                throw new DdlException("ORDER BY column[" + sortKeyName + "] is not in the rollup column list");
            }
            sortKeyNameSet.add(column.getName().toLowerCase());
            sortKeyColumns.add(column);
        }

        KeysType keysType = olapTable.getKeysType();
        // For DUP, the number of leading ORDER BY columns that are keys. A range DUP rollup may declare
        // a DUPLICATE KEY that is a strict prefix of its sort key (mirrors CreateTableAnalyzer, which
        // exempts DUP_KEYS from the keys==sort-key rule); without an explicit DUPLICATE KEY every ORDER
        // BY column is a key. Unused for AGG/UNIQUE (their key flags are validated against the sort key).
        int dupKeyCount = sortKeyNames.size();
        if (keysType.isAggregationFamily()) {
            // AGG / UNIQUE range rule: the sort-key set must equal the rollup key-column set.
            Set<String> keyColumnNames = new HashSet<>();
            for (Column column : rollupSchema) {
                if (column.isKey()) {
                    keyColumnNames.add(column.getName().toLowerCase());
                }
            }
            if (!sortKeyNameSet.equals(keyColumnNames)) {
                throw new DdlException("The ORDER BY columns must be the same as the rollup key columns "
                        + "for an aggregate / unique range rollup");
            }
        } else {
            // DUP: an explicit DUPLICATE KEY (...) must equal the ORDER BY prefix of the final schema.
            List<String> dupKeys = addRollupClause.getDupKeys();
            if (dupKeys != null && !dupKeys.isEmpty()) {
                if (dupKeys.size() > sortKeyNames.size()) {
                    throw new DdlException("DUPLICATE KEY columns must be a prefix of the ORDER BY columns");
                }
                for (int i = 0; i < dupKeys.size(); i++) {
                    if (!dupKeys.get(i).equalsIgnoreCase(sortKeyNames.get(i))) {
                        throw new DdlException("DUPLICATE KEY columns must be a prefix of the ORDER BY columns");
                    }
                }
                dupKeyCount = dupKeys.size();
            }
        }

        // Build the final schema in sort-key order: ORDER BY columns first (declared order), then the
        // remaining selected columns in their selection order. Assign key flags on this final order:
        // for DUP the leading dupKeyCount sort-key columns are the keys (a DUPLICATE KEY may be a strict
        // prefix of the sort key); for AGG/UNIQUE the existing key flags already match the sort-key set
        // (validated above), so they are preserved by reordering.
        List<Column> finalSchema = new ArrayList<>(rollupSchema.size());
        for (int i = 0; i < sortKeyColumns.size(); i++) {
            Column column = new Column(sortKeyColumns.get(i));
            if (!keysType.isAggregationFamily()) {
                boolean isKey = i < dupKeyCount;
                column.setIsKey(isKey);
                column.setAggregationType(isKey ? null : AggregateType.NONE, !isKey);
            }
            finalSchema.add(column);
        }
        for (Column column : rollupSchema) {
            if (sortKeyNameSet.contains(column.getName().toLowerCase())) {
                continue;
            }
            Column copy = new Column(column);
            if (!keysType.isAggregationFamily()) {
                copy.setIsKey(false);
                copy.setAggregationType(AggregateType.NONE, true);
            }
            finalSchema.add(copy);
        }

        // The sort key is the leading prefix of the final schema.
        List<Integer> sortKeyIdxes = new ArrayList<>(sortKeyColumns.size());
        for (int i = 0; i < sortKeyColumns.size(); i++) {
            sortKeyIdxes.add(i);
        }
        return buildRangeRollupJob(olapTable, db, baseIndexMetaId, rollupIndexName,
                finalSchema, keysType, sortKeyIdxes, addRollupClause.getProperties(), false);
    }

    private AlterJobV2 createRangeMaterializedViewJob(CreateSyncMVStmt stmt, OlapTable table, Database db,
                                                     long baseIndexMetaId, List<Column> mvColumns,
                                                     SyncMvDefinitionRecord syncMvRecord)
            throws DdlException, AnalysisException {
        // colocate_mv only selects the colocate load sender, which a range table never uses
        // (OlapTableSink.canUseColocateMVIndex), so a range table keeps only the group check below and the
        // flag is not stored.
        boolean isColocateMv = PropertyAnalyzer.analyzeBooleanProp(stmt.getProperties(),
                PropertyAnalyzer.PROPERTIES_COLOCATE_MV, false) && stmt.getWhereClause() == null;
        if (isColocateMv && Strings.isNullOrEmpty(table.getColocateGroup())) {
            throw new AnalysisException(String.format("Please ensure table %s is in colocate group if you want to use "
                    + "mv colocate optimization.", table.getName()));
        }
        for (com.starrocks.catalog.Partition partition : table.getPartitions()) {
            if (partition.getSubPartitions().size() != 1) {
                throw new DdlException("range-rewrite requires a 1:1 logical-to-physical partition mapping, but logical "
                        + "partition " + partition.getId() + " has " + partition.getSubPartitions().size()
                        + " physical partitions");
            }
        }
        List<Integer> sortKeyIdxes = new ArrayList<>();
        for (int i = 0; i < mvColumns.size() && mvColumns.get(i).isKey(); i++) {
            sortKeyIdxes.add(i);
        }
        Preconditions.checkState(!sortKeyIdxes.isEmpty(), "synchronous MV has no key columns");
        LakeRangeRollupJob job = buildRangeRollupJob(table, db, baseIndexMetaId, stmt.getMVName(),
                mvColumns, stmt.getMVKeysType(), sortKeyIdxes, stmt.getProperties(), true);
        job.setSyncMaterializedView(stmt.getOrigStmt(), AstToSQLBuilder.toSQL(stmt.getQueryStatement()));
        job.setSyncMvRecord(syncMvRecord);
        return job;
    }

    private LakeRangeRollupJob buildRangeRollupJob(OlapTable olapTable, Database db, long baseIndexMetaId,
                                                  String indexName, List<Column> schema, KeysType keysType,
                                                  List<Integer> sortKeyIdxes, Map<String, String> properties,
                                                  boolean isSyncMv)
            throws DdlException, AnalysisException {
        // sortKeyUniqueIds: the uniqueId of each sort-key column. The rollup reuses base column
        // identities. A routable range rollup is cloud-native only, where every column is assigned a
        // real uniqueId at createTable, so the list is always fully populated; assert that invariant
        // loudly rather than emit a sort key whose uniqueIds the sink cannot resolve.
        List<Integer> sortKeyUniqueIds = new ArrayList<>(sortKeyIdxes.size());
        for (int idx : sortKeyIdxes) {
            Column column = schema.get(idx);
            Preconditions.checkState(column.getUniqueId() > Column.COLUMN_UNIQUE_ID_INIT_VALUE,
                    "range rollup sort-key column %s has no uniqueId", column.getName());
            sortKeyUniqueIds.add(column.getUniqueId());
        }
        // On a member of a range colocate group the rollup's final sort key must start with the colocate columns.
        // Checked before any id is allocated; the job checks it again under the table lock before it installs the
        // rollup.
        checkRangeColocateRollupPrefix(olapTable, indexName, isSyncMv,
                SchemaChangeHandler.newRangeRoutingColumns(schema, keysType, sortKeyIdxes));

        // Short key count must be computed with the sort-key-aware path (the sort key is the leading
        // prefix), not the plain key-prefix default.
        short rollupShortKeyColumnCount =
                GlobalStateMgr.calcShortKeyColumnCount(schema, properties, sortKeyIdxes);
        List<Column> rollupSortKeyColumns = new ArrayList<>(sortKeyIdxes.size());
        for (int idx : sortKeyIdxes) {
            rollupSortKeyColumns.add(schema.get(idx));
        }

        long timeoutMs = PropertyAnalyzer.analyzeTimeout(properties,
                Config.alter_table_timeout_second) * 1000;

        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();
        final ConnectContext connectContext = ConnectContext.get();
        ComputeResource computeResource = connectContext != null
                ? connectContext.getCurrentComputeResource() : WarehouseManager.DEFAULT_RESOURCE;
        final WarehouseManager warehouseManager = globalStateMgr.getWarehouseMgr();
        if (!warehouseManager.isResourceAvailable(computeResource)) {
            Warehouse warehouse = warehouseManager.getWarehouse(WarehouseManager.DEFAULT_WAREHOUSE_ID);
            throw new DdlException("no available compute nodes in warehouse " + warehouse.getName());
        }

        long shadowIndexMetaId = globalStateMgr.getNextId();
        LakeRangeRollupJob job = new LakeRangeRollupJob(
                globalStateMgr.getNextId(), db.getId(), olapTable.getId(), olapTable.getName(), timeoutMs);
        job.setRollupSchema(schema);
        job.setRollupKeysType(keysType);
        job.setRollupSortKeyColumns(rollupSortKeyColumns);
        job.setRollupSortKeyIdxes(sortKeyIdxes);
        job.setRollupSortKeyUniqueIds(sortKeyUniqueIds);
        job.setShadowIndex(shadowIndexMetaId, baseIndexMetaId, indexName, rollupShortKeyColumnCount);
        job.setComputeResource(computeResource);
        return job;
    }

    /**
     * Step1: All replicas of the materialized view index will be created in meta and added to TabletInvertedIndex
     * Step2: Set table's state to ROLLUP.
     *
     * @param mvName
     * @param baseIndexName
     * @param mvColumns
     * @param properties
     * @param olapTable
     * @param db
     * @param baseIndexMetaId
     * @throws DdlException
     * @throws AnalysisException
     */
    private AlterJobV2 createMaterializedViewJob(String mvName, String baseIndexName, List<Column> mvColumns,
                                                  Expr whereClause, Map<String, String> properties,
                                                  OlapTable olapTable, Database db, long baseIndexMetaId,
                                                  KeysType mvKeysType, OriginStatement origStmt,
                                                  QueryStatement queryStatement,
                                                  SyncMvDefinitionRecord syncMvRecord)
            throws DdlException, AnalysisException {
        if (olapTable.isRangeDistribution()) {
            // A shared-data range-distribution rollup that satisfies isRangeRollupRoutable is
            // intercepted in processBatchAddRollup and routed to LakeRangeRollupJob before reaching
            // this method. Ineligible shared-nothing and primary-key range tables, and range tables
            // with colocate_with that are not a member of their colocate group, are rejected here.
            if (queryStatement != null) {
                throw new DdlException(
                    "Synchronous materialized view with range distribution requires a shared-data, " +
                    "non-primary-key table that is a member of its colocate group when it has colocate_with. " +
                    "Use an asynchronous materialized view instead: declare it with an explicit " +
                    "REFRESH clause or a DISTRIBUTED BY clause, " +
                    "e.g. CREATE MATERIALIZED VIEW ... DISTRIBUTED BY HASH(...) REFRESH MANUAL AS SELECT ...");
            }
            throw new DdlException(
                "ADD ROLLUP is not supported on this table with range distribution. A range distribution " +
                "rollup is supported only on a shared-data, non-primary-key range table that is a member " +
                "of its colocate group when it has colocate_with.");
        }
        if (mvKeysType == null) {
            // assign rollup index's key type, same as base index's
            mvKeysType = olapTable.getKeysType();
        }
        // get short key column count
        short mvShortKeyColumnCount = GlobalStateMgr.calcShortKeyColumnCount(mvColumns, properties);
        // get timeout
        long timeoutMs = PropertyAnalyzer.analyzeTimeout(properties, Config.alter_table_timeout_second) * 1000;

        // create rollup job
        long dbId = db.getId();
        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();
        long jobId = globalStateMgr.getNextId();
        long mvIndexMetaId = globalStateMgr.getNextId();
        String viewDefineSql = null;
        if (queryStatement != null) {
            viewDefineSql = AstToSQLBuilder.toSQL(queryStatement);
        }

        // Check table is in colocate group if the mv wants to use colocate mv optimization.
        boolean isColocateMv = PropertyAnalyzer.analyzeBooleanProp(properties,
                PropertyAnalyzer.PROPERTIES_COLOCATE_MV, false) && whereClause == null;
        if (isColocateMv && Strings.isNullOrEmpty(olapTable.getColocateGroup())) {
            throw new AnalysisException(String.format("Please ensure table %s is in colocate group if you want to use " +
                    "mv colocate optimization.", olapTable.getName()));
        }

        long warehouseId = WarehouseManager.DEFAULT_WAREHOUSE_ID;
        ComputeResource computeResource = WarehouseManager.DEFAULT_RESOURCE;
        if (RunMode.isSharedDataMode()) {
            // check warehouse
            final ConnectContext connectContext = ConnectContext.get();
            computeResource = connectContext != null ?
                    connectContext.getCurrentComputeResource() : WarehouseManager.DEFAULT_RESOURCE;
            final WarehouseManager warehouseManager = GlobalStateMgr.getCurrentState().getWarehouseMgr();
            if (!warehouseManager.isResourceAvailable(computeResource)) {
                Warehouse warehouse = GlobalStateMgr.getCurrentState().getWarehouseMgr().getWarehouse(warehouseId);
                throw new DdlException("no available compute nodes in warehouse " + warehouse.getName());
            }
        }

        AlterJobV2Builder mvJobBuilder = olapTable.rollUp();
        try {
            AlterJobV2 mvJob = mvJobBuilder
                    .withJobId(jobId)
                    .withDbId(dbId)
                    .withTimeoutSeconds(timeoutMs * 1000)
                    .withBaseIndexMetaId(baseIndexMetaId)
                    .withMvIndexMetaId(mvIndexMetaId)
                    .withBaseIndexName(baseIndexName)
                    .withMvName(mvName)
                    .withMvColumns(mvColumns)
                    .withWhereClause(whereClause)
                    .withMvShortkeyColumnCoun(mvShortKeyColumnCount)
                    .withOriginStmt(origStmt)
                    .withViewDefineSql(viewDefineSql)
                    .withSyncMvRecord(syncMvRecord)
                    .withMvKeysType(mvKeysType)
                    .withIsColocateMv(isColocateMv)
                    .withComputeResource(computeResource)
                    .build();

            LOG.info("finished to create materialized view job: {}", mvJob.getJobId());
            return mvJob;
        } catch (StarRocksException exception) {
            throw new DdlException(exception.getMessage());
        }
    }

    private static void validateGeoAdmission(CreateSyncMVStmt stmt, OlapTable table) throws DdlException {
        if (!Config.enable_experimental_geo_table) {
            throw new DdlException("Native GEO synchronous materialized views require enable_experimental_geo_table");
        }
        if (!table.isNativeTable() || table.isTemporaryTable() || table.getKeysType() != KeysType.DUP_KEYS
                || stmt.getMVKeysType() != KeysType.DUP_KEYS
                || !(table.getDefaultDistributionInfo() instanceof HashDistributionInfo)
                || (stmt.getProperties() != null && Boolean.parseBoolean(
                        stmt.getProperties().get(PropertyAnalyzer.PROPERTIES_COLOCATE_MV)))) {
            throw new DdlException("Native GEO synchronous materialized views require a permanent"
                    + " hash-distributed DUPLICATE KEY table and a non-colocate projection");
        }
    }

    private List<Column> checkAndPrepareMaterializedView(CreateSyncMVStmt addMVClause, Database db,
                                                         OlapTable olapTable)
            throws DdlException {
        String mvName = addMVClause.getMVName();
        // ensure mv's name is unique in the db and olap table's materialized indexes
        {
            // check if mv index already exists in this table
            if (olapTable.hasMaterializedIndex(mvName)) {
                throw new DdlException("Materialized view[" + mvName + "] already exists in the table "
                        + olapTable.getName());
            }

            // check if mv index already exists in db

            if (GlobalStateMgr.getCurrentState().getLocalMetastore().mayGetTable(db.getFullName(), mvName).isPresent()) {
                throw new DdlException("Table [" + mvName + "] already exists in the db " + db.getFullName());
            }

            // check if mv index already exists in other table's materialized indexes
            for (Table tbl : GlobalStateMgr.getCurrentState().getLocalMetastore().getTables(db.getId())) {
                if (tbl.isOlapOrCloudNativeTable()) {
                    OlapTable otherOlapTable = (OlapTable) tbl;
                    if (otherOlapTable.getIndexNameToMetaId().size() > 1 && otherOlapTable.hasMaterializedIndex(mvName)) {
                        throw new DdlException("Materialized view[" + mvName + "] already exists in table "
                                + tbl.getName());
                    }
                }
            }
        }

        // check if mv columns are valid
        // a. Aggregate or Unique table:
        //     1. For aggregate table, mv columns with aggregate function should be same as base schema
        //     2. For aggregate table, the column which is the key of base table should be the key of mv as well.
        // b. Duplicate table:
        //     1. Columns resolved by semantics are legal
        // update mv columns
        List<MVColumnItem> mvColumnItemList = addMVClause.getMVColumnItemList();
        // toMVColumn copies a same-named base column, discarding the analyzed expression and
        // reusing its uniqueId. Reject generated-name collisions before converting ANY column.
        boolean hasGeoProjection = false;
        for (MVColumnItem item : mvColumnItemList) {
            Column source = olapTable.getBaseColumn(item.getName());
            boolean geo = item.getType().isGeoType();
            if (source == null) {
                if (geo) {
                    throw new DdlException("Native GEO source column " + item.getName() + " no longer exists");
                }
                continue;
            }
            Expr expr = item.getDefineExpr();
            if (!(expr instanceof SlotRef) ||
                    !item.getName().equalsIgnoreCase(((SlotRef) expr).getColumnName())) {
                throw new DdlException("Generated column[" + item.getName() + "] of synchronous materialized "
                        + "view[" + mvName + "] conflicts with base column[" + item.getName() + "]");
            }
            if (!item.getType().equals(source.getType())) {
                throw new DdlException("Source column " + item.getName()
                        + " changed type after synchronous materialized view analysis");
            }
            if (geo && (item.isAllowNull() != source.isAllowNull() || item.isKey()
                    || item.getAggregationType() != AggregateType.NONE)) {
                throw new DdlException("Native GEO column " + item.getName()
                        + " must project a base value column with its original nullability");
            }
            hasGeoProjection |= geo;
        }
        if (hasGeoProjection) {
            validateGeoAdmission(addMVClause, olapTable);
        }
        if (isRangeRollupRoutable(olapTable)) {
            // A computed column is evaluated in the load plan before the sink assigns the AUTO_INCREMENT
            // value, so a load that omits the AUTO_INCREMENT column would compute the view column from NULL.
            String autoIncrementColumnName = olapTable.getBaseSchema().stream()
                    .filter(Column::isAutoIncrement).map(Column::getName).findFirst().orElse(null);
            if (autoIncrementColumnName != null) {
                for (MVColumnItem item : mvColumnItemList) {
                    if (olapTable.getBaseColumn(item.getName()) == null
                            && item.getBaseColumnNames().stream().anyMatch(autoIncrementColumnName::equalsIgnoreCase)) {
                        throw new DdlException("Column[" + item.getName() + "] of range synchronous materialized view["
                                + mvName + "] cannot be computed from AUTO_INCREMENT column[" + autoIncrementColumnName
                                + "]");
                    }
                }
            }
        }
        List<Column> newMVColumns = Lists.newArrayList();
        int numOfKeys = 0;
        if (olapTable.getKeysType().isAggregationFamily()) {
            if (addMVClause.getMVKeysType() != KeysType.AGG_KEYS) {
                throw new DdlException(
                        "The materialized view of aggregation or unique table must has grouping columns");
            }
            for (MVColumnItem mvColumnItem : mvColumnItemList) {
                Set<String> baseColumnNames = mvColumnItem.getBaseColumnNames();
                String mvColumnName = mvColumnItem.getName();
                if (mvColumnItem.isKey()) {
                    ++numOfKeys;
                }
                for (String baseColumnName : baseColumnNames) {
                    Column baseColumn = olapTable.getColumn(baseColumnName);
                    Preconditions.checkNotNull(baseColumn,
                            "The materialized view column[" + mvColumnName + "] of aggregation or unique or primary table " +
                                    "cannot be transformed from original column[" +
                                    baseColumnName + "]");
                    AggregateType baseAggregationType = baseColumn.getAggregationType();
                    AggregateType mvAggregationType = mvColumnItem.getAggregationType();
                    if (baseColumn.isKey() && !mvColumnItem.isKey()) {
                        throw new DdlException("The column[" + mvColumnName + "] must be the key of materialized view");
                    }
                    if (baseAggregationType != mvAggregationType) {
                        throw new DdlException(
                                "The aggregation type of column[" + mvColumnName + "] must be same as the aggregate " +
                                        "type of base column in aggregate table");
                    }
                    if (baseAggregationType != null && baseAggregationType.isReplaceFamily() && olapTable
                            .getKeysNum() != numOfKeys) {
                        throw new DdlException(
                                "The materialized view should contain all keys of base table if there is a" + " REPLACE "
                                        + "value");
                    }
                }
                newMVColumns.add(mvColumnItem.toMVColumn(olapTable));
            }
        } else {
            Set<String> partitionOrDistributedColumnName =
                    olapTable.getPartitionColumnNames().stream().map(String::toLowerCase).collect(
                            Collectors.toSet());
            //The restriction on bucket column was temporarily opened
            //partitionOrDistributedColumnName.addAll(olapTable.getDistributionColumnNames());
            for (MVColumnItem mvColumnItem : mvColumnItemList) {
                Set<String> baseColumnNames = mvColumnItem.getBaseColumnNames();
                for (String baseColumnName : baseColumnNames) {
                    if (partitionOrDistributedColumnName.contains(baseColumnName.toLowerCase())
                            && mvColumnItem.getAggregationType() != null
                            && mvColumnItem.getAggregationType() != AggregateType.NONE) {
                        throw new DdlException("The partition columns " + baseColumnName
                                + " must be key column in mv");
                    }
                }
                newMVColumns.add(mvColumnItem.toMVColumn(olapTable));
            }
        }

        return newMVColumns;
    }

    public List<Column> checkAndPrepareMaterializedView(AddRollupClause addRollupClause, OlapTable olapTable,
                                                        long baseIndexMetaId) throws DdlException {
        String rollupIndexName = addRollupClause.getRollupName();
        List<String> rollupColumnNames = addRollupClause.getColumnNames();

        // 2. check if rollup index already exists
        if (olapTable.hasMaterializedIndex(rollupIndexName)) {
            throw new DdlException("Rollup index[" + rollupIndexName + "] already exists");
        }

        // 3. check if rollup columns are valid
        // a. all columns should exist in base rollup schema
        // b. value after key
        // c. if rollup contains REPLACE column, all keys on base index should be included.
        List<Column> rollupSchema = new ArrayList<Column>();
        // check (a)(b)
        boolean meetValue = false;
        boolean hasKey = false;
        boolean meetReplaceValue = false;
        KeysType keysType = olapTable.getKeysType();
        Map<String, Column> baseColumnNameToColumn = Maps.newHashMap();
        for (Column column : olapTable.getSchemaByIndexMetaId(baseIndexMetaId)) {
            baseColumnNameToColumn.put(column.getName(), column);
        }
        if (keysType.isAggregationFamily()) {
            int keysNumOfRollup = 0;
            for (String columnName : rollupColumnNames) {
                Column oneColumn = baseColumnNameToColumn.get(columnName);
                if (oneColumn == null) {
                    throw new DdlException("Column[" + columnName + "] does not exist");
                }
                if (oneColumn.isKey() && meetValue) {
                    throw new DdlException("Invalid column order. value should be after key");
                }
                if (oneColumn.isKey()) {
                    keysNumOfRollup += 1;
                    hasKey = true;
                } else {
                    meetValue = true;
                    if (oneColumn.getAggregationType().isReplaceFamily()) {
                        meetReplaceValue = true;
                    }
                }
                rollupSchema.add(oneColumn);
            }

            if (!hasKey) {
                throw new DdlException("No key column is found");
            }

            if (KeysType.UNIQUE_KEYS == keysType || meetReplaceValue) {
                // rollup of unique key table or rollup with REPLACE value
                // should have all keys of base table
                if (keysNumOfRollup != olapTable.getKeysNum()) {
                    if (KeysType.UNIQUE_KEYS == keysType) {
                        throw new DdlException("Rollup should contains all unique keys in basetable");
                    } else {
                        throw new DdlException("Rollup should contains all keys if there is a REPLACE value");
                    }
                }
            }
        } else if (KeysType.DUP_KEYS == keysType) {
            // supplement the duplicate key
            if (addRollupClause.getDupKeys() == null || addRollupClause.getDupKeys().isEmpty()) {
                // check the column meta
                for (String columnName : rollupColumnNames) {
                    Column baseColumn = baseColumnNameToColumn.get(columnName);
                    if (baseColumn == null) {
                        throw new DdlException("Column[" + columnName + "] does not exist in base index");
                    }
                    Column rollupColumn = new Column(baseColumn);
                    rollupSchema.add(rollupColumn);
                }
                // Supplement key of MV columns
                int theBeginIndexOfValue = 0;
                int keySizeByte = 0;
                for (; theBeginIndexOfValue < rollupSchema.size(); theBeginIndexOfValue++) {
                    Column column = rollupSchema.get(theBeginIndexOfValue);
                    keySizeByte += column.getType().getIndexSize();
                    if (theBeginIndexOfValue + 1 > FeConstants.SHORTKEY_MAX_COLUMN_COUNT
                            || keySizeByte > FeConstants.SHORTKEY_MAXSIZE_BYTES) {
                        if (theBeginIndexOfValue == 0 && column.getType().getPrimitiveType().isCharFamily()) {
                            column.setIsKey(true);
                            theBeginIndexOfValue++;
                        }
                        break;
                    }
                    if (!column.getType().canDistributedBy()) {
                        // JSON and other non-sortable types must not become rollup sort-key
                        // columns (mirrors base-table key derivation in CreateTableAnalyzer).
                        break;
                    }
                    if (column.getType().isVarchar()) {
                        column.setIsKey(true);
                        theBeginIndexOfValue++;
                        break;
                    }
                    column.setIsKey(true);
                }
                if (rollupSchema.isEmpty()) {
                    throw new DdlException("Empty rollup schema");
                }
                if (theBeginIndexOfValue == 0) {
                    throw new DdlException("Data type of first column cannot be " + rollupSchema.get(0).getType());
                }
                // Supplement value of MV columns
                for (; theBeginIndexOfValue < rollupSchema.size(); theBeginIndexOfValue++) {
                    Column rollupColumn = rollupSchema.get(theBeginIndexOfValue);
                    rollupColumn.setIsKey(false);
                    rollupColumn.setAggregationType(AggregateType.NONE, true);
                }
            } else {
                /*
                 * eg.
                 * Base Table's schema is (k1,k2,k3,k4,k5) dup key (k1,k2,k3).
                 * The following rollup is allowed:
                 * 1. (k1) dup key (k1)
                 * 2. (k2,k3) dup key (k2)
                 * 3. (k1,k2,k3) dup key (k1,k2)
                 *
                 * The following rollup is forbidden:
                 * 1. (k1) dup key (k2)
                 * 2. (k2,k3) dup key (k3,k2)
                 * 3. (k1,k2,k3) dup key (k2,k3)
                 */
                // user specify the duplicate keys for rollup index
                List<String> dupKeys = addRollupClause.getDupKeys();
                if (dupKeys.size() > rollupColumnNames.size()) {
                    throw new DdlException("Num of duplicate keys should less than or equal to num of rollup columns.");
                }

                for (int i = 0; i < rollupColumnNames.size(); i++) {
                    String rollupColName = rollupColumnNames.get(i);
                    boolean isKey = false;
                    if (i < dupKeys.size()) {
                        String dupKeyName = dupKeys.get(i);
                        if (!rollupColName.equalsIgnoreCase(dupKeyName)) {
                            throw new DdlException("Duplicate keys should be the prefix of rollup columns");
                        }
                        isKey = true;
                    }

                    Column baseColumn = baseColumnNameToColumn.get(rollupColName);
                    if (baseColumn == null) {
                        throw new DdlException("Column[" + rollupColName + "] does not exist");
                    }

                    if (isKey && meetValue) {
                        throw new DdlException("Invalid column order. key should before all values: " + rollupColName);
                    }

                    Column oneColumn = new Column(baseColumn);
                    if (isKey) {
                        if (!baseColumn.getType().canDistributedBy()) {
                            // JSON and other non-sortable types cannot be rollup key columns
                            // (mirrors base-table key validation in ColumnDefAnalyzer).
                            throw new DdlException(String.format(
                                    "Invalid data type of key column '%s': '%s'", rollupColName, baseColumn.getType()));
                        }
                        hasKey = true;
                        oneColumn.setIsKey(true);
                        oneColumn.setAggregationType(null, false);
                    } else {
                        meetValue = true;
                        oneColumn.setIsKey(false);
                        oneColumn.setAggregationType(AggregateType.NONE, true);
                    }
                    rollupSchema.add(oneColumn);
                }
            }
        }
        if (rollupSchema.stream().map(Column::getType).anyMatch(type -> type.isGeoType() || type.hasNestedGeoType())) {
            throw new DdlException("Native GEO columns are not supported in rollups");
        }
        return rollupSchema;
    }

    /**
     * @param baseIndexName
     * @param olapTable
     * @return
     * @throws DdlException
     */
    private long checkAndGetBaseIndex(String baseIndexName, OlapTable olapTable) throws DdlException {
        // up to here, table's state can only be NORMAL
        Preconditions.checkState(olapTable.getState() == OlapTableState.NORMAL, olapTable.getState().name());

        Long baseIndexMetaId = olapTable.getIndexMetaIdByName(baseIndexName);
        if (baseIndexMetaId == null) {
            throw new DdlException("Base index[" + baseIndexName + "] does not exist");
        }
        // check state
        for (PhysicalPartition partition : olapTable.getPhysicalPartitions()) {
            MaterializedIndex baseIndex = partition.getLatestIndex(baseIndexMetaId);
            // up to here. index's state should only be NORMAL
            Preconditions.checkState(baseIndex.getState() == IndexState.NORMAL, baseIndex.getState().name());
        }
        return baseIndexMetaId;
    }

    public void processBatchDropRollup(List<AlterClause> dropRollupClauses, Database db, OlapTable olapTable)
            throws DdlException, MetaNotFoundException {
        // check drop rollup index operation
        Set<Long> indexMetaIdSet = new HashSet<>();
        Set<String> rollupNameSet = new HashSet<>();
        for (AlterClause alterClause : dropRollupClauses) {
            DropRollupClause dropRollupClause = (DropRollupClause) alterClause;
            long indexMetaId = checkDropMaterializedView(dropRollupClause.getRollupName(), olapTable);
            indexMetaIdSet.add(indexMetaId);
            rollupNameSet.add(dropRollupClause.getRollupName());
        }

        // batch log drop rollup operation
        EditLog editLog = GlobalStateMgr.getCurrentState().getEditLog();
        long dbId = db.getId();
        long tableId = olapTable.getId();
        editLog.logBatchDropRollup(new BatchDropInfo(dbId, tableId, indexMetaIdSet), wal -> {
            // drop data in memory
            for (String rollupName : rollupNameSet) {
                dropMaterializedView(rollupName, olapTable);
            }
        });
        LOG.info("finished drop rollup index[{}] in table[{}]", String.join("", rollupNameSet),
                olapTable.getName());
    }

    public void processDropMaterializedView(DropMaterializedViewStmt dropMaterializedViewStmt, Database db,
                                            OlapTable olapTable) throws DdlException, MetaNotFoundException {
        Locker locker = new Locker();
        Preconditions.checkState(locker.isDbWriteLockHeldByCurrentThread(db));
        try {
            String mvName = dropMaterializedViewStmt.getMvName();
            final long mvIndexMetaId;
            if (dropMaterializedViewStmt.isForceDrop()) {
                mvIndexMetaId = getMvIndexMetaIdForForceDrop(mvName, olapTable);
            } else {
                mvIndexMetaId = checkDropMaterializedView(mvName, olapTable);
            }
            boolean forceDrop = dropMaterializedViewStmt.isForceDrop();
            // log drop mv operation
            EditLog editLog = GlobalStateMgr.getCurrentState().getEditLog();
            editLog.logDropRollup(new DropInfo(db.getId(), olapTable.getId(), mvIndexMetaId, forceDrop),
                    wal -> {
                        // drop mv data in memory
                        dropMaterializedView(mvName, olapTable);
                    });
            LOG.info("finished drop materialized view [{}] in table [{}]", mvName, olapTable.getName());
        } catch (MetaNotFoundException e) {
            if (dropMaterializedViewStmt.isSetIfExists()) {
                LOG.info(e.getMessage());
            } else {
                throw e;
            }
        }
    }

    /**
     * When force dropping, skip table state and partition checks. Only validate mv name and existence.
     * Caller must hold db write lock.
     */
    private long getMvIndexMetaIdForForceDrop(String mvName, OlapTable olapTable)
            throws DdlException, MetaNotFoundException {
        if (mvName.equals(olapTable.getName())) {
            throw new DdlException("Cannot drop base index by using DROP ROLLUP or DROP MATERIALIZED VIEW.");
        }
        if (!olapTable.hasMaterializedIndex(mvName)) {
            throw new MetaNotFoundException(
                    "Materialized view [" + mvName + "] does not exist in table [" + olapTable.getName() + "]");
        }
        Long indexMetaId = olapTable.getIndexMetaIdByName(mvName);
        Preconditions.checkState(indexMetaId != null, "index meta id for mv " + mvName);
        return indexMetaId;
    }

    /**
     * Make sure we got db write lock before using this method.
     * Up to here, table's state can only be NORMAL.
     *
     * @param mvName
     * @param olapTable
     */
    private long checkDropMaterializedView(String mvName, OlapTable olapTable)
            throws DdlException, MetaNotFoundException {
        Preconditions.checkState(olapTable.getState() == OlapTableState.NORMAL, olapTable.getState().name());
        if (mvName.equals(olapTable.getName())) {
            throw new DdlException("Cannot drop base index by using DROP ROLLUP or DROP MATERIALIZED VIEW.");
        }

        if (!olapTable.hasMaterializedIndex(mvName)) {
            throw new MetaNotFoundException(
                    "Materialized view [" + mvName + "] does not exist in table [" + olapTable.getName() + "]");
        }

        long mvIndexMetaId = olapTable.getIndexMetaIdByName(mvName);
        int mvSchemaHash = olapTable.getSchemaHashByIndexMetaId(mvIndexMetaId);
        Preconditions.checkState(mvSchemaHash != -1);

        for (PhysicalPartition partition : olapTable.getPhysicalPartitions()) {
            MaterializedIndex materializedIndex = partition.getLatestIndex(mvIndexMetaId);
            Preconditions.checkNotNull(materializedIndex);
        }

        return mvIndexMetaId;
    }

    /**
     * Return mv index id which has been dropped
     *
     * @param mvName
     * @param olapTable
     * @return
     */
    private long dropMaterializedView(String mvName, OlapTable olapTable) {
        long mvIndexMetaId = olapTable.getIndexMetaIdByName(mvName);
        TabletInvertedIndex invertedIndex = GlobalStateMgr.getCurrentState().getTabletInvertedIndex();
        for (PhysicalPartition partition : olapTable.getPhysicalPartitions()) {
            // delete rollup index
            List<MaterializedIndex> droppedIndices = partition.deleteMaterializedIndexByMetaId(mvIndexMetaId);
            // remove tablets from inverted index
            for (MaterializedIndex index : droppedIndices) {
                for (Tablet tablet : index.getTablets()) {
                    invertedIndex.deleteTablet(tablet.getId());
                }
            }
        }
        olapTable.deleteIndexInfo(mvName);
        return mvIndexMetaId;
    }

    public void replayDropRollup(DropInfo dropInfo, GlobalStateMgr globalStateMgr) {
        Database db = globalStateMgr.getLocalMetastore().getDb(dropInfo.getDbId());
        long tableId = dropInfo.getTableId();
        long rollupIndexMetaId = dropInfo.getIndexMetaId();
        OlapTable olapTable = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getId(), tableId);

        try (AutoCloseableLock ignore =
                     new AutoCloseableLock(new Locker(), db.getId(), Lists.newArrayList(tableId), LockType.WRITE)) {
            TabletInvertedIndex invertedIndex = GlobalStateMgr.getCurrentState().getTabletInvertedIndex();

            for (PhysicalPartition partition : olapTable.getPhysicalPartitions()) {
                List<MaterializedIndex> droppedIndices = partition.deleteMaterializedIndexByMetaId(rollupIndexMetaId);

                if (!GlobalStateMgr.isCheckpointThread()) {
                    // remove from inverted index
                    for (MaterializedIndex rollupIndex : droppedIndices) {
                        for (Tablet tablet : rollupIndex.getTablets()) {
                            invertedIndex.deleteTablet(tablet.getId());
                        }
                    }
                }
            }

            String rollupIndexName = olapTable.getIndexNameByMetaId(rollupIndexMetaId);
            olapTable.deleteIndexInfo(rollupIndexName);
        }
        LOG.info("replay drop rollup {}", dropInfo.getIndexMetaId());
    }

    @Override
    protected void runAfterLeaseValid() {
        super.runAfterLeaseValid();
        runAlterJobV2();
    }

    private Map<Long, AlterJobV2> getAlterJobsCopy() {
        return new HashMap<>(alterJobsV2);
    }

    private void removeJobFromRunningQueue(AlterJobV2 alterJob) {
        synchronized (tableRunningJobMap) {
            Set<Long> runningJobIdSet = tableRunningJobMap.get(alterJob.getTableId());
            if (runningJobIdSet != null) {
                runningJobIdSet.remove(alterJob.getJobId());
                if (runningJobIdSet.size() == 0) {
                    tableRunningJobMap.remove(alterJob.getTableId());
                }
            }
        }
    }

    private void changeTableStatus(long dbId, long tableId, OlapTableState olapTableState) {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
        if (db == null) {
            LOG.warn("db {} has been dropped when changing table {} status after rollup job done",
                    dbId, tableId);
            return;
        }
        OlapTable tbl = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getId(), tableId);
        if (tbl == null) {
            return;
        }

        Locker locker = new Locker();
        locker.lockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(tbl.getId()), LockType.WRITE);
        try {
            if (tbl.getState() == olapTableState) {
                return;
            }
            tbl.setState(olapTableState);
            if (olapTableState == OlapTableState.NORMAL && tbl.isCloudNativeTableOrMaterializedView()) {
                GlobalStateMgr.getCurrentState().getCompactionMgr().resumeCompactionAfterAlter(dbId, tbl);
            }
        } finally {
            locker.unLockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(tbl.getId()), LockType.WRITE);
        }
    }

    // replay the alter job v2
    @Override
    public void replayAlterJobV2(AlterJobV2 alterJob) {
        super.replayAlterJobV2(alterJob);
        if (!alterJob.isDone()) {
            addAlterJobV2ToTableNotFinalStateJobMap(alterJob);
            changeTableStatus(alterJob.getDbId(), alterJob.getTableId(), OlapTableState.ROLLUP);
        } else {
            if (removeAlterJobV2FromTableNotFinalStateJobMap(alterJob)) {
                changeTableStatus(alterJob.getDbId(), alterJob.getTableId(), OlapTableState.NORMAL);
            }
        }
    }

    /**
     * create tablet and alter tablet in be is thread safe,so we can run rollup job for one table concurrently
     */
    private void runAlterJobWithConcurrencyLimit(AlterJobV2 rollupJobV2) {
        if (rollupJobV2.isDone()) {
            return;
        }

        if (rollupJobV2.isTimeout()) {
            // in run(), the timeout job will be cancelled.
            runAlterJobV2Safely(rollupJobV2);
            return;
        }

        // check if rollup job can be run within limitation.
        long tblId = rollupJobV2.getTableId();
        long jobId = rollupJobV2.getJobId();
        boolean shouldJobRun = false;
        synchronized (tableRunningJobMap) {
            Set<Long> tableRunningJobSet = tableRunningJobMap.computeIfAbsent(tblId, k -> new HashSet<>());

            // current job is already in running
            if (tableRunningJobSet.contains(jobId)) {
                shouldJobRun = true;
            } else if (tableRunningJobSet.size() < Config.max_running_rollup_job_num_per_table) {
                // add current job to running queue
                tableRunningJobSet.add(jobId);
                shouldJobRun = true;
            } else {
                LOG.debug("number of running alter job {} in table {} exceed limit {}. job {} is suspended",
                        tableRunningJobSet.size(), rollupJobV2.getTableId(),
                        Config.max_running_rollup_job_num_per_table, rollupJobV2.getJobId());
            }
        }

        if (shouldJobRun) {
            runAlterJobV2Safely(rollupJobV2);
        }
    }

    private void runAlterJobV2() {
        for (Map.Entry<Long, AlterJobV2> entry : getAlterJobsCopy().entrySet()) {
            AlterJobV2 alterJob = entry.getValue();
            // run alter job
            runAlterJobWithConcurrencyLimit(alterJob);
            // the following check should be right after job's running, so that the table's state
            // can be changed to NORMAL immediately after the last alter job of the table is done.
            //
            // ATTN(cmy): there is still a short gap between "job finish" and "table become normal",
            // so if user send next alter job right after the "job finish",
            // it may encounter "table's state not NORMAL" error.

            if (alterJob.isDone()) {
                onJobDone(alterJob);
            }
        }
    }

    // remove job from running queue and state map, also set table's state to NORMAL if this is
    // the last running job of the table.
    private void onJobDone(AlterJobV2 alterJob) {
        removeJobFromRunningQueue(alterJob);
        if (removeAlterJobV2FromTableNotFinalStateJobMap(alterJob)) {
            changeTableStatus(alterJob.getDbId(), alterJob.getTableId(), OlapTableState.NORMAL);
        }
    }

    @Override
    public List<List<Comparable>> getAlterJobInfosByDb(Database db) {
        List<List<Comparable>> rollupJobInfos = new LinkedList<List<Comparable>>();

        getAlterJobV2Infos(db, rollupJobInfos);

        // sort by
        // "JobId", "TableName", "CreateTime", "FinishedTime", "BaseIndexName", "RollupIndexName"
        ListComparator<List<Comparable>> comparator = new ListComparator<List<Comparable>>(0, 1, 2, 3, 4, 5);
        Collections.sort(rollupJobInfos, comparator);

        return rollupJobInfos;
    }

    private void getAlterJobV2Infos(Database db, List<List<Comparable>> rollupJobInfos) {
        for (AlterJobV2 alterJob : alterJobsV2.values()) {
            if (alterJob.getDbId() != db.getId()) {
                continue;
            }
            alterJob.getInfo(rollupJobInfos);
        }
    }

    @Override
    public ShowResultSet process(List<AlterClause> alterClauses, Database db, OlapTable olapTable)
            throws DdlException, AnalysisException, MetaNotFoundException {
        if (olapTable.existTempPartitions()) {
            throw new DdlException("Can not alter table when there are temp partitions in table");
        }
        if (GlobalStateMgr.getCurrentState().getInsertOverwriteJobMgr().hasRunningOverwriteJob(olapTable.getId())) {
            throw new DdlException("Table[" + olapTable.getName() + "] is doing insert overwrite job, " +
                    "please create materialized view after insert overwrite");
        }
        Optional<AlterClause> alterClauseOptional = alterClauses.stream().findAny();
        if (alterClauseOptional.isPresent()) {
            if (alterClauseOptional.get() instanceof AddRollupClause) {
                if (olapTable.getKeysType() == KeysType.PRIMARY_KEYS) {
                    throw new DdlException(
                            "Do not support add rollup on primary key table[" + olapTable.getName() + "]");
                }
                processBatchAddRollup(alterClauses, db, olapTable);
            } else if (alterClauseOptional.get() instanceof DropRollupClause) {
                processBatchDropRollup(alterClauses, db, olapTable);
            } else {
                Preconditions.checkState(false);
            }
        }
        return null;
    }

    @Override
    public void cancel(CancelStmt stmt) throws DdlException {
        cancel(stmt, "user cancelled");
    }

    public void cancel(CancelStmt stmt, String reason) throws DdlException {
        CancelAlterTableStmt cancelAlterTableStmt = (CancelAlterTableStmt) stmt;

        String dbName = cancelAlterTableStmt.getDbName();
        String tableName = cancelAlterTableStmt.getTableName();
        Preconditions.checkState(!Strings.isNullOrEmpty(dbName));
        Preconditions.checkState(!Strings.isNullOrEmpty(tableName));

        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbName);
        if (db == null) {
            ErrorReport.reportDdlException(ErrorCode.ERR_BAD_DB_ERROR, dbName);
        }

        List<AlterJobV2> rollupJobV2List = new ArrayList<>();
        Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getFullName(), tableName);
        if (table == null) {
            ErrorReport.reportDdlException(ErrorCode.ERR_BAD_TABLE_ERROR, tableName);
        }

        Locker locker = new Locker();
        locker.lockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(table.getId()), LockType.WRITE);
        try {
            if (!(table instanceof OlapTable)) {
                ErrorReport.reportDdlException(ErrorCode.ERR_NOT_OLAP_TABLE, tableName);
            }
            OlapTable olapTable = (OlapTable) table;
            if (olapTable.getState() != OlapTableState.ROLLUP
                    && olapTable.getState() != OlapTableState.WAITING_STABLE) {
                throw new DdlException("Table[" + tableName + "] is not under ROLLUP/WAITING_STABLE. "
                        + "Use 'ALTER TABLE DROP ROLLUP' if you want to.");
            }

            // find from new alter jobs first; no job ids means all unfinished jobs of the table
            List<Long> alterJobIdList = cancelAlterTableStmt.getAlterJobIdList();
            if (alterJobIdList != null && !alterJobIdList.isEmpty()) {
                // a repeated job id must be cancelled once, or the second attempt is reported as refused
                for (Long jobId : new LinkedHashSet<>(alterJobIdList)) {
                    AlterJobV2 alterJobV2 = getUnfinishedAlterJobV2ByJobId(jobId);
                    if (alterJobV2 == null) {
                        continue;
                    }
                    rollupJobV2List.add(alterJobV2);
                }
            } else {
                rollupJobV2List = getUnfinishedAlterJobV2ByTableId(olapTable.getId());
            }
            if (rollupJobV2List.size() == 0) {
                throw new DdlException("Table[" + tableName + "] is under ROLLUP but job does not exist.");
            }
        } finally {
            locker.unLockTablesWithIntensiveDbLock(db.getId(), Lists.newArrayList(table.getId()), LockType.WRITE);
        }

        // alter job v2's cancel must be called outside the database lock
        List<String> notCancelledJobs = new ArrayList<>();
        for (AlterJobV2 alterJobV2 : rollupJobV2List) {
            // e.g. a lake rollup job in FINISHED_REWRITING refuses to be cancelled. A job the scheduler
            // cancelled meanwhile (e.g. on timeout) also returns false, but it ended as the user asked.
            if (!alterJobV2.cancel(reason) && alterJobV2.getJobState() != AlterJobV2.JobState.CANCELLED) {
                notCancelledJobs.add("JobId: " + alterJobV2.getJobId() + ", State: " + alterJobV2.getJobState());
            }
            if (alterJobV2.isDone()) {
                onJobDone(alterJobV2);
            }
        }
        if (!notCancelledJobs.isEmpty()) {
            throw new DdlException("Job can not be cancelled. " + String.join("; ", notCancelledJobs));
        }
    }

    public void cancelMV(CancelStmt stmt) throws DdlException {
        CancelAlterTableStmt cancelAlterTableStmt = (CancelAlterTableStmt) stmt;

        String dbName = cancelAlterTableStmt.getDbName();
        String tableName = cancelAlterTableStmt.getTableName();
        Preconditions.checkState(!Strings.isNullOrEmpty(dbName));
        Preconditions.checkState(!Strings.isNullOrEmpty(tableName));

        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbName);
        if (db == null) {
            ErrorReport.reportDdlException(ErrorCode.ERR_BAD_DB_ERROR, dbName);
        }
        if (tableName.isEmpty()) {
            throw new DdlException("table name should include in cancel materialized view from db-name.mv-name");
        }

        AlterJobV2 materializedViewJob = null;
        Locker locker = new Locker();
        locker.lockDatabase(db.getId(), LockType.WRITE);
        try {
            for (Table table : GlobalStateMgr.getCurrentState().getLocalMetastore().getTables(db.getId())) {
                if (table instanceof OlapTable) {
                    List<AlterJobV2> rollupJobV2List = getUnfinishedAlterJobV2ByTableId(table.getId());
                    for (AlterJobV2 alterJobV2 : rollupJobV2List) {
                        if (alterJobV2 instanceof RollupJobV2) {
                            if (((RollupJobV2) alterJobV2).getRollupIndexName().equals(tableName)) {
                                materializedViewJob = alterJobV2;
                            }
                        } else if (alterJobV2 instanceof LakeRollupJob) {
                            if (((LakeRollupJob) alterJobV2).getRollupIndexName().equals(tableName)) {
                                materializedViewJob = alterJobV2;
                            }
                        } else if (alterJobV2 instanceof LakeRangeRollupJob) {
                            if (((LakeRangeRollupJob) alterJobV2).getRollupIndexName().equals(tableName)) {
                                materializedViewJob = alterJobV2;
                            }
                        }
                    }
                }
            }
        } finally {
            locker.unLockDatabase(db.getId(), LockType.WRITE);
        }

        if (materializedViewJob == null) {
            throw new DdlException("Table[" + tableName + "] is not under MATERIALIZED VIEW. "
                    + "Use 'DROP MATERIALIZED VIEW' if you want to.");
        } else {
            // alter job v2's cancel must be called outside the database lock
            materializedViewJob.cancel("user cancelled");
            if (materializedViewJob.isDone()) {
                onJobDone(materializedViewJob);
            }
        }
    }

    /**
     * Cancel unfinished rollup jobs for a specific MV name on one table.
     * Returns true if at least one matching unfinished job is found.
     */
    public boolean cancelRollupJobsForForceDrop(long tableId, String mvName, String reason) {
        boolean foundMatchingJob = false;
        List<AlterJobV2> rollupJobs = getUnfinishedAlterJobV2ByTableId(tableId);
        for (AlterJobV2 alterJob : rollupJobs) {
            if (alterJob instanceof RollupJobV2) {
                if (!((RollupJobV2) alterJob).getRollupIndexName().equals(mvName)) {
                    continue;
                }
            } else if (alterJob instanceof LakeRollupJob) {
                if (!((LakeRollupJob) alterJob).getRollupIndexName().equals(mvName)) {
                    continue;
                }
            } else if (alterJob instanceof LakeRangeRollupJob) {
                if (!((LakeRangeRollupJob) alterJob).getRollupIndexName().equals(mvName)) {
                    continue;
                }
            } else {
                continue;
            }

            foundMatchingJob = true;
            alterJob.cancel(reason);
            if (alterJob.isDone()) {
                onJobDone(alterJob);
            }
        }
        return foundMatchingJob;
    }

    // just for ut
    public Map<Long, Set<Long>> getTableRunningJobMap() {
        return tableRunningJobMap;
    }

}
