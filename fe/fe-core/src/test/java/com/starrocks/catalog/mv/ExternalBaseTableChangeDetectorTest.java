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

package com.starrocks.catalog.mv;

import com.google.common.collect.Lists;
import com.starrocks.alter.AlterMVJobExecutor;
import com.starrocks.catalog.BaseTableInfo;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.DeltaLakeTable;
import com.starrocks.catalog.MaterializedView;
import com.starrocks.catalog.MvId;
import com.starrocks.catalog.Table;
import com.starrocks.common.Config;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.connector.ConnectorMetadata;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.LocalMetastore;
import com.starrocks.server.MetadataMgr;
import com.starrocks.type.IntegerType;
import mockit.Delegate;
import mockit.Expectations;
import mockit.Mock;
import mockit.MockUp;
import mockit.Mocked;
import mockit.Verifications;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.starrocks.catalog.mv.DeltaTestTables.CATALOG;

public class ExternalBaseTableChangeDetectorTest {

    private static final String DB = "db1";
    private static final String TABLE = "t";
    private static final String UUID = "uuid";
    private static final String TABLE_IDENTIFIER = TABLE + ":" + UUID;
    private static final List<Column> SCHEMA = List.of(new Column("c1", IntegerType.INT));
    private static final long BASE_VERSION = 0L;
    private static final long BUMPED_VERSION = 1L;
    private static final String STALE_FINGERPRINT = "stale-fingerprint";

    @Mocked
    private GlobalStateMgr globalStateMgr;
    @Mocked
    private LocalMetastore localMetastore;
    @Mocked
    private MetadataMgr metadataMgr;
    @Mocked
    private ConnectorMetadata connectorMetadata;
    @Mocked
    private Locker locker;

    private boolean savedInactiveFlag;
    private boolean savedAutomaticFlag;
    private int inactivationCount;

    @BeforeEach
    public void setUp() {
        pendingCandidates().clear();
        savedInactiveFlag = Config.enable_mv_inactive_by_external_base_table_change;
        savedAutomaticFlag = Config.enable_mv_automatic_inactive_by_base_table_changes;
        Config.enable_mv_inactive_by_external_base_table_change = true;
        Config.enable_mv_automatic_inactive_by_base_table_changes = true;

        inactivationCount = 0;
        new MockUp<AlterMVJobExecutor>() {
            @Mock
            public void inactiveMaterializedViewForExternalBaseChange(MaterializedView mv, String reason) {
                inactivationCount++;
                mv.setInactiveAndReason(reason);
            }
        };
    }

    @AfterEach
    public void tearDown() {
        Config.enable_mv_inactive_by_external_base_table_change = savedInactiveFlag;
        Config.enable_mv_automatic_inactive_by_base_table_changes = savedAutomaticFlag;
    }

    @Test
    public void test_captureBaselines_external() {
        // Given an MV with one external Delta base table and the feature enabled
        // CASE WHEN captureBaselines runs THEN the table's fingerprint and its current version are stored

        BaseTableInfo externalBaseTable = externalBaseTableInfo(DB);
        MaterializedView mv = activeMv(externalBaseTable);
        stubCaptureLookup(deltaTable(DB, BASE_VERSION));

        ExternalBaseTableChangeDetector.captureBaselines(mv, mv.getBaseTableInfos());

        ExternalBaseSnapshot actual = mv.getExternalBaseline(TABLE_IDENTIFIER);
        Assertions.assertEquals(BASE_VERSION, actual.getMetadataVersion());
        Assertions.assertEquals(currentFingerprint(), actual.getFingerprint());
    }

    @Test
    public void test_captureBaselines_internal() {
        // Given an MV whose only base table lives in the internal catalog
        // CASE WHEN captureBaselines runs THEN no baseline is stored

        BaseTableInfo internalBaseTable = new BaseTableInfo(100L, "internal_db", "internal_t", 200L);
        MaterializedView mv = activeMv(internalBaseTable);

        ExternalBaseTableChangeDetector.captureBaselines(mv, mv.getBaseTableInfos());

        Map<String, ExternalBaseSnapshot> actual = mv.getExternalBaselines();
        Assertions.assertTrue(actual.isEmpty());
    }

    @Test
    public void test_captureBaselines_disabled() {
        // Given an external Delta base table but the feature turned off
        // CASE WHEN captureBaselines runs THEN no baseline is stored

        Config.enable_mv_inactive_by_external_base_table_change = false;
        BaseTableInfo externalBaseTable = externalBaseTableInfo(DB);
        MaterializedView mv = activeMv(externalBaseTable);
        stubCaptureLookup(deltaTable(DB, BASE_VERSION));

        ExternalBaseTableChangeDetector.captureBaselines(mv, mv.getBaseTableInfos());

        ExternalBaseSnapshot actual = mv.getExternalBaseline(TABLE_IDENTIFIER);
        Assertions.assertNull(actual);
    }

    @Test
    public void test_captureBaselines_replaces_stale_baselines() {
        // Given an MV that still holds a baseline under an identifier it no longer reads
        // CASE WHEN captureBaselines runs THEN only the baselines of its current base tables remain

        BaseTableInfo externalBaseTable = externalBaseTableInfo(DB);
        MaterializedView mv = activeMv(externalBaseTable);
        mv.setExternalBaselines(Map.of("t:old-uuid", new ExternalBaseSnapshot(BASE_VERSION, STALE_FINGERPRINT)));
        stubCaptureLookup(deltaTable(DB, BASE_VERSION));
        Set<String> expected = Set.of(TABLE_IDENTIFIER);

        ExternalBaseTableChangeDetector.captureBaselines(mv, mv.getBaseTableInfos());

        Set<String> actual = mv.getExternalBaselines().keySet();
        Assertions.assertEquals(expected, actual);
    }

    @Test
    public void test_captureBaselines_skips_unresolvable() {
        // Given an MV whose external base table cannot be resolved
        // CASE WHEN captureBaselines runs THEN the failure is not propagated and the table gets no baseline

        BaseTableInfo externalBaseTable = externalBaseTableInfo(DB);
        MaterializedView mv = activeMv(externalBaseTable);
        new Expectations() {
            {
                metadataMgr.getTable((ConnectContext) any, (BaseTableInfo) any);
                result = new RuntimeException("catalog unreachable");
                minTimes = 0;
            }
        };

        ExternalBaseTableChangeDetector.captureBaselines(mv, mv.getBaseTableInfos());

        ExternalBaseSnapshot actual = mv.getExternalBaseline(TABLE_IDENTIFIER);
        Assertions.assertNull(actual);
    }

    @Test
    public void test_baselinesAfterRefresh_stores_missing() {
        // Given an MV reading one external Delta base table that has no baseline yet
        // CASE WHEN a refresh built on that table's snapshot completes THEN the snapshot's version and fingerprint
        // become the table's baseline

        BaseTableInfo externalBaseTable = externalBaseTableInfo(DB);
        MaterializedView mv = activeMv(externalBaseTable);
        DeltaLakeTable refreshedTable = deltaTable(DB, BUMPED_VERSION);
        String expectedFingerprint = currentFingerprint();

        Map<String, ExternalBaseSnapshot> actual = ExternalBaseTableChangeDetector
                .baselinesAfterRefresh(mv, Map.of(externalBaseTable, refreshedTable)).orElseThrow();

        Assertions.assertEquals(BUMPED_VERSION, actual.get(TABLE_IDENTIFIER).getMetadataVersion());
        Assertions.assertEquals(expectedFingerprint, actual.get(TABLE_IDENTIFIER).getFingerprint());
    }

    @Test
    public void test_baselinesAfterRefresh_keeps_existing() {
        // Given an MV whose external base table already has a baseline that no longer matches the table
        // CASE WHEN a refresh at a newer version completes THEN the baselines stay as they are, since an incremental
        // refresh may leave partitions built on the old schema

        BaseTableInfo externalBaseTable = externalBaseTableInfo(DB);
        MaterializedView mv = activeMv(externalBaseTable);
        mv.setExternalBaselines(Map.of(TABLE_IDENTIFIER, new ExternalBaseSnapshot(BASE_VERSION, STALE_FINGERPRINT)));
        DeltaLakeTable refreshedTable = deltaTable(DB, BUMPED_VERSION);

        Optional<Map<String, ExternalBaseSnapshot>> actual =
                ExternalBaseTableChangeDetector.baselinesAfterRefresh(mv, Map.of(externalBaseTable, refreshedTable));

        Assertions.assertTrue(actual.isEmpty());
    }

    @Test
    public void test_baselinesAfterRefresh_drops_unread() {
        // Given an MV that still holds a baseline under an identifier it no longer reads
        // CASE WHEN a refresh completes THEN only the baselines of the base tables it reads remain

        BaseTableInfo externalBaseTable = externalBaseTableInfo(DB);
        MaterializedView mv = activeMv(externalBaseTable);
        mv.setExternalBaselines(Map.of("t:old-uuid", new ExternalBaseSnapshot(BASE_VERSION, STALE_FINGERPRINT)));
        DeltaLakeTable refreshedTable = deltaTable(DB, BASE_VERSION);
        Set<String> expected = Set.of(TABLE_IDENTIFIER);

        Map<String, ExternalBaseSnapshot> actual = ExternalBaseTableChangeDetector
                .baselinesAfterRefresh(mv, Map.of(externalBaseTable, refreshedTable)).orElseThrow();

        Assertions.assertEquals(expected, actual.keySet());
    }

    @Test
    public void test_baselinesAfterRefresh_skips_recreated() {
        // Given an MV whose base table info records an identifier the refreshed table no longer has (recreated table)
        // CASE WHEN a refresh completes THEN no baseline is added, leaving the identifier mismatch to the drift check

        BaseTableInfo builtOnTable = new BaseTableInfo(CATALOG, DB, TABLE, "t:old-uuid");
        MaterializedView mv = activeMv(builtOnTable);
        DeltaLakeTable recreatedTable = deltaTable(DB, BASE_VERSION);

        Optional<Map<String, ExternalBaseSnapshot>> actual =
                ExternalBaseTableChangeDetector.baselinesAfterRefresh(mv, Map.of(builtOnTable, recreatedTable));

        Assertions.assertTrue(actual.isEmpty());
    }

    @Test
    public void test_baselinesAfterRefresh_disabled() {
        // Given an MV reading an external Delta base table without a baseline, and the feature turned off
        // CASE WHEN a refresh completes THEN the baselines stay as they are

        Config.enable_mv_inactive_by_external_base_table_change = false;
        BaseTableInfo externalBaseTable = externalBaseTableInfo(DB);
        MaterializedView mv = activeMv(externalBaseTable);
        DeltaLakeTable refreshedTable = deltaTable(DB, BASE_VERSION);

        Optional<Map<String, ExternalBaseSnapshot>> actual =
                ExternalBaseTableChangeDetector.baselinesAfterRefresh(mv, Map.of(externalBaseTable, refreshedTable));

        Assertions.assertTrue(actual.isEmpty());
    }

    @Test
    public void test_processPending_leaves_pending_set_empty() {
        // Given an MV in the pending set whose external Delta base table is unchanged
        // CASE WHEN processPending checks it THEN the table is read without MetadataMgr#getTable, so the MV is not put
        // back into the pending set

        BaseTableInfo externalBaseTable = externalBaseTableInfo(DB);
        DeltaLakeTable reloadedTable = deltaTable(DB, BUMPED_VERSION);
        MaterializedView mv = mvWithBaseline(externalBaseTable, currentFingerprint(), reloadedTable);
        stubLeaderState(mv, true, reloadedTable);
        ExternalBaseTableChangeDetector.onExternalBaseLoad(reloadedTable);

        ExternalBaseTableChangeDetector.processPending();

        Assertions.assertTrue(pendingCandidates().isEmpty());
        new Verifications() {
            {
                metadataMgr.getTable((ConnectContext) any, anyString, anyString, anyString);
                times = 0;
            }
        };
    }

    @Test
    public void test_recreated_table_inactivates() {
        // Given an MV built on a Delta table that was dropped and recreated under the same name with the same schema
        // CASE WHEN processPending checks it at the baseline's version THEN the new identity counts as drift

        BaseTableInfo builtOnTable = new BaseTableInfo(CATALOG, DB, TABLE, "t:old-uuid");
        DeltaLakeTable recreatedTable = deltaTable(DB, BASE_VERSION);
        MaterializedView mv = activeMv(builtOnTable);
        mv.setExternalBaselines(Map.of(builtOnTable.getTableIdentifier(),
                new ExternalBaseSnapshot(BASE_VERSION, currentFingerprint())));
        recreatedTable.addRelatedMaterializedView(mv.getMvId());
        stubLeaderState(mv, true, recreatedTable);

        ExternalBaseTableChangeDetector.onExternalBaseLoad(recreatedTable);
        ExternalBaseTableChangeDetector.processPending();

        Assertions.assertEquals(1, inactivationCount);
        Assertions.assertFalse(mv.isActive());
    }

    @Test
    public void test_onExternalBaseLoad_inactivates_when_changed() {
        // Given a leader FE and an active MV whose baseline (old version, stale hash) differs from a reloaded Delta
        // table at a bumped version
        // CASE WHEN onExternalBaseLoad enqueues it and processPending runs THEN the MV is inactivated with the
        // external base table change as its reason

        BaseTableInfo externalBaseTable = externalBaseTableInfo(DB);
        DeltaLakeTable reloadedTable = deltaTable(DB, BUMPED_VERSION);
        MaterializedView mv = mvWithBaseline(externalBaseTable, STALE_FINGERPRINT, reloadedTable);
        stubLeaderState(mv, true, reloadedTable);

        ExternalBaseTableChangeDetector.onExternalBaseLoad(reloadedTable);
        ExternalBaseTableChangeDetector.processPending();

        Assertions.assertEquals(1, inactivationCount);
        Assertions.assertTrue(mv.getInactiveReason().startsWith("external base table changed:"));
    }

    @Test
    public void test_status_changed_during_check_skips() {
        // Given a drifted MV whose status changes while its external base tables are being checked
        // CASE WHEN processPending gets the verdict THEN it inactivates nothing, since the baselines checked may no
        // longer be the MV's

        BaseTableInfo externalBaseTable = externalBaseTableInfo(DB);
        DeltaLakeTable reloadedTable = deltaTable(DB, BUMPED_VERSION);
        MaterializedView mv = mvWithBaseline(externalBaseTable, STALE_FINGERPRINT, reloadedTable);
        String expectedReason = "manual";
        stubLeaderState(mv, true, reloadedTable);
        new Expectations() {
            {
                connectorMetadata.getTable((ConnectContext) any, anyString, anyString);
                result = new Delegate<Table>() {
                    Table getTable(ConnectContext context, String dbName, String tableName) {
                        // a status change landing during the connector call
                        mv.setInactiveAndReason(expectedReason);
                        return reloadedTable;
                    }
                };
                minTimes = 0;
            }
        };

        ExternalBaseTableChangeDetector.onExternalBaseLoad(reloadedTable);
        ExternalBaseTableChangeDetector.processPending();

        Assertions.assertEquals(0, inactivationCount);
        Assertions.assertEquals(expectedReason, mv.getInactiveReason());
    }

    @Test
    public void test_onExternalBaseLoad_same_version_skips() {
        // Given an active MV whose baseline version equals the reloaded Delta table's version (even though the stored
        // hash would not match)
        // CASE WHEN processPending runs THEN the version check treats the table as unchanged

        BaseTableInfo externalBaseTable = externalBaseTableInfo(DB);
        DeltaLakeTable reloadedTable = deltaTable(DB, BASE_VERSION);
        MaterializedView mv = mvWithBaseline(externalBaseTable, STALE_FINGERPRINT, reloadedTable);
        stubLeaderState(mv, true, reloadedTable);

        ExternalBaseTableChangeDetector.onExternalBaseLoad(reloadedTable);
        ExternalBaseTableChangeDetector.processPending();

        Assertions.assertEquals(0, inactivationCount);
    }

    @Test
    public void test_onExternalBaseLoad_bumped_version_same_fingerprint_skips() {
        // Given a reloaded Delta table whose version bumped but whose schema (fingerprint) is unchanged
        // CASE WHEN processPending recomputes the hash and finds it equal to the baseline THEN the MV stays active

        BaseTableInfo externalBaseTable = externalBaseTableInfo(DB);
        DeltaLakeTable reloadedTable = deltaTable(DB, BUMPED_VERSION);
        MaterializedView mv = mvWithBaseline(externalBaseTable, currentFingerprint(), reloadedTable);
        stubLeaderState(mv, true, reloadedTable);

        ExternalBaseTableChangeDetector.onExternalBaseLoad(reloadedTable);
        ExternalBaseTableChangeDetector.processPending();

        Assertions.assertEquals(0, inactivationCount);
    }

    @Test
    public void test_onExternalBaseLoad_deduplicates() {
        // Given a changed MV whose base table reload is observed three times before the daemon runs
        // CASE WHEN processPending runs once THEN the MV is inactivated exactly once

        BaseTableInfo externalBaseTable = externalBaseTableInfo(DB);
        DeltaLakeTable reloadedTable = deltaTable(DB, BUMPED_VERSION);
        MaterializedView mv = mvWithBaseline(externalBaseTable, STALE_FINGERPRINT, reloadedTable);
        int observedReloadCount = 3;
        stubLeaderState(mv, true, reloadedTable);

        for (int i = 0; i < observedReloadCount; i++) {
            ExternalBaseTableChangeDetector.onExternalBaseLoad(reloadedTable);
        }
        ExternalBaseTableChangeDetector.processPending();

        Assertions.assertEquals(1, inactivationCount);
    }

    @Test
    public void test_onExternalBaseLoad_not_leader() {
        // Given an FE that is not the leader
        // CASE WHEN onExternalBaseLoad runs for a changed external base table THEN nothing is enqueued

        BaseTableInfo externalBaseTable = externalBaseTableInfo(DB);
        DeltaLakeTable reloadedTable = deltaTable(DB, BUMPED_VERSION);
        MaterializedView mv = mvWithBaseline(externalBaseTable, STALE_FINGERPRINT, reloadedTable);
        stubLeaderState(mv, false, reloadedTable);

        ExternalBaseTableChangeDetector.onExternalBaseLoad(reloadedTable);

        Assertions.assertTrue(pendingCandidates().isEmpty());
    }

    @Test
    public void test_hasStaleExternalBase_on_follower() {
        // Given a follower FE and an active MV whose external base table drifted from its baseline
        // CASE WHEN the optimizer checks the MV THEN it is reported stale, without waiting for the leader

        BaseTableInfo externalBaseTable = externalBaseTableInfo(DB);
        DeltaLakeTable reloadedTable = deltaTable(DB, BUMPED_VERSION);
        MaterializedView mv = mvWithBaseline(externalBaseTable, STALE_FINGERPRINT, reloadedTable);
        stubLeaderState(mv, false, reloadedTable);

        boolean actual = ExternalBaseTableChangeDetector.hasStaleExternalBase(mv);

        Assertions.assertTrue(actual);
    }

    @Test
    public void test_hasStaleExternalBase_without_baseline() {
        // Given an MV that has no baseline for its external base table, such as one created before this detection
        // CASE WHEN the optimizer checks the MV THEN it is not reported stale

        BaseTableInfo externalBaseTable = externalBaseTableInfo(DB);
        DeltaLakeTable reloadedTable = deltaTable(DB, BUMPED_VERSION);
        MaterializedView mv = activeMv(externalBaseTable);
        stubLeaderState(mv, false, reloadedTable);

        boolean actual = ExternalBaseTableChangeDetector.hasStaleExternalBase(mv);

        Assertions.assertFalse(actual);
    }

    @SuppressWarnings("unchecked")
    private static Set<MvId> pendingCandidates() {
        try {
            Field pending = ExternalBaseTableChangeDetector.class.getDeclaredField("PENDING_INACTIVATION_CANDIDATES");
            pending.setAccessible(true);
            return (Set<MvId>) pending.get(null);
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }

    private static String currentFingerprint() {
        return ExternalBaseSnapshot.of(deltaTable(DB, BASE_VERSION)).orElseThrow().getFingerprint();
    }

    private void stubCaptureLookup(Table table) {
        new Expectations() {
            {
                GlobalStateMgr.getCurrentState();
                result = globalStateMgr;
                minTimes = 0;
                globalStateMgr.getMetadataMgr();
                result = metadataMgr;
                minTimes = 0;
                metadataMgr.getTable((ConnectContext) any, (BaseTableInfo) any);
                result = Optional.of(table);
                minTimes = 0;
            }
        };
    }

    private void stubLeaderState(MaterializedView mv, boolean isLeader, Table reloadedTable) {
        // A real database holding the mv, so that MaterializedView#isInCatalog finds it.
        Database db = new Database(mv.getDbId(), "mv_db");
        db.registerTableUnlocked(mv);
        new Expectations() {
            {
                localMetastore.getDb(anyLong);
                result = db;
                minTimes = 0;
            }
        };
        new Expectations() {
            {
                GlobalStateMgr.getCurrentState();
                result = globalStateMgr;
                minTimes = 0;
                globalStateMgr.isLeader();
                result = isLeader;
                minTimes = 0;
                globalStateMgr.getLocalMetastore();
                result = localMetastore;
                minTimes = 0;
                localMetastore.getMaterializedView((MvId) any);
                result = mv;
                minTimes = 0;
                globalStateMgr.getMetadataMgr();
                result = metadataMgr;
                minTimes = 0;
                metadataMgr.getOptionalMetadata(anyString);
                result = Optional.of(connectorMetadata);
                minTimes = 0;
                connectorMetadata.getTable((ConnectContext) any, anyString, anyString);
                result = reloadedTable;
                minTimes = 0;
            }
        };
    }

    private static MaterializedView mvWithBaseline(BaseTableInfo baseTableInfo, String fingerprint,
                                                   DeltaLakeTable baseTable) {
        MaterializedView mv = activeMv(baseTableInfo);
        mv.setExternalBaselines(Map.of(baseTableInfo.getTableIdentifier(),
                new ExternalBaseSnapshot(BASE_VERSION, fingerprint)));
        baseTable.addRelatedMaterializedView(mv.getMvId());
        return mv;
    }

    private static MaterializedView activeMv(BaseTableInfo baseTableInfo) {
        MaterializedView mv = new MaterializedView();
        mv.setId(1L);
        mv.setName("mv");
        mv.setBaseTableInfos(Lists.newArrayList(baseTableInfo));
        return mv;
    }

    private static BaseTableInfo externalBaseTableInfo(String dbName) {
        return new BaseTableInfo(CATALOG, dbName, TABLE, TABLE_IDENTIFIER);
    }

    private static DeltaLakeTable deltaTable(String dbName, long version) {
        return DeltaTestTables.deltaTable(dbName, TABLE, UUID, version, SCHEMA);
    }
}
