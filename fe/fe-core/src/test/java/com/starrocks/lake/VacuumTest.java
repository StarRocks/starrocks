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

package com.starrocks.lake;

import com.starrocks.alter.MaterializedViewHandler;
import com.starrocks.alter.SchemaChangeHandler;
import com.starrocks.alter.reshard.ReshardingPhysicalPartition;
import com.starrocks.alter.reshard.TabletReshardJob;
import com.starrocks.alter.reshard.TabletReshardJobMgr;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.GlobalStateMgrTestUtil;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.Tablet;
import com.starrocks.catalog.VacuumState;
import com.starrocks.common.Config;
import com.starrocks.common.FeConstants;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.lake.snapshot.ClusterSnapshotMgr;
import com.starrocks.lake.vacuum.AutovacuumDaemon;
import com.starrocks.lake.vacuum.FullVacuumDaemon;
import com.starrocks.proto.StatusPB;
import com.starrocks.proto.VacuumFullRequest;
import com.starrocks.proto.VacuumFullResponse;
import com.starrocks.proto.VacuumRequest;
import com.starrocks.proto.VacuumResponse;
import com.starrocks.proto.VacuumStatePB;
import com.starrocks.qe.ConnectContext;
import com.starrocks.rpc.BrpcProxy;
import com.starrocks.rpc.LakeService;
import com.starrocks.rpc.LakeServiceWithMetrics;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.LocalMetastore;
import com.starrocks.server.RunMode;
import com.starrocks.server.WarehouseManager;
import com.starrocks.system.ComputeNode;
import com.starrocks.transaction.GlobalTransactionMgr;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import com.starrocks.warehouse.Warehouse;
import com.starrocks.warehouse.cngroup.ComputeResource;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
<<<<<<< HEAD
=======
import java.util.Map;
import java.util.Optional;
>>>>>>> 9a3d6170432 ([BugFix][RB-3009] Hold vacuum until a tablet split or merge is past the grace period (#75826))
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.anyInt;
import static org.mockito.Mockito.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

public class VacuumTest {
    private static Database db;
    private static OlapTable olapTable;
    private static OlapTable olapTable2;
    private static OlapTable olapTable7;
    private static PhysicalPartition partition;
    private static WarehouseManager warehouseManager;
    private static ComputeNode computeNode;
    private static LakeService lakeService;
    private static ConnectContext connectContext;
    protected static StarRocksAssert starRocksAssert;


    @BeforeAll
    public static void setUp() throws Exception {
        FeConstants.runningUnitTest = true;
        UtFrameUtils.createMinStarRocksCluster(RunMode.SHARED_DATA);
        // create connect context
        connectContext = UtFrameUtils.createDefaultCtx();
        starRocksAssert = new StarRocksAssert(connectContext);
        starRocksAssert.withDatabase(GlobalStateMgrTestUtil.testDb1)
                    .useDatabase(GlobalStateMgrTestUtil.testDb1);

        starRocksAssert.withTable("CREATE TABLE testTable1\n" +
                    "(\n" +
                    "    v1 date,\n" +
                    "    v2 int,\n" +
                    "    v3 int\n" +
                    ")\n" +
                    "DUPLICATE KEY(`v1`)\n" +
                    "DISTRIBUTED BY HASH(v1) BUCKETS 1\n" +
                    "PROPERTIES('replication_num' = '1');");

        starRocksAssert.withTable("CREATE TABLE testTable2\n" +
                    "(\n" +
                    "    v1 date,\n" +
                    "    v2 int,\n" +
                    "    v3 int\n" +
                    ")\n" +
                    "DUPLICATE KEY(`v1`)\n" +
                    "DISTRIBUTED BY HASH(v1) BUCKETS 1\n" +
                    "PROPERTIES('file_bundling' = 'true');");

        starRocksAssert.withTable("CREATE TABLE testTable7\n" +
                    "(\n" +
                    "    v1 date,\n" +
                    "    v2 int,\n" +
                    "    v3 int\n" +
                    ")\n" +
                    "DUPLICATE KEY(`v1`)\n" +
                    "DISTRIBUTED BY HASH(v1) BUCKETS 1\n" +
                    "PROPERTIES('file_bundling' = 'true');");

        db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(GlobalStateMgrTestUtil.testDb1);
        olapTable = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                    .getTable(db.getFullName(), GlobalStateMgrTestUtil.testTable1);
        olapTable2 = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                    .getTable(db.getFullName(), GlobalStateMgrTestUtil.testTable2);
        olapTable7 = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                    .getTable(db.getFullName(), GlobalStateMgrTestUtil.testTable7);

        warehouseManager = mock(WarehouseManager.class);
        computeNode = mock(ComputeNode.class);


        when(warehouseManager.getBackgroundWarehouse()).thenReturn(mock(Warehouse.class));
        when(warehouseManager.getComputeNodeAssignedToTablet((ComputeResource) any(), anyLong()))
                .thenReturn(computeNode);

        when(computeNode.getHost()).thenReturn("localhost");
        when(computeNode.getBrpcPort()).thenReturn(8080);

    }

    @AfterAll
    public static void clear() {
        db.dropTable(olapTable.getName());
        db.dropTable(olapTable2.getName());
        db.dropTable(olapTable7.getName());
    }

    // A BE response state for a drained fresh round: the incremental coordinator advances the
    // lastSuccVacuumVersion watermark (and clears a crossed metadataSwitchVersion) to the pass retain
    // floor reported via passStartVersion, rather than the legacy vacuumedVersion field.
    private static VacuumStatePB drainedStateAtFloor(long floor) {
        VacuumStatePB state = new VacuumStatePB();
        state.toDeleteLow = 0L;
        state.toDeleteHigh = 0L;
        state.nextProposeStartVersion = 0L;
        state.passStartVersion = floor;
        return state;
    }

    @Test
    public void testLastSuccVacuumVersionUpdate() throws Exception {
        partition = olapTable.getPhysicalPartitions().stream().findFirst().orElse(null);
        partition.setVisibleVersion(10L, System.currentTimeMillis());
        partition.setMinRetainVersion(10L);
        partition.setMetadataSwitchVersion(5L);
        partition.setLastSuccVacuumVersion(4L);
        partition.setLastMinActiveTxnId(1L);  // confirmed predecessor so the round runs (Option A debounce)

        AutovacuumDaemon autovacuumDaemon = new AutovacuumDaemon();

        VacuumResponse mockResponse = new VacuumResponse();
        mockResponse.status = new StatusPB();
        mockResponse.status.statusCode = 0;
        mockResponse.vacuumedFiles = 10L;
        mockResponse.vacuumedFileSize = 1024L;
        mockResponse.vacuumedVersion = 5L;
        mockResponse.extraFileSize = 1024L;
        mockResponse.tabletInfos = new ArrayList<>();
        mockResponse.vacuumState = drainedStateAtFloor(5L);

        Future<VacuumResponse> mockFuture = mock(Future.class);
        when(mockFuture.get()).thenReturn(mockResponse);

        lakeService = mock(LakeService.class);
        when(lakeService.vacuum(any(VacuumRequest.class))).thenReturn(mockFuture);
        try (MockedStatic<BrpcProxy> mockBrpcProxyStatic = mockStatic(BrpcProxy.class)) {
            mockBrpcProxyStatic.when(() -> BrpcProxy.getLakeService(anyString(), anyInt())).thenReturn(lakeService);
            autovacuumDaemon.testVacuumPartitionImpl(db, olapTable, partition);
        }
        
        Assertions.assertEquals(5L, partition.getLastSuccVacuumVersion());

        mockResponse.vacuumedVersion = 7L;
        mockResponse.vacuumState = drainedStateAtFloor(7L);
        try (MockedStatic<BrpcProxy> mockBrpcProxyStatic = mockStatic(BrpcProxy.class)) {
            mockBrpcProxyStatic.when(() -> BrpcProxy.getLakeService(anyString(), anyInt())).thenReturn(lakeService);
            autovacuumDaemon.testVacuumPartitionImpl(db, olapTable, partition);
        }
        Assertions.assertEquals(7L, partition.getLastSuccVacuumVersion());
        Assertions.assertEquals(0L, partition.getMetadataSwitchVersion());
    }

    // The lake_vacuum_reset_partition_ids escape hatch: when a listed partition is processed,
    // vacuumPartitionImpl must force-reset its VacuumState -- discarding the in-flight proposal / resume cursor
    // / pass generation while preserving minRetainedVersion (the already-vacuumed walk floor) -- consume the id
    // exactly once, and skip the round (returning before any BE RPC, so none is mocked here).
    @Test
    public void testForceResetPartitionVacuumState() throws Exception {
        PhysicalPartition part = olapTable7.getPhysicalPartitions().stream().findFirst().orElse(null);

        // Seed an in-flight pass whose retain floor must survive the reset.
        VacuumState state = part.getVacuumState();
        state.setMinRetainedVersion(8L);
        state.advance(10L, 15L, 12L, true, 8L, new HashSet<>(Arrays.asList(100L)));
        Assertions.assertTrue(state.isInFlight());

        String saved = Config.lake_vacuum_reset_partition_ids;
        try {
            Config.lake_vacuum_reset_partition_ids = String.valueOf(part.getId());
            AutovacuumDaemon daemon = new AutovacuumDaemon();
            daemon.testVacuumPartitionImpl(db, olapTable7, part);

            // The id is consumed exactly once.
            Assertions.assertEquals("", Config.lake_vacuum_reset_partition_ids);
            // The in-flight pass is discarded...
            VacuumState after = part.getVacuumState();
            Assertions.assertFalse(after.isInFlight());
            Assertions.assertEquals(0L, after.getNextProposeStartVersion());
            Assertions.assertEquals(0L, after.getPassStartVersion());
            Assertions.assertTrue(after.getPassStartIndexIds().isEmpty());
            // ...but the already-vacuumed floor is preserved.
            Assertions.assertEquals(8L, after.getMinRetainedVersion());
        } finally {
            Config.lake_vacuum_reset_partition_ids = saved;
        }
    }

    @Test
    public void testVacuumRequestCarriesTimeout() throws Exception {
        partition = olapTable.getPhysicalPartitions().stream().findFirst().orElse(null);
        partition.setVisibleVersion(10L, System.currentTimeMillis());
        partition.setMinRetainVersion(10L);
        partition.setLastSuccVacuumVersion(4L);
        partition.setLastMinActiveTxnId(1L);  // confirmed predecessor so the round runs (Option A debounce)

        AutovacuumDaemon autovacuumDaemon = new AutovacuumDaemon();

        VacuumResponse mockResponse = new VacuumResponse();
        mockResponse.status = new StatusPB();
        mockResponse.status.statusCode = 0;
        mockResponse.vacuumedFiles = 10L;
        mockResponse.vacuumedFileSize = 1024L;
        mockResponse.vacuumedVersion = 5L;
        mockResponse.extraFileSize = 1024L;
        mockResponse.tabletInfos = new ArrayList<>();

        Future<VacuumResponse> mockFuture = mock(Future.class);
        when(mockFuture.get()).thenReturn(mockResponse);

        lakeService = mock(LakeService.class);
        ArgumentCaptor<VacuumRequest> requestCaptor = ArgumentCaptor.forClass(VacuumRequest.class);
        when(lakeService.vacuum(requestCaptor.capture())).thenReturn(mockFuture);
        try (MockedStatic<BrpcProxy> mockBrpcProxyStatic = mockStatic(BrpcProxy.class)) {
            mockBrpcProxyStatic.when(() -> BrpcProxy.getLakeService(anyString(), anyInt())).thenReturn(lakeService);
            autovacuumDaemon.testVacuumPartitionImpl(db, olapTable, partition);
        }

        Assertions.assertFalse(requestCaptor.getAllValues().isEmpty());
        for (VacuumRequest request : requestCaptor.getAllValues()) {
            // The BE aborts the vacuum task once this duration has elapsed, so it must match
            // the longest the FE actually waits, i.e. the brpc timeout of the vacuum RPC.
            Assertions.assertEquals(LakeService.TIMEOUT_VACUUM, (long) request.timeoutMs);
        }
    }

    @Test
    public void testTxnLogSweepDebounce() throws Exception {
        // Option A (complete-round skip): an unconfirmed minActiveTxnId never drives a vacuum round; only a
        // value confirmed by the previous round (non-decreasing) is acted on, sweeping with that older value.
        partition = olapTable.getPhysicalPartitions().stream().findFirst().orElse(null);
        Assertions.assertNotNull(partition);
        partition.setVisibleVersion(10L, System.currentTimeMillis());
        partition.setMinRetainVersion(10L);
        partition.setLastSuccVacuumVersion(4L);

        // Round 1: no confirmed predecessor (lastMinActiveTxnId == 0) -> the whole round is skipped.
        partition.setLastMinActiveTxnId(0L);
        List<VacuumRequest> round1 = runVacuumCaptureRequests();
        Assertions.assertTrue(round1.isEmpty(), "first round must be skipped entirely");
        long cur = partition.getLastMinActiveTxnId();   // seeded with the observed computeMinActiveTxnId()
        Assertions.assertTrue(cur > 0);

        // Round 2: confirmed non-decreasing -> run, sweeping with the PREVIOUS (older, lower) value, not cur.
        long former = Math.max(1L, cur - 1);
        partition.setLastMinActiveTxnId(former);
        List<VacuumRequest> round2 = runVacuumCaptureRequests();
        Assertions.assertFalse(round2.isEmpty(), "confirmed round must run");
        boolean swept = false;
        for (VacuumRequest req : round2) {
            Assertions.assertEquals(former, (long) req.minActiveTxnId,
                    "must act on the confirmed previous-round watermark, not the current observation");
            if (Boolean.TRUE.equals(req.deleteTxnLog)) {
                swept = true;
            }
        }
        Assertions.assertTrue(swept, "confirmed round must sweep txn logs on one node");

        // Round 3: regression (former set far above any real txn id) -> the whole round is skipped.
        partition.setLastMinActiveTxnId(Long.MAX_VALUE);
        List<VacuumRequest> round3 = runVacuumCaptureRequests();
        Assertions.assertTrue(round3.isEmpty(), "regression round must be skipped entirely");
    }

    /**
     * A tablet split/merge installs a new index generation at the reshard commit version, and its
     * tablets hold no metadata below that version. The retain floor must therefore never be sent
     * below the base generation's takeoverVersion, however low the configured floor is.
     */
    @Test
    public void testAutovacuumClampsMinRetainVersionToBaseTakeoverVersion() throws Exception {
        partition = olapTable.getPhysicalPartitions().stream().findFirst().orElse(null);
        Assertions.assertNotNull(partition);
        partition.setVisibleVersion(100L, System.currentTimeMillis());
        // No explicit pin, so the floor comes from the config alone.
        partition.setMinRetainVersion(0L);
        partition.setLastSuccVacuumVersion(0L);

        MaterializedIndex baseIndex = partition.getLatestBaseIndex();
        long savedTakeover = baseIndex.getTakeoverVersion();
        int savedMaxPrevious = Config.lake_autovacuum_max_previous_versions;
        try {
            // Floor becomes max(1, 100 - 80) = 20, i.e. below the reshard commit version below.
            Config.lake_autovacuum_max_previous_versions = 80;

            baseIndex.setTakeoverVersion(30L);
            Assertions.assertEquals(30L, captureMinRetainVersion(),
                    "the floor must be raised to the takeover: version 20 does not exist for these tablets");

            baseIndex.setTakeoverVersion(0L);
            Assertions.assertEquals(20L, captureMinRetainVersion(),
                    "a generation that was not installed by a reshard must leave the floor alone");
        } finally {
            Config.lake_autovacuum_max_previous_versions = savedMaxPrevious;
            baseIndex.setTakeoverVersion(savedTakeover);
            partition.setLastVacuumTime(0L);
        }
    }

    /**
     * The scheduling check must use the clamped floor too. A partition whose lastSuccVacuumVersion has
     * already caught up with the lower unclamped floor would otherwise be rejected before any round
     * carrying the takeover floor is ever sent.
     */
    @Test
    public void testShouldVacuumUsesTheClampedRetainFloor() throws Exception {
        partition = olapTable.getPhysicalPartitions().stream().findFirst().orElse(null);
        Assertions.assertNotNull(partition);
        partition.setVisibleVersion(100L, System.currentTimeMillis());
        partition.setMinRetainVersion(0L);
        partition.setLastVacuumTime(0L);
        // Vacuum has already reached the unclamped floor of max(1, 100 - 80) = 20.
        partition.setLastSuccVacuumVersion(20L);

        MaterializedIndex baseIndex = partition.getLatestBaseIndex();
        long savedTakeover = baseIndex.getTakeoverVersion();
        int savedMaxPrevious = Config.lake_autovacuum_max_previous_versions;
        boolean savedDetect = Config.lake_autovacuum_detect_vaccumed_version;
        try {
            Config.lake_autovacuum_max_previous_versions = 80;
            Config.lake_autovacuum_detect_vaccumed_version = true;
            AutovacuumDaemon daemon = new AutovacuumDaemon();

            baseIndex.setTakeoverVersion(0L);
            Assertions.assertFalse(daemon.shouldVacuum(partition),
                    "with the floor already vacuumed and no reshard, the partition must stay unscheduled");

            baseIndex.setTakeoverVersion(30L);
            Assertions.assertTrue(daemon.shouldVacuum(partition),
                    "the takeover raises the floor above lastSuccVacuumVersion, so a round is still owed");
        } finally {
            Config.lake_autovacuum_detect_vaccumed_version = savedDetect;
            Config.lake_autovacuum_max_previous_versions = savedMaxPrevious;
            baseIndex.setTakeoverVersion(savedTakeover);
            partition.setLastSuccVacuumVersion(0L);
            partition.setLastVacuumTime(0L);
        }
    }

    /**
     * Runs one vacuum round and returns the minRetainVersion it sent. The first round only seeds
     * lastMinActiveTxnId; a round runs for real once that value has a confirmed, non-decreasing
     * predecessor, so the seeding round is discarded here.
     */
    private long captureMinRetainVersion() throws Exception {
        partition.setLastVacuumTime(0L);
        partition.setLastMinActiveTxnId(0L);
        runVacuumCaptureRequests();
        partition.setLastMinActiveTxnId(Math.max(1L, partition.getLastMinActiveTxnId() - 1));
        partition.setLastVacuumTime(0L);
        List<VacuumRequest> requests = runVacuumCaptureRequests();
        Assertions.assertFalse(requests.isEmpty(), "the vacuum round must have sent a request");
        return requests.get(0).minRetainVersion;
    }

    private List<VacuumRequest> runVacuumCaptureRequests() throws Exception {
        VacuumResponse mockResponse = new VacuumResponse();
        mockResponse.status = new StatusPB();
        mockResponse.status.statusCode = 0;
        mockResponse.vacuumedFiles = 0L;
        mockResponse.vacuumedFileSize = 0L;
        mockResponse.vacuumedVersion = 0L;
        mockResponse.extraFileSize = 0L;
        mockResponse.tabletInfos = new ArrayList<>();

        Future<VacuumResponse> mockFuture = mock(Future.class);
        when(mockFuture.get()).thenReturn(mockResponse);

        LakeService svc = mock(LakeService.class);
        ArgumentCaptor<VacuumRequest> captor = ArgumentCaptor.forClass(VacuumRequest.class);
        when(svc.vacuum(captor.capture())).thenReturn(mockFuture);

        AutovacuumDaemon daemon = new AutovacuumDaemon();
        try (MockedStatic<BrpcProxy> mockBrpc = mockStatic(BrpcProxy.class)) {
            mockBrpc.when(() -> BrpcProxy.getLakeService(anyString(), anyInt())).thenReturn(svc);
            daemon.testVacuumPartitionImpl(db, olapTable, partition);
        }
        return captor.getAllValues();
    }

    @Test
    public void testAggregateVacuum() throws Exception {
        partition = olapTable2.getPhysicalPartitions().stream().findFirst().orElse(null);
        partition.setVisibleVersion(10L, System.currentTimeMillis());
        partition.setMinRetainVersion(10L);
        partition.setLastSuccVacuumVersion(4L);
        partition.setLastMinActiveTxnId(1L);  // confirmed predecessor so the round runs (Option A debounce)

        AutovacuumDaemon autovacuumDaemon = new AutovacuumDaemon();

        VacuumResponse mockResponse = new VacuumResponse();
        mockResponse.status = new StatusPB();
        mockResponse.status.statusCode = 0;
        mockResponse.vacuumedFiles = 10L;
        mockResponse.vacuumedFileSize = 1024L;
        mockResponse.vacuumedVersion = 5L;
        mockResponse.extraFileSize = 1024L;
        mockResponse.tabletInfos = new ArrayList<>();
        mockResponse.vacuumState = drainedStateAtFloor(5L);

        Future<VacuumResponse> mockFuture = mock(Future.class);
        when(mockFuture.get()).thenReturn(mockResponse);

        lakeService = mock(LakeService.class);
        when(lakeService.vacuum(any(VacuumRequest.class))).thenReturn(mockFuture);
        try (MockedStatic<BrpcProxy> mockBrpcProxyStatic = mockStatic(BrpcProxy.class)) {
            mockBrpcProxyStatic.when(() -> BrpcProxy.getLakeService(anyString(), anyInt())).thenReturn(lakeService);
            autovacuumDaemon.testVacuumPartitionImpl(db, olapTable2, partition);
        }

        Assertions.assertEquals(5L, partition.getLastSuccVacuumVersion());

        mockResponse.vacuumedVersion = 7L;
        mockResponse.vacuumState = drainedStateAtFloor(7L);
        try (MockedStatic<BrpcProxy> mockBrpcProxyStatic = mockStatic(BrpcProxy.class)) {
            mockBrpcProxyStatic.when(() -> BrpcProxy.getLakeService(anyString(), anyInt())).thenReturn(lakeService);
            autovacuumDaemon.testVacuumPartitionImpl(db, olapTable2, partition);
        }
        Assertions.assertEquals(7L, partition.getLastSuccVacuumVersion());
    }

    @Test
    public void testMetadataSwitchVersionVacuum() throws Exception {
        partition = olapTable2.getPhysicalPartitions().stream().findFirst().orElse(null);
        partition.setVisibleVersion(10L, System.currentTimeMillis());
        partition.setMinRetainVersion(0L);
        partition.setLastSuccVacuumVersion(4L);
        partition.setMetadataSwitchVersion(6L);
        partition.setLastMinActiveTxnId(1L);  // confirmed predecessor so the round runs (Option A debounce)

        AutovacuumDaemon autovacuumDaemon = new AutovacuumDaemon();

        VacuumResponse mockResponse = new VacuumResponse();
        mockResponse.status = new StatusPB();
        mockResponse.status.statusCode = 0;
        mockResponse.vacuumedFiles = 10L;
        mockResponse.vacuumedFileSize = 1024L;
        mockResponse.vacuumedVersion = 5L;
        mockResponse.extraFileSize = 1024L;
        mockResponse.tabletInfos = new ArrayList<>();
        mockResponse.vacuumState = drainedStateAtFloor(5L);

        Future<VacuumResponse> mockFuture = mock(Future.class);
        when(mockFuture.get()).thenReturn(mockResponse);

        lakeService = mock(LakeService.class);
        when(lakeService.vacuum(any(VacuumRequest.class))).thenReturn(mockFuture);
        try (MockedStatic<BrpcProxy> mockBrpcProxyStatic = mockStatic(BrpcProxy.class)) {
            mockBrpcProxyStatic.when(() -> BrpcProxy.getLakeService(anyString(), anyInt())).thenReturn(lakeService);
            autovacuumDaemon.testVacuumPartitionImpl(db, olapTable2, partition);
        }

        Assertions.assertEquals(5L, partition.getLastSuccVacuumVersion());
        Assertions.assertEquals(6L, partition.getMetadataSwitchVersion());

        mockResponse.vacuumedVersion = 7L;
        mockResponse.vacuumState = drainedStateAtFloor(7L);
        try (MockedStatic<BrpcProxy> mockBrpcProxyStatic = mockStatic(BrpcProxy.class)) {
            mockBrpcProxyStatic.when(() -> BrpcProxy.getLakeService(anyString(), anyInt())).thenReturn(lakeService);
            autovacuumDaemon.testVacuumPartitionImpl(db, olapTable2, partition);
        }
        Assertions.assertEquals(7L, partition.getLastSuccVacuumVersion());
        Assertions.assertEquals(0L, partition.getMetadataSwitchVersion());
    }

    @Test
    public void testFullVacuumBasic() {
        GlobalStateMgr currentState = GlobalStateMgr.getCurrentState();
        FullVacuumDaemon fullVacuumDaemon = new FullVacuumDaemon();

        Set<Long> allTabletIds = new HashSet<>();
        long testDbId = 0;
        List<Long> dbIds = currentState.getLocalMetastore().getDbIds();
        for (Long dbId : dbIds) {
            Database currDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
            if (currDb != null && !currDb.isSystemDatabase()) {
                testDbId = dbId;
                break;
            }
        }
        final Database sourceDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(testDbId);
        for (Table tbl : sourceDb.getTables()) {
            if (tbl.isOlapTable()) {
                OlapTable olapTbl = (OlapTable) tbl;
                for (PhysicalPartition part : olapTbl.getPhysicalPartitions()) {
                    part.setLastFullVacuumTime(1L);
                    for (MaterializedIndex index : part.getLatestMaterializedIndices(MaterializedIndex.IndexExtState.ALL)) {
                        allTabletIds.addAll(index.getTablets().stream().map(Tablet::getId).toList());
                    }
                }
            }
        }

        new MockUp<PhysicalPartition>() {
            @Mock
            public long getVisibleVersion() {
                return 10L;
            }
        };

        new MockUp<Table>() {
            @Mock
            public boolean isCloudNativeTableOrMaterializedView() {
                return true;
            }
        };

        new MockUp<LocalMetastore>() {
            @Mock
            public Database getDb(long dbId) {
                return sourceDb;
            }

            @Mock
            public List<Table> getTables(Long dbId) {
                return sourceDb.getTables();
            }
        };

        new MockUp<WarehouseManager>() {
            @Mock
            public ComputeNode getComputeNodeAssignedToTablet(ComputeResource computeResource, long tabletId) {
                return new ComputeNode();
            }
        };

        new MockUp<BrpcProxy>() {
            @Mock
            public LakeService getLakeService(String host, int port) {
                return new LakeServiceWithMetrics(null);
            }
        };
        
        new MockUp<LakeServiceWithMetrics>() {
            @Mock
            public Future<VacuumFullResponse> vacuumFull(VacuumFullRequest request) {
                VacuumFullResponse resp = new VacuumFullResponse();
                resp.status = new StatusPB();
                resp.status.statusCode = 0;
                resp.vacuumedFiles = 1L;
                resp.vacuumedFileSize = 1L;
                return CompletableFuture.completedFuture(resp);
            }
        };

        final StarOSAgent starOSAgent = new StarOSAgent();
        final ClusterSnapshotMgr clusterSnapshotMgr = new ClusterSnapshotMgr();
        final WarehouseManager curWarehouseManager = new WarehouseManager();
        new MockUp<GlobalStateMgr>() {
            @Mock
            public ClusterSnapshotMgr getClusterSnapshotMgr() {
                return clusterSnapshotMgr;
            }

            @Mock
            public WarehouseManager getWarehouseMgr() {
                return curWarehouseManager;
            }

            @Mock
            public StarOSAgent getStarOSAgent() {
                return starOSAgent;
            }
        };

        new MockUp<VacuumFullRequest>() {
            @Mock
            public void setRetainVersions(List<Long> retainVersions) {
                Assertions.assertEquals(1, retainVersions.size());
                return;
            }
        };

        new MockUp<ClusterSnapshotMgr>() {
            @Mock
            public long getSafeDeletionTimeMs() {
                return 454545L;
            }
        };

        int oldValue1 = Config.lake_fullvacuum_parallel_partitions;
        long oldValue2 = Config.lake_fullvacuum_partition_naptime_seconds;
        // runningUnitTest is the only thing keeping the singleton AutovacuumDaemon (2s tick) and
        // FullVacuumDaemon off these very partitions, so restore it even when the round below throws:
        // leaking it would leave both daemons vacuuming behind every later case and @AfterAll.
        Config.lake_enable_fullvacuum = true;
        FeConstants.runningUnitTest = false;
        try {
            Config.lake_fullvacuum_parallel_partitions = 1;
            Config.lake_fullvacuum_partition_naptime_seconds = 0;
            Deencapsulation.invoke(fullVacuumDaemon, "runAfterLeaseValid");
        } finally {
            Config.lake_fullvacuum_partition_naptime_seconds = oldValue2;
            Config.lake_fullvacuum_parallel_partitions = oldValue1;
            FeConstants.runningUnitTest = true;
            Config.lake_enable_fullvacuum = false;
        }
    }

    @Test
    public void testFullVacuumMaxCheckVersionRespectsMinRetainVersion() {
        GlobalStateMgr currentState = GlobalStateMgr.getCurrentState();
        FullVacuumDaemon fullVacuumDaemon = new FullVacuumDaemon();

        long expectedVisibleVersion = 10L;
        long expectedMinRetainVersion = 6L;

        long testDbId = 0;
        List<Long> dbIds = currentState.getLocalMetastore().getDbIds();
        for (Long dbId : dbIds) {
            Database currDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
            if (currDb != null && !currDb.isSystemDatabase()) {
                testDbId = dbId;
                break;
            }
        }
        final Database sourceDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(testDbId);
        for (Table tbl : sourceDb.getTables()) {
            if (tbl.isOlapTable()) {
                OlapTable olapTbl = (OlapTable) tbl;
                for (PhysicalPartition part : olapTbl.getPhysicalPartitions()) {
                    part.setLastFullVacuumTime(1L);
                    part.setMinRetainVersion(expectedMinRetainVersion);
                }
            }
        }

        new MockUp<PhysicalPartition>() {
            @Mock
            public long getVisibleVersion() {
                return expectedVisibleVersion;
            }
        };

        new MockUp<Table>() {
            @Mock
            public boolean isCloudNativeTableOrMaterializedView() {
                return true;
            }
        };

        new MockUp<LocalMetastore>() {
            @Mock
            public Database getDb(long dbId) {
                return sourceDb;
            }

            @Mock
            public List<Table> getTables(Long dbId) {
                return sourceDb.getTables();
            }
        };

        new MockUp<WarehouseManager>() {
            @Mock
            public ComputeNode getComputeNodeAssignedToTablet(ComputeResource computeResource, long tabletId) {
                return new ComputeNode();
            }
        };

        new MockUp<BrpcProxy>() {
            @Mock
            public LakeService getLakeService(String host, int port) {
                return new LakeServiceWithMetrics(null);
            }
        };

        new MockUp<LakeServiceWithMetrics>() {
            @Mock
            public Future<VacuumFullResponse> vacuumFull(VacuumFullRequest request) {
                VacuumFullResponse resp = new VacuumFullResponse();
                resp.status = new StatusPB();
                resp.status.statusCode = 0;
                resp.vacuumedFiles = 1L;
                resp.vacuumedFileSize = 1L;
                return CompletableFuture.completedFuture(resp);
            }
        };

        final StarOSAgent starOSAgent = new StarOSAgent();
        final ClusterSnapshotMgr clusterSnapshotMgr = new ClusterSnapshotMgr();
        final WarehouseManager curWarehouseManager = new WarehouseManager();
        new MockUp<GlobalStateMgr>() {
            @Mock
            public ClusterSnapshotMgr getClusterSnapshotMgr() {
                return clusterSnapshotMgr;
            }

            @Mock
            public WarehouseManager getWarehouseMgr() {
                return curWarehouseManager;
            }

            @Mock
            public StarOSAgent getStarOSAgent() {
                return starOSAgent;
            }
        };

        new MockUp<ClusterSnapshotMgr>() {
            @Mock
            public long getSafeDeletionTimeMs() {
                return 454545L;
            }
        };

        new MockUp<VacuumFullRequest>() {
            @Mock
            public void setMaxCheckVersion(long v) {
                // Expect min(visibleVersion, minRetainVersion)
                Assertions.assertEquals(Math.min(expectedVisibleVersion, expectedMinRetainVersion), v);
            }
        };

        int oldValue1 = Config.lake_fullvacuum_parallel_partitions;
        long oldValue2 = Config.lake_fullvacuum_partition_naptime_seconds;
        // See testFullVacuumBasic: restore runningUnitTest even on a throw, so a failure here cannot
        // leave the background vacuum daemons running against these partitions for the rest of the class.
        FeConstants.runningUnitTest = false;
        try {
            Config.lake_fullvacuum_parallel_partitions = 1;
            Config.lake_fullvacuum_partition_naptime_seconds = 0;
            Deencapsulation.invoke(fullVacuumDaemon, "runAfterLeaseValid");
        } finally {
            Config.lake_fullvacuum_partition_naptime_seconds = oldValue2;
            Config.lake_fullvacuum_parallel_partitions = oldValue1;
            FeConstants.runningUnitTest = true;
        }
    }

<<<<<<< HEAD
=======
    /**
     * FullVacuumDaemon has the same ordering obligation as the autovacuum: read the bookmark
     * fence only after the locked visible-version read, then clamp maxCheckVersion to it. A
     * racing bookmark create is only guaranteed observable to fence reads placed after that
     * read (create publishes the in-flight bookmark under the table read lock that also orders
     * version advances), so the fence mock stays empty until this partition's visible version
     * has been read.
     */
    @Test
    public void testFullVacuumReadsFenceAfterVisibleVersion() throws Exception {
        partition = olapTable.getPhysicalPartitions().stream().findFirst().orElse(null);
        partition.setVisibleVersion(10L, System.currentTimeMillis());
        partition.setMinRetainVersion(0L);

        long bookmarkVersion = 4L;
        PhysicalPartition vacuumedPartition = partition;
        AtomicBoolean visibleVersionRead = new AtomicBoolean(false);
        new MockUp<PhysicalPartition>() {
            @Mock
            public long getVisibleVersion(Invocation invocation) {
                if (invocation.getInvokedInstance() == vacuumedPartition) {
                    visibleVersionRead.set(true);
                }
                return invocation.proceed();
            }
        };
        BookmarkFenceMocks fence = new BookmarkFenceMocks(
                () -> visibleVersionRead.get() ? Optional.of(bookmarkVersion) : Optional.empty());

        new MockUp<GlobalStateMgr>() {
            @Mock
            public BookmarkManager getBookmarkManager() {
                return fence.bookmarkManager;
            }
        };

        VacuumFullResponse mockResponse = new VacuumFullResponse();
        mockResponse.status = new StatusPB();
        mockResponse.status.statusCode = 0;
        mockResponse.vacuumedFiles = 1L;
        mockResponse.vacuumedFileSize = 1L;

        AtomicLong sentMaxCheckVersion = new AtomicLong(-1L);
        LakeService localLakeService = mock(LakeService.class);
        when(localLakeService.vacuumFull(any(VacuumFullRequest.class))).thenAnswer(invocation -> {
            VacuumFullRequest req = invocation.getArgument(0);
            sentMaxCheckVersion.set(req.maxCheckVersion);
            return CompletableFuture.completedFuture(mockResponse);
        });
        try (MockedStatic<BrpcProxy> mockBrpcProxyStatic = mockStatic(BrpcProxy.class)) {
            mockBrpcProxyStatic.when(() -> BrpcProxy.getLakeService(anyString(), anyInt())).thenReturn(localLakeService);
            new FullVacuumDaemon().testVacuumPartitionImpl(db, olapTable, partition);
        } finally {
            // vacuumPartitionImpl writes partition.lastFullVacuumTime; reset it so tests that
            // rely on the zero-init behavior of shouldVacuum see a clean slate.
            partition.setLastFullVacuumTime(0L);
        }
        // -1 means no full-vacuum request was ever sent.
        Assertions.assertEquals(bookmarkVersion, sentMaxCheckVersion.get());
    }

    // Full vacuum keeps only the versions it is told about. While a running cluster snapshot holds versions it cannot
    // report yet, the partition is skipped and left for the next round; once they are reported, it is vacuumed.
    @Test
    public void testFullVacuumWaitsForRunningSnapshotRetainVersions() throws Exception {
        partition = olapTable.getPhysicalPartitions().stream().findFirst().orElse(null);
        partition.setVisibleVersion(10L, System.currentTimeMillis());
        partition.setMinRetainVersion(0L);
        partition.setLastFullVacuumTime(0L);

        AtomicBoolean versionsPending = new AtomicBoolean(true);
        ClusterSnapshotMgr snapshotMgr = new ClusterSnapshotMgr() {
            @Override
            public boolean hasRunningJobWithoutRetainVersions() {
                return versionsPending.get();
            }
        };
        new MockUp<GlobalStateMgr>() {
            @Mock
            public ClusterSnapshotMgr getClusterSnapshotMgr() {
                return snapshotMgr;
            }
        };

        VacuumFullResponse mockResponse = new VacuumFullResponse();
        mockResponse.status = new StatusPB();
        mockResponse.status.statusCode = 0;
        mockResponse.vacuumedFiles = 1L;
        mockResponse.vacuumedFileSize = 1L;
        AtomicLong requests = new AtomicLong();
        LakeService localLakeService = mock(LakeService.class);
        when(localLakeService.vacuumFull(any(VacuumFullRequest.class))).thenAnswer(invocation -> {
            requests.incrementAndGet();
            return CompletableFuture.completedFuture(mockResponse);
        });
        try (MockedStatic<BrpcProxy> mockBrpcProxyStatic = mockStatic(BrpcProxy.class)) {
            mockBrpcProxyStatic.when(() -> BrpcProxy.getLakeService(anyString(), anyInt())).thenReturn(localLakeService);
            FullVacuumDaemon daemon = new FullVacuumDaemon();
            daemon.testVacuumPartitionImpl(db, olapTable, partition);
            Assertions.assertEquals(0L, requests.get());
            Assertions.assertEquals(0L, partition.getLastFullVacuumTime());

            versionsPending.set(false);
            daemon.testVacuumPartitionImpl(db, olapTable, partition);
            Assertions.assertEquals(1L, requests.get());
        } finally {
            partition.setLastFullVacuumTime(0L);
        }
    }

    /**
     * The vacuum round must read the bookmark fence only after its locked visible-version read,
     * and clamp the request's minRetainVersion to it. The order is what makes a racing bookmark
     * create safe: create() captures partition versions and publishes the in-flight bookmark
     * under the table read lock, and version advances take the table write lock, so once vacuum
     * has read a visible version the racing bookmark is guaranteed observable through the fence.
     * A fence read placed before the visible-version read may miss that bookmark, and the round
     * would delete the versions it pins. The fence mock models the racing create: it stays empty
     * until this partition's visible version has been read.
     */
    @Test
    public void testAutoVacuumReadsFenceAfterVisibleVersion() throws Exception {
        partition = olapTable.getPhysicalPartitions().stream().findFirst().orElse(null);
        partition.setVisibleVersion(10L, System.currentTimeMillis());
        partition.setMinRetainVersion(10L);
        partition.setMetadataSwitchVersion(0L);
        partition.setLastSuccVacuumVersion(0L);
        partition.setLastMinActiveTxnId(1L);  // confirmed predecessor so the round runs (Option A debounce)

        long bookmarkVersion = 4L;
        PhysicalPartition vacuumedPartition = partition;
        AtomicBoolean visibleVersionRead = new AtomicBoolean(false);
        new MockUp<PhysicalPartition>() {
            @Mock
            public long getVisibleVersion(Invocation invocation) {
                if (invocation.getInvokedInstance() == vacuumedPartition) {
                    visibleVersionRead.set(true);
                }
                return invocation.proceed();
            }
        };
        BookmarkFenceMocks fence = new BookmarkFenceMocks(
                () -> visibleVersionRead.get() ? Optional.of(bookmarkVersion) : Optional.empty());

        new MockUp<GlobalStateMgr>() {
            @Mock
            public BookmarkManager getBookmarkManager() {
                return fence.bookmarkManager;
            }
        };

        VacuumResponse mockResponse = new VacuumResponse();
        mockResponse.status = new StatusPB();
        mockResponse.status.statusCode = 0;
        mockResponse.vacuumedFiles = 0L;
        mockResponse.vacuumedFileSize = 0L;
        mockResponse.vacuumedVersion = 0L;
        mockResponse.extraFileSize = 0L;
        mockResponse.tabletInfos = new ArrayList<>();

        Future<VacuumResponse> mockFuture = mock(Future.class);
        when(mockFuture.get()).thenReturn(mockResponse);

        AtomicLong sentMinRetainVersion = new AtomicLong(-1L);
        LakeService localLakeService = mock(LakeService.class);
        when(localLakeService.vacuum(any(VacuumRequest.class))).thenAnswer(invocation -> {
            VacuumRequest req = invocation.getArgument(0);
            sentMinRetainVersion.set(req.minRetainVersion);
            return mockFuture;
        });
        try (MockedStatic<BrpcProxy> mockBrpcProxyStatic = mockStatic(BrpcProxy.class)) {
            mockBrpcProxyStatic.when(() -> BrpcProxy.getLakeService(anyString(), anyInt())).thenReturn(localLakeService);
            new AutovacuumDaemon().testVacuumPartitionImpl(db, olapTable, partition);
        } finally {
            // vacuumPartitionImpl writes partition.lastVacuumTime; reset it so later tests
            // (e.g. testVacuumCheck, which doesn't reset lastVacuumTime) see a clean slate.
            partition.setLastVacuumTime(0L);
        }
        // -1 means no vacuum request was ever sent, i.e. the round returned early.
        Assertions.assertEquals(bookmarkVersion, sentMinRetainVersion.get());
    }

    /**
     * The base generation's takeoverVersion (set by a tablet reshard) must clamp minRetainVersion
     * above the bookmark fence, since versions below it don't exist for the base index's tablets.
     * With no reshard (takeoverVersion == 0), the fence still wins as before.
     */
    @Test
    public void testAutovacuumClampsMinRetainVersionToBaseTakeoverVersion() throws Exception {
        partition = olapTable.getPhysicalPartitions().stream().findFirst().orElse(null);
        Assertions.assertNotNull(partition);
        partition.setVisibleVersion(100L, System.currentTimeMillis());
        partition.setMinRetainVersion(50L);
        partition.setLastSuccVacuumVersion(0L);
        partition.setLastMinActiveTxnId(1L);  // confirmed predecessor so the round runs (Option A debounce)

        MaterializedIndex baseIndex = partition.getLatestBaseIndex();
        long previousBaseTakeover = baseIndex.getTakeoverVersion();

        BookmarkFenceMocks fence = new BookmarkFenceMocks(() -> Optional.of(10L));
        new MockUp<GlobalStateMgr>() {
            @Mock
            public BookmarkManager getBookmarkManager() {
                return fence.bookmarkManager;
            }
        };

        try {
            baseIndex.setTakeoverVersion(30L);
            Assertions.assertEquals(30L, runVacuumCaptureMinRetainVersion(),
                    "base takeover must raise minRetainVersion above the bookmark fence");

            baseIndex.setTakeoverVersion(0L);
            Assertions.assertEquals(10L, runVacuumCaptureMinRetainVersion(),
                    "with no reshard takeover, the bookmark fence must still win");
        } finally {
            baseIndex.setTakeoverVersion(previousBaseTakeover);
            partition.setLastVacuumTime(0L);
        }
    }

    /**
     * A non-base latest index (e.g. a range rollup) with a newer takeoverVersion than the base
     * generation must NOT raise minRetainVersion: only the base generation's takeover is
     * authoritative for the bookmark fence it shares.
     */
    @Test
    public void testAutovacuumClampIgnoresNonBaseIndexTakeoverVersion() throws Exception {
        partition = olapTable.getPhysicalPartitions().stream().findFirst().orElse(null);
        Assertions.assertNotNull(partition);
        partition.setVisibleVersion(100L, System.currentTimeMillis());
        partition.setMinRetainVersion(50L);
        partition.setLastSuccVacuumVersion(0L);
        partition.setLastMinActiveTxnId(1L);  // confirmed predecessor so the round runs (Option A debounce)

        MaterializedIndex baseIndex = partition.getLatestBaseIndex();
        long previousBaseTakeover = baseIndex.getTakeoverVersion();
        baseIndex.setTakeoverVersion(30L);

        long rollupIndexId = GlobalStateMgr.getCurrentState().getNextId();
        long rollupMetaId = GlobalStateMgr.getCurrentState().getNextId();
        MaterializedIndex rollupIndex = new MaterializedIndex(rollupIndexId, rollupMetaId,
                MaterializedIndex.IndexState.NORMAL, PhysicalPartition.INVALID_SHARD_GROUP_ID);
        rollupIndex.setTakeoverVersion(50L);
        partition.createRollupIndex(rollupIndex);

        BookmarkFenceMocks fence = new BookmarkFenceMocks(() -> Optional.of(10L));
        new MockUp<GlobalStateMgr>() {
            @Mock
            public BookmarkManager getBookmarkManager() {
                return fence.bookmarkManager;
            }
        };

        try {
            Assertions.assertEquals(30L, runVacuumCaptureMinRetainVersion(),
                    "a newer non-base takeover must be ignored by the clamp");
        } finally {
            partition.deleteMaterializedIndexByMetaId(rollupMetaId);
            baseIndex.setTakeoverVersion(previousBaseTakeover);
            partition.setLastVacuumTime(0L);
        }
    }

    /**
     * While a bookmark is older than the takeover of the base index, the replaced tablets it reads still need the
     * metadata below the takeover, which is shared by the whole partition with file bundling. No new pass may start:
     * the round sweeps txn logs and leaves every piece of vacuum progress where it was, so that nothing is skipped
     * once the bookmark moves.
     */
    @Test
    public void testAutovacuumStartsNoPassWhileBookmarkIsBelowBaseTakeover() throws Exception {
        partition = olapTable.getPhysicalPartitions().stream().findFirst().orElse(null);
        Assertions.assertNotNull(partition);
        MaterializedIndex baseIndex = partition.getLatestBaseIndex();
        long previousBaseTakeover = baseIndex.getTakeoverVersion();
        AtomicReference<Optional<Long>> fence = new AtomicReference<>(Optional.of(10L));
        mockBookmarkFence(fence::get);
        try {
            baseIndex.setTakeoverVersion(30L);
            partition.setVacuumState(new VacuumState());
            partition.setVisibleVersion(100L, System.currentTimeMillis());
            partition.setMinRetainVersion(50L);
            partition.setLastSuccVacuumVersion(5L);

            VacuumRequest held = runVacuumRound(proposal(1L, 30L, 0L, 30L));
            Assertions.assertTrue(held.deleteTxnLog, "txn logs are still swept");
            Assertions.assertEquals(0L, (long) held.vacuumState.toDeleteHigh);
            // The dropped proposal walks no tablet below the floor.
            Assertions.assertEquals(30L, (long) held.minRetainVersion);
            Assertions.assertFalse(held.tabletInfos.isEmpty());
            held.tabletInfos.forEach(info -> Assertions.assertEquals(30L, (long) info.minVersion));
            Assertions.assertFalse(partition.getVacuumState().isInFlight(), "the proposal must be dropped");
            Assertions.assertEquals(0L, partition.getVacuumState().getMinRetainedVersion());
            Assertions.assertEquals(5L, partition.getLastSuccVacuumVersion());

            // An empty proposal would complete the pass and move the floor to the takeover.
            runVacuumRound(proposal(0L, 0L, 0L, 30L));
            Assertions.assertEquals(0L, partition.getVacuumState().getMinRetainedVersion());
            Assertions.assertEquals(5L, partition.getLastSuccVacuumVersion());

            partition.setLastVacuumTime(0L);
            Assertions.assertTrue(new AutovacuumDaemon().shouldVacuum(partition), "a held partition stays scheduled");

            // The bookmark reaches the takeover: the pass starts from the old floor.
            fence.set(Optional.of(30L));
            VacuumRequest resumed = runVacuumRound(proposal(1L, 30L, 0L, 30L));
            Assertions.assertEquals(30L, (long) resumed.minRetainVersion);
            resumed.tabletInfos.forEach(info -> Assertions.assertEquals(0L, (long) info.minVersion));
            Assertions.assertTrue(partition.getVacuumState().isInFlight());
            Assertions.assertEquals(1L, partition.getVacuumState().getToDeleteLow());
            Assertions.assertEquals(30L, partition.getVacuumState().getToDeleteHigh());

            // The same when the bookmark is gone.
            partition.setVacuumState(new VacuumState());
            fence.set(Optional.empty());
            resumed = runVacuumRound(proposal(1L, 50L, 0L, 50L));
            Assertions.assertEquals(50L, (long) resumed.minRetainVersion);
            Assertions.assertEquals(1L, partition.getVacuumState().getToDeleteLow());
            Assertions.assertEquals(50L, partition.getVacuumState().getToDeleteHigh());
        } finally {
            baseIndex.setTakeoverVersion(previousBaseTakeover);
            partition.setVacuumState(new VacuumState());
            partition.setLastSuccVacuumVersion(0L);
            partition.setLastVacuumTime(0L);
        }
    }

    /**
     * A pass that was under way when the bookmark fell below the takeover retains at or below the bookmark, so it is
     * safe to finish. Only the pass after it waits.
     */
    @Test
    public void testAutovacuumFinishesInFlightPassWhileBookmarkIsBelowBaseTakeover() throws Exception {
        partition = olapTable.getPhysicalPartitions().stream().findFirst().orElse(null);
        Assertions.assertNotNull(partition);
        MaterializedIndex baseIndex = partition.getLatestBaseIndex();
        long previousBaseTakeover = baseIndex.getTakeoverVersion();
        mockBookmarkFence(() -> Optional.of(10L));
        try {
            baseIndex.setTakeoverVersion(30L);
            partition.setVisibleVersion(100L, System.currentTimeMillis());
            partition.setMinRetainVersion(50L);
            partition.setLastSuccVacuumVersion(0L);
            VacuumState state = new VacuumState();
            state.advance(1L, 10L, 0L, true, 10L, Set.of(baseIndex.getId()));
            partition.setVacuumState(state);

            VacuumRequest committing = runVacuumRound(proposal(1L, 30L, 0L, 30L));
            Assertions.assertEquals(1L, (long) committing.vacuumState.toDeleteLow);
            Assertions.assertEquals(10L, (long) committing.vacuumState.toDeleteHigh);
            Assertions.assertFalse(partition.getVacuumState().isInFlight());
            Assertions.assertEquals(10L, partition.getVacuumState().getMinRetainedVersion());
            Assertions.assertEquals(10L, partition.getLastSuccVacuumVersion());

            runVacuumRound(proposal(10L, 30L, 0L, 30L));
            Assertions.assertFalse(partition.getVacuumState().isInFlight(), "the next pass must wait");
            Assertions.assertEquals(10L, partition.getVacuumState().getMinRetainedVersion());

            // A pass of the replaced generation is given up, so its round is a fresh one and must wait too.
            state = new VacuumState();
            state.advance(1L, 10L, 0L, true, 10L, Set.of(baseIndex.getId() + 1000000L));
            partition.setVacuumState(state);
            for (int round = 0; round < 2; round++) {
                VacuumRequest dropped = runVacuumRound(proposal(1L, 30L, 0L, 30L));
                Assertions.assertEquals(0L, (long) dropped.vacuumState.toDeleteHigh);
                Assertions.assertEquals(10L, partition.getVacuumState().getToDeleteHigh());
                Assertions.assertEquals(0L, partition.getVacuumState().getMinRetainedVersion());
            }
        } finally {
            baseIndex.setTakeoverVersion(previousBaseTakeover);
            partition.setVacuumState(new VacuumState());
            partition.setLastSuccVacuumVersion(0L);
            partition.setLastVacuumTime(0L);
        }
    }

    /**
     * A version that clamped the floor to the takeover even below a bookmark can leave a pass in flight with a floor
     * above the bookmark, for example when the FE is upgraded between two rounds. Its band must not be committed while
     * the bookmark is below that floor.
     */
    @Test
    public void testAutovacuumHoldsInFlightPassWithFloorAboveBookmark() throws Exception {
        partition = olapTable.getPhysicalPartitions().stream().findFirst().orElse(null);
        Assertions.assertNotNull(partition);
        MaterializedIndex baseIndex = partition.getLatestBaseIndex();
        long previousBaseTakeover = baseIndex.getTakeoverVersion();
        AtomicReference<Optional<Long>> fence = new AtomicReference<>(Optional.of(10L));
        mockBookmarkFence(fence::get);
        try {
            baseIndex.setTakeoverVersion(30L);
            partition.setVisibleVersion(100L, System.currentTimeMillis());
            partition.setMinRetainVersion(50L);
            partition.setLastSuccVacuumVersion(0L);
            // The state as the image or edit log of such a version replays it: the pass proposed [15, 30) with floor 30,
            // and the walk resumes from 14.
            VacuumState replayed = GsonUtils.GSON.fromJson(
                    "{\"lo\":15,\"hi\":30,\"nps\":14,\"psv\":30,\"psi\":[" + baseIndex.getId() + "],\"mrv\":5}",
                    VacuumState.class);
            Assertions.assertTrue(replayed.isInFlight());
            partition.setVacuumState(replayed);

            for (int round = 0; round < 2; round++) {
                VacuumRequest held = runVacuumRound(proposal(1L, 30L, 0L, 30L));
                Assertions.assertEquals(0L, (long) held.vacuumState.toDeleteLow);
                Assertions.assertEquals(0L, (long) held.vacuumState.toDeleteHigh);
                Assertions.assertEquals(0L, (long) held.vacuumState.nextProposeStartVersion);
                Assertions.assertEquals(0L, (long) held.vacuumState.passStartVersion);
                held.tabletInfos.forEach(info -> Assertions.assertEquals(30L, (long) info.minVersion));
                Assertions.assertSame(replayed, partition.getVacuumState());
                Assertions.assertEquals(15L, replayed.getToDeleteLow());
                Assertions.assertEquals(30L, replayed.getToDeleteHigh());
                Assertions.assertEquals(14L, replayed.getNextProposeStartVersion());
                Assertions.assertEquals(30L, replayed.getPassStartVersion());
                Assertions.assertEquals(0L, partition.getLastSuccVacuumVersion());
            }

            // The bookmark reaches the floor: the pass commits its band and goes on from its cursor.
            fence.set(Optional.of(30L));
            VacuumRequest resumed = runVacuumRound(proposal(1L, 15L, 0L, 30L));
            Assertions.assertEquals(15L, (long) resumed.vacuumState.toDeleteLow);
            Assertions.assertEquals(30L, (long) resumed.vacuumState.toDeleteHigh);
            Assertions.assertEquals(14L, (long) resumed.vacuumState.nextProposeStartVersion);
            Assertions.assertEquals(30L, (long) resumed.vacuumState.passStartVersion);
            resumed.tabletInfos.forEach(info -> Assertions.assertEquals(5L, (long) info.minVersion));
            Assertions.assertEquals(1L, partition.getVacuumState().getToDeleteLow());
            Assertions.assertEquals(15L, partition.getVacuumState().getToDeleteHigh());

            runVacuumRound(proposal(0L, 0L, 0L, 30L));
            Assertions.assertFalse(partition.getVacuumState().isInFlight());
            Assertions.assertEquals(30L, partition.getVacuumState().getMinRetainedVersion());
            Assertions.assertEquals(30L, partition.getLastSuccVacuumVersion());
        } finally {
            baseIndex.setTakeoverVersion(previousBaseTakeover);
            partition.setVacuumState(new VacuumState());
            partition.setLastSuccVacuumVersion(0L);
            partition.setLastVacuumTime(0L);
        }
    }

    /**
     * A bookmark can hold a partition back for longer than the stale threshold. The partition must stay schedulable
     * until a pass has reached the takeover, otherwise nothing vacuums it unless it is written again.
     */
    @Test
    public void testShouldVacuumStalePartitionUntilPassReachesBaseTakeover() {
        partition = olapTable.getPhysicalPartitions().stream().findFirst().orElse(null);
        Assertions.assertNotNull(partition);
        MaterializedIndex baseIndex = partition.getLatestBaseIndex();
        long previousBaseTakeover = baseIndex.getTakeoverVersion();
        long previousSwitchVersion = partition.getMetadataSwitchVersion();
        long staleTime = System.currentTimeMillis()
                - (Config.lake_autovacuum_stale_partition_threshold + 1) * 3600 * 1000L;
        try {
            AutovacuumDaemon daemon = new AutovacuumDaemon();
            partition.setVacuumState(new VacuumState());
            partition.setMetadataSwitchVersion(0L);
            partition.setVisibleVersion(100L, staleTime);
            partition.setMinRetainVersion(0L);
            partition.setLastSuccVacuumVersion(0L);
            partition.setLastVacuumTime(0L);

            baseIndex.setTakeoverVersion(0L);
            Assertions.assertFalse(daemon.shouldVacuum(partition), "no reshard: the stale filter applies");

            baseIndex.setTakeoverVersion(30L);
            Assertions.assertTrue(daemon.shouldVacuum(partition), "a pass is owed for the replaced generation");

            partition.getVacuumState().setMinRetainedVersion(30L);
            Assertions.assertFalse(daemon.shouldVacuum(partition), "the owed pass is done: the stale filter applies");
        } finally {
            baseIndex.setTakeoverVersion(previousBaseTakeover);
            partition.setVacuumState(new VacuumState());
            partition.setMetadataSwitchVersion(previousSwitchVersion);
            partition.setVisibleVersion(100L, System.currentTimeMillis());
            partition.setLastSuccVacuumVersion(0L);
            partition.setLastVacuumTime(0L);
        }
    }

    /**
     * A split or merge that replaced only a non-base index holds the partition too, possibly for longer than the stale
     * threshold, so the partition must stay schedulable until a pass has reached that takeover as well.
     */
    @Test
    public void testShouldVacuumStalePartitionUntilPassReachesNonBaseTakeover() {
        partition = olapTable.getPhysicalPartitions().stream().findFirst().orElse(null);
        Assertions.assertNotNull(partition);
        MaterializedIndex baseIndex = partition.getLatestBaseIndex();
        long previousBaseTakeover = baseIndex.getTakeoverVersion();
        long previousSwitchVersion = partition.getMetadataSwitchVersion();
        long staleTime = System.currentTimeMillis()
                - (Config.lake_autovacuum_stale_partition_threshold + 1) * 3600 * 1000L;
        long rollupMetaId = GlobalStateMgr.getCurrentState().getNextId();
        MaterializedIndex rollupIndex = new MaterializedIndex(GlobalStateMgr.getCurrentState().getNextId(), rollupMetaId,
                MaterializedIndex.IndexState.NORMAL, PhysicalPartition.INVALID_SHARD_GROUP_ID);
        rollupIndex.setTakeoverVersion(50L);
        partition.createRollupIndex(rollupIndex);
        try {
            AutovacuumDaemon daemon = new AutovacuumDaemon();
            partition.setVacuumState(new VacuumState());
            partition.setMetadataSwitchVersion(0L);
            partition.setVisibleVersion(100L, staleTime);
            partition.setMinRetainVersion(0L);
            partition.setLastSuccVacuumVersion(0L);
            partition.setLastVacuumTime(0L);
            baseIndex.setTakeoverVersion(30L);
            partition.getVacuumState().setMinRetainedVersion(30L);

            Assertions.assertTrue(daemon.shouldVacuum(partition), "a pass is owed for the replaced rollup generation");

            partition.getVacuumState().setMinRetainedVersion(50L);
            Assertions.assertFalse(daemon.shouldVacuum(partition), "the owed pass is done: the stale filter applies");
        } finally {
            partition.deleteMaterializedIndexByMetaId(rollupMetaId);
            baseIndex.setTakeoverVersion(previousBaseTakeover);
            partition.setVacuumState(new VacuumState());
            partition.setMetadataSwitchVersion(previousSwitchVersion);
            partition.setVisibleVersion(100L, System.currentTimeMillis());
            partition.setLastSuccVacuumVersion(0L);
            partition.setLastVacuumTime(0L);
        }
    }

    // See TabletReshardJobMgr#getVacuumHoldVersion: no pass starts until the job finished before the grace period.
    @Test
    public void testAutovacuumHoldsWhileAReshardOfThePartitionIsWithinGracePeriod() throws Exception {
        partition = olapTable.getPhysicalPartitions().stream().findFirst().orElse(null);
        Assertions.assertNotNull(partition);
        mockBookmarkFence(Optional::empty);
        TabletReshardJob job = addReshardJob(mockReshardJobMgr(), olapTable.getId(), partition.getId(), 30L,
                TabletReshardJob.JobState.CLEANING, 0L);
        try {
            partition.setVacuumState(new VacuumState());
            partition.setVisibleVersion(100L, System.currentTimeMillis());
            partition.setMinRetainVersion(50L);
            partition.setLastSuccVacuumVersion(5L);

            VacuumRequest held = runVacuumRound(proposal(1L, 50L, 0L, 50L));
            Assertions.assertTrue(held.deleteTxnLog, "txn logs are still swept");
            Assertions.assertEquals(0L, (long) held.vacuumState.toDeleteHigh);
            Assertions.assertFalse(held.tabletInfos.isEmpty());
            held.tabletInfos.forEach(info -> Assertions.assertEquals((long) held.minRetainVersion, (long) info.minVersion));
            Assertions.assertFalse(partition.getVacuumState().isInFlight(), "the proposal must be dropped");
            Assertions.assertEquals(5L, partition.getLastSuccVacuumVersion());

            // Finished, but within the grace period.
            setReshardJobState(job, TabletReshardJob.JobState.FINISHED, System.currentTimeMillis());
            runVacuumRound(proposal(1L, 50L, 0L, 50L));
            Assertions.assertFalse(partition.getVacuumState().isInFlight());
            Assertions.assertEquals(5L, partition.getLastSuccVacuumVersion());

            // Finished longer ago than the grace period: the pass starts.
            setReshardJobState(job, TabletReshardJob.JobState.FINISHED, System.currentTimeMillis()
                    - (Config.lake_autovacuum_grace_period_minutes + 1) * 60 * 1000L);
            VacuumRequest resumed = runVacuumRound(proposal(1L, 50L, 0L, 50L));
            resumed.tabletInfos.forEach(info -> Assertions.assertEquals(0L, (long) info.minVersion));
            Assertions.assertTrue(partition.getVacuumState().isInFlight());
            Assertions.assertEquals(1L, partition.getVacuumState().getToDeleteLow());
            Assertions.assertEquals(50L, partition.getVacuumState().getToDeleteHigh());
        } finally {
            partition.setVacuumState(new VacuumState());
            partition.setLastSuccVacuumVersion(0L);
            partition.setLastVacuumTime(0L);
        }
    }

    // A snapshot taken before the job finished, which restores to a state that runs the job again, extends the hold.
    @Test
    public void testAutovacuumHoldsWhileASnapshotTakenBeforeAReshardFinishedIsProtected() throws Exception {
        partition = olapTable.getPhysicalPartitions().stream().findFirst().orElse(null);
        Assertions.assertNotNull(partition);
        mockBookmarkFence(Optional::empty);
        long finishedTimeMs = System.currentTimeMillis() - 2 * 3600 * 1000L;
        AtomicLong safeDeletionTimeMs = new AtomicLong(finishedTimeMs - 10 * 60 * 1000L);
        new MockUp<ClusterSnapshotMgr>() {
            @Mock
            public long getSafeDeletionTimeMs() {
                return safeDeletionTimeMs.get();
            }
        };
        addReshardJob(mockReshardJobMgr(), olapTable.getId(), partition.getId(), 30L,
                TabletReshardJob.JobState.FINISHED, finishedTimeMs);
        try {
            partition.setVisibleVersion(100L, System.currentTimeMillis());
            partition.setMinRetainVersion(50L);
            partition.setVacuumState(new VacuumState());

            VacuumRequest held = runVacuumRound(proposal(1L, 50L, 0L, 50L));
            Assertions.assertEquals(safeDeletionTimeMs.get() / 1000, (long) held.graceTimestamp);
            Assertions.assertEquals(0L, (long) held.vacuumState.toDeleteHigh);
            Assertions.assertFalse(partition.getVacuumState().isInFlight());

            // The protected snapshot was taken after the job finished.
            safeDeletionTimeMs.set(finishedTimeMs + 60 * 1000L);
            runVacuumRound(proposal(1L, 50L, 0L, 50L));
            Assertions.assertTrue(partition.getVacuumState().isInFlight());
        } finally {
            partition.setVacuumState(new VacuumState());
            partition.setLastSuccVacuumVersion(0L);
            partition.setLastVacuumTime(0L);
        }
    }

    // A pass in flight is held too, and resumes from where it was.
    @Test
    public void testAutovacuumHoldsAnInFlightPassWhileAReshardIsWithinGracePeriod() throws Exception {
        partition = olapTable.getPhysicalPartitions().stream().findFirst().orElse(null);
        Assertions.assertNotNull(partition);
        MaterializedIndex baseIndex = partition.getLatestBaseIndex();
        mockBookmarkFence(Optional::empty);
        TabletReshardJob job = addReshardJob(mockReshardJobMgr(), olapTable.getId(), partition.getId(), 30L,
                TabletReshardJob.JobState.CLEANING, 0L);
        try {
            partition.setVisibleVersion(100L, System.currentTimeMillis());
            partition.setMinRetainVersion(50L);
            partition.setLastSuccVacuumVersion(0L);
            VacuumState inFlight = GsonUtils.GSON.fromJson(
                    "{\"lo\":15,\"hi\":30,\"nps\":14,\"psv\":30,\"psi\":[" + baseIndex.getId() + "],\"mrv\":5}",
                    VacuumState.class);
            partition.setVacuumState(inFlight);

            for (int round = 0; round < 2; round++) {
                VacuumRequest held = runVacuumRound(proposal(1L, 30L, 0L, 30L));
                Assertions.assertEquals(0L, (long) held.vacuumState.toDeleteLow);
                Assertions.assertEquals(0L, (long) held.vacuumState.toDeleteHigh);
                Assertions.assertEquals(0L, (long) held.vacuumState.nextProposeStartVersion);
                Assertions.assertEquals(0L, (long) held.vacuumState.passStartVersion);
                Assertions.assertSame(inFlight, partition.getVacuumState());
                Assertions.assertEquals(15L, inFlight.getToDeleteLow());
                Assertions.assertEquals(30L, inFlight.getToDeleteHigh());
                Assertions.assertEquals(14L, inFlight.getNextProposeStartVersion());
                Assertions.assertEquals(30L, inFlight.getPassStartVersion());
            }

            setReshardJobState(job, TabletReshardJob.JobState.FINISHED, System.currentTimeMillis()
                    - (Config.lake_autovacuum_grace_period_minutes + 1) * 60 * 1000L);
            VacuumRequest resumed = runVacuumRound(proposal(1L, 15L, 0L, 30L));
            Assertions.assertEquals(15L, (long) resumed.vacuumState.toDeleteLow);
            Assertions.assertEquals(30L, (long) resumed.vacuumState.toDeleteHigh);
            Assertions.assertEquals(14L, (long) resumed.vacuumState.nextProposeStartVersion);
            Assertions.assertEquals(30L, (long) resumed.vacuumState.passStartVersion);
            Assertions.assertEquals(1L, partition.getVacuumState().getToDeleteLow());
            Assertions.assertEquals(15L, partition.getVacuumState().getToDeleteHigh());
        } finally {
            partition.setVacuumState(new VacuumState());
            partition.setLastSuccVacuumVersion(0L);
            partition.setLastVacuumTime(0L);
        }
    }

    // Full vacuum still runs on a held partition, but checks only the versions below the lowest one held.
    @Test
    public void testFullVacuumKeepsTheVersionsAReshardStillHolds() throws Exception {
        partition = olapTable.getPhysicalPartitions().stream().findFirst().orElse(null);
        partition.setVisibleVersion(100L, System.currentTimeMillis());
        partition.setMinRetainVersion(0L);
        long withinExpiryMs = System.currentTimeMillis() - (Config.lake_fullvacuum_meta_expired_seconds - 60) * 1000L;
        long pastExpiryMs = System.currentTimeMillis() - (Config.lake_fullvacuum_meta_expired_seconds + 60) * 1000L;
        TabletReshardJobMgr jobMgr = mockReshardJobMgr();
        TabletReshardJob older = addReshardJob(jobMgr, olapTable.getId(), partition.getId(), 30L,
                TabletReshardJob.JobState.FINISHED, withinExpiryMs);
        TabletReshardJob newer = addReshardJob(jobMgr, olapTable.getId(), partition.getId(), 50L,
                TabletReshardJob.JobState.CLEANING, 0L);

        VacuumFullResponse mockResponse = new VacuumFullResponse();
        mockResponse.status = new StatusPB();
        mockResponse.status.statusCode = 0;
        mockResponse.vacuumedFiles = 1L;
        mockResponse.vacuumedFileSize = 1L;
        List<Long> maxCheckVersions = new ArrayList<>();
        LakeService localLakeService = mock(LakeService.class);
        when(localLakeService.vacuumFull(any(VacuumFullRequest.class))).thenAnswer(invocation -> {
            maxCheckVersions.add(((VacuumFullRequest) invocation.getArgument(0)).maxCheckVersion);
            return CompletableFuture.completedFuture(mockResponse);
        });
        try (MockedStatic<BrpcProxy> mockBrpcProxyStatic = mockStatic(BrpcProxy.class)) {
            mockBrpcProxyStatic.when(() -> BrpcProxy.getLakeService(anyString(), anyInt())).thenReturn(localLakeService);
            FullVacuumDaemon daemon = new FullVacuumDaemon();
            daemon.testVacuumPartitionImpl(db, olapTable, partition);
            setReshardJobState(older, TabletReshardJob.JobState.FINISHED, pastExpiryMs);
            daemon.testVacuumPartitionImpl(db, olapTable, partition);
            setReshardJobState(newer, TabletReshardJob.JobState.FINISHED, pastExpiryMs);
            daemon.testVacuumPartitionImpl(db, olapTable, partition);
            Assertions.assertEquals(List.of(29L, 49L, 100L), maxCheckVersions);
        } finally {
            partition.setLastFullVacuumTime(0L);
        }
    }

    // A job manager of the test's own: the cluster's is run by its daemon, which would call a mock job while the test
    // stubs it.
    private static TabletReshardJobMgr mockReshardJobMgr() {
        TabletReshardJobMgr jobMgr = new TabletReshardJobMgr();
        new MockUp<GlobalStateMgr>() {
            @Mock
            public TabletReshardJobMgr getTabletReshardJobMgr() {
                return jobMgr;
            }
        };
        return jobMgr;
    }

    // A reshard job that installed new tablets in the physical partition, taking over at commitVersion.
    private static TabletReshardJob addReshardJob(TabletReshardJobMgr jobMgr, long tableId, long physicalPartitionId,
                                                  long commitVersion, TabletReshardJob.JobState state,
                                                  long finishedTimeMs) {
        ReshardingPhysicalPartition reshardingPartition = mock(ReshardingPhysicalPartition.class);
        when(reshardingPartition.getCommitVersion()).thenReturn(commitVersion);
        TabletReshardJob job = mock(TabletReshardJob.class);
        when(job.getTableId()).thenReturn(tableId);
        when(job.getReshardingPhysicalPartitions()).thenReturn(Map.of(physicalPartitionId, reshardingPartition));
        when(job.getEndTransactionId()).thenReturn(1000L);
        setReshardJobState(job, state, finishedTimeMs);
        jobMgr.getTabletReshardJobs().put(jobMgr.getTabletReshardJobs().size() + 1L, job);
        return job;
    }

    private static void setReshardJobState(TabletReshardJob job, TabletReshardJob.JobState state, long finishedTimeMs) {
        when(job.getJobState()).thenReturn(state);
        when(job.isDone()).thenReturn(state.isFinalState());
        when(job.getFinishedTimeMs()).thenReturn(finishedTimeMs);
    }

    private static void mockBookmarkFence(Supplier<Optional<Long>> version) {
        BookmarkFenceMocks fence = new BookmarkFenceMocks(version);
        new MockUp<GlobalStateMgr>() {
            @Mock
            public BookmarkManager getBookmarkManager() {
                return fence.bookmarkManager;
            }
        };
    }

    private static VacuumStatePB proposal(long low, long high, long nextProposeStart, long passStart) {
        VacuumStatePB state = drainedStateAtFloor(passStart);
        state.toDeleteLow = low;
        state.toDeleteHigh = high;
        state.nextProposeStartVersion = nextProposeStart;
        return state;
    }

    /** Runs one round against a single BE that answers with {@code proposal}, and returns the request it was sent. */
    private VacuumRequest runVacuumRound(VacuumStatePB proposal) throws Exception {
        partition.setLastMinActiveTxnId(1L);  // confirmed predecessor so the round runs
        VacuumResponse response = new VacuumResponse();
        response.status = new StatusPB();
        response.status.statusCode = 0;
        response.vacuumedFiles = 0L;
        response.vacuumedFileSize = 0L;
        response.vacuumedVersion = 0L;
        response.extraFileSize = 0L;
        response.tabletInfos = new ArrayList<>();
        response.vacuumState = proposal;

        LakeService service = mock(LakeService.class);
        ArgumentCaptor<VacuumRequest> captor = ArgumentCaptor.forClass(VacuumRequest.class);
        when(service.vacuum(captor.capture())).thenReturn(CompletableFuture.completedFuture(response));
        try (MockedStatic<BrpcProxy> mockBrpc = mockStatic(BrpcProxy.class)) {
            mockBrpc.when(() -> BrpcProxy.getLakeService(anyString(), anyInt())).thenReturn(service);
            new AutovacuumDaemon().testVacuumPartitionImpl(db, olapTable, partition);
        }
        Assertions.assertEquals(1, captor.getAllValues().size());
        return captor.getValue();
    }

    private long runVacuumCaptureMinRetainVersion() throws Exception {
        VacuumResponse mockResponse = new VacuumResponse();
        mockResponse.status = new StatusPB();
        mockResponse.status.statusCode = 0;
        mockResponse.vacuumedFiles = 0L;
        mockResponse.vacuumedFileSize = 0L;
        mockResponse.vacuumedVersion = 0L;
        mockResponse.extraFileSize = 0L;
        mockResponse.tabletInfos = new ArrayList<>();

        Future<VacuumResponse> mockFuture = mock(Future.class);
        when(mockFuture.get()).thenReturn(mockResponse);

        AtomicLong sentMinRetainVersion = new AtomicLong(-1L);
        LakeService localLakeService = mock(LakeService.class);
        when(localLakeService.vacuum(any(VacuumRequest.class))).thenAnswer(invocation -> {
            VacuumRequest req = invocation.getArgument(0);
            sentMinRetainVersion.set(req.minRetainVersion);
            return mockFuture;
        });
        try (MockedStatic<BrpcProxy> mockBrpcProxyStatic = mockStatic(BrpcProxy.class)) {
            mockBrpcProxyStatic.when(() -> BrpcProxy.getLakeService(anyString(), anyInt())).thenReturn(localLakeService);
            new AutovacuumDaemon().testVacuumPartitionImpl(db, olapTable, partition);
        }
        return sentMinRetainVersion.get();
    }

    /**
     * Installs a MockUp so BookmarkManager.getPhysicalPartitionFenceVersion returns whatever
     * {@code fence} supplies at the moment vacuum reads it.
     */
    private static class BookmarkFenceMocks {
        final BookmarkManager bookmarkManager = new BookmarkManager();

        BookmarkFenceMocks(Supplier<Optional<Long>> fence) {
            new MockUp<BookmarkManager>() {
                @Mock
                public Optional<Long> getPhysicalPartitionFenceVersion(long dbId, long tableId,
                                                                       long logicalPartitionId,
                                                                       long physicalPartitionId) {
                    return fence.get();
                }
            };
        }
    }

>>>>>>> 9a3d6170432 ([BugFix][RB-3009] Hold vacuum until a tablet split or merge is past the grace period (#75826))
    @Test
    public void testLastSuccVacuumVersionUpdateFailed() throws Exception {
        partition = olapTable.getPhysicalPartitions().stream().findFirst().orElse(null);
        partition.setVisibleVersion(10L, System.currentTimeMillis());
        partition.setMinRetainVersion(10L);
        partition.setLastSuccVacuumVersion(4L);
        partition.setMetadataSwitchVersion(5L);
        partition.setLastMinActiveTxnId(1L);  // confirmed predecessor so the round runs (Option A debounce)
        AutovacuumDaemon autovacuumDaemon = new AutovacuumDaemon();

        VacuumResponse mockResponse = new VacuumResponse();
        mockResponse.status = new StatusPB();
        mockResponse.status.statusCode = 1;
        mockResponse.status.errorMsgs = Arrays.asList("internal failed");
        mockResponse.vacuumedFiles = 10L;
        mockResponse.vacuumedFileSize = 1024L;
        mockResponse.vacuumedVersion = 5L;
        mockResponse.extraFileSize = 1024L;
        mockResponse.tabletInfos = new ArrayList<>();

        Future<VacuumResponse> mockFuture = mock(Future.class);
        when(mockFuture.get()).thenReturn(mockResponse);

        lakeService = mock(LakeService.class);
        when(lakeService.vacuum(any(VacuumRequest.class))).thenReturn(mockFuture);
        try (MockedStatic<BrpcProxy> mockBrpcProxyStatic = mockStatic(BrpcProxy.class)) {
            mockBrpcProxyStatic.when(() -> BrpcProxy.getLakeService(anyString(), anyInt())).thenReturn(lakeService);
            autovacuumDaemon.testVacuumPartitionImpl(db, olapTable, partition);
        }
        
        Assertions.assertEquals(4L, partition.getLastSuccVacuumVersion());
        Assertions.assertEquals(5L, partition.getMetadataSwitchVersion());
    }

    @Test
    public void testVacuumCheck() throws Exception {
        partition = olapTable.getPhysicalPartitions().stream().findFirst().orElse(null);
        partition.setVisibleVersion(10L, System.currentTimeMillis());
        partition.setMinRetainVersion(10L);
        partition.setLastSuccVacuumVersion(4L);
        AutovacuumDaemon autovacuumDaemon = new AutovacuumDaemon();
        long current = System.currentTimeMillis();
        // static
        partition.setVisibleVersion(10L, current - Config.lake_autovacuum_stale_partition_threshold * 3600 * 1000);
        Assertions.assertFalse(autovacuumDaemon.shouldVacuum(partition));
        // metaSwitchVersion is not 0
        partition.setMetadataSwitchVersion(5);
        Assertions.assertTrue(autovacuumDaemon.shouldVacuum(partition));
        // empty
        partition.setVisibleVersion(1L, current);
        Assertions.assertFalse(autovacuumDaemon.shouldVacuum(partition));
        // too frequency
        partition.setVisibleVersion(10L, current);
        partition.setLastVacuumTime(current);
        Assertions.assertFalse(autovacuumDaemon.shouldVacuum(partition));
        // already vacuum success
        partition.setLastVacuumTime(current - Config.lake_autovacuum_partition_naptime_seconds * 1000 * 6);
        partition.setLastSuccVacuumVersion(10L);
        Assertions.assertFalse(autovacuumDaemon.shouldVacuum(partition));
        // metadataSwitchVersion is not 0
        partition.setVisibleVersion(10L, current - Config.lake_autovacuum_stale_partition_threshold * 3600 * 1000 * 2);
        partition.setMinRetainVersion(0L);
        partition.setMetadataSwitchVersion(5L);
        partition.setLastSuccVacuumVersion(5L);
        Assertions.assertFalse(autovacuumDaemon.shouldVacuum(partition));
        partition.setMetadataSwitchVersion(6L);
        Assertions.assertTrue(autovacuumDaemon.shouldVacuum(partition));
        partition.setMinRetainVersion(0L);
        partition.setMetadataSwitchVersion(0L);
        partition.setVisibleVersion(10L, current);
        Assertions.assertTrue(autovacuumDaemon.shouldVacuum(partition));
        // disable
        Config.lake_autovacuum_detect_vaccumed_version = false;
        Assertions.assertTrue(autovacuumDaemon.shouldVacuum(partition));
    }

    @Test
    public void testVacuumImmediatelyGraceTimestamp() throws Exception {
        PhysicalPartition partition2 = olapTable7.getPhysicalPartitions().stream().findFirst().orElse(null);
        AutovacuumDaemon autovacuumDaemon = new AutovacuumDaemon();
        long current = System.currentTimeMillis();
        partition2.setVisibleVersion(10L, current);
        partition2.setMinRetainVersion(5L);
        partition2.setLastSuccVacuumVersion(10L);
        partition2.setLastVacuumTime(current);
        Assertions.assertFalse(autovacuumDaemon.shouldVacuum(partition2));

        Config.lake_vacuum_immediately_partition_ids = String.valueOf(partition2.getId());
        Assertions.assertTrue(autovacuumDaemon.shouldVacuum(partition2));
    }

    /**
     * Test LakeTableHelper.computeMinActiveTxnId which is used by both AutovacuumDaemon and FullVacuumDaemon.
     * This method computes the minimum active transaction ID across:
     * 1. Database-level minimum active transaction ID
     * 2. Schema change handler's active transaction ID
     * 3. Rollup handler's active transaction ID
     * 4. Tablet reshard jobs' active transaction ID
     */
    @Test
    public void testLakeTableHelperComputeMinActiveTxnId() throws Exception {
        long dbId = db.getId();
        long tableId = olapTable.getId();
        long minTxnId = 100L;
        long schemaChangeTxnId = 150L;
        long rollupTxnId = 200L;

        GlobalTransactionMgr globalTransactionMgr = mock(GlobalTransactionMgr.class);
        when(globalTransactionMgr.getMinActiveTxnIdOfDatabase(dbId)).thenReturn(minTxnId);

        SchemaChangeHandler schemaChangeHandler = mock(SchemaChangeHandler.class);
        when(schemaChangeHandler.getActiveTxnIdOfTable(tableId)).thenReturn(java.util.Optional.of(schemaChangeTxnId));

        MaterializedViewHandler rollupHandler = mock(MaterializedViewHandler.class);
        when(rollupHandler.getActiveTxnIdOfTable(tableId)).thenReturn(java.util.Optional.of(rollupTxnId));

        TabletReshardJobMgr tabletReshardJobMgr = mock(TabletReshardJobMgr.class);
        when(tabletReshardJobMgr.getActiveTxnIdOfTable(tableId)).thenReturn(java.util.Optional.empty());

        GlobalStateMgr globalStateMgr = mock(GlobalStateMgr.class);
        when(globalStateMgr.getGlobalTransactionMgr()).thenReturn(globalTransactionMgr);
        when(globalStateMgr.getSchemaChangeHandler()).thenReturn(schemaChangeHandler);
        when(globalStateMgr.getRollupHandler()).thenReturn(rollupHandler);
        when(globalStateMgr.getTabletReshardJobMgr()).thenReturn(tabletReshardJobMgr);

        try (MockedStatic<GlobalStateMgr> mockGlobalStateMgr = mockStatic(GlobalStateMgr.class)) {
            mockGlobalStateMgr.when(GlobalStateMgr::getCurrentState).thenReturn(globalStateMgr);

            // Case 1: Database minTxnId is the smallest
            long result = LakeTableHelper.computeMinActiveTxnId(dbId, tableId);
            Assertions.assertEquals(minTxnId, result);

            // Case 2: schemaChangeTxnId is the smallest
            when(globalTransactionMgr.getMinActiveTxnIdOfDatabase(dbId)).thenReturn(300L);
            result = LakeTableHelper.computeMinActiveTxnId(dbId, tableId);
            Assertions.assertEquals(schemaChangeTxnId, result);

            // Case 3: rollupTxnId is the smallest
            when(schemaChangeHandler.getActiveTxnIdOfTable(tableId)).thenReturn(java.util.Optional.empty());
            result = LakeTableHelper.computeMinActiveTxnId(dbId, tableId);
            Assertions.assertEquals(rollupTxnId, result);

            // Case 4: All handlers return empty, use database min txn
            when(rollupHandler.getActiveTxnIdOfTable(tableId)).thenReturn(java.util.Optional.empty());
            result = LakeTableHelper.computeMinActiveTxnId(dbId, tableId);
            Assertions.assertEquals(300L, result);

            // Case 5: rollupTxnId is smallest (verifies rollup handler is actually checked)
            when(globalTransactionMgr.getMinActiveTxnIdOfDatabase(dbId)).thenReturn(500L);
            when(schemaChangeHandler.getActiveTxnIdOfTable(tableId)).thenReturn(java.util.Optional.of(400L));
            when(rollupHandler.getActiveTxnIdOfTable(tableId)).thenReturn(java.util.Optional.of(50L));
            result = LakeTableHelper.computeMinActiveTxnId(dbId, tableId);
            Assertions.assertEquals(50L, result);

            // Case 6: the tablet reshard job's transaction ID is smallest
            when(tabletReshardJobMgr.getActiveTxnIdOfTable(tableId)).thenReturn(java.util.Optional.of(40L));
            result = LakeTableHelper.computeMinActiveTxnId(dbId, tableId);
            Assertions.assertEquals(40L, result);

            // Verify that AutovacuumDaemon and FullVacuumDaemon delegate to LakeTableHelper correctly
            // by calling their methods and checking results are consistent
            java.lang.reflect.Method autovacuumMethod = AutovacuumDaemon.class.getDeclaredMethod(
                    "computeMinActiveTxnId", Database.class, Table.class);
            autovacuumMethod.setAccessible(true);
            long autovacuumResult = (long) autovacuumMethod.invoke(null, db, olapTable);
            Assertions.assertEquals(40L, autovacuumResult);

            long fullVacuumResult = FullVacuumDaemon.computeMinActiveTxnId(db, olapTable);
            Assertions.assertEquals(40L, fullVacuumResult);
        }
    }

    @Test
    public void testParallelPartitionsPoolResize() throws Exception {
        // lake_autovacuum_parallel_partitions is mutable: the executor is resized in place by
        // adjustExecutorService() (invoked from the ConfigRefreshDaemon listener) rather than rebuilt.
        int oldParallel = Config.lake_autovacuum_parallel_partitions;
        try {
            Config.lake_autovacuum_parallel_partitions = 8;
            AutovacuumDaemon daemon = new AutovacuumDaemon();

            java.lang.reflect.Method getExecutorService =
                    AutovacuumDaemon.class.getDeclaredMethod("getExecutorService");
            getExecutorService.setAccessible(true);
            java.lang.reflect.Method adjustExecutorService =
                    AutovacuumDaemon.class.getDeclaredMethod("adjustExecutorService");
            adjustExecutorService.setAccessible(true);

            // Lazy creation: a fixed pool with core == max == config.
            ThreadPoolExecutor pool = (ThreadPoolExecutor) getExecutorService.invoke(daemon);
            Assertions.assertEquals(8, pool.getCorePoolSize());
            Assertions.assertEquals(8, pool.getMaximumPoolSize());

            // Grow.
            Config.lake_autovacuum_parallel_partitions = 16;
            adjustExecutorService.invoke(daemon);
            Assertions.assertEquals(16, pool.getCorePoolSize());
            Assertions.assertEquals(16, pool.getMaximumPoolSize());

            // Shrink.
            Config.lake_autovacuum_parallel_partitions = 4;
            adjustExecutorService.invoke(daemon);
            Assertions.assertEquals(4, pool.getCorePoolSize());
            Assertions.assertEquals(4, pool.getMaximumPoolSize());

            // Values above the hard cap are clamped to MAX_PARALLEL_PARTITIONS (256) so in-flight work
            // never exceeds the pool queue.
            Config.lake_autovacuum_parallel_partitions = 1000;
            adjustExecutorService.invoke(daemon);
            Assertions.assertEquals(256, pool.getCorePoolSize());
            Assertions.assertEquals(256, pool.getMaximumPoolSize());

            // Non-positive values are ignored so the pool keeps its previous size (256 from the clamp above).
            Config.lake_autovacuum_parallel_partitions = 0;
            adjustExecutorService.invoke(daemon);
            Assertions.assertEquals(256, pool.getCorePoolSize());
            Assertions.assertEquals(256, pool.getMaximumPoolSize());

            Config.lake_autovacuum_parallel_partitions = -1;
            adjustExecutorService.invoke(daemon);
            Assertions.assertEquals(256, pool.getCorePoolSize());
            Assertions.assertEquals(256, pool.getMaximumPoolSize());
        } finally {
            Config.lake_autovacuum_parallel_partitions = oldParallel;
        }
    }

    @Test
    public void testCollectCandidatesSkipsInFlightAndCapturesLastVacuumTime() throws Exception {
        long oldNaptime = Config.lake_autovacuum_partition_naptime_seconds;
        boolean oldDetect = Config.lake_autovacuum_detect_vaccumed_version;
        try {
            // Make shouldVacuum() deterministic: no naptime gate and no vacuumed-version short-circuit.
            Config.lake_autovacuum_partition_naptime_seconds = 0;
            Config.lake_autovacuum_detect_vaccumed_version = false;

            PhysicalPartition p1 = olapTable.getPhysicalPartitions().stream().findFirst().orElse(null);
            PhysicalPartition p2 = olapTable2.getPhysicalPartitions().stream().findFirst().orElse(null);
            Assertions.assertNotNull(p1);
            Assertions.assertNotNull(p2);

            long now = System.currentTimeMillis();
            // Both partitions are non-empty and fresh, so shouldVacuum() returns true.
            p1.setMetadataSwitchVersion(0);
            p1.setVisibleVersion(10L, now);
            p1.setLastVacuumTime(2000L);   // vacuumed more recently
            p2.setMetadataSwitchVersion(0);
            p2.setVisibleVersion(10L, now);
            p2.setLastVacuumTime(1000L);   // vacuumed longer ago -> should sort first (LRU)

            AutovacuumDaemon daemon = new AutovacuumDaemon();
            java.lang.reflect.Method collectTableCandidates = AutovacuumDaemon.class.getDeclaredMethod(
                    "collectTableCandidates", Database.class, OlapTable.class, List.class);
            collectTableCandidates.setAccessible(true);

            // Fresh candidates: both partitions are collected, and each candidate snapshots the
            // partition's lastVacuumTime used as the LRU ordering key.
            List<Object> candidates = new ArrayList<>();
            collectTableCandidates.invoke(daemon, db, olapTable, candidates);
            collectTableCandidates.invoke(daemon, db, olapTable2, candidates);

            Object c1 = findCandidate(candidates, p1.getId());
            Object c2 = findCandidate(candidates, p2.getId());
            Assertions.assertNotNull(c1, "partition p1 should be collected");
            Assertions.assertNotNull(c2, "partition p2 should be collected");
            Assertions.assertEquals(2000L, candidateLastVacuumTime(c1));
            Assertions.assertEquals(1000L, candidateLastVacuumTime(c2));

            // LRU ordering: the partition vacuumed longest ago (p2) comes first after sorting.
            candidates.sort(Comparator.comparingLong(candidate -> {
                try {
                    return candidateLastVacuumTime(candidate);
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            }));
            Assertions.assertEquals(p2.getId(), candidatePartitionId(candidates.get(0)));

            // Partitions already in flight are excluded from the next round's candidates.
            java.lang.reflect.Field vacuumingField =
                    AutovacuumDaemon.class.getDeclaredField("vacuumingPartitions");
            vacuumingField.setAccessible(true);
            @SuppressWarnings("unchecked")
            Set<Long> vacuumingPartitions = (Set<Long>) vacuumingField.get(daemon);
            vacuumingPartitions.add(p1.getId());
            try {
                List<Object> afterInFlight = new ArrayList<>();
                collectTableCandidates.invoke(daemon, db, olapTable, afterInFlight);
                Assertions.assertNull(findCandidate(afterInFlight, p1.getId()),
                        "in-flight partition must be skipped");
            } finally {
                vacuumingPartitions.remove(p1.getId());
            }
        } finally {
            Config.lake_autovacuum_partition_naptime_seconds = oldNaptime;
            Config.lake_autovacuum_detect_vaccumed_version = oldDetect;
        }
    }

    @Test
    public void testScheduleVacuumRoundGatesAndRejectionRollback() throws Exception {
        long oldNaptime = Config.lake_autovacuum_partition_naptime_seconds;
        boolean oldDetect = Config.lake_autovacuum_detect_vaccumed_version;
        int oldParallel = Config.lake_autovacuum_parallel_partitions;
        try {
            Config.lake_autovacuum_partition_naptime_seconds = 0;
            Config.lake_autovacuum_detect_vaccumed_version = false;

            AutovacuumDaemon daemon = new AutovacuumDaemon();
            java.util.Collection<?> pendingCandidates = Deencapsulation.getField(daemon, "pendingCandidates");
            Set<Long> vacuumingPartitions = Deencapsulation.getField(daemon, "vacuumingPartitions");

            // Non-positive parallelism disables AutoVacuum: the round returns before collecting anything.
            Config.lake_autovacuum_parallel_partitions = 0;
            Deencapsulation.invoke(daemon, "scheduleVacuumRound");
            Assertions.assertTrue(pendingCandidates.isEmpty());

            // All slots already in flight: the round also returns before collecting.
            Config.lake_autovacuum_parallel_partitions = 2;
            vacuumingPartitions.add(1L);
            vacuumingPartitions.add(2L);
            Deencapsulation.invoke(daemon, "scheduleVacuumRound");
            Assertions.assertTrue(pendingCandidates.isEmpty());
            vacuumingPartitions.clear();

            // Free slots and a vacuumable partition, but an injected shut-down pool makes every
            // execute() throw RejectedExecutionException: the submission must be rolled back so no
            // partition id is left "in flight" forever.
            PhysicalPartition p = olapTable.getPhysicalPartitions().stream().findFirst().orElse(null);
            Assertions.assertNotNull(p);
            p.setMetadataSwitchVersion(0);
            p.setVisibleVersion(10L, System.currentTimeMillis());
            p.setLastVacuumTime(1000L);

            Config.lake_autovacuum_parallel_partitions = 8;
            ThreadPoolExecutor deadPool = new ThreadPoolExecutor(
                    1, 1, 0L, TimeUnit.SECONDS, new LinkedBlockingQueue<>());
            deadPool.shutdown();
            Deencapsulation.setField(daemon, "executorService", deadPool);
            Deencapsulation.invoke(daemon, "scheduleVacuumRound");
            Assertions.assertTrue(vacuumingPartitions.isEmpty());
        } finally {
            Config.lake_autovacuum_partition_naptime_seconds = oldNaptime;
            Config.lake_autovacuum_detect_vaccumed_version = oldDetect;
            Config.lake_autovacuum_parallel_partitions = oldParallel;
        }
    }

    @Test
    public void testRefillOnlyWhenEmptyAndBackoffOnEmptyCollection() throws Exception {
        long oldNaptime = Config.lake_autovacuum_partition_naptime_seconds;
        boolean oldDetect = Config.lake_autovacuum_detect_vaccumed_version;
        try {
            Config.lake_autovacuum_partition_naptime_seconds = 0;
            Config.lake_autovacuum_detect_vaccumed_version = false;

            PhysicalPartition p = olapTable.getPhysicalPartitions().stream().findFirst().orElse(null);
            Assertions.assertNotNull(p);
            p.setMetadataSwitchVersion(0);
            p.setVisibleVersion(10L, System.currentTimeMillis());
            p.setLastVacuumTime(1000L);

            AutovacuumDaemon daemon = new AutovacuumDaemon();
            java.util.Collection<?> pendingCandidates = Deencapsulation.getField(daemon, "pendingCandidates");

            // First call fills the queue from a collection.
            Deencapsulation.invoke(daemon, "refillPendingCandidatesIfEmpty");
            int sizeAfterFirst = pendingCandidates.size();
            Assertions.assertTrue(sizeAfterFirst > 0);

            // A second call is a no-op while the queue is non-empty: no re-collection, size unchanged.
            Deencapsulation.invoke(daemon, "refillPendingCandidatesIfEmpty");
            Assertions.assertEquals(sizeAfterFirst, pendingCandidates.size());

            // Drain the queue and make every table's partitions non-vacuumable (empty partitions):
            // the next collection comes up empty, arms the back-off, and leaves the queue empty.
            pendingCandidates.clear();
            for (OlapTable table : new OlapTable[] {olapTable, olapTable2, olapTable7}) {
                for (PhysicalPartition partition : table.getPhysicalPartitions()) {
                    partition.setMetadataSwitchVersion(0);
                    partition.setVisibleVersion(1L, System.currentTimeMillis());
                }
            }
            Deencapsulation.invoke(daemon, "refillPendingCandidatesIfEmpty");
            long backoffUntil = Deencapsulation.getField(daemon, "nextCollectTimeMs");
            Assertions.assertTrue(backoffUntil > System.currentTimeMillis());
            Assertions.assertTrue(pendingCandidates.isEmpty());

            // A subsequent call within the back-off window is skipped: the back-off point does not move.
            Deencapsulation.invoke(daemon, "refillPendingCandidatesIfEmpty");
            Assertions.assertEquals(backoffUntil, (long) Deencapsulation.getField(daemon, "nextCollectTimeMs"));
        } finally {
            Config.lake_autovacuum_partition_naptime_seconds = oldNaptime;
            Config.lake_autovacuum_detect_vaccumed_version = oldDetect;
        }
    }

    private static Object findCandidate(List<Object> candidates, long partitionId) throws Exception {
        for (Object candidate : candidates) {
            if (candidatePartitionId(candidate) == partitionId) {
                return candidate;
            }
        }
        return null;
    }

    private static long candidatePartitionId(Object candidate) throws Exception {
        java.lang.reflect.Field field = candidate.getClass().getDeclaredField("partition");
        field.setAccessible(true);
        return ((PhysicalPartition) field.get(candidate)).getId();
    }

    private static long candidateLastVacuumTime(Object candidate) throws Exception {
        java.lang.reflect.Field field = candidate.getClass().getDeclaredField("lastVacuumTime");
        field.setAccessible(true);
        return (long) field.get(candidate);
    }
}
