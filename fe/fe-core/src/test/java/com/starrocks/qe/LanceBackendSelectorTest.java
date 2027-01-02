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

import com.google.common.collect.ImmutableMap;
import com.google.common.hash.Hashing;
import com.starrocks.catalog.HiveTable;
import com.starrocks.catalog.LanceTable;
import com.starrocks.common.StarRocksException;
import com.starrocks.credential.CloudConfiguration;
import com.starrocks.lake.qe.scheduler.DefaultSharedDataWorkerProvider;
import com.starrocks.planner.DescriptorTable;
import com.starrocks.planner.HdfsScanNode;
import com.starrocks.planner.LanceScanNode;
import com.starrocks.planner.PlanNodeId;
import com.starrocks.planner.ScanNode;
import com.starrocks.planner.TupleDescriptor;
import com.starrocks.qe.scheduler.DefaultWorkerProvider;
import com.starrocks.qe.scheduler.WorkerProvider;
import com.starrocks.qe.scheduler.assignment.BackendSelectorFactory;
import com.starrocks.qe.scheduler.dag.ExecutionFragment;
import com.starrocks.server.WarehouseManager;
import com.starrocks.sql.plan.HDFSScanNodePredicates;
import com.starrocks.system.ComputeNode;
import com.starrocks.thrift.THdfsScanRange;
import com.starrocks.thrift.TScanRange;
import com.starrocks.thrift.TScanRangeLocations;
import com.starrocks.thrift.TScanRangeParams;
import com.starrocks.warehouse.cngroup.ComputeResource;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class LanceBackendSelectorTest {
    private static Stream<Arguments> schedulingCases() {
        return Stream.of("backend", "compute", "mixed", "shared-data").flatMap(mode ->
                Stream.of(false, true).flatMap(local -> Stream.of(false, true)
                        .map(incremental -> Arguments.of(mode, local, incremental))));
    }

    private static ImmutableMap<Long, ComputeNode> workers(long firstId) {
        ComputeNode first = new ComputeNode(firstId, "worker-" + firstId, 9050);
        ComputeNode second = new ComputeNode(firstId + 1, "worker-" + (firstId + 1), 9050);
        first.setBePort(9060);
        second.setBePort(9060);
        first.setAlive(true);
        second.setAlive(true);
        return ImmutableMap.of(firstId, first, firstId + 1, second);
    }

    private static LanceScanNode newScan(String uri) {
        return newScan(new LanceTable(1, "vectors", List.of(), uri));
    }

    private static LanceScanNode newScan(LanceTable table) {
        TupleDescriptor tuple = new DescriptorTable().createTupleDescriptor();
        tuple.setTable(table);
        LanceScanNode scan = new LanceScanNode(new PlanNodeId(0), tuple, "LanceScanNode");
        scan.setupScanRangeLocations();
        return scan;
    }

    private static ConnectContext context(boolean forceLocal) {
        ConnectContext context = new ConnectContext();
        context.getSessionVariable().setEnableDataCacheSharing(false);
        context.getSessionVariable().setForceScheduleLocal(forceLocal);
        return context;
    }

    @ParameterizedTest
    @MethodSource("schedulingCases")
    public void testFragmentsDistributedExactlyOnceWithinOneQuery(String mode, boolean forceLocal, boolean incremental)
            throws Exception {
        ImmutableMap<Long, ComputeNode> backends = mode.equals("compute") ? ImmutableMap.of() : workers(31);
        ImmutableMap<Long, ComputeNode> compute = mode.equals("backend") ? ImmutableMap.of() : workers(41);
        WorkerProvider provider = mode.equals("shared-data")
                ? new DefaultSharedDataWorkerProvider(compute, compute, WarehouseManager.DEFAULT_RESOURCE)
                : new DefaultWorkerProvider(backends, compute, backends, compute, false, WarehouseManager.DEFAULT_RESOURCE);
        List<Long> ids = List.of(0L, 2L, 7L, 11L, 17L);
        LanceScanNode scan = newScan(new LanceTable(1, "catalog", "db", "vectors", List.of(),
                "s3://bucket/vectors.lance", 8, new CloudConfiguration(), ids));
        FragmentScanRangeAssignment assignment = new FragmentScanRangeAssignment();
        ExecutionFragment fragment = mock(ExecutionFragment.class);
        when(fragment.getScanRangeAssignment()).thenReturn(assignment);
        BackendSelectorFactory.create(scan, false, fragment, provider, context(forceLocal), new HashSet<>(), incremental)
                .computeScanRangeAssignment();

        Assertions.assertEquals(mode.equals("backend") ? backends.keySet() : compute.keySet(), assignment.keySet());
        Set<Long> seen = new HashSet<>();
        for (var worker : assignment.entrySet()) {
            Assertions.assertTrue(provider.isWorkerSelected(worker.getKey()));
            int data = 0;
            int terminal = 0;
            for (TScanRangeParams params : worker.getValue().get(scan.getId().asInt())) {
                if (params.isEmpty()) {
                    terminal++;
                    Assertions.assertFalse(params.isHas_more());
                } else {
                    data++;
                    THdfsScanRange range = params.getScan_range().getHdfs_scan_range();
                    Assertions.assertTrue(seen.add(ByteBuffer.wrap(range.getLance_split_info()).getLong()));
                }
            }
            Assertions.assertTrue(data == 2 || data == 3);
            Assertions.assertEquals(incremental ? 1 : 0, terminal);
        }
        Assertions.assertEquals(new HashSet<>(ids), seen);
    }

    @ParameterizedTest
    @MethodSource("schedulingCases")
    public void testFactoryRotatesWholeDatasetAcrossQueries(String mode, boolean forceLocal, boolean incremental)
            throws Exception {
        ImmutableMap<Long, ComputeNode> backends = mode.equals("compute") ? ImmutableMap.of() : workers(11);
        ImmutableMap<Long, ComputeNode> compute = mode.equals("backend") ? ImmutableMap.of() : workers(21);
        Set<Long> eligible = mode.equals("backend") ? backends.keySet() : compute.keySet();
        Map<Long, Integer> assignedQueries = new HashMap<>();
        // Each query gets a fresh provider; rotation must not restart at the first worker.
        for (int query = 0; query < 4; query++) {
            WorkerProvider provider = mode.equals("shared-data")
                    ? new DefaultSharedDataWorkerProvider(compute, compute, WarehouseManager.DEFAULT_RESOURCE)
                    : new DefaultWorkerProvider(backends, compute, backends, compute, false,
                            WarehouseManager.DEFAULT_RESOURCE);
            LanceScanNode scan = newScan("s3://bucket/vectors.lance");
            FragmentScanRangeAssignment assignment = new FragmentScanRangeAssignment();
            ExecutionFragment fragment = mock(ExecutionFragment.class);
            when(fragment.getScanRangeAssignment()).thenReturn(assignment);
            BackendSelector selector = BackendSelectorFactory.create(scan, false, fragment, provider,
                    context(forceLocal), new HashSet<>(), incremental);
            Assertions.assertInstanceOf(HDFSBackendSelector.class, selector);
            selector.computeScanRangeAssignment();
            // A terminal marker must not deploy idle instances on the other eligible workers.
            Assertions.assertEquals(1, assignment.size());
            int datasetRanges = 0;
            int terminalRanges = 0;
            for (Map.Entry<Long, Map<Integer, List<TScanRangeParams>>> entry : assignment.entrySet()) {
                Assertions.assertTrue(eligible.contains(entry.getKey()));
                for (TScanRangeParams params : entry.getValue().get(scan.getId().asInt())) {
                    if (params.isEmpty()) {
                        terminalRanges++;
                        Assertions.assertFalse(params.isHas_more());
                    } else {
                        datasetRanges++;
                        Assertions.assertTrue(provider.isWorkerSelected(entry.getKey()));
                        Assertions.assertEquals("s3://bucket/vectors.lance",
                                params.getScan_range().getHdfs_scan_range().getFull_path());
                        assignedQueries.merge(entry.getKey(), 1, Integer::sum);
                    }
                }
            }
            Assertions.assertEquals(1, datasetRanges);
            Assertions.assertEquals(incremental ? 1 : 0, terminalRanges);
        }
        Assertions.assertEquals(eligible, assignedQueries.keySet());
        assignedQueries.values().forEach(count -> Assertions.assertEquals(2, count.intValue()));
    }

    @ParameterizedTest
    @ValueSource(strings = {"warehouses", "worker-sets", "shared-workers"})
    public void testInterleavedPoolsRotateIndependently(String mode) throws Exception {
        Map<Long, Integer> firstAssignments = new HashMap<>();
        Map<Long, Integer> secondAssignments = new HashMap<>();
        for (int query = 0; query < 4; query++) {
            for (int pool = 0; pool < 2; pool++) {
                long firstId = mode.equals("shared-workers") || pool == 0 ? 101 : 201;
                ImmutableMap<Long, ComputeNode> eligible = workers(firstId);
                ComputeResource resource = mock(ComputeResource.class);
                when(resource.getWarehouseId()).thenReturn(mode.equals("worker-sets") ? 1001L : 1001L + pool);
                when(resource.getWorkerGroupId()).thenReturn(mode.equals("worker-sets") ? 2001L : 2001L + pool);
                WorkerProvider provider = new DefaultSharedDataWorkerProvider(eligible, eligible, resource);
                LanceScanNode scan = newScan("s3://bucket/vectors.lance");
                FragmentScanRangeAssignment assignment = new FragmentScanRangeAssignment();
                HDFSBackendSelector selector = new HDFSBackendSelector(scan, scan.getScanRangeLocations(0),
                        assignment, provider, false, false, false, context(false));
                selector.computeScanRangeAssignment();
                Assertions.assertEquals(1, assignment.size());
                long selected = assignment.keySet().iterator().next();
                Assertions.assertTrue(eligible.containsKey(selected));
                Assertions.assertTrue(provider.isWorkerSelected(selected));
                (pool == 0 ? firstAssignments : secondAssignments).merge(selected, 1, Integer::sum);
            }
        }
        for (Map<Long, Integer> assignments : List.of(firstAssignments, secondAssignments)) {
            Assertions.assertEquals(2, assignments.size());
            assignments.values().forEach(count -> Assertions.assertEquals(2, count.intValue()));
        }
    }

    @Test
    public void testNoEligibleWorkerFailsDuringScheduling() {
        WorkerProvider provider = new DefaultWorkerProvider(ImmutableMap.of(), ImmutableMap.of(),
                ImmutableMap.of(), ImmutableMap.of(), false, WarehouseManager.DEFAULT_RESOURCE);
        LanceScanNode scan = newScan("s3://bucket/vectors.lance");
        HDFSBackendSelector selector = new HDFSBackendSelector(scan, scan.getScanRangeLocations(0),
                new FragmentScanRangeAssignment(), provider, false, false, false, context(false));
        Assertions.assertThrows(StarRocksException.class, selector::computeScanRangeAssignment);
    }

    @Test
    public void testMixedIncrementalBatchesDoNotRepeatLanceAfterConsumptionOrRetry() throws Exception {
        LanceScanNode lance = newScan("s3://bucket/vectors.lance");
        HdfsScanNode hive = mock(HdfsScanNode.class);
        HiveTable table = mock(HiveTable.class);
        when(table.getTableLocation()).thenReturn("s3://bucket/hive");
        when(hive.getHiveTable()).thenReturn(table);
        when(hive.getScanNodePredicates()).thenReturn(new HDFSScanNodePredicates());
        when(hive.getId()).thenReturn(new PlanNodeId(1));
        when(hive.isConnectorScanNode()).thenReturn(true);
        ConnectContext context = context(false);
        long batchSize = context.getSessionVariable().getConnectorIncrementalScanRangeNumber();
        for (int attempt = 0; attempt < 2; attempt++) {
            if (attempt > 0) {
                lance.prepareRetry();
            }
            WorkerProvider provider = new DefaultWorkerProvider(workers(11), ImmutableMap.of(), workers(11),
                    ImmutableMap.of(), false, WarehouseManager.DEFAULT_RESOURCE);
            FragmentScanRangeAssignment assignment = new FragmentScanRangeAssignment();
            ExecutionFragment fragment = mock(ExecutionFragment.class);
            when(fragment.getScanRangeAssignment()).thenReturn(assignment);
            for (int batch = 0; batch < 3; batch++) {
                assignment.clear();
                THdfsScanRange range = new THdfsScanRange().setFull_path("s3://bucket/hive/" + batch).setLength(1);
                when(hive.getScanRangeLocations(batchSize)).thenReturn(List.of(
                        new TScanRangeLocations().setScan_range(new TScanRange().setHdfs_scan_range(range))));
                when(hive.hasMoreScanRanges()).thenReturn(batch < 2);
                // The coordinator assigns every scan again while any source has another batch.
                for (ScanNode scan : List.of(lance, hive)) {
                    BackendSelectorFactory.create(scan, false, fragment, provider, context,
                            new HashSet<>(), true).computeScanRangeAssignment();
                }
                Assertions.assertEquals(batch == 0 ? 1 : 0, assignedDataRanges(assignment, 0));
                Assertions.assertEquals(1, assignedDataRanges(assignment, 1));
            }
        }
    }

    private static long assignedDataRanges(FragmentScanRangeAssignment assignment, int scanId) {
        return assignment.values().stream().flatMap(scans -> scans.getOrDefault(scanId, List.of()).stream())
                .filter(range -> !range.isEmpty()).count();
    }

    @Test
    public void testHasherUsesDatasetIdentity() {
        WorkerProvider provider = new DefaultWorkerProvider(workers(11), ImmutableMap.of(), workers(11),
                ImmutableMap.of(), false, WarehouseManager.DEFAULT_RESOURCE);
        LanceScanNode first = newScan("s3://bucket/first.lance");
        LanceScanNode second = newScan("s3://bucket/second.lance");
        HDFSBackendSelector selector = new HDFSBackendSelector(first, first.getScanRangeLocations(0),
                new FragmentScanRangeAssignment(), provider, false, false, false, context(false));
        HDFSBackendSelector.HdfsScanRangeHasher hasher = selector.new HdfsScanRangeHasher();
        var firstHash = Hashing.murmur3_128().newHasher();
        var secondHash = Hashing.murmur3_128().newHasher();
        hasher.acceptScanRangeLocations(first.getScanRangeLocations(0).get(0), firstHash);
        hasher.acceptScanRangeLocations(second.getScanRangeLocations(0).get(0), secondHash);
        Assertions.assertNotEquals(firstHash.hash(), secondHash.hash());
    }
}
