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

package com.starrocks.metric;

import com.starrocks.connector.CatalogConnector;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.memory.MemoryStat;
import com.starrocks.memory.MemoryTrackable;
import com.starrocks.memory.MemoryUsageTracker;
import com.starrocks.server.GlobalStateMgr;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class MemoryUsageMetricsTest {
    private static String exportMetrics() {
        PrometheusMetricVisitor visitor = new PrometheusMetricVisitor("starrocks_fe");
        MetricRepo.collectMemoryUsageMetrics(visitor);
        return visitor.build();
    }

    @Test
    void testPeriodicCountsWithoutFullCollection() {
        MemoryTrackable tasks = mock(MemoryTrackable.class);
        MemoryTrackable transactions = mock(MemoryTrackable.class);
        when(tasks.estimateCount()).thenReturn(Map.of("PendingTaskRun", 0L, "RunningTaskRun", 1L, "HistoryTaskRun", 2L))
                .thenReturn(Map.of("PendingTaskRun", 500L, "RunningTaskRun", 3L, "HistoryTaskRun", 4L))
                .thenReturn(Map.of("PendingTaskRun", 0L));
        when(transactions.estimateCount()).thenReturn(Map.of("Txn", 10L)).thenReturn(Map.of("Txn", 7L));

        var previousTasks = MemoryUsageTracker.REFERENCE.put("Task", Map.of("TaskRunManager", tasks));
        var previousTransactions = MemoryUsageTracker.REFERENCE.put("Transaction", Map.of("GlobalTransactionMgr", transactions));
        var previousTaskUsage = MemoryUsageTracker.MEMORY_USAGE.remove("Task");
        try {
            String task = "starrocks_fe_object_count{module=\"Task\", className=\"TaskRunManager\", objectName=\"";
            String txn = "starrocks_fe_object_count{module=\"Transaction\", className=\"GlobalTransactionMgr\", "
                    + "objectName=\"Txn\"} ";

            MemoryUsageTracker.trackMemory();
            String first = exportMetrics();
            assertTrue(first.contains(task + "PendingTaskRun\"} 0\n"));
            assertTrue(first.contains(task + "RunningTaskRun\"} 1\n"));
            assertTrue(first.contains(task + "HistoryTaskRun\"} 2\n"));
            assertTrue(first.contains(txn + "10\n"));
            assertFalse(first.contains("starrocks_fe_memory_usage{module=\"Task\""));

            MemoryUsageTracker.trackMemory();
            String second = exportMetrics();
            assertTrue(second.contains(task + "PendingTaskRun\"} 500\n"));
            assertTrue(second.contains(task + "RunningTaskRun\"} 3\n"));
            assertTrue(second.contains(task + "HistoryTaskRun\"} 4\n"));
            assertTrue(second.contains(txn + "7\n"));

            MemoryUsageTracker.trackMemory();
            String third = exportMetrics();
            assertTrue(third.contains(task + "PendingTaskRun\"} 0\n"));
            assertFalse(third.contains(task + "RunningTaskRun"));
            assertEquals(third, exportMetrics());
            verify(tasks, times(3)).estimateCount();
            verify(transactions, times(3)).estimateCount();
            verify(tasks, never()).estimateSize();
            verify(transactions, never()).estimateSize();
        } finally {
            MemoryUsageTracker.REFERENCE.compute("Task", (key, value) -> previousTasks);
            MemoryUsageTracker.REFERENCE.compute("Transaction", (key, value) -> previousTransactions);
            MemoryUsageTracker.MEMORY_USAGE.compute("Task", (key, value) -> previousTaskUsage);
            MemoryUsageTracker.trackMemory();
        }
    }

    @Test
    void testConnectorCountsFollowCatalogLifecycle() {
        var manager = GlobalStateMgr.getCurrentState().getConnectorMgr();
        CatalogConnector connector = mock(CatalogConnector.class);
        when(connector.supportMemoryTrack()).thenReturn(true);
        when(connector.normalConnectorClassName()).thenReturn("TestConnector");
        when(connector.estimateCount()).thenReturn(Map.of("Files", 7L));
        var files = new MemoryUsageTracker.ObjectCount("Connector", "TestConnector.metrics_test", "Files", 7L);
        manager.addConnector("metrics_test", connector);
        var previous = MemoryUsageTracker.REFERENCE.put("Internal", Map.of("Tracker", () -> Map.of("Jobs", 2L)));
        try {
            MemoryUsageTracker.trackMemory();
            var counts = MemoryUsageTracker.getObjectCounts();
            assertTrue(counts.contains(new MemoryUsageTracker.ObjectCount("Internal", "Tracker", "Jobs", 2L)));
            assertTrue(counts.contains(files));
        } finally {
            manager.removeConnector("metrics_test");
            MemoryUsageTracker.REFERENCE.compute("Internal", (key, value) -> previous);
            MemoryUsageTracker.trackMemory();
        }
        assertFalse(MemoryUsageTracker.getObjectCounts().contains(files));
        verify(connector).estimateCount();
        verify(connector, never()).estimateSize();
    }

    @ParameterizedTest(name = "Connector failure during discovery = {0}")
    @ValueSource(booleans = {true, false})
    void testInternalCountsRefreshOnConnectorFailure(boolean failDiscovery) {
        var manager = GlobalStateMgr.getCurrentState().getConnectorMgr();
        AtomicLong healthyAFiles = new AtomicLong(11L);
        AtomicLong healthyBFiles = new AtomicLong(21L);
        CatalogConnector healthyA = mock(CatalogConnector.class);
        CatalogConnector healthyB = mock(CatalogConnector.class);
        when(healthyA.supportMemoryTrack()).thenReturn(true);
        when(healthyA.normalConnectorClassName()).thenReturn("TestConnector");
        when(healthyA.estimateCount()).thenAnswer(invocation -> Map.of("Files", healthyAFiles.get()));
        when(healthyB.supportMemoryTrack()).thenReturn(true);
        when(healthyB.normalConnectorClassName()).thenReturn("TestConnector");
        when(healthyB.estimateCount()).thenAnswer(invocation -> Map.of("Files", healthyBFiles.get()));

        CatalogConnector broken = mock(CatalogConnector.class);
        StarRocksConnectorException failure = new StarRocksConnectorException("test failure");
        if (failDiscovery) {
            when(broken.supportMemoryTrack()).thenThrow(failure);
        } else {
            when(broken.supportMemoryTrack()).thenReturn(true);
            when(broken.normalConnectorClassName()).thenReturn("TestConnector");
            when(broken.estimateCount()).thenThrow(failure);
        }
        MemoryTrackable internal = mock(MemoryTrackable.class);
        when(internal.estimateCount())
                .thenReturn(Map.of("Jobs", 0L))
                .thenReturn(Map.of("Jobs", 1L))
                .thenReturn(Map.of("Jobs", 2L))
                .thenReturn(Map.of("Jobs", 3L));

        var initialA = new MemoryUsageTracker.ObjectCount("Connector", "TestConnector.healthy_a", "Files", 11L);
        var initialB = new MemoryUsageTracker.ObjectCount("Connector", "TestConnector.healthy_b", "Files", 21L);
        var updatedA = new MemoryUsageTracker.ObjectCount("Connector", "TestConnector.healthy_a", "Files", 12L);
        var updatedB = new MemoryUsageTracker.ObjectCount("Connector", "TestConnector.healthy_b", "Files", 22L);
        manager.addConnector("healthy_a", healthyA);
        manager.addConnector("healthy_b", healthyB);
        var previous = MemoryUsageTracker.REFERENCE.put("Internal", Map.of("Tracker", internal));
        try {
            MemoryUsageTracker.trackMemory();
            var initialCounts = MemoryUsageTracker.getObjectCounts();
            assertTrue(initialCounts.contains(new MemoryUsageTracker.ObjectCount("Internal", "Tracker", "Jobs", 0L)));
            assertTrue(initialCounts.contains(initialA));
            assertTrue(initialCounts.contains(initialB));

            healthyAFiles.set(12L);
            healthyBFiles.set(22L);
            manager.addConnector("metrics_test", broken);
            for (long jobs : List.of(1L, 2L)) {
                assertSame(failure, assertThrows(StarRocksConnectorException.class, MemoryUsageTracker::trackMemory));
                var counts = MemoryUsageTracker.getObjectCounts();
                assertTrue(counts.contains(new MemoryUsageTracker.ObjectCount("Internal", "Tracker", "Jobs", jobs)));
                assertTrue(counts.contains(initialA));
                assertTrue(counts.contains(initialB));
                assertFalse(counts.contains(updatedA));
                assertFalse(counts.contains(updatedB));
            }

            manager.removeConnector("metrics_test");
            MemoryUsageTracker.trackMemory();
            var recoveredCounts = MemoryUsageTracker.getObjectCounts();
            assertTrue(recoveredCounts.contains(new MemoryUsageTracker.ObjectCount("Internal", "Tracker", "Jobs", 3L)));
            assertTrue(recoveredCounts.contains(updatedA));
            assertTrue(recoveredCounts.contains(updatedB));
            assertFalse(recoveredCounts.contains(initialA));
            assertFalse(recoveredCounts.contains(initialB));

            verify(internal, times(4)).estimateCount();
            verify(internal, never()).estimateSize();
            verify(broken, never()).estimateSize();
            verify(healthyA, never()).estimateSize();
            verify(healthyB, never()).estimateSize();
        } finally {
            for (String catalog : List.of("metrics_test", "healthy_a", "healthy_b")) {
                if (manager.connectorExists(catalog)) {
                    manager.removeConnector(catalog);
                }
            }
            MemoryUsageTracker.REFERENCE.compute("Internal", (key, value) -> previous);
            MemoryUsageTracker.trackMemory();
        }
    }

    @Test
    void testCaseSensitiveCatalogLabels() {
        var manager = GlobalStateMgr.getCurrentState().getConnectorMgr();
        CatalogConnector upper = mock(CatalogConnector.class);
        CatalogConnector lower = mock(CatalogConnector.class);
        for (CatalogConnector connector : List.of(upper, lower)) {
            when(connector.supportMemoryTrack()).thenReturn(true);
            when(connector.normalConnectorClassName()).thenReturn("IcebergConnector");
        }
        when(upper.estimateSize()).thenReturn(100L);
        when(lower.estimateSize()).thenReturn(900L);
        when(upper.estimateCount()).thenReturn(Map.of("Table", 1L));
        when(lower.estimateCount()).thenReturn(Map.of("Table", 9L));

        var previous = new HashMap<>(MemoryUsageTracker.MEMORY_USAGE);
        manager.addConnector("Cat", upper);
        manager.addConnector("cat", lower);
        try {
            MemoryUsageTracker.MEMORY_USAGE.clear();
            MemoryUsageTracker.collectMemoryUsage();
            MemoryUsageTracker.trackMemory();
            String bytes = "starrocks_fe_memory_usage{module=\"Connector\", className=\"IcebergConnector.";
            String count = "starrocks_fe_object_count{module=\"Connector\", className=\"IcebergConnector.";
            String metrics = exportMetrics();
            assertTrue(metrics.contains(bytes + "Cat\"} 100\n"));
            assertTrue(metrics.contains(bytes + "cat\"} 900\n"));
            assertTrue(metrics.contains(count + "Cat\", objectName=\"Table\"} 1\n"));
            assertTrue(metrics.contains(count + "cat\", objectName=\"Table\"} 9\n"));
            assertEquals(metrics, exportMetrics());
            for (CatalogConnector connector : List.of(upper, lower)) {
                verify(connector).estimateSize();
                verify(connector, times(2)).estimateCount();
            }
        } finally {
            manager.removeConnector("Cat");
            manager.removeConnector("cat");
            MemoryUsageTracker.MEMORY_USAGE.clear();
            MemoryUsageTracker.MEMORY_USAGE.putAll(previous);
            MemoryUsageTracker.trackMemory();
        }
    }

    @Test
    void testBytesRefreshWithUnchangedClassCount() {
        var previous = MemoryUsageTracker.MEMORY_USAGE.get("TestModule");
        try {
            String metric = "starrocks_fe_memory_usage{module=\"TestModule\", className=\"TestTracker\"} ";
            for (long bytes : List.of(4096L, 1024L, 0L)) {
                MemoryStat stat = new MemoryStat();
                stat.setCurrentConsumption(bytes);
                stat.setCounterMap(Map.of());
                MemoryUsageTracker.MEMORY_USAGE.put("TestModule", Map.of("TestTracker", stat));
                assertTrue(exportMetrics().contains(metric + bytes + "\n"));
            }
        } finally {
            MemoryUsageTracker.MEMORY_USAGE.compute("TestModule", (key, value) -> previous);
        }
    }
}
