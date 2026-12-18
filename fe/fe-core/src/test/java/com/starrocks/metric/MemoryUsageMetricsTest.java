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

import java.util.List;
import java.util.Map;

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
    private static String refreshAndExport() {
        MetricRepo.updateMemoryUsageMetrics();
        PrometheusMetricVisitor visitor = new PrometheusMetricVisitor("starrocks_fe");
        MetricRepo.GAUGE_MEMORY_USAGE_STATS.forEach(visitor::visit);
        MetricRepo.GAUGE_OBJECT_COUNT_STATS.forEach(visitor::visit);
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
        var previousBytes = MetricRepo.GAUGE_MEMORY_USAGE_STATS;
        var previousCounts = MetricRepo.GAUGE_OBJECT_COUNT_STATS;
        try {
            MetricRepo.GAUGE_MEMORY_USAGE_STATS = List.of();
            MetricRepo.GAUGE_OBJECT_COUNT_STATS = List.of();
            String task = "starrocks_fe_object_count{module=\"Task\", className=\"TaskRunManager\", objectName=\"";
            String txn = "starrocks_fe_object_count{module=\"Transaction\", className=\"GlobalTransactionMgr\", "
                    + "objectName=\"Txn\"} ";

            MemoryUsageTracker.trackMemory();
            String first = refreshAndExport();
            assertTrue(first.contains(task + "PendingTaskRun\"} 0\n"));
            assertTrue(first.contains(task + "RunningTaskRun\"} 1\n"));
            assertTrue(first.contains(task + "HistoryTaskRun\"} 2\n"));
            assertTrue(first.contains(txn + "10\n"));
            assertFalse(first.contains("starrocks_fe_memory_usage{module=\"Task\""));

            MemoryUsageTracker.trackMemory();
            String second = refreshAndExport();
            assertTrue(second.contains(task + "PendingTaskRun\"} 500\n"));
            assertTrue(second.contains(task + "RunningTaskRun\"} 3\n"));
            assertTrue(second.contains(task + "HistoryTaskRun\"} 4\n"));
            assertTrue(second.contains(txn + "7\n"));

            MemoryUsageTracker.trackMemory();
            String third = refreshAndExport();
            assertTrue(third.contains(task + "PendingTaskRun\"} 0\n"));
            assertFalse(third.contains(task + "RunningTaskRun"));
            assertEquals(third, refreshAndExport());
            verify(tasks, times(3)).estimateCount();
            verify(transactions, times(3)).estimateCount();
            verify(tasks, never()).estimateSize();
            verify(transactions, never()).estimateSize();
        } finally {
            MemoryUsageTracker.REFERENCE.compute("Task", (key, value) -> previousTasks);
            MemoryUsageTracker.REFERENCE.compute("Transaction", (key, value) -> previousTransactions);
            MemoryUsageTracker.MEMORY_USAGE.compute("Task", (key, value) -> previousTaskUsage);
            MemoryUsageTracker.trackMemory();
            MetricRepo.GAUGE_MEMORY_USAGE_STATS = previousBytes;
            MetricRepo.GAUGE_OBJECT_COUNT_STATS = previousCounts;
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
        CatalogConnector connector = mock(CatalogConnector.class);
        StarRocksConnectorException failure = new StarRocksConnectorException("test failure");
        if (failDiscovery) {
            when(connector.supportMemoryTrack()).thenThrow(failure);
        } else {
            when(connector.supportMemoryTrack()).thenReturn(true);
            when(connector.normalConnectorClassName()).thenReturn("TestConnector");
            when(connector.estimateCount()).thenThrow(failure);
        }
        MemoryTrackable internal = mock(MemoryTrackable.class);
        when(internal.estimateCount()).thenReturn(Map.of("Jobs", 1L)).thenReturn(Map.of("Jobs", 2L));
        manager.addConnector("metrics_test", connector);
        var previous = MemoryUsageTracker.REFERENCE.put("Internal", Map.of("Tracker", internal));
        try {
            for (long jobs : List.of(1L, 2L)) {
                assertSame(failure, assertThrows(StarRocksConnectorException.class, MemoryUsageTracker::trackMemory));
                assertTrue(MemoryUsageTracker.getObjectCounts().contains(
                        new MemoryUsageTracker.ObjectCount("Internal", "Tracker", "Jobs", jobs)));
            }
            verify(internal, times(2)).estimateCount();
            verify(internal, never()).estimateSize();
            verify(connector, never()).estimateSize();
        } finally {
            manager.removeConnector("metrics_test");
            MemoryUsageTracker.REFERENCE.compute("Internal", (key, value) -> previous);
            MemoryUsageTracker.trackMemory();
        }
    }

    @Test
    void testBytesRefreshWithUnchangedClassCount() {
        var previousBytes = MetricRepo.GAUGE_MEMORY_USAGE_STATS;
        var previousCounts = MetricRepo.GAUGE_OBJECT_COUNT_STATS;
        try {
            MetricRepo.GAUGE_MEMORY_USAGE_STATS = List.of();
            MetricRepo.GAUGE_OBJECT_COUNT_STATS = List.of();
            String metric = "starrocks_fe_memory_usage{module=\"TestModule\", className=\"TestTracker\"} ";
            for (long bytes : List.of(4096L, 1024L, 0L)) {
                MemoryStat stat = new MemoryStat();
                stat.setCurrentConsumption(bytes);
                stat.setCounterMap(Map.of());
                MemoryUsageTracker.MEMORY_USAGE.put("TestModule", Map.of("TestTracker", stat));
                assertTrue(refreshAndExport().contains(metric + bytes + "\n"));
            }
        } finally {
            MemoryUsageTracker.MEMORY_USAGE.remove("TestModule");
            MetricRepo.GAUGE_MEMORY_USAGE_STATS = previousBytes;
            MetricRepo.GAUGE_OBJECT_COUNT_STATS = previousCounts;
        }
    }
}
