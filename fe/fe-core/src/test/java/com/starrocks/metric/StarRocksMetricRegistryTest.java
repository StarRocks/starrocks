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

import com.starrocks.common.jmockit.Deencapsulation;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

public class StarRocksMetricRegistryTest {
    @Test
    public void testRemoveMetricsKeepsUnderlyingPriorityQueue() {
        // GIVEN
        final var registry = new StarRocksMetricRegistry();
        registry.addMetric(new LongCounterMetric("b_metric", Metric.MetricUnit.NOUNIT, "b"));
        registry.addMetric(new LongCounterMetric("a_metric", Metric.MetricUnit.NOUNIT, "a"));

        // WHEN
        registry.removeMetrics("b_metric");

        // THEN
        final var metrics = Deencapsulation.getField(registry, "metrics");
        Assertions.assertInstanceOf(PriorityQueue.class, metrics);
        Assertions.assertTrue(registry.getMetricsByName("b_metric").isEmpty());
        Assertions.assertEquals(1, registry.getMetricsByName("a_metric").size());
    }

    @Test
    public void testReplaceMetricsReplacesOnlySpecifiedNames() {
        final var registry = new StarRocksMetricRegistry();
        Metric<Long> keepMetric = new LongCounterMetric("keep_metric", Metric.MetricUnit.NOUNIT, "keep");
        Metric<Long> oldA1 = new LongCounterMetric("a_metric", Metric.MetricUnit.NOUNIT, "old a1");
        oldA1.addLabel(new MetricLabel("backend", "10.0.0.1:9050"));
        Metric<Long> oldA2 = new LongCounterMetric("a_metric", Metric.MetricUnit.NOUNIT, "old a2");
        oldA2.addLabel(new MetricLabel("backend", "10.0.0.2:9050"));
        Metric<Long> oldB = new LongCounterMetric("b_metric", Metric.MetricUnit.NOUNIT, "old b");
        registry.addMetric(keepMetric);
        registry.addMetric(oldA1);
        registry.addMetric(oldA2);
        registry.addMetric(oldB);

        Metric<Long> newA1 = new LongCounterMetric("a_metric", Metric.MetricUnit.NOUNIT, "new a1");
        newA1.addLabel(new MetricLabel("backend", "10.0.0.3:9050"));
        Metric<Long> newA2 = new LongCounterMetric("a_metric", Metric.MetricUnit.NOUNIT, "new a2");
        newA2.addLabel(new MetricLabel("backend", "10.0.0.4:9050"));
        registry.replaceMetrics(Set.of("a_metric", "b_metric"), List.of(newA1, newA2));

        final var metrics = Deencapsulation.getField(registry, "metrics");
        Assertions.assertInstanceOf(PriorityQueue.class, metrics);
        Assertions.assertEquals(List.of(keepMetric), registry.getMetricsByName("keep_metric"));
        Assertions.assertEquals(Set.of(newA1, newA2), new HashSet<>(registry.getMetricsByName("a_metric")));
        Assertions.assertTrue(registry.getMetricsByName("b_metric").isEmpty());

        // Null/empty namesToRemove or newMetrics should be safe no-ops on their respective side.
        Metric<Long> extraB = new LongCounterMetric("b_metric", Metric.MetricUnit.NOUNIT, "extra b");
        registry.replaceMetrics(null, List.of(extraB));
        Assertions.assertEquals(List.of(extraB), registry.getMetricsByName("b_metric"));
        Assertions.assertEquals(2, registry.getMetricsByName("a_metric").size());

        registry.replaceMetrics(Collections.emptySet(), null);
        Assertions.assertEquals(List.of(keepMetric), registry.getMetricsByName("keep_metric"));
        Assertions.assertEquals(List.of(extraB), registry.getMetricsByName("b_metric"));

        registry.replaceMetrics(Set.of("a_metric", "b_metric"), null);
        Assertions.assertTrue(registry.getMetricsByName("a_metric").isEmpty());
        Assertions.assertTrue(registry.getMetricsByName("b_metric").isEmpty());
        Assertions.assertEquals(List.of(keepMetric), registry.getMetricsByName("keep_metric"));

        registry.replaceMetrics(Set.of("a_metric"), Collections.emptyList());
        Assertions.assertTrue(registry.getMetricsByName("a_metric").isEmpty());
        Assertions.assertEquals(List.of(keepMetric), registry.getMetricsByName("keep_metric"));
    }

    @Test
    public void testReplaceMetricsIsAtomicUnderConcurrentReadsAndWrites() throws Exception {
        final var registry = new StarRocksMetricRegistry();
        Metric<Long> keepMetric = new LongCounterMetric("keep_metric", Metric.MetricUnit.NOUNIT, "keep");
        registry.addMetric(keepMetric);

        Set<String> replacedNames = Set.of("tablet_num", "tablet_max_compaction_score");
        Set<String> snapshotA = Set.of("10.0.0.1:9050", "10.0.0.2:9050");
        Set<String> snapshotB = Set.of("10.0.0.3:9050", "10.0.0.4:9050");
        registry.replaceMetrics(replacedNames, buildBackendMetrics(snapshotA));

        AtomicBoolean done = new AtomicBoolean(false);
        CountDownLatch startLatch = new CountDownLatch(1);
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            Future<?> writer1 = executor.submit(() -> {
                awaitLatch(startLatch);
                for (int i = 0; i < 400; i++) {
                    registry.replaceMetrics(replacedNames, buildBackendMetrics((i & 1) == 0 ? snapshotA : snapshotB));
                }
            });
            Future<?> writer2 = executor.submit(() -> {
                awaitLatch(startLatch);
                for (int i = 0; i < 400; i++) {
                    registry.replaceMetrics(replacedNames, buildBackendMetrics((i & 1) == 0 ? snapshotB : snapshotA));
                }
            });
            Future<?> fullSnapshotReader = executor.submit(() -> {
                awaitLatch(startLatch);
                while (!done.get()) {
                    List<Metric> snapshot = registry.getMetrics();
                    List<Metric> keep = filterByName(snapshot, "keep_metric");
                    List<Metric> tabletNums = filterByName(snapshot, "tablet_num");
                    List<Metric> compactionScores = filterByName(snapshot, "tablet_max_compaction_score");
                    Assertions.assertEquals(1, keep.size());
                    Assertions.assertEquals(2, tabletNums.size());
                    Assertions.assertEquals(2, compactionScores.size());
                    Set<String> tabletBackends = getBackendLabels(tabletNums);
                    Set<String> scoreBackends = getBackendLabels(compactionScores);
                    Assertions.assertEquals(tabletBackends, scoreBackends);
                    Assertions.assertTrue(tabletBackends.equals(snapshotA) || tabletBackends.equals(snapshotB));
                }
            });
            Future<?> byNameReader = executor.submit(() -> {
                awaitLatch(startLatch);
                while (!done.get()) {
                    List<Metric> tabletNums = registry.getMetricsByName("tablet_num");
                    Assertions.assertEquals(2, tabletNums.size());
                    Set<String> backends = getBackendLabels(tabletNums);
                    Assertions.assertTrue(backends.equals(snapshotA) || backends.equals(snapshotB));
                }
            });

            startLatch.countDown();
            writer1.get(10, TimeUnit.SECONDS);
            writer2.get(10, TimeUnit.SECONDS);
            done.set(true);
            fullSnapshotReader.get(10, TimeUnit.SECONDS);
            byNameReader.get(10, TimeUnit.SECONDS);
        } finally {
            done.set(true);
            executor.shutdownNow();
            executor.awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    private List<Metric<?>> buildBackendMetrics(Set<String> backends) {
        List<Metric<?>> result = new ArrayList<>(backends.size() * 2);
        for (String backend : backends) {
            Metric<Long> tabletNum = new LongCounterMetric("tablet_num", Metric.MetricUnit.NOUNIT, "tablet number");
            tabletNum.addLabel(new MetricLabel("backend", backend));
            result.add(tabletNum);

            Metric<Long> compactionScore = new LongCounterMetric(
                    "tablet_max_compaction_score", Metric.MetricUnit.NOUNIT, "tablet max compaction score");
            compactionScore.addLabel(new MetricLabel("backend", backend));
            result.add(compactionScore);
        }
        return result;
    }

    private List<Metric> filterByName(List<Metric> metrics, String name) {
        return metrics.stream().filter(m -> name.equals(m.getName())).collect(Collectors.toList());
    }

    @SuppressWarnings({"rawtypes", "unchecked"})
    private Set<String> getBackendLabels(List<Metric> metrics) {
        return metrics.stream()
                .flatMap(metric -> ((List<MetricLabel>) metric.getLabels()).stream())
                .filter(label -> "backend".equals(label.getKey()))
                .map(MetricLabel::getValue)
                .collect(Collectors.toSet());
    }

    private void awaitLatch(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        }
    }
}
