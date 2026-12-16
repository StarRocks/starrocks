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

package com.starrocks.metric;

import com.starrocks.common.AnalysisException;
import com.starrocks.common.FeConstants;
import com.starrocks.common.proc.JvmMonitorProcDir;
import com.starrocks.monitor.jvm.JvmStatCollector;
import com.starrocks.monitor.jvm.JvmStats;
import com.starrocks.utframe.StarRocksTestBase;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;
import java.util.regex.Pattern;

public class MetricsTest extends StarRocksTestBase {

    @BeforeAll
    public static void setUp() {
        FeConstants.runningUnitTest = true;
        MetricRepo.init();
    }

    @Test
    public void testTcpMetrics() {
        List<Metric> metrics = MetricRepo.getMetricsByName("snmp");
        Assertions.assertEquals(4, metrics.size());
        for (Metric metric : metrics) {
            GaugeMetric<Long> gm = (GaugeMetric<Long>) metric;
            String metricName = gm.getLabels().get(0).getValue();
            if (metricName.equals("tcp_retrans_segs")) {
                Assertions.assertEquals(Long.valueOf(826271L), (Long) gm.getValue());
            } else if (metricName.equals("tcp_in_errs")) {
                Assertions.assertEquals(Long.valueOf(12712L), (Long) gm.getValue());
            } else if (metricName.equals("tcp_in_segs")) {
                Assertions.assertEquals(Long.valueOf(1034019111L), (Long) gm.getValue());
            } else if (metricName.equals("tcp_out_segs")) {
                Assertions.assertEquals(Long.valueOf(1166716939L), (Long) gm.getValue());
            } else {
                Assertions.fail();
            }
        }
    }

    @Test
    public void testJsonJvmStats() {
        JsonMetricVisitor jsonMetricVisitor = new JsonMetricVisitor("sr_fe_jvm_stat_test");
        JvmStatCollector jvmStatCollector = new JvmStatCollector();
        JvmStats jvmStats = jvmStatCollector.stats();
        jsonMetricVisitor.visitJvm(jvmStats);
        String output = jsonMetricVisitor.build();
        logSysInfo(output);
        List<String> metricNames = Arrays.asList(
                "jvm_old_gc",
                "jvm_young_gc",
                "jvm_young_size_bytes",
                "jvm_heap_size_bytes",
                "jvm_old_size_bytes",
                "jvm_direct_buffer_pool_size_bytes"
        );
        for (String metricName : metricNames) {
            Assertions.assertTrue(output.contains(metricName));
        }
    }

    @Test
    public void testPrometheusJvmStats() {
        PrometheusMetricVisitor prometheusMetricVisitor = new PrometheusMetricVisitor("sr_fe_jvm_stat_test");
        JvmStatCollector jvmStatCollector = new JvmStatCollector();
        logSysInfo(jvmStatCollector.toString());
        JvmStats jvmStats = jvmStatCollector.stats();
        prometheusMetricVisitor.visitJvm(jvmStats);
        String output = prometheusMetricVisitor.build();
        logSysInfo(output);
        List<String> metricNames = Arrays.asList(
                "jvm_old_gc",
                "jvm_young_gc",
                "jvm_young_size_bytes",
                "jvm_heap_size_bytes",
                "jvm_old_size_bytes",
                "jvm_direct_buffer_pool_size_bytes"
        );
        for (String metricName : metricNames) {
            Assertions.assertTrue(output.contains(metricName));
        }
    }

    private boolean jvmProcDirResultRowsContains(List<List<String>> rows, String metricName) {
        for (List<String> row : rows) {
            if (row.contains(metricName)) {
                return true;
            }
        }

        return false;
    }

    @Test
    public void testProcDirJvmStats() throws AnalysisException {
        JvmMonitorProcDir jvmMonitorProcDir = new JvmMonitorProcDir();
        List<List<String>> rows = jvmMonitorProcDir.fetchResult().getRows();
        logSysInfo(rows);
        List<String> metricNames = Arrays.asList(
                "gc old collection count",
                "gc old collection time",
                "gc young collection time",
                "gc young collection time",
                "mem pool old committed",
                "mem pool old used"
        );
        for (String metricName : metricNames) {
            logSysInfo(metricName);
            Assertions.assertTrue(jvmProcDirResultRowsContains(rows, metricName));
        }
    }

    @Test
    public void testAddLabel() {
        LongCounterMetric m = new LongCounterMetric("test_metric", Metric.MetricUnit.BYTES, "test");
        m.addLabel(new MetricLabel("k1", "v0"));
        m.addLabel(new MetricLabel("k2", "v2"));
        m.addLabel(new MetricLabel("k1", "v1"));
        Assertions.assertEquals(m.getLabels().size(), 2);
        Assertions.assertEquals(m.getLabels().get(0).getValue(), "v1");
        Assertions.assertEquals(m.getLabels().get(1).getValue(), "v2");
    }

    private static Metric onlyMetric(String name, Metric.MetricUnit unit) {
        List<Metric> metrics = MetricRepo.getMetricsByName(name);
        Assertions.assertEquals(1, metrics.size(), name);
        Assertions.assertEquals(name, metrics.get(0).getName());
        Assertions.assertEquals(unit, metrics.get(0).getUnit());
        return metrics.get(0);
    }

    @Test
    public void testMemoryMetrics() {
        Metric heapActualSize = onlyMetric(MetricRepo.HEAP_ACTUAL_SIZE_BYTES, Metric.MetricUnit.BYTES);
        Metric heapMemoryRatio = onlyMetric(MetricRepo.HEAP_MEMORY_RATIO, Metric.MetricUnit.PERCENT);
        Metric processMemoryBytes = onlyMetric(MetricRepo.PROCESS_MEMORY_BYTES, Metric.MetricUnit.BYTES);
        Metric processMemoryRatio = onlyMetric(MetricRepo.PROCESS_MEMORY_RATIO, Metric.MetricUnit.PERCENT);
        Assertions.assertEquals("heap_actual_size_bytes", heapActualSize.getName());
        Assertions.assertEquals("heap_memory_ratio", heapMemoryRatio.getName());
        Assertions.assertEquals("process_memory_bytes", processMemoryBytes.getName());
        Assertions.assertEquals("process_memory_ratio", processMemoryRatio.getName());

        // what the old generation held after its last collection, by itself and over the maximum heap size
        Assertions.assertTrue((Long) heapActualSize.getValue() >= 0);
        double heapPercent = (Double) heapMemoryRatio.getValue();
        Assertions.assertTrue(heapPercent >= 0 && heapPercent <= 100, "percent: " + heapPercent);

        // the resident set size of the process, by itself and over its memory limit. Whether this JVM can
        // read them depends on where the test runs (no /proc outside Linux, a JVM that does not tell the
        // limit), so -1 is accepted; ProcessMemoryStatsTest checks the values with fixtures.
        long rssBytes = (Long) processMemoryBytes.getValue();
        double processPercent = (Double) processMemoryRatio.getValue();
        Assertions.assertTrue(rssBytes > 0 || rssBytes == -1L, "rss: " + rssBytes);
        Assertions.assertTrue(processPercent > 0 || processPercent == -1.0, "percent: " + processPercent);
        if (rssBytes == -1L) {
            Assertions.assertEquals(-1.0, processPercent, 0);
        }

        PrometheusMetricVisitor prometheusVisitor = new PrometheusMetricVisitor("starrocks_fe");
        JsonMetricVisitor jsonVisitor = new JsonMetricVisitor("starrocks_fe");
        SimpleCoreMetricVisitor coreVisitor = new SimpleCoreMetricVisitor("starrocks_fe");
        for (Metric metric : Arrays.asList(heapActualSize, heapMemoryRatio, processMemoryBytes, processMemoryRatio)) {
            prometheusVisitor.visit(metric);
            jsonVisitor.visit(metric);
            coreVisitor.visit(metric);
        }
        String prometheus = prometheusVisitor.build();
        String json = jsonVisitor.build();
        logSysInfo(prometheus);
        logSysInfo(json);

        // bytes are whole numbers, percentages have at most two decimals; -1 stands for "can not be read"
        assertExported(prometheus, json, "heap_actual_size_bytes", "bytes", "\\d+");
        assertExported(prometheus, json, "heap_memory_ratio", "percent", "\\d+\\.\\d{1,2}");
        assertExported(prometheus, json, "process_memory_bytes", "bytes", "(-1|\\d+)");
        assertExported(prometheus, json, "process_memory_ratio", "percent", "(-1\\.0|\\d+\\.\\d{1,2})");

        // the core visitor prints only the metrics on its own list, and these four are not on it
        Assertions.assertEquals("", coreVisitor.build());
    }

    private static void assertExported(String prometheus, String json, String name, String unit, String value) {
        Assertions.assertTrue(Pattern.compile("# TYPE starrocks_fe_" + name + " gauge\\n"
                + "starrocks_fe_" + name + " " + value + "\\n").matcher(prometheus).find(), prometheus);
        Assertions.assertTrue(Pattern.compile("\\{\"tags\":\\{\"metric\":\"" + name + "\"},"
                + "\"unit\":\"" + unit + "\",\"value\":" + value + "}").matcher(json).find(), json);
    }

    @Test
    public void testPrometheusHistogramMetrics() {
        PrometheusMetricVisitor prometheusMetricVisitor = new PrometheusMetricVisitor("sr");
        HistogramMetric histogramMetric = new HistogramMetric("duration");
        histogramMetric.addLabel(new MetricLabel("k1", "v1"));
        histogramMetric.addLabel(new MetricLabel("k2", "v2"));
        prometheusMetricVisitor.visitHistogram(histogramMetric);
        String output = prometheusMetricVisitor.build();
        List<String> metricNames = Arrays.asList(
                "sr_duration{quantile=\"0.75\", k1=\"v1\", k2=\"v2\"}",
                "sr_duration{quantile=\"0.95\", k1=\"v1\", k2=\"v2\"}",
                "sr_duration{quantile=\"0.98\", k1=\"v1\", k2=\"v2\"}",
                "sr_duration{quantile=\"0.99\", k1=\"v1\", k2=\"v2\"}",
                "sr_duration{quantile=\"0.999\", k1=\"v1\", k2=\"v2\"}",
                "sr_duration_sum",
                "sr_duration_count"
        );
        for (String metricName : metricNames) {
            Assertions.assertTrue(output.contains(metricName));
        }
    }

    @Test
    public void testJsonHistogramMetrics1() {
        JsonMetricVisitor visitor = new JsonMetricVisitor("sr");
        HistogramMetric histogramMetric = new HistogramMetric("duration");
        histogramMetric.addLabel(new MetricLabel("k1", "v1"));
        histogramMetric.addLabel(new MetricLabel("k2", "v2"));
        visitor.visitHistogram(histogramMetric);
        String output = visitor.build();
        List<String> metricNames = Arrays.asList(
                "{\"tags\":{\"metric\":\"sr_duration\",\"k1\":\"v1\",\"k2\":\"v2\",\"quantile\":\"0.75\"}," +
                        "\"unit\":\"milliseconds\",\"value\":0.0},\n",
                "{\"tags\":{\"metric\":\"sr_duration\",\"k1\":\"v1\",\"k2\":\"v2\",\"quantile\":\"0.95\"}," +
                        "\"unit\":\"milliseconds\",\"value\":0.0},\n",
                "{\"tags\":{\"metric\":\"sr_duration\",\"k1\":\"v1\",\"k2\":\"v2\",\"quantile\":\"0.98\"}," +
                        "\"unit\":\"milliseconds\",\"value\":0.0},\n",
                "{\"tags\":{\"metric\":\"sr_duration\",\"k1\":\"v1\",\"k2\":\"v2\",\"quantile\":\"0.99\"}," +
                        "\"unit\":\"milliseconds\",\"value\":0.0},\n",
                "{\"tags\":{\"metric\":\"sr_duration\",\"k1\":\"v1\",\"k2\":\"v2\",\"quantile\":\"0.999\"}," +
                        "\"unit\":\"milliseconds\",\"value\":0.0},\n",
                "{\"tags\":{\"metric\":\"sr_duration_sum\",\"k1\":\"v1\",\"k2\":\"v2\"},\"unit\":\"milliseconds\",\"value\":0" +
                        ".0},\n",
                "{\"tags\":{\"metric\":\"sr_duration_count\",\"k1\":\"v1\",\"k2\":\"v2\"},\"unit\":\"nounit\",\"value\":0}"
        );
        for (String metricName : metricNames) {
            Assertions.assertTrue(output.contains(metricName));
        }
    }

    @Test
    public void testJsonHistogramMetrics2() {
        JsonMetricVisitor visitor = new JsonMetricVisitor("sr");
        HistogramMetric histogramMetric = new HistogramMetric("duration");
        histogramMetric.addLabel(new MetricLabel("k1", "v1"));
        histogramMetric.addLabel(new MetricLabel("k2", "v2"));
        visitor.visitHistogram("", histogramMetric);
        String output = visitor.build();
        List<String> metricNames = Arrays.asList(
                "{\"tags\":{\"metric\":\"sr_duration\",\"k1\":\"v1\",\"k2\":\"v2\",\"quantile\":\"0.75\"}," +
                        "\"unit\":\"milliseconds\",\"value\":0.0},\n",
                "{\"tags\":{\"metric\":\"sr_duration\",\"k1\":\"v1\",\"k2\":\"v2\",\"quantile\":\"0.95\"}," +
                        "\"unit\":\"milliseconds\",\"value\":0.0},\n",
                "{\"tags\":{\"metric\":\"sr_duration\",\"k1\":\"v1\",\"k2\":\"v2\",\"quantile\":\"0.98\"}," +
                        "\"unit\":\"milliseconds\",\"value\":0.0},\n",
                "{\"tags\":{\"metric\":\"sr_duration\",\"k1\":\"v1\",\"k2\":\"v2\",\"quantile\":\"0.99\"}," +
                        "\"unit\":\"milliseconds\",\"value\":0.0},\n",
                "{\"tags\":{\"metric\":\"sr_duration\",\"k1\":\"v1\",\"k2\":\"v2\",\"quantile\":\"0.999\"}," +
                        "\"unit\":\"milliseconds\",\"value\":0.0},\n",
                "{\"tags\":{\"metric\":\"sr_duration_sum\",\"k1\":\"v1\",\"k2\":\"v2\"},\"unit\":\"milliseconds\",\"value\":0" +
                        ".0},\n",
                "{\"tags\":{\"metric\":\"sr_duration_count\",\"k1\":\"v1\",\"k2\":\"v2\"},\"unit\":\"nounit\",\"value\":0}"
        );
        for (String metricName : metricNames) {
            Assertions.assertTrue(output.contains(metricName));
        }
    }
}
