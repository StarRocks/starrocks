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

import com.starrocks.proto.PQueryStatistics;
import com.starrocks.qe.scheduler.dag.JobSpec;
import com.starrocks.thrift.TAuditStatistics;
import com.starrocks.thrift.TReportAuditStatisticsParams;
import com.starrocks.thrift.TUniqueId;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Mocked;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public class CoordinatorAuditStatisticsTest {
    @Mocked
    private CoordinatorPreprocessor coordinatorPreprocessor;
    @Mocked
    private ShortCircuitExecutor shortCircuitExecutor;
    @Mocked
    private JobSpec jobSpec;

    private DefaultCoordinator coordinator;

    @BeforeEach
    public void setUp() {
        coordinator = new DefaultCoordinator(UtFrameUtils.createDefaultCtx(), jobSpec);
    }

    @Test
    public void testCpuIndependentOfInstanceCount() {
        for (int instanceCount : new int[] {1, 2, 7}) {
            DefaultCoordinator coordinator = new DefaultCoordinator(UtFrameUtils.createDefaultCtx(), jobSpec);
            for (int instance = 0; instance < instanceCount; ++instance) {
                coordinator.updateAuditStatistics(report(1, instance, 100));
                coordinator.updateAuditStatistics(report(2, instance + instanceCount, 30));
            }
            Assertions.assertEquals(130L, coordinator.getAuditStatistics().cpuCostNs);
        }
    }

    @Test
    public void testRepeatedAndOutOfOrderCpuReports() {
        coordinator.updateAuditStatistics(report(1, 1, 100));
        TReportAuditStatisticsParams report = report(1, 2, 130);
        coordinator.updateAuditStatistics(report);
        coordinator.updateAuditStatistics(report);
        coordinator.updateAuditStatistics(report(1, 1, 100));
        Assertions.assertEquals(130L, coordinator.getAuditStatistics().cpuCostNs);
        coordinator.updateAuditStatistics(report(2, 3, 50));
        Assertions.assertEquals(180L, coordinator.getAuditStatistics().cpuCostNs);
    }

    @Test
    public void testLaterCpuReportIncludesMissingEarlierReport() {
        coordinator.updateAuditStatistics(report(1, 2, 130));
        Assertions.assertEquals(130L, coordinator.getAuditStatistics().cpuCostNs);
        coordinator.updateAuditStatistics(report(1, 3, 150));
        Assertions.assertEquals(150L, coordinator.getAuditStatistics().cpuCostNs);
    }

    @Test
    public void testLegacyCpuReports() {
        TReportAuditStatisticsParams report = report(1, 1, 100);
        report.unsetCumulative_cpu_cost_ns();
        report.unsetBackend_id();
        report.audit_statistics.setCpu_cost_ns(25);
        coordinator.updateAuditStatistics(report);
        coordinator.updateAuditStatistics(report);
        Assertions.assertEquals(50L, coordinator.getAuditStatistics().cpuCostNs);
        coordinator.updateAuditStatistics(report(2, 2, 100));
        coordinator.updateAuditStatistics(report(2, 3, 100));
        Assertions.assertEquals(150L, coordinator.getAuditStatistics().cpuCostNs);
    }

    @Test
    public void testCpuOnlyReportPreservesOtherStatistics() {
        TReportAuditStatisticsParams first = report(1, 1, 100);
        first.audit_statistics.setScan_rows(10);
        first.audit_statistics.setScan_bytes(20);
        first.audit_statistics.setMem_cost_bytes(30);
        first.audit_statistics.setSpill_bytes(40);
        first.audit_statistics.setTransmitted_bytes(50);
        coordinator.updateAuditStatistics(first);
        TReportAuditStatisticsParams later = report(1, 2, 130);
        later.setAudit_statistics(new TAuditStatistics());
        coordinator.updateAuditStatistics(later);
        coordinator.updateAuditStatistics(later);
        PQueryStatistics statistics = coordinator.getAuditStatistics();
        Assertions.assertEquals(130L, statistics.cpuCostNs);
        Assertions.assertEquals(10L, statistics.scanRows);
        Assertions.assertEquals(20L, statistics.scanBytes);
        Assertions.assertEquals(30L, statistics.memCostBytes);
        Assertions.assertEquals(40L, statistics.spillBytes);
        Assertions.assertEquals(50L, statistics.transmittedBytes);
    }

    @Test
    public void testOtherStatisticsKeepTheirAggregation() {
        TReportAuditStatisticsParams report = report(1, 1, 100);
        report.audit_statistics.setScan_rows(10);
        report.audit_statistics.setScan_bytes(20);
        report.audit_statistics.setMem_cost_bytes(30);
        report.audit_statistics.setSpill_bytes(40);
        report.audit_statistics.setTransmitted_bytes(50);
        coordinator.updateAuditStatistics(report);
        coordinator.updateAuditStatistics(report);
        PQueryStatistics statistics = coordinator.getAuditStatistics();
        Assertions.assertEquals(100L, statistics.cpuCostNs);
        Assertions.assertEquals(20L, statistics.scanRows);
        Assertions.assertEquals(40L, statistics.scanBytes);
        Assertions.assertEquals(30L, statistics.memCostBytes);
        Assertions.assertEquals(80L, statistics.spillBytes);
        Assertions.assertEquals(100L, statistics.transmittedBytes);
    }

    private TReportAuditStatisticsParams report(long backendId, long instanceId, long cpuCost) {
        TReportAuditStatisticsParams report = new TReportAuditStatisticsParams();
        report.setFragment_instance_id(new TUniqueId(0, instanceId));
        report.setBackend_id(backendId);
        report.setCumulative_cpu_cost_ns(cpuCost);
        report.setAudit_statistics(new TAuditStatistics());
        report.audit_statistics.setCpu_cost_ns(1);
        return report;
    }
}
