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

package com.starrocks.qe.scheduler;

import com.starrocks.common.util.Counter;
import com.starrocks.common.util.ProfileKeyDictionary;
import com.starrocks.common.util.RuntimeProfile;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.datacache.LoadDataCacheMetrics;
import com.starrocks.load.loadv2.LoadJob;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.scheduler.dag.FragmentInstanceExecState;
import com.starrocks.qe.scheduler.dag.JobSpec;
import com.starrocks.task.LoadEtlTask;
import com.starrocks.thrift.FrontendServiceVersion;
import com.starrocks.thrift.TCounterAggregateType;
import com.starrocks.thrift.TKafkaScanRangeReport;
import com.starrocks.thrift.TLoadDataCacheMetrics;
import com.starrocks.thrift.TNetworkAddress;
import com.starrocks.thrift.TReportExecStatusParams;
import com.starrocks.thrift.TRuntimeProfileTree;
import com.starrocks.thrift.TSinkCommitInfo;
import com.starrocks.thrift.TTabletCommitInfo;
import com.starrocks.thrift.TTabletFailInfo;
import com.starrocks.thrift.TUnit;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Expectations;
import mockit.Mocked;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class QueryRuntimeProfileTest {

    private ConnectContext connectContext;

    @Mocked
    private JobSpec jobSpec;

    @BeforeEach
    public void setup() {
        connectContext = UtFrameUtils.createDefaultCtx();
        connectContext.setQueryId(UUIDUtil.genUUID());
        connectContext.setExecutionId(UUIDUtil.toTUniqueId(connectContext.getQueryId()));

        new Expectations() {
            {
                jobSpec.getQueryId();
                result = connectContext.getExecutionId();
                minTimes = 0;

                jobSpec.isEnablePipeline();
                result = true;
                minTimes = 0;
            }
        };
    }

    @Test
    public void testStatusOnlyReportHasNoLoadUpdates() {
        QueryRuntimeProfile profile = new QueryRuntimeProfile(connectContext, jobSpec, false);
        Assertions.assertTrue(profile.buildLoadInformationUpdates(null, new TReportExecStatusParams()).isEmpty());
    }

    @Test
    public void testLoadInformationUpdatesAreDeferred() {
        QueryRuntimeProfile profile = new QueryRuntimeProfile(connectContext, jobSpec, false);
        FragmentInstanceExecState execState = mock(FragmentInstanceExecState.class);
        when(execState.getAddress()).thenReturn(new TNetworkAddress("backend", 9060));
        TTabletCommitInfo commitInfo = new TTabletCommitInfo();
        TTabletFailInfo failInfo = new TTabletFailInfo();
        TSinkCommitInfo sinkCommitInfo = new TSinkCommitInfo();
        Map<String, String> counters = Map.of(LoadEtlTask.DPP_NORMAL_ALL, "7", LoadEtlTask.DPP_ABNORMAL_ALL, "2",
                LoadJob.UNSELECTED_ROWS, "1", LoadJob.LOADED_BYTES, "100");
        TReportExecStatusParams params = new TReportExecStatusParams()
                .setDelta_urls(Collections.singletonList("delta"))
                .setLoad_counters(counters)
                .setTracking_url("tracking")
                .setExport_files(Collections.singletonList("export"))
                .setCommitInfos(Collections.singletonList(commitInfo))
                .setFailInfos(Collections.singletonList(failInfo))
                .setRejected_record_path("rejected")
                .setSink_commit_infos(Collections.singletonList(sinkCommitInfo))
                .setBackend_id(10)
                .setLoad_datacache_metrics(new TLoadDataCacheMetrics().setRead_bytes(100).setWrite_bytes(200).setCount(1));

        List<Runnable> updates = profile.buildLoadInformationUpdates(execState, params);
        Assertions.assertTrue(profile.getDeltaUrls().isEmpty());
        Assertions.assertTrue(profile.getLoadCounters().isEmpty());
        Assertions.assertEquals("", profile.getTrackingUrl());
        Assertions.assertTrue(profile.getExportFiles().isEmpty());
        Assertions.assertTrue(profile.getCommitInfos().isEmpty());
        Assertions.assertTrue(profile.getFailInfos().isEmpty());
        Assertions.assertTrue(profile.getRejectedRecordPaths().isEmpty());
        Assertions.assertTrue(profile.getSinkCommitInfos().isEmpty());
        Assertions.assertTrue(profile.getDataCacheSelectMetrics().getBeMetrics().isEmpty());

        updates.forEach(Runnable::run);
        Assertions.assertEquals(Collections.singletonList("delta"), profile.getDeltaUrls());
        Assertions.assertEquals(counters, profile.getLoadCounters());
        Assertions.assertEquals("tracking", profile.getTrackingUrl());
        Assertions.assertEquals(Collections.singletonList("export"), profile.getExportFiles());
        Assertions.assertEquals(Collections.singletonList(commitInfo), profile.getCommitInfos());
        Assertions.assertEquals(Collections.singletonList(failInfo), profile.getFailInfos());
        Assertions.assertEquals(Collections.singletonList("backend:rejected"), profile.getRejectedRecordPaths());
        Assertions.assertEquals(Collections.singletonList(sinkCommitInfo), profile.getSinkCommitInfos());
        LoadDataCacheMetrics cacheMetrics = profile.getDataCacheSelectMetrics().getBeMetrics().get(10L);
        Assertions.assertEquals(100, cacheMetrics.getReadBytes().getBytes());
        Assertions.assertEquals(200, cacheMetrics.getWriteBytes().getBytes());
        Assertions.assertEquals(1, cacheMetrics.getCount());
    }

    @Test
    public void testReceivedBytesAggregateOnlyWhenReported() {
        QueryRuntimeProfile profile = new QueryRuntimeProfile(connectContext, jobSpec, false);
        // An instance that reads no stream load pipe, or runs on an older backend, does not report them.
        profile.buildLoadInformationUpdates(null, new TReportExecStatusParams()
                .setLoad_counters(Map.of(LoadEtlTask.DPP_NORMAL_ALL, "7", LoadJob.LOADED_BYTES, "100")))
                .forEach(Runnable::run);
        Assertions.assertFalse(profile.getLoadCounters().containsKey(LoadJob.RECEIVED_BYTES));

        for (int i = 0; i < 2; i++) {
            profile.buildLoadInformationUpdates(null, new TReportExecStatusParams()
                    .setLoad_counters(Map.of(LoadEtlTask.DPP_NORMAL_ALL, "0", LoadJob.RECEIVED_BYTES, "64")))
                    .forEach(Runnable::run);
        }
        Assertions.assertEquals("128", profile.getLoadCounters().get(LoadJob.RECEIVED_BYTES));
        Assertions.assertEquals("7", profile.getLoadCounters().get(LoadEtlTask.DPP_NORMAL_ALL));
    }

    @Test
    public void testLoadCountersAndCacheMetricsAggregateAcrossReports() {
        QueryRuntimeProfile profile = new QueryRuntimeProfile(connectContext, jobSpec, false);
        TReportExecStatusParams params = new TReportExecStatusParams()
                .setBackend_id(10)
                .setLoad_counters(Map.of(LoadEtlTask.DPP_NORMAL_ALL, "7", LoadEtlTask.DPP_ABNORMAL_ALL, "2",
                        LoadJob.UNSELECTED_ROWS, "1", LoadJob.LOADED_BYTES, "100"))
                .setLoad_datacache_metrics(new TLoadDataCacheMetrics().setRead_bytes(100).setWrite_bytes(200).setCount(1));
        for (int i = 0; i < 2; i++) {
            profile.buildLoadInformationUpdates(null, params).forEach(Runnable::run);
        }
        Assertions.assertEquals("14", profile.getLoadCounters().get(LoadEtlTask.DPP_NORMAL_ALL));
        Assertions.assertEquals("4", profile.getLoadCounters().get(LoadEtlTask.DPP_ABNORMAL_ALL));
        Assertions.assertEquals("2", profile.getLoadCounters().get(LoadJob.UNSELECTED_ROWS));
        Assertions.assertEquals("200", profile.getLoadCounters().get(LoadJob.LOADED_BYTES));
        LoadDataCacheMetrics cacheMetrics = profile.getDataCacheSelectMetrics().getBeMetrics().get(10L);
        Assertions.assertEquals(200, cacheMetrics.getReadBytes().getBytes());
        Assertions.assertEquals(400, cacheMetrics.getWriteBytes().getBytes());
        Assertions.assertEquals(2, cacheMetrics.getCount());
    }

    @Test
    public void testMergeLoadChannelProfile() {
        new Expectations() {
            {
                jobSpec.hasOlapTableSink();
                result = true;
                minTimes = 0;
            }
        };

        QueryRuntimeProfile profile = new QueryRuntimeProfile(connectContext, jobSpec, false);
        profile.initFragmentProfiles(1);
        TReportExecStatusParams reportExecStatusParams = buildReportStatus(1L);
        profile.updateLoadChannelProfile(reportExecStatusParams);
        Optional<RuntimeProfile> optional = profile.mergeLoadChannelProfile();
        Assertions.assertTrue(optional.isPresent());
        verifyMergedLoadChannelProfile(optional.get());
    }

    @Test
    public void testBuildNonPipelineQueryProfile() {
        new Expectations() {
            {
                jobSpec.hasOlapTableSink();
                result = true;
                minTimes = 0;
                jobSpec.isEnablePipeline();
                result = false;
                minTimes = 0;
            }
        };

        QueryRuntimeProfile profile = new QueryRuntimeProfile(connectContext, jobSpec, false);
        profile.initFragmentProfiles(1);
        TReportExecStatusParams reportExecStatusParams = buildReportStatus(1L);
        profile.updateLoadChannelProfile(reportExecStatusParams);
        RuntimeProfile runtimeProfile = profile.buildQueryProfile(true);
        Assertions.assertNotNull(runtimeProfile);
        Assertions.assertEquals(2, runtimeProfile.getChildMap().size());
        Assertions.assertSame(profile.getFragmentProfiles().get(0), runtimeProfile.getChild("Fragment 0"));
        RuntimeProfile loadChannelProfile = runtimeProfile.getChild("LoadChannel");
        Assertions.assertNotNull(loadChannelProfile);
        verifyMergedLoadChannelProfile(loadChannelProfile);
    }

    @Test
    public void testMultipleUpdateLoadChannelProfile() {
        new Expectations() {
            {
                jobSpec.hasOlapTableSink();
                result = true;
                minTimes = 0;
            }
        };

        QueryRuntimeProfile profile = new QueryRuntimeProfile(connectContext, jobSpec, false);
        profile.initFragmentProfiles(1);

        // Generate and update with multiple reportStatus
        for (long i = 1; i <= 3; i++) {
            TReportExecStatusParams reportExecStatusParams = buildReportStatus(i);
            profile.updateLoadChannelProfile(reportExecStatusParams);

            Optional<RuntimeProfile> optional = profile.mergeLoadChannelProfile();
            Assertions.assertTrue(optional.isPresent());
            RuntimeProfile mergedProfile = optional.get();

            // Verify the correctness of the final profile
            Assertions.assertEquals("LoadChannel", mergedProfile.getName());
            Assertions.assertEquals("288fb1df-f955-472f-a377-cb1e10e4d993", mergedProfile.getInfoString("LoadId"));
            Assertions.assertEquals("40", mergedProfile.getInfoString("TxnId"));
            Assertions.assertEquals("127.0.0.1,127.0.0.2", mergedProfile.getInfoString("BackendAddresses"));
            Assertions.assertEquals(2, mergedProfile.getCounter("ChannelNum").getValue());
            Assertions.assertEquals(537395200 * i, mergedProfile.getCounter("PeakMemoryUsage").getValue());
            Assertions.assertEquals(1073741824 * i, mergedProfile.getCounter("__MAX_OF_PeakMemoryUsage").getValue());
            Assertions.assertEquals(1048576 * i, mergedProfile.getCounter("__MIN_OF_PeakMemoryUsage").getValue());
            Assertions.assertEquals(2, mergedProfile.getChildMap().size());

            RuntimeProfile indexProfile1 = mergedProfile.getChild("Index (id=10176)");
            Assertions.assertEquals(162 * i, indexProfile1.getCounter("AddChunkCount").getValue());
            Assertions.assertEquals(82 * i, indexProfile1.getCounter("__MAX_OF_AddChunkCount").getValue());
            Assertions.assertEquals(80 * i, indexProfile1.getCounter("__MIN_OF_AddChunkCount").getValue());
            Assertions.assertEquals(15000000000L * i, indexProfile1.getCounter("AddChunkTime").getValue());
            Assertions.assertEquals(20000000000L * i, indexProfile1.getCounter("__MAX_OF_AddChunkTime").getValue());
            Assertions.assertEquals(10000000000L * i, indexProfile1.getCounter("__MIN_OF_AddChunkTime").getValue());

            RuntimeProfile indexProfile2 = mergedProfile.getChild("Index (id=10298)");
            Assertions.assertEquals(162 * i, indexProfile2.getCounter("AddChunkCount").getValue());
            Assertions.assertEquals(82 * i, indexProfile2.getCounter("__MAX_OF_AddChunkCount").getValue());
            Assertions.assertEquals(80 * i, indexProfile2.getCounter("__MIN_OF_AddChunkCount").getValue());
            Assertions.assertEquals(1500000000L * i, indexProfile2.getCounter("AddChunkTime").getValue());
            Assertions.assertEquals(2000000000L * i, indexProfile2.getCounter("__MAX_OF_AddChunkTime").getValue());
            Assertions.assertEquals(1000000000L * i, indexProfile2.getCounter("__MIN_OF_AddChunkTime").getValue());
        }

    }

    private void verifyMergedLoadChannelProfile(RuntimeProfile mergedProfile) {
        Assertions.assertEquals("LoadChannel", mergedProfile.getName());
        Assertions.assertEquals("288fb1df-f955-472f-a377-cb1e10e4d993", mergedProfile.getInfoString("LoadId"));
        Assertions.assertEquals("40", mergedProfile.getInfoString("TxnId"));
        Assertions.assertEquals("127.0.0.1,127.0.0.2", mergedProfile.getInfoString("BackendAddresses"));
        Assertions.assertEquals(2, mergedProfile.getCounter("ChannelNum").getValue());
        Assertions.assertEquals(537395200, mergedProfile.getCounter("PeakMemoryUsage").getValue());
        Assertions.assertEquals(1073741824, mergedProfile.getCounter("__MAX_OF_PeakMemoryUsage").getValue());
        Assertions.assertEquals(1048576, mergedProfile.getCounter("__MIN_OF_PeakMemoryUsage").getValue());
        Assertions.assertEquals(2, mergedProfile.getChildMap().size());

        RuntimeProfile indexProfile1 = mergedProfile.getChild("Index (id=10176)");
        Assertions.assertEquals(162, indexProfile1.getCounter("AddChunkCount").getValue());
        Assertions.assertEquals(82, indexProfile1.getCounter("__MAX_OF_AddChunkCount").getValue());
        Assertions.assertEquals(80, indexProfile1.getCounter("__MIN_OF_AddChunkCount").getValue());
        Assertions.assertEquals(15000000000L, indexProfile1.getCounter("AddChunkTime").getValue());
        Assertions.assertEquals(20000000000L, indexProfile1.getCounter("__MAX_OF_AddChunkTime").getValue());
        Assertions.assertEquals(10000000000L, indexProfile1.getCounter("__MIN_OF_AddChunkTime").getValue());

        RuntimeProfile indexProfile2 = mergedProfile.getChild("Index (id=10298)");
        Assertions.assertEquals(162, indexProfile2.getCounter("AddChunkCount").getValue());
        Assertions.assertEquals(82, indexProfile2.getCounter("__MAX_OF_AddChunkCount").getValue());
        Assertions.assertEquals(80, indexProfile2.getCounter("__MIN_OF_AddChunkCount").getValue());
        Assertions.assertEquals(1500000000L, indexProfile2.getCounter("AddChunkTime").getValue());
        Assertions.assertEquals(2000000000L, indexProfile2.getCounter("__MAX_OF_AddChunkTime").getValue());
        Assertions.assertEquals(1000000000L, indexProfile2.getCounter("__MIN_OF_AddChunkTime").getValue());
    }

    @Test
    public void testPerTableScanStats() {
        QueryRuntimeProfile profile = new QueryRuntimeProfile(connectContext, jobSpec, false);
        profile.initFragmentProfiles(1);
        RuntimeProfile fragmentProfile = profile.getFragmentProfiles().get(0);

        // Two instances scanning the same table on two different hosts, plus a second
        // table touched only on host1, to exercise per-table and per-host aggregation.
        fragmentProfile.addChild(buildInstanceProfile("inst-1", "10.0.0.1:9060",
                new ScanLeaf("db1", "t_orders", 100, 1024, 200),
                new ScanLeaf("db1", "t_lineitem", 50, 512, 75)));
        fragmentProfile.addChild(buildInstanceProfile("inst-2", "10.0.0.2:9060",
                new ScanLeaf("db1", "t_orders", 300, 4096, 600)));

        Optional<RuntimeProfile> result = profile.buildScanStatsByTableAndHost();
        Assertions.assertTrue(result.isPresent(), "PerTableScanStats should be produced");
        RuntimeProfile perTable = result.get();
        Assertions.assertEquals("PerTableScanStats", perTable.getName());
        Assertions.assertEquals("2", perTable.getInfoString("TableNum"));
        Assertions.assertEquals(450, perTable.getCounter("ScanRows").getValue());
        Assertions.assertEquals(5632, perTable.getCounter("ScanBytes").getValue());
        Assertions.assertEquals(875, perTable.getCounter("RawScanRows").getValue());

        RuntimeProfile orders = perTable.getChild("Table: db1.t_orders");
        Assertions.assertNotNull(orders);
        Assertions.assertEquals("2", orders.getInfoString("HostNum"));
        Assertions.assertEquals(400, orders.getCounter("ScanRows").getValue());
        Assertions.assertEquals(5120, orders.getCounter("ScanBytes").getValue());
        Assertions.assertEquals(800, orders.getCounter("RawScanRows").getValue());

        RuntimeProfile ordersHost1 = orders.getChild("Host: 10.0.0.1:9060");
        Assertions.assertNotNull(ordersHost1);
        Assertions.assertEquals(100, ordersHost1.getCounter("ScanRows").getValue());
        Assertions.assertEquals(1024, ordersHost1.getCounter("ScanBytes").getValue());
        Assertions.assertEquals(200, ordersHost1.getCounter("RawScanRows").getValue());

        RuntimeProfile ordersHost2 = orders.getChild("Host: 10.0.0.2:9060");
        Assertions.assertNotNull(ordersHost2);
        Assertions.assertEquals(300, ordersHost2.getCounter("ScanRows").getValue());
        Assertions.assertEquals(4096, ordersHost2.getCounter("ScanBytes").getValue());

        RuntimeProfile lineitem = perTable.getChild("Table: db1.t_lineitem");
        Assertions.assertNotNull(lineitem);
        Assertions.assertEquals("1", lineitem.getInfoString("HostNum"));
        Assertions.assertEquals(50, lineitem.getCounter("ScanRows").getValue());
        Assertions.assertEquals(512, lineitem.getCounter("ScanBytes").getValue());
    }

    @Test
    public void testPerTableScanStatsKeepsSameNamedTablesSeparate() {
        QueryRuntimeProfile profile = new QueryRuntimeProfile(connectContext, jobSpec, false);
        profile.initFragmentProfiles(1);
        RuntimeProfile fragmentProfile = profile.getFragmentProfiles().get(0);

        // Same table name in two databases must NOT be aggregated together.
        fragmentProfile.addChild(buildInstanceProfile("inst-1", "10.0.0.1:9060",
                new ScanLeaf("db1", "orders", 100, 1024, 200),
                new ScanLeaf("db2", "orders", 700, 8192, 900)));

        Optional<RuntimeProfile> result = profile.buildScanStatsByTableAndHost();
        Assertions.assertTrue(result.isPresent());
        RuntimeProfile perTable = result.get();
        Assertions.assertEquals("2", perTable.getInfoString("TableNum"));

        RuntimeProfile db1Orders = perTable.getChild("Table: db1.orders");
        Assertions.assertNotNull(db1Orders, "db1.orders must stay separate from db2.orders");
        Assertions.assertEquals(100, db1Orders.getCounter("ScanRows").getValue());
        Assertions.assertEquals(1024, db1Orders.getCounter("ScanBytes").getValue());

        RuntimeProfile db2Orders = perTable.getChild("Table: db2.orders");
        Assertions.assertNotNull(db2Orders, "db2.orders must stay separate from db1.orders");
        Assertions.assertEquals(700, db2Orders.getCounter("ScanRows").getValue());
        Assertions.assertEquals(8192, db2Orders.getCounter("ScanBytes").getValue());
    }

    @Test
    public void testPerTableScanStatsFallsBackWhenDatabaseMissing() {
        QueryRuntimeProfile profile = new QueryRuntimeProfile(connectContext, jobSpec, false);
        profile.initFragmentProfiles(1);
        // Older BE without the Database InfoString — fall back to the bare table name.
        profile.getFragmentProfiles().get(0).addChild(buildInstanceProfile("inst-1", "10.0.0.1:9060",
                new ScanLeaf(null, "orders", 42, 256, 50)));

        Optional<RuntimeProfile> result = profile.buildScanStatsByTableAndHost();
        Assertions.assertTrue(result.isPresent());
        Assertions.assertNotNull(result.get().getChild("Table: orders"));
    }

    @Test
    public void testPerTableScanStatsAbsentWhenNoScans() {
        QueryRuntimeProfile profile = new QueryRuntimeProfile(connectContext, jobSpec, false);
        profile.initFragmentProfiles(1);
        // Instance with a non-scan operator (UniqueMetrics without "Table" info string) should
        // not produce a PerTableScanStats child.
        RuntimeProfile instance = buildInstanceProfile("inst-1", "10.0.0.1:9060");
        RuntimeProfile pipeline = new RuntimeProfile("Pipeline (driver_id=0)");
        RuntimeProfile op = new RuntimeProfile("AGG_OPERATOR (plan_node_id=5)");
        op.addChild(new RuntimeProfile("CommonMetrics"));
        op.addChild(new RuntimeProfile("UniqueMetrics"));
        pipeline.addChild(op);
        instance.addChild(pipeline);
        profile.getFragmentProfiles().get(0).addChild(instance);

        Assertions.assertFalse(profile.buildScanStatsByTableAndHost().isPresent());
    }

    @Test
    public void testQueryLevelCountersMergedPerBackend() {
        // Every instance carries its BE's query-level cumulative value at report time,
        // so the query total is the max per BE summed over BEs, not the sum over instances.
        QueryRuntimeProfile profile = new QueryRuntimeProfile(connectContext, jobSpec, false);
        profile.initFragmentProfiles(2);
        RuntimeProfile fragment0 = profile.getFragmentProfiles().get(0);
        RuntimeProfile fragment1 = profile.getFragmentProfiles().get(1);
        fragment0.addChild(withQueryCounters(buildInstanceProfile("inst-1", "10.0.0.1:9060"), 10, 100, 1000));
        fragment0.addChild(withQueryCounters(buildInstanceProfile("inst-2", "10.0.0.1:9060"), 30, 300, 3000));
        fragment0.addChild(withQueryCounters(buildInstanceProfile("inst-3", "10.0.0.2:9060"), 5, 50, 500));
        fragment1.addChild(withQueryCounters(buildInstanceProfile("inst-4", "10.0.0.1:9060"), 20, 200, 2000));

        RuntimeProfile queryProfile = profile.buildQueryProfile(true);
        Assertions.assertEquals(35, queryProfile.getCounter(ProfileKeyDictionary.QUERY_CUMULATIVE_CPU_TIME).getValue());
        Assertions.assertEquals(350, queryProfile.getCounter(ProfileKeyDictionary.QUERY_SPILL_BYTES).getValue());
        Assertions.assertEquals(3000,
                queryProfile.getCounter(ProfileKeyDictionary.QUERY_PEAK_MEMORY_USAGE_PER_NODE).getValue());
        Assertions.assertEquals(3500, queryProfile.getCounter(ProfileKeyDictionary.QUERY_SUM_MEMORY_USAGE).getValue());
        Assertions.assertEquals(300, queryProfile.getCounter(ProfileKeyDictionary.QUERY_EXECUTION_WALL_TIME).getValue());

        RuntimeProfile repeated = profile.buildQueryProfile(true);
        Assertions.assertEquals(35, repeated.getCounter(ProfileKeyDictionary.QUERY_CUMULATIVE_CPU_TIME).getValue());
        Assertions.assertEquals(350, repeated.getCounter(ProfileKeyDictionary.QUERY_SPILL_BYTES).getValue());
        Assertions.assertEquals(3500, repeated.getCounter(ProfileKeyDictionary.QUERY_SUM_MEMORY_USAGE).getValue());
        Assertions.assertEquals(3000, repeated.getCounter(ProfileKeyDictionary.QUERY_PEAK_MEMORY_USAGE_PER_NODE).getValue());
        Assertions.assertEquals(300, repeated.getCounter(ProfileKeyDictionary.QUERY_EXECUTION_WALL_TIME).getValue());

        RuntimeProfile continuing = fragment1.getChildList().get(0).first;
        withQueryCounters(continuing, 40, 400, 4000);
        RuntimeProfile updated = profile.buildQueryProfile(true);
        Assertions.assertEquals(45, updated.getCounter(ProfileKeyDictionary.QUERY_CUMULATIVE_CPU_TIME).getValue());
        Assertions.assertEquals(450, updated.getCounter(ProfileKeyDictionary.QUERY_SPILL_BYTES).getValue());
        Assertions.assertEquals(4500, updated.getCounter(ProfileKeyDictionary.QUERY_SUM_MEMORY_USAGE).getValue());
        Assertions.assertEquals(400, updated.getCounter(ProfileKeyDictionary.QUERY_EXECUTION_WALL_TIME).getValue());
        Assertions.assertNotNull(continuing.getCounter(ProfileKeyDictionary.QUERY_CUMULATIVE_CPU_TIME));
        Assertions.assertNull(updated.getChild("Fragment 1").getCounter(ProfileKeyDictionary.QUERY_CUMULATIVE_CPU_TIME));
    }

    @Test
    public void testRunningProfileKeepsReportsOfFinishedInstances() {
        QueryRuntimeProfile profile = new QueryRuntimeProfile(connectContext, jobSpec, false);
        profile.initFragmentProfiles(1);
        RuntimeProfile finished = withQueryCounters(buildInstanceProfile("inst-1", "10.0.0.1:9060"), 30, 300, 3000);
        finished.addCounter(ProfileKeyDictionary.QUERY_EXECUTION_WALL_TIME, TUnit.TIME_NS, null).setValue(70);
        RuntimeProfile running = withQueryCounters(buildInstanceProfile("inst-2", "10.0.0.2:9060"), 5, 50, 500);
        profile.getFragmentProfiles().get(0).addChild(finished);
        profile.getFragmentProfiles().get(0).addChild(running);

        // Built while the query runs. Afterwards only the instance that is still running reports again.
        profile.buildQueryProfile(true);
        withQueryCounters(running, 10, 100, 1000);

        RuntimeProfile queryProfile = profile.buildQueryProfile(true);
        Assertions.assertEquals(40, queryProfile.getCounter(ProfileKeyDictionary.QUERY_CUMULATIVE_CPU_TIME).getValue());
        Assertions.assertEquals(400, queryProfile.getCounter(ProfileKeyDictionary.QUERY_SPILL_BYTES).getValue());
        Assertions.assertEquals(3000,
                queryProfile.getCounter(ProfileKeyDictionary.QUERY_PEAK_MEMORY_USAGE_PER_NODE).getValue());
        Assertions.assertEquals(4000, queryProfile.getCounter(ProfileKeyDictionary.QUERY_SUM_MEMORY_USAGE).getValue());
        Assertions.assertEquals(70, queryProfile.getCounter(ProfileKeyDictionary.QUERY_EXECUTION_WALL_TIME).getValue());

        // The fragment does not repeat them, nor their min and max.
        Assertions.assertEquals(Set.of(ProfileKeyDictionary.BACKEND_NUM, ProfileKeyDictionary.INSTANCE_NUM, "TotalTime"),
                queryProfile.getChildList().get(0).first.getCounterMap().keySet());
    }

    @Test
    public void testBuildQueryProfileSkipsMissingOperatorTotalTime() {
        QueryRuntimeProfile profile = new QueryRuntimeProfile(connectContext, jobSpec, false);
        profile.initFragmentProfiles(1);
        RuntimeProfile instance = withQueryCounters(buildInstanceProfile("inst-1", "10.0.0.1:9060"), 10, 100, 1000);
        RuntimeProfile pipeline = instance.getChild("Pipeline (driver_id=0)");

        RuntimeProfile preparedOp = new RuntimeProfile("OLAP_SCAN_OPERATOR (plan_node_id=0)");
        RuntimeProfile preparedCommon = new RuntimeProfile("CommonMetrics");
        preparedCommon.addCounter(ProfileKeyDictionary.OPERATOR_TOTAL_TIME, TUnit.TIME_NS, null).setValue(1234L);
        preparedOp.addChild(preparedCommon);
        preparedOp.addChild(new RuntimeProfile("UniqueMetrics"));
        pipeline.addChild(preparedOp);

        RuntimeProfile unpreparedOp = new RuntimeProfile("HASH_JOIN_PROBE (plan_node_id=1)");
        unpreparedOp.addChild(new RuntimeProfile("CommonMetrics"));
        unpreparedOp.addChild(new RuntimeProfile("UniqueMetrics"));
        pipeline.addChild(unpreparedOp);

        profile.getFragmentProfiles().get(0).addChild(instance);

        RuntimeProfile queryProfile = profile.buildQueryProfile(true);
        Assertions.assertEquals(1234L,
                queryProfile.getCounter(ProfileKeyDictionary.QUERY_CUMULATIVE_OPERATOR_TIME).getValue());
        RuntimeProfile mergedFragment = queryProfile.getChildList().get(0).first;
        RuntimeProfile mergedPipeline = mergedFragment.getChild("Pipeline (driver_id=0)");
        Assertions.assertNotNull(mergedPipeline);
        Assertions.assertNotNull(mergedPipeline.getChild("HASH_JOIN_PROBE (plan_node_id=1)"));
    }

    private static RuntimeProfile withQueryCounters(RuntimeProfile instance, long cpuTime, long spillBytes,
                                                    long peakMemory) {
        instance.addCounter(ProfileKeyDictionary.QUERY_CUMULATIVE_CPU_TIME, TUnit.TIME_NS, null).setValue(cpuTime);
        instance.addCounter(ProfileKeyDictionary.QUERY_SPILL_BYTES, TUnit.BYTES, null).setValue(spillBytes);
        instance.addCounter("QueryPeakMemoryUsage", TUnit.BYTES, null).setValue(peakMemory);
        instance.addCounter(ProfileKeyDictionary.QUERY_EXECUTION_WALL_TIME, TUnit.TIME_NS, null).setValue(cpuTime * 10);
        return instance;
    }

    private static final class ScanLeaf {
        final String database;
        final String table;
        final long rowsRead;
        final long bytesRead;
        final long rawRowsRead;

        ScanLeaf(String database, String table, long rowsRead, long bytesRead, long rawRowsRead) {
            this.database = database;
            this.table = table;
            this.rowsRead = rowsRead;
            this.bytesRead = bytesRead;
            this.rawRowsRead = rawRowsRead;
        }
    }

    private RuntimeProfile buildInstanceProfile(String instanceId, String address, ScanLeaf... scans) {
        RuntimeProfile instance = new RuntimeProfile("Instance " + instanceId + " (host=" + address + ")");
        instance.addInfoString("Address", address);
        instance.addInfoString("InstanceId", instanceId);
        RuntimeProfile pipeline = new RuntimeProfile("Pipeline (driver_id=0)");
        instance.addChild(pipeline);
        int planNodeId = 0;
        for (ScanLeaf scan : scans) {
            RuntimeProfile op = new RuntimeProfile("OLAP_SCAN_OPERATOR (plan_node_id=" + planNodeId++ + ")");
            op.addChild(new RuntimeProfile("CommonMetrics"));
            RuntimeProfile unique = new RuntimeProfile("UniqueMetrics");
            unique.addInfoString("Table", scan.table);
            if (scan.database != null) {
                unique.addInfoString("Database", scan.database);
            }
            unique.addCounter("RowsRead", TUnit.UNIT, null).setValue(scan.rowsRead);
            unique.addCounter("BytesRead", TUnit.BYTES, null).setValue(scan.bytesRead);
            unique.addCounter("RawRowsRead", TUnit.UNIT, null).setValue(scan.rawRowsRead);
            op.addChild(unique);
            pipeline.addChild(op);
        }
        return instance;
    }

    private TReportExecStatusParams buildReportStatus(long valueBase) {
        RuntimeProfile profile = new RuntimeProfile("LoadChannel");
        profile.addInfoString("LoadId", "288fb1df-f955-472f-a377-cb1e10e4d993");
        profile.addInfoString("TxnId", "40");

        RuntimeProfile channelProfile1 = new RuntimeProfile("Channel (host=127.0.0.1)");
        profile.addChild(channelProfile1);
        Counter peakMemoryCounter1 = channelProfile1.addCounter("PeakMemoryUsage", TUnit.BYTES,
                Counter.createStrategy(TCounterAggregateType.AVG));
        peakMemoryCounter1.setValue(1024 * 1024 * 1024 * valueBase);

        RuntimeProfile indexProfile1 = new RuntimeProfile("Index (id=10176)");
        channelProfile1.addChild(indexProfile1);
        Counter addChunkCounter1 = indexProfile1.addCounter("AddChunkCount", TUnit.UNIT,
                Counter.createStrategy(TUnit.UNIT));
        addChunkCounter1.setValue(82 * valueBase);
        Counter addChunkTime1 = indexProfile1.addCounter("AddChunkTime", TUnit.TIME_NS,
                Counter.createStrategy(TCounterAggregateType.AVG));
        addChunkTime1.setValue(20000000000L * valueBase);

        RuntimeProfile indexProfile2 = new RuntimeProfile("Index (id=10298)");
        channelProfile1.addChild(indexProfile2);
        Counter addChunkCounter2 = indexProfile2.addCounter("AddChunkCount", TUnit.UNIT,
                Counter.createStrategy(TUnit.UNIT));
        addChunkCounter2.setValue(82 * valueBase);
        Counter addChunkTime2 = indexProfile2.addCounter("AddChunkTime", TUnit.TIME_NS,
                Counter.createStrategy(TCounterAggregateType.AVG));
        addChunkTime2.setValue(1000000000L * valueBase);

        RuntimeProfile channelProfile2 = new RuntimeProfile("Channel (host=127.0.0.2)");
        profile.addChild(channelProfile2);
        Counter peakMemoryCounter2 = channelProfile2.addCounter("PeakMemoryUsage", TUnit.BYTES,
                Counter.createStrategy(TCounterAggregateType.AVG));
        peakMemoryCounter2.setValue(1024 * 1024 * valueBase);

        RuntimeProfile indexProfile3 = new RuntimeProfile("Index (id=10176)");
        channelProfile2.addChild(indexProfile3);
        Counter addChunkCounter3 = indexProfile3.addCounter("AddChunkCount", TUnit.UNIT,
                Counter.createStrategy(TUnit.UNIT));
        addChunkCounter3.setValue(80 * valueBase);
        Counter addChunkTime3 = indexProfile3.addCounter("AddChunkTime", TUnit.TIME_NS,
                Counter.createStrategy(TCounterAggregateType.AVG));
        addChunkTime3.setValue(10000000000L * valueBase);

        RuntimeProfile indexProfile4 = new RuntimeProfile("Index (id=10298)");
        channelProfile2.addChild(indexProfile4);
        Counter addChunkCounter4 = indexProfile4.addCounter("AddChunkCount", TUnit.UNIT,
                Counter.createStrategy(TUnit.UNIT));
        addChunkCounter4.setValue(80 * valueBase);
        Counter addChunkTime4 = indexProfile4.addCounter("AddChunkTime", TUnit.TIME_NS,
                Counter.createStrategy(TCounterAggregateType.AVG));
        addChunkTime4.setValue(2000000000L * valueBase);

        TReportExecStatusParams params = new TReportExecStatusParams(FrontendServiceVersion.V1);
        TRuntimeProfileTree profileTree = profile.toThrift();
        params.setLoad_channel_profile(profileTree);

        return params;
    }

    // The Kafka scan range reports of the instances of a routine load round merge into one: the offsets of their
    // partitions, the rows and bytes they received, and whether every instance that told reached the end.
    @Test
    public void testMergeKafkaScanRangeReports() {
        QueryRuntimeProfile profile = new QueryRuntimeProfile(connectContext, jobSpec, false);
        Assertions.assertNull(profile.getKafkaScanRangeReport());

        applyLoadInformation(profile, kafkaScanRangeReport(Map.of(0, 9L), 10, 100, true));
        applyLoadInformation(profile, kafkaScanRangeReport(Map.of(1, 19L, 2, 4L), 20, 200, false));
        applyLoadInformation(profile, kafkaScanRangeReport(Map.of(3, 0L), 1, 10, null));
        TKafkaScanRangeReport merged = profile.getKafkaScanRangeReport();
        Assertions.assertEquals(Map.of(0, 9L, 1, 19L, 2, 4L, 3, 0L), merged.getPartition_cmt_offset());
        Assertions.assertEquals(31, merged.getReceived_rows());
        Assertions.assertEquals(310, merged.getReceived_bytes());
        Assertions.assertFalse(merged.isReached_end());

        QueryRuntimeProfile allReachedEnd = new QueryRuntimeProfile(connectContext, jobSpec, false);
        applyLoadInformation(allReachedEnd, kafkaScanRangeReport(Map.of(0, 9L), 10, 100, true));
        applyLoadInformation(allReachedEnd, kafkaScanRangeReport(Map.of(1, 9L), 10, 100, true));
        Assertions.assertTrue(allReachedEnd.getKafkaScanRangeReport().isReached_end());
    }

    private static void applyLoadInformation(QueryRuntimeProfile profile, TReportExecStatusParams params) {
        profile.buildLoadInformationUpdates(null, params).forEach(Runnable::run);
    }

    private static TReportExecStatusParams kafkaScanRangeReport(Map<Integer, Long> offsets, long rows, long bytes,
                                                                Boolean reachedEnd) {
        TKafkaScanRangeReport report = new TKafkaScanRangeReport();
        report.setPartition_cmt_offset(new HashMap<>(offsets));
        report.setPartition_cmt_offset_timestamp(new HashMap<>());
        report.setReceived_rows(rows);
        report.setReceived_bytes(bytes);
        if (reachedEnd != null) {
            report.setReached_end(reachedEnd);
        }
        TReportExecStatusParams params = new TReportExecStatusParams(FrontendServiceVersion.V1);
        params.setKafka_scan_range_report(report);
        return params;
    }
}
