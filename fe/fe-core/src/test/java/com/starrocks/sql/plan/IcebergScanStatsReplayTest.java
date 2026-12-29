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

package com.starrocks.sql.plan;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Replays query dumps captured from a cluster (mock=false) over partitioned Iceberg tables whose scans the cluster
 * planned from the table metadata count over its partition summary (LST-Bench TPC-DS SF1000 aged 10 rounds, and a
 * dirty SSB table with deletion vectors). Each dump carries what the statistics sources answered for every scan
 * (external_scan_statistics), so the replay plans each scan with the cluster's row count; the scan cardinalities of
 * the replay must equal those of the cluster's own plan (explain_info).
 * <p>
 * Captured with: POST /api/query_dump?db=iceberg.&lt;schema&gt;&amp;mock=false, twice per query, the second kept (the
 * first requests the partition summary the second counts over).
 */
public class IcebergScanStatsReplayTest extends ReplayFromDumpTestBase {
    private static final Pattern SCAN = Pattern.compile(
            "\\d+:IcebergScanNode[\\s\\S]*?TABLE: (\\S+)[\\s\\S]*?cardinality[:=] ?(\\d+)");

    // "table=cardinality" of each Iceberg scan of a plan, sorted
    private static List<String> scans(String plan) {
        List<String> scans = new ArrayList<>();
        Matcher m = SCAN.matcher(plan);
        while (m.find()) {
            scans.add(m.group(1) + "=" + m.group(2));
        }
        scans.sort(String::compareTo);
        return scans;
    }

    // the plan the cluster made when the dump was taken
    private static String clusterPlan(String dump) {
        return JsonParser.parseString(dump).getAsJsonObject().get("explain_info").getAsString();
    }

    @ParameterizedTest
    @ValueSource(strings = {
            // partition-summary counts
            "lst_selfjoin", "lst_q3like", "lst_returns", "dt_dv",
            // partition-summary counts leaving conjuncts to the optimizer: an interpolated partial-day range on
            // day(ts) plus a data-column residual, a bucket equality, a function of a partition column
            "p_day_partial", "p_bucket", "p_tenant_residual", "p_lst_residual",
            // manifest counts (planning budget 0) whose partition range goes to the per-partition ANALYZE rows
            "m_xf_month", "m_lst_r00", "m_analyze_day_tz"})
    public void testScanCardinalitiesMatchTheCluster(String name) throws Exception {
        String dump = getDumpInfoFromFile("query_dump/iceberg_scan_stats/" + name);
        List<String> cluster = scans(clusterPlan(dump));
        Assertions.assertFalse(cluster.isEmpty());
        String plan = getCostPlanFragment(dump).second;
        Assertions.assertEquals(cluster, scans(plan), plan);
    }

    // Without the section the two scans of the self-join share the table's one recorded row count (the last scan
    // estimated) and re-apply the partition predicate the count had applied.
    @Test
    public void testSelfJoinWithoutScanStatisticsDiverges() throws Exception {
        String dump = getDumpInfoFromFile("query_dump/iceberg_scan_stats/lst_selfjoin");
        List<String> cluster = scans(clusterPlan(dump));
        JsonObject json = JsonParser.parseString(dump).getAsJsonObject();
        json.remove("external_scan_statistics");
        String plan = getCostPlanFragment(json.toString()).second;
        Assertions.assertNotEquals(cluster, scans(plan), plan);
    }
}
