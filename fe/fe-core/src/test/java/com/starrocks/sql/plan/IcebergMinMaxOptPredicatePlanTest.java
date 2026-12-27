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

import com.starrocks.planner.IcebergScanNode;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;

/**
 * The min/max optimization answers MIN/MAX from file stats, which ignore the filter. It may only fire when the filter
 * keeps or drops whole files, i.e. references only identity partition columns. The source column of a partition
 * transform, or a column partitioned by a transform under an older spec, varies inside a file.
 */
public class IcebergMinMaxOptPredicatePlanTest extends IcebergOnlyPlanTestBase {

    private boolean usesMinMaxOpt(String sql) throws Exception {
        ExecPlan plan = getExecPlan(sql);
        List<IcebergScanNode> scans = plan.getScanNodes().stream()
                .filter(IcebergScanNode.class::isInstance).map(IcebergScanNode.class::cast).toList();
        Assertions.assertEquals(1, scans.size());
        return scans.get(0).getScanOptimizeOption().getCanUseMinMaxOpt();
    }

    @Test
    public void testIdentityPartitionPredicateKeepsMinMaxOpt() throws Exception {
        Assertions.assertTrue(usesMinMaxOpt("select min(id), max(id) from iceberg0.partitioned_db.t1"));
        Assertions.assertTrue(usesMinMaxOpt(
                "select min(id), max(id) from iceberg0.partitioned_db.t1 where date = '2020-01-01'"));
        Assertions.assertFalse(usesMinMaxOpt(
                "select min(id), max(id) from iceberg0.partitioned_db.t1 where data = 'a'"));
    }

    @Test
    public void testTransformSourcePredicateDisablesMinMaxOpt() throws Exception {
        String[] tables = {"t0_year", "t0_month", "t0_day", "t0_hour", "t0_bucket"};
        for (String table : tables) {
            String from = " from iceberg0.partitioned_transforms_db." + table;
            Assertions.assertTrue(usesMinMaxOpt("select min(id), max(id)" + from), table);
            Assertions.assertFalse(usesMinMaxOpt(
                    "select min(id), max(id)" + from + " where ts >= '2022-01-01 10:30:00'"), table);
        }
        Assertions.assertFalse(usesMinMaxOpt(
                "select min(id), max(id) from iceberg0.partitioned_transforms_db.t0_truncate where data = 'abcdefg'"));
    }

    @Test
    public void testIdentityAfterTransformEvolutionDisablesMinMaxOpt() throws Exception {
        // month(ts) evolved to identity(ts): files of the month spec still hold many ts values
        Assertions.assertFalse(usesMinMaxOpt("select min(id), max(id) from " +
                "iceberg0.partitioned_transforms_db.t0_date_month_identity_evolution where ts = '2022-01-01 00:00:00'"));
    }

    @Test
    public void testGroupByIdentityAfterTransformEvolutionDisablesMinMaxOpt() throws Exception {
        // the read spec groups by identity(ts), but files of the month spec hold many ts values
        Assertions.assertFalse(usesMinMaxOpt("select ts, min(id), max(id) from " +
                "iceberg0.partitioned_transforms_db.t0_month_to_identity_evolution group by ts"));
        Assertions.assertTrue(usesMinMaxOpt(
                "select date, min(id), max(id) from iceberg0.partitioned_db.t1 group by date"));
    }
}
