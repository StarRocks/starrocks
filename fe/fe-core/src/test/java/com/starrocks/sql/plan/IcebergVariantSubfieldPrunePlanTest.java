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
import com.starrocks.planner.ScanNode;
import com.starrocks.thrift.TAccessPathType;
import com.starrocks.thrift.TColumnAccessPath;
import com.starrocks.thrift.TPlan;
import com.starrocks.type.TypeFactory;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;

public class IcebergVariantSubfieldPrunePlanTest extends IcebergOnlyPlanTestBase {
    private static final int MAX_LEN = TypeFactory.getOlapMaxVarcharLength();

    @Test
    public void testVariantColumnAccessPathInExplainAndThrift() throws Exception {
        connectContext.getSessionVariable().setCboPruneSubfield(true);

        String sql = "select get_variant_int(v, '$.a.b'), get_variant_string(v, '$.profile.department') " +
                "from iceberg0.unpartitioned_db.variant_t0";

        String plan = getVerboseExplain(sql);
        assertContains(plan, "ColumnAccessPath: [/v/a/b(bigint(20)), /v/profile/department(varchar(" + MAX_LEN + "))]");

        ExecPlan execPlan = getExecPlan(sql);
        List<ScanNode> scanNodes = execPlan.getScanNodes();
        Assertions.assertEquals(1, scanNodes.size());
        Assertions.assertInstanceOf(IcebergScanNode.class, scanNodes.get(0));

        IcebergScanNode scanNode = (IcebergScanNode) scanNodes.get(0);
        Assertions.assertNotNull(scanNode.getColumnAccessPaths());
        Assertions.assertFalse(scanNode.getColumnAccessPaths().isEmpty());
        Assertions.assertTrue(scanNode.getColumnAccessPaths().stream()
                .anyMatch(path -> ("/v/a/b(bigint(20)), /v/profile/department(varchar(" + MAX_LEN + "))")
                        .equals(path.explain())));

        TPlan thrift = scanNode.treeToThrift();
        Assertions.assertTrue(thrift.getNodes().get(0).getHdfs_scan_node().isSetColumn_access_paths());
        Assertions.assertTrue(thrift.getNodes().get(0).getHdfs_scan_node().getColumn_access_pathsSize() >= 1);
    }

    @Test
    public void testVariantColumnAccessPathFallbackCasesInExplainAndThrift() throws Exception {
        connectContext.getSessionVariable().setCboPruneSubfield(true);
        connectContext.getSessionVariable().setCboPruneJsonSubfieldDepth(20);

        String sql = "select get_variant_int(v, 'a.b'), get_variant_string(v, '$.\"profile.name\".first'), " +
                "variant_query(v, '$.mixed.path'), get_variant_double(v, '$.mixed.path') " +
                "from iceberg0.unpartitioned_db.variant_t0";

        String plan = getVerboseExplain(sql);
        assertContains(plan,
                "ColumnAccessPath: [/v/\"profile.name\"/first(varchar(" + MAX_LEN
                        + ")), /v/a/b(bigint(20)), /v/mixed/path(variant)]");

        ExecPlan execPlan = getExecPlan(sql);
        List<ScanNode> scanNodes = execPlan.getScanNodes();
        Assertions.assertEquals(1, scanNodes.size());
        Assertions.assertInstanceOf(IcebergScanNode.class, scanNodes.get(0));

        IcebergScanNode scanNode = (IcebergScanNode) scanNodes.get(0);
        Assertions.assertNotNull(scanNode.getColumnAccessPaths());
        Assertions.assertEquals(1, scanNode.getColumnAccessPaths().size());
        Assertions.assertEquals("/v/\"profile.name\"/first(varchar(" + MAX_LEN + ")), /v/a/b(bigint(20)), /v/mixed/path(variant)",
                scanNode.getColumnAccessPaths().get(0).explain());

        TPlan thrift = scanNode.treeToThrift();
        List<TColumnAccessPath> columnAccessPaths = thrift.getNodes().get(0).getHdfs_scan_node().getColumn_access_paths();
        Assertions.assertEquals(1, columnAccessPaths.size());

        TColumnAccessPath root = columnAccessPaths.get(0);
        Assertions.assertEquals(3, root.getChildrenSize());

        List<TColumnAccessPath> topLevelChildren = root.getChildren();
        Assertions.assertEquals(3, topLevelChildren.size());
        Assertions.assertTrue(topLevelChildren.stream().anyMatch(child -> child.getChildren().size() == 1));
    }

    @Test
    public void testVariantIsNullReadsOnlyNullMask() throws Exception {
        connectContext.getSessionVariable().setCboPruneSubfield(true);

        // Only the null check uses the column: the scan asks for the null mask alone.
        String sql = "select count(*) from iceberg0.unpartitioned_db.variant_t0 where v is not null";
        String plan = getVerboseExplain(sql);
        assertContains(plan, "ColumnAccessPath: [/v/OFFSET]");

        ExecPlan execPlan = getExecPlan(sql);
        IcebergScanNode scanNode = (IcebergScanNode) execPlan.getScanNodes().get(0);
        TPlan thrift = scanNode.treeToThrift();
        List<TColumnAccessPath> columnAccessPaths = thrift.getNodes().get(0).getHdfs_scan_node().getColumn_access_paths();
        Assertions.assertEquals(1, columnAccessPaths.size());
        Assertions.assertEquals(TAccessPathType.ROOT, columnAccessPaths.get(0).getType());
        Assertions.assertEquals(1, columnAccessPaths.get(0).getChildrenSize());
        Assertions.assertEquals(TAccessPathType.OFFSET, columnAccessPaths.get(0).getChildren().get(0).getType());

        plan = getVerboseExplain("select count(*) from iceberg0.unpartitioned_db.variant_t0 where v is null");
        assertContains(plan, "ColumnAccessPath: [/v/OFFSET]");
    }

    @Test
    public void testVariantIsNullWithOtherUses() throws Exception {
        connectContext.getSessionVariable().setCboPruneSubfield(true);

        // The whole column is output: no access path, a full read.
        String plan = getVerboseExplain("select v from iceberg0.unpartitioned_db.variant_t0 where v is not null");
        assertNotContains(plan, "ColumnAccessPath");

        // A subfield read next to the null check: both paths go down, the BE reads the leaf only.
        plan = getVerboseExplain("select get_variant_int(v, '$.a') from iceberg0.unpartitioned_db.variant_t0 " +
                "where v is null");
        assertContains(plan, "ColumnAccessPath: [/v/OFFSET, /v/a(bigint(20))]");
    }
}
