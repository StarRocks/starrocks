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

package com.starrocks.sql.analyzer;

import com.staros.util.LockCloseable;
import com.starrocks.catalog.ResourceGroupMgr;
import com.starrocks.catalog.UserIdentity;
import com.starrocks.persist.DropWarehouseLog;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SessionVariable;
import com.starrocks.qe.SetExecutor;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.WarehouseManager;
import com.starrocks.sql.ast.SetStmt;
import com.starrocks.sql.ast.UserVariable;
import com.starrocks.sql.ast.expression.LiteralExpr;
import com.starrocks.sql.ast.expression.Subquery;
import com.starrocks.system.BackendResourceStat;
import com.starrocks.thrift.TWorkGroup;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import com.starrocks.warehouse.DefaultWarehouse;
import com.starrocks.warehouse.Warehouse;
import com.uber.m3.util.ImmutableMap;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static com.starrocks.sql.analyzer.AnalyzeTestUtil.analyzeFail;
import static com.starrocks.sql.analyzer.AnalyzeTestUtil.analyzeSetUserVariableFail;
import static com.starrocks.sql.analyzer.AnalyzeTestUtil.analyzeSuccess;
import static com.starrocks.sql.analyzer.AnalyzeTestUtil.connectContext;
import static org.assertj.core.api.Assertions.assertThat;

public class AnalyzeSetVariableTest {
    private static StarRocksAssert starRocksAssert;

    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        AnalyzeTestUtil.init();
        starRocksAssert = new StarRocksAssert(UtFrameUtils.initCtxForNewPrivilege(UserIdentity.ROOT));
    }

    private static WarehouseManager installTestWarehouseManager() {
        WarehouseManager warehouseManager = new WarehouseManager() {
            @Override
            public void replayDropWarehouse(DropWarehouseLog log) {
                try (LockCloseable ignored = new LockCloseable(rwLock.writeLock())) {
                    Warehouse warehouse = nameToWh.remove(log.getWarehouseName());
                    if (warehouse != null) {
                        idToWh.remove(warehouse.getId());
                    }
                }
            }
        };
        warehouseManager.initDefaultWarehouse();
        new MockUp<GlobalStateMgr>() {
            @Mock
            public WarehouseManager getWarehouseMgr() {
                return warehouseManager;
            }
        };
        return warehouseManager;
    }

    @Test
    public void testSetVariable() {
        String sql = "set query_timeout = 10";
        analyzeSuccess(sql);
        sql = "set `query_timeout` = 10";
        analyzeSuccess(sql);
        sql = "set \"query_timeout\" = 10";
        analyzeFail(sql);
        sql = "set GLOBAL query_timeout = 10";
        analyzeSuccess(sql);
        sql = "set SESSION query_timeout = 10";
        analyzeSuccess(sql);
        sql = "set LOCAL query_timeout = 10";
        analyzeSuccess(sql);
        sql = "set tablet_internal_parallel_mode = auto";
        analyzeSuccess(sql);
        sql = "set tablet_internal_parallel_mode = force_split";
        analyzeSuccess(sql);
        sql = "set tablet_internal_parallel_mode = force";
        analyzeFail(sql);
    }

    @Test
    public void testUserVariable() throws Exception {
        String sql = "set @var1 = 1";
        analyzeSuccess(sql);
        sql = "set @`var1` = 1";
        analyzeSuccess(sql);
        sql = "set @'var1' = 1";
        analyzeSuccess(sql);
        sql = "set @\"var1\" = 1";
        analyzeSuccess(sql);

        sql = "set @varvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv123 = 1";
        analyzeFail(sql, "User variable name 'varvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv123' is illegal");

        sql = "set @var = NULL";
        analyzeSuccess(sql);

        sql = "set @var = 1 + 2";
        SetStmt setStmt = (SetStmt) analyzeSuccess(sql);
        ConnectContext ctx = starRocksAssert.getCtx();
        UserVariable userVariable = (UserVariable) setStmt.getSetListItems().get(0);
        SetExecutor executor = new SetExecutor(ctx, setStmt);
        executor.execute();
        Assertions.assertNotNull(userVariable.getEvaluatedExpression());
        Assertions.assertEquals("3", ((LiteralExpr) userVariable.getEvaluatedExpression()).getStringValue());

        sql = "set @var = abs(1.2)";
        setStmt = (SetStmt) analyzeSuccess(sql);
        userVariable = (UserVariable) setStmt.getSetListItems().get(0);
        SetStmtAnalyzer.calcuteUserVariable(userVariable);
        Assertions.assertTrue(userVariable.getUnevaluatedExpression() instanceof Subquery);

        sql = "set @var =JSON_ARRAY(1, 2, 3)";
        setStmt = (SetStmt) analyzeSuccess(sql);
        userVariable = (UserVariable) setStmt.getSetListItems().get(0);
        SetStmtAnalyzer.calcuteUserVariable(userVariable);
        Assertions.assertTrue(userVariable.getUnevaluatedExpression() instanceof Subquery);

        sql = "set @var = (select 1)";
        analyzeSuccess(sql);

        sql = "set @var = (select v1 from test.t0)";
        analyzeSuccess(sql);

        sql = "set @var = (select sum(v1) from test.t0)";
        analyzeSuccess(sql);

        sql = "set @var = (select sum(v1) from test.t0 group by v2)";
        setStmt = (SetStmt) analyzeSuccess(sql);
        SetStmtAnalyzer.calcuteUserVariable((UserVariable) setStmt.getSetListItems().get(0));
        Assertions.assertTrue(
                ((UserVariable) setStmt.getSetListItems().get(0)).getUnevaluatedExpression().getType().isIntegerType());

        sql = "set @var1 = 1, @var2 = 2";
        setStmt = (SetStmt) analyzeSuccess(sql);
        Assertions.assertEquals(2, setStmt.getSetListItems().size());

        sql = "set @var = [1,2,3]";
        setStmt = (SetStmt) analyzeSuccess(sql);
        Assertions.assertEquals(1, setStmt.getSetListItems().size());

        sql = "set @var = to_binary('abab', 'hex')";
        analyzeSetUserVariableFail(sql, "Can't set variable with type VARBINARY");

        sql = "set @var = [bitmap_empty(), bitmap_empty(), bitmap_empty()]";
        analyzeSetUserVariableFail(sql, "Can't set variable with type ARRAY<BITMAP>");

        sql = "set @var = bitmap_empty()";
        analyzeSetUserVariableFail(sql, "Can't set variable with type BITMAP");

        sql = "set @var = (select bitmap_empty())";
        analyzeSetUserVariableFail(sql, "Can't set variable with type BITMAP");

        sql = "set @var = hll_empty()";
        analyzeSetUserVariableFail(sql, "Can't set variable with type HLL");

        sql = "set @var = percentile_empty()";
        analyzeSetUserVariableFail(sql, "Can't set variable with type PERCENTILE");

        sql = "set @var=foo";
        analyzeSetUserVariableFail(sql, "Column 'foo' cannot be resolved");
    }

    @Test
    public void testSystemVariable() {
        String sql = "set @@query_timeout = 1";
        analyzeSuccess(sql);
        sql = "set @@GLOBAL.query_timeout = 1";
        analyzeSuccess(sql);
        sql = "set @@SESSION.query_timeout = 1";
        analyzeSuccess(sql);
        sql = "set @@LOCAL.query_timeout = 1";
        analyzeSuccess(sql);
        sql = "set @@event_scheduler = ON";
        analyzeSuccess(sql);
    }

    @Test
    public void testAdaptiveLoadSpillMergeVariables() {
        analyzeSuccess("set adaptive_load_spill_merge_min_bytes = 1");
        analyzeFail("set adaptive_load_spill_merge_min_bytes = 0",
                "adaptive_load_spill_merge_min_bytes must be equal or greater than 1");
        analyzeSuccess("set adaptive_load_spill_merge_tasks = 1");
        analyzeFail("set adaptive_load_spill_merge_tasks = 0",
                "adaptive_load_spill_merge_tasks must be equal or greater than 1");
    }

    @Test
    public void testConnectorSinkShuffleModeVariables() {
        analyzeSuccess("set connector_sink_shuffle_mode = 'auto'");
        analyzeSuccess("set connector_sink_shuffle_mode = 'force'");
        analyzeSuccess("set connector_sink_shuffle_mode = 'never'");
        Assertions.assertThrows(IllegalArgumentException.class, () -> {
            com.starrocks.sql.ast.StatementBase stmt = AnalyzeTestUtil.parseSql(
                    "set connector_sink_shuffle_mode = 'unknown'");
            Analyzer.analyze(stmt, connectContext);
        });

        analyzeSuccess("set connector_sink_shuffle_partition_threshold = 1");
        analyzeFail("set connector_sink_shuffle_partition_threshold = 0",
                "connector_sink_shuffle_partition_threshold must be equal or greater than 1");

        analyzeSuccess("set connector_sink_shuffle_partition_node_ratio = 0.1");
        analyzeFail("set connector_sink_shuffle_partition_node_ratio = 0",
                "connector_sink_shuffle_partition_node_ratio should be a positive finite number");
        analyzeFail("set connector_sink_shuffle_partition_node_ratio = 'NaN'",
                "connector_sink_shuffle_partition_node_ratio should be a positive finite number");
        analyzeFail("set connector_sink_shuffle_partition_node_ratio = 'Infinity'",
                "connector_sink_shuffle_partition_node_ratio should be a positive finite number");
        analyzeFail("set connector_sink_shuffle_partition_node_ratio = 'abc'",
                "failed to parse connector_sink_shuffle_partition_node_ratio");
    }

    @Test
    public void testSetNames() {
        String sql = "SET NAMES 'utf8mb4' COLLATE 'bogus'";
        analyzeSuccess(sql);
        sql = "SET NAMES 'utf8mb4'";
        analyzeSuccess(sql);
        sql = "SET NAMES default";
        analyzeSuccess(sql);
        sql = "SET CHARSET 'utf8mb4'";
        analyzeSuccess(sql);
        sql = "SET CHAR SET 'utf8mb4'";
        analyzeSuccess(sql);
        sql = "show character set where charset = 'utf8mb4'";
        analyzeSuccess(sql);
        sql = "SET CHARACTER SET utf8";
        analyzeSuccess(sql);
    }

    @Test
    public void testSetResourceGroupName() throws Exception {
        String rg1Name = "rg1";

        String createRgSql = "create resource group rg1\n" +
                "to (user='rg1_user1')\n" +
                "   with (" +
                "   'mem_limit' = '20%'," +
                "   'cpu_core_limit' = '17'," +
                "   'concurrency_limit' = '11'" +
                "   );";
        starRocksAssert.executeResourceGroupDdlSql(createRgSql);

        String sql;

        sql = String.format("SET resource_group = %s", rg1Name);
        analyzeSuccess(sql);

        sql = "SET resource_group = not_exist_rg";
        analyzeFail(sql, "resource group not exists");

        sql = "SET resource_group = ''";
        analyzeSuccess(sql);
    }

    @Test
    public void testSetResourceGroupNameIgnoresWarehouse() throws Exception {
        WarehouseManager warehouseManager = installTestWarehouseManager();
        warehouseManager.addWarehouse(new DefaultWarehouse(2, "wh2"));
        BackendResourceStat.getInstance().setNumCoresOfBe(2, 2, 32);

        String createRgSql = "create resource group rg_set_wh2\n" +
                "to (user='rg1_user1')\n" +
                "   with (" +
                "   'mem_limit' = '20%'," +
                "   'warehouses' = 'wh2'," +
                "   'cpu_weight_percent' = '20'" +
                "   );";
        starRocksAssert.executeResourceGroupDdlSql(createRgSql);

        try {
            analyzeSuccess("SET resource_group = rg_set_wh2");
            long rgId = GlobalStateMgr.getCurrentState().getResourceGroupMgr().getResourceGroup("rg_set_wh2").getId();
            analyzeSuccess("SET resource_group_id = " + rgId);
        } finally {
            starRocksAssert.executeResourceGroupDdlSql("DROP RESOURCE GROUP IF EXISTS rg_set_wh2");
            warehouseManager.replayDropWarehouse(new DropWarehouseLog("wh2"));
            BackendResourceStat.getInstance().reset();
        }
    }

    /**
     * Mock up {@link ResourceGroupMgr#chooseResourceGroupByID(ConnectContext, long)}.
     */
    @Test
    public void testSetResourceGroupID() {
        long rg1ID = 1;
        TWorkGroup rg1 = new TWorkGroup();
        rg1.setId(rg1ID);

        new MockUp<ResourceGroupMgr>() {
            @Mock
            public TWorkGroup chooseResourceGroupByID(ConnectContext ctx, long wgID) {
                Assertions.assertNull(ctx);
                if (wgID == rg1ID) {
                    return rg1;
                }
                return null;
            }
        };

        String sql;

        sql = String.format("SET resource_group_id = %s", rg1ID);
        analyzeSuccess(sql);

        sql = "SET resource_group_id = 2";
        analyzeFail(sql, "resource group not exists");

        sql = "SET resource_group_id = 0";
        analyzeSuccess(sql);
    }

    @Test
    public void testSetTran() {
        String sql = "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE";
        analyzeSuccess(sql);

        sql = "SET SESSION TRANSACTION ISOLATION LEVEL SERIALIZABLE";
        analyzeSuccess(sql);

        sql = "SET GLOBAL TRANSACTION ISOLATION LEVEL SERIALIZABLE";
        analyzeSuccess(sql);
    }

    @Test
    public void testSetAdaptiveDopMaxBlockRowsPerDriverSeq() {
        String sql;

        sql = "SET runtime_adaptive_dop_max_block_rows_per_driver_seq = 0";
        analyzeFail(sql);

        sql = "SET runtime_adaptive_dop_max_block_rows_per_driver_seq = -1";
        analyzeFail(sql);

        sql = "SET runtime_adaptive_dop_max_block_rows_per_driver_seq = 1";
        analyzeSuccess(sql);
    }

    @Test
    public void testComputationFragmentSchedulingPolicy() {
        String sql;

        sql = "SET computation_fragment_scheduling_policy = compute_nodes_only";
        analyzeSuccess(sql);

        sql = "SET computation_fragment_scheduling_policy = all_nodes";
        analyzeSuccess(sql);

        sql = "SET computation_fragment_scheduling_policy = ALL_NODES";
        analyzeSuccess(sql);

        sql = "SET computation_fragment_scheduling_policy = All_nodes";
        analyzeSuccess(sql);

        sql = "SET computation_fragment_scheduling_policy = 'all_nodes'";
        analyzeSuccess(sql);

        sql = "SET computation_fragment_scheduling_policy = \"all_nodes\"";
        analyzeSuccess(sql);

        sql = "SET computation_fragment_scheduling_policy = compute_nodes";
        analyzeFail(sql);
    }

    @Test
    public void testSetAnnParams() {
        SessionVariable sv = connectContext.getSessionVariable();
        String sql;

        sql = "set ann_params='invalid-format'";
        analyzeFail(sql,
                "Unsupported ann_params: invalid-format, " +
                        "It should be a Dict JSON string, each key and value of which is string");

        sql = "set ann_params='{\"Efsearch\": [1,2,3]}'";
        analyzeFail(sql,
                "Unsupported ann_params: {\"Efsearch\": [1,2,3]}, " +
                        "It should be a Dict JSON string, each key and value of which is string");

        sql = "set ann_params='{\"invalid-key\":\"abc\"}'";
        analyzeFail(sql, "Unknown index param: `INVALID-KEY");

        sql = "set ann_params='{\"Efsearch\": 0}'";
        analyzeFail(sql, "Value of `EFSEARCH` must be >= 1");

        sql = "set ann_params='{}'";
        analyzeSuccess(sql);
        sv.setAnnParams("{}");
        assertThat(connectContext.getSessionVariable().getAnnParams()).isEmpty();

        sql = "set ann_params=''";
        analyzeSuccess(sql);
        sv.setAnnParams("");
        assertThat(connectContext.getSessionVariable().getAnnParams()).isEmpty();

        sql = "set ann_params='{\"Efsearch\": 1}'";
        analyzeSuccess(sql);
        sv.setAnnParams("{\"Efsearch\": 1}");
        assertThat(connectContext.getSessionVariable().getAnnParams()).containsExactlyEntriesOf(ImmutableMap.of("Efsearch", "1"));
    }
}
