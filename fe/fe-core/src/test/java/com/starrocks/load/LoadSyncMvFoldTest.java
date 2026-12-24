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

package com.starrocks.load;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.UserIdentity;
import com.starrocks.common.Config;
import com.starrocks.common.FeConstants;
import com.starrocks.planner.DescriptorTable;
import com.starrocks.planner.TupleDescriptor;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.ast.ImportColumnDesc;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.ExprToSql;
import com.starrocks.sql.ast.expression.ExprUtils;
import com.starrocks.thrift.TBrokerScanRangeParams;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Invocation;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;

public class LoadSyncMvFoldTest {
    private static final String DB = "load_sync_mv_fold";

    private static ConnectContext connectContext;
    private static StarRocksAssert starRocksAssert;

    @BeforeAll
    public static void beforeClass() throws Exception {
        Config.alter_scheduler_interval_millisecond = 1;
        FeConstants.runningUnitTest = true;
        UtFrameUtils.createMinStarRocksCluster();
        connectContext = UtFrameUtils.createDefaultCtx();
        starRocksAssert = new StarRocksAssert(connectContext);
        starRocksAssert.withDatabase(DB).useDatabase(DB);
    }

    @AfterEach
    public void tearDown() {
        connectContext.setThreadLocalInfo();
    }

    @Test
    public void testFoldUsesDefinitionContext() throws Exception {
        starRocksAssert.withTable("CREATE TABLE t_decimal (k INT, d DECIMAL(18,4)) DUPLICATE KEY(k) "
                        + "DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num' = '1')")
                .withMaterializedView("CREATE MATERIALIZED VIEW m_decimal AS "
                        + "SELECT k, d * d * d * d AS x FROM t_decimal WHERE d * d * d * d > 1");
        OlapTable table = (OlapTable) starRocksAssert.getTable(DB, "t_decimal");
        boolean decimalOverflowToDouble = connectContext.getSessionVariable().isDecimalOverflowToDouble();
        Map<String, Expr> exprsByName;
        try {
            connectContext.getSessionVariable().setDecimalOverflowToDouble(true);
            exprsByName = initColumns(table, List.of("k", "d"));
        } finally {
            connectContext.getSessionVariable().setDecimalOverflowToDouble(decimalOverflowToDouble);
        }
        Expr x = exprsByName.get("mv_x");
        assertNotNull(x);
        assertFalse(containsDouble(x), ExprToSql.toSql(x));
    }

    @Test
    public void testExecutionPathsKeepCallerIdentity() throws Exception {
        boolean udfEnabled = Config.enable_udf;
        Config.enable_udf = true;
        try {
            starRocksAssert.ddl("CREATE FUNCTION f_where(x INT) RETURNS x + 1");
            // The user holds no OPERATE privilege, and USAGE on the function only through a role granted to a group.
            starRocksAssert.ddl("CREATE ROLE r_load_udf");
            starRocksAssert.ddl("GRANT USAGE ON FUNCTION " + DB + ".f_where(INT) TO ROLE r_load_udf");
            starRocksAssert.ddl("GRANT r_load_udf TO EXTERNAL GROUP g_load");
            starRocksAssert.ddl("CREATE USER u_load IDENTIFIED BY ''");
            UserIdentity user = new UserIdentity("u_load", "%");
            ConnectContext session = UtFrameUtils.initCtxForNewPrivilege(user);
            session.setGroups(Set.of("g_load"));
            session.setCurrentRoleIds(user, Set.of("g_load"));
            session.setDatabase(DB);
            connectContext.setThreadLocalInfo();

            starRocksAssert.withTable("CREATE TABLE t_identity (k INT, v INT) DUPLICATE KEY(k) "
                            + "DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num' = '1')")
                    .withMaterializedView("CREATE MATERIALIZED VIEW m_identity AS SELECT k, v + 1 AS x FROM t_identity");
            List<ConnectContext> foldContexts = new ArrayList<>();
            new MockUp<ExprUtils>() {
                @Mock
                public Expr analyzeAndCastFold(Invocation invocation, Expr expr) {
                    ConnectContext current = ConnectContext.get();
                    if (current.isSyncMvDefinitionContext()) {
                        foldContexts.add(current);
                    }
                    return invocation.proceed(expr);
                }
            };
            OlapTable table = (OlapTable) starRocksAssert.getTable(DB, "t_identity");
            try (var guard = session.bindScope()) {
                initColumns(table, List.of("k", "v"));
            }
            assertFoldedAs(user, foldContexts);

            // The sink analyzes the MV's WHERE, which checks USAGE on the function, as the user.
            starRocksAssert.withTable("CREATE TABLE t_udf (k INT, v INT) DUPLICATE KEY(k) "
                            + "DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES ('replication_num' = '1')")
                    .withMaterializedView("CREATE MATERIALIZED VIEW m_udf AS "
                            + "SELECT k, v + 1 AS x FROM t_udf WHERE f_where(v) > 0");
            starRocksAssert.ddl("GRANT INSERT ON TABLE " + DB + ".t_udf TO USER u_load");
            foldContexts.clear();
            UtFrameUtils.getPlanAndFragment(session, "INSERT INTO t_udf VALUES (1, 2)");
            assertFoldedAs(user, foldContexts);
        } finally {
            Config.enable_udf = udfEnabled;
        }
    }

    // What a stream load with the given column list folds for the table.
    private static Map<String, Expr> initColumns(OlapTable table, List<String> columns) throws Exception {
        List<ImportColumnDesc> columnExprs = columns.stream()
                .map(column -> new ImportColumnDesc(column, null)).collect(Collectors.toList());
        Map<String, Expr> exprsByName = Maps.newHashMap();
        DescriptorTable descTable = new DescriptorTable();
        TupleDescriptor srcTupleDesc = descTable.createTupleDescriptor();
        Load.initColumns(table, columnExprs, null, exprsByName, descTable, srcTupleDesc, Maps.newHashMap(),
                new TBrokerScanRangeParams(), true, true, Lists.newArrayList(), false);
        return exprsByName;
    }

    private static void assertFoldedAs(UserIdentity user, List<ConnectContext> foldContexts) {
        assertFalse(foldContexts.isEmpty());
        for (ConnectContext context : foldContexts) {
            assertEquals(user, context.getCurrentUserIdentity());
            assertEquals(Set.of("g_load"), context.getGroups());
        }
    }

    private static boolean containsDouble(Expr expr) {
        return expr.getType().isDouble() || expr.getChildren().stream().anyMatch(LoadSyncMvFoldTest::containsDouble);
    }
}
