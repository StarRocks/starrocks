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

import com.starrocks.catalog.Column;
import com.starrocks.catalog.ColumnId;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.LocalTablet;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.catalog.Replica;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.Tablet;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.context.ai.AIProviderType;
import com.starrocks.persist.ColumnRenameInfo;
import com.starrocks.persist.ReplacePartitionOperationLog;
import com.starrocks.persist.TableInfo;
import com.starrocks.planner.OlapScanNode;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.PrepareStmtContext;
import com.starrocks.qe.SessionVariable;
import com.starrocks.server.AIProviderMgr;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.LocalMetastore;
import com.starrocks.server.MetadataMgr;
import com.starrocks.server.WarehouseManager;
import com.starrocks.sql.OptimisticVersion;
import com.starrocks.sql.PrepareStmtPlanner;
import com.starrocks.sql.StatementPlanner;
import com.starrocks.sql.analyzer.Analyzer;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.AddPartitionClause;
import com.starrocks.sql.ast.AlterClause;
import com.starrocks.sql.ast.AlterTableStmt;
import com.starrocks.sql.ast.DropPartitionClause;
import com.starrocks.sql.ast.ExecuteStmt;
import com.starrocks.sql.ast.PrepareStmt;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.ast.expression.DateLiteral;
import com.starrocks.sql.ast.expression.DecimalLiteral;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.FloatLiteral;
import com.starrocks.sql.ast.expression.IntLiteral;
import com.starrocks.sql.ast.expression.NullLiteral;
import com.starrocks.sql.ast.expression.StringLiteral;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.operator.Operator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalAIProjectOperator;
import com.starrocks.sql.optimizer.operator.physical.PhysicalOlapScanOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.thrift.TAIProvider;
import com.starrocks.thrift.TExplainLevel;
import com.starrocks.thrift.TPlanNodeType;
import com.starrocks.type.FloatType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.Type;
import com.starrocks.utframe.AIProviderTestUtil;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Invocation;
import mockit.Mock;
import mockit.MockUp;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Configurator;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public class PrepareStmtPlannerTest extends PlanTestBase {
    private static final AtomicInteger NEXT_STMT_ID = new AtomicInteger();
    private static String oldEndpoint;
    private static String oldModel;
    private static String oldProvider;

    @BeforeAll
    public static void setUpAIConfiguration() throws Exception {
        oldEndpoint = AIProviderTestUtil.chatProperty("endpoint");
        oldModel = AIProviderTestUtil.chatProperty("model");
        oldProvider = AIProviderTestUtil.chatProperty("protocol");
        AIProviderTestUtil.setChatProperty("endpoint", "https://unit.test.example/v1/chat/completions");
        AIProviderTestUtil.setChatProperty("model", "unit-test-model");
        AIProviderTestUtil.setChatProperty("protocol", "openai");

        starRocksAssert.withTable("CREATE TABLE `pq_dup3` (\n" +
                "  `k1` int NOT NULL,\n" +
                "  `k2` int NOT NULL,\n" +
                "  `k3` int NOT NULL,\n" +
                "  `v` string NOT NULL\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(`k1`, `k2`, `k3`)\n" +
                "DISTRIBUTED BY HASH(`k1`) BUCKETS 3\n" +
                "PROPERTIES (\"replication_num\" = \"1\");");

        starRocksAssert.withTable("CREATE TABLE `pq_pk3` (\n" +
                "  `k1` int NOT NULL,\n" +
                "  `k2` int NOT NULL,\n" +
                "  `k3` int NOT NULL,\n" +
                "  `v` string NOT NULL\n" +
                ") ENGINE=OLAP\n" +
                "PRIMARY KEY(`k1`, `k2`, `k3`)\n" +
                "DISTRIBUTED BY HASH(`k1`) BUCKETS 3\n" +
                "PROPERTIES (\"replication_num\" = \"1\");");

        starRocksAssert.withTable("CREATE TABLE `pq_dup2` (\n" +
                "  `k1` int NOT NULL,\n" +
                "  `k2` int NOT NULL,\n" +
                "  `v` string NOT NULL\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(`k1`, `k2`)\n" +
                "DISTRIBUTED BY HASH(`k1`) BUCKETS 3\n" +
                "PROPERTIES (\"replication_num\" = \"1\");");

        starRocksAssert.withTable("CREATE TABLE `pq_dup4` (\n" +
                "  `k1` int NOT NULL,\n" +
                "  `k2` int NOT NULL,\n" +
                "  `k3` int NOT NULL,\n" +
                "  `k4` int NOT NULL,\n" +
                "  `v` string NOT NULL\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(`k1`, `k2`, `k3`, `k4`)\n" +
                "DISTRIBUTED BY HASH(`k1`) BUCKETS 3\n" +
                "PROPERTIES (\"replication_num\" = \"1\");");

        starRocksAssert.withTable("CREATE TABLE `pq_varchar` (\n" +
                "  `k1` varchar(32) NOT NULL,\n" +
                "  `v` string NOT NULL\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(`k1`)\n" +
                "DISTRIBUTED BY HASH(`k1`) BUCKETS 3\n" +
                "PROPERTIES (\"replication_num\" = \"1\");");

        starRocksAssert.withTable("CREATE TABLE `pq_str` (\n" +
                "  `k` varchar(10) NOT NULL,\n" +
                "  `v` varchar(20) NOT NULL\n" +
                ") ENGINE=OLAP\n" +
                "PRIMARY KEY(`k`)\n" +
                "DISTRIBUTED BY HASH(`k`) BUCKETS 1\n" +
                "PROPERTIES (\"replication_num\" = \"1\");");

        starRocksAssert.withTable("CREATE TABLE `pq_strdt` (\n" +
                "  `k` varchar(20) NOT NULL,\n" +
                "  `v` varchar(20) NOT NULL\n" +
                ") ENGINE=OLAP\n" +
                "PRIMARY KEY(`k`)\n" +
                "DISTRIBUTED BY HASH(`k`) BUCKETS 1\n" +
                "PROPERTIES (\"replication_num\" = \"1\");");

        starRocksAssert.withTable("CREATE TABLE `pq_dec` (\n" +
                "  `k` decimal(10,2) NOT NULL,\n" +
                "  `v` varchar(20) NOT NULL\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(`k`)\n" +
                "DISTRIBUTED BY HASH(`k`) BUCKETS 1\n" +
                "PROPERTIES (\"replication_num\" = \"1\");");

        starRocksAssert.withTable("CREATE TABLE `pq_date` (\n" +
                "  `k` date NOT NULL,\n" +
                "  `v` varchar(20) NOT NULL\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(`k`)\n" +
                "DISTRIBUTED BY HASH(`k`) BUCKETS 1\n" +
                "PROPERTIES (\"replication_num\" = \"1\");");

        starRocksAssert.withTable("CREATE TABLE `pq_datetime` (\n" +
                "  `k` datetime NOT NULL,\n" +
                "  `v` varchar(20) NOT NULL\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(`k`)\n" +
                "DISTRIBUTED BY HASH(`k`) BUCKETS 1\n" +
                "PROPERTIES (\"replication_num\" = \"1\");");

        starRocksAssert.withTable("CREATE TABLE `pq_stale` (\n" +
                "  `k1` int NOT NULL,\n" +
                "  `k2` int NOT NULL,\n" +
                "  `k3` int NOT NULL,\n" +
                "  `v` string NOT NULL\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(`k1`, `k2`, `k3`)\n" +
                "DISTRIBUTED BY HASH(`k1`) BUCKETS 3\n" +
                "PROPERTIES (\"replication_num\" = \"1\");");

        starRocksAssert.withTable("CREATE TABLE `pq_part` (\n" +
                "  `k1` int NOT NULL,\n" +
                "  `k2` int NOT NULL,\n" +
                "  `v` string NOT NULL\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(`k1`, `k2`)\n" +
                "PARTITION BY RANGE(`k1`) (\n" +
                "  PARTITION p1 VALUES [(\"1\"), (\"10\")),\n" +
                "  PARTITION p2 VALUES [(\"10\"), (\"20\"))\n" +
                ")\n" +
                "DISTRIBUTED BY HASH(`k2`) BUCKETS 3\n" +
                "PROPERTIES (\"replication_num\" = \"1\");");
    }

    @AfterAll
    public static void restoreAIConfiguration() {
        AIProviderTestUtil.setChatProperty("endpoint", oldEndpoint);
        AIProviderTestUtil.setChatProperty("model", oldModel);
        AIProviderTestUtil.setChatProperty("protocol", oldProvider);
    }

    @Test
    public void testOrdinaryPointQueryStillUsesPreparedPlanCache() throws Exception {
        PreparedQuery prepared = prepare("select v1 from tprimary where pk = ?");

        ExecPlan first = execute(prepared, bigint(1));
        ExecPlan second = execute(prepared, bigint(2));

        Assertions.assertAll(
                () -> Assertions.assertTrue(prepared.context().isCached()),
                () -> Assertions.assertSame(first.getPhysicalPlan(), second.getPhysicalPlan()),
                () -> Assertions.assertEquals(2, scanPredicateValue(second)));
    }

    @Test
    public void testCachedPointQueryRejectsParallelMode() throws Exception {
        SessionVariable saved = connectContext.getSessionVariable().clone();
        try {
            connectContext.getSessionVariable().setRangeScanExecutionMode("colocate");
            PreparedQuery prepared = prepare("select v1 from tprimary where pk = ?");
            ExecPlan cached = execute(prepared, bigint(1));
            Assertions.assertSame(cached.getPhysicalPlan(), execute(prepared, bigint(2)).getPhysicalPlan());
            Assertions.assertTrue(prepared.context().isCached());
            String before = cached.getExplainString(TExplainLevel.VERBOSE);

            connectContext.getSessionVariable().setRangeScanExecutionMode("parallel");
            SemanticException failure = Assertions.assertThrows(SemanticException.class,
                    () -> execute(prepared, bigint(3)));
            Assertions.assertTrue(failure.getMessage().contains("range_scan_execution_mode=parallel"));
            Assertions.assertTrue(failure.getMessage().contains("an aggregate is required"));
            Assertions.assertEquals(2, scanPredicateValue(cached));
            Assertions.assertEquals(before, cached.getExplainString(TExplainLevel.VERBOSE));
            Assertions.assertTrue(prepared.context().isCached());
            Assertions.assertSame(cached, prepared.context().getExecPlan());
            Assertions.assertTrue(connectContext.getSessionVariable().isParallelRangeScan());

            connectContext.getSessionVariable().setRangeScanExecutionMode("colocate");
            Assertions.assertSame(cached.getPhysicalPlan(), execute(prepared, bigint(4)).getPhysicalPlan());
            Assertions.assertEquals(4, scanPredicateValue(cached));
        } finally {
            connectContext.setSessionVariable(saved);
        }
    }

    @Test
    public void testCachedPointQueryRejectsGroupedMode() throws Exception {
        SessionVariable saved = connectContext.getSessionVariable().clone();
        try {
            connectContext.getSessionVariable().setRangeScanExecutionMode("colocate");
            PreparedQuery prepared = prepare("select v1 from tprimary where pk = ?");
            ExecPlan cached = execute(prepared, bigint(1));
            Assertions.assertSame(cached.getPhysicalPlan(), execute(prepared, bigint(2)).getPhysicalPlan());
            Assertions.assertTrue(prepared.context().isCached());

            connectContext.getSessionVariable().setRangeScanExecutionMode("grouped");
            SemanticException failure = Assertions.assertThrows(SemanticException.class,
                    () -> execute(prepared, bigint(3)));
            Assertions.assertTrue(failure.getMessage().contains("range_scan_execution_mode=grouped"));
            Assertions.assertTrue(failure.getMessage().contains("an aggregate is required"));
            Assertions.assertEquals(2, scanPredicateValue(cached));
            Assertions.assertTrue(connectContext.getSessionVariable().isGroupedRangeScan());

            connectContext.getSessionVariable().setRangeScanExecutionMode("colocate");
            Assertions.assertSame(cached.getPhysicalPlan(), execute(prepared, bigint(4)).getPhysicalPlan());
            Assertions.assertEquals(4, scanPredicateValue(cached));
        } finally {
            connectContext.setSessionVariable(saved);
        }
    }

    /**
     * A hit re-prunes partitions and tablets on the table the cached scan is bound to, without the meta lock. That
     * is fine for the private copy planning off snapshots binds it to, but cbo_use_lock_db plans on the live table
     * under the lock, and a cached plan would go on pruning that live table unlocked, racing a concurrent INSERT
     * OVERWRITE or partition change. Such a plan is not cached.
     */
    @Test
    public void testPointQueryPlannedOnTheLiveTableIsNotCached() throws Exception {
        boolean cboUseDBLock = connectContext.getSessionVariable().isCboUseDBLock();
        connectContext.getSessionVariable().setCboUseDBLock(true);
        try {
            PreparedQuery prepared = prepare("select v1 from tprimary where pk = ?");
            ExecPlan first = execute(prepared, bigint(1));
            ExecPlan second = execute(prepared, bigint(2));
            Assertions.assertAll(
                    () -> Assertions.assertFalse(prepared.context().isCached(),
                            "a plan bound to the live table was cached"),
                    () -> Assertions.assertNotSame(first.getPhysicalPlan(), second.getPhysicalPlan()),
                    () -> Assertions.assertEquals(2, scanPredicateValue(second)));
        } finally {
            connectContext.getSessionVariable().setCboUseDBLock(cboUseDBLock);
        }
    }

    @Test
    public void testCachedPointQueryScansACopyOfTheTable() throws Exception {
        PreparedQuery prepared = prepare("select v1 from tprimary where pk = ?");
        execute(prepared, bigint(1));
        ExecPlan hit = execute(prepared, bigint(2));
        Table live = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable("test", "tprimary");
        PhysicalOlapScanOperator scan = findPhysicalOperator(hit.getPhysicalPlan(), PhysicalOlapScanOperator.class);
        Assertions.assertAll(
                () -> Assertions.assertTrue(prepared.context().isCached()),
                () -> Assertions.assertEquals(live.getId(), scan.getTable().getId()),
                () -> Assertions.assertNotSame(live, scan.getTable(), "the cached plan scans the live table"));
    }

    /**
     * A hit rebuilds the scan ranges off the table copy the plan was first made from, without copying the table
     * again. The copy recorded the partitions' visible versions when it was taken, so that one plan reads one state
     * of the table; a hit still has to read the table as it is at that EXECUTE, not as it was at the first one.
     */
    @Test
    public void testCachedPointQueryReadsTheVersionThePartitionHasNow() throws Exception {
        starRocksAssert.withTable("CREATE TABLE `pq_version` (\n" +
                "  `pk` bigint NOT NULL,\n" +
                "  `v` int NULL\n" +
                ") ENGINE=OLAP\n" +
                "PRIMARY KEY(`pk`)\n" +
                "DISTRIBUTED BY HASH(`pk`) BUCKETS 1\n" +
                "PROPERTIES (\"replication_num\" = \"1\");");
        OlapTable live = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore().getTable("test", "pq_version");
        PhysicalPartition partition = live.getPartitions().iterator().next().getDefaultPhysicalPartition();
        // One load is visible, so the partition has data and is not pruned as empty.
        publish(partition, 2L);
        PreparedQuery prepared = prepare("select v from pq_version where pk = ?");
        ExecPlan first = execute(prepared, bigint(1));
        Assertions.assertEquals(2L, scanVersion(first, partition));

        // Another load becomes visible after the plan was cached.
        publish(partition, 3L);

        ExecPlan hit = execute(prepared, bigint(2));
        Assertions.assertAll(
                () -> Assertions.assertTrue(prepared.context().isCached()),
                () -> Assertions.assertSame(first.getPhysicalPlan(), hit.getPhysicalPlan()),
                () -> Assertions.assertEquals(3L, scanVersion(hit, partition),
                        "a hit read the partition at the version of the EXECUTE that cached the plan"));
    }

    private static void publish(PhysicalPartition partition, long version) {
        for (MaterializedIndex index : partition.getLatestMaterializedIndices(MaterializedIndex.IndexExtState.VISIBLE)) {
            for (Tablet tablet : index.getTablets()) {
                for (Replica replica : ((LocalTablet) tablet).getImmutableReplicas()) {
                    replica.updateVersion(version);
                }
            }
        }
        partition.setDataVersion(version);
        partition.updateVisibleVersion(version);
    }

    private static long scanVersion(ExecPlan plan, PhysicalPartition partition) {
        OlapScanNode scan = (OlapScanNode) plan.getScanNodes().get(0);
        Long version = scan.getScanPartitionVersions().get(partition.getId());
        Assertions.assertNotNull(version, "the scan did not read partition " + partition.getId() + ": "
                + scan.getScanPartitionVersions());
        return version;
    }

    @Test
    public void testProviderPreparedStatementRefreshesConfigurationAfterAlterAndRecreation() throws Exception {
        AIProviderMgr manager = GlobalStateMgr.getCurrentState().getAIProviderMgr();
        String name = "prepared_ai_provider";
        String originalId = manager.createProvider(name, AIProviderType.CHAT, Map.of(
                "endpoint", "https://models.example.test/v1/chat/completions",
                "model", "first-model", "api_key", "first-test-key", "timeout_ms", "1200"), "");
        PreparedQuery prepared = prepare(
                "select ai_complete(provider => '" + name
                        + "', model => 'explicit-model', prompt => ?) from tprimary where pk = ?");
        try {
            ExecPlan first = execute(prepared, new StringLiteral("first prompt"), bigint(1));
            TAIProvider firstConfiguration = preparedConfiguration(first).deepCopy();
            manager.alterProvider(name, Map.of("model", "second-model", "api_key", "second-test-key",
                    "endpoint", "https://altered.example.test/v1/chat/completions", "timeout_ms", "2400"), false);
            ExecPlan second = execute(prepared, new StringLiteral("second prompt"), bigint(2));
            TAIProvider secondConfiguration = preparedConfiguration(second).deepCopy();
            Assertions.assertFalse(prepared.context().isCached());
            Assertions.assertNotSame(first.getPhysicalPlan(), second.getPhysicalPlan());
            Assertions.assertEquals("first-model", preparedConfiguration(first).getParams().get("model"));
            Assertions.assertEquals("first-test-key", preparedConfiguration(first).getParams().get("api_key"));
            Assertions.assertEquals("1200", preparedConfiguration(first).getParams().get("timeout_ms"));
            Assertions.assertEquals("second-model", preparedConfiguration(second).getParams().get("model"));
            Assertions.assertEquals("second-test-key", preparedConfiguration(second).getParams().get("api_key"));
            Assertions.assertEquals("https://altered.example.test/v1/chat/completions",
                    preparedConfiguration(second).getParams().get("endpoint"));
            Assertions.assertEquals("2400", preparedConfiguration(second).getParams().get("timeout_ms"));

            manager.dropProvider(name, false);
            Assertions.assertThrows(SemanticException.class,
                    () -> execute(prepared, new StringLiteral("missing provider"), bigint(3)));
            String recreatedId = manager.createProvider(name, AIProviderType.CHAT,
                    Map.of("endpoint", "https://recreated.example.test/v1/chat/completions",
                            "model", "third-model", "api_key", "third-test-key"), "");
            ExecPlan third = execute(prepared, new StringLiteral("third prompt"), bigint(3));
            Assertions.assertFalse(prepared.context().isCached());
            Assertions.assertNotSame(second.getPhysicalPlan(), third.getPhysicalPlan());
            Assertions.assertNotEquals(originalId, recreatedId);
            Assertions.assertEquals("third-model", preparedConfiguration(third).getParams().get("model"));
            Assertions.assertEquals("third-test-key", preparedConfiguration(third).getParams().get("api_key"));
            Assertions.assertFalse(preparedConfiguration(third).getParams().containsKey("timeout_ms"));
            Assertions.assertEquals(firstConfiguration, preparedConfiguration(first));
            Assertions.assertEquals(secondConfiguration, preparedConfiguration(second));
        } finally {
            connectContext.removePreparedStmt(prepared.name());
            manager.dropProvider(name, true);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"ai_complete", "ai_embed"})
    public void testProviderSelectorMustBeKnownAtPrepareTime(String function) {
        boolean oldEnablePrepare = connectContext.getSessionVariable().isEnablePrepareStmt();
        connectContext.getSessionVariable().setEnablePrepareStmt(true);
        try {
            StatementBase statement = SqlParser.parseSingleStatement(
                    "prepare unresolved_provider from select " + function + "('prompt', ?, 'model')",
                    connectContext.getSessionVariable().getSqlMode());
            SemanticException error = Assertions.assertThrows(SemanticException.class,
                    () -> Analyzer.analyze(statement, connectContext));
            Assertions.assertTrue(error.getMessage().contains("Unknown parameter"), error.getMessage());
        } finally {
            connectContext.getSessionVariable().setEnablePrepareStmt(oldEnablePrepare);
        }
    }

    private static TAIProvider preparedConfiguration(ExecPlan plan) {
        List<Map<String, TAIProvider>> configurations = plan.getFragments().stream()
                .flatMap(fragment -> fragment.getPlanRoot().treeToThrift().getNodes().stream())
                .filter(node -> node.getNode_type() == TPlanNodeType.AI_PROJECT_NODE)
                .map(node -> node.getAi_project_node().getAi_provider_mapping()).toList();
        Assertions.assertFalse(configurations.isEmpty());
        TAIProvider configuration = configurations.get(0).values().iterator().next();
        configurations.forEach(configs -> {
            Assertions.assertEquals(Set.of(configs.values().iterator().next().getId()), configs.keySet());
            Assertions.assertEquals(configuration, configs.values().iterator().next());
        });
        return configuration;
    }

    @Test
    public void testPreparedDefaultProviderIsResolvedOnEachExecute() throws Exception {
        AIProviderMgr manager = GlobalStateMgr.getCurrentState().getAIProviderMgr();
        String previous = manager.getDefaultProvider(AIProviderType.CHAT).getName();
        String replacement = "prepared_default_replacement";
        manager.createProvider(replacement, AIProviderType.CHAT,
                Map.of("endpoint", "http://models.example.test/v1/chat/completions", "model", "replacement-model"), "");
        try {
            PreparedQuery prepared = prepare("select ai_complete(?) from tprimary where pk = ?");
            ExecPlan first = execute(prepared, new StringLiteral("prompt"), bigint(1));
            String firstModel = preparedConfiguration(first).getParams().get("model");
            manager.setDefaultProvider(replacement);
            ExecPlan second = execute(prepared, new StringLiteral("prompt"), bigint(1));
            Assertions.assertEquals("replacement-model", preparedConfiguration(second).getParams().get("model"));
            Assertions.assertEquals(firstModel, preparedConfiguration(first).getParams().get("model"));
            Assertions.assertFalse(prepared.context().isCached());
        } finally {
            manager.setDefaultProvider(previous);
            manager.dropProvider(replacement, true);
        }
    }

    @Test
    public void testAIPromptAndPointPredicateUseFreshPlans() throws Exception {
        assertAIPreparedStatementUsesFreshPlans("select ai_complete(?) from tprimary where pk = ?");
    }

    @Test
    public void testNestedAIPromptAndPointPredicateUseFreshPlans() throws Exception {
        assertAIPreparedStatementUsesFreshPlans(
                "select concat(ai_complete(?), '!') from tprimary where pk = ?");
    }

    private static void assertAIPreparedStatementUsesFreshPlans(String sql) throws Exception {
        PreparedQuery prepared = prepare(sql);

        ExecPlan first = execute(prepared, new StringLiteral("first prompt"), bigint(1));
        ExecPlan second = execute(prepared, new StringLiteral("second prompt"), bigint(2));

        Assertions.assertAll(
                () -> Assertions.assertFalse(prepared.context().isCached()),
                () -> Assertions.assertNotSame(first.getPhysicalPlan(), second.getPhysicalPlan()),
                () -> Assertions.assertEquals("first prompt", aiPrompt(first)),
                () -> Assertions.assertEquals(1, scanPredicateValue(first)),
                () -> Assertions.assertEquals("second prompt", aiPrompt(second)),
                () -> Assertions.assertEquals(2, scanPredicateValue(second)));
    }

    @Test
    public void testComparisonSemanticsHoldAcrossKeyAndParameterTypes() throws Exception {
        assertCachedPlanMatchesFreshPlan("select v from pq_dec where k = ?",
                () -> List.of(new DecimalLiteral("1.00")),
                () -> List.of(new DecimalLiteral("1.005")),
                () -> List.of(intLit(1)),
                () -> List.of(new StringLiteral("1.00")),
                () -> List.of(doubleLit(1.0)));
        assertCachedPlanMatchesFreshPlan("select v from pq_date where k = ?",
                () -> List.of(new DateLiteral(2020, 1, 1)),
                () -> List.of(new DateLiteral(2020, 1, 2, 3, 4, 5, 0)),
                () -> List.of(new StringLiteral("2020-01-03")),
                () -> List.of(intLit(20200104)));
        assertCachedPlanMatchesFreshPlan("select v from pq_datetime where k = ?",
                () -> List.of(new DateLiteral(2020, 1, 1, 2, 3, 4, 0)),
                () -> List.of(new DateLiteral(2020, 1, 2)),
                () -> List.of(new StringLiteral("2020-01-03 01:02:03")));
    }

    @Test
    public void testDateParameterOnVarcharKeyDoesNotKeepStringComparison() throws Exception {
        assertCachedPlanMatchesFreshPlan("select v from pq_strdt where k = ?",
                () -> List.of(new StringLiteral("2020-01-02")),
                () -> List.of(new DateLiteral(2020, 1, 2)),
                () -> List.of(new StringLiteral("2020-01-02")),
                () -> List.of(new DateLiteral(2020, 1, 2, 3, 4, 5, 0)));
    }

    @Test
    public void testFloatingParameterOnVarcharKeyDoesNotKeepStringComparison() throws Exception {
        assertCachedPlanMatchesFreshPlan("select v from pq_str where k = ?",
                () -> List.of(new StringLiteral("1")),
                () -> List.of(doubleLit(1.0)),
                () -> List.of(new StringLiteral("1")));
    }

    @Test
    public void testExactNumericParameterOnVarcharKeyStillRebinds() throws Exception {
        assertCachedPlanMatchesFreshPlan("select v from pq_str where k = ?",
                () -> List.of(new StringLiteral("1")),
                () -> List.of(intLit(1)),
                () -> List.of(new DecimalLiteral("1")));
    }

    // the common JDBC shape: numeric key columns, every parameter sent as a string. Planning folds the string into
    // the column type and casts nothing, so these must keep hitting the cache
    @Test
    public void testStringParameterOnIntegerKeyStillRebinds() throws Exception {
        String sql = "select v from pq_dup3 where k1 = ? and k2 = ? and k3 = ?";
        PreparedQuery prepared = prepare(sql);
        ExecPlan first = execute(prepared, List.of(intLit(1), intLit(2), intLit(3)));
        List<Expr> strings = List.of(new StringLiteral("4"), new StringLiteral("5"), new StringLiteral("6"));
        ExecPlan second = execute(prepared, strings);
        Map<String, String> fresh = scanBindings(execute(prepare(sql),
                List.of(new StringLiteral("4"), new StringLiteral("5"), new StringLiteral("6"))));

        Assertions.assertAll(
                () -> Assertions.assertTrue(prepared.context().isCached()),
                () -> Assertions.assertSame(first.getPhysicalPlan(), second.getPhysicalPlan()),
                () -> Assertions.assertEquals(Map.of("k1", "4", "k2", "5", "k3", "6"), scanBindings(second)),
                () -> Assertions.assertEquals(fresh, scanBindings(second)));
    }

    @Test
    public void testThreeKeyPointQueryRebindsEveryParameter() throws Exception {
        for (String table : List.of("pq_dup3", "pq_pk3")) {
            assertCachedPlanMatchesFreshPlan("select v from " + table + " where k1 = ? and k2 = ? and k3 = ?",
                    () -> List.of(intLit(1), intLit(2), intLit(3)),
                    () -> List.of(intLit(4), intLit(5), intLit(6)),
                    () -> List.of(intLit(1), intLit(2), intLit(3)),
                    () -> List.of(intLit(7), intLit(8), intLit(9)));
        }
    }

    @Test
    public void testFourKeysBoundWhenPredicateOrderDiffersFromKeyOrder() throws Exception {
        assertCachedPlanMatchesFreshPlan("select v from pq_dup4 where k3 = ? and k1 = ? and k4 = ? and k2 = ?",
                () -> List.of(intLit(3), intLit(1), intLit(4), intLit(2)),
                () -> List.of(intLit(30), intLit(10), intLit(40), intLit(20)),
                () -> List.of(intLit(3), intLit(1), intLit(4), intLit(2)));
    }

    @Test
    public void testParameterOnTheLeftOfEqualityStillBindsByColumn() throws Exception {
        assertCachedPlanMatchesFreshPlan("select v from pq_dup3 where ? = k1 and ? = k2 and ? = k3",
                () -> List.of(intLit(1), intLit(2), intLit(3)),
                () -> List.of(intLit(4), intLit(5), intLit(6)));
    }

    @Test
    public void testFractionalParameterIsNotTruncatedOntoAnIntKey() throws Exception {
        PreparedQuery prepared = prepare("select v from pq_dup3 where k1 = ? and k2 = ? and k3 = ?");
        execute(prepared, List.of(intLit(1), intLit(2), intLit(3)));

        List<Expr> fractional = List.of(doubleLit(1.9), intLit(2), intLit(3));
        ExecPlan second = execute(prepared, fractional);
        ExecPlan fresh = execute(prepare("select v from pq_dup3 where k1 = ? and k2 = ? and k3 = ?"),
                List.of(doubleLit(1.9), intLit(2), intLit(3)));

        Assertions.assertAll(
                () -> Assertions.assertNotEquals("1", scanBindings(second).get("k1")),
                () -> Assertions.assertEquals(scanBindings(fresh), scanBindings(second)));
    }

    @Test
    public void testNullParameterDoesNotMatchTheStringNull() throws Exception {
        PreparedQuery prepared = prepare("select v from pq_varchar where k1 = ?");
        execute(prepared, new StringLiteral("abc"));

        ExecPlan second = execute(prepared, new NullLiteral());
        ExecPlan fresh = execute(prepare("select v from pq_varchar where k1 = ?"), List.of(new NullLiteral()));

        Assertions.assertAll(
                // k1 = NULL matches nothing, so planning folds the query away; the old code bound the string 'NULL'
                () -> Assertions.assertFalse(second.getPhysicalPlan().getOp() instanceof PhysicalOlapScanOperator,
                        "expected the NULL parameter to leave no scan"),
                () -> Assertions.assertEquals(fresh.getExplainString(TExplainLevel.NORMAL),
                        second.getExplainString(TExplainLevel.NORMAL)));
    }

    @Test
    public void testRejectedRebindLeavesTheCachedPredicateUntouched() throws Exception {
        PreparedQuery prepared = prepare("select v from pq_dup3 where k1 = ? and k2 = ? and k3 = ?");
        execute(prepared, List.of(intLit(1), intLit(2), intLit(3)));
        ExecPlan cachedPlan = prepared.context().getExecPlan();

        execute(prepared, List.of(intLit(4), intLit(5), doubleLit(6.5)));

        Assertions.assertEquals(Map.of("k1", "1", "k2", "2", "k3", "3"), logicalFilterBindings(cachedPlan));
    }

    @Test
    public void testSelectLimitSessionVariableKeepsThePlanOutOfTheCache() throws Exception {
        long oldLimit = connectContext.getSessionVariable().getSqlSelectLimit();
        connectContext.getSessionVariable().setSqlSelectLimit(100);
        try {
            PreparedQuery prepared = prepare("select v from pq_dup3 where k1 = ? and k2 = ? and k3 = ?");
            execute(prepared, List.of(intLit(1), intLit(2), intLit(3)));
            ExecPlan second = execute(prepared, List.of(intLit(4), intLit(5), intLit(6)));

            Assertions.assertAll(
                    () -> Assertions.assertFalse(prepared.context().isCached()),
                    () -> Assertions.assertEquals(Map.of("k1", "4", "k2", "5", "k3", "6"), scanBindings(second)));
        } finally {
            connectContext.getSessionVariable().setSqlSelectLimit(oldLimit);
        }
    }

    @Test
    public void testSelectLimitSetAfterCachingForcesFullPlanning() throws Exception {
        String sql = "select v from pq_dup3 where k1 = ? and k2 = ? and k3 = ?";
        PreparedQuery prepared = prepare(sql);
        execute(prepared, List.of(intLit(1), intLit(2), intLit(3)));
        Assertions.assertTrue(prepared.context().isCached());

        long oldLimit = connectContext.getSessionVariable().getSqlSelectLimit();
        connectContext.getSessionVariable().setSqlSelectLimit(1);
        try {
            ExecPlan second = execute(prepared, List.of(intLit(4), intLit(5), intLit(6)));
            ExecPlan fresh = execute(prepare(sql), List.of(intLit(4), intLit(5), intLit(6)));

            Assertions.assertAll(
                    () -> Assertions.assertFalse(prepared.context().isCached()),
                    () -> Assertions.assertEquals(Map.of("k1", "4", "k2", "5", "k3", "6"), scanBindings(second)),
                    // the behaviour under review: the plan handed back bounds the result to the session limit
                    () -> Assertions.assertEquals(1L, physicalLimit(second)),
                    () -> Assertions.assertEquals(physicalLimit(fresh), physicalLimit(second)));
        } finally {
            connectContext.getSessionVariable().setSqlSelectLimit(oldLimit);
        }
    }

    @Test
    public void testSelectLimitClearedAfterExecuteLeavesNoStaleLimit() throws Exception {
        long oldLimit = connectContext.getSessionVariable().getSqlSelectLimit();
        String sql = "select v from pq_dup3 where k1 = ? and k2 = ? and k3 = ?";
        try {
            PreparedQuery limitFirst = prepare(sql);
            connectContext.getSessionVariable().setSqlSelectLimit(10);
            ExecPlan underLimit = execute(limitFirst, List.of(intLit(1), intLit(2), intLit(3)));

            PreparedQuery cachedFirst = prepare(sql);
            connectContext.getSessionVariable().setSqlSelectLimit(SessionVariable.DEFAULT_SELECT_LIMIT);
            execute(cachedFirst, List.of(intLit(1), intLit(2), intLit(3)));
            connectContext.getSessionVariable().setSqlSelectLimit(10);
            ExecPlan afterGate = execute(cachedFirst, List.of(intLit(2), intLit(3), intLit(4)));

            // the limit lands above the filter, so the shape check keeps a limit-bearing plan out of the cache
            Assertions.assertAll(
                    () -> Assertions.assertEquals(10L, physicalLimit(underLimit)),
                    () -> Assertions.assertFalse(limitFirst.context().isCached()),
                    () -> Assertions.assertNull(limitFirst.context().getExecPlan()),
                    () -> Assertions.assertEquals(10L, physicalLimit(afterGate)),
                    () -> Assertions.assertFalse(cachedFirst.context().isCached()),
                    () -> Assertions.assertNull(cachedFirst.context().getExecPlan()));

            connectContext.getSessionVariable().setSqlSelectLimit(SessionVariable.DEFAULT_SELECT_LIMIT);
            ExecPlan clearedLimitFirst = execute(limitFirst, List.of(intLit(4), intLit(5), intLit(6)));
            ExecPlan clearedCachedFirst = execute(cachedFirst, List.of(intLit(4), intLit(5), intLit(6)));
            ExecPlan fresh = execute(prepare(sql), List.of(intLit(4), intLit(5), intLit(6)));

            Assertions.assertAll(
                    () -> Assertions.assertEquals(Operator.DEFAULT_LIMIT, physicalLimit(fresh)),
                    () -> Assertions.assertEquals(Operator.DEFAULT_LIMIT, physicalLimit(clearedLimitFirst)),
                    () -> Assertions.assertEquals(Operator.DEFAULT_LIMIT, physicalLimit(clearedCachedFirst)),
                    () -> Assertions.assertEquals(scanBindings(fresh), scanBindings(clearedLimitFirst)),
                    () -> Assertions.assertEquals(scanBindings(fresh), scanBindings(clearedCachedFirst)),
                    // the gate only suspends caching: a statement that met it is eligible again once cleared
                    () -> Assertions.assertTrue(limitFirst.context().isCached()),
                    () -> Assertions.assertTrue(cachedFirst.context().isCached()));
        } finally {
            connectContext.getSessionVariable().setSqlSelectLimit(oldLimit);
        }
    }

    @Test
    public void testWindowFunctionKeepsThePlanOutOfTheCache() throws Exception {
        PreparedQuery prepared =
                prepare("select v, row_number() over () from pq_dup3 where k1 = ? and k2 = ? and k3 = ?");
        execute(prepared, List.of(intLit(1), intLit(2), intLit(3)));
        ExecPlan second = execute(prepared, List.of(intLit(4), intLit(5), intLit(6)));

        Assertions.assertAll(
                () -> Assertions.assertFalse(prepared.context().isCached()),
                () -> Assertions.assertEquals(Map.of("k1", "4", "k2", "5", "k3", "6"), scanBindings(second)));
    }

    @Test
    public void testAlwaysEmptyResultKeepsThePlanOutOfTheCache() throws Exception {
        PreparedQuery prepared = prepare("select v from pq_varchar where k1 = ?");
        ExecPlan first = execute(prepared, new NullLiteral());

        Assertions.assertAll(
                () -> Assertions.assertFalse(first.getPhysicalPlan().getOp() instanceof PhysicalOlapScanOperator),
                () -> Assertions.assertFalse(prepared.context().isCached()));
    }

    @Test
    public void testRejectedPlanIsReportedInTheDebugLog() throws Exception {
        ReasonAppender appender = new ReasonAppender();
        Logger planner = (Logger) LogManager.getLogger(PrepareStmtPlanner.class);
        Level oldLevel = planner.getLevel();
        appender.start();
        planner.addAppender(appender);
        Configurator.setLevel(PrepareStmtPlanner.class.getName(), Level.DEBUG);
        try {
            PreparedQuery prepared = prepare("select ?, v from pq_dup3 where k1 = ? and k2 = ? and k3 = ?");
            execute(prepared, List.of(intLit(7), intLit(1), intLit(2), intLit(3)));
        } finally {
            Configurator.setLevel(PrepareStmtPlanner.class.getName(), oldLevel);
            planner.removeAppender(appender);
            appender.stop();
        }

        Assertions.assertTrue(appender.messages.stream().anyMatch(m -> m.contains("parameters appear in the predicate")),
                "expected a debug line naming the reason, got " + appender.messages);
    }

    @Test
    public void testParameterInSelectListKeepsThePlanOutOfTheCache() throws Exception {
        PreparedQuery prepared = prepare("select ?, v from pq_dup3 where k1 = ? and k2 = ? and k3 = ?");
        execute(prepared, List.of(intLit(7), intLit(1), intLit(2), intLit(3)));
        ExecPlan second = execute(prepared, List.of(intLit(8), intLit(4), intLit(5), intLit(6)));

        Assertions.assertAll(
                () -> Assertions.assertFalse(prepared.context().isCached()),
                () -> Assertions.assertTrue(planConstants(second).contains("8"),
                        "select list parameter stuck at its first value: " + planConstants(second)),
                () -> Assertions.assertEquals(Map.of("k1", "4", "k2", "5", "k3", "6"), scanBindings(second)));
    }

    @Test
    public void testRepeatedEqualityOnOneColumnIsNotAPointQuery() throws Exception {
        PreparedQuery prepared = prepare("select v from pq_dup3 where k1 = ? and k1 = ? and k2 = ? and k3 = ?");
        execute(prepared, List.of(intLit(1), intLit(1), intLit(2), intLit(3)));
        execute(prepared, List.of(intLit(4), intLit(4), intLit(5), intLit(6)));

        Assertions.assertFalse(prepared.context().isCached());
    }

    @Test
    public void testLimitInAndOrPredicatesAreNotPointQueries() throws Exception {
        List<String> queries = List.of(
                "select v from pq_dup3 where k1 = ? and k2 = ? and k3 = ? limit 1",
                "select v from pq_dup3 where k1 in (?) and k2 = ? and k3 = ?",
                "select v from pq_dup3 where (k1 = ? or k2 = ?) and k3 = ?");
        for (String query : queries) {
            PreparedQuery prepared = prepare(query);
            execute(prepared, List.of(intLit(1), intLit(2), intLit(3)));
            execute(prepared, List.of(intLit(4), intLit(5), intLit(6)));
            Assertions.assertFalse(prepared.context().isCached(), query);
        }
    }

    @Test
    public void testSchemaChangeToAnUncacheablePlanClearsTheStaleCache() throws Exception {
        PreparedQuery prepared = prepare("select v from pq_stale where k1 = ? and k2 = ? and k3 = ?");
        execute(prepared, List.of(intLit(1), intLit(2), intLit(3)));
        Assertions.assertTrue(prepared.context().isCached());

        OlapTable table = getOlapTable("pq_stale");
        // stamp it the way production does: OptimisticVersion compares this field against its own nanoTime clock
        table.lastSchemaUpdateTime.set(OptimisticVersion.generate());
        long oldLimit = connectContext.getSessionVariable().getSqlSelectLimit();
        connectContext.getSessionVariable().setSqlSelectLimit(100);
        try {
            execute(prepared, List.of(intLit(4), intLit(5), intLit(6)));
        } finally {
            connectContext.getSessionVariable().setSqlSelectLimit(oldLimit);
        }

        Assertions.assertAll(
                () -> Assertions.assertFalse(prepared.context().isCached()),
                () -> Assertions.assertNull(prepared.context().getExecPlan()));
    }

    @Test
    public void testOneAndTwoKeyPointQueriesKeepUsingTheCache() throws Exception {
        assertStaysCached("select v1 from tprimary where pk = ?",
                List.of(bigint(1)), List.of(bigint(2)));
        assertStaysCached("select v from pq_dup2 where k1 = ? and k2 = ?",
                List.of(intLit(1), intLit(2)), List.of(intLit(4), intLit(5)));
    }

    @Test
    public void testWiderIntegerParameterStillRebinds() throws Exception {
        PreparedQuery prepared = prepare("select v1 from tprimary where pk = ?");
        ExecPlan first = execute(prepared, bigint(1));
        ExecPlan second = execute(prepared, intLit(2));

        Assertions.assertAll(
                () -> Assertions.assertTrue(prepared.context().isCached()),
                () -> Assertions.assertSame(first.getPhysicalPlan(), second.getPhysicalPlan()),
                () -> Assertions.assertEquals(2, scanPredicateValue(second)));
    }

    @Test
    public void testPartitionedPointQueryRebindsAcrossPartitions() throws Exception {
        PreparedQuery prepared = prepare("select v from pq_part where k1 = ? and k2 = ?");
        ExecPlan first = execute(prepared, List.of(intLit(5), intLit(1)));
        ExecPlan second = execute(prepared, List.of(intLit(15), intLit(1)));
        ExecPlan fresh = execute(prepare("select v from pq_part where k1 = ? and k2 = ?"),
                List.of(intLit(15), intLit(1)));

        Assertions.assertAll(
                () -> Assertions.assertTrue(prepared.context().isCached()),
                () -> Assertions.assertSame(first.getPhysicalPlan(), second.getPhysicalPlan()),
                () -> Assertions.assertEquals(Map.of("k1", "15", "k2", "1"), scanBindings(second)),
                () -> Assertions.assertEquals(fresh.getExplainString(TExplainLevel.NORMAL),
                        second.getExplainString(TExplainLevel.NORMAL)));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("tableChanges")
    public void testCachedPointQueryFollowsTheTable(String name, String layout, List<String> setUp, String select,
                                                    TableChange change) throws Exception {
        starRocksAssert.withTable("CREATE TABLE `pq_change` (\n" +
                "  `k1` int NOT NULL,\n" +
                "  `k2` int NOT NULL,\n" +
                "  `v` string NOT NULL,\n" +
                "  `w` string NOT NULL\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(`k1`, `k2`)\n" +
                layout + "\n" +
                "PROPERTIES (\"replication_num\" = \"1\");");
        try {
            for (String sql : setUp) {
                starRocksAssert.alterTable(sql);
            }
            publishAllPartitions("pq_change");
            LocalMetastore metastore = GlobalStateMgr.getCurrentState().getLocalMetastore();
            String query = select + " where k1 = ? and k2 = ?";
            PreparedQuery cached = prepare(query);
            execute(cached, List.of(intLit(5), intLit(1)));
            Assertions.assertTrue(cached.context().isCached());

            new MockUp<StatementPlanner>() {
                @Mock
                public ExecPlan plan(Invocation invocation, StatementBase stmt, ConnectContext session) throws Exception {
                    ExecPlan plan = invocation.proceed();
                    if (invocation.getInvocationIndex() == 0) {
                        change.apply(metastore, metastore.getDb("test"), getOlapTable("pq_change"));
                    }
                    return plan;
                }
            };
            PreparedQuery justPlanned = prepare(query);
            execute(justPlanned, List.of(intLit(5), intLit(1)));
            Assertions.assertTrue(justPlanned.context().isCached());
            publishAllPartitions("pq_change");

            Set<Long> live = getOlapTable("pq_change").getAllPhysicalPartitions().stream()
                    .flatMap(p -> p.getLatestMaterializedIndices(MaterializedIndex.IndexExtState.VISIBLE).stream())
                    .flatMap(index -> index.getTablets().stream()).map(Tablet::getId).collect(Collectors.toSet());
            for (PreparedQuery prepared : List.of(cached, justPlanned)) {
                List<Long> found = new ArrayList<>();
                for (long k1 : new long[] {5, 15, 25}) {
                    ExecPlan actual = execute(prepared, List.of(intLit(k1), intLit(1)));
                    ExecPlan expected = execute(prepare(query), List.of(intLit(k1), intLit(1)));
                    Assertions.assertTrue(tablets(actual).containsAll(tablets(expected)),
                            "k1 = " + k1 + " reads " + tablets(actual) + " and not " + tablets(expected));
                    Assertions.assertTrue(live.containsAll(tablets(actual)),
                            "k1 = " + k1 + " reads " + tablets(actual) + ", the table has " + live);
                    if (!tablets(expected).isEmpty()) {
                        Assertions.assertEquals(columns(expected), columns(actual));
                        found.add(k1);
                    }
                }
                Assertions.assertFalse(found.isEmpty());

                ExecPlan cachedAgain = execute(prepared, List.of(intLit(found.get(0)), intLit(1)));
                ExecPlan hit = execute(prepared, List.of(intLit(found.get(0)), intLit(2)));
                Assertions.assertSame(cachedAgain.getPhysicalPlan(), hit.getPhysicalPlan(), "the cache is not used any more");
            }
        } finally {
            starRocksAssert.dropTable("pq_change");
        }
    }

    private static Stream<Arguments> tableChanges() {
        String ranges = "PARTITION BY RANGE(`k1`) (\n" +
                "  PARTITION p1 VALUES [(\"1\"), (\"10\")),\n" +
                "  PARTITION p2 VALUES [(\"10\"), (\"20\"))\n" +
                ")\n" +
                "DISTRIBUTED BY HASH(`k2`) BUCKETS 3";
        String temporary = "alter table pq_change add temporary partition tp1 values [(\"1\"), (\"10\"))";
        String select = "select v from pq_change";
        return Stream.of(
                change("TRUNCATE TABLE", ranges, List.of(), select,
                        (metastore, db, table) -> starRocksAssert.ddl("truncate table pq_change")),
                change("a new table takes the name", ranges, List.of(), select,
                        (metastore, db, table) -> {
                            starRocksAssert.ddl("create table pq_new like pq_change");
                            starRocksAssert.ddl("alter table pq_change swap with pq_new");
                            starRocksAssert.ddl("drop table pq_new force");
                        }),
                change("TRUNCATE of one partition", ranges, List.of(), select,
                        (metastore, db, table) ->
                                starRocksAssert.ddl("truncate table pq_change partition(p1)")),
                change("a load creates a partition", ranges, List.of(), select,
                        (metastore, db, table) -> alterWithoutSchemaUpdateTime(metastore, db, table,
                                "alter table pq_change add partition p3 values [(\"20\"), (\"30\"))")),
                change("a background job drops a partition", ranges, List.of(), select,
                        (metastore, db, table) -> alterWithoutSchemaUpdateTime(metastore, db, table,
                                "alter table pq_change drop partition p1 force")),
                change("replay of REPLACE PARTITION", ranges, List.of(temporary), select,
                        (metastore, db, table) -> metastore.replayReplaceTempPartition(
                                new ReplacePartitionOperationLog(db.getId(), table.getId(), List.of("p1"), List.of("tp1"),
                                        true, false, false))),
                change("replay of RENAME PARTITION", ranges, List.of(), select + " partition(p1)",
                        (metastore, db, table) -> {
                            metastore.replayRenamePartition(
                                    TableInfo.createForPartitionRename(db.getId(), table.getId(),
                                            table.getPartition("p1").getId(), "p3"));
                            metastore.replayRenamePartition(
                                    TableInfo.createForPartitionRename(db.getId(), table.getId(),
                                            table.getPartition("p2").getId(), "p1"));
                        }),
                change("replay of RENAME COLUMN", ranges, List.of(), select,
                        (metastore, db, table) -> {
                            metastore.replayRenameColumn(new ColumnRenameInfo(db.getId(), table.getId(), "v", "x"));
                            metastore.replayRenameColumn(new ColumnRenameInfo(db.getId(), table.getId(), "w", "v"));
                        }),
                change("a temporary partition is dropped and added again", ranges, List.of(temporary),
                        select + " temporary partition(tp1)",
                        (metastore, db, table) -> {
                            alterWithoutSchemaUpdateTime(metastore, db, table,
                                    "alter table pq_change drop temporary partition tp1");
                            alterWithoutSchemaUpdateTime(metastore, db, table, temporary);
                        }),
                change("a load adds a physical partition", "DISTRIBUTED BY RANDOM BUCKETS 2", List.of(), select,
                        (metastore, db, table) -> metastore.addSubPartitions(db, table,
                                table.getPartitions().iterator().next(), 1, WarehouseManager.DEFAULT_RESOURCE)));
    }

    private static Arguments change(String name, String layout, List<String> setUp, String select, TableChange change) {
        return Arguments.of(name, layout, setUp, select, change);
    }

    private static void alterWithoutSchemaUpdateTime(LocalMetastore metastore, Database db, OlapTable table, String sql)
            throws Exception {
        AlterTableStmt stmt = (AlterTableStmt) UtFrameUtils.parseStmtWithNewParser(sql, connectContext);
        AlterClause clause = stmt.getAlterClauseList().get(0);
        if (clause instanceof DropPartitionClause) {
            metastore.dropPartition(db, table, (DropPartitionClause) clause);
        } else {
            metastore.addPartitions(connectContext, db, table.getName(), (AddPartitionClause) clause);
        }
    }

    @Test
    public void testHitWhileTheTableIsSwapped() throws Exception {
        starRocksAssert.withTable("CREATE TABLE `pq_swapped` (`k` int NOT NULL, `v` string NOT NULL) DUPLICATE KEY(`k`)\n" +
                "DISTRIBUTED BY HASH(`k`) BUCKETS 3 PROPERTIES (\"replication_num\" = \"1\");");
        PreparedQuery prepared = prepare("select v from pq_swapped where k = ?");
        execute(prepared, intLit(5));
        Assertions.assertTrue(prepared.context().isCached());

        new MockUp<MetadataMgr>() {
            @Mock
            public Table getTable(Invocation invocation, ConnectContext context, String catalog, String db, String table) {
                boolean unlockedCheckOfTheHit = invocation.getInvocationIndex() == 0;
                return unlockedCheckOfTheHit ? null : invocation.proceed();
            }
        };
        Assertions.assertEquals(Map.of("k", "6"), scanBindings(execute(prepared, intLit(6))));

        starRocksAssert.dropTable("pq_swapped");
        Assertions.assertThrows(SemanticException.class, () -> execute(prepared, intLit(7)));
    }

    @Test
    public void testHitReadsNoPartitionNamesOfTheLiveTable() throws Exception {
        PreparedQuery prepared = prepare("select v from pq_part partition(p1) where k1 = ? and k2 = ?");
        execute(prepared, List.of(intLit(5), intLit(1)));
        Assertions.assertTrue(prepared.context().isCached());

        OlapTable live = getOlapTable("pq_part");
        new MockUp<OlapTable>() {
            @Mock
            public Partition getPartition(Invocation invocation, String partitionName, boolean isTempPartition) {
                Assertions.assertNotSame(live, invocation.getInvokedInstance(), "a hit has no lock");
                return invocation.proceed();
            }
        };
        Assertions.assertEquals(Map.of("k1", "6", "k2", "1"),
                scanBindings(execute(prepared, List.of(intLit(6), intLit(1)))));
    }

    @Test
    public void testSchemaChangeInTheInstantThePlanningStarts() throws Exception {
        PreparedQuery prepared = prepare("select v from pq_part where k1 = ? and k2 = ?");
        List<Expr> params = List.of(intLit(5), intLit(1));
        ExecPlan plan = execute(prepared, params);
        OlapTable snapshot = (OlapTable) ((PhysicalOlapScanOperator) plan.getPhysicalPlan().getOp()).getTable();
        QueryStatement query = (QueryStatement) prepared.statement().assignValues(params);
        long schemaChange = getOlapTable("pq_part").lastSchemaUpdateTime.get();

        prepared.context().cachePlan(plan, snapshot, schemaChange);
        Assertions.assertTrue(prepared.context().needReAnalyze(query, connectContext));
        prepared.context().cachePlan(plan, snapshot, schemaChange + 1);
        Assertions.assertFalse(prepared.context().needReAnalyze(query, connectContext));
    }

    private void publishAllPartitions(String table) {
        for (PhysicalPartition partition : getOlapTable(table).getAllPhysicalPartitions()) {
            publish(partition, partition.getVisibleVersion() + 1);
        }
    }

    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {
            "select a from pq_rollup where k = ?",
            "select a from small [_SYNC_MV_] where k = ?",
            "select b from pq_rollup tablet(%d) where k = ?",
            "select b from pq_rollup where k = ? into outfile \"file:///tmp/pq_\" format as csv"})
    public void testPlanThatAHitCannotCompleteIsNotCached(String template) throws Exception {
        starRocksAssert.withTable("CREATE TABLE `pq_rollup` (\n" +
                "  `k` int NOT NULL,\n" +
                "  `a` varchar(20) NULL,\n" +
                "  `b` varchar(200) NULL,\n" +
                "  `c` varchar(200) NULL\n" +
                ") ENGINE=OLAP\n" +
                "DUPLICATE KEY(`k`)\n" +
                "DISTRIBUTED BY HASH(`k`) BUCKETS 3\n" +
                "ROLLUP (`small` (`k`, `a`) DUPLICATE KEY (`k`))\n" +
                "PROPERTIES (\"replication_num\" = \"1\");");
        try {
            publishAllPartitions("pq_rollup");
            String query = String.format(template, getOlapTable("pq_rollup").getPartitions().iterator().next()
                    .getDefaultPhysicalPartition().getQueryableBaseIndex().getTablets().get(0).getId());
            PreparedQuery prepared = prepare(query);
            for (long k = 1; k <= 6; k++) {
                Assertions.assertEquals(tablets(execute(prepare(query), intLit(k))), tablets(execute(prepared, intLit(k))),
                        "k = " + k);
            }
            Assertions.assertFalse(prepared.context().isCached());

            PreparedQuery readsTheTable = prepare("select b from pq_rollup where k = ?");
            execute(readsTheTable, intLit(1));
            Assertions.assertTrue(readsTheTable.context().isCached());
        } finally {
            starRocksAssert.dropTable("pq_rollup");
        }
    }

    @Test
    public void testFloatingPointParameterFallsBackToFullPlanning() throws Exception {
        PreparedQuery prepared = prepare("select v from pq_dup3 where k1 = ? and k2 = ? and k3 = ?");
        execute(prepared, List.of(intLit(1), intLit(2), intLit(3)));

        ExecPlan withFloat = execute(prepared, List.of(floatLit(2.0), intLit(2), intLit(3)));
        ExecPlan fresh = execute(prepare("select v from pq_dup3 where k1 = ? and k2 = ? and k3 = ?"),
                List.of(floatLit(2.0), intLit(2), intLit(3)));
        ExecPlan backToInts = execute(prepared, List.of(intLit(4), intLit(5), intLit(6)));

        Assertions.assertAll(
                () -> Assertions.assertEquals(scanBindings(fresh), scanBindings(withFloat)),
                () -> Assertions.assertEquals(Map.of("k1", "4", "k2", "5", "k3", "6"), scanBindings(backToInts)),
                () -> Assertions.assertTrue(prepared.context().isCached()));
    }

    private static PreparedQuery prepare(String query) throws Exception {
        String name = "prepared_" + NEXT_STMT_ID.incrementAndGet();
        boolean oldEnablePrepare = connectContext.getSessionVariable().isEnablePrepareStmt();
        connectContext.getSessionVariable().setEnablePrepareStmt(true);
        try {
            PrepareStmt stmt = (PrepareStmt) UtFrameUtils.parseStmtWithNewParser(
                    "prepare " + name + " from " + query, connectContext);
            PrepareStmtContext context = new PrepareStmtContext(stmt, connectContext, null);
            connectContext.putPreparedStmt(name, context);
            return new PreparedQuery(name, stmt, context);
        } finally {
            connectContext.getSessionVariable().setEnablePrepareStmt(oldEnablePrepare);
        }
    }

    private static ExecPlan execute(PreparedQuery prepared, Expr... values) {
        return execute(prepared, List.of(values));
    }

    private static ExecPlan execute(PreparedQuery prepared, List<Expr> params) {
        connectContext.setQueryId(UUIDUtil.genUUID());
        connectContext.setExecutionId(UUIDUtil.toTUniqueId(connectContext.getQueryId()));
        connectContext.setThreadLocalInfo();

        ExecuteStmt executeStmt = new ExecuteStmt(prepared.name(), params);
        Analyzer.analyze(executeStmt, connectContext);
        StatementBase assigned = prepared.statement().assignValues(params);
        return PrepareStmtPlanner.plan(executeStmt, assigned, connectContext);
    }

    private static IntLiteral bigint(long value) {
        return new IntLiteral(value, IntegerType.BIGINT);
    }

    private static IntLiteral intLit(long value) {
        return new IntLiteral(value, IntegerType.INT);
    }

    private static FloatLiteral doubleLit(double value) {
        return new FloatLiteral(value, FloatType.DOUBLE);
    }

    private static FloatLiteral floatLit(double value) {
        return new FloatLiteral(value, FloatType.FLOAT);
    }

    private static long scanPredicateValue(ExecPlan plan) {
        PhysicalOlapScanOperator scan =
                findPhysicalOperator(plan.getPhysicalPlan(), PhysicalOlapScanOperator.class);
        ConstantOperator constant = scan.getPredicate().getChild(1).cast();
        return constant.getBigint();
    }

    private static String aiPrompt(ExecPlan plan) {
        PhysicalAIProjectOperator aiProject =
                findPhysicalOperator(plan.getPhysicalPlan(), PhysicalAIProjectOperator.class);
        CallOperator call = aiProject.getColumnRefMap().values().stream()
                .flatMap(ScalarOperator::asStream)
                .filter(CallOperator.class::isInstance)
                .map(CallOperator.class::cast)
                .filter(candidate -> candidate.getFnName().equalsIgnoreCase("ai_complete"))
                .findFirst()
                .orElseThrow();
        return call.getChild(0).asStream()
                .filter(ConstantOperator.class::isInstance)
                .map(ConstantOperator.class::cast)
                .findFirst()
                .orElseThrow()
                .getVarchar();
    }

    private static <T> T findPhysicalOperator(OptExpression root, Class<T> type) {
        if (type.isInstance(root.getOp())) {
            return type.cast(root.getOp());
        }
        for (OptExpression input : root.getInputs()) {
            T match = findPhysicalOperatorOrNull(input, type);
            if (match != null) {
                return match;
            }
        }
        throw new AssertionError("Missing physical operator " + type.getSimpleName());
    }

    private static <T> T findPhysicalOperatorOrNull(OptExpression root, Class<T> type) {
        if (type.isInstance(root.getOp())) {
            return type.cast(root.getOp());
        }
        for (OptExpression input : root.getInputs()) {
            T match = findPhysicalOperatorOrNull(input, type);
            if (match != null) {
                return match;
            }
        }
        return null;
    }

    private static Set<Long> tablets(ExecPlan plan) {
        PhysicalOlapScanOperator scan =
                findPhysicalOperatorOrNull(plan.getPhysicalPlan(), PhysicalOlapScanOperator.class);
        return scan == null ? Set.of() : Set.copyOf(scan.getSelectedTabletId());
    }

    private static Set<ColumnId> columns(ExecPlan plan) {
        return findPhysicalOperator(plan.getPhysicalPlan(), PhysicalOlapScanOperator.class).getColRefToColumnMetaMap()
                .values().stream().map(Column::getColumnId).collect(Collectors.toSet());
    }

    // wherever the optimizer left the limit (merged into the scan or standalone), DEFAULT_LIMIT if none carries one
    private static long physicalLimit(OptExpression root) {
        if (root.getOp().hasLimit()) {
            return root.getOp().getLimit();
        }
        for (OptExpression input : root.getInputs()) {
            long limit = physicalLimit(input);
            if (limit != Operator.DEFAULT_LIMIT) {
                return limit;
            }
        }
        return Operator.DEFAULT_LIMIT;
    }

    private static long physicalLimit(ExecPlan plan) {
        return physicalLimit(plan.getPhysicalPlan());
    }

    private static void assertStaysCached(String sql, List<Expr> firstParams, List<Expr> secondParams)
            throws Exception {
        PreparedQuery prepared = prepare(sql);
        ExecPlan first = execute(prepared, firstParams);
        ExecPlan second = execute(prepared, secondParams);
        ExecPlan freshPlan = execute(prepare(sql), secondParams);
        Map<String, String> fresh = scanBindings(freshPlan);
        Map<String, String> freshTypes = scanBindingTypes(freshPlan);

        Assertions.assertAll(
                () -> Assertions.assertTrue(prepared.context().isCached(), sql),
                () -> Assertions.assertSame(first.getPhysicalPlan(), second.getPhysicalPlan(), sql),
                () -> Assertions.assertEquals(fresh, scanBindings(second), sql),
                () -> Assertions.assertEquals(freshTypes, scanBindingTypes(second), sql));
    }

    private static Map<String, String> logicalFilterBindings(ExecPlan plan) {
        ScalarOperator predicate = plan.getLogicalPlan().getRoot().inputAt(0).getOp().getPredicate();
        Map<String, String> bindings = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        for (ScalarOperator conjunct : Utils.extractConjuncts(predicate)) {
            bindings.put(((ColumnRefOperator) conjunct.getChild(0)).getName(), conjunct.getChild(1).toString());
        }
        return bindings;
    }

    // every constant reachable from the physical tree, so a select-list parameter frozen at its first value shows up
    private static Set<String> planConstants(ExecPlan plan) {
        Set<String> constants = new LinkedHashSet<>();
        List<OptExpression> pending = new ArrayList<>(List.of(plan.getPhysicalPlan()));
        while (!pending.isEmpty()) {
            OptExpression node = pending.remove(pending.size() - 1);
            List<ScalarOperator> roots = new ArrayList<>();
            if (node.getOp().getPredicate() != null) {
                roots.add(node.getOp().getPredicate());
            }
            if (node.getOp().getProjection() != null) {
                roots.addAll(node.getOp().getProjection().getColumnRefMap().values());
            }
            roots.stream().flatMap(ScalarOperator::asStream)
                    .filter(ConstantOperator.class::isInstance)
                    .forEach(constant -> constants.add(constant.toString()));
            pending.addAll(node.getInputs());
        }
        return constants;
    }

    @SafeVarargs
    private static void assertCachedPlanMatchesFreshPlan(String sql, Supplier<List<Expr>>... paramSets) throws Exception {
        PreparedQuery cached = prepare(sql);
        for (Supplier<List<Expr>> params : paramSets) {
            ExecPlan fromCache = execute(cached, params.get());
            ExecPlan fromScratch = execute(prepare(sql), params.get());
            Assertions.assertAll(
                    () -> Assertions.assertEquals(scanBindings(fromScratch), scanBindings(fromCache),
                            sql + " bound with " + params.get()),
                    () -> Assertions.assertEquals(scanBindingTypes(fromScratch), scanBindingTypes(fromCache),
                            sql + " bound with " + params.get()));
        }
    }

    // the invariant is that a rebound constant is the one full planning would build, so its type has to match too:
    // 1 reads the same whether it is varchar(10) or varchar(1048576), and 1.00 whether decimal(4,2) or decimal(10,2)
    private static Map<String, String> scanBindingTypes(ExecPlan plan) {
        PhysicalOlapScanOperator scan =
                findPhysicalOperator(plan.getPhysicalPlan(), PhysicalOlapScanOperator.class);
        Map<String, String> types = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        for (ScalarOperator conjunct : Utils.extractConjuncts(scan.getPredicate())) {
            Type type = conjunct.getChild(1).getType();
            types.put(bindingKey(conjunct), type.getPrimitiveType() + "/" + type.toSql());
        }
        return types;
    }

    // the scan predicate as column name -> literal, so cached and freshly planned trees compare across differing ref ids
    private static Map<String, String> scanBindings(ExecPlan plan) {
        PhysicalOlapScanOperator scan =
                findPhysicalOperator(plan.getPhysicalPlan(), PhysicalOlapScanOperator.class);
        Map<String, String> bindings = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        for (ScalarOperator conjunct : Utils.extractConjuncts(scan.getPredicate())) {
            bindings.put(bindingKey(conjunct), conjunct.getChild(1).toString());
        }
        return bindings;
    }

    private static String bindingKey(ScalarOperator conjunct) {
        return conjunct.getChild(0) instanceof ColumnRefOperator
                ? ((ColumnRefOperator) conjunct.getChild(0)).getName() : conjunct.getChild(0).toString();
    }

    private static class ReasonAppender extends AbstractAppender {
        private final List<String> messages = new ArrayList<>();

        ReasonAppender() {
            super("prepare-stmt-planner-reasons", null, null);
        }

        @Override
        public void append(LogEvent event) {
            messages.add(event.getMessage().getFormattedMessage());
        }
    }

    private interface TableChange {
        void apply(LocalMetastore metastore, Database db, OlapTable table) throws Exception;
    }

    private record PreparedQuery(String name, PrepareStmt statement, PrepareStmtContext context) {
    }
}
