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

package com.starrocks.sql;

import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.PaimonTable;
import com.starrocks.catalog.PartitionKey;
import com.starrocks.catalog.Table;
import com.starrocks.common.Config;
import com.starrocks.common.tvr.TvrVersionRange;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.connector.CatalogConnector;
import com.starrocks.connector.ColumnTypeConverter;
import com.starrocks.connector.ConnectorMetadata;
import com.starrocks.connector.GetRemoteFilesParams;
import com.starrocks.connector.MockedMetadataMgr;
import com.starrocks.connector.RemoteFileInfo;
import com.starrocks.connector.paimon.PaimonMetadata;
import com.starrocks.connector.paimon.PaimonRemoteFileDesc;
import com.starrocks.connector.paimon.PaimonSplitsInfo;
import com.starrocks.connector.statistics.StatisticsUtils;
import com.starrocks.credential.CloudConfiguration;
import com.starrocks.credential.CloudConfigurationFactory;
import com.starrocks.planner.PaimonMetadataDeleteNode;
import com.starrocks.planner.PaimonTableSink;
import com.starrocks.planner.PlanFragment;
import com.starrocks.planner.ProjectNode;
import com.starrocks.planner.SlotId;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SessionVariable;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.MetadataMgr;
import com.starrocks.sql.analyzer.Analyzer;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.DmlStmt;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.ast.expression.FunctionCallExpr;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.optimizer.OptimizerContext;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.statistics.Statistics;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.sql.plan.ExecPlan;
import com.starrocks.sql.plan.PlanTestBase;
import com.starrocks.thrift.TExplainLevel;
import com.starrocks.thrift.TPaimonDmlType;
import com.starrocks.thrift.TPartitionType;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.fs.Path;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static com.starrocks.thrift.TPaimonOverwriteMode.APPEND;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class PaimonDeletePlanTest extends PlanTestBase {
    private static final String CATALOG = "paimon_delete_planning";
    private static final Map<String, PaimonTable> TARGETS = new LinkedHashMap<>();
    private static MetadataMgr originalMetadata;
    private SessionVariable originalVariables;

    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        GlobalStateMgr state = GlobalStateMgr.getCurrentState();
        state.getCatalogMgr().createCatalog("paimon", CATALOG, "", Map.of("type", "paimon",
                "paimon.catalog.type", "filesystem",
                "paimon.catalog.warehouse", "file:///unused-paimon-delete-planning"));
        register("pk_part", Schema.newBuilder()
                .column("p", DataTypes.DATE().notNull())
                .column("id", DataTypes.INT().notNull())
                .column("value", DataTypes.STRING())
                .column("required_val", DataTypes.INT().notNull())
                .partitionKeys("p")
                .primaryKey("p", "id")
                .option("bucket", "4")
                .option("bucket-key", "id")
                .build());
        register("pk_unpart", Schema.newBuilder()
                .column("id", DataTypes.INT().notNull())
                .column("value", DataTypes.STRING())
                .primaryKey("id")
                .option("bucket", "2")
                .build());
        register("pk_multi_part", Schema.newBuilder()
                .column("p1", DataTypes.DATE().notNull())
                .column("p2", DataTypes.STRING().notNull())
                .column("id", DataTypes.INT().notNull())
                .column("value", DataTypes.STRING())
                .partitionKeys("p1", "p2")
                .primaryKey("p1", "p2", "id")
                .option("bucket", "2")
                .build());
        register("pk_bool_part", Schema.newBuilder()
                .column("p", DataTypes.BOOLEAN().notNull())
                .column("id", DataTypes.INT().notNull())
                .column("value", DataTypes.STRING())
                .partitionKeys("p")
                .primaryKey("p", "id")
                .option("bucket", "2")
                .build());
        register("pk_char_part", Schema.newBuilder()
                .column("p", DataTypes.CHAR(4).notNull())
                .column("id", DataTypes.INT().notNull())
                .column("value", DataTypes.STRING())
                .partitionKeys("p")
                .primaryKey("p", "id")
                .option("bucket", "2")
                .build());
        register("pk_force_changelog", Schema.newBuilder()
                .column("p", DataTypes.DATE().notNull())
                .column("id", DataTypes.INT().notNull())
                .column("value", DataTypes.STRING())
                .partitionKeys("p")
                .primaryKey("p", "id")
                .option("bucket", "2")
                .option("delete.force-produce-changelog", "true")
                .build());
        register("pk_ignore_delete", Schema.newBuilder()
                .column("id", DataTypes.INT().notNull())
                .column("value", DataTypes.STRING())
                .primaryKey("id")
                .option("bucket", "2")
                .option("ignore-delete", "true")
                .build());
        register("append_only", Schema.newBuilder()
                .column("id", DataTypes.INT().notNull())
                .column("value", DataTypes.STRING())
                .option("bucket", "-1")
                .build());
        register("pk_partial_update", Schema.newBuilder()
                .column("id", DataTypes.INT().notNull())
                .column("value", DataTypes.STRING())
                .primaryKey("id")
                .option("bucket", "2")
                .option("merge-engine", "partial-update")
                .build());
        register("pk_bad_format", Schema.newBuilder()
                .column("id", DataTypes.INT().notNull())
                .column("value", DataTypes.STRING())
                .primaryKey("id")
                .option("bucket", "2")
                .option("file.format", "orc")
                .build());
        register("pk_ts9", Schema.newBuilder()
                .column("p", DataTypes.DATE().notNull())
                .column("ts", DataTypes.TIMESTAMP(9).notNull())
                .column("value", DataTypes.STRING())
                .partitionKeys("p")
                .primaryKey("p", "ts")
                .option("bucket", "2")
                .build());
        register("pk_ltz", Schema.newBuilder()
                .column("p", DataTypes.DATE().notNull())
                .column("ts", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(6).notNull())
                .column("value", DataTypes.STRING())
                .partitionKeys("p")
                .primaryKey("p", "ts")
                .option("bucket", "2")
                .build());
        register("pk_seq_ts9", Schema.newBuilder()
                .column("p", DataTypes.DATE().notNull())
                .column("id", DataTypes.INT().notNull())
                .column("seq_ts", DataTypes.TIMESTAMP(9))
                .partitionKeys("p")
                .primaryKey("p", "id")
                .option("bucket", "2")
                .option("sequence.field", "seq_ts")
                .build());
        register("pk_seq_ltz", Schema.newBuilder()
                .column("p", DataTypes.DATE().notNull())
                .column("id", DataTypes.INT().notNull())
                .column("seq_ts", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(6))
                .partitionKeys("p")
                .primaryKey("p", "id")
                .option("bucket", "2")
                .option("sequence.field", "seq_ts")
                .build());
        register("pk_ts6_seq", Schema.newBuilder()
                .column("p", DataTypes.DATE().notNull())
                .column("ts", DataTypes.TIMESTAMP(6).notNull())
                .column("seq_ts", DataTypes.TIMESTAMP(6))
                .partitionKeys("p")
                .primaryKey("p", "ts")
                .option("bucket", "2")
                .option("sequence.field", "seq_ts")
                .build());
        register("pk_dv", Schema.newBuilder()
                .column("p", DataTypes.DATE().notNull())
                .column("id", DataTypes.INT().notNull())
                .column("value", DataTypes.STRING())
                .partitionKeys("p")
                .primaryKey("p", "id")
                .option("bucket", "2")
                .option("deletion-vectors.enabled", "true")
                .build());

        PaimonMetadata paimonDelegate = mock(PaimonMetadata.class);
        when(paimonDelegate.canDeleteUsingMetadata(org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.any())).thenCallRealMethod();
        ConnectorMetadata metadata = new ConnectorMetadata() {
            @Override
            public Database getDb(ConnectContext context, String dbName) {
                return "db".equals(dbName) ? new Database(500001, dbName) : null;
            }

            @Override
            public Table getTable(ConnectContext context, String dbName, String tableName) {
                return "db".equals(dbName) ? TARGETS.get(tableName) : null;
            }

            @Override
            public List<String> listTableNames(ConnectContext context, String dbName) {
                return List.copyOf(TARGETS.keySet());
            }

            @Override
            public CloudConfiguration getCloudConfiguration() {
                return CloudConfigurationFactory.buildCloudConfigurationForStorage(Map.of());
            }

            @Override
            public List<RemoteFileInfo> getRemoteFiles(Table table, GetRemoteFilesParams params) {
                PaimonRemoteFileDesc desc = PaimonRemoteFileDesc.createPaimonRemoteFileDesc(
                        new PaimonSplitsInfo(null, List.of()));
                return List.of(RemoteFileInfo.builder().setFiles(List.of(desc)).build());
            }

            @Override
            public Statistics getTableStatistics(OptimizerContext session, Table table,
                                                 Map<ColumnRefOperator, Column> columns,
                                                 List<PartitionKey> partitionKeys, ScalarOperator predicate,
                                                 long limit, TvrVersionRange tableVersionRange) {
                return StatisticsUtils.buildDefaultStatistics(columns.keySet());
            }

            @Override
            public boolean canDeleteUsingMetadata(Table table, ScalarOperator predicate) {
                return paimonDelegate.canDeleteUsingMetadata(table, predicate);
            }
        };
        state.getConnectorMgr().removeConnector(CATALOG);
        CatalogConnector connector = mock(CatalogConnector.class);
        when(connector.getMetadata()).thenReturn(metadata);
        state.getConnectorMgr().addConnector(CATALOG, connector);
        originalMetadata = state.getMetadataMgr();
        MockedMetadataMgr metadataMgr = new MockedMetadataMgr(state.getLocalMetastore(), state.getConnectorMgr());
        metadataMgr.registerMockedMetadata(CATALOG, metadata);
        state.setMetadataMgr(metadataMgr);
    }

    @AfterAll
    public static void restoreMetadata() throws Exception {
        GlobalStateMgr.getCurrentState().setMetadataMgr(originalMetadata);
        starRocksAssert.dropCatalog(CATALOG);
    }

    @BeforeEach
    public void saveSessionVariables() {
        originalVariables = connectContext.getSessionVariable();
        SessionVariable variables = (SessionVariable) originalVariables.clone();
        variables.setEnablePipelineEngine(true);
        variables.setEnableAdaptiveSinkDop(false);
        variables.setParallelExecInstanceNum(4);
        variables.setEnableInsertSelectExternalAutoRefresh(false);
        connectContext.setSessionVariable(variables);
    }

    @AfterEach
    public void restoreSessionVariables() {
        connectContext.setSessionVariable(originalVariables);
        connectContext.setTxnId(0);
        connectContext.getPreResolvedState().clear();
    }

    @Test
    public void testRowLevelDeletePlansNativeBucketRoutingAndDeleteDmlType() {
        Planned planned = planSink("delete from " + target("pk_part") + " where id in (select v1 from t0)");
        Assertions.assertEquals(DmlStmt.INVALID_TXN_ID, planned.statement().getTxnId());
        Assertions.assertFalse(planned.plan().isPaimonMetadataDelete());
        Assertions.assertEquals(APPEND, planned.sink().getPaimonSinkExtra().getOverwriteMode());
        Assertions.assertEquals(TPaimonDmlType.DELETE, planned.sink().getPaimonSinkExtra().getDmlType());
        Assertions.assertEquals(TPaimonDmlType.DELETE, planned.sink().getThriftTableSink().getDml_type());
        Assertions.assertEquals(4, planned.plan().getOutputExprs().size());
        Assertions.assertFalse(planned.sink().getTupleDescriptor().getSlots().get(0).getIsNullable());
        Assertions.assertFalse(planned.sink().getTupleDescriptor().getSlots().get(1).getIsNullable());
        Assertions.assertTrue(planned.sink().getTupleDescriptor().getSlots().get(2).getIsNullable());
        Assertions.assertFalse(planned.sink().getTupleDescriptor().getSlots().get(3).getIsNullable());

        ExecPlan execPlan = planned.plan();
        PlanFragment top = execPlan.getTopFragment();
        Assertions.assertTrue(top.hasPaimonTableSink());
        Assertions.assertTrue(top.forceSetTableSinkDop());
        Assertions.assertFalse(top.isUseRuntimeAdaptiveDop());
        Assertions.assertEquals(4, top.getPipelineDop());
        Assertions.assertEquals(TPartitionType.HASH_PARTITIONED, top.getDataPartition().getType());
        Assertions.assertEquals(2, top.getDataPartition().getPartitionExprs().size());
        Assertions.assertTrue(planned.sink().getThriftTableSink().isBucket_routed());

        PlanFragment sender = execPlan.getFragments().get(1);
        ProjectNode routing = (ProjectNode) sender.getPlanRoot();
        int bucket = planned.sink().getThriftTableSink().getRouting_bucket_slot_id();
        FunctionCallExpr function = (FunctionCallExpr) routing.getSlotMap().get(new SlotId(bucket));
        FunctionCallExpr row = (FunctionCallExpr) function.getChild(1);
        SlotRef id = (SlotRef) execPlan.getColRefToExpr().get(execPlan.getOutputColumns().get(1));
        Assertions.assertEquals(id.getSlotId(), ((SlotRef) row.getChild(0)).getSlotId());

        String explain = execPlan.getExplainString(TExplainLevel.NORMAL);
        Assertions.assertTrue(explain.contains("DML TYPE: DELETE"), explain);
        Assertions.assertTrue(explain.contains("BUCKET ROUTING: NATIVE"), explain);
    }

    @Test
    public void testMetadataDeleteWholeTableAndPartitionFastPaths() {
        ExecPlan wholePart = planRaw("delete from " + target("pk_part"));
        Assertions.assertTrue(wholePart.isPaimonMetadataDelete());
        PaimonMetadataDeleteNode wholeNode = (PaimonMetadataDeleteNode) wholePart.getTopFragment().getPlanRoot();
        Assertions.assertNull(wholeNode.getPredicate());
        String wholeExplain = wholePart.getExplainString(TExplainLevel.NORMAL);
        Assertions.assertTrue(wholeExplain.contains("PAIMON METADATA DELETE"), wholeExplain);
        Assertions.assertTrue(wholeExplain.contains("predicate: ALL (delete all rows)"), wholeExplain);

        ExecPlan wholeUnpart = planRaw("delete from " + target("pk_unpart"));
        Assertions.assertTrue(wholeUnpart.isPaimonMetadataDelete());

        ExecPlan singlePart = planRaw("delete from " + target("pk_part") + " where p = date '2026-10-29'");
        Assertions.assertTrue(singlePart.isPaimonMetadataDelete());
        Assertions.assertNotNull(((PaimonMetadataDeleteNode) singlePart.getTopFragment().getPlanRoot()).getPredicate());

        ExecPlan partialMultiPart = planRaw("delete from " + target("pk_multi_part") + " where p1 = '2026-10-29'");
        Assertions.assertTrue(partialMultiPart.isPaimonMetadataDelete());

        ExecPlan fullMultiPart = planRaw("delete from " + target("pk_multi_part")
                + " where p1 = '2026-10-29' and p2 = 'cn'");
        Assertions.assertTrue(fullMultiPart.isPaimonMetadataDelete());

        ExecPlan boolTruePart = planRaw("delete from " + target("pk_bool_part") + " where p = true");
        Assertions.assertTrue(boolTruePart.isPaimonMetadataDelete());

        ExecPlan boolFalsePart = planRaw("delete from " + target("pk_bool_part") + " where p = false");
        Assertions.assertTrue(boolFalsePart.isPaimonMetadataDelete());
    }

    @Test
    public void testMetadataDeleteFallsBackToRowLevelForUnsafePredicatesAndForceChangelog() {
        for (String sql : List.of(
                "delete from " + target("pk_part") + " where p = null",
                "delete from " + target("pk_part") + " where p is null",
                "delete from " + target("pk_part") + " where p = '2026-10-29' and p = '2026-10-30'",
                "delete from " + target("pk_part") + " where p = '2026-10-29' or p = '2026-10-30'",
                "delete from " + target("pk_part") + " where p > '2026-10-29'",
                "delete from " + target("pk_part") + " where p = '2026-10-29' and id = 1",
                "delete from " + target("pk_multi_part") + " where p2 = '__DEFAULT_PARTITION__'",
                "delete from " + target("pk_multi_part") + " where p2 = '   '",
                "delete from " + target("pk_multi_part") + " where p2 = ' cn '",
                "delete from " + target("pk_char_part") + " where p = 'cn'",
                "delete from " + target("pk_part") + " where exists (select 1 from t0 where t0.v1 = pk_part.id)",
                "delete from " + target("pk_part")
                        + " where p = '2026-10-29' and exists (select 1 from t0 where t0.v1 = pk_part.id)",
                "delete from " + target("pk_force_changelog"),
                "delete from " + target("pk_force_changelog") + " where p = '2026-10-29'")) {
            Planned planned = planSink(sql);
            Assertions.assertFalse(planned.plan().isPaimonMetadataDelete(), sql);
            Assertions.assertEquals(TPaimonDmlType.DELETE, planned.sink().getPaimonSinkExtra().getDmlType(), sql);
        }
    }

    @Test
    public void testDeleteRejectsUnsupportedTablesOptionsAndClauses() {
        assertAnalysisError("delete from " + target("append_only") + " where id = 1", "primary-key tables");
        assertAnalysisError("delete from " + target("pk_ignore_delete") + " where id = 1", "ignore-delete");
        assertAnalysisError("delete from " + target("pk_partial_update") + " where id = 1", "deduplicate");
        assertAnalysisError("delete from " + target("pk_bad_format") + " where id = 1", "Parquet");

        assertAnalysisError("delete from " + target("pk_part") + " partition(p1) where id = 1",
                "does not support specifying partitions");
        assertAnalysisError("delete from " + target("pk_part") + " using t0 where pk_part.id = t0.v1",
                "does not support `using` clause");
        assertAnalysisError("with cte as (select 1 as c) delete from " + target("pk_part") + " where id = 1",
                "does not support `with` clause");

        connectContext.setTxnId(1234);
        assertAnalysisError("delete from " + target("pk_part") + " where id = 1", "explicit transaction");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testWriteIdentityResolvedOnceRegardlessOfPreparse(boolean enablePreparse) {
        boolean originalPreparse = Config.enable_experimental_external_table_preparse;
        Config.enable_experimental_external_table_preparse = enablePreparse;
        try {
            for (String sql : List.of(
                    "delete from " + target("pk_part") + " where id = 1",
                    "delete from " + target("pk_part") + " where id in (select v1 from t0)",
                    "delete from " + target("pk_part") + " where p = date '2026-10-29'")) {
                PaimonTable original = TARGETS.get("pk_part");
                FileStoreTable nativeTable = (FileStoreTable) original.getNativeTable();
                PaimonTable fresh = new PaimonTable(CATALOG, "db", "pk_part", original.getFullSchema(), nativeTable);
                TARGETS.put("pk_part", fresh);
                clearInvocations(nativeTable);
                try {
                    ExecPlan plan = planRaw(sql);
                    if (plan.isPaimonMetadataDelete()) {
                        PaimonMetadataDeleteNode node = (PaimonMetadataDeleteNode) plan.getTopFragment().getPlanRoot();
                        Assertions.assertEquals("native-pk_part", node.getTable().getNativeWriteIdentity());
                    } else {
                        PaimonTableSink sink = (PaimonTableSink) plan.getTopFragment().getSink();
                        Assertions.assertEquals("native-pk_part", sink.getPaimonSinkExtra().getTableIdentity());
                    }
                    verify(nativeTable).uuid();
                } finally {
                    TARGETS.put("pk_part", original);
                }
            }
        } finally {
            Config.enable_experimental_external_table_preparse = originalPreparse;
        }
    }

    @Test
    public void testRowLevelDeleteRejectsLossyTimestampKeysAndSequenceFieldsButAllowsMetadataDelete() {
        for (String tableName : List.of("pk_ts9", "pk_ltz")) {
            ExecPlan wholePlan = planRaw("delete from " + target(tableName));
            Assertions.assertTrue(wholePlan.isPaimonMetadataDelete(), tableName);
            ExecPlan partPlan = planRaw("delete from " + target(tableName) + " where p = date '2026-10-29'");
            Assertions.assertTrue(partPlan.isPaimonMetadataDelete(), tableName);

            SemanticException err = Assertions.assertThrows(SemanticException.class,
                    () -> planRaw("delete from " + target(tableName) + " where value = 'x'"));
            Assertions.assertTrue(err.getMessage().contains("primary key"), err.getMessage());
        }
        for (String tableName : List.of("pk_seq_ts9", "pk_seq_ltz")) {
            ExecPlan wholePlan = planRaw("delete from " + target(tableName));
            Assertions.assertTrue(wholePlan.isPaimonMetadataDelete(), tableName);
            ExecPlan partPlan = planRaw("delete from " + target(tableName) + " where p = date '2026-10-29'");
            Assertions.assertTrue(partPlan.isPaimonMetadataDelete(), tableName);

            SemanticException err = Assertions.assertThrows(SemanticException.class,
                    () -> planRaw("delete from " + target(tableName) + " where id = 1"));
            Assertions.assertTrue(err.getMessage().contains("sequence.field"), err.getMessage());
        }

        // TIMESTAMP(6) PK + sequence.field remains supported for row-level DELETE.
        Planned allowed = planSink("delete from " + target("pk_ts6_seq") + " where ts = '2026-10-29 12:00:00'");
        Assertions.assertEquals(TPaimonDmlType.DELETE, allowed.sink().getPaimonSinkExtra().getDmlType());
    }

    @Test
    public void testRowLevelDeleteRejectsDeletionVectorsButAllowsMetadataDelete() {
        ExecPlan wholePlan = planRaw("delete from " + target("pk_dv"));
        Assertions.assertTrue(wholePlan.isPaimonMetadataDelete());
        ExecPlan partPlan = planRaw("delete from " + target("pk_dv") + " where p = date '2026-10-29'");
        Assertions.assertTrue(partPlan.isPaimonMetadataDelete());

        SemanticException err = Assertions.assertThrows(SemanticException.class,
                () -> planRaw("delete from " + target("pk_dv") + " where id = 1"));
        Assertions.assertTrue(err.getMessage().contains("deletion-vectors.enabled"), err.getMessage());
    }

    @Test
    public void testMetadataDeleteExplainLevelsDoNotThrowNpe() {
        ExecPlan plan = planRaw("delete from " + target("pk_part") + " where p = date '2026-10-29'");
        Assertions.assertTrue(plan.isPaimonMetadataDelete());
        for (StatementBase.ExplainLevel level : List.of(
                StatementBase.ExplainLevel.NORMAL,
                StatementBase.ExplainLevel.LOGICAL,
                StatementBase.ExplainLevel.VERBOSE,
                StatementBase.ExplainLevel.COSTS,
                StatementBase.ExplainLevel.SCHEDULER)) {
            String explain = plan.getExplainString(level);
            Assertions.assertTrue(explain.contains("PAIMON METADATA DELETE"), level + ": " + explain);
        }
    }

    private static void register(String name, Schema schema) {
        TableSchema tableSchema = TableSchema.create(5, schema);
        FileStoreTable nativeTable = mock(FileStoreTable.class);
        when(nativeTable.schema()).thenReturn(tableSchema);
        when(nativeTable.rowType()).thenReturn(tableSchema.logicalRowType());
        when(nativeTable.options()).thenReturn(schema.options());
        when(nativeTable.coreOptions()).thenReturn(new CoreOptions(schema.options()));
        when(nativeTable.partitionKeys()).thenReturn(tableSchema.partitionKeys());
        when(nativeTable.primaryKeys()).thenReturn(tableSchema.primaryKeys());
        when(nativeTable.uuid()).thenReturn("native-" + name);
        when(nativeTable.location()).thenReturn(new Path("file:///paimon-delete-planning/" + name));
        PaimonTable table = new PaimonTable(CATALOG, "db", name,
                ColumnTypeConverter.fromPaimonSchemas(schema.fields()), nativeTable);
        TARGETS.put(name, table);
    }

    private static String target(String table) {
        return CATALOG + ".db." + table;
    }

    private static ExecPlan planRaw(String sql) {
        connectContext.setQueryId(UUIDUtil.genUUID());
        connectContext.setExecutionId(UUIDUtil.toTUniqueId(connectContext.getQueryId()));
        StatementBase statement = SqlParser.parse(sql, connectContext.getSessionVariable()).get(0);
        return StatementPlanner.plan(statement, connectContext);
    }

    private static Planned planSink(String sql) {
        connectContext.setQueryId(UUIDUtil.genUUID());
        connectContext.setExecutionId(UUIDUtil.toTUniqueId(connectContext.getQueryId()));
        DmlStmt statement = (DmlStmt) SqlParser.parse(sql, connectContext.getSessionVariable()).get(0);
        ExecPlan plan = StatementPlanner.plan(statement, connectContext);
        PaimonTableSink sink = Assertions.assertInstanceOf(PaimonTableSink.class, plan.getTopFragment().getSink());
        return new Planned(statement, plan, sink);
    }

    private static void assertAnalysisError(String sql, String expected) {
        StatementBase statement = SqlParser.parse(sql, connectContext.getSessionVariable()).get(0);
        SemanticException error = Assertions.assertThrows(SemanticException.class,
                () -> Analyzer.analyze(statement, connectContext));
        Assertions.assertTrue(error.getMessage().contains(expected), error.getMessage());
    }

    private record Planned(DmlStmt statement, ExecPlan plan, PaimonTableSink sink) {
    }
}
