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
import com.starrocks.connector.paimon.PaimonRemoteFileDesc;
import com.starrocks.connector.paimon.PaimonSinkExtra;
import com.starrocks.connector.paimon.PaimonSplitsInfo;
import com.starrocks.connector.statistics.StatisticsUtils;
import com.starrocks.credential.CloudConfiguration;
import com.starrocks.credential.CloudConfigurationFactory;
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
import org.apache.paimon.types.DataField;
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

public class PaimonUpdatePlanTest extends PlanTestBase {
    private static final String CATALOG = "paimon_update_planning";
    private static final String UNIFIED_CATALOG = "unified_update_planning";
    private static final Map<String, PaimonTable> TARGETS = new LinkedHashMap<>();
    private static final Map<String, PaimonTable> UNIFIED_TARGETS = new LinkedHashMap<>();
    private static MetadataMgr originalMetadata;
    private SessionVariable originalVariables;

    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        GlobalStateMgr state = GlobalStateMgr.getCurrentState();
        state.getCatalogMgr().createCatalog("paimon", CATALOG, "", Map.of("type", "paimon",
                "paimon.catalog.type", "filesystem",
                "paimon.catalog.warehouse", "file:///unused-paimon-update-planning"));
        state.getCatalogMgr().createCatalog("unified", UNIFIED_CATALOG, "", Map.of(
                "type", "unified",
                "unified.metastore.type", "hive",
                "hive.metastore.uris", "thrift://127.0.0.1:9083"));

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
                .column("a", DataTypes.INT())
                .column("b", DataTypes.INT())
                .primaryKey("id")
                .option("bucket", "2")
                .build());
        register("pk_ignore_delete", Schema.newBuilder()
                .column("id", DataTypes.INT().notNull())
                .column("value", DataTypes.STRING())
                .primaryKey("id")
                .option("bucket", "2")
                .option("ignore-delete", "true")
                .build());
        register("pk_seq", Schema.newBuilder()
                .column("id", DataTypes.INT().notNull())
                .column("seq", DataTypes.BIGINT().notNull())
                .column("value", DataTypes.STRING())
                .primaryKey("id")
                .option("bucket", "2")
                .option("sequence.field", "seq")
                .build());
        register("pk_dv", Schema.newBuilder()
                .column("id", DataTypes.INT().notNull())
                .column("value", DataTypes.STRING())
                .primaryKey("id")
                .option("bucket", "2")
                .option("deletion-vectors.enabled", "true")
                .build());
        register("pk_rowkind", Schema.newBuilder()
                .column("id", DataTypes.INT().notNull())
                .column("rk", DataTypes.STRING())
                .column("value", DataTypes.STRING())
                .primaryKey("id")
                .option("bucket", "2")
                .option("rowkind.field", "rk")
                .build());
        register("pk_val_ts9", Schema.newBuilder()
                .column("id", DataTypes.INT().notNull())
                .column("value", DataTypes.STRING())
                .column("ts", DataTypes.TIMESTAMP(9))
                .primaryKey("id")
                .option("bucket", "2")
                .build());
        register("pk_val_ltz", Schema.newBuilder()
                .column("id", DataTypes.INT().notNull())
                .column("value", DataTypes.STRING())
                .column("ts", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(6))
                .primaryKey("id")
                .option("bucket", "2")
                .build());
        register("pk_nested_ts9", Schema.newBuilder()
                .column("id", DataTypes.INT().notNull())
                .column("value", DataTypes.STRING())
                .column("arr", DataTypes.ARRAY(DataTypes.TIMESTAMP(9)))
                .primaryKey("id")
                .option("bucket", "2")
                .build());
        register("pk_val_ts6", Schema.newBuilder()
                .column("id", DataTypes.INT().notNull())
                .column("value", DataTypes.STRING())
                .column("ts", DataTypes.TIMESTAMP(6))
                .primaryKey("id")
                .option("bucket", "2")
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
        registerWithNativeDefault("pk_native_default");
        registerUnified("pk_unified");

        ConnectorMetadata metadata = createMockMetadata(TARGETS);
        ConnectorMetadata unifiedMetadata = createMockMetadata(UNIFIED_TARGETS);

        state.getConnectorMgr().removeConnector(CATALOG);
        CatalogConnector connector = mock(CatalogConnector.class);
        when(connector.getMetadata()).thenReturn(metadata);
        state.getConnectorMgr().addConnector(CATALOG, connector);

        state.getConnectorMgr().removeConnector(UNIFIED_CATALOG);
        CatalogConnector unifiedConnector = mock(CatalogConnector.class);
        when(unifiedConnector.getMetadata()).thenReturn(unifiedMetadata);
        state.getConnectorMgr().addConnector(UNIFIED_CATALOG, unifiedConnector);

        originalMetadata = state.getMetadataMgr();
        MockedMetadataMgr metadataMgr = new MockedMetadataMgr(state.getLocalMetastore(), state.getConnectorMgr());
        metadataMgr.registerMockedMetadata(CATALOG, metadata);
        metadataMgr.registerMockedMetadata(UNIFIED_CATALOG, unifiedMetadata);
        state.setMetadataMgr(metadataMgr);
    }

    @AfterAll
    public static void restoreMetadata() throws Exception {
        GlobalStateMgr.getCurrentState().setMetadataMgr(originalMetadata);
        starRocksAssert.dropCatalog(UNIFIED_CATALOG);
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
    public void testUpdatePlansNativeBucketRoutingAndProtocolVersion3() {
        Planned planned = planSink("update " + target("pk_part")
                + " set value = concat(value, '_v2'), required_val = required_val + 1"
                + " where p = date '2026-10-29' and id = 1");
        Assertions.assertEquals(DmlStmt.INVALID_TXN_ID, planned.statement().getTxnId());
        Assertions.assertEquals(APPEND, planned.sink().getPaimonSinkExtra().getOverwriteMode());
        Assertions.assertEquals(TPaimonDmlType.UPDATE, planned.sink().getPaimonSinkExtra().getDmlType());
        Assertions.assertEquals(TPaimonDmlType.UPDATE, planned.sink().getThriftTableSink().getDml_type());
        Assertions.assertEquals(PaimonSinkExtra.UPDATE_WRITER_PROTOCOL_VERSION,
                planned.sink().getThriftTableSink().getWriter_protocol_version());
        Assertions.assertEquals(4, planned.plan().getOutputExprs().size());
        Assertions.assertFalse(planned.sink().getTupleDescriptor().getSlots().get(0).getIsNullable());
        Assertions.assertFalse(planned.sink().getTupleDescriptor().getSlots().get(1).getIsNullable());
        Assertions.assertTrue(planned.sink().getTupleDescriptor().getSlots().get(2).getIsNullable());
        Assertions.assertFalse(planned.sink().getTupleDescriptor().getSlots().get(3).getIsNullable());

        int routingSlot = planned.sink().getThriftTableSink().getRouting_bucket_slot_id();
        Assertions.assertTrue(planned.sink().getThriftTableSink().isBucket_routed());
        Assertions.assertTrue(routingSlot >= 0);

        PlanFragment sinkFragment = planned.plan().getTopFragment();
        Assertions.assertTrue(sinkFragment.hasPaimonTableSink());
        Assertions.assertTrue(sinkFragment.forceSetTableSinkDop());
        Assertions.assertFalse(sinkFragment.isUseRuntimeAdaptiveDop());
        Assertions.assertEquals(4, sinkFragment.getPipelineDop());
        Assertions.assertEquals(TPartitionType.HASH_PARTITIONED, sinkFragment.getDataPartition().getType());

        ProjectNode bucketProject = planned.plan().getFragments().stream()
                .map(PlanFragment::getPlanRoot)
                .filter(ProjectNode.class::isInstance)
                .map(ProjectNode.class::cast)
                .filter(node -> node.getSlotMap().containsKey(new SlotId(routingSlot)))
                .findFirst()
                .orElseThrow();
        FunctionCallExpr bucketCall = Assertions.assertInstanceOf(FunctionCallExpr.class,
                bucketProject.getSlotMap().get(new SlotId(routingSlot)));
        Assertions.assertEquals("__paimon_bucket", bucketCall.getFunctionName());
        FunctionCallExpr rowCall = Assertions.assertInstanceOf(FunctionCallExpr.class, bucketCall.getChild(1));
        SlotRef idSlot = (SlotRef) planned.plan().getColRefToExpr().get(planned.plan().getOutputColumns().get(1));
        Assertions.assertEquals(idSlot.getSlotId(), ((SlotRef) rowCall.getChild(0)).getSlotId());

        String explain = planned.plan().getExplainString(TExplainLevel.NORMAL);
        Assertions.assertTrue(explain.contains("Paimon TABLE SINK"), explain);
        Assertions.assertTrue(explain.contains("DML TYPE: UPDATE"), explain);
        Assertions.assertTrue(explain.contains("BUCKET ROUTING: NATIVE"), explain);
        for (StatementBase.ExplainLevel level : List.of(
                StatementBase.ExplainLevel.NORMAL,
                StatementBase.ExplainLevel.LOGICAL,
                StatementBase.ExplainLevel.VERBOSE,
                StatementBase.ExplainLevel.COSTS,
                StatementBase.ExplainLevel.SCHEDULER)) {
            String rendered = planned.plan().getExplainString(level);
            Assertions.assertFalse(rendered.isEmpty(), level.name());
        }
    }

    @Test
    public void testUpdateSupportsSubqueriesSwapDefaultIgnoreDeleteAndSequenceFieldNonSeqColumn() {
        for (String sql : List.of(
                "update " + target("pk_part") + " set value = default where id in (select v1 from t0)",
                "update " + target("pk_part")
                        + " set value = null where exists (select 1 from t0 where t0.v1 = pk_part.id)",
                "update " + target("pk_unpart") + " set a = b, b = a where id > 0",
                "update " + target("pk_ignore_delete") + " set value = 'ok' where id = 1",
                "update " + target("pk_seq") + " set value = 'updated' where id = 1",
                "update " + target("pk_val_ts6") + " set value = 'lossless' where id = 1")) {
            Planned planned = planSink(sql);
            Assertions.assertEquals(TPaimonDmlType.UPDATE, planned.sink().getPaimonSinkExtra().getDmlType(), sql);
            Assertions.assertEquals(PaimonSinkExtra.UPDATE_WRITER_PROTOCOL_VERSION,
                    planned.sink().getThriftTableSink().getWriter_protocol_version(), sql);
        }
    }

    @Test
    public void testUpdateRejectsUnsupportedTablesOptionsClausesAndColumns() {
        assertAnalysisError("update " + target("append_only") + " set value = 'x' where id = 1",
                "primary-key tables");
        assertAnalysisError("update " + target("pk_partial_update") + " set value = 'x' where id = 1",
                "deduplicate");
        assertAnalysisError("update " + target("pk_bad_format") + " set value = 'x' where id = 1",
                "Parquet");
        assertAnalysisError("update " + target("pk_dv") + " set value = 'x' where id = 1",
                "deletion-vectors.enabled");
        assertAnalysisError("update " + target("pk_rowkind") + " set value = 'x' where id = 1",
                "rowkind.field");
        assertAnalysisError("update " + target("pk_val_ts9") + " set value = 'x' where id = 1",
                "TIMESTAMP(9)");
        assertAnalysisError("update " + target("pk_val_ltz") + " set value = 'x' where id = 1",
                "TIMESTAMP_LTZ");
        assertAnalysisError("update " + target("pk_nested_ts9") + " set value = 'x' where id = 1",
                "TIMESTAMP(9)");

        assertAnalysisError("update " + target("pk_part") + " set value = 'x'",
                "must specify where clause");
        assertAnalysisError("update " + target("pk_part") + " set value = 'x' from t0 where pk_part.id = t0.v1",
                "does not support `from` clause");
        assertAnalysisError("with cte as (select 1 as c) update " + target("pk_part")
                        + " set value = 'x' where id = 1",
                "does not support `with` clause");
        assertAnalysisError("update " + target("pk_part") + " set value = 'a', value = 'b' where id = 1",
                "Duplicate assignment");
        assertAnalysisError("update " + target("pk_part") + " set missing_col = 'x' where id = 1",
                "does not have column");
        assertAnalysisError("update " + target("pk_part") + " set id = 2 where id = 1",
                "primary key column");
        assertAnalysisError("update " + target("pk_part") + " set p = date '2026-10-30' where id = 1",
                "primary key column");
        assertAnalysisError("update " + target("pk_seq") + " set seq = 10 where id = 1",
                "sequence.field column");
        assertAnalysisError("update " + target("pk_part") + " set required_val = null where id = 1",
                "does not allow NULL values");
        assertAnalysisError("update " + target("pk_part") + " set required_val = default where id = 1",
                "Column has no default value");
        assertAnalysisError("update " + target("pk_native_default") + " set value = default where id = 1",
                "Paimon native default values are not supported");
        assertAnalysisError("update " + UNIFIED_CATALOG + ".db.pk_unified set value = 'x' where id = 1",
                "Use a Paimon catalog instead");

        connectContext.setTxnId(1234);
        assertAnalysisError("update " + target("pk_part") + " set value = 'x' where id = 1",
                "explicit transaction");
    }

    @Test
    public void testUpdateRequiresPipelineEngine() {
        connectContext.getSessionVariable().setEnablePipelineEngine(false);
        SemanticException error = Assertions.assertThrows(SemanticException.class,
                () -> planRaw("update " + target("pk_part") + " set value = 'x' where id = 1"));
        Assertions.assertTrue(error.getMessage().contains("pipeline engine"), error.getMessage());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testWriteIdentityResolvedOnceRegardlessOfPreparse(boolean enablePreparse) {
        boolean originalPreparse = Config.enable_experimental_external_table_preparse;
        Config.enable_experimental_external_table_preparse = enablePreparse;
        try {
            for (String sql : List.of(
                    "update " + target("pk_part") + " set value = 'x' where id = 1",
                    "update " + target("pk_part") + " set value = 'x' where id in (select v1 from t0)")) {
                PaimonTable original = TARGETS.get("pk_part");
                FileStoreTable nativeTable = (FileStoreTable) original.getNativeTable();
                PaimonTable fresh = new PaimonTable(CATALOG, "db", "pk_part", original.getFullSchema(), nativeTable);
                TARGETS.put("pk_part", fresh);
                clearInvocations(nativeTable);
                try {
                    ExecPlan plan = planRaw(sql);
                    PaimonTableSink sink = (PaimonTableSink) plan.getTopFragment().getSink();
                    Assertions.assertEquals("native-pk_part", sink.getPaimonSinkExtra().getTableIdentity());
                    verify(nativeTable).uuid();
                } finally {
                    TARGETS.put("pk_part", original);
                }
            }
        } finally {
            Config.enable_experimental_external_table_preparse = originalPreparse;
        }
    }

    private static ConnectorMetadata createMockMetadata(Map<String, PaimonTable> tableMap) {
        return new ConnectorMetadata() {
            @Override
            public Database getDb(ConnectContext context, String dbName) {
                return "db".equals(dbName) ? new Database(500002, dbName) : null;
            }

            @Override
            public Table getTable(ConnectContext context, String dbName, String tableName) {
                return "db".equals(dbName) ? tableMap.get(tableName) : null;
            }

            @Override
            public List<String> listTableNames(ConnectContext context, String dbName) {
                return List.copyOf(tableMap.keySet());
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
        };
    }

    private static void register(String name, Schema schema) {
        TableSchema tableSchema = TableSchema.create(5, schema);
        FileStoreTable nativeTable = mockNativeTable(name, tableSchema, schema.options());
        PaimonTable table = new PaimonTable(CATALOG, "db", name,
                ColumnTypeConverter.fromPaimonSchemas(schema.fields()), nativeTable);
        TARGETS.put(name, table);
    }

    private static void registerWithNativeDefault(String name) {
        Map<String, String> options = Map.of("bucket", "2", "file.format", "parquet");
        List<DataField> fields = List.of(
                new DataField(0, "id", DataTypes.INT().notNull()),
                new DataField(1, "value", DataTypes.STRING(), null, "preset"));
        TableSchema tableSchema = new TableSchema(5, fields, 1, List.of(), List.of("id"), options, null);
        FileStoreTable nativeTable = mockNativeTable(name, tableSchema, options);
        PaimonTable table = new PaimonTable(CATALOG, "db", name,
                ColumnTypeConverter.fromPaimonSchemas(fields), nativeTable);
        TARGETS.put(name, table);
    }

    private static void registerUnified(String name) {
        Schema schema = Schema.newBuilder()
                .column("id", DataTypes.INT().notNull())
                .column("value", DataTypes.STRING())
                .primaryKey("id")
                .option("bucket", "2")
                .build();
        TableSchema tableSchema = TableSchema.create(5, schema);
        FileStoreTable nativeTable = mockNativeTable(name, tableSchema, schema.options());
        PaimonTable table = new PaimonTable(UNIFIED_CATALOG, "db", name,
                ColumnTypeConverter.fromPaimonSchemas(schema.fields()), nativeTable);
        UNIFIED_TARGETS.put(name, table);
    }

    private static FileStoreTable mockNativeTable(String name, TableSchema tableSchema, Map<String, String> options) {
        FileStoreTable nativeTable = mock(FileStoreTable.class);
        when(nativeTable.schema()).thenReturn(tableSchema);
        when(nativeTable.rowType()).thenReturn(tableSchema.logicalRowType());
        when(nativeTable.options()).thenReturn(options);
        when(nativeTable.coreOptions()).thenReturn(new CoreOptions(options));
        when(nativeTable.partitionKeys()).thenReturn(tableSchema.partitionKeys());
        when(nativeTable.primaryKeys()).thenReturn(tableSchema.primaryKeys());
        when(nativeTable.uuid()).thenReturn("native-" + name);
        when(nativeTable.location()).thenReturn(new Path("file:///paimon-update-planning/" + name));
        return nativeTable;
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
