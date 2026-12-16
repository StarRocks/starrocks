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

package com.starrocks.alter.reshard.presplit;

import com.google.common.collect.Lists;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.NullVariant;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Variant;
import com.starrocks.common.StarRocksException;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SessionVariable;
import com.starrocks.qe.SqlModeHelper;
import com.starrocks.sql.StatementPlanner;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.statistic.StatisticUtils;
import com.starrocks.thrift.TResultSinkType;
import com.starrocks.type.TypeFactory;
import com.starrocks.type.VarcharType;
import com.starrocks.warehouse.cngroup.ComputeResource;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.mockito.MockedStatic;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static com.starrocks.alter.reshard.presplit.PresplitTestSupport.bigintColumn;
import static com.starrocks.alter.reshard.presplit.PresplitTestSupport.jsonResultBatch;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class AbstractSqlSampleSubqueryExecutorTest {

    @Test
    void loadTimeZoneReachesTheSamplePlanAfterWarehouseSwitchAndKeepsTheTimeout() {
        SessionVariable initialDefaults = new SessionVariable();
        initialDefaults.setTimeZone("UTC");
        SessionVariable warehouseDefaults = new SessionVariable();
        warehouseDefaults.setTimeZone("Asia/Shanghai");
        AtomicReference<SessionVariable> current = new AtomicReference<>(initialDefaults);
        ConnectContext sampleContext = mock(ConnectContext.class);
        when(sampleContext.getSessionVariable()).thenAnswer(ignored -> current.get());
        doAnswer(ignored -> {
            current.set((SessionVariable) warehouseDefaults.clone());
            return null;
        }).when(sampleContext).setCurrentWarehouseId(4242L);
        doAnswer(invocation -> {
            current.set(invocation.getArgument(0));
            return null;
        }).when(sampleContext).setSessionVariable(any());
        ComputeResource resource = mock(ComputeResource.class);
        when(resource.getWarehouseId()).thenReturn(4242L);
        AtomicReference<String> plannedTimeZone = new AtomicReference<>();
        InsertFromTableSampleSubqueryExecutor executor = new InsertFromTableSampleSubqueryExecutor();
        SampleRequest request = new SampleRequest(new InsertFromTableScanContext(
                mock(OlapTable.class), "`db`.`src`", Map.of("k", "k"), null, resource, 1024L, 100L,
                Map.of(), Map.of(), "America/Los_Angeles", SampleSessionSemantics.NONE),
                List.of(bigintColumn("k")), Long.MAX_VALUE, 0L)
                .withQueryTimeoutSeconds(137);

        try (MockedStatic<StatisticUtils> statistics = mockStatic(StatisticUtils.class);
                MockedStatic<StatementPlanner> planner = mockStatic(StatementPlanner.class)) {
            statistics.when(StatisticUtils::buildConnectContext).thenReturn(sampleContext);
            planner.when(() -> StatementPlanner.plan(any(), eq(sampleContext), eq(TResultSinkType.HTTP_PROTOCAL)))
                    .thenAnswer(ignored -> {
                        plannedTimeZone.set(sampleContext.getSessionVariable().getTimeZone());
                        Assertions.assertEquals(137, sampleContext.getSessionVariable().getQueryTimeoutS());
                        Assertions.assertFalse(sampleContext.getSessionVariable().isEnableMaterializedViewRewrite());
                        Assertions.assertFalse(sampleContext.getSessionVariable().isEnableSyncMaterializedViewRewrite());
                        throw new SemanticException("stop before executing the sample plan");
                    });

            Assertions.assertThrows(StarRocksException.class, () -> executor.execute(request));
        }

        Assertions.assertEquals("America/Los_Angeles", plannedTimeZone.get());
        // This must hold even when SimpleExecutor ignores SET_VAR hints (as on branch-26.2).
        Assertions.assertEquals("America/Los_Angeles", sampleContext.getSessionVariable().getTimeZone());
        Assertions.assertEquals("Asia/Shanghai", warehouseDefaults.getTimeZone(), "warehouse defaults stay untouched");
        Assertions.assertEquals("UTC", initialDefaults.getTimeZone());
    }

    /**
     * Regression guard: {@code ConnectContext.setCurrentWarehouseId} delegates to
     * {@code setCurrentWarehouse}, which REPLACES the session-variable object with a fresh
     * warehouse-defaulted one (re-applying only tracked SET variables). The pre-submit-budget
     * {@code query_timeout} is applied via a direct setter (not a tracked SET), so it must be set
     * AFTER the warehouse switch or it is silently dropped — letting an over-budget sample run to
     * the warehouse/default timeout and block the load past the pre-submit budget.
     */
    @Test
    void queryTimeoutIsAppliedAfterWarehouseSwitchSoItSurvives() throws Exception {
        ConnectContext context = mock(ConnectContext.class);
        SessionVariable sessionVariable = mock(SessionVariable.class);
        when(context.getSessionVariable()).thenReturn(sessionVariable);
        ComputeResource computeResource = mock(ComputeResource.class);
        when(computeResource.getWarehouseId()).thenReturn(4242L);

        AbstractSqlSampleSubqueryExecutor.configureSampleContext(
                context, computeResource, /*queryTimeoutSeconds=*/ 137, /*loadTimeZone=*/ null, SampleSessionSemantics.NONE);

        // The warehouse switch (which swaps the session variable) MUST precede the timeout setter.
        InOrder inOrder = inOrder(context, sessionVariable);
        inOrder.verify(context).setCurrentWarehouseId(4242L);
        inOrder.verify(sessionVariable).setQueryTimeoutS(137);
    }

    /**
     * The sample sub-query must read the BASE index, not a sibling rollup. Both async and sync
     * MV/rollup rewrite must be disabled, and (like the timeout) applied AFTER the warehouse switch that
     * re-clones the session variable — otherwise a coarser sibling rollup could be sampled once the
     * table carries rollups, skewing the tablet boundaries.
     */
    @Test
    void materializedViewRewriteDisabledAfterWarehouseSwitchSoItSurvives() throws Exception {
        ConnectContext context = mock(ConnectContext.class);
        SessionVariable sessionVariable = mock(SessionVariable.class);
        when(context.getSessionVariable()).thenReturn(sessionVariable);
        ComputeResource computeResource = mock(ComputeResource.class);
        when(computeResource.getWarehouseId()).thenReturn(9L);

        AbstractSqlSampleSubqueryExecutor.configureSampleContext(
                context, computeResource, /*queryTimeoutSeconds=*/ 0, /*loadTimeZone=*/ null, SampleSessionSemantics.NONE);

        InOrder inOrder = inOrder(context, sessionVariable);
        inOrder.verify(context).setCurrentWarehouseId(9L);
        inOrder.verify(sessionVariable).setEnableMaterializedViewRewrite(false);
        inOrder.verify(sessionVariable).setEnableSyncMaterializedViewRewrite(false);
    }

    @Test
    void nonPositiveQueryTimeoutLeavesSessionTimeoutUntouched() throws Exception {
        ConnectContext context = mock(ConnectContext.class);
        SessionVariable sessionVariable = mock(SessionVariable.class);
        when(context.getSessionVariable()).thenReturn(sessionVariable);
        ComputeResource computeResource = mock(ComputeResource.class);
        when(computeResource.getWarehouseId()).thenReturn(7L);

        AbstractSqlSampleSubqueryExecutor.configureSampleContext(
                context, computeResource, /*queryTimeoutSeconds=*/ 0, /*loadTimeZone=*/ null, SampleSessionSemantics.NONE);

        verify(context).setCurrentWarehouseId(7L);
        verify(sessionVariable, never()).setQueryTimeoutS(anyInt());
    }

    /**
     * The load's semantic variables must land on the session variable the sub-query runs with: after the warehouse
     * switch, which replaces that object, and before the sampler's own overrides, which a carried value must not undo.
     */
    @Test
    void loadSessionSemanticsAreAppliedAfterTheWarehouseSwitchAndBeforeTheSamplerOverrides() throws Exception {
        ConnectContext context = mock(ConnectContext.class);
        SessionVariable sessionVariable = mock(SessionVariable.class);
        when(context.getSessionVariable()).thenReturn(sessionVariable);
        ComputeResource computeResource = mock(ComputeResource.class);
        when(computeResource.getWarehouseId()).thenReturn(5L);
        long loadSqlMode = SqlModeHelper.MODE_DEFAULT | SqlModeHelper.MODE_DOUBLE_LITERAL;
        SampleSessionSemantics semantics = new SampleSessionSemantics(loadSqlMode,
                Map.of(SessionVariable.TIME_ZONE, "Asia/Shanghai"));

        AbstractSqlSampleSubqueryExecutor.configureSampleContext(
                context, computeResource, /*queryTimeoutSeconds=*/ 137, /*loadTimeZone=*/ null, semantics);

        InOrder inOrder = inOrder(context, sessionVariable);
        inOrder.verify(context).setCurrentWarehouseId(5L);
        inOrder.verify(context).setCurrentComputeResource(computeResource);
        inOrder.verify(sessionVariable).setSqlMode(loadSqlMode);
        inOrder.verify(sessionVariable).setTimeZone("Asia/Shanghai");
        inOrder.verify(sessionVariable).setEnableMaterializedViewRewrite(false);
        inOrder.verify(sessionVariable).setEnableSyncMaterializedViewRewrite(false);
        inOrder.verify(sessionVariable).setQueryTimeoutS(137);
    }

    @Test
    void anAlterJobSampleKeepsTheSamplerSessionsOwnSettings() throws Exception {
        // The internal-partition sampler serves alter jobs, which have no load session to carry.
        PresplitTestSupport.SemanticsRecordingRunner runner = new PresplitTestSupport.SemanticsRecordingRunner();

        new InternalPartitionSampleSubqueryExecutor(runner).execute(partitionRequest("db", "tbl", "p1",
                List.of("k"), List.of(), List.of(), 0L, List.of(bigintColumn("k")), List.of()));

        Assertions.assertEquals(List.of(SampleSessionSemantics.NONE), runner.received);
    }

    /**
     * The large-IN threshold is the one of the session the sub-query is parsed in: a statistics context switched to
     * the load's warehouse, whose later setup by {@code configureSampleContext} leaves it alone, even when the load's
     * own session sets another. Reading it leaves the caller's thread-local context in place.
     */
    @Test
    void sampleLargeInPredicateThresholdIsTheSampleSessionsAfterTheWarehouseSwitch() throws Exception {
        ComputeResource resource = mock(ComputeResource.class);
        when(resource.getWarehouseId()).thenReturn(4242L);
        SessionVariable warehouseDefaults = new SessionVariable();
        warehouseDefaults.setLargeInPredicateThreshold(7);
        SessionVariable loadSession = new SessionVariable();
        loadSession.setEnableLargeInPredicate(false);
        loadSession.setLargeInPredicateThreshold(3);
        ConnectContext caller = mock(ConnectContext.class);
        doCallRealMethod().when(caller).setThreadLocalInfo();
        caller.setThreadLocalInfo();

        try (MockedStatic<StatisticUtils> statistics = mockStatic(StatisticUtils.class)) {
            statistics.when(StatisticUtils::buildConnectContext)
                    .thenAnswer(ignored -> contextSwitchingTo(4242L, warehouseDefaults));

            Assertions.assertEquals(7, AbstractSqlSampleSubqueryExecutor.sampleLargeInPredicateThreshold(resource));
            Assertions.assertSame(caller, ConnectContext.get());
            SessionVariable sample = AbstractSqlSampleSubqueryExecutor.configureSampleContext(
                    StatisticUtils.buildConnectContext(), resource, /*queryTimeoutSeconds=*/ 137,
                    /*loadTimeZone=*/ null, SampleSessionSemantics.capture(loadSession)).getSessionVariable();
            Assertions.assertTrue(sample.enableLargeInPredicate());
            Assertions.assertEquals(7, sample.getLargeInPredicateThreshold());

            warehouseDefaults.setEnableLargeInPredicate(false);
            Assertions.assertEquals(Integer.MAX_VALUE,
                    AbstractSqlSampleSubqueryExecutor.sampleLargeInPredicateThreshold(resource));
            Assertions.assertSame(caller, ConnectContext.get());
        } finally {
            ConnectContext.remove();
        }
    }

    // ---------------------------------------------------------------------------
    // Secondary-index (multi-index) projection + decode tests. Driven through
    // InternalPartitionSampleSubqueryExecutor -- a concrete AbstractSqlSampleSubqueryExecutor
    // subclass in this package -- since these seams (buildSampleSql's secondary slice,
    // decodeRow's cumulative-arity secondary decode) are shared scaffolding exercised
    // via execute(), not overridden per subclass.
    // ---------------------------------------------------------------------------

    @Test
    void projectsSecondaryIndexColumns() throws Exception {
        StringBuilder capturedSql = new StringBuilder();
        InternalPartitionSampleSubqueryExecutor executor = new InternalPartitionSampleSubqueryExecutor(
                (sql, computeResource, ignoredTimeout) -> {
                    capturedSql.append(sql);
                    return List.of();
                });
        SecondaryIndexSpec rollupOne = new SecondaryIndexSpec(101L, List.of(bigintColumn("r1")));
        SecondaryIndexSpec rollupTwo = new SecondaryIndexSpec(102L, List.of(bigintColumn("r2a"), bigintColumn("r2b")));

        executor.execute(partitionRequest("db", "tbl", "p1",
                List.of("k"), List.of(rollupOne, rollupTwo), List.of("dt"), 0L,
                List.of(bigintColumn("k")), List.of(bigintColumn("dt"))));

        Assertions.assertTrue(capturedSql.toString().contains("SELECT `k`, `r1`, `r2a`, `r2b`, `dt` FROM"),
                "projection must be sort-key, then each secondary spec's sort key in spec order, "
                        + "then partition-source: " + capturedSql);
    }

    @Test
    void decodesSecondaryTuplesTaggedByMetaId() throws Exception {
        InternalPartitionSampleSubqueryExecutor executor = new InternalPartitionSampleSubqueryExecutor(
                (sql, computeResource, ignoredTimeout) -> List.of(
                        jsonResultBatch("{\"data\":[\"1\", \"10\", \"20\", \"21\", \"99\"]}")));
        SecondaryIndexSpec rollupOne = new SecondaryIndexSpec(101L, List.of(bigintColumn("r1")));
        SecondaryIndexSpec rollupTwo = new SecondaryIndexSpec(102L, List.of(bigintColumn("r2a"), bigintColumn("r2b")));

        SampleSubqueryExecutor.SampleExecution execution = executor.execute(partitionRequest(
                "db", "tbl", "p1", List.of("k"), List.of(rollupOne, rollupTwo), List.of("dt"), 0L,
                List.of(bigintColumn("k")), List.of(bigintColumn("dt"))));

        List<SampleRow> rows = Lists.newArrayList(execution.rows());
        Assertions.assertEquals(1, rows.size());
        SampleRow row = rows.get(0);
        Assertions.assertEquals("1", row.sortKeyTuple().get(0).getStringValue());
        Assertions.assertEquals("99", row.partitionSourceTuple().get(0).getStringValue());
        Assertions.assertEquals(2, row.secondaryIndexTuples().size());
        Assertions.assertEquals(101L, row.secondaryIndexTuples().get(0).indexMetaId());
        Assertions.assertEquals(1, row.secondaryIndexTuples().get(0).values().size());
        Assertions.assertEquals("10", row.secondaryIndexTuples().get(0).values().get(0).getStringValue());
        Assertions.assertEquals(102L, row.secondaryIndexTuples().get(1).indexMetaId());
        Assertions.assertEquals(2, row.secondaryIndexTuples().get(1).values().size());
        Assertions.assertEquals("20", row.secondaryIndexTuples().get(1).values().get(0).getStringValue());
        Assertions.assertEquals("21", row.secondaryIndexTuples().get(1).values().get(1).getStringValue());
    }

    @Test
    void emptySecondaryProjectionAndDecodeUnchanged() throws Exception {
        StringBuilder capturedSql = new StringBuilder();
        InternalPartitionSampleSubqueryExecutor executor = new InternalPartitionSampleSubqueryExecutor(
                (sql, computeResource, ignoredTimeout) -> {
                    capturedSql.append(sql);
                    return List.of(jsonResultBatch("{\"data\":[\"10\", \"20\"]}"));
                });

        SampleSubqueryExecutor.SampleExecution execution = executor.execute(partitionRequest(
                "db", "tbl", "p1", List.of("k"), List.of(), List.of("dt"), 0L,
                List.of(bigintColumn("k")), List.of(bigintColumn("dt"))));

        Assertions.assertTrue(capturedSql.toString().contains("SELECT `k`, `dt` FROM"),
                "empty secondary specs must not alter the projection: " + capturedSql);
        List<SampleRow> rows = Lists.newArrayList(execution.rows());
        Assertions.assertEquals(1, rows.size());
        Assertions.assertTrue(rows.get(0).secondaryIndexTuples().isEmpty(),
                "no secondary specs -> empty secondaryIndexTuples, never null");
        Assertions.assertEquals("10", rows.get(0).sortKeyTuple().get(0).getStringValue());
        Assertions.assertEquals("20", rows.get(0).partitionSourceTuple().get(0).getStringValue());
    }

    // ---------------------------------------------------------------------------
    // String-family keys: projected as hex so the exact bytes survive the JSON result.
    // ---------------------------------------------------------------------------

    @Test
    void stringKeysAreSampledAsHexAndDecodedToTheirExactBytes() throws Exception {
        // A VARBINARY, a VARCHAR and a BIGINT base key, a VARCHAR rollup key, and the VARCHAR base key again as the
        // partition source. The partition source is read as raw text, so it gets a trailing cell of its own.
        Column binaryKey = new Column("vb", TypeFactory.createVarbinary(16));
        Column textKey = new Column("vc", TypeFactory.createVarcharType(32));
        Column rollupKey = new Column("s", TypeFactory.createVarcharType(8));
        SampleRequest request = partitionRequest("db", "tbl", "p1",
                List.of("vb", "vc", "n"), List.of(new SecondaryIndexSpec(101L, List.of(rollupKey))), List.of("vc"), 0L,
                List.of(binaryKey, textKey, bigintColumn("n")), List.of(textKey));
        StringBuilder capturedSql = new StringBuilder();
        InternalPartitionSampleSubqueryExecutor executor = new InternalPartitionSampleSubqueryExecutor(
                (sql, computeResource, ignoredTimeout) -> {
                    capturedSql.append(sql);
                    return List.of(jsonResultBatch("{\"data\":[\"85D6E9C8\", \"6162\", \"42\", \"\", \"ab\"]}"));
                });

        List<SampleRow> rows = Lists.newArrayList(executor.execute(request).rows());

        Assertions.assertEquals("SELECT hex(CAST(`vb` AS VARCHAR)), hex(CAST(`vc` AS VARCHAR)), `n`, "
                + "hex(CAST(`s` AS VARCHAR)), `vc` FROM `db`.`tbl` PARTITION (`p1`)"
                + " WHERE rand(0) < 1.0 ORDER BY rand(6510615555426900570) LIMIT 200000", capturedSql.toString());
        Assertions.assertEquals(1, rows.size());
        SampleRow row = rows.get(0);
        Assertions.assertArrayEquals(new byte[] {(byte) 0x85, (byte) 0xD6, (byte) 0xE9, (byte) 0xC8},
                row.sortKeyTuple().get(0).getBytesValue(), "bytes that are not valid UTF-8 are kept exactly");
        Assertions.assertArrayEquals("ab".getBytes(StandardCharsets.UTF_8), row.sortKeyTuple().get(1).getBytesValue());
        Assertions.assertEquals("42", row.sortKeyTuple().get(2).getStringValue());
        Assertions.assertEquals(1, row.secondaryIndexTuples().size());
        Assertions.assertEquals(101L, row.secondaryIndexTuples().get(0).indexMetaId());
        Assertions.assertArrayEquals(new byte[0], row.secondaryIndexTuples().get(0).values().get(0).getBytesValue());
        Assertions.assertEquals("ab", row.partitionSourceTuple().get(0).getStringValue());

        InternalPartitionSampleSubqueryExecutor shortRowExecutor = new InternalPartitionSampleSubqueryExecutor(
                (sql, computeResource, ignoredTimeout) -> List.of(
                        jsonResultBatch("{\"data\":[\"85D6E9C8\", \"6162\", \"42\", \"\"]}")));
        StarRocksException shortRow = Assertions.assertThrows(StarRocksException.class,
                () -> shortRowExecutor.execute(request));
        Assertions.assertTrue(shortRow.getMessage().contains("expected 5 projected column(s)"), shortRow.getMessage());
    }

    @Test
    void charKeyIsSampledAsHexOfAnUnboundedVarchar() throws Exception {
        StringBuilder capturedSql = new StringBuilder();
        InternalPartitionSampleSubqueryExecutor executor = new InternalPartitionSampleSubqueryExecutor(
                (sql, computeResource, ignoredTimeout) -> {
                    capturedSql.append(sql);
                    return List.of();
                });

        executor.execute(partitionRequest("db", "tbl", "p1", List.of("c"), List.of(), List.of(), 0L,
                List.of(new Column("c", TypeFactory.createCharType(4))), List.of()));

        String sql = capturedSql.toString();
        Assertions.assertTrue(sql.startsWith("SELECT hex(CAST(`c` AS VARCHAR)) FROM"), sql);
        Assertions.assertFalse(sql.toLowerCase().contains("char("), "no CHAR(n) cast may truncate the value: " + sql);
    }

    @Test
    void charKeyEndsAtItsFirstNulWhenDecoded() throws Exception {
        Column charKey = new Column("c", TypeFactory.createCharType(4));
        InternalPartitionSampleSubqueryExecutor executor = new InternalPartitionSampleSubqueryExecutor(
                (sql, computeResource, ignoredTimeout) -> List.of(jsonResultBatch("{\"data\":[\"610062\"]}")));

        List<SampleRow> rows = Lists.newArrayList(executor.execute(
                partitionRequest("db", "tbl", "p1", List.of("c"), List.of(), List.of(), 0L,
                        List.of(charKey), List.of())).rows());

        Assertions.assertEquals(1, rows.size());
        Assertions.assertArrayEquals(new byte[] {0x61}, rows.get(0).sortKeyTuple().get(0).getBytesValue());
    }

    @Test
    void aStringKeyCellThatIsNotHexFailsTheSample() {
        // Not hex text, a JSON number, and a one-element array: none is a hex string, so none is a sampled value.
        for (String cell : List.of("\"ZZ\"", "42", "[\"41\"]")) {
            InternalPartitionSampleSubqueryExecutor executor = new InternalPartitionSampleSubqueryExecutor(
                    (sql, computeResource, ignoredTimeout) -> List.of(jsonResultBatch("{\"data\":[" + cell + "]}")));

            StarRocksException failure = Assertions.assertThrows(StarRocksException.class,
                    () -> executor.execute(stringKeyRequest(new Column("k", TypeFactory.createVarcharType(8)))),
                    cell);
            Assertions.assertTrue(failure.getMessage().contains("failed to coerce sample value for sort-key column k"),
                    failure.getMessage());
        }
    }

    @Test
    void lowercaseHexDecodesToTheSameBytes() throws Exception {
        InternalPartitionSampleSubqueryExecutor executor = new InternalPartitionSampleSubqueryExecutor(
                (sql, computeResource, ignoredTimeout) -> List.of(jsonResultBatch("{\"data\":[\"6a6B\"]}")));

        List<SampleRow> rows = Lists.newArrayList(executor.execute(
                stringKeyRequest(new Column("k", TypeFactory.createVarcharType(8)))).rows());

        Assertions.assertArrayEquals("jk".getBytes(StandardCharsets.UTF_8), rows.get(0).sortKeyTuple().get(0).getBytesValue());
    }

    @Test
    void aNullStringKeyCellKeepsTheNullHandling() throws Exception {
        InternalPartitionSampleSubqueryExecutor executor = new InternalPartitionSampleSubqueryExecutor(
                (sql, computeResource, ignoredTimeout) -> List.of(jsonResultBatch("{\"data\":[null]}")));

        List<SampleRow> rows = Lists.newArrayList(executor.execute(
                stringKeyRequest(new Column("k", TypeFactory.createVarcharType(8), /*isAllowNull=*/ true))).rows());
        Assertions.assertInstanceOf(NullVariant.class, rows.get(0).sortKeyTuple().get(0));

        StarRocksException failure = Assertions.assertThrows(StarRocksException.class,
                () -> executor.execute(stringKeyRequest(new Column("k", TypeFactory.createVarcharType(8)))));
        Assertions.assertTrue(failure.getMessage().contains("null value for non-nullable sort-key column k"),
                failure.getMessage());
    }

    private static SampleRequest stringKeyRequest(Column sortKeyColumn) {
        return partitionRequest("db", "tbl", "p1", List.of(sortKeyColumn.getName()), List.of(), List.of(), 0L,
                List.of(sortKeyColumn), List.of());
    }

    private static SampleRequest partitionRequest(
            String dbName,
            String tableName,
            String partitionName,
            List<String> sortKeySourceColumnNames,
            List<SecondaryIndexSpec> secondaryIndexSortKeys,
            List<String> partitionSourceColumnNames,
            long partitionSizeBytes,
            List<Column> sortKeyColumns,
            List<Column> partitionSourceColumns) {
        ComputeResource computeResource = mock(ComputeResource.class);
        InternalPartitionScanContext scanContext = new InternalPartitionScanContext(
                dbName, tableName, partitionName,
                sortKeySourceColumnNames, partitionSourceColumnNames,
                partitionSizeBytes, computeResource);
        return new SampleRequest(
                scanContext, sortKeyColumns, secondaryIndexSortKeys, partitionSourceColumns,
                /*sampleByteLimit=*/ Long.MAX_VALUE, /*seed=*/ 0L);
    }

    // ---------------------------------------------------------------------------
    // Scanned-bytes-drive-the-rate / Estimates-keep-the-total tests.
    // ---------------------------------------------------------------------------

    @Test
    void partitionProjectionReusesAnIdentifierCaseInsensitivelyButAnExpressionOnlyExactly() {
        // Column names are case-insensitive, so `k` reuses `K`; a string literal is data, so
        // concat('A', r) must get its own cell rather than read concat('a', r)'s value.
        String sql = AbstractSqlSampleSubqueryExecutor.buildSampleSql("t", null,
                List.of("`K`", "CAST(concat('a', `r`) AS varchar(8))"),
                List.of("`k`", "CAST(concat('A', `r`) AS varchar(8))", "CAST(concat('a', `r`) AS varchar(8))"),
                1.0, 10, 0L);

        Assertions.assertTrue(sql.startsWith("SELECT `K`, CAST(concat('a', `r`) AS varchar(8)), "
                + "CAST(concat('A', `r`) AS varchar(8)) FROM t WHERE"), sql);
    }

    @Test
    void longQuotedIdentifierCanBeReusedWithoutRegexRecursion() {
        String lower = "`" + "a".repeat(20_000) + "``b`";
        String upper = "`" + "A".repeat(20_000) + "``B`";

        String sql = AbstractSqlSampleSubqueryExecutor.buildSampleSql("t", null,
                List.of(lower), List.of(upper), 1.0, 10, 0L);

        Assertions.assertTrue(sql.startsWith("SELECT " + lower + " FROM t WHERE"));
    }

    @Test
    void samplingRateFollowsTheScannedBytesWhileEstimatesKeepTheWholeInput() throws Exception {
        long totalBytes = 100L << 30;
        long scannedBytes = 1L << 30;
        List<Estimates.PartitionSourceBytes> breakdown = List.of(new Estimates.PartitionSourceBytes(
                List.of(Variant.of(VarcharType.VARCHAR, "a")), totalBytes));
        StringBuilder capturedSql = new StringBuilder();
        AbstractSqlSampleSubqueryExecutor executor = fixedSpecExecutor(
                new AbstractSqlSampleSubqueryExecutor.SampleSpec("t", null, totalBytes, mock(ComputeResource.class),
                        List.of("`k`"), List.of(), List.of(bigintColumn("k")), List.of(), 0L, false,
                        scannedBytes, breakdown, SampleSessionSemantics.NONE),
                capturedSql);

        SampleSubqueryExecutor.SampleExecution execution = executor.execute(new SampleRequest(
                PresplitTestSupport.DUMMY_CONTEXT, List.of(bigintColumn("k")), Long.MAX_VALUE, 0L));

        Assertions.assertTrue(capturedSql.toString().contains("rand(0) < "
                        + AbstractSqlSampleSubqueryExecutor.pickSamplingRate(scannedBytes) + " ORDER BY"),
                "the rate targets the bytes the sample reads: " + capturedSql);
        Assertions.assertEquals(totalBytes, execution.estimates().totalBytes(), "tablet sizing sees every file");
        Assertions.assertEquals(breakdown, execution.estimates().partitionSourceBytes());
    }

    @Test
    void existingSpecConstructorsScanTheWholeInput() {
        AbstractSqlSampleSubqueryExecutor.SampleSpec spec = new AbstractSqlSampleSubqueryExecutor.SampleSpec(
                "t", null, 42L, mock(ComputeResource.class), List.of("`k`"), List.of(),
                List.of(bigintColumn("k")), List.of());

        Assertions.assertEquals(42L, spec.scannedInputBytes());
        Assertions.assertTrue(spec.partitionSourceBytes().isEmpty());
    }

    @Test
    void theFilteredInputEstimateCannotBeCombinedWithAFileSubset() {
        Assertions.assertThrows(IllegalArgumentException.class, () -> new AbstractSqlSampleSubqueryExecutor.SampleSpec(
                "t", "k > 1", 100L, mock(ComputeResource.class), List.of("`k`"), List.of(),
                List.of(bigintColumn("k")), List.of(), 10L, true, 50L, List.of(), SampleSessionSemantics.NONE));
    }

    /**
     * A built context whose warehouse switch replaces its session variable with a copy of {@code warehouseDefaults},
     * as {@code ConnectContext.setCurrentWarehouse} does; it sets the thread-local context only if asked to.
     */
    private static ConnectContext contextSwitchingTo(long warehouseId, SessionVariable warehouseDefaults) {
        AtomicReference<SessionVariable> current = new AtomicReference<>(new SessionVariable());
        ConnectContext context = mock(ConnectContext.class);
        when(context.getSessionVariable()).thenAnswer(ignored -> current.get());
        doAnswer(ignored -> {
            current.set((SessionVariable) warehouseDefaults.clone());
            return null;
        }).when(context).setCurrentWarehouseId(warehouseId);
        doCallRealMethod().when(context).setThreadLocalInfo();
        return context;
    }

    @Test
    void aHitFlagSpecMovesThePredicateIntoTheLastProjection() throws Exception {
        StringBuilder capturedSql = new StringBuilder();
        fixedSpecExecutor(new AbstractSqlSampleSubqueryExecutor.SampleSpec("t", "`k` > 1", 100L,
                mock(ComputeResource.class), List.of("`k`"), List.of("`p`"), List.of(bigintColumn("k")),
                List.of(bigintColumn("p")), 0L, false, 100L, List.of(), SampleSessionSemantics.NONE, true), capturedSql)
                .execute(new SampleRequest(PresplitTestSupport.DUMMY_CONTEXT, List.of(bigintColumn("k")),
                        Long.MAX_VALUE, 0L));

        Assertions.assertEquals("SELECT `k`, `p`, CASE WHEN (`k` > 1) THEN 1 ELSE 0 END FROM t WHERE rand(0) < 1.0 "
                + "ORDER BY rand(6510615555426900570) LIMIT 200000", capturedSql.toString());
    }

    @Test
    void theHitFlagCannotBeCombinedWithTheFilteredInputEstimate() {
        Assertions.assertThrows(IllegalArgumentException.class, () -> new AbstractSqlSampleSubqueryExecutor.SampleSpec(
                "t", "k > 1", 100L, mock(ComputeResource.class), List.of("`k`"), List.of(),
                List.of(bigintColumn("k")), List.of(), 10L, true, 100L, List.of(), SampleSessionSemantics.NONE, true));
    }

    @Test
    void theHitFlagNeedsAPredicate() {
        Assertions.assertThrows(IllegalArgumentException.class, () -> new AbstractSqlSampleSubqueryExecutor.SampleSpec(
                "t", null, 100L, mock(ComputeResource.class), List.of("`k`"), List.of(),
                List.of(bigintColumn("k")), List.of(), 0L, false, 100L, List.of(), SampleSessionSemantics.NONE, true));
    }

    @Test
    void allHitEntriesNearLongMaxKeepTheirBytes() throws Exception {
        List<Estimates.PartitionSourceBytes> breakdown = List.of(
                new Estimates.PartitionSourceBytes(List.of(Variant.of(VarcharType.VARCHAR, "a")), Long.MAX_VALUE - 1),
                new Estimates.PartitionSourceBytes(List.of(Variant.of(VarcharType.VARCHAR, "b")), 1L));
        SampleSubqueryExecutor.SampleExecution execution = fixedSpecExecutor(
                new AbstractSqlSampleSubqueryExecutor.SampleSpec("t", "`k` > 1", Long.MAX_VALUE,
                        mock(ComputeResource.class), List.of("`k`"), List.of("`p`"), List.of(bigintColumn("k")),
                        List.of(new Column("p", VarcharType.VARCHAR)), 0L, false, 100L, breakdown,
                        SampleSessionSemantics.NONE, true),
                new StringBuilder(), "{\"data\":[5,\"a\",1]}", "{\"data\":[6,\"b\",1]}")
                .execute(new SampleRequest(PresplitTestSupport.DUMMY_CONTEXT, List.of(bigintColumn("k")),
                        Long.MAX_VALUE, 0L));

        Assertions.assertEquals(Long.MAX_VALUE, execution.estimates().totalBytes());
        Assertions.assertEquals(List.of(Long.MAX_VALUE - 1, 1L),
                execution.estimates().partitionSourceBytes().stream()
                        .map(Estimates.PartitionSourceBytes::bytes).toList());
        Assertions.assertEquals(2, Lists.newArrayList(execution.rows()).size());
    }

    private static AbstractSqlSampleSubqueryExecutor fixedSpecExecutor(
            AbstractSqlSampleSubqueryExecutor.SampleSpec spec, StringBuilder capturedSql, String... rowJsons) {
        return new AbstractSqlSampleSubqueryExecutor("test ", (sql, computeResource, ignoredTimeout) -> {
            capturedSql.append(sql);
            return rowJsons.length == 0 ? List.of() : List.of(jsonResultBatch(rowJsons));
        }) {
            @Override
            protected SampleSpec resolveSampleSpec(SampleRequest request) {
                return spec;
            }
        };
    }
}
