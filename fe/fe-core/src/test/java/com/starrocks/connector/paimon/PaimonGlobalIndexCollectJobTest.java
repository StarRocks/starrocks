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

package com.starrocks.connector.paimon;

import com.starrocks.catalog.Column;
import com.starrocks.catalog.PaimonTable;
import com.starrocks.catalog.ResourceGroupClassifier;
import com.starrocks.catalog.TableName;
import com.starrocks.common.Status;
import com.starrocks.common.VectorIndexParams;
import com.starrocks.planner.PaimonGlobalIndexScanNode;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.CoordinatorPreprocessor;
import com.starrocks.qe.SessionVariable;
import com.starrocks.qe.scheduler.Coordinator;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.analyzer.Authorizer;
import com.starrocks.sql.ast.SystemVariable;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.IntLiteral;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.system.BackendResourceStat;
import com.starrocks.thrift.THdfsScanRange;
import com.starrocks.thrift.TPaimonGlobalIndexScanRange;
import com.starrocks.thrift.TResultBatch;
import com.starrocks.thrift.TResultSinkType;
import com.starrocks.thrift.TRowFormat;
import com.starrocks.thrift.TScanRange;
import com.starrocks.thrift.TScanRangeLocations;
import com.starrocks.thrift.TWorkGroup;
import com.starrocks.type.IntegerType;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Mock;
import mockit.MockUp;
import org.apache.paimon.globalindex.GlobalIndexResult;
import org.apache.paimon.globalindex.GlobalIndexResultSerializer;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.RoaringNavigableMap64;
import org.apache.thrift.TSerializer;
import org.apache.thrift.protocol.TCompactProtocol;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CancellationException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class PaimonGlobalIndexCollectJobTest {
    private static final long BUDGET = 64L * 1024 * 1024;
    private ConnectContext caller;
    private PaimonTable table;
    private PaimonGlobalIndexRequest request;

    @BeforeAll
    static void beforeAll() {
        UtFrameUtils.createMinStarRocksCluster();
    }

    @BeforeEach
    void setUp() {
        caller = UtFrameUtils.createDefaultCtx();
        caller.setStartTime();
        caller.setThreadLocalInfo();
        TWorkGroup group = new TWorkGroup();
        group.setName("caller_group");
        caller.setResourceGroup(group);
        table = mock(PaimonTable.class);
        when(table.getCatalogName()).thenReturn("pa`imon");
        when(table.getCatalogDBName()).thenReturn("d`b");
        when(table.getCatalogTableName()).thenReturn("t`bl");
        request = PaimonGlobalIndexRequest.builder("file:/orders", 42, 0, 1000)
                .withScalarPredicate(new BinaryPredicateOperator(BinaryType.EQ,
                        new ColumnRefOperator(1, IntegerType.INT, "k", true),
                        ConstantOperator.createInt(1)), Map.of(1, DataTypes.FIELD(7, "k", DataTypes.INT())))
                .build();
    }

    @AfterEach
    void tearDown() {
        ConnectContext.remove();
    }

    private PaimonGlobalIndexCollectJob job(long budget) {
        return new PaimonGlobalIndexCollectJob(table, request, budget);
    }

    private static String requestToken(PaimonGlobalIndexCollectJob job) {
        String sql = job.getSql();
        return UUID.fromString(sql.substring(sql.lastIndexOf(" = '") + 4, sql.length() - 1)).toString();
    }

    // Keep collection, context setup and result validation real; replace only execution of the internal SQL.
    private PaimonGlobalIndexCollectJob collectingJob(int expected, TResultBatch... batches) {
        var job = spy(job(BUDGET));
        var coordinator = mock(Coordinator.class);
        when(coordinator.getExecStatus()).thenReturn(Status.OK);
        var scan = mock(PaimonGlobalIndexScanNode.class);
        when(coordinator.getScanNodes()).thenReturn(List.of(scan));
        List<TScanRangeLocations> ranges = new ArrayList<>();
        for (int id = 0; id < expected; id++) {
            TPaimonGlobalIndexScanRange range = new TPaimonGlobalIndexScanRange();
            range.setShard_id(id);
            range.setRange_from(256L * id);
            range.setRange_to(256L * id + 255);
            ranges.add(new TScanRangeLocations().setScan_range(new TScanRange()
                    .setHdfs_scan_range(new THdfsScanRange().setPaimon_global_index_scan_range(range))));
            when(scan.getShardRange(id)).thenReturn(range);
        }
        when(scan.getShardCount()).thenReturn(expected);
        when(scan.getScanRangeLocations(0)).thenAnswer(call -> new ArrayList<>(ranges));
        doReturn(coordinator).when(job).getMetadataJobCoord();
        doAnswer(call -> {
            assertSame(request, job.getContext().requireMetadataRequest(requestToken(job), PaimonGlobalIndexRequest.class));
            for (TResultBatch batch : batches) {
                job.getResultConsumer().accept(batch);
            }
            job.getContext().getState().setEof();
            return null;
        }).when(job).asyncCollectMetadata();
        return job;
    }

    private static byte[] result(long... ids) throws Exception {
        RoaringNavigableMap64 rows = new RoaringNavigableMap64();
        for (long id : ids) {
            rows.add(id);
        }
        return new GlobalIndexResultSerializer().serialize(GlobalIndexResult.create(rows));
    }

    private static ByteBuffer row(long id, byte[] bitmap) throws Exception {
        ByteBuffer data = ByteBuffer.allocate(16 + bitmap.length).order(ByteOrder.LITTLE_ENDIAN);
        data.putLong(id).putLong(bitmap.length).put(bitmap);
        return wire(new byte[] {1, 1}, data.array());
    }

    private static ByteBuffer wire(byte[] nulls, byte[] data) throws Exception {
        TRowFormat format = new TRowFormat();
        format.setNull_bits(nulls);
        format.setPacked_data(data);
        return ByteBuffer.wrap(new TSerializer(new TCompactProtocol.Factory()).serialize(format));
    }

    private static TResultBatch batch(ByteBuffer... rows) {
        TResultBatch result = new TResultBatch();
        result.setRows(List.of(rows));
        return result;
    }

    private void rejects(ByteBuffer row, String message) {
        Exception error = assertThrows(IllegalStateException.class, () -> job(BUDGET).getResultConsumer().accept(batch(row)));
        assertTrue(error.getMessage().contains(message), error.getMessage());
    }

    private void annRequest(int k) {
        annRequest(VectorIndexParams.MetricsType.L2_DISTANCE, k);
    }

    private void annRequest(VectorIndexParams.MetricsType metricType, int k) {
        request = PaimonGlobalIndexRequest.builder("file:/orders", 42, 0, 1000)
                .withVector(7, "vec", metricType, List.of(1.0f, 2.0f), k)
                .build();
    }

    private static byte[] annResult(long[] ids, float[] scores) {
        ByteBuffer data = ByteBuffer.allocate(4 + 12 * ids.length).order(ByteOrder.LITTLE_ENDIAN);
        data.putInt(ids.length);
        for (int i = 0; i < ids.length; i++) {
            data.putLong(ids[i]).putFloat(scores[i]);
        }
        return data.array();
    }

    @Test
    void testAnnGlobalTopKAndEmptyShard() throws Exception {
        annRequest(2);
        var job = collectingJob(3, batch(
                row(2, annResult(new long[0], new float[0])),
                row(1, annResult(new long[] {300, 256}, new float[] {1, 0})),
                row(0, annResult(new long[] {1, 2}, new float[] {0, 2}))));
        var collected = job.collect(caller);
        assertTrue(collected.ann());
        assertEquals(new PaimonGlobalIndexPlanInfo.Details("lumina", List.of("vec"), 42, 3, 2), collected.details());
        var result = collected.result().results();
        assertEquals(2, result.getLongCardinality());
        assertTrue(result.contains(1) && result.contains(256));
        assertTrue(job.getResultQueue().isEmpty());
    }

    @Test
    void testAnnCollectSucceedsAfterScanRangeLocationsShuffled() throws Exception {
        annRequest(2);
        var job = collectingJob(2, batch(
                row(1, annResult(new long[] {300, 256}, new float[] {1.0f, 0.2f})),
                row(0, annResult(new long[] {1, 2}, new float[] {0.1f, 2.0f}))));
        var scan = (PaimonGlobalIndexScanNode) job.getMetadataJobCoord().getScanNodes().get(0);
        // Simulate HDFSBackendSelector shuffling the returned locations list in place.
        var scheduled = scan.getScanRangeLocations(0);
        java.util.Collections.reverse(scheduled);
        assertEquals(1, scheduled.get(0).getScan_range().getHdfs_scan_range()
                .getPaimon_global_index_scan_range().getShard_id());

        var collected = job.collect(caller);
        assertTrue(collected.ann());
        assertEquals(new PaimonGlobalIndexPlanInfo.Details("lumina", List.of("vec"), 42, 2, 2), collected.details());
        var result = collected.result().results();
        assertEquals(2, result.getLongCardinality());
        assertTrue(result.contains(1) && result.contains(256));
    }

    @Test
    void testAnnMultiShardCosineAndInnerProductWithNegativeScoresAndLimitOffset() throws Exception {
        // Cosine with LIMIT 2 OFFSET 2 (k = 4) across 3 shards, including ties and an empty shard.
        annRequest(VectorIndexParams.MetricsType.COSINE_SIMILARITY, 4);
        var cosineJob = collectingJob(3, batch(
                row(2, annResult(new long[0], new float[0])),
                row(1, annResult(new long[] {256, 260, 270}, new float[] {0.0f, 0.25f, 0.9f})),
                row(0, annResult(new long[] {5, 10, 20}, new float[] {0.1f, 0.25f, 0.5f}))));
        var cosineCollected = cosineJob.collect(caller);
        assertTrue(cosineCollected.ann());
        assertEquals(new PaimonGlobalIndexPlanInfo.Details("lumina", List.of("vec"), 42, 3, 4),
                cosineCollected.details());
        var cosineRows = cosineCollected.result().results();
        assertEquals(4, cosineRows.getLongCardinality());
        assertTrue(cosineRows.contains(256) && cosineRows.contains(5)
                && cosineRows.contains(10) && cosineRows.contains(260));

        // Inner product with positive, zero, and negative raw inner products (BE negates scores to lower-is-better).
        // Raw inner products: shard0: id=1 (+10 -> -10), id=2 (-3 -> +3), id=3 (-8 -> +8)
        //                     shard1: id=260 (+4 -> -4), id=261 (0 -> 0), id=262 (-2 -> +2)
        // Top-4 (e.g. LIMIT 2 OFFSET 2): id=1 (-10), id=260 (-4), id=261 (0), id=262 (+2)
        annRequest(VectorIndexParams.MetricsType.INNER_PRODUCT, 4);
        var ipJob = collectingJob(2, batch(
                row(0, annResult(new long[] {1, 2, 3}, new float[] {-10.0f, 3.0f, 8.0f})),
                row(1, annResult(new long[] {260, 261, 262}, new float[] {-4.0f, 0.0f, 2.0f}))));
        var ipCollected = ipJob.collect(caller);
        assertTrue(ipCollected.ann());
        assertEquals(new PaimonGlobalIndexPlanInfo.Details("lumina", List.of("vec"), 42, 2, 4),
                ipCollected.details());
        var ipRows = ipCollected.result().results();
        assertEquals(4, ipRows.getLongCardinality());
        assertTrue(ipRows.contains(1) && ipRows.contains(260) && ipRows.contains(261) && ipRows.contains(262));
        assertFalse(ipRows.contains(2));
        assertFalse(ipRows.contains(3));
    }

    @Test
    void testAnnCppLittleEndianResult() throws Exception {
        annRequest(1);
        // C++ uint32 count=1, int64 global row ID=300, float lower-is-better score=1.5.
        byte[] cpp = HexFormat.of().parseHex("010000002c010000000000000000c03f");
        var job = collectingJob(2, batch(row(0, annResult(new long[0], new float[0])), row(1, cpp)));
        var result = job.collect(caller).result().results();
        assertEquals(1, result.getLongCardinality());
        assertTrue(result.contains(300));
    }

    @Test
    void testAnnRejectsOutOfRangeDuplicateAndNonFiniteRows() throws Exception {
        annRequest(2);
        for (byte[] invalid : List.of(
                annResult(new long[] {256}, new float[] {0}),
                annResult(new long[] {-1}, new float[] {0}),
                annResult(new long[] {1, 1}, new float[] {0, 1}),
                annResult(new long[] {1}, new float[] {Float.NaN}),
                annResult(new long[] {1}, new float[] {Float.POSITIVE_INFINITY}),
                annResult(new long[] {1, 2, 3}, new float[] {0, 1, 2}),
                new byte[] {-1, -1, -1, -1}, new byte[3], new byte[5])) {
            var job = collectingJob(1, batch(row(0, invalid)));
            assertThrows(IllegalStateException.class, () -> job.collect(caller));
        }
    }

    @Test
    void testAnnRejectsBudgetAndUnplannedResults() throws Exception {
        annRequest(2);
        byte[] empty = annResult(new long[0], new float[0]);
        var bounded = job(900);
        Exception error = assertThrows(IllegalStateException.class,
                () -> bounded.getResultConsumer().accept(batch(row(0, empty))));
        assertTrue(error.getMessage().contains("collection budget"), error.getMessage());
        assertThrows(IllegalStateException.class, () -> job(BUDGET).getResultConsumer().accept(batch(row(0, empty))));
        var missingScans = collectingJob(1, batch(row(0, empty)));
        when(missingScans.getMetadataJobCoord().getScanNodes()).thenReturn(null);
        assertTrue(assertThrows(IllegalStateException.class, () -> missingScans.collect(caller))
                .getMessage().contains("Unexpected Paimon Global Index metadata plan"));
    }

    @Test
    void testAnnRejectsMissingDuplicateAndUnexpectedShards() throws Exception {
        annRequest(1);
        byte[] empty = annResult(new long[0], new float[0]);
        assertThrows(IllegalStateException.class, () -> collectingJob(2, batch(row(0, empty))).collect(caller));
        assertThrows(IllegalStateException.class,
                () -> collectingJob(1, batch(row(0, empty), row(0, empty))).collect(caller));
        assertThrows(IllegalStateException.class, () -> collectingJob(1, batch(row(1, empty))).collect(caller));
    }

    @Test
    void testMergeOutOfOrderShardsAndPreserveCallerPolicy() throws Exception {
        GlobalStateMgr.getCurrentState().getVariableMgr().setSystemVariable(caller.getSessionVariable(),
                new SystemVariable(SessionVariable.QUERY_MEM_LIMIT, new IntLiteral(32 * 1024 * 1024)), false);
        caller.getSessionVariable().setSqlSelectLimit(1);
        caller.getSessionVariable().setEnableSPMRewrite(true);
        caller.getSessionVariable().setEnableMetadataProfile(true);
        caller.getSessionVariable().setPipelineDop(16);
        caller.getSessionVariable().setEnableScanDataCache(false);
        caller.getSessionVariable().setDataCachePopulateMode("never");
        ByteBuffer first = row(2, result(3, (1L << 32) + 7));
        // RPC buffers need not start at offset zero, and the consumer must not advance their positions.
        ByteBuffer sliced = ByteBuffer.allocate(first.remaining() + 5);
        sliced.position(5);
        sliced.put(first.duplicate()).flip().position(5);
        var job = collectingJob(3, batch(sliced, row(0, result(1, 3))), batch(row(1, result())));
        var collected = job.collect(caller);
        assertFalse(collected.ann());
        assertEquals(new PaimonGlobalIndexPlanInfo.Details("btree", List.of("k"), 42, 3, 3), collected.details());
        var aggregate = collected.result().results();
        assertEquals(3, aggregate.getLongCardinality());
        assertTrue(aggregate.contains(1) && aggregate.contains(3) && aggregate.contains((1L << 32) + 7));
        assertEquals(5, sliced.position());
        assertTrue(job.getResultQueue().isEmpty());
        assertEquals(TResultSinkType.CUSTOMIZED, job.getSinkType());
        assertEquals("SELECT shard_id, index_result FROM `pa``imon`.`d``b`.`t``bl$paimon_global_index`"
                + " WHERE predicate = '" + requestToken(job) + "'", job.getSql());
        assertThrows(IllegalArgumentException.class,
                () -> job.getContext().requireMetadataRequest(requestToken(job), PaimonGlobalIndexRequest.class));
        var child = job.getContext();
        assertSame(caller, child.getParent());
        assertTrue(child.isMetadataContext());
        assertTrue(child.isNeedQueued());
        assertFalse(child.getSessionVariable().isEnableSPMRewrite());
        assertFalse(child.getSessionVariable().isEnableShortCircuit());
        assertTrue(child.getSessionVariable().isEnableProfile());
        assertEquals("caller_group", child.getSessionVariable().getResourceGroup());
        assertEquals(32 * 1024 * 1024, child.getSessionVariable().getQueryMemLimit());
        assertEquals(SessionVariable.DEFAULT_SELECT_LIMIT, child.getSessionVariable().getSqlSelectLimit());
        assertEquals(1, child.getSessionVariable().getChunkSize());
        assertEquals(8, child.getSessionVariable().getPipelineDop());
        assertFalse(child.getSessionVariable().isEnableScanDataCache());
        assertEquals("never", child.getSessionVariable().getDataCachePopulateMode().modeName());
        assertEquals(1, caller.getSessionVariable().getSqlSelectLimit());
        assertTrue(caller.getSessionVariable().isEnableSPMRewrite());
    }

    @ParameterizedTest
    @CsvSource({"0, 64, 32, 8", "0, 4, 32, 4", "2, 64, 32, 2", "16, 4, 32, 8", "0, 64, 1, 1"})
    void testMetadataDopRespectsCallerEffectiveParallelism(int pipelineDop, int maxPipelineDop,
                                                         int defaultDop, int expectedDop) throws Exception {
        caller.getSessionVariable().setEnablePipelineEngine(true);
        caller.getSessionVariable().setPipelineDop(pipelineDop);
        caller.getSessionVariable().setMaxPipelineDop(maxPipelineDop);
        new MockUp<BackendResourceStat>() {
            @Mock
            public int getDefaultDOP(long warehouseId) {
                assertEquals(caller.getCurrentWarehouseId(), warehouseId);
                return defaultDop;
            }
        };
        var job = collectingJob(1, batch(row(0, result())));
        job.collect(caller);
        assertEquals(expectedDop, job.getContext().getSessionVariable().getPipelineDop());
        assertEquals(caller.getCurrentWarehouseId(), job.getContext().getCurrentWarehouseId());
        assertEquals(pipelineDop, caller.getSessionVariable().getPipelineDop());
        assertEquals(maxPipelineDop, caller.getSessionVariable().getMaxPipelineDop());
    }

    @ParameterizedTest
    @CsvSource({"0, 1", "-1, 1", "3, 3", "16, 8"})
    void testMetadataDopBoundsNonPipelineCaller(int parallelInstances, int expectedDop) throws Exception {
        caller.getSessionVariable().setEnablePipelineEngine(false);
        caller.getSessionVariable().setParallelExecInstanceNum(parallelInstances);
        var job = collectingJob(1, batch(row(0, result())));
        job.collect(caller);
        assertTrue(job.getContext().getSessionVariable().isEnablePipelineEngine());
        assertEquals(expectedDop, job.getContext().getSessionVariable().getPipelineDop());
        assertFalse(caller.getSessionVariable().isEnablePipelineEngine());
        assertEquals(parallelInstances, caller.getSessionVariable().getParallelExecInstanceNum());
    }

    @Test
    void testResourceGroupClassificationUsesCallerIdentity() throws Exception {
        caller.setResourceGroup(null);
        new MockUp<CoordinatorPreprocessor>() {
            @Mock
            public TWorkGroup prepareResourceGroup(ConnectContext context, ResourceGroupClassifier.QueryType queryType) {
                assertSame(caller, context);
                assertEquals(ResourceGroupClassifier.QueryType.SELECT, queryType);
                return new TWorkGroup().setName("classified_for_caller");
            }
        };
        var job = collectingJob(1, batch(row(0, result())));
        job.collect(caller);
        assertEquals("classified_for_caller", job.getContext().getSessionVariable().getResourceGroup());
    }

    @Test
    void testPaimonCppV1AndJavaV2Results() throws Exception {
        // BE paimon-cpp fixture: inclusive ranges [7, 9] and [20, 20].
        byte[] cpp = HexFormat.of().parseHex(
                "000000010000001f0100000000000000000000003b30000001000003000200070002001400000000000000");
        var merged = collectingJob(2, batch(row(0, cpp), row(1, result(20, 30)))).collect(caller).result().results();
        assertEquals(5, merged.getLongCardinality());
        for (long id : new long[] {7, 8, 9, 20, 30}) {
            assertTrue(merged.contains(id));
        }
        var empty = collectingJob(1, batch(row(0, result()))).collect(caller);
        assertEquals(0, empty.details().candidateRowIds());
        assertEquals(0, empty.result().results().getLongCardinality());
    }

    @Test
    void testManyDisjointPortableBitmapContainers() throws Exception {
        long[] ids = new long[4096];
        for (int i = 0; i < ids.length; i++) {
            ids[i] = ((long) i << 32) + (1L << 16);
        }
        var merged = collectingJob(1, batch(row(0, result(ids)))).collect(caller).result().results();
        assertEquals(ids.length, merged.getLongCardinality());
        for (long id : ids) {
            assertTrue(merged.contains(id));
        }
    }

    @Test
    void testMissingDuplicateAndInvalidShardIds() throws Exception {
        for (var job : List.of(collectingJob(1), collectingJob(0),
                collectingJob(2, batch(row(0, result()))), collectingJob(1, batch(row(1, result()))))) {
            assertTrue(assertThrows(IllegalStateException.class, () -> job.collect(caller))
                    .getMessage().contains("Incomplete Paimon Global Index shard results"));
        }
        var duplicate = collectingJob(2, batch(row(0, result()), row(0, result())));
        assertTrue(assertThrows(IllegalStateException.class, () -> duplicate.collect(caller))
                .getMessage().contains("duplicate"));
        rejects(row(-1, result()), "Invalid or duplicate");
        rejects(row(PaimonGlobalIndexPlanner.MAX_SHARDS, result()), "Invalid or duplicate");
    }

    @Test
    void testRejectMalformedCustomizedRows() throws Exception {
        rejects(wire(new byte[] {1, 0}, new byte[16]), "Missing");
        rejects(wire(new byte[] {1}, new byte[16]), "Missing");
        rejects(wire(new byte[] {1, 1}, ByteBuffer.allocate(16).order(ByteOrder.LITTLE_ENDIAN)
                .putLong(0).putLong(Long.MAX_VALUE).array()), "Invalid or duplicate");
        rejects(ByteBuffer.wrap(new byte[] {1, 2, 3}), "Cannot collect");
    }

    @Test
    void testRejectInvalidResultEnvelopeBeforeSdkAllocation() throws Exception {
        byte[] valid = result(1);
        int lengthOffset = ByteBuffer.wrap(valid).getInt() == 2 ? 5 : 4;
        List<byte[]> invalid = new ArrayList<>();
        byte[] version = valid.clone();
        ByteBuffer.wrap(version).putInt(99);
        invalid.add(version);
        byte[] length = valid.clone();
        ByteBuffer.wrap(length).putInt(lengthOffset, Integer.MAX_VALUE);
        invalid.add(length);
        byte[] scores = valid.clone();
        ByteBuffer.wrap(scores).putInt(scores.length - 4, 1);
        invalid.add(scores);
        byte[] header = valid.clone();
        ByteBuffer.wrap(header).order(ByteOrder.LITTLE_ENDIAN).putLong(lengthOffset + 4, Long.MAX_VALUE);
        invalid.add(header);
        byte[] trailing = new byte[valid.length + 1];
        System.arraycopy(valid, 0, trailing, 0, valid.length - 4);
        ByteBuffer.wrap(trailing).putInt(lengthOffset, ByteBuffer.wrap(valid).getInt(lengthOffset) + 1);
        invalid.add(trailing);
        if (lengthOffset == 5) {
            byte[] kind = valid.clone();
            kind[4] = 1;
            invalid.add(kind);
        }
        for (byte[] bytes : invalid) {
            rejects(row(0, bytes), "Cannot collect");
        }
    }

    @Test
    void testBoundSerializedAndExpandedResultMemory() throws Exception {
        var tiny = job(8);
        assertTrue(assertThrows(IllegalStateException.class,
                () -> tiny.getResultConsumer().accept(batch(row(0, result())))).getMessage().contains("collection budget"));
        var expanded = job(1024);
        assertTrue(assertThrows(IllegalStateException.class,
                () -> expanded.getResultConsumer().accept(batch(row(0, result(1, 2, 3)))))
                .getMessage().contains("bitmap exceeds"));
        var cumulative = job(1024);
        cumulative.getResultConsumer().accept(batch(row(0, result(1, 2))));
        assertTrue(assertThrows(IllegalStateException.class,
                () -> cumulative.getResultConsumer().accept(batch(row(1, result(1)))))
                .getMessage().contains("bitmap exceeds"));
        rejects(ByteBuffer.allocate((int) request.getResultBytesLimit() + 1025), "collection budget");
    }

    @Test
    void testCancelledCollectionClearsRequestBinding() {
        var job = collectingJob(1);
        doAnswer(call -> {
            assertSame(request, job.getContext().requireMetadataRequest(requestToken(job), PaimonGlobalIndexRequest.class));
            throw new CancellationException();
        }).when(job).asyncCollectMetadata();
        assertThrows(CancellationException.class, () -> job.collect(caller));
        assertThrows(IllegalArgumentException.class,
                () -> job.getContext().requireMetadataRequest(requestToken(job), PaimonGlobalIndexRequest.class));
        assertSame(caller, ConnectContext.get());
    }

    @Test
    void testFailedAndUnexpectedPlansDoNotReturnPartialResults() {
        var failed = collectingJob(1);
        doAnswer(call -> {
            failed.getContext().getState().setError("backend failed");
            return null;
        }).when(failed).asyncCollectMetadata();
        assertTrue(assertThrows(IllegalStateException.class, () -> failed.collect(caller))
                .getMessage().contains("backend failed"));
        assertThrows(IllegalArgumentException.class,
                () -> failed.getContext().requireMetadataRequest(requestToken(failed), PaimonGlobalIndexRequest.class));
        var failedAtEof = collectingJob(1);
        when(failedAtEof.getMetadataJobCoord().getExecStatus()).thenReturn(Status.internalError("provider unavailable"));
        assertTrue(assertThrows(IllegalStateException.class, () -> failedAtEof.collect(caller))
                .getMessage().contains("provider unavailable"));
        var wrongPlan = collectingJob(1);
        when(wrongPlan.getMetadataJobCoord().getScanNodes()).thenReturn(List.of());
        assertTrue(assertThrows(IllegalStateException.class, () -> wrongPlan.collect(caller))
                .getMessage().contains("Unexpected"));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testPoliciesPreventInternalExecution(boolean rowPolicy) {
        new MockUp<Authorizer>() {
            @Mock
            public Map<String, Expr> getColumnMaskingPolicy(ConnectContext context, TableName name, List<Column> columns) {
                assertSame(caller, context);
                return rowPolicy ? Map.of() : Map.of("k", mock(Expr.class));
            }

            @Mock
            public Expr getRowAccessPolicy(ConnectContext context, TableName name) {
                assertSame(caller, context);
                return rowPolicy ? mock(Expr.class) : null;
            }
        };
        var job = collectingJob(1);
        assertTrue(assertThrows(IllegalArgumentException.class, () -> job.collect(caller))
                .getMessage().contains("row or masking policies"));
        verify(job, never()).asyncCollectMetadata();
    }
}
