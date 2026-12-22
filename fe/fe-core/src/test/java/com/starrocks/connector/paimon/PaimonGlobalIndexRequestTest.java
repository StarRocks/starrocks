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

import com.google.gson.JsonParser;
import com.starrocks.common.VectorIndexParams;
import com.starrocks.connector.paimon.PaimonGlobalIndexRequest.PartitionBucket;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.InPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.thrift.TPaimonGlobalIndexRequestKind;
import com.starrocks.type.IntegerType;
import com.starrocks.type.VarcharType;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.Range;
import org.apache.thrift.TSerializer;
import org.apache.thrift.protocol.TCompactProtocol;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class PaimonGlobalIndexRequestTest {
    private static final PartitionBucket BUCKET = new PartitionBucket(BinaryRow.singleColumn(1), 0);

    private static PaimonGlobalIndexRequest.Builder annBuilder(int k) {
        return PaimonGlobalIndexRequest.builder("file:/orders", 42, 3, 1000)
                .withVector(7, "vec", VectorIndexParams.MetricsType.L2_DISTANCE,
                        List.of(1.0f, 2.0f, 3.0f, 4.0f), k);
    }

    private static PaimonGlobalIndexRequest ann(int k) {
        return annBuilder(k).build();
    }

    private static ScalarOperator filterPredicate() {
        return new BinaryPredicateOperator(BinaryType.EQ, new ColumnRefOperator(101, IntegerType.INT, "k", true),
                ConstantOperator.createInt(3));
    }

    @Test
    public void testFilteredAnnSchemaBindingAndImmutableInputs() {
        var ranges = new ArrayList<>(List.of(new Range(0, 99), new Range(256, 511)));
        var partition = BinaryRow.singleColumn(1);
        var visible = new HashMap<PartitionBucket, List<Range>>(Map.of(new PartitionBucket(partition, 0), ranges));
        var filtered = annBuilder(3)
                .withScalarPredicate(filterPredicate(), Map.of(101, DataTypes.FIELD(9, "k", DataTypes.INT())))
                .withPartitionVisibleRanges(visible)
                .build();
        ranges.clear();
        visible.clear();
        partition.setInt(0, 2);
        filtered.getPartitionVisibleRanges().keySet().iterator().next().partition().setInt(0, 3);
        Assertions.assertTrue(filtered.isAnn());
        Assertions.assertTrue(filtered.hasScalarPredicate());
        Assertions.assertEquals(TPaimonGlobalIndexRequestKind.ANN, filtered.getKind());
        Assertions.assertEquals(Set.of(9), filtered.getScalarFieldIds());
        Assertions.assertEquals(Set.of(7, 9), filtered.getRequiredFieldIds());
        Assertions.assertEquals(List.of(new Range(0, 99), new Range(256, 511)),
                filtered.getPartitionVisibleRanges().get(BUCKET));
        Assertions.assertThrows(UnsupportedOperationException.class, () -> filtered.getPartitionVisibleRanges().clear());
        Assertions.assertThrows(UnsupportedOperationException.class,
                () -> filtered.getPartitionVisibleRanges().get(BUCKET).clear());
        var schema = new TableSchema(3, List.of(
                DataTypes.FIELD(7, "vec", DataTypes.ARRAY(DataTypes.FLOAT().notNull()).notNull()),
                DataTypes.FIELD(9, "k", DataTypes.INT())), 9, List.of(), List.of(), Map.of(), null);
        filtered.validateVector(schema);
        filtered.validatePredicate(schema);
        var mismatchedSchema = new TableSchema(3, List.of(
                DataTypes.FIELD(7, "vec", DataTypes.ARRAY(DataTypes.FLOAT().notNull()).notNull()),
                DataTypes.FIELD(9, "k", DataTypes.BIGINT())), 9, List.of(), List.of(), Map.of(), null);
        Assertions.assertThrows(IllegalArgumentException.class, () -> filtered.validatePredicate(mismatchedSchema));
    }

    @Test
    public void testFilteredAnnScalarOnlyAndPartitionOnly() {
        var scalarOnly = annBuilder(3)
                .withScalarPredicate(filterPredicate(), Map.of(101, DataTypes.FIELD(9, "k", DataTypes.INT()))).build();
        Assertions.assertNull(scalarOnly.getPartitionVisibleRanges());
        Assertions.assertTrue(scalarOnly.isAnn());
        Assertions.assertTrue(scalarOnly.hasScalarPredicate());

        var partitionOnly = annBuilder(3)
                .withPartitionVisibleRanges(Map.of(BUCKET, List.of(new Range(3, 7)))).build();
        Assertions.assertFalse(partitionOnly.hasScalarPredicate());
        Assertions.assertTrue(partitionOnly.getScalarFieldIds().isEmpty());
        Assertions.assertFalse(partitionOnly.toBeThrift().isSetIndexes());
        Assertions.assertFalse(partitionOnly.toBeThrift().isSetPredicate_json());
        Assertions.assertEquals(List.of(new Range(3, 7)), partitionOnly.getPartitionVisibleRanges().get(BUCKET));
        Assertions.assertEquals(ann(3).toBeThrift(), partitionOnly.toBeThrift());
    }

    @Test
    public void testPartitionRangesCountOnceInPlanningBudget() {
        List<Range> ranges = new ArrayList<>();
        for (int i = 0; i < PaimonGlobalIndexPlanner.MAX_SHARDS; i++) {
            long id = (1L << 42) + 2L * i;
            ranges.add(new Range(id, id));
        }
        var partitioned = annBuilder(3).withPartitionVisibleRanges(Map.of(BUCKET, ranges)).build();
        Assertions.assertEquals(128L + BUCKET.partition().getSizeInBytes() + 32L * ranges.size(),
                partitioned.estimatedPlanningBytes() - ann(3).estimatedPlanningBytes());
        Assertions.assertEquals(ann(3).toBeThrift(), partitioned.toBeThrift());
        var other = new PartitionBucket(BUCKET.partition(), 1);
        Assertions.assertThrows(IllegalArgumentException.class, () -> annBuilder(3)
                .withPartitionVisibleRanges(Map.of(BUCKET, ranges, other, List.of(new Range(0, 0)))).build());
    }

    @Test
    public void testUtf8NameBudgetIncludesTableVectorAndBindings() {
        String path = "界".repeat((96 * 1024 - 3) / 3);
        var valid = PaimonGlobalIndexRequest.builder(path, 42, 3, 1000)
                .withVector(7, "vec", VectorIndexParams.MetricsType.L2_DISTANCE, List.of(1f), 1).build();
        Assertions.assertEquals(path, valid.getTablePath());
        Assertions.assertThrows(IllegalArgumentException.class, () -> PaimonGlobalIndexRequest.builder(path + "x", 42, 3, 1000)
                .withVector(7, "vec", VectorIndexParams.MetricsType.L2_DISTANCE, List.of(1f), 1).build());
        Assertions.assertThrows(IllegalArgumentException.class, () -> PaimonGlobalIndexRequest.builder(path, 42, 3, 1000)
                .withVector(7, "vec", VectorIndexParams.MetricsType.L2_DISTANCE, List.of(1f), 1)
                .withScalarPredicate(filterPredicate(), Map.of(101, DataTypes.FIELD(9, "k", DataTypes.INT()))).build());
    }

    @Test
    public void testBindingCountLimit() {
        Set<String> names = new HashSet<>();
        for (int i = 0; i < 4096; i++) {
            names.add("k" + i);
        }
        PaimonGlobalIndexRequest.validateNames("file:/orders", null, names);
        names.add("extra");
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> PaimonGlobalIndexRequest.validateNames("file:/orders", null, names));
    }

    @Test
    public void testLargeInPredicateForScalarAndFilteredAnn() throws Exception {
        for (var builder : List.of(PaimonGlobalIndexRequest.builder("file:/orders", 42, 3, 1000), annBuilder(3))) {
            List<ScalarOperator> args = new ArrayList<>();
            args.add(new ColumnRefOperator(101, VarcharType.VARCHAR, "k", true));
            for (int i = 0; i < 1000; i++) {
                args.add(ConstantOperator.createVarchar("x".repeat(20) + i));
            }
            var fields = Map.of(101, DataTypes.FIELD(9, "k", DataTypes.STRING()));
            var initial = builder.withScalarPredicate(new InPredicateOperator(false, args), fields).build();
            var serializer = new TSerializer(new TCompactProtocol.Factory());
            args.set(1, ConstantOperator.createVarchar("x".repeat(21 + 65530
                    - serializer.serialize(initial.toBeThrift()).length)));
            var request = builder.withScalarPredicate(new InPredicateOperator(false, args), fields).build();
            Assertions.assertEquals(65530, serializer.serialize(request.toBeThrift()).length);
            Assertions.assertTrue(request.estimatedPlanningBytes() > request.getPredicateJson().length());
            Assertions.assertEquals(request.getPredicateJson(), request.toBeThrift().getPredicate_json());
        }
    }

    @Test
    public void testFilteredAnnRejectsRangesAndIncompleteBindings() {
        for (List<Range> ranges : List.of(List.<Range>of(), List.of(new Range(-1, 3)),
                List.of(new Range(0, Long.MAX_VALUE)), List.of(new Range(0, 8), new Range(8, 10)),
                List.of(new Range(5, 7), new Range(0, 3)), Collections.nCopies(4097, new Range(0, 0)))) {
            Assertions.assertThrows(IllegalArgumentException.class,
                    () -> annBuilder(3).withPartitionVisibleRanges(Map.of(BUCKET, ranges)).build());
        }
        Assertions.assertThrows(IllegalArgumentException.class, () -> annBuilder(3)
                .withScalarPredicate(filterPredicate(), Map.of(101, DataTypes.FIELD(7, "k", DataTypes.INT())))
                .build());


    }

    @Test
    public void testAnnSchemaBinding() {
        PaimonGlobalIndexRequest request = ann(3);
        Assertions.assertTrue(request.isAnn());
        Assertions.assertNull(request.getPartitionVisibleRanges());
        Assertions.assertEquals(PaimonGlobalIndexRequest.CURRENT_VERSION, request.getVersion());
        Assertions.assertEquals("l2", request.getVector().luminaMetric());
        Assertions.assertEquals(Set.of(7), request.getRequiredFieldIds());
        Assertions.assertFalse(request.toBeThrift().isSetPredicate_json());
        Assertions.assertFalse(request.toBeThrift().isSetIndexes());
        Assertions.assertThrows(UnsupportedOperationException.class, () -> request.getVector().queryVector().add(5f));
        TableSchema schema = new TableSchema(3L,
                List.of(new DataField(7, "vec", DataTypes.ARRAY(DataTypes.FLOAT().notNull()).notNull())),
                7, List.of(), List.of(), Map.of(), null);
        request.validateVector(schema);
        for (var type : List.of(DataTypes.ARRAY(DataTypes.FLOAT()).notNull(),
                DataTypes.ARRAY(DataTypes.FLOAT().notNull()), DataTypes.ARRAY(DataTypes.DOUBLE().notNull()).notNull())) {
            TableSchema unsupported = new TableSchema(3L, List.of(new DataField(7, "vec", type)),
                    7, List.of(), List.of(), Map.of(), null);
            Assertions.assertThrows(IllegalArgumentException.class, () -> request.validateVector(unsupported));
        }
        TableSchema renamed = new TableSchema(3L,
                List.of(new DataField(7, "renamed", DataTypes.ARRAY(DataTypes.FLOAT().notNull()).notNull())),
                7, List.of(), List.of(), Map.of(), null);
        Assertions.assertThrows(IllegalArgumentException.class, () -> request.validateVector(renamed));
    }

    @Test
    public void testAnnRejectsInvalidEnvelopeAndVector() {
        for (List<Float> values : List.of(List.<Float>of(), List.of(Float.NaN), List.of(Float.POSITIVE_INFINITY))) {
            Assertions.assertThrows(IllegalArgumentException.class, () -> PaimonGlobalIndexRequest
                    .builder("file:/orders", 42, 3, 1000)
                    .withVector(7, "vec", VectorIndexParams.MetricsType.L2_DISTANCE, values, 1).build());
        }
        for (String name : List.of("", "vec\0bad")) {
            Assertions.assertThrows(IllegalArgumentException.class, () -> PaimonGlobalIndexRequest
                    .builder("file:/orders", 42, 3, 1000)
                    .withVector(7, name, VectorIndexParams.MetricsType.L2_DISTANCE, List.of(1f), 1).build());
        }
        Assertions.assertThrows(IllegalArgumentException.class, () -> ann(Integer.MAX_VALUE));
        Assertions.assertThrows(IllegalArgumentException.class, () -> PaimonGlobalIndexRequest
                .builder("file:/orders", 42, 3, 1000)
                .withVector(7, "vec", null, List.of(1.0f, 2.0f), 1)
                .build());
        Assertions.assertThrows(IllegalArgumentException.class, () -> PaimonGlobalIndexRequest
                .builder("file:/orders", 42, 3, 1000)
                .withVector(7, "vec", VectorIndexParams.MetricsType.L2_DISTANCE,
                        Collections.nCopies(4097, 1.0f), 1)
                .build());
    }

    @Test
    public void testSchemaBoundLiteralValidation() {
        TableSchema schema = new TableSchema(3L, List.of(new DataField(7, "k", DataTypes.TINYINT())),
                7, List.of(), List.of(), Map.of(), null);
        for (String value : List.of("-128", "127")) {
            validateTinyIntPredicate(binary("tinyint", "tinyint", value));
        }
        for (String predicate : List.of(
                binary("tinyint", "tinyint", "128"), binary("tinyint", "tinyint", "-129"),
                binary("tinyint", "tinyint", "1.5"), binary("tinyint", "tinyint", "9223372036854775808"),
                binary("tinyint", "tinyint", "1e1000000000"), binary("tinyint", "tinyint", "-1e1000000000"),
                binary("tinyint", "tinyint", "1e-1000000000"),
                binary("tinyint", "varchar(" + "9".repeat(10000) + ")", "1"),
                binary("tinyint", "int", "1"), binary("int", "int", "1"),
                binary("tinyint", "varchar", "\"bad\""), binary("tinyint", "tinyint", "null"),
                "{\"o\":\"ca\",\"f\":\"starts_with\",\"a\":[{\"o\":\"cr\",\"n\":\"k\",\"t\":\"tinyint\"},"
                        + "{\"o\":\"co\",\"t\":\"tinyint\",\"v\":1}]}",
                "{\"o\":\"ip\",\"ng\":false,\"c\":{}}")) {
            Assertions.assertTimeoutPreemptively(Duration.ofSeconds(2), () ->
                    Assertions.assertThrows(IllegalArgumentException.class,
                            () -> validateTinyIntPredicate(predicate), predicate));
        }
        var request = PaimonGlobalIndexRequest.builder("file:/tmp/orders", 42, 3, 1000)
                .withScalarPredicate(new BinaryPredicateOperator(BinaryType.EQ,
                        new ColumnRefOperator(1, IntegerType.TINYINT, "k", true), ConstantOperator.createTinyInt((byte) 1)),
                        Map.of(1, DataTypes.FIELD(7, "k", DataTypes.TINYINT()))).build();
        request.validatePredicate(schema);
        TableSchema wrongName = new TableSchema(3L, List.of(new DataField(7, "renamed", DataTypes.TINYINT())),
                7, List.of(), List.of(), Map.of(), null);
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> request.validatePredicate(wrongName));
        TableSchema floatSchema = new TableSchema(3L, List.of(new DataField(7, "k", DataTypes.FLOAT())),
                7, List.of(), List.of(), Map.of(), null);
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> request.validatePredicate(floatSchema));
    }

    private static String binary(String columnType, String literalType, String value) {
        return "{\"o\":\"b\",\"b\":\"EQ\",\"c\":[{\"o\":\"cr\",\"t\":\"" + columnType
                + "\",\"n\":\"k\"},{\"o\":\"co\",\"t\":\"" + literalType + "\",\"v\":" + value + "}]}";
    }

    private static void validateTinyIntPredicate(String json) {
        PaimonGlobalIndexRequest.validatePredicate(JsonParser.parseString(json).getAsJsonObject(), Map.of("k", "tinyint"), 0);
    }

    @Test
    public void testTypedBeThriftAndSchemaBinding() {
        var request = PaimonGlobalIndexRequest.builder("file:/tmp/orders", 42L, 3L, 1000L)
                .withScalarPredicate(filterPredicate(), Map.of(101, DataTypes.FIELD(7, "k", DataTypes.INT()))).build();
        Assertions.assertEquals(42L, request.getSnapshotId());
        var other = PaimonGlobalIndexRequest.builder("file:/tmp/other", 43L, 4L, 2000L)
                .withScalarPredicate(filterPredicate(), Map.of(101, DataTypes.FIELD(7, "k", DataTypes.INT()))).build();
        Assertions.assertEquals(request.toBeThrift(), other.toBeThrift());
        Assertions.assertTrue(request.matchesSchema(3L, 1000L));
        Assertions.assertFalse(request.matchesSchema(4L, 1000L));
        Assertions.assertFalse(request.matchesSchema(3L, 1001L));
        Assertions.assertEquals(Set.of(7), request.getRequiredFieldIds());
        Assertions.assertEquals("int", request.toBeThrift().getIndexes().get("k").getField_type());
        Assertions.assertEquals(6, request.toBeThrift().getVersion());
    }

    @Test
    public void testRejectsInvalidEnvelope() {
        Assertions.assertThrows(IllegalArgumentException.class, () -> PaimonGlobalIndexRequest.builder("", 42, 3, 1000)
                .withVector(7, "vec", VectorIndexParams.MetricsType.L2_DISTANCE, List.of(1f), 1).build());
        Assertions.assertThrows(IllegalArgumentException.class, () -> PaimonGlobalIndexRequest
                .builder("file:/orders", -1, 3, 1000)
                .withVector(7, "vec", VectorIndexParams.MetricsType.L2_DISTANCE, List.of(1f), 1).build());
    }

    @Test
    public void testRejectsMissingOrMismatchedBindings() {
        ColumnRefOperator column = new ColumnRefOperator(1, IntegerType.INT, "renamed", true);
        BinaryPredicateOperator predicate = new BinaryPredicateOperator(
                BinaryType.EQ, column, ConstantOperator.createInt(10));
        PaimonGlobalIndexRequest request = PaimonGlobalIndexRequest.builder(
                "file:/tmp/orders", 42L, 3L, 1000L)
                .withScalarPredicate(predicate, Map.of(1, DataTypes.FIELD(700, "renamed", DataTypes.INT())))
                .build();
        Assertions.assertEquals(Set.of(700), request.getRequiredFieldIds());
        Assertions.assertThrows(IllegalArgumentException.class, () -> PaimonGlobalIndexRequest
                .builder("file:/tmp/orders", 42L, 3L, 1000L)
                .withScalarPredicate(predicate, Map.of())
                .build());
    }

    @Test
    public void testResultLimitBounds() {
        for (long invalidLimit : List.of(0L, -1L, 1048577L)) {
            Assertions.assertThrows(IllegalArgumentException.class,
                    () -> annBuilder(1).withResultBytesLimit(invalidLimit).build());
        }
        Assertions.assertEquals(1048576L, ann(3).getResultBytesLimit());
    }

    @Test
    public void testAmbiguousBindingsAndOversizedRequests() {
        var first = new BinaryPredicateOperator(BinaryType.EQ,
                new ColumnRefOperator(1, IntegerType.INT, "k", true), ConstantOperator.createInt(1));
        var second = new BinaryPredicateOperator(BinaryType.EQ,
                new ColumnRefOperator(2, IntegerType.INT, "k", true), ConstantOperator.createInt(2));
        Assertions.assertThrows(IllegalArgumentException.class, () -> PaimonGlobalIndexRequest
                .builder("file:/orders", 42, 0, 1000)
                .withScalarPredicate(Utils.compoundAnd(first, second), Map.of(
                        1, DataTypes.FIELD(7, "k", DataTypes.INT()), 2, DataTypes.FIELD(8, "k", DataTypes.INT())))
                .build());
        Assertions.assertThrows(IllegalArgumentException.class, () -> PaimonGlobalIndexRequest
                .builder("file:/orders", 42, 0, 1000)
                .withScalarPredicate(null, Map.of())
                .build());
        Assertions.assertThrows(IllegalArgumentException.class, () -> PaimonGlobalIndexRequest
                .builder("file:/orders", 42, 0, 1000)
                .build());
        var oversized = new BinaryPredicateOperator(BinaryType.EQ,
                new ColumnRefOperator(1, VarcharType.VARCHAR, "k", true),
                ConstantOperator.createVarchar("x".repeat(65536)));
        Assertions.assertTrue(Assertions.assertThrows(IllegalArgumentException.class, () -> PaimonGlobalIndexRequest
                .builder("file:/orders", 42, 0, 1000)
                .withScalarPredicate(oversized, Map.of(1, DataTypes.FIELD(7, "k", DataTypes.INT())))
                .build()).getMessage().contains("too large"));
    }
}
