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

import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.InPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.IsNullPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.LikePredicateOperator;
import com.starrocks.type.BooleanType;
import com.starrocks.type.DateType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.VarcharType;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryRowWriter;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class PaimonGlobalIndexRequestTest {
    @Test
    public void testSchemaBoundLiteralValidation() {
        TableSchema schema = new TableSchema(3L, List.of(new DataField(7, "k", DataTypes.TINYINT())),
                7, List.of(), List.of(), Map.of(), null);
        for (String value : List.of("-128", "127")) {
            requestWithPredicate(binary("tinyint", "tinyint", value)).validatePredicate(schema);
        }
        for (String predicate : List.of(
                binary("tinyint", "tinyint", "128"), binary("tinyint", "tinyint", "-129"),
                binary("tinyint", "tinyint", "1.5"), binary("tinyint", "tinyint", "9223372036854775808"),
                binary("tinyint", "tinyint", "1e1000000000"), binary("tinyint", "tinyint", "-1e1000000000"),
                binary("tinyint", "tinyint", "1e-1000000000"),
                binary("tinyint", "varchar(" + "9".repeat(100000) + ")", "1"),
                binary("tinyint", "int", "1"), binary("int", "int", "1"),
                binary("tinyint", "varchar", "\"bad\""), binary("tinyint", "tinyint", "null"),
                "{\"o\":\"ca\",\"f\":\"starts_with\",\"a\":[{\"o\":\"cr\",\"n\":\"k\",\"t\":\"tinyint\"},"
                        + "{\"o\":\"co\",\"t\":\"tinyint\",\"v\":1}]}",
                "{\"o\":\"ip\",\"ng\":false,\"c\":{}}")) {
            Assertions.assertTimeoutPreemptively(java.time.Duration.ofSeconds(2), () ->
                    Assertions.assertThrows(IllegalArgumentException.class,
                            () -> requestWithPredicate(predicate).validatePredicate(schema), predicate));
        }
        TableSchema wrongName = new TableSchema(3L, List.of(new DataField(7, "renamed", DataTypes.TINYINT())),
                7, List.of(), List.of(), Map.of(), null);
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> requestWithPredicate(binary("tinyint", "tinyint", "1")).validatePredicate(wrongName));
        TableSchema floatSchema = new TableSchema(3L, List.of(new DataField(7, "k", DataTypes.FLOAT())),
                7, List.of(), List.of(), Map.of(), null);
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> requestWithPredicate(binary("float", "float", "1e39")).validatePredicate(floatSchema));
    }

    private static String binary(String columnType, String literalType, String value) {
        return "{\"o\":\"b\",\"b\":\"EQ\",\"c\":[{\"o\":\"cr\",\"t\":\"" + columnType
                + "\",\"n\":\"k\"},{\"o\":\"co\",\"t\":\"" + literalType + "\",\"v\":" + value + "}]}";
    }

    private static PaimonGlobalIndexRequest requestWithPredicate(String predicate) {
        return PaimonGlobalIndexRequest.parse("{\"version\":5,\"resultBytesLimit\":1048576,\"snapshotId\":42,\"schemaId\":3,"
                + "\"schemaTimeMillis\":1000,\"tablePath\":\"file:/tmp/orders\",\"branch\":\"main\","
                + "\"indexes\":{\"k\":{\"fieldId\":7,\"provider\":\"btree\"}},\"predicate\":" + predicate + "}");
    }

    @Test
    public void testJsonAndTransportRoundTrip() {
        ColumnRefOperator column = new ColumnRefOperator(1, IntegerType.INT, "k", true);
        BinaryPredicateOperator predicate = new BinaryPredicateOperator(
                BinaryType.GE, column, ConstantOperator.createInt(10));
        PaimonGlobalIndexRequest request = PaimonGlobalIndexRequest.create(
                "file:/tmp/orders", "main", 42L, 3L, 1000L, predicate, Map.of(1, 7));

        PaimonGlobalIndexRequest fromJson = PaimonGlobalIndexRequest.parse(request.toJson());
        PaimonGlobalIndexRequest fromTransport =
                PaimonGlobalIndexRequest.parseTransport(request.toTransportString());

        Assertions.assertEquals(42L, fromJson.getSnapshotId());
        Assertions.assertTrue(fromJson.matchesSchema(3L, 1000L));
        Assertions.assertFalse(fromJson.matchesSchema(4L, 1000L));
        Assertions.assertFalse(fromJson.matchesSchema(3L, 1001L));
        Assertions.assertEquals(Set.of(7), fromJson.getRequiredFieldIds());
        Assertions.assertEquals(42L, fromTransport.getSnapshotId());
        Assertions.assertEquals(Set.of(7), fromTransport.getRequiredFieldIds());
        Assertions.assertEquals(request.toJson(), fromJson.toJson());
        Assertions.assertEquals(request.toJson(), fromTransport.toJson());
        Assertions.assertTrue(fromTransport.toJson().contains("\"v\":10"));
        Assertions.assertFalse(fromTransport.toJson().contains("\"v\":10.0"));
        Assertions.assertFalse(request.toTransportString().contains("\"snapshotId\""));
    }

    @Test
    public void testRejectsInvalidEnvelope() {
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> PaimonGlobalIndexRequest.parse("{\"version\":2,\"snapshotId\":1}"));
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> PaimonGlobalIndexRequest.parseTransport("not-base64"));
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> PaimonGlobalIndexRequest.parse(
                        "{\"version\":1,\"snapshotId\":1,\"predicate\":{},"
                                + "\"indexes\":{\"k\":\"unknown\"}}"));
    }

    @Test
    public void testRejectsMissingOrMismatchedBindings() {
        ColumnRefOperator column = new ColumnRefOperator(1, IntegerType.INT, "renamed", true);
        BinaryPredicateOperator predicate = new BinaryPredicateOperator(
                BinaryType.EQ, column, ConstantOperator.createInt(10));
        PaimonGlobalIndexRequest request = PaimonGlobalIndexRequest.create(
                "file:/tmp/orders", "main", 42L, 3L, 1000L, predicate, Map.of(1, 700));
        String json = request.toJson();
        Assertions.assertEquals(Set.of(700), request.getRequiredFieldIds());
        for (String invalid : List.of(
                json.replace("\"fieldId\":700,", ""),
                json.replace("\"snapshotId\":42,", ""),
                json.replace("\"schemaId\":3,", ""),
                json.replace("\"schemaTimeMillis\":1000,", ""),
                json.replace("\"schemaId\":3", "\"schemaId\":-1"),
                json.replace("\"schemaTimeMillis\":1000", "\"schemaTimeMillis\":-1"),
                json.replace("\"main\"", "\"branch1\""),
                json.replace("\"btree\"", "\"bitmap\""))) {
            Assertions.assertThrows(IllegalArgumentException.class, () -> PaimonGlobalIndexRequest.parse(invalid));
        }
        Assertions.assertThrows(IllegalArgumentException.class, () -> PaimonGlobalIndexRequest.create(
                "file:/tmp/orders", "main", 42L, 3L, 1000L, predicate, Map.of()));
    }

    @Test
    public void testTransportAndResultLimitBounds() {
        String json = requestWithPredicate(binary("int", "int", "1")).toJson();
        for (String invalid : List.of("null", "{", json.replace("1048576", "0"),
                json.replace("1048576", "1048577"), json.replace("1048576", "-1"))) {
            Assertions.assertThrows(IllegalArgumentException.class, () -> PaimonGlobalIndexRequest.parse(invalid));
        }
        Assertions.assertThrows(IllegalArgumentException.class, () -> PaimonGlobalIndexRequest.parseTransport(null));
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> PaimonGlobalIndexRequest.parseTransport("A".repeat(128 * 1024 + 1)));
        Assertions.assertEquals(1048576, PaimonGlobalIndexRequest.parse(json).getResultBytesLimit());
        Assertions.assertEquals("main", PaimonGlobalIndexRequest.parse(json).getBranch());
    }

    @Test
    public void testAmbiguousBindingsAndOversizedRequests() {
        var first = new BinaryPredicateOperator(BinaryType.EQ,
                new ColumnRefOperator(1, IntegerType.INT, "k", true), ConstantOperator.createInt(1));
        var second = new BinaryPredicateOperator(BinaryType.EQ,
                new ColumnRefOperator(2, IntegerType.INT, "k", true), ConstantOperator.createInt(2));
        Assertions.assertThrows(IllegalArgumentException.class, () -> PaimonGlobalIndexRequest.create(
                "file:/orders", "main", 42, 0, 1000, Utils.compoundAnd(first, second), Map.of(1, 7, 2, 8)));
        Assertions.assertThrows(IllegalArgumentException.class, () -> PaimonGlobalIndexRequest.create(
                "file:/orders", "main", 42, 0, 1000, null, Map.of()));
        var oversized = new BinaryPredicateOperator(BinaryType.EQ,
                new ColumnRefOperator(1, VarcharType.VARCHAR, "k", true), ConstantOperator.createVarchar("x".repeat(65536)));
        Assertions.assertTrue(Assertions.assertThrows(IllegalArgumentException.class,
                () -> PaimonGlobalIndexRequest.create("file:/orders", "main", 42, 0, 1000, oversized, Map.of(1, 7)))
                .getMessage().contains("request is too large"));
    }

    @Test
    public void testPartitionPredicateRoundTripAndEvaluation() {
        RowType partitionType = RowType.of(
                new org.apache.paimon.types.DataType[] {DataTypes.INT(), DataTypes.STRING(), DataTypes.DATE()},
                new String[] {"p", "region", "dt"});
        ColumnRefOperator key = new ColumnRefOperator(1, IntegerType.INT, "k", true);
        ColumnRefOperator part = new ColumnRefOperator(2, IntegerType.INT, "p", true);
        ColumnRefOperator region = new ColumnRefOperator(3, VarcharType.VARCHAR, "region", true);
        ColumnRefOperator dt = new ColumnRefOperator(4, DateType.DATE, "dt", true);
        var scalar = new BinaryPredicateOperator(BinaryType.EQ, key, ConstantOperator.createInt(10));
        var partCond = Utils.compoundAnd(
                new InPredicateOperator(false, part, ConstantOperator.createInt(1), ConstantOperator.createInt(2)),
                new LikePredicateOperator(region, ConstantOperator.createVarchar("us%")),
                new CallOperator("starts_with", BooleanType.BOOLEAN, List.of(region, ConstantOperator.createVarchar("us"))),
                new BinaryPredicateOperator(BinaryType.GE, dt,
                        ConstantOperator.createDate(LocalDateTime.of(2026, 12, 1, 0, 0))),
                new IsNullPredicateOperator(true, region),
                new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.OR,
                        new BinaryPredicateOperator(BinaryType.EQ, part, ConstantOperator.createInt(1)),
                        new BinaryPredicateOperator(BinaryType.NE, part, ConstantOperator.createInt(3))));
        Predicate partitionFilter = new PaimonPredicateConverter(partitionType).convert(partCond);
        Assertions.assertNotNull(partitionFilter);

        PaimonGlobalIndexRequest plain = PaimonGlobalIndexRequest.create(
                "file:/orders", "main", 42, 3, 1000, scalar, Map.of(1, 7));
        Assertions.assertFalse(plain.hasPartitionPredicate());
        Assertions.assertFalse(plain.toJson().contains("partitionPredicate"));
        Assertions.assertNull(plain.resolvePartitionPredicate(partitionType));

        PaimonGlobalIndexRequest withPartition = PaimonGlobalIndexRequest.create(
                "file:/orders", "main", 42, 3, 1000, scalar, Map.of(1, 7), partitionFilter);
        Assertions.assertTrue(withPartition.hasPartitionPredicate());
        // Partition predicate must be excluded from BE JSON and carried only in the FE transport envelope.
        Assertions.assertEquals(plain.toJson(), withPartition.toJson());
        Assertions.assertFalse(withPartition.toJson().contains("partitionPredicate"));
        Assertions.assertNotEquals(plain.toTransportString(), withPartition.toTransportString());

        PaimonGlobalIndexRequest decoded = PaimonGlobalIndexRequest.parseTransport(withPartition.toTransportString());
        Assertions.assertTrue(decoded.hasPartitionPredicate());
        Assertions.assertEquals(plain.toJson(), decoded.toJson());

        // Lazy decoding requires a trusted metadata context.
        ConnectContext.remove();
        Assertions.assertThrows(IllegalArgumentException.class, () -> decoded.resolvePartitionPredicate(partitionType));

        ConnectContext context = new ConnectContext();
        context.setMetadataContext(true);
        context.setThreadLocalInfo();
        try {
            Predicate filter = decoded.resolvePartitionPredicate(partitionType);
            Assertions.assertNotNull(filter);
            int dec01 = (int) ChronoUnit.DAYS.between(LocalDate.ofEpochDay(0), LocalDate.of(2026, 12, 1));
            int nov30 = dec01 - 1;
            Assertions.assertTrue(filter.test(partitionRow(1, "us-east", dec01)));
            Assertions.assertFalse(filter.test(partitionRow(1, "eu-west", dec01)));
            Assertions.assertFalse(filter.test(partitionRow(1, "us-east", nov30)));
            Assertions.assertFalse(filter.test(partitionRow(3, "us-east", dec01)));

            // Reject invalid partition schema / unpartitioned table / mismatched field name or type.
            Assertions.assertThrows(IllegalArgumentException.class,
                    () -> decoded.resolvePartitionPredicate(RowType.of()));
            Assertions.assertThrows(IllegalArgumentException.class,
                    () -> decoded.resolvePartitionPredicate(RowType.of(
                            new org.apache.paimon.types.DataType[] {DataTypes.BIGINT(), DataTypes.STRING(), DataTypes.DATE()},
                            new String[] {"p", "region", "dt"})));
            Assertions.assertThrows(IllegalArgumentException.class,
                    () -> decoded.resolvePartitionPredicate(RowType.of(
                            new org.apache.paimon.types.DataType[] {DataTypes.INT(), DataTypes.STRING(), DataTypes.DATE()},
                            new String[] {"renamed", "region", "dt"})));
        } finally {
            ConnectContext.remove();
        }
    }

    private static BinaryRow partitionRow(int p, String region, int dt) {
        BinaryRow row = new BinaryRow(3);
        BinaryRowWriter writer = new BinaryRowWriter(row);
        writer.writeInt(0, p);
        writer.writeString(1, BinaryString.fromString(region));
        writer.writeInt(2, dt);
        writer.complete();
        return row;
    }

    @Test
    public void testPartitionNotInRoundTrip() {
        RowType partitionType = RowType.of(new org.apache.paimon.types.DataType[] {DataTypes.INT()}, new String[] {"p"});
        ColumnRefOperator key = new ColumnRefOperator(1, IntegerType.INT, "k", true);
        ColumnRefOperator part = new ColumnRefOperator(2, IntegerType.INT, "p", true);
        var scalar = new BinaryPredicateOperator(BinaryType.EQ, key, ConstantOperator.createInt(10));
        var notIn = new InPredicateOperator(true, part, ConstantOperator.createInt(2), ConstantOperator.createInt(3));
        Predicate partitionFilter = new PaimonPredicateConverter(partitionType).convert(notIn);
        Assertions.assertNotNull(partitionFilter);

        PaimonGlobalIndexRequest request = PaimonGlobalIndexRequest.create(
                "file:/orders", "main", 42, 3, 1000, scalar, Map.of(1, 7), partitionFilter);
        PaimonGlobalIndexRequest decoded = PaimonGlobalIndexRequest.parseTransport(request.toTransportString());

        ConnectContext context = new ConnectContext();
        context.setMetadataContext(true);
        context.setThreadLocalInfo();
        try {
            Predicate restored = decoded.resolvePartitionPredicate(partitionType);
            Assertions.assertNotNull(restored);
            Assertions.assertTrue(restored.test(intPartitionRow(1)));
            Assertions.assertFalse(restored.test(intPartitionRow(2)));
            Assertions.assertFalse(restored.test(intPartitionRow(3)));
        } finally {
            ConnectContext.remove();
        }
    }

    private static BinaryRow intPartitionRow(int p) {
        BinaryRow row = new BinaryRow(1);
        BinaryRowWriter writer = new BinaryRowWriter(row);
        writer.writeInt(0, p);
        writer.complete();
        return row;
    }

}
