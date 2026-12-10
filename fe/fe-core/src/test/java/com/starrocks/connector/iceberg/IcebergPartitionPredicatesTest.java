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

package com.starrocks.connector.iceberg;

import com.starrocks.catalog.IcebergTable;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.type.IntegerType;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class IcebergPartitionPredicatesTest {
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.required(1, "ts", Types.TimestampType.withoutZone()),
            Types.NestedField.required(2, "tenant", Types.IntegerType.get()),
            Types.NestedField.required(3, "v", Types.IntegerType.get()));

    @Test
    public void testOrderedSourcesInEverySpec() {
        PartitionSpec dayAndTenant = PartitionSpec.builderFor(SCHEMA).day("ts").identity("tenant").build();
        PartitionSpec hourOnly = PartitionSpec.builderFor(SCHEMA).hour("ts").withSpecId(1).build();
        PartitionSpec bucketOnly = PartitionSpec.builderFor(SCHEMA).bucket("ts", 4).withSpecId(2).build();
        assertEquals(Set.of(1), IcebergPartitionPredicates.orderedSourcesInEverySpec(List.of(dayAndTenant, hourOnly)));
        assertEquals(Set.of(),
                IcebergPartitionPredicates.orderedSourcesInEverySpec(List.of(dayAndTenant, bucketOnly)));
        assertEquals(Set.of(), IcebergPartitionPredicates.orderedSourcesInEverySpec(List.of()));
        assertTrue(IcebergPartitionPredicates.isOrderedField(dayAndTenant.fields().get(0)));
        assertFalse(IcebergPartitionPredicates.isOrderedField(dayAndTenant.fields().get(1)));
        assertFalse(IcebergPartitionPredicates.isOrderedField(bucketOnly.fields().get(0)));
    }

    @Test
    public void testOnPartitionSourceColumns() {
        ColumnRefOperator tenant = new ColumnRefOperator(1, IntegerType.INT, "Tenant", true);
        ColumnRefOperator v = new ColumnRefOperator(2, IntegerType.INT, "v", true);
        Set<String> partitionColumns = Set.of("tenant");
        assertTrue(IcebergPartitionPredicates.onPartitionSourceColumns(
                new BinaryPredicateOperator(BinaryType.EQ, tenant, ConstantOperator.createInt(1)), partitionColumns));
        assertFalse(IcebergPartitionPredicates.onPartitionSourceColumns(
                new BinaryPredicateOperator(BinaryType.EQ, tenant, v), partitionColumns));
        assertFalse(IcebergPartitionPredicates.onPartitionSourceColumns(ConstantOperator.TRUE, partitionColumns));
        BinaryPredicateOperator derived =
                new BinaryPredicateOperator(BinaryType.GE, tenant, ConstantOperator.createInt(1));
        derived.setNotEvalEstimate(true);
        assertFalse(IcebergPartitionPredicates.onPartitionSourceColumns(derived, partitionColumns));
    }

    // The facts the file-level source and the applied-conjunct resolver both read from one place.
    @Test
    public void testClassifyPartitionConjunct() {
        IcebergTable table = Mockito.mock(IcebergTable.class);
        Mockito.when(table.getPartitionSourceColumnNames()).thenReturn(Set.of("tenant", "ts"));
        Mockito.when(table.getPartitionColumnNames()).thenReturn(List.of("tenant"));
        IcebergPartitionPredicates.ColumnsInEverySpec everySpec =
                new IcebergPartitionPredicates.ColumnsInEverySpec(Set.of("tenant"), Set.of("ts"));
        ColumnRefOperator tenant = new ColumnRefOperator(1, IntegerType.INT, "Tenant", true);
        ColumnRefOperator ts = new ColumnRefOperator(2, IntegerType.INT, "ts", true);
        ColumnRefOperator v = new ColumnRefOperator(3, IntegerType.INT, "v", true);

        IcebergPartitionPredicates.PartitionConjunct identity = IcebergPartitionPredicates.classify(
                new BinaryPredicateOperator(BinaryType.EQ, tenant, ConstantOperator.createInt(1)), table, everySpec);
        assertEquals("tenant", identity.name());
        assertTrue(identity.bareColumn());
        assertTrue(identity.onSourceColumns());
        assertTrue(identity.prunable());
        assertTrue(identity.resolvedByPartitionValues());
        assertTrue(identity.identityInEverySpec());
        assertFalse(identity.orderedInEverySpec());

        IcebergPartitionPredicates.PartitionConjunct ordered = IcebergPartitionPredicates.classify(
                new BinaryPredicateOperator(BinaryType.GE, ts, ConstantOperator.createInt(1)), table, everySpec);
        assertFalse(ordered.identityInEverySpec());
        assertTrue(ordered.orderedInEverySpec());
        assertTrue(ordered.rangeComparison());
        assertFalse(ordered.resolvedByPartitionValues());

        // a cast names the same source column but the partition values do not decide the conjunct
        IcebergPartitionPredicates.PartitionConjunct cast = IcebergPartitionPredicates.classify(
                new BinaryPredicateOperator(BinaryType.EQ, new CastOperator(IntegerType.BIGINT, tenant),
                        ConstantOperator.createInt(1)), table, everySpec);
        assertEquals("tenant", cast.name());
        assertFalse(cast.bareColumn());
        assertTrue(cast.onSourceColumns());
        assertFalse(cast.resolvedByPartitionValues());
        assertTrue(cast.identityInEverySpec());

        assertFalse(IcebergPartitionPredicates.classify(
                new BinaryPredicateOperator(BinaryType.EQ, v, ConstantOperator.createInt(1)), table, everySpec)
                .onSourceColumns());
        IcebergPartitionPredicates.PartitionConjunct leaf =
                IcebergPartitionPredicates.classify(ConstantOperator.TRUE, table, everySpec);
        assertNull(leaf.column());
        assertNull(leaf.name());
    }
}
