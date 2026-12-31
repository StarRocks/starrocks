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

import com.google.common.collect.Maps;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SessionVariable;
import com.starrocks.sql.IcebergPlannerUtils;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.expression.LiteralExpr;
import com.starrocks.sql.ast.expression.NullLiteral;
import com.starrocks.sql.ast.expression.VarBinaryLiteral;
import com.starrocks.sql.optimizer.OptExpression;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.base.ColumnRefSet;
import com.starrocks.sql.optimizer.base.HashDistributionSpec;
import com.starrocks.sql.optimizer.operator.logical.LogicalProjectOperator;
import com.starrocks.sql.optimizer.operator.logical.LogicalValuesOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.IsNullPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.type.IntegerType;
import com.starrocks.type.VarcharType;
import com.starrocks.utframe.UtFrameUtils;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.apache.iceberg.types.Types.NestedField.optional;

public class IcebergFileShuffleKeyTest extends TableTestBase {
    private static final Schema SCHEMA = new Schema(
            optional(1, "id", Types.IntegerType.get()),
            optional(2, "s", Types.StringType.get()),
            optional(3, "d", Types.DateType.get()),
            optional(4, "d2", Types.DateType.get()),
            optional(5, "ts", Types.TimestampType.withoutZone()),
            optional(6, "ts2", Types.TimestampType.withoutZone()),
            optional(7, "t", Types.StringType.get()),
            optional(8, "b", Types.BinaryType.get()),
            optional(9, "tm", Types.TimeType.get()));

    @BeforeAll
    public static void beforeAll() throws Exception {
        // the insert side looks up the builtin __iceberg_transform_* functions
        UtFrameUtils.createMinStarRocksCluster();
    }

    private static IcebergTable icebergTable(org.apache.iceberg.Table nativeTable) {
        return new IcebergTable(1, "t", "catalog", "resource", "db", "t", "",
                IcebergApiConverter.toFullSchemas(nativeTable.schema()), nativeTable, Maps.newHashMap());
    }

    // A MERGE over every transform: the planner checks that an inserted row (NULL _file) hashes on values of the
    // types the file side carries, field by field. The mocked tables of the plan tests have identity partitions only, so
    // the transforms are checked here.
    @Test
    public void testMergeShufflesInsertedRowsByTransforms() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).bucket("id", 16).identity("s").year("d").month("d2")
                .day("ts").hour("ts2").truncate("t", 3).identity("b").identity("tm").build();
        IcebergTable table = icebergTable(create(SCHEMA, spec, "merge", 2));
        // the MERGE output: _file, _pos, the data columns (CASE expressions, so named "case"), the key, op_code
        ColumnRefFactory factory = new ColumnRefFactory();
        List<ColumnRefOperator> outputs = new ArrayList<>();
        List<String> names = new ArrayList<>();
        outputs.add(factory.create("_file", VarcharType.VARCHAR, true));
        names.add(IcebergTable.FILE_PATH);
        outputs.add(factory.create("_pos", IntegerType.BIGINT, true));
        names.add(IcebergTable.ROW_POSITION);
        for (Types.NestedField data : SCHEMA.columns()) {
            outputs.add(factory.create("case", table.getColumn(data.name()).getType(), true));
            names.add(data.name());
        }
        for (Column key : IcebergFileShuffleKey.buildKeyColumns(table)) {
            outputs.add(factory.create(key.getName(), key.getType(), true));
            names.add(key.getName());
        }
        outputs.add(factory.create("op_code", IntegerType.TINYINT, true));
        names.add("op_code");
        ConnectContext session = new ConnectContext();
        session.getSessionVariable().setIcebergRowDeltaSaltBuckets(4);

        IcebergPlannerUtils.FileShufflePlan plan = IcebergPlannerUtils.prepareFileShuffle(table,
                OptExpression.create(new LogicalValuesOperator(outputs)), outputs, names,
                IcebergPlannerUtils.NullFileRows.INSERT, factory, null, session);

        List<String> sinkColumnNames = plan.sinkColumnNames();
        Assertions.assertEquals(List.of("_file", "_pos", "id", "s", "d", "d2", "ts", "ts2", "t", "b", "tm"),
                sinkColumnNames.subList(0, 11));
        Assertions.assertEquals("op_code", sinkColumnNames.get(sinkColumnNames.size() - 1));
        List<ColumnRefOperator> shuffle = ((HashDistributionSpec) plan.requiredProperty().getDistributionProperty()
                .getSpec()).getHashDistributionDesc().getExplainInfo().stream().map(factory::getColumnRef)
                .collect(Collectors.toList());
        // spec id, 8 partition values, old partition key, salt: identity(tm) has no TIME literal, so neither side
        // keys on it
        Assertions.assertEquals(11, shuffle.size());
        // right before op_code, the sink gets the hash columns again, as file shuffle columns
        Assertions.assertEquals(11, plan.fileShuffleColumnCount());
        Assertions.assertEquals(shuffle, plan.sinkColumns().subList(11, 22));
        Assertions.assertEquals("$file_shuffle_0", sinkColumnNames.get(11));
        Assertions.assertEquals(23, sinkColumnNames.size());
        Assertions.assertTrue(shuffle.stream().noneMatch(column -> column.getType().isTime()));

        Map<ColumnRefOperator, ScalarOperator> projection =
                ((LogicalProjectOperator) plan.root().getOp()).getColumnRefMap();
        Assertions.assertTrue(projection.get(shuffle.get(1)).toString().contains("__iceberg_transform_bucket"));
        Assertions.assertTrue(projection.get(shuffle.get(5)).toString().contains("__iceberg_transform_day"));
        // an inserted row is salted by the source columns of the partition values
        Assertions.assertEquals(Set.of("_file", "case"), projection.get(shuffle.get(10)).getUsedColumns()
                .getColumnRefOperators(factory).stream().map(ColumnRefOperator::getName).collect(Collectors.toSet()));
        Assertions.assertEquals(9, projection.get(shuffle.get(10)).getUsedColumns().size());
        // the transforms are inlined: a projection cannot read a column it defines itself
        ColumnRefSet inputs = new ColumnRefSet(outputs);
        Set<IsNullPredicateOperator> predicates = Collections.newSetFromMap(new IdentityHashMap<>());
        for (ScalarOperator value : projection.values()) {
            Assertions.assertTrue(inputs.containsAll(value.getUsedColumns()), value.toString());
            // each CASE has its own predicate, since rewrite rules change operators in place
            List<IsNullPredicateOperator> found = new ArrayList<>();
            collectIsNull(value, found);
            for (IsNullPredicateOperator predicate : found) {
                Assertions.assertTrue(predicates.add(predicate), "shared predicate in " + value);
            }
        }
    }

    private static void collectIsNull(ScalarOperator operator, List<IsNullPredicateOperator> found) {
        if (operator instanceof IsNullPredicateOperator isNull) {
            found.add(isNull);
        }
        operator.getChildren().forEach(child -> collectIsNull(child, found));
    }

    // Partitioned by a TIME column alone, which is not part of the key, the rows shuffle by _file, so the rows of a
    // partition can go to every sink driver.
    @Test
    public void testTimePartitionIsSpread() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("tm").build();
        IcebergTable table = icebergTable(create(SCHEMA, spec, "time_partition", 2));
        ColumnRefFactory factory = new ColumnRefFactory();
        List<ColumnRefOperator> outputs = new ArrayList<>();
        List<String> names = new ArrayList<>();
        outputs.add(factory.create("_file", VarcharType.VARCHAR, true));
        names.add(IcebergTable.FILE_PATH);
        outputs.add(factory.create("_pos", IntegerType.BIGINT, true));
        names.add(IcebergTable.ROW_POSITION);
        for (Types.NestedField data : SCHEMA.columns()) {
            outputs.add(factory.create(data.name(), table.getColumn(data.name()).getType(), true));
            names.add(data.name());
        }
        for (Column key : IcebergFileShuffleKey.buildKeyColumns(table)) {
            outputs.add(factory.create(key.getName(), key.getType(), true));
            names.add(key.getName());
        }
        ConnectContext session = new ConnectContext();
        session.getSessionVariable().setIcebergRowDeltaSaltBuckets(4);

        IcebergPlannerUtils.FileShufflePlan plan = IcebergPlannerUtils.prepareFileShuffle(table,
                OptExpression.create(new LogicalValuesOperator(outputs)), outputs, names,
                IcebergPlannerUtils.NullFileRows.NONE, factory, null, session);
        Assertions.assertTrue(plan.partitionSpread());
    }

    @Test
    public void testCurrentSpecFile() throws Exception {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).day("ts").bucket("id", 16).identity("b")
                .identity("s").build();
        IcebergTable table = icebergTable(create(SCHEMA, spec, "current", 2));
        PartitionKey partition = new PartitionKey(spec, SCHEMA);
        partition.set(0, 20386); // 2025-10-25
        partition.set(1, 7);
        partition.set(2, ByteBuffer.wrap(new byte[] {0, 1, 2}));
        partition.set(3, null);
        DataFile file = DataFiles.builder(spec).withPath("/data/a.parquet").withFileSizeInBytes(10)
                .withRecordCount(1).withPartition(partition).build();

        Map<String, LiteralExpr> values = new IcebergFileShuffleKey(table).buildKeyValues(file);
        Assertions.assertEquals(spec.specId(), values.get(IcebergFileShuffleKey.FILE_SPEC_ID).getLongValue());
        // day: days since epoch, as BIGINT
        Assertions.assertEquals(20386L, values.get("$file_partition_value_0").getLongValue());
        Assertions.assertTrue(values.get("$file_partition_value_0").getType().isBigint());
        Assertions.assertEquals(7L, values.get("$file_partition_value_1").getLongValue());
        Assertions.assertTrue(values.get("$file_partition_value_1").getType().isInt());
        // binary identity keeps the raw bytes, not the base64 text of the partition path
        Assertions.assertArrayEquals(new byte[] {0, 1, 2},
                ((VarBinaryLiteral) values.get("$file_partition_value_2")).getValue());
        Assertions.assertTrue(values.get("$file_partition_value_3") instanceof NullLiteral);
        Assertions.assertTrue(values.get(IcebergFileShuffleKey.FILE_OLD_PARTITION_KEY) instanceof NullLiteral);
    }

    @Test
    public void testOlderSpecFile() throws Exception {
        PartitionSpec monthSpec = PartitionSpec.builderFor(SCHEMA).month("ts").build();
        TestTables.TestTable nativeTable = create(SCHEMA, monthSpec, "evolved", 2);
        PartitionKey monthPartition = new PartitionKey(monthSpec, SCHEMA);
        monthPartition.set(0, (2025 - 1970) * 12 + 8); // 2025-09
        DataFile monthFile = DataFiles.builder(monthSpec).withPath("/data/m.parquet").withFileSizeInBytes(10)
                .withRecordCount(1).withPartition(monthPartition).build();
        nativeTable.updateSpec().removeField("ts_month").addField("ts_day", org.apache.iceberg.expressions.Expressions
                .day("ts")).commit();
        IcebergTable table = icebergTable(nativeTable);

        Map<String, LiteralExpr> values = new IcebergFileShuffleKey(table).buildKeyValues(monthFile);
        Assertions.assertNotEquals(nativeTable.spec().specId(), monthSpec.specId());
        Assertions.assertEquals(monthSpec.specId(), values.get(IcebergFileShuffleKey.FILE_SPEC_ID).getLongValue());
        // the current spec (day) has one field, left NULL for a file of the month spec
        Assertions.assertEquals(3, values.size());
        Assertions.assertTrue(values.get("$file_partition_value_0") instanceof NullLiteral);
        Assertions.assertEquals("ts_month=2025-09",
                values.get(IcebergFileShuffleKey.FILE_OLD_PARTITION_KEY).getStringValue());

        // a file written before a partition field was added to an unpartitioned table is keyed by its path
        TestTables.TestTable unpartitioned = create(SCHEMA, PartitionSpec.unpartitioned(), "unpart_evolved", 2);
        DataFile unpartitionedFile = DataFiles.builder(PartitionSpec.unpartitioned()).withPath("/data/u.parquet")
                .withFileSizeInBytes(10).withRecordCount(1).build();
        unpartitioned.updateSpec().addField(org.apache.iceberg.expressions.Expressions.day("ts")).commit();
        values = new IcebergFileShuffleKey(icebergTable(unpartitioned)).buildKeyValues(unpartitionedFile);
        Assertions.assertEquals("/data/u.parquet",
                values.get(IcebergFileShuffleKey.FILE_OLD_PARTITION_KEY).getStringValue());
    }

    // A fixed column reads as an unknown type, so a partition on it is not part of the key.
    @Test
    public void testFixedPartitionSourceSkipped() {
        Schema schema = new Schema(optional(1, "id", Types.IntegerType.get()),
                optional(2, "f", Types.FixedType.ofLength(4)));
        PartitionSpec spec = PartitionSpec.builderFor(schema).identity("f").bucket("id", 4).build();
        IcebergTable table = icebergTable(create(schema, spec, "fixed", 2));

        List<String> names = IcebergFileShuffleKey.buildKeyColumns(table).stream().map(Column::getName)
                .collect(Collectors.toList());
        // field 0 (identity on f) is skipped; field 1 (bucket on id) keeps its index
        Assertions.assertEquals(List.of(IcebergFileShuffleKey.FILE_SPEC_ID, "$file_partition_value_1",
                IcebergFileShuffleKey.FILE_OLD_PARTITION_KEY), names);
    }

    // A DML on a table with a real column named like a key column is refused; any scan reads that column from
    // the file instead of filling it with the key.
    @Test
    public void testReservedColumnName() {
        Schema schema = new Schema(optional(1, "id", Types.IntegerType.get()),
                optional(2, "$FILE_SPEC_ID", Types.IntegerType.get()));
        IcebergTable table = icebergTable(create(schema, PartitionSpec.unpartitioned(), "reserved", 2));

        SemanticException e = Assertions.assertThrows(SemanticException.class,
                () -> IcebergFileShuffleKey.buildKeyColumns(table));
        Assertions.assertTrue(e.getMessage().contains("Column name $file_spec_id of Iceberg table t is reserved"),
                e.getMessage());
        Assertions.assertFalse(IcebergFileShuffleKey.isFileShuffleKeyColumn(IcebergFileShuffleKey.FILE_SPEC_ID, schema));
        Assertions.assertTrue(IcebergFileShuffleKey.isFileShuffleKeyColumn("$file_partition_value_2", schema));
        Assertions.assertFalse(IcebergFileShuffleKey.isFileShuffleKeyColumn("id", schema));

        PartitionSpec byId = PartitionSpec.builderFor(schema).identity("id").build();
        IcebergTable partitioned = icebergTable(create(schema, byId, "reserved_partitioned", 2));
        for (int saltBuckets : List.of(0, 1, 4)) {
            SessionVariable sessionVariable = new SessionVariable();
            sessionVariable.setIcebergRowDeltaSaltBuckets(saltBuckets);
            Assertions.assertEquals(List.of(), IcebergFileShuffleKey.buildRowDeltaKeyColumns(partitioned, sessionVariable));
        }
    }
}
