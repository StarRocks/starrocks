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

import com.google.common.collect.Lists;
import com.starrocks.catalog.Function;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.ast.expression.ExprUtils;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.type.DateType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.Type;
import com.starrocks.type.VarcharType;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.time.LocalDate;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class PaimonPartitionPredicatesTest {
    private final ColumnRefOperator id = new ColumnRefOperator(1, IntegerType.INT, "id", true);
    private final ColumnRefOperator y = new ColumnRefOperator(2, VarcharType.VARCHAR, "y", true);
    private final ColumnRefOperator m = new ColumnRefOperator(3, VarcharType.VARCHAR, "m", true);
    private final ColumnRefOperator d = new ColumnRefOperator(4, VarcharType.VARCHAR, "d", true);
    private final ColumnRefOperator dt = new ColumnRefOperator(5, DateType.DATE, "dt", true);

    private ConnectContext context;

    @BeforeEach
    public void setUp() {
        context = new ConnectContext();
        context.setThreadLocalInfo();
    }

    @AfterEach
    public void tearDown() {
        ConnectContext.remove();
    }

    // partitioned by (y, m, d, dt); one row per partition, plus one in the NULL partition of y
    private static FileStoreTable table(java.nio.file.Path dir) throws Exception {
        LocalFileIO io = LocalFileIO.create();
        Path path = new Path(dir.toUri());
        new SchemaManager(io, path).createTable(Schema.newBuilder()
                .column("id", DataTypes.INT())
                .column("y", DataTypes.STRING())
                .column("m", DataTypes.STRING())
                .column("d", DataTypes.STRING())
                .column("dt", DataTypes.DATE())
                .partitionKeys("y", "m", "d", "dt")
                .options(Map.of("bucket", "-1"))
                .build());
        FileStoreTable table = FileStoreTableFactory.create(io, path);
        var builder = table.newBatchWriteBuilder();
        try (var writer = builder.newWrite(); var commit = builder.newCommit()) {
            writer.write(row(1, "2026", "09", "01", LocalDate.of(2026, 9, 1)));
            writer.write(row(2, "2026", "09", "02", LocalDate.of(2026, 9, 2)));
            writer.write(row(3, "2026", "10", "01", LocalDate.of(2026, 10, 1)));
            writer.write(row(4, "2025", "09", "01", LocalDate.of(2025, 9, 1)));
            writer.write(row(5, null, "09", "01", LocalDate.of(2026, 9, 1)));
            commit.commit(writer.prepareCommit());
        }
        return table;
    }

    private static GenericRow row(int id, String y, String m, String d, LocalDate dt) {
        return GenericRow.of(id, y == null ? null : BinaryString.fromString(y), BinaryString.fromString(m),
                BinaryString.fromString(d), (int) dt.toEpochDay());
    }

    private static CallOperator fn(String name, Type returnType, ScalarOperator... args) {
        Type[] argTypes = Arrays.stream(args).map(ScalarOperator::getType).toArray(Type[]::new);
        Function function = ExprUtils.getBuiltinFunction(name, argTypes, Function.CompareMode.IS_NONSTRICT_SUPERTYPE_OF);
        assertNotNull(function, name);
        return new CallOperator(name, returnType, Lists.newArrayList(args), function);
    }

    private static Set<Integer> ids(FileStoreTable table, List<Split> splits) throws Exception {
        Set<Integer> ids = new TreeSet<>();
        for (Split split : splits) {
            try (var reader = table.newReadBuilder().newRead().createReader(split)) {
                reader.forEachRemaining(row -> ids.add(row.getInt(0)));
            }
        }
        return ids;
    }

    @Test
    public void testPrunesSplitsByPartitionExpression(@TempDir java.nio.file.Path dir) throws Exception {
        FileStoreTable table = table(dir);
        List<Split> splits = table.newReadBuilder().newScan().plan().splits();
        assertEquals(Set.of(1, 2, 3, 4, 5), ids(table, splits));

        // CAST(concat(y, m, d) AS INT) = 20260901: the converter drops it
        ScalarOperator concat = new BinaryPredicateOperator(BinaryType.EQ,
                new CastOperator(IntegerType.INT, fn("concat", VarcharType.VARCHAR, y, m, d)),
                ConstantOperator.createInt(20260901));
        ScalarOperator onData = new BinaryPredicateOperator(BinaryType.EQ,
                fn("add", IntegerType.BIGINT, new CastOperator(IntegerType.BIGINT, id), ConstantOperator.createBigint(1)),
                ConstantOperator.createBigint(2));
        PaimonPredicateConverter converter = new PaimonPredicateConverter(table.rowType());
        List<ScalarOperator> residual = PaimonPartitionPredicates.partitionResidual(table, List.of(concat, onData),
                c -> converter.convert(c) != null);
        // only the conjunct over partition columns alone
        assertEquals(List.of(concat), residual);

        // the NULL partition of y is kept: the predicate cannot be decided from it
        assertEquals(Set.of(1, 5), ids(table, PaimonPartitionPredicates.pruneSplits(table, splits, residual)));

        // two partition-column expressions together
        ScalarOperator day = new BinaryPredicateOperator(BinaryType.EQ, fn("concat", VarcharType.VARCHAR, m, d),
                ConstantOperator.createVarchar("0902"));
        assertEquals(Set.of(2), ids(table, PaimonPartitionPredicates.pruneSplits(table, splits, List.of(day))));
        // the NULL partition matches concat undecidably but fails day for sure
        assertEquals(Set.of(), ids(table, PaimonPartitionPredicates.pruneSplits(table, splits, List.of(concat, day))));

        context.getSessionVariable().setEnablePaimonFunctionPredicatePruning(false);
        assertTrue(PaimonPartitionPredicates.partitionResidual(table, List.of(concat),
                c -> converter.convert(c) != null).isEmpty());
    }

    @Test
    public void testPreimagePrunesPartitions(@TempDir java.nio.file.Path dir) throws Exception {
        FileStoreTable table = table(dir);
        ScalarOperator year = new BinaryPredicateOperator(BinaryType.EQ, fn("year", IntegerType.SMALLINT, dt),
                ConstantOperator.createSmallInt((short) 2026));
        PaimonPredicateConverter converter = new PaimonPredicateConverter(table.rowType());
        // year(dt) itself is not converted
        assertEquals(null, converter.convert(year));

        List<ScalarOperator> preimages = PaimonPartitionPredicates.preimages(table, List.of(year));
        assertFalse(preimages.isEmpty());
        List<Predicate> predicates = preimages.stream().map(converter::convert).collect(Collectors.toList());
        assertFalse(predicates.contains(null), preimages.toString());
        List<Split> splits = table.newReadBuilder().withFilter(predicates).newScan().plan().splits();
        // the 2025 partition is pruned by Paimon with the dt range
        assertTrue(splits.stream().allMatch(s -> s instanceof DataSplit));
        assertEquals(Set.of(1, 2, 3, 5), ids(table, splits));

        context.getSessionVariable().setEnablePaimonFunctionPredicatePruning(false);
        assertTrue(PaimonPartitionPredicates.preimages(table, List.of(year)).isEmpty());
        // a datetime range is not put on a DATE-less column
        context.getSessionVariable().setEnablePaimonFunctionPredicatePruning(true);
        assertTrue(PaimonPartitionPredicates.preimages(table, List.of(new BinaryPredicateOperator(BinaryType.EQ,
                fn("year", IntegerType.SMALLINT, new ColumnRefOperator(9, DateType.DATETIME, "nope", true)),
                ConstantOperator.createSmallInt((short) 2026)))).isEmpty());
    }

    @Test
    public void testSkipsColumnsReadDifferently(@TempDir java.nio.file.Path dir) throws Exception {
        LocalFileIO io = LocalFileIO.create();
        Path path = new Path(dir.toUri());
        new SchemaManager(io, path).createTable(Schema.newBuilder()
                .column("id", DataTypes.INT())
                .column("c", DataTypes.CHAR(2))
                .column("ts9", DataTypes.TIMESTAMP(9))
                .column("ts6", DataTypes.TIMESTAMP(6))
                .partitionKeys("c")
                .build());
        FileStoreTable table = FileStoreTableFactory.create(io, path);
        ColumnRefOperator ts9 = new ColumnRefOperator(10, DateType.DATETIME, "ts9", true);
        ColumnRefOperator ts6 = new ColumnRefOperator(11, DateType.DATETIME, "ts6", true);
        // nanoseconds are truncated to microseconds when read through JNI: no range on a TIMESTAMP(9)
        assertTrue(PaimonPartitionPredicates.preimages(table, List.of(new BinaryPredicateOperator(BinaryType.EQ,
                fn("year", IntegerType.SMALLINT, ts9), ConstantOperator.createSmallInt((short) 2026)))).isEmpty());
        assertFalse(PaimonPartitionPredicates.preimages(table, List.of(new BinaryPredicateOperator(BinaryType.EQ,
                fn("year", IntegerType.SMALLINT, ts6), ConstantOperator.createSmallInt((short) 2026)))).isEmpty());
        // a CHAR partition value is stored padded but may be read unpadded: not folded per split
        ColumnRefOperator c = new ColumnRefOperator(12, VarcharType.VARCHAR, "c", true);
        ScalarOperator length = new BinaryPredicateOperator(BinaryType.EQ, fn("length", IntegerType.INT, c),
                ConstantOperator.createInt(1));
        assertTrue(PaimonPartitionPredicates.partitionResidual(table, List.of(length), x -> false).isEmpty());
    }
}
