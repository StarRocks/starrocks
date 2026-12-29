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

import com.google.common.collect.Iterables;
import com.google.common.collect.Maps;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.connector.HdfsEnvironment;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.connector.iceberg.hive.IcebergHiveCatalog;
import com.starrocks.metric.ConnectorMetricsMgr;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.CompoundPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.InPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.IsNullPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.LikePredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.plan.PlanTestBase;
import com.starrocks.type.DateType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.VarcharType;
import mockit.Invocation;
import mockit.Mock;
import mockit.MockUp;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DataTableScan;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionData;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.CloseableIterator;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static com.starrocks.connector.iceberg.IcebergCatalogProperties.HIVE_METASTORE_URIS;
import static com.starrocks.connector.iceberg.IcebergCatalogProperties.ICEBERG_CATALOG_TYPE;

/**
 * A metadata DELETE removes the files of the partitions its predicate is TRUE on, and keeps those it is FALSE or NULL
 * on: Iceberg's own evaluation takes {@code null < 1} and {@code null != 1} as true and fails on {@code LIKE} over a
 * null value.
 */
public class IcebergDeletePredicatesTest extends PlanTestBase {
    private static final String CATALOG_NAME = "iceberg_catalog";
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.optional(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "p_s", Types.StringType.get()),
            Types.NestedField.optional(3, "p_i", Types.IntegerType.get()));
    private static final PartitionSpec SPEC = PartitionSpec.builderFor(SCHEMA).identity("p_s").identity("p_i").build();
    private static final ColumnRefOperator P_S = new ColumnRefOperator(2, VarcharType.VARCHAR, "p_s", true);
    private static final ColumnRefOperator P_I = new ColumnRefOperator(3, IntegerType.INT, "p_i", true);
    // partition values (p_s, p_i), one file each
    private static final List<Object[]> PARTITIONS = List.of(
            new Object[] {"abc", 1}, new Object[] {"b", 2}, new Object[] {null, 3}, new Object[] {"abc", null});

    private static final String NOT_ON_METADATA = "not a metadata delete";

    private static ExecutorService executor;
    private static int tables;

    @TempDir
    static File temporary;

    @BeforeAll
    public static void beforeClass() throws Exception {
        PlanTestBase.beforeClass();
        executor = Executors.newSingleThreadExecutor();
    }

    @AfterAll
    public static void afterClass() {
        executor.shutdownNow();
    }

    @Test
    public void testComparisonKeepsNullPartition() throws Exception {
        // p_i < 2 is NULL on (abc, NULL)
        Assertions.assertEquals("[abc/null, b/2, null/3]",
                remainingAfterDelete(new BinaryPredicateOperator(BinaryType.LT, P_I, ConstantOperator.createInt(2))));
    }

    @Test
    public void testNotEqualAndNotInKeepNullPartition() throws Exception {
        Assertions.assertEquals("[abc/1, abc/null, null/3]",
                remainingAfterDelete(new BinaryPredicateOperator(BinaryType.NE, P_S,
                        ConstantOperator.createVarchar("abc"))));
        Assertions.assertEquals("[abc/1, abc/null, null/3]",
                remainingAfterDelete(new InPredicateOperator(true, P_S, ConstantOperator.createVarchar("abc"))));
    }

    @Test
    public void testLikeOnNullableColumnIsNotDeletedOnMetadata() throws Exception {
        // Iceberg fails on LIKE over a NULL partition value: the DELETE goes row by row instead
        Assertions.assertEquals(NOT_ON_METADATA,
                remainingAfterDelete(new LikePredicateOperator(P_S, ConstantOperator.createVarchar("a%"))));
    }

    @Test
    public void testNotKeepsNullPartition() throws Exception {
        // NOT (p_i < 2) is NULL on (abc, NULL)
        Assertions.assertEquals("[abc/1, abc/null]",
                remainingAfterDelete(new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.NOT,
                        new BinaryPredicateOperator(BinaryType.LT, P_I, ConstantOperator.createInt(2)))));
    }

    @Test
    public void testIsNullStillRemovesNullPartition() throws Exception {
        Assertions.assertEquals("[abc/1, b/2]",
                remainingAfterDelete(new CompoundPredicateOperator(CompoundPredicateOperator.CompoundType.OR,
                        new IsNullPredicateOperator(P_I),
                        new BinaryPredicateOperator(BinaryType.GT, P_I, ConstantOperator.createInt(2)))));
        Assertions.assertEquals("[abc/1, abc/null, b/2]",
                remainingAfterDelete(new IsNullPredicateOperator(P_S)));
    }

    @Test
    public void testUndecidedCastIsNotDeletedOnMetadata() throws Exception {
        // CAST('abc' AS DATE) IS NULL is TRUE on the backend but not folded on the FE, and a NULL partition value is
        // not bound: the files would be kept, so the DELETE goes row by row
        Assertions.assertEquals(NOT_ON_METADATA,
                remainingAfterDelete(undecidedCast()));
    }

    @Test
    public void testUndecidedResidualClosesTaskIterator() {
        // the eligibility scan returns at the first undecided file: it must close the task iterator, which some
        // scans need to stop their planning workers
        AtomicBoolean iteratorClosed = new AtomicBoolean(false);
        new MockUp<DataTableScan>() {
            @Mock
            public CloseableIterable<FileScanTask> doPlanFiles(Invocation inv) {
                CloseableIterable<FileScanTask> real = inv.proceed();
                return CloseableIterable.withNoopClose(() -> {
                    CloseableIterator<FileScanTask> it = real.iterator();
                    return new CloseableIterator<FileScanTask>() {
                        @Override
                        public boolean hasNext() {
                            return it.hasNext();
                        }

                        @Override
                        public FileScanTask next() {
                            return it.next();
                        }

                        @Override
                        public void close() throws IOException {
                            iteratorClosed.set(true);
                            it.close();
                        }
                    };
                });
            }
        };
        Assertions.assertFalse(newMetadata().canDeleteUsingMetadata(newTable(), undecidedCast()));
        Assertions.assertTrue(iteratorClosed.get());
    }

    @Test
    public void testUndecidedFileFailsMetadataDelete() {
        // a file the residual cannot be decided on (here: no eligibility check before the delete, as for a file
        // added after planning) fails the DELETE, and the failure is counted like the others
        AtomicInteger failures = new AtomicInteger();
        AtomicInteger durations = new AtomicInteger();
        new MockUp<ConnectorMetricsMgr>() {
            @Mock
            public void increaseDeleteTotal(String connectorType, String status, String reason, String deleteType) {
                if (ConnectorMetricsMgr.STATUS_FAILED.equals(status)) {
                    failures.incrementAndGet();
                }
            }

            @Mock
            public void increaseDeleteDurationMs(String connectorType, long durationMs, String deleteType) {
                durations.incrementAndGet();
            }
        };
        IcebergTable table = newTable();
        StarRocksConnectorException e = Assertions.assertThrows(StarRocksConnectorException.class,
                () -> newMetadata().executeMetadataDelete(table, undecidedCast(), connectContext));
        Assertions.assertTrue(e.getMessage().contains("cannot be decided"), e.getMessage());
        Assertions.assertEquals(1, failures.get());
        Assertions.assertEquals(1, durations.get());
        try (CloseableIterable<FileScanTask> tasks = table.getNativeTable().newScan().planFiles()) {
            Assertions.assertEquals(PARTITIONS.size(), Iterables.size(tasks));
        } catch (IOException ioe) {
            throw new UncheckedIOException(ioe);
        }
    }

    private static ScalarOperator undecidedCast() {
        // CAST('abc' AS DATE) IS NULL is not folded on the FE, and a NULL partition value is not bound
        return new IsNullPredicateOperator(new CastOperator(DateType.DATE, P_S));
    }

    @Test
    public void testDefinitelyTrue() {
        Schema schema = new Schema(Types.NestedField.optional(1, "c", Types.IntegerType.get()),
                Types.NestedField.required(2, "r", Types.StringType.get()),
                Types.NestedField.optional(3, "o", Types.StringType.get()));
        Assertions.assertEquals(Expressions.and(Expressions.notNull("c"), Expressions.lessThan("c", 1)).toString(),
                IcebergDeletePredicates.definitelyTrue(Expressions.lessThan("c", 1), schema).toString());
        Assertions.assertEquals(
                Expressions.and(Expressions.notNull("c"), Expressions.greaterThanOrEqual("c", 1)).toString(),
                IcebergDeletePredicates.definitelyTrue(Expressions.not(Expressions.lessThan("c", 1)), schema).toString());
        Assertions.assertEquals(Expressions.or(Expressions.isNull("c"),
                        Expressions.and(Expressions.notNull("c"), Expressions.notEqual("c", 1))).toString(),
                IcebergDeletePredicates.definitelyTrue(Expressions.not(Expressions.and(Expressions.notNull("c"),
                        Expressions.equal("c", 1))), schema).toString());
        Assertions.assertEquals(Expressions.alwaysFalse(),
                IcebergDeletePredicates.definitelyTrue(Expressions.not(Expressions.alwaysTrue()), schema));
        // LIKE: kept on a required column, not done on metadata over a nullable one
        Assertions.assertEquals(Expressions.startsWith("r", "a").toString(),
                IcebergDeletePredicates.definitelyTrue(Expressions.startsWith("r", "a"), schema).toString());
        Assertions.assertNull(IcebergDeletePredicates.definitelyTrue(Expressions.startsWith("o", "a"), schema));
        Assertions.assertNull(IcebergDeletePredicates.definitelyTrue(
                Expressions.not(Expressions.startsWith("o", "a")), schema));
    }

    // The partitions whose file is left after a metadata DELETE with `predicate`, as "p_s/p_i", or NOT_ON_METADATA.
    private static String remainingAfterDelete(ScalarOperator predicate) throws Exception {
        IcebergTable table = newTable();
        IcebergMetadata metadata = newMetadata();
        if (!metadata.canDeleteUsingMetadata(table, predicate)) {
            return NOT_ON_METADATA;
        }
        metadata.executeMetadataDelete(table, predicate, connectContext);

        org.apache.iceberg.Table nativeTable = table.getNativeTable();
        nativeTable.refresh();
        TreeSet<String> remaining = new TreeSet<>();
        try (CloseableIterable<FileScanTask> tasks = nativeTable.newScan().planFiles()) {
            for (FileScanTask task : tasks) {
                remaining.add(task.file().partition().get(0, String.class) + "/"
                        + task.file().partition().get(1, Integer.class));
            }
        }
        return remaining.toString();
    }

    private static IcebergTable newTable() {
        TestTables.TestTable nativeTable = TestTables.create(temporary, "delete_" + tables++, SCHEMA, SPEC, 2);
        var append = nativeTable.newAppend();
        for (int p = 0; p < PARTITIONS.size(); p++) {
            PartitionData data = new PartitionData(SPEC.partitionType());
            data.set(0, PARTITIONS.get(p)[0]);
            data.set(1, PARTITIONS.get(p)[1]);
            append.appendFile(DataFiles.builder(SPEC).withPath("/delete/data-" + p + ".parquet")
                    .withFileSizeInBytes(100).withRecordCount(10).withPartition(data).build());
        }
        append.commit();
        nativeTable.refresh();
        List<Column> columns = new ArrayList<>(Arrays.asList(new Column("id", IntegerType.INT),
                new Column("p_s", VarcharType.VARCHAR), new Column("p_i", IntegerType.INT)));
        return new IcebergTable(1, "t", CATALOG_NAME, "resource_name", "iceberg_db", nativeTable.name(),
                "", columns, nativeTable, Maps.newHashMap());
    }

    private static IcebergMetadata newMetadata() {
        Map<String, String> config = new HashMap<>();
        // a metastore that does not exist: the tables are not loaded through the catalog
        config.put(HIVE_METASTORE_URIS, "thrift://188.122.12.1:8732");
        config.put(ICEBERG_CATALOG_TYPE, "hive");
        return new IcebergMetadata(CATALOG_NAME, new HdfsEnvironment(),
                new IcebergHiveCatalog(CATALOG_NAME, new Configuration(), config), executor,
                new IcebergCatalogProperties(config));
    }
}
