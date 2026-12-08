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

import com.starrocks.catalog.Column;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.common.Config;
import com.starrocks.common.tvr.TvrTableSnapshot;
import com.starrocks.connector.ConnectorProperties;
import com.starrocks.connector.ConnectorType;
import com.starrocks.connector.iceberg.procedure.IcebergProcedureRegistry;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.optimizer.OptimizerFactory;
import com.starrocks.sql.optimizer.base.ColumnRefFactory;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.InPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.IsNullPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.statistics.Statistics;
import com.starrocks.sql.optimizer.statistics.scan.PartitionStatsPlan;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatsRequest;
import com.starrocks.type.IntegerType;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.ResidualEvaluator;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class IcebergPartitionStatsSourceTest {
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.optional(1, "tenant", Types.IntegerType.get()),
            Types.NestedField.optional(2, "ts", Types.TimestampType.withoutZone()));

    @TempDir
    Path tempDir;

    private ScanStatsRequest request(org.apache.iceberg.Table nativeTable, long snapshotId) {
        IcebergTable table = mock(IcebergTable.class);
        when(table.getNativeTable()).thenReturn(nativeTable);
        when(table.getReadSchema()).thenAnswer(invocation -> nativeTable.schema());
        when(table.getCatalogDBName()).thenReturn("db1");
        when(table.getCatalogTableName()).thenReturn("t1");
        when(table.getPartitionSourceColumnNames()).thenReturn(Set.of("tenant"));
        when(table.getPartitionColumnNames()).thenReturn(List.of("tenant"));
        ColumnRefOperator ref = new ColumnRefOperator(1, IntegerType.INT, "tenant", true);
        ScalarOperator predicate = new BinaryPredicateOperator(BinaryType.EQ, ref, ConstantOperator.createInt(1));
        return new ScanStatsRequest(OptimizerFactory.mockContext(new ColumnRefFactory()), "catalog", table,
                Map.of(ref, new Column("tenant", IntegerType.INT)), List.of(), predicate, -1,
                TvrTableSnapshot.of(Optional.of(snapshotId)));
    }

    @Test
    public void testRealManifestProjectionAndSnapshotBinding() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("tenant").build();
        org.apache.iceberg.Table table = new HadoopTables(new Configuration()).create(SCHEMA, spec,
                Map.of("format-version", "2"), tempDir.resolve("table").toString());
        DataFile removed = file(spec, "tenant=1", 13);
        table.newFastAppend().appendFile(file(spec, "tenant=1", 7))
                .appendFile(file(spec, "tenant=2", 9000)).appendFile(removed).commit();
        long originalSnapshot = table.currentSnapshot().snapshotId();
        ScanStatsRequest original = request(table, originalSnapshot);
        IcebergCatalog catalog = mock(IcebergCatalog.class);
        PartitionStatsPlan plan = IcebergPartitionStatsSource.plan(original, catalog);
        assertNotNull(plan);
        assertEquals(3, plan.manifestEntries());
        ColumnRefOperator ref = original.columns().keySet().iterator().next();
        ScalarOperator or = com.starrocks.sql.optimizer.Utils.compoundOr(original.predicate(),
                new BinaryPredicateOperator(BinaryType.EQ, ref, ConstantOperator.createInt(2)));
        ScanStatsRequest compound = new ScanStatsRequest(original.session(), original.catalogName(), original.table(),
                original.columns(), original.partitionKeys(), or, -1, original.versionRange());
        assertNull(IcebergPartitionStatsSource.plan(compound, catalog));
        Statistics statistics = plan.collect().get();
        assertEquals(20, statistics.getOutputRowCount());
        assertEquals(List.of(original.predicate()), statistics.getAppliedConjuncts());
        assertEquals(Statistics.RowCountGranularity.PARTITION, statistics.getRowCountGranularity());

        table.newDelete().deleteFile(removed).commit();
        // A metadata delete leaves a deleted manifest entry, not a delete file.
        plan = IcebergPartitionStatsSource.plan(request(table, table.currentSnapshot().snapshotId()), catalog);
        assertNotNull(plan);
        assertEquals(3, plan.manifestEntries());
        assertEquals(7, plan.collect().get().getOutputRowCount());
        assertEquals(20, IcebergPartitionStatsSource.plan(original, catalog).collect().get().getOutputRowCount());
        table.newRowDelta().addDeletes(FileMetadata.deleteFileBuilder(spec).ofPositionDeletes()
                .withPath("/data/delete.parquet").withPartitionPath("tenant=1")
                .withRecordCount(1).withFileSizeInBytes(10).build()).commit();
        assertNull(IcebergPartitionStatsSource.plan(request(table, table.currentSnapshot().snapshotId()), catalog));
    }

    @Test
    public void testCatalogSwitchDisablesPartitionSource() {
        IcebergMetadata metadata = new IcebergMetadata("catalog", null, mock(IcebergCatalog.class), null,
                new IcebergCatalogProperties(Map.of("iceberg.catalog.type", "hive")),
                new ConnectorProperties(ConnectorType.ICEBERG,
                        Map.of(ConnectorProperties.ENABLE_GET_STATS_FROM_EXTERNAL_METADATA, "false")),
                new IcebergProcedureRegistry());
        org.apache.iceberg.Table table = mock(org.apache.iceberg.Table.class);
        assertNull(metadata.planPartitionStatistics(request(table, 1)));
        org.mockito.Mockito.verifyNoInteractions(table);
    }

    @Test
    public void testCachedManifestDoesNotOpenDataManifest() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("tenant").build();
        org.apache.iceberg.Table table = new HadoopTables(new Configuration()).create(SCHEMA, spec,
                Map.of("format-version", "2"), tempDir.resolve("cached").toString());
        DataFile a = file(spec, "tenant=1", 7);
        DataFile b = file(spec, "tenant=2", 9000);
        table.newFastAppend().appendFile(a).appendFile(b).commit();
        org.apache.iceberg.ManifestFile manifest = table.currentSnapshot().dataManifests(table.io()).get(0);
        CachingIcebergCatalog catalog = mock(CachingIcebergCatalog.class);
        when(catalog.cachedPartitionStatsFiles(manifest)).thenReturn(Set.of(a, b));
        PartitionStatsPlan plan = IcebergPartitionStatsSource.plan(
                request(table, table.currentSnapshot().snapshotId()), catalog);
        // Remove only this test's own manifest: a cache hit must not try to read it.
        table.io().deleteFile(manifest.path());
        assertEquals(7, plan.collect().get().getOutputRowCount());
    }

    @Test
    public void testPartitionEvolutionDeclinesIfOldSpecCannotResolvePredicate() {
        PartitionSpec spec = PartitionSpec.unpartitioned();
        org.apache.iceberg.Table table = new HadoopTables(new Configuration()).create(SCHEMA, spec,
                Map.of("format-version", "2"), tempDir.resolve("evolved").toString());
        table.newFastAppend().appendFile(DataFiles.builder(spec).withPath("/data/old.parquet")
                .withFileSizeInBytes(100).withRecordCount(10).build()).commit();
        table.updateSpec().addField("tenant").commit();
        table.newFastAppend().appendFile(file(table.spec(), "tenant=1", 7)).commit();
        PartitionStatsPlan plan = IcebergPartitionStatsSource.plan(
                request(table, table.currentSnapshot().snapshotId()), mock(IcebergCatalog.class));
        assertNotNull(plan);
        assertNull(plan.collect().get());
    }

    private static DataFile file(PartitionSpec spec, String partition, long rows) {
        return DataFiles.builder(spec).withPath("/data/" + rows + ".parquet").withFileSizeInBytes(100)
                .withRecordCount(rows).withPartitionPath(partition).build();
    }

    @Test
    public void testSkewedPartitionsWithinOneManifest() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("tenant").build();
        List<DataFile> files = List.of(file(spec, "tenant=1", 7), file(spec, "tenant=2", 9000),
                file(spec, "tenant=1", 13));
        assertEquals(20, IcebergPartitionStatsSource.countRows(files,
                ResidualEvaluator.of(spec, Expressions.equal("tenant", 1), true)));
        assertEquals(9000, IcebergPartitionStatsSource.countRows(files,
                ResidualEvaluator.of(spec, Expressions.equal("tenant", 2), true)));
        assertEquals(0, IcebergPartitionStatsSource.countRows(files,
                ResidualEvaluator.of(spec, Expressions.equal("tenant", 3), true)));
    }

    @Test
    public void testAlignedTransformAndPartialRange() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).day("ts").build();
        List<DataFile> files = List.of(file(spec, "ts_day=2026-12-01", 10),
                file(spec, "ts_day=2026-12-02", 1000));
        assertEquals(1000, IcebergPartitionStatsSource.countRows(files, ResidualEvaluator.of(spec,
                Expressions.greaterThanOrEqual("ts", "2026-12-02T00:00:00"), true)));
        assertEquals(-1, IcebergPartitionStatsSource.countRows(files, ResidualEvaluator.of(spec,
                Expressions.greaterThanOrEqual("ts", "2026-12-02T04:00:00"), true)));
    }

    @Test
    public void testUnknownPhysicalEntryCostDeclines() {
        ManifestFile manifest = mock(ManifestFile.class);
        when(manifest.addedFilesCount()).thenReturn(2);
        when(manifest.existingFilesCount()).thenReturn(3);
        when(manifest.deletedFilesCount()).thenReturn(100);
        assertEquals(105, IcebergPartitionStatsSource.manifestEntries(List.of(manifest)));
        when(manifest.deletedFilesCount()).thenReturn(null);
        assertEquals(-1, IcebergPartitionStatsSource.manifestEntries(List.of(manifest)));
    }

    private static IcebergMetadata metadata() {
        return new IcebergMetadata("catalog", null, mock(IcebergCatalog.class), null,
                new IcebergCatalogProperties(Map.of("iceberg.catalog.type", "hive")),
                new ConnectorProperties(ConnectorType.ICEBERG, Map.of()), new IcebergProcedureRegistry());
    }

    private static ScanStatsRequest withPredicate(ScanStatsRequest request, ScalarOperator predicate, long limit) {
        return new ScanStatsRequest(request.session(), request.catalogName(), request.table(), request.columns(),
                request.partitionKeys(), predicate, limit, request.versionRange());
    }

    private org.apache.iceberg.Table tenantTable(String name) {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("tenant").build();
        org.apache.iceberg.Table table = new HadoopTables(new Configuration()).create(SCHEMA, spec,
                Map.of("format-version", "2"), tempDir.resolve(name).toString());
        table.newFastAppend().appendFile(file(spec, "tenant=1", 7)).appendFile(file(spec, "tenant=2", 9000))
                .appendFile(file(spec, "tenant=1", 13)).commit();
        return table;
    }

    @Test
    public void testMetadataPlansLargeSnapshotAndDeclinesOtherScans() {
        long saved = Config.iceberg_column_statistics_auto_max_data_files;
        // The snapshot is "large": the file-level path does not take it.
        Config.iceberg_column_statistics_auto_max_data_files = 0;
        try {
            org.apache.iceberg.Table table = tenantTable("metadata");
            ScanStatsRequest request = request(table, table.currentSnapshot().snapshotId());
            IcebergMetadata metadata = metadata();
            PartitionStatsPlan plan = metadata.planPartitionStatistics(request);
            assertNotNull(plan);
            assertEquals(3, plan.manifestEntries());
            assertEquals(20, plan.collect().get().getOutputRowCount());

            // A LIMIT scan, a scan without a predicate and an unknown snapshot keep the existing estimate.
            assertNull(metadata.planPartitionStatistics(withPredicate(request, request.predicate(), 10)));
            assertNull(metadata.planPartitionStatistics(withPredicate(request, null, -1)));
            assertNull(metadata.planPartitionStatistics(request(table, -1L)));

            // A manifest that disappears before collection falls back instead of failing the query.
            PartitionStatsPlan stale = metadata.planPartitionStatistics(request);
            table.currentSnapshot().dataManifests(table.io()).forEach(m -> table.io().deleteFile(m.path()));
            assertNull(stale.collect().get());
        } finally {
            Config.iceberg_column_statistics_auto_max_data_files = saved;
        }
    }

    @Test
    public void testSmallSnapshotStaysOnFileLevelPath() {
        long saved = Config.iceberg_column_statistics_auto_max_data_files;
        Config.iceberg_column_statistics_auto_max_data_files = 50000;
        try {
            org.apache.iceberg.Table table = tenantTable("small");
            assertNull(metadata().planPartitionStatistics(request(table, table.currentSnapshot().snapshotId())));
        } finally {
            Config.iceberg_column_statistics_auto_max_data_files = saved;
        }
    }

    @Test
    public void testConjunctShapesOutsideTheContract() {
        org.apache.iceberg.Table table = tenantTable("shapes");
        ScanStatsRequest request = request(table, table.currentSnapshot().snapshotId());
        IcebergCatalog catalog = mock(IcebergCatalog.class);
        ColumnRefOperator tenant = request.columns().keySet().iterator().next();
        // A conjunct on a non-partition column is left to selectivity and does not stop the partition count.
        ColumnRefOperator other = new ColumnRefOperator(2, IntegerType.INT, "c2", true);
        ScalarOperator nonPartition = new BinaryPredicateOperator(BinaryType.GT, other, ConstantOperator.createInt(0));
        PartitionStatsPlan plan = IcebergPartitionStatsSource.plan(withPredicate(request,
                com.starrocks.sql.optimizer.Utils.compoundAnd(request.predicate(), nonPartition), -1), catalog);
        assertNotNull(plan);
        assertEquals(List.of(request.predicate()), plan.collect().get().getAppliedConjuncts());
        // Only a non-partition conjunct: nothing to apply.
        assertNull(IcebergPartitionStatsSource.plan(withPredicate(request, nonPartition, -1), catalog));
        // A function over the partition column would stay in selectivity, so the source declines.
        ScalarOperator function = new BinaryPredicateOperator(BinaryType.EQ,
                new CallOperator("abs", IntegerType.INT, List.of(tenant)), ConstantOperator.createInt(1));
        assertNull(IcebergPartitionStatsSource.plan(withPredicate(request, function, -1), catalog));
    }

    @Test
    public void testNullPartitionNeverMatchesComparisons() {
        PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("tenant").build();
        org.apache.iceberg.Table table = new HadoopTables(new Configuration()).create(SCHEMA, spec,
                Map.of("format-version", "2"), tempDir.resolve("nulls").toString());
        DataFile one = file(spec, "tenant=1", 7);
        DataFile nulls = file(spec, "tenant=__HIVE_DEFAULT_PARTITION__", 9000);
        table.newFastAppend().appendFile(one).appendFile(nulls).commit();
        ScanStatsRequest request = request(table, table.currentSnapshot().snapshotId());
        ColumnRefOperator tenant = request.columns().keySet().iterator().next();
        ManifestFile manifest = table.currentSnapshot().dataManifests(table.io()).get(0);
        CachingIcebergCatalog cached = mock(CachingIcebergCatalog.class);
        when(cached.cachedPartitionStatsFiles(manifest)).thenReturn(Set.of(one, nulls));
        for (IcebergCatalog catalog : List.of(mock(IcebergCatalog.class), cached)) {
            assertEquals(7, collect(request, new BinaryPredicateOperator(BinaryType.LT, tenant,
                    ConstantOperator.createInt(2)), catalog));
            assertEquals(7, collect(request, new BinaryPredicateOperator(BinaryType.LE, tenant,
                    ConstantOperator.createInt(1)), catalog));
            // != is outside the conjuncts the optimizer drops from selectivity, so the source leaves it alone.
            assertNull(IcebergPartitionStatsSource.plan(withPredicate(request, new BinaryPredicateOperator(
                    BinaryType.NE, tenant, ConstantOperator.createInt(1)), -1), catalog));
            assertEquals(9000, collect(request, new IsNullPredicateOperator(false, tenant), catalog));
            assertEquals(7, collect(request, new IsNullPredicateOperator(true, tenant), catalog));
        }
    }

    private static double collect(ScanStatsRequest request, ScalarOperator predicate, IcebergCatalog catalog) {
        PartitionStatsPlan plan = IcebergPartitionStatsSource.plan(withPredicate(request, predicate, -1), catalog);
        assertNotNull(plan);
        assertEquals(List.of(predicate), plan.appliedConjuncts());
        return plan.collect().get().getOutputRowCount();
    }

    @Test
    public void testHistoricalReadSchemaDeclines() {
        org.apache.iceberg.Table table = tenantTable("renamed");
        Schema historical = table.schema();
        table.updateSchema().addColumn("c3", Types.IntegerType.get()).commit();
        ScanStatsRequest request = request(table, table.currentSnapshot().snapshotId());
        assertNotNull(IcebergPartitionStatsSource.plan(request, mock(IcebergCatalog.class)));
        // The query is bound to the schema of an older snapshot: its column names may not be the current ones.
        when(((IcebergTable) request.table()).getReadSchema()).thenReturn(historical);
        assertNull(IcebergPartitionStatsSource.plan(request, mock(IcebergCatalog.class)));
    }

    @Test
    public void testLongInListDeclines() {
        org.apache.iceberg.Table table = tenantTable("in-list");
        ScanStatsRequest request = request(table, table.currentSnapshot().snapshotId());
        ColumnRefOperator tenant = request.columns().keySet().iterator().next();
        assertEquals(9020, collect(request, in(tenant, 3), mock(IcebergCatalog.class)));
        assertNull(IcebergPartitionStatsSource.plan(withPredicate(request,
                in(tenant, IcebergPartitionStatsSource.MAX_IN_VALUES + 1), -1), mock(IcebergCatalog.class)));
    }

    // tenant IN (1, 2, ..., n)
    private static ScalarOperator in(ColumnRefOperator column, int values) {
        List<ScalarOperator> children = new java.util.ArrayList<>();
        children.add(column);
        for (int i = 1; i <= values; i++) {
            children.add(ConstantOperator.createInt(i));
        }
        return new InPredicateOperator(false, children);
    }
}
