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

package com.starrocks.catalog;

import com.google.common.base.Joiner;
import com.google.common.base.Objects;
import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import com.starrocks.connector.delta.DeltaLakeMetadata;
import com.starrocks.connector.delta.DeltaLakePreimagePredicates;
import com.starrocks.connector.delta.DeltaUtils;
import com.starrocks.connector.metastore.MetastoreTable;
import com.starrocks.connector.statistics.ConnectorMetadataSummary;
import com.starrocks.connector.statistics.ConnectorMetadataSummaryStore;
import com.starrocks.connector.statistics.StatisticsUtils;
import com.starrocks.credential.CloudConfiguration;
import com.starrocks.planner.DescriptorTable;
import com.starrocks.planner.expression.ExprToThrift;
import com.starrocks.server.CatalogMgr;
import com.starrocks.sql.ast.expression.LiteralExpr;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatisticsPreimages;
import com.starrocks.thrift.TColumn;
import com.starrocks.thrift.TDeltaLakeTable;
import com.starrocks.thrift.THdfsPartition;
import com.starrocks.thrift.THdfsPartitionLocation;
import com.starrocks.thrift.TTableDescriptor;
import com.starrocks.thrift.TTableType;
import io.delta.kernel.Snapshot;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.internal.SnapshotImpl;
import io.delta.kernel.internal.actions.Metadata;

import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.OptionalDouble;
import java.util.Set;
import java.util.stream.Collectors;

public class DeltaLakeTable extends Table {
    // Milestone 1 appends only: no HIVE_STYLE_STATIC_PARTITION (static partition INSERT is refused) and no
    // CONNECTOR_SINK_OVERWRITE (INSERT OVERWRITE is refused). The commit is a Delta log entry, not a load transaction.
    public static final Set<TableWriteTrait> WRITE_TRAITS = Collections.unmodifiableSet(EnumSet.of(
            TableWriteTrait.DATA_FILE_SINK, TableWriteTrait.PIPELINE_SINK, TableWriteTrait.TABLE_SINK_FRAGMENT,
            TableWriteTrait.EXTERNAL_WRITE_TARGET, TableWriteTrait.NO_LOAD_TRANSACTION));

    private String catalogName;
    private String dbName;
    private String tableName;
    private List<String> partColumnNames;
    private SnapshotImpl deltaSnapshot;
    private Engine deltaEngine;
    private MetastoreTable metastoreTable;

    public static final String PARTITION_NULL_VALUE = "null";
    // Hidden meta column carrying the scanned file's path, filled per scan range as an extended column.
    public static final String FILE_PATH = "_file";

    public DeltaLakeTable() {
        super(TableType.DELTALAKE);
    }

    public DeltaLakeTable(long id, String catalogName, String dbName, String tableName, List<Column> schema,
                          List<String> partitionNames, SnapshotImpl deltaSnapshot, Engine deltaEngine,
                          MetastoreTable metastoreTable) {
        super(id, tableName, TableType.DELTALAKE, schema);
        this.catalogName = catalogName;
        this.dbName = dbName;
        this.tableName = tableName;
        this.partColumnNames = partitionNames;
        this.deltaSnapshot = deltaSnapshot;
        this.deltaEngine = deltaEngine;
        this.createTime = metastoreTable.getCreateTime();
        this.metastoreTable = metastoreTable;
    }

    @Override
    public boolean isSupported() {
        return true;
    }

    // Whether INSERT may target it is decided by the analyzer (enable_delta_lake_write and the table refusals), so that
    // the user gets the reason and not a generic message.
    @Override
    public boolean supportInsert() {
        return true;
    }

    // its statistics source reports the conjuncts it counted with
    @Override
    public boolean reportsCountedConjuncts() {
        return true;
    }

    @Override
    public Set<TableWriteTrait> getWriteTraits() {
        return WRITE_TRAITS;
    }

    @Override
    public boolean isAnalyzableExternalTable() {
        return true;
    }

    @Override
    public boolean supportsHistogramStatistics() {
        return true;
    }

    // a scheduled external job runs every non-FULL type as a SAMPLE column statistics job: a Delta Lake histogram is
    // collected by a manual ANALYZE only
    @Override
    public boolean supportsScheduledHistogramJob() {
        return false;
    }

    // Delta has no snapshot summary row count: the rows of the partition summary this FE keeps, whatever version it is
    // of; without one the configured ratio is kept instead of listing the transaction log
    @Override
    public OptionalDouble metadataRowCountForSampling() {
        String key = DeltaLakeMetadata.partitionSummaryKey(this);
        ConnectorMetadataSummary summary = key == null ? null : ConnectorMetadataSummaryStore.get().kept(key);
        return OptionalDouble.of(summary == null || summary.identityPartitions() == null ? 0
                : summary.identityPartitions().totalRows());
    }

    // every partition carries the value of a partition column as it is
    @Override
    public boolean isIdentityPartitionColumn(String columnName) {
        return getPartitionColumnNames().contains(columnName);
    }

    // the preimages Delta Lake file skipping prunes with
    @Override
    public ScanStatisticsPreimages statisticsPreimages() {
        Metadata metadata = getDeltaMetadata();
        if (metadata == null) {
            return null;
        }
        return ScanStatisticsPreimages.of(
                conjuncts -> DeltaLakePreimagePredicates.forFileSkipping(conjuncts, metadata.getSchema()),
                conjuncts -> DeltaLakePreimagePredicates.jointForFileSkipping(conjuncts, metadata.getSchema()));
    }

    // its statistics scans honor the connector_table_analyze_scan_* caps
    @Override
    public boolean capsStatisticsScans() {
        return true;
    }

    @Override
    public String getTableLocation() {
        return metastoreTable.getTableLocation();
    }

    public Metadata getDeltaMetadata() {
        return deltaSnapshot.getMetadata();
    }

    public Snapshot getDeltaSnapshot() {
        return deltaSnapshot;
    }

    public Engine getDeltaEngine() {
        return deltaEngine;
    }

    @Override
    public String getCatalogName() {
        return catalogName;
    }

    @Override
    public String getCatalogDBName() {
        return dbName;
    }

    @Override
    public String getCatalogTableName() {
        return tableName;
    }

    @Override
    public String getUUID() {
        if (CatalogMgr.isExternalCatalog(catalogName)) {
            if (metastoreTable.hasTableIdentifier()) {
                // Directory names can contain dots, e.g. Spark's <db>.db layout, so they are encoded.
                return StatisticsUtils.buildEncodedTableUUID(catalogName, dbName, tableName,
                        metastoreTable.getTableIdentifier());
            }
            return String.join(".", catalogName, dbName, tableName, metastoreTable.getTableIdentifier());
        } else {
            return Long.toString(id);
        }
    }

    public CloudConfiguration getCloudConfiguration() {
        return metastoreTable.getCloudConfiguration();
    }

    public void clearMetadata() {
        this.deltaSnapshot = null;
    }

    @Override
    public List<Column> getPartitionColumns() {
        return partColumnNames.stream()
                .map(name -> nameToColumn.get(name))
                .collect(Collectors.toList());
    }

    public List<String> getPartitionColumnNames() {
        return partColumnNames;
    }

    // Delta Lake partitions are identity partitions: a partition holds one value of every partition column.
    @Override
    public Map<String, Double> getPartitionColumnGranules() {
        Map<String, Double> granules = new HashMap<>();
        for (String name : getPartitionColumnNames()) {
            granules.put(name.toLowerCase(Locale.ROOT), 0.0);
        }
        return granules;
    }

    public boolean isUnPartitioned() {
        return partColumnNames.isEmpty();
    }

    // User-visible schema: synthetic hidden meta columns (such as _file) stay in getFullSchema() for internal
    // statistics SQL and scan planning, but do not appear in SHOW COLUMNS or the MySQL field list.
    @Override
    public List<Column> getBaseSchema() {
        return getFullVisibleSchema();
    }

    // Bytes per row for an add-file without numRecords, over the visible columns.
    public long getRowSizeForEstimation() {
        return fullSchema.stream().filter(column -> !column.isHidden())
                .mapToInt(column -> column.getType().getTypeSize()).sum();
    }

    public THdfsPartition toHdfsPartition(DescriptorTable.ReferencedPartitionInfo info) {
        Metadata deltaMetadata = getDeltaMetadata();
        PartitionKey key = info.getKey();
        THdfsPartition tPartition = new THdfsPartition();
        tPartition.setFile_format(DeltaUtils.getRemoteFileFormat(deltaMetadata.getFormat().getProvider()).toThrift());

        List<LiteralExpr> keys = key.getKeys();
        tPartition.setPartition_key_exprs(keys.stream()
                .map(ExprToThrift::treeToThrift)
                .collect(Collectors.toList()));

        THdfsPartitionLocation tPartitionLocation = new THdfsPartitionLocation();
        tPartitionLocation.setPrefix_index(-1);
        tPartitionLocation.setSuffix(info.getPath());
        tPartition.setLocation(tPartitionLocation);
        return tPartition;
    }

    @Override
    public TTableDescriptor toThrift(List<DescriptorTable.ReferencedPartitionInfo> partitions) {
        Preconditions.checkNotNull(partitions);

        TDeltaLakeTable tDeltaLakeTable = new TDeltaLakeTable();
        tDeltaLakeTable.setLocation(getTableLocation());

        Set<String> partitionColumnNames = Sets.newHashSet();
        List<TColumn> tPartitionColumns = Lists.newArrayList();
        List<TColumn> tColumns = Lists.newArrayList();

        for (Column column : getPartitionColumns()) {
            tPartitionColumns.add(column.toThrift());
            partitionColumnNames.add(column.getName());
        }

        for (Column column : getFullSchema()) {
            if (partitionColumnNames.contains(column.getName())) {
                continue;
            }
            tColumns.add(column.toThrift());
        }
        tDeltaLakeTable.setColumns(tColumns);
        if (!tPartitionColumns.isEmpty()) {
            tDeltaLakeTable.setPartition_columns(tPartitionColumns);
        }

        for (DescriptorTable.ReferencedPartitionInfo info : partitions) {
            long partitionId = info.getId();
            THdfsPartition tPartition = toHdfsPartition(info);
            tDeltaLakeTable.putToPartitions(partitionId, tPartition);
        }

        TTableDescriptor tTableDescriptor = new TTableDescriptor(id, TTableType.DELTALAKE_TABLE,
                fullSchema.size(), 0, tableName, dbName);
        tTableDescriptor.setDeltaLakeTable(tDeltaLakeTable);
        return tTableDescriptor;
    }

    public String getTableIdentifier() {
        String uuid = this.deltaSnapshot.getMetadata().getId();
        return Joiner.on(":").join(tableName, uuid == null ? "" : uuid);
    }

    public MetastoreTable getMetastoreTable() {
        return metastoreTable;
    }

    @Override
    public int hashCode() {
        return com.google.common.base.Objects.hashCode(getCatalogName(), dbName, getTableIdentifier());
    }

    @Override
    public boolean equals(Object other) {
        if (!(other instanceof DeltaLakeTable otherTable)) {
            return false;
        }

        String catalogName = getCatalogName();
        String tableIdentifier = getTableIdentifier();
        return Objects.equal(catalogName, otherTable.getCatalogName()) &&
                Objects.equal(dbName, otherTable.dbName) &&
                Objects.equal(tableIdentifier, otherTable.getTableIdentifier());
    }
}
