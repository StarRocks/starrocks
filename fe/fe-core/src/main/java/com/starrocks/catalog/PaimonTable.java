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
import com.google.common.base.Strings;
import com.google.common.collect.Sets;
import com.starrocks.common.util.TimeUtils;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.connector.paimon.PaimonMetadata;
import com.starrocks.connector.paimon.PaimonPartitionPredicates;
import com.starrocks.connector.paimon.PaimonUtils;
import com.starrocks.planner.DescriptorTable;
import com.starrocks.planner.PaimonScanNode;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatisticsPreimages;
import com.starrocks.thrift.TPaimonTable;
import com.starrocks.thrift.TTableDescriptor;
import com.starrocks.thrift.TTableType;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.paimon.table.DataTable;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataField;
import org.apache.paimon.utils.JsonSerdeUtil;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalDouble;
import java.util.Set;
import java.util.stream.Collectors;

import static com.starrocks.connector.ConnectorTableId.CONNECTOR_ID_GENERATOR;

public class PaimonTable extends Table {
    public static final Set<TableWriteTrait> WRITE_TRAITS = Collections.unmodifiableSet(EnumSet.of(
            TableWriteTrait.PIPELINE_SINK, TableWriteTrait.TABLE_SINK_FRAGMENT, TableWriteTrait.EXTERNAL_WRITE_TARGET,
            TableWriteTrait.CONNECTOR_SINK_OVERWRITE, TableWriteTrait.NO_LOAD_TRANSACTION));

    private static final Logger LOG = LogManager.getLogger(PaimonTable.class);

    private String catalogName;
    private String databaseName;
    private String tableName;
    private org.apache.paimon.table.Table paimonNativeTable;
    private String uuid;
    private String nativeIdentity;
    private List<String> partColumnNames;
    private List<String> paimonFieldNames;
    private Map<String, String> properties;

    public PaimonTable() {
        super(TableType.PAIMON);
    }

    public PaimonTable(String catalogName, String dbName, String tblName, List<Column> schema,
                       org.apache.paimon.table.Table paimonNativeTable) {
        this(CONNECTOR_ID_GENERATOR.getNextId().asLong(), catalogName, dbName, tblName, schema, paimonNativeTable);
    }

    private PaimonTable(long id, String catalogName, String dbName, String tblName, List<Column> schema,
                        org.apache.paimon.table.Table paimonNativeTable) {
        super(id, tblName, TableType.PAIMON, schema);
        this.catalogName = catalogName;
        this.databaseName = dbName;
        this.tableName = tblName;
        this.paimonNativeTable = paimonNativeTable;
        this.partColumnNames = paimonNativeTable.partitionKeys();
        this.paimonFieldNames = paimonNativeTable.rowType().getFields().stream()
                .map(DataField::name)
                .collect(Collectors.toList());
    }

    @Override
    public String getCatalogName() {
        return catalogName;
    }

    @Override
    public String getCatalogDBName() {
        return databaseName;
    }

    @Override
    public String getCatalogTableName() {
        return tableName;
    }

    public org.apache.paimon.table.Table getNativeTable() {
        return paimonNativeTable;
    }

    // For refresh table only
    public synchronized void setPaimonNativeTable(org.apache.paimon.table.Table paimonNativeTable) {
        this.paimonNativeTable = paimonNativeTable;
        this.nativeIdentity = null;
        this.uuid = null;
    }

    /** Capture a write target before taking the FE metadata lock. The SDK UUID lookup may do I/O. */
    public synchronized PaimonTable copyForWrite() {
        PaimonTable target =
                new PaimonTable(getId(), catalogName, databaseName, tableName, getFullSchema(), paimonNativeTable);
        target.setComment(getComment());
        target.nativeIdentity = resolveNativeIdentity();
        return target;
    }

    private String resolveNativeIdentity() {
        if (nativeIdentity == null) {
            String identity = paimonNativeTable.uuid();
            if (Strings.isNullOrEmpty(identity)) {
                throw new StarRocksConnectorException("Paimon table metadata has no native identity");
            }
            nativeIdentity = identity;
        }
        return nativeIdentity;
    }

    public boolean hasNativeWriteIdentity() {
        return nativeIdentity != null;
    }

    public String getNativeWriteIdentity() {
        String identity = nativeIdentity;
        if (identity == null) {
            throw new StarRocksConnectorException("Paimon table metadata has no native identity");
        }
        return identity;
    }

    @Override
    public boolean supportInsert() {
        // A cheap type gate only. Every write still passes PaimonWriteCapabilities in analysis and sink construction.
        return paimonNativeTable instanceof FileStoreTable;
    }

    @Override
    public boolean supportsUpdate() {
        return paimonNativeTable instanceof FileStoreTable && !paimonNativeTable.primaryKeys().isEmpty();
    }

    @Override
    public Set<TableOperation> getSupportedOperations() {
        return Sets.newHashSet(TableOperation.READ, TableOperation.CREATE, TableOperation.INSERT,
                TableOperation.UPDATE, TableOperation.DELETE, TableOperation.DROP, TableOperation.ALTER);
    }

    @Override
    public synchronized String getUUID() {
        if (Strings.isNullOrEmpty(this.uuid)) {
            String identity = resolveNativeIdentity();
            this.uuid = String.join(".", catalogName, databaseName, tableName, identity.replace(".", "_"));
        }
        return this.uuid;
    }

    @Override
    public String getTableLocation() {
        if (paimonNativeTable instanceof DataTable) {
            return ((DataTable) paimonNativeTable).location().toString();
        } else {
            return paimonNativeTable.name().toString();
        }
    }

    @Override
    public Map<String, String> getProperties() {
        if (properties == null) {
            this.properties = new HashMap<>();
            this.properties.putAll(paimonNativeTable.options());
        }
        return properties;
    }

    public List<String> getPrimaryKeyColumnNames() {
        return paimonNativeTable.primaryKeys();
    }

    @Override
    public List<String> getPartitionColumnNames() {
        return partColumnNames;
    }

    // Paimon partitions are identity partitions: a partition holds one value of every partition column.
    @Override
    public Map<String, Double> getPartitionColumnGranules() {
        Map<String, Double> granules = new HashMap<>();
        for (String name : getPartitionColumnNames()) {
            granules.put(name.toLowerCase(Locale.ROOT), 0.0);
        }
        return granules;
    }

    @Override
    public List<Column> getPartitionColumns() {
        List<Column> partitionColumns = new ArrayList<>();
        if (!partColumnNames.isEmpty()) {
            partitionColumns = partColumnNames.stream().map(this::getColumn)
                    .collect(Collectors.toList());
        }
        return partitionColumns;
    }

    public List<String> getFieldNames() {
        return paimonFieldNames;
    }

    @Override
    public boolean isAnalyzableExternalTable() {
        return true;
    }

    // a data table only: a system table has no data splits to sample
    @Override
    public boolean supportsHistogramStatistics() {
        return paimonNativeTable instanceof FileStoreTable;
    }

    // a scheduled external job runs every non-FULL type as a SAMPLE column statistics job: a Paimon histogram is
    // collected by a manual or query-triggered ANALYZE only
    @Override
    public boolean supportsScheduledHistogramJob() {
        return false;
    }

    // the histogram scans honor the connector_table_analyze_scan_* caps (PaimonScanNode); column statistics
    // collection reads every row (PaimonStatsCollectTraits)
    @Override
    public boolean capsStatisticsScans() {
        return paimonNativeTable instanceof FileStoreTable;
    }

    // The total record count the latest snapshot carries, read from the snapshot file alone. A primary-key table counts
    // its records before they are merged.
    @Override
    public OptionalDouble metadataRowCountForSampling() {
        if (paimonNativeTable instanceof FileStoreTable fileStoreTable) {
            try {
                return OptionalDouble.of(fileStoreTable.latestSnapshot()
                        .map(snapshot -> Math.max(0, (double) snapshot.totalRecordCount())).orElse(0.0));
            } catch (RuntimeException e) {
                LOG.warn("Failed to read the row count of Paimon table {}.{}", databaseName, tableName, e);
            }
        }
        return OptionalDouble.of(0);
    }

    @Override
    public boolean isUnPartitioned() {
        return partColumnNames.isEmpty();
    }

    @Override
    public boolean isSupported() {
        return true;
    }

    // its statistics source reports the conjuncts it counted with
    @Override
    public boolean reportsCountedConjuncts() {
        return true;
    }

    @Override
    public Collection<String> partitionNullValues() {
        return PaimonMetadata.PARTITION_NULL_VALUES;
    }

    // the preimages Paimon partition pruning prunes with
    @Override
    public ScanStatisticsPreimages statisticsPreimages() {
        org.apache.paimon.table.Table nativeTable = getNativeTable();
        if (nativeTable == null) {
            return null;
        }
        return ScanStatisticsPreimages.of(conjuncts -> PaimonPartitionPredicates.preimages(nativeTable, conjuncts),
                conjuncts -> PaimonPartitionPredicates.jointPreimages(nativeTable, conjuncts));
    }

    @Override
    public TTableDescriptor toThrift(List<DescriptorTable.ReferencedPartitionInfo> partitions) {
        TPaimonTable tPaimonTable = new TPaimonTable();
        String encodedTable = PaimonScanNode.encodeObjectToString(paimonNativeTable);
        tPaimonTable.setPaimon_native_table(encodedTable);
        tPaimonTable.setTime_zone(TimeUtils.getSessionTimeZone());

        tPaimonTable.setPaimon_schema(PaimonUtils.getTPaimonSchema(this.paimonNativeTable.rowType()));

        if (paimonNativeTable instanceof FileStoreTable fileStoreTable) {
            tPaimonTable.setPaimon_table_path(fileStoreTable.location().toString());
            try {
                tPaimonTable.setPaimon_table_schema_json(JsonSerdeUtil.toJson(fileStoreTable.schema()));
            } catch (RuntimeException e) {
                LOG.warn("Failed to serialize Paimon table schema for {}", tableName, e);
            }
        }

        TTableDescriptor tTableDescriptor = new TTableDescriptor(id, TTableType.PAIMON_TABLE,
                fullSchema.size(), 0, tableName, databaseName);
        tTableDescriptor.setPaimonTable(tPaimonTable);
        return tTableDescriptor;
    }

    @Override
    public String getTableIdentifier() {
        String uuid = getUUID();
        return Joiner.on(":").join(name, uuid == null ? "" : uuid);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        PaimonTable that = (PaimonTable) o;
        return catalogName.equals(that.catalogName) &&
                databaseName.equals(that.databaseName) &&
                tableName.equals(that.tableName) &&
                Objects.equals(getTableIdentifier(), that.getTableIdentifier());
    }

    @Override
    public boolean isTemporal() {
        return true;
    }

    @Override
    public int hashCode() {
        return Objects.hash(catalogName, databaseName, tableName, getTableIdentifier());
    }

    @Override
    public Set<TableWriteTrait> getWriteTraits() {
        return WRITE_TRAITS;
    }
}
