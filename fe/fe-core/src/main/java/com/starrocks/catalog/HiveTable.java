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

// This file is based on code available under the Apache license here:
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/catalog/HiveTable.java

// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package com.starrocks.catalog;

import com.google.common.base.Joiner;
import com.google.common.base.Objects;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.google.gson.annotations.SerializedName;
import com.starrocks.common.Config;
import com.starrocks.common.util.TimeUtils;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.connector.PartitionUtil;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.connector.hive.HiveStorageFormat;
import com.starrocks.connector.hive.HiveUtils;
import com.starrocks.connector.hive.Partition;
import com.starrocks.persist.ModifyTableColumnOperationLog;
import com.starrocks.persist.image.ProtoLists;
import com.starrocks.persist.image.ProtoMaps;
import com.starrocks.persist.proto.HiveTablePB;
import com.starrocks.persist.proto.TablePB;
import com.starrocks.planner.DescriptorTable.ReferencedPartitionInfo;
import com.starrocks.planner.expression.ExprToThrift;
import com.starrocks.server.CatalogMgr;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.ast.expression.LiteralExpr;
import com.starrocks.thrift.TColumn;
import com.starrocks.thrift.TExpr;
import com.starrocks.thrift.THdfsPartition;
import com.starrocks.thrift.THdfsPartitionLocation;
import com.starrocks.thrift.THdfsTable;
import com.starrocks.thrift.TTableDescriptor;
import com.starrocks.thrift.TTableType;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static com.starrocks.server.CatalogMgr.ResourceMappingCatalog.getResourceMappingCatalogName;
import static com.starrocks.server.CatalogMgr.ResourceMappingCatalog.isResourceMappingCatalog;

public class HiveTable extends Table {
    public static final Set<TableWriteTrait> WRITE_TRAITS = Collections.unmodifiableSet(EnumSet.of(
            TableWriteTrait.DATA_FILE_SINK, TableWriteTrait.PIPELINE_SINK, TableWriteTrait.TABLE_SINK_FRAGMENT,
            TableWriteTrait.HIVE_STYLE_STATIC_PARTITION, TableWriteTrait.EXTERNAL_WRITE_TARGET,
            TableWriteTrait.CONNECTOR_SINK_OVERWRITE, TableWriteTrait.INTERNAL_CATALOG_UNSUPPORTED,
            TableWriteTrait.NO_LOAD_TRANSACTION, TableWriteTrait.CHECKED_ASSIGNMENT));

    public enum HiveTableType {
        VIRTUAL_VIEW,
        EXTERNAL_TABLE,
        MANAGED_TABLE,
        MATERIALIZED_VIEW,
        UNKNOWN;

        public static HiveTableType fromString(String hiveTableType) {
            for (HiveTableType type : HiveTableType.values()) {
                if (type.name().equalsIgnoreCase(hiveTableType)) {
                    return type;
                }
            }
            return UNKNOWN;
        }
    }

    private static final Logger LOG = LogManager.getLogger(HiveTable.class);

    private static final String JSON_KEY_HIVE_DB = "hiveDb";
    private static final String JSON_KEY_HIVE_TABLE = "hiveTable";
    private static final String JSON_KEY_RESOURCE_NAME = "resourceName";
    private static final String JSON_KEY_HDFS_PATH = "hdfsPath";
    private static final String JSON_KEY_PART_COLUMN_NAMES = "partColumnNames";
    private static final String JSON_KEY_DATA_COLUMN_NAMES = "dataColumnNames";
    private static final String JSON_KEY_HIVE_PROPERTIES = "hiveProperties";

    public static final String HIVE_METASTORE_URIS = "hive.metastore.uris";

    public static final String HIVE_TABLE_SERDE_LIB = "hive.table.serde.lib";

    public static final String HIVE_TABLE_INPUT_FORMAT = "hive.table.input.format";

    public static final String HIVE_TABLE_COLUMN_NAMES = "hive.table.column.names";

    public static final String HIVE_TABLE_COLUMN_TYPES = "hive.table.column.types";

    private String catalogName;
    @SerializedName(value = "dn")
    private String hiveDbName;
    @SerializedName(value = "tn")
    private String hiveTableName;
    @SerializedName(value = "rn")
    private String resourceName;
    @SerializedName(value = "tl")
    private String tableLocation;
    @SerializedName(value = "pcn")
    private List<String> partColumnNames = Lists.newArrayList();
    // dataColumnNames stores all the non-partition columns of the hive table,
    // consistent with the order defined in the hive table
    @SerializedName(value = "dcn")
    private List<String> dataColumnNames = Lists.newArrayList();
    @SerializedName(value = "prop")
    private Map<String, String> hiveProperties = Maps.newHashMap();
    @SerializedName(value = "sp")
    private Map<String, String> serdeProperties = Maps.newHashMap();
    @SerializedName(value = "asj") private String avroSchemaJson;

    private HiveTableType hiveTableType = HiveTableType.MANAGED_TABLE;

    private HiveStorageFormat storageFormat;

    public HiveTable() {
        super(TableType.HIVE);
    }

    @Override
    protected void fillProtoVariant(TablePB.Builder builder) {
        HiveTablePB.Builder hive = HiveTablePB.newBuilder();
        if (hiveDbName != null) {
            hive.setHiveDbName(hiveDbName);
        }
        if (hiveTableName != null) {
            hive.setHiveTableName(hiveTableName);
        }
        if (resourceName != null) {
            hive.setResourceName(resourceName);
        }
        if (tableLocation != null) {
            hive.setTableLocation(tableLocation);
        }
        if (partColumnNames != null) {
            hive.addAllPartColumnNames(ProtoLists.nonNullValues(partColumnNames));
        }
        if (dataColumnNames != null) {
            hive.addAllDataColumnNames(ProtoLists.nonNullValues(dataColumnNames));
        }
        if (hiveProperties != null) {
            hive.putAllHiveProperties(ProtoMaps.withoutNullValues(hiveProperties));
        }
        if (serdeProperties != null) {
            hive.putAllSerdeProperties(ProtoMaps.withoutNullValues(serdeProperties));
        }
        if (avroSchemaJson != null) {
            hive.setAvroSchemaJson(avroSchemaJson);
        }
        builder.setHive(hive);
    }

    void fillFromVariantProto(HiveTablePB pb) {
        if (pb.hasHiveDbName()) {
            hiveDbName = pb.getHiveDbName();
        }
        if (pb.hasHiveTableName()) {
            hiveTableName = pb.getHiveTableName();
        }
        if (pb.hasResourceName()) {
            resourceName = pb.getResourceName();
        }
        if (pb.hasTableLocation()) {
            tableLocation = pb.getTableLocation();
        }
        partColumnNames = Lists.newArrayList(pb.getPartColumnNamesList());
        dataColumnNames = Lists.newArrayList(pb.getDataColumnNamesList());
        hiveProperties = Maps.newHashMap(pb.getHivePropertiesMap());
        serdeProperties = Maps.newHashMap(pb.getSerdePropertiesMap());
        if (pb.hasAvroSchemaJson()) {
            avroSchemaJson = pb.getAvroSchemaJson();
        }
    }

    public HiveTable(long id, String name, List<Column> fullSchema, String resourceName, String catalog,
                     String hiveDbName, String hiveTableName, String tableLocation, String comment, long createTime,
                     List<String> partColumnNames, List<String> dataColumnNames, Map<String, String> properties,
                     Map<String, String> serdeProperties, HiveStorageFormat storageFormat, HiveTableType hiveTableType) {
        super(id, name, TableType.HIVE, fullSchema);
        this.resourceName = resourceName;
        this.catalogName = catalog;
        this.hiveDbName = hiveDbName;
        this.hiveTableName = hiveTableName;
        this.tableLocation = tableLocation;
        this.comment = comment;
        this.createTime = createTime;
        this.partColumnNames = partColumnNames;
        this.dataColumnNames = dataColumnNames;
        this.hiveProperties = properties;
        this.serdeProperties = serdeProperties;
        this.storageFormat = storageFormat;
        this.hiveTableType = hiveTableType;
    }

    public String getHiveDbTable() {
        return String.format("%s.%s", hiveDbName, hiveTableName);
    }

    @Override
    public String getResourceName() {
        return resourceName;
    }

    @Override
    public String getCatalogName() {
        return catalogName == null ? getResourceMappingCatalogName(resourceName, "hive") : catalogName;
    }

    @Override
    public String getCatalogDBName() {
        return hiveDbName;
    }

    @Override
    public String getCatalogTableName() {
        return hiveTableName;
    }

    public HiveStorageFormat getStorageFormat() {
        return storageFormat;
    }

    @Override
    public String getUUID() {
        if (CatalogMgr.isExternalCatalog(catalogName)) {
            return String.join(".", catalogName, hiveDbName, hiveTableName, Long.toString(createTime));
        } else {
            return Long.toString(id);
        }
    }

    @Override
    public List<Column> getPartitionColumns() {
        return partColumnNames.stream()
                .map(name -> nameToColumn.get(name))
                .collect(Collectors.toList());
    }

    // Hive partitions are identity partitions: a partition holds one value of every partition column.
    @Override
    public Map<String, Double> getPartitionColumnGranules() {
        Map<String, Double> granules = new HashMap<>();
        for (String name : getPartitionColumnNames()) {
            granules.put(name.toLowerCase(Locale.ROOT), 0.0);
        }
        return granules;
    }

    @Override
    public List<String> getPartitionColumnNames() {
        return partColumnNames;
    }

    @Override
    public List<String> getDataColumnNames() {
        return dataColumnNames;
    }

    @Override
    public boolean isUnPartitioned() {
        return partColumnNames.size() == 0;
    }

    @Override
    public boolean isHMSExternalTable() {
        return hiveTableType.equals(HiveTableType.EXTERNAL_TABLE);
    }

    @Override
    public String getTableLocation() {
        return this.tableLocation;
    }

    @Override
    public String getTableIdentifier() {
        return Joiner.on(":").join(name, createTime);
    }

    public HiveTableType getHiveTableType() {
        return hiveTableType;
    }

    @Override
    public Map<String, String> getProperties() {
        // The user may alter the resource properties, so the metastore URIs are read fresh from the resource.
        // They are merged into a copy rather than into hiveProperties: a resource-mapping table is planned
        // without the meta lock (see isMetaLockTarget), so this getter must not write to the shared object.
        Map<String, String> properties = hiveProperties == null ? new HashMap<>() : new HashMap<>(hiveProperties);
        Resource resource = GlobalStateMgr.getCurrentState().getResourceMgr().getResource(resourceName);
        if (resource != null) {
            HiveResource hiveResource = (HiveResource) resource;
            properties.put(HIVE_METASTORE_URIS, hiveResource.getHiveMetastoreURIs());
        }
        return properties;
    }

    public Map<String, String> getSerdeProperties() {
        return serdeProperties;
    }

    public String getAvroSchemaJson() {
        return avroSchemaJson;
    }

    public void setAvroSchemaJson(String avroSchemaJson) {
        this.avroSchemaJson = avroSchemaJson;
    }

    public boolean hasBooleanTypePartitionColumn() {
        return getPartitionColumns().stream().anyMatch(column -> column.getType().isBoolean());
    }

    public void modifyTableSchema(String dbName, String tableName, HiveTable updatedTable) {
        ImmutableList.Builder<Column> fullSchemaTempBuilder = ImmutableList.builder();
        ImmutableList.Builder<String> dataColumnNamesTempBuilder = ImmutableList.builder();

        updatedTable.nameToColumn.forEach((colName, column) -> {
            Column baseColumn = nameToColumn.get(colName);
            if (baseColumn != null) {
                column.setComment(baseColumn.getComment());
            }
        });

        fullSchemaTempBuilder.addAll(updatedTable.fullSchema);
        dataColumnNamesTempBuilder.addAll(updatedTable.dataColumnNames);

        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbName);
        if (db == null) {
            throw new StarRocksConnectorException("Not found database " + dbName);
        }
        ImmutableList<Column> fullSchemaTemp = fullSchemaTempBuilder.build();
        ImmutableList<String> dataColumnNamesTemp = dataColumnNamesTempBuilder.build();
        Locker locker = new Locker();
        locker.lockDatabase(db.getId(), LockType.WRITE);
        try {
            if (GlobalStateMgr.getCurrentState().isLeader()) {
                ModifyTableColumnOperationLog log =
                        new ModifyTableColumnOperationLog(dbName, tableName, new ArrayList<>(fullSchemaTemp));
                GlobalStateMgr.getCurrentState().getEditLog().logModifyTableColumn(log, wal -> {
                    modifyTableSchemaInternal(fullSchemaTemp, dataColumnNamesTemp);
                });
            } else {
                modifyTableSchemaInternal(fullSchemaTemp, dataColumnNamesTemp);
            }
        } finally {
            locker.unLockDatabase(db.getId(), LockType.WRITE);
        }
    }

    /**
     * Replays {@link #modifyTableSchema}. The edit log only carries the new full schema, so the data columns are
     * derived from it the way the leader got them: every column that is not a partition column, in order.
     */
    public void replayModifyTableSchema(List<Column> newFullSchema) {
        Set<String> partitionColumnNames = Sets.newHashSet(partColumnNames);
        modifyTableSchemaInternal(ImmutableList.copyOf(newFullSchema), newFullSchema.stream()
                .map(Column::getName)
                .filter(name -> !partitionColumnNames.contains(name))
                .collect(ImmutableList.toImmutableList()));
    }

    /**
     * Swaps in new collections instead of refilling the current ones. A resource-mapping table is planned
     * without the meta lock (see {@link #isMetaLockTarget}), so a query may still be iterating the old schema;
     * it keeps seeing that one whole, where clearing it in place would show it an empty or half-filled list.
     * The three fields are still replaced one by one, so the swap excludes {@link #copyForQuery}: a copy holds
     * either the old schema or the new one, never a mix.
     */
    protected synchronized void modifyTableSchemaInternal(ImmutableList<Column> newFullSchema,
                                                        ImmutableList<String> newDataColumnNames) {
        this.fullSchema = new ArrayList<>(newFullSchema);
        updateSchemaIndex();
        this.dataColumnNames = new ArrayList<>(newDataColumnNames);
    }

    @Override
    public TTableDescriptor toThrift(List<ReferencedPartitionInfo> partitions) {
        Preconditions.checkNotNull(partitions);

        THdfsTable tHdfsTable = new THdfsTable();
        tHdfsTable.setHdfs_base_dir(tableLocation);

        // columns and partition columns
        Set<String> partitionColumnNames = Sets.newHashSet();
        List<TColumn> tPartitionColumns = Lists.newArrayList();
        List<Column> partitionColumns = getPartitionColumns();
        List<TColumn> tColumns = Lists.newArrayList();

        for (Column column : partitionColumns) {
            tPartitionColumns.add(column.toThrift());
            partitionColumnNames.add(column.getName());
        }
        for (Column column : getBaseSchema()) {
            if (partitionColumnNames.contains(column.getName())) {
                continue;
            }
            tColumns.add(column.toThrift());
        }
        tHdfsTable.setColumns(tColumns);
        if (!tPartitionColumns.isEmpty()) {
            tHdfsTable.setPartition_columns(tPartitionColumns);
        }

        // partitions
        List<String> partitionNames = Lists.newArrayList();
        for (ReferencedPartitionInfo partition : partitions) {
            partitionNames.add(PartitionUtil.toHivePartitionName(getPartitionColumnNames(), partition.getKey()));
        }
        List<Partition> hivePartitions;
        try {
            hivePartitions = GlobalStateMgr.getCurrentState().getMetadataMgr()
                    .getPartitions(this.getCatalogName(), this, partitionNames)
                    .stream()
                    .map(partitionInfo -> {
                        Preconditions.checkState(partitionInfo instanceof Partition,
                                "partition info for hive table %s is not a hive partition: %s",
                                name, partitionInfo.getClass());
                        return (Partition) partitionInfo;
                    })
                    .collect(Collectors.toList());
        } catch (StarRocksConnectorException e) {
            // Rethrown: a null descriptor surfaced as an NPE inside thrift serialization, hiding the cause.
            LOG.warn("table {} gets partition info failed.", name, e);
            throw e;
        }

        for (int i = 0; i < hivePartitions.size(); i++) {
            ReferencedPartitionInfo info = partitions.get(i);
            PartitionKey key = info.getKey();
            long partitionId = info.getId();

            THdfsPartition tPartition = new THdfsPartition();
            tPartition.setFile_format(hivePartitions.get(i).getFileFormat().toThrift());

            List<LiteralExpr> keys = key.getKeys();
            Preconditions.checkState(keys.size() == partitionColumns.size(),
                    "Partition key size does not match partition columns size");
            List<TExpr> partitionKeyExprs = Lists.newArrayListWithCapacity(keys.size());
            for (int j = 0; j < keys.size(); j++) {
                LiteralExpr literal = HiveUtils.normalizeKey(keys.get(j), partitionColumns.get(j).getType());
                partitionKeyExprs.add(ExprToThrift.treeToThrift(literal));
            }
            tPartition.setPartition_key_exprs(partitionKeyExprs);

            THdfsPartitionLocation tPartitionLocation = new THdfsPartitionLocation();
            tPartitionLocation.setPrefix_index(-1);
            tPartitionLocation.setSuffix(hivePartitions.get(i).getFullPath());
            tPartition.setLocation(tPartitionLocation);
            tHdfsTable.putToPartitions(partitionId, tPartition);
        }

        tHdfsTable.setSerde_lib(hiveProperties.get(HIVE_TABLE_SERDE_LIB));
        tHdfsTable.setInput_format(hiveProperties.get(HIVE_TABLE_INPUT_FORMAT));
        tHdfsTable.setHive_column_names(hiveProperties.get(HIVE_TABLE_COLUMN_NAMES));
        tHdfsTable.setHive_column_types(hiveProperties.get(HIVE_TABLE_COLUMN_TYPES));
        tHdfsTable.setSerde_properties(serdeProperties);
        if (avroSchemaJson != null) {
            tHdfsTable.setAvro_schema_json(avroSchemaJson);
        }
        tHdfsTable.setTime_zone(TimeUtils.getSessionTimeZone());

        TTableDescriptor tTableDescriptor = new TTableDescriptor(id, TTableType.HDFS_TABLE, fullSchema.size(),
                0, hiveTableName, hiveDbName);
        tTableDescriptor.setHdfsTable(tHdfsTable);
        return tTableDescriptor;
    }

    @Override
    public void onReload() {
        if (Config.enable_hms_events_incremental_sync && isResourceMappingCatalog(getCatalogName())) {
            GlobalStateMgr.getCurrentState().getMetastoreEventsProcessor().registerTableFromResource(
                    String.join(".", getCatalogName(), hiveDbName, hiveTableName));
        }
    }

    @Override
    public void onDrop(Database db, boolean force, boolean replay) {
        super.onDrop(db, force, replay);
        if (Config.enable_hms_events_incremental_sync && isResourceMappingCatalog(getCatalogName())) {
            GlobalStateMgr.getCurrentState().getMetastoreEventsProcessor().unRegisterTableFromResource(
                    String.join(".", getCatalogName(), hiveDbName, hiveTableName));
        }

        if (isResourceMappingCatalog(getCatalogName())) {
            GlobalStateMgr.getCurrentState().getMetadataMgr().dropTable(getCatalogName(), db.getFullName(), name);
        }
    }

    /**
     * Not a lock target, even when it lives in an internal database (ENGINE=HIVE from a resource). The data is
     * in the metastore, and the definition held here is never written in place once published: ALTER TABLE
     * rejects the table, and a schema refresh swaps in new collections ({@link #modifyTableSchemaInternal}).
     * A query plans on a private copy taken in one step ({@link #forQueryPlanning}), so it sees one schema from
     * analysis to the scan descriptor, and planning -- which reaches the metastore for statistics and
     * partitions -- runs without the lock, as it does for a catalog table.
     */
    @Override
    public boolean isMetaLockTarget() {
        return false;
    }

    /**
     * A private copy of a table published in an internal database (ENGINE=HIVE from a resource), for one query
     * to plan and run on. The published object is shared by every query and read without the meta lock, and a
     * schema refresh replaces its fullSchema, column index and data column names one after the other. A query
     * reading them from the published object could see the old full schema and the new base schema: the
     * analyzer only exposes the columns found in both, so {@code SELECT *} silently lost a column whose type
     * changed. The copy is taken under the same monitor as the swap, and the collections it shares are never
     * written in place, so it is one generation of the schema. The related MVs and constraints are shared, since
     * the planner only reads them.
     */
    public synchronized HiveTable copyForQuery() {
        HiveTable table = new HiveTable(id, name, fullSchema, resourceName, catalogName, hiveDbName, hiveTableName,
                tableLocation, comment, createTime, partColumnNames, dataColumnNames, hiveProperties,
                serdeProperties, storageFormat, hiveTableType);
        table.avroSchemaJson = avroSchemaJson;
        table.relatedMaterializedViews = relatedMaterializedViews;
        table.setUniqueConstraints(getUniqueConstraints());
        table.setForeignKeyConstraints(getForeignKeyConstraints());
        return table;
    }

    /**
     * A resource-mapping table is one object shared by every query, and it is planned without the meta lock
     * ({@link #isMetaLockTarget}), so a query plans on a private copy ({@link #copyForQuery}). A catalog table is
     * resolved per query already.
     */
    @Override
    public Table forQueryPlanning() {
        return isResourceMappingCatalog(getCatalogName()) ? copyForQuery() : this;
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
    public boolean isAnalyzableExternalTable() {
        return true;
    }

    @Override
    public boolean recordsPartitionPreimagePieces() {
        return true;
    }

    @Override
    public boolean hasMetastoreColumnStatistics() {
        return true;
    }

    @Override
    public boolean supportsHistogramStatistics() {
        return true;
    }

    // its statistics scans honor the connector_table_analyze_scan_* caps
    @Override
    public boolean capsStatisticsScans() {
        return true;
    }

    // every partition carries the value of a partition column as it is
    @Override
    public boolean isIdentityPartitionColumn(String columnName) {
        return getPartitionColumnNames().contains(columnName);
    }

    @Override
    public String toString() {
        final StringBuilder sb = new StringBuilder("HiveTable{");
        sb.append("catalogName='").append(catalogName).append('\'');
        sb.append(", hiveDbName='").append(hiveDbName).append('\'');
        sb.append(", hiveTableName='").append(hiveTableName).append('\'');
        sb.append(", resourceName='").append(resourceName).append('\'');
        sb.append(", id=").append(id);
        sb.append(", name='").append(name).append('\'');
        sb.append(", type=").append(type);
        sb.append(", createTime=").append(createTime);
        sb.append('}');
        return sb.toString();
    }

    @Override
    public boolean supportInsert() {
        return true;
    }

    @Override
    public int hashCode() {
        return Objects.hashCode(getCatalogName(), hiveDbName, getTableIdentifier());
    }

    @Override
    public boolean equals(Object other) {
        if (!(other instanceof HiveTable)) {
            return false;
        }

        HiveTable otherTable = (HiveTable) other;
        String catalogName = getCatalogName();
        String tableIdentifier = getTableIdentifier();
        return Objects.equal(catalogName, otherTable.getCatalogName()) &&
                Objects.equal(hiveDbName, otherTable.hiveDbName) &&
                Objects.equal(tableIdentifier, otherTable.getTableIdentifier());
    }

    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {
        private long id;
        private String tableName;
        private String catalogName;
        private String hiveDbName;
        private String hiveTableName;
        private String resourceName;
        private String tableLocation;
        private String comment;
        private long createTime;
        private List<Column> fullSchema;
        private List<String> partitionColNames = Lists.newArrayList();
        private List<String> dataColNames = Lists.newArrayList();
        private Map<String, String> properties = Maps.newHashMap();
        private Map<String, String> serdeProperties = Maps.newHashMap();
        private HiveStorageFormat storageFormat;
        private HiveTableType hiveTableType = HiveTableType.MANAGED_TABLE;

        public Builder() {
        }

        public Builder setId(long id) {
            this.id = id;
            return this;
        }

        public Builder setTableName(String tableName) {
            this.tableName = tableName;
            return this;
        }

        public Builder setCatalogName(String catalogName) {
            this.catalogName = catalogName;
            return this;
        }

        public Builder setHiveDbName(String hiveDbName) {
            this.hiveDbName = hiveDbName;
            return this;
        }

        public Builder setHiveTableName(String hiveTableName) {
            this.hiveTableName = hiveTableName;
            return this;
        }

        public Builder setResourceName(String resourceName) {
            this.resourceName = resourceName;
            return this;
        }

        public Builder setTableLocation(String tableLocation) {
            this.tableLocation = tableLocation;
            return this;
        }

        public Builder setComment(String comment) {
            this.comment = comment;
            return this;
        }

        public Builder setCreateTime(long createTime) {
            this.createTime = createTime;
            return this;
        }

        public Builder setFullSchema(List<Column> fullSchema) {
            this.fullSchema = fullSchema;
            return this;
        }

        public Builder setDataColumnNames(List<String> dataColumnNames) {
            this.dataColNames = dataColumnNames;
            return this;
        }

        public Builder setPartitionColumnNames(List<String> partitionColumnNames) {
            this.partitionColNames = partitionColumnNames;
            return this;
        }

        public Builder setProperties(Map<String, String> properties) {
            this.properties = properties;
            return this;
        }

        public Builder setSerdeProperties(Map<String, String> serdeProperties) {
            this.serdeProperties = serdeProperties;
            return this;
        }

        public Builder setStorageFormat(HiveStorageFormat storageFormat) {
            this.storageFormat = storageFormat;
            return this;
        }

        public Builder setHiveTableType(HiveTableType hiveTableType) {
            this.hiveTableType = hiveTableType;
            return this;
        }

        public HiveTable build() {
            return new HiveTable(id, tableName, fullSchema, resourceName, catalogName, hiveDbName, hiveTableName,
                    tableLocation, comment, createTime, partitionColNames, dataColNames, properties, serdeProperties,
                    storageFormat, hiveTableType);
        }
    }

    @Override
    public Set<TableOperation> getSupportedOperations() {
        return Sets.newHashSet(TableOperation.READ, TableOperation.CREATE, TableOperation.INSERT, TableOperation.DROP,
                TableOperation.ALTER, TableOperation.CREATE_TABLE_LIKE);
    }

    @Override
    public Set<TableWriteTrait> getWriteTraits() {
        return WRITE_TRAITS;
    }
}
