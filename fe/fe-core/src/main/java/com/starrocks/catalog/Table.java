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
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/catalog/Table.java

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

import com.google.common.base.Function;
import com.google.common.base.Strings;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.google.gson.annotations.SerializedName;
import com.starrocks.alter.AlterMVJobExecutor;
import com.starrocks.catalog.constraint.ForeignKeyConstraint;
import com.starrocks.catalog.constraint.UniqueConstraint;
import com.starrocks.catalog.system.SystemTable;
import com.starrocks.common.DdlException;
import com.starrocks.common.MaterializedViewExceptions;
import com.starrocks.common.io.Writable;
import com.starrocks.connector.hive.HiveMetaClient;
import com.starrocks.lake.LakeMaterializedView;
import com.starrocks.lake.LakeTable;
import com.starrocks.memory.estimate.IgnoreMemoryTrack;
import com.starrocks.persist.gson.GsonPostProcessable;
import com.starrocks.persist.image.ProtoEnums;
import com.starrocks.persist.image.ProtoKinds;
import com.starrocks.persist.proto.ColumnPB;
import com.starrocks.persist.proto.MvIdPB;
import com.starrocks.persist.proto.TableCorePB;
import com.starrocks.persist.proto.TablePB;
import com.starrocks.planner.DescriptorTable.ReferencedPartitionInfo;
import com.starrocks.server.CatalogMgr;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.optimizer.statistics.scan.ScanStatisticsPreimages;
import com.starrocks.thrift.TTableDescriptor;
import org.apache.commons.lang.NotImplementedException;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Collectors;

/**
 * Internal representation of table-related metadata. A table contains several partitions.
 */
public class Table extends MetaObject implements Writable, GsonPostProcessable, BasicTable {
    private static final Logger LOG = LogManager.getLogger(Table.class);

    // 1. Native table:
    //   1.1 Local: OLAP, MATERIALIZED_VIEW
    //   1.2 Cloud native: LAKE, LAKE_MATERIALIZED_VIEW
    // 2. System table: SCHEMA
    // 3. View: INLINE_VIEW, VIEW
    // 4. External table: MYSQL, OLAP_EXTERNAL, BROKER, ELASTICSEARCH, HIVE, ICEBERG, HUDI, ODBC, JDBC, BENCHMARK
    public enum TableType {
        @SerializedName("MYSQL")
        MYSQL,
        @SerializedName("OLAP")
        OLAP,
        @SerializedName("OLAP_EXTERNAL")
        OLAP_EXTERNAL,
        @SerializedName("SCHEMA")
        SCHEMA,
        @SerializedName("INLINE_VIEW")
        INLINE_VIEW,
        @SerializedName("VIEW")
        VIEW,
        @SerializedName("BROKER")
        BROKER,
        @SerializedName("ELASTICSEARCH")
        ELASTICSEARCH,
        @SerializedName("HIVE")
        HIVE,
        @SerializedName("ICEBERG")
        ICEBERG,
        @SerializedName("HUDI")
        HUDI,
        @SerializedName("JDBC")
        JDBC,
        @SerializedName("MATERIALIZED_VIEW")
        MATERIALIZED_VIEW,
        @SerializedName("LAKE") // for backward and rollback compatibility
        CLOUD_NATIVE,
        @SerializedName("DELTALAKE")
        DELTALAKE,
        @SerializedName("FILE")
        FILE,
        @SerializedName("LAKE_MATERIALIZED_VIEW") // for backward and rollback compatibility
        CLOUD_NATIVE_MATERIALIZED_VIEW,
        @SerializedName("TABLE_FUNCTION")
        TABLE_FUNCTION,
        @SerializedName("PAIMON")
        PAIMON,
        @SerializedName("ODPS")
        ODPS,
        @SerializedName("BLACKHOLE")
        BLACKHOLE,
        @SerializedName("METADATA")
        METADATA,
        @SerializedName("KUDU")
        KUDU,
        @SerializedName("BENCHMARK")
        BENCHMARK,
        @SerializedName("HIVE_VIEW")
        HIVE_VIEW,
        @SerializedName("ICEBERG_VIEW")
        ICEBERG_VIEW,
        @SerializedName("PAIMON_VIEW")
        PAIMON_VIEW,
        @SerializedName("LANCE")
        LANCE,
        @SerializedName("FLUSS")
        FLUSS;

        public static String serialize(TableType type) {
            if (type == CLOUD_NATIVE) {
                return "LAKE"; // for rollback compatibility
            }
            if (type == CLOUD_NATIVE_MATERIALIZED_VIEW) {
                return "LAKE_MATERIALIZED_VIEW"; // for rollback compatibility
            }
            return type.name();
        }

        public static TableType deserialize(String serializedName) {
            if ("LAKE".equals(serializedName)) {
                return CLOUD_NATIVE; // for backward compatibility
            }
            if ("LAKE_MATERIALIZED_VIEW".equals(serializedName)) {
                return CLOUD_NATIVE_MATERIALIZED_VIEW; // for backward compatibility
            }
            return TableType.valueOf(serializedName);
        }
    }

    @SerializedName(value = "id")
    protected long id;
    @SerializedName(value = "name")
    protected String name;
    @SerializedName(value = "type")
    protected TableType type;
    @SerializedName(value = "createTime")
    protected long createTime;

    /**
     * For OlapTable:
     * The fullSchema of OlapTable includes the base columns and the SHADOW_NAME_PREFIX columns.
     * The properties of base columns in fullSchema are same as properties in baseIndex.
     * For example:
     * Table (c1 int, c2 int, c3 int)
     * Schema change (c3 to bigint)
     * When OlapTable is changing schema, the fullSchema is (c1 int, c2 int, c3 int, SHADOW_NAME_PREFIX_c3 bigint)
     * The fullSchema of OlapTable is mainly used by Scanner of Load job.
     * NOTICE: The columns of baseIndex is placed before the SHADOW_NAME_PREFIX columns
     * <p>
     * If you want to get all visible columns, you should call getBaseSchema() method, which is override in
     * subclasses.
     * If you want to get the mv columns, you should call getIndexToSchema in Subclass OlapTable.
     * <p>
     * If we are simultaneously executing multiple light schema change tasks, there may be occasional concurrent
     * read-write operations between these tasks with a relatively low probability.
     * Therefore, we choose to use a CopyOnWriteArrayList.
     */
    @SerializedName(value = "fullSchema")
    protected List<Column> fullSchema = new CopyOnWriteArrayList<>();

    /**
     * nameToColumn and idToColumn are both indexes of fullSchema.
     * nameToColumn is the index of column name, idToColumn is the index of column id,
     * column names can change, but the column ID of a specific column will never change.
     * Use case-insensitive tree map, because the column name is case-insensitive in the system.
     */
    @IgnoreMemoryTrack
    protected Map<String, Column> nameToColumn;
    protected Map<ColumnId, Column> idToColumn;

    // table(view)'s comment
    @SerializedName(value = "comment")
    protected String comment = "";

    // not serialized field
    // record all materialized views based on this Table
    @SerializedName(value = "mvs")
    protected Set<MvId> relatedMaterializedViews;

    // unique constraints for mv rewrite
    // a table may have multi unique constraints
    protected List<UniqueConstraint> uniqueConstraints;

    // foreign key constraint for mv rewrite
    protected List<ForeignKeyConstraint> foreignKeyConstraints;

    public Table(TableType type) {
        this.type = type;
        this.fullSchema = Lists.newArrayList();
        updateSchemaIndex();
        this.relatedMaterializedViews = Sets.newConcurrentHashSet();
    }

    public Table(long id, String tableName, TableType type, List<Column> fullSchema) {
        this.id = id;
        this.name = tableName;
        this.type = type;
        // must copy the list, it should not be the same object as in indexIdToSchema
        if (fullSchema != null) {
            this.fullSchema = Lists.newArrayList(fullSchema);
        }
        updateSchemaIndex();
        this.createTime = Instant.now().getEpochSecond();
        this.relatedMaterializedViews = Sets.newConcurrentHashSet();
    }

    /**
     * Image v3 form: the Table fields go into the core message and the concrete class fills its variant. The kind
     * mirrors the TableType, which only restates the concrete class, so {@code type} is not written separately;
     * only the classes GSON can persist are accepted.
     */
    public TablePB toProto() throws IOException {
        TablePB.Builder builder = TablePB.newBuilder()
                .setKind(ProtoEnums.toProto(type, TablePB.Kind.class))
                .setCore(toTableCoreProto());
        fillProtoVariant(builder);
        return builder.build();
    }

    /** Sets the variant message of the concrete class. Only the persistable subclasses override it. */
    protected void fillProtoVariant(TablePB.Builder builder) throws IOException {
        throw new IllegalStateException("table class " + getClass().getName() + " cannot be persisted");
    }

    /**
     * Whether the full schema is written. The OlapTable family rebuilds it from the index metas on load, exactly
     * as the GSON load does, so it does not persist the copy.
     */
    protected boolean persistsFullSchema() {
        return true;
    }

    public static Table fromProto(TablePB pb) throws IOException {
        ProtoKinds.checkKnown(pb.getKind(), pb.getKindValue());
        Table table;
        switch (pb.getKind()) {
            case OLAP: {
                OlapTable olapTable = new OlapTable();
                olapTable.fillFromVariantProto(pb.getOlap());
                table = olapTable;
                break;
            }
            case CLOUD_NATIVE: {
                LakeTable lakeTable = new LakeTable();
                lakeTable.fillFromVariantProto(pb.getLake());
                table = lakeTable;
                break;
            }
            case MATERIALIZED_VIEW: {
                MaterializedView materializedView = new MaterializedView();
                materializedView.fillFromVariantProto(pb.getMaterializedView());
                table = materializedView;
                break;
            }
            case CLOUD_NATIVE_MATERIALIZED_VIEW: {
                LakeMaterializedView materializedView = new LakeMaterializedView();
                materializedView.fillFromVariantProto(pb.getLakeMaterializedView());
                table = materializedView;
                break;
            }
            case OLAP_EXTERNAL: {
                ExternalOlapTable externalOlapTable = new ExternalOlapTable();
                externalOlapTable.fillFromVariantProto(pb.getExternalOlap());
                table = externalOlapTable;
                break;
            }
            case VIEW: {
                View view = new View();
                view.fillFromVariantProto(pb.getView());
                table = view;
                break;
            }
            case ELASTICSEARCH: {
                EsTable esTable = new EsTable();
                esTable.fillFromVariantProto(pb.getEs());
                table = esTable;
                break;
            }
            case MYSQL: {
                MysqlTable mysqlTable = new MysqlTable();
                mysqlTable.fillFromVariantProto(pb.getMysql());
                table = mysqlTable;
                break;
            }
            case HIVE: {
                HiveTable hiveTable = new HiveTable();
                hiveTable.fillFromVariantProto(pb.getHive());
                table = hiveTable;
                break;
            }
            case HUDI: {
                HudiTable hudiTable = new HudiTable();
                hudiTable.fillFromVariantProto(pb.getHudi());
                table = hudiTable;
                break;
            }
            case ICEBERG: {
                IcebergTable icebergTable = new IcebergTable();
                icebergTable.fillFromVariantProto(pb.getIceberg());
                table = icebergTable;
                break;
            }
            case JDBC: {
                JDBCTable jdbcTable = new JDBCTable();
                jdbcTable.fillFromVariantProto(pb.getJdbc());
                table = jdbcTable;
                break;
            }
            case FILE: {
                FileTable fileTable = new FileTable();
                fileTable.fillFromVariantProto(pb.getFile());
                table = fileTable;
                break;
            }
            default:
                throw ProtoKinds.unknown(pb.getKind(), pb.getKindValue());
        }
        table.type = TableType.valueOf(pb.getKind().name());
        table.fillFromTableCoreProto(pb.getCore());
        table.rebuildTransientState();
        return table;
    }

    /** The fields declared by this class, shared by every table kind. */
    protected TableCorePB toTableCoreProto() {
        TableCorePB.Builder builder = TableCorePB.newBuilder()
                .setMeta(toMetaObjectProto())
                .setId(id)
                .setCreateTime(createTime);
        if (name != null) {
            builder.setName(name);
        }
        if (persistsFullSchema() && fullSchema != null) {
            for (Column column : fullSchema) {
                builder.addFullSchema(column.toProto());
            }
        }
        if (comment != null) {
            builder.setComment(comment);
        }
        if (relatedMaterializedViews != null) {
            for (MvId mvId : relatedMaterializedViews) {
                if (mvId != null) {
                    builder.addRelatedMaterializedViews(mvId.toProto());
                }
            }
        }
        return builder.build();
    }

    protected void fillFromTableCoreProto(TableCorePB pb) {
        if (pb.hasMeta()) {
            fillFromMetaObjectProto(pb.getMeta());
        }
        id = pb.getId();
        if (pb.hasName()) {
            name = pb.getName();
        }
        if (pb.hasCreateTime()) {
            createTime = pb.getCreateTime();
        }
        fullSchema = Lists.newArrayList();
        for (ColumnPB column : pb.getFullSchemaList()) {
            fullSchema.add(Column.fromProto(column));
        }
        if (pb.hasComment()) {
            comment = pb.getComment();
        }
        // An insertion-ordered set, as GSON delivers it.
        relatedMaterializedViews = Sets.newLinkedHashSet();
        for (MvIdPB mvId : pb.getRelatedMaterializedViewsList()) {
            relatedMaterializedViews.add(MvId.fromProto(mvId));
        }
    }

    /**
     * Rebuilds the in-memory state that is not persisted, the way the GSON post-process hooks do. Subclasses
     * extend or, like OlapTable, replace it; the image v3 load calls it once the whole table is filled.
     */
    protected void rebuildTransientState() {
        rebuildTableTransientState();
    }

    private void rebuildTableTransientState() {
        updateSchemaIndex();
        relatedMaterializedViews = Sets.newConcurrentHashSet();
    }

    public long getId() {
        return id;
    }

    /**
     * Get the unique id of table in string format, since we already ensure
     * the uniqueness of id for internal table, we just convert it to string
     * and return, for external table it's up to the implementation of connector.
     * Note: for external table, we use table name as the privilege entry
     * id, not the uuid returned by this interface.
     *
     * @return unique id of table in string format
     */
    public String getUUID() {
        return Long.toString(id);
    }

    public void setId(long id) {
        this.id = id;
    }

    public String getCatalogName() {
        return InternalCatalog.DEFAULT_INTERNAL_CATALOG_NAME;
    }

    /**
     * Whether the FE metadata lock can protect this table, i.e. whether it may be a target of
     * {@link com.starrocks.sql.analyzer.PlannerMetaLocker} / Locker. A table for which this is false is never
     * in the lock set, so it must not influence lock scope either -- see
     * AnalyzerUtils.CopyUnsafeTablesCollector.
     * <p>
     * The question is about ownership, not engine type: is this object's in-memory metadata something the FE
     * itself owns and rewrites in place? Answering it by listing table types is what makes it fragile, because
     * the list keeps missing cases:
     * <ul>
     *   <li>an internal view is neither native nor an FE transaction participant, yet AlterJobMgr.alterView
     *       rewrites its definition, schema and security in place under this very lock;</li>
     *   <li>a resource-mapping table (ENGINE=HIVE/ICEBERG/HUDI created from a resource) reports a
     *       resource-mapping catalog name, yet lives in an internal database and used to have its schema
     *       rewritten in place by a refresh.</li>
     * </ul>
     * So the default predicate is "does it live in an internal database", expressed as
     * {@code !isExternalCatalog}. That is deliberately not {@code isInternalCatalog}: the two differ exactly on
     * resource-mapping catalogs, which {@link CatalogMgr#isExternalCatalog} already classifies as not-external.
     * It is also fail-closed -- a table kind nobody has classified yet keeps its lock, which costs a little
     * contention rather than silently losing mutual exclusion.
     * <p>
     * A subclass may answer false for its internal-database instances once it guarantees that a published
     * object is never written in place -- every definition change swaps in new state -- so that the reference a
     * query resolved is itself a consistent snapshot. HiveTable, HudiTable, IcebergTable, FileTable, MysqlTable,
     * JDBCTable, EsTable and ExternalOlapTable do. So do the tables built per statement and never published in a
     * database (TableFunctionTable for FILES(), BlackHoleTable), which would otherwise count as internal.
     */
    public boolean isMetaLockTarget() {
        // Spelled out, CatalogMgr.isExternalCatalog negated is: the internal catalog, or a resource-mapping
        // pseudo-catalog (ENGINE=HIVE/ICEBERG/HUDI created from a RESOURCE -- those live in an internal
        // database too), or no catalog name at all (ENGINE=JDBC from a RESOURCE leaves it null, as do a few
        // other connector tables). Using it rather than open-coding those three keeps the null case handled:
        // both isInternalCatalog and isResourceMappingCatalog throw on a null name.
        return !CatalogMgr.isExternalCatalog(getCatalogName());
    }

    /**
     * The object a query plans on. Planning writes to the table it works on, so a table that is planned without
     * the meta lock while one object is shared by every query (see {@link #isMetaLockTarget}) hands out a private
     * copy; everything else plans on itself.
     */
    public Table forQueryPlanning() {
        return this;
    }

    public String getResourceName() {
        throw new NotImplementedException();
    }

    public String getCatalogDBName() {
        throw new NotImplementedException();
    }

    public Optional<Long> mayGetDatabaseId() {
        return Optional.empty();
    }

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    // Table in catalog could be dropped and created
    // Even they share the same name, they are different tables.
    // So we use table identifier to diff them.
    public String getTableIdentifier() {
        return name;
    }

    // Display-friendly qualified name: catalog.db.table for external tables,
    // short name for internal tables.
    public String getQualifiedTableName() {
        try {
            return getCatalogName() + "." + getCatalogDBName() + "." + getCatalogTableName();
        } catch (NotImplementedException e) {
            return getName();
        }
    }

    // Table name is the name written in native table.
    // but catalog table name is name defined in catalog.
    // If we use resource mapping, they are probably different.
    // And if we use catalog, I think we should stick to this catalog table name.
    public String getCatalogTableName() {
        throw new NotImplementedException();
    }

    public void setType(TableType type) {
        this.type = type;
    }

    public TableType getType() {
        return type;
    }

    public boolean isOlapTable() {
        return getType() == TableType.OLAP;
    }

    public boolean isOlapExternalTable() {
        return type == TableType.OLAP_EXTERNAL;
    }

    public boolean isOlapMaterializedView() {
        return type == TableType.MATERIALIZED_VIEW;
    }

    public boolean isOlapView() {
        return type == TableType.VIEW;
    }

    public boolean isHiveView() {
        return type == TableType.HIVE_VIEW;
    }

    public boolean isIcebergView() {
        return type == TableType.ICEBERG_VIEW;
    }

    public boolean isPaimonView() {
        return type == TableType.PAIMON_VIEW;
    }

    public boolean isMetadataTable() {
        return type == TableType.METADATA;
    }

<<<<<<< HEAD
=======
    /** True for a table resolved for an earlier planning attempt: the current one has to resolve it afresh. */
    public boolean isStaleForPlanning() {
        return false;
    }

    /** Whether ANALYZE can collect the statistics of this external table; false for a native table. */
>>>>>>> 8652e82fbb1... [Refactor] Move the remaining connector checks of external statistics collection into table capabilities (#75219)
    public boolean isAnalyzableExternalTable() {
        return false;
    }

    /**
     * Whether the statistics scans of this table honor the {@code connector_table_analyze_scan_*} caps, so a query may
     * trigger a histogram of its columns in the background (ConnectorHistogramTask) without an uncapped scan.
     */
    public boolean capsStatisticsScans() {
        return false;
    }

    /**
     * Whether the statistics source of a scan of this table reports the conjuncts it counted with (the accept
     * protocol), so a range the optimizer derived only to prune is left out of the statistics predicate
     * (ScanStatisticsPredicates#estimated).
     */
    public boolean reportsCountedConjuncts() {
        return false;
    }

    /**
     * Whether the partition pruner of this table's scans applies a function conjunct on partition columns through its
     * preimage and records which pieces it applied exactly, so the scan statistics can tell the conjuncts the kept
     * partitions stand for (ScanAppliedConjuncts).
     */
    public boolean recordsPartitionPreimagePieces() {
        return false;
    }

    /**
     * The preimages the connector of this table prunes with, as the statistics of its scans take them
     * (ScanStatisticsPredicates); null when the statistics take the scan predicate as it is. May throw when the
     * table's schema cannot be read.
     */
    public ScanStatisticsPreimages statisticsPreimages() {
        return null;
    }

    /**
     * Whether the statistics of this table keep its partition names as the connector lists them (a value with an
     * apostrophe is a valid name), instead of the normalized name in which null values are spelled out.
     */
    public boolean keepsListedPartitionNames() {
        return false;
    }

    /** The spellings of a null value in the partition names of this table. */
    public Collection<String> partitionNullValues() {
        return Collections.singleton(HiveMetaClient.PARTITION_NULL_VALUE);
    }

    /**
     * Whether every partition of this table shares one value of {@code columnName} that its partition name carries
     * as it is, so the statistics of the column can be taken from the partition names instead of a scan.
     */
    public boolean isIdentityPartitionColumn(String columnName) {
        return false;
    }

    /**
     * Whether independently resolved references to this table in one statistics query read the same snapshot, so
     * an ANALYZE query may split its columns over several scan branches.
     */
    public boolean pinsSnapshotAcrossScans() {
        return false;
    }

    /**
     * Whether a capped statistics scan of this table can pick a size-aware weighted sample of its files, whose rows
     * the queries weight (ExternalHistogramStatisticsCollectJob#isWeightedSample).
     */
    public boolean supportsWeightedStatisticsSample() {
        return false;
    }

    /** Whether ANALYZE ... UPDATE HISTOGRAM can collect a histogram on this external table. */
    public boolean supportsHistogramStatistics() {
        return false;
    }

    /** Whether a scheduled analyze job may collect a histogram of this table, not only a manual ANALYZE. */
    public boolean supportsScheduledHistogramJob() {
        return true;
    }

    /**
     * The row count to size a statistics sample on, as the table's metadata gives it without listing partitions:
     * empty to estimate it from the partitions, 0 when the table cannot tell (the configured ratio is kept).
     */
    public OptionalDouble metadataRowCountForSampling() {
        return OptionalDouble.empty();
    }

    public boolean isView() {
        return isOlapView() || isConnectorView();
    }

    public boolean isConnectorView() {
        return isHiveView() || isIcebergView() || isPaimonView();
    }

    public boolean isOlapTableOrMaterializedView() {
        return isOlapTable() || isOlapMaterializedView();
    }

    public boolean isCloudNativeTable() {
        return type == TableType.CLOUD_NATIVE;
    }

    public boolean isCloudNativeMaterializedView() {
        return type == TableType.CLOUD_NATIVE_MATERIALIZED_VIEW;
    }

    public boolean isCloudNativeTableOrMaterializedView() {
        return isCloudNativeTable() || isCloudNativeMaterializedView();
    }

    public boolean isMaterializedView() {
        return isOlapMaterializedView() || isCloudNativeMaterializedView();
    }

    public boolean isNativeTableOrMaterializedView() {
        return isOlapTableOrMaterializedView() || isCloudNativeTableOrMaterializedView();
    }

    public boolean isNativeTable() {
        return isOlapTable() || isCloudNativeTable();
    }

    public boolean isExternalTableWithFileSystem() {
        return isHiveTable() || isIcebergTable() || isHudiTable() || isDeltalakeTable()
                || isPaimonTable() || isKuduTable() || isFlussTable();
    }

    public boolean isHiveTable() {
        return type == TableType.HIVE;
    }

    public boolean isHudiTable() {
        return type == TableType.HUDI;
    }

    public boolean isIcebergTable() {
        return type == TableType.ICEBERG;
    }

    // Returns structured metadata about this table for stats-collection observability
    // (e.g. snapshot_id/total_files/total_rows). Subclasses can override to include
    // connector-specific metadata. Empty by default.
    public Map<String, String> getStatsCollectMetadata() {
        return Collections.emptyMap();
    }

    public boolean isDeltalakeTable() {
        return type == TableType.DELTALAKE;
    }

    public boolean isPaimonTable() {
        return type == TableType.PAIMON;
    }

    public boolean isFlussTable() {
        return type == TableType.FLUSS;
    }

    public boolean isOdpsTable() {
        return type == TableType.ODPS;
    }

    public boolean isJDBCTable() {
        return type == TableType.JDBC;
    }

    public boolean isTableFunctionTable() {
        return type == TableType.TABLE_FUNCTION;
    }

    public boolean isBlackHoleTable() {
        return type == TableType.BLACKHOLE;
    }

    public boolean isKuduTable() {
        return type == TableType.KUDU;
    }

    public boolean isBenchmarkTable() {
        return type == TableType.BENCHMARK;
    }

    public boolean isLanceTable() {
        return type == TableType.LANCE;
    }

    public boolean isHMSTable() {
        return type == TableType.HIVE || type == TableType.HUDI || type == TableType.ODPS;
    }

    // for create table
    public boolean isOlapOrCloudNativeTable() {
        return isOlapTable() || isCloudNativeTable();
    }

    public boolean isExprPartitionTable() {
        if (this instanceof OlapTable) {
            OlapTable olapTable = (OlapTable) this;
            if (olapTable.getPartitionInfo().getType() == PartitionType.EXPR_RANGE_V2) {
                PartitionInfo partitionInfo = olapTable.getPartitionInfo();
                return partitionInfo instanceof ExpressionRangePartitionInfoV2;
            }
        }
        return false;
    }

    public boolean isTemporaryTable() {
        return false;
    }

    public List<Column> getFullSchema() {
        return fullSchema;
    }

    public List<Column> getFullVisibleSchema() {
        return fullSchema.stream().filter(column -> !column.isHidden()).collect(Collectors.toList());
    }

    // should override in subclass if necessary
    public List<Column> getBaseSchema() {
        return fullSchema;
    }

    public Map<ColumnId, Column> getIdToColumn() {
        return idToColumn;
    }

    public boolean isHMSExternalTable() {
        return false;
    }

    public void setNewFullSchema(List<Column> newSchema) {
        this.fullSchema = newSchema;
        updateSchemaIndex();
    }

    protected void updateSchemaIndex() {
        Map<String, Column> newNameToColumn = Maps.newTreeMap(String.CASE_INSENSITIVE_ORDER);
        Map<ColumnId, Column> newIdToColumn = Maps.newTreeMap(ColumnId.CASE_INSENSITIVE_ORDER);
        for (Column column : this.fullSchema) {
            newNameToColumn.put(column.getName(), column);
            newIdToColumn.put(column.getColumnId(), column);
        }
        this.nameToColumn = newNameToColumn;
        this.idToColumn = newIdToColumn;
    }

    public Column getColumn(String name) {
        return nameToColumn.get(name);
    }

    public Column getColumn(ColumnId columnId) {
        return nameToColumn.get(columnId.getId());
    }

    public Column getColumnByUniqueId(long uniqueId) {
        return fullSchema.stream().filter(c -> c.getUniqueId() == uniqueId).findFirst().orElse(null);
    }

    /**
     * Get all virtual columns for this table. Virtual columns are not persisted 
     * but are available during query execution.
     * Default implementation returns empty list. Subclasses can override to provide virtual columns.
     * @return List of virtual columns
     */
    public List<Column> getVirtualColumns() {
        return new ArrayList<>();
    }

    public boolean containColumn(String columnName) {
        return nameToColumn.containsKey(columnName);
    }

    public List<Column> getColumns() {
        return new ArrayList<>(nameToColumn.values());
    }

    public List<Column> getKeyColumns() {
        return null;
    }

    public void addColumn(Column column) {
        fullSchema.add(column);
        nameToColumn.put(column.getName(), column);
    }

    public long getCreateTime() {
        return createTime;
    }

    public String getTableLocation() {
        throw new NotImplementedException();
    }

    public Map<String, Column> getNameToColumn() {
        return nameToColumn;
    }

    public TTableDescriptor toThrift(List<ReferencedPartitionInfo> partitions) {
        return null;
    }

    @Override
    public void gsonPostProcess() throws IOException {
        rebuildTableTransientState();
    }

    @Override
    public int hashCode() {
        return Long.hashCode(id);
    }

    @Override
    public boolean equals(Object other) {
        if (!(other instanceof Table)) {
            return false;
        }
        Table otherTable = (Table) other;
        return id == otherTable.id;
    }

    // return if this table is partitioned.
    // For OlapTable ture when is partitioned, or distributed by hash when no partition
    public boolean isPartitioned() {
        return false;
    }

    public Partition getPartition(String partitionName) {
        return null;
    }

    public Partition getPartition(String partitionName, boolean isTempPartition) {
        return null;
    }

    public Partition getPartition(long partitionId) {
        return null;
    }

    public Collection<Partition> getPartitions() {
        return Collections.emptyList();
    }

    public PhysicalPartition getPhysicalPartition(long partitionId) {
        return null;
    }

    public Set<String> getDistributionColumnNames() {
        return Collections.emptySet();
    }

    public String getEngine() {
        if (this instanceof OlapTable) {
            return "StarRocks";
        } else if (this instanceof MysqlTable) {
            return "MySQL";
        } else if (this instanceof SystemTable) {
            return "MEMORY";
        } else if (this instanceof HiveTable) {
            return "Hive";
        } else if (this instanceof HudiTable) {
            return "Hudi";
        } else if (this instanceof IcebergTable) {
            return "Iceberg";
        } else if (this instanceof DeltaLakeTable) {
            return "DeltaLake";
        } else if (this instanceof EsTable) {
            return "Elasticsearch";
        } else if (this instanceof JDBCTable) {
            return "JDBC";
        } else if (this instanceof FileTable) {
            return "File";
        } else {
            return null;
        }
    }

    public String getMysqlType() {
        switch (type) {
            case INLINE_VIEW:
            case VIEW:
            case MATERIALIZED_VIEW:
            case CLOUD_NATIVE_MATERIALIZED_VIEW:
                return "VIEW";
            case SCHEMA:
                return "SYSTEM VIEW";
            default:
                // external table also returns "BASE TABLE" for BI compatibility
                return "BASE TABLE";
        }
    }

    public String getComment() {
        if (!Strings.isNullOrEmpty(comment)) {
            return comment;
        }
        return "";
    }

    // Attention: cause the remove escape character in parser phase, when you want to print the
    // comment, you need add the escape character back
    public String getDisplayComment() {
        if (!Strings.isNullOrEmpty(comment)) {
            return CatalogUtils.addEscapeCharacter(comment);
        }
        return "";
    }

    public void setComment(String comment) {
        this.comment = Strings.nullToEmpty(comment);
    }

    @Override
    public int getSignature(int signatureVersion) {
        throw new NotImplementedException();
    }

    @Override
    public String toString() {
        return "Table [id=" + id + ", name=" + name + ", type=" + type + "]";
    }

    /*
     * 1. Only schedule OLAP table.
     * 2. If table is colocate with other table,
     *   2.1 If is clone between bes or group is not stable, table can not be scheduled.
     *   2.2 If is local balance and group is stable, table can be scheduled.
     * 3. (deprecated). if table's state is ROLLUP or SCHEMA_CHANGE, but alter job's state is FINISHING, we should also
     *      schedule the tablet to repair it(only for VERSION_INCOMPLETE case, this will be checked in
     *      TabletScheduler).
     * 4. Even if table's state is ROLLUP or SCHEMA_CHANGE, check it. Because we can repair the tablet of base index.
     * 5. PRIMARY_KEYS table does not support local balance.
     */
    public boolean needSchedule(boolean isLocalBalance) {
        if (!isOlapTableOrMaterializedView()) {
            return false;
        }

        ColocateTableIndex colocateIndex = GlobalStateMgr.getCurrentState().getColocateTableIndex();
        if (colocateIndex.isColocateTable(getId())) {
            boolean isGroupUnstable = colocateIndex.isGroupUnstable(colocateIndex.getGroup(getId()));
            if (!isLocalBalance || isGroupUnstable) {
                LOG.debug(
                        "table {} is a colocate table, skip tablet checker. " +
                                "is local migration: {}, is group unstable: {}",
                        name, isLocalBalance, isGroupUnstable);
                return false;
            }
        }

        return true;
    }

    public boolean hasAutoIncrementColumn() {
        List<Column> columns = this.getFullSchema();
        for (Column col : columns) {
            if (col.isAutoIncrement()) {
                return true;
            }
        }
        return false;
    }

    /**
     * Called when this table's in-memory state has to be (re)derived from the rest of the catalog: from
     * {@link #onCreate}, when replaying a create-table journal entry, when loading an image, and when an
     * alter job swaps in a new schema. Implementations rebuild derived state only -- see
     * {@link OlapTable#onReload} (partition info, rollup index meta, constraints) and
     * {@link MaterializedView#onReload}, which resolves every base table and may reach external catalogs.
     *
     * <p>The lock context is caller-specific, so an implementation must not rely on any lock being held, and
     * must not take the database lock itself:
     * <ul>
     *   <li>{@link com.starrocks.server.LocalMetastore#replayCreateTable} calls this with no lock held: the
     *   table is not visible to anyone yet, and for an MV the reload is slow and remote, so holding the
     *   database write lock across it would stall every query on that database.</li>
     *   <li>The alter jobs (e.g. {@link com.starrocks.alter.SchemaChangeJobV2}) call this under the
     *   database/table write lock and from inside the edit-log applier, because there the table is already
     *   visible and the schema flip plus this reload must land as one atomic step.</li>
     * </ul>
     *
     * <p>Where it does run unlocked, a reload can be observed half-done -- an MV is transiently inactive
     * while reloading -- so a consumer that cannot tolerate that must wait for it explicitly, see
     * {@link MaterializedView#waitForReloaded}.
     */
    public void onReload() {
        // Do nothing by default.
    }

    /**
     * This method is called by {@link com.starrocks.server.LocalMetastore#onCreate}, still under the
     * database write lock, right after the create-table journal record has been written.
     * If error occurs, DdlException should be thrown to abort the creation of the table.
     * @param database database where the table is created
     * @throws DdlException thrown if any error occurs during onCreate
     */
    public void onCreate(Database database) throws DdlException  {
        reloadOnCreate();
    }

    /**
     * The reload {@link #onCreate} performs, split out as its own step because {@code onCreate} runs under
     * the database write lock: a subclass whose reload contacts external systems overrides this to do
     * nothing and does the work in {@link #onCreateAfterUnlock} instead. See
     * {@link MaterializedView#reloadOnCreate}.
     */
    protected void reloadOnCreate() {
        onReload();
    }

    /**
     * The part of table creation that must not run under the database write lock, called by
     * {@link com.starrocks.server.LocalMetastore#onCreate} once it has released that lock.
     *
     * <p>At this point the table is registered and the creation is journaled, so what runs here is
     * observable by other threads and cannot be undone by simply not registering the table. Throwing from
     * here aborts the DDL, and {@code LocalMetastore#onCreate} then rolls the creation back with a real,
     * journaled drop -- the same contract as throwing from {@link #onCreate}, only the undo is more
     * expensive. Whatever a reader can observe in between is the same thing it can observe between the
     * journal record and {@code onReload} on a replaying follower, which registers first and reloads
     * afterwards for the same reason.
     *
     * <h3>A concurrent drop is tolerated, not prevented</h3>
     *
     * A reader is not all that can arrive in this window: a concurrent {@code DROP} takes the database write
     * lock, unregisters the table and runs its cleanup, and this method can then finish and re-publish
     * relationships the drop has just taken down -- for an MV, the base tables' related-MV sets, the
     * connector table info, and the global constraints. Closing that window means holding the database lock
     * across the connector calls this split exists to get out of it, and the leftover does not justify that:
     *
     * <ul>
     *   <li><b>It is not persisted.</b> {@link #gsonPostProcess} resets {@code relatedMaterializedViews} to
     *       an empty set on load, {@code ConnectorTblMetaInfoMgr} and {@code GlobalConstraintManager} are
     *       built fresh in {@code GlobalStateMgr}, so every one of these is rebuilt from scratch at image
     *       load. The inconsistency is bounded by the time to the next restart or checkpoint.</li>
     *   <li><b>It does not break a reader.</b> Everything that walks these sets resolves the id through the
     *       catalog and skips it when it is gone -- {@code AlterJobMgr#invalidateRelatedMaterializedViews},
     *       {@code AlterMVJobExecutor}, {@code LakeTableSchemaChangeJob}; {@code LoadJobMVListener} removes
     *       the dangling entry as it walks, so writes to the base table heal it without a restart.</li>
     *   <li><b>What it does cost</b>, until then: {@code AnalyzerUtils.CopyUnsafeTablesCollector} counts the
     *       related-MV set without resolving it, so a dangling entry inflates that count and can push a
     *       table over {@code skip_whole_phase_lock_mv_limit}; and a stale
     *       {@code GlobalConstraintManager} entry keeps the dropped object reachable. Both are bounded, and
     *       the race is rare enough that neither is worth a lock held across a connector round trip.</li>
     * </ul>
     *
     * {@code LocalMetastore#onCreate} logs a warning naming the table when it detects this, so an operator
     * seeing one of the effects above can tie it to the cause instead of guessing.
     *
     * @param database database where the table is created
     * @throws DdlException thrown if any error occurs, aborting (and rolling back) the creation
     */
    public void onCreateAfterUnlock(Database database) throws DdlException {
        // Do nothing by default.
    }

    /**
     * This method is called right after the calling of {@link Database#dropTable(String)}, with the
     * protection of the database's writer lock.
     * <p>
     * If {@code force} is false, this table can be recovered later, so the implementation should not
     * delete any real data otherwise there will be data loss after the table been recovered.
     * <p>
     * To avoid holding the database lock for a long time, do NOT perform time-consuming operations in this
     * method, such as deleting data, sending RPC requests, etc. Instead, you should put these operations
     * into {@link Table#delete(boolean)}.
     *
     * @param db     the owner database of the table
     * @param force  is this a force drop
     * @param replay is this is a log replay operation
     */
    public void onDrop(Database db, boolean force, boolean replay) {
        // inactive relative materialized views if the base table/view/external table is dropped.
        if (!replay) {
            AlterMVJobExecutor.inactiveRelatedMaterializedViewsRecursive(this,
                    MaterializedViewExceptions.inactiveReasonForBaseTableNotExists(getName()));
        }
    }

    /**
     * Delete this table permanently. Implementations can perform necessary cleanup work.
     *
     * @param dbId   ID of the database to which the table belongs
     * @param replay is this a log replay operation.
     * @return Returns true if the deletion task was performed successfully, false otherwise.
     */
    public boolean delete(long dbId, boolean replay) {
        return true;
    }

    /**
     * Delete thie table from {@link CatalogRecycleBin}
     *
     * @param replay is this a log relay operation.
     * @return Returns true if the deletion task was performed successfully, false otherwise.
     */
    public boolean deleteFromRecycleBin(long dbId, boolean replay) {
        return delete(dbId, replay);
    }

    /**
     * Whether the delete table operation supports retry on failure
     *
     * @return true if retry is supported on delete table failure, false if retry is not supported.
     */
    public boolean isDeleteRetryable() {
        return false;
    }

    public boolean isSupported() {
        return false;
    }

    public Map<String, String> getProperties() {
        throw new NotImplementedException();
    }

    // should call this when create materialized view
    public void addRelatedMaterializedView(MvId mvId) {
        relatedMaterializedViews.add(mvId);
    }

    // should call this when drop materialized view
    public void removeRelatedMaterializedView(MvId mvId) {
        relatedMaterializedViews.remove(mvId);
    }

    public Set<MvId> getRelatedMaterializedViews() {
        return relatedMaterializedViews;
    }

    public boolean isUnPartitioned() {
        return true;
    }

    public List<String> getDataColumnNames() {
        throw new NotImplementedException();
    }

    public List<Column> getPartitionColumns() {
        throw new NotImplementedException();
    }

    /**
     * The columns the table is partitioned by, for estimating a scan from the per-partition ANALYZE rows (see
     * {@link com.starrocks.connector.statistics.PartitionAnalyzedRows}); a table that does not return any is planned
     * from the whole-table statistics as before.
     *
     * @return lower-cased column name to the width, in seconds, of the finest partition the column is split into
     *         (3600 for an hourly partition, 86400 for a daily one), 0 when the partition holds one value (identity
     *         partitions); empty when unknown or unsupported
     */
    public Map<String, Double> getPartitionColumnGranules() {
        return Map.of();
    }

    /**
     * The lower-cased source columns of every partitioning the table's data files may use (after partition evolution,
     * older ones too): a predicate on one of them may prune partitions without the scan statistics accounting for
     * it exactly.
     */
    public Set<String> getPartitionSourceColumnNames() {
        Set<String> names = new HashSet<>();
        getPartitionColumnNames().forEach(name -> names.add(name.toLowerCase(Locale.ROOT)));
        return names;
    }

    /**
     * The lower-cased partition columns that hold one value per partition in every partitioning the data files may
     * use (identity partitions): pruning by a predicate on them keeps exactly the matching rows. A plain partition
     * column is one; a transformed one (a day, a bucket) is not.
     */
    public Set<String> getIdentityPartitionColumnNames() {
        return getPartitionSourceColumnNames();
    }

    /**
     * The partition columns whose per-partition ANALYZE statistics can be merged per value of the column when the
     * table has more analyzed partitions than the FE keeps one by one (see
     * {@link com.starrocks.connector.statistics.ConnectorPartitionSummaryLoader#maxPartitions}). A merged entry holds
     * all the partitions of one value of the column, not one partition, so a column qualifies when its values are the
     * partition values (an identity partition column) and the table can tell what was written since ANALYZE without
     * the names of the analyzed partitions. None by default: such a table keeps the higher limit and, over it, plans
     * from the whole-table statistics.
     */
    public Set<String> getPartitionSummaryMergeableColumnNames() {
        return Set.of();
    }

    public List<String> getPartitionColumnNames() {
        return Lists.newArrayList();
    }

    public boolean supportsUpdate() {
        return false;
    }

    public boolean supportInsert() {
        return false;
    }

    /**
     * How INSERT planning and execution treat this table. A table class that INSERT treats specially overrides it;
     * empty by default.
     */
    public Set<TableWriteTrait> getWriteTraits() {
        return Collections.emptySet();
    }

    public boolean isTemporal() {
        return false;
    }

    public boolean hasUniqueConstraints() {
        List<UniqueConstraint> uniqueConstraint = getUniqueConstraints();
        return uniqueConstraint != null;
    }

    public void setUniqueConstraints(List<UniqueConstraint> uniqueConstraints) {
        this.uniqueConstraints = uniqueConstraints;
    }

    public List<UniqueConstraint> getUniqueConstraints() {
        return this.uniqueConstraints;
    }

    public void setForeignKeyConstraints(List<ForeignKeyConstraint> foreignKeyConstraints) {
        this.foreignKeyConstraints = foreignKeyConstraints;
    }

    /**
     * Get foreign key constraints of this table. Caller should not change the returned list.
     */
    public List<ForeignKeyConstraint> getForeignKeyConstraints() {
        return this.foreignKeyConstraints;
    }

    public boolean hasForeignKeyConstraints() {
        return this.foreignKeyConstraints != null && !this.foreignKeyConstraints.isEmpty();
    }

    public boolean isTable() {
        return !type.equals(TableType.MATERIALIZED_VIEW) &&
                !type.equals(TableType.CLOUD_NATIVE_MATERIALIZED_VIEW) &&
                !type.equals(TableType.VIEW) &&
                !isConnectorView();
    }

    /**
     * Get the set of operations supported by this table type.
     * Subclasses can override this method to define their own supported operations.
     * By default, tables support read operations.
     *
     * @return Set of supported operations
     */
    public Set<TableOperation> getSupportedOperations() {
        return Sets.newHashSet(TableOperation.READ);
    }

    /**
     * Check if this table supports the specified operation.
     *
     * @param operation The operation to check
     * @return true if the operation is supported, false otherwise
     */
    public boolean supportsOperation(TableOperation operation) {
        return getSupportedOperations().contains(operation);
    }

    public boolean isSupportBackupRestore() {
        return isOlapTableOrMaterializedView() || isOlapView();
    }

    // Sometimes when we prune a table but want to preserve a single column
    // for olap table, we could use first key column
    // for other tables, probably we could choose the most narrow column for performance.
    // but theoretically we can choose any column.
    public Column getPresentivateColumn() {
        List<Column> keyColumns = getKeyColumns();
        if (keyColumns != null && keyColumns.size() > 0) {
            return keyColumns.get(0);
        }
        List<UniqueConstraint> uniqueConstraintList = getUniqueConstraints();
        if (uniqueConstraintList != null) {
            for (UniqueConstraint uc : uniqueConstraintList) {
                for (ColumnId id : uc.getUniqueColumns()) {
                    Column c = getColumn(id);
                    if (c != null) {
                        return c;
                    }
                }
            }
        }
        return getColumns().stream().min((c1, c2) -> {
            Function<Column, Integer> ff = c -> {
                if (c.getType().isScalarType()) {
                    return c.getType().getTypeSize();
                }
                return Integer.MAX_VALUE;
            };
            return ff.apply(c1) - ff.apply(c2);
        }).get();
    }
}
