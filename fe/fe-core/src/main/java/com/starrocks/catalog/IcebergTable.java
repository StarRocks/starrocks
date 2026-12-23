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
import com.google.common.collect.Maps;
import com.google.gson.annotations.SerializedName;
import com.starrocks.analysis.DescriptorTable;
import com.starrocks.analysis.Expr;
import com.starrocks.analysis.FunctionCallExpr;
import com.starrocks.analysis.IntLiteral;
import com.starrocks.analysis.LiteralExpr;
import com.starrocks.analysis.NullLiteral;
import com.starrocks.analysis.SlotRef;
import com.starrocks.common.FeConstants;
import com.starrocks.common.Pair;
import com.starrocks.common.util.Util;
import com.starrocks.connector.BucketProperty;
import com.starrocks.connector.ConnectorSinkSortScope;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.connector.iceberg.IcebergApiConverter;
import com.starrocks.connector.iceberg.IcebergCatalogType;
import com.starrocks.connector.iceberg.cost.IcebergMetricsReporter;
import com.starrocks.persist.ColumnIdExpr;
import com.starrocks.qe.ConnectContext;
import com.starrocks.rpc.ConfigurableSerDesFactory;
import com.starrocks.server.CatalogMgr;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.thrift.TBucketFunction;
import com.starrocks.thrift.TColumn;
import com.starrocks.thrift.TCompressedPartitionMap;
import com.starrocks.thrift.THdfsPartition;
import com.starrocks.thrift.TIcebergPartitionInfo;
import com.starrocks.thrift.TIcebergTable;
import com.starrocks.thrift.TPartitionMap;
import com.starrocks.thrift.TSortOrder;
import com.starrocks.thrift.TTableDescriptor;
import com.starrocks.thrift.TTableType;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.NullOrder;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Partitioning;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortDirection;
import org.apache.iceberg.SortField;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.types.Types;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.thrift.TException;
import org.apache.thrift.TSerializer;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

import static com.starrocks.connector.iceberg.IcebergApiConverter.getBucketSourceIdWithBucketNum;
import static com.starrocks.connector.iceberg.IcebergCatalogProperties.ICEBERG_CATALOG_TYPE;
import static com.starrocks.server.CatalogMgr.ResourceMappingCatalog.getResourceMappingCatalogName;
import static org.apache.iceberg.TableProperties.DEFAULT_FILE_FORMAT;
import static org.apache.iceberg.TableProperties.DEFAULT_FILE_FORMAT_DEFAULT;

public class IcebergTable extends Table {
    private static final Logger LOG = LogManager.getLogger(IcebergTable.class);

    private static final String PARQUET_FORMAT = "parquet";
    public static final String DATA_SEQUENCE_NUMBER = "$data_sequence_number";
    public static final String SPEC_ID = "$spec_id";
    // spec id plus partition values of the file a row comes from; NULL for a file of an unpartitioned spec
    public static final String PARTITION_KEY = "$partition_key";
    public static final String EQUALITY_DELETE_TABLE_COMMENT = "equality_delete_table_comment";

    private String catalogName;
    @SerializedName(value = "dn")
    protected String catalogDBName;
    @SerializedName(value = "tn")
    protected String catalogTableName;
    @SerializedName(value = "rn")
    private String resourceName;
    @SerializedName(value = "prop")
    private Map<String, String> icebergProperties = Maps.newHashMap();

    private org.apache.iceberg.Table nativeTable; // actual iceberg table
    private List<Column> partitionColumns;
    private Optional<Boolean> hasBucketProperties = Optional.empty();
    private final AtomicLong partitionIdGen = new AtomicLong(0L);
    private IcebergMetricsReporter metricsReporter = new IcebergMetricsReporter();

    public IcebergTable() {
        super(TableType.ICEBERG);
    }

    public IcebergTable(long id, String srTableName, String catalogName, String resourceName, String catalogDBName,
                        String catalogTableName, String comment, List<Column> schema,
                        org.apache.iceberg.Table nativeTable, Map<String, String> icebergProperties) {
        super(id, srTableName, TableType.ICEBERG, schema);
        this.catalogName = catalogName;
        this.resourceName = resourceName;
        this.catalogDBName = catalogDBName;
        this.catalogTableName = catalogTableName;
        this.comment = comment;
        this.nativeTable = nativeTable;
        this.icebergProperties = icebergProperties;
    }

    @Override
    public String getCatalogName() {
        return catalogName == null ? getResourceMappingCatalogName(resourceName, "iceberg") : catalogName;
    }

    @Override
    public String getResourceName() {
        return resourceName;
    }

    @Override
    public String getCatalogDBName() {
        return catalogDBName;
    }

    @Override
    public String getCatalogTableName() {
        return catalogTableName;
    }

    @Override
    public String getUUID() {
        if (CatalogMgr.isExternalCatalog(catalogName)) {
            String uuid = ((BaseTable) getNativeTable()).operations().current().uuid();
            return String.join(".", catalogName, catalogDBName, catalogTableName,
                    uuid == null ? "" : uuid);
        } else {
            return Long.toString(id);
        }
    }

    @Override
    public List<Column> getPartitionColumns() {
        if (partitionColumns == null) {
            List<PartitionField> partitionFields = this.getNativeTable().spec().fields();
            Schema schema = this.getNativeTable().schema();
            partitionColumns = partitionFields.stream().map(partitionField ->
                    getColumn(getPartitionSourceName(schema, partitionField))).collect(Collectors.toList());
        }
        return partitionColumns;
    }

    public void clearMetadata() {
        this.nativeTable = null;
    }

    public List<Column> getPartitionColumnsIncludeTransformed() {
        List<Column> allPartitionColumns = new ArrayList<>();
        for (PartitionField field : getNativeTable().spec().fields()) {
            if (!field.transform().isIdentity() && hasPartitionTransformedEvolution()) {
                continue;
            }
            String baseColumnName = nativeTable.schema().findColumnName(field.sourceId());
            Column partitionCol = getColumn(baseColumnName);
            allPartitionColumns.add(partitionCol);
        }
        return allPartitionColumns;
    }

    public boolean isAllPartitionColumnsAlwaysIdentity() {
        // now we are sure we have never applied transformation,
        // we check if all partition columns are identity.
        for (PartitionField field : getNativeTable().spec().fields()) {
            if (!field.transform().isIdentity()) {
                return false;
            }
        }
        return true;
    }

    // True when every data file holds a single value of the column: every partition spec the read can meet
    // partitions on it by identity. Checking only the read spec is not enough, since files written under an
    // older spec (for example month(c) before identity(c)) still hold many values of c.
    public boolean isIdentityPartitionColumnInAllSpecs(String columnName) {
        Types.NestedField field = getNativeTable().schema().caseInsensitiveFindField(columnName);
        if (field == null) {
            return false;
        }
        Map<Integer, PartitionSpec> specsById = getNativeTable().specs();
        if (specsById.isEmpty()) {
            return false;
        }
        for (PartitionSpec spec : specsById.values()) {
            boolean identity = spec.fields().stream()
                    .anyMatch(f -> f.sourceId() == field.fieldId() && f.transform().isIdentity());
            if (!identity) {
                return false;
            }
        }
        return true;
    }

    public PartitionField getPartitionField(String partitionColumnName) {
        List<PartitionField> allPartitionFields = getNativeTable().spec().fields();
        Schema schema = this.getNativeTable().schema();
        for (PartitionField field : allPartitionFields) {
            if (getPartitionSourceName(schema, field).equalsIgnoreCase(partitionColumnName)) {
                return field;
            }
        }
        return null;
    }

    public long nextPartitionId() {
        return partitionIdGen.getAndIncrement();
    }

    public List<Integer> partitionColumnIndexes() {
        List<Column> partitionCols = getPartitionColumns();
        return partitionCols.stream().map(col -> fullSchema.indexOf(col)).collect(Collectors.toList());
    }

    public List<Integer> getSortKeyIndexes() {
        List<Integer> indexes = new ArrayList<>();
        org.apache.iceberg.Table nativeTable = getNativeTable();
        SortOrder sortOrder = nativeTable.sortOrder();
        if (sortOrder == null || sortOrder.fields().isEmpty()) {
            return indexes;
        }

        List<Types.NestedField> fields = nativeTable.schema().asStruct().fields();
        // The Iceberg table's sort order may differs from schema column order, e.g., sorting by [B, A] when
        // schema is [A, B]), So we need to build a mapping from fieldId to schema index first, and then get
        // the correct index according to sort order.
        Map<Integer, Integer> fieldIdToIndex = Maps.newHashMap();
        for (int i = 0; i < fields.size(); i++) {
            fieldIdToIndex.put(fields.get(i).fieldId(), i);
        }

        // Keep the returned indexes aligned with sortOrder.fields() order: callers pair indexes.get(i) with
        // sortOrder.fields().get(i). A sort field whose source is not a top-level column (e.g. a struct subfield)
        // ends the list, since skipping it would shift every later direction and null order onto the wrong column.
        for (SortField sortField : sortOrder.fields()) {
            Integer idx = fieldIdToIndex.get(sortField.sourceId());
            if (idx == null) {
                break;
            }
            indexes.add(idx);
        }

        return indexes;
    }

    // TODO(stephen): we should refactor this part to be compatible with cases of different transform result types
    //  in the same partition column.
    // day(dt) -> identity dt
    public boolean hasPartitionTransformedEvolution() {
        return (!isV2Format() && getNativeTable().spec().fields().stream().anyMatch(field -> field.transform().isVoid())) ||
                (isV2Format() && getNativeTable().spec().specId() > 0);
    }

    public boolean isV2Format() {
        return ((BaseTable) getNativeTable()).operations().current().formatVersion() > 1;
    }

    /**
     * Check if the Iceberg table format version is supported.
     * Currently, only Iceberg V1 and V2 are supported. V3 and higher versions are not supported.
     *
     * @throws StarRocksConnectorException if the table format version is V3 or higher
     */
    public void checkSupportedFormat() {
        org.apache.iceberg.Table nativeTable = getNativeTable();
        if (!(nativeTable instanceof BaseTable)) {
            return;
        }
        BaseTable baseTable = (BaseTable) nativeTable;
        org.apache.iceberg.TableOperations operations = baseTable.operations();
        if (operations == null) {
            return;
        }
        org.apache.iceberg.TableMetadata metadata = operations.current();
        if (metadata == null) {
            return;
        }
        int formatVersion = metadata.formatVersion();
        if (formatVersion >= 3) {
            throw new StarRocksConnectorException(String.format(
                    "Iceberg table %s uses format version %d which is not supported. " +
                    "Currently only Iceberg V1 and V2 are supported.",
                    getTableIdentifier(), formatVersion));
        }
    }

    /**
     * <p>
     *     In the Iceberg Partition Evolution scenario, 'org.apache.iceberg.PartitionField#name' only represents the
     *     name of a partition in the Iceberg table's Partition Spec. This name is used when trying to obtain the
     *     names of Partition Spec partitions. e.g.
     * </p>
     * <p>
     *     {
     *   "source-id": 4,
     *   "field-id": 1000,
     *   "name": "ts_day",
     *   "transform": "day"
     *   }
     * </p>
     * <p>
     *     column id is '4', column name is 'ts', but 'PartitionField#name' is 'ts_day', 'PartitionField#fieldId'
     *     is '1000', 'PartitionField#name' default is 'columnName_transformName', and we can customize this name.
     *     So even for an Identity Transform, this name doesn't necessarily have to match the schema column name,
     *     because we can customize this name. But in general, nobody customize an Identity Transform Partition name.
     * </p>
     * <p>
     *     To obtain the table columns for Iceberg tables, we use 'org.apache.iceberg.Schema#findColumnName'.
     * </p>
     *<br>
     * refs:<br>
     * - https://iceberg.apache.org/spec/#partition-evolution<br>
     * - https://iceberg.apache.org/spec/#partition-specs<br>
     * - https://iceberg.apache.org/spec/#partition-transforms
     */
    public String getPartitionSourceName(Schema schema, PartitionField partition) {
        return schema.findColumnName(partition.sourceId());
    }

    @Override
    public boolean isUnPartitioned() {
        return ((BaseTable) getNativeTable()).operations().current().spec().isUnpartitioned();
    }

    public boolean isPartitioned() {
        return !isUnPartitioned();
    }

    public List<String> getPartitionColumnNames() {
        return getPartitionColumns().stream().filter(java.util.Objects::nonNull).map(Column::getName)
                .collect(Collectors.toList());
    }

    public List<String> getPartitionColumnNamesWithTransform() {
        PartitionSpec partitionSpec = getNativeTable().spec();
        return IcebergApiConverter.toPartitionFields(partitionSpec, false);
    }

    @Override
    public String getTableIdentifier() {
        org.apache.iceberg.Table nativeTable = getNativeTable();
        String uuid = null;
        if (nativeTable instanceof BaseTable) {
            uuid = ((BaseTable) nativeTable).operations().current().uuid();
        }
        return Joiner.on(":").join(catalogTableName, uuid == null ? "" : uuid);
    }

    public IcebergCatalogType getCatalogType() {
        return IcebergCatalogType.valueOf(icebergProperties.get(ICEBERG_CATALOG_TYPE));
    }

    public Map<String, String> getIcebergProperties() {
        return icebergProperties;
    }

    public String getTableLocation() {
        return getNativeTable().location();
    }

    @Override
    public Map<String, String> getProperties() {
        return getNativeTable().properties();
    }

    public PartitionField getPartitionFiled(String colName) {
        org.apache.iceberg.Table nativeTable = getNativeTable();
        return nativeTable.spec().fields().stream()
                .filter(field -> nativeTable.schema().findColumnName(field.sourceId()).equalsIgnoreCase(colName))
                .findFirst()
                .orElse(null);
    }

    public boolean hasBucketProperties() {
        if (hasBucketProperties.isEmpty()) {
            if (getNativeTable().specs().size() != 1) {
                hasBucketProperties = Optional.of(false);
            } else {
                PartitionSpec spec = getNativeTable().spec();
                hasBucketProperties = Optional.of(spec.isPartitioned() && Partitioning.hasBucketField(spec));
            }
        }

        return hasBucketProperties.get();
    }

    public List<BucketProperty> getBucketProperties() {
        if (!hasBucketProperties()) {
            return Lists.newArrayList();
        }

        List<BucketProperty> bucketProperties = new ArrayList<>();
        List<Pair<Integer, Integer>> bucketSourceIdWithBucketNums = getBucketSourceIdWithBucketNum(getNativeTable().spec());

        for (Pair<Integer, Integer> bucket : bucketSourceIdWithBucketNums) {
<<<<<<< HEAD
            Column column = getColumn(nativeTable.schema().findColumnName(bucket.first));
            // Iceberg buckets a uuid by its 16 bytes, but StarRocks reads it as a 36-char string and the BE
            // would hash the string when it shuffles the other side, sending rows to the wrong bucket.
            if (!bucketPropertySupported(column.getType())
                    || nativeTable.schema().findField(bucket.first).type() instanceof Types.UUIDType) {
=======
            // a bucket on a field nested in a struct column has no StarRocks column to shuffle by
            Column column = getColumn(schema.findColumnName(bucket.first));
            if (column == null || !bucketPropertySupported(column.getType())) {
>>>>>>> 8213fd2 ([BugFix] Fix reading Iceberg tables partitioned by a nested field (#87108))
                continue;
            }
            bucketProperties.add(new BucketProperty(TBucketFunction.MURMUR3_X86_32, bucket.second, column));
        }

        return bucketProperties;
    }

    private boolean bucketPropertySupported(Type columnType) {
        //other type such as decimal/date/timestamp are merely used as bucket partition column,
        // and the storage is very different from StarRocks, it's cumbersome to calc hash value
        return columnType.isInt() || columnType.isBigint() || columnType.isBinaryType() || columnType.isVarchar();
    }

    public org.apache.iceberg.Table getNativeTable() {
        // For compatibility with the resource iceberg table. native table is lazy. Prevent failure during fe restarting.
        if (nativeTable == null) {
            IcebergTable resourceMappingTable = (IcebergTable) GlobalStateMgr.getCurrentState().getMetadataMgr()
                    .getTable(new ConnectContext(), getCatalogName(), catalogDBName, catalogTableName);
            if (resourceMappingTable == null) {
                throw new StarRocksConnectorException("Can't find table %s.%s.%s",
                        getCatalogName(), catalogDBName, catalogTableName);
            }
            nativeTable = resourceMappingTable.getNativeTable();
        }
        return nativeTable;
    }

    /**
     * A private copy of a table published in an internal database (ENGINE=ICEBERG from a resource), for one
     * query to plan and run on. The published object is shared by every query and read without the meta lock,
     * and a query writes to the table it plans on: it loads the native table lazily, installs its own metrics
     * reporter, fills the partition caches and clears the native table when it ends. On the copy those stay
     * with the query. The native table is handed over as it is -- possibly still unloaded, in which case the
     * copy loads it for itself -- and the related MVs and constraints are shared, since the planner only reads
     * them.
     */
    public IcebergTable copyForQuery() {
        IcebergTable table = new IcebergTable(id, name, catalogName, resourceName, catalogDBName, catalogTableName,
                comment, fullSchema, nativeTable, icebergProperties);
        table.createTime = createTime;
        table.relatedMaterializedViews = relatedMaterializedViews;
        table.setUniqueConstraints(getUniqueConstraints());
        table.setForeignKeyConstraints(getForeignKeyConstraints());
        return table;
    }

<<<<<<< HEAD
=======
    /**
     * A resource-mapping table is one object shared by every query, and it is planned without the meta lock
     * ({@link #isMetaLockTarget}), so a query plans on a private copy ({@link #copyForQuery}). A catalog table is
     * resolved per query already.
     */
    @Override
    public Table forQueryPlanning() {
        return isResourceMappingCatalog(getCatalogName()) ? copyForQuery() : this;
    }

    // Read-spec partition fields whose source is a top-level column of the read schema. A field on a dropped
    // column or on a field nested in a struct column has no StarRocks column, so it is not exposed (see
    // IcebergApiConverter#hasTopLevelPartitionSource). Time travel uses the targeted snapshot's spec (see
    // getReadSpec), so partition fields added by later spec evolution are not exposed; ordinary reads keep the
    // current spec.
    private List<PartitionField> readSchemaPartitionFields() {
        Schema schema = getReadSchema();
        return getReadSpec().fields().stream()
                .filter(field -> IcebergApiConverter.hasTopLevelPartitionSource(schema, field))
                .filter(IcebergApiConverter::isKnownPartitionTransform)
                .collect(Collectors.toList());
    }

    // The Iceberg schema this table instance is read with: the targeted snapshot's schema for a
    // time-travel read (bound via withReadMetadata), otherwise the current table schema.
    public Schema getReadSchema() {
        return readView != null ? readView.schema : getNativeTable().schema();
    }

    // The partition spec this table instance is read with. For a time-travel read this is derived
    // from the target snapshot's manifests: a single spec is the snapshot's partitioning; multiple
    // specs (mixed partitioning within the snapshot) are treated as unpartitioned so table-level
    // partition-metadata optimizations are disabled and correctness is preserved (scan planning still
    // uses each file's own spec). Ordinary reads use the current table spec.
    public PartitionSpec getReadSpec() {
        Map<Integer, PartitionSpec> specsById = readView != null ? readView.specsById : null;
        if (specsById == null) {
            return getNativeTable().spec();
        }
        if (specsById.size() == 1) {
            return specsById.values().iterator().next();
        }
        return PartitionSpec.unpartitioned();
    }

    // True when this is a time-travel read that pinned an explicit snapshot read view via
    // withReadMetadata. Lets callers tell a time-travel read (keep the snapshot schema/spec) from an
    // ordinary read of the current table state.
    public boolean isTimeTravelRead() {
        return readView != null;
    }

>>>>>>> 8213fd2 ([BugFix] Fix reading Iceberg tables partitioned by a nested field (#87108))
    @Override
    public TTableDescriptor toThrift(List<DescriptorTable.ReferencedPartitionInfo> partitions) {
        Preconditions.checkNotNull(partitions);

        TIcebergTable tIcebergTable = new TIcebergTable();
        tIcebergTable.setLocation(getNativeTable().location());

        List<TColumn> tColumns = Lists.newArrayList();
        for (Column column : getBaseSchema()) {
            tColumns.add(column.toThrift());
        }
        tIcebergTable.setColumns(tColumns);

        tIcebergTable.setIceberg_schema(IcebergApiConverter.getTIcebergSchema(nativeTable.schema()));
        tIcebergTable.setPartition_column_names(getPartitionColumnNames());
        if (comment == null || !comment.equals(EQUALITY_DELETE_TABLE_COMMENT)) {
            List<String> exprStr = IcebergApiConverter.toPartitionFields(nativeTable.spec(), true);
            List<Expr> partitionExprs = exprStr.stream()
                    .map(expr -> {
                        if (expr.startsWith(FeConstants.ICEBERG_TRANSFORM_EXPRESSION_PREFIX + "void")) {
                            return (Expr) new NullLiteral();
                        } else {
                            return ColumnIdExpr.fromSql(expr).getExpr();
                        }
                    }).collect(Collectors.toList());
            for (Expr expr : partitionExprs) {
                List<SlotRef> slotRefs = Lists.newArrayList();
                expr.collect(SlotRef.class, slotRefs);
                for (SlotRef slotRef : slotRefs) {
                    Boolean found = false;
                    for (int i = 0; !found && i < fullSchema.size(); i++) {
                        Column column = fullSchema.get(i);
                        if (column.getName().equalsIgnoreCase(slotRef.getColumnName())) {
                            found = true;
                            if (expr instanceof FunctionCallExpr) {
                                Type[] args;
                                if (((FunctionCallExpr) expr).getParams().exprs().size() == 2) {
                                    args = new Type[] {column.getType(), Type.INT};
                                    if (expr.getChild(1) instanceof IntLiteral) {
                                        expr.getChild(1).setType(Type.INT);
                                    } else {
                                        throw new SemanticException("Unsupported function call %s", expr.toString());
                                    }
                                } else if (((FunctionCallExpr) expr).getParams().exprs().size() == 1) {
                                    args = new Type[] {column.getType()};
                                } else {
                                    throw new SemanticException("Unsupported function call %s", expr.toString());
                                }
                                Function builtinFunction = Expr.getBuiltinFunction(
                                        ((FunctionCallExpr) expr).getFnName().getFunction(), 
                                                args, Function.CompareMode.IS_IDENTICAL);
                                ((FunctionCallExpr) expr).setFn(builtinFunction);
                                
                                if (((FunctionCallExpr) expr).getFnName().getFunction().equals(
                                        FeConstants.ICEBERG_TRANSFORM_EXPRESSION_PREFIX + "truncate")) {
                                    ((FunctionCallExpr) expr).setType(column.getType());
                                } else {
                                    ((FunctionCallExpr) expr).setType(builtinFunction.getReturnType());
                                }
                            }
                        }
                    }
                    if (!found) {
                        throw new StarRocksConnectorException("Cannot find column %s in table %s",
                                slotRef.getColumnName(), getTableIdentifier());
                    }
                }
            }
            List<TIcebergPartitionInfo> partitionInfos = Lists.newArrayList();
            for (int i = 0; i < partitionExprs.size(); i++) {
                TIcebergPartitionInfo partInfo = new TIcebergPartitionInfo();
                partInfo.setSource_column_name(nativeTable.schema()
                        .findColumnName(nativeTable.spec().fields().get(i).sourceId()));
                partInfo.setPartition_column_name(nativeTable.spec().fields().get(i).name());
                partInfo.setTransform_expr(nativeTable.spec().fields().get(i).transform().toString());
                partInfo.setPartition_expr(partitionExprs.get(i).treeToThrift());
                partitionInfos.add(partInfo);
            }
            tIcebergTable.setPartition_info(partitionInfos);
        }

        if (!partitions.isEmpty()) {
            TPartitionMap tPartitionMap = new TPartitionMap();
            for (int i = 0; i < partitions.size(); i++) {
                DescriptorTable.ReferencedPartitionInfo info = partitions.get(i);
                PartitionKey key = info.getKey();
                long partitionId = info.getId();
                THdfsPartition tPartition = new THdfsPartition();
                List<LiteralExpr> keys = key.getKeys();
                tPartition.setPartition_key_exprs(keys.stream().map(Expr::treeToThrift).collect(Collectors.toList()));
                tPartitionMap.putToPartitions(partitionId, tPartition);
            }

            // partition info may be very big, and it is the same in plan fragment send to every be.
            // extract and serialize it as a string, will get better performance(about 3x in test).
            try {
                TSerializer serializer = ConfigurableSerDesFactory.getTSerializer();
                byte[] bytes = serializer.serialize(tPartitionMap);
                byte[] compressedBytes = Util.compress(bytes);
                TCompressedPartitionMap tCompressedPartitionMap = new TCompressedPartitionMap();
                tCompressedPartitionMap.setOriginal_len(bytes.length);
                tCompressedPartitionMap.setCompressed_len(compressedBytes.length);
                tCompressedPartitionMap.setCompressed_serialized_partitions(Base64.getEncoder().encodeToString(compressedBytes));
                tIcebergTable.setCompressed_partitions(tCompressedPartitionMap);
            } catch (TException | IOException ignore) {
                tIcebergTable.setPartitions(tPartitionMap.getPartitions());
            }
        }

        SortOrder sortOrder = nativeTable.sortOrder();
        if (sortOrder != null && sortOrder.isSorted()) {
            // Check if we should skip sort_order for host-level sorting
            boolean shouldSkipSortOrder = false;
            ConnectContext context = ConnectContext.get();
            if (context != null) {
                ConnectorSinkSortScope sortScope = ConnectorSinkSortScope.fromName(
                        context.getSessionVariable().getConnectorSinkSortScope());
                // When using host-level sorting, FE ensures data is sorted before reaching BE,
                // so we don't need to pass sort_order to BE to avoid duplicate sorting
                if (sortScope == ConnectorSinkSortScope.NONE || sortScope == ConnectorSinkSortScope.HOST) {
                    shouldSkipSortOrder = true;
                }
            }

            if (!shouldSkipSortOrder) {
                TSortOrder tSortOrder = new TSortOrder();
                List<Integer> sortKeyIndexes = getSortKeyIndexes();
                for (int idx = 0; idx < sortKeyIndexes.size(); ++idx) {
                    int sortKeyIndex = sortKeyIndexes.get(idx);
                    SortField sortField = sortOrder.fields().get(idx);
                    if (!sortField.transform().isIdentity()) {
                        continue;
                    }
                    tSortOrder.addToSort_key_idxes(sortKeyIndex);
                    tSortOrder.addToIs_ascs(sortField.direction() == SortDirection.ASC);
                    tSortOrder.addToIs_null_firsts(sortField.nullOrder() == NullOrder.NULLS_FIRST);
                }
                tIcebergTable.setSort_order(tSortOrder);
            }
        }

        TTableDescriptor tTableDescriptor = new TTableDescriptor(id, TTableType.ICEBERG_TABLE,
                fullSchema.size(), 0, catalogTableName, catalogDBName);
        tTableDescriptor.setIcebergTable(tIcebergTable);
        return tTableDescriptor;
    }

    /**
     * Not a lock target, even when it lives in an internal database (ENGINE=ICEBERG from a resource). The data
     * is in the Iceberg catalog, and ALTER TABLE rejects the table, so its definition is never rewritten. What
     * a query does write -- the native table it loads, the metrics reporter, the partition caches, the
     * clearMetadata at the end -- goes to the per-query copy the analyzer swaps in ({@link #copyForQuery}),
     * never to the published object. Planning, which reaches the catalog for manifests and statistics, runs
     * without the lock.
     */
    @Override
    public boolean isMetaLockTarget() {
        return false;
    }

    @Override
    public boolean isSupported() {
        return true;
    }

    @Override
    public boolean supportInsert() {
        // for now, only support writing iceberg table with parquet file format
        return getNativeTable().properties().getOrDefault(DEFAULT_FILE_FORMAT, DEFAULT_FILE_FORMAT_DEFAULT)
                .equalsIgnoreCase(PARQUET_FORMAT);
    }

    @Override
    public boolean supportPreCollectMetadata() {
        return true;
    }

    @Override
    public boolean isTemporal() {
        return true;
    }

    @Override
    public int hashCode() {
        return com.google.common.base.Objects.hashCode(getCatalogName(), catalogDBName, getTableIdentifier());
    }

    @Override
    public boolean equals(Object other) {
        if (!(other instanceof IcebergTable)) {
            return false;
        }

        IcebergTable otherTable = (IcebergTable) other;
        String catalogName = getCatalogName();
        String tableIdentifier = getTableIdentifier();
        return Objects.equal(catalogName, otherTable.getCatalogName()) &&
                Objects.equal(catalogDBName, otherTable.catalogDBName) &&
                Objects.equal(tableIdentifier, otherTable.getTableIdentifier());
    }

    public void setIcebergMetricsReporter(IcebergMetricsReporter reporter) {
        this.metricsReporter = reporter;
    }

    public IcebergMetricsReporter getIcebergMetricsReporter() {
        return metricsReporter;
    }
    
    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {
        private long id;
        private String srTableName;
        private String catalogName;
        private String resourceName;
        private String catalogDBName;
        private String catalogTableName;

        private String comment;
        private List<Column> fullSchema;
        private Map<String, String> icebergProperties;
        private org.apache.iceberg.Table nativeTable;

        public Builder() {
        }

        public Builder setId(long id) {
            this.id = id;
            return this;
        }

        public Builder setSrTableName(String srTableName) {
            this.srTableName = srTableName;
            return this;
        }

        public Builder setCatalogName(String catalogName) {
            this.catalogName = catalogName;
            return this;
        }

        public Builder setComment(String comment) {
            this.comment = comment;
            return this;
        }

        public Builder setResourceName(String resourceName) {
            this.resourceName = resourceName;
            return this;
        }

        public Builder setCatalogDBName(String catalogDbName) {
            this.catalogDBName = catalogDbName;
            return this;
        }

        public Builder setCatalogTableName(String catalogTableName) {
            this.catalogTableName = catalogTableName;
            return this;
        }

        public Builder setFullSchema(List<Column> fullSchema) {
            this.fullSchema = fullSchema;
            return this;
        }

        public Builder setIcebergProperties(Map<String, String> icebergProperties) {
            this.icebergProperties = icebergProperties;
            return this;
        }

        public Builder setNativeTable(org.apache.iceberg.Table nativeTable) {
            this.nativeTable = nativeTable;
            return this;
        }

        public IcebergTable build() {
            return new IcebergTable(id, srTableName, catalogName, resourceName, catalogDBName, catalogTableName,
                    comment, fullSchema, nativeTable, icebergProperties);
        }
    }
}
