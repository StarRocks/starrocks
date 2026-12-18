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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.BiMap;
import com.google.common.collect.HashBiMap;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.catalog.PartitionKey;
import com.starrocks.catalog.Table;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.Pair;
import com.starrocks.common.profile.Timer;
import com.starrocks.common.profile.Tracers;
import com.starrocks.common.util.TimeUtils;
import com.starrocks.connector.BucketProperty;
import com.starrocks.connector.ConnectorScanRangeSource;
import com.starrocks.connector.PartitionUtil;
import com.starrocks.connector.RemoteFileInfo;
import com.starrocks.connector.RemoteFileInfoSource;
import com.starrocks.connector.ScanRuntimeFilterSummaries;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.planner.PartitionIdGenerator;
import com.starrocks.planner.SlotDescriptor;
import com.starrocks.planner.SlotId;
import com.starrocks.planner.TupleDescriptor;
import com.starrocks.planner.expression.ExprToThrift;
import com.starrocks.proto.PScanRuntimeFilterSummary;
import com.starrocks.qe.SessionVariable;
import com.starrocks.sql.ast.expression.LiteralExpr;
import com.starrocks.sql.ast.expression.LiteralExprFactory;
import com.starrocks.sql.ast.expression.NullLiteral;
import com.starrocks.sql.ast.expression.VarBinaryLiteral;
import com.starrocks.thrift.TExpr;
import com.starrocks.thrift.TExprMinMaxValue;
import com.starrocks.thrift.THdfsPartition;
import com.starrocks.thrift.THdfsScanRange;
import com.starrocks.thrift.TIcebergDeleteFile;
import com.starrocks.thrift.TIcebergFileContent;
import com.starrocks.thrift.TNetworkAddress;
import com.starrocks.thrift.TParquetEncryptionInfo;
import com.starrocks.thrift.TScanRange;
import com.starrocks.thrift.TScanRangeLocation;
import com.starrocks.thrift.TScanRangeLocations;
import com.starrocks.type.IntegerType;
import com.starrocks.type.PrimitiveType;
import com.starrocks.type.StringType;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.encryption.EncryptionManager;
import org.apache.iceberg.encryption.PlaintextEncryptionManager;
import org.apache.iceberg.encryption.StarRocksKeyMetadata;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.ByteBuffers;
import org.apache.iceberg.util.ContentFileUtil;
import org.apache.iceberg.util.StructLikeWrapper;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

import static com.starrocks.catalog.IcebergTable.DATA_SEQUENCE_NUMBER;
import static com.starrocks.catalog.IcebergTable.FILE_PATH;
import static com.starrocks.catalog.IcebergTable.LAST_UPDATED_SEQUENCE_NUMBER;
import static com.starrocks.catalog.IcebergTable.PARTITION_KEY;
import static com.starrocks.catalog.IcebergTable.ROW_ID;
import static com.starrocks.catalog.IcebergTable.SPEC_ID;
import static com.starrocks.common.profile.Tracers.Module.EXTERNAL;
import static com.starrocks.connector.iceberg.IcebergUtil.checkFileFormatSupportedDelete;

public class IcebergConnectorScanRangeSource extends ConnectorScanRangeSource {
    private static final Logger LOG = LogManager.getLogger(IcebergConnectorScanRangeSource.class);
    private static final long CLOSE_WARN_DELAY_SECONDS = 60;

    private final IcebergTable table;
    private final TupleDescriptor desc;
    private final IcebergMORParams morParams;
    private final Optional<List<BucketProperty>> bucketProperties;
    private final RemoteFileInfoSource remoteFileInfoSource;
    // The first pull of the source, started on another thread by startPlanningAhead(); waited for before any use.
    private volatile IcebergPlanningAhead planningAhead;

    // specId, StructLikeWrapper -> partitionId
    private final Map<Pair<Integer, StructLikeWrapper>, Long> partitionKeyToId = Maps.newHashMap();
    // specId, identity partition values -> partitionId. The PartitionKey holds identity fields only, so the files
    // of one identity partition share it however many bucket(N) or other transform values they span.
    private final Map<Pair<Integer, List<Object>>, Long> identityValuesToId = Maps.newHashMap();
    // spec_id -> wrapper whose comparator is reused by copyFor(); forType() builds a new comparator on each call
    private final Map<Integer, StructLikeWrapper> partitionWrapperCache = Maps.newHashMap();
    // spec id -> the spec the scan's tasks are bound to
    private final Map<Integer, PartitionSpec> specCache = Maps.newHashMap();
    // partitionId -> partition value sent with the scan ranges, shared by every file of the partition
    private final Map<Long, THdfsPartition> partitionValues = Maps.newHashMap();

    // spec_id -> Map(partition_field_index_in_partitionSpec, PartitionField)
    private final Map<Integer, BiMap<Integer, PartitionField>> indexToFieldCache = Maps.newHashMap();

    // spec_id -> partitionSlotIds
    private final Map<Integer, List<Integer>> partitionSlotIdsCache = Maps.newHashMap();

    // spec_id -> partitionFieldIndexes
    private final Map<Integer, List<Integer>> indexesCache = Maps.newHashMap();
    private final Set<String> seenEqDeleteFiles = new HashSet<>();
    private final List<Integer> extendedColumnSlotIds = new ArrayList<>();
    // index -> field pos & bucket num
    private final List<Pair<Integer, Integer>> bucketInfo = new ArrayList<>();

    private final Set<DataFile> scannedDataFiles;
    private final Set<DeleteFile> appliedPosDeleteFiles;
    private final Set<DeleteFile> appliedEqualDeleteFiles;
    private final boolean recordScanFiles;
    private final boolean useMinMaxOpt;
    private final PartitionIdGenerator partitionIdGenerator;
    private final boolean usedForDelete;
    private Set<String> runtimeFilterPruningColumns = Set.of();
    // Slots probed by a join runtime filter. Each data file carries its bounds of these slots, so the BE
    // can skip the whole file once the filter has arrived, before opening it.
    private Set<Integer> runtimeFilterProbeSlotIds = Set.of();
    // the runtime filters the BEs report to have arrived at this scan, which skip the files no row of which passes
    // files a call of getSourceOutputs(maxSize) may skip by runtime filters, per scan range it may return
    @VisibleForTesting
    static final int RUNTIME_FILTER_SKIPS_PER_OUTPUT = 16;
    private final ScanRuntimeFilterSummaries runtimeFilterSummaries = new ScanRuntimeFilterSummaries();
    /**
     * Iceberg field id of each column counted by a rewritten COUNT(col), keyed by its slot id.
     */
    private final Map<Integer, Integer> countedFieldIdBySlot;

    public IcebergConnectorScanRangeSource(IcebergTable table,
                                           RemoteFileInfoSource remoteFileInfoSource,
                                           IcebergMORParams morParams,
                                           TupleDescriptor desc,
                                           Optional<List<BucketProperty>> bucketProperties,
                                           PartitionIdGenerator partitionIdGenerator,
                                           boolean recordScanFiles,
                                           boolean useMinMaxOpt) {
        this(table, remoteFileInfoSource, morParams, desc, bucketProperties, partitionIdGenerator, recordScanFiles,
                useMinMaxOpt, false);
    }

    public IcebergConnectorScanRangeSource(IcebergTable table,
                                           RemoteFileInfoSource remoteFileInfoSource,
                                           IcebergMORParams morParams,
                                           TupleDescriptor desc,
                                           Optional<List<BucketProperty>> bucketProperties,
                                           PartitionIdGenerator partitionIdGenerator,
                                           boolean recordScanFiles,
                                           boolean useMinMaxOpt,
                                           boolean usedForDelete) {
        this(table, remoteFileInfoSource, morParams, desc, bucketProperties, partitionIdGenerator, recordScanFiles,
                useMinMaxOpt, usedForDelete, List.of());
    }

    /**
     * @param countedSlots slots of the columns counted by a rewritten COUNT(col), whose per-file null counts each
     *                     scan range carries so the backend can answer the count without reading the file
     */
    public IcebergConnectorScanRangeSource(IcebergTable table,
                                           RemoteFileInfoSource remoteFileInfoSource,
                                           IcebergMORParams morParams,
                                           TupleDescriptor desc,
                                           Optional<List<BucketProperty>> bucketProperties,
                                           PartitionIdGenerator partitionIdGenerator,
                                           boolean recordScanFiles,
                                           boolean useMinMaxOpt,
                                           boolean usedForDelete,
                                           List<SlotDescriptor> countedSlots) {
        this.table = table;
        this.remoteFileInfoSource = remoteFileInfoSource;
        this.morParams = morParams;
        this.desc = desc;
        this.bucketProperties = bucketProperties;
        initBucketInfo();
        this.recordScanFiles = recordScanFiles;
        this.scannedDataFiles = new HashSet<>();
        this.appliedPosDeleteFiles = new HashSet<>();
        this.appliedEqualDeleteFiles = new HashSet<>();
        this.partitionIdGenerator = partitionIdGenerator;
        this.useMinMaxOpt = useMinMaxOpt;
        this.usedForDelete = usedForDelete;
        this.countedFieldIdBySlot = countedFieldIds(countedSlots);
    }

    /**
     * Resolves counted columns against the read schema, the schema their names come from, so a time-travel
     * read looks up the field ids of the snapshot it reads.
     */
    private Map<Integer, Integer> countedFieldIds(List<SlotDescriptor> countedSlots) {
        Map<Integer, Integer> fieldIds = new HashMap<>();
        for (SlotDescriptor slot : countedSlots) {
            Types.NestedField field = table.getReadSchema().findField(slot.getColumn().getName());
            if (field != null) {
                fieldIds.put(slot.getId().asInt(), field.fieldId());
            }
        }
        return fieldIds;
    }

    public void clearScannedFiles() {
        this.scannedDataFiles.clear();
        this.appliedPosDeleteFiles.clear();
        this.appliedEqualDeleteFiles.clear();
    }

    /**
     * Starts the file planning of this scan on another thread, so that it overlaps the planning of the other scans
     * of the query. Every later use of the source first waits for it.
     */
    public void startPlanningAhead() {
        if (planningAhead == null) {
            // published before it is scheduled, so a concurrent close always finds it and waits for the pull
            IcebergPlanningAhead ahead = IcebergPlanningAhead.create(remoteFileInfoSource);
            planningAhead = ahead;
            ahead.submit();
        }
    }

    // The handle stays published until the pull ahead has finished, so a concurrent close (query cancellation)
    // also waits for it instead of closing the source under the pull.
    private void awaitPlanningAhead() {
        IcebergPlanningAhead ahead = planningAhead;
        if (ahead != null) {
            ahead.await();
            planningAhead = null;
        }
    }

    @Override
    public boolean sourceHasMoreOutput() {
        try (Timer ignored = Tracers.watchScope(EXTERNAL, "ICEBERG.hasMoreOutput")) {
            awaitPlanningAhead();
            return remoteFileInfoSource.hasMoreOutput();
        }
    }

    @Override
    public void close() {
        try {
            awaitPlanningAhead();
        } catch (RuntimeException e) {
            LOG.warn("Iceberg planning ahead failed before close", e);
        }
        AtomicBoolean finished = new AtomicBoolean(false);
        CompletableFuture.delayedExecutor(CLOSE_WARN_DELAY_SECONDS, TimeUnit.SECONDS).execute(() -> {
            if (!finished.get()) {
                LOG.warn("Iceberg remote file info source close is still running after {} seconds, "
                                + "table: {}.{}, remoteFileInfoSource: {}",
                        CLOSE_WARN_DELAY_SECONDS, table.getCatalogDBName(), table.getCatalogTableName(),
                        remoteFileInfoSource.getClass().getName());
            }
        });
        try {
            remoteFileInfoSource.close();
        } catch (Exception e) {
            LOG.warn("close RemoteFileInfoSource failed", e);
        } finally {
            finished.set(true);
        }
    }

    private boolean readsRowLineage() {
        return desc != null && desc.getSlots().stream().map(slot -> slot.getColumn().getName())
                .anyMatch(name -> name.equalsIgnoreCase(ROW_ID) || name.equalsIgnoreCase(LAST_UPDATED_SEQUENCE_NUMBER));
    }

    @Override
    public List<TScanRangeLocations> getSourceOutputs(int maxSize) {
        try (Timer ignored = Tracers.watchScope(EXTERNAL, "ICEBERG.getScanFiles")) {
            List<TScanRangeLocations> res = new ArrayList<>();
            // Files skipped by runtime filters build no scan range, so they do not count against `maxSize`; cap them
            // too, or one call could list most of the table while the shared deployer waits for it. An empty result
            // with more output left is a normal round (the BE gets an empty range with has_more).
            long skipBudget = (long) maxSize * RUNTIME_FILTER_SKIPS_PER_OUTPUT;
            long skipped = 0;
            while (hasMoreOutput() && res.size() < maxSize && skipped < skipBudget) {
                RemoteFileInfo remoteFileInfo = remoteFileInfoSource.getOutput();
                IcebergRemoteFileInfo icebergRemoteFileInfo = remoteFileInfo.cast();
                FileScanTask fileScanTask = icebergRemoteFileInfo.getFileScanTask();
                checkFileFormatSupportedDelete(fileScanTask, usedForDelete, usedForDelete && readsRowLineage());
                // A data file no row of which passes a reported runtime filter would be skipped by the BE before it is
                // opened (ScanRangesPrunedByFileStats); skip it here, before its scan ranges are built and shipped.
                if (!usedForDelete && !recordScanFiles &&
                        morParams.getScanTaskType() != IcebergMORParams.ScanTaskType.EQ_DELETE &&
                        isSkippedByRuntimeFilter(fileScanTask)) {
                    runtimeFilterSummaries.onFileSkipped();
                    skipped++;
                    continue;
                }
                runtimeFilterSummaries.onFileListed();
                res.addAll(toScanRanges(fileScanTask));
                if (recordScanFiles) {
                    scannedDataFiles.add(fileScanTask.file());
                    for (DeleteFile del : fileScanTask.deletes()) {
                        if (del.content() == FileContent.POSITION_DELETES) {
                            appliedPosDeleteFiles.add(del);
                        } else if (del.content() == FileContent.EQUALITY_DELETES) {
                            appliedEqualDeleteFiles.add(del);
                        }
                    }
                }
            }
            return res;
        }
    }

    // Note: unlike getSourceOutputs(), this path does not call addPartition(), so scan_lake_partition_num_limit is
    // never enforced here. This is intentional - it's only used by compaction (OPTIMIZE TABLE), not by user SELECTs.
    public List<FileScanTask> getSourceFileScanOutputs(int maxSize, IcebergRewriteFileSelector selector) {
        try (Timer ignored = Tracers.watchScope(EXTERNAL, "ICEBERG.getScanFiles")) {
            List<FileScanTask> res = new ArrayList<>();
            while (hasMoreOutput() && res.size() < maxSize) {
                RemoteFileInfo remoteFileInfo = remoteFileInfoSource.getOutput();
                IcebergRemoteFileInfo icebergRemoteFileInfo = remoteFileInfo.cast();
                FileScanTask fileScanTask = icebergRemoteFileInfo.getFileScanTask();
                if (selector.shouldRewrite(fileScanTask)) {
                    res.add(fileScanTask);
                }
            }
            return res;
        }
    }

    private void initBucketInfo() {
        if (bucketProperties.isPresent()) {
            List<PartitionField> fields = table.getNativeTable().spec().fields();
            for (BucketProperty bucket : bucketProperties.get()) {
                // Match the partition field by its source column id and bucket count: the field name is not
                // always <column>_bucket (a renamed source column keeps the old field name, or the name was set
                // explicitly), and one column can have several bucket transforms with different counts.
                Types.NestedField source = table.getReadSchema().findField(bucket.getColumn().getName());
                String transform = "bucket[" + bucket.getBucketNum() + "]";
                for (int i = 0; source != null && i < fields.size(); i++) {
                    if (fields.get(i).sourceId() == source.fieldId()
                            && fields.get(i).transform().toString().equals(transform)) {
                        bucketInfo.add(new Pair<>(i, bucket.getBucketNum()));
                        break;
                    }
                }
            }
        }
    }

    protected List<TScanRangeLocations> toScanRanges(FileScanTask fileScanTask) {
        long partitionId;
        try {
            partitionId = addPartition(fileScanTask);
        } catch (AnalysisException e) {
            throw new StarRocksConnectorException("add scan range partition failed", e);
        }

        try {
            if (morParams.getScanTaskType() != IcebergMORParams.ScanTaskType.EQ_DELETE) {
                return buildScanRanges(fileScanTask, partitionId);
            } else {
                return buildDeleteFileScanRanges(fileScanTask, partitionId);
            }
        } catch (StarRocksConnectorException e) {
            throw e;
        } catch (Exception e) {
            LOG.error("build scan range failed", e);
            throw new StarRocksConnectorException("build scan range failed", e);
        }
    }

    private List<TScanRangeLocations> buildScanRanges(FileScanTask task, Long partitionId) throws AnalysisException {
        THdfsScanRange hdfsScanRange = buildScanRange(task, task.file(), partitionId);

        List<TIcebergDeleteFile> posDeleteFiles = new ArrayList<>();
        for (DeleteFile deleteFile : task.deletes()) {
            FileContent content = deleteFile.content();
            if (content == FileContent.EQUALITY_DELETES) {
                continue;
            }

            if (ContentFileUtil.isDV(deleteFile)) {
                throw new StarRocksConnectorException(
                        "Iceberg V3 Deletion Vectors are not supported. " +
                        "Table contains deletion vector file: " + deleteFile.path());
            }

            TIcebergDeleteFile target = new TIcebergDeleteFile();
            target.setFull_path(deleteFile.path().toString());
            target.setFile_content(TIcebergFileContent.POSITION_DELETES);
            target.setLength(deleteFile.fileSizeInBytes());
            if (deleteFile.format() == FileFormat.PARQUET || deleteFile.format() == FileFormat.ORC) {
                // a position delete file may have another format than its data file (write.delete.format.default)
                target.setFile_format(IcebergApiConverter.getHdfsFileFormat(deleteFile.format()).toThrift());
                if (referencesOnlyDataFile(deleteFile, task.file())) {
                    target.setReferences_only_data_file(true);
                }
            }
            // A position-delete file in an encrypted table is itself encrypted, with its own
            // per-file key. It cannot reuse the data file's key, so carry its key material
            // separately or the BE has no way to open it.
            if (deleteFile.keyMetadata() != null && deleteFile.keyMetadata().remaining() > 0) {
                TParquetEncryptionInfo deleteEncInfo = buildEncryptionInfo(deleteFile);
                if (deleteEncInfo != null) {
                    target.setParquet_encryption_info(deleteEncInfo);
                }
            }
            posDeleteFiles.add(target);
        }

        if (!posDeleteFiles.isEmpty()) {
            hdfsScanRange.setDelete_files(posDeleteFiles);
        }

        return Lists.newArrayList(buildTScanRangeLocations(hdfsScanRange));
    }

    // True when every row of a position delete file references dataFile: the file says so
    // (referenced_data_file), or the lower and upper bounds of its file_path column are both
    // dataFile's path. A truncated bound never equals the full path.
    @VisibleForTesting
    static boolean referencesOnlyDataFile(DeleteFile deleteFile, DataFile dataFile) {
        String dataFilePath = dataFile.path().toString();
        if (deleteFile.referencedDataFile() != null) {
            return deleteFile.referencedDataFile().equals(dataFilePath);
        }
        if (deleteFile.lowerBounds() == null || deleteFile.upperBounds() == null) {
            return false;
        }
        int filePathId = MetadataColumns.DELETE_FILE_PATH.fieldId();
        ByteBuffer lower = deleteFile.lowerBounds().get(filePathId);
        ByteBuffer upper = deleteFile.upperBounds().get(filePathId);
        if (lower == null || !lower.equals(upper)) {
            return false;
        }
        return dataFilePath.equals(Conversions.fromByteBuffer(Types.StringType.get(), lower.duplicate()).toString());
    }

    private List<TScanRangeLocations> buildDeleteFileScanRanges(FileScanTask task, Long partitionId) throws AnalysisException {
        List<TScanRangeLocations> res = new ArrayList<>();
        for (DeleteFile file : task.deletes()) {
            if (file.content() != FileContent.EQUALITY_DELETES) {
                continue;
            }
            // each equality-id group has its own delete scan; a file of another group would be read with its
            // missing key columns filled with NULL and match rows whose key is NULL
            if (!file.equalityFieldIds().equals(morParams.getEqualityIds())) {
                continue;
            }

            if (!seenEqDeleteFiles.contains(file.path().toString())) {
                checkRuntimeFilterPruningColumns(task, file);
                THdfsScanRange hdfsScanRange = buildScanRange(task, file, partitionId);
                res.add(buildTScanRangeLocations(hdfsScanRange));
                seenEqDeleteFiles.add(file.path().toString());
            }
        }
        return res;
    }

    public void setRuntimeFilterPruningColumns(Set<String> runtimeFilterPruningColumns) {
        this.runtimeFilterPruningColumns = runtimeFilterPruningColumns;
    }

    public void setRuntimeFilterProbeSlotIds(Set<Integer> runtimeFilterProbeSlotIds) {
        this.runtimeFilterProbeSlotIds = runtimeFilterProbeSlotIds;
    }

    public void setRuntimeFilterFileSkipEnabled(boolean enabled) {
        runtimeFilterSummaries.setEnabled(enabled);
    }

    public void addRuntimeFilterSummary(PScanRuntimeFilterSummary summary) {
        runtimeFilterSummaries.add(summary, desc, runtimeFilterProbeSlotIds);
    }

    // Whether no row of the data file can pass a reported runtime filter. A slot that is an identity partition column
    // of the file's spec takes the partition value, exact; any other the file bounds of the column, the ones sent to
    // the BE for its own pruning (a timestamp with time zone widened to surely cover the file in the session time
    // zone) or, for a string, the Iceberg bounds, which contain every value even when truncated.
    @VisibleForTesting
    boolean isSkippedByRuntimeFilter(FileScanTask task) {
        if (!runtimeFilterSummaries.isActive()) {
            return false;
        }
        DataFile file = task.file();
        Schema schema = table.getReadSchema();
        PartitionSpec spec = specCache.computeIfAbsent(file.specId(), ignore -> task.spec());
        Map<Integer, ScanRuntimeFilterSummaries.ValueBounds> bounds = new HashMap<>();
        List<SlotDescriptor> columnBoundSlots = new ArrayList<>();
        for (SlotDescriptor slot : runtimeFilterSummaries.getSlots()) {
            Types.NestedField field = schema.findField(slot.getColumn().getName());
            if (field == null) {
                continue;
            }
            ScanRuntimeFilterSummaries.ValueBounds partitionBounds = identityPartitionBounds(spec, file.partition(), field);
            if (partitionBounds != null) {
                bounds.put(slot.getId().asInt(), partitionBounds);
            } else {
                columnBoundSlots.add(slot);
            }
        }
        if (!columnBoundSlots.isEmpty() && file.lowerBounds() != null && file.upperBounds() != null &&
                file.nullValueCounts() != null && file.valueCounts() != null) {
            Map<Integer, TExprMinMaxValue> numeric = IcebergUtil.toThriftMinMaxValueBySlots(schema, file.lowerBounds(),
                    file.upperBounds(), file.nullValueCounts(), file.valueCounts(), columnBoundSlots, true);
            for (SlotDescriptor slot : columnBoundSlots) {
                int slotId = slot.getId().asInt();
                ScanRuntimeFilterSummaries.ValueBounds value = slot.getType().getPrimitiveType() == PrimitiveType.VARCHAR
                        ? stringColumnBounds(file, schema.findField(slot.getColumn().getName()))
                        : ScanRuntimeFilterSummaries.ValueBounds.fromThrift(numeric.get(slotId));
                if (value != null) {
                    bounds.put(slotId, value);
                }
            }
        }
        return runtimeFilterSummaries.skips(bounds);
    }

    // The value of an identity partition column: every row of the file has it (a scan reads it from the partition
    // metadata). Null for a column that is not one, or of a type without a filter encoding here.
    @VisibleForTesting
    static ScanRuntimeFilterSummaries.ValueBounds identityPartitionBounds(PartitionSpec spec, StructLike partition,
                                                                         Types.NestedField field) {
        List<PartitionField> fields = spec.fields();
        for (int i = 0; i < fields.size(); i++) {
            PartitionField partitionField = fields.get(i);
            if (partitionField.sourceId() != field.fieldId() || !partitionField.transform().isIdentity()) {
                continue;
            }
            Object value = partition.get(i, Object.class);
            if (value == null) {
                return ScanRuntimeFilterSummaries.ValueBounds.onlyNulls();
            }
            switch (field.type().typeId()) {
                case INTEGER:
                case DATE:
                    return ScanRuntimeFilterSummaries.ValueBounds.ofLongs((Integer) value, (Integer) value, false);
                case LONG:
                    return ScanRuntimeFilterSummaries.ValueBounds.ofLongs((Long) value, (Long) value, false);
                case TIMESTAMP:
                    // a timestamp with time zone is read in the session time zone
                    if (((Types.TimestampType) field.type()).shouldAdjustToUTC()) {
                        return null;
                    }
                    return ScanRuntimeFilterSummaries.ValueBounds.ofLongs((Long) value, (Long) value, false);
                case STRING:
                    byte[] bytes = value.toString().getBytes(StandardCharsets.UTF_8);
                    return ScanRuntimeFilterSummaries.ValueBounds.ofBytes(bytes, bytes, false);
                default:
                    return null;
            }
        }
        return null;
    }

    // The Iceberg bounds of a string column: UTF-8, a truncated lower bound a prefix and a truncated upper bound
    // incremented, so both contain every value in the order of UTF-8 bytes. A file of only nulls is kept, as the BE
    // keeps it.
    private static ScanRuntimeFilterSummaries.ValueBounds stringColumnBounds(DataFile file, Types.NestedField field) {
        if (field == null || field.type().typeId() != Type.TypeID.STRING) {
            return null;
        }
        int id = field.fieldId();
        Long nulls = file.nullValueCounts().get(id);
        Long values = file.valueCounts().get(id);
        ByteBuffer lower = file.lowerBounds().get(id);
        ByteBuffer upper = file.upperBounds().get(id);
        if (nulls == null || values == null) {
            return null;
        }
        if (values.equals(nulls)) {
            return ScanRuntimeFilterSummaries.ValueBounds.onlyNulls();
        }
        if (lower == null || upper == null) {
            return null;
        }
        return ScanRuntimeFilterSummaries.ValueBounds.ofBytes(ByteBuffers.toByteArray(lower),
                ByteBuffers.toByteArray(upper), nulls > 0);
    }

    // A runtime-filter pruning column of the delete scan takes the delete file's identity partition value, which
    // only a partition-scoped delete of the data file's own spec has. Any other delete file would get a wrong value
    // and silently stop deleting rows, so fail the query instead.
    private void checkRuntimeFilterPruningColumns(FileScanTask task, DeleteFile file) {
        if (runtimeFilterPruningColumns.isEmpty()) {
            return;
        }
        List<Integer> identitySlotIds = partitionSlotIdsCache.get(file.specId());
        boolean valid = file.specId() == task.spec().specId() && !task.spec().isUnpartitioned() &&
                identitySlotIds != null && runtimeFilterPruningColumns.stream()
                        .map(desc::getColumnSlot)
                        .allMatch(slot -> slot != null && identitySlotIds.contains(slot.getId().asInt()));
        if (!valid) {
            throw new StarRocksConnectorException("Equality delete file %s cannot be pruned by runtime filters on %s. " +
                    "You can execute `set %s = false` then rerun it", file.location(), runtimeFilterPruningColumns,
                    SessionVariable.ENABLE_ICEBERG_EQ_DELETE_RUNTIME_FILTER_PRUNING);
        }
    }

    protected THdfsScanRange buildScanRange(FileScanTask task, ContentFile<?> file, Long partitionId) throws AnalysisException {
        THdfsScanRange hdfsScanRange = new THdfsScanRange();
        String filePath = file.path().toString();
        String tableLocation = table.getTableLocation();
        if (isFileUnderTableLocation(filePath, tableLocation)) {
            hdfsScanRange.setRelative_path(buildRelativePath(filePath, tableLocation));
        } else {
            hdfsScanRange.setFull_path(filePath);
        }

        hdfsScanRange.setOffset(file.content() == FileContent.DATA ? task.start() : 0);
        hdfsScanRange.setLength(file.content() == FileContent.DATA ? task.length() : file.fileSizeInBytes());

        boolean isFirstSplit = (hdfsScanRange.getOffset() == 0);
        // But sometimes first task offset is 4. For example, the first four bytes are magic bytes in parquet file.
        if (file.splitOffsets() != null && !file.splitOffsets().isEmpty()) {
            isFirstSplit |= (file.splitOffsets().get(0) == hdfsScanRange.getOffset());
        }

        // An identity partition column takes its value from the partition metadata, as in Spark and Trino: a data file
        // may not store it (e.g. a migrated Hive file), and the spec resolves such a missing column to the partition
        // value. enable_iceberg_identity_column_optimize no longer turns this off.
        if (partitionSlotIdsCache.containsKey(file.specId())) {
            hdfsScanRange.setPartition_id(partitionId);
            hdfsScanRange.setIdentity_partition_slot_ids(partitionSlotIdsCache.get(file.specId()));
        } else {
            hdfsScanRange.setPartition_id(-1);
        }

        hdfsScanRange.setFile_length(file.fileSizeInBytes());
        // Iceberg data file cannot be overwritten
        hdfsScanRange.setModification_time(0);
        hdfsScanRange.setFile_format(IcebergApiConverter.getHdfsFileFormat(file.format()).toThrift());

        hdfsScanRange.setPartition_value(partitionValues.get(partitionId));
        hdfsScanRange.setTable_id(table.getId());

        // fill extended column value
        List<SlotDescriptor> slots = desc.getSlots();
        Map<Integer, TExpr> extendedColumns = new HashMap<>();
        Long firstRowId = task.file() == null ? null : task.file().firstRowId();
        Long dataSequenceNumber = file.dataSequenceNumber();
        for (SlotDescriptor slot : slots) {
            String name = slot.getColumn().getName();
            // _row_id is handled as a reserved field in BE (not an extended column).
            // It is computed as firstRowId + row_position, or read from the physical Parquet column
            // if present (after compaction).
            if (name.equalsIgnoreCase(ROW_ID)) {
                continue;
            }
            if (name.equalsIgnoreCase("_row_source_id") || name.equalsIgnoreCase("_scan_range_id")) {
                continue;
            }
            LiteralExpr value;
            if (name.equalsIgnoreCase(DATA_SEQUENCE_NUMBER)) {
                value = dataSequenceNumber == null ? new NullLiteral()
                        : LiteralExprFactory.create(String.valueOf(dataSequenceNumber), IntegerType.BIGINT);
                setExtendedColumns(slot, extendedColumns, value);
            } else if (name.equalsIgnoreCase(LAST_UPDATED_SEQUENCE_NUMBER)) {
                value = dataSequenceNumber == null ? new NullLiteral()
                        : LiteralExprFactory.create(String.valueOf(dataSequenceNumber), IntegerType.BIGINT);
                setExtendedColumns(slot, extendedColumns, value, false);
            } else if (name.equalsIgnoreCase(SPEC_ID)) {
                value = LiteralExprFactory.create(String.valueOf(file.specId()), IntegerType.INT);
                setExtendedColumns(slot, extendedColumns, value);
            } else if (isPartitionKeyColumn(name, table.getNativeTable().schema())) {
                String partitionKey = buildPartitionKey(table.getNativeTable().specs().get(file.specId()), file.partition());
                value = partitionKey == null ? new NullLiteral()
                        : LiteralExprFactory.create(partitionKey, StringType.STRING);
                setExtendedColumns(slot, extendedColumns, value);
            } else if (name.equalsIgnoreCase(FILE_PATH)) {
                value = LiteralExprFactory.create(file.location(), StringType.STRING);
                setExtendedColumns(slot, extendedColumns, value);
            }
        }

        if (bucketProperties.isPresent()) {
            hdfsScanRange.setBucket_id(extractBucketId(task));
        }

        hdfsScanRange.setExtended_columns(extendedColumns);
        hdfsScanRange.setRecord_count(file.recordCount());
        hdfsScanRange.setIs_first_split(isFirstSplit);

        if (!countedFieldIdBySlot.isEmpty()) {
            hdfsScanRange.setNull_value_counts(nullValueCountsBySlot(file));
        }

        // min/max values: all slots for the min/max optimization, else the runtime filter probe slots, which the
        // BE compares with the arrived filters to skip the file (it fills column values only under min/max opt).
        // Bounds only for skipping widen a timestamp with time zone to surely cover the file in the session zone.
        List<SlotDescriptor> minMaxSlots = useMinMaxOpt ? slots
                : slots.stream().filter(slot -> runtimeFilterProbeSlotIds.contains(slot.getId().asInt())).toList();
        if (!minMaxSlots.isEmpty() && file.nullValueCounts() != null && file.valueCounts() != null) {
            // the read schema: the slots, the requested statistics and the field ids are all bound to it
            Map<Integer, TExprMinMaxValue> tExprMinMaxValueMap = IcebergUtil.toThriftMinMaxValueBySlots(
                    table.getReadSchema(), file.lowerBounds(), file.upperBounds(),
                    file.nullValueCounts(), file.valueCounts(), minMaxSlots, !useMinMaxOpt);
            hdfsScanRange.setMin_max_values(tExprMinMaxValueMap);
        }

        if (firstRowId != null) {
            hdfsScanRange.setFirst_row_id(firstRowId);
        }

        // Table-level gate FIRST, unconditionally. It must not sit inside the key-metadata branch
        // below: the case it exists to catch is a table that declares encryption while the catalog
        // supplies a plaintext manager, and such a table's files are written WITHOUT key metadata --
        // so they would skip the branch and be served silently, which is the exact fail-open the
        // gate is for.
        IcebergEncryption.checkReadSupported(table.getNativeTable(), table.getName());

        // Attach encryption info if the file has key metadata (encrypted file)
        if (file.keyMetadata() != null && file.keyMetadata().remaining() > 0) {
            TParquetEncryptionInfo encInfo = buildEncryptionInfo(file);
            if (encInfo != null) {
                hdfsScanRange.setParquet_encryption_info(encInfo);
            }
        }

        return hdfsScanRange;
    }

    // A real table column of the same name is read from the file; only the column the equality delete rewrite
    // adds is filled with the partition key.
    static boolean isPartitionKeyColumn(String name, Schema schema) {
        return name.equalsIgnoreCase(PARTITION_KEY) && schema.caseInsensitiveFindField(PARTITION_KEY) == null;
    }

    /**
     * Encodes the spec id and partition values of a file, so that a data file and a partitioned equality delete
     * file get the same key exactly when the delete applies to the data file by partition. Returns null for an
     * unpartitioned spec: such deletes are global.
     */
    static String buildPartitionKey(PartitionSpec spec, StructLike partition) {
        if (spec == null || spec.isUnpartitioned()) {
            return null;
        }
        StringBuilder key = new StringBuilder().append(spec.specId());
        List<Types.NestedField> fields = spec.partitionType().fields();
        for (int i = 0; i < fields.size(); i++) {
            Object partitionValue = partition.get(i, Object.class);
            key.append('|');
            if (partitionValue == null) {
                key.append('n');
            } else {
                // int -> long and float -> double are allowed type promotions, so the two sides of one query may
                // see a field under either type (an older schema, or a concurrent ALTER); always encode the wide one
                Type type = fields.get(i).type();
                if ((type.typeId() == Type.TypeID.INTEGER || type.typeId() == Type.TypeID.LONG) &&
                        partitionValue instanceof Number number) {
                    type = Types.LongType.get();
                    partitionValue = number.longValue();
                } else if ((type.typeId() == Type.TypeID.FLOAT || type.typeId() == Type.TypeID.DOUBLE) &&
                        partitionValue instanceof Number number) {
                    type = Types.DoubleType.get();
                    partitionValue = number.doubleValue();
                }
                key.append('v').append(Base64.getEncoder().encodeToString(
                        ByteBuffers.toByteArray(Conversions.toByteBuffer(type, partitionValue))));
            }
        }
        return key.toString();
    }

    /**
     * Null counts of the counted columns in this file, keyed by slot id. A column the file records no plausible
     * null count for is left out, and the backend then reads the file to count it.
     */
    private Map<Integer, Long> nullValueCountsBySlot(ContentFile<?> file) {
        Map<Integer, Long> fileNullCounts = file.nullValueCounts() == null ? Map.of() : file.nullValueCounts();
        Map<Integer, Long> nullCounts = new HashMap<>();
        countedFieldIdBySlot.forEach((slotId, fieldId) -> {
            Long nullCount = fileNullCounts.get(fieldId);
            if (nullCount != null && nullCount >= 0 && nullCount <= file.recordCount()) {
                nullCounts.put(slotId, nullCount);
            }
        });
        return nullCounts;
    }

    private void setExtendedColumns(SlotDescriptor slot, Map<Integer, TExpr> extendedColumns, LiteralExpr value) {
        setExtendedColumns(slot, extendedColumns, value, true);
    }

    /**
     * Puts the value into the extended_columns map for BE to access.
     * When registerExtendedSlot is false, the slot is NOT added to extendedColumnSlotIds,
     * so BE treats it as a reserved field and can attempt physical column read first
     * (e.g. _last_updated_sequence_number after compaction), falling back to the extended value.
     */
    private void setExtendedColumns(SlotDescriptor slot, Map<Integer, TExpr> extendedColumns, LiteralExpr value,
                                    boolean registerExtendedSlot) {
        extendedColumns.put(slot.getId().asInt(), ExprToThrift.treeToThrift(value));
        if (registerExtendedSlot && !extendedColumnSlotIds.contains(slot.getId().asInt())) {
            extendedColumnSlotIds.add(slot.getId().asInt());
        }
    }

    private int getCurBucketId(FileScanTask task, int i) {
        Integer ret = task.partition().get(bucketInfo.get(i).first, Integer.class);
        return ret == null ? bucketInfo.get(i).second : ret;
    }

    @VisibleForTesting
    int extractBucketId(FileScanTask task) {
        int bucketValue = 0;
        int i = 0;
        for (; i < bucketInfo.size() - 1; i++) {
            int cur = getCurBucketId(task, i);
            bucketValue = (bucketValue + cur) * (bucketInfo.get(i + 1).second + 1);
        }
        bucketValue = bucketValue + getCurBucketId(task, i);
        return bucketValue;
    }

    protected TScanRangeLocations buildTScanRangeLocations(THdfsScanRange hdfsScanRange) {
        TScanRangeLocations scanRangeLocations = new TScanRangeLocations();
        TScanRange scanRange = new TScanRange();
        scanRange.setHdfs_scan_range(hdfsScanRange);
        scanRangeLocations.setScan_range(scanRange);

        TScanRangeLocation scanRangeLocation = new TScanRangeLocation(new TNetworkAddress("-1", -1));
        scanRangeLocations.addToLocations(scanRangeLocation);
        return scanRangeLocations;
    }

    @VisibleForTesting
    public long addPartition(FileScanTask task) throws AnalysisException {
        // Look up before building the PartitionKey: this runs once per data file, and with a non-identity
        // transform such as bucket(N) the cache below sees N keys per identity partition.
        // task.spec() parses the spec once per task, and the parse's cache lookup hashes the whole table schema. All
        // tasks of a scan share the schema and, per spec id, the spec, so parse it once per spec id; the file carries
        // the id of the spec its task was planned with.
        PartitionSpec spec = specCache.computeIfAbsent(task.file().specId(), ignore -> task.spec());
        StructLikeWrapper wrappedPartition = partitionWrapperCache
                .computeIfAbsent(spec.specId(), ignore -> StructLikeWrapper.forType(spec.partitionType()))
                .copyFor(task.file().partition());
        Pair<Integer, StructLikeWrapper> cacheKey = Pair.create(spec.specId(), wrappedPartition);

        Long cachedId = partitionKeyToId.get(cacheKey);
        if (cachedId != null) {
            return cachedId;
        }

        if (!partitionSlotIdsCache.containsKey(spec.specId())) {
            partitionSlotIdsCache.put(spec.specId(), buildPartitionSlotIds(spec));
        }

        BiMap<Integer, PartitionField> indexToPartitionField = indexToFieldCache.computeIfAbsent(spec.specId(),
                ignore -> getIdentityPartitions(spec));

        List<Integer> partitionFieldIndexes = indexesCache.computeIfAbsent(spec.specId(),
                ignore -> getPartitionFieldIndexes(spec, indexToPartitionField));

        StructLike origPartition = task.partition();
        // getPartitionKey() is a function of the spec and these values (spec.javaClasses() gives an identity field
        // its source column's class), so they key its result.
        Class<?>[] javaClasses = spec.javaClasses();
        List<Object> identityValues = new ArrayList<>(partitionFieldIndexes.size());
        for (int index : partitionFieldIndexes) {
            identityValues.add(PartitionUtil.getPartitionValue(origPartition, index, javaClasses[index]));
        }
        Pair<Integer, List<Object>> identityKey = Pair.create(spec.specId(), identityValues);
        Long partitionId = identityValuesToId.get(identityKey);
        if (partitionId == null) {
            PartitionKey partitionKey =
                    getPartitionKey(origPartition, spec, partitionFieldIndexes, indexToPartitionField);
            partitionId = partitionIdGenerator.getOrGenerate(partitionKey);
            identityValuesToId.put(identityKey, partitionId);

            // Several cache keys (one per bucket, say) share one partition id and one thrift value. The scheduler
            // sends it once per fragment instance and drops it from later ranges
            // (FragmentInstance.removeDuplicatedPartitionValues).
            partitionValues.computeIfAbsent(partitionId, ignore -> {
                // a BINARY key reads as its raw bytes; the PartitionKey holds it as text
                List<LiteralExpr> keys = new ArrayList<>(partitionKey.getKeys());
                for (int i = 0; i < identityValues.size(); i++) {
                    if (identityValues.get(i) instanceof ByteBuffer buffer) {
                        byte[] bytes = new byte[buffer.remaining()];
                        buffer.duplicate().get(bytes);
                        keys.set(i, new VarBinaryLiteral(bytes));
                    }
                }
                THdfsPartition value = new THdfsPartition();
                value.setPartition_key_exprs(keys.stream()
                        .map(ExprToThrift::treeToThrift)
                        .collect(Collectors.toList()));
                return value;
            });
        }
        partitionKeyToId.put(cacheKey, partitionId);
        checkPartitionNumLimit(table, partitionKeyToId.size());
        return partitionId;
    }

    // The slot of the column an identity partition field takes its value from. A partition field may be named apart
    // from its source column, so it is resolved by the source id, in the schema the scan reads. A TIME value has no
    // literal to send, so a TIME column is read from the file.
    private SlotDescriptor sourceColumnSlot(PartitionField field) {
        Type sourceType = table.getReadSchema().findType(field.sourceId());
        if (sourceType == null || sourceType.typeId() == Type.TypeID.TIME) {
            return null;
        }
        return desc.getColumnSlot(table.getReadSchema().findColumnName(field.sourceId()));
    }

    private List<Integer> buildPartitionSlotIds(PartitionSpec spec) {
        return spec.fields().stream()
                .filter(x -> x.transform().isIdentity())
                .map(this::sourceColumnSlot)
                .filter(Objects::nonNull)
                .map(SlotDescriptor::getId)
                .map(SlotId::asInt)
                .collect(Collectors.toList());
    }

    private List<Integer> getPartitionFieldIndexes(PartitionSpec spec, BiMap<Integer, PartitionField> indexToField) {
        return spec.fields().stream()
                .filter(x -> x.transform().isIdentity())
                .filter(x -> sourceColumnSlot(x) != null)
                .map(x -> indexToField.inverse().get(x))
                .collect(Collectors.toList());
    }

    public BiMap<Integer, PartitionField> getIdentityPartitions(PartitionSpec partitionSpec) {
        // TODO: expose transform information in Iceberg library
        BiMap<Integer, PartitionField> columns = HashBiMap.create();
        for (int i = 0; i < partitionSpec.fields().size(); i++) {
            PartitionField field = partitionSpec.fields().get(i);
            if (field.transform().isIdentity()) {
                columns.put(i, field);
            }
        }
        return columns;
    }

    private PartitionKey getPartitionKey(StructLike partition, PartitionSpec spec, List<Integer> indexes,
                                         BiMap<Integer, PartitionField> indexToField) throws AnalysisException {
        List<String> partitionValues = new ArrayList<>();
        List<Column> cols = new ArrayList<>();
        indexes.forEach((index) -> {
            PartitionField field = indexToField.get(index);
            int id = field.sourceId();
            org.apache.iceberg.types.Type type = spec.schema().findType(id);
            Class<?> javaClass = type.typeId().javaClass();

            String partitionValue;
            boolean partitionValueIsNull = (PartitionUtil.getPartitionValue(partition, index, javaClass) == null);
            // currently starrocks date literal only support local datetime
            if (type.equals(Types.TimestampType.withZone())) {
                Long value = PartitionUtil.getPartitionValue(partition, index, javaClass);
                if (value == null) {
                    partitionValue = "null";
                } else {
                    partitionValue = ChronoUnit.MICROS.addTo(Instant.ofEpochSecond(0).atZone(
                            TimeUtils.getTimeZone().toZoneId()), value).toLocalDateTime().toString();
                }
            } else {
                partitionValue = field.transform().toHumanString(type, PartitionUtil.getPartitionValue(
                        partition, index, javaClass));
            }
            if (!partitionValueIsNull) {
                partitionValues.add(partitionValue);
            } else {
                partitionValues.add(null);
            }
            cols.add(table.getColumn(table.getReadSchema().findColumnName(id)));
        });

        return PartitionUtil.createPartitionKey(partitionValues, cols, Table.TableType.ICEBERG);
    }

    public List<Integer> getExtendedColumnSlotIds() {
        return extendedColumnSlotIds;
    }

    public int selectedPartitionCount() {
        return partitionKeyToId.size();
    }

    public Set<String> getSeenEqDeleteFiles() {
        return seenEqDeleteFiles;
    }

    public Set<DataFile> getScannedDataFiles() {
        return scannedDataFiles;
    }

    public Set<DeleteFile> getPosAppliedDeleteFiles() {
        return appliedPosDeleteFiles;
    }

    public Set<DeleteFile> getEqualAppliedDeleteFiles() {
        return appliedEqualDeleteFiles;
    }

    private static boolean isFileUnderTableLocation(String filePath, String tableLocation) {
        if (filePath == null || tableLocation == null || tableLocation.isEmpty()) {
            LOG.warn("File path or table location is null or empty");
            return false;
        }
        String normalizedTableLocation = normalizeTableLocation(tableLocation);
        if (normalizedTableLocation.isEmpty()) {
            LOG.warn("Normalized table location is empty");
            return false;
        }
        String prefixWithSeparator = normalizedTableLocation + "/";
        return filePath.startsWith(prefixWithSeparator);
    }

    private static String buildRelativePath(String filePath, String tableLocation) {
        String normalizedTableLocation = normalizeTableLocation(tableLocation);
        if (filePath.length() <= normalizedTableLocation.length()) {
            LOG.warn("File path {} is shorter than table location {}", filePath, tableLocation);
            return "";
        }
        return filePath.substring(normalizedTableLocation.length());
    }

    private static String normalizeTableLocation(String tableLocation) {
        if (tableLocation == null || tableLocation.isEmpty()) {
            LOG.warn("Table location is null or empty");
            return "";
        }
        if (tableLocation.length() > 1 && tableLocation.charAt(tableLocation.length() - 1) == '/') {
            return tableLocation.substring(0, tableLocation.length() - 1);
        }
        return tableLocation;
    }

    /**
     * Recover the per-file data key for an encrypted Iceberg file and hand it to BE.
     *
     * <p>The key is read straight out of {@code StandardKeyMetadata}. It deliberately does not go
     * through {@code EncryptionManager.decrypt()}: the standard manager returns a
     * {@code StandardDecryptedInputFile}, which implements {@code NativeEncryptionInputFile} and
     * <b>not</b> {@code NativelyEncryptedFile}, and exposes no {@code nativeCryptoParameters()} --
     * so there is no file key to take from it. That is the shape of the API in Iceberg 1.11, not a
     * gap in an older version.
     *
     * <p>No KMS call and no cache are needed here: in this mode the key is already present in
     * {@code key_metadata}. Its confidentiality rests on Iceberg encrypting the manifest that
     * carries it.
     *
     * <p>Fails the query rather than returning null if the key cannot be recovered: an encrypted
     * file must never be handed to BE as though it were plaintext.
     */
    private TParquetEncryptionInfo buildEncryptionInfo(ContentFile<?> file) {
        // The table-level gate runs in buildScanRange, before any per-file test -- see there for why
        // it cannot live here.
        EncryptionManager encMgr = table.getNativeTable().encryption();
        if (encMgr instanceof PlaintextEncryptionManager) {
            return null;
        }
        try {
            StarRocksKeyMetadata.Parsed parsed = StarRocksKeyMetadata.parse(file.keyMetadata());
            if (parsed.dek == null || parsed.dek.length == 0) {
                throw new StarRocksConnectorException(
                        "Iceberg key_metadata carries no data key for encrypted file " + file.path());
            }
            TParquetEncryptionInfo encInfo = new TParquetEncryptionInfo();
            encInfo.setFile_dek(parsed.dek);
            // v1 carries an AAD prefix that v0 does not. BE needs it whenever the file itself does
            // not store one (supply_aad_prefix).
            if (parsed.aadPrefix != null && parsed.aadPrefix.length > 0) {
                encInfo.setAad_prefix(parsed.aadPrefix);
            }
            return encInfo;
        } catch (StarRocksConnectorException e) {
            throw e;
        } catch (Exception e) {
            throw new StarRocksConnectorException(
                    "failed to read Iceberg encryption key metadata for " + file.path(), e);
        }
    }

}
