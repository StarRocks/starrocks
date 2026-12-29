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

package com.starrocks.planner;

import com.google.common.base.MoreObjects;
import com.google.common.base.Preconditions;
import com.google.common.collect.Maps;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.PaimonTable;
import com.starrocks.common.profile.Timer;
import com.starrocks.common.profile.Tracers;
import com.starrocks.common.util.DebugUtil;
import com.starrocks.connector.CatalogConnector;
import com.starrocks.connector.ConnectorMetadataRequestContext;
import com.starrocks.connector.GetRemoteFilesParams;
import com.starrocks.connector.RemoteFileInfo;
import com.starrocks.connector.StatisticsScanCaps;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.connector.paimon.PaimonGlobalIndexPlanInfo;
import com.starrocks.connector.paimon.PaimonReaderSelector;
import com.starrocks.connector.paimon.PaimonReaderSelector.Reader;
import com.starrocks.connector.paimon.PaimonRemoteFileDesc;
import com.starrocks.connector.paimon.PaimonScanRangeParams;
import com.starrocks.connector.paimon.PaimonSplitUtils;
import com.starrocks.connector.paimon.PaimonSplitsInfo;
import com.starrocks.connector.paimon.PaimonVectorSearchQuery;
import com.starrocks.credential.CloudConfiguration;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SessionVariable;
import com.starrocks.qe.SessionVariable.PaimonReaderMode;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.plan.HDFSScanNodePredicates;
import com.starrocks.thrift.TExplainLevel;
import com.starrocks.thrift.THdfsFileFormat;
import com.starrocks.thrift.THdfsScanNode;
import com.starrocks.thrift.THdfsScanRange;
import com.starrocks.thrift.TNetworkAddress;
import com.starrocks.thrift.TPaimonDeletionFile;
import com.starrocks.thrift.TPlanNode;
import com.starrocks.thrift.TPlanNodeType;
import com.starrocks.thrift.TScanRange;
import com.starrocks.thrift.TScanRangeLocation;
import com.starrocks.thrift.TScanRangeLocations;
import com.starrocks.type.Type;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.globalindex.IndexedSplit;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataOutputViewStreamWrapper;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.DeletionFile;
import org.apache.paimon.table.source.RawFile;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.utils.InstantiationUtil;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import javax.annotation.Nullable;

import static com.starrocks.common.profile.Tracers.Module.EXTERNAL;
import static com.starrocks.thrift.TExplainLevel.VERBOSE;
import static java.nio.charset.StandardCharsets.UTF_8;

public class PaimonScanNode extends ScanNode {
    private static final Logger LOG = LogManager.getLogger(PaimonScanNode.class);
    private final AtomicLong partitionIdGen = new AtomicLong(0L);
    private PaimonTable paimonTable;
    private PaimonVectorSearchQuery vectorSearchQuery;
    private final HDFSScanNodePredicates scanNodePredicates = new HDFSScanNodePredicates();
    private final List<TScanRangeLocations> scanRangeLocationsList = new ArrayList<>();
    private CloudConfiguration cloudConfiguration = null;
    private PaimonGlobalIndexPlanInfo globalIndexPlanInfo;
    // Candidate file metadata, before residual filtering, row merging and reader-range splitting.
    // -1 means unavailable (including system-table splits without DataFileMeta).
    private long scanSplitCount = -1;
    private long scanDataFileCount = -1;
    private long scanDataFileBytes = -1;
    private long scanDataFileRows = -1;

    public PaimonScanNode(PlanNodeId id, TupleDescriptor desc, String planNodeName) {
        super(id, desc, planNodeName);
        this.paimonTable = (PaimonTable) desc.getTable();
        setupCloudCredential();
    }

    public HDFSScanNodePredicates getScanNodePredicates() {
        return scanNodePredicates;
    }

    public PaimonTable getPaimonTable() {
        return paimonTable;
    }

    private void setupCloudCredential() {
        String catalog = paimonTable.getCatalogName();
        if (catalog == null) {
            return;
        }
        CatalogConnector connector = GlobalStateMgr.getCurrentState().getConnectorMgr().getConnector(catalog);
        Preconditions.checkState(connector != null,
                String.format("connector of catalog %s should not be null", catalog));
        cloudConfiguration = connector.getMetadata().getCloudConfiguration();
        Preconditions.checkState(cloudConfiguration != null,
                String.format("cloudConfiguration of catalog %s should not be null", catalog));
    }

    @Override
    protected String debugString() {
        MoreObjects.ToStringHelper helper = MoreObjects.toStringHelper(this);
        helper.addValue(super.debugString());
        helper.addValue("paimonTable=" + paimonTable.getName());
        return helper.toString();
    }

    @Override
    public List<TScanRangeLocations> getScanRangeLocations(long maxScanRangeLength) {
        return scanRangeLocationsList;
    }

    public long getEstimatedLength(long rowCount, TupleDescriptor tupleDescriptor) {
        List<Column> dataColumns = tupleDescriptor.getSlots().stream().map(s -> s.getColumn())
                .collect(Collectors.toList());
        long rowSize = dataColumns.stream().mapToInt(column -> column.getType().getTypeSize()).sum();

        return rowCount * rowSize;
    }

    public void setVectorSearchQuery(PaimonVectorSearchQuery vectorSearchQuery) {
        this.vectorSearchQuery = vectorSearchQuery;
    }

    public void setupScanRangeLocations(TupleDescriptor tupleDescriptor, ScalarOperator predicate, long limit) {
        List<String> fieldNames =
                tupleDescriptor.getSlots().stream().map(s -> s.getColumn().getName()).collect(Collectors.toList());
        Map<Integer, String> columnNames = tupleDescriptor.getSlots().stream()
                .collect(Collectors.toMap(slot -> slot.getId().asInt(), slot -> slot.getColumn().getName()));
        GetRemoteFilesParams params = new PaimonScanRangeParams(GetRemoteFilesParams.newBuilder()
                .setPredicate(predicate)
                .setFieldNames(fieldNames)
                .setTableVersionRange(tvrVersionRange)
                .setLimit(limit), columnNames, vectorSearchQuery);
        List<RemoteFileInfo> fileInfos;
        try (Timer ignored = Tracers.watchScope(EXTERNAL, paimonTable.getCatalogTableName() + ".getPaimonRemoteFileInfos")) {
            fileInfos = GlobalStateMgr.getCurrentState().getMetadataMgr().getRemoteFiles(paimonTable, params);
        }

        PaimonRemoteFileDesc remoteFileDesc = (PaimonRemoteFileDesc) fileInfos.get(0).getFiles().get(0);
        PaimonSplitsInfo splitsInfo = remoteFileDesc.getPaimonSplitsInfo();
        globalIndexPlanInfo = splitsInfo.getGlobalIndexPlanInfo();
        if (splitsInfo.getNativeTable() != null) {
            // Use the same branch/schema/options for reader selection and BE serialization.
            // Each scan needs its own table id: descriptor tables deduplicate by id, while
            // aliases of one catalog table may read different branches or snapshots.
            paimonTable = new PaimonTable(paimonTable.getCatalogName(), paimonTable.getCatalogDBName(),
                    paimonTable.getCatalogTableName(), paimonTable.getFullSchema(), splitsInfo.getNativeTable());
            tupleDescriptor.setTable(paimonTable);
        }
        List<Split> splits = StatisticsScanCaps.sample(splitsInfo.getPaimonSplits(), PaimonSplitUtils::sampleTask,
                ConnectContext.get());
        computeScanMetrics(splits);

        if (splits.isEmpty()) {
            LOG.warn("There is no paimon splits on {}.{} and predicate: [{}]",
                    paimonTable.getCatalogDBName(), paimonTable.getCatalogTableName(), predicate);
            return;
        }

        ConnectContext context = ConnectContext.get();
        SessionVariable sessionVariable = context.getSessionVariable();
        // Check the final splits, which may have been pruned by the distributed Global Index.
        Map<BinaryRow, Long> selectedPartitions = Maps.newHashMap();
        for (Split split : splits) {
            PaimonSplitUtils.getDataSplit(split).ifPresent(dataSplit ->
                    selectedPartitions.computeIfAbsent(dataSplit.partition(), k -> nextPartitionId()));
        }
        int maxPartitions = sessionVariable.getScanLakePartitionNumLimit();
        if (maxPartitions > 0 && selectedPartitions.size() > maxPartitions) {
            String msg = "Exceeded the limit of number of paimon table partitions to be scanned. " +
                    "Number of partitions allowed: " + maxPartitions +
                    ", number of partitions to be scanned: " + selectedPartitions.size() +
                    ". Please adjust the SQL or change the limit by set variable scan_lake_partition_num_limit.";
            LOG.warn("{} queryId: {}", msg, DebugUtil.printId(context.getQueryId()));
            throw new StarRocksConnectorException(msg);
        }

        String predicateInfo = encodeObjectToString(splitsInfo.getPredicate());
        PaimonReaderMode paimonReaderMode = sessionVariable.getPaimonReaderMode();
        if (sessionVariable.getPaimonForceJNIReader()) {
            paimonReaderMode = PaimonReaderMode.JNI;
        }
        PaimonReaderSelector selector = new PaimonReaderSelector(paimonTable.getNativeTable(), fieldNames);
        for (Split split : splits) {
            PaimonReaderSelector.Decision decision;
            try (Timer ignored = Tracers.watchScope(EXTERNAL, paimonTable.getCatalogTableName() + ".selectPaimonReader")) {
                decision = selector.select(split, paimonReaderMode);
            }
            Tracers.count(EXTERNAL, "Paimon.metadata.reader." + paimonTable.getCatalogTableName() +
                    ".selectionReason." + decision.reason(), 1);
            addScanRangeLocations(split, decision.reader(), predicateInfo, tupleDescriptor);
        }

        scanNodePredicates.setSelectedPartitionIds(selectedPartitions.values());
        traceReaderMetrics();
        traceDeletionVectorMetrics();
    }

    private void computeScanMetrics(List<Split> splits) {
        scanSplitCount = splits.size();
        scanDataFileCount = 0;
        scanDataFileBytes = 0;
        scanDataFileRows = 0;
        for (Split split : splits) {
            Optional<DataSplit> dataSplit = PaimonSplitUtils.getDataSplit(split);
            if (dataSplit.isEmpty()) {
                // Do not report a partial total as the size of the whole scan.
                scanDataFileCount = -1;
                scanDataFileBytes = -1;
                scanDataFileRows = -1;
                return;
            }
            for (DataFileMeta file : dataSplit.get().dataFiles()) {
                scanDataFileCount++;
                scanDataFileBytes += file.fileSize();
                scanDataFileRows += file.rowCount();
            }
        }
    }

    private void addScanRangeLocations(Split split, Reader reader, String predicateInfo, TupleDescriptor tupleDescriptor) {
        switch (reader) {
            case STARROCKS -> addRawSplitScanRangeLocations(PaimonSplitUtils.getDataSplit(split).orElseThrow());
            case NATIVE, JNI -> {
                long length = PaimonSplitUtils.getDataSplit(split).map(this::getTotalFileLength)
                        .orElseGet(() -> getEstimatedLength(split.rowCount(), tupleDescriptor));
                addSDKSplitScanRangeLocations(reader, split, predicateInfo, length);
            }
        }
    }

    private void traceReaderMetrics() {
        int starrocksNativeReaderCount = 0, paimonNativeReaderCount = 0, jniReaderCount = 0;
        long starrocksNativeReaderLength = 0, paimonNativeReaderLength = 0, jniReaderLength = 0;

        for (TScanRangeLocations rangeLocation : scanRangeLocationsList) {
            THdfsScanRange hdfsScanRange = rangeLocation.getScan_range().getHdfs_scan_range();
            if (hdfsScanRange.use_paimon_native_reader) {
                paimonNativeReaderCount++;
                paimonNativeReaderLength += hdfsScanRange.length;
            } else if (hdfsScanRange.use_paimon_jni_reader) {
                jniReaderCount++;
                jniReaderLength += hdfsScanRange.length;
            } else {
                starrocksNativeReaderCount++;
                starrocksNativeReaderLength += hdfsScanRange.length;
            }
        }

        String prefix = "Paimon.metadata.reader." + paimonTable.getCatalogTableName() + ".";
        Tracers.record(EXTERNAL, prefix + "starRocksNativeReaderReadNum", String.valueOf(starrocksNativeReaderCount));
        Tracers.record(EXTERNAL, prefix + "starRocksNativeReaderReadBytes", starrocksNativeReaderLength + " B");
        Tracers.record(EXTERNAL, prefix + "paimonNativeReaderReadNum", String.valueOf(paimonNativeReaderCount));
        Tracers.record(EXTERNAL, prefix + "paimonNativeReaderReadBytes", paimonNativeReaderLength + " B");
        Tracers.record(EXTERNAL, prefix + "jniReaderReadNum", String.valueOf(jniReaderCount));
        Tracers.record(EXTERNAL, prefix + "jniReaderReadBytes", jniReaderLength + " B");
    }

    private void traceDeletionVectorMetrics() {
        String prefix = "Paimon.metadata.deletionVector." + paimonTable.getCatalogTableName() + ".";
        int deletionVectorCount = 0;
        long deletionVectorReaderScanRange = 0;
        for (TScanRangeLocations rangeLocation : scanRangeLocationsList) {
            THdfsScanRange hdfsScanRange = rangeLocation.getScan_range().getHdfs_scan_range();
            if (hdfsScanRange.getPaimon_deletion_file() != null) {
                deletionVectorCount++;
                deletionVectorReaderScanRange += hdfsScanRange.length - hdfsScanRange.offset;
            }
        }
        Tracers.record(EXTERNAL, prefix + "count", String.valueOf(deletionVectorCount));
        Tracers.record(EXTERNAL, prefix + "readBytes", String.valueOf(deletionVectorReaderScanRange));
    }

    private THdfsFileFormat fromType(String type) {
        THdfsFileFormat tHdfsFileFormat;
        switch (type) {
            case "orc":
                tHdfsFileFormat = THdfsFileFormat.ORC;
                break;
            case "parquet":
                tHdfsFileFormat = THdfsFileFormat.PARQUET;
                break;
            default:
                tHdfsFileFormat = THdfsFileFormat.UNKNOWN;
        }
        return tHdfsFileFormat;
    }

    public void splitRawFileScanRangeLocations(RawFile rawFile, @Nullable DeletionFile deletionFile) {
        long splitSize = ConnectContext.get().getSessionVariable().getConnectorMaxSplitSize();
        // Guard against invalid values: 0 or negative
        if (splitSize <= 0) {
            splitSize = SessionVariable.DEFAULT_SESSION_VARIABLE.getConnectorMaxSplitSize();
        }
        long totalSize = rawFile.length();
        long offset = rawFile.offset();
        boolean needSplit = totalSize > splitSize;
        if (needSplit) {
            splitScanRangeLocations(rawFile, offset, totalSize, splitSize, deletionFile);
        } else {
            addRawFileScanRangeLocations(rawFile, deletionFile);
        }
    }

    public void splitScanRangeLocations(RawFile rawFile,
                                        long offset,
                                        long length,
                                        long splitSize,
                                        @Nullable DeletionFile deletionFile) {
        long remainingBytes = length;
        do {
            if (remainingBytes < 2 * splitSize) {
                addRawFileScanRangeLocations(rawFile, offset + length - remainingBytes, remainingBytes, deletionFile);
                remainingBytes = 0;
            } else {
                addRawFileScanRangeLocations(rawFile, offset + length - remainingBytes, splitSize, deletionFile);
                remainingBytes -= splitSize;
            }
        } while (remainingBytes > 0);
    }

    private void addRawFileScanRangeLocations(RawFile rawFile, @Nullable DeletionFile deletionFile) {
        addRawFileScanRangeLocations(rawFile, rawFile.offset(), rawFile.length(), deletionFile);
    }

    private void addRawFileScanRangeLocations(RawFile rawFile,
                                              long offset,
                                              long length,
                                              @Nullable DeletionFile deletionFile) {
        TScanRangeLocations scanRangeLocations = new TScanRangeLocations();

        THdfsScanRange hdfsScanRange = new THdfsScanRange();
        hdfsScanRange.setUse_paimon_jni_reader(false);
        hdfsScanRange.setFull_path(rawFile.path());
        hdfsScanRange.setOffset(offset);
        hdfsScanRange.setFile_length(rawFile.length());
        hdfsScanRange.setLength(length);
        hdfsScanRange.setFile_format(fromType(rawFile.format()));

        if (null != deletionFile) {
            TPaimonDeletionFile paimonDeletionFile = new TPaimonDeletionFile();
            paimonDeletionFile.setPath(deletionFile.path());
            paimonDeletionFile.setOffset(deletionFile.offset());
            paimonDeletionFile.setLength(deletionFile.length());
            hdfsScanRange.setPaimon_deletion_file(paimonDeletionFile);
        }

        TScanRange scanRange = new TScanRange();
        scanRange.setHdfs_scan_range(hdfsScanRange);
        scanRangeLocations.setScan_range(scanRange);

        TScanRangeLocation scanRangeLocation = new TScanRangeLocation(new TNetworkAddress("-1", -1));
        scanRangeLocations.addToLocations(scanRangeLocation);

        scanRangeLocationsList.add(scanRangeLocations);
    }

    private void addRawSplitScanRangeLocations(DataSplit split) {
        List<RawFile> rawFiles = split.convertToRawFiles().orElseThrow();
        Optional<List<DeletionFile>> deletionFiles = split.deletionFiles();
        for (int i = 0; i < rawFiles.size(); i++) {
            splitRawFileScanRangeLocations(rawFiles.get(i),
                    deletionFiles.isPresent() ? deletionFiles.get().get(i) : null);
        }
    }

    // The selector has already resolved compatibility and special split rules.
    void addSDKSplitScanRangeLocations(Reader reader, Split split, String predicateInfo, long totalFileLength) {
        TScanRangeLocations scanRangeLocations = new TScanRangeLocations();

        THdfsScanRange hdfsScanRange = new THdfsScanRange();
        hdfsScanRange.setFile_length(totalFileLength);
        hdfsScanRange.setLength(totalFileLength);
        hdfsScanRange.setFile_format(THdfsFileFormat.UNKNOWN);
        // Only uses for hasher in HDFSBackendSelector to select BE
        Optional<DataSplit> optionalDataSplit = PaimonSplitUtils.getDataSplit(split);
        optionalDataSplit.ifPresent(dataSplit -> hdfsScanRange.setRelative_path(String.valueOf(dataSplit.hashCode())));
        switch (reader) {
            case NATIVE -> {
                hdfsScanRange.setUse_paimon_jni_reader(false);
                hdfsScanRange.setUse_paimon_native_reader(true);
                try (ByteArrayOutputStream outputStream = new ByteArrayOutputStream()) {
                    DataOutputViewStreamWrapper output = new DataOutputViewStreamWrapper(outputStream);
                    if (split instanceof IndexedSplit) {
                        ((IndexedSplit) split).serialize(output);
                    } else {
                        ((DataSplit) split).serialize(output);
                    }
                    hdfsScanRange.setPaimon_split_info_binary(outputStream.toByteArray());
                } catch (IOException e) {
                    throw new RuntimeException("Failed to serialize Paimon split", e);
                }
            }
            case JNI -> {
                hdfsScanRange.setUse_paimon_jni_reader(true);
                hdfsScanRange.setUse_paimon_native_reader(false);
                hdfsScanRange.setPaimon_split_info(encodeObjectToString(split));
                hdfsScanRange.setJni_predicate_info(predicateInfo);
            }
            case STARROCKS -> throw new IllegalArgumentException("SR raw-file reader cannot use an SDK scan range");
        }
        TScanRange scanRange = new TScanRange();
        scanRange.setHdfs_scan_range(hdfsScanRange);
        scanRangeLocations.setScan_range(scanRange);

        TScanRangeLocation scanRangeLocation = new TScanRangeLocation(new TNetworkAddress("-1", -1));
        scanRangeLocations.addToLocations(scanRangeLocation);

        scanRangeLocationsList.add(scanRangeLocations);
    }

    long getTotalFileLength(DataSplit split) {
        return split.dataFiles().stream().map(DataFileMeta::fileSize).reduce(0L, Long::sum);
    }

    private long nextPartitionId() {
        return partitionIdGen.getAndIncrement();
    }

    @Override
    protected String getNodeExplainString(String prefix, TExplainLevel detailLevel) {
        StringBuilder output = new StringBuilder();

        output.append(prefix).append("TABLE: ").append(paimonTable.getName()).append("\n");

        if (null != sortColumn) {
            output.append(prefix).append("SORT COLUMN: ").append(sortColumn).append("\n");
        }
        if (!scanNodePredicates.getPartitionConjuncts().isEmpty()) {
            output.append(prefix).append("PARTITION PREDICATES: ").append(
                    explainExpr(scanNodePredicates.getPartitionConjuncts())).append("\n");
        }
        if (!scanNodePredicates.getNonPartitionConjuncts().isEmpty()) {
            output.append(prefix).append("NON-PARTITION PREDICATES: ").append(
                    explainExpr(scanNodePredicates.getNonPartitionConjuncts())).append("\n");
        }
        if (!scanNodePredicates.getNoEvalPartitionConjuncts().isEmpty()) {
            output.append(prefix).append("NO EVAL-PARTITION PREDICATES: ").append(
                    explainExpr(scanNodePredicates.getNoEvalPartitionConjuncts())).append("\n");
        }
        if (!scanNodePredicates.getMinMaxConjuncts().isEmpty()) {
            output.append(prefix).append("MIN/MAX PREDICATES: ").append(
                    explainExpr(scanNodePredicates.getMinMaxConjuncts())).append("\n");
        }

        List<String> partitionNames = GlobalStateMgr.getCurrentState().getMetadataMgr().listPartitionNames(
                paimonTable.getCatalogName(), paimonTable.getCatalogDBName(), paimonTable.getCatalogTableName(),
                ConnectorMetadataRequestContext.DEFAULT);

        output.append(prefix).append(
                String.format("partitions=%s/%s", scanNodePredicates.getSelectedPartitionIds().size(),
                        partitionNames.size() == 0 ? 1 : partitionNames.size()));
        output.append("\n");

        appendGlobalIndexExplain(output, prefix, detailLevel);

        // TODO: support it in verbose
        if (detailLevel != VERBOSE) {
            output.append(prefix).append(String.format("cardinality=%s", cardinality));
            output.append("\n");
        }

        output.append(prefix).append(String.format("avgRowSize=%s\n", avgRowSize));

        if (detailLevel == TExplainLevel.VERBOSE) {
            if (scanSplitCount >= 0) {
                output.append(prefix).append("Paimon Scan Metrics:\n");
                output.append(prefix).append("  splits=").append(scanSplitCount).append("\n");
                output.append(prefix).append("  data_files=").append(scanDataFileCount).append("\n");
                output.append(prefix).append("  data_file_bytes=").append(scanDataFileBytes).append("\n");
                output.append(prefix).append("  data_file_rows=").append(scanDataFileRows).append("\n");
            }

            HdfsScanNode.appendDataCacheOptionsInExplain(output, prefix, dataCacheOptions);

            for (SlotDescriptor slotDescriptor : desc.getSlots()) {
                Type type = slotDescriptor.getOriginType();
                if (type.isComplexType()) {
                    output.append(prefix)
                            .append(String.format("Pruned type: %d <-> [%s]\n", slotDescriptor.getId().asInt(), type));
                }
            }
        }

        return output.toString();
    }

    private void appendGlobalIndexExplain(StringBuilder output, String prefix, TExplainLevel detailLevel) {
        if (globalIndexPlanInfo == null) {
            return;
        }
        output.append(prefix).append("Paimon Global Index: mode=").append(globalIndexPlanInfo.mode().modeName())
                .append(", path=").append(globalIndexPlanInfo.result().path())
                .append(", result=").append(globalIndexPlanInfo.result().name().toLowerCase(Locale.ROOT)).append("\n");
        var coverage = globalIndexPlanInfo.coverage();
        if (coverage != null) {
            output.append(prefix).append("  ").append(coverage.explain());
            if (coverage.indexedOnly() && coverage.uncovered() > 0) {
                output.append(", incomplete=true");
            }
            output.append("\n");
            if (globalIndexPlanInfo.details() == null && detailLevel == VERBOSE) {
                output.append(prefix).append("  snapshot_id=").append(coverage.snapshotId()).append("\n");
            }
        }
        // COSTS uses the verbose node detail path.
        if (detailLevel != VERBOSE) {
            return;
        }
        if (globalIndexPlanInfo.reason() != null) {
            output.append(prefix).append("  reason=")
                    .append(globalIndexPlanInfo.reason().name().toLowerCase(Locale.ROOT)).append("\n");
        }
        PaimonGlobalIndexPlanInfo.Details details = globalIndexPlanInfo.details();
        if (details != null) {
            output.append(prefix).append("  index_type=").append(details.indexType())
                    .append(", indexed_columns=").append(details.indexedColumns())
                    .append(", snapshot_id=").append(details.snapshotId()).append("\n");
            output.append(prefix).append("  shards=").append(details.shardCount()).append('/').append(details.shardCount())
                    .append(", candidate_row_ids=").append(details.candidateRowIds()).append("\n");
        }
    }

    @Override
    protected void toThrift(TPlanNode msg) {
        msg.node_type = TPlanNodeType.HDFS_SCAN_NODE;
        THdfsScanNode tHdfsScanNode = new THdfsScanNode();
        tHdfsScanNode.setTuple_id(desc.getId().asInt());
        msg.hdfs_scan_node = tHdfsScanNode;

        String sqlPredicates = getExplainString(conjuncts);
        msg.hdfs_scan_node.setSql_predicates(sqlPredicates);

        if (paimonTable != null) {
            msg.hdfs_scan_node.setTable_name(paimonTable.getName());
        }

        HdfsScanNode.setScanOptimizeOptionToThrift(tHdfsScanNode, this);
        HdfsScanNode.setCloudConfigurationToThrift(tHdfsScanNode, cloudConfiguration);
        HdfsScanNode.setNonEvalPartitionConjunctsToThrift(tHdfsScanNode, this, this.getScanNodePredicates());
        HdfsScanNode.setMinMaxConjunctsToThrift(tHdfsScanNode, this, this.getScanNodePredicates());
        HdfsScanNode.setNonPartitionConjunctsToThrift(msg, this, this.getScanNodePredicates());
        HdfsScanNode.setDataCacheOptionsToThrift(tHdfsScanNode, dataCacheOptions);

        setConnectorCatalogType(msg);
    }

    @Override
    public boolean canUseRuntimeAdaptiveDop() {
        return true;
    }

    private static final Base64.Encoder BASE64_ENCODER =
            java.util.Base64.getUrlEncoder().withoutPadding();

    public static <T> String encodeObjectToString(T t) {
        try {
            byte[] bytes = InstantiationUtil.serializeObject(t);
            return new String(BASE64_ENCODER.encode(bytes), UTF_8);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }
}
