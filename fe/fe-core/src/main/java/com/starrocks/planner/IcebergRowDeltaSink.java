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

import com.google.common.base.Preconditions;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.connector.iceberg.IcebergApiConverter;
import com.starrocks.connector.iceberg.IcebergUtil;
import com.starrocks.credential.CloudConfiguration;
import com.starrocks.qe.SessionVariable;
import com.starrocks.thrift.TCompressionType;
import com.starrocks.thrift.TDataSink;
import com.starrocks.thrift.TDataSinkType;
import com.starrocks.thrift.TExplainLevel;
import com.starrocks.thrift.TIcebergTableSink;
import com.starrocks.thrift.TIcebergWriteMode;
import com.starrocks.thrift.TTypeDesc;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;

import java.util.Map;

import static com.starrocks.sql.ast.OutFileClause.PARQUET_COMPRESSION_TYPE_MAP;
import static org.apache.iceberg.TableProperties.DEFAULT_FILE_FORMAT;
import static org.apache.iceberg.TableProperties.DEFAULT_FILE_FORMAT_DEFAULT;
import static org.apache.iceberg.TableProperties.DELETE_PARQUET_COMPRESSION;
import static org.apache.iceberg.TableProperties.PARQUET_COMPRESSION;
import static org.apache.iceberg.TableProperties.PARQUET_DICT_SIZE_BYTES;
import static org.apache.iceberg.TableProperties.PARQUET_PAGE_SIZE_BYTES;
import static org.apache.iceberg.TableProperties.PARQUET_ROW_GROUP_SIZE_BYTES;

/**
 * IcebergRowDeltaSink is used to support row-delta operations on Iceberg tables
 * using the RowDelta model. It writes both position delete files and new data
 * files in a single atomic operation.
 * <p>
 * Required columns:
 * - _file (STRING): Path of the data file
 * - _pos (BIGINT): Row position within the file
 * - Plus data columns for the new rows
 * - Optional trailing op_code column for mixed row-level routing
 */
public class IcebergRowDeltaSink extends DataSink {

    /**
     * Operation codes for row-level delta operations.
     * MERGE row-delta output carries an op_code that tells the BE sink how to
     * route each row. Values must stay in sync with BE IcebergRowDeltaSink::OP_*.
     * These values are the RowDelta sink's internal routing protocol; never expose
     * them as SQL-visible analyzer output columns. UPDATE uses ROW_DELTA_UPDATE
     * mode with no per-row routing; MERGE uses ROW_DELTA_MIXED with a
     * planner-injected routing projection.
     */
    public enum OpCode {
        NO_OP(0),           // discard (MERGE row matches no WHEN clause)
        DELETE(1),          // position delete only
        UPDATE(2),          // position delete + new data row
        INSERT(3);          // new data row only

        private final int value;

        OpCode(int value) {
            this.value = value;
        }

        public int value() {
            return value;
        }
    }

    protected final TupleDescriptor desc;
    private IcebergTable icebergTable;
    private final long targetTableId;
    private final String fileFormat;
    private final String tableLocation;
    private final String dataLocation;
    private final String dataCompressionType;
    private final Integer parquetCompressionLevel;
    private final Map<String, TCompressionType> parquetColumnCompressionCodec;
    private final Map<String, Integer> parquetColumnCompressionLevel;
    private final String parquetDataPageVersion;
    private final Integer parquetPageRowLimit;
    private final Map<String, Boolean> parquetColumnDictEncodingEnabled;
    private final Map<String, String> parquetColumnEncoding;
    private final String deleteCompressionType;
    private final long targetMaxFileSize;
    private final Integer parquetPageSizeBytes;
    private final Integer parquetDictSizeBytes;
    private final Integer parquetRowGroupSizeBytes;
    private final String tableIdentifier;
    private final TIcebergWriteMode writeMode;
<<<<<<< HEAD
=======
    // Iceberg format version; from 3 the BE writes the delete part as deletion vectors
    private final int formatVersion;
    // V3: the earlier deletes of the scanned data files, which the BE merges into their new deletion vectors
    private List<TIcebergPreviousDeleteFile> previousDeleteFiles = List.of();
    // V3: the file shuffle columns right before op_code (or last), which the BE hashes and does not write
    private int fileShuffleColumnCount = 0;
    // whether the shuffle can send the rows of one partition to all sink drivers, each of which writes a file for it
    private boolean partitionSpread = false;
>>>>>>> 243113a5b85 ([Enhancement][RB-3337] Write partitioned Iceberg UPDATE and MERGE INTO with the sink DOP of an INSERT (#75889))
    private CloudConfiguration cloudConfiguration;
    private com.starrocks.connector.iceberg.IcebergMetadata.IcebergSinkExtra sinkExtraInfo;
    // the branch the commit goes to, or null for the main branch
    private String targetBranch;

    /**
     * Constructor for IcebergRowDeltaSink
     *
     * @param icebergTable    The target Iceberg table
     * @param desc            Tuple descriptor containing operation columns
     * @param sessionVariable Session variables for configuration
     * @param writeMode       RowDelta physical layout mode
     */
    public IcebergRowDeltaSink(IcebergTable icebergTable, TupleDescriptor desc,
                               SessionVariable sessionVariable, TIcebergWriteMode writeMode) {
        this.icebergTable = icebergTable;
        Table nativeTable = icebergTable.getNativeTable();
        IcebergApiConverter.checkPartitionTransformsWritable(nativeTable.spec());
        this.desc = desc;
        this.tableLocation = nativeTable.location();
        this.dataLocation = IcebergUtil.tableDataLocation(nativeTable);
        this.targetTableId = icebergTable.getId();
        this.tableIdentifier = icebergTable.getUUID();
        this.fileFormat = nativeTable.properties().getOrDefault(DEFAULT_FILE_FORMAT, DEFAULT_FILE_FORMAT_DEFAULT)
                .toLowerCase();
        // Row-delta writes both new data files and new position-delete files, so each
        // needs its own codec.
        // Data files: write.parquet.compression-codec > session variable.
        // Delete files: write.delete.parquet.compression-codec > write.parquet.compression-codec > session variable.
        String sessionCodec = sessionVariable.getConnectorSinkCompressionCodec();
        String dataCodec = nativeTable.properties().getOrDefault(PARQUET_COMPRESSION, sessionCodec);
        this.dataCompressionType = dataCodec;
        this.parquetCompressionLevel = IcebergUtil.getParquetCompressionLevel(nativeTable.properties(), dataCodec);
        boolean needSchema = IcebergUtil.hasParquetColumnCompressionProperties(nativeTable.properties())
                || IcebergUtil.hasParquetColumnEncodingProperties(nativeTable.properties());
        Schema schema = needSchema ? nativeTable.schema() : null;
        this.parquetColumnCompressionCodec = IcebergUtil.getParquetColumnCompressionCodecs(nativeTable.properties(), schema);
        this.parquetColumnCompressionLevel = IcebergUtil.getParquetColumnCompressionLevels(
                nativeTable.properties(), dataCodec, parquetCompressionLevel, schema);
        this.parquetDataPageVersion = IcebergUtil.getParquetDataPageVersion(nativeTable.properties());
        this.parquetPageRowLimit = IcebergUtil.getParquetPageRowLimit(nativeTable.properties());
        this.parquetColumnEncoding = IcebergUtil.getParquetColumnEncoding(nativeTable.properties(), schema);
        this.parquetColumnDictEncodingEnabled = IcebergUtil.mergeParquetColumnDictEncodingEnabled(
                IcebergUtil.getParquetColumnDictEncodingEnabled(nativeTable.properties(), schema),
                this.parquetColumnEncoding);
        this.deleteCompressionType = nativeTable.properties().getOrDefault(DELETE_PARQUET_COMPRESSION, dataCodec);
        this.targetMaxFileSize = IcebergUtil.resolveTargetMaxFileSize(nativeTable, sessionVariable);
        this.parquetPageSizeBytes = IcebergUtil.getPositiveIntProperty(nativeTable.properties(), PARQUET_PAGE_SIZE_BYTES);
        this.parquetDictSizeBytes = IcebergUtil.getPositiveIntProperty(nativeTable.properties(), PARQUET_DICT_SIZE_BYTES);
        this.parquetRowGroupSizeBytes =
                IcebergUtil.getPositiveIntProperty(nativeTable.properties(), PARQUET_ROW_GROUP_SIZE_BYTES);
        Preconditions.checkArgument(writeMode == TIcebergWriteMode.ROW_DELTA_UPDATE ||
                        writeMode == TIcebergWriteMode.ROW_DELTA_MIXED,
                "IcebergRowDeltaSink write mode must be ROW_DELTA_UPDATE or ROW_DELTA_MIXED");
        this.writeMode = writeMode;
    }

    public void init() {
        String catalogName = icebergTable.getCatalogName();
        this.cloudConfiguration = IcebergUtil.getVendedCloudConfiguration(catalogName, icebergTable);
        // Validate tuple descriptor contains required columns
        validateTuple(desc);
    }

    /**
     * Validate that the tuple descriptor contains required columns for row delta operations.
     * The tuple must include _file and _pos columns for identifying rows to delete,
     * plus data columns for the new rows.
     *
     * @param desc The tuple descriptor to validate
     */
    private void validateTuple(TupleDescriptor desc) {
        boolean hasFilePathColumn = false;
        boolean hasPosColumn = false;

        for (SlotDescriptor slot : desc.getSlots()) {
            if (slot.getColumn() == null) {
                continue;
            }
            String colName = slot.getColumn().getName();
            if (IcebergTable.FILE_PATH.equals(colName)) {
                hasFilePathColumn = true;
                if (!slot.getType().isVarchar()) {
                    throw new StarRocksConnectorException("_file column must be type of VARCHAR");
                }
                continue;
            }
            if (IcebergTable.ROW_POSITION.equals(colName)) {
                hasPosColumn = true;
                if (!slot.getType().isBigint()) {
                    throw new StarRocksConnectorException("_pos column must be type of BIGINT");
                }
            }
        }

        if (!hasFilePathColumn || !hasPosColumn) {
            throw new StarRocksConnectorException(
                    "IcebergRowDeltaSink requires _file and _pos columns in tuple descriptor");
        }
    }

    @Override
    public String getExplainString(String prefix, TExplainLevel explainLevel) {
        StringBuilder strBuilder = new StringBuilder();
        strBuilder.append(prefix).append("ICEBERG ROW DELTA SINK");
        strBuilder.append("\n");
        strBuilder.append(prefix).append("  TABLE: ").append(tableIdentifier).append("\n");
        strBuilder.append(prefix).append("  LOCATION: ").append(tableLocation).append("\n");
        strBuilder.append(prefix).append("  WRITE MODE: ").append(writeMode.name()).append("\n");
        strBuilder.append(prefix).append("  TUPLE ID: ").append(desc.getId()).append("\n");
        return strBuilder.toString();
    }

    @Override
    protected TDataSink toThrift() {
        TDataSink tDataSink = new TDataSink(TDataSinkType.ICEBERG_ROW_DELTA_SINK);
        TIcebergTableSink tIcebergTableSink = new TIcebergTableSink();
        tIcebergTableSink.setTarget_table_id(targetTableId);
        tIcebergTableSink.setTuple_id(desc.getId().asInt());
        tIcebergTableSink.setLocation(tableLocation);
        tIcebergTableSink.setData_location(dataLocation);
        tIcebergTableSink.setFile_format(fileFormat);
        tIcebergTableSink.setIs_static_partition_sink(false);
        tIcebergTableSink.setWrite_mode(writeMode);
        TCompressionType dataCompression = PARQUET_COMPRESSION_TYPE_MAP.get(dataCompressionType);
        Preconditions.checkState(dataCompression != null,
                "data file compression type not supported: " + dataCompressionType);
        TCompressionType deleteCompression = PARQUET_COMPRESSION_TYPE_MAP.get(deleteCompressionType);
        Preconditions.checkState(deleteCompression != null,
                "delete file compression type not supported: " + deleteCompressionType);
        tIcebergTableSink.setCompression_type(dataCompression);
        if (parquetCompressionLevel != null) {
            tIcebergTableSink.setParquet_compression_level(parquetCompressionLevel);
        }
        if (parquetColumnCompressionCodec != null && !parquetColumnCompressionCodec.isEmpty()) {
            tIcebergTableSink.setParquet_column_compression_codec(parquetColumnCompressionCodec);
        }
        if (parquetColumnCompressionLevel != null && !parquetColumnCompressionLevel.isEmpty()) {
            tIcebergTableSink.setParquet_column_compression_level(parquetColumnCompressionLevel);
        }
        if (parquetDataPageVersion != null) {
            tIcebergTableSink.setParquet_data_page_version(parquetDataPageVersion);
        }
        if (parquetPageRowLimit != null) {
            tIcebergTableSink.setParquet_page_row_limit(parquetPageRowLimit);
        }
        if (parquetColumnDictEncodingEnabled != null) {
            tIcebergTableSink.setParquet_column_dict_encoding_enabled(parquetColumnDictEncodingEnabled);
        }
        if (parquetColumnEncoding != null) {
            tIcebergTableSink.setParquet_column_encoding(parquetColumnEncoding);
        }
        tIcebergTableSink.setDelete_compression_type(deleteCompression);
        tIcebergTableSink.setTarget_max_file_size(targetMaxFileSize);
        if (parquetPageSizeBytes != null) {
            tIcebergTableSink.setParquet_page_size_bytes(parquetPageSizeBytes);
        }
        if (parquetDictSizeBytes != null) {
            tIcebergTableSink.setParquet_dict_size_bytes(parquetDictSizeBytes);
        }
        if (parquetRowGroupSizeBytes != null) {
            tIcebergTableSink.setParquet_row_group_size_bytes(parquetRowGroupSizeBytes);
        }
        com.starrocks.thrift.TCloudConfiguration tCloudConfiguration = new com.starrocks.thrift.TCloudConfiguration();
        cloudConfiguration.toThrift(tCloudConfiguration);
        tIcebergTableSink.setCloud_configuration(tCloudConfiguration);

        Map<String, TTypeDesc> decimalColumnTypes = getDecimalColumnTypes(icebergTable);
        if (!decimalColumnTypes.isEmpty()) {
            tIcebergTableSink.setDecimal_column_types(decimalColumnTypes);
        }

        tDataSink.setIceberg_table_sink(tIcebergTableSink);
        return tDataSink;
    }

    @Override
    public PlanNodeId getExchNodeId() {
        return null;
    }

    @Override
    public DataPartition getOutputPartition() {
        return null;
    }

    @Override
    public boolean canUseRuntimeAdaptiveDop() {
        return true;
    }

    /**
     * Sets the sink extra info for this row delta operation
     *
     * @param sinkExtraInfo The extra info to set
     */
    public void setSinkExtraInfo(com.starrocks.connector.iceberg.IcebergMetadata.IcebergSinkExtra sinkExtraInfo) {
        this.sinkExtraInfo = sinkExtraInfo;
    }

    /**
     * Gets the sink extra info for this row delta operation
     *
     * @return The extra info, or null if not set
     */
    public com.starrocks.connector.iceberg.IcebergMetadata.IcebergSinkExtra getSinkExtraInfo() {
        return sinkExtraInfo;
    }

    public String getTargetBranch() {
        return targetBranch;
    }

    public void setTargetBranch(String targetBranch) {
        this.targetBranch = targetBranch;
    }

<<<<<<< HEAD
=======
    public void setPreviousDeleteFiles(List<TIcebergPreviousDeleteFile> previousDeleteFiles) {
        this.previousDeleteFiles = previousDeleteFiles;
    }

    public void setFileShuffleColumnCount(int fileShuffleColumnCount) {
        this.fileShuffleColumnCount = fileShuffleColumnCount;
    }

    public void setPartitionSpread(boolean partitionSpread) {
        this.partitionSpread = partitionSpread;
    }

    public boolean isPartitionSpread() {
        return partitionSpread;
    }

>>>>>>> 243113a5b85 ([Enhancement][RB-3337] Write partitioned Iceberg UPDATE and MERGE INTO with the sink DOP of an INSERT (#75889))
    public boolean isUnpartitionedTable() {
        return !icebergTable.isPartitioned();
    }
}
