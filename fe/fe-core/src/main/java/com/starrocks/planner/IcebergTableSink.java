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
import com.starrocks.connector.iceberg.IcebergApiConverter;
import com.starrocks.connector.iceberg.IcebergEncryption;
import com.starrocks.connector.iceberg.IcebergUtil;
import com.starrocks.credential.CloudConfiguration;
import com.starrocks.qe.SessionVariable;
import com.starrocks.thrift.TCloudConfiguration;
import com.starrocks.thrift.TCompressionType;
import com.starrocks.thrift.TDataSink;
import com.starrocks.thrift.TDataSinkType;
import com.starrocks.thrift.TExplainLevel;
import com.starrocks.thrift.TIcebergTableSink;
import com.starrocks.thrift.TParquetEncryptionInfo;
import com.starrocks.thrift.TTypeDesc;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;

import java.util.Map;

import static com.starrocks.sql.ast.OutFileClause.PARQUET_COMPRESSION_TYPE_MAP;
import static org.apache.iceberg.TableProperties.DEFAULT_FILE_FORMAT;
import static org.apache.iceberg.TableProperties.DEFAULT_FILE_FORMAT_DEFAULT;
import static org.apache.iceberg.TableProperties.PARQUET_COMPRESSION;
import static org.apache.iceberg.TableProperties.PARQUET_DICT_SIZE_BYTES;
import static org.apache.iceberg.TableProperties.PARQUET_PAGE_SIZE_BYTES;
import static org.apache.iceberg.TableProperties.PARQUET_ROW_GROUP_SIZE_BYTES;

public class IcebergTableSink extends DataSink {

    public final static int ICEBERG_SINK_MAX_DOP = 32;
    protected final TupleDescriptor desc;
    private final long targetTableId;
    private final String fileFormat;
    private final String tableLocation;
    private final String dataLocation;
    private final String compressionType;
    private final Integer parquetCompressionLevel;
    private final Map<String, TCompressionType> parquetColumnCompressionCodec;
    private final Map<String, Integer> parquetColumnCompressionLevel;
    private final String parquetDataPageVersion;
    private final Integer parquetPageRowLimit;
    private final Map<String, Boolean> parquetColumnDictEncodingEnabled;
    private final Map<String, String> parquetColumnEncoding;
    private final long targetMaxFileSize;
    private final Integer parquetPageSizeBytes;
    private final Integer parquetDictSizeBytes;
    private final Integer parquetRowGroupSizeBytes;
    private final boolean isStaticPartitionSink;
    private final String tableIdentifier;
    private final CloudConfiguration cloudConfiguration;
    private String targetBranch;
    private Map<String, TTypeDesc> decimalColumnTypes;

    // FE->BE encryption signal, or null when the table is not encrypted. Algorithm and key length
    // only -- BE generates the per-file DEK and returns it at commit. See initEncryption().
    private TParquetEncryptionInfo encryptionInfo;

    public IcebergTableSink(IcebergTable icebergTable, TupleDescriptor desc, boolean isStaticPartitionSink,
                            SessionVariable sessionVariable, String targetBranch) {
        Table nativeTable = icebergTable.getNativeTable();
        IcebergApiConverter.checkPartitionTransformsWritable(nativeTable.spec());
        this.desc = desc;
        this.tableLocation = nativeTable.location();
        this.dataLocation = IcebergUtil.tableDataLocation(nativeTable);
        this.targetTableId = icebergTable.getId();
        this.tableIdentifier = icebergTable.getUUID();
        this.isStaticPartitionSink = isStaticPartitionSink;
        this.fileFormat = nativeTable.properties().getOrDefault(DEFAULT_FILE_FORMAT, DEFAULT_FILE_FORMAT_DEFAULT)
                .toLowerCase();
        this.compressionType = nativeTable.properties().getOrDefault(PARQUET_COMPRESSION,
                sessionVariable.getConnectorSinkCompressionCodec());
        this.parquetCompressionLevel = IcebergUtil.getParquetCompressionLevel(nativeTable.properties(), compressionType);
        boolean needSchema = IcebergUtil.hasParquetColumnCompressionProperties(nativeTable.properties())
                || IcebergUtil.hasParquetColumnEncodingProperties(nativeTable.properties());
        Schema schema = needSchema ? nativeTable.schema() : null;
        this.parquetColumnCompressionCodec = IcebergUtil.getParquetColumnCompressionCodecs(nativeTable.properties(), schema);
        this.parquetColumnCompressionLevel = IcebergUtil.getParquetColumnCompressionLevels(
                nativeTable.properties(), compressionType, parquetCompressionLevel, schema);
        this.parquetDataPageVersion = IcebergUtil.getParquetDataPageVersion(nativeTable.properties());
        this.parquetPageRowLimit = IcebergUtil.getParquetPageRowLimit(nativeTable.properties());
        this.parquetColumnEncoding = IcebergUtil.getParquetColumnEncoding(nativeTable.properties(), schema);
        this.parquetColumnDictEncodingEnabled = IcebergUtil.mergeParquetColumnDictEncodingEnabled(
                IcebergUtil.getParquetColumnDictEncodingEnabled(nativeTable.properties(), schema),
                this.parquetColumnEncoding);
        this.targetMaxFileSize = IcebergUtil.resolveTargetMaxFileSize(nativeTable, sessionVariable);
        this.parquetPageSizeBytes = IcebergUtil.getPositiveIntProperty(nativeTable.properties(), PARQUET_PAGE_SIZE_BYTES);
        this.parquetDictSizeBytes = IcebergUtil.getPositiveIntProperty(nativeTable.properties(), PARQUET_DICT_SIZE_BYTES);
        this.parquetRowGroupSizeBytes =
                IcebergUtil.getPositiveIntProperty(nativeTable.properties(), PARQUET_ROW_GROUP_SIZE_BYTES);
        this.targetBranch = targetBranch;
        this.decimalColumnTypes = getDecimalColumnTypes(icebergTable);

        String catalogName = icebergTable.getCatalogName();
        this.cloudConfiguration = IcebergUtil.getVendedCloudConfiguration(catalogName, icebergTable);

        // Initialize encryption if table is encrypted
        initEncryption(nativeTable);
    }

    private void initEncryption(Table nativeTable) {
        // Shared with IcebergDeleteSink and IcebergRowDeltaSink so the three write paths cannot drift.
        // Also runs the unsupported-catalog gate, failing the statement at planning.
        this.encryptionInfo = IcebergEncryption.writeSignalOrNull(nativeTable, tableIdentifier);
    }

    public void skipValueCheck() {
        decimalColumnTypes = Map.of();
    }

    public String getTargetBranch() {
        return targetBranch;
    }

    @Override
    public String getExplainString(String prefix, TExplainLevel explainLevel) {
        StringBuilder strBuilder = new StringBuilder();
        strBuilder.append(prefix + "Iceberg TABLE SINK\n");
        strBuilder.append(prefix + "  TABLE: " + tableIdentifier + "\n");
        strBuilder.append(prefix + "  TUPLE ID: " + desc.getId() + "\n");
        strBuilder.append(prefix + "  " + DataPartition.RANDOM.getExplainString(explainLevel));
        return strBuilder.toString();
    }

    @Override
    protected TDataSink toThrift() {
        TDataSink tDataSink = new TDataSink(TDataSinkType.ICEBERG_TABLE_SINK);
        TIcebergTableSink tIcebergTableSink = new TIcebergTableSink();
        tIcebergTableSink.setTarget_table_id(targetTableId);
        tIcebergTableSink.setTuple_id(desc.getId().asInt());
        tIcebergTableSink.setLocation(tableLocation);
        tIcebergTableSink.setData_location(dataLocation);
        tIcebergTableSink.setFile_format(fileFormat);
        tIcebergTableSink.setIs_static_partition_sink(isStaticPartitionSink);
        TCompressionType compression = PARQUET_COMPRESSION_TYPE_MAP.get(compressionType);
        Preconditions.checkState(compression != null, "compression type not supported");
        tIcebergTableSink.setCompression_type(compression);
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
        TCloudConfiguration tCloudConfiguration = new TCloudConfiguration();
        cloudConfiguration.toThrift(tCloudConfiguration);
        tIcebergTableSink.setCloud_configuration(tCloudConfiguration);

        if (!decimalColumnTypes.isEmpty()) {
            tIcebergTableSink.setDecimal_column_types(decimalColumnTypes);
        }

        if (encryptionInfo != null) {
            tIcebergTableSink.setParquet_encryption_info(encryptionInfo);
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
}
