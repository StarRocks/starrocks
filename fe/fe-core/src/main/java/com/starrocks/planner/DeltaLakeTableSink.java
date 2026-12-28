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
import com.starrocks.catalog.Column;
import com.starrocks.catalog.DeltaLakeTable;
import com.starrocks.connector.ConnectorMetadata;
import com.starrocks.connector.delta.DeltaLakeSinkExtra;
import com.starrocks.connector.delta.DeltaLakeWriteLayout;
import com.starrocks.credential.CloudConfiguration;
import com.starrocks.qe.SessionVariable;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.thrift.TCloudConfiguration;
import com.starrocks.thrift.TCompressionType;
import com.starrocks.thrift.TDataSink;
import com.starrocks.thrift.TDataSinkType;
import com.starrocks.thrift.TDeltaLakeTableSink;
import com.starrocks.thrift.TExplainLevel;
import io.delta.kernel.Snapshot;

import java.util.List;
import java.util.Locale;
import java.util.stream.Collectors;

import static com.starrocks.sql.ast.OutFileClause.PARQUET_COMPRESSION_TYPE_MAP;

/**
 * Sink of an INSERT into a Delta Lake table. The backend writes Parquet data files under the table location, one
 * directory per partition, and reports them; the FE commits them to the Delta log in
 * {@code DeltaLakeMetadata#finishSink}.
 *
 * <p>The sink's output is the data columns, then the partition columns (see {@link DeltaLakeWriteLayout}).
 */
public class DeltaLakeTableSink extends DataSink {
    private static final long DEFAULT_TARGET_MAX_FILE_SIZE = 1024L * 1024 * 1024;

    protected final TupleDescriptor desc;
    private final String tableIdentifier;
    private final String tableLocation;
    private final List<String> dataColumnNames;
    private final List<String> partitionColumnNames;
    private final List<String> statsColumnNames;
    private final String compressionType;
    private final long targetMaxFileSize;
    private final CloudConfiguration cloudConfiguration;
    private final DeltaLakeSinkExtra sinkExtra;

    /**
     * @param sinkColumns        the columns of the sink in output order: the data columns, then the partition columns
     * @param statsColumnNames   the data columns the backend collects statistics for
     */
    public DeltaLakeTableSink(DeltaLakeTable table, TupleDescriptor desc, List<Column> sinkColumns,
                              List<String> statsColumnNames, SessionVariable sessionVariable,
                              CloudConfiguration cloudConfiguration, DeltaLakeSinkExtra sinkExtra) {
        this.desc = desc;
        this.tableIdentifier = table.getCatalogName() + "." + table.getCatalogDBName() + "."
                + table.getCatalogTableName();
        String location = table.getTableLocation();
        this.tableLocation = location.endsWith("/") ? location.substring(0, location.length() - 1) : location;
        this.partitionColumnNames = table.getPartitionColumnNames();
        this.dataColumnNames = sinkColumns.stream().map(Column::getName)
                .filter(name -> partitionColumnNames.stream().noneMatch(name::equalsIgnoreCase))
                .collect(Collectors.toList());
        Preconditions.checkState(dataColumnNames.size() + partitionColumnNames.size() == sinkColumns.size(),
                "The Delta Lake sink columns do not match the table's data and partition columns");
        this.statsColumnNames = statsColumnNames;
        // The session codec, else the table's delta.parquet.compression.codec, else snappy as Delta Spark
        // ("uncompressed" is the session default).
        String codec = sessionVariable.getConnectorSinkCompressionCodec();
        this.compressionType = codec == null || codec.equalsIgnoreCase("uncompressed") ? tableCodec(table) : codec;
        long sessionFileSize = sessionVariable.getConnectorSinkTargetMaxFileSize();
        this.targetMaxFileSize = sessionFileSize > 0 ? sessionFileSize : DEFAULT_TARGET_MAX_FILE_SIZE;
        this.cloudConfiguration = cloudConfiguration;
        this.sinkExtra = sinkExtra;
    }

    private static String tableCodec(DeltaLakeTable table) {
        Snapshot snapshot = table.getDeltaSnapshot();
        String codec = snapshot == null ? null : snapshot.getTableProperties().get("delta.parquet.compression.codec");
        // lz4 and lz4_raw are left to the default: the writer's LZ4 framing is not Delta's.
        return codec != null && List.of("snappy", "gzip", "zstd", "uncompressed", "none")
                .contains(codec.toLowerCase(Locale.ROOT)) ? codec : "snappy";
    }

    /**
     * The sink of an INSERT planned on the table's current snapshot.
     *
     * @param sinkColumns the columns of the sink in output order: the data columns, then the partition columns
     */
    public static DeltaLakeTableSink create(DeltaLakeTable table, TupleDescriptor desc, List<Column> sinkColumns,
                                            SessionVariable sessionVariable) {
        Snapshot snapshot = table.getDeltaSnapshot();
        Preconditions.checkState(snapshot != null, "The Delta Lake table snapshot is not loaded");
        CloudConfiguration cloudConfiguration = table.getCloudConfiguration();
        if (cloudConfiguration == null) {
            cloudConfiguration = GlobalStateMgr.getCurrentState().getMetadataMgr()
                    .getOptionalMetadata(table.getCatalogName())
                    .map(ConnectorMetadata::getCloudConfiguration).orElse(null);
        }
        Preconditions.checkState(cloudConfiguration != null,
                "The cloud configuration of catalog %s should not be null", table.getCatalogName());
        List<String> statsColumns = DeltaLakeWriteLayout.statsColumns(snapshot.getSchema(),
                table.getPartitionColumnNames(), snapshot.getTableProperties());
        DeltaLakeSinkExtra extra = new DeltaLakeSinkExtra(table.getCatalogName(), table.getCatalogDBName(),
                table.getCatalogTableName(), table.getTableLocation(), snapshot, table.getDeltaEngine());
        return new DeltaLakeTableSink(table, desc, sinkColumns, statsColumns, sessionVariable, cloudConfiguration,
                extra);
    }

    public DeltaLakeSinkExtra getSinkExtra() {
        return sinkExtra;
    }

    @Override
    public String getExplainString(String prefix, TExplainLevel explainLevel) {
        StringBuilder sb = new StringBuilder();
        sb.append(prefix).append("DeltaLake TABLE SINK\n");
        sb.append(prefix).append("  TABLE: ").append(tableIdentifier).append("\n");
        sb.append(prefix).append("  LOCATION: ").append(tableLocation).append("\n");
        sb.append(prefix).append("  TUPLE ID: ").append(desc.getId()).append("\n");
        sb.append(prefix).append("  ").append(DataPartition.RANDOM.getExplainString(explainLevel));
        return sb.toString();
    }

    @Override
    protected TDataSink toThrift() {
        TDataSink tDataSink = new TDataSink(TDataSinkType.DELTA_LAKE_TABLE_SINK);
        TDeltaLakeTableSink tSink = new TDeltaLakeTableSink();
        tSink.setTuple_id(desc.getId().asInt());
        tSink.setLocation(tableLocation);
        tSink.setData_column_names(dataColumnNames);
        tSink.setPartition_column_names(partitionColumnNames);
        tSink.setStats_column_names(statsColumnNames);
        TCompressionType compression = PARQUET_COMPRESSION_TYPE_MAP.get(compressionType);
        Preconditions.checkState(compression != null, "compression type not supported: " + compressionType);
        tSink.setCompression_type(compression);
        tSink.setTarget_max_file_size(targetMaxFileSize);
        TCloudConfiguration tCloudConfiguration = new TCloudConfiguration();
        cloudConfiguration.toThrift(tCloudConfiguration);
        tSink.setCloud_configuration(tCloudConfiguration);
        tDataSink.setDelta_lake_table_sink(tSink);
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
