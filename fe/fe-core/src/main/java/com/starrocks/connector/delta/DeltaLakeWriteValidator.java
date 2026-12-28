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

package com.starrocks.connector.delta;

import com.starrocks.catalog.Column;
import com.starrocks.catalog.DeltaLakeTable;
import com.starrocks.common.Config;
import com.starrocks.connector.hadoop.HadoopExt;
import io.delta.kernel.Operation;
import io.delta.kernel.Snapshot;
import io.delta.kernel.Transaction;
import io.delta.kernel.exceptions.KernelException;
import io.delta.kernel.types.ArrayType;
import io.delta.kernel.types.BinaryType;
import io.delta.kernel.types.BooleanType;
import io.delta.kernel.types.ByteType;
import io.delta.kernel.types.DataType;
import io.delta.kernel.types.DateType;
import io.delta.kernel.types.DecimalType;
import io.delta.kernel.types.DoubleType;
import io.delta.kernel.types.FloatType;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.MapType;
import io.delta.kernel.types.ShortType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;
import io.delta.kernel.types.TimestampNTZType;
import io.delta.kernel.types.TimestampType;
import io.delta.storage.S3LogStore;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;

import java.io.IOException;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Decides, before any data is written, whether StarRocks can append to a Delta Lake table in milestone 1.
 *
 * <p>Kernel runs its own checks for column mapping, variant and column defaults only in
 * {@code Transaction.transformLogicalData}, which an INSERT does not call because the backend writes the data, so
 * they are repeated here. A table is refused, with the reason, when it has any of:
 * <ul>
 *   <li>a protocol or table feature Kernel cannot write;</li>
 *   <li>column mapping, column defaults, the materialized partition columns feature, a variant column;</li>
 *   <li>liquid clustering, CHECK constraints, NOT NULL, generated or identity columns;</li>
 *   <li>deletion vectors or change data feed enabled, catalog-managed commits;</li>
 *   <li>a partition column that is not a string, boolean, integer, decimal, date or timestamp_ntz column;</li>
 *   <li>a TIMESTAMP column (the sink writes timestamps without a time zone);</li>
 *   <li>a CHAR(n) or VARCHAR(n) column, whose length Delta Spark enforces on write;</li>
 *   <li>a location that is not on AWS S3 (or an allow-listed S3-compatible store).</li>
 * </ul>
 */
public final class DeltaLakeWriteValidator {
    static final String ENGINE_INFO = "StarRocks";

    private DeltaLakeWriteValidator() {
    }

    /** Validates the table for INSERT; throws {@code StarRocksConnectorException} naming the first reason it is refused. */
    public static void validate(DeltaLakeTable table) {
        if (!Config.enable_delta_lake_write) {
            throw DeltaLakeWriteSupport.refuse("writing Delta Lake tables is disabled; "
                    + "set the FE config enable_delta_lake_write to true");
        }
        DeltaLakeWriteSupport.checkLogStoreAvailable(DeltaLakeWriteSupport.LOG_STORE_IMPL);
        Snapshot snapshot = table.getDeltaSnapshot();
        if (snapshot == null) {
            throw DeltaLakeWriteSupport.refuse("the table snapshot is not loaded");
        }
        Configuration conf = table.getDeltaEngine() instanceof DeltaLakeEngine engine
                ? engine.getHadoopConf() : new Configuration();
        validate(snapshot.getTableProperties(), snapshot.getSchema(), snapshot.getPartitionColumnNames(),
                snapshot.getClusteringColumnInfos().isPresent(), table.getTableLocation(), conf,
                Config.delta_lake_write_allowed_s3_endpoints);
        validateWriterFeatures(DeltaUtils.getWriterFeatures(snapshot));
        validateStarRocksTypes(table.getColumns());
        validateKernelCanWrite(table, snapshot);
        validateLogStore(table);
    }

    /** The table-format checks, on what the snapshot declares. */
    static void validate(Map<String, String> properties, StructType schema, List<String> partitionColumns,
                         boolean clustered, String location, Configuration conf, String allowedEndpoints) {
        String mappingMode = properties.get("delta.columnMapping.mode");
        if (mappingMode != null && !"none".equalsIgnoreCase(mappingMode)) {
            throw DeltaLakeWriteSupport.refuse("column mapping (delta.columnMapping.mode = %s) is not supported",
                    mappingMode);
        }
        if (isTrue(properties.get("delta.enableDeletionVectors"))) {
            throw DeltaLakeWriteSupport.refuse("deletion vectors are enabled (delta.enableDeletionVectors = true)");
        }
        if (isTrue(properties.get("delta.writePartitionColumnsToParquet"))) {
            throw DeltaLakeWriteSupport.refuse("the table asks for partition columns in the data files "
                    + "(delta.writePartitionColumnsToParquet = true)");
        }
        if (isTrue(properties.get("delta.enableChangeDataFeed"))) {
            throw DeltaLakeWriteSupport.refuse("change data feed is enabled (delta.enableChangeDataFeed = true)");
        }
        if (clustered) {
            throw DeltaLakeWriteSupport.refuse("clustered tables (liquid clustering) are not supported");
        }
        for (String key : properties.keySet()) {
            String lower = key.toLowerCase(Locale.ROOT);
            if (lower.startsWith("delta.constraints.")) {
                throw DeltaLakeWriteSupport.refuse("the table has a CHECK constraint (%s)", key);
            }
            if (lower.contains("catalogmanaged") || lower.contains("catalogowned")) {
                throw DeltaLakeWriteSupport.refuse("catalog-managed tables are not supported (%s)", key);
            }
        }
        try {
            Transaction.blockIfVariantDataTypeIsDefined(schema);
        } catch (RuntimeException e) {
            throw DeltaLakeWriteSupport.refuse("the table has a VARIANT column (%s)", e.getMessage());
        }
        for (StructField field : schema.fields()) {
            validateField(field, field.getName());
        }
        for (String partitionColumn : partitionColumns) {
            validatePartitionColumn(schema, partitionColumn);
        }
        DeltaLakeWriteSupport.checkS3Location(conf, location, allowedEndpoints);
    }

    // Table features are declared in the protocol, not in the table properties, and Kernel accepts these.
    static void validateWriterFeatures(Set<String> features) {
        if (features.contains("materializePartitionColumns")) {
            throw DeltaLakeWriteSupport.refuse("the materializePartitionColumns table feature is not supported");
        }
        if (features.contains("allowColumnDefaults")) {
            throw DeltaLakeWriteSupport.refuse("column defaults (the allowColumnDefaults table feature) are not "
                    + "supported");
        }
        if (features.contains("catalogManaged") || features.contains("catalogOwned-preview")) {
            throw DeltaLakeWriteSupport.refuse("catalog-managed tables are not supported");
        }
    }

    private static void validateField(StructField field, String path) {
        if (!field.isNullable()) {
            throw DeltaLakeWriteSupport.refuse("the column '%s' is NOT NULL, which is not supported", path);
        }
        for (String key : field.getMetadata().getEntries().keySet()) {
            String lower = key.toLowerCase(Locale.ROOT);
            if (lower.equals("delta.generationexpression")) {
                throw DeltaLakeWriteSupport.refuse("the column '%s' is a generated column", path);
            }
            if (lower.startsWith("delta.identity.")) {
                throw DeltaLakeWriteSupport.refuse("the column '%s' is an identity column", path);
            }
            if (lower.equals("current_default") || lower.equals("existence_default")) {
                throw DeltaLakeWriteSupport.refuse("the column '%s' has a default value", path);
            }
            if (lower.equals("__char_varchar_type_string")) {
                // Delta Spark enforces the declared length (and pads CHAR) on write; the sink does neither.
                throw DeltaLakeWriteSupport.refuse("the column '%s' is a CHAR or VARCHAR column with a declared "
                        + "length, which is not supported", path);
            }
        }
        validateType(field.getDataType(), path);
    }

    private static void validateType(DataType type, String path) {
        if (type instanceof TimestampType) {
            // The sink writes DATETIME as a Parquet timestamp that is not adjusted to UTC, which a Delta TIMESTAMP
            // column cannot hold; only TIMESTAMP_NTZ can be written until the sink can write adjusted timestamps.
            throw DeltaLakeWriteSupport.refuse("the column '%s' is a TIMESTAMP (with time zone) column; only "
                    + "TIMESTAMP_NTZ columns can be written", path);
        } else if (type instanceof StructType structType) {
            for (StructField field : structType.fields()) {
                validateField(field, path + "." + field.getName());
            }
        } else if (type instanceof ArrayType arrayType) {
            validateType(arrayType.getElementType(), path + ".element");
        } else if (type instanceof MapType mapType) {
            validateType(mapType.getKeyType(), path + ".key");
            validateType(mapType.getValueType(), path + ".value");
        }
    }

    private static void validatePartitionColumn(StructType schema, String partitionColumn) {
        for (StructField field : schema.fields()) {
            if (!field.getName().equalsIgnoreCase(partitionColumn)) {
                continue;
            }
            DataType type = field.getDataType();
            boolean supported = type instanceof StringType || type instanceof BooleanType || type instanceof ByteType
                    || type instanceof ShortType || type instanceof IntegerType || type instanceof LongType
                    || type instanceof DecimalType || type instanceof DateType || type instanceof TimestampNTZType;
            if (!supported) {
                String what = type instanceof FloatType || type instanceof DoubleType || type instanceof BinaryType
                        ? type.toString() + " partition columns are not supported"
                        : "a partition column of type " + type + " is not supported";
                throw DeltaLakeWriteSupport.refuse("the partition column '%s': %s", partitionColumn, what);
            }
            return;
        }
        throw DeltaLakeWriteSupport.refuse("the partition column '%s' is not in the table schema", partitionColumn);
    }

    // StarRocks could not map the Delta type of the column, so the sink could not write it.
    static void validateStarRocksTypes(List<Column> columns) {
        for (Column column : columns) {
            if (column.getType().isUnknown()) {
                throw DeltaLakeWriteSupport.refuse("the type of the column '%s' is not supported by StarRocks",
                        column.getName());
            }
        }
    }

    // Kernel refuses a protocol or table feature it cannot write when the transaction is built.
    private static void validateKernelCanWrite(DeltaLakeTable table, Snapshot snapshot) {
        if (!(table.getDeltaEngine() instanceof DeltaLakeEngine engine)) {
            return;
        }
        try (HadoopExt.FileSystemAccess ignored = engine.acquireFileSystemAccess()) {
            snapshot.buildUpdateTableTransaction(ENGINE_INFO, Operation.WRITE).build(engine);
        } catch (KernelException e) {
            throw DeltaLakeWriteSupport.refuse("Delta Kernel cannot write the table: %s", e.getMessage());
        }
    }

    // S3LogStore refuses a file system without conditional create before it writes, which the commit could only
    // report as an unknown outcome.
    private static void validateLogStore(DeltaLakeTable table) {
        if (!(table.getDeltaEngine() instanceof DeltaLakeEngine engine)) {
            return;
        }
        Path logPath = new Path(table.getTableLocation(), "_delta_log");
        try (HadoopExt.FileSystemAccess ignored = engine.acquireFileSystemAccess()) {
            if (!S3LogStore.isSupported(logPath.getFileSystem(engine.getHadoopConf()), logPath)) {
                throw DeltaLakeWriteSupport.refuse("the file system of '%s' cannot create the Delta log entry "
                        + "atomically", table.getTableLocation());
            }
        } catch (IOException e) {
            throw DeltaLakeWriteSupport.refuse("cannot check the Delta log store of '%s': %s",
                    table.getTableLocation(), e.getMessage());
        }
    }

    private static boolean isTrue(String value) {
        return value != null && "true".equalsIgnoreCase(value.trim());
    }
}
