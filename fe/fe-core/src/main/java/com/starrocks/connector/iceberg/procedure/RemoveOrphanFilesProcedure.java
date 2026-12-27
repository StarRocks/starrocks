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

package com.starrocks.connector.iceberg.procedure;

import com.starrocks.common.Config;
import com.starrocks.common.util.TimeUtils;
import com.starrocks.connector.HdfsEnvironment;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.connector.iceberg.IcebergTableOperation;
import com.starrocks.connector.iceberg.IcebergUtil;
import com.starrocks.qe.ShowResultSet;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.type.DateType;
import com.starrocks.type.VarcharType;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.LocatedFileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RemoteIterator;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ManifestReader;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.hadoop.HiddenPathFilter;
import org.apache.iceberg.io.CloseableIterable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

import static com.starrocks.connector.iceberg.IcebergUtil.fileName;
import static org.apache.iceberg.ReachableFileUtil.metadataFileLocations;
import static org.apache.iceberg.ReachableFileUtil.statisticsFilesLocations;

public class RemoveOrphanFilesProcedure extends IcebergTableProcedure {
    private static final Logger LOGGER = LoggerFactory.getLogger(RemoveOrphanFilesProcedure.class);

    private static final Duration DEFAULT_RETENTION_THRESHOLD = Duration.ofDays(7);
    private static final int DELETE_BATCH_SIZE = 1000;

    private static final String PROCEDURE_NAME = "remove_orphan_files";

    private static final String MIN_RETENTION_CONF = "iceberg_remove_orphan_files_min_retention_seconds";

    // We only need each content file's path to build the set of reachable file names
    private static final List<String> MANIFEST_ENTRY_PROJECTION = List.of("file_path");

    public static final String OLDER_THAN = "older_than";
    public static final String LOCATION = "location";

    private static final RemoveOrphanFilesProcedure INSTANCE = new RemoveOrphanFilesProcedure();

    public static RemoveOrphanFilesProcedure getInstance() {
        return INSTANCE;
    }

    private RemoveOrphanFilesProcedure() {
        super(
                PROCEDURE_NAME,
                List.of(
                        new NamedArgument(OLDER_THAN, DateType.DATETIME, false),
                        new NamedArgument(LOCATION, VarcharType.VARCHAR, false)
                ),
                IcebergTableOperation.REMOVE_ORPHAN_FILES
        );
    }

    @Override
    public ShowResultSet execute(IcebergTableProcedureContext context, Map<String, ConstantOperator> args) {
        if (args.size() > 2) {
            throw new StarRocksConnectorException("invalid args. only support " +
                    "`older_than` and `location` in the remove orphan files operation");
        }

        long olderThanMillis;
        ConstantOperator olderThanArg = args.get(OLDER_THAN);
        if (olderThanArg == null) {
            LocalDateTime time = LocalDateTime.now(TimeUtils.getTimeZone().toZoneId());
            olderThanMillis = time.minus(DEFAULT_RETENTION_THRESHOLD).toInstant(ZoneOffset.UTC).toEpochMilli();
        } else {
            LocalDateTime time = olderThanArg.castTo(DateType.DATETIME).
                    map(ConstantOperator::getDatetime).orElseThrow(() ->
                            new StarRocksConnectorException("invalid argument type for %s, expected DATETIME", OLDER_THAN));
            olderThanMillis = Duration.ofSeconds(time.atZone(TimeUtils.getTimeZone().toZoneId()).toEpochSecond()).toMillis();
            validateRetentionInterval(olderThanMillis);
        }

        Table table = context.table();
        if (table.currentSnapshot() == null) {
            return null;
        }
        if (table.location() == null || table.location().isEmpty()) {
            throw new StarRocksConnectorException("table location is empty");
        }

        String location;
        ConstantOperator locationArg = args.get(LOCATION);
        if (locationArg != null) {
            location = validateAndResolveScanLocation(locationArg.getVarchar(), table.location());
        } else {
            location = table.location();
        }

        Set<String> processedManifestFilePaths = new HashSet<>();
        Set<String> validFileNames = new HashSet<>();

        for (Snapshot snapshot : table.snapshots()) {
            if (snapshot.manifestListLocation() != null) {
                validFileNames.add(fileName(snapshot.manifestListLocation()));
            }

            try (CloseableIterable<ManifestFile> manifests = IcebergUtil.readManifests(snapshot, table.io())) {
                for (ManifestFile manifest : manifests) {
                    if (!processedManifestFilePaths.add(manifest.path())) {
                        continue;
                    }

                    validFileNames.add(fileName(manifest.path()));
                    try (ManifestReader<? extends ContentFile<?>> manifestReader = readerForManifest(table, manifest)) {
                        for (ContentFile<?> contentFile : manifestReader) {
                            validFileNames.add(fileName(contentFile.location()));
                        }
                    } catch (IOException e) {
                        throw new StarRocksConnectorException("Unable to list manifest file content from " + manifest.path(), e);
                    }
                }
            } catch (IOException e) {
                throw new StarRocksConnectorException("Unable to read manifests for snapshot " + snapshot.snapshotId(), e);
            }
        }

        metadataFileLocations(table, false).stream()
                .map(IcebergUtil::fileName)
                .forEach(validFileNames::add);

        statisticsFilesLocations(table).stream()
                .map(IcebergUtil::fileName)
                .forEach(validFileNames::add);

        validFileNames.add("version-hint.text");

        scanAndDeleteInvalidFiles(location, table.location(), olderThanMillis, validFileNames, table.specs(),
                context.hdfsEnvironment());
        return null;
    }

    /**
     * Rejects an `older_than` that leaves too small a retention window.
     * <p>
     * The valid file names are collected from the table state loaded above and storage is only listed
     * afterwards, so every file that appears in between - including the data files of an INSERT that has not
     * committed yet - looks orphaned. The modification time cutoff is what keeps those files safe, so it has
     * to stay far enough in the past.
     */
    private static void validateRetentionInterval(long olderThanMillis) {
        long minRetentionSeconds = Config.iceberg_remove_orphan_files_min_retention_seconds;
        if (minRetentionSeconds < 0) {
            throw new StarRocksConnectorException("invalid FE configuration `%s`: %d, it must not be negative. A " +
                    "negative minimum retention stretches the window into the future and would admit exactly the %s " +
                    "values this check exists to reject.", MIN_RETENTION_CONF, minRetentionSeconds, OLDER_THAN);
        }
        if (System.currentTimeMillis() - olderThanMillis < Duration.ofSeconds(minRetentionSeconds).toMillis()) {
            throw new StarRocksConnectorException("invalid argument value for %s, it must be at least the minimum " +
                    "retention of %d seconds before now. Removing orphan files with a shorter interval may delete " +
                    "files that concurrent writes have not committed yet and leave the table unreadable. Adjust the " +
                    "FE configuration `%s` if no concurrent write can be affected.",
                    OLDER_THAN, minRetentionSeconds, MIN_RETENTION_CONF);
        }
    }

    /**
     * Validates that the given location is non-empty and is the table root or a subdirectory of it
     * Returns the normalized path for use in scanning.
     */
    private static String validateAndResolveScanLocation(String location, String tableLocation) {
        if (location == null || location.isEmpty()) {
            throw new StarRocksConnectorException("invalid argument value for %s, expected non-empty string",
                    LOCATION);
        }

        if (tableLocation.equals(location)) {
            return location;
        }

        URI tableUri = new Path(tableLocation).toUri();
        URI locationUri = new Path(location).toUri();
        String tablePath = stripTrailingSlash(tableUri.getPath());
        String locationPath = stripTrailingSlash(locationUri.getPath());

        if (!Objects.equals(tableUri.getScheme(), locationUri.getScheme()) ||
                !Objects.equals(tableUri.getAuthority(), locationUri.getAuthority()) ||
                !locationPath.startsWith(tablePath + Path.SEPARATOR)) {
            throw new StarRocksConnectorException("invalid argument value for %s, location must be a subdirectory of " +
                    "table location %s, got %s", LOCATION, tableLocation, location);
        }

        return locationUri.toString();
    }

    private static String stripTrailingSlash(String path) {
        if (path == null || path.isEmpty()) {
            return path;
        }
        return path.endsWith("/") ? path.substring(0, path.length() - 1) : path;
    }

    private ManifestReader<? extends ContentFile<?>> readerForManifest(Table table, ManifestFile manifest) {
        return switch (manifest.content()) {
            case DATA -> ManifestFiles.read(manifest, table.io(), table.specs()).select(MANIFEST_ENTRY_PROJECTION);
            case DELETES ->
                    ManifestFiles.readDeleteManifest(manifest, table.io(), table.specs()).select(MANIFEST_ENTRY_PROJECTION);
        };
    }

    private void scanAndDeleteInvalidFiles(String location, String tableLocation, long expiration,
                                           Set<String> validFiles, Map<Integer, PartitionSpec> specs,
                                           HdfsEnvironment hdfsEnvironment) {
        try {
            URI uri = new Path(location).toUri();
            FileSystem fileSystem = FileSystem.get(uri, hdfsEnvironment.getConfiguration());
            Path tableRoot = fileSystem.makeQualified(new Path(tableLocation));
            RemoteIterator<LocatedFileStatus> allFiles = fileSystem.listFiles(new Path(location), true);
            Set<String> hiddenPartitionPrefixes = specs.values().stream()
                    .flatMap(spec -> spec.fields().stream())
                    .map(field -> field.name())
                    .filter(name -> name.startsWith("_") || name.startsWith("."))
                    .map(name -> name + "=")
                    .collect(Collectors.toSet());
            List<Path> filesToDelete = new ArrayList<>();
            while (allFiles.hasNext()) {
                LocatedFileStatus entry = allFiles.next();
                Path filePath = fileSystem.makeQualified(entry.getPath());
                if (isHiddenPath(tableRoot, filePath, hiddenPartitionPrefixes)) {
                    continue;
                }
                FileStatus status = fileSystem.getFileStatus(entry.getPath());
                if (status.getModificationTime() < expiration &&
                        !validFiles.contains(entry.getPath().getName())) {
                    filesToDelete.add(entry.getPath());
                    if (filesToDelete.size() >= DELETE_BATCH_SIZE) {
                        deleteFiles(fileSystem, filesToDelete);
                        filesToDelete.clear();
                    }
                }
            }
            if (!filesToDelete.isEmpty()) {
                deleteFiles(fileSystem, filesToDelete);
                filesToDelete.clear();
            }
        } catch (IOException e) {
            String msg = e.getMessage() != null ? e.getMessage() : e.getClass().getName();
            throw new StarRocksConnectorException("Failed accessing data: " + msg, e);
        }
    }

    private static boolean isHiddenPath(Path scanRoot, Path filePath, Set<String> hiddenPartitionPrefixes) {
        Path currentPath = filePath;
        while (currentPath != null && !currentPath.equals(scanRoot)) {
            String name = currentPath.getName();
            boolean isHiddenPartitionPath = !currentPath.equals(filePath) &&
                    hiddenPartitionPrefixes.stream().anyMatch(name::startsWith);
            if (!isHiddenPartitionPath && !HiddenPathFilter.get().accept(currentPath)) {
                return true;
            }
            currentPath = currentPath.getParent();
        }
        return currentPath == null;
    }

    private void deleteFiles(FileSystem fs, List<Path> files) {
        files.forEach(file -> {
            try {
                fs.delete(file, false);
                LOGGER.debug("Deleted file {}", file);
            } catch (IOException e) {
                LOGGER.error("Failed to delete file {}", file, e);
                throw new StarRocksConnectorException("Failed to delete file " + file, e);
            }
        });
    }
}